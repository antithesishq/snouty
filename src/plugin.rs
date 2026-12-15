//! `snouty plugin`: the Antithesis plugin for AI agents, from the GitHub
//! releases of antithesishq/antithesis-plugin.
//!
//! Each release after 0.3.0 has two assets: `antithesis-plugin.tar.gz`, the
//! plugin's files with paths relative to the plugin, and `SHA256SUMS`, which
//! lists the SHA-256 of each file as `sha256sum` prints it. `install` checks
//! the files it unpacks against `SHA256SUMS`, and replaces an installed
//! plugin only when it holds exactly the files of its own release.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Write as _;
use std::fs;
use std::path::{Path, PathBuf};

use color_eyre::Section;
use color_eyre::eyre::{OptionExt, Result, WrapErr, eyre};
use flate2::read::GzDecoder;
use futures_util::TryStreamExt;
use octocrab::Octocrab;
use octocrab::models::repos::Release;
use semver::Version;
use serde::Serialize;
use sha2::{Digest, Sha256};

use crate::cli::{PluginCommands, PluginInstallArgs};
use crate::error::user_error;
use crate::github;
use crate::render::OutputOptions;
use crate::settings::{Settings, UpdateChannel};

const OWNER: &str = "antithesishq";
const REPO: &str = "antithesis-plugin";
const TARBALL: &str = "antithesis-plugin.tar.gz";
const SUMS: &str = "SHA256SUMS";

/// The subdirectory of `--target` that holds the plugin.
const DIR: &str = "antithesis";

/// The file in the plugin that holds its version.
const MANIFEST: &str = "plugin.json";

const FORCE: &str = "re-run with --force to replace it anyway";

/// A release with the version in its tag, `v<version>`.
struct Versioned {
    version: Version,
    release: Release,
}

/// The newest release in `channel`: a release, or with
/// [`UpdateChannel::Unstable`] a release candidate too.
async fn latest_release(github: &Octocrab, channel: UpdateChannel) -> Result<Versioned> {
    let page = github
        .repos(OWNER, REPO)
        .releases()
        .list()
        .per_page(100)
        .send()
        .await?;
    page.items
        .into_iter()
        .filter(|release| !release.draft)
        .filter_map(|release| {
            let version = release.tag_name.strip_prefix('v')?.parse().ok()?;
            Some(Versioned { version, release })
        })
        .filter(|found| match channel {
            UpdateChannel::Stable => found.version.pre.is_empty(),
            UpdateChannel::Unstable => true,
        })
        .max_by(|a, b| a.version.cmp(&b.version))
        .ok_or_eyre("GitHub has no releases of the antithesis plugin")
}

/// The release of `version`. `None` when it has none.
async fn release(github: &Octocrab, version: &Version) -> Result<Option<Release>> {
    let tag = format!("v{version}");
    match github.repos(OWNER, REPO).releases().get_by_tag(&tag).await {
        Ok(release) => Ok(Some(release)),
        Err(err) if github::is_not_found(&err) => Ok(None),
        Err(err) => Err(err.into()),
    }
}

/// The release's asset named `name`. `None` when the release has none.
async fn asset(github: &Octocrab, release: &Release, name: &str) -> Result<Option<Vec<u8>>> {
    let Some(asset) = release.assets.iter().find(|asset| asset.name == name) else {
        return Ok(None);
    };
    let stream = github
        .repos(OWNER, REPO)
        .release_assets()
        .stream(*asset.id)
        .await?;
    let bytes = stream
        .try_fold(Vec::new(), |mut bytes, chunk| async move {
            bytes.extend_from_slice(&chunk);
            Ok(bytes)
        })
        .await?;
    Ok(Some(bytes))
}

/// The SHA-256 of each file of a release, by its path in the plugin, from
/// its `SHA256SUMS`. `None` when the release has none.
async fn sums(github: &Octocrab, release: &Release) -> Result<Option<BTreeMap<String, String>>> {
    let Some(bytes) = asset(github, release, SUMS).await? else {
        return Ok(None);
    };
    let text = String::from_utf8(bytes).map_err(|_| eyre!("{SUMS} is not UTF-8"))?;
    let sums = text
        .lines()
        .map(|line| {
            let (digest, path) = line
                .split_once("  ")
                .ok_or_else(|| eyre!("invalid line in {SUMS}: `{line}`"))?;
            Ok((path.to_string(), digest.to_string()))
        })
        .collect::<Result<_>>()?;
    Ok(Some(sums))
}

/// How the files in a directory differ from the files of a release.
#[derive(Default)]
struct Changes {
    modified: Vec<String>,
    added: Vec<String>,
    removed: Vec<String>,
}

impl Changes {
    fn of(dir: &Path, sums: &BTreeMap<String, String>) -> Result<Self> {
        let mut changes = Self::default();
        let mut unseen: BTreeSet<&String> = sums.keys().collect();
        for entry in walkdir::WalkDir::new(dir).min_depth(1).sort_by_file_name() {
            let entry = entry?;
            if entry.file_type().is_dir() {
                continue;
            }
            let path = entry
                .path()
                .strip_prefix(dir)?
                .iter()
                .map(|part| part.to_string_lossy())
                .collect::<Vec<_>>()
                .join("/");
            let Some(digest) = sums.get(&path) else {
                changes.added.push(path);
                continue;
            };
            unseen.remove(&path);
            let same = entry.file_type().is_file()
                && format!("{:x}", Sha256::digest(fs::read(entry.path())?)) == *digest;
            if !same {
                changes.modified.push(path);
            }
        }
        changes.removed = unseen.into_iter().cloned().collect();
        Ok(changes)
    }

    fn is_empty(&self) -> bool {
        self.modified.is_empty() && self.added.is_empty() && self.removed.is_empty()
    }
}

/// The version of the plugin installed in `dir`, after a check that `dir`
/// holds exactly the files of that release.
async fn verify_installed(github: &Octocrab, dir: &Path) -> Result<Version> {
    let shown = dir.display();
    let version = fs::read(dir.join(MANIFEST))
        .ok()
        .and_then(|bytes| serde_json::from_slice::<serde_json::Value>(&bytes).ok())
        .and_then(|manifest| manifest.get("version")?.as_str()?.parse::<Version>().ok())
        .ok_or_else(|| {
            user_error(format!(
                "{shown} is not an antithesis plugin: it has no {MANIFEST} with a version"
            ))
            .suggestion(FORCE)
        })?;
    let sums = match release(github, &version).await? {
        Some(release) => sums(github, &release).await?,
        None => None,
    };
    let sums = sums.ok_or_else(|| {
        user_error(format!(
            "cannot check {shown}: antithesis plugin {version} has no {SUMS} to check it against"
        ))
        .suggestion(FORCE)
    })?;
    let changes = Changes::of(dir, &sums)?;
    if changes.is_empty() {
        return Ok(version);
    }
    let mut message = format!("{shown} differs from antithesis plugin {version}:");
    for (label, paths) in [
        ("modified", &changes.modified),
        ("added", &changes.added),
        ("removed", &changes.removed),
    ] {
        for path in paths {
            let _ = write!(message, "\n  {label:<8}  {path}");
        }
    }
    Err(user_error(message).suggestion(FORCE))
}

#[derive(Debug, Serialize)]
pub struct Installed {
    version: String,
    /// The version that the install replaced, when it checked one.
    previous_version: Option<String>,
    path: PathBuf,
}

/// Install the plugin in `<target>/antithesis`.
async fn install(
    github: &Octocrab,
    args: PluginInstallArgs,
    channel: UpdateChannel,
) -> Result<Installed> {
    let dest = args.target.join(DIR);
    let previous = if fs::symlink_metadata(&dest).is_ok() && !args.force {
        Some(verify_installed(github, &dest).await?)
    } else {
        None
    };
    let named = args.version.is_some();
    let Versioned { version, release } = match args.version {
        Some(version) => {
            let release = release(github, &version).await?.ok_or_else(|| {
                user_error(format!("antithesis plugin {version} has no release"))
                    .suggestion("run `snouty plugin version` for the latest version")
            })?;
            Versioned { version, release }
        }
        None => latest_release(github, channel).await?,
    };
    // Without a version, keep an installed plugin that is newer than the
    // latest in the channel, such as a release candidate.
    if let Some(previous) = previous
        .as_ref()
        .filter(|p| **p == version || (!named && **p > version))
    {
        return Ok(Installed {
            version: previous.to_string(),
            previous_version: Some(previous.to_string()),
            path: dest,
        });
    }

    let missing = |name: &str| {
        user_error(format!(
            "release {} has no {name}, so snouty cannot install it",
            release.tag_name
        ))
        .suggestion("install a later version")
    };
    let sums = sums(github, &release).await?.ok_or_else(|| missing(SUMS))?;
    let tarball = asset(github, &release, TARBALL)
        .await?
        .ok_or_else(|| missing(TARBALL))?;

    fs::create_dir_all(&args.target)
        .wrap_err_with(|| format!("cannot create {}", args.target.display()))?;
    let staging = tempfile::Builder::new()
        .prefix(".antithesis-new-")
        .tempdir_in(&args.target)?;
    tar::Archive::new(GzDecoder::new(tarball.as_slice())).unpack(staging.path())?;
    if !Changes::of(staging.path(), &sums)?.is_empty() {
        return Err(eyre!(
            "the {TARBALL} of release {} does not match its {SUMS}",
            release.tag_name
        ));
    }
    #[cfg(unix)]
    {
        // A temporary directory is private to the user.
        use std::os::unix::fs::PermissionsExt as _;
        fs::set_permissions(staging.path(), fs::Permissions::from_mode(0o755))?;
    }
    // Move the old plugin aside, into a directory that deletes it on drop,
    // then move the new one in.
    let old = tempfile::Builder::new()
        .prefix(".antithesis-old-")
        .tempdir_in(&args.target)?;
    if fs::symlink_metadata(&dest).is_ok() {
        fs::rename(&dest, old.path().join(DIR))?;
    }
    fs::rename(staging.path(), &dest)?;
    Ok(Installed {
        version: version.to_string(),
        previous_version: previous.map(|p| p.to_string()),
        path: dest,
    })
}

pub async fn cmd_plugin(
    command: PluginCommands,
    settings: &Settings,
    OutputOptions { json, .. }: OutputOptions,
) -> Result<()> {
    let github = github::from_env()?;
    match command {
        PluginCommands::Version { channel } => {
            let channel = channel.unwrap_or(settings.update_channel());
            let Versioned { version, .. } = latest_release(&github, channel).await?;
            if json {
                let version = serde_json::json!({ "version": version.to_string() });
                println!("{}", serde_json::to_string_pretty(&version)?);
            } else {
                println!("{version}");
            }
        }
        PluginCommands::Install(args) => {
            let channel = args.channel.unwrap_or(settings.update_channel());
            let installed = install(&github, args, channel).await?;
            if json {
                println!("{}", serde_json::to_string_pretty(&installed)?);
                return Ok(());
            }
            let Installed {
                version,
                previous_version,
                path,
            } = installed;
            let path = path.display();
            match previous_version {
                Some(previous) if previous == version => {
                    println!("antithesis plugin {version} is already installed in {path}");
                }
                Some(previous) => {
                    println!("Updated antithesis plugin {previous} to {version} in {path}");
                }
                None => println!("Installed antithesis plugin {version} in {path}"),
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use flate2::Compression;
    use flate2::write::GzEncoder;
    use wiremock::matchers::path;
    use wiremock::{Mock, MockServer, ResponseTemplate};

    const SKILL: &str = "skills/antithesis/SKILL.md";

    /// The files of a fake release of `version`.
    fn files(version: &str) -> Vec<(String, Vec<u8>)> {
        let manifest = format!(r#"{{"name": "antithesis", "version": "{version}"}}"#);
        vec![
            (MANIFEST.to_string(), manifest.into_bytes()),
            (SKILL.to_string(), format!("# {version}\n").into_bytes()),
        ]
    }

    fn sums_of(files: &[(String, Vec<u8>)]) -> String {
        let mut sums = String::new();
        for (path, bytes) in files {
            let _ = writeln!(sums, "{:x}  {path}", Sha256::digest(bytes));
        }
        sums
    }

    fn tarball_of(files: &[(String, Vec<u8>)]) -> Vec<u8> {
        let mut tar = tar::Builder::new(GzEncoder::new(Vec::new(), Compression::default()));
        for (path, bytes) in files {
            let mut header = tar::Header::new_ustar();
            header.set_size(bytes.len() as u64);
            header.set_mode(0o644);
            tar.append_data(&mut header, path, bytes.as_slice())
                .unwrap();
        }
        tar.into_inner().unwrap().finish().unwrap()
    }

    fn release_of(version: &str) -> (&str, Vec<u8>, String) {
        let files = files(version);
        (version, tarball_of(&files), sums_of(&files))
    }

    /// A mock GitHub with a release of each version, built from a release
    /// that GitHub returned (`tests/fixtures/github/release.json`).
    async fn github_with(releases: &[(&str, Vec<u8>, String)]) -> (MockServer, Octocrab) {
        let fixture: serde_json::Value =
            serde_json::from_str(include_str!("../tests/fixtures/github/release.json")).unwrap();
        let server = MockServer::start().await;
        let base = format!("/repos/{OWNER}/{REPO}/releases");
        let mut list = Vec::new();
        for (n, (version, tarball, sums)) in releases.iter().enumerate() {
            let mut release = fixture.clone();
            release["tag_name"] = format!("v{version}").into();
            let mut assets = Vec::new();
            for (id, name, body) in [
                (n * 10 + 1, TARBALL, tarball.clone()),
                (n * 10 + 2, SUMS, sums.clone().into_bytes()),
            ] {
                let mut asset = fixture["assets"][0].clone();
                asset["id"] = id.into();
                asset["name"] = name.into();
                assets.push(asset);
                Mock::given(path(format!("{base}/assets/{id}")))
                    .respond_with(ResponseTemplate::new(200).set_body_bytes(body))
                    .mount(&server)
                    .await;
            }
            release["assets"] = assets.into();
            Mock::given(path(format!("{base}/tags/v{version}")))
                .respond_with(ResponseTemplate::new(200).set_body_json(&release))
                .mount(&server)
                .await;
            list.push(release);
        }
        Mock::given(path(&base))
            .respond_with(ResponseTemplate::new(200).set_body_json(&list))
            .mount(&server)
            .await;
        let github = github::client(&server.uri(), None, None).unwrap();
        (server, github)
    }

    fn args(target: &Path, version: Option<&str>, force: bool) -> PluginInstallArgs {
        PluginInstallArgs {
            target: target.to_path_buf(),
            version: version.map(|v| v.parse().unwrap()),
            force,
            channel: None,
        }
    }

    #[tokio::test]
    async fn latest_follows_the_channel() {
        let releases = [
            release_of("0.4.0"),
            release_of("0.5.0-rc.1"),
            release_of("0.3.0"),
        ];
        let (_server, github) = github_with(&releases).await;
        let stable = latest_release(&github, UpdateChannel::Stable)
            .await
            .unwrap();
        assert_eq!(stable.version.to_string(), "0.4.0");
        let unstable = latest_release(&github, UpdateChannel::Unstable)
            .await
            .unwrap();
        assert_eq!(unstable.version.to_string(), "0.5.0-rc.1");
    }

    #[tokio::test]
    async fn installs_updates_and_keeps_a_newer_release_candidate() {
        let releases = [
            release_of("0.4.0"),
            release_of("0.5.0-rc.1"),
            release_of("0.3.0"),
        ];
        let (_server, github) = github_with(&releases).await;
        let target = tempfile::tempdir().unwrap();
        let skill = target.path().join(DIR).join(SKILL);
        let install = |version, force| {
            install(
                &github,
                args(target.path(), version, force),
                UpdateChannel::Stable,
            )
        };

        install(Some("0.3.0"), false).await.unwrap();
        assert_eq!(fs::read(&skill).unwrap(), b"# 0.3.0\n");
        let updated = install(None, false).await.unwrap();
        assert_eq!(updated.previous_version.as_deref(), Some("0.3.0"));
        assert_eq!(fs::read(&skill).unwrap(), b"# 0.4.0\n");

        install(Some("0.5.0-rc.1"), false).await.unwrap();
        let kept = install(None, false).await.unwrap();
        assert_eq!(kept.version, "0.5.0-rc.1");
        assert_eq!(fs::read(&skill).unwrap(), b"# 0.5.0-rc.1\n");
        // Only the plugin is left in the target: no staging or old directory.
        assert_eq!(fs::read_dir(target.path()).unwrap().count(), 1);
    }

    #[tokio::test]
    async fn refuses_a_changed_install_and_lists_the_changes() {
        let (_server, github) = github_with(&[release_of("0.4.0"), release_of("0.5.0")]).await;
        let target = tempfile::tempdir().unwrap();
        let dir = target.path().join(DIR);
        let install = |version, force| {
            install(
                &github,
                args(target.path(), version, force),
                UpdateChannel::Stable,
            )
        };
        install(Some("0.4.0"), false).await.unwrap();
        fs::write(dir.join(SKILL), "edited").unwrap();
        fs::write(dir.join("notes.md"), "mine").unwrap();
        fs::write(
            dir.join(MANIFEST),
            r#"{"name": "antithesis", "version": "0.4.0", "x": 1}"#,
        )
        .unwrap();

        let shown = format!("{:?}", install(None, false).await.unwrap_err());
        assert!(shown.contains(&format!("modified  {MANIFEST}")), "{shown}");
        assert!(shown.contains(&format!("modified  {SKILL}")), "{shown}");
        assert!(shown.contains("added     notes.md"), "{shown}");
        assert!(shown.contains("--force"), "{shown}");
        assert_eq!(fs::read(dir.join("notes.md")).unwrap(), b"mine");

        fs::remove_file(dir.join(SKILL)).unwrap();
        let shown = format!("{:?}", install(None, false).await.unwrap_err());
        assert!(shown.contains(&format!("removed   {SKILL}")), "{shown}");

        install(None, true).await.unwrap();
        assert!(!dir.join("notes.md").exists());
        assert_eq!(fs::read(dir.join(SKILL)).unwrap(), b"# 0.5.0\n");
    }

    #[tokio::test]
    async fn refuses_a_tarball_that_does_not_match_its_sums() {
        let mut files = files("0.4.0");
        let sums = sums_of(&files);
        files[1].1 = b"tampered".to_vec();
        let (_server, github) = github_with(&[("0.4.0", tarball_of(&files), sums)]).await;
        let target = tempfile::tempdir().unwrap();
        let err = install(
            &github,
            args(target.path(), None, false),
            UpdateChannel::Stable,
        )
        .await
        .unwrap_err();
        assert!(format!("{err:?}").contains("does not match"));
        assert!(!target.path().join(DIR).exists());
    }
}
