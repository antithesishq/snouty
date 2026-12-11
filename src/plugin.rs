//! `snouty plugin`: the Antithesis plugin for AI agents, from the GitHub
//! releases of antithesishq/antithesis-plugin.
//!
//! Each release after 0.3.0 has two assets: `antithesis-plugin.tar.gz`,
//! which holds the plugin's files with paths relative to the plugin, and
//! `SHA256SUMS`, which lists the SHA-256 of each of them as `sha256sum`
//! prints it. `install` checks every file it writes against `SHA256SUMS`, and
//! replaces an installed plugin only when it is exactly the files of its own
//! release.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Write as _;
use std::fs;
use std::io::Read as _;
use std::path::{Path, PathBuf};
use std::str::FromStr;

use color_eyre::Section;
use color_eyre::eyre::{OptionExt, Result, WrapErr, eyre};
use flate2::read::GzDecoder;
use semver::Version;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::cli::{PluginCommands, PluginInstallArgs};
use crate::error::user_error;
use crate::github::{GitHub, JSON, OCTET_STREAM};
use crate::render::OutputOptions;
use crate::settings::{Settings, UpdateChannel};

const REPO: &str = "repos/antithesishq/antithesis-plugin";
const TARBALL: &str = "antithesis-plugin.tar.gz";
const SUMS: &str = "SHA256SUMS";

/// The subdirectory of `--target` that holds the plugin.
const DIR: &str = "antithesis";

/// The file in the plugin that holds its version.
const MANIFEST: &str = "plugin.json";

const FORCE: &str = "re-run with --force to replace it anyway";

#[derive(Deserialize)]
struct Release {
    tag_name: String,
    #[serde(default)]
    draft: bool,
    assets: Vec<Asset>,
}

#[derive(Deserialize)]
struct Asset {
    id: u64,
    name: String,
}

impl Release {
    /// The version in the tag, `v<version>`. `None` for another tag.
    fn version(&self) -> Option<Version> {
        self.tag_name.strip_prefix('v')?.parse().ok()
    }

    /// The asset named `name`. `None` when the release has none.
    async fn asset(&self, github: &GitHub, name: &str) -> Result<Option<Vec<u8>>> {
        let Some(asset) = self.assets.iter().find(|asset| asset.name == name) else {
            return Ok(None);
        };
        let path = format!("{REPO}/releases/assets/{}", asset.id);
        let body = github.get(&path, OCTET_STREAM).await?;
        body.map(Some)
            .ok_or_else(|| eyre!("GitHub has no {name} in release {}", self.tag_name))
    }

    /// The release's `SHA256SUMS`. `None` when the release has none.
    async fn sums(&self, github: &GitHub) -> Result<Option<Sums>> {
        let Some(body) = self.asset(github, SUMS).await? else {
            return Ok(None);
        };
        let text = String::from_utf8(body).map_err(|_| eyre!("{SUMS} is not UTF-8"))?;
        let sums = text
            .parse()
            .wrap_err_with(|| format!("invalid {SUMS} in release {}", self.tag_name))?;
        Ok(Some(sums))
    }
}

/// A release with the version in its tag.
struct Versioned {
    version: Version,
    release: Release,
}

/// The newest release in `channel`: a release, or with
/// [`UpdateChannel::Unstable`] a release candidate too.
async fn latest_release(github: &GitHub, channel: UpdateChannel) -> Result<Versioned> {
    let body = github
        .get(&format!("{REPO}/releases?per_page=100"), JSON)
        .await?
        .ok_or_eyre("GitHub has no releases of the antithesis plugin")?;
    let releases: Vec<Release> = serde_json::from_slice(&body)?;
    releases
        .into_iter()
        .filter(|release| !release.draft)
        .filter_map(|release| {
            Some(Versioned {
                version: release.version()?,
                release,
            })
        })
        .filter(|found| match channel {
            UpdateChannel::Stable => found.version.pre.is_empty(),
            UpdateChannel::Unstable => true,
        })
        .max_by(|a, b| a.version.cmp(&b.version))
        .ok_or_eyre("GitHub has no releases of the antithesis plugin")
}

/// The release of `version`. `None` when it has none.
async fn release(github: &GitHub, version: &Version) -> Result<Option<Release>> {
    let body = github
        .get(&format!("{REPO}/releases/tags/v{version}"), JSON)
        .await?;
    body.map(|body| serde_json::from_slice(&body))
        .transpose()
        .map_err(Into::into)
}

/// The SHA-256 of each file in a release, by its path in the plugin, with
/// `/` between the parts.
struct Sums(BTreeMap<String, String>);

impl FromStr for Sums {
    type Err = color_eyre::eyre::Report;

    fn from_str(text: &str) -> Result<Self> {
        let mut sums = BTreeMap::new();
        for line in text.lines() {
            let (digest, path) = line
                .split_once("  ")
                .ok_or_else(|| eyre!("expected `<sha256>  <path>`, got `{line}`"))?;
            let hex_digest = digest.len() == 64
                && digest
                    .bytes()
                    .all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'));
            // Only plain relative parts, so a path cannot leave the plugin.
            let relative = path
                .split('/')
                .all(|part| !matches!(part, "" | "." | "..") && !part.contains('\\'));
            if !hex_digest || !relative {
                return Err(eyre!("invalid line `{line}`"));
            }
            if sums.insert(path.to_string(), digest.to_string()).is_some() {
                return Err(eyre!("{path} is listed twice"));
            }
        }
        Ok(Self(sums))
    }
}

fn sha256(bytes: &[u8]) -> String {
    format!("{:x}", Sha256::digest(bytes))
}

/// How an installed plugin differs from the files of its release.
#[derive(Default)]
struct Changes {
    modified: Vec<String>,
    added: Vec<String>,
    removed: Vec<String>,
}

impl Changes {
    fn of(dir: &Path, sums: &Sums) -> Result<Self> {
        let mut changes = Self::default();
        let mut unseen: BTreeSet<&str> = sums.0.keys().map(String::as_str).collect();
        for entry in walkdir::WalkDir::new(dir).min_depth(1).sort_by_file_name() {
            let entry = entry?;
            if entry.file_type().is_dir() {
                continue;
            }
            let relative = entry
                .path()
                .strip_prefix(dir)?
                .iter()
                .map(|part| part.to_string_lossy())
                .collect::<Vec<_>>()
                .join("/");
            match sums.0.get(&relative) {
                None => changes.added.push(relative),
                Some(digest) => {
                    unseen.remove(relative.as_str());
                    let same =
                        entry.file_type().is_file() && sha256(&fs::read(entry.path())?) == *digest;
                    if !same {
                        changes.modified.push(relative);
                    }
                }
            }
        }
        changes.removed = unseen.into_iter().map(ToString::to_string).collect();
        Ok(changes)
    }

    fn is_empty(&self) -> bool {
        self.modified.is_empty() && self.added.is_empty() && self.removed.is_empty()
    }
}

/// The version of the plugin installed in `dir`, after a check that `dir`
/// holds exactly the files of that release.
async fn verify_installed(github: &GitHub, dir: &Path) -> Result<Version> {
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
        Some(release) => release.sums(github).await?,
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

/// Write the files of `tarball` to `dir`, after a check of each one against
/// `sums`.
fn unpack(tarball: &[u8], sums: &Sums, dir: &Path) -> Result<()> {
    let mut unseen: BTreeSet<&str> = sums.0.keys().map(String::as_str).collect();
    let mut archive = tar::Archive::new(GzDecoder::new(tarball));
    for entry in archive.entries()? {
        let mut entry = entry?;
        let path = entry.path()?.to_string_lossy().into_owned();
        let digest = sums
            .0
            .get(&path)
            .ok_or_else(|| eyre!("{TARBALL} has {path}, which {SUMS} does not list"))?;
        if !unseen.remove(path.as_str()) {
            return Err(eyre!("{TARBALL} has {path} twice"));
        }
        if !entry.header().entry_type().is_file() {
            return Err(eyre!("{path} in {TARBALL} is not a regular file"));
        }
        let mut bytes = Vec::new();
        entry.read_to_end(&mut bytes)?;
        if sha256(&bytes) != *digest {
            return Err(eyre!("{path} in {TARBALL} does not match {SUMS}"));
        }
        let file = dir.join(&path);
        fs::create_dir_all(file.parent().expect("a file in dir has a parent"))?;
        fs::write(&file, bytes)?;
        #[cfg(unix)]
        if entry.header().mode()? & 0o111 != 0 {
            use std::os::unix::fs::PermissionsExt as _;
            fs::set_permissions(&file, fs::Permissions::from_mode(0o755))?;
        }
    }
    if let Some(path) = unseen.first() {
        return Err(eyre!("{TARBALL} does not have {path}, which {SUMS} lists"));
    }
    Ok(())
}

/// Put the directory `new` at `dest`, in place of what is there.
fn replace(new: &Path, dest: &Path, parent: &Path) -> Result<()> {
    // Move the old one aside first, so that a failure can put it back. The
    // temporary directory deletes it.
    let old = tempfile::Builder::new()
        .prefix(".antithesis-old-")
        .tempdir_in(parent)?;
    let aside = old.path().join(DIR);
    let had_old = fs::symlink_metadata(dest).is_ok();
    if had_old {
        fs::rename(dest, &aside)?;
    }
    if let Err(err) = fs::rename(new, dest) {
        if had_old {
            let _ = fs::rename(&aside, dest);
        }
        return Err(err.into());
    }
    Ok(())
}

#[derive(Debug, Serialize)]
pub struct Installed {
    version: String,
    /// The version that the install replaced, when it read one.
    previous_version: Option<String>,
    path: PathBuf,
}

/// Install the plugin in `<target>/antithesis`.
async fn install(
    github: &GitHub,
    args: PluginInstallArgs,
    channel: UpdateChannel,
) -> Result<Installed> {
    let dest = args.target.join(DIR);
    let exists = fs::symlink_metadata(&dest).is_ok();
    let previous = if exists && !args.force {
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
    let keep = previous
        .as_ref()
        .filter(|previous| **previous == version || (!named && **previous > version));
    if let Some(previous) = keep {
        return Ok(Installed {
            version: previous.to_string(),
            previous_version: Some(previous.to_string()),
            path: dest,
        });
    }
    let installed = Installed {
        version: version.to_string(),
        previous_version: previous.as_ref().map(ToString::to_string),
        path: dest.clone(),
    };

    let missing = |name: &str| {
        user_error(format!(
            "release {} has no {name}, so snouty cannot install it",
            release.tag_name
        ))
        .suggestion("install a later version")
    };
    let sums = release.sums(github).await?.ok_or_else(|| missing(SUMS))?;
    let tarball = release
        .asset(github, TARBALL)
        .await?
        .ok_or_else(|| missing(TARBALL))?;

    fs::create_dir_all(&args.target)
        .wrap_err_with(|| format!("cannot create {}", args.target.display()))?;
    let staging = tempfile::Builder::new()
        .prefix(".antithesis-new-")
        .tempdir_in(&args.target)?;
    unpack(&tarball, &sums, staging.path())
        .wrap_err_with(|| format!("release {} is damaged", release.tag_name))?;
    #[cfg(unix)]
    {
        // A temporary directory is private to the user.
        use std::os::unix::fs::PermissionsExt as _;
        fs::set_permissions(staging.path(), fs::Permissions::from_mode(0o755))?;
    }
    replace(staging.path(), &dest, &args.target)?;
    Ok(installed)
}

pub async fn cmd_plugin(
    command: PluginCommands,
    settings: &Settings,
    OutputOptions { json, .. }: OutputOptions,
) -> Result<()> {
    let github = GitHub::from_env()?;
    match command {
        PluginCommands::Version { channel } => {
            let channel = channel.unwrap_or(settings.update_channel());
            let Versioned { version, .. } = latest_release(&github, channel).await?;
            if json {
                println!(
                    "{}",
                    serde_json::to_string_pretty(&serde_json::json!({
                        "version": version.to_string()
                    }))?
                );
            } else {
                println!("{version}");
            }
        }
        PluginCommands::Install(args) => {
            let channel = args.channel.unwrap_or(settings.update_channel());
            let installed = install(&github, args, channel).await?;
            if json {
                println!("{}", serde_json::to_string_pretty(&installed)?);
            } else {
                let path = installed.path.display();
                let version = &installed.version;
                match &installed.previous_version {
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
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use flate2::Compression;
    use flate2::write::GzEncoder;
    use url::Url;
    use wiremock::matchers::{method, path};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    /// The files of a fake release of `version`.
    fn files(version: &str) -> Vec<(String, Vec<u8>)> {
        vec![
            (
                MANIFEST.to_string(),
                format!(r#"{{"name": "antithesis", "version": "{version}"}}"#).into_bytes(),
            ),
            (
                "skills/antithesis/SKILL.md".to_string(),
                format!("# Antithesis {version}\n").into_bytes(),
            ),
        ]
    }

    fn sums_of(files: &[(String, Vec<u8>)]) -> String {
        let mut sums = String::new();
        for (path, bytes) in files {
            let _ = writeln!(sums, "{}  {path}", sha256(bytes));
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

    /// A mock GitHub with a release of each version. A release's assets
    /// have the ids `<n>1` (the tarball) and `<n>2` (the sums).
    async fn github_with(releases: &[(&str, Vec<u8>, String)]) -> (MockServer, GitHub) {
        let server = MockServer::start().await;
        let mut list = Vec::new();
        for (n, (version, tarball, sums)) in releases.iter().enumerate() {
            let release = serde_json::json!({
                "tag_name": format!("v{version}"),
                "draft": false,
                "assets": [
                    {"id": n * 10 + 1, "name": TARBALL},
                    {"id": n * 10 + 2, "name": SUMS},
                ],
            });
            Mock::given(method("GET"))
                .and(path(format!("/api/v3/{REPO}/releases/tags/v{version}")))
                .respond_with(ResponseTemplate::new(200).set_body_json(&release))
                .mount(&server)
                .await;
            for (id, body) in [
                (n * 10 + 1, tarball.clone()),
                (n * 10 + 2, sums.clone().into_bytes()),
            ] {
                Mock::given(method("GET"))
                    .and(path(format!("/api/v3/{REPO}/releases/assets/{id}")))
                    .respond_with(ResponseTemplate::new(200).set_body_bytes(body))
                    .mount(&server)
                    .await;
            }
            list.push(release);
        }
        Mock::given(method("GET"))
            .and(path(format!("/api/v3/{REPO}/releases")))
            .respond_with(ResponseTemplate::new(200).set_body_json(&list))
            .mount(&server)
            .await;
        let api = Url::parse(&format!("{}/api/v3/", server.uri())).unwrap();
        let github = GitHub::new(api, None, None).unwrap();
        (server, github)
    }

    fn release_of(version: &str) -> (&str, Vec<u8>, String) {
        let files = files(version);
        (version, tarball_of(&files), sums_of(&files))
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
        let (_server, github) = github_with(&[
            release_of("0.4.0"),
            release_of("0.5.0-rc.1"),
            release_of("0.3.0"),
        ])
        .await;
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
    async fn installs_then_updates() {
        let (_server, github) = github_with(&[release_of("0.4.0"), release_of("0.5.0")]).await;
        let target = tempfile::tempdir().unwrap();
        let dir = target.path().join(DIR);

        let installed = install(
            &github,
            args(target.path(), Some("0.4.0"), false),
            UpdateChannel::Stable,
        )
        .await
        .unwrap();
        assert_eq!(installed.previous_version, None);
        assert_eq!(
            fs::read(dir.join("skills/antithesis/SKILL.md")).unwrap(),
            b"# Antithesis 0.4.0\n"
        );

        let updated = install(
            &github,
            args(target.path(), None, false),
            UpdateChannel::Stable,
        )
        .await
        .unwrap();
        assert_eq!(updated.version, "0.5.0");
        assert_eq!(updated.previous_version.as_deref(), Some("0.4.0"));
        assert_eq!(
            fs::read(dir.join("skills/antithesis/SKILL.md")).unwrap(),
            b"# Antithesis 0.5.0\n"
        );
        // Only the plugin is left in the target: no staging or old directory.
        let entries: Vec<_> = fs::read_dir(target.path()).unwrap().collect();
        assert_eq!(entries.len(), 1);
    }

    #[tokio::test]
    async fn refuses_a_changed_install_and_lists_the_changes() {
        let (_server, github) = github_with(&[release_of("0.4.0"), release_of("0.5.0")]).await;
        let target = tempfile::tempdir().unwrap();
        let dir = target.path().join(DIR);
        install(
            &github,
            args(target.path(), Some("0.4.0"), false),
            UpdateChannel::Stable,
        )
        .await
        .unwrap();
        fs::write(dir.join("skills/antithesis/SKILL.md"), "edited").unwrap();
        fs::write(dir.join("notes.md"), "mine").unwrap();

        let err = install(
            &github,
            args(target.path(), None, false),
            UpdateChannel::Stable,
        )
        .await
        .unwrap_err();
        let shown = format!("{err:?}");
        assert!(
            shown.contains("modified  skills/antithesis/SKILL.md"),
            "{shown}"
        );
        assert!(shown.contains("added     notes.md"), "{shown}");
        assert!(shown.contains("--force"), "{shown}");
        assert_eq!(fs::read(dir.join("notes.md")).unwrap(), b"mine");

        fs::remove_file(dir.join("notes.md")).unwrap();
        fs::write(
            dir.join("skills/antithesis/SKILL.md"),
            "# Antithesis 0.4.0\n",
        )
        .unwrap();
        fs::remove_file(dir.join(MANIFEST)).unwrap();
        let err = install(
            &github,
            args(target.path(), None, false),
            UpdateChannel::Stable,
        )
        .await
        .unwrap_err();
        assert!(format!("{err:?}").contains("--force"));

        install(
            &github,
            args(target.path(), None, true),
            UpdateChannel::Stable,
        )
        .await
        .unwrap();
        assert!(!dir.join("notes.md").exists());
        assert_eq!(
            fs::read(dir.join("skills/antithesis/SKILL.md")).unwrap(),
            b"# Antithesis 0.5.0\n"
        );
    }

    #[tokio::test]
    async fn keeps_a_newer_release_candidate_unless_a_version_is_named() {
        let (_server, github) = github_with(&[release_of("0.4.0"), release_of("0.5.0-rc.1")]).await;
        let target = tempfile::tempdir().unwrap();
        let skill = target.path().join(DIR).join("skills/antithesis/SKILL.md");
        let install_version = |version: Option<&'static str>| {
            install(
                &github,
                args(target.path(), version, false),
                UpdateChannel::Stable,
            )
        };
        install_version(Some("0.5.0-rc.1")).await.unwrap();

        let kept = install_version(None).await.unwrap();
        assert_eq!(kept.version, "0.5.0-rc.1");
        assert_eq!(fs::read(&skill).unwrap(), b"# Antithesis 0.5.0-rc.1\n");

        let downgraded = install_version(Some("0.4.0")).await.unwrap();
        assert_eq!(downgraded.previous_version.as_deref(), Some("0.5.0-rc.1"));
        assert_eq!(fs::read(&skill).unwrap(), b"# Antithesis 0.4.0\n");
    }

    #[tokio::test]
    async fn reports_a_removed_file() {
        let (_server, github) = github_with(&[release_of("0.4.0")]).await;
        let target = tempfile::tempdir().unwrap();
        install(
            &github,
            args(target.path(), None, false),
            UpdateChannel::Stable,
        )
        .await
        .unwrap();
        fs::remove_file(target.path().join(DIR).join("skills/antithesis/SKILL.md")).unwrap();
        let err = install(
            &github,
            args(target.path(), None, false),
            UpdateChannel::Stable,
        )
        .await
        .unwrap_err();
        assert!(format!("{err:?}").contains("removed   skills/antithesis/SKILL.md"));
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

    #[test]
    fn sums_refuse_a_path_that_leaves_the_plugin() {
        let digest = "0".repeat(64);
        for path in ["../x", "/x", "a//b", "a/./b", "a\\b"] {
            assert!(
                format!("{digest}  {path}").parse::<Sums>().is_err(),
                "{path}"
            );
        }
        assert!(format!("{digest}  a/b").parse::<Sums>().is_ok());
    }
}
