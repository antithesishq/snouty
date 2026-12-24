//! `snouty plugin`: the Antithesis plugin for AI agents, from the GitHub
//! releases of antithesishq/antithesis-plugin. A release's
//! `antithesis-plugin.tar.gz` holds the plugin's files, and its `SHA256SUMS`
//! lists them as `sha256sum` does, both with paths relative to the plugin.
//!
//! GitHub is reached as `gh` reaches it: `GH_HOST` names the host, and
//! `GH_TOKEN` or `GITHUB_TOKEN` (`GH_ENTERPRISE_TOKEN` or
//! `GITHUB_ENTERPRISE_TOKEN` for a GitHub Enterprise Server) the token.

use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::fs;
use std::path::{Path, PathBuf};

use color_eyre::Section;
use color_eyre::eyre::{Report, Result, WrapErr, eyre};
use flate2::read::GzDecoder;
use http::StatusCode;
use http::header::{ACCEPT, ETAG, IF_NONE_MATCH};
use semver::Version;
use serde::{Deserialize, Serialize};
use sha2::{Digest as _, Sha256};

use crate::api::client_builder_with;
use crate::api_cache::{self, ApiCache, CachePolicy, Metadata};
use crate::cli::{PluginCommands, PluginInstallArgs};
use crate::env;
use crate::error::user_error;
use crate::settings::Settings;
use crate::tag::Tagged;
use crate::user_agent::user_agent;

#[derive(Serialize, Deserialize)]
struct Release {
    tag_name: String,
    assets: Vec<Asset>,
}

#[derive(Serialize, Deserialize)]
struct Asset {
    id: u64,
    name: String,
}

impl Release {
    fn version(&self) -> Result<Version> {
        let tag = &self.tag_name;
        tag.strip_prefix('v')
            .and_then(|version| version.parse().ok())
            .ok_or_else(|| eyre!("release {tag} is not named v<version>"))
    }
}

struct GitHub {
    http: reqwest::Client,
    api: String,
    token: Option<String>,
}

impl GitHub {
    fn new(settings: &Settings) -> Result<Self> {
        let host = env::var("GH_HOST")?
            .map_or_else(|| "github.com".to_owned(), |host| host.to_ascii_lowercase());
        let (api, tokens) = if host == "github.com" || host.ends_with(".ghe.com") {
            (format!("https://api.{host}"), ["GH_TOKEN", "GITHUB_TOKEN"])
        } else {
            (
                format!("https://{host}/api/v3"),
                ["GH_ENTERPRISE_TOKEN", "GITHUB_ENTERPRISE_TOKEN"],
            )
        };
        let token = env::var(tokens[0])?.or(env::var(tokens[1])?);
        let http = client_builder_with(settings)?
            .user_agent(user_agent())
            .build()?;
        Ok(Self { http, api, token })
    }

    fn get(&self, path: &str) -> reqwest::RequestBuilder {
        let request = self.http.get(format!(
            "{}/repos/antithesishq/antithesis-plugin/{path}",
            self.api
        ));
        match &self.token {
            Some(token) => request.bearer_auth(token),
            None => request,
        }
    }

    /// The release of `version`, or the one that GitHub marks as the latest.
    /// The cache keeps it with its `ETag`, and GitHub answers 304 while it is
    /// unchanged.
    async fn release(&self, version: Option<&Version>, cache: &ApiCache) -> Result<Release> {
        let key = cache.key("plugin_release", &version);
        let cached = cache.lookup_with_metadata::<Release>(&key).await;
        let mut request = self.get(&match version {
            Some(version) => format!("releases/tags/v{version}"),
            None => "releases/latest".to_owned(),
        });
        if let Some((_, Some(metadata))) = &cached {
            request = request.header(IF_NONE_MATCH, &metadata.etag);
        }
        let response = request.send().await?;
        if response.status() == StatusCode::NOT_MODIFIED
            && let Some((release, _)) = cached
        {
            return Ok(release.untag());
        }
        if response.status() == StatusCode::NOT_FOUND
            && let Some(version) = version
        {
            return Err(user_error(format!(
                "antithesis plugin {version} has no release"
            )));
        }
        let response = response.error_for_status()?;
        let etag = response
            .headers()
            .get(ETAG)
            .and_then(|etag| etag.to_str().ok())
            .map(str::to_owned);
        // The entry does not expire, because each lookup revalidates it.
        let release = Tagged::new(response.json().await?, CachePolicy::IMMUTABLE);
        if let Some(etag) = etag {
            cache
                .store_value_with_metadata(&key, &release, &Metadata { etag })
                .await;
        }
        Ok(release.untag())
    }

    /// Downloads the file `name` of `release`.
    async fn asset(&self, release: &Release, name: &str) -> Result<reqwest::Response> {
        let tag = &release.tag_name;
        let asset = release
            .assets
            .iter()
            .find(|asset| asset.name == name)
            .ok_or_else(|| user_error(format!("release {tag} has no {name}")))?;
        Ok(self
            .get(&format!("releases/assets/{}", asset.id))
            .header(ACCEPT, "application/octet-stream")
            .send()
            .await?
            .error_for_status()?)
    }

    async fn sums(&self, release: &Release) -> Result<String> {
        Ok(self.asset(release, "SHA256SUMS").await?.text().await?)
    }
}

/// The version in the `plugin.json` of the plugin in `dir`.
fn installed_version(dir: &Path) -> Result<Version> {
    fs::read(dir.join("plugin.json"))
        .ok()
        .and_then(|bytes| serde_json::from_slice::<serde_json::Value>(&bytes).ok())
        .and_then(|manifest| manifest.get("version")?.as_str()?.parse().ok())
        .ok_or_else(|| {
            user_error(format!(
                "{} is not an antithesis plugin: it has no plugin.json with a version",
                dir.display()
            ))
        })
}

/// Checks that `dir` holds exactly the files that `sums`, the `SHA256SUMS` of
/// plugin `version`, lists. The error names each file that differs.
fn verify(dir: &Path, version: &Version, sums: &str) -> Result<()> {
    let mut expected: BTreeMap<&Path, &str> = sums
        .lines()
        .filter_map(|line| line.split_once("  "))
        .map(|(sum, path)| (Path::new(path), sum))
        .collect();
    let mut changes = String::new();
    for entry in walkdir::WalkDir::new(dir).min_depth(1).sort_by_file_name() {
        let entry = entry?;
        if entry.file_type().is_dir() {
            continue;
        }
        let path = entry.path().strip_prefix(dir)?;
        let label = match expected.remove(path) {
            None => "added",
            Some(sum)
                if fs::read(entry.path()).is_ok_and(|bytes| {
                    base16ct::lower::encode_string(&Sha256::digest(bytes)) == sum
                }) =>
            {
                continue;
            }
            Some(_) => "modified",
        };
        let _ = write!(changes, "\n  {label:<8}  {}", path.display());
    }
    for path in expected.keys() {
        let _ = write!(changes, "\n  removed   {}", path.display());
    }
    if changes.is_empty() {
        return Ok(());
    }
    Err(user_error(format!(
        "{} differs from antithesis plugin {version}:{changes}",
        dir.display()
    )))
}

#[derive(Serialize)]
struct Installed {
    version: Version,
    /// The version that the install replaced, when it checked one.
    previous_version: Option<Version>,
    path: PathBuf,
}

/// Install the plugin in `<target>/antithesis`. An install that stops partway
/// leaves the old plugin, the new one or none, never a part of one, so running
/// it again completes it.
async fn install(github: &GitHub, cache: &ApiCache, args: PluginInstallArgs) -> Result<Installed> {
    let dest = args.target.join("antithesis");
    let exists = fs::symlink_metadata(&dest).is_ok();
    // --force skips the check of the old plugin, so suggest it only when that
    // check fails, not when GitHub cannot be reached.
    let suggest_force = |err: Report| {
        if err.downcast_ref::<reqwest::Error>().is_some() {
            err
        } else {
            err.suggestion("re-run with --force to replace it anyway")
        }
    };
    let previous_version = if exists && !args.force {
        Some(installed_version(&dest).map_err(suggest_force)?)
    } else {
        None
    };

    match &args.version {
        Some(version) => eprintln!("Finding antithesis plugin {version}"),
        None => eprintln!("Finding the latest antithesis plugin"),
    }
    let release = github.release(args.version.as_ref(), cache).await?;
    let version = release.version()?;
    let sums = github.sums(&release).await?;

    if let Some(previous) = &previous_version {
        eprintln!("Checking the installed antithesis plugin {previous} for changes");
        let check = async {
            if *previous == version {
                return verify(&dest, previous, &sums);
            }
            let release = github.release(Some(previous), cache).await?;
            verify(&dest, previous, &github.sums(&release).await?)
        };
        check.await.map_err(suggest_force)?;
    }

    // The name is fixed, so that an install deletes what a stopped one left.
    let staging = args.target.join(".antithesis-install");
    if staging.exists() {
        fs::remove_dir_all(&staging)?;
    }
    let installed = Installed {
        version,
        previous_version,
        path: dest,
    };
    let Installed { version, path, .. } = &installed;
    if installed.previous_version.as_ref() == Some(version) {
        return Ok(installed);
    }

    eprintln!("Downloading antithesis plugin {version}");
    let tarball = github
        .asset(&release, "antithesis-plugin.tar.gz")
        .await?
        .bytes()
        .await?;

    eprintln!("Unpacking and verifying the files");
    let new = staging.join("new");
    fs::create_dir_all(&new).wrap_err_with(|| format!("cannot create {}", new.display()))?;
    tar::Archive::new(GzDecoder::new(&*tarball)).unpack(&new)?;
    verify(&new, version, &sums)?;

    if exists {
        fs::rename(path, staging.join("old"))?;
    }
    fs::rename(&new, path)?;
    fs::remove_dir_all(&staging)?;
    Ok(installed)
}

pub async fn cmd_plugin(command: PluginCommands, settings: &Settings, json: bool) -> Result<()> {
    let github = GitHub::new(settings)?;
    // A maximum size of 0 disables the cache: do not create its directory.
    let max_file_size = settings.api_cache_max_file_size();
    let dir = (max_file_size > 0).then(api_cache::default_dir).flatten();
    let cache = ApiCache::new(
        dir,
        max_file_size,
        settings.api_cache_max_size(),
        github.api.clone(),
        false,
    );
    match command {
        PluginCommands::Version => {
            let version = github.release(None, &cache).await?.version()?;
            if json {
                println!("{}", serde_json::json!({ "version": version }));
            } else {
                println!("{version}");
            }
        }
        PluginCommands::Install(args) => {
            let installed = install(&github, &cache, args).await?;
            let Installed {
                version,
                previous_version,
                path,
            } = &installed;
            let path = path.display();
            if json {
                println!("{}", serde_json::to_string(&installed)?);
            } else if previous_version.as_ref() == Some(version) {
                println!("antithesis plugin {version} is already installed in {path}");
            } else if let Some(previous) = previous_version {
                println!("Updated antithesis plugin {previous} to {version} in {path}");
            } else {
                println!("Installed antithesis plugin {version} in {path}");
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
    use tempfile::TempDir;
    use wiremock::matchers::{header, path};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    const SKILL: &str = "skills/antithesis/SKILL.md";

    fn plugin_files(version: &str) -> [(&'static str, String); 2] {
        [
            ("plugin.json", format!(r#"{{"version": "{version}"}}"#)),
            (SKILL, format!("# {version}\n")),
        ]
    }

    fn sums(version: &str) -> String {
        plugin_files(version)
            .iter()
            .map(|(path, text)| {
                let sum = base16ct::lower::encode_string(&Sha256::digest(text));
                format!("{sum}  {path}\n")
            })
            .collect::<Vec<_>>()
            .concat()
    }

    fn tarball(version: &str) -> Vec<u8> {
        let mut tar = tar::Builder::new(GzEncoder::new(Vec::new(), Compression::default()));
        for (path, text) in plugin_files(version) {
            let mut header = tar::Header::new_ustar();
            header.set_size(text.len() as u64);
            header.set_mode(0o644);
            tar.append_data(&mut header, path, text.as_bytes()).unwrap();
        }
        tar.into_inner().unwrap().finish().unwrap()
    }

    /// A mock GitHub with a release of each version, the last one the
    /// latest, and a cache in a new directory.
    async fn github_with(versions: &[&str]) -> (MockServer, GitHub, ApiCache, TempDir) {
        let server = MockServer::start().await;
        let base = "/repos/antithesishq/antithesis-plugin/releases";
        let mut latest = serde_json::Value::Null;
        for (id, version) in versions.iter().enumerate() {
            latest = serde_json::json!({
                "tag_name": format!("v{version}"),
                "assets": [
                    {"id": 2 * id, "name": "antithesis-plugin.tar.gz"},
                    {"id": 2 * id + 1, "name": "SHA256SUMS"},
                ],
            });
            Mock::given(path(format!("{base}/tags/v{version}")))
                .respond_with(ResponseTemplate::new(200).set_body_json(&latest))
                .mount(&server)
                .await;
            for (id, body) in [
                (2 * id, tarball(version)),
                (2 * id + 1, sums(version).into_bytes()),
            ] {
                Mock::given(path(format!("{base}/assets/{id}")))
                    .and(header("accept", "application/octet-stream"))
                    .respond_with(ResponseTemplate::new(200).set_body_bytes(body))
                    .mount(&server)
                    .await;
            }
        }
        Mock::given(path(format!("{base}/latest")))
            .and(header("if-none-match", "\"latest\""))
            .respond_with(ResponseTemplate::new(304))
            .mount(&server)
            .await;
        // Once only: later requests revalidate, and get the 304.
        Mock::given(path(format!("{base}/latest")))
            .respond_with(
                ResponseTemplate::new(200)
                    .insert_header("etag", "\"latest\"")
                    .set_body_json(latest),
            )
            .up_to_n_times(1)
            .mount(&server)
            .await;
        let github = GitHub {
            http: crate::api::client_builder().build().unwrap(),
            api: server.uri(),
            token: None,
        };
        let dir = TempDir::new().unwrap();
        let cache = ApiCache::new(
            Some(dir.path().to_owned()),
            1 << 20,
            1 << 20,
            server.uri(),
            false,
        );
        (server, github, cache, dir)
    }

    #[tokio::test]
    async fn installs_updates_and_refuses_a_changed_plugin() {
        let (_server, github, cache, _dir) = github_with(&["0.4.0", "0.5.0"]).await;
        let target = TempDir::new().unwrap();
        let dir = target.path().join("antithesis");
        let install = |version: Option<&str>, force| {
            let args = PluginInstallArgs {
                target: target.path().to_owned(),
                version: version.map(|version| version.parse().unwrap()),
                force,
            };
            install(&github, &cache, args)
        };

        install(Some("0.4.0"), false).await.unwrap();
        assert_eq!(fs::read(dir.join(SKILL)).unwrap(), b"# 0.4.0\n");
        let updated = install(None, false).await.unwrap();
        assert_eq!(updated.previous_version, Some(Version::new(0, 4, 0)));
        assert_eq!(fs::read(dir.join(SKILL)).unwrap(), b"# 0.5.0\n");

        fs::write(dir.join("notes.md"), "mine").unwrap();
        fs::remove_file(dir.join(SKILL)).unwrap();
        fs::write(dir.join("plugin.json"), r#"{"version": "0.5.0", "x": 1}"#).unwrap();
        let Err(err) = install(None, false).await else {
            panic!("a changed plugin is replaced");
        };
        let shown = format!("{err:?}");
        let removed = format!("removed   {SKILL}");
        for line in [
            "added     notes.md",
            "modified  plugin.json",
            &removed,
            "--force",
        ] {
            assert!(shown.contains(line), "{shown}");
        }

        install(None, true).await.unwrap();
        assert!(!dir.join("notes.md").exists());
        let again = install(None, false).await.unwrap();
        assert_eq!(again.previous_version, Some(Version::new(0, 5, 0)));
        // Only the plugin is left in the target: no staging directory.
        assert_eq!(fs::read_dir(target.path()).unwrap().count(), 1);
    }

    #[tokio::test]
    async fn an_install_completes_a_stopped_one() {
        let (_server, github, cache, _dir) = github_with(&["0.5.0"]).await;
        let target = TempDir::new().unwrap();
        // The first install stopped after it moved the old plugin away.
        let staging = target.path().join(".antithesis-install");
        fs::create_dir_all(staging.join("old")).unwrap();
        fs::create_dir_all(staging.join("new")).unwrap();
        fs::write(staging.join("new/stale.md"), "stale").unwrap();
        let args = PluginInstallArgs {
            target: target.path().to_owned(),
            version: None,
            force: false,
        };

        let installed = install(&github, &cache, args).await.unwrap();
        verify(&installed.path, &installed.version, &sums("0.5.0")).unwrap();
        assert!(!staging.exists());
    }

    #[tokio::test]
    async fn a_download_that_does_not_match_its_sums_is_not_installed() {
        let (server, github, cache, _dir) = github_with(&["0.4.0", "0.5.0"]).await;
        // Release 0.5.0 answers with the tarball of 0.4.0.
        Mock::given(path(
            "/repos/antithesishq/antithesis-plugin/releases/assets/2",
        ))
        .respond_with(ResponseTemplate::new(200).set_body_bytes(tarball("0.4.0")))
        .with_priority(1)
        .mount(&server)
        .await;
        let target = TempDir::new().unwrap();
        let args = |version: &str| PluginInstallArgs {
            target: target.path().to_owned(),
            version: Some(version.parse().unwrap()),
            force: false,
        };

        let installed = install(&github, &cache, args("0.4.0")).await.unwrap();
        let Err(err) = install(&github, &cache, args("0.5.0")).await else {
            panic!("a wrong tarball is installed");
        };
        assert!(err.to_string().contains("modified  plugin.json"), "{err}");
        verify(&installed.path, &installed.version, &sums("0.4.0")).unwrap();
    }
}
