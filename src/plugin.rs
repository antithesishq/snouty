//! `snouty plugin`: the Antithesis plugin for AI agents, from the GitHub
//! releases of antithesishq/antithesis-plugin. A release's
//! `antithesis-plugin.tar.gz` holds the plugin's files, with paths relative
//! to the plugin.
//!
//! GitHub is reached as `gh` reaches it: `GH_HOST` names the host, and
//! `GH_TOKEN` or `GITHUB_TOKEN` (`GH_ENTERPRISE_TOKEN` or
//! `GITHUB_ENTERPRISE_TOKEN` for a GitHub Enterprise Server) the token.

use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::fs;
use std::io::Read as _;
use std::path::{Component, Path, PathBuf};

use color_eyre::Section;
use color_eyre::eyre::{Result, WrapErr, eyre};
use flate2::read::GzDecoder;
use http::StatusCode;
use http::header::{ACCEPT, ETAG, IF_NONE_MATCH};
use semver::Version;
use serde::{Deserialize, Serialize};

use crate::api::{CONNECT_TIMEOUT, client_builder};
use crate::api_cache::{self, ApiCache, CachePolicy, Metadata};
use crate::cli::{PluginCommands, PluginInstallArgs};
use crate::env;
use crate::error::user_error;
use crate::render::OutputOptions;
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
    fn from_env() -> Result<Self> {
        let host = env::var("GH_HOST")?
            .map_or_else(|| "github.com".to_owned(), |host| host.to_ascii_lowercase());
        let (api, tokens) = if host == "github.com" {
            (
                "https://api.github.com".to_owned(),
                ["GH_TOKEN", "GITHUB_TOKEN"],
            )
        } else if host.ends_with(".ghe.com") {
            (format!("https://api.{host}"), ["GH_TOKEN", "GITHUB_TOKEN"])
        } else {
            (
                format!("https://{host}/api/v3"),
                ["GH_ENTERPRISE_TOKEN", "GITHUB_ENTERPRISE_TOKEN"],
            )
        };
        let token = env::var(tokens[0])?.or(env::var(tokens[1])?);
        let http = client_builder()
            .user_agent(user_agent())
            .connect_timeout(env::scaled_wait(CONNECT_TIMEOUT))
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

    /// The release that GitHub marks as the latest. The cache keeps it with
    /// its `ETag`, and GitHub answers 304 while it is still the latest.
    async fn latest(&self, cache: &ApiCache) -> Result<Release> {
        let key = cache.key("plugin_latest_release", &());
        let cached = cache.lookup_with_metadata::<Release>(&key).await;
        let mut request = self.get("releases/latest");
        if let Some((_, Some(metadata))) = &cached {
            request = request.header(IF_NONE_MATCH, &metadata.etag);
        }
        let response = request.send().await?;
        if response.status() == StatusCode::NOT_MODIFIED
            && let Some((release, _)) = cached
        {
            return Ok(release.untag());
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

    async fn release(&self, version: &Version) -> Result<Release> {
        let response = self
            .get(&format!("releases/tags/v{version}"))
            .send()
            .await?;
        if response.status() == StatusCode::NOT_FOUND {
            return Err(user_error(format!(
                "antithesis plugin {version} has no release"
            )));
        }
        Ok(response.error_for_status()?.json().await?)
    }

    /// The files of `release`, by their path in the plugin.
    async fn files(&self, release: &Release) -> Result<BTreeMap<String, Vec<u8>>> {
        let asset = release
            .assets
            .iter()
            .find(|asset| asset.name == "antithesis-plugin.tar.gz")
            .ok_or_else(|| {
                user_error(format!(
                    "release {} has no antithesis-plugin.tar.gz",
                    release.tag_name
                ))
            })?;
        let tarball = self
            .get(&format!("releases/assets/{}", asset.id))
            .header(ACCEPT, "application/octet-stream")
            .send()
            .await?
            .error_for_status()?
            .bytes()
            .await?;
        let mut files = BTreeMap::new();
        for entry in tar::Archive::new(GzDecoder::new(&*tarball)).entries()? {
            let mut entry = entry?;
            if !entry.header().entry_type().is_file() {
                continue;
            }
            let path = entry.path()?.into_owned();
            if !path
                .components()
                .all(|part| matches!(part, Component::Normal(_)))
            {
                return Err(eyre!("the plugin tarball has the path {}", path.display()));
            }
            let mut bytes = Vec::new();
            entry.read_to_end(&mut bytes)?;
            files.insert(path.to_string_lossy().into_owned(), bytes);
        }
        Ok(files)
    }
}

/// The version of the plugin in `dir`, after a check that `dir` holds
/// exactly the files of that release.
async fn verify_installed(github: &GitHub, dir: &Path) -> Result<Version> {
    let shown = dir.display();
    let version = fs::read(dir.join("plugin.json"))
        .ok()
        .and_then(|bytes| serde_json::from_slice::<serde_json::Value>(&bytes).ok())
        .and_then(|manifest| manifest.get("version")?.as_str()?.parse::<Version>().ok())
        .ok_or_else(|| {
            user_error(format!(
                "{shown} is not an antithesis plugin: it has no plugin.json with a version"
            ))
        })?;
    let mut expected = github.files(&github.release(&version).await?).await?;
    let mut changes = String::new();
    for entry in walkdir::WalkDir::new(dir).min_depth(1).sort_by_file_name() {
        let entry = entry?;
        if entry.file_type().is_dir() {
            continue;
        }
        let path = entry
            .path()
            .strip_prefix(dir)?
            .to_string_lossy()
            .into_owned();
        let label = match expected.remove(&path) {
            None => "added",
            Some(bytes) if fs::read(entry.path()).ok().as_ref() != Some(&bytes) => "modified",
            Some(_) => continue,
        };
        let _ = write!(changes, "\n  {label:<8}  {path}");
    }
    for path in expected.keys() {
        let _ = write!(changes, "\n  removed   {path}");
    }
    if changes.is_empty() {
        return Ok(version);
    }
    Err(user_error(format!(
        "{shown} differs from antithesis plugin {version}:{changes}"
    )))
}

#[derive(Serialize)]
struct Installed {
    version: String,
    /// The version that the install replaced, when it checked one.
    previous_version: Option<String>,
    path: PathBuf,
}

/// Install the plugin in `<target>/antithesis`.
async fn install(github: &GitHub, cache: &ApiCache, args: PluginInstallArgs) -> Result<Installed> {
    let dest = args.target.join("antithesis");
    let previous = if fs::symlink_metadata(&dest).is_ok() && !args.force {
        // --force skips the check, so suggest it only when the check fails,
        // not when GitHub cannot be reached.
        let checked = verify_installed(github, &dest).await.map_err(|err| {
            if err.downcast_ref::<reqwest::Error>().is_some() {
                err
            } else {
                err.suggestion("re-run with --force to replace it anyway")
            }
        });
        Some(checked?)
    } else {
        None
    };
    let release = match &args.version {
        Some(version) => github.release(version).await?,
        None => github.latest(cache).await?,
    };
    let version = release.version()?;
    let installed = Installed {
        version: version.to_string(),
        previous_version: previous.as_ref().map(Version::to_string),
        path: dest.clone(),
    };
    if previous == Some(version) {
        return Ok(installed);
    }
    let files = github.files(&release).await?;

    fs::create_dir_all(&args.target)
        .wrap_err_with(|| format!("cannot create {}", args.target.display()))?;
    // Write the new plugin to `new` in a directory that deletes its contents
    // on drop, move the old plugin to `old` there, and move the new one in.
    let temp = tempfile::Builder::new()
        .prefix(".antithesis-")
        .tempdir_in(&args.target)?;
    let (new, old) = (temp.path().join("new"), temp.path().join("old"));
    for (path, bytes) in &files {
        let path = new.join(path);
        fs::create_dir_all(path.parent().expect("a file is in `new`"))?;
        fs::write(path, bytes)?;
    }
    if fs::symlink_metadata(&dest).is_ok() {
        fs::rename(&dest, &old)?;
    }
    if let Err(err) = fs::rename(&new, &dest) {
        if old.exists() {
            fs::rename(&old, &dest)?;
        }
        return Err(err.into());
    }
    Ok(installed)
}

pub async fn cmd_plugin(
    command: PluginCommands,
    settings: &Settings,
    OutputOptions { json, verbose }: OutputOptions,
) -> Result<()> {
    let github = GitHub::from_env()?;
    // A maximum size of 0 disables the cache: do not create its directory.
    let max_file_size = settings.api_cache_max_file_size();
    let dir = (max_file_size > 0).then(api_cache::default_dir).flatten();
    let cache = ApiCache::new(
        dir,
        max_file_size,
        settings.api_cache_max_size(),
        github.api.clone(),
        verbose,
    );
    match command {
        PluginCommands::Version => {
            let version = github.latest(&cache).await?.version()?;
            if json {
                println!("{}", serde_json::json!({ "version": version.to_string() }));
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

    fn tarball(version: &str) -> Vec<u8> {
        let manifest = format!(r#"{{"version": "{version}"}}"#);
        let skill = format!("# {version}\n");
        let mut tar = tar::Builder::new(GzEncoder::new(Vec::new(), Compression::default()));
        // A directory entry, which install skips.
        let mut header = tar::Header::new_ustar();
        header.set_entry_type(tar::EntryType::Directory);
        header.set_size(0);
        tar.append_data(&mut header, "skills/", &[][..]).unwrap();
        for (path, bytes) in [("plugin.json", manifest), (SKILL, skill)] {
            let mut header = tar::Header::new_ustar();
            header.set_size(bytes.len() as u64);
            tar.append_data(&mut header, path, bytes.as_bytes())
                .unwrap();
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
                "assets": [{"id": id, "name": "antithesis-plugin.tar.gz"}],
            });
            Mock::given(path(format!("{base}/tags/v{version}")))
                .respond_with(ResponseTemplate::new(200).set_body_json(&latest))
                .mount(&server)
                .await;
            Mock::given(path(format!("{base}/assets/{id}")))
                .and(header("accept", "application/octet-stream"))
                .respond_with(ResponseTemplate::new(200).set_body_bytes(tarball(version)))
                .mount(&server)
                .await;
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
            .expect(1)
            .mount(&server)
            .await;
        let github = GitHub {
            http: client_builder().build().unwrap(),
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
        assert_eq!(updated.previous_version.as_deref(), Some("0.4.0"));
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
        assert_eq!(again.previous_version.as_deref(), Some("0.5.0"));
        // Only the plugin is left in the target: no staging or old directory.
        assert_eq!(fs::read_dir(target.path()).unwrap().count(), 1);
    }
}
