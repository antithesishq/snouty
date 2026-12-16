//! An [`Octocrab`] client for the GitHub host and token in the environment,
//! read as `gh` reads them, with a disk cache.
//!
//! `GH_HOST` names the host, `github.com` by default. github.com is served at
//! `https://api.github.com`, a `<tenant>.ghe.com` host at
//! `https://api.<tenant>.ghe.com`, and a GitHub Enterprise Server host at
//! `https://<host>/api/v3`. The token comes from `GH_TOKEN` or
//! `GITHUB_TOKEN`, or for an Enterprise Server host from
//! `GH_ENTERPRISE_TOKEN` or `GITHUB_ENTERPRISE_TOKEN`. Without a token,
//! requests are anonymous.
//!
//! octocrab's cache layer sends the `ETag` of a cached response in
//! `If-None-Match`, and serves the cached body on a 304. [`DiskCache`] keeps
//! those responses in a [`cacache`] store in snouty's cache directory, so
//! they last from one command to the next.

use std::collections::HashMap;
use std::path::PathBuf;
use std::str::FromStr;
use std::sync::Mutex;
use std::time::Duration;

use color_eyre::eyre::{Result, eyre};
use http::{HeaderMap, Uri};
use octocrab::Octocrab;
use octocrab::service::middleware::cache::{CacheKey, CacheStorage, CacheWriter, CachedResponse};
use serde::{Deserialize, Serialize};

use crate::api::{CONNECT_TIMEOUT, client_builder};
use crate::env;
use crate::user_agent::user_agent;

const DEFAULT_HOST: &str = "github.com";

/// The longest wait for the next data of a response. It is not a limit on
/// the whole response, so a slow download that keeps sending still finishes.
const READ_TIMEOUT: Duration = Duration::from_secs(60);

/// A GitHub host, classified as `gh` classifies it.
enum Host {
    /// github.com, and any subdomain of it.
    GitHub,
    /// A GitHub Enterprise Cloud tenant with data residency, `<tenant>.ghe.com`.
    Tenancy(String),
    /// A GitHub Enterprise Server.
    Enterprise(String),
}

impl FromStr for Host {
    type Err = color_eyre::eyre::Report;

    fn from_str(text: &str) -> Result<Self> {
        let host = text.to_ascii_lowercase();
        if host == DEFAULT_HOST || host.ends_with(".github.com") {
            Ok(Self::GitHub)
        } else if host.ends_with(".ghe.com") {
            Ok(Self::Tenancy(host))
        } else {
            Ok(Self::Enterprise(host))
        }
    }
}

impl Host {
    fn api_url(&self) -> String {
        match self {
            Self::GitHub => "https://api.github.com".to_string(),
            Self::Tenancy(host) => format!("https://api.{host}"),
            Self::Enterprise(host) => format!("https://{host}/api/v3"),
        }
    }

    /// The variables that hold the host's token, in order.
    fn token_vars(&self) -> [&'static str; 2] {
        match self {
            Self::GitHub | Self::Tenancy(_) => ["GH_TOKEN", "GITHUB_TOKEN"],
            Self::Enterprise(_) => ["GH_ENTERPRISE_TOKEN", "GITHUB_ENTERPRISE_TOKEN"],
        }
    }
}

/// A client for the host and token in the environment.
pub fn from_env() -> Result<Octocrab> {
    let host: Host = env::var("GH_HOST")?
        .as_deref()
        .unwrap_or(DEFAULT_HOST)
        .parse()?;
    let [first, second] = host.token_vars();
    let token = match env::var(first)? {
        Some(token) => Some(token),
        None => env::var(second)?,
    };
    let cache = crate::settings::cache_dir().map(|dir| dir.join("github"));
    client(&host.api_url(), token, cache)
}

/// A client for the API at `api`. `cache` is the directory of the disk
/// cache, and `None` disables the cache.
pub fn client(api: &str, token: Option<String>, cache: Option<PathBuf>) -> Result<Octocrab> {
    let http = client_builder()
        .connect_timeout(env::scaled_wait(CONNECT_TIMEOUT))
        .read_timeout(env::scaled_wait(READ_TIMEOUT))
        .build()?;
    let mut builder = Octocrab::builder()
        .base_uri(api)
        .map_err(|err| eyre!("invalid GH_HOST: {err}"))?
        // octocrab sends its own User-Agent unless it is told another.
        .add_header(http::header::USER_AGENT, user_agent());
    if let Some(token) = token {
        builder = builder.personal_token(token);
    }
    if let Some(dir) = cache {
        builder = builder.cache(DiskCache {
            dir,
            api: api.trim_end_matches('/').to_string(),
            hits: Mutex::default(),
        });
    }
    Ok(builder.build_with_reqwest(http)?)
}

/// The [`cacache`] metadata of a cached response: what octocrab needs
/// besides the body, which cacache stores as it came.
#[derive(Serialize, Deserialize)]
struct Meta {
    key: CacheKey,
    #[serde(with = "http_serde::header_map")]
    headers: HeaderMap,
}

/// The cache is best effort: an entry that cannot be read or written is a
/// miss.
struct DiskCache {
    dir: PathBuf,
    /// The API's URL. octocrab names a request by its path alone, so the
    /// cache adds the API to keep the entries of two hosts apart.
    api: String,
    /// The responses that [`CacheStorage::try_hit`] read, so that `load`
    /// returns the same response even when another process replaces it.
    hits: Mutex<HashMap<Uri, CachedResponse>>,
}

impl DiskCache {
    fn key(&self, uri: &Uri) -> String {
        match uri.scheme() {
            Some(_) => uri.to_string(),
            None => format!("{}{uri}", self.api),
        }
    }
}

impl CacheStorage for DiskCache {
    fn try_hit(&self, uri: &Uri) -> Option<CacheKey> {
        let entry = cacache::metadata_sync(&self.dir, self.key(uri)).ok()??;
        let Meta { key, headers } = serde_json::from_value(entry.metadata).ok()?;
        let body = cacache::read_hash_sync(&self.dir, &entry.integrity).ok()?;
        let mut hits = self.hits.lock().expect("no panic holds the lock");
        hits.insert(uri.clone(), CachedResponse { body, headers });
        Some(key)
    }

    fn load(&self, uri: &Uri) -> Option<CachedResponse> {
        let hits = self.hits.lock().expect("no panic holds the lock");
        hits.get(uri).cloned()
    }

    fn writer(&self, uri: &Uri, key: CacheKey, headers: HeaderMap) -> Box<dyn CacheWriter> {
        Box::new(DiskWriter {
            dir: self.dir.clone(),
            uri: self.key(uri),
            key,
            response: CachedResponse {
                body: Vec::new(),
                headers,
            },
        })
    }
}

struct DiskWriter {
    dir: PathBuf,
    uri: String,
    key: CacheKey,
    response: CachedResponse,
}

impl CacheWriter for DiskWriter {
    fn write_body(&mut self, data: &[u8]) {
        self.response.body.extend_from_slice(data);
    }
}

/// Whether `response` holds its whole body. octocrab does not tell a cache
/// writer whether the body ended or was cut off, so the body must show it:
/// it has the `Content-Length` that the response announced, which GitHub
/// sends for a release asset, or without one it is a whole JSON document,
/// which GitHub sends for the API (observed on api.github.com, 2026-12-14).
fn is_complete(response: &CachedResponse) -> bool {
    let length = response
        .headers
        .get(http::header::CONTENT_LENGTH)
        .and_then(|length| length.to_str().ok()?.parse::<usize>().ok());
    match length {
        Some(length) => length == response.body.len(),
        None => serde_json::from_slice::<serde::de::IgnoredAny>(&response.body).is_ok(),
    }
}

impl Drop for DiskWriter {
    /// octocrab drops the writer when the body ends, or when the reader stops
    /// early. Store only a whole body, so that a cut-off body is never served.
    fn drop(&mut self) {
        if !is_complete(&self.response) {
            return;
        }
        let CachedResponse { body, headers } = &mut self.response;
        let meta = Meta {
            key: self.key.clone(),
            headers: std::mem::take(headers),
        };
        let stored = (|| -> Result<()> {
            let mut writer = cacache::WriteOpts::new()
                .metadata(serde_json::to_value(meta)?)
                .open_sync(&self.dir, &self.uri)?;
            std::io::Write::write_all(&mut writer, body)?;
            writer.commit()?;
            Ok(())
        })();
        if let Err(err) = stored {
            log::debug!("could not cache {}: {err}", self.uri);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::testutils::fake_secrets::FAKE_GH_TOKEN;
    use wiremock::matchers::{header, method};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    #[test]
    fn hosts_follow_gh() {
        let api = |host: &str| host.parse::<Host>().unwrap().api_url();
        let token = |host: &str| host.parse::<Host>().unwrap().token_vars()[0];
        assert_eq!(api("GitHub.com"), "https://api.github.com");
        assert_eq!(api("acme.ghe.com"), "https://api.acme.ghe.com");
        assert_eq!(
            api("github.example.com"),
            "https://github.example.com/api/v3"
        );
        assert_eq!(token("github.com"), "GH_TOKEN");
        assert_eq!(token("acme.ghe.com"), "GH_TOKEN");
        assert_eq!(token("github.example.com"), "GH_ENTERPRISE_TOKEN");
    }

    #[test]
    fn only_a_whole_body_is_complete() {
        let response = |length: Option<&str>, body: &[u8]| {
            let mut headers = HeaderMap::new();
            if let Some(length) = length {
                headers.insert(http::header::CONTENT_LENGTH, length.parse().unwrap());
            }
            CachedResponse {
                body: body.to_vec(),
                headers,
            }
        };
        assert!(is_complete(&response(Some("3"), b"abc")));
        assert!(!is_complete(&response(Some("4"), b"abc")));
        assert!(is_complete(&response(None, br#"[{"a": 1}]"#)));
        assert!(!is_complete(&response(None, br#"[{"a": 1}"#)));
        assert!(!is_complete(&response(None, b"abc")));
    }

    /// The disk cache sends the cached `ETag` and serves the cached body on
    /// a 304, from a new client as from a new command.
    #[tokio::test]
    async fn revalidates_a_cached_response_from_disk() {
        let server = MockServer::start().await;
        let cache = tempfile::tempdir().unwrap();
        Mock::given(header("if-none-match", "\"v1\""))
            .respond_with(ResponseTemplate::new(304))
            .expect(1)
            .mount(&server)
            .await;
        Mock::given(method("GET"))
            .and(header("authorization", format!("Bearer {FAKE_GH_TOKEN}")))
            .respond_with(
                ResponseTemplate::new(200)
                    .insert_header("etag", "\"v1\"")
                    .set_body_json(serde_json::json!({"n": 1})),
            )
            .expect(1)
            .mount(&server)
            .await;
        for _ in 0..2 {
            let github = client(
                &server.uri(),
                Some(FAKE_GH_TOKEN.to_string()),
                Some(cache.path().to_path_buf()),
            )
            .unwrap();
            let body: serde_json::Value = github.get("/repos/o/r", None::<&()>).await.unwrap();
            assert_eq!(body, serde_json::json!({"n": 1}));
        }
        // The body is stored as it came, not re-encoded.
        let stored = cacache::read_sync(cache.path(), format!("{}/repos/o/r", server.uri()));
        assert_eq!(stored.unwrap(), br#"{"n":1}"#);
    }
}
