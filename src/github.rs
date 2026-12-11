//! A client for the GitHub REST API that reads the environment as `gh` does.
//!
//! `GH_HOST` names the host, `github.com` by default. github.com is served at
//! `https://api.github.com`, a `<tenant>.ghe.com` host at
//! `https://api.<tenant>.ghe.com`, and a GitHub Enterprise Server host at
//! `https://<host>/api/v3`. The token comes from `GH_TOKEN` or
//! `GITHUB_TOKEN`, or for an Enterprise Server host from
//! `GH_ENTERPRISE_TOKEN` or `GITHUB_ENTERPRISE_TOKEN`.
//! Without a token, requests are anonymous.
//!
//! Each response is cached on disk with its `ETag`, and each request sends the
//! cached `ETag` in `If-None-Match`, so a resource that has not changed costs
//! a 304 and no body. A release asset redirects to a download host, which
//! also answers 304 to the `ETag` of the asset. The cache is best effort: an
//! entry that cannot be read or written is a miss.

use std::fs;
use std::io::Write as _;
use std::path::{Path, PathBuf};
use std::str::FromStr;
use std::time::Duration;

use color_eyre::Section;
use color_eyre::eyre::{Result, eyre};
use reqwest::StatusCode;
use reqwest::header::{ACCEPT, AUTHORIZATION, ETAG, IF_NONE_MATCH};
use sha2::{Digest, Sha256};
use url::Url;

use crate::api::{CONNECT_TIMEOUT, client_builder};
use crate::env;
use crate::user_agent::user_agent;

const DEFAULT_HOST: &str = "github.com";

/// The longest wait for the next data of a response.
const READ_TIMEOUT: Duration = Duration::from_secs(60);

/// The media type of a JSON response.
pub const JSON: &str = "application/vnd.github+json";

/// The media type that makes the asset endpoint send the asset itself.
pub const OCTET_STREAM: &str = "application/octet-stream";

/// A GitHub host, classified as `gh` classifies it.
#[derive(Debug, PartialEq, Eq)]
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
    /// The URL of the host's REST API, which ends in `/`.
    fn api_url(&self) -> Result<Url> {
        let url = match self {
            Self::GitHub => "https://api.github.com/".to_string(),
            Self::Tenancy(host) => format!("https://api.{host}/"),
            Self::Enterprise(host) => format!("https://{host}/api/v3/"),
        };
        Url::parse(&url).map_err(|err| eyre!("invalid GH_HOST: {err}"))
    }

    /// The variables that hold the host's token, in order.
    fn token_vars(&self) -> [&'static str; 2] {
        match self {
            Self::GitHub | Self::Tenancy(_) => ["GH_TOKEN", "GITHUB_TOKEN"],
            Self::Enterprise(_) => ["GH_ENTERPRISE_TOKEN", "GITHUB_ENTERPRISE_TOKEN"],
        }
    }
}

pub struct GitHub {
    client: reqwest::Client,
    api: Url,
    token: Option<String>,
    /// Where the cached responses live. `None` disables the cache.
    cache: Option<PathBuf>,
}

impl GitHub {
    /// A client for the host and token in the environment, with its cache in
    /// snouty's cache directory.
    pub fn from_env() -> Result<Self> {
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
        Self::new(host.api_url()?, token, cache)
    }

    /// A client for the API at `api`, which ends in `/`.
    pub fn new(api: Url, token: Option<String>, cache: Option<PathBuf>) -> Result<Self> {
        // The read timeout limits each wait for data, not the whole response,
        // so a slow download that keeps sending still finishes.
        let client = client_builder()
            .user_agent(user_agent())
            .connect_timeout(env::scaled_wait(CONNECT_TIMEOUT))
            .read_timeout(env::scaled_wait(READ_TIMEOUT))
            .build()?;
        Ok(Self {
            client,
            api,
            token,
            cache,
        })
    }

    /// The body of `path`, relative to the API URL, as the media type
    /// `accept`. `None` when GitHub answers 404.
    pub async fn get(&self, path: &str, accept: &str) -> Result<Option<Vec<u8>>> {
        let url = self.api.join(path)?;
        let cached = self.cache_path(&url, accept);
        let entry = cached.as_deref().and_then(read_entry);

        let mut request = self.client.get(url.clone()).header(ACCEPT, accept);
        if let Some(token) = &self.token {
            // reqwest drops this header when a redirect leaves the host.
            request = request.header(AUTHORIZATION, format!("Bearer {token}"));
        }
        if let Some(entry) = &entry {
            request = request.header(IF_NONE_MATCH, &entry.etag);
        }
        log::debug!("GET {url}");
        let response = request.send().await?;
        let status = response.status();
        if status == StatusCode::NOT_MODIFIED
            && let Some(entry) = entry
        {
            return Ok(Some(entry.body));
        }
        if status == StatusCode::NOT_FOUND {
            return Ok(None);
        }
        if !status.is_success() {
            let limited = response
                .headers()
                .get("x-ratelimit-remaining")
                .is_some_and(|remaining| remaining == "0");
            let error = eyre!("GitHub answered {status} for {url}");
            return Err(if limited && self.token.is_none() {
                error.suggestion("set GH_TOKEN to a GitHub token to raise the rate limit")
            } else {
                error
            });
        }
        let etag = response
            .headers()
            .get(ETAG)
            .and_then(|etag| etag.to_str().ok())
            .map(ToString::to_string);
        let body = response.bytes().await?.to_vec();
        if let (Some(path), Some(etag)) = (cached, etag) {
            write_entry(&path, &etag, &body);
        }
        Ok(Some(body))
    }

    /// The cache file of one URL in one media type.
    fn cache_path(&self, url: &Url, accept: &str) -> Option<PathBuf> {
        let key = Sha256::new()
            .chain_update(url.as_str())
            .chain_update([0])
            .chain_update(accept)
            .finalize();
        Some(self.cache.as_ref()?.join(format!("{key:x}")))
    }
}

/// A cached response. On disk, the `ETag` is the first line and the body
/// follows it: an `ETag` holds no newline.
struct Entry {
    etag: String,
    body: Vec<u8>,
}

fn read_entry(path: &Path) -> Option<Entry> {
    let mut bytes = fs::read(path).ok()?;
    let newline = bytes.iter().position(|&byte| byte == b'\n')?;
    let body = bytes.split_off(newline + 1);
    bytes.truncate(newline);
    let etag = String::from_utf8(bytes).ok()?;
    Some(Entry { etag, body })
}

/// Store an entry atomically, so a reader never pairs one response's `ETag`
/// with another's body. A failure only costs the next request its 304.
fn write_entry(path: &Path, etag: &str, body: &[u8]) {
    let written = (|| -> std::io::Result<()> {
        let dir = path
            .parent()
            .expect("a cache file is in the cache directory");
        fs::create_dir_all(dir)?;
        let mut file = tempfile::NamedTempFile::new_in(dir)?;
        file.write_all(etag.as_bytes())?;
        file.write_all(b"\n")?;
        file.write_all(body)?;
        file.persist(path)?;
        Ok(())
    })();
    if let Err(err) = written {
        log::debug!("could not cache {}: {err}", path.display());
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::testutils::fake_secrets::FAKE_GH_TOKEN;
    use wiremock::matchers::{header, header_exists, method, path};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    fn client(server: &MockServer, token: Option<&str>, cache: Option<PathBuf>) -> GitHub {
        let api = Url::parse(&format!("{}/api/v3/", server.uri())).unwrap();
        GitHub::new(api, token.map(ToString::to_string), cache).unwrap()
    }

    #[test]
    fn hosts_follow_gh() {
        let api = |host: &str| host.parse::<Host>().unwrap().api_url().unwrap().to_string();
        let token = |host: &str| host.parse::<Host>().unwrap().token_vars()[0];
        assert_eq!(api("GitHub.com"), "https://api.github.com/");
        assert_eq!(api("acme.ghe.com"), "https://api.acme.ghe.com/");
        assert_eq!(
            api("github.example.com"),
            "https://github.example.com/api/v3/"
        );
        assert_eq!(token("github.com"), "GH_TOKEN");
        assert_eq!(token("acme.ghe.com"), "GH_TOKEN");
        assert_eq!(token("github.example.com"), "GH_ENTERPRISE_TOKEN");
    }

    #[tokio::test]
    async fn sends_the_token() {
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/api/v3/repos/o/r"))
            .and(header("authorization", format!("Bearer {FAKE_GH_TOKEN}")))
            .respond_with(ResponseTemplate::new(200).set_body_string("{}"))
            .expect(1)
            .mount(&server)
            .await;
        let body = client(&server, Some(FAKE_GH_TOKEN), None)
            .get("repos/o/r", JSON)
            .await
            .unwrap();
        assert_eq!(body.as_deref(), Some(&b"{}"[..]));
    }

    #[tokio::test]
    async fn revalidates_a_cached_response() {
        let server = MockServer::start().await;
        let cache = tempfile::tempdir().unwrap();
        Mock::given(method("GET"))
            .and(header("if-none-match", "\"v1\""))
            .respond_with(ResponseTemplate::new(304))
            .expect(1)
            .mount(&server)
            .await;
        Mock::given(method("GET"))
            .respond_with(
                ResponseTemplate::new(200)
                    .insert_header("etag", "\"v1\"")
                    .set_body_string("body"),
            )
            .expect(1)
            .mount(&server)
            .await;
        let github = client(&server, None, Some(cache.path().to_path_buf()));
        for _ in 0..2 {
            let body = github.get("repos/o/r", JSON).await.unwrap();
            assert_eq!(body.as_deref(), Some(&b"body"[..]));
        }
    }

    #[tokio::test]
    async fn a_404_is_none_and_other_failures_are_errors() {
        let server = MockServer::start().await;
        Mock::given(path("/api/v3/missing"))
            .respond_with(ResponseTemplate::new(404))
            .mount(&server)
            .await;
        Mock::given(path("/api/v3/limited"))
            .respond_with(ResponseTemplate::new(403).insert_header("x-ratelimit-remaining", "0"))
            .mount(&server)
            .await;
        let github = client(&server, None, None);
        assert!(github.get("missing", JSON).await.unwrap().is_none());
        let err = github.get("limited", JSON).await.unwrap_err();
        assert!(format!("{err:?}").contains("GH_TOKEN"));
    }

    #[tokio::test]
    async fn sends_no_etag_without_a_cache() {
        let server = MockServer::start().await;
        Mock::given(header_exists("if-none-match"))
            .respond_with(ResponseTemplate::new(500))
            .mount(&server)
            .await;
        Mock::given(method("GET"))
            .respond_with(ResponseTemplate::new(200).insert_header("etag", "\"v1\""))
            .expect(2)
            .mount(&server)
            .await;
        let github = client(&server, None, None);
        for _ in 0..2 {
            github.get("repos/o/r", JSON).await.unwrap();
        }
    }
}
