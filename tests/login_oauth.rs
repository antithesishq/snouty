//! `snouty login --oauth` without a terminal: the path an agent takes while
//! the user signs in at the browser.
//!
//! Linux only: the macOS browser opener has a fixed path, so the sign-in would
//! open a real browser. On Linux, a `PATH` with no opener on it stops that.

#![cfg(target_os = "linux")]

mod support;

use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpStream;
use std::process::{Command, Stdio};

use serde_json::{Value, json};
use snouty::testutils::api_key_credentials;
use snouty::testutils::fake_secrets::{
    FAKE_ACCESS_TOKEN_A, FAKE_API_KEY_A, FAKE_OAUTH_CODE, FAKE_OAUTH_FLOW_TOKEN,
    FAKE_REFRESH_TOKEN_A,
};
use wiremock::matchers::{method, path};
use wiremock::{Mock, MockServer, ResponseTemplate};

/// Without a terminal, `--oauth` signs in with single sign-on, and replaces a
/// stored API key without a question.
#[test]
fn the_oauth_flag_signs_in_without_a_terminal() {
    // wiremock serves from its own thread. The runtime only mounts the mocks
    // and reads the received requests.
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("a tokio runtime");
    let tenant = rt.block_on(async {
        let tenant = MockServer::start().await;
        for (verb, route, body) in [
            (
                "GET",
                "/auth/cli/config",
                json!({"port_strategy": "ephemeral"}),
            ),
            (
                "POST",
                "/auth/cli/login",
                json!({"location": "https://idp.example.com/authorize"}),
            ),
            (
                "POST",
                "/auth/cli/token",
                json!({"antithesis_token": FAKE_ACCESS_TOKEN_A, "refresh_token": FAKE_REFRESH_TOKEN_A}),
            ),
            (
                "GET",
                "/api/version",
                json!({"latest_api_version": "v1", "release_version": "67.0"}),
            ),
            (
                "GET",
                "/api/v0/registry",
                json!({"auth": "antithesis", "registry_url": "registry.oauth-tenant.antithesis.com"}),
            ),
        ] {
            Mock::given(method(verb))
                .and(path(route))
                .respond_with(ResponseTemplate::new(200).set_body_json(body))
                .mount(&tenant)
                .await;
        }
        tenant
    });

    let home = tempfile::TempDir::new().expect("temp HOME");
    let credentials_file = home.path().join(".config/snouty/credentials.toml");
    std::fs::create_dir_all(credentials_file.parent().unwrap()).unwrap();
    std::fs::write(&credentials_file, api_key_credentials(FAKE_API_KEY_A)).unwrap();
    let no_opener = tempfile::TempDir::new().expect("an empty PATH directory");

    let mut child = Command::new(env!("CARGO_BIN_EXE_snouty"))
        .args(["login", "--tenant", "oauth-tenant", "--oauth"])
        .env_clear()
        .envs(support::ca_env())
        .env("HOME", home.path())
        .env("PATH", no_opener.path())
        .env("ANTITHESIS_BASE_URL", tenant.uri())
        .env("SNOUTY_DISABLE_KEYCHAIN_CREDENTIAL_STORAGE", "1")
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn snouty login");

    // Login prints this line after the login request, so the request is
    // readable then.
    let mut stdout = BufReader::new(child.stdout.take().unwrap());
    let mut seen = String::new();
    while !seen.contains("Waiting for you to complete sign-in") {
        assert!(
            stdout.read_line(&mut seen).expect("read stdout") > 0,
            "login stopped before the sign-in:\n{seen}"
        );
    }
    let login: Value = rt
        .block_on(tenant.received_requests())
        .expect("wiremock records requests")
        .into_iter()
        .find(|request| request.url.path() == "/auth/cli/login")
        .expect("a login request")
        .body_json()
        .expect("a JSON login body");
    let port = login["port"]
        .as_u64()
        .and_then(|port| u16::try_from(port).ok())
        .expect("a port number");

    let mut callback = TcpStream::connect(("127.0.0.1", port)).expect("reach the callback");
    write!(
        callback,
        "GET /callback?code={FAKE_OAUTH_CODE}&state={FAKE_OAUTH_FLOW_TOKEN} HTTP/1.1\r\n\
         Host: localhost\r\nConnection: close\r\n\r\n"
    )
    .expect("send the callback");
    // snouty can exit before it writes the whole result page, so the page
    // itself is not checked.
    let _ = callback.read_to_end(&mut Vec::new());

    stdout.read_to_string(&mut seen).expect("read stdout");
    let output = child.wait_with_output().expect("wait for snouty login");
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(output.status.success(), "login failed:\n{seen}\n{stderr}");
    let credentials = std::fs::read_to_string(&credentials_file).expect("read credentials");
    assert!(
        credentials.contains(&format!(r#"antithesis_token = "{FAKE_ACCESS_TOKEN_A}""#)),
        "the credentials file does not hold the issued access token"
    );
    assert!(!credentials.contains(FAKE_API_KEY_A), "the API key is kept");
}
