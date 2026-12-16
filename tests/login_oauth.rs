//! `snouty login --oauth` without a terminal: the path an agent takes while
//! the user signs in at the browser.
//!
//! Linux only: the macOS browser opener has a fixed path, so the sign-in would
//! open a real browser. On Linux, a `PATH` with no opener on it stops that.

#![cfg(target_os = "linux")]

mod support;

use std::io::{BufRead, BufReader, Read};
use std::process::{Command, Stdio};

use serde_json::json;
use snouty::testutils::api_key_credentials;
use snouty::testutils::fake_secrets::{FAKE_ACCESS_TOKEN_A, FAKE_API_KEY_A};

/// Without a terminal, `--oauth` signs in with single sign-on, and replaces a
/// stored API key without a question.
#[test]
fn the_oauth_flag_signs_in_without_a_terminal() {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("a tokio runtime");
    let tenant = support::start_oauth_tenant(
        &rt,
        json!({"auth": "antithesis", "registry_url": "registry.oauth-tenant.antithesis.com"}),
    );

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
    support::complete_oauth_callback(&rt, &tenant);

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
