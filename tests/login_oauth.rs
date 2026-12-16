//! Linux only: the macOS browser opener has a fixed path, so the sign-in would
//! open a real browser. On Linux, a `PATH` with no opener on it stops that.

#![cfg(target_os = "linux")]

mod support;

use std::io::{BufRead, BufReader, Read};
use std::path::Path;
use std::process::{Command, ExitStatus, Stdio};

use serde_json::json;
use snouty::testutils::api_key_credentials;
use snouty::testutils::fake_secrets::{FAKE_ACCESS_TOKEN_A, FAKE_API_KEY_A};
use wiremock::matchers::{method, path};
use wiremock::{Mock, MockServer, ResponseTemplate};

const CREDENTIALS_FILE: &str = ".config/snouty/credentials.toml";

struct Finished {
    status: ExitStatus,
    stdout: String,
    stderr: String,
}

/// Runs `snouty login --tenant oauth-tenant --oauth --base-url <tenant>`
/// without a terminal, under `home`, and completes the sign-in at `tenant`.
fn run_without_a_terminal(
    rt: &tokio::runtime::Runtime,
    tenant: &MockServer,
    home: &Path,
) -> Finished {
    let no_opener = tempfile::TempDir::new().expect("an empty PATH directory");
    let stderr_file = home.join("stderr.txt");
    let mut child = Command::new(env!("CARGO_BIN_EXE_snouty"))
        .args(["login", "--tenant", "oauth-tenant", "--oauth", "--base-url"])
        .arg(tenant.uri())
        .env_clear()
        .envs(support::ca_env())
        .env("HOME", home)
        .env("PATH", no_opener.path())
        .env("SNOUTY_DISABLE_KEYCHAIN_CREDENTIAL_STORAGE", "1")
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(std::fs::File::create(&stderr_file).expect("create the stderr file"))
        .spawn()
        .expect("spawn snouty login");

    // Login prints this line after the tenant answers its login request, so
    // `complete_oauth_callback` can read that request.
    let mut stdout = BufReader::new(child.stdout.take().unwrap());
    let mut seen = String::new();
    while !seen.contains("Waiting for you to complete sign-in") {
        if stdout.read_line(&mut seen).expect("read stdout") == 0 {
            let stderr = std::fs::read_to_string(&stderr_file).unwrap_or_default();
            panic!("login stopped before the sign-in:\n{seen}\n{stderr}");
        }
    }
    support::complete_oauth_callback(rt, tenant);

    stdout.read_to_string(&mut seen).expect("read stdout");
    let status = child.wait().expect("wait for snouty login");
    Finished {
        status,
        stdout: seen,
        stderr: std::fs::read_to_string(&stderr_file).expect("read stderr"),
    }
}

fn runtime() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("a tokio runtime")
}

fn home_with_api_key() -> tempfile::TempDir {
    let home = tempfile::TempDir::new().expect("temp HOME");
    let credentials_file = home.path().join(CREDENTIALS_FILE);
    std::fs::create_dir_all(credentials_file.parent().unwrap()).unwrap();
    std::fs::write(&credentials_file, api_key_credentials(FAKE_API_KEY_A)).unwrap();
    home
}

fn registry() -> serde_json::Value {
    json!({"auth": "antithesis", "registry_url": "registry.oauth-tenant.antithesis.com"})
}

/// Without a terminal, `--oauth` signs in with single sign-on, and replaces a
/// stored API key without a question.
#[test]
fn the_oauth_flag_signs_in_without_a_terminal() {
    let rt = runtime();
    let tenant = support::start_oauth_tenant(&rt, registry());
    let home = home_with_api_key();

    let Finished {
        status,
        stdout,
        stderr,
    } = run_without_a_terminal(&rt, &tenant, home.path());

    assert!(status.success(), "login failed:\n{stdout}\n{stderr}");
    let credentials =
        std::fs::read_to_string(home.path().join(CREDENTIALS_FILE)).expect("read credentials");
    assert!(
        credentials.contains(&format!(r#"antithesis_token = "{FAKE_ACCESS_TOKEN_A}""#)),
        "the credentials file does not hold the issued access token"
    );
    assert!(!credentials.contains(FAKE_API_KEY_A), "the API key is kept");
}

/// When the tenant rejects the new token, login keeps the stored credential
/// and suggests `--oauth` again, at the same --base-url.
#[test]
fn the_oauth_flag_suggests_itself_when_the_tenant_rejects_the_token() {
    let rt = runtime();
    let tenant = support::start_oauth_tenant(&rt, registry());
    rt.block_on(
        Mock::given(method("GET"))
            .and(path("/api/version"))
            .respond_with(ResponseTemplate::new(401))
            .with_priority(1)
            .mount(&tenant),
    );
    let home = home_with_api_key();

    let Finished { status, stderr, .. } = run_without_a_terminal(&rt, &tenant, home.path());

    assert!(!status.success(), "{stderr}");
    assert!(
        stderr.contains(&format!(
            "run `snouty login --tenant oauth-tenant --base-url {} --oauth` again",
            tenant.uri()
        )),
        "{stderr}"
    );
    assert_eq!(
        std::fs::read_to_string(home.path().join(CREDENTIALS_FILE)).expect("read credentials"),
        api_key_credentials(FAKE_API_KEY_A)
    );
}
