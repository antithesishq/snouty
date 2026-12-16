use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream, ToSocketAddrs};
use std::process::{Child, Command, Stdio};
use std::thread::{self, JoinHandle};
use std::time::Duration;

#[cfg(test)]
pub mod auth;
pub mod fake_secrets;

use crate::container::{ContainerRuntime, DockerRuntime, PodmanRuntime, docker_is_podman};
pub use crate::env::TEST_SECOND_MS_VAR_NAME;

/// A reqwest client with default settings.
pub fn test_client() -> reqwest::Client {
    crate::api::client_builder().build().unwrap()
}

/// A GET from `test_client`, in place of the disallowed `reqwest::get`.
pub async fn http_get(url: impl reqwest::IntoUrl) -> reqwest::Result<reqwest::Response> {
    test_client().get(url).send().await
}

/// Return all container runtimes that are actually usable on this machine.
/// Skips `docker` if it is actually podman in disguise.
pub fn available_runtimes() -> Vec<Box<dyn ContainerRuntime>> {
    // A pure test-harness knob (selects podman vs docker), never a setting.
    let requested = std::env::var("SNOUTY_TEST_RUNTIME").ok();
    let mut runtimes: Vec<Box<dyn ContainerRuntime>> = Vec::new();
    let want_podman = requested.as_deref().is_none_or(|r| r == "podman");
    let want_docker = requested.as_deref().is_none_or(|r| r == "docker");

    if want_podman
        && Command::new("podman")
            .arg("info")
            .output()
            .is_ok_and(|o| o.status.success())
    {
        runtimes.push(Box::new(PodmanRuntime::new("podman")));
    }
    if want_docker
        && Command::new("docker")
            .arg("info")
            .output()
            .is_ok_and(|o| o.status.success())
        && !docker_is_podman()
    {
        runtimes.push(Box::new(DockerRuntime::new("docker")));
    }
    runtimes
}

/// A `credentials.toml` that holds `api_key` in `[default]`.
pub fn api_key_credentials(api_key: &str) -> String {
    format!("[default]\ntype = \"ApiKey\"\napi_key = \"{api_key}\"\n")
}

/// A `credentials.toml` that holds a username and [`fake_secrets::FAKE_PASSWORD`]
/// in `[default]`, as an older snouty stored them.
pub fn password_credentials() -> String {
    format!(
        "[default]\ntype = \"Password\"\nusername = \"puser\"\npassword = \"{}\"\n",
        fake_secrets::FAKE_PASSWORD
    )
}

/// A `credentials.toml` that holds [`fake_secrets::FAKE_ACCESS_TOKEN_A`] and
/// `refresh_token` in `[default]`.
pub fn oauth_credentials(refresh_token: Option<&str>) -> String {
    let refresh_line =
        refresh_token.map_or_default(|token| format!("refresh_token = \"{token}\"\n"));
    format!(
        "[default]\ntype = \"OAuth\"\nantithesis_token = \"{}\"\n{refresh_line}",
        fake_secrets::FAKE_ACCESS_TOKEN_A
    )
}

/// The `credentials.toml` line that stores `api_key`.
pub fn api_key_line(api_key: &str) -> String {
    format!(r#"api_key = "{api_key}""#)
}

/// Points tests at a registry the environment already runs, instead of each one
/// starting its own (see `scripts/setup-test-images.sh`, which CI runs).
///
/// The value is a `host:port`, and the host has to be `127.0.0.1` or
/// `localhost`: snouty only disables TLS verification for those, so a registry
/// reached any other way fails the push (see `ContainerRuntime::image_push`).
pub const TEST_REGISTRY_VAR: &str = "SNOUTY_TEST_REGISTRY";

struct OwnedRegistry {
    child: Child,
    runtime: String,
    container_name: String,
    /// The container's stderr, kept so a start failure can say why.
    log: tempfile::NamedTempFile,
}

pub struct OCIRegistry {
    host_port: String,
    /// The container this handle started, or `None` when the registry came from
    /// [`TEST_REGISTRY_VAR`] — someone else's to stop.
    owned: Option<OwnedRegistry>,
}

impl OCIRegistry {
    /// A registry to push test images to: the one [`TEST_REGISTRY_VAR`] names,
    /// or a fresh container. Returns `None` when neither is usable.
    pub fn start(runtime: &dyn ContainerRuntime) -> Option<Self> {
        if let Some(host_port) = std::env::var(TEST_REGISTRY_VAR)
            .ok()
            .filter(|v| !v.is_empty())
        {
            // A configured-but-dead registry is a broken environment, not a
            // reason to quietly start a second one: fall through to skip_or_fail
            // so CI fails loudly on its own setup.
            if registry_v2_ping_addr(&host_port) {
                return Some(Self {
                    host_port,
                    owned: None,
                });
            }
            skip_or_fail(&format!(
                "{TEST_REGISTRY_VAR} is set to {host_port} but nothing answers /v2/ there"
            ));
            return None;
        }

        Self::start_container(runtime, None)
    }

    /// A fresh registry container that takes HTTP basic auth for every
    /// request. `htpasswd` is one `user:bcrypt-hash` line. It never uses the
    /// [`TEST_REGISTRY_VAR`] registry, which takes no auth. Returns `None` when
    /// the container cannot start.
    pub fn start_with_basic_auth(runtime: &dyn ContainerRuntime, htpasswd: &str) -> Option<Self> {
        Self::start_container(runtime, Some(htpasswd))
    }

    fn start_container(runtime: &dyn ContainerRuntime, htpasswd: Option<&str>) -> Option<Self> {
        if !runtime_supports_linux_registry_image(runtime.name()) {
            eprintln!(
                "skipping: OCI registry image requires Linux containers for {}",
                runtime.name()
            );
            return None;
        }
        if let Err(reason) = ensure_registry_image_available(runtime.name()) {
            skip_or_fail(&format!(
                "OCI registry image could not be pulled with {}: {reason}",
                runtime.name()
            ));
            return None;
        }

        let container_name = format!(
            "snouty-test-registry-{}-{}",
            std::process::id(),
            next_registry_nonce()
        );
        let runtime_name = runtime.name().to_owned();
        let log = tempfile::NamedTempFile::new().expect("create OCI registry log file");

        // Let the engine pick the host port. Asking the kernel for a free port
        // first and publishing it by number leaves a window where another test
        // takes it before the engine binds. The host port is empty, not 0,
        // because podman 4 rejects port 0.
        let mut command = Command::new(&runtime_name);
        command.args([
            "run",
            "--rm",
            "-p",
            "127.0.0.1::5000",
            "--name",
            &container_name,
        ]);
        if let Some(htpasswd) = htpasswd {
            // The image reads htpasswd only from a file. Writing it in the
            // container avoids a bind mount, which a podman machine only
            // supports for some host directories.
            command
                .args(["-e", &format!("HTPASSWD={htpasswd}")])
                .args(["-e", "REGISTRY_AUTH=htpasswd"])
                .args(["-e", "REGISTRY_AUTH_HTPASSWD_REALM=snouty-test"])
                .args(["-e", "REGISTRY_AUTH_HTPASSWD_PATH=/tmp/htpasswd"])
                .args(["--entrypoint", "/bin/sh", "registry:2", "-c"])
                .arg(
                    r#"printf '%s\n' "$HTPASSWD" > /tmp/htpasswd && exec registry serve /etc/docker/registry/config.yml"#,
                );
        } else {
            command.arg("registry:2");
        }
        let child = command
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::from(
                log.reopen().expect("reopen OCI registry log file"),
            ))
            .spawn()
            .unwrap_or_else(|e| {
                panic!("failed to start OCI registry with {}: {e}", runtime.name())
            });

        let mut registry = Self {
            host_port: String::new(),
            owned: Some(OwnedRegistry {
                child,
                runtime: runtime_name,
                container_name,
                log,
            }),
        };
        // A registry that takes auth answers `/v2/` without auth with 401.
        let ready_status = if htpasswd.is_some() { 401 } else { 200 };
        match registry.wait_until_ready(ready_status) {
            Ok(host_port) => {
                registry.host_port = host_port;
                Some(registry)
            }
            Err(reason) => {
                registry.cleanup_container();
                skip_or_fail(&format!(
                    "OCI registry could not start with {}: {reason}",
                    runtime.name()
                ));
                None
            }
        }
    }

    pub fn host_port(&self) -> String {
        self.host_port.clone()
    }

    /// Whether the registry serves `digest` under `repo`. Asked over plain
    /// HTTP, because `manifest inspect` answers differently per runtime.
    pub fn serves_digest(&self, repo: &str, digest: &str) -> bool {
        registry_v2_get_status(&self.host_port, &format!("/v2/{repo}/manifests/{digest}"))
            == Some(200)
    }

    /// Wait for the container to publish its port and answer `/v2/` with
    /// `ready_status`, returning the `host:port` it landed on. `Err` carries
    /// what the container said, so a failure to start explains itself.
    fn wait_until_ready(&mut self, ready_status: u16) -> Result<String, String> {
        let owned = self
            .owned
            .as_mut()
            .expect("wait_until_ready is only for a container this handle started");
        let mut host_port = None;
        for _ in 0..200 {
            if host_port.is_none() {
                host_port = published_host_port(&owned.runtime, &owned.container_name);
            }
            if let Some(addr) = &host_port
                && registry_v2_get_status(addr, "/v2/") == Some(ready_status)
            {
                return Ok(addr.clone());
            }
            if owned
                .child
                .try_wait()
                .expect("failed to poll OCI registry child process")
                .is_some()
            {
                return Err(container_log_tail(&owned.log));
            }
            thread::sleep(Duration::from_millis(100));
        }
        Err(format!(
            "timed out waiting for the registry to answer{}: {}",
            host_port.map_or_else(
                || " (it never published a port)".to_string(),
                |a| format!(" on {a}")
            ),
            container_log_tail(&owned.log)
        ))
    }

    fn cleanup_container(&self) {
        let Some(owned) = &self.owned else {
            return;
        };
        let _ = Command::new(&owned.runtime)
            .args(["rm", "-f", &owned.container_name])
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status();
    }
}

impl Drop for OCIRegistry {
    fn drop(&mut self) {
        // A registry from TEST_REGISTRY_VAR outlives every test that used it.
        let Some(owned) = &mut self.owned else {
            return;
        };
        if owned.child.try_wait().ok().flatten().is_none() {
            let _ = owned.child.kill();
        }
        let _ = owned.child.wait();
        self.cleanup_container();
    }
}

/// Distinguishes registries started by the same process, since one test can
/// start several (one per container runtime).
fn next_registry_nonce() -> u32 {
    static NONCE: std::sync::atomic::AtomicU32 = std::sync::atomic::AtomicU32::new(0);
    NONCE.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
}

/// The `host:port` the engine published the registry's port 5000 on, once the
/// container is running.
fn published_host_port(runtime: &str, container_name: &str) -> Option<String> {
    let output = Command::new(runtime)
        .args(["port", container_name, "5000/tcp"])
        .output()
        .ok()?;
    if !output.status.success() {
        return None;
    }
    // Both engines answer `127.0.0.1:49154`, one mapping per line.
    String::from_utf8_lossy(&output.stdout)
        .lines()
        .map(str::trim)
        .find(|line| line.starts_with("127.0.0.1:"))
        .map(str::to_string)
}

/// The last thing the registry container wrote, for a start-failure message.
fn container_log_tail(log: &tempfile::NamedTempFile) -> String {
    const MAX_TAIL: usize = 400;
    let Ok(contents) = std::fs::read_to_string(log.path()) else {
        return "no container output".to_string();
    };
    let tail: String = contents
        .lines()
        .rev()
        .take(3)
        .collect::<Vec<_>>()
        .into_iter()
        .rev()
        .collect::<Vec<_>>()
        .join("; ");
    if tail.trim().is_empty() {
        return "no container output".to_string();
    }
    tail.chars().take(MAX_TAIL).collect()
}

#[derive(Clone, Copy)]
pub struct MockAnswer {
    pub status: u16,
    pub body: &'static str,
}

/// A backend for `snouty login`. The default reports release 67.0, which
/// serves the registry endpoint, and answers it with 404.
#[derive(Clone, Copy)]
pub struct LoginBackend {
    /// The body of `GET /auth/cli/config`, and of every request that has no
    /// other answer.
    pub oauth_config: &'static str,
    /// The answer of `GET /api/version`.
    pub version: MockAnswer,
    /// The answer of `GET /api/v0/registry`.
    pub registry: MockAnswer,
}

impl Default for LoginBackend {
    fn default() -> Self {
        Self {
            oauth_config: r#"{"port_strategy":"disabled"}"#,
            version: MockAnswer {
                status: 200,
                body: MOCK_VERSION_BODY,
            },
            registry: MockAnswer {
                status: 404,
                body: MOCK_BARE_404_BODY,
            },
        }
    }
}

impl LoginBackend {
    /// Start the backend, and return its base URL. The listener thread
    /// leaks, and lives until the test process exits.
    pub fn spawn(self) -> String {
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind the mock backend");
        let addr = listener.local_addr().expect("mock backend address");
        thread::spawn(move || {
            for mut stream in listener.incoming().flatten() {
                let Some(request) = mock_read_request(&mut stream) else {
                    continue;
                };
                let MockAnswer { status, body } = if request.starts_with("GET /api/version ") {
                    self.version
                } else if request.starts_with("GET /api/v0/registry ") {
                    self.registry
                } else {
                    MockAnswer {
                        status: 200,
                        body: self.oauth_config,
                    }
                };
                let response = format!(
                    "HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                );
                let _ = stream.write_all(response.as_bytes());
            }
        });
        format!("http://{addr}")
    }
}

/// A repo prefix unique to this call, so tests that share one registry — every
/// test does when [`TEST_REGISTRY_VAR`] is set — never push to the same repo.
/// That matters beyond hygiene: `pin_images` skips the push when an image that
/// the compose file names at its push destination is already served, so a
/// shared repo could stop exercising the push path. Include the runtime in
/// `label` when a test loops over engines.
pub fn unique_image_prefix(label: &str) -> String {
    format!(
        "snouty-test-{label}-{}-{}",
        std::process::id(),
        next_registry_nonce()
    )
}

/// Removes images that a test built, pushed or pulled, except on CI.
///
/// The engine tests run in parallel and share one local image store. In
/// podman, removing an image while another process runs `podman build` can
/// fail that build in its cache check with "getting top layer info: layer not
/// known" (issue #136). So no test removes an image while the others run: on
/// CI, whose runner is thrown away after the job, nothing is removed. Locally
/// the images are removed, so that a developer's store does not fill up, and a
/// build can still fail in that race.
pub fn remove_test_images(runtime: &str, images: &[&str]) {
    if is_ci() {
        return;
    }
    // One image at a time, so that a name that is gone does not keep the
    // others.
    for image in images {
        let _ = Command::new(runtime).args(["rmi", "-f", image]).output();
    }
}

/// Returns `true` when running inside GitHub Actions (or any CI that sets `CI=true`).
pub fn is_ci() -> bool {
    std::env::var("CI").is_ok_and(|v| v == "true" || v == "1")
}

/// In CI this panics so silent skips don't hide missing test coverage.
/// Locally it prints a message and returns so the test can exit early.
#[track_caller]
pub fn skip_or_fail(msg: &str) {
    assert!(!is_ci(), "{msg}");
    eprintln!("skipping: {msg}");
}

/// Check whether Docker Compose v2 is available (the standalone
/// `docker-compose` binary or the `docker compose` CLI plugin).
pub fn has_compose() -> bool {
    crate::compose::DockerCompose::probe().is_ok()
}

/// Writes an executable `#!/bin/sh` script with `body` to `path`.
#[cfg(unix)]
pub fn write_script(path: &std::path::Path, body: &str) {
    use std::os::unix::fs::PermissionsExt;
    std::fs::write(path, format!("#!/bin/sh\n{body}")).unwrap();
    std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o755)).unwrap();
}

/// Return available runtimes, or skip/fail if none are found.
/// Convenience wrapper for tests that require at least one runtime.
#[track_caller]
pub fn require_runtimes() -> Vec<Box<dyn ContainerRuntime>> {
    let runtimes = available_runtimes();
    if runtimes.is_empty() {
        skip_or_fail("no container runtime available");
    }
    runtimes
}

/// Return available runtimes that have compose support, or skip/fail if none.
#[track_caller]
pub fn require_runtimes_with_compose() -> Vec<Box<dyn ContainerRuntime>> {
    let runtimes = require_runtimes();
    if !has_compose() {
        skip_or_fail("docker-compose (Docker Compose v2) is not available");
    }
    runtimes
}

/// Whether an OCI registry answers `/v2/` at `addr` (a `host:port`).
fn registry_v2_ping_addr(addr: &str) -> bool {
    registry_v2_get_status(addr, "/v2/") == Some(200)
}

/// The status code the registry answers for `path`, or `None` when the request
/// itself fails. Accepts every manifest media type, so a manifest list counts.
fn registry_v2_get_status(addr: &str, path: &str) -> Option<u16> {
    // A silent or half-open registry must fail the caller, not hang the run.
    let limit = Duration::from_secs(10);
    // `localhost` can resolve to both `[::1]` and `127.0.0.1` while the
    // registry listens on one of them, so try every address.
    let mut stream = addr
        .to_socket_addrs()
        .ok()?
        .find_map(|socket| TcpStream::connect_timeout(&socket, limit).ok())?;
    stream.set_read_timeout(Some(limit)).ok()?;
    stream.set_write_timeout(Some(limit)).ok()?;

    let request = format!(
        "GET {path} HTTP/1.1\r\n\
         Host: {addr}\r\n\
         Accept: application/vnd.oci.image.index.v1+json, \
         application/vnd.oci.image.manifest.v1+json, \
         application/vnd.docker.distribution.manifest.list.v2+json, \
         application/vnd.docker.distribution.manifest.v2+json\r\n\
         Connection: close\r\n\r\n"
    );
    std::io::Write::write_all(&mut stream, request.as_bytes()).ok()?;

    let mut response = String::new();
    std::io::Read::read_to_string(&mut stream, &mut response).ok()?;
    response.split_whitespace().nth(1)?.parse().ok()
}

fn runtime_supports_linux_registry_image(runtime: &str) -> bool {
    if !runtime.ends_with("docker") {
        return true;
    }

    let Ok(output) = Command::new(runtime)
        .args(["info", "--format", "{{.OSType}}"])
        .output()
    else {
        return true;
    };
    if !output.status.success() {
        return true;
    }

    docker_info_supports_linux_registry(&String::from_utf8_lossy(&output.stdout))
}

fn docker_info_supports_linux_registry(stdout: &str) -> bool {
    let os_type = stdout.trim();
    os_type.is_empty() || os_type.eq_ignore_ascii_case("linux")
}

/// How many times to try pulling the registry image before giving up.
const REGISTRY_PULL_ATTEMPTS: u32 = 3;

/// Pause between pull attempts, giving a saturated network proxy or a
/// rate-limiting registry a moment to recover.
const REGISTRY_PULL_RETRY_DELAY: Duration = Duration::from_secs(1);

/// Pull `registry:2` unless it is already in the local store, retrying a failed
/// pull before giving up.
///
/// A pull asks Docker Hub for the manifest even when the image is local, and
/// every registry-backed test starts a registry, so pulling each time runs into
/// Docker Hub's rate limit for anonymous pulls.
///
/// One attempt is enough on a healthy machine, but on the macOS podman runner
/// the pull crosses the VM's network proxy and intermittently fails outright,
/// which fails every registry-backed test in the run at once. Retrying turns a
/// transient blip into a slower success.
///
/// Returns the last failure's own words on `Err`, so the skip explains what went
/// wrong rather than only that something did.
fn ensure_registry_image_available(runtime: &str) -> Result<(), String> {
    let local = Command::new(runtime)
        .args(["image", "inspect", "registry:2"])
        .stdin(Stdio::null())
        .output()
        .is_ok_and(|output| output.status.success());
    if local {
        return Ok(());
    }
    let mut last_failure = String::new();
    for attempt in 1..=REGISTRY_PULL_ATTEMPTS {
        if attempt > 1 {
            thread::sleep(REGISTRY_PULL_RETRY_DELAY);
        }
        last_failure = match Command::new(runtime)
            .args(["pull", "registry:2"])
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .output()
        {
            Ok(output) if output.status.success() => return Ok(()),
            Ok(output) => describe_pull_failure(&output),
            // The runtime binary itself is missing or unrunnable; retrying will
            // not change that, so report it immediately.
            Err(err) => return Err(format!("could not run `{runtime} pull`: {err}")),
        };
        eprintln!(
            "registry image pull attempt {attempt}/{REGISTRY_PULL_ATTEMPTS} failed: {last_failure}"
        );
    }
    Err(last_failure)
}

/// A failed pull reduced to one line: the runtime's last word on stderr plus the
/// exit status. Truncated because a pull failure can carry a wall of progress
/// output, and this ends up inside a one-line skip message.
fn describe_pull_failure(output: &std::process::Output) -> String {
    const MAX_DETAIL: usize = 200;
    let stderr = String::from_utf8_lossy(&output.stderr);
    let detail = stderr
        .lines()
        .rev()
        .find(|line| !line.trim().is_empty())
        .unwrap_or("no stderr output")
        .trim();
    let truncated: String = detail.chars().take(MAX_DETAIL).collect();
    let ellipsis = if truncated.chars().count() < detail.chars().count() {
        "…"
    } else {
        ""
    };
    format!("{} ({})", truncated + ellipsis, output.status)
}

pub fn filtered_path_without_binary(binary: &str) -> Option<String> {
    let path = std::env::var_os("PATH")?;
    let filtered = std::env::split_paths(&path)
        .filter(|dir| !dir.join(binary).is_file())
        .collect::<Vec<_>>();
    std::env::join_paths(filtered)
        .ok()
        .map(|p| p.to_string_lossy().into_owned())
}

/// A mock Antithesis API server for development and testing.
///
/// Handles:
/// - `GET  /api/version` — API version v1, tenant release 67.0
/// - `GET  /api/v0/runs` — paginated run listing
/// - `GET  /api/v0/runs/{run_id}` — run detail (keyed by run id; 404 unknown)
/// - `GET  /api/v0/runs/{run_id}/{properties,logs,build_logs}` — nested
///   run resources (404 for an unknown run id, like the real API)
/// - `POST /api/v1/launch/{launcher_name}` — returns a mock launch response
/// - `POST /api/v0/runs/{run_id}/cancel` — 200 for an in-progress run, 409
///   for any other known run, 404 for an unknown run
/// - `GET  /api/v0/usage` — paginated usage entries
/// - `GET  /api/v0/usage/{run_id}` — one usage entry (404 for any other run)
/// - `GET  /api/v0/registry` — the `antithesis` registry of the tenant
///   `testtenant`
/// - `GET  /auth/cli/config` — `{"port_strategy":"disabled"}`
/// - `POST /auth/cli/refresh` — [`fake_secrets::FAKE_ACCESS_TOKEN_B`]
/// - `GET  /github-actions/token` — the GitHub Actions OIDC token endpoint:
///   [`fake_secrets::FAKE_OIDC_TOKEN`] for the `antithesis` audience
///
/// Every route but the OAuth routes (`/auth/cli/`) requires the bearer token.
/// The OAuth routes take none, as on the real server. The GitHub Actions
/// route takes [`fake_secrets::FAKE_OIDC_REQUEST_TOKEN`] instead, and no
/// User-Agent.
pub struct MockApiServer {
    url: String,
    handle: Option<JoinHandle<()>>,
}

impl MockApiServer {
    /// Start a mock server with sample run data (two runs, paginated).
    pub fn start() -> Self {
        Self::start_inner(false)
    }

    /// Start a mock server with no runs.
    pub fn start_empty() -> Self {
        Self::start_inner(true)
    }

    /// Return the base URL of the mock server (e.g. `http://127.0.0.1:12345`).
    pub fn url(&self) -> &str {
        &self.url
    }

    /// Return the token the server expects in Authorization headers.
    pub fn token(&self) -> &str {
        fake_secrets::FAKE_API_KEY_B
    }

    /// Block until the server thread stops.
    pub fn wait(mut self) {
        if let Some(handle) = self.handle.take() {
            let _ = handle.join();
        }
    }

    fn start_inner(empty: bool) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let url = format!("http://{addr}");

        let handle = thread::spawn(move || {
            for mut stream in listener.incoming().flatten() {
                let Some(request) = mock_read_request(&mut stream) else {
                    continue;
                };

                let (method, path) = mock_parse_request_line(&request);
                // The GitHub Actions route stands for GitHub's server, which
                // does not require a User-Agent.
                let github_actions = path.starts_with(MOCK_GITHUB_ACTIONS_TOKEN_PATH);
                let bearer_token = if github_actions {
                    Some(fake_secrets::FAKE_OIDC_REQUEST_TOKEN)
                } else if path.starts_with("/auth/cli/") {
                    None
                } else {
                    Some(fake_secrets::FAKE_API_KEY_B)
                };
                let (status, body, content_type, cache_control) =
                    if !github_actions && !mock_check_user_agent(&request) {
                        (
                            400,
                            r#"{"message":"Missing User-Agent header."}"#.to_string(),
                            "application/json",
                            NO_CACHE_CACHE_CONTROL,
                        )
                    } else if bearer_token.is_some_and(|token| !mock_check_auth(&request, token)) {
                        if github_actions {
                            (
                                401,
                                r#"{"message":"Invalid or expired bearer token."}"#.to_string(),
                                "application/json",
                                NO_CACHE_CACHE_CONTROL,
                            )
                        } else {
                            // An Antithesis tenant answers any rejected
                            // credential with an empty 403.
                            (403, String::new(), "text/plain", NO_CACHE_CACHE_CONTROL)
                        }
                    } else {
                        let req_body = mock_request_body(&request);
                        mock_route(&method, &path, req_body, empty)
                    };

                let response = format!(
                    "HTTP/1.1 {} OK\r\nContent-Type: {}\r\nCache-Control: {}\r\nConnection: close\r\nContent-Length: {}\r\n\r\n{}",
                    status,
                    content_type,
                    cache_control,
                    body.len(),
                    body
                );
                let _ = stream.write_all(response.as_bytes());
            }
        });

        Self {
            url,
            handle: Some(handle),
        }
    }
}

/// The `Cache-Control` the real API sends on a cacheable read (observed on
/// tenant release 61). The response cache admits nothing without such a
/// header.
pub const CACHEABLE_CACHE_CONTROL: &str = "private, max-age=3600";

/// The `Cache-Control` the real API sends on everything else — writes,
/// listings, errors (same observation).
const NO_CACHE_CACHE_CONTROL: &str = "no-cache";

const MOCK_GITHUB_ACTIONS_TOKEN_PATH: &str = "/github-actions/token";

/// Read one HTTP request off the socket: headers, then as many body bytes as
/// Content-Length declares. A single `read` is not enough — the client may
/// deliver a POST's headers and body in separate packets, and routing on a
/// truncated body would be racy.
fn mock_read_request(stream: &mut TcpStream) -> Option<String> {
    let mut buf = Vec::new();
    let mut chunk = [0u8; 8192];
    loop {
        let n = stream.read(&mut chunk).ok()?;
        if n == 0 {
            break;
        }
        buf.extend_from_slice(&chunk[..n]);
        if let Some(header_end) = mock_find_header_end(&buf) {
            let headers = String::from_utf8_lossy(&buf[..header_end]);
            let content_length = headers
                .lines()
                .filter_map(|line| line.split_once(':'))
                .find(|(name, _)| name.trim().eq_ignore_ascii_case("content-length"))
                .and_then(|(_, value)| value.trim().parse::<usize>().ok())
                .unwrap_or(0);
            if buf.len() >= header_end + content_length {
                break;
            }
        }
    }
    if buf.is_empty() {
        return None;
    }
    Some(String::from_utf8_lossy(&buf).into_owned())
}

/// Byte offset just past the `\r\n\r\n` header terminator, if present.
fn mock_find_header_end(buf: &[u8]) -> Option<usize> {
    buf.windows(4)
        .position(|w| w == b"\r\n\r\n")
        .map(|pos| pos + 4)
}

/// The request body: everything after the blank line separating the headers.
fn mock_request_body(request: &str) -> &str {
    match request.split_once("\r\n\r\n") {
        Some((_, body)) => body,
        None => "",
    }
}

fn mock_check_auth(request: &str, expected_token: &str) -> bool {
    let expected = format!("Bearer {expected_token}");
    request.lines().any(|line| {
        let line = line.trim();
        line.strip_prefix("Authorization:")
            .or_else(|| line.strip_prefix("authorization:"))
            .is_some_and(|val| val.trim() == expected)
    })
}

fn mock_check_user_agent(request: &str) -> bool {
    request.lines().any(|line| {
        let Some((name, value)) = line.split_once(':') else {
            return false;
        };
        name.eq_ignore_ascii_case("user-agent") && !value.trim().is_empty()
    })
}

/// Parse the first line of an HTTP request into (method, path).
fn mock_parse_request_line(request: &str) -> (String, String) {
    let first_line = request.lines().next().unwrap_or("");
    let mut parts = first_line.split_whitespace();
    let method = parts.next().unwrap_or("").to_string();
    let path = parts.next().unwrap_or("").to_string();
    (method, path)
}

/// Each route states its own `Cache-Control`, mirroring the real API
/// (observed on the antithesis-orbitinghail tenant, release 67.0): a
/// terminal run's detail and logs, and a finished build's logs, carry
/// [`CACHEABLE_CACHE_CONTROL`]. A live run's detail and logs, properties,
/// the run list, errors, and everything else carry `no-cache`.
fn mock_route(
    method: &str,
    path: &str,
    req_body: &str,
    empty: bool,
) -> (u16, String, &'static str, &'static str) {
    // Split path and query string
    let (path_part, query) = match path.split_once('?') {
        Some((p, q)) => (p, Some(q)),
        None => (path, None),
    };

    let json = "application/json";
    let ndjson = "application/x-ndjson";

    match (method, path_part) {
        ("GET", "/api/version") => (
            200,
            MOCK_VERSION_BODY.to_string(),
            json,
            NO_CACHE_CACHE_CONTROL,
        ),
        ("GET", "/api/v0/registry") => (
            200,
            r#"{"auth":"antithesis","registry_url":"registry.testtenant.antithesis.com"}"#
                .to_string(),
            json,
            NO_CACHE_CACHE_CONTROL,
        ),
        ("GET", "/auth/cli/config") => (
            200,
            r#"{"port_strategy":"disabled"}"#.to_string(),
            json,
            NO_CACHE_CACHE_CONTROL,
        ),
        ("GET", MOCK_GITHUB_ACTIONS_TOKEN_PATH)
            if mock_query_param(query, "audience").as_deref() == Some("antithesis") =>
        {
            (
                200,
                serde_json::json!({"count": 1, "value": fake_secrets::FAKE_OIDC_TOKEN}).to_string(),
                json,
                NO_CACHE_CACHE_CONTROL,
            )
        }
        // The real route takes the refresh token as a bearer token; the mock
        // takes any, and always mints the same access token.
        ("POST", "/auth/cli/refresh") => (
            200,
            format!(
                r#"{{"antithesis_token":"{}"}}"#,
                fake_secrets::FAKE_ACCESS_TOKEN_B
            ),
            json,
            NO_CACHE_CACHE_CONTROL,
        ),
        ("GET", "/api/v0/runs") => {
            let (s, b) = mock_route_list_runs(query, empty);
            (s, b, json, NO_CACHE_CACHE_CONTROL)
        }
        ("GET", "/api/v0/usage") => (
            200,
            mock_route_list_usage(query, empty),
            json,
            NO_CACHE_CACHE_CONTROL,
        ),
        ("GET", p) if p.starts_with("/api/v0/usage/") => {
            let run_id = &p["/api/v0/usage/".len()..];
            let (s, b) = match MOCK_USAGE.iter().find(|(id, ..)| *id == run_id) {
                Some(entry) => (200, mock_usage_json(entry).to_string()),
                None => (404, MOCK_BARE_404_BODY.to_string()),
            };
            (s, b, json, NO_CACHE_CACHE_CONTROL)
        }
        ("GET", p) if p.starts_with("/api/v0/runs/") => {
            let rest = &p["/api/v0/runs/".len()..];
            // Every mock run's build has finished, so its build logs are
            // always cacheable.
            let (s, b, ct, cacheable) = if let Some(run_id) = rest.strip_suffix("/build_logs") {
                let (s, b) = mock_route_get_run_build_logs(run_id);
                (s, b, ndjson, true)
            } else if let Some(run_id) = rest.strip_suffix("/logs") {
                // The gallery observes a 404 for hash 0, vtime 999999.0 on
                // orbitinghail release 62.1.
                if mock_query_param(query, "input_hash").as_deref() == Some("0")
                    && mock_query_param(query, "vtime").as_deref() == Some("999999.0")
                {
                    return (404, MOCK_BARE_404_BODY.into(), json, NO_CACHE_CACHE_CONTROL);
                }
                let (s, b) = mock_route_get_run_logs(run_id);
                (s, b, ndjson, mock_run_terminal(run_id))
            } else if let Some(run_id) = rest.strip_suffix("/coverage/locations") {
                let (s, b) = mock_route_coverage_locations(run_id, query);
                (s, b, if s == 200 { ndjson } else { json }, false)
            } else if let Some(run_id) = rest.strip_suffix("/coverage") {
                let (s, b) = mock_route_run_coverage(run_id, query);
                (s, b, if s == 200 { ndjson } else { json }, false)
            } else if let Some(run_id) = rest.strip_suffix("/modules") {
                let (s, b) = mock_route_list_run_modules(run_id);
                (s, b, json, false)
            } else if let Some((run_id, module_id)) = rest
                .strip_suffix("/instances")
                .and_then(|rest| rest.split_once("/modules/"))
            {
                let (s, b) = mock_route_list_module_instances(run_id, module_id);
                (s, b, json, false)
            } else if let Some(run_id) = rest.strip_suffix("/properties") {
                let (s, b) = mock_route_list_run_properties(run_id, query);
                (s, b, json, false)
            } else if let Some((run_id, property_id)) = rest.split_once("/properties/") {
                let (s, b) = mock_route_get_run_property(run_id, property_id);
                (s, b, json, false)
            } else {
                let (s, b) = mock_route_get_run(rest);
                (s, b, json, mock_run_terminal(rest))
            };
            let cache_control = if s == 200 && cacheable {
                CACHEABLE_CACHE_CONTROL
            } else {
                NO_CACHE_CACHE_CONTROL
            };
            (s, b, ct, cache_control)
        }
        ("POST", p) if p.starts_with("/api/v0/runs/") => {
            let rest = &p["/api/v0/runs/".len()..];
            if let Some(run_id) = rest.strip_suffix("/events/search") {
                let (s, b, ct) = mock_route_search_events(run_id, req_body);
                (s, b, ct, NO_CACHE_CACHE_CONTROL)
            } else if let Some(run_id) = rest.strip_suffix("/events/search/count") {
                // A count request carries no `limit`, so the search streams
                // every match.
                let (s, b, ct) = mock_route_search_events(run_id, req_body);
                if s == 200 {
                    let body = serde_json::json!({ "count": b.lines().count() }).to_string();
                    (s, body, json, NO_CACHE_CACHE_CONTROL)
                } else {
                    (s, b, ct, NO_CACHE_CACHE_CONTROL)
                }
            } else if let Some(run_id) = rest.strip_suffix("/command") {
                let (s, b) = mock_route_execute_command(run_id, req_body);
                (s, b, ndjson, NO_CACHE_CACHE_CONTROL)
            } else if let Some(run_id) = rest.strip_suffix("/stream") {
                let (s, b) = mock_route_stream_run_status(run_id, req_body);
                let ct = if s == 200 { ndjson } else { json };
                (s, b, ct, NO_CACHE_CACHE_CONTROL)
            } else if let Some(run_id) = rest.strip_suffix("/cancel") {
                let (s, b) = mock_route_cancel_run(run_id);
                (s, b, json, NO_CACHE_CACHE_CONTROL)
            } else {
                (
                    404,
                    r#"{"message":"not found"}"#.to_string(),
                    json,
                    NO_CACHE_CACHE_CONTROL,
                )
            }
        }
        ("POST", p) if p.starts_with("/api/v1/launch/") => {
            let (s, b) = mock_route_launch();
            (s, b, json, NO_CACHE_CACHE_CONTROL)
        }
        _ => (
            404,
            r#"{"message":"not found"}"#.to_string(),
            json,
            NO_CACHE_CACHE_CONTROL,
        ),
    }
}

fn mock_query_param(query: Option<&str>, key: &str) -> Option<String> {
    form_urlencoded::parse(query?.as_bytes())
        .find(|(k, _)| k == key)
        .map(|(_, v)| v.into_owned())
}

// (run_id, status, created_at, launcher, description). An empty description
// stands in for a run with no description (the field is omitted from the JSON).
const MOCK_RUNS: &[(&str, &str, &str, &str, &str)] = &[
    (
        "run-1",
        "completed",
        "2025-03-20T02:00:00Z",
        "nightly",
        "nightly smoke on main",
    ),
    ("run-2", "in_progress", "2025-03-19T14:00:00Z", "debug", ""),
    // A long launcher: piped output must show it whole.
    (
        "run-3",
        "incomplete",
        "2025-03-18T08:00:00Z",
        "nightly recovery (no faults)",
        "",
    ),
];

/// run-3 has no description. It has only the event description that a
/// debugging session sets, and that text has two lines.
const MOCK_RUN_3_PARAMETERS: &str = r#"{"antithesis.event_description":"recovery probe\nafter the restart","antithesis.duration":"30"}"#;

fn mock_route_list_runs(query: Option<&str>, empty: bool) -> (u16, String) {
    if empty {
        return (200, r#"{"data":[],"next_cursor":null}"#.to_string());
    }

    let after = mock_query_param(query, "after");
    let status_filter = mock_query_param(query, "status");
    let launcher_filter = mock_query_param(query, "launcher");
    // As the server does: `created_after` excludes a run created at that
    // time, and `created_before` includes it.
    let time = |key| {
        mock_query_param(query, key)
            .map(|t| t.parse::<jiff::Timestamp>().expect("an RFC 3339 time"))
    };
    let (created_after, created_before) = (time("created_after"), time("created_before"));

    // Determine which runs to consider based on cursor position.
    let start = match after.as_deref() {
        Some("cursor-1") => 1,
        _ => 0,
    };

    let mut runs = Vec::new();
    for &(id, status, created, launcher, description) in &MOCK_RUNS[start..] {
        if let Some(f) = status_filter.as_deref()
            && status != f
        {
            continue;
        }
        if let Some(f) = launcher_filter.as_deref()
            && launcher != f
        {
            continue;
        }
        let created_at = created.parse::<jiff::Timestamp>().unwrap();
        if created_after.is_some_and(|after| created_at <= after)
            || created_before.is_some_and(|before| created_at > before)
        {
            continue;
        }
        let description_field = if description.is_empty() {
            String::new()
        } else {
            format!(r#","description":"{description}""#)
        };
        // run-3 has no description, but carries the event description that a
        // debugging session sets.
        let parameters_field = if id == "run-3" {
            format!(r#","parameters":{MOCK_RUN_3_PARAMETERS}"#)
        } else {
            String::new()
        };
        runs.push(format!(
            r#"{{"run_id":"{id}","status":"{status}","created_at":"{created}","launcher":"{launcher}"{description_field}{parameters_field}}}"#,
        ));
    }

    // Paginate: return one run per page when no filters are active and starting from the beginning.
    let (mut data, next_cursor) =
        if status_filter.is_none() && launcher_filter.is_none() && start == 0 && runs.len() > 1 {
            (vec![runs[0].clone()], Some("cursor-1"))
        } else {
            (runs, None)
        };

    // The real endpoint returns at most `limit` runs per page.
    if let Some(limit) = mock_query_param(query, "limit").and_then(|l| l.parse::<usize>().ok()) {
        data.truncate(limit);
    }

    let data_json = data.join(",");
    let cursor_json = match next_cursor {
        Some(c) => format!("\"{c}\""),
        None => "null".to_string(),
    };
    (
        200,
        format!(r#"{{"data":[{data_json}],"next_cursor":{cursor_json}}}"#),
    )
}

// (run_id, hours, start_time, end_time), newest first. In a timezone of
// UTC+9, usage-1 starts a day later than in UTC, and usage-3 starts a month
// later. In UTC+9, usage-4 starts on 2026-02-27 and ends on 2026-02-28. The
// hours of usage-2 and usage-3 have a sum that is not exact in
// binary.
const MOCK_USAGE: &[(&str, f64, &str, &str)] = &[
    (
        "usage-1",
        10.5,
        "2026-03-02T16:00:00Z",
        "2026-03-02T17:30:00Z",
    ),
    (
        "usage-2",
        2.1,
        "2026-03-01T10:00:00Z",
        "2026-03-01T10:45:00Z",
    ),
    (
        "usage-3",
        1.2,
        "2026-02-28T20:00:00.5Z",
        "2026-02-28T20:15:00Z",
    ),
    (
        "usage-4",
        4.0,
        "2026-02-27T14:30:00Z",
        "2026-02-27T15:30:00Z",
    ),
    (
        "usage-5",
        100.0,
        "2026-01-15T00:00:00Z",
        "2026-01-15T06:00:00Z",
    ),
];

/// Pages of at most 2 entries, so that a period can span two pages. The
/// cursor is the offset of the next page. `start_time` and `end_time` select
/// on the end time of a run, `[start_time, end_time)`, as release 65.3 does.
fn mock_route_list_usage(query: Option<&str>, empty: bool) -> String {
    if empty {
        return r#"{"data":[],"next_cursor":null}"#.to_string();
    }
    let time_param = |key| {
        mock_query_param(query, key)
            .map(|t| t.parse::<jiff::Timestamp>().expect("an RFC 3339 time"))
    };
    let (after, before) = (time_param("start_time"), time_param("end_time"));
    let entries: Vec<_> = MOCK_USAGE
        .iter()
        .filter(|(_, _, _, end)| {
            let end = end.parse::<jiff::Timestamp>().unwrap();
            after.is_none_or(|t| end >= t) && before.is_none_or(|t| end < t)
        })
        .collect();
    let offset: usize = mock_query_param(query, "after").map_or(0, |c| c.parse().unwrap());
    let limit: usize = mock_query_param(query, "limit").map_or(50, |l| l.parse().unwrap());
    let end = entries.len().min(offset + limit.min(2));
    let data: Vec<_> = entries[offset..end]
        .iter()
        .map(|entry| mock_usage_json(entry))
        .collect();
    let next_cursor = (end < entries.len()).then(|| end.to_string());
    serde_json::json!({ "data": data, "next_cursor": next_cursor }).to_string()
}

fn mock_usage_json(
    (run_id, hours, start_time, end_time): &(&str, f64, &str, &str),
) -> serde_json::Value {
    serde_json::json!({
        "run_id": run_id,
        "hours": hours,
        "start_time": start_time,
        "end_time": end_time,
    })
}

/// Run ids that exist on the mock server. Nested endpoints (properties, logs,
/// events, build logs) 404 for any other id, matching the real API and letting
/// run-scoped commands disambiguate "run not found" from an empty resource.
/// The routes of `run-empty` and `run-no-events` know those IDs. The streaming
/// routes know `run-stream-error`, whose response ends with a `Stream_Error`
/// line, and the run status stream route also knows `run-stream-cut`.
fn mock_run_known(run_id: &str) -> bool {
    MOCK_RUNS.iter().any(|(id, ..)| *id == run_id)
}

fn mock_run_completed(run_id: &str) -> bool {
    MOCK_RUNS
        .iter()
        .any(|&(id, status, ..)| id == run_id && status == "completed")
}

/// Whether the run detail route reports `run_id` in a terminal status.
fn mock_run_terminal(run_id: &str) -> bool {
    let (_, body) = mock_route_get_run(run_id);
    serde_json::from_str::<crate::api::RunDetail>(&body)
        .is_ok_and(|detail| detail.status.is_terminal())
}

fn mock_run_not_found(run_id: &str) -> (u16, String) {
    (404, format!(r#"{{"message":"run not found: {run_id}"}}"#))
}

/// Debugging sessions, and runs that only some specs read, kept out of
/// `MOCK_RUNS` so the list-oriented specs do not see them: (`run_id`, status,
/// `sub_status`). A loading session reports `in_progress` without the `Ready`
/// sub-status, as a new session does on release 64.0. `run-stream-error` and
/// `run-stream-cut` are ready, because `runs exec` reads the run before it
/// executes. `run-new-status` has a status and a sub-status that the OpenAPI
/// spec does not list.
const MOCK_HIDDEN_SESSIONS: &[(&str, &str, Option<&str>)] = &[
    ("run-new-status", "paused", Some("Frozen")),
    ("session-starting", "starting", None),
    ("session-loading", "in_progress", None),
    ("run-stream-error", "in_progress", Some("Ready")),
    ("run-stream-cut", "in_progress", Some("Ready")),
    (MOCK_OLD_RELEASE_RUN, "in_progress", None),
    (MOCK_PRE_COVERAGE_SUMMARY_RUN, "completed", None),
];

/// An in-progress run from a release before `MIN_SEARCH_RELEASE`, whose
/// events search answers 404 and whose run status stream answers 409. A run
/// from before release 64.0 has no sub-status, so it is ready.
pub(crate) const MOCK_OLD_RELEASE_RUN: &str = "0df9ac1f5155c14f88ea41f5ad503e07-61-1";

/// A run from release 67.6, before `MIN_COVERAGE_SUMMARY_RELEASE`. It has the
/// locations and modules of run-1, but its coverage totals count nothing, as
/// orbitinghail run 5c6b4c32f7bd634b9b0d98254a183c2b-67-6 does on release
/// 69.2.
pub(crate) const MOCK_PRE_COVERAGE_SUMMARY_RUN: &str = "5d0c66ae9b2e4f1d8c7a3b6e1f0a9d84-67-6";

/// Whether `run_id` has the coverage locations and modules of run-1.
fn mock_run_has_coverage(run_id: &str) -> bool {
    mock_run_known(run_id) || run_id == MOCK_PRE_COVERAGE_SUMMARY_RUN
}

fn mock_route_get_run(run_id: &str) -> (u16, String) {
    if let Some(&(_, status, sub_status)) =
        MOCK_HIDDEN_SESSIONS.iter().find(|(id, ..)| *id == run_id)
    {
        let mut body = serde_json::json!({
            "run_id": run_id,
            "status": status,
            "created_at": jiff::Timestamp::now().to_string(),
            "launcher": crate::api::DEBUGGING_LAUNCHER,
        });
        if let Some(sub_status) = sub_status {
            body["sub_status"] = serde_json::json!(sub_status);
        }
        return (200, body.to_string());
    }
    // These runs stay out of MOCK_RUNS so the list-oriented specs don't see
    // them.
    if let Some(status) = match run_id {
        "run-unknown-status" => Some("unknown"),
        "run-starting" => Some("starting"),
        _ => None,
    } {
        return (
            200,
            format!(
                r#"{{"run_id":"{run_id}","status":"{status}","created_at":"2025-03-20T02:00:00Z","launcher":"nightly"}}"#
            ),
        );
    }
    let Some(&(_, status, created, launcher, description)) =
        MOCK_RUNS.iter().find(|(id, ..)| *id == run_id)
    else {
        return mock_run_not_found(run_id);
    };

    let mut fields = vec![
        format!(r#""run_id":"{run_id}""#),
        format!(r#""status":"{status}""#),
        format!(r#""created_at":"{created}""#),
    ];
    if !description.is_empty() {
        fields.push(format!(r#""description":"{description}""#));
    }
    // Like the live API (orbitinghail, release 64.0), a run in progress that
    // is not a loading debugging session is `Ready`.
    if status == "in_progress" {
        fields.push(r#""sub_status":"Ready""#.to_string());
    }
    if status == "completed" || status == "incomplete" {
        fields.push(r#""started_at":"2025-03-20T02:01:12Z""#.to_string());
        fields.push(r#""completed_at":"2025-03-20T02:31:45Z""#.to_string());
    }
    fields.push(format!(r#""launcher":"{launcher}""#));
    // Only run-1 carries launch parameters, and run-3 carries only an event
    // description. run-2 exercises the absent-field path.
    if run_id == "run-1" {
        fields.push(
            r#""parameters":{"antithesis.max_compute_hours":"24","antithesis.setup_timeout":"10","antithesis.source":"demo-harness","attrs.team":"payments","attrs.branch":"main","vcs.repo_type":"github","vcs.repo_owner":"acme","vcs.repo_name":"widgets","vcs.repo_branch":"main","vcs.version_id":"abc123","vcs.version_link":"https://github.com/acme/widgets/commit/abc123"}"#
                .to_string(),
        );
    }
    if run_id == "run-3" {
        fields.push(format!(r#""parameters":{MOCK_RUN_3_PARAMETERS}"#));
    }
    fields.push(format!(
        r#""links":{{"triage_report":"https://demo.antithesis.com/reports/{run_id}"}}"#
    ));
    if status == "incomplete" {
        fields.push(
            r#""failure_moment":{"input_hash":"-3625518438076122494","vtime":"398.4898056755774"}"#
                .to_string(),
        );
        fields.push(r#""failure_reason":"the workload container exited early""#.to_string());
    }

    (200, format!("{{{}}}", fields.join(",")))
}

/// The mock keeps no state, so cancelling an in-progress run always succeeds.
/// The bodies match the ones documented on `AntithesisApi::cancel_run`.
fn mock_route_cancel_run(run_id: &str) -> (u16, String) {
    match MOCK_RUNS.iter().find(|(id, ..)| *id == run_id) {
        Some((_, "in_progress", ..)) => (200, "{}".to_string()),
        Some(_) => (
            409,
            format!(
                r#"{{"message":"Conflict: Run {run_id} has already finished and cannot be cancelled"}}"#
            ),
        ),
        None if crate::api::run_version(run_id).is_some() => (
            404,
            format!(r#"{{"error":"User Input Error: Unknown experiment id {run_id}"}}"#),
        ),
        None => (404, MOCK_CANCEL_404_BODY.to_string()),
    }
}

/// The `GET /api/version` body of the mock tenant.
pub(crate) const MOCK_VERSION_BODY: &str =
    r#"{"latest_api_version":"v1","release_version":"67.0"}"#;

/// The bare 404 body the live API sends for an unknown resource. It never
/// names the resource.
pub(crate) const MOCK_BARE_404_BODY: &str = r#"{"message":"Resource not found"}"#;

/// The bare 404 body the live cancel endpoint sends for a malformed run id. Its
/// shape differs from [`MOCK_BARE_404_BODY`].
const MOCK_CANCEL_404_BODY: &str = r#"{"error":"404 Not Found"}"#;

/// The `Stream_Error` line the `run-stream-error` fixture ends its streams
/// with: the server's shape for a failure that happens after the `200 OK` is
/// already committed (see `stream_error_message` in runs.rs).
const MOCK_STREAM_ERROR_LINE: &str = r#"{"error":"mock stream failure"}"#;

fn mock_route_get_run_build_logs(run_id: &str) -> (u16, String) {
    // `run-empty` has no build logs: a successful but empty stream, which
    // exercises the "No build logs for this run." note.
    if run_id == "run-empty" {
        return (200, String::new());
    }
    // `run-stream-error` models the server failing mid-stream: one good line,
    // then a `Stream_Error` line ends the stream.
    if run_id == "run-stream-error" {
        let lines = [
            r#"{"timestamp":"2025-03-20T02:01:12Z","stream":"stdout","text":"Building image payments-service..."}"#,
            MOCK_STREAM_ERROR_LINE,
        ];
        return (200, lines.join("\n") + "\n");
    }
    if !mock_run_known(run_id) {
        return mock_run_not_found(run_id);
    }
    let lines = [
        r#"{"timestamp":"2025-03-20T02:01:12Z","stream":"stdout","text":"Building image payments-service..."}"#,
        r#"{"timestamp":"2025-03-20T02:01:15Z","stream":"stderr","text":"Warning: deprecated feature"}"#,
        r#"{"timestamp":"2025-03-20T02:01:20Z","stream":"stdout","text":"Build complete"}"#,
    ];
    (200, lines.join("\n") + "\n")
}

/// The locations of run-1 and run-2. The Rust module has two files: a free
/// function and a method of `Spinner`, which only its demangled name names,
/// and two locations that share a span, as a generic's copies do, of which
/// only one is reached. The Go module's location is a method of `Worker`,
/// which the `class` field names. The route filters by `module_id`, as the
/// server does.
fn mock_route_coverage_locations(run_id: &str, query: Option<&str>) -> (u16, String) {
    let rust = "d85d838a38496ad7233432355829abc7d2333c33";
    let location = |module_id: &str,
                    address: &str,
                    file: &str,
                    function: &str,
                    line: u32,
                    reached: Option<&str>| {
        let mut location = serde_json::json!({
            "module_id": module_id, "address": address, "file": file,
            "function": function, "begin_line": line, "begin_column": 5,
            "end_line": line, "end_column": 5,
        });
        if let Some(vtime) = reached {
            location["first_reached"] = serde_json::json!({
                "run_seconds": 31.4,
                "moment": {"input_hash": "-3625518438076122494", "vtime": vtime},
            });
        }
        location
    };
    let main = |address, function, line, reached| {
        location(rust, address, "src/main.rs", function, line, reached)
    };
    if run_id == "run-stream-error" {
        let lines = [
            main("1", "rusthello::main", 13, Some("12.846102431882170")).to_string(),
            MOCK_STREAM_ERROR_LINE.to_string(),
        ];
        return (200, lines.join("\n") + "\n");
    }
    // run-3: a module built without debug info, so no file and no position.
    // Its reached locations interleave with unreached ones in address order.
    let locations: Vec<serde_json::Value> = if run_id == "run-3" {
        [
            ("1", "antithesis_init", true),
            ("2", "antithesis_init", false),
            ("3", "antithesis_init", false),
            ("4", "antithesis_init", true),
            ("5", "antithesis_init", true),
            ("6", "nodebug::idle", false),
            ("7", "nodebug::idle", false),
        ]
        .into_iter()
        .map(|(address, function, reached)| {
            let mut location = serde_json::json!({
                "module_id": "5d1e0b0e4c3f2a1b", "address": address, "function": function,
            });
            if reached {
                location["first_reached"] = serde_json::json!({
                    "run_seconds": 2.5,
                    "moment": {"input_hash": "77", "vtime": "0.75"},
                });
            }
            location
        })
        .collect()
    } else if !mock_run_has_coverage(run_id) {
        return mock_run_not_found(run_id);
    } else {
        vec![
            main("1", "rusthello::main", 13, Some("12.846102431882170")),
            main(
                "2",
                "<rusthello::Spinner>::spin",
                7,
                Some("12.851377005412904"),
            ),
            main("3", "<rusthello::Spinner>::spin", 9, None),
            location(rust, "4", "src/work.rs", "rusthello::work::step", 4, None),
            location(
                rust,
                "5",
                "src/work.rs",
                "rusthello::work::step",
                4,
                Some("13.5"),
            ),
            {
                let mut go = location(
                    "go-20e55e2f1623",
                    "1",
                    "internal/work/spin.go",
                    "Spin",
                    17,
                    Some("140.17209334451"),
                );
                go["class"] = serde_json::json!("Worker");
                go
            },
        ]
    };
    let module_id = mock_query_param(query, "module_id");
    let lines: Vec<String> = locations
        .into_iter()
        .filter(|l| module_id.as_deref().is_none_or(|id| l["module_id"] == id))
        .map(|l| l.to_string() + "\n")
        .collect();
    (200, lines.concat())
}

/// The coverage totals of a run, counted from its mock locations as the
/// server counts them: a row for each function, file and module, of the
/// kinds that the query asks for, in that order. The route filters by
/// `module_id`, as the server does. A module that `MOCK_MODULES` does not
/// list is named by its ID. A `Stream_Error` line passes through.
fn mock_route_run_coverage(run_id: &str, query: Option<&str>) -> (u16, String) {
    if run_id == MOCK_PRE_COVERAGE_SUMMARY_RUN {
        let summary = r#"{"kind":"run_summary","locations":{"total":0,"covered":0},"modules":{"total":0,"covered":0}}"#;
        return (200, format!("{summary}\n"));
    }
    let (status, body) = mock_route_coverage_locations(run_id, query);
    if status != 200 {
        return (status, body);
    }
    let kinds: Vec<String> = query
        .map(|query| {
            form_urlencoded::parse(query.as_bytes())
                .filter(|(key, _)| key == "kind")
                .map(|(_, value)| value.into_owned())
                .collect()
        })
        .unwrap_or_default();
    let lines: Vec<serde_json::Value> = body
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    let (locations, errors): (Vec<_>, Vec<_>) = lines
        .into_iter()
        .partition(|line| line.get("module_id").is_some());
    let totals = |locations: &[&serde_json::Value]| {
        let covered = locations
            .iter()
            .filter(|location| location.get("first_reached").is_some())
            .count();
        let mut row = serde_json::json!({
            "locations": {"total": locations.len(), "covered": covered},
        });
        if let Some(first) = locations
            .iter()
            .filter_map(|location| location.get("first_reached"))
            .min_by(|a, b| {
                let seconds =
                    |reached: &serde_json::Value| reached["run_seconds"].as_f64().unwrap();
                seconds(a).total_cmp(&seconds(b))
            })
        {
            row["first_reached"] = first.clone();
        }
        row
    };
    let mut rows = Vec::new();
    let mut modules: indexmap::IndexMap<&str, Vec<&serde_json::Value>> = indexmap::IndexMap::new();
    for location in &locations {
        modules
            .entry(location["module_id"].as_str().unwrap())
            .or_default()
            .push(location);
    }
    for (&module_id, locations) in &modules {
        let mut files: std::collections::BTreeMap<&str, Vec<&serde_json::Value>> =
            std::collections::BTreeMap::new();
        let mut functions: std::collections::BTreeMap<_, Vec<&serde_json::Value>> =
            std::collections::BTreeMap::new();
        for &location in locations {
            let file = location.get("file").and_then(serde_json::Value::as_str);
            if let Some(file) = file {
                files.entry(file).or_default().push(location);
            }
            if let Some(function) = location.get("function").and_then(serde_json::Value::as_str) {
                let class = location.get("class").and_then(serde_json::Value::as_str);
                functions
                    .entry((file, class, function))
                    .or_default()
                    .push(location);
            }
        }
        for ((file, class, function), locations) in &functions {
            let mut row = totals(locations);
            row["kind"] = "function".into();
            row["module_id"] = module_id.into();
            row["name"] = (*function).into();
            if let Some(file) = file {
                row["path"] = (*file).into();
            }
            if let Some(class) = class {
                row["class"] = (*class).into();
            }
            rows.push(row);
        }
        let reached_functions = |locations: &[&serde_json::Value]| {
            let mut all = std::collections::HashSet::new();
            let mut reached = std::collections::HashSet::new();
            for location in locations {
                let function = (&location["file"], &location["class"], &location["function"]);
                all.insert(function);
                if location.get("first_reached").is_some() {
                    reached.insert(function);
                }
            }
            serde_json::json!({"total": all.len(), "covered": reached.len()})
        };
        for (file, locations) in &files {
            let mut row = totals(locations);
            row["kind"] = "file".into();
            row["module_id"] = module_id.into();
            row["path"] = (*file).into();
            row["functions"] = reached_functions(locations);
            rows.push(row);
        }
        let label = MOCK_MODULES.iter().find(|(id, ..)| *id == module_id);
        let mut row = totals(locations);
        row["kind"] = "module".into();
        row["module_id"] = module_id.into();
        row["name"] = label.map_or(module_id, |(_, name, ..)| name).into();
        row["has_catalog"] = true.into();
        if let Some((_, _, Some(language), _)) = label {
            row["language"] = (*language).into();
        }
        row["functions"] = reached_functions(locations);
        let reached_files = files
            .values()
            .filter(|locations| locations.iter().any(|l| l.get("first_reached").is_some()))
            .count();
        row["files"] = serde_json::json!({"total": files.len(), "covered": reached_files});
        rows.push(row);
    }
    let lines: Vec<String> = rows
        .into_iter()
        .filter(|row| kinds.is_empty() || kinds.iter().any(|kind| row["kind"] == kind.as_str()))
        .chain(errors)
        .map(|row| row.to_string() + "\n")
        .collect();
    (200, lines.concat())
}

type MockModule = (
    &'static str,
    &'static str,
    Option<&'static str>,
    &'static [(&'static str, &'static str)],
);

/// The modules of every known run: (`module_id`, name, language, the
/// instances as (container, program)). The module without a language has no
/// symbol catalog.
const MOCK_MODULES: &[MockModule] = &[
    (
        "d85d838a38496ad7233432355829abc7d2333c33",
        "rusthello",
        Some("native"),
        &[("rustok", "/usr/local/bin/rusthello")],
    ),
    (
        "go-20e55e2f1623",
        "instrhello/internal/work",
        Some("Go"),
        &[
            ("goworker", "/usr/local/bin/worker"),
            ("driver", "/usr/local/bin/driver"),
        ],
    ),
    (
        "dotnet-e798e24c32e9",
        "dotnethello",
        None,
        &[("dotnet", "/usr/share/dotnet/dotnet")],
    ),
];

fn mock_route_list_run_modules(run_id: &str) -> (u16, String) {
    if !mock_run_has_coverage(run_id) {
        return mock_run_not_found(run_id);
    }
    let data: Vec<serde_json::Value> = MOCK_MODULES
        .iter()
        .map(|&(module_id, name, language, _)| match language {
            Some(language) => serde_json::json!({
                "module_id": module_id, "name": name, "has_catalog": true,
                "language": language, "instrumentor": "mock", "num_files": 1,
                "num_functions": 2, "num_locations": 9,
            }),
            None => serde_json::json!({
                "module_id": module_id, "name": name, "has_catalog": false,
                "num_locations": 9,
            }),
        })
        .collect();
    let body = serde_json::json!({"data": data, "cursor": "modules-end", "has_more": false});
    (200, body.to_string())
}

fn mock_route_list_module_instances(run_id: &str, module_id: &str) -> (u16, String) {
    let module = MOCK_MODULES.iter().find(|(id, ..)| *id == module_id);
    let (Some(&(_, _, _, instances)), true) = (module, mock_run_known(run_id)) else {
        return (404, MOCK_BARE_404_BODY.to_string());
    };
    let data: Vec<serde_json::Value> = instances
        .iter()
        .map(|&(container, program)| {
            serde_json::json!({
                "instance_id": format!("{container}:{program}"),
                "container_name": container,
                "program_path": program,
            })
        })
        .collect();
    let body = serde_json::json!({"data": data, "cursor": "instances-end", "has_more": false});
    (200, body.to_string())
}

fn mock_route_get_run_logs(run_id: &str) -> (u16, String) {
    // See the `run-stream-error` fixture note in `mock_route_get_run_build_logs`.
    if run_id == "run-stream-error" {
        let lines = [
            r#"{"output_text":"{\"level\":\"info\",\"msg\":\"starting\"}","source":{"container":"app","name":"app","stream":"out"},"moment":{"input_hash":"-123","vtime":"1.0","session_id":"sess-1"}}"#,
            MOCK_STREAM_ERROR_LINE,
        ];
        return (200, lines.join("\n") + "\n");
    }
    if !mock_run_known(run_id) {
        return mock_run_not_found(run_id);
    }
    let lines = [
        r#"{"output_text":"{\"level\":\"info\",\"msg\":\"starting\"}","source":{"container":"app","name":"app","stream":"out"},"moment":{"input_hash":"-123","vtime":"1.0","session_id":"sess-1"}}"#,
        r#"{"output_text":"{\"level\":\"warn\",\"msg\":\"slow request\"}","source":{"container":"app","name":"app","stream":"error"},"moment":{"input_hash":"-456","vtime":"2.0","session_id":"sess-1"}}"#,
        // Record whose output_text contains a JSON-escaped newline (\n).
        // Verifies that --json emits this as a single output line.
        r#"{"output_text":"line one\nline two","source":{"container":"app","name":"app","stream":"out"},"moment":{"input_hash":"-789","vtime":"3.0"}}"#,
        r#"{"IPT_bytes_out":563000,"output_text":"W0320 15:07:26.913251       1 control.go:315] Error setting vault 10.0.1.123:8003 value to 64: Post \"http://10.0.1.123:8003/\": dial tcp 10.0.1.123:8003: i/o timeout (Client.Timeout exceeded while awaiting headers)","source":{"container":"control","name":"service_control","stream":"error"},"moment":{"input_hash":"-7835669064649885519","vtime":"73.94233945617452"}}"#,
        r#"{"antithesis_assert":{"assert_type":"always","condition":false,"details":null,"display_type":"AlwaysOrUnreachable","hit":true,"id":"Counter's value retrieved","location":{"begin_column":0,"begin_line":87,"class":"","file":"/go/src/antithesis/control/control.go","function":"get"},"message":"Counter's value retrieved","must_hit":false},"IPT_bytes_out":1837376,"source":{"container":"control","name":"control","pid":1},"moment":{"input_hash":"-4735081784258020614","vtime":"311.8487535319291"}}"#,
        // Platform events with no container; source.name is used as the
        // bracketed label and curated fields render as <path>=<value> pairs.
        r#"{"started_task":"abc_parallel_driver_fetch","task_status":"started","command":"core/parallel_driver_fetch","container_id":"d700ef3d05a263","tasks_len":"1","source":{"name":"antithesis_test_composer","pid":974},"moment":{"input_hash":"5181922178177328213","vtime":"400.5"}}"#,
        r#"{"new_command_path":"core/parallel_driver_fetch","container_id":"d700ef3d05a263","new_command":"d700ef3d05a263_parallel_driver_fetch","source":{"name":"antithesis_test_composer","pid":974},"moment":{"input_hash":"5181922178177328213","vtime":"400.7"}}"#,
        r#"{"fault":{"name":"clog","type":"network","details":{"disruption_type":"Stopped"},"affected_nodes":["client2","setup"],"max_duration":0.267},"source":{"name":"fault_injector","pid":1086},"moment":{"input_hash":"5181922178177328213","vtime":"401.5"}}"#,
        r#"{"started_task":"abc_parallel_driver_fetch","task_status":"progressing","command":"core/parallel_driver_fetch","container_id":"d700ef3d05a263","tasks_len":"1","source":{"name":"antithesis_test_composer","pid":974},"moment":{"input_hash":"5181922178177328213","vtime":"401.75"}}"#,
        r#"{"started_task":"abc_parallel_driver_fetch","task_status":"completed","command":"core/parallel_driver_fetch","container_id":"d700ef3d05a263","tasks_len":"1","source":{"name":"antithesis_test_composer","pid":974},"moment":{"input_hash":"5181922178177328213","vtime":"402.0"}}"#,
    ];
    let kept: Vec<&str> = lines
        .into_iter()
        .filter(|line| {
            let event = serde_json::from_str(line).expect("fixture is JSON");
            passes_default_log_filter(&event)
        })
        .collect();
    (200, kept.join("\n") + "\n")
}

/// Whether the server's default log filter keeps `event`, which is already in
/// the shape its mapper writes. The filter runs before `logs` and before every
/// events search. It keeps container output on a stream other than
/// `internal`, `containers_meta` lifecycle events, test-composer events and
/// command output, fault-injector events that carry `fault` or `info`,
/// command events, and signal terminations. It drops assertion catalog
/// entries (`antithesis_assert.hit === false`) and everything else, such as
/// bootstrap and `input_*` events.
fn passes_default_log_filter(event: &serde_json::Value) -> bool {
    let source = &event["source"];
    let name = source["name"].as_str();
    let catalog = event["antithesis_assert"]["hit"] == false;
    let container_output = source["container"].is_string() && source["stream"] != "internal";
    let command = source["command_id"].is_string() && event["exclude_from_logs"] != true;
    ((container_output || command) && !catalog)
        || matches!(
            name,
            Some(
                "containers_meta" | "antithesis_test_composer" | "processes_terminated_with_signal"
            )
        )
        || source["is_test_composer_command"] == true
        || (name == Some("fault_injector")
            && (event.get("fault").is_some() || event.get("info").is_some()))
}

/// The properties every run in `MOCK_RUNS` reports, in the order `[failing,
/// failing_nonevent, pending, passing]`. The list route pages over them
/// and the lookup route finds one by ID.
///
/// Full-precision vtimes so a precision fault fails a spec (see specs/runs.txt).
/// The API prefixes a grouped property's name with `<group>: `, as observed on
/// the antithesis-orbitinghail tenant; "Peak memory" keeps the bare name that
/// older runs send. The failing non-event ("system") property keeps its
/// violating value in `counterexamples`, so `--detail` must label it apart from
/// the satisfying `examples`. Runs created on release 65.3 or later report
/// `Pending` until a property resolves (observed on the
/// antithesis-orbitinghail tenant).
const MOCK_PROPERTIES: [&str; 4] = [
    r#"{"id":"97cf5fcafa500ed62bf109d81834c5b881a2c854","name":"Safety: Counter value stays below limit","description":"Counter stays within safe bounds","status":"Failing","is_event":true,"group":"Safety","category":"Antithesis SDK","team":"Storage","example_count":12,"counterexample_count":3,"examples":[{"moment":{"input_hash":"-300","vtime":"398.4898056755774"}}],"counterexamples":[{"moment":{"input_hash":"-200","vtime":"313.15126806590706"}},{"moment":{"input_hash":"-100","vtime":"45.334635781589895"}}]}"#,
    r#"{"id":"d2558d97fabac81ba7eb4676e47a0cba558263f8","name":"Peak memory stays below cap","description":"Peak memory never exceeds the configured limit","category":"","status":"Failing","is_event":false,"group":"Resources","example_count":2,"counterexample_count":1,"examples":[820,910],"counterexamples":[1340]}"#,
    r#"{"id":"27a7cb0b311c8481c4ce12f3347fadbf","name":"Balance stays nonnegative","status":"Pending","is_event":true,"example_count":0,"counterexample_count":0,"examples":[],"counterexamples":[]}"#,
    r#"{"name":"Setup completes","description":"Setup eventually succeeds","status":"Passing","is_event":false,"example_count":1,"counterexample_count":0,"examples":[{"final_counter":42}]}"#,
];

fn mock_route_list_run_properties(run_id: &str, query: Option<&str>) -> (u16, String) {
    if run_id == "run-no-events" {
        return (
            200,
            r#"{"data":[{"name":"No events property","status":"Passing","is_event":false,"example_count":0,"counterexample_count":0}],"next_cursor":null}"#.to_string(),
        );
    }

    // The endpoint 404s only for an unknown run id, and lists the properties a
    // run of any status has recorded so far (antithesis-orbitinghail tenant,
    // release 67.0). `run-empty` stands in for a run that has recorded none.
    if run_id == "run-empty" {
        return (200, r#"{"data":[],"next_cursor":null}"#.to_string());
    }
    if !mock_run_known(run_id) {
        return mock_run_not_found(run_id);
    }

    // The status filter repeats: `status=Passing&status=Failing`.
    let statuses: Vec<String> = form_urlencoded::parse(query.unwrap_or_default().as_bytes())
        .filter(|(k, _)| k == "status")
        .map(|(_, v)| v.into_owned())
        .collect();
    let after = mock_query_param(query, "after");

    let [failing, failing_nonevent, pending, passing] = MOCK_PROPERTIES;

    let (data, next_cursor) = match after.as_deref() {
        _ if !statuses.is_empty() => {
            let all = [failing, failing_nonevent, pending, passing];
            let data = all
                .into_iter()
                .filter(|p| {
                    statuses
                        .iter()
                        .any(|s| p.contains(&format!(r#""status":"{s}""#)))
                })
                .collect();
            (data, None)
        }
        None => (vec![failing, failing_nonevent], Some("props-cursor-1")),
        Some("props-cursor-1") => (vec![passing, pending], None),
        Some(_) => (vec![], None),
    };

    let data_json = data.join(",");
    let cursor_json = match next_cursor {
        Some(cursor) => format!("\"{cursor}\""),
        None => "null".to_string(),
    };
    (
        200,
        format!(r#"{{"data":[{data_json}],"next_cursor":{cursor_json}}}"#),
    )
}

/// One property from [`MOCK_PROPERTIES`], by ID, for any run in
/// `MOCK_RUNS`. Any other run or property gets the bare 404 that orbitinghail
/// sends on release 65.3.
fn mock_route_get_run_property(run_id: &str, property_id: &str) -> (u16, String) {
    let property = MOCK_PROPERTIES.into_iter().find(|property| {
        serde_json::from_str::<serde_json::Value>(property).unwrap()["id"] == property_id
    });
    match property {
        Some(property) if mock_run_known(run_id) => (200, property.to_string()),
        _ => (404, MOCK_BARE_404_BODY.to_string()),
    }
}

/// The ID the run status stream gives the passing fixture, which has none in
/// the properties list.
const MOCK_STREAM_PASSING_ID: &str = "5e3a0c1b9d7f4e2a8c6b0d1f3e5a7c9b";

/// The run status stream. As observed on the antithesis-orbitinghail tenant
/// (release 65.3), a run that finished long ago sends only `RUN_FINALIZED`
/// (one that finished recently can still send events first), and a run
/// created before 65.3 gets a 409. `run-stream-error` fails after its
/// first change, and `run-stream-cut` ends without `RUN_FINALIZED`.
fn mock_route_stream_run_status(run_id: &str, req_body: &str) -> (u16, String) {
    use serde_json::{Value, json};

    if run_id == MOCK_OLD_RELEASE_RUN {
        return (
            409,
            r#"{"message":"Conflict: Streaming is not available for this run. Streaming requires a run created with Antithesis version 65.3 or later. You can still view this run's saved property results."}"#.to_string(),
        );
    }
    let finalized = json!({"type": "RUN_FINALIZED", "data": []});
    if mock_run_completed(run_id) {
        return (200, format!("{finalized}\n"));
    }
    if !matches!(run_id, "run-2" | "run-stream-error" | "run-stream-cut") {
        return (404, MOCK_BARE_404_BODY.to_string());
    }

    let request: Value = serde_json::from_str(req_body).unwrap_or_default();
    let ids = request["property_filter"].as_array();
    let types = request["notification_type_filter"].as_array();
    let [failing, failing_nonevent, pending, mut passing] =
        MOCK_PROPERTIES.map(|p| serde_json::from_str::<Value>(p).unwrap());
    // Every property on the stream has an ID (release 65.3 and later).
    passing["id"] = json!(MOCK_STREAM_PASSING_ID);
    let mut resolved = pending.clone();
    resolved["status"] = json!("Passing");
    let mut new_examples = failing.clone();
    new_examples["examples"] = json!([]);
    new_examples["counterexamples"] =
        json!([{"moment": {"input_hash": "-100", "vtime": "45.334635781589895"}}]);
    // A property can be added already failing, with its counterexample.
    // NEW_EXAMPLES_FOUND carries a new sample, and the PROPERTIES_FAILED
    // after it repeats the samples the server keeps, that one included.
    let changes = [
        ("NEW_PROPERTIES_ADDED", pending),
        ("NEW_PROPERTIES_ADDED", failing_nonevent),
        ("NEW_EXAMPLES_FOUND", new_examples),
        ("PROPERTIES_FAILED", failing),
        ("PROPERTIES_PASSED", passing),
        // A verdict with no sample, as the final PROPERTIES_PASSED sends.
        ("PROPERTIES_PASSED", resolved),
    ];
    let mut lines: Vec<String> = changes
        .into_iter()
        .filter(|(kind, _)| match types {
            Some(types) => types.iter().any(|t| t == kind),
            None => *kind != "NEW_EXAMPLES_FOUND",
        })
        .filter(|(_, property)| ids.is_none_or(|ids| ids.contains(&property["id"])))
        .map(|(kind, property)| json!({"type": kind, "data": [property]}).to_string())
        .collect();
    match run_id {
        "run-stream-error" => {
            lines.truncate(1);
            lines.push(MOCK_STREAM_ERROR_LINE.to_string());
        }
        "run-stream-cut" => lines.truncate(1),
        _ => lines.push(finalized.to_string()),
    }
    (200, lines.join("\n") + "\n")
}

/// The text the search route matches a needle against: an event's log text,
/// an assertion's message and source function, and a test-composer command
/// and task, NUL-joined so a needle cannot span two fields.
///
/// The live server matches a command only on a composer event; that gate is
/// not modelled here. The specs pin which FIELDS a needle reaches; which events
/// the server then considers is the server's own answer, and a fixture
/// written here is not evidence of it.
fn mock_event_haystack(line: &str) -> String {
    let Ok(event) = serde_json::from_str::<serde_json::Value>(line) else {
        return line.to_lowercase();
    };
    [
        &event["output_text"],
        &event["antithesis_assert"]["message"],
        &event["antithesis_assert"]["location"]["function"],
        &event["source"]["name"],
        &event["command"],
        &event["started_task"],
    ]
    .iter()
    .filter_map(|field| field.as_str())
    .collect::<Vec<_>>()
    .join("\0")
    .to_lowercase()
}

/// Every double-quoted string literal in `query`, with `\"` and `\\` escapes
/// resolved. The mock server uses this to "interpret" a query without a DSL
/// engine: requiring each literal somewhere in an event covers
/// `contains({...})` needles and substring-filter pipelines alike. Test-only
/// by construction — it lives here so nothing outside the mock reaches it.
fn extract_quoted_literals(query: &str) -> Vec<String> {
    let mut literals = Vec::new();
    let mut chars = query.chars();
    while let Some(c) = chars.next() {
        if c != '"' {
            continue;
        }
        let mut literal = String::new();
        loop {
            match chars.next() {
                Some('\\') => {
                    if let Some(escaped) = chars.next() {
                        literal.push(escaped);
                    }
                }
                Some('"') | None => break,
                Some(other) => literal.push(other),
            }
        }
        literals.push(literal);
    }
    literals
}

/// The needles a query requires, lowercased to match the JS `.toLowerCase()`
/// in the filter this mock models.
///
/// `runs events` applies [`event_set_dsl::NEEDLE_FILTER`] to a JSON array of
/// needles, so cutting the query at that expression leaves the array; read it
/// as JSON and the needles arrive exactly, however they are spelled. Any
/// other query keeps every string literal it holds, which is what
/// `contains({...})` and a hand-written filter need.
fn query_needles(query: &str) -> Vec<String> {
    let literals = match query.split_once(crate::event_set_dsl::NEEDLE_FILTER) {
        Some((_, applied)) => {
            let array = applied
                .find('[')
                .zip(applied.rfind(']'))
                .map(|(open, close)| &applied[open..=close])
                .expect("`runs events` applies the filter to a JSON array");
            serde_json::from_str(array).expect("the array snouty wrote is JSON")
        }
        None => extract_quoted_literals(query),
    };
    literals
        .into_iter()
        .filter(|literal| !literal.trim().is_empty())
        .map(|literal| literal.to_lowercase())
        .collect()
}

/// The branch input hash every mock execution lands on: executing a command
/// branches the multiverse, so response moments never carry the requested
/// input hash (verified against the live API).
const MOCK_EXEC_BRANCH_HASH: &str = "-8206006569229276678";

/// A line of the script's output, shaped as release 64.0 sends one
/// (orbitinghail).
fn mock_exec_output(stream: &str, text: &str, vtime: &str) -> String {
    serde_json::json!({
        "moment": {"input_hash": MOCK_EXEC_BRANCH_HASH, "vtime": vtime},
        "output_text": text,
        "source": {"command_id": "echidna-cmd-1", "name": "bash_command", "stream": stream},
    })
    .to_string()
}

/// A command killed by the session can have no exit code.
pub fn mock_exec_exited(exit_code: Option<i64>) -> String {
    serde_json::json!({
        "status": "exited",
        "exit_code": exit_code,
        "end_moment": {"input_hash": MOCK_EXEC_BRANCH_HASH, "vtime": "398.492"},
    })
    .to_string()
}

fn mock_exec_timed_out(vtime: &str) -> String {
    serde_json::json!({
        "status": "timed_out",
        "last_moment": {"input_hash": MOCK_EXEC_BRANCH_HASH, "vtime": vtime},
    })
    .to_string()
}

/// The metadata event that opens a command's timeline, shaped as release 64.0
/// sends it (orbitinghail).
fn mock_exec_command_received() -> String {
    serde_json::json!({
        "moment": {"input_hash": MOCK_EXEC_BRANCH_HASH, "vtime": "398.4905"},
        "source": {"meta_for": "echidna-cmd-1", "name": "bash_command"},
        "fuzzpipe": {"event_type": "Command received"},
    })
    .to_string()
}

/// The input hash of a moment the mock session holds cold.
pub const MOCK_COLD_HASH: &str = "1002528785118888238";

fn mock_route_execute_command(run_id: &str, req_body: &str) -> (u16, String) {
    // See the `run-stream-error` fixture note in `mock_route_get_run_build_logs`.
    if run_id == "run-stream-error" {
        let lines = [
            mock_exec_output("info", "Linux antithesis 6.12.0", "398.491"),
            MOCK_STREAM_ERROR_LINE.to_string(),
        ];
        return (200, lines.join("\n") + "\n");
    }
    // snouty's generated client always sends a well-formed body, so a
    // missing script or unparsable JSON just falls through to the default
    // script rather than modelling a validation error nothing exercises.
    let request = serde_json::from_str::<serde_json::Value>(req_body).unwrap_or_default();
    let cold = request["moment"]["input_hash"] == MOCK_COLD_HASH;
    let has_source =
        request.get("source_run_id").is_some() || request.get("source_session_id").is_some();
    if !mock_run_known(run_id) {
        // snouty's "run not found" translation must work from the status
        // alone.
        return (404, MOCK_BARE_404_BODY.to_string());
    }
    // The mock treats only an in-progress run as having a live session.
    // The real API is looser — a session outlives the run for a while (see
    // the header of specs/runs_exec.txt) — but this rule drives both paths.
    // Anything else answers with the live API's verbatim ended-run error.
    let live = MOCK_RUNS
        .iter()
        .any(|&(id, status, ..)| id == run_id && status == "in_progress");
    if !live {
        return (
            400,
            format!(r#"{{"message":"Run {run_id} has ended. Commands require an active run."}}"#),
        );
    }

    let script = request["script"].as_str().unwrap_or_default();
    // orbitinghail (release 67.0) answers an unknown source run with this 400,
    // and an unknown source session with a bare 404.
    if request["source_run_id"] == "no-such-run" {
        return (
            400,
            r#"{"message":"Source run 'no-such-run' does not exist."}"#.to_string(),
        );
    }
    if request["source_session_id"] == "no-such-session" {
        return (404, MOCK_BARE_404_BODY.to_string());
    }
    // A cold moment stands for a moment from another run. Without a source,
    // the live endpoint answers 400, verbatim from a test run on orbitinghail
    // (release 66.0). With a source, a rewarm that outlives the timeout also
    // answers 400 (the `slow-rewarm` script), verbatim from orbitinghail
    // (release 64.0).
    if cold && !has_source {
        let message = "The requested moment is unavailable in this run. Provide source_run_id or source_session_id to restore it.";
        return (400, serde_json::json!({ "message": message }).to_string());
    }
    if cold && script.trim() == "slow-rewarm" {
        let message = format!(
            "Bad request: rewarm did not reach the target moment: 66/381 inputs replayed (1 queries, target_input_hash={MOCK_COLD_HASH}) — the guest may be slow or may have exited"
        );
        return (400, serde_json::json!({ "message": message }).to_string());
    }
    let lines = match script.trim() {
        "true" => vec![mock_exec_exited(Some(0))],
        "exit 5" => vec![mock_exec_exited(Some(5))],
        "no-exit-code" => vec![mock_exec_exited(None)],
        "sleep 60" => vec![
            mock_exec_output("info", "still working", "398.491"),
            mock_exec_timed_out("398.491"),
        ],
        // Echoes request fields, so a spec can check what reaches the wire.
        "print-request" => {
            let field = |key: &str| match request.get(key) {
                Some(serde_json::Value::String(value)) => value.clone(),
                Some(value) => value.to_string(),
                None => "absent".to_string(),
            };
            let echo = [
                "container",
                "timeout_seconds",
                "include_system_logs",
                "include_filtered_logs",
                "source_run_id",
                "source_session_id",
            ]
            .map(|key| format!("{key}={}", field(key)))
            .join(" ");
            vec![
                mock_exec_output("info", &echo, "398.491"),
                mock_exec_exited(Some(0)),
            ]
        }
        // The timeline that include_system_logs asks for, in release 64.0
        // shapes (orbitinghail).
        "with-system-logs" => vec![
            mock_exec_command_received(),
            mock_exec_output("info", "script says hi", "398.491"),
            serde_json::json!({
                "moment": {"input_hash": MOCK_EXEC_BRANCH_HASH, "vtime": "398.4912"},
                "source": {"container": "workload", "name": "driver", "pid": 47, "stream": "error"},
                "output_text": "workload says hi",
            })
            .to_string(),
            mock_exec_exited(Some(0)),
        ],
        // An event that is not the script's output, sent although the request
        // did not ask for the timeline.
        "unexpected-event" => vec![mock_exec_command_received(), mock_exec_exited(Some(0))],
        "truncate-stream" => vec![mock_exec_output("info", "partial output", "398.491")],
        // With a cold moment, a stream that ends partway through the rewarm.
        "truncate-rewarm" => vec![],
        // A result followed by more lines is not the terminal result.
        "early-result" => vec![
            mock_exec_exited(Some(5)),
            mock_exec_output("info", "after the early result", "398.491"),
            mock_exec_exited(Some(0)),
        ],
        // A known frame carrying a field this build does not know, which
        // renders, then a result status outside the spec, which fails.
        "unknown-frames" => vec![
            format!(
                r#"{{"moment":{{"input_hash":"{MOCK_EXEC_BRANCH_HASH}","vtime":"398.491"}},"output_text":"known with extras","source":{{"stream":"info"}},"truncated":true}}"#
            ),
            format!(
                r#"{{"status":"heartbeat","at":"398.4905","input_hash":"{MOCK_EXEC_BRANCH_HASH}"}}"#
            ),
            format!(
                r#"{{"moment":{{"input_hash":"{MOCK_EXEC_BRANCH_HASH}","vtime":"398.491"}},"output_text":"no source"}}"#
            ),
            mock_exec_output("debug", "unknown stream", "398.491"),
            mock_exec_exited(Some(0)),
        ],
        _ => vec![
            mock_exec_output("info", "Linux antithesis 6.12.0", "398.491"),
            mock_exec_output("error", "warning: virtual clock drift detected", "398.4915"),
            mock_exec_exited(Some(0)),
        ],
    };
    let percents: &[u8] = match script.trim() {
        "truncate-rewarm" => &[0, 40],
        // The server repeats a percentage across many records.
        "repeat-rewarm" => &[0, 0, 40, 40, 40, 72, 100, 100],
        _ => &[0, 40, 100],
    };
    let rewarm_progress = percents.iter().filter(|_| cold).map(|percent| {
        serde_json::json!({"status": "rewarming", "percent_complete": percent}).to_string()
    });
    let lines: Vec<String> = rewarm_progress.chain(lines).collect();
    (200, lines.join("\n") + "\n")
}

/// `POST /runs/{id}/events/search` — the events-search endpoint.
/// `validate_only` returns an empty 200, and matching events stream back as
/// NDJSON. The mock ends the stream at `limit`, as release 61 does (observed
/// on tenant `orbitinghail`, run `bafc3d6cb0ff883696153e2a8e30aee7-61-1`: a
/// query matching six events returned three under `-n 3`). The one divergence
/// from the live server: the
/// mock's stream always closes (it is a plain HTTP response), where a live
/// run's stream stays open forever.
///
/// The mock carries no DSL engine. A query is "interpreted" by taking its
/// needles (see [`query_needles`]) and requiring each, case-insensitively,
/// in the text [`mock_event_haystack`] collects — enough for
/// `contains({...})` needles and for the multi-needle JS filter `runs events`
/// builds. Validity checking is one rule: the pipeline must start with a
/// known verb.
fn mock_route_search_events(run_id: &str, body: &str) -> (u16, String, &'static str) {
    let json = "application/json";
    let ndjson = "application/x-ndjson";

    // Like the other streaming routes: `run-stream-error` answers with a
    // stream that ends in a `Stream_Error` line, whatever the query.
    if run_id == "run-stream-error" {
        let (status, body) = mock_route_get_run_logs(run_id);
        return (status, body, ndjson);
    }
    // A release before `MIN_SEARCH_RELEASE` does not serve the endpoint, and
    // answers with the live server's bare 404.
    if run_id == MOCK_OLD_RELEASE_RUN {
        return (404, MOCK_BARE_404_BODY.to_string(), json);
    }
    if !mock_run_known(run_id) {
        let (status, body) = mock_run_not_found(run_id);
        return (status, body, json);
    }

    let Ok(request) = serde_json::from_str::<serde_json::Value>(body) else {
        return (
            400,
            r#"{"message":"invalid request body"}"#.to_string(),
            json,
        );
    };
    let Some(query) = request["query"].as_str() else {
        return (400, r#"{"message":"missing query"}"#.to_string(), json);
    };
    let starts_with_verb = crate::event_set_dsl::VERBS
        .iter()
        .any(|verb| query.trim_start().starts_with(&format!("{verb}(")));
    if !starts_with_verb {
        // The live server's rejection (observed on tenant `orbitinghail`,
        // release 62.2): the query ends a prose line, then a `^` whose column
        // counts from the query's start, then the reason.
        let message = format!(
            "Bad request: failed to execute pangolin query due to a runtime error: \
             Event set DSL error: {query}\n^\ninvalid with_next"
        );
        let body = serde_json::json!({ "message": message }).to_string();
        return (400, body, json);
    }
    if request["validate_only"].as_bool().unwrap_or(false) {
        return (200, String::new(), ndjson);
    }

    // The mock EXECUTES every query the same way: every needle must be a
    // substring of the event's text, all at once. Those are the semantics
    // of `contains` and of the substring `filter` that `runs events` builds
    // — but not of `excludes`, `not_matches`, `fold`, and friends, which
    // would be answered with wrong (even inverted) results and let a spec
    // pass for the wrong reason. Refuse them loudly instead. Validation
    // above stays permissive: query VALIDITY spans the full verb list;
    // execution is what the mock only partially models.
    let executable_verbs = ["contains", "filter", "matches"];
    let executable = executable_verbs
        .iter()
        .any(|verb| query.trim_start().starts_with(&format!("{verb}(")));
    if !executable {
        return (
            501,
            r#"{"message":"the mock API server does not model this verb's execution semantics"}"#
                .to_string(),
            json,
        );
    }

    // `limit` is documented as 1..=999, and the server rejects the rest.
    if let Some(limit) = request["limit"].as_u64()
        && !(1..=999).contains(&limit)
    {
        let body = serde_json::json!({
            "message": format!("Bad request: limit {limit} is out of the range 1..=999"),
        })
        .to_string();
        return (400, body, json);
    }

    // `snouty debug` checks an input hash with
    // [`event_set_dsl::input_hash_filter`]: the hash follows this start as a
    // JSON string.
    if let Some(applied) = query.strip_prefix("filter(ev => ev.moment.input_hash == ") {
        let input_hash: serde_json::Value = applied
            .strip_suffix(')')
            .and_then(|hash| serde_json::from_str(hash).ok())
            .expect("the hash snouty wrote is a JSON string");
        let (_, logs) = mock_route_get_run_logs(run_id);
        let limit = request["limit"]
            .as_u64()
            .map_or(usize::MAX, |limit| limit as usize);
        let found: String = logs
            .lines()
            .filter(|line| {
                let event: serde_json::Value = serde_json::from_str(line).expect("fixture is JSON");
                event["moment"]["input_hash"] == input_hash
            })
            .take(limit)
            .flat_map(|line| [line, "\n"])
            .collect();
        return (200, found, ndjson);
    }

    let needles = query_needles(query);
    // The haystack the query asked for. `runs events` reads an event's text
    // fields; a query that stringifies the event asks for the event's JSON,
    // field names and all. The mock honors what was asked, so a spec sees
    // the difference between the two — that difference is what made `runs
    // events` answer differently on each backend (issue #252).
    let reads_event_json = !query.contains(crate::event_set_dsl::NEEDLE_FILTER)
        && query.contains("JSON.stringify(ev)");
    let (_, logs) = mock_route_get_run_logs(run_id);
    let mut matches: Vec<&str> = logs
        .lines()
        .filter(|line| {
            let haystack = if reads_event_json {
                line.to_lowercase()
            } else {
                mock_event_haystack(line)
            };
            needles.iter().all(|needle| haystack.contains(needle))
        })
        .collect();
    if let Some(limit) = request["limit"].as_u64() {
        matches.truncate(limit as usize);
    }

    if matches.is_empty() {
        (200, String::new(), ndjson)
    } else {
        (200, matches.join("\n") + "\n", ndjson)
    }
}

fn mock_route_launch() -> (u16, String) {
    (
        200,
        r#"{"message":"Success","runId":"mock-run-id"}"#.to_string(),
    )
}

#[cfg(test)]
#[ctor::ctor(unsafe)]
fn init_test_eyre() {
    let _ = color_eyre::install();
}

/// Whether `text` names a `--flag` or a `` `snouty …` `` command: text that
/// MCP readers see names args by param and commands by tool.
pub fn names_a_flag_or_command(text: &str) -> bool {
    static FLAG: std::sync::LazyLock<regex::Regex> =
        std::sync::LazyLock::new(|| regex::Regex::new(r"(^|[\s(`])--[a-z]").unwrap());
    FLAG.is_match(text) || text.contains("`snouty ")
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;

    // The mock serves only what the server's default log filter keeps.
    #[test]
    fn mock_logs_keep_what_the_default_log_filter_keeps() {
        let keeps = |line: &str| passes_default_log_filter(&serde_json::from_str(line).unwrap());
        for kept in [
            r#"{"output_text":"x","source":{"container":"app","name":"app","stream":"out"}}"#,
            r#"{"antithesis_assert":{"hit":true},"source":{"container":"app","name":"app"}}"#,
            r#"{"output_text":"x","source":{"command_id":"c1","name":"setup"}}"#,
            r#"{"event":"init","source":{"name":"containers_meta"}}"#,
            r#"{"command":"main/x","source":{"name":"antithesis_test_composer"}}"#,
            r#"{"output_text":"x","source":{"container":"w","is_test_composer_command":true,"name":"main/x"}}"#,
            r#"{"fault":{"name":"clog"},"source":{"name":"fault_injector"}}"#,
            r#"{"info":{"message":"status"},"source":{"name":"fault_injector"}}"#,
            r#"{"source":{"name":"processes_terminated_with_signal"}}"#,
        ] {
            assert!(keeps(kept), "dropped: {kept}");
        }
        for dropped in [
            r#"{"antithesis_assert":{"hit":false},"source":{"container":"app","name":"app"}}"#,
            r#"{"antithesis_assert":{"hit":false},"source":{"command_id":"c1","name":"setup"}}"#,
            r#"{"output_text":"x","source":{"container":"app","name":"app","stream":"internal"}}"#,
            r#"{"output_text":"x","exclude_from_logs":true,"source":{"command_id":"c1","name":"setup"}}"#,
            r#"{"output_text":"Bootstrapping","source":{"name":"bootstrap","stream":"info"}}"#,
            r#"{"source":{"name":"fault_injector"}}"#,
        ] {
            assert!(!keeps(dropped), "kept: {dropped}");
        }
    }

    #[test]
    fn mock_cache_headers_follow_the_run_status() {
        let cache_control = |path: &str| mock_route("GET", path, "", false).3;
        // run-1 is completed, run-2 in progress.
        for (path, expected) in [
            ("/api/v0/runs/run-1", CACHEABLE_CACHE_CONTROL),
            ("/api/v0/runs/run-2", NO_CACHE_CACHE_CONTROL),
            (
                "/api/v0/runs/run-1/logs?input_hash=1&vtime=0.0",
                CACHEABLE_CACHE_CONTROL,
            ),
            (
                "/api/v0/runs/run-2/logs?input_hash=1&vtime=0.0",
                NO_CACHE_CACHE_CONTROL,
            ),
            (
                "/api/v0/runs/run-2/logs?input_hash=1&vtime=5.0",
                NO_CACHE_CACHE_CONTROL,
            ),
            ("/api/v0/runs/run-2/build_logs", CACHEABLE_CACHE_CONTROL),
            ("/api/v0/runs/run-1/properties", NO_CACHE_CACHE_CONTROL),
            ("/api/v0/runs/run-unknown", NO_CACHE_CACHE_CONTROL),
        ] {
            assert_eq!(cache_control(path), expected, "{path}");
        }
    }

    #[test]
    fn extract_quoted_literals_resolves_escapes() {
        assert_eq!(
            extract_quoted_literals(r#"contains({output_text: "slow request"})"#),
            vec!["slow request".to_string()]
        );
        // Escaped quotes and backslashes arrive resolved; the JS filter's
        // bare " " separators come out as literals too (callers drop blanks).
        assert_eq!(
            extract_quoted_literals(r#"filter(ev => (a + " ").includes("say \"hi\"\\"))"#),
            vec![" ".to_string(), r#"say "hi"\"#.to_string()]
        );
        assert!(extract_quoted_literals("matches({a: 1})").is_empty());
    }

    // The needles of a `runs events` query are its search terms, never the
    // literals its own helpers hold — even when a term reads like part of
    // the filter's syntax.
    #[test]
    fn query_needles_takes_the_search_terms_only() {
        let query = crate::event_set_dsl::substring_filter(&[
            "Raft".to_string(),
            r#"a "]) quote"#.to_string(),
            "http://etcd0".to_string(),
        ]);
        assert_eq!(
            query_needles(&query),
            vec![
                "raft".to_string(),
                r#"a "]) quote"#.to_string(),
                "http://etcd0".to_string()
            ]
        );
        // A query snouty did not build keeps every literal it holds.
        assert_eq!(
            query_needles(r#"contains({output_text: "slow request"})"#),
            vec!["slow request".to_string()]
        );
    }

    #[test]
    fn mock_query_param_decodes_form_encoded_value() {
        // reqwest form-encodes spaces as '+' and other bytes as %XX.
        let q = Some("q=slow+request&other=a%26b");
        assert_eq!(mock_query_param(q, "q"), Some("slow request".to_string()));
        assert_eq!(mock_query_param(q, "other"), Some("a&b".to_string()));
        assert_eq!(mock_query_param(q, "missing"), None);
        assert_eq!(mock_query_param(None, "q"), None);
    }

    #[test]
    fn mock_check_user_agent_requires_non_empty_header() {
        let with = "GET /api/v0/runs HTTP/1.1\r\nUser-Agent: snouty/0.0.0\r\n\r\n";
        let lowercase = "GET /api/v0/runs HTTP/1.1\r\nuser-agent: snouty/0.0.0\r\n\r\n";
        let empty = "GET /api/v0/runs HTTP/1.1\r\nUser-Agent:   \r\n\r\n";
        let missing = "GET /api/v0/runs HTTP/1.1\r\n\r\n";

        assert!(mock_check_user_agent(with));
        assert!(mock_check_user_agent(lowercase));
        assert!(!mock_check_user_agent(empty));
        assert!(!mock_check_user_agent(missing));
    }

    #[test]
    fn mock_route_search_events_ends_the_stream_at_limit() {
        let body = |limit: Option<u64>| {
            let mut request = serde_json::json!({
                "query": r#"contains({output_text: "parallel_driver_fetch"})"#,
            });
            if let Some(limit) = limit {
                request["limit"] = limit.into();
            }
            request.to_string()
        };

        let (status, all, _) = mock_route_search_events("run-1", &body(None));
        assert_eq!(status, 200);
        assert_eq!(all.lines().count(), 3, "fixture should match three events");

        let (status, capped, _) = mock_route_search_events("run-1", &body(Some(1)));
        assert_eq!(status, 200);
        assert_eq!(capped.lines().count(), 1);
        assert!(
            capped.contains(r#""vtime":"400.5""#),
            "the first match should be retained, got: {capped}"
        );

        let (status, out, _) = mock_route_search_events("run-1", &body(Some(1000)));
        assert_eq!(status, 400, "got: {out}");
        assert!(out.contains("out of the range"), "got: {out}");
    }

    #[test]
    fn mock_route_execute_command_branches_on_script() {
        let body = |script: &str, timeout: u64| {
            format!(
                r#"{{"moment":{{"input_hash":"-1","vtime":1.0}},"script":"{script}","timeout_seconds":{timeout}}}"#
            )
        };

        // The default script succeeds with output on both streams, and the
        // response moments carry the branch hash, never the requested one.
        let (status, out) = mock_route_execute_command("run-2", &body("uname -a", 30));
        assert_eq!(status, 200);
        assert!(out.contains(r#""stream":"error""#), "got: {out}");
        assert!(out.ends_with('\n'));
        assert!(out.contains(MOCK_EXEC_BRANCH_HASH));
        assert!(!out.contains(r#""input_hash":"-1""#), "got: {out}");

        let (_, out) = mock_route_execute_command("run-2", &body("exit 5", 30));
        assert!(out.contains(r#""exit_code":5"#), "got: {out}");

        let (_, out) = mock_route_execute_command("run-2", &body("sleep 60", 30));
        assert!(
            out.ends_with(
                "{\"status\":\"timed_out\",\"last_moment\":{\"input_hash\":\"-8206006569229276678\",\"vtime\":\"398.491\"}}\n"
            ),
            "got: {out}"
        );

        let (_, out) = mock_route_execute_command("run-2", &body("print-request", 45));
        assert!(out.contains("timeout_seconds=45"), "got: {out}");

        let (_, out) = mock_route_execute_command("run-2", &body("truncate-stream", 30));
        assert!(!out.contains("exited"), "got: {out}");
        assert!(!out.contains("timed_out"), "got: {out}");
    }

    #[test]
    fn mock_route_execute_command_requires_a_live_session() {
        let body = r#"{"moment":{"input_hash":"-1","vtime":1.0},"script":"uname -a"}"#;
        // run-1 is completed: no live session, the API's verbatim 400.
        let (status, out) = mock_route_execute_command("run-1", body);
        assert_eq!(status, 400);
        assert_eq!(
            out,
            r#"{"message":"Run run-1 has ended. Commands require an active run."}"#
        );
        // Unknown runs 404 with the live endpoint's unhelpful body, which
        // never names the run — snouty's "run not found" translation depends
        // on the status, not the message.
        let (status, out) = mock_route_execute_command("no-such-run", body);
        assert_eq!(status, 404);
        assert_eq!(out, MOCK_BARE_404_BODY);
    }

    // The CLI reads only the cancel 404's status, so the spec cannot tell the
    // two bodies apart.
    #[test]
    fn mock_cancel_run_404_body_depends_on_the_id_shape() {
        let id = "00000000000000000000000000000000-65-0";
        assert_eq!(
            mock_route_cancel_run(id),
            (
                404,
                format!(r#"{{"error":"User Input Error: Unknown experiment id {id}"}}"#)
            )
        );
        assert_eq!(
            mock_route_cancel_run("no-such-run"),
            (404, MOCK_CANCEL_404_BODY.to_string())
        );
    }

    #[test]
    fn mock_request_body_splits_after_headers() {
        let request = "POST /x HTTP/1.1\r\nContent-Length: 2\r\n\r\n{}";
        assert_eq!(mock_request_body(request), "{}");
        assert_eq!(mock_request_body("GET /x HTTP/1.1\r\n\r\n"), "");
        assert_eq!(mock_request_body("garbage"), "");
    }

    #[test]
    fn mock_find_header_end_locates_the_blank_line() {
        assert_eq!(
            mock_find_header_end(b"POST /x HTTP/1.1\r\nA: b\r\n\r\nbody"),
            Some(26)
        );
        assert_eq!(mock_find_header_end(b"POST /x HTTP/1.1\r\nA: b\r\n"), None);
    }

    #[test]
    fn docker_info_supports_linux_registry_decides_by_os_type() {
        // Empty output is tolerated: an old or terse runtime still counts.
        assert!(docker_info_supports_linux_registry(""));
        assert!(docker_info_supports_linux_registry("\n"));
        // Linux matches case-insensitively.
        assert!(docker_info_supports_linux_registry("linux\n"));
        assert!(docker_info_supports_linux_registry("Linux\n"));
        // Any other OSType is rejected.
        assert!(!docker_info_supports_linux_registry("windows\n"));
    }

    #[cfg(unix)]
    #[test]
    fn oci_registry_drop_removes_container_by_name() {
        let dir = tempfile::tempdir().unwrap();
        let log_path = dir.path().join("runtime.log");
        let runtime_path = dir.path().join("stub-runtime.sh");
        write_script(
            &runtime_path,
            &format!(
                "printf '%s\n' \"$*\" >> \"{}\"\nexit 0\n",
                log_path.display()
            ),
        );

        let child = Command::new("sleep").arg("30").spawn().unwrap();
        let container_name = "snouty-test-registry-drop".to_string();

        {
            let _registry = OCIRegistry {
                host_port: "127.0.0.1:5000".to_string(),
                owned: Some(OwnedRegistry {
                    child,
                    runtime: runtime_path.display().to_string(),
                    container_name: container_name.clone(),
                    log: tempfile::NamedTempFile::new().unwrap(),
                }),
            };
        }

        let log = fs::read_to_string(log_path).unwrap();
        assert!(
            log.lines()
                .any(|line| line == format!("rm -f {container_name}")),
            "expected cleanup command in log, got: {log}"
        );
    }

    /// A stub runtime that logs its arguments, and has `registry:2` in its
    /// store when `local` is true. Returns the runtime and its log.
    #[cfg(unix)]
    fn stub_registry_runtime(dir: &std::path::Path, local: bool) -> (String, std::path::PathBuf) {
        let log_path = dir.join("runtime.log");
        let runtime_path = dir.join("stub-runtime.sh");
        let inspect_status = u8::from(!local);
        write_script(
            &runtime_path,
            &format!(
                "printf '%s\n' \"$*\" >> \"{}\"\n\
                 [ \"$1\" = image ] && exit {inspect_status}\nexit 0\n",
                log_path.display()
            ),
        );
        (runtime_path.to_str().unwrap().to_string(), log_path)
    }

    #[cfg(unix)]
    #[test]
    fn ensure_registry_image_available_pulls_registry_image() {
        let dir = tempfile::tempdir().unwrap();
        let (runtime, log_path) = stub_registry_runtime(dir.path(), false);

        assert_eq!(ensure_registry_image_available(&runtime), Ok(()));

        let log = fs::read_to_string(log_path).unwrap();
        assert_eq!(
            log.lines()
                .filter(|line| *line == "pull registry:2")
                .count(),
            1,
            "a pull that works must not be retried, got: {log}"
        );
    }

    #[cfg(unix)]
    #[test]
    fn ensure_registry_image_available_skips_the_pull_of_a_local_image() {
        let dir = tempfile::tempdir().unwrap();
        let (runtime, log_path) = stub_registry_runtime(dir.path(), true);

        assert_eq!(ensure_registry_image_available(&runtime), Ok(()));

        let log = fs::read_to_string(log_path).unwrap();
        assert!(
            !log.lines().any(|line| line.starts_with("pull")),
            "expected no pull, got: {log}"
        );
    }
}
