use std::ffi::{OsStr, OsString};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::Arc;
use std::time::Duration;

use base64::{Engine as _, prelude::BASE64_STANDARD};
use color_eyre::{
    Section, SectionExt,
    eyre::{Context, OptionExt, Report, Result, bail, eyre},
};

use crate::digest::Sha256Digest;
use crate::docker_credential::{CRED_HELPER, HELPER_NAME};
use crate::error::user_error;
use crate::process::{output_async, output_with_timeout};
use crate::registry::{self, Registry};
use crate::settings::{
    ANTITHESIS_PROFILE_ENV_VAR_NAME, ANTITHESIS_REGISTRY_VAR_NAME, CONTAINER_ENGINE_VAR_NAME,
    ContainerEngine, SNOUTY_SETTINGS_PATH_VAR_NAME, Settings, mkdir,
};

/// Wall-clock budget for each synchronous docker/podman call made while
/// discovering test commands (`ps`, `exec test -d`, `cp`). Discovery runs on
/// the current-thread runtime between the two `validate` timeout windows, so a
/// wedged daemon or a flapping container could otherwise block it — and the
/// whole CLI — forever, with neither `--timeout` nor ctrl+c able to interrupt a
/// blocking `Command`. These calls are normally sub-second; the generous bound
/// only exists to convert an indefinite hang into a clear error.
pub const DISCOVERY_COMMAND_TIMEOUT: Duration = Duration::from_secs(60);

/// The platform a test run executes.
pub const AMD64_PLATFORM: &str = "linux/amd64";

/// A container image's CPU architecture, as reported by the runtime.
///
/// Local simulation also runs ARM64 images. Other architectures keep the raw
/// runtime string so errors can name the image's architecture.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Architecture {
    /// `amd64` (x86-64) — the only architecture Antithesis runs.
    Amd64,
    /// `arm64` (`AArch64`) — used by local simulation.
    Arm64,
    /// Any other architecture; carries the runtime's raw name for diagnostics.
    Other(String),
}

impl Architecture {
    /// The platform of a Linux image of this architecture, such as
    /// `linux/amd64`, as `--platform` takes it.
    pub fn linux_platform(&self) -> String {
        format!("linux/{self}")
    }
}

impl From<&str> for Architecture {
    fn from(arch: &str) -> Self {
        match arch {
            "amd64" => Architecture::Amd64,
            "arm64" => Architecture::Arm64,
            other => Architecture::Other(other.to_string()),
        }
    }
}

impl std::fmt::Display for Architecture {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Architecture::Amd64 => f.write_str("amd64"),
            Architecture::Arm64 => f.write_str("arm64"),
            Architecture::Other(arch) => f.write_str(arch),
        }
    }
}

/// What `image inspect` reports about a local image.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ImageDetails {
    /// The content ID.
    pub id: Sha256Digest,
    pub architecture: Architecture,
}

/// The tenant registry credential that `snouty launch` presents when it
/// pushes: [`registry::USERNAME`] and `secret`, for `registry`.
/// `settings_path` and `profile` are the `--settings` and `--profile` flags
/// of the launch. A `docker-credential-snouty` that the engine runs gets them
/// in its environment, so that it resolves the settings of the launch.
pub struct TenantRegistryAuth {
    pub registry: Registry,
    pub secret: String,
    pub settings_path: Option<PathBuf>,
    pub profile: Option<String>,
}

/// The environment of each push and manifest round trip to `registry`, which
/// [`ContainerRuntime::use_tenant_registry_auth`] prepares. Other round trips get
/// none of it: podman with `REGISTRY_AUTH_FILE` ignores its own auth files.
#[derive(Clone)]
struct TenantRegistryEnv {
    registry: Registry,
    env: Vec<(&'static str, OsString)>,
    /// The podman auth file that `env` names, deleted with the last clone of
    /// the runtime.
    _auth_file: Option<Arc<tempfile::NamedTempFile>>,
}

impl TenantRegistryEnv {
    /// `env`, plus the registry and the `--settings` and `--profile` flags of
    /// `auth`. The helper needs the registry because no setting names the
    /// registry that the tenant reports.
    fn new(
        auth: TenantRegistryAuth,
        mut env: Vec<(&'static str, OsString)>,
        auth_file: Option<tempfile::NamedTempFile>,
    ) -> Self {
        env.push((
            ANTITHESIS_REGISTRY_VAR_NAME,
            auth.registry.to_string().into(),
        ));
        env.extend(
            auth.settings_path
                .map(|path| (SNOUTY_SETTINGS_PATH_VAR_NAME, path.into_os_string())),
        );
        env.extend(
            auth.profile
                .map(|profile| (ANTITHESIS_PROFILE_ENV_VAR_NAME, profile.into())),
        );
        Self {
            registry: auth.registry,
            env,
            _auth_file: auth_file.map(Arc::new),
        }
    }

    /// The environment for a round trip to the registry of `image_ref`.
    fn env_for(&self, image_ref: &str) -> impl Iterator<Item = (&'static str, &OsStr)> {
        // Only the host counts: the rest of an image reference, such as
        // `team/app:V1`, is not a registry path.
        let host = image_ref.split('/').next().unwrap_or_default();
        let covers = host
            .parse::<Registry>()
            .is_ok_and(|registry| registry.authority() == self.registry.authority());
        self.env
            .iter()
            .filter(move |_| covers)
            .map(|(name, value)| (*name, value.as_os_str()))
    }
}

/// The `major.minor.patch` in a `--version` banner, such as
/// `Docker version 27.4.0, build bde2b89`.
fn parse_container_engine_version(output: &str) -> Option<(u64, u64, u64)> {
    static VERSION: std::sync::LazyLock<regex::Regex> =
        std::sync::LazyLock::new(|| regex::Regex::new(r"version (\d+)\.(\d+)\.(\d+)").unwrap());
    let captures = VERSION.captures(output)?;
    let part = |i: usize| captures[i].parse().ok();
    Some((part(1)?, part(2)?, part(3)?))
}

/// Trait representing a container runtime (podman or docker).
pub trait ContainerRuntime: Send + Sync {
    /// The CLI command name (e.g. "podman" or "docker").
    fn name(&self) -> &str;

    /// The underlying engine, independent of which binary invokes it. These
    /// diverge only for podman-in-disguise (podman installed as the `docker`
    /// binary), where [`name`](Self::name) is `"docker"` but the engine is
    /// really podman.
    fn engine_kind(&self) -> ContainerEngine;

    /// The client's release, as `(major, minor, patch)`, from `--version`,
    /// which the client answers without the daemon.
    fn version(&self) -> Result<(u64, u64, u64)> {
        let runtime = self.name();
        let mut command = Command::new(runtime);
        command.arg("--version");
        let output = output_with_timeout(command, DISCOVERY_COMMAND_TIMEOUT)
            .wrap_err_with(|| format!("failed to run '{runtime} --version'"))?;
        parse_container_engine_version(&String::from_utf8_lossy(&output.stdout))
            .ok_or_else(|| eyre!("'{runtime} --version' printed no version"))
    }

    /// Clone into a boxed trait object.
    fn clone_box(&self) -> Box<dyn ContainerRuntime>;

    /// Return a [`Command`] pre-configured with the runtime binary and given
    /// args.
    fn command(&self, args: &[&str]) -> Command {
        let mut cmd = Command::new(self.name());
        cmd.args(args);
        cmd
    }

    /// Return a [`tokio::process::Command`] pre-configured with the runtime
    /// binary and given args.
    fn tokio_command(&self, args: &[&str]) -> tokio::process::Command {
        self.command(args).into()
    }

    /// Whether `image inspect` and `image save` take `--platform`.
    fn takes_image_platform(&self) -> bool {
        false
    }

    /// The arguments that select `platform` for `image inspect` and
    /// `image save`, when the engine takes one. Without them the engine picks
    /// the image for the host, and callers compare the architecture that
    /// `image inspect` reports.
    fn image_platform_args(&self, platform: Option<&Architecture>) -> Vec<String> {
        match platform {
            Some(platform) if self.takes_image_platform() => {
                vec!["--platform".into(), platform.linux_platform()]
            }
            _ => Vec::new(),
        }
    }

    /// The `DOCKER_HOST` value `docker-compose` should use to drive this
    /// runtime's container engine, or `None` to use docker-compose's default
    /// (the Docker daemon). Returns `Err` when the engine's API socket is
    /// required but unavailable. The default targets the Docker daemon.
    fn engine_docker_host(&self) -> Result<Option<String>> {
        Ok(None)
    }

    /// Present `auth` on each [`image_push`](Self::image_push) and
    /// [`remote_manifest`](Self::remote_manifest) to the registry of `auth`.
    fn use_tenant_registry_auth(&mut self, auth: TenantRegistryAuth);

    /// Push `image_ref`, which names no digest, to the registry, and return
    /// it pinned to the pushed digest (`name:tag@sha256:...`). The tag stays
    /// as provenance: a run still shows which tag the digest came from.
    fn image_push(&self, image_ref: &str) -> Result<String>;

    /// Return whether the image is available in the local image store, for
    /// `platform` if given.
    fn image_exists(&self, image_ref: &str, platform: Option<&Architecture>) -> Result<bool> {
        let runtime = self.name();
        let output = self
            .command(&["image", "inspect"])
            .args(self.image_platform_args(platform))
            .arg(image_ref)
            .output()
            .wrap_err(format!("failed to run '{runtime} image inspect'"))?;
        image_exists_from_inspect_output(runtime, image_ref, &output)
    }

    /// Inspect a local image, for `platform` if given.
    fn image_inspect(
        &self,
        image_ref: &str,
        platform: Option<&Architecture>,
    ) -> Result<ImageDetails> {
        #[derive(serde::Deserialize)]
        struct Inspect {
            #[serde(rename = "Id")]
            id: String,
            #[serde(rename = "Architecture")]
            architecture: String,
        }

        let runtime = self.name();
        let output = self
            .command(&["image", "inspect"])
            .args(self.image_platform_args(platform))
            .arg(image_ref)
            .output()
            .wrap_err(format!("failed to run '{runtime} image inspect'"))?;

        if !output.status.success() {
            let stderr = String::from_utf8_lossy(&output.stderr);
            let stdout = String::from_utf8_lossy(&output.stdout);
            return Err(eyre!("'{runtime} image inspect {image_ref}' failed"))
                .with_section(move || stdout.trim().to_string().header("Stdout:"))
                .with_section(move || stderr.trim().to_string().header("Stderr:"));
        }

        let images: Vec<Inspect> = serde_json::from_slice(&output.stdout).wrap_err(format!(
            "'{runtime} image inspect {image_ref}' returned invalid JSON"
        ))?;
        let image = images
            .into_iter()
            .next()
            .ok_or_else(|| eyre!("'{runtime} image inspect {image_ref}' returned no image"))?;
        if image.architecture.is_empty() {
            return Err(eyre!(
                "'{runtime} image inspect {image_ref}' returned empty architecture"
            ));
        }
        Ok(ImageDetails {
            id: Sha256Digest::from_image_id(&image.id)
                .wrap_err_with(|| format!("'{runtime} image inspect {image_ref}'"))?,
            architecture: Architecture::from(image.architecture.as_str()),
        })
    }

    /// Read the `repo@sha256:...` digest references the local store associates
    /// with an image.
    ///
    /// Entries recorded by pulls are ground truth (the digest the registry
    /// actually served), but both podman and docker (containerd store) also
    /// synthesize entries for names an image was merely tagged with — so an
    /// entry does NOT prove the named registry serves the digest. Verify with
    /// [`remote_manifest`](Self::remote_manifest) before relying on one.
    fn image_repo_digests(&self, image_ref: &str) -> Result<Vec<String>> {
        let runtime = self.name();
        let output = Command::new(runtime)
            .args(["image", "inspect", image_ref])
            .output()
            .wrap_err_with(|| format!("failed to run '{runtime} image inspect'"))?;
        if !output.status.success() {
            let stderr = String::from_utf8_lossy(&output.stderr);
            return Err(eyre!("'{runtime} image inspect {image_ref}' failed"))
                .with_section(move || stderr.trim().to_string().header("Stderr:"));
        }
        let parsed: serde_json::Value = serde_json::from_slice(&output.stdout)
            .wrap_err_with(|| format!("failed to parse '{runtime} image inspect' output"))?;
        Ok(parsed
            .get(0)
            .and_then(|img| img.get("RepoDigests"))
            .and_then(|d| d.as_array())
            .map_or_default(|entries| {
                entries
                    .iter()
                    .filter_map(|v| v.as_str().map(str::to_string))
                    .collect()
            }))
    }

    /// Ask the registry named by `image_ref` (typically `repo@sha256:...`)
    /// whether it serves that manifest — a manifest-only API round trip via
    /// `{runtime} manifest inspect`, with the registry auth when it covers
    /// that registry, and else the runtime's own auth. The runtime's own TLS
    /// configuration applies. Never pulls or pushes anything.
    ///
    /// Every failure (missing manifest, auth, unreachable registry, or a
    /// runtime that can't inspect this manifest kind — podman errors on
    /// single-platform manifests) maps to [`RemoteManifest::NotFound`]:
    /// callers fall back to pushing, so degraded networks or runtime quirks
    /// can only cause extra uploads, never a bad pin.
    fn remote_manifest(&self, image_ref: &str) -> RemoteManifest;

    /// The runtime's flag that lets `manifest inspect` and `push` reach a
    /// plain-HTTP registry.
    fn insecure_registry_flag(&self) -> &'static str;

    /// Tag an image with a new reference.
    fn image_tag(&self, src: &str, dst: &str) -> Result<()> {
        let runtime = self.name();
        let output = Command::new(runtime)
            .args(["tag", src, dst])
            .output()
            .wrap_err(format!("failed to run '{runtime} tag'"))?;
        if !output.status.success() {
            let stderr = String::from_utf8_lossy(&output.stderr);
            return Err(eyre!("'{runtime} tag {src} {dst}' failed"))
                .with_section(move || stderr.trim().to_string().header("Stderr:"));
        }
        Ok(())
    }

    /// Build a container image from a directory.
    ///
    /// When `dockerfile` is `Some`, the given path is passed via `-f`.
    /// When `None`, a scratch image containing the directory contents is built
    /// via an implicit `FROM scratch\nCOPY . /\n` Dockerfile piped to stdin.
    ///
    /// When `platform` is `Some`, passes `--platform <platform>` to the build.
    fn build_image(
        &self,
        dir: &Path,
        image_ref: &str,
        dockerfile: Option<&Path>,
        platform: Option<&str>,
    ) -> Result<()> {
        let runtime = self.name();
        let scratch = dockerfile.is_none();

        let mut cmd = Command::new(runtime);
        cmd.args(["build", "-t", image_ref]);
        if let Some(platform) = platform {
            cmd.args(["--platform", platform]);
        }
        if let Some(df) = dockerfile {
            cmd.args(["-f", &df.display().to_string()]);
        } else {
            cmd.args(["-f", "-"]);
        }
        cmd.arg(".")
            .current_dir(dir)
            .stderr(std::process::Stdio::piped())
            .stdout(std::process::Stdio::piped());
        if scratch {
            cmd.stdin(std::process::Stdio::piped());
        }

        let mut child = cmd
            .spawn()
            .wrap_err(format!("failed to start '{runtime} build'"))?;

        if scratch && let Some(stdin) = child.stdin.take() {
            write_build_stdin(stdin, b"FROM scratch\nCOPY . /\n")
                .wrap_err("failed to write Dockerfile to stdin")?;
        }

        let output = child
            .wait_with_output()
            .wrap_err(format!("failed to wait for '{runtime} build'"))?;

        if !output.status.success() {
            let stderr = String::from_utf8_lossy(&output.stderr);
            let stdout = String::from_utf8_lossy(&output.stdout);
            return Err(eyre!("'{runtime} build' failed"))
                .with_section(move || stdout.trim().to_string().header("Stdout:"))
                .with_section(move || stderr.trim().to_string().header("Stderr:"));
        }

        Ok(())
    }

    /// Build a scratch image from the contents of `config_dir` and push it.
    /// Callers are responsible for validating the directory beforehand
    /// (typically via [`crate::config::detect_config`]). Returns the pinned
    /// image reference.
    ///
    /// The image is always built for `linux/amd64` (x86-64) because Antithesis
    /// does not support arm64, and the host may well be an arm machine.
    fn build_and_push_config_image(&self, config_dir: &Path, image_ref: &str) -> Result<String> {
        eprintln!("Building config image: {image_ref}");
        self.build_image(config_dir, image_ref, None, Some(AMD64_PLATFORM))?;

        eprintln!("Pushing config image: {image_ref}");
        // image_push pins to `name:tag@digest`, but Antithesis's config-image
        // validator rejects a reference carrying both a :tag and an @digest
        // (a bug in the validator), so identify the image by digest alone.
        let pinned = digest_only_ref(&self.image_push(image_ref)?);
        eprintln!("Config image pushed successfully: {pinned}");
        Ok(pinned)
    }

    /// Copy the Antithesis test-template tree (`/opt/antithesis/test/v1`)
    /// out of a container into `dst`. Returns [`TestTemplates::Absent`]
    /// when the directory does not exist inside the container — a normal
    /// outcome for services that don't define any test commands. Real cp
    /// failures (permission denied, runtime errors, etc.) are returned as
    /// `Err` with stderr attached.
    ///
    /// When `running` is true, performs an unambiguous pre-flight existence
    /// check via `runtime exec <id> test -d <path>`. When false (stopped or
    /// not-yet-started containers — exec is unavailable), falls back to
    /// attempting the cp and inspecting stderr to distinguish absence from
    /// real errors.
    fn extract_test_templates(
        &self,
        container_id: &str,
        dst: &Path,
        running: bool,
    ) -> Result<TestTemplates> {
        if running {
            match self.container_path_kind(container_id, TEST_TEMPLATES_PATH)? {
                PathKind::Missing => return Ok(TestTemplates::Absent),
                // For OtherOrUnknown, exec succeeded but the path isn't a
                // directory, or the pre-flight is inconclusive. Fall through
                // to cp and let it produce the diagnostic.
                PathKind::Directory | PathKind::OtherOrUnknown => {}
            }
        }

        let runtime = self.name();
        let src_arg = format!("{container_id}:{TEST_TEMPLATES_PATH}");
        let mut cp_cmd = Command::new(runtime);
        cp_cmd.args(["cp", &src_arg, &dst.display().to_string()]);
        let output = output_with_timeout(cp_cmd, DISCOVERY_COMMAND_TIMEOUT)
            .wrap_err_with(|| format!("failed to run '{runtime} cp'"))?;

        if !output.status.success() {
            let stderr = String::from_utf8_lossy(&output.stderr);
            if stderr_indicates_missing_source(&stderr) {
                return Ok(TestTemplates::Absent);
            }
            return Err(eyre!("'{runtime} cp' failed"))
                .with_section(move || stderr.trim().to_string().header("Stderr:"));
        }

        Ok(TestTemplates::Present)
    }

    /// Names of every volume in the engine.
    fn volume_names(&self) -> Result<Vec<String>> {
        let runtime = self.name();
        let mut cmd = Command::new(runtime);
        cmd.args(["volume", "ls", "--format", "{{.Name}}"]);
        let output = output_with_timeout(cmd, DISCOVERY_COMMAND_TIMEOUT)
            .wrap_err_with(|| format!("failed to run '{runtime} volume ls'"))?;
        if !output.status.success() {
            let stderr = String::from_utf8_lossy(&output.stderr);
            return Err(eyre!("'{runtime} volume ls' failed"))
                .with_section(move || stderr.trim().to_string().header("Stderr:"));
        }
        Ok(String::from_utf8_lossy(&output.stdout)
            .lines()
            .map(str::to_string)
            .collect())
    }

    /// Probe whether `path` exists inside `container_id` (must be running).
    /// Runs `runtime exec <id> test -d <path>`; exit 0 → Directory, exit 1 →
    /// Missing, any other failure (no shell, container died, etc.) →
    /// `OtherOrUnknown` so callers fall back to cp.
    fn container_path_kind(&self, container_id: &str, path: &str) -> Result<PathKind> {
        let runtime = self.name();
        let mut exec_cmd = Command::new(runtime);
        exec_cmd.args(["exec", container_id, "test", "-d", path]);
        let output = output_with_timeout(exec_cmd, DISCOVERY_COMMAND_TIMEOUT)
            .wrap_err_with(|| format!("failed to run '{runtime} exec'"))?;
        match output.status.code() {
            Some(0) => Ok(PathKind::Directory),
            Some(1) => Ok(PathKind::Missing),
            _ => Ok(PathKind::OtherOrUnknown),
        }
    }
}

/// `{runtime} manifest inspect image_ref` with `command`, which has the
/// registry env for `image_ref` (see [`ContainerRuntime::remote_manifest`]).
fn manifest_inspect(mut command: Command, insecure_flag: &str, image_ref: &str) -> RemoteManifest {
    command.args(["manifest", "inspect"]);
    if is_plain_http_registry(image_ref) {
        command.arg(insecure_flag);
    }
    match command.arg(image_ref).output() {
        Ok(output) if output.status.success() => classify_manifest_json(&output.stdout),
        _ => RemoteManifest::NotFound,
    }
}

/// Write `data` to the stdin of a build. A build that exits before it reads
/// stdin breaks the pipe. Ignore `BrokenPipe`: the build's exit status and
/// stderr then report the failure, which tells the user more than a broken
/// pipe does.
fn write_build_stdin(mut stdin: impl Write, data: &[u8]) -> std::io::Result<()> {
    match stdin.write_all(data) {
        Err(e) if e.kind() == std::io::ErrorKind::BrokenPipe => Ok(()),
        other => other,
    }
}

/// Result of [`ContainerRuntime::container_path_kind`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PathKind {
    /// Path exists and is a directory.
    Directory,
    /// Path does not exist inside the container.
    Missing,
    /// Pre-flight inconclusive (no `test` binary, exec failed, etc.).
    OtherOrUnknown,
}

/// Standard path inside a container where Antithesis test templates live.
pub const TEST_TEMPLATES_PATH: &str = "/opt/antithesis/test/v1";

/// Result of [`ContainerRuntime::extract_test_templates`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TestTemplates {
    /// Templates were present and copied into the destination directory.
    Present,
    /// The container does not have an Antithesis test-templates directory.
    Absent,
}

/// Match patterns `docker cp` and `podman cp` emit when the source path
/// doesn't exist inside the container. Used only as a fallback for stopped
/// containers where the `test -d` pre-flight can't run.
///
/// The loose substring `"no such file"` (without "or directory") is
/// deliberately excluded — it matches destination-side messages too.
fn stderr_indicates_missing_source(stderr: &str) -> bool {
    let s = stderr.to_ascii_lowercase();
    s.contains("could not find the file")
        || s.contains("no such file or directory")
        || s.contains("does not exist in container")
        || s.contains("could not be found on container")
}

#[derive(Clone)]
pub struct PodmanRuntime {
    cmd: String,
    registry_env: Option<TenantRegistryEnv>,
}

impl PodmanRuntime {
    pub fn new(cmd: impl Into<String>) -> Self {
        Self {
            cmd: cmd.into(),
            registry_env: None,
        }
    }

    /// The host-side path of the podman machine's forwarded API socket, or
    /// `None` when there's no machine (e.g. native Linux podman). Used on macOS,
    /// where podman runs in a VM and the host can't reach the in-VM socket.
    fn podman_machine_socket(&self) -> Option<String> {
        let output = Command::new(&self.cmd)
            .args([
                "machine",
                "inspect",
                "--format",
                "{{.ConnectionInfo.PodmanSocket.Path}}",
            ])
            .output()
            .ok()?;
        if !output.status.success() {
            return None;
        }
        let path = String::from_utf8_lossy(&output.stdout).trim().to_string();
        if path.is_empty() || path == "<no value>" {
            None
        } else {
            Some(resolve_machine_socket_path(path))
        }
    }
}

/// Resolve the podman machine API socket path to one that actually exists.
///
/// podman recomputes this path from the current `TMPDIR` on every invocation
/// (falling back to `/tmp` when unset), while the socket itself was bound
/// under the `TMPDIR` in effect at `podman machine start`. When those
/// environments differ, the reported path doesn't exist — probe the sibling
/// locations the path is derived from before giving up. If no candidate
/// exists, return the reported path unchanged and let docker-compose surface
/// its connection error naming it.
fn resolve_machine_socket_path(reported: String) -> String {
    let reported_path = Path::new(&reported);
    if reported_path.exists() {
        return reported;
    }
    let Some(file_name) = reported_path.file_name() else {
        return reported;
    };
    let mut candidates = Vec::new();
    if let Some(tmpdir) = std::env::var_os("TMPDIR") {
        candidates.push(
            std::path::PathBuf::from(tmpdir)
                .join("podman")
                .join(file_name),
        );
    }
    candidates.push(std::path::PathBuf::from("/tmp/podman").join(file_name));
    for candidate in candidates {
        if candidate.exists() {
            return candidate.to_string_lossy().into_owned();
        }
    }
    reported
}

impl ContainerRuntime for PodmanRuntime {
    fn name(&self) -> &str {
        &self.cmd
    }

    fn engine_kind(&self) -> ContainerEngine {
        ContainerEngine::Podman
    }

    fn clone_box(&self) -> Box<dyn ContainerRuntime> {
        Box::new(self.clone())
    }

    /// Point docker-compose at podman's Docker-compatible API socket so podman
    /// backs Compose. Only the socket path is needed here; if the socket isn't
    /// actually listening, docker-compose surfaces its own clear, platform-
    /// agnostic connection error naming the path.
    fn engine_docker_host(&self) -> Result<Option<String>> {
        // On macOS, podman runs inside a VM. `podman info` reports the
        // in-VM socket path, which the host can't reach — the host-forwarded
        // socket comes from `podman machine inspect` instead.
        if cfg!(target_os = "macos")
            && let Some(path) = self.podman_machine_socket()
        {
            return Ok(Some(format!("unix://{path}")));
        }

        let output = Command::new(&self.cmd)
            .args(["info", "--format", "{{.Host.RemoteSocket.Path}}"])
            .output()
            .wrap_err_with(|| format!("failed to run '{} info'", self.cmd))?;

        if !output.status.success() {
            let stderr = String::from_utf8_lossy(&output.stderr);
            return Err(eyre!(
                "'{} info' failed while detecting the podman API socket",
                self.cmd
            ))
            .with_section(move || stderr.trim().to_string().header("Stderr:"));
        }

        let path = String::from_utf8_lossy(&output.stdout).trim().to_string();
        if path.is_empty() {
            return Err(eyre!(
                "could not determine podman's API socket path; set DOCKER_HOST to a reachable container engine"
            ));
        }
        Ok(Some(format!("unix://{path}")))
    }

    fn insecure_registry_flag(&self) -> &'static str {
        "--tls-verify=false"
    }

    /// Without the registry env, podman pushes with its own credentials.
    fn use_tenant_registry_auth(&mut self, auth: TenantRegistryAuth) {
        match podman_registry_env(auth, crate::settings::global_settings_dir()) {
            Ok(env) => self.registry_env = Some(env),
            // A bare eprintln, not log::warn!: the notice must reach stderr
            // independent of RUST_LOG.
            Err(err) => eprintln!("warning: {err:#}, so podman pushes with its own credentials"),
        }
    }

    fn remote_manifest(&self, image_ref: &str) -> RemoteManifest {
        let mut command = Command::new(&self.cmd);
        command.envs(
            self.registry_env
                .iter()
                .flat_map(|env| env.env_for(image_ref)),
        );
        manifest_inspect(command, self.insecure_registry_flag(), image_ref)
    }

    fn image_push(&self, image_ref: &str) -> Result<String> {
        let mut args = vec!["push"];
        if is_plain_http_registry(image_ref) {
            args.push(self.insecure_registry_flag());
        }

        let digestfile =
            tempfile::NamedTempFile::new().wrap_err("failed to create temporary digest file")?;
        let digestfile_arg = format!("--digestfile={}", digestfile.path().display());
        args.push(&digestfile_arg);

        args.push(image_ref);

        let output = Command::new(&self.cmd)
            .envs(
                self.registry_env
                    .iter()
                    .flat_map(|env| env.env_for(image_ref)),
            )
            .args(&args)
            .output()
            .wrap_err(format!("failed to run '{} push'", self.cmd))?;

        if !output.status.success() {
            let stderr = String::from_utf8_lossy(&output.stderr);
            let stdout = String::from_utf8_lossy(&output.stdout);
            return Err(eyre!("'{} push' failed", self.cmd))
                .with_section(move || stdout.trim().to_string().header("Stdout:"))
                .with_section(move || stderr.trim().to_string().header("Stderr:"));
        }

        let digest = std::fs::read_to_string(digestfile.path())
            .wrap_err("failed to read digest file")?
            .trim()
            .to_string();
        Ok(format!("{image_ref}@{digest}"))
    }
}

/// The variable that podman reads the path of its auth file from.
const REGISTRY_AUTH_FILE_ENV: &str = "REGISTRY_AUTH_FILE";

/// The variable that Docker CLI 28.3.0 and later read registry credentials
/// from, in the `auths` format of `config.json` (docker/cli#6008).
const DOCKER_AUTH_CONFIG_ENV: &str = "DOCKER_AUTH_CONFIG";

/// The variable that podman searches for its credential helpers.
const PATH_ENV: &str = "PATH";

/// The registry env of podman. Podman never gets the secret in a file: it
/// gets an auth file that sends it to the credential helper [`HELPER_NAME`],
/// which writes the secret to a pipe, and a `PATH` with `config_dir` first,
/// after a link of the helper to snouty there. `config_dir` already holds the
/// credentials, so a user who can write it can already read them, and a link
/// there gives no new trust to anyone. The `PATH` entry is absolute because
/// podman does not run a helper that it finds through a relative entry, such
/// as one from a relative `XDG_CONFIG_HOME`.
fn podman_registry_env(
    auth: TenantRegistryAuth,
    config_dir: Option<PathBuf>,
) -> Result<TenantRegistryEnv> {
    let dir = config_dir.ok_or_eyre(
        "cannot find the snouty config directory for the credential helper; set XDG_CONFIG_HOME or HOME",
    )?;
    let dir = std::path::absolute(&dir)
        .wrap_err_with(|| format!("cannot make {} an absolute path", dir.display()))?;
    mkdir(&dir, true, 0o700).wrap_err_with(|| format!("failed to create {}", dir.display()))?;
    link_credential_helper(&dir)?;
    let path = std::env::var_os(PATH_ENV).unwrap_or_default();
    let path = std::env::join_paths(std::iter::once(dir).chain(std::env::split_paths(&path)))
        .wrap_err("cannot add the credential helper to PATH")?;
    let contents = serde_json::json!({ "credHelpers": { auth.registry.authority(): CRED_HELPER } })
        .to_string();
    let auth_file = tempfile::NamedTempFile::new()
        .and_then(|mut file| file.write_all(contents.as_bytes()).map(|()| file))
        .wrap_err("failed to write the registry auth file")?;
    let env = vec![
        (REGISTRY_AUTH_FILE_ENV, auth_file.path().into()),
        (PATH_ENV, path),
    ];
    Ok(TenantRegistryEnv::new(auth, env, Some(auth_file)))
}

/// Link [`HELPER_NAME`] in `dir` to the running snouty, unless a link to it
/// is there. The rename is atomic, so a concurrent launch always finds a
/// complete link.
fn link_credential_helper(dir: &Path) -> Result<()> {
    let snouty = std::env::current_exe()
        .wrap_err("cannot find the snouty executable for the credential helper")?;
    let link = dir.join(HELPER_NAME);
    if std::fs::read_link(&link).is_ok_and(|target| target == snouty) {
        return Ok(());
    }
    tempfile::Builder::new()
        .make_in(dir, |path| std::os::unix::fs::symlink(&snouty, path))
        .and_then(|temp| temp.persist(&link).map_err(std::io::Error::from))
        .wrap_err("failed to link the credential helper to snouty")?;
    Ok(())
}

/// A real Docker CLI. A `docker` that is podman (podman-docker) gets a
/// [`PodmanRuntime`] instead (see [`select_runtime`]).
#[derive(Clone)]
pub struct DockerRuntime {
    cmd: String,
    registry_env: Option<TenantRegistryEnv>,
    /// The API version of the Docker CLI, read on first use.
    api_version: std::sync::OnceLock<Option<(u32, u32)>>,
}

/// The first Docker API version whose `image inspect` takes `--platform`.
/// `image save` takes it from 1.48.
const IMAGE_PLATFORM_API: (u32, u32) = (1, 49);

impl DockerRuntime {
    pub fn new(cmd: impl Into<String>) -> Self {
        Self {
            cmd: cmd.into(),
            registry_env: None,
            api_version: std::sync::OnceLock::new(),
        }
    }

    fn api_version(&self) -> Option<(u32, u32)> {
        *self.api_version.get_or_init(|| {
            let command = self.command(&["version", "--format", "{{.Client.APIVersion}}"]);
            let output = output_with_timeout(command, DISCOVERY_COMMAND_TIMEOUT).ok()?;
            let version = parse_api_version(&String::from_utf8_lossy(&output.stdout));
            if version.is_none() {
                log::debug!(
                    "cannot read the API version of {}: {}",
                    self.cmd,
                    String::from_utf8_lossy(&output.stderr).trim()
                );
            }
            version
        })
    }
}

/// A Docker API version such as `1.49`.
fn parse_api_version(text: &str) -> Option<(u32, u32)> {
    let (major, minor) = text.trim().split_once('.')?;
    Some((major.parse().ok()?, minor.parse().ok()?))
}

impl ContainerRuntime for DockerRuntime {
    fn clone_box(&self) -> Box<dyn ContainerRuntime> {
        Box::new(self.clone())
    }

    fn name(&self) -> &str {
        &self.cmd
    }

    fn engine_kind(&self) -> ContainerEngine {
        ContainerEngine::Docker
    }

    fn takes_image_platform(&self) -> bool {
        self.api_version()
            .is_some_and(|version| version >= IMAGE_PLATFORM_API)
    }

    fn insecure_registry_flag(&self) -> &'static str {
        "--insecure"
    }

    /// Docker gets the credential in `DOCKER_AUTH_CONFIG`, which only adds
    /// an entry for the registry of `auth` to its own credentials.
    fn use_tenant_registry_auth(&mut self, auth: TenantRegistryAuth) {
        // Only the `auth` field: the Docker CLI rejects other fields here.
        let basic = BASE64_STANDARD.encode(format!("{}:{}", registry::USERNAME, auth.secret));
        let config =
            serde_json::json!({ "auths": { auth.registry.authority(): { "auth": basic } } });
        let env = vec![(DOCKER_AUTH_CONFIG_ENV, config.to_string().into())];
        self.registry_env = Some(TenantRegistryEnv::new(auth, env, None));
    }

    fn remote_manifest(&self, image_ref: &str) -> RemoteManifest {
        let mut command = Command::new(&self.cmd);
        command.envs(
            self.registry_env
                .iter()
                .flat_map(|env| env.env_for(image_ref)),
        );
        manifest_inspect(command, self.insecure_registry_flag(), image_ref)
    }

    fn image_push(&self, image_ref: &str) -> Result<String> {
        let output = Command::new(&self.cmd)
            .envs(
                self.registry_env
                    .iter()
                    .flat_map(|env| env.env_for(image_ref)),
            )
            .args(["push", image_ref])
            .output()
            .wrap_err(format!("failed to run '{} push'", self.cmd))?;

        if !output.status.success() {
            let stderr = String::from_utf8_lossy(&output.stderr);
            let stdout = String::from_utf8_lossy(&output.stdout);
            return Err(eyre!("'{} push' failed", self.cmd))
                .with_section(move || stdout.trim().to_string().header("Stdout:"))
                .with_section(move || stderr.trim().to_string().header("Stderr:"));
        }

        // docker push prints "digest: sha256:... size: ..." on the last relevant line.
        let stdout = String::from_utf8_lossy(&output.stdout);
        let digest = parse_docker_push_digest(&stdout)?;
        Ok(format!("{image_ref}@{digest}"))
    }
}

/// Pull `reference` with the engine's own registry credentials, for
/// `platform` if given. Both engines take a platform for `pull`.
pub async fn pull_image(
    runtime: &dyn ContainerRuntime,
    reference: &str,
    platform: Option<&Architecture>,
    timeout: Duration,
) -> Result<()> {
    let mut pull = runtime.tokio_command(&["pull"]);
    if let Some(platform) = platform {
        pull.args(["--platform", &platform.linux_platform()]);
    }
    pull.arg(reference).stdin(std::process::Stdio::null());
    let output = output_async(pull, timeout).await?;
    if !output.status.success() {
        bail!(
            "'{} pull {reference}' failed: {}",
            runtime.name(),
            String::from_utf8_lossy(&output.stderr).trim()
        );
    }
    Ok(())
}

/// Start `save` of `references` as one archive, each named once, for
/// `platform` if the engine takes one. Docker writes an OCI-layout archive,
/// and Podman a Docker archive that keeps every image.
///
/// Read the [`ImageArchive`] while [`SaveExit::wait`] runs: `save` stops
/// when the pipe of its stderr fills. Dropping the [`SaveExit`] kills `save`.
pub fn save_images(
    runtime: &dyn ContainerRuntime,
    references: &[&str],
    platform: Option<&Architecture>,
) -> Result<(ImageArchive, SaveExit)> {
    let references: std::collections::BTreeSet<_> = references.iter().collect();
    let mut save = runtime.tokio_command(&["save"]);
    save.args(runtime.image_platform_args(platform));
    if runtime.engine_kind() == ContainerEngine::Podman {
        // Without --multi-image-archive Podman takes further references as
        // tags of the first image.
        save.args(["--format", "docker-archive", "--multi-image-archive"]);
    }
    save.args(references)
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .kill_on_drop(true);
    let mut child = save
        .spawn()
        .wrap_err_with(|| format!("failed to run '{} save'", runtime.name()))?;
    let archive = std::fs::File::from(
        child
            .stdout
            .take()
            .expect("stdout is piped")
            .into_owned_fd()?,
    );
    let stderr = child.stderr.take().expect("stderr is piped");
    Ok((
        ImageArchive(archive),
        SaveExit {
            runtime: runtime.name().to_owned(),
            child,
            stderr,
        },
    ))
}

/// The archive that [`save_images`] writes, read as it is written.
pub struct ImageArchive(std::fs::File);

impl std::io::Read for ImageArchive {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        self.0.read(buf)
    }
}

/// The `save` process of [`save_images`].
pub struct SaveExit {
    runtime: String,
    child: tokio::process::Child,
    stderr: tokio::process::ChildStderr,
}

impl SaveExit {
    /// Wait for `save` to exit, and fail with its stderr when it failed.
    pub async fn wait(mut self) -> Result<()> {
        let mut stderr = String::new();
        let (read, status) = tokio::join!(
            tokio::io::AsyncReadExt::read_to_string(&mut self.stderr, &mut stderr),
            self.child.wait(),
        );
        read?;
        if !status?.success() {
            bail!("'{} save' failed: {}", self.runtime, stderr.trim());
        }
        Ok(())
    }
}

/// How long `create` of a container may take.
const CREATE_TIMEOUT: Duration = Duration::from_secs(60);
/// How long `rm` of a container may take.
const REMOVE_TIMEOUT: Duration = Duration::from_secs(10);

/// Copy `source` out of `image` to `destination` on the host, through a
/// container that is created but never started. `timeout` limits the copy.
/// The container is removed afterwards, also when the caller is cancelled
/// while it is being created.
pub async fn copy_from_image(
    runtime: &dyn ContainerRuntime,
    image: &str,
    platform: Option<&Architecture>,
    source: &str,
    destination: &Path,
    timeout: Duration,
) -> Result<()> {
    let mut suffix = [0u8; 8];
    getrandom::fill(&mut suffix).expect("failed to get random bytes");
    let name = format!("snouty-copy-{:016x}", u64::from_ne_bytes(suffix));
    let mut create = runtime.command(&["create"]);
    if let Some(platform) = platform {
        create.args(["--platform", &platform.linux_platform()]);
    }
    // The command never runs, but `create` needs one.
    create.args(["--name", &name, image, "/bin/true"]);
    let guard_runtime = runtime.clone_box();
    // The worker owns the container once it exists, so a cancelled caller
    // still removes it.
    let container = tokio::task::spawn_blocking(move || {
        let container = CreatedContainer {
            runtime: guard_runtime,
            name: Some(name),
        };
        let output = output_with_timeout(create, CREATE_TIMEOUT)?;
        if !output.status.success() {
            bail!("{}", String::from_utf8_lossy(&output.stderr).trim());
        }
        Ok::<_, Report>(container)
    })
    .await?
    .wrap_err_with(|| format!("cannot create a container from {image}"))?;
    let mut copy = runtime.tokio_command(&["cp", &format!("{}:{source}", container.name())]);
    copy.arg(destination).stdin(std::process::Stdio::null());
    let output = output_async(copy, timeout).await?;
    if !output.status.success() {
        bail!(
            "cannot copy {source} out of {image}: {}",
            String::from_utf8_lossy(&output.stderr).trim()
        );
    }
    container.remove().await
}

/// A container from [`copy_from_image`], removed on drop unless
/// [`remove`](Self::remove) already removed it.
struct CreatedContainer {
    runtime: Box<dyn ContainerRuntime>,
    name: Option<String>,
}

impl CreatedContainer {
    fn name(&self) -> &str {
        self.name
            .as_deref()
            .expect("the container is not removed yet")
    }

    async fn remove(mut self) -> Result<()> {
        let mut command = self.runtime.tokio_command(&["rm", "--force", self.name()]);
        command.stdin(std::process::Stdio::null());
        let output = output_async(command, REMOVE_TIMEOUT).await?;
        if !output.status.success() {
            bail!(
                "cannot remove container {}: {}",
                self.name(),
                String::from_utf8_lossy(&output.stderr).trim()
            );
        }
        self.name = None;
        Ok(())
    }
}

impl Drop for CreatedContainer {
    fn drop(&mut self) {
        let Some(name) = self.name.take() else { return };
        let command = self.runtime.command(&["rm", "--force", &name]);
        match output_with_timeout(command, REMOVE_TIMEOUT) {
            Ok(output) if !output.status.success() => log::warn!(
                "cannot remove container {name}: {}",
                String::from_utf8_lossy(&output.stderr).trim()
            ),
            Err(error) => log::warn!("cannot remove container {name}: {error}"),
            Ok(_) => {}
        }
    }
}

/// A config image name with no registry and a unique tag: a timestamp and
/// a random suffix.
pub fn new_config_image_name() -> String {
    let ts = jiff::Timestamp::now().strftime("%Y%m%d-%H%M%S");
    let mut buf = [0u8; 2];
    getrandom::fill(&mut buf).expect("failed to get random bytes");
    let suffix = format!("{:02x}{:02x}", buf[0], buf[1]);
    format!("snouty-config:{ts}-{suffix}")
}

pub fn config_image_ref(registry: &Registry, name: &str) -> String {
    format!("{registry}/{name}")
}

/// Whether the `docker` binary is podman.
pub fn docker_is_podman() -> bool {
    CliKind::probe("docker") == CliKind::Podman
}

/// Whether a `--version` banner came from podman.
fn version_output_is_podman(stdout: &[u8]) -> bool {
    String::from_utf8_lossy(stdout)
        .to_lowercase()
        .contains("podman")
}

/// What a container CLI is, from its `--version` banner.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum CliKind {
    /// A banner that is not podman's.
    Docker,
    /// A podman banner, also from a CLI named `docker` (podman-docker).
    Podman,
    /// The CLI cannot run, or `--version` failed or timed out.
    Missing,
}

impl CliKind {
    /// Run `cmd --version` once, under [`DISCOVERY_COMMAND_TIMEOUT`].
    ///
    /// Asks with `--version` rather than the `version` subcommand: podman-docker
    /// installs `docker` as a shell script that execs podman, so `docker --version`
    /// answers `podman version 4.9.3`. The subcommand queries the engine's daemon,
    /// which blocks when `DOCKER_HOST` points somewhere that accepts connections
    /// but never answers. The client alone answers `--version`.
    fn probe(cmd: &str) -> Self {
        let mut probe = Command::new(cmd);
        probe.arg("--version");
        match output_with_timeout(probe, DISCOVERY_COMMAND_TIMEOUT) {
            Ok(output) if output.status.success() => {
                if version_output_is_podman(&output.stdout) {
                    CliKind::Podman
                } else {
                    CliKind::Docker
                }
            }
            Ok(output) => {
                log::debug!("'{cmd} --version' failed: {}", output.status);
                CliKind::Missing
            }
            Err(e) => {
                log::debug!("cannot run '{cmd} --version': {e:#}");
                CliKind::Missing
            }
        }
    }
}

/// The runtime for `choice` (`None` auto-detects), from what the `docker` and
/// `podman` CLIs are.
/// Auto-detection prefers podman over docker, and runs a `docker` that is
/// podman as podman. An explicit engine whose CLI is the other engine is an
/// error.
fn select_runtime(
    choice: Option<ContainerEngine>,
    docker: CliKind,
    podman: CliKind,
) -> Result<Box<dyn ContainerRuntime>> {
    // Suggest auto-detection only when it would find the other engine.
    let install_hint = |engine: &str, other: CliKind| {
        if other == CliKind::Missing {
            format!("install {engine}")
        } else {
            format!(
                "install {engine}, or unset {CONTAINER_ENGINE_VAR_NAME} and the \
                 container_engine setting to use auto-detection"
            )
        }
    };
    match choice {
        Some(ContainerEngine::Podman) => match podman {
            CliKind::Podman => Ok(Box::new(PodmanRuntime::new("podman"))),
            CliKind::Docker => Err(user_error(
                "the container engine setting is set to podman, but the podman binary is \
                 docker in disguise",
            )
            .with_suggestion(|| install_hint("podman", docker))),
            CliKind::Missing => Err(user_error(
                "the container engine setting is set to podman, but 'podman --version' failed",
            )
            .with_suggestion(|| install_hint("podman", docker))),
        },
        Some(ContainerEngine::Docker) => match docker {
            CliKind::Docker => Ok(Box::new(DockerRuntime::new("docker"))),
            CliKind::Podman => Err(user_error(
                "the container engine setting is set to docker, but the docker binary is \
                 podman in disguise",
            )
            .with_suggestion(|| {
                format!(
                    "set {CONTAINER_ENGINE_VAR_NAME} or the container_engine setting \
                     to podman, or unset both to use auto-detection"
                )
            })),
            CliKind::Missing => Err(user_error(
                "the container engine setting is set to docker, but 'docker --version' failed",
            )
            .with_suggestion(|| install_hint("Docker", podman))),
        },
        None => match (podman, docker) {
            (CliKind::Podman, _) => Ok(Box::new(PodmanRuntime::new("podman"))),
            (_, CliKind::Podman) => Ok(Box::new(PodmanRuntime::new("docker"))),
            (_, CliKind::Docker) => Ok(Box::new(DockerRuntime::new("docker"))),
            (_, CliKind::Missing) => Err(eyre!("neither podman nor docker is installed")),
        },
    }
}

/// Return the global container runtime: the engine that the settings ask for,
/// else the auto-detected one.
///
/// The result is NOT cached, so make sure you hold on to the result if you need to use it more than once
///
/// Set `SNOUTY_CONTAINER_ENGINE=podman` or `=docker` to force a specific runtime.
pub fn runtime(settings: &Settings) -> Result<Box<dyn ContainerRuntime>> {
    select_runtime(
        settings.container_engine(),
        CliKind::probe("docker"),
        CliKind::probe("podman"),
    )
}

/// Warn the user which container engine snouty picked, but only when the pick
/// was genuinely ambiguous: several engines are installed and none was chosen
/// explicitly, so snouty had to break the tie. When only one engine exists
/// there's nothing to disambiguate, and an explicit `SNOUTY_CONTAINER_ENGINE` /
/// `container_engine` setting means the user already chose — both stay silent,
/// as does machine-readable (`json`) output. Prints to stderr (never stdout, so
/// it can't contaminate `--json`). The note points at the override so a
/// surprising pick is easy to fix.
pub fn warn_ambiguous_engine(settings: &Settings, rt: &dyn ContainerRuntime, json: bool) {
    if json || settings.container_engine().is_some() {
        return;
    }
    // Only worth a warning when more than one engine is installed — otherwise
    // the pick was forced, not a choice snouty made on the user's behalf.
    let available = available_engines();
    if available.len() < 2 {
        return;
    }
    // Report the real engine, not the binary name: for podman-in-disguise the
    // command is `docker` but the engine is podman.
    let engine = rt.engine_kind();
    let detected = available
        .iter()
        .map(|e| e.engine_kind().to_string())
        .collect::<Vec<_>>()
        .join(" and ");
    eprintln!(
        "Warning: {detected} detected; using {engine} \
         (override with SNOUTY_CONTAINER_ENGINE)."
    );
}

/// Return all container runtimes available on this machine.
/// Skips `docker` if it is actually podman in disguise.
pub fn available_engines() -> Vec<Box<dyn ContainerRuntime>> {
    let mut engines: Vec<Box<dyn ContainerRuntime>> = Vec::new();
    if CliKind::probe("podman") == CliKind::Podman {
        engines.push(Box::new(PodmanRuntime::new("podman")));
    }
    if CliKind::probe("docker") == CliKind::Docker {
        engines.push(Box::new(DockerRuntime::new("docker")));
    }
    engines
}

/// Drop the `:tag` from a digest-pinned reference, leaving `name@digest`.
/// The digest fully identifies the image, and Antithesis's config-image
/// validator rejects a reference that carries both a tag and a digest.
fn digest_only_ref(image_ref: &str) -> String {
    match image_ref.rfind('@') {
        Some(at) => format!("{}{}", image_repo(image_ref), &image_ref[at..]),
        None => image_ref.to_string(),
    }
}

/// Result of [`ContainerRuntime::remote_manifest`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RemoteManifest {
    /// The registry doesn't serve this manifest, or it couldn't be checked.
    NotFound,
    /// A multi-platform manifest list. `has_amd64` reports whether it offers
    /// an amd64 entry for the platform to pull.
    List { has_amd64: bool },
    /// A single-platform manifest. Its architecture is the architecture of
    /// the local image carrying the same digest.
    Single,
}

/// Whether `image_ref` names a local registry. The test harness serves its
/// registry over plain HTTP.
fn is_plain_http_registry(image_ref: &str) -> bool {
    image_ref.starts_with("localhost") || image_ref.starts_with("127.0.0.1")
}

/// Classify `manifest inspect` JSON output: a `manifests` array marks a
/// manifest list (scan its platforms for amd64); any other valid manifest
/// JSON is a single-platform manifest.
fn classify_manifest_json(stdout: &[u8]) -> RemoteManifest {
    let Ok(doc) = serde_json::from_slice::<serde_json::Value>(stdout) else {
        return RemoteManifest::NotFound;
    };
    match doc.get("manifests").and_then(|m| m.as_array()) {
        Some(entries) => RemoteManifest::List {
            has_amd64: entries.iter().any(|entry| {
                entry
                    .get("platform")
                    .and_then(|p| p.get("architecture"))
                    .and_then(|a| a.as_str())
                    == Some("amd64")
            }),
        },
        None => RemoteManifest::Single,
    }
}

/// The repository part of an image reference: strips any `@digest` suffix and
/// any `:tag` (a colon counts as a tag separator only after the last `/`;
/// before it, it's a registry port). The cut is at the *first* colon after
/// the last `/` — the same spot as the last colon on any valid reference,
/// but stable on degenerate names with several colons (`a:b:c`), which keeps
/// this function and [`digest_only_ref`] idempotent (#209).
pub fn image_repo(image_ref: &str) -> &str {
    let no_digest = match image_ref.rfind('@') {
        Some(at) => &image_ref[..at],
        None => image_ref,
    };
    let name_start = no_digest.rfind('/').unwrap_or(0);
    match no_digest[name_start..].find(':') {
        Some(colon) => &no_digest[..name_start + colon],
        None => no_digest,
    }
}

/// The `sha256:...` digest that pins an image reference, or `None` when the
/// reference is not pinned by digest.
pub fn image_digest(image_ref: &str) -> Option<&str> {
    image_ref.rsplit_once('@').map(|(_, digest)| digest)
}

/// The tag of an image reference, or `latest` when untagged.
pub fn image_ref_tag(image_ref: &str) -> &str {
    let no_digest = match image_ref.rfind('@') {
        Some(at) => &image_ref[..at],
        None => image_ref,
    };
    let repo = image_repo(image_ref);
    if no_digest.len() > repo.len() {
        &no_digest[repo.len() + 1..]
    } else {
        "latest"
    }
}

/// The rule a container runtime uses to read `ghcr.io/org/app` as hosted and
/// `org/app` as Docker Hub shorthand. An uppercase letter marks a host too,
/// because a path segment holds no uppercase.
fn is_registry_host(segment: &str) -> bool {
    segment.contains('.')
        || segment.contains(':')
        || segment == "localhost"
        || segment.chars().any(|c| c.is_ascii_uppercase())
}

/// The address `image` names, or `None` when `image` names no address and a
/// runtime reads it as Docker Hub shorthand.
pub fn registry_host(image: &str) -> Option<&str> {
    match image.split_once('/') {
        Some((host, _)) if is_registry_host(host) => Some(host),
        _ => None,
    }
}

/// The path segment that holds copies of images from other registries. It
/// carries no dot and no colon, so no runtime reads it as a registry host.
pub const MIRROR_PREFIX: &str = "snouty-mirror";

/// Whether `segment` satisfies the reference grammar for one path segment: an
/// alphanumeric opens and closes it, and `.`, `_`, and `-` join the rest.
fn is_path_segment(segment: &str) -> bool {
    let alnum = |c: char| c.is_ascii_lowercase() || c.is_ascii_digit();
    segment.starts_with(alnum)
        && segment.ends_with(alnum)
        && segment
            .chars()
            .all(|c| alnum(c) || matches!(c, '.' | '_' | '-'))
}

/// The name a copy of `image` takes below the tenant's registry:
/// `ghcr.io/org/app:v1` becomes `snouty-mirror/ghcr.io/org/app:v1`. A
/// reference that names no host is a copy of nothing and is returned
/// unchanged.
///
/// [`MIRROR_PREFIX`] opens the path, so the host that follows it is a path
/// segment rather than an address, and deleting the prefix restores the
/// original reference.
///
/// Two edits satisfy the reference grammar: a port takes `__` in place of its
/// colon, and an uppercase host folds to lowercase. Neither edit merges two
/// hosts that hold different bytes.
///
/// # Errors
///
/// An address that the two edits leave illegal, such as the IPv6 literal
/// `[::1]:5000`.
pub fn mirror_path(image: &str) -> Result<String> {
    let Some(host) = registry_host(image) else {
        return Ok(image.to_string());
    };
    let rest = &image[host.len() + 1..];
    let segment = host.replace(':', "__").to_ascii_lowercase();
    if !is_path_segment(&segment) {
        return Err(user_error(format!(
            "snouty copies `{image}` to `{MIRROR_PREFIX}/{segment}/{rest}` in your \
             container registry, and `{segment}` is not a legal image path segment. Push \
             the image to your registry yourself, and name that copy in the compose file."
        )));
    }
    Ok(format!("{MIRROR_PREFIX}/{segment}/{rest}"))
}

/// `image` without the address of `registry`, which is the spelling this
/// machine uses to reach that registry — often a proxy or mirror alias that a
/// test run cannot resolve. The platform resolves the bare name that remains
/// against the tenant's own registry.
///
/// An image outside `registry` keeps its address, because nothing else names
/// those bytes.
pub fn strip_registry(image: &str, registry: &str) -> String {
    let prefix = format!("{}/", registry.trim_end_matches('/'));
    image.strip_prefix(&prefix).unwrap_or(image).to_string()
}

/// Expand Docker Hub shorthand so repository names compare reliably across
/// runtimes and reference styles: `nginx` → `docker.io/library/nginx`,
/// `user/app` → `docker.io/user/app`, `index.docker.io/...` → `docker.io/...`.
/// Repositories naming any other registry (first component with a dot, a
/// port, or `localhost`) pass through unchanged.
pub fn normalize_repo(repo: &str) -> String {
    let (registry, rest) = match registry_host(repo) {
        Some(host) => (canonical_host(host), &repo[host.len() + 1..]),
        None => ("docker.io", repo),
    };
    if registry == "docker.io" && !rest.contains('/') {
        format!("{registry}/library/{rest}")
    } else {
        format!("{registry}/{rest}")
    }
}

/// A runtime reads `index.docker.io` as `docker.io`, so repository names
/// compare by `docker.io`.
fn canonical_host(host: &str) -> &str {
    if host == "index.docker.io" {
        "docker.io"
    } else {
        host
    }
}

/// All digests the local store records for `repo` among `repo_digests`
/// entries, comparing normalized repository names. Multiple entries per repo
/// are common — a pull records both the per-arch manifest digest and the
/// manifest-list digest.
pub fn digests_for_repo(repo: &str, repo_digests: &[String]) -> Vec<String> {
    let want = normalize_repo(repo);
    repo_digests
        .iter()
        .filter_map(|entry| {
            let (entry_repo, digest) = entry.rsplit_once('@')?;
            (digest.starts_with("sha256:") && normalize_repo(entry_repo) == want)
                .then(|| digest.to_string())
        })
        .collect()
}

/// Parse the image digest from `docker push` stdout.
///
/// Docker prints a line like: `latest: digest: sha256:abc123... size: 1234`
fn parse_docker_push_digest(stdout: &str) -> Result<String> {
    let mut found: Option<String> = None;
    for line in stdout.lines() {
        if let Some(rest) = line.find("digest: ").map(|i| &line[i + 8..]) {
            let digest = rest.split_whitespace().next().unwrap_or("");
            if digest.starts_with("sha256:") {
                if found.is_some() {
                    return Err(eyre!(
                        "ambiguous: multiple digests found in 'docker push' output"
                    ))
                    .with_section(|| stdout.trim().to_string().header("Stdout:"));
                }
                found = Some(digest.to_string());
            }
        }
    }
    found.ok_or_else(|| {
        eyre!("failed to parse digest from 'docker push' output")
            .section(stdout.trim().to_string().header("Stdout:"))
    })
}

fn image_exists_from_inspect_output(
    runtime: &str,
    image_ref: &str,
    output: &std::process::Output,
) -> Result<bool> {
    if output.status.success() {
        return Ok(true);
    }

    let stderr = String::from_utf8_lossy(&output.stderr);
    if image_inspect_reports_missing_image(&stderr) {
        return Ok(false);
    }

    let stdout = String::from_utf8_lossy(&output.stdout);
    Err(eyre!("'{runtime} image inspect {image_ref}' failed"))
        .with_section(move || stdout.trim().to_string().header("Stdout:"))
        .with_section(move || stderr.trim().to_string().header("Stderr:"))
}

fn image_inspect_reports_missing_image(stderr: &str) -> bool {
    let stderr = stderr.trim().to_ascii_lowercase();
    stderr.contains("no such image")
        || stderr.contains("no such object")
        || stderr.contains("image not known")
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::testutils::fake_secrets::FAKE_API_KEY_A;
    use crate::testutils::{OCIRegistry, require_runtimes, write_script};
    use hegel::generators;

    use std::os::unix::process::ExitStatusExt;

    /// Expanding a repository to its canonical `registry/path` form is stable:
    /// normalizing an already-normalized repo is a no-op. Run over arbitrary
    /// text so odd inputs (empty, leading slash, multi-byte) are covered too.
    #[hegel::test]
    fn normalize_repo_is_idempotent(tc: hegel::TestCase) {
        let repo = tc.draw(generators::text());
        let once = normalize_repo(&repo);
        let twice = normalize_repo(&once);
        assert_eq!(once, twice);
    }

    /// A copy always hides the address it came from — that is the whole
    /// reason the copy exists — and copying an address-free path changes
    /// nothing, so a second launch reuses the first launch's path. Run over
    /// arbitrary text because `mirror_path` slices on the byte offset of the
    /// first `/`, which must never split a multi-byte character.
    #[hegel::test]
    fn mirror_path_hides_the_address_and_is_idempotent(tc: hegel::TestCase) {
        let image = tc.draw(generators::text());
        let Ok(once) = mirror_path(&image) else {
            return;
        };
        assert_eq!(registry_host(&once), None, "{image} copied to {once}");
        let twice = mirror_path(&once).expect("a copy names no address to rewrite");
        assert_eq!(once, twice);
    }

    /// The copy renames no image: everything below the address survives the
    /// copy byte for byte, so deleting `MIRROR_PREFIX` and the address
    /// segment names the source repository again.
    #[hegel::test]
    fn mirror_path_keeps_the_repository_path(tc: hegel::TestCase) {
        let image = tc.draw(generators::text());
        let Ok(copy) = mirror_path(&image) else {
            return;
        };
        let Some(host) = registry_host(&image) else {
            assert_eq!(copy, image);
            return;
        };
        let rest = copy
            .strip_prefix(&format!("{MIRROR_PREFIX}/"))
            .expect("a copy opens with the prefix");
        let (_, path) = rest.split_once('/').expect("the address is one segment");
        assert_eq!(path, &image[host.len() + 1..]);
    }

    /// `image_repo` and `image_ref_tag` slice on byte offsets found with
    /// `rfind`; on arbitrary (multi-byte) input they must never panic on a
    /// non-char-boundary, and the repo must always be a prefix of the input.
    #[hegel::test]
    fn image_repo_is_a_prefix_and_never_panics(tc: hegel::TestCase) {
        let image_ref = tc.draw(generators::text());
        let repo = image_repo(&image_ref);
        assert!(
            image_ref.starts_with(repo),
            "repo {repo:?} is not a prefix of {image_ref:?}"
        );
        // Just exercising the slicing — the assertion is "it returned".
        let _ = image_ref_tag(&image_ref);
    }

    /// Stripping the tag from a digest-pinned reference is stable: a reference
    /// already in `name@digest` form is left unchanged by a second pass.
    #[hegel::test]
    fn digest_only_ref_is_idempotent(tc: hegel::TestCase) {
        let image_ref = tc.draw(generators::text());
        let once = digest_only_ref(&image_ref);
        assert_eq!(digest_only_ref(&once), once);
    }

    /// Classifying `manifest inspect` output must never panic on arbitrary
    /// bytes — malformed JSON classifies as `NotFound`, never a crash.
    #[hegel::test]
    fn classify_manifest_json_never_panics(tc: hegel::TestCase) {
        let bytes = tc.draw(generators::binary());
        let _ = classify_manifest_json(&bytes);
    }

    /// Parsing a `docker push` digest line must never panic on arbitrary text —
    /// it returns an error when no `sha256:` digest is present, never a crash.
    #[hegel::test]
    fn parse_docker_push_digest_never_panics(tc: hegel::TestCase) {
        let stdout = tc.draw(generators::text());
        let _ = parse_docker_push_digest(&stdout);
    }

    const TENANT_HOST: &str = "registry.acme.antithesis.com";

    fn tenant_auth() -> TenantRegistryAuth {
        TenantRegistryAuth {
            registry: TENANT_HOST.parse().unwrap(),
            secret: FAKE_API_KEY_A.to_string(),
            settings_path: Some(PathBuf::from("launch.toml")),
            profile: Some("acme".to_string()),
        }
    }

    /// The value of the variable `name` in the environment of this test, as
    /// the fake engines log it.
    fn parent_var(name: &str) -> String {
        std::env::var(name).unwrap_or_else(|_| "unset".to_string())
    }

    /// How the fake engines log a registry auth variable that does not have
    /// the value that snouty sets: `other` when this test has it, else
    /// `unset`. They never log its value, which can hold a credential of the
    /// developer.
    fn parent_auth_state(name: &str) -> &'static str {
        if std::env::var_os(name).is_some() {
            "other"
        } else {
            "unset"
        }
    }

    /// The fields of each line that a fake engine logged to `log`.
    fn read_log(log: &Path) -> Vec<Vec<String>> {
        std::fs::read_to_string(log)
            .unwrap()
            .lines()
            .map(|line| line.split('|').map(str::to_string).collect())
            .collect()
    }

    /// The value of `name` in `env`.
    fn env_var<'a>(env: &'a TenantRegistryEnv, name: &str) -> &'a OsStr {
        env.env
            .iter()
            .find_map(|(var, value)| (*var == name).then_some(value.as_os_str()))
            .unwrap()
    }

    /// Docker gets the credential in `DOCKER_AUTH_CONFIG`, and the settings
    /// flags of the launch, on the push and the manifest round trip to the
    /// tenant registry, and on no other round trip.
    #[test]
    fn docker_presents_the_registry_auth_only_to_its_host() {
        let basic = BASE64_STANDARD.encode(format!("{}:{FAKE_API_KEY_A}", registry::USERNAME));
        let auth_config = serde_json::json!({ "auths": { TENANT_HOST: { "auth": basic } } });
        let dir = tempfile::tempdir().unwrap();
        let log = dir.path().join("log");
        let cmd = dir.path().join("docker");
        write_script(
            &cmd,
            &format!(
                r#"if [ -z "${{DOCKER_AUTH_CONFIG+x}}" ]; then auth=unset
elif [ "$DOCKER_AUTH_CONFIG" = '{auth_config}' ]; then auth=expected
else auth=other; fi
printf '%s|%s|%s|%s\n' "$1" "$auth" "${{ANTITHESIS_PROFILE-unset}}" "${{SNOUTY_SETTINGS_PATH-unset}}" >> '{log}'
case "$1" in
  push) echo 'latest: digest: sha256:pushed size: 1';;
  manifest) echo '{{"schemaVersion":2}}';;
esac
"#,
                log = log.display()
            ),
        );
        let mut rt = DockerRuntime::new(cmd.to_str().unwrap());
        rt.use_tenant_registry_auth(tenant_auth());

        let pinned = rt
            .image_push(&format!("{TENANT_HOST}/repo/app:v1"))
            .unwrap();
        assert_eq!(pinned, format!("{TENANT_HOST}/repo/app:v1@sha256:pushed"));
        assert_eq!(
            rt.remote_manifest(&format!("{TENANT_HOST}/repo/app@sha256:abc")),
            RemoteManifest::Single
        );
        rt.remote_manifest("docker.io/library/redis@sha256:abc");
        rt.image_push("registry.other.antithesis.com/org/app:v1")
            .unwrap();

        let log = read_log(&log);
        let commands: Vec<&str> = log.iter().map(|fields| fields[0].as_str()).collect();
        assert_eq!(commands, ["push", "manifest", "manifest", "push"]);
        for fields in &log[..2] {
            assert_eq!(fields[1..], ["expected", "acme", "launch.toml"]);
        }
        for fields in &log[2..] {
            assert_eq!(
                fields[1..],
                [
                    parent_auth_state(DOCKER_AUTH_CONFIG_ENV).to_string(),
                    parent_var(ANTITHESIS_PROFILE_ENV_VAR_NAME),
                    parent_var(SNOUTY_SETTINGS_PATH_VAR_NAME)
                ]
            );
        }
    }

    /// On the push and the manifest round trip to the tenant registry, podman
    /// gets an auth file that sends it to the snouty credential helper, finds
    /// the helper, a link to snouty in the config dir, first on its `PATH`,
    /// and gets the settings flags of the launch. Neither file holds the
    /// secret, and the link replaces a stale link of a past launch. The auth
    /// file goes away with the runtime. Other round trips get none of this.
    #[test]
    fn podman_gets_the_credential_from_the_snouty_helper() {
        let dir = tempfile::tempdir().unwrap();
        let log = dir.path().join("log");
        let cmd = dir.path().join("podman");
        let config_dir = dir.path().join("config/snouty");
        std::fs::create_dir_all(&config_dir).unwrap();
        std::os::unix::fs::symlink("/stale/snouty", config_dir.join(HELPER_NAME)).unwrap();
        let env = podman_registry_env(tenant_auth(), Some(config_dir.clone())).unwrap();
        let auth_file = PathBuf::from(env_var(&env, REGISTRY_AUTH_FILE_ENV));
        write_script(
            &cmd,
            &format!(
                r#"if [ -z "${{REGISTRY_AUTH_FILE+x}}" ]; then auth=unset
elif [ "$REGISTRY_AUTH_FILE" = '{auth_file}' ]; then auth=$(cat "$REGISTRY_AUTH_FILE")
else auth=other; fi
helper_dir=${{PATH%%:*}}
printf '%s|%s|%s|%s|%s|%s\n' "$1" "$auth" "$helper_dir" "$(readlink "$helper_dir/{HELPER_NAME}")" "${{ANTITHESIS_PROFILE-unset}}" "${{SNOUTY_SETTINGS_PATH-unset}}" >> '{log}'
case "$1" in
  push) for arg in "$@"; do case "$arg" in --digestfile=*) printf 'sha256:pushed' > "${{arg#--digestfile=}}";; esac; done;;
  manifest) echo '{{"manifests":[]}}';;
esac
"#,
                auth_file = auth_file.display(),
                log = log.display()
            ),
        );
        let mut rt = PodmanRuntime::new(cmd.to_str().unwrap());
        rt.registry_env = Some(env);

        rt.image_push(&format!("{TENANT_HOST}/repo/app:v1"))
            .unwrap();
        assert_eq!(
            rt.remote_manifest(&format!("{TENANT_HOST}/repo/app@sha256:abc")),
            RemoteManifest::List { has_amd64: false }
        );
        rt.remote_manifest("docker.io/library/redis@sha256:abc");
        rt.image_push("registry.other.antithesis.com/org/app:v1")
            .unwrap();
        drop(rt);

        let log = read_log(&log);
        let commands: Vec<&str> = log.iter().map(|fields| fields[0].as_str()).collect();
        assert_eq!(commands, ["push", "manifest", "manifest", "push"]);
        let snouty = std::env::current_exe().unwrap();
        for fields in &log[..2] {
            assert_eq!(
                fields[1],
                format!(r#"{{"credHelpers":{{"{TENANT_HOST}":"snouty"}}}}"#)
            );
            assert_eq!(Path::new(&fields[2]), config_dir);
            assert_eq!(Path::new(&fields[3]), snouty);
            assert_eq!(fields[4..], ["acme", "launch.toml"]);
        }
        assert!(!auth_file.exists(), "{}", auth_file.display());
        let parent_path = parent_var(PATH_ENV);
        for fields in &log[2..] {
            assert_eq!(fields[1], parent_auth_state(REGISTRY_AUTH_FILE_ENV));
            assert_eq!(fields[2], parent_path.split(':').next().unwrap());
            assert_eq!(
                fields[4..],
                [
                    parent_var(ANTITHESIS_PROFILE_ENV_VAR_NAME),
                    parent_var(SNOUTY_SETTINGS_PATH_VAR_NAME)
                ]
            );
        }
    }

    /// A link to the running snouty stays as it is.
    #[test]
    fn podman_registry_env_keeps_a_correct_link() {
        use std::os::unix::fs::MetadataExt;

        let tmp = tempfile::tempdir().unwrap();
        let link = tmp.path().join(HELPER_NAME);
        std::os::unix::fs::symlink(std::env::current_exe().unwrap(), &link).unwrap();
        let inode = || std::fs::symlink_metadata(&link).unwrap().ino();
        let before = inode();

        podman_registry_env(tenant_auth(), Some(tmp.path().to_path_buf())).unwrap();
        assert_eq!(inode(), before);
    }

    /// A relative path that leads from `from` to the absolute `to`.
    fn relative_path(from: &Path, to: &Path) -> PathBuf {
        from.components()
            .skip(1)
            .map(|_| "..")
            .collect::<PathBuf>()
            .join(to.strip_prefix("/").unwrap())
    }

    /// The config dir is created with its parents, only the user can read or
    /// write it, and a relative config dir, as from a relative
    /// `XDG_CONFIG_HOME`, goes on `PATH` absolute. With no config dir,
    /// podman gets no registry env.
    #[test]
    fn podman_registry_env_puts_a_private_absolute_config_dir_first() {
        use std::os::unix::fs::PermissionsExt;

        let tmp = tempfile::tempdir().unwrap();
        let cwd = std::env::current_dir().unwrap();
        let relative = relative_path(&cwd, &tmp.path().join("config/snouty"));

        let env = podman_registry_env(tenant_auth(), Some(relative.clone())).unwrap();
        let dir = std::env::split_paths(env_var(&env, PATH_ENV))
            .next()
            .unwrap();
        assert!(dir.is_absolute(), "{}", dir.display());
        assert_eq!(dir, cwd.join(relative));
        let mode = std::fs::metadata(&dir).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode, 0o700);
        assert!(dir.join(HELPER_NAME).exists());

        assert!(podman_registry_env(tenant_auth(), None).is_err());
    }

    #[tokio::test]
    async fn build_and_push_to_mock_registry() {
        let runtimes = require_runtimes();
        if runtimes.is_empty() {
            return;
        }

        for rt in &runtimes {
            eprintln!("testing with runtime: {}", rt.name());
            let Some(registry) = OCIRegistry::start(rt.as_ref()) else {
                continue;
            };
            let addr = registry.host_port();

            let dir = tempfile::tempdir().unwrap();
            std::fs::write(
                dir.path().join("docker-compose.yaml"),
                "services:\n  app:\n    image: test:latest\n",
            )
            .unwrap();

            // Unique per runtime so iterations sharing a registry don't collide.
            let repo = crate::testutils::unique_image_prefix(&format!("cfg-{}", rt.name()));
            let image_ref = format!("{addr}/{repo}/snouty-config:test");
            rt.build_and_push_config_image(dir.path(), &image_ref)
                .unwrap_or_else(|e| panic!("{}: {e:?}", rt.name()));

            // The config image must always be amd64: Antithesis does not support
            // arm64, and this build runs unchanged on arm hosts.
            let arch = rt
                .image_inspect(&image_ref, None)
                .unwrap_or_else(|e| panic!("{}: {e:?}", rt.name()))
                .architecture;
            assert_eq!(
                arch,
                Architecture::Amd64,
                "{}: config image must be amd64",
                rt.name()
            );

            crate::testutils::remove_test_images(rt.name(), &[&image_ref]);
        }
    }

    #[test]
    fn write_build_stdin_ignores_a_build_that_exited() {
        let (reader, writer) = std::io::pipe().unwrap();
        drop(reader);
        write_build_stdin(writer, b"FROM scratch\n").unwrap();
    }

    #[test]
    fn stderr_indicates_missing_source_matches_docker_and_podman() {
        assert!(stderr_indicates_missing_source(
            "Error response from daemon: Could not find the file /opt/x in container abc"
        ));
        assert!(stderr_indicates_missing_source(
            "Error: \"/opt/antithesis/test/v1\": no such file or directory"
        ));
        // Podman 4.x phrasings.
        assert!(stderr_indicates_missing_source(
            "Error: \"/opt/antithesis/test/v1\" does not exist in container"
        ));
        assert!(stderr_indicates_missing_source(
            "Error: /opt/antithesis/test/v1 could not be found on container abc"
        ));
        // Real cp errors must not be misclassified.
        assert!(!stderr_indicates_missing_source("Error: permission denied"));
        // The loose "no such file" (without "or directory") is deliberately
        // excluded — it matches destination-side errors and shadows real
        // failures.
        assert!(!stderr_indicates_missing_source(
            "Error: writing to destination: no such file"
        ));
    }

    #[test]
    fn docker_api_versions_parse_and_order() {
        assert_eq!(parse_api_version("1.49\n"), Some((1, 49)));
        assert_eq!(parse_api_version("1.52"), Some((1, 52)));
        assert_eq!(parse_api_version("1.5"), Some((1, 5)));
        assert!(parse_api_version("1.5").unwrap() < IMAGE_PLATFORM_API);
        assert!(parse_api_version("2.0").unwrap() >= IMAGE_PLATFORM_API);
        assert_eq!(parse_api_version(""), None);
        assert_eq!(parse_api_version("unknown"), None);
    }

    #[test]
    fn a_config_image_name_has_a_timestamp_and_random_tag() {
        let name = new_config_image_name();
        let tag = name
            .strip_prefix("snouty-config:")
            .unwrap_or_else(|| panic!("got: {name}"));
        assert!(
            tag.len() == 20 && tag.chars().nth(8) == Some('-') && tag.chars().nth(15) == Some('-'),
            "tag format should be YYYYMMDD-HHMMSS-XXXX, got: {tag}"
        );
    }

    // Real `--version` banners: podman-docker installs `docker` as a script
    // that execs podman, so the disguise announces itself here — no need for
    // the daemon-querying `version` subcommand.
    #[test]
    fn version_output_identifies_podman_in_disguise() {
        // podman-docker 4.9.3's `docker --version`, and podman's own.
        assert!(version_output_is_podman(b"podman version 4.9.3\n"));
        // The subcommand banner, in case a caller ever feeds it in.
        assert!(version_output_is_podman(
            b"Client:       Podman Engine\nVersion:      4.9.3\n"
        ));

        // Genuine docker, standalone and Docker Desktop.
        assert!(!version_output_is_podman(
            b"Docker version 29.1.3, build 29.1.3-0ubuntu3~24.04.2\n"
        ));
        assert!(!version_output_is_podman(
            b"Docker version 27.4.0, build bde2b89\n"
        ));

        // Nothing to read is not podman, and invalid UTF-8 must not panic.
        assert!(!version_output_is_podman(b""));
        assert!(!version_output_is_podman(&[0xff, 0xfe, 0xfd]));
    }

    #[test]
    fn explicit_docker_runs_real_docker() {
        let rt = select_runtime(
            Some(ContainerEngine::Docker),
            CliKind::Docker,
            CliKind::Podman,
        )
        .unwrap();
        assert_eq!(rt.engine_kind(), ContainerEngine::Docker);
        assert_eq!(rt.name(), "docker");
    }

    #[test]
    fn explicit_docker_that_is_podman_fails() {
        let err = select_runtime(
            Some(ContainerEngine::Docker),
            CliKind::Podman,
            CliKind::Podman,
        )
        .err()
        .unwrap();
        assert_eq!(
            err.to_string(),
            "the container engine setting is set to docker, but the docker binary is podman \
             in disguise"
        );
        let report = format!("{err:?}");
        assert!(
            report.contains("to podman, or unset both to use auto-detection"),
            "expected both fixes in the suggestion, got: {report}"
        );
    }

    #[test]
    fn explicit_docker_missing_fails() {
        let err = select_runtime(
            Some(ContainerEngine::Docker),
            CliKind::Missing,
            CliKind::Podman,
        )
        .err()
        .unwrap();
        assert_eq!(
            err.to_string(),
            "the container engine setting is set to docker, but 'docker --version' failed"
        );
        assert!(format!("{err:?}").contains("use auto-detection"));
    }

    #[test]
    fn explicit_docker_missing_without_podman_suggests_only_install() {
        let err = select_runtime(
            Some(ContainerEngine::Docker),
            CliKind::Missing,
            CliKind::Missing,
        )
        .err()
        .unwrap();
        let report = format!("{err:?}");
        assert!(report.contains("install Docker"), "got: {report}");
        assert!(!report.contains("auto-detection"), "got: {report}");
    }

    #[test]
    fn explicit_podman_runs_podman() {
        let rt = select_runtime(
            Some(ContainerEngine::Podman),
            CliKind::Docker,
            CliKind::Podman,
        )
        .unwrap();
        assert_eq!(rt.engine_kind(), ContainerEngine::Podman);
        assert_eq!(rt.name(), "podman");
    }

    #[test]
    fn explicit_podman_that_is_docker_fails() {
        let err = select_runtime(
            Some(ContainerEngine::Podman),
            CliKind::Docker,
            CliKind::Docker,
        )
        .err()
        .unwrap();
        assert_eq!(
            err.to_string(),
            "the container engine setting is set to podman, but the podman binary is docker \
             in disguise"
        );
        assert!(format!("{err:?}").contains("use auto-detection"));
    }

    #[test]
    fn explicit_podman_missing_fails() {
        // A `docker` that is podman does not stand in for an explicit podman.
        let err = select_runtime(
            Some(ContainerEngine::Podman),
            CliKind::Podman,
            CliKind::Missing,
        )
        .err()
        .unwrap();
        assert_eq!(
            err.to_string(),
            "the container engine setting is set to podman, but 'podman --version' failed"
        );
        assert!(format!("{err:?}").contains("use auto-detection"));
    }

    #[test]
    fn explicit_podman_without_docker_suggests_only_install() {
        for podman in [CliKind::Docker, CliKind::Missing] {
            let err = select_runtime(Some(ContainerEngine::Podman), CliKind::Missing, podman)
                .err()
                .unwrap();
            let report = format!("{err:?}");
            assert!(report.contains("install podman"), "{podman:?}: {report}");
            assert!(!report.contains("auto-detection"), "{podman:?}: {report}");
        }
    }

    #[test]
    fn auto_prefers_podman() {
        for docker in [CliKind::Docker, CliKind::Podman, CliKind::Missing] {
            let rt = select_runtime(None, docker, CliKind::Podman).unwrap();
            assert_eq!(
                rt.engine_kind(),
                ContainerEngine::Podman,
                "docker: {docker:?}"
            );
            assert_eq!(rt.name(), "podman", "docker: {docker:?}");
        }
    }

    #[test]
    fn auto_falls_back_to_real_docker() {
        let rt = select_runtime(None, CliKind::Docker, CliKind::Missing).unwrap();
        assert_eq!(rt.engine_kind(), ContainerEngine::Docker);
        assert_eq!(rt.name(), "docker");
    }

    #[test]
    fn auto_runs_podman_docker_as_podman() {
        let rt = select_runtime(None, CliKind::Podman, CliKind::Missing).unwrap();
        assert_eq!(rt.engine_kind(), ContainerEngine::Podman);
        assert_eq!(rt.name(), "docker");
    }

    #[test]
    fn auto_with_nothing_installed_fails() {
        let err = select_runtime(None, CliKind::Missing, CliKind::Missing)
            .err()
            .unwrap();
        assert_eq!(err.to_string(), "neither podman nor docker is installed");
    }

    // `--version` banners. Docker prints `Docker version <version>, build
    // <commit>` (docker/cli `cmd/docker/docker.go`, unchanged since 2019).
    #[test]
    fn parse_container_engine_version_reads_the_banner() {
        assert_eq!(
            parse_container_engine_version("Docker version 27.4.0, build bde2b89\n"),
            Some((27, 4, 0))
        );
        assert_eq!(
            parse_container_engine_version("Docker version 20.10.24+dfsg1, build 297e128\n"),
            Some((20, 10, 24))
        );
        assert_eq!(
            parse_container_engine_version("Docker version 28.3.0-rc.1, build 1f8b2e4\n"),
            Some((28, 3, 0))
        );
        // A Docker built without a version.
        assert_eq!(
            parse_container_engine_version(
                "Docker version unknown-version, build unknown-commit\n"
            ),
            None
        );
        // Podman prints cobra's default, `<binary> version <version>`.
        assert_eq!(
            parse_container_engine_version("podman version 4.9.3\n"),
            Some((4, 9, 3))
        );
        assert_eq!(
            parse_container_engine_version("podman-remote version 5.4.0\n"),
            Some((5, 4, 0))
        );
        assert_eq!(
            parse_container_engine_version("podman version 6.3.0-dev\n"),
            Some((6, 3, 0))
        );
        assert_eq!(parse_container_engine_version(""), None);
    }

    #[test]
    fn probe_reads_the_version_banner() {
        let dir = tempfile::tempdir().unwrap();
        let probe = |name: &str, body: &str| {
            let cmd = dir.path().join(name);
            crate::testutils::write_script(&cmd, body);
            CliKind::probe(cmd.to_str().unwrap())
        };
        assert_eq!(
            probe("podman", "echo 'podman version 5.4.0'\n"),
            CliKind::Podman
        );
        assert_eq!(
            probe("docker", "echo 'Docker version 27.4.0, build bde2b89'\n"),
            CliKind::Docker
        );
        assert_eq!(probe("broken", "exit 1\n"), CliKind::Missing);
        assert_eq!(
            CliKind::probe(dir.path().join("absent").to_str().unwrap()),
            CliKind::Missing
        );
    }

    #[test]
    fn normalize_repo_expands_docker_hub_shorthand() {
        assert_eq!(normalize_repo("nginx"), "docker.io/library/nginx");
        assert_eq!(normalize_repo("user/app"), "docker.io/user/app");
        assert_eq!(normalize_repo("docker.io/nginx"), "docker.io/library/nginx");
        assert_eq!(
            normalize_repo("index.docker.io/library/nginx"),
            "docker.io/library/nginx"
        );
        assert_eq!(normalize_repo("localhost:5000/app"), "localhost:5000/app");
        assert_eq!(normalize_repo("ghcr.io/org/app"), "ghcr.io/org/app");
    }

    #[test]
    fn mirror_path_keeps_the_source_registry_readable() {
        let mirror = |image: &str| mirror_path(image).expect("legal address");
        assert_eq!(
            mirror("ghcr.io/org/app:v1"),
            "snouty-mirror/ghcr.io/org/app:v1"
        );
        // A port cannot keep its colon inside a path, so it takes `__`.
        assert_eq!(
            mirror("localhost:5000/app:v1"),
            "snouty-mirror/localhost__5000/app:v1"
        );
        assert_eq!(mirror("localhost/app:v1"), "snouty-mirror/localhost/app:v1");
        // A path segment cannot carry uppercase, and the fold names the same
        // registry. A runtime reads `MyRegistry` as an address for the same
        // reason: only an address carries uppercase.
        assert_eq!(
            mirror("Registry.Example.com/org/app:v1"),
            "snouty-mirror/registry.example.com/org/app:v1"
        );
        assert_eq!(
            mirror("MyRegistry/app:v1"),
            "snouty-mirror/myregistry/app:v1"
        );
        assert_eq!(mirror("myapp:latest"), "myapp:latest");
        assert_eq!(mirror("org/app:v1"), "org/app:v1");
        assert_eq!(mirror("app:v1@sha256:abc"), "app:v1@sha256:abc");
    }

    /// An IPv6 literal address keeps its brackets after the two edits, and no
    /// path segment carries a bracket. snouty says so instead of handing the
    /// runtime a reference it rejects.
    #[test]
    fn mirror_path_refuses_an_address_with_no_legal_spelling() {
        let error = mirror_path("[::1]:5000/app:v1").expect_err("brackets are illegal");
        assert!(
            error.to_string().contains("not a legal image path segment"),
            "{error}"
        );
    }

    /// `strip_registry` must undo `config_image_ref`, because the platform
    /// never sees the registry that the image is pushed to.
    #[test]
    fn a_generated_config_ref_strips_back_to_a_bare_name() {
        for registry in [
            "us-central1-docker.pkg.dev/proj/repo",
            "us-central1-docker.pkg.dev/proj/repo/",
            "https://us-central1-docker.pkg.dev/proj/repo",
        ] {
            let registry: Registry = registry.parse().unwrap();
            let image_ref = config_image_ref(&registry, &new_config_image_name());
            let bare = strip_registry(&image_ref, &registry.to_string());
            assert!(bare.starts_with("snouty-config:"), "got: {bare}");
            assert!(!bare.contains('/'), "got: {bare}");
        }
    }

    #[test]
    fn strip_registry_drops_only_our_own_address() {
        let registry = "us-central1-docker.pkg.dev/proj/repo";
        assert_eq!(
            strip_registry(
                "us-central1-docker.pkg.dev/proj/repo/snouty-config@sha256:abc",
                registry
            ),
            "snouty-config@sha256:abc"
        );
        assert_eq!(
            strip_registry("reg.example.com/repo/app:v1", "reg.example.com/repo/"),
            "app:v1"
        );
        assert_eq!(
            strip_registry("ghcr.io/org/app:v1", registry),
            "ghcr.io/org/app:v1"
        );
        // A prefix that matches only as text, not as a whole path segment.
        assert_eq!(
            strip_registry("reg.example.com/repository/app:v1", "reg.example.com/repo"),
            "reg.example.com/repository/app:v1"
        );
    }

    #[test]
    fn image_repo_and_tag_split_references() {
        assert_eq!(image_repo("redis:7"), "redis");
        assert_eq!(image_ref_tag("redis:7"), "7");
        assert_eq!(image_repo("nginx"), "nginx");
        assert_eq!(image_ref_tag("nginx"), "latest");
        assert_eq!(image_repo("localhost:5000/app:v1"), "localhost:5000/app");
        assert_eq!(image_ref_tag("localhost:5000/app:v1"), "v1");
        assert_eq!(image_repo("localhost:5000/app"), "localhost:5000/app");
        assert_eq!(image_ref_tag("localhost:5000/app"), "latest");
        assert_eq!(
            image_repo("ghcr.io/org/app:v2@sha256:abc"),
            "ghcr.io/org/app"
        );
        assert_eq!(image_ref_tag("ghcr.io/org/app:v2@sha256:abc"), "v2");
    }

    /// Degenerate names with several colons strip to a fixed point in one
    /// pass — the hegel counterexample from #209.
    #[test]
    fn image_repo_is_stable_on_degenerate_refs() {
        assert_eq!(image_repo("::@"), "");
        assert_eq!(digest_only_ref("::@"), "@");
        assert_eq!(digest_only_ref("@"), "@");
        assert_eq!(image_repo("a:b:c"), "a");
        assert_eq!(digest_only_ref("a:b:c@sha256:abc"), "a@sha256:abc");
    }

    #[test]
    fn digests_for_repo_matches_normalized_repos() {
        let entries = vec![
            "redis@sha256:child".to_string(),
            "docker.io/library/redis@sha256:list".to_string(),
            "mirror.example.com/redis@sha256:other".to_string(),
        ];
        // Both Hub spellings match each other; the mirror doesn't.
        assert_eq!(
            digests_for_repo("docker.io/library/redis", &entries),
            vec!["sha256:child".to_string(), "sha256:list".to_string()]
        );
        assert_eq!(
            digests_for_repo("mirror.example.com/redis", &entries),
            vec!["sha256:other".to_string()]
        );
        assert!(digests_for_repo("ghcr.io/redis", &entries).is_empty());
    }

    #[test]
    fn classify_manifest_json_shapes() {
        let list_amd64 = br#"{"manifests": [{"platform": {"architecture": "arm64"}}, {"platform": {"architecture": "amd64"}}]}"#;
        assert_eq!(
            classify_manifest_json(list_amd64),
            RemoteManifest::List { has_amd64: true }
        );
        let list_arm = br#"{"manifests": [{"platform": {"architecture": "arm64"}}]}"#;
        assert_eq!(
            classify_manifest_json(list_arm),
            RemoteManifest::List { has_amd64: false }
        );
        let single = br#"{"schemaVersion": 2, "config": {}, "layers": []}"#;
        assert_eq!(classify_manifest_json(single), RemoteManifest::Single);
        assert_eq!(
            classify_manifest_json(b"not json"),
            RemoteManifest::NotFound
        );
    }

    #[test]
    fn parse_docker_push_digest_typical() {
        let stdout = "\
The push refers to repository [registry.example.com/myimage]
5f70bf18a086: Layer already exists
latest: digest: sha256:abc123def456 size: 1234
";
        let digest = parse_docker_push_digest(stdout).unwrap();
        assert_eq!(digest, "sha256:abc123def456");
    }

    #[test]
    fn parse_docker_push_digest_no_digest() {
        let stdout = "The push refers to repository [registry.example.com/myimage]\n";
        let result = parse_docker_push_digest(stdout);
        assert!(result.is_err());
        let err = format!("{:?}", result.unwrap_err());
        assert!(err.contains("failed to parse digest"), "got: {err}");
    }

    #[test]
    fn parse_docker_push_digest_ambiguous() {
        let stdout = "\
tag1: digest: sha256:aaa111 size: 100
tag2: digest: sha256:bbb222 size: 200
";
        let result = parse_docker_push_digest(stdout);
        assert!(result.is_err());
        let err = format!("{:?}", result.unwrap_err());
        assert!(err.contains("ambiguous"), "got: {err}");
    }

    #[test]
    fn parse_docker_push_digest_empty() {
        let result = parse_docker_push_digest("");
        assert!(result.is_err());
    }

    #[test]
    fn digest_only_ref_strips_tag() {
        assert_eq!(
            digest_only_ref("example.com/foo/snouty-config:20260615-abcd@sha256:abc123"),
            "example.com/foo/snouty-config@sha256:abc123"
        );
    }

    #[test]
    fn digest_only_ref_with_port_strips_tag() {
        assert_eq!(
            digest_only_ref("localhost:5000/snouty-config:latest@sha256:abc123"),
            "localhost:5000/snouty-config@sha256:abc123"
        );
    }

    #[test]
    fn digest_only_ref_already_digest_only() {
        assert_eq!(
            digest_only_ref("example.com/foo/snouty-config@sha256:abc123"),
            "example.com/foo/snouty-config@sha256:abc123"
        );
    }

    #[test]
    fn digest_only_ref_no_digest_unchanged() {
        assert_eq!(
            digest_only_ref("example.com/foo/snouty-config:v1"),
            "example.com/foo/snouty-config:v1"
        );
    }

    #[test]
    fn image_exists_from_inspect_output_accepts_success() {
        let result = image_exists_from_inspect_output(
            "docker",
            "app:latest",
            &std::process::Output {
                status: std::process::ExitStatus::from_raw(0),
                stdout: Vec::new(),
                stderr: Vec::new(),
            },
        )
        .unwrap();

        assert!(result);
    }

    #[test]
    fn image_exists_from_inspect_output_reports_missing_image() {
        let result = image_exists_from_inspect_output(
            "docker",
            "missing:latest",
            &std::process::Output {
                status: std::process::ExitStatus::from_raw(1 << 8),
                stdout: Vec::new(),
                stderr: b"Error response from daemon: No such image: missing:latest".to_vec(),
            },
        )
        .unwrap();

        assert!(!result);
    }

    #[test]
    fn image_exists_from_inspect_output_surfaces_runtime_errors() {
        let err = image_exists_from_inspect_output(
            "docker",
            "app:latest",
            &std::process::Output {
                status: std::process::ExitStatus::from_raw(1 << 8),
                stdout: Vec::new(),
                stderr: b"Cannot connect to the Docker daemon at unix:///var/run/docker.sock"
                    .to_vec(),
            },
        )
        .unwrap_err();

        let debug = format!("{err:?}");
        assert!(
            debug.contains("Cannot connect to the Docker daemon"),
            "expected daemon error details, got: {debug}"
        );
    }
}
