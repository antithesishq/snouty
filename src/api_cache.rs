//! A domain-aware cache for Antithesis API responses.
//!
//! Admission follows the server: a response is stored only when its
//! `Cache-Control` header grants a positive freshness lifetime (see
//! [`CachePolicy::from_headers`]). The live API grants one only for a
//! resource that can no longer change — a terminal run's detail, its logs,
//! and a finished build's logs — and sends `no-cache` for everything else
//! (observed on the antithesis-orbitinghail tenant, release 67.0). The one
//! exception is logs up to a fixed vtime, which never change once the
//! timeline has passed it and are then cached whatever the headers say (see
//! `AntithesisApi::get_run_logs`).
//! An entry expires when its freshness lifetime runs out. The cache never
//! revalidates: an expired entry is a miss.
//!
//! The cache lives on disk in `$XDG_CACHE_HOME/snouty`, in a directory with
//! mode 0700, because some responses, such as logs, can hold sensitive data.
//! It survives reboots, so each commit trims it to its size limit (see
//! [`trim`], and [`crate::settings::Settings::api_cache_max_size`]).
//!
//! The cache is infallible by construction: every cache error — unreadable
//! entry, unwritable directory, corrupt index — degrades to a cache miss and
//! the request goes to the server. Storage is [`cacache`], which is safe for
//! concurrent readers and writers across processes.
//!
//! Keys are built from the handler's own typed parameters (see [`CacheKey`]).
//! Values are snouty's serialization of the parsed response — a JSON object,
//! or one JSON value per line for a stream — not the server's bytes, which is
//! why every key carries the generated-client hash: an entry written by one
//! build may not match the next build's types.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, SystemTime};

use base64::{Engine as _, prelude::BASE64_URL_SAFE_NO_PAD};
use futures_util::StreamExt;
use log::{debug, warn};
use serde::Serialize;
use serde::de::DeserializeOwned;
use serde_json::Value;
use sha1::Sha1;
use sha2::{Digest, Sha256};
use tokio::io::AsyncWriteExt;

use crate::env;
use crate::ndjson::{JsonStream, json_lines};
use crate::settings;
use crate::tag::Tagged;

mod policy;
pub use policy::CachePolicy;

/// Cache directory name under snouty's cache dir. Bump the version when the
/// on-disk format changes or admission tightens; old entries are then
/// abandoned.
const CACHE_DIR_NAME: &str = "api-cache-v4";

/// Bodies larger than this are not cached (see
/// [`crate::settings::Settings::api_cache_max_file_size`] to override).
pub const DEFAULT_MAX_FILE_SIZE: u64 = 100 * 1024 * 1024;

/// The total size of the entries that [`trim`] keeps (see
/// [`crate::settings::Settings::api_cache_max_size`] to override).
pub const DEFAULT_MAX_SIZE: u64 = 1024 * 1024 * 1024;

/// A file under `<cache>/tmp` older than this is the partial write of an
/// interrupted process. A live writer touches its file on each write, and a
/// cacheable response does not take this long to stream.
const STALE_TEMP_AGE: Duration = Duration::from_hours(24);

/// Content that no entry refers to and that is younger than this can belong
/// to a write in progress, which indexes its content right after it writes
/// it.
const ORPHAN_AGE: Duration = Duration::from_mins(10);

/// A process trims the cache again once it has committed this fraction of
/// the cache's size limit since its last trim.
const TRIM_FRACTION: u64 = 16;

/// Env var that overrides the cache directory outright (used as-is, no
/// `snouty/api-cache-v4` suffix). This exists for test harnesses, which need
/// an isolated cache without moving the rest of `XDG_CACHE_HOME`.
const API_CACHE_DIR_VAR_NAME: &str = "SNOUTY_API_CACHE_DIR";

/// Create `dir` and its parents, and set its mode to 0700.
fn create_private_dir(dir: &Path) -> color_eyre::Result<()> {
    settings::mkdir(dir, true, 0o700)?;
    // mkdir sets the mode only on a directory that it creates.
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(dir, std::fs::Permissions::from_mode(0o700))?;
    }
    Ok(())
}

/// The default cache directory: `$SNOUTY_API_CACHE_DIR` if set, else
/// `snouty/api-cache-v4` under `XDG_CACHE_HOME` (see
/// [`settings::cache_dir`]), which this creates with mode 0700. `None`
/// disables caching.
pub fn default_dir() -> Option<PathBuf> {
    if let Some(dir) = env::var(API_CACHE_DIR_VAR_NAME).ok().flatten() {
        return Some(PathBuf::from(dir));
    }
    let dir = settings::cache_dir()?.join(CACHE_DIR_NAME);
    if let Err(err) = create_private_dir(&dir) {
        warn!(
            "cannot create the API cache at {}, bypassing cache: {err}",
            dir.display()
        );
        return None;
    }
    Some(dir)
}

/// A cache entry's identity: the operation, the handler's parameters, the
/// base URL (two tenants must never share an entry), and the generated-client
/// hash (entries never outlive the client that wrote them).
///
/// Handlers get their key from the `#[cached]` attribute (see
/// [`snouty_macros::cached`]), which serializes every handler parameter into
/// it — a parameter or field added to a handler enters the key automatically
/// instead of silently aliasing entries that differ in it.
pub struct CacheKey {
    key: String,
    /// The operation and its parameters, duplicated out of `key`'s opaque
    /// text so log messages can name the request.
    operation: &'static str,
    params: String,
}

impl CacheKey {
    fn new(base_url: &str, operation: &'static str, params: &impl Serialize) -> Self {
        // JSON escapes any newline inside a string and a URL cannot carry a
        // raw one, so '\n' cannot occur inside a segment.
        let params =
            serde_json::to_string(params).expect("handler cache-key parameters serialize to JSON");
        let identity = format!(
            "{}\n{base_url}\n{operation}\n{params}",
            env!("SNOUTY_GENERATED_API_HASH")
        );
        // cacache stores each key verbatim in its index; hashing keeps the
        // stored key fixed-length however large the parameters get.
        let key = BASE64_URL_SAFE_NO_PAD.encode(Sha256::digest(identity));
        Self {
            key,
            operation,
            params,
        }
    }
}

impl std::fmt::Display for CacheKey {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{} {}", self.operation, self.params)
    }
}

/// The entry metadata field that holds the expiry (see [`Clock`]).
const EXPIRES_AT: &str = "expires_at";

/// The cache's time source. It stamps each entry's write time, and mints and
/// checks its expiry in whole seconds since the Unix epoch, the unit of
/// `max-age`.
trait Clock: std::fmt::Debug + Send + Sync {
    /// Wall-clock time since the Unix epoch, because entries outlive the
    /// process.
    fn now(&self) -> Duration;

    /// The expiry of an entry that lives for `lifetime` from now.
    fn expiry(&self, lifetime: Duration) -> u64 {
        self.now().as_secs().saturating_add(lifetime.as_secs())
    }

    /// The time left before `entry` expires, or `None` once it has passed
    /// or the entry has no expiry.
    fn remaining(&self, entry: &cacache::Metadata) -> Option<Duration> {
        let expiry = entry.metadata[EXPIRES_AT].as_u64()?;
        Duration::from_secs(expiry)
            .checked_sub(self.now())
            .filter(|left| !left.is_zero())
    }
}

#[derive(Debug)]
struct SystemClock;

impl Clock for SystemClock {
    fn now(&self) -> Duration {
        SystemTime::now()
            .duration_since(SystemTime::UNIX_EPOCH)
            .unwrap_or_default()
    }
}

/// The index bucket that cacache 13 keeps for `key`.
/// `cacache_layout_matches_the_paths_that_trim_derives` pins this layout.
fn bucket_path(dir: &Path, key: &str) -> PathBuf {
    let hash = format!("{:x}", Sha1::digest(key));
    dir.join("index-v5")
        .join(&hash[..2])
        .join(&hash[2..4])
        .join(&hash[4..])
}

/// The file in which cacache 13 keeps the content with `integrity`.
/// `cacache_layout_matches_the_paths_that_trim_derives` pins this layout.
fn content_path(dir: &Path, integrity: &cacache::Integrity) -> PathBuf {
    let (algorithm, hash) = integrity.to_hex();
    dir.join("content-v2")
        .join(algorithm.to_string())
        .join(&hash[..2])
        .join(&hash[2..4])
        .join(&hash[4..])
}

fn files_older_than(dir: &Path, age: Duration) -> impl Iterator<Item = PathBuf> + use<> {
    walkdir::WalkDir::new(dir)
        .into_iter()
        .flatten()
        .filter(move |file| {
            file.file_type().is_file()
                && file
                    .metadata()
                    .ok()
                    .and_then(|metadata| metadata.modified().ok())
                    .and_then(|modified| modified.elapsed().ok())
                    .is_some_and(|elapsed| elapsed > age)
        })
        .map(walkdir::DirEntry::into_path)
}

/// Delete the index bucket of `entry`, unless the key was written again
/// since `entry` was listed.
fn remove_bucket(dir: &Path, entry: &cacache::Metadata) {
    let unchanged = cacache::metadata_sync(dir, &entry.key)
        .ok()
        .flatten()
        .is_some_and(|current| current.time == entry.time && current.integrity == entry.integrity);
    if unchanged {
        let _ = std::fs::remove_file(bucket_path(dir, &entry.key));
    }
}

/// A content file, and the number of live entries that refer to it.
struct Content {
    size: u64,
    refs: usize,
}

/// Delete the expired entries and the stale temp files under `dir`, then
/// the oldest entries until their content totals at most `max_size`
/// bytes. Entries with the same body share one content file, so a content
/// file is deleted only when no entry that stays refers to it. Errors are
/// ignored: a file that another process removed first is gone either way.
fn trim(dir: &Path, clock: &dyn Clock, max_size: u64) {
    for temp in files_older_than(&dir.join("tmp"), STALE_TEMP_AGE) {
        let _ = std::fs::remove_file(temp);
    }

    // The index can change after this point: other trims and writes run at
    // the same time, in this process and in others.
    let listed_at = SystemTime::now();
    // The content of the entries that this trim removes.
    let mut released = Vec::new();
    let mut live = Vec::new();
    for entry in cacache::list_sync(dir).flatten() {
        if clock.remaining(&entry).is_some() {
            live.push(entry);
        } else {
            remove_bucket(dir, &entry);
            released.push(content_path(dir, &entry.integrity));
        }
    }
    live.sort_by_key(|entry| entry.time);

    let mut contents: HashMap<PathBuf, Content> = HashMap::new();
    for entry in &live {
        let path = content_path(dir, &entry.integrity);
        contents
            .entry(path)
            .or_insert_with_key(|path| Content {
                size: std::fs::metadata(path).map_or(0, |metadata| metadata.len()),
                refs: 0,
            })
            .refs += 1;
    }
    let mut total: u64 = contents.values().map(|content| content.size).sum();
    for entry in live {
        if total <= max_size {
            break;
        }
        debug!("API cache over its size limit, evicting the oldest entry");
        remove_bucket(dir, &entry);
        let path = content_path(dir, &entry.integrity);
        let content = contents
            .get_mut(&path)
            .expect("each live entry has a content");
        content.refs -= 1;
        if content.refs == 0 {
            total -= content.size;
            contents.remove(&path);
            released.push(path);
        }
    }

    // A write of the same body since the listing has rewritten the file,
    // and an entry that was not listed can refer to it.
    let released = released.into_iter().filter(|path| {
        std::fs::metadata(path)
            .and_then(|metadata| metadata.modified())
            .is_ok_and(|modified| modified < listed_at)
    });
    // Evicted or replaced entries and killed writers also leave content
    // that no entry refers to.
    let orphans = files_older_than(&dir.join("content-v2"), ORPHAN_AGE);
    for path in released.chain(orphans) {
        if !contents.contains_key(&path) {
            let _ = std::fs::remove_file(path);
        }
    }
}

/// The API response cache. Cheap to clone; all state is on disk.
#[derive(Clone, Debug)]
pub struct ApiCache {
    /// `None` disables the cache: every lookup misses and every store is a
    /// no-op.
    dir: Option<PathBuf>,
    max_file_size: u64,
    max_size: u64,
    /// The bytes that this process has committed since its last trim. It
    /// starts at the trim threshold, so the first commit trims.
    untrimmed: Arc<AtomicU64>,
    /// The tenant every key is bound to.
    base_url: String,
    /// Announce each hit on stderr (the `--verbose` request log has no
    /// request to show for a hit, so that line takes its place).
    verbose: bool,
    clock: Arc<dyn Clock>,
}

impl ApiCache {
    pub fn new(
        dir: Option<PathBuf>,
        max_file_size: u64,
        max_size: u64,
        base_url: String,
        verbose: bool,
    ) -> Self {
        Self {
            dir,
            max_file_size,
            max_size,
            untrimmed: Arc::new(AtomicU64::new(max_size / TRIM_FRACTION)),
            base_url,
            verbose,
            clock: Arc::new(SystemClock),
        }
    }

    /// The same cache, with time from `clock`.
    #[cfg(test)]
    fn with_clock(self, clock: impl Clock + 'static) -> Self {
        Self {
            clock: Arc::new(clock),
            ..self
        }
    }

    /// The same cache, trimmed to `max_size`.
    #[cfg(test)]
    fn with_max_size(self, max_size: u64) -> Self {
        Self {
            max_size,
            untrimmed: Arc::new(AtomicU64::new(max_size / TRIM_FRACTION)),
            ..self
        }
    }

    /// The admission verdict for a response's headers. A disabled cache
    /// returns [`CachePolicy::Uncacheable`] without parsing them.
    pub fn headers_policy(&self, headers: &http::HeaderMap) -> CachePolicy {
        if self.dir.is_none() {
            return CachePolicy::Uncacheable;
        }
        let policy = CachePolicy::from_headers(headers);
        if matches!(policy, CachePolicy::Uncacheable) {
            debug!("response cache headers do not allow caching");
        }
        policy
    }

    /// The cache key for `operation` with `params`, bound to this cache's
    /// tenant.
    pub fn key(&self, operation: &'static str, params: &impl Serialize) -> CacheKey {
        CacheKey::new(&self.base_url, operation, params)
    }

    fn note_hit(&self, key: &CacheKey) {
        debug!("API cache hit for {key}");
        if self.verbose {
            eprintln!("* response served from the local cache: {key}");
        }
    }

    /// Evict `key` so a broken or expired entry does not stay on disk.
    /// Its content stays until [`trim`] finds that no entry refers to it.
    async fn evict(&self, key: &CacheKey) {
        let Some(dir) = &self.dir else { return };
        let bucket = bucket_path(dir, &key.key);
        let _ = tokio::task::spawn_blocking(move || std::fs::remove_file(bucket)).await;
    }

    /// Commit the entry, `size` bytes, that `writer` holds in `dir`. Trim
    /// the cache at the first commit of the process, then each time the
    /// process has committed [`TRIM_FRACTION`] of `max_size` since: a
    /// paginated listing commits each page.
    async fn commit(&self, dir: &Path, key: &CacheKey, writer: cacache::Writer, size: u64) {
        if let Err(err) = writer.commit().await {
            warn!("API cache commit failed for {key}: {err}");
            return;
        }
        let untrimmed = self.untrimmed.fetch_add(size, Ordering::Relaxed) + size;
        if untrimmed < self.max_size / TRIM_FRACTION {
            return;
        }
        self.untrimmed.store(0, Ordering::Relaxed);
        let dir = dir.to_owned();
        let clock = Arc::clone(&self.clock);
        let max_size = self.max_size;
        let _ = tokio::task::spawn_blocking(move || trim(&dir, &*clock, max_size)).await;
    }

    /// The content and remaining lifetime of the entry under `key`, or
    /// `None` when there is none or it has expired. An expired or unusable
    /// entry is evicted.
    async fn fresh_entry(&self, key: &CacheKey) -> Option<(cacache::Integrity, Duration)> {
        let metadata = match cacache::metadata(self.dir.as_ref()?, &key.key).await {
            Ok(metadata) => metadata?,
            Err(err) => {
                warn!("API cache read failed for {key}, bypassing cache: {err}");
                self.evict(key).await;
                return None;
            }
        };
        if let Some(remaining) = self.clock.remaining(&metadata) {
            Some((metadata.integrity, remaining))
        } else {
            debug!("API cache entry for {key} has expired");
            self.evict(key).await;
            None
        }
    }

    /// The index options for an entry written now that expires after
    /// `lifetime`.
    fn write_opts(&self, lifetime: Duration) -> cacache::WriteOpts {
        let expiry = self.clock.expiry(lifetime);
        cacache::WriteOpts::new()
            .time(self.clock.now().as_millis())
            .metadata(serde_json::json!({ EXPIRES_AT: expiry }))
    }

    /// The cached value under `key`, deserialized. Returns `None` if the key
    /// doesn't exist, has expired, or is unusable.
    pub async fn lookup_value<T: DeserializeOwned>(
        &self,
        key: &CacheKey,
    ) -> Option<Tagged<T, CachePolicy>> {
        let (integrity, remaining) = self.fresh_entry(key).await?;
        let bytes = match cacache::read_hash(self.dir.as_ref()?, &integrity).await {
            Ok(bytes) => bytes,
            Err(err) => {
                warn!("API cache read failed for {key}, bypassing cache: {err}");
                self.evict(key).await;
                return None;
            }
        };
        match serde_json::from_slice(&bytes) {
            Ok(value) => {
                self.note_hit(key);
                Some(Tagged::new(value, CachePolicy::Cacheable(remaining)))
            }
            Err(err) => {
                warn!("API cache entry for {key} does not parse, evicting: {err}");
                self.evict(key).await;
                None
            }
        }
    }

    /// Store a [`CachePolicy::Cacheable`]-tagged value under `key`; anything
    /// else is a no-op. Never fails: an oversized or unwritable entry is
    /// dropped and the caller keeps the value it already has.
    pub async fn store_value<T: Serialize>(&self, key: &CacheKey, tagged: &Tagged<T, CachePolicy>) {
        let Some(dir) = &self.dir else { return };
        let CachePolicy::Cacheable(lifetime) = *tagged.tag() else {
            return;
        };
        let bytes = match serde_json::to_vec(tagged.value()) {
            Ok(bytes) if bytes.len() as u64 > self.max_file_size => {
                debug!("API cache entry over the size limit, not caching");
                return;
            }
            Ok(bytes) => bytes,
            Err(err) => {
                warn!("API cache entry for {key} does not serialize, not caching: {err}");
                return;
            }
        };
        let written = async {
            let mut writer = self
                .write_opts(lifetime)
                .size(bytes.len())
                .open(dir, &key.key)
                .await?;
            writer.write_all(&bytes).await?;
            Ok::<_, color_eyre::Report>(writer)
        };
        match written.await {
            Ok(writer) => self.commit(dir, key, writer, bytes.len() as u64).await,
            Err(err) => warn!("API cache write failed for {key}, bypassing cache: {err}"),
        }
    }

    /// Replay the stream cached under `key`, or `None` if the key doesn't
    /// exist, has expired, or is unusable at open. The entry streams from
    /// disk; a read failure after open fails the replayed stream.
    pub async fn lookup_stream(&self, key: &CacheKey) -> Option<Tagged<JsonStream, CachePolicy>> {
        let (integrity, remaining) = self.fresh_entry(key).await?;
        let reader = match cacache::Reader::open_hash(self.dir.as_ref()?, integrity).await {
            Ok(reader) => reader,
            Err(err) => {
                warn!("API cache read failed for {key}, bypassing cache: {err}");
                self.evict(key).await;
                return None;
            }
        };
        self.note_hit(key);
        Some(Tagged::new(
            json_lines(tokio_util::io::ReaderStream::new(reader)),
            CachePolicy::Cacheable(remaining),
        ))
    }

    /// Tee a [`CachePolicy::Cacheable`]-tagged stream into the cache as the
    /// caller reads it, committing the entry only once the stream ends
    /// without an error (a stream the caller abandons partway, or that fails
    /// mid-way, is never committed). A
    /// [`CachePolicy::CacheableOnceComplete`] stream also needs its flag set
    /// by then. An [`CachePolicy::Uncacheable`] stream passes through
    /// untouched.
    /// Never fails: an oversized or unwritable entry is dropped and the
    /// caller keeps streaming.
    pub fn store_stream(
        &self,
        key: CacheKey,
        tagged: Tagged<JsonStream, CachePolicy>,
    ) -> Tagged<JsonStream, CachePolicy> {
        let Some(dir) = self.dir.clone() else {
            return tagged;
        };
        let (lifetime, complete) = match tagged.tag() {
            CachePolicy::Cacheable(lifetime) => (*lifetime, None),
            CachePolicy::CacheableOnceComplete(complete) => {
                (Duration::MAX, Some(Arc::clone(complete)))
            }
            CachePolicy::Uncacheable => return tagged,
        };
        let tag = tagged.tag().clone();
        let tee = Some(Tee {
            cache: self.clone(),
            dir,
            key,
            lifetime,
            writer: None,
            written: 0,
            complete,
        });
        let teed = futures_util::stream::unfold(
            (tagged.untag(), tee),
            |(mut stream, mut tee)| async move {
                let Some(item) = stream.next().await else {
                    // The source has ended: finish the commit before ending
                    // the tee'd stream, so a fully-read response is durably
                    // cached by the time the caller sees the end.
                    if let Some(Tee {
                        cache,
                        dir,
                        key,
                        writer: Some(writer),
                        written,
                        complete,
                        ..
                    }) = tee
                    {
                        if complete.is_some_and(|complete| !complete.load(Ordering::Relaxed)) {
                            debug!("API cache entry for {key} is incomplete, not caching");
                        } else {
                            cache.commit(&dir, &key, writer, written as u64).await;
                        }
                    }
                    return None;
                };
                match &item {
                    Ok(value) => {
                        if let Some(active) = tee.take() {
                            tee = active.append(value).await;
                        }
                    }
                    // An error means the stream is incomplete; never commit it.
                    Err(_) => tee = None,
                }
                Some((item, (stream, tee)))
            },
        )
        .fuse()
        .boxed();
        Tagged::new(teed, tag)
    }
}

/// The active half of a stream tee: the writer opens on the first value,
/// and dropping the tee (over the size budget, an error item, or any cache
/// error) abandons the entry uncommitted.
struct Tee {
    cache: ApiCache,
    dir: PathBuf,
    key: CacheKey,
    lifetime: Duration,
    writer: Option<cacache::Writer>,
    written: usize,
    /// For a [`CachePolicy::CacheableOnceComplete`] stream, the flag that
    /// must be set for the entry to commit.
    complete: Option<Arc<AtomicBool>>,
}

impl Tee {
    /// Write one serialized value into the entry. Returns `None` when the
    /// entry is abandoned.
    async fn append(mut self, value: &Value) -> Option<Self> {
        let mut line = serde_json::to_vec(value).expect("a serde_json::Value serializes");
        line.push(b'\n');
        self.written += line.len();
        if self.written as u64 > self.cache.max_file_size {
            debug!("API cache entry over the size limit, not caching");
            return None;
        }
        if self.writer.is_none() {
            let opts = self.cache.write_opts(self.lifetime);
            match opts.open(&self.dir, &self.key.key).await {
                Ok(writer) => self.writer = Some(writer),
                Err(err) => {
                    warn!(
                        "API cache write failed for {}, bypassing cache: {err}",
                        self.key
                    );
                    return None;
                }
            }
        }
        let writer = self.writer.as_mut().expect("the writer was just opened");
        if let Err(err) = writer.write_all(&line).await {
            warn!(
                "API cache write failed for {}, bypassing cache: {err}",
                self.key
            );
            return None;
        }
        Some(self)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures_util::TryStreamExt;
    use serde_json::Value;
    use tempfile::TempDir;

    const HOUR: CachePolicy = CachePolicy::Cacheable(Duration::from_secs(3600));

    fn test_cache(dir: &TempDir) -> ApiCache {
        ApiCache::new(
            Some(dir.path().to_path_buf()),
            DEFAULT_MAX_FILE_SIZE,
            DEFAULT_MAX_SIZE,
            "http://t".to_owned(),
            false,
        )
    }

    fn values_stream(values: &[Value], policy: CachePolicy) -> Tagged<JsonStream, CachePolicy> {
        let items: Vec<color_eyre::Result<Value>> = values.iter().cloned().map(Ok).collect();
        Tagged::new(futures_util::stream::iter(items).boxed(), policy)
    }

    // The key separates tenants, operations, and every parameter; only a
    // full match replays another call's entry.
    #[test]
    fn cache_keys_separate_tenants_operations_and_params() {
        let key =
            |base: &str, op: &'static str, params: &str| CacheKey::new(base, op, &(params)).key;
        let reference = key("https://a.example.com", "get_run", "run-1");
        assert_eq!(reference, key("https://a.example.com", "get_run", "run-1"));
        assert_ne!(reference, key("https://b.example.com", "get_run", "run-1"));
        assert_ne!(
            reference,
            key("https://a.example.com", "get_run_logs", "run-1")
        );
        assert_ne!(reference, key("https://a.example.com", "get_run", "run-2"));
    }

    #[tokio::test]
    async fn a_stream_round_trips_through_the_cache() {
        let dir = TempDir::new().unwrap();
        let cache = test_cache(&dir);
        let key = || CacheKey::new("http://t", "get_run_logs", &("run-1"));
        let values = [
            serde_json::json!({"text": "one"}),
            serde_json::json!({"text": "two"}),
        ];

        let teed = cache
            .store_stream(key(), values_stream(&values, HOUR))
            .untag();
        assert_eq!(teed.try_collect::<Vec<_>>().await.unwrap(), values);

        let replay = cache.lookup_stream(&key()).await.expect("a cache hit");
        assert_eq!(
            replay.untag().try_collect::<Vec<_>>().await.unwrap(),
            values
        );
    }

    #[tokio::test]
    async fn a_failed_stream_is_never_committed() {
        let dir = TempDir::new().unwrap();
        let cache = test_cache(&dir);
        let key = || CacheKey::new("http://t", "get_run_logs", &("run-1"));

        let items: Vec<color_eyre::Result<Value>> = vec![
            Ok(serde_json::json!({"text": "one"})),
            Err(color_eyre::eyre::eyre!("mid-stream failure")),
            Ok(serde_json::json!({"text": "after the failure"})),
        ];
        let mut teed = cache
            .store_stream(
                key(),
                Tagged::new(futures_util::stream::iter(items).boxed(), HOUR),
            )
            .untag();
        // Drain past the error to the stream's end: even a caller that keeps
        // reading must not commit the broken body.
        let mut saw_error = false;
        while let Some(item) = teed.next().await {
            saw_error |= item.is_err();
        }
        assert!(saw_error);

        assert!(cache.lookup_stream(&key()).await.is_none());
    }

    #[tokio::test]
    async fn values_round_trip_through_the_cache() {
        let dir = TempDir::new().unwrap();
        let cache = test_cache(&dir);
        let key = CacheKey::new("http://t", "get_run", &("run-1"));

        assert!(cache.lookup_value::<Value>(&key).await.is_none());
        let tagged = Tagged::new(serde_json::json!({"run_id": "run-1"}), HOUR);
        cache.store_value(&key, &tagged).await;
        assert_eq!(
            cache.lookup_value::<Value>(&key).await.map(Tagged::untag),
            Some(serde_json::json!({"run_id": "run-1"}))
        );
    }

    // An Uncacheable tag makes the store a no-op: the cache itself honors
    // the handler's verdict.
    #[tokio::test]
    async fn an_uncacheable_value_is_not_stored() {
        let dir = TempDir::new().unwrap();
        let cache = test_cache(&dir);
        let key = CacheKey::new("http://t", "get_run", &("run-1"));

        let tagged = Tagged::new(
            serde_json::json!({"run_id": "run-1"}),
            CachePolicy::Uncacheable,
        );
        cache.store_value(&key, &tagged).await;
        assert!(cache.lookup_value::<Value>(&key).await.is_none());
    }

    // An entry the current type no longer parses is a miss, and it is
    // evicted so the fresh response can replace it.
    #[tokio::test]
    async fn an_unparsable_entry_degrades_to_a_miss() {
        #[derive(serde::Deserialize)]
        struct Object {
            #[allow(dead_code)]
            run_id: String,
        }

        let dir = TempDir::new().unwrap();

        let cache = test_cache(&dir);
        let key = CacheKey::new("http://t", "get_run", &("run-1"));

        cache
            .store_value(&key, &Tagged::new(serde_json::json!("a string"), HOUR))
            .await;
        assert!(cache.lookup_value::<Object>(&key).await.is_none());
        assert!(cache.lookup_value::<Value>(&key).await.is_none());
    }

    /// A clock in whole seconds that moves only when told to.
    #[derive(Clone, Debug, Default)]
    struct TestClock(Arc<std::sync::atomic::AtomicU64>);

    impl TestClock {
        fn advance(&self, by: Duration) {
            self.0.fetch_add(by.as_secs(), Ordering::Relaxed);
        }

        fn cache(&self, dir: &TempDir) -> ApiCache {
            test_cache(dir).with_clock(self.clone())
        }
    }

    impl Clock for TestClock {
        fn now(&self) -> Duration {
            Duration::from_secs(self.0.load(Ordering::Relaxed))
        }
    }

    #[tokio::test]
    async fn a_value_expires_after_its_lifetime() {
        let dir = TempDir::new().unwrap();
        let clock = TestClock::default();
        let cache = clock.cache(&dir);
        let key = CacheKey::new("http://t", "get_run", &("run-1"));
        let lifetime = Duration::from_secs(60);

        let tagged = Tagged::new(
            serde_json::json!({"run_id": "run-1"}),
            CachePolicy::Cacheable(lifetime),
        );
        cache.store_value(&key, &tagged).await;

        clock.advance(Duration::from_secs(59));
        let hit = cache
            .lookup_value::<Value>(&key)
            .await
            .expect("a fresh hit");
        assert!(
            matches!(hit.tag(), CachePolicy::Cacheable(left) if *left == Duration::from_secs(1))
        );

        clock.advance(Duration::from_secs(1));
        assert!(cache.lookup_value::<Value>(&key).await.is_none());
        // Expiry removed the entry, so even a clock moved back misses.
        assert!(
            TestClock::default()
                .cache(&dir)
                .lookup_value::<Value>(&key)
                .await
                .is_none()
        );
    }

    #[tokio::test]
    async fn a_stream_expires_after_its_lifetime() {
        let dir = TempDir::new().unwrap();
        let clock = TestClock::default();
        let cache = clock.cache(&dir);
        let key = || CacheKey::new("http://t", "get_run_logs", &("run-1"));
        let values = [serde_json::json!({"text": "one"})];

        let stream = values_stream(&values, CachePolicy::Cacheable(Duration::from_secs(60)));
        let teed = cache.store_stream(key(), stream).untag();
        teed.try_collect::<Vec<_>>().await.unwrap();

        clock.advance(Duration::from_secs(59));
        assert!(cache.lookup_stream(&key()).await.is_some());
        clock.advance(Duration::from_secs(1));
        assert!(cache.lookup_stream(&key()).await.is_none());
    }

    #[tokio::test]
    async fn a_complete_stream_never_expires() {
        let dir = TempDir::new().unwrap();
        let clock = TestClock::default();
        let cache = clock.cache(&dir);
        let key = || CacheKey::new("http://t", "get_run_logs", &("run-1"));
        let values = [serde_json::json!({"text": "one"})];

        let stream = values_stream(
            &values,
            CachePolicy::CacheableOnceComplete(Arc::new(AtomicBool::new(true))),
        );
        let teed = cache.store_stream(key(), stream).untag();
        teed.try_collect::<Vec<_>>().await.unwrap();

        clock.advance(Duration::from_hours(100 * 365 * 24));
        assert!(cache.lookup_stream(&key()).await.is_some());
    }

    #[tokio::test]
    async fn a_commit_evicts_the_oldest_entries_over_the_size_limit() {
        let dir = TempDir::new().unwrap();
        let clock = TestClock::default();
        // Each value below serializes to 18 bytes.
        let cache = clock.cache(&dir).with_max_size(2 * 18);
        let key = |run: &str| CacheKey::new("http://t", "get_run", &(run));
        for run in ["run-1", "run-2", "run-3"] {
            let tagged = Tagged::new(serde_json::json!({ "run_id": run }), HOUR);
            cache.store_value(&key(run), &tagged).await;
            clock.advance(Duration::from_secs(1));
        }

        assert!(cache.lookup_value::<Value>(&key("run-1")).await.is_none());
        assert!(cache.lookup_value::<Value>(&key("run-2")).await.is_some());
        assert!(cache.lookup_value::<Value>(&key("run-3")).await.is_some());
    }

    // A streamed entry counts toward the total.
    #[tokio::test]
    async fn a_commit_counts_the_size_of_a_stream() {
        let dir = TempDir::new().unwrap();
        let clock = TestClock::default();
        let line = serde_json::json!({ "text": "one" });
        let line_size = serde_json::to_vec(&line).unwrap().len() as u64 + 1;
        let cache = clock.cache(&dir).with_max_size(line_size);
        let key = |run: &str| CacheKey::new("http://t", "get_run_logs", &(run));
        for (run, text) in [("run-1", "one"), ("run-2", "two")] {
            let values = [serde_json::json!({ "text": text })];
            let teed = cache.store_stream(key(run), values_stream(&values, HOUR));
            teed.untag().try_collect::<Vec<_>>().await.unwrap();
            clock.advance(Duration::from_secs(1));
        }

        assert!(cache.lookup_stream(&key("run-1")).await.is_none());
        assert!(cache.lookup_stream(&key("run-2")).await.is_some());
    }

    #[tokio::test]
    async fn a_commit_deletes_expired_content_orphans_and_stale_temp_files() {
        let dir = TempDir::new().unwrap();
        let clock = TestClock::default();
        // Small enough that each commit trims.
        let cache = clock.cache(&dir).with_max_size(32);
        let key = |run: &str| CacheKey::new("http://t", "get_run", &(run));
        let store = async |run: &str, policy| {
            let tagged = Tagged::new(serde_json::json!({ "run_id": run }), policy);
            cache.store_value(&key(run), &tagged).await;
        };

        store("run-1", CachePolicy::Cacheable(Duration::from_secs(60))).await;
        let expired = cacache::metadata(dir.path(), &key("run-1").key)
            .await
            .unwrap()
            .unwrap()
            .integrity;
        let temp = dir.path().join("tmp");
        let stale = temp.join("stale");
        let live = temp.join("live");
        std::fs::File::create(&stale)
            .unwrap()
            .set_modified(SystemTime::now() - 2 * STALE_TEMP_AGE)
            .unwrap();
        std::fs::File::create(&live).unwrap();
        let orphan = async |body: &'static [u8]| {
            let integrity = cacache::write_hash(dir.path(), body).await.unwrap();
            content_path(dir.path(), &integrity)
        };
        let old_orphan = orphan(b"old").await;
        std::fs::File::open(&old_orphan)
            .unwrap()
            .set_modified(SystemTime::now() - 2 * ORPHAN_AGE)
            .unwrap();
        let new_orphan = orphan(b"new").await;

        clock.advance(Duration::from_secs(60));
        store("run-2", HOUR).await;

        assert!(cacache::read_hash(dir.path(), &expired).await.is_err());
        assert!(!stale.exists());
        assert!(live.exists());
        assert!(!old_orphan.exists());
        assert!(new_orphan.exists());
    }

    #[tokio::test]
    async fn cacache_layout_matches_the_paths_that_trim_derives() {
        let dir = TempDir::new().unwrap();
        let key = CacheKey::new("http://t", "get_run", &("run-1"));
        let integrity = cacache::write(dir.path(), &key.key, b"{}").await.unwrap();
        assert!(bucket_path(dir.path(), &key.key).is_file());
        assert!(content_path(dir.path(), &integrity).is_file());
    }

    // Entries with the same body share one content file.
    #[tokio::test]
    async fn a_commit_keeps_content_that_a_live_entry_shares() {
        let dir = TempDir::new().unwrap();
        let clock = TestClock::default();
        let cache = clock.cache(&dir);
        let key = |run: &str| CacheKey::new("http://t", "get_run_logs", &(run));
        let store = async |run: &str, policy| {
            let tagged = Tagged::new(serde_json::json!([]), policy);
            cache.store_value(&key(run), &tagged).await;
        };

        store("run-1", CachePolicy::Cacheable(Duration::from_secs(60))).await;
        store("run-2", HOUR).await;
        clock.advance(Duration::from_secs(60));
        store("run-3", HOUR).await;
        // Evict run-3 so that run-2 is the only live entry that refers to
        // the shared content.
        cache.evict(&key("run-3")).await;
        let tagged = Tagged::new(serde_json::json!({"other": true}), HOUR);
        cache.store_value(&key("run-4"), &tagged).await;

        assert!(cache.lookup_value::<Value>(&key("run-1")).await.is_none());
        assert!(cache.lookup_value::<Value>(&key("run-2")).await.is_some());
    }

    #[tokio::test]
    async fn a_process_trims_again_only_after_a_fraction_of_the_size_limit() {
        let dir = TempDir::new().unwrap();
        let cache = test_cache(&dir);
        let key = |run: &str| CacheKey::new("http://t", "get_run", &(run));
        let store = async |run: &str| {
            let tagged = Tagged::new(serde_json::json!({ "run_id": run }), HOUR);
            cache.store_value(&key(run), &tagged).await;
        };
        let stale = || {
            let temp = dir.path().join("tmp").join("stale");
            std::fs::create_dir_all(temp.parent().unwrap()).unwrap();
            std::fs::File::create(&temp)
                .unwrap()
                .set_modified(SystemTime::now() - 2 * STALE_TEMP_AGE)
                .unwrap();
            temp
        };

        let first = stale();
        store("run-1").await;
        assert!(!first.exists());
        let second = stale();
        store("run-2").await;
        assert!(second.exists());
    }

    // Older builds wrote entries without an expiry.
    #[tokio::test]
    async fn an_entry_without_an_expiry_misses() {
        let dir = TempDir::new().unwrap();
        let cache = test_cache(&dir);
        let key = CacheKey::new("http://t", "get_run", &("run-1"));

        cacache::write(dir.path(), &key.key, br#"{"run_id":"run-1"}"#)
            .await
            .unwrap();
        assert!(cache.lookup_value::<Value>(&key).await.is_none());
    }
}
