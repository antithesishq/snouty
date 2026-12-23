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
//! It survives reboots, so commits trim it to its size limit (see
//! [`Store::trim`], and [`crate::settings::Settings::api_cache_max_size`]).
//!
//! The cache is infallible by construction: every cache error — unreadable
//! entry, unwritable directory, corrupt index — degrades to a cache miss and
//! the request goes to the server.
//!
//! Keys are built from the handler's own typed parameters (see [`CacheKey`]).
//! Values are snouty's serialization of the parsed response — a JSON object,
//! or one JSON value per line for a stream — not the server's bytes, which is
//! why every key carries the generated-client hash: an entry written by one
//! build may not match the next build's types.
//!
//! # Storage
//!
//! The layout under the cache directory:
//!
//! - `index.db`: an SQLite database in WAL mode, with one row per entry.
//! - `tmp/`: the bodies of writes in progress.
//! - `data/<uuid>`: the body of an entry larger than [`INLINE_MAX`].
//!
//! A small body is stored in its row. A large body is a file that only its
//! row names: there is no deduplication. Each transaction is one or two
//! statements, and never spans file I/O, so many processes can share the
//! cache.
//!
//! A writer holds an exclusive advisory lock on its body file from creation
//! until its row commits, so [`Store::trim`] never deletes the file of a
//! live write. The kernel releases the lock when the writer's process dies.
//! A body file is synced before its rename into `data/`, and `data/` after,
//! so a row never names a file that a power loss truncated. A reader gets an
//! open [`File`], which stays readable after the entry is evicted.
//!
//! The cache needs a filesystem whose locks work between all the processes
//! that share it: SQLite relies on them as much as the body files do. A
//! network filesystem whose locks are local to each host, or a cache
//! directory shared by processes on several hosts, is not supported.

use std::fs::{self, DirBuilder, File, TryLockError};
use std::io::{self, Write as _};
use std::os::unix::fs::DirBuilderExt;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, SystemTime};

use base64::{Engine as _, prelude::BASE64_URL_SAFE_NO_PAD};
use color_eyre::Result;
use futures_util::StreamExt;
use log::{debug, warn};
use rusqlite::{Connection, OptionalExtension, TransactionBehavior};
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};
use tempfile::NamedTempFile;
use tokio::io::AsyncReadExt;
use uuid::Uuid;

use crate::env;
use crate::ndjson::{JsonStream, json_lines};
use crate::settings;
use crate::tag::Tagged;
use crate::util::{create_private_dir, try_remove_file};

mod policy;
pub use policy::CachePolicy;

/// Cache directory name under snouty's cache dir. Bump the version when the
/// on-disk format changes or admission tightens; old entries are then
/// abandoned.
const CACHE_DIR_NAME: &str = "api-cache-v6";

/// Bodies larger than this are not cached (see
/// [`crate::settings::Settings::api_cache_max_file_size`] to override).
pub const DEFAULT_MAX_FILE_SIZE: u64 = 100 * 1024 * 1024;

/// The total size of the entries that [`Store::trim`] keeps (see
/// [`crate::settings::Settings::api_cache_max_size`] to override).
pub const DEFAULT_MAX_SIZE: u64 = 1024 * 1024 * 1024;

/// A process trims the cache again once it has committed this fraction of
/// the cache's size limit since its last trim.
const TRIM_FRACTION: u64 = 16;

/// Bodies up to this size are stored in their row.
const INLINE_MAX: usize = 128 * 1024;

/// SQLite's page size. Larger pages suit rows that hold inline bodies.
const PAGE_SIZE: u32 = 16 * 1024;

/// [`Store::trim`] leaves alone a file in `tmp/` this young: its writer may
/// have created it and not locked it yet.
const TMP_GRACE: Duration = Duration::from_mins(10);

/// Env var that overrides the cache directory outright (used as-is, no
/// `snouty/api-cache-v6` suffix). This exists for test harnesses, which need
/// an isolated cache without moving the rest of `XDG_CACHE_HOME`.
const API_CACHE_DIR_VAR_NAME: &str = "SNOUTY_API_CACHE_DIR";

/// The default cache directory: `$SNOUTY_API_CACHE_DIR` if set, else
/// `snouty/api-cache-v6` under `XDG_CACHE_HOME` (see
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
        // Hashing keeps the stored key fixed-length however large the
        // parameters get.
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

/// The cache's time source. It mints and checks each entry's expiry in whole
/// seconds since the Unix epoch, the unit of `max-age`.
trait Clock: std::fmt::Debug + Send + Sync {
    /// Wall-clock time since the Unix epoch, because entries outlive the
    /// process.
    fn now(&self) -> Duration;

    /// The expiry of an entry that lives for `lifetime` from now.
    fn expiry(&self, lifetime: Duration) -> u64 {
        self.now().as_secs().saturating_add(lifetime.as_secs())
    }

    /// The time left before `expiry` passes, or `None` once it has.
    fn remaining(&self, expiry: u64) -> Option<Duration> {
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

/// The rowid orders the entries by write time: an overwrite deletes the old
/// row and inserts a new one, and SQLite gives a new row a rowid above every
/// other row. `expires_at` is in seconds since the Unix epoch. Exactly one of
/// `body` and `file` is set. `metadata` is a [`Metadata`] as JSON.
const SCHEMA: &str = "
    CREATE TABLE IF NOT EXISTS entries (
        key TEXT PRIMARY KEY,
        expires_at INTEGER NOT NULL,
        size INTEGER NOT NULL,
        body BLOB,
        file TEXT UNIQUE,
        metadata TEXT
    );
";

/// What a caller stores beside a value.
#[derive(Debug, PartialEq, Serialize, Deserialize)]
pub struct Metadata {
    pub etag: String,
}

/// The body of a cache entry.
enum CacheBody {
    Inline(Vec<u8>),
    /// An open file, which stays readable when the entry is evicted.
    File(File),
}

struct CacheEntry {
    body: CacheBody,
    expires_at: u64,
    metadata: Option<Metadata>,
}

/// The body file of a write in progress, in `tmp/`. It is locked from its
/// creation until it is dropped, and deleted on drop unless it committed.
struct Spill {
    dir: PathBuf,
    file: NamedTempFile,
    size: u64,
}

impl Spill {
    fn create(dir: &Path) -> io::Result<Self> {
        let file = NamedTempFile::new_in(dir.join("tmp"))?;
        // trim skips the file until TMP_GRACE passes, so this lock comes
        // first.
        file.as_file().lock()?;
        Ok(Self {
            dir: dir.to_owned(),
            file,
            size: 0,
        })
    }

    fn write_all(&mut self, data: &[u8]) -> io::Result<()> {
        self.file.write_all(data)?;
        self.size += data.len() as u64;
        Ok(())
    }

    /// Syncs the body, and moves it into `data/` under a new id.
    fn commit(self) -> io::Result<SpillGuard> {
        self.file.as_file().sync_all()?;
        let id = Uuid::new_v4().to_string();
        let data = self.dir.join("data");
        let path = data.join(&id);
        // persist renames the file and hands back the same open file, so the
        // lock holds.
        let file = self.file.persist(&path).map_err(|err| err.error)?;
        let guard = SpillGuard {
            id,
            path,
            size: self.size,
            _lock: file,
        };
        // Syncing the file does not sync the rename, which changes the
        // directory.
        if let Err(err) = File::open(&data).and_then(|data| data.sync_all()) {
            guard.rollback();
            return Err(err);
        }
        Ok(guard)
    }
}

/// A body file in `data/`, locked until dropped. Drop it once its row has
/// committed: until then, the lock keeps trim from deleting the file.
struct SpillGuard {
    id: String,
    path: PathBuf,
    size: u64,
    _lock: File,
}

impl SpillGuard {
    /// Deletes the file of a row that did not commit.
    fn rollback(self) {
        try_remove_file(&self.path);
    }
}

/// The body of a write in progress.
enum Buffer {
    Inline(Vec<u8>),
    Spilled(Spill),
    /// The body passed the size limit, and is discarded.
    TooLarge,
}

/// Writes the body of one entry. Bodies up to the inline limit stay in
/// memory; a larger body goes to a temporary file. Drop the writer to
/// abandon the write.
struct Writer {
    store: Arc<Store>,
    key: String,
    expires_at: i64,
    /// The row's `metadata` column.
    metadata: Option<String>,
    buffer: Buffer,
}

impl Writer {
    fn write_all(&mut self, data: &[u8]) -> io::Result<()> {
        let len = data.len() as u64;
        let store = &self.store;
        match &mut self.buffer {
            Buffer::TooLarge => {}
            Buffer::Inline(buf) if buf.len() as u64 + len > store.max_file_size => {
                debug!("API cache entry over the size limit, not caching");
                self.buffer = Buffer::TooLarge;
            }
            Buffer::Inline(buf) if buf.len() + data.len() > store.inline_max => {
                let mut spill = Spill::create(&store.dir)?;
                spill.write_all(buf)?;
                spill.write_all(data)?;
                self.buffer = Buffer::Spilled(spill);
            }
            Buffer::Inline(buf) => buf.extend_from_slice(data),
            Buffer::Spilled(spill) if spill.size + len > store.max_file_size => {
                debug!("API cache entry over the size limit, not caching");
                self.buffer = Buffer::TooLarge;
            }
            Buffer::Spilled(spill) => spill.write_all(data)?,
        }
        Ok(())
    }

    /// Stores the entry in place of the key's old entry, and returns its
    /// size. A body over the size limit is not stored, but still removes the
    /// old entry, which the caller meant to replace.
    fn commit(self) -> Result<u64> {
        let (size, inline_body, guard) = match self.buffer {
            Buffer::TooLarge => {
                self.store.remove(&self.key)?;
                return Ok(0);
            }
            Buffer::Inline(buf) => (buf.len() as u64, Some(buf), None),
            Buffer::Spilled(spill) => {
                let guard = spill.commit()?;
                (guard.size, None, Some(guard))
            }
        };
        let file = guard.as_ref().map(|guard| guard.id.as_str());
        match self.store.insert(
            &self.key,
            self.expires_at,
            size,
            inline_body,
            file,
            self.metadata.as_deref(),
        ) {
            Ok(replaced) => {
                // Unlock the new body file only now that its row is
                // committed.
                drop(guard);
                if let Some(id) = replaced {
                    try_remove_file(&self.store.data_path(&id));
                }
                Ok(size)
            }
            Err(err) => {
                if let Some(guard) = guard {
                    guard.rollback();
                }
                Err(err)
            }
        }
    }
}

/// The entries on disk: the index and the body files.
#[derive(Debug)]
struct Store {
    dir: PathBuf,
    max_file_size: u64,
    inline_max: usize,
    conn: Mutex<Connection>,
}

impl Store {
    /// Opens the store in `dir`, and creates it with mode 0700 if it does
    /// not exist.
    fn open(dir: &Path, max_file_size: u64) -> Result<Self> {
        let mut builder = DirBuilder::new();
        builder.recursive(true).mode(0o700);
        builder.create(dir.join("tmp"))?;
        builder.create(dir.join("data"))?;
        let conn = Connection::open(dir.join("index.db"))?;
        conn.busy_timeout(Duration::from_secs(10))?;
        // Before WAL mode, which fixes the page size of the database.
        conn.pragma_update(None, "page_size", PAGE_SIZE)?;
        conn.pragma_update(None, "journal_mode", "WAL")?;
        conn.pragma_update(None, "synchronous", "NORMAL")?;
        conn.execute_batch(SCHEMA)?;
        Ok(Self {
            dir: dir.to_owned(),
            max_file_size,
            inline_max: INLINE_MAX,
            conn: Mutex::new(conn),
        })
    }

    /// Each caller holds the lock for one statement or transaction, so the
    /// connection is usable after a panic.
    fn conn(&self) -> MutexGuard<'_, Connection> {
        self.conn.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn data_path(&self, id: &str) -> PathBuf {
        self.dir.join("data").join(id)
    }

    /// The entry for `key`, or `None` when it is absent or expires at or
    /// before `now`.
    fn get(&self, key: &str, now: u64) -> Result<Option<CacheEntry>> {
        let row = self
            .conn()
            .query_row(
                "SELECT expires_at, body, file, metadata FROM entries
                 WHERE key = ?1 AND expires_at > ?2",
                (key, now.cast_signed()),
                |row| {
                    Ok((
                        row.get::<_, i64>(0)?,
                        row.get::<_, Option<Vec<u8>>>(1)?,
                        row.get::<_, Option<String>>(2)?,
                        row.get::<_, Option<String>>(3)?,
                    ))
                },
            )
            .optional()?;
        let Some((expires_at, inline_body, file, metadata)) = row else {
            return Ok(None);
        };
        let body = match (inline_body, file) {
            (Some(body), _) => CacheBody::Inline(body),
            (None, Some(id)) => match File::open(self.data_path(&id)) {
                Ok(file) => CacheBody::File(file),
                // Evicted after the query.
                Err(err) if err.kind() == io::ErrorKind::NotFound => return Ok(None),
                Err(err) => return Err(err.into()),
            },
            (None, None) => color_eyre::eyre::bail!("the entry has neither a body nor a file"),
        };
        Ok(Some(CacheEntry {
            body,
            expires_at: expires_at.cast_unsigned(),
            metadata: metadata
                .map(|metadata| serde_json::from_str(&metadata))
                .transpose()?,
        }))
    }

    /// A writer for the body of `key`, which replaces any old entry for
    /// `key` when it commits. The entry is a miss from `expires_at` on.
    fn writer(self: &Arc<Self>, key: &str, expires_at: u64) -> Writer {
        Writer {
            store: Arc::clone(self),
            key: key.to_owned(),
            expires_at: i64::try_from(expires_at).unwrap_or(i64::MAX),
            metadata: None,
            buffer: Buffer::Inline(Vec::new()),
        }
    }

    /// Inserts the row for `key` in place of its old row, in one
    /// transaction. Returns the body file of the old row.
    fn insert(
        &self,
        key: &str,
        expires_at: i64,
        size: u64,
        inline_body: Option<Vec<u8>>,
        file: Option<&str>,
        metadata: Option<&str>,
    ) -> Result<Option<String>> {
        let mut conn = self.conn();
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let replaced = tx
            .query_row(
                "DELETE FROM entries WHERE key = ?1 RETURNING file",
                [key],
                |row| row.get(0),
            )
            .optional()?;
        tx.execute(
            "INSERT INTO entries (key, expires_at, size, body, file, metadata)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
            (
                key,
                expires_at,
                size.cast_signed(),
                inline_body,
                file,
                metadata,
            ),
        )?;
        tx.commit()?;
        Ok(replaced.flatten())
    }

    /// Deletes the entry for `key`, if there is one.
    fn remove(&self, key: &str) -> Result<()> {
        let file: Option<Option<String>> = self
            .conn()
            .query_row(
                "DELETE FROM entries WHERE key = ?1 RETURNING file",
                [key],
                |row| row.get(0),
            )
            .optional()?;
        if let Some(Some(id)) = file {
            try_remove_file(&self.data_path(&id));
        }
        Ok(())
    }

    /// The entry for `key` and the time it has left, or `None` when it is
    /// absent, expired, or unreadable. An unreadable entry is evicted.
    fn lookup(&self, key: &CacheKey, clock: &dyn Clock) -> Option<(CacheEntry, Duration)> {
        match self.get(&key.key, clock.now().as_secs()) {
            Ok(entry) => {
                let entry = entry?;
                let remaining = clock.remaining(entry.expires_at)?;
                Some((entry, remaining))
            }
            Err(err) => {
                warn!("API cache read failed for {key}, bypassing cache: {err}");
                self.evict(key);
                None
            }
        }
    }

    /// Deletes the entry for `key`, so that a broken entry does not stay on
    /// disk.
    fn evict(&self, key: &CacheKey) {
        if let Err(err) = self.remove(&key.key) {
            warn!("API cache eviction failed for {key}: {err}");
        }
    }

    /// Deletes the entries that expire at or before `now`, then the oldest
    /// entries until the bodies total at most `max_size`. Then deletes the
    /// files in `tmp/` and `data/` that no entry names and no live writer
    /// holds, except the files in `tmp/` younger than [`TMP_GRACE`].
    fn trim(&self, now: u64, max_size: u64) -> Result<()> {
        // An entry is kept when it and the newer entries total at most the
        // maximum size. The loop below deletes the evicted entries' files.
        self.conn().execute(
            "DELETE FROM entries WHERE expires_at <= ?1 OR rowid IN (
                SELECT rowid FROM (
                    SELECT rowid, sum(size) OVER (ORDER BY rowid DESC) AS kept
                    FROM entries WHERE expires_at > ?1
                ) WHERE kept > ?2
            )",
            (now.cast_signed(), max_size.cast_signed()),
        )?;

        let grace_start = SystemTime::now() - TMP_GRACE;
        for dir in ["tmp", "data"] {
            for entry in fs::read_dir(self.dir.join(dir))? {
                let path = entry?.path();
                let grace_start = (dir == "tmp").then_some(grace_start);
                // A file that cannot be swept stays for a later trim, and
                // does not stop the sweep.
                if let Err(err) = self.sweep(&path, grace_start) {
                    debug!("cannot sweep {}: {err}", path.display());
                }
            }
        }
        Ok(())
    }

    /// Deletes the body file at `path` if no entry names it and no live
    /// writer holds it, and, with `grace_start`, if it was last modified
    /// before then.
    fn sweep(&self, path: &Path, grace_start: Option<SystemTime>) -> Result<()> {
        if let Some(grace_start) = grace_start {
            match fs::metadata(path).and_then(|meta| meta.modified()) {
                Ok(modified) if modified > grace_start => return Ok(()),
                Ok(_) => {}
                Err(err) if err.kind() == io::ErrorKind::NotFound => return Ok(()),
                Err(err) => return Err(err.into()),
            }
        }
        // Write access, because NFS emulates flock with POSIX locks, and an
        // exclusive POSIX lock needs it.
        let file = match File::options().write(true).open(path) {
            Ok(file) => file,
            Err(err) if err.kind() == io::ErrorKind::NotFound => return Ok(()),
            Err(err) => return Err(err.into()),
        };
        match file.try_lock() {
            Ok(()) => {}
            Err(TryLockError::WouldBlock) => return Ok(()),
            Err(TryLockError::Error(err)) => return Err(err.into()),
        }
        // Under the lock, the file's writer has committed or has abandoned
        // the write.
        let id = path.file_name().unwrap_or_default().to_string_lossy();
        let named: bool = self.conn().query_row(
            "SELECT EXISTS (SELECT 1 FROM entries WHERE file = ?1)",
            [id],
            |row| row.get(0),
        )?;
        if !named {
            try_remove_file(path);
        }
        Ok(())
    }
}

/// The API response cache. Cheap to clone.
#[derive(Clone, Debug)]
pub struct ApiCache {
    /// `None` disables the cache: every lookup misses and every store is a
    /// no-op.
    store: Option<Arc<Store>>,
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
    /// A cache in `dir`, or a disabled one when `dir` is `None` or cannot
    /// be opened, or when `max_file_size` is 0, which caches nothing.
    pub fn new(
        dir: Option<PathBuf>,
        max_file_size: u64,
        max_size: u64,
        base_url: String,
        verbose: bool,
    ) -> Self {
        let dir = dir.filter(|_| max_file_size > 0);
        let store = dir.and_then(|dir| match Store::open(&dir, max_file_size) {
            Ok(store) => Some(Arc::new(store)),
            Err(err) => {
                warn!(
                    "cannot open the API cache at {}, bypassing cache: {err}",
                    dir.display()
                );
                None
            }
        });
        Self {
            store,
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
        if self.store.is_none() {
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

    /// Commit the entry that `writer` holds. Trim the cache at the first
    /// commit of the process, then each time the process has committed
    /// [`TRIM_FRACTION`] of `max_size` since: a paginated listing commits
    /// each page.
    async fn commit(&self, key: &CacheKey, writer: Writer) {
        let store = Arc::clone(&writer.store);
        let size = match tokio::task::spawn_blocking(move || writer.commit()).await {
            Ok(Ok(size)) => size,
            Ok(Err(err)) => {
                warn!("API cache commit failed for {key}: {err}");
                return;
            }
            Err(err) => {
                warn!("API cache commit failed for {key}: {err}");
                return;
            }
        };
        let untrimmed = self.untrimmed.fetch_add(size, Ordering::Relaxed) + size;
        if untrimmed < self.max_size / TRIM_FRACTION {
            return;
        }
        self.untrimmed.store(0, Ordering::Relaxed);
        let now = self.clock.now().as_secs();
        let max_size = self.max_size;
        let trimmed = tokio::task::spawn_blocking(move || store.trim(now, max_size)).await;
        if let Ok(Err(err)) = trimmed {
            warn!("API cache trim failed: {err}");
        }
    }

    /// A writer for the entry under `key` that expires after `lifetime`.
    fn writer(&self, key: &CacheKey, lifetime: Duration) -> Option<Writer> {
        let store = self.store.as_ref()?;
        Some(store.writer(&key.key, self.clock.expiry(lifetime)))
    }

    /// The cached value under `key`, deserialized. Returns `None` if the key
    /// doesn't exist, has expired, or is unusable.
    pub async fn lookup_value<T: DeserializeOwned>(
        &self,
        key: &CacheKey,
    ) -> Option<Tagged<T, CachePolicy>> {
        let (value, _) = self.lookup_with_metadata(key).await?;
        Some(value)
    }

    /// [`Self::lookup_value`], with the metadata that the value was stored
    /// with.
    pub async fn lookup_with_metadata<T: DeserializeOwned>(
        &self,
        key: &CacheKey,
    ) -> Option<(Tagged<T, CachePolicy>, Option<Metadata>)> {
        let store = self.store.as_deref()?;
        let (entry, remaining) = store.lookup(key, &*self.clock)?;
        let bytes = match entry.body {
            CacheBody::Inline(bytes) => bytes,
            CacheBody::File(file) => {
                let mut bytes = Vec::new();
                let read = tokio::fs::File::from_std(file)
                    .read_to_end(&mut bytes)
                    .await;
                if let Err(err) = read {
                    warn!("API cache read failed for {key}, bypassing cache: {err}");
                    store.evict(key);
                    return None;
                }
                bytes
            }
        };
        match serde_json::from_slice(&bytes) {
            Ok(value) => {
                self.note_hit(key);
                let value = Tagged::new(value, CachePolicy::Cacheable(remaining));
                Some((value, entry.metadata))
            }
            Err(err) => {
                warn!("API cache entry for {key} does not parse, evicting: {err}");
                store.evict(key);
                None
            }
        }
    }

    /// Store a [`CachePolicy::Cacheable`]-tagged value under `key`; anything
    /// else is a no-op. Never fails: an unwritable entry is dropped and the
    /// caller keeps the value it already has. An oversized one replaces the
    /// old entry with nothing.
    pub async fn store_value<T: Serialize>(&self, key: &CacheKey, tagged: &Tagged<T, CachePolicy>) {
        self.store_entry(key, tagged, None).await;
    }

    /// [`Self::store_value`], with `metadata` beside the value.
    #[cfg_attr(not(test), expect(dead_code, reason = "snouty plugin uses it"))]
    pub async fn store_value_with_metadata<T: Serialize>(
        &self,
        key: &CacheKey,
        tagged: &Tagged<T, CachePolicy>,
        metadata: &Metadata,
    ) {
        self.store_entry(key, tagged, Some(metadata)).await;
    }

    async fn store_entry<T: Serialize>(
        &self,
        key: &CacheKey,
        tagged: &Tagged<T, CachePolicy>,
        metadata: Option<&Metadata>,
    ) {
        let CachePolicy::Cacheable(lifetime) = *tagged.tag() else {
            return;
        };
        let Some(mut writer) = self.writer(key, lifetime) else {
            return;
        };
        writer.metadata = metadata
            .map(|metadata| serde_json::to_string(metadata).expect("metadata serializes to JSON"));
        let bytes = match serde_json::to_vec(tagged.value()) {
            Ok(bytes) => bytes,
            Err(err) => {
                warn!("API cache entry for {key} does not serialize, not caching: {err}");
                return;
            }
        };
        match writer.write_all(&bytes) {
            Ok(()) => self.commit(key, writer).await,
            Err(err) => warn!("API cache write failed for {key}, bypassing cache: {err}"),
        }
    }

    /// Replay the stream cached under `key`, or `None` if the key doesn't
    /// exist, has expired, or is unusable at open. The entry streams from
    /// disk; a read failure after open fails the replayed stream.
    pub fn lookup_stream(&self, key: &CacheKey) -> Option<Tagged<JsonStream, CachePolicy>> {
        let (entry, remaining) = self.store.as_deref()?.lookup(key, &*self.clock)?;
        self.note_hit(key);
        let stream = match entry.body {
            CacheBody::Inline(bytes) => json_lines(futures_util::stream::once(async {
                Ok::<_, io::Error>(bytes::Bytes::from(bytes))
            })),
            CacheBody::File(file) => json_lines(tokio_util::io::ReaderStream::new(
                tokio::fs::File::from_std(file),
            )),
        };
        Some(Tagged::new(stream, CachePolicy::Cacheable(remaining)))
    }

    /// Tee a [`CachePolicy::Cacheable`]-tagged stream into the cache as the
    /// caller reads it, committing the entry only once the stream ends
    /// without an error (a stream the caller abandons partway, or that fails
    /// mid-way, is never committed). A
    /// [`CachePolicy::CacheableOnceComplete`] stream also needs its flag set
    /// by then. An [`CachePolicy::Uncacheable`] stream passes through
    /// untouched.
    /// Never fails: an unwritable entry is dropped and the caller keeps
    /// streaming. An oversized one replaces the old entry with nothing.
    pub fn store_stream(
        &self,
        key: CacheKey,
        tagged: Tagged<JsonStream, CachePolicy>,
    ) -> Tagged<JsonStream, CachePolicy> {
        let (lifetime, complete) = match tagged.tag() {
            CachePolicy::Cacheable(lifetime) => (*lifetime, None),
            CachePolicy::CacheableOnceComplete(complete) => {
                (Duration::MAX, Some(Arc::clone(complete)))
            }
            CachePolicy::Uncacheable => return tagged,
        };
        let Some(writer) = self.writer(&key, lifetime) else {
            return tagged;
        };
        let tag = tagged.tag().clone();
        let tee = Some(Tee {
            cache: self.clone(),
            key,
            writer,
            complete,
        });
        let teed = futures_util::stream::unfold(
            (tagged.untag(), tee),
            |(mut stream, mut tee)| async move {
                let Some(item) = stream.next().await else {
                    // The source has ended: finish the commit before ending
                    // the tee'd stream, so a fully-read response is durably
                    // cached by the time the caller sees the end.
                    if let Some(tee) = tee {
                        tee.finish().await;
                    }
                    return None;
                };
                match &item {
                    Ok(value) => tee = tee.and_then(|tee| tee.append(value)),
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

/// The active half of a stream tee. Dropping it (an error item, or a cache
/// error) abandons the entry uncommitted.
struct Tee {
    cache: ApiCache,
    key: CacheKey,
    writer: Writer,
    /// For a [`CachePolicy::CacheableOnceComplete`] stream, the flag that
    /// must be set for the entry to commit.
    complete: Option<Arc<AtomicBool>>,
}

impl Tee {
    /// Write one serialized value into the entry. Returns `None` when the
    /// entry is abandoned.
    fn append(mut self, value: &Value) -> Option<Self> {
        let mut line = serde_json::to_vec(value).expect("a serde_json::Value serializes");
        line.push(b'\n');
        if let Err(err) = self.writer.write_all(&line) {
            warn!(
                "API cache write failed for {}, bypassing cache: {err}",
                self.key
            );
            return None;
        }
        Some(self)
    }

    /// Commit the entry, unless its stream must complete and has not.
    async fn finish(self) {
        if self
            .complete
            .is_some_and(|complete| !complete.load(Ordering::Relaxed))
        {
            debug!(
                "API cache entry for {} is incomplete, not caching",
                self.key
            );
        } else {
            self.cache.commit(&self.key, self.writer).await;
        }
    }
}

#[cfg(test)]
// Hegel rules take their TestCase by value.
#[allow(clippy::needless_pass_by_value)]
mod tests {
    use std::collections::{BTreeSet, HashMap};
    use std::io::Read;
    use std::os::unix::fs::PermissionsExt;

    use futures_util::TryStreamExt;
    use hegel::TestCase;
    use hegel::generators as gs;
    use tempfile::TempDir;

    use super::*;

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

        let replay = cache.lookup_stream(&key()).expect("a cache hit");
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

        assert!(cache.lookup_stream(&key()).is_none());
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

    #[tokio::test]
    async fn metadata_is_replaced_with_its_value() {
        let dir = TempDir::new().unwrap();
        let cache = test_cache(&dir);
        let key = CacheKey::new("http://t", "get_release", &());
        let lookup = async || {
            let (value, metadata) = cache.lookup_with_metadata::<u32>(&key).await.unwrap();
            (value.untag(), metadata)
        };

        let metadata = Metadata {
            etag: "\"v1\"".to_owned(),
        };
        cache
            .store_value_with_metadata(&key, &Tagged::new(1, HOUR), &metadata)
            .await;
        assert_eq!(lookup().await, (1, Some(metadata)));

        cache.store_value(&key, &Tagged::new(2, HOUR)).await;
        assert_eq!(lookup().await, (2, None));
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
        assert!(cache.lookup_stream(&key()).is_some());
        clock.advance(Duration::from_secs(1));
        assert!(cache.lookup_stream(&key()).is_none());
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
        assert!(cache.lookup_stream(&key()).is_some());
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

        assert!(cache.lookup_stream(&key("run-1")).is_none());
        assert!(cache.lookup_stream(&key("run-2")).is_some());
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
            fs::create_dir_all(temp.parent().unwrap()).unwrap();
            fs::File::create(&temp)
                .unwrap()
                .set_modified(SystemTime::now() - 2 * TMP_GRACE)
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

    #[tokio::test]
    async fn an_oversized_value_replaces_the_old_entry_with_nothing() {
        let dir = TempDir::new().unwrap();
        // {"run_id":"run-1"} is 18 bytes.
        let cache = ApiCache::new(
            Some(dir.path().to_path_buf()),
            18,
            DEFAULT_MAX_SIZE,
            "http://t".to_owned(),
            false,
        );
        let key = CacheKey::new("http://t", "get_run", &("run-1"));
        let store = async |value| cache.store_value(&key, &Tagged::new(value, HOUR)).await;

        store(serde_json::json!({"run_id": "run-1"})).await;
        assert!(cache.lookup_value::<Value>(&key).await.is_some());
        store(serde_json::json!({"run_id": "run-10"})).await;
        assert!(cache.lookup_value::<Value>(&key).await.is_none());
    }

    /// A maximum size of 0 caches nothing, so the cache does not even
    /// create its directory.
    #[tokio::test]
    async fn a_cache_with_a_maximum_size_of_0_is_disabled() {
        let tmp = TempDir::new().unwrap();
        let dir = tmp.path().join("cache");
        let cache = ApiCache::new(Some(dir.clone()), 0, 0, "http://t".to_owned(), false);
        let key = CacheKey::new("http://t", "get_run", &("run-1"));
        cache
            .store_value(&key, &Tagged::new(serde_json::json!({}), HOUR))
            .await;
        assert!(cache.lookup_value::<Value>(&key).await.is_none());
        assert!(matches!(
            cache.headers_policy(&http::HeaderMap::new()),
            CachePolicy::Uncacheable
        ));
        assert!(!dir.exists());
    }

    #[test]
    fn a_cache_that_cannot_open_is_disabled() {
        let dir = TempDir::new().unwrap();
        let file = dir.path().join("file");
        fs::write(&file, b"").unwrap();
        let cache = ApiCache::new(
            Some(file),
            DEFAULT_MAX_FILE_SIZE,
            DEFAULT_MAX_SIZE,
            "http://t".to_owned(),
            false,
        );
        assert!(cache.store.is_none());
    }

    // The store.

    const KEYS: [&str; 3] = ["a", "b", "c"];

    /// A cache with a small inline limit, so that short values test both
    /// kinds of body.
    fn open_cache(dir: &Path, max_size: u64) -> Arc<Store> {
        Arc::new(Store {
            inline_max: 8,
            ..Store::open(dir, max_size).unwrap()
        })
    }

    fn now() -> u64 {
        SystemClock.now().as_secs()
    }

    fn future() -> u64 {
        now() + 3600
    }

    /// Trims to the store's maximum file size, which the tests also use as
    /// the cache's maximum size.
    fn trim(cache: &Store) {
        cache.trim(now(), cache.max_file_size).unwrap();
    }

    fn put(cache: &Arc<Store>, key: &str, value: &[u8]) {
        let mut writer = cache.writer(key, future());
        writer.write_all(value).unwrap();
        writer.commit().unwrap();
    }

    fn read(cache: &Arc<Store>, key: &str) -> Option<Vec<u8>> {
        match cache.get(key, now()).unwrap()?.body {
            CacheBody::Inline(bytes) => Some(bytes),
            CacheBody::File(mut file) => {
                let mut bytes = Vec::new();
                file.read_to_end(&mut bytes).unwrap();
                Some(bytes)
            }
        }
    }

    fn files(cache: &Arc<Store>, dir: &str) -> BTreeSet<String> {
        fs::read_dir(cache.dir.join(dir))
            .unwrap()
            .map(|entry| entry.unwrap().file_name().into_string().unwrap())
            .collect()
    }

    fn referenced_files(cache: &Arc<Store>) -> BTreeSet<String> {
        cache
            .conn()
            .prepare("SELECT file FROM entries WHERE file IS NOT NULL")
            .unwrap()
            .query_map([], |row| row.get(0))
            .unwrap()
            .collect::<rusqlite::Result<_>>()
            .unwrap()
    }

    fn total_size(cache: &Arc<Store>) -> u64 {
        let size: i64 = cache
            .conn()
            .query_row("SELECT coalesce(sum(size), 0) FROM entries", [], |row| {
                row.get(0)
            })
            .unwrap();
        size.cast_unsigned()
    }

    /// Every body file belongs to an entry, and every entry's file exists.
    fn assert_no_orphans(cache: &Arc<Store>) {
        assert_eq!(files(cache, "tmp"), BTreeSet::new());
        assert_eq!(files(cache, "data"), referenced_files(cache));
    }

    /// Each entry's size is the length of its body, which is inline up to
    /// the inline limit and a file above it, and at most the maximum size.
    fn assert_entry_sizes(cache: &Arc<Store>) {
        let rows: Vec<(i64, Option<Vec<u8>>, Option<String>)> = cache
            .conn()
            .prepare("SELECT size, body, file FROM entries")
            .unwrap()
            .query_map([], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)))
            .unwrap()
            .collect::<rusqlite::Result<_>>()
            .unwrap();
        for (size, body, file) in rows {
            let size = size.cast_unsigned();
            match (body, file) {
                (Some(body), None) => {
                    assert_eq!(size, body.len() as u64);
                    assert!(body.len() <= cache.inline_max);
                }
                (None, Some(id)) => {
                    assert_eq!(size, fs::metadata(cache.data_path(&id)).unwrap().len());
                    assert!(size > cache.inline_max as u64);
                }
                row => panic!("an entry has a body or a file, not {row:?}"),
            }
            assert!(size <= cache.max_file_size);
        }
    }

    #[test]
    fn open_creates_a_private_directory() {
        let tmp = TempDir::new().unwrap();
        let dir = tmp.path().join("cache");
        Store::open(&dir, 100).unwrap();
        let mode = fs::metadata(&dir).unwrap().permissions().mode();
        assert_eq!(mode & 0o777, 0o700);
    }

    #[test]
    fn open_sets_the_page_size_of_a_new_database() {
        let tmp = TempDir::new().unwrap();
        let cache = Store::open(tmp.path(), 100).unwrap();
        let size: u32 = cache
            .conn()
            .query_row("PRAGMA page_size", [], |row| row.get(0))
            .unwrap();
        assert_eq!(size, PAGE_SIZE);
    }

    #[test]
    fn small_bodies_are_inline_and_large_bodies_are_files() {
        let tmp = TempDir::new().unwrap();
        let cache = open_cache(tmp.path(), 100);
        put(&cache, "small", b"12345678");
        // Two writes that cross the inline limit together.
        let mut writer = cache.writer("large", future());
        writer.write_all(b"12345").unwrap();
        writer.write_all(b"6789").unwrap();
        writer.commit().unwrap();

        assert!(
            matches!(cache.get("small", now()).unwrap(), Some(CacheEntry { body: CacheBody::Inline(b), .. }) if b == b"12345678")
        );
        assert!(matches!(
            cache.get("large", now()).unwrap(),
            Some(CacheEntry {
                body: CacheBody::File(_),
                ..
            })
        ));
        assert_eq!(read(&cache, "large").unwrap(), b"123456789");
        assert_eq!(read(&cache, "missing"), None);
        assert_eq!(files(&cache, "data").len(), 1);
        assert_no_orphans(&cache);
    }

    #[test]
    fn overwrite_deletes_the_replaced_file() {
        let tmp = TempDir::new().unwrap();
        let cache = open_cache(tmp.path(), 100);
        put(&cache, "k", b"first large body");
        put(&cache, "k", b"second large body");
        assert_eq!(read(&cache, "k").unwrap(), b"second large body");
        assert_eq!(files(&cache, "data").len(), 1);
        assert_no_orphans(&cache);
    }

    #[test]
    fn remove_deletes_the_entry_and_its_file() {
        let tmp = TempDir::new().unwrap();
        let cache = open_cache(tmp.path(), 100);
        put(&cache, "k", b"a large body");
        cache.remove("k").unwrap();
        assert_eq!(read(&cache, "k"), None);
        assert_eq!(files(&cache, "data"), BTreeSet::new());
    }

    #[test]
    fn an_expired_entry_is_a_miss_and_trim_deletes_it() {
        let tmp = TempDir::new().unwrap();
        let cache = open_cache(tmp.path(), 100);
        let mut writer = cache.writer("k", now());
        writer.write_all(b"a large body").unwrap();
        writer.commit().unwrap();
        put(&cache, "fresh", b"x");
        assert_eq!(read(&cache, "k"), None);

        trim(&cache);
        assert_eq!(total_size(&cache), 1);
        assert_no_orphans(&cache);
    }

    #[test]
    fn trim_keeps_the_newest_entries_that_fit() {
        let tmp = TempDir::new().unwrap();
        let cache = open_cache(tmp.path(), 12);
        put(&cache, "a", b"aaaaaa");
        put(&cache, "b", b"bbbbbb");
        put(&cache, "c", b"cccccc");
        // An overwrite makes "a" the newest entry.
        put(&cache, "a", b"AAAAAA");
        trim(&cache);
        assert_eq!(read(&cache, "a").unwrap(), b"AAAAAA");
        assert_eq!(read(&cache, "b"), None);
        assert_eq!(read(&cache, "c").unwrap(), b"cccccc");
    }

    #[test]
    fn a_dropped_writer_deletes_its_temp_file() {
        let tmp = TempDir::new().unwrap();
        let cache = open_cache(tmp.path(), 100);
        let mut writer = cache.writer("k", future());
        writer.write_all(b"a large body").unwrap();
        assert_eq!(files(&cache, "tmp").len(), 1);
        drop(writer);
        assert_eq!(files(&cache, "tmp"), BTreeSet::new());
        assert_eq!(read(&cache, "k"), None);
    }

    /// The body passes the maximum size inline, or after it spilled. It
    /// removes the old entry, and trim keeps the other entries.
    #[test]
    fn a_body_larger_than_the_maximum_size_is_not_stored() {
        let tmp = TempDir::new().unwrap();
        let cache = open_cache(tmp.path(), 12);
        put(&cache, "a", b"aaaa");
        put(&cache, "c", b"cccc");
        let too_large = [
            ("a", [&b"aaaaaaaa"[..], b"aaaaa"]),
            ("b", [b"bbbbbbbbbb", b"bbb"]),
        ];
        for (key, chunks) in too_large {
            let mut writer = cache.writer(key, future());
            for chunk in chunks {
                writer.write_all(chunk).unwrap();
            }
            assert_eq!(files(&cache, "tmp"), BTreeSet::new());
            writer.commit().unwrap();
        }
        trim(&cache);
        assert_eq!(read(&cache, "a"), None);
        assert_eq!(read(&cache, "b"), None);
        assert_eq!(read(&cache, "c").unwrap(), b"cccc");
        assert_no_orphans(&cache);
    }

    #[test]
    fn an_open_body_stays_readable_after_eviction() {
        let tmp = TempDir::new().unwrap();
        let cache = open_cache(tmp.path(), 100);
        put(&cache, "k", b"a large body");
        let Some(CacheEntry {
            body: CacheBody::File(mut file),
            ..
        }) = cache.get("k", now()).unwrap()
        else {
            panic!("expected a file body");
        };
        cache.remove("k").unwrap();
        let mut bytes = Vec::new();
        file.read_to_end(&mut bytes).unwrap();
        assert_eq!(bytes, b"a large body");
    }

    /// persist renames the file without reopening it, so the lock holds
    /// until the guard drops.
    #[test]
    fn a_committed_spill_stays_locked_until_its_guard_drops() {
        let tmp = TempDir::new().unwrap();
        let cache = open_cache(tmp.path(), 100);
        let mut writer = cache.writer("k", future());
        writer.write_all(b"a large body").unwrap();
        let Buffer::Spilled(spill) = writer.buffer else {
            panic!("expected a spilled body");
        };
        let guard = spill.commit().unwrap();
        let other = File::open(&guard.path).unwrap();
        assert!(matches!(other.try_lock(), Err(TryLockError::WouldBlock)));
        drop(guard);
        other.try_lock().unwrap();
    }

    #[test]
    fn a_rollback_deletes_the_committed_spill() {
        let tmp = TempDir::new().unwrap();
        let cache = open_cache(tmp.path(), 100);
        let mut writer = cache.writer("k", future());
        writer.write_all(b"a large body").unwrap();
        let Buffer::Spilled(spill) = writer.buffer else {
            panic!("expected a spilled body");
        };
        spill.commit().unwrap().rollback();
        assert_no_orphans(&cache);
    }

    #[test]
    fn commit_fails_when_its_temp_file_is_gone() {
        let tmp = TempDir::new().unwrap();
        let cache = open_cache(tmp.path(), 100);
        let mut writer = cache.writer("k", future());
        writer.write_all(b"a large body").unwrap();
        let mut names = files(&cache, "tmp");
        let name = names.pop_first().unwrap();
        assert_eq!(names, BTreeSet::new());
        fs::remove_file(cache.dir.join("tmp").join(name)).unwrap();
        assert!(writer.commit().is_err());
        assert_eq!(read(&cache, "k"), None);
        assert_no_orphans(&cache);
    }

    /// A writer that dies after its rename into data/ and before its row
    /// commits leaves an unlocked, unreferenced file. A live writer holds
    /// the lock on its file. A young file in tmp/ may not be locked yet.
    #[test]
    fn trim_deletes_unlocked_orphans_and_keeps_locked_and_young_ones() {
        let tmp = TempDir::new().unwrap();
        let cache = open_cache(tmp.path(), 100);
        put(&cache, "k", b"a large body");
        let old = SystemTime::now() - TMP_GRACE - Duration::from_secs(1);
        for dir in ["tmp", "data"] {
            for name in ["dead", "live"] {
                let file = File::create(cache.dir.join(dir).join(name)).unwrap();
                file.set_modified(old).unwrap();
            }
        }
        fs::write(cache.dir.join("tmp").join("young"), b"x").unwrap();
        let live: Vec<File> = ["tmp", "data"]
            .into_iter()
            .map(|dir| {
                let file = File::open(cache.dir.join(dir).join("live")).unwrap();
                file.lock().unwrap();
                file
            })
            .collect();

        trim(&cache);
        assert_eq!(
            files(&cache, "tmp"),
            BTreeSet::from(["live".to_owned(), "young".to_owned()])
        );
        let mut data = referenced_files(&cache);
        data.insert("live".to_owned());
        assert_eq!(files(&cache, "data"), data);
        assert_eq!(read(&cache, "k").unwrap(), b"a large body");

        drop(live);
        trim(&cache);
        assert_eq!(files(&cache, "tmp"), BTreeSet::from(["young".to_owned()]));
        assert_eq!(files(&cache, "data"), referenced_files(&cache));
    }

    /// A file that trim cannot lock, here one it cannot open for writing,
    /// stays, and trim still sweeps the files after it.
    #[test]
    fn trim_skips_a_file_it_cannot_lock() {
        let tmp = TempDir::new().unwrap();
        let cache = open_cache(tmp.path(), 100);
        let data = cache.dir.join("data");
        let stuck = data.join("stuck");
        fs::write(&stuck, b"x").unwrap();
        fs::set_permissions(&stuck, fs::Permissions::from_mode(0o400)).unwrap();
        fs::write(data.join("dead"), b"x").unwrap();
        trim(&cache);
        assert_eq!(files(&cache, "data"), BTreeSet::from(["stuck".to_owned()]));
    }

    /// One connection, checked against a model: the entries in write
    /// order, with their last written values.
    struct Sequential {
        _tmp: TempDir,
        cache: Arc<Store>,
        model: Vec<(&'static str, Vec<u8>)>,
    }

    const SEQUENTIAL_MAX_SIZE: u64 = 16;

    #[hegel::state_machine]
    impl Sequential {
        #[rule]
        fn put(&mut self, tc: TestCase) {
            let key = tc.draw(gs::sampled_from(&KEYS[..]));
            // Up to 20 bytes: some values are too large to store, and only
            // remove the old entry.
            let value = tc.draw(gs::vecs(gs::integers::<u8>()).max_size(20));
            put(&self.cache, key, &value);
            self.model.retain(|(k, _)| *k != key);
            if value.len() as u64 <= SEQUENTIAL_MAX_SIZE {
                self.model.push((key, value));
            }
        }

        #[rule]
        fn remove(&mut self, tc: TestCase) {
            let key = tc.draw(gs::sampled_from(&KEYS[..]));
            self.cache.remove(key).unwrap();
            self.model.retain(|(k, _)| *k != key);
        }

        #[rule]
        fn trim(&mut self, _: TestCase) {
            trim(&self.cache);
            while self.model.iter().map(|(_, v)| v.len() as u64).sum::<u64>() > SEQUENTIAL_MAX_SIZE
            {
                self.model.remove(0);
            }
            assert!(total_size(&self.cache) <= SEQUENTIAL_MAX_SIZE);
        }

        #[invariant(always_run)]
        fn matches_the_model(&mut self, _: TestCase) {
            for key in KEYS {
                let expected = self.model.iter().find(|(k, _)| *k == key);
                assert_eq!(read(&self.cache, key).as_ref(), expected.map(|(_, v)| v));
            }
            let model_size: u64 = self.model.iter().map(|(_, v)| v.len() as u64).sum();
            assert_eq!(total_size(&self.cache), model_size);
            assert_entry_sizes(&self.cache);
            assert_no_orphans(&self.cache);
        }
    }

    #[hegel::test]
    fn sequential_operations_match_the_model(tc: TestCase) {
        let tmp = TempDir::new().unwrap();
        let cache = open_cache(tmp.path(), SEQUENTIAL_MAX_SIZE);
        let machine = Sequential {
            _tmp: tmp,
            cache,
            model: Vec::new(),
        };
        hegel::stateful::machine(machine).run(tc);
    }

    /// Several connections on one directory, used from several threads.
    struct Concurrent {
        _tmp: TempDir,
        caches: Vec<Arc<Store>>,
        /// Every value that a writer wrote for each key.
        written: Mutex<HashMap<&'static str, Vec<Vec<u8>>>>,
        next_value: AtomicU64,
    }

    const CONCURRENT_MAX_SIZE: u64 = 64;

    impl Concurrent {
        fn draw_cache(&self, tc: &TestCase) -> &Arc<Store> {
            &self.caches[tc.draw(gs::integers::<usize>().max_value(self.caches.len() - 1))]
        }
    }

    #[hegel::concurrent_state_machine]
    impl Concurrent {
        #[rule]
        fn put(&self, tc: TestCase) {
            let cache = self.draw_cache(&tc);
            let key = tc.draw(gs::sampled_from(&KEYS[..]));
            let padding = tc.draw(gs::integers::<usize>().max_value(24));
            // Unique, so that a read can tell each value from the others.
            let n = self.next_value.fetch_add(1, Ordering::SeqCst);
            let mut value = format!("{key}{n}:").into_bytes();
            value.resize(value.len() + padding, b'.');
            let split = tc.draw(gs::integers::<usize>().max_value(value.len()));
            self.written
                .lock()
                .unwrap()
                .entry(key)
                .or_default()
                .push(value.clone());
            let mut writer = cache.writer(key, future());
            writer.write_all(&value[..split]).unwrap();
            writer.write_all(&value[split..]).unwrap();
            writer.commit().unwrap();
        }

        #[rule]
        fn get(&self, tc: TestCase) {
            let cache = self.draw_cache(&tc);
            let key = tc.draw(gs::sampled_from(&KEYS[..]));
            if let Some(value) = read(cache, key) {
                let written = self.written.lock().unwrap();
                assert!(
                    written[key].contains(&value),
                    "{key} read {:?}, which no writer wrote",
                    String::from_utf8_lossy(&value)
                );
            }
        }

        #[rule]
        fn remove(&self, tc: TestCase) {
            let cache = self.draw_cache(&tc);
            let key = tc.draw(gs::sampled_from(&KEYS[..]));
            cache.remove(key).unwrap();
        }

        #[rule]
        fn trim(&self, tc: TestCase) {
            trim(self.draw_cache(&tc));
        }

        /// Invariants run while no rule runs.
        #[invariant]
        fn trim_leaves_entries_that_fit_and_no_orphans(&self, _: TestCase) {
            let cache = &self.caches[0];
            trim(cache);
            assert!(total_size(cache) <= CONCURRENT_MAX_SIZE);
            assert_entry_sizes(cache);
            assert_no_orphans(cache);
        }
    }

    #[hegel::test]
    fn concurrent_operations_keep_the_cache_consistent(tc: TestCase) {
        let tmp = TempDir::new().unwrap();
        let caches = (0..3)
            .map(|_| open_cache(tmp.path(), CONCURRENT_MAX_SIZE))
            .collect();
        let machine = Concurrent {
            _tmp: tmp,
            caches,
            written: Mutex::default(),
            next_value: AtomicU64::new(0),
        };
        hegel::stateful::machine(machine)
            .max_concurrency(4)
            .run_concurrent(tc);
    }
}
