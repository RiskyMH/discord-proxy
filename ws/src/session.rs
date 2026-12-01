use crate::config::{EventConfig, FilterKind, SocketConfig, WatchedData, WatchedJson, WsConfig};
use crate::priority_queue::Priority;
use rustc_hash::FxHashMap;
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use serde_json::Value;
use std::io::{BufRead, BufReader, BufWriter, Read, Write};
#[cfg(unix)]
use std::os::unix::fs::{DirBuilderExt, OpenOptionsExt};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use tracing::info;

/// Unique temp-file suffix so concurrent saves of the SAME artifact never
/// write (and rename) the same path — e.g. the hourly saver overlapping with
/// a shutdown `save_state`, or a superseded swap overlapping with a new one.
static TMP_COUNTER: AtomicU64 = AtomicU64::new(0);

#[derive(Clone, Default, Serialize, Deserialize)]
pub struct SessionData {
    pub session_id: String,
    pub sequence: u64,
    pub resume_url: Option<String>,
    /// Shard total this session was established with, so a restart during a
    /// gradual reshard resumes each shard at its original total.
    pub total: u32,
    /// Hash of the identify-time config (intents + presence) this session was
    /// established with. Config and sessions are separate atomic files, so a
    /// crash between them can pair new config with old sessions. A mismatched
    /// fingerprint is discarded on boot, forcing one fresh identify.
    pub identify_fingerprint: u64,
}

fn cache_dir() -> Option<PathBuf> {
    std::env::var("RESTORE_CACHE_DIR")
        .ok()
        .filter(|s| !s.is_empty()) // "" must not mean "write into CWD"
        .map(PathBuf::from)
}

/// Whether on-disk persistence is configured at all. Exposed so callers can
/// emit a single informational note at startup instead of a failure later.
pub fn persistence_enabled() -> bool {
    cache_dir().is_some()
}

/// Outcome of a cache persistence attempt.
///
/// `Disabled` and `Failed` stay distinct: an off cache is not a write error,
/// and callers warn only on `Failed`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SaveOutcome {
    /// No cache dir configured: persistence is intentionally off. Not an error.
    Disabled,
    /// The artefact was persisted (or a delete of an absent file was a no-op success).
    Saved,
    /// A cache dir was configured but I/O failed; carries the real error so
    /// callers can include it in their warning.
    Failed(String),
}

impl SaveOutcome {
    /// `true` only for a genuine failure while persistence was configured.
    pub fn is_failure(&self) -> bool {
        matches!(self, Self::Failed(_))
    }

    pub fn is_disabled(&self) -> bool {
        matches!(self, Self::Disabled)
    }

    #[cfg(test)]
    fn is_saved(&self) -> bool {
        matches!(self, Self::Saved)
    }
}

/// Shared disk I/O for cache artefacts. Loads are non-destructive; one-boot snapshots are removed by consume_snapshot only after a bot is live.
fn load_json<T: DeserializeOwned>(bot_id: u64, path: &Path, what: &str) -> Option<T> {
    // Only NotFound is a fresh boot; other read errors mean a cache artefact
    // exists but is unreadable and must not be reported as "no config".
    let json = match std::fs::read_to_string(path) {
        Ok(json) => json,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return None,
        Err(e) => {
            tracing::warn!(bot_id = bot_id, error = %e, "Failed to read cached {what}");
            return None;
        }
    };
    match serde_json::from_str(&json) {
        Ok(value) => Some(value),
        Err(e) => {
            tracing::warn!(bot_id = bot_id, error = %e, "Failed to parse cached {what}");
            None
        }
    }
}

/// Per-record length cap for cached events files. A corrupt length prefix must
/// never turn into a petabyte `vec![0u8; len]` allocation before `read_exact`
/// discovers that the file is truncated. 64 MB is far above any legitimate
/// gateway payload.
const EVENT_RECORD_FALLBACK_MAX_LEN: usize = 64 * 1024 * 1024;

/// Delete the one-boot session/event snapshots. Called only once a replacement
/// bot is live, so an aborted/crashed restore leaves the files for next boot.
pub fn consume_snapshot(bot_id: u64) {
    clear_sessions(bot_id);
    if let Some(dir) = cache_dir()
        && let Err(e) = std::fs::remove_file(events_path(&dir, bot_id))
        && e.kind() != std::io::ErrorKind::NotFound
    {
        tracing::warn!(bot_id, error = %e, "Failed to remove cached events after restore");
    }
}

/// Run blocking serialize+disk I/O off the async runtime. With 1M watched
/// channels a save is ~40 MB of JSON — doing that inline would stall a worker.
async fn spawn_save<F>(f: F) -> SaveOutcome
where
    F: FnOnce() -> SaveOutcome + Send + 'static,
{
    tokio::task::spawn_blocking(f)
        .await
        .unwrap_or_else(|e| SaveOutcome::Failed(format!("cache save task failed: {e}")))
}

/// Create the cache directory with owner-only permissions on Unix. Cache
/// artefacts hold plaintext bot tokens, so the process umask must never widen
/// access to them.
fn create_cache_dir(dir: &Path) -> std::io::Result<()> {
    #[cfg(unix)]
    {
        let mut builder = std::fs::DirBuilder::new();
        builder.recursive(true).mode(0o700);
        builder.create(dir)
    }
    #[cfg(not(unix))]
    {
        std::fs::create_dir_all(dir)
    }
}

/// Create a cache file with mode 0600 on Unix (write + create + truncate).
/// `File::create` would use 0666 & ~umask and can leave tokens world-readable.
fn create_cache_file(path: &Path) -> std::io::Result<std::fs::File> {
    let mut opts = std::fs::OpenOptions::new();
    opts.write(true).create(true).truncate(true);
    #[cfg(unix)]
    opts.mode(0o600);
    opts.open(path)
}

/// Atomically write a cache artefact: stream it into a unique temp file,
/// fsync the temp file, rename it over the canonical path, then best-effort
/// fsync the parent directory. A crash mid-write leaves the previous snapshot
/// intact rather than a truncated file; the unique suffix keeps concurrent
/// writers of the same artefact from clobbering each other. On failure the
/// temp file is removed and nothing canonical is touched.
fn atomic_save<F>(bot_id: u64, path: &Path, what: &str, write: F) -> SaveOutcome
where
    F: FnOnce(&mut BufWriter<std::fs::File>) -> std::io::Result<()>,
{
    if let Some(dir) = cache_dir()
        && let Err(e) = create_cache_dir(&dir)
    {
        tracing::warn!(bot_id = bot_id, error = %e, "Failed to create cache directory");
        return SaveOutcome::Failed(e.to_string());
    }

    // A crash between write and rename leaves an inert temp file behind. It is
    // never read by restore, so it is harmless to leave on disk.
    let seq = TMP_COUNTER.fetch_add(1, Ordering::Relaxed);
    let tmp = path.with_extension(format!("json.tmp.{}.{}", std::process::id(), seq));

    let renamed = (|| -> std::io::Result<()> {
        let file = create_cache_file(&tmp)?;
        // Only event replays are large enough to benefit from a 1 MiB buffer.
        let cap = if what == "events" {
            1024 * 1024
        } else {
            8 * 1024
        };
        let mut writer = BufWriter::with_capacity(cap, file);
        write(&mut writer)?;
        writer.flush()?;
        let file = writer.into_inner()?;
        // Fsync before rename: a power loss could otherwise journal the rename
        // without the data, leaving the canonical file truncated.
        file.sync_all()?;
        // Drop the handle before rename; Windows cannot rename an open file.
        drop(file);
        std::fs::rename(&tmp, path)
    })();
    match renamed {
        Ok(()) => {
            // Directory fsync makes the rename durable; EINVAL means the
            // filesystem lacks support and must not fail a good save.
            if let Some(parent) = path.parent()
                && let Err(e) = std::fs::File::open(parent).and_then(|d| d.sync_all())
            {
                // Other failures can journal the rename away on power loss,
                // so the caller must see them and retry via the dirty flag.
                // 22 is EINVAL on both Linux and Darwin.
                if e.raw_os_error() == Some(22) {
                    tracing::warn!(
                        bot_id = bot_id,
                        error = %e,
                        "Filesystem does not support directory fsync after saving {what}"
                    );
                } else {
                    tracing::warn!(
                        bot_id = bot_id,
                        error = %e,
                        "Failed to fsync cache directory after saving {what}"
                    );
                    return SaveOutcome::Failed(e.to_string());
                }
            }
            SaveOutcome::Saved
        }
        Err(e) => {
            let _ = std::fs::remove_file(&tmp);
            tracing::warn!(bot_id = bot_id, error = %e, "Failed to save {what} to cache");
            SaveOutcome::Failed(e.to_string())
        }
    }
}

fn save_json<T: Serialize>(bot_id: u64, path: &Path, value: &T, what: &str) -> SaveOutcome {
    atomic_save(bot_id, path, what, |writer| {
        // Streaming bounds peak memory and overlaps serialization with disk I/O.
        serde_json::to_writer(writer, value).map_err(|e| {
            tracing::warn!(bot_id = bot_id, error = %e, "Failed to serialize {what}");
            std::io::Error::other(e)
        })
    })
}

/// Read the cached sessions. One-boot snapshots are consumed by
/// `consume_snapshot` once `BotInstance::spawn` succeeds, not on read — so a
/// signal/crash mid-restore leaves the files intact for the next boot.
pub async fn load_sessions(bot_id: u64) -> FxHashMap<u32, SessionData> {
    tokio::task::spawn_blocking(move || load_sessions_sync(bot_id))
        .await
        .expect("a blocking session load must not panic")
}

fn load_sessions_sync(bot_id: u64) -> FxHashMap<u32, SessionData> {
    let Some(dir) = cache_dir() else {
        return FxHashMap::default();
    };
    let path = sessions_path(&dir, bot_id);
    let sessions: FxHashMap<u32, SessionData> =
        load_json(bot_id, &path, "sessions").unwrap_or_default();
    if !sessions.is_empty() {
        info!(
            bot_id = bot_id,
            count = sessions.len(),
            "Restored sessions from cache"
        );
    }
    sessions
}

/// `Disabled` when persistence is not configured; `Failed` only on a real write
/// failure so callers can react (e.g. flag dirty state) without warning when the
/// feature is simply off.
pub async fn save_sessions(bot_id: u64, sessions: FxHashMap<u32, SessionData>) -> SaveOutcome {
    spawn_save(move || {
        let Some(dir) = cache_dir() else {
            return SaveOutcome::Disabled;
        };
        let path = sessions_path(&dir, bot_id);
        save_json(bot_id, &path, &sessions, "sessions")
    })
    .await
}

/// Tag byte for a priority in the flat record format.
#[inline]
fn priority_tag(priority: Priority) -> u8 {
    match priority {
        Priority::High => b'H',
        Priority::Medium => b'M',
        Priority::Low => b'L',
    }
}

#[inline]
fn tag_priority(tag: u8) -> Option<Priority> {
    match tag {
        b'H' => Some(Priority::High),
        b'M' | b'N' => Some(Priority::Medium),
        b'L' => Some(Priority::Low),
        _ => None,
    }
}

/// Read the cached events — same one-boot lifetime as sessions. Each payload
/// keeps its saved priority. On disk these are
/// self-delimiting flat records: `TAG` + ASCII decimal byte length + `:` + raw
/// UTF-8 payload bytes, repeated with no separator.
pub async fn load_events(bot_id: u64) -> Vec<(String, Priority)> {
    match tokio::task::spawn_blocking(move || load_events_sync(bot_id)).await {
        Ok(events) => events,
        Err(e) => {
            // A panicked blocking task is a real failure, not an empty cache.
            tracing::warn!(bot_id = bot_id, error = %e, "Failed to restore cached events");
            Vec::new()
        }
    }
}

fn load_events_sync(bot_id: u64) -> Vec<(String, Priority)> {
    let Some(dir) = cache_dir() else {
        return Vec::new();
    };
    let path = events_path(&dir, bot_id);

    // Only NotFound is a fresh boot; other open errors must be logged or a
    // bot silently loses its queued backlog on restore.
    let file = match std::fs::File::open(&path) {
        Ok(file) => file,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Vec::new(),
        Err(e) => {
            tracing::warn!(bot_id = bot_id, error = %e, "Failed to read cached events");
            return Vec::new();
        }
    };
    let mut reader = BufReader::new(file);
    // 20 decimal digits cover every usize; leave room for the ':' delimiter.
    const MAX_LENGTH_DIGITS: u64 = 24;

    // Flat format: `TAG` + ASCII decimal byte length + `:` + raw UTF-8 payload
    // bytes, repeated with no separator. Parsing is streaming: no whole-file
    // allocation, and payloads may contain any byte (including newlines and
    // colons) because the length prefix delimits them.
    let mut events = Vec::new();
    let mut digits = Vec::with_capacity(16);
    loop {
        // A clean EOF at a record boundary ends parsing.
        let mut tag = [0u8; 1];
        match reader.read(&mut tag) {
            Ok(0) => break,
            Ok(_) => {}
            Err(e) => {
                tracing::warn!(bot_id = bot_id, error = %e, "Failed to read events record tag");
                break;
            }
        }
        let Some(priority) = tag_priority(tag[0]) else {
            tracing::warn!(bot_id = bot_id, tag = tag[0], "Invalid events record tag");
            break;
        };

        // Read the ASCII decimal length up to ':'. One buffered call per
        // record instead of a byte-at-a-time fold; the scratch Vec is reused.
        // `take` bounds the scan: a corrupt file with no colon cannot grow
        // `digits` unbounded before any length validation runs.
        digits.clear();
        match reader
            .by_ref()
            .take(MAX_LENGTH_DIGITS)
            .read_until(b':', &mut digits)
        {
            Ok(0) => {
                tracing::warn!(bot_id = bot_id, "Truncated events record length");
                return events;
            }
            Err(e) => {
                tracing::warn!(bot_id = bot_id, error = %e, "Failed to read events record length");
                return events;
            }
            Ok(_) => {}
        }
        if digits.last() != Some(&b':') {
            tracing::warn!(bot_id = bot_id, "Truncated events record length");
            return events;
        }
        let digits = &digits[..digits.len() - 1];
        if digits.is_empty() {
            tracing::warn!(bot_id = bot_id, "Empty events record length");
            return events;
        }
        if !digits.iter().all(u8::is_ascii_digit) {
            tracing::warn!(bot_id = bot_id, "Invalid digit in events record length");
            return events;
        }
        let len = match std::str::from_utf8(digits)
            .ok()
            .and_then(|s| s.parse::<usize>().ok())
        {
            Some(len) if len <= EVENT_RECORD_FALLBACK_MAX_LEN => len,
            _ => {
                tracing::warn!(bot_id = bot_id, "Invalid events record length");
                return events;
            }
        };

        // Read exactly `len` raw bytes; a short read means the final record was
        // truncated (e.g. a torn write on unusual storage).
        let mut payload = vec![0u8; len];
        if let Err(e) = reader.read_exact(&mut payload) {
            tracing::warn!(bot_id = bot_id, error = %e, "Truncated events record payload");
            return events;
        }
        match String::from_utf8(payload) {
            Ok(payload) => events.push((payload, priority)),
            Err(e) => {
                tracing::warn!(bot_id = bot_id, error = %e, "Invalid UTF-8 in events record payload");
                return events;
            }
        }
    }

    if !events.is_empty() {
        info!(
            bot_id = bot_id,
            count = events.len(),
            "Restored events from cache"
        );
    }
    events
}

/// `Disabled` when persistence is not configured; `Failed` only on a real write
/// failure so the shutdown saver can report it instead of silently losing the
/// queued event backlog.
///
/// Uses the same temp-file + fsync + rename path; rename replaces symlinks
/// instead of following them.
pub async fn save_events(bot_id: u64, events: Arc<Vec<(String, Priority)>>) -> SaveOutcome {
    spawn_save(move || {
        let Some(dir) = cache_dir() else {
            return SaveOutcome::Disabled;
        };
        let path = events_path(&dir, bot_id);
        atomic_save(bot_id, &path, "events", |writer| {
            // A 1 MiB buffer pays off on large event replays.
            for (payload, priority) in events.iter() {
                writer.write_all(&[priority_tag(*priority)])?;
                write!(writer, "{}:", payload.len())?;
                writer.write_all(payload.as_bytes())?;
            }
            Ok(())
        })
    })
    .await
}

pub fn list_bot_ids() -> Vec<u64> {
    let Some(dir) = cache_dir() else {
        return Vec::new();
    };

    let mut ids = Vec::new();
    if let Ok(entries) = std::fs::read_dir(&dir) {
        for entry in entries.flatten() {
            // A non-UTF-8 name cannot parse as a numeric id anyway — skip it.
            let Ok(file_name) = entry.file_name().into_string() else {
                continue;
            };
            if let Some(id_str) = file_name.strip_circumfix("config_", ".json")
                && let Ok(id) = id_str.parse::<u64>()
            {
                ids.push(id);
            }
        }
    }
    ids.sort();
    ids
}

/// Remove one cached artefact, reporting the real outcome instead of
/// swallowing I/O errors. A missing file is a successful no-op so deletes stay
/// idempotent; a genuine failure carries its error text in `SaveOutcome::Failed`
/// for the caller to log.
fn remove_cached_file(path: &Path) -> SaveOutcome {
    match std::fs::remove_file(path) {
        Ok(()) => SaveOutcome::Saved,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => SaveOutcome::Saved,
        Err(e) => SaveOutcome::Failed(e.to_string()),
    }
}

/// Removes a bot's cached gateway sessions only.
///
/// Called when a bot's token changes: the old token's session ids and
/// sequence numbers are meaningless for the new token. Queued events are
/// raw gateway payloads and stay valid — they are preserved by the caller.
fn clear_sessions(bot_id: u64) -> SaveOutcome {
    let Some(dir) = cache_dir() else {
        return SaveOutcome::Disabled;
    };
    remove_cached_file(&sessions_path(&dir, bot_id))
}

/// Removes every cached artefact for a bot (sessions, events, config).
///
/// A failed unlink is warned about and surfaced: reporting success while a
/// stale file survives makes DEL_BOT a lie.
pub fn clear_all(bot_id: u64) -> SaveOutcome {
    let Some(dir) = cache_dir() else {
        return SaveOutcome::Disabled;
    };
    let outcomes = [
        ("sessions", clear_sessions(bot_id)),
        ("events", remove_cached_file(&events_path(&dir, bot_id))),
        ("config", remove_cached_file(&config_path(&dir, bot_id))),
        ("watched", delete_watched(bot_id)),
    ];
    let mut first_error = None;
    for (what, outcome) in outcomes {
        if let SaveOutcome::Failed(error) = outcome {
            tracing::warn!(
                bot_id = bot_id,
                what = what,
                error = %error,
                "Failed to clear cached {what} during clear_all"
            );
            if first_error.is_none() {
                first_error = Some(error);
            }
        }
    }
    // Directory fsync keeps the unlinks durable; a power loss could otherwise
    // resurrect the deleted bot. Unsupported filesystems only get a warning.
    if let Err(e) = std::fs::File::open(&dir).and_then(|d| d.sync_all()) {
        tracing::warn!(
            bot_id = bot_id,
            error = %e,
            "Failed to fsync cache directory after clear_all"
        );
    }
    match first_error {
        Some(error) => SaveOutcome::Failed(error),
        None => SaveOutcome::Saved,
    }
}

pub async fn save_config(bot_id: u64, token: String, config: Arc<WsConfig>) -> SaveOutcome {
    spawn_save(move || {
        let Some(dir) = cache_dir() else {
            return SaveOutcome::Disabled;
        };
        // `events`: `null`(all) / sorted array / `{"high","medium","low"}`.
        let events = match config.event_filter().as_ref().map(|f| f.as_ref()) {
            None => Value::Null,
            Some(filter) if filter.has_priority_overrides() => filter.to_priority_json(),
            Some(filter) => Value::Array(filter.names().into_iter().map(Value::String).collect()),
        };
        let file = BotConfigFile {
            token,
            events: Some(events),
            // Persist the resolved state, not the raw input: restarting must
            // preserve the effective policy/mode even if the request that set
            // them used `null` or omitted a nested field.
            event_config: EventConfig::resolved(config.as_ref()),
            intents: config.intents(),
            presence: config.presence_json(),
            auto_resharding: config.auto_resharding(),
        };
        let path = config_path(&dir, bot_id);
        save_json(bot_id, &path, &file, "bot config")
    })
    .await
}

pub async fn load_config(bot_id: u64) -> Option<(String, SocketConfig)> {
    tokio::task::spawn_blocking(move || load_config_sync(bot_id))
        .await
        .expect("a blocking config load must not panic")
}

fn load_config_sync(bot_id: u64) -> Option<(String, SocketConfig)> {
    let dir = cache_dir()?;
    let path = config_path(&dir, bot_id);
    let file: BotConfigFile = load_json(bot_id, &path, "bot config")?;
    Some((
        file.token,
        SocketConfig {
            events: file.events,
            // The persisted event config holds resolved values, so replaying it
            // through the nested API restores exactly the saved state.
            event_config: Some(
                serde_json::to_value(&file.event_config)
                    .expect("EventConfig serialization is infallible"),
            ),
            intents: Some(file.intents),
            presence: file.presence.map(Value::String),
            auto_resharding: Some(serde_json::Value::Bool(file.auto_resharding)),
        },
    ))
}

/// Single source of truth for cache artefact names. Every save/load/delete
/// path goes through these so a spelling cannot drift into silent data loss.
fn sessions_path(dir: &Path, bot_id: u64) -> PathBuf {
    dir.join(format!("sessions_{bot_id}.json"))
}
fn events_path(dir: &Path, bot_id: u64) -> PathBuf {
    dir.join(format!("events_{bot_id}.bin"))
}
fn config_path(dir: &Path, bot_id: u64) -> PathBuf {
    dir.join(format!("config_{bot_id}.json"))
}

/// All watched-filter kinds live in one file, keyed by `FilterKind::name()`.
fn watched_path(dir: &Path, bot_id: u64) -> PathBuf {
    dir.join(format!("watched_{bot_id}.json"))
}

/// `Disabled` when persistence is not configured; `Failed` only on a real
/// write failure so the caller can retry next interval.
fn save_watched<T: Serialize>(bot_id: u64, watched: &T) -> SaveOutcome {
    let Some(dir) = cache_dir() else {
        return SaveOutcome::Disabled;
    };
    let path = watched_path(&dir, bot_id);
    save_json(bot_id, &path, watched, "watched filters")
}

/// Save ALL filter kinds straight from the config — no snapshot copy. Deletes
/// the file when every kind is empty, so a later boot cannot resurrect filters
/// an operator explicitly cleared.
pub async fn save_config_watched(bot_id: u64, config: Arc<WsConfig>) -> SaveOutcome {
    spawn_save(move || {
        // Serialize with RESET and other channel mutations: a save that started
        // just before RESET must not recreate the file RESET just deleted.
        let _lock = config.watched_mutations.lock();
        if FilterKind::ALL.iter().all(|k| !config.has_watched(*k)) {
            return delete_watched(bot_id);
        }
        save_watched(bot_id, &WatchedJson(&config))
    })
    .await
}

/// Delete the persisted watched-filters file entirely.
pub fn delete_watched(bot_id: u64) -> SaveOutcome {
    let Some(dir) = cache_dir() else {
        return SaveOutcome::Disabled; // nothing was ever persisted
    };
    let outcome = remove_cached_file(&watched_path(&dir, bot_id));
    if let SaveOutcome::Failed(error) = &outcome {
        tracing::warn!(bot_id = bot_id, error = %error, "Failed to delete watched filters cache");
    }
    outcome
}

pub async fn load_watched(bot_id: u64) -> WatchedData {
    tokio::task::spawn_blocking(move || load_watched_sync(bot_id))
        .await
        .expect("a blocking watched-filter load must not panic")
}

fn load_watched_sync(bot_id: u64) -> WatchedData {
    let Some(dir) = cache_dir() else {
        return WatchedData::default();
    };
    let path = watched_path(&dir, bot_id);
    load_json(bot_id, &path, "watched filters").unwrap_or_default()
}

#[derive(serde::Serialize, serde::Deserialize)]
struct BotConfigFile {
    token: String,
    /// `Value::Null` = all events; array of names; `{"high","medium","low"}`.
    events: Option<Value>,
    /// Fully-resolved nested event config. Flat-format files are rejected;
    /// the nested layout is mandatory.
    event_config: EventConfig,
    intents: u64,
    presence: Option<String>,
    #[serde(default)]
    auto_resharding: bool,
}

#[cfg(test)]
mod tests {
    use super::*;
    use parking_lot::{Mutex, MutexGuard};
    use std::path::PathBuf;
    use std::sync::Arc;

    /// Serialises env-dependent tests: `RESTORE_CACHE_DIR` is process-global.
    static ENV_LOCK: Mutex<()> = Mutex::new(());

    struct EnvGuard {
        _guard: MutexGuard<'static, ()>,
        dir: PathBuf,
    }

    impl EnvGuard {
        fn new() -> Self {
            let guard = ENV_LOCK.lock();
            let dir =
                std::env::temp_dir().join(format!("dpr-ws-session-test-{}", std::process::id()));
            let _ = std::fs::remove_dir_all(&dir);
            // `set_var` is unsafe in edition 2024; this is a single-threaded
            // test helper holding `ENV_LOCK` for its whole lifetime.
            unsafe { std::env::set_var("RESTORE_CACHE_DIR", &dir) };
            Self { _guard: guard, dir }
        }

        /// Hold `ENV_LOCK` with persistence explicitly disabled (unset).
        fn unset() -> Self {
            let guard = ENV_LOCK.lock();
            unsafe { std::env::remove_var("RESTORE_CACHE_DIR") };
            Self {
                _guard: guard,
                dir: PathBuf::new(),
            }
        }

        /// Hold `ENV_LOCK` with `RESTORE_CACHE_DIR` pointing at an arbitrary
        /// path (used to make `create_dir_all` fail on a regular file).
        fn at(path: PathBuf) -> Self {
            let guard = ENV_LOCK.lock();
            unsafe { std::env::set_var("RESTORE_CACHE_DIR", &path) };
            Self {
                _guard: guard,
                dir: path,
            }
        }
    }

    impl Drop for EnvGuard {
        fn drop(&mut self) {
            unsafe { std::env::remove_var("RESTORE_CACHE_DIR") };
            let _ = std::fs::remove_dir_all(&self.dir);
        }
    }

    /// A `MakeWriter` that funnels WARN events into a shared buffer so tests can
    /// assert that a real I/O failure was logged. `tracing-subscriber` is already
    /// a runtime dependency, so no dev-dependency is needed.
    #[derive(Clone)]
    struct CapturingWriter(Arc<Mutex<Vec<u8>>>);

    impl std::io::Write for CapturingWriter {
        fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
            self.0.lock().extend_from_slice(buf);
            Ok(buf.len())
        }

        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    /// Install a single process-global WARN capture. No other unit test in this
    /// crate installs a subscriber, so `try_init` succeeds; if a future test
    /// does, capture assertions are skipped rather than panicking.
    fn warning_capture() -> Option<Arc<Mutex<Vec<u8>>>> {
        static CAPTURE: std::sync::OnceLock<Option<Arc<Mutex<Vec<u8>>>>> =
            std::sync::OnceLock::new();
        CAPTURE
            .get_or_init(|| {
                let buffer = Arc::new(Mutex::new(Vec::new()));
                let writer = {
                    let buffer = Arc::clone(&buffer);
                    move || CapturingWriter(Arc::clone(&buffer))
                };
                match tracing_subscriber::fmt()
                    .with_max_level(tracing_subscriber::filter::LevelFilter::WARN)
                    .with_ansi(false)
                    .with_writer(writer)
                    .try_init()
                {
                    Ok(()) => Some(buffer),
                    Err(_) => None,
                }
            })
            .clone()
    }

    fn captured_logs(buffer: &Arc<Mutex<Vec<u8>>>) -> String {
        String::from_utf8_lossy(&buffer.lock()).into_owned()
    }

    /// `read_to_string` on a directory fails with EISDIR/EACCES — a non-NotFound
    /// error. That must be warned about, while a genuinely missing file is the
    /// silent, normal fresh-boot case. Neither path may panic.
    #[tokio::test]
    async fn load_json_distinguishes_missing_from_unreadable() {
        let _env = EnvGuard::new();
        let dir = cache_dir().unwrap();
        std::fs::create_dir_all(&dir).unwrap();
        let capture = warning_capture();
        assert!(
            capture.is_some(),
            "the WARN capture must be installed to assert the log path"
        );

        // Missing config_9.json: no warning, no panic (the caller's "No config
        // found" message is accurate here).
        if let Some(buffer) = &capture {
            buffer.lock().clear();
        }
        assert!(load_config(9).await.is_none());
        if let Some(buffer) = &capture {
            let logs = captured_logs(buffer);
            assert!(!logs.contains("Failed to read cached bot config"), "{logs}");
        }

        // A directory at the exact path forces a non-NotFound read error.
        std::fs::create_dir(dir.join("config_9.json")).unwrap();
        if let Some(buffer) = &capture {
            buffer.lock().clear();
        }
        assert!(load_config(9).await.is_none());
        if let Some(buffer) = &capture {
            let logs = captured_logs(buffer);
            let line = logs
                .lines()
                .find(|line| line.contains("Failed to read cached bot config"))
                .unwrap_or("");
            assert!(
                line.contains("Failed to read cached bot config") && line.contains("error="),
                "an unreadable cached config must be warned with the real error: {logs}"
            );
        }
        // Loading is non-destructive: the unreadable artefact is left in place.
        assert!(dir.join("config_9.json").is_dir());
    }

    /// `clear_all` collects every unlink outcome. A directory standing in for
    /// one cache file makes `remove_file` fail without depending on chmod/root
    /// semantics, proving the failure is surfaced while the other files are
    /// still removed and the failed artefact is left untouched.
    #[tokio::test]
    async fn clear_all_surfaces_failed_unlink() {
        let _env = EnvGuard::new();
        let dir = cache_dir().unwrap();
        std::fs::create_dir_all(&dir).unwrap();
        let capture = warning_capture();
        assert!(
            capture.is_some(),
            "the WARN capture must be installed to assert the log path"
        );
        let id = 911;

        std::fs::write(sessions_path(&dir, id), "{}").unwrap();
        std::fs::write(config_path(&dir, id), "{}").unwrap();
        std::fs::write(watched_path(&dir, id), "{}").unwrap();
        let stubborn = events_path(&dir, id);
        std::fs::create_dir(&stubborn).unwrap();

        if let Some(buffer) = &capture {
            buffer.lock().clear();
        }
        assert!(clear_all(id).is_failure());

        assert!(!sessions_path(&dir, id).exists());
        assert!(!config_path(&dir, id).exists());
        assert!(!watched_path(&dir, id).exists());
        assert!(
            stubborn.is_dir(),
            "a failed unlink must leave the artefact behind"
        );

        if let Some(buffer) = &capture {
            let logs = captured_logs(buffer);
            let line = logs
                .lines()
                .find(|line| line.contains("Failed to clear cached events"))
                .unwrap_or("");
            assert!(
                line.contains("Failed to clear cached events") && line.contains("error="),
                "clear_all must warn with the real unlink error: {logs}"
            );
        }
    }

    #[tokio::test]
    async fn snapshot_roundtrip_consume_and_temp_file_lifecycle() {
        let _env = EnvGuard::new();
        let dir = cache_dir().unwrap();

        // --- no cache dir for an unset or empty env var (never fall back to CWD) ---
        unsafe { std::env::set_var("RESTORE_CACHE_DIR", "") };
        assert!(cache_dir().is_none(), "an empty env var must not mean CWD");
        unsafe { std::env::remove_var("RESTORE_CACHE_DIR") };
        assert!(cache_dir().is_none(), "an unset env var means no cache dir");
        unsafe { std::env::set_var("RESTORE_CACHE_DIR", &dir) };
        std::fs::create_dir_all(&dir).unwrap();

        // --- sessions round-trip all five fields; reads are non-destructive ---
        let mut sessions = FxHashMap::default();
        sessions.insert(
            0,
            SessionData {
                session_id: "abc".into(),
                sequence: 42,
                resume_url: Some("wss://gateway".into()),
                total: 16,
                identify_fingerprint: 0xDEADBEEF,
            },
        );
        save_sessions(7, sessions.clone()).await;
        // The fsync-then-rename path must clean up its unique temp file on success.
        assert!(
            std::fs::read_dir(&dir)
                .unwrap()
                .flatten()
                .all(|e| !e.file_name().to_string_lossy().contains("json.tmp")),
            "no leftover temp files after a successful save"
        );

        let loaded = load_sessions(7).await;
        let s = loaded.get(&0).expect("session restored");
        assert_eq!(s.session_id, "abc");
        assert_eq!(s.sequence, 42);
        assert_eq!(s.resume_url.as_deref(), Some("wss://gateway"));
        assert_eq!(s.total, 16, "shard total survives the snapshot");
        assert_eq!(
            s.identify_fingerprint, 0xDEADBEEF,
            "fingerprint survives the snapshot"
        );
        // Reads are non-destructive: a SIGTERM mid-restore must not lose the
        // snapshot. Consumption happens only after a successful bot spawn.
        assert!(dir.join("sessions_7.json").exists());
        consume_snapshot(7);
        assert!(!dir.join("sessions_7.json").exists());

        // --- events round-trip High/Medium/Low with exact flat-record bytes ---
        let events = vec![
            ("interaction".to_string(), Priority::High),
            ("message".to_string(), Priority::Medium),
            ("typing".to_string(), Priority::Low),
        ];
        assert!(save_events(31, Arc::new(events.clone())).await.is_saved());
        assert_eq!(load_events(31).await, events);
        // Reads are non-destructive until consume_snapshot runs.
        assert!(dir.join("events_31.bin").exists());
        // New snapshots store raw flat records: a tag byte + decimal length +
        // ':' + the verbatim payload. No JSON escaping of the payload at all.
        let raw = std::fs::read(dir.join("events_31.bin")).unwrap();
        let text = String::from_utf8_lossy(&raw);
        assert!(
            text.starts_with("H11:interactionM7:messageL6:typing"),
            "{text}"
        );
        assert!(
            !text.contains("payload"),
            "no double-encoded JSON objects: {text}"
        );
        assert!(!text.contains('\\'), "no JSON escaping: {text}");
        consume_snapshot(31);
        assert!(!dir.join("events_31.bin").exists());

        // --- consume_snapshot clears sessions AND events for the SAME bot id ---
        save_sessions(77, sessions.clone()).await;
        save_events(77, Arc::new(events.clone())).await;
        assert!(dir.join("sessions_77.json").exists());
        assert!(dir.join("events_77.bin").exists());
        consume_snapshot(77);
        assert!(!dir.join("sessions_77.json").exists());
        assert!(!dir.join("events_77.bin").exists());

        // --- a missing events file is the normal fresh-boot case: no events ---
        assert!(load_events(78).await.is_empty());

        // --- corrupt snapshots are ignored by load, then deleted by consume ---
        std::fs::write(dir.join("sessions_12.json"), "not json").unwrap();
        std::fs::write(dir.join("events_12.bin"), "not json").unwrap();
        assert!(load_sessions(12).await.is_empty());
        assert!(load_events(12).await.is_empty());
        assert!(dir.join("sessions_12.json").exists());
        consume_snapshot(12);
        assert!(!dir.join("sessions_12.json").exists());
        assert!(!dir.join("events_12.bin").exists());
    }

    #[tokio::test]
    async fn event_record_flat_format_and_corruption_handling() {
        let _env = EnvGuard::new();
        let dir = cache_dir().unwrap();
        std::fs::create_dir_all(&dir).unwrap();

        // --- flat wire format: TAG + ASCII decimal byte length + ':' + verbatim bytes ---
        // Quotes/backslashes and a newline/colons share one save/load; each
        // payload's exact bytes must appear verbatim, never JSON-escaped again.
        let quoted_payload =
            r#"{"t":"MESSAGE_CREATE","d":{"content":"a \"quoted\" \\ path"}}"#.to_string();
        let newline_payload = "line1:\nline2: with colons: and a trailing newline\n".to_string();
        let events = vec![
            ("before".to_string(), Priority::High),
            (quoted_payload.clone(), Priority::Medium),
            (newline_payload.clone(), Priority::High),
            ("after".to_string(), Priority::Low),
            ("next".to_string(), Priority::Medium),
        ];
        assert!(save_events(32, Arc::new(events.clone())).await.is_saved());
        assert_eq!(load_events(32).await, events);

        let raw = std::fs::read(dir.join("events_32.bin")).unwrap();
        // The exact payload bytes appear verbatim in the file — no doubled
        // quotes/backslashes from a nested JSON string.
        assert!(
            raw.windows(quoted_payload.len())
                .any(|w| w == quoted_payload.as_bytes()),
            "raw file must contain the exact payload bytes"
        );
        let escaped = quoted_payload.replace('\\', r"\\").replace('"', r#"\""#);
        assert!(
            !raw.windows(escaped.len()).any(|w| w == escaped.as_bytes()),
            "payload must NOT be JSON-escaped a second time"
        );
        // Length prefix is the byte length of the verbatim payload.
        assert!(
            String::from_utf8_lossy(&raw).contains(&format!("M{}:", quoted_payload.len())),
            "length prefix must be the raw byte length"
        );
        // A literal newline and colons prove the length prefix, not delimiters,
        // bounds each record.
        assert!(
            raw.windows(newline_payload.len())
                .any(|w| w == newline_payload.as_bytes()),
            "raw newlines/colons must be stored verbatim"
        );

        // --- a zero-length payload round-trips as a bare `H0:` record ---
        let empty_events = vec![("".to_string(), Priority::High)];
        assert!(
            save_events(34, Arc::new(empty_events.clone()))
                .await
                .is_saved()
        );
        assert_eq!(load_events(34).await, empty_events);
        assert_eq!(std::fs::read(dir.join("events_34.bin")).unwrap(), b"H0:");

        // --- a truncated final record keeps the complete records before it ---
        // "L30:" declares a 30-byte payload, but only 3 bytes ("abc") follow.
        std::fs::write(dir.join("events_35.bin"), b"H5:firstN6:secondL30:abc").unwrap();
        assert_eq!(
            load_events(35).await,
            vec![
                ("first".to_string(), Priority::High),
                ("second".to_string(), Priority::Medium),
            ],
            "a truncated final record is dropped but earlier records survive"
        );

        // --- every malformed-record warn path stops parsing, keeping earlier records ---
        let malformed: &[(&str, &[u8])] = &[
            ("invalid tag byte", b"H5:firstX5:hello"),
            ("invalid digit in length", b"H5:firstN1x5:hello"),
            ("empty length prefix", b"H5:firstN:hello"),
            ("invalid UTF-8 payload", b"H5:firstN2:\xFF\xFF"),
            ("truncated length (no ':')", b"H5:firstN123"),
        ];
        for (i, (what, bytes)) in malformed.iter().enumerate() {
            let id = 40 + i as u64;
            std::fs::write(events_path(&dir, id), bytes).unwrap();
            assert_eq!(
                load_events(id).await,
                vec![("first".to_string(), Priority::High)],
                "{what}: parsing stops at the bad record, earlier records survive"
            );
        }

        // --- a declared length under the cap still fails on a short file ---
        // A 1 MB declared payload in a ~10 byte file passes the 64 MiB cap, so
        // the buffer is allocated and `read_exact` detects the truncation.
        std::fs::write(dir.join("events_36.bin"), b"N1000000:x").unwrap();
        assert!(load_events(36).await.is_empty());
        assert!(
            dir.join("events_36.bin").exists(),
            "load is non-destructive"
        );

        // --- the fixed cap is bounded, never usize::MAX ---
        // usize::MAX would let a corrupt length prefix request a petabyte allocation.
        assert_eq!(EVENT_RECORD_FALLBACK_MAX_LEN, 64 * 1024 * 1024);
        const { assert!(EVENT_RECORD_FALLBACK_MAX_LEN < usize::MAX / 2) };
    }

    #[tokio::test]
    async fn event_record_overflow_and_empty_length_edges() {
        let _env = EnvGuard::new();
        let dir = cache_dir().unwrap();
        std::fs::create_dir_all(&dir).unwrap();

        // 20 nines overflow a 64-bit usize (u64::MAX is only ~1.8e19), so this
        // exercises overflow rejection rather than the
        // `EVENT_RECORD_FALLBACK_MAX_LEN` guard.
        std::fs::write(
            dir.join("events_60.bin"),
            b"H5:firstN99999999999999999999:x",
        )
        .unwrap();
        assert_eq!(
            load_events(60).await,
            vec![("first".to_string(), Priority::High)],
            "an overflowing length is rejected, earlier records survive"
        );

        // `H0:` is a valid zero-length record, but a bare `N:` is not: the
        // `saw_digit` flag must distinguish them even though both fold to 0.
        std::fs::write(dir.join("events_61.bin"), b"H0:N:").unwrap();
        assert_eq!(
            load_events(61).await,
            vec![("".to_string(), Priority::High)],
            "zero-length record kept; the following empty length stops parsing"
        );

        // A non-zero record followed by a length that fits the checked
        // arithmetic but exceeds the file is rejected by `read_exact`,
        // not by overflow.
        std::fs::write(dir.join("events_62.bin"), b"H5:firstN1000000:x").unwrap();
        assert_eq!(
            load_events(62).await,
            vec![("first".to_string(), Priority::High)],
            "truncated record is rejected"
        );
    }

    #[tokio::test]
    async fn cache_artifacts_config_and_bot_ids() {
        let _env = EnvGuard::new();
        let dir = cache_dir().unwrap();
        std::fs::create_dir_all(&dir).unwrap();

        // --- watched filters round-trip, then clear_all removes them ---
        let watched = serde_json::json!({"message_channels": {"42": [7, 8]}});
        std::fs::write(watched_path(&dir, 13), watched.to_string()).unwrap();
        assert_eq!(
            load_watched(13).await.for_kind(FilterKind::MessageChannels),
            &FxHashMap::from_iter([(42, vec![7, 8])])
        );
        assert!(watched_path(&dir, 13).exists());

        clear_all(13);
        assert!(load_watched(13).await.is_empty());

        // --- delete_watched removes the persisted snapshot ---
        std::fs::write(watched_path(&dir, 21), watched.to_string()).unwrap();
        let path = watched_path(&dir, 21);
        assert!(path.exists());

        assert!(delete_watched(21).is_saved());
        assert!(!path.exists());
        assert!(load_watched(21).await.is_empty());
        assert!(delete_watched(21).is_saved(), "deleting twice is a no-op");

        // --- saving an empty config deletes the watched snapshot ---
        std::fs::write(watched_path(&dir, 22), watched.to_string()).unwrap();
        let path = watched_path(&dir, 22);
        assert!(path.exists());

        assert!(
            save_config_watched(22, Arc::new(WsConfig::new()))
                .await
                .is_saved()
        );
        assert!(!path.exists());

        // --- saving a non-empty config writes every filter kind ---
        let cfg = WsConfig::new();
        // A single channel keeps the expected order deterministic: multiple
        // channels are stored in a hash set whose iteration order is arbitrary.
        cfg.set_watched_for(FilterKind::MessageChannels, 100, vec![7]);
        assert!(save_config_watched(23, Arc::new(cfg)).await.is_saved());
        let path = watched_path(&dir, 23);
        assert!(
            path.exists(),
            "a non-empty config writes a watched snapshot"
        );
        let expected = FxHashMap::from_iter([(100, vec![7])]);
        assert_eq!(
            load_watched(23).await.for_kind(FilterKind::MessageChannels),
            &expected
        );

        // --- clear_sessions keeps events and config ---
        std::fs::write(dir.join("sessions_7.json"), "{}").unwrap();
        std::fs::write(dir.join("events_7.bin"), "[]").unwrap();
        std::fs::write(dir.join("config_7.json"), "{}").unwrap();

        clear_sessions(7);
        assert!(!dir.join("sessions_7.json").exists());
        assert!(
            dir.join("events_7.bin").exists(),
            "events are token-independent"
        );
        assert!(dir.join("config_7.json").exists(), "config is kept");

        // --- clear_all removes every cached artefact, including watched filters ---
        std::fs::write(dir.join("sessions_8.json"), "{}").unwrap();
        std::fs::write(dir.join("events_8.bin"), "[]").unwrap();
        std::fs::write(dir.join("config_8.json"), "{}").unwrap();
        std::fs::write(watched_path(&dir, 8), "{}").unwrap();

        clear_all(8);
        assert!(!dir.join("sessions_8.json").exists());
        assert!(!dir.join("events_8.bin").exists());
        assert!(!dir.join("config_8.json").exists());
        assert!(!watched_path(&dir, 8).exists());
        // A second clear_all is safe: missing files count as success.
        clear_all(8);
        assert!(!dir.join("config_8.json").exists());

        // --- config round-trip, including nested event config + presence ---
        let cfg = WsConfig::new();
        cfg.update_from_socket(&SocketConfig {
            events: Some(serde_json::json!(["MESSAGE_CREATE"])),
            event_config: Some(serde_json::json!({
                "messages": {
                    "bot_messages": "interactions",
                    "filtered_list": "closed"
                },
                "channels": {
                    "filtered_list": "closed"
                }
            })),
            presence: Some(serde_json::Value::String(
                r#"{"activities":[],"afk":false,"since":null,"status":"dnd"}"#.into(),
            )),
            ..Default::default()
        });
        // The nested channel flag is applied to its own atomic before persistence.
        assert!(!cfg.channels_default_open());
        save_config(9, "token-123".to_string(), Arc::new(cfg)).await;

        let (token, loaded) = load_config(9).await.expect("config restored");
        assert_eq!(token, "token-123");
        assert_eq!(loaded.intents, Some(0)); // no proxy-side intent default
        assert_eq!(loaded.events, Some(serde_json::json!(["MESSAGE_CREATE"])));
        // The resolved nested config (including `channels.filtered_list`)
        // round-trips through the persistence file.
        assert_eq!(
            loaded.event_config,
            Some(serde_json::json!({
                "messages": {
                    "bot_messages": "interactions",
                    "filtered_list": "closed"
                },
                "channels": {
                    "filtered_list": "closed"
                },
                "guild_create": {
                    "ready_creates": true
                }
            }))
        );
        let presence = loaded
            .presence
            .as_ref()
            .and_then(|v| v.as_str())
            .expect("presence survives the round-trip");
        let presence: serde_json::Value = serde_json::from_str(presence).unwrap();
        assert_eq!(presence["status"].as_str(), Some("dnd"));

        // --- a corrupt config is ignored (loads as None) ---
        std::fs::write(dir.join("config_50.json"), "not json").unwrap();
        assert!(load_config(50).await.is_none());
        std::fs::remove_file(dir.join("config_50.json")).unwrap();

        // --- list_bot_ids reads only numeric config_<id>.json files ---
        // Drop the config written by the clear_sessions section above: this
        // merged test shares one cache dir, so only 1 and 3 should be listed.
        let _ = std::fs::remove_file(dir.join("config_9.json"));
        let _ = std::fs::remove_file(dir.join("config_7.json"));
        std::fs::write(dir.join("config_3.json"), "{}").unwrap();
        std::fs::write(dir.join("config_1.json"), "{}").unwrap();
        std::fs::write(dir.join("config_bogus.json"), "{}").unwrap();

        assert_eq!(list_bot_ids(), vec![1, 3]);

        // --- with no cache dir there are no bot ids ---
        unsafe { std::env::remove_var("RESTORE_CACHE_DIR") };
        assert!(list_bot_ids().is_empty());
        unsafe { std::env::set_var("RESTORE_CACHE_DIR", &dir) };
    }

    fn sample_sessions() -> FxHashMap<u32, SessionData> {
        let mut sessions = FxHashMap::default();
        sessions.insert(
            0,
            SessionData {
                session_id: "abc".into(),
                sequence: 1,
                resume_url: None,
                total: 1,
                identify_fingerprint: 1,
            },
        );
        sessions
    }

    fn sample_watched() -> WsConfig {
        let watched_cfg = WsConfig::new();
        watched_cfg.set_watched_for(FilterKind::MessageChannels, 100, vec![7]);
        watched_cfg
    }

    /// With no cache dir every save is Disabled, never a failure; with a
    /// configured but broken cache dir a real write error stays visible.
    #[tokio::test]
    async fn save_outcome_distinguishes_disabled_from_failure() {
        // No cache dir configured.
        let _env = EnvGuard::unset();
        assert!(!persistence_enabled());
        assert_eq!(cache_dir(), None);

        for (what, outcome) in [
            ("sessions", save_sessions(1, sample_sessions()).await),
            (
                "events",
                save_events(1, Arc::new(vec![("interaction".into(), Priority::High)])).await,
            ),
            (
                "config",
                save_config(1, "token".into(), Arc::new(WsConfig::new())).await,
            ),
            (
                "watched (empty -> delete)",
                save_config_watched(1, Arc::new(WsConfig::new())).await,
            ),
            (
                "watched (non-empty)",
                save_config_watched(1, Arc::new(sample_watched())).await,
            ),
            ("watched", delete_watched(1)),
        ] {
            assert_eq!(outcome, SaveOutcome::Disabled, "{what}");
            assert!(!outcome.is_failure(), "{what} must not signal a failure");
        }

        // An explicitly empty env var is also disabled, never CWD.
        unsafe { std::env::set_var("RESTORE_CACHE_DIR", "") };
        assert!(!persistence_enabled());
        assert!(save_events(2, Arc::new(Vec::new())).await.is_disabled());
        drop(_env);

        // A regular file at RESTORE_CACHE_DIR makes `create_dir_all` fail.
        let file = std::env::temp_dir().join(format!("dpr-ws-session-fail-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&file);
        std::fs::write(&file, b"not a directory").unwrap();
        let _env = EnvGuard::at(file.clone());
        assert!(persistence_enabled());
        assert_eq!(cache_dir().as_deref(), Some(file.as_path()));

        for (what, outcome) in [
            ("sessions", save_sessions(1, sample_sessions()).await),
            (
                "events",
                save_events(1, Arc::new(vec![("interaction".into(), Priority::High)])).await,
            ),
            (
                "config",
                save_config(1, "token".into(), Arc::new(WsConfig::new())).await,
            ),
            (
                "watched",
                save_config_watched(1, Arc::new(sample_watched())).await,
            ),
        ] {
            assert!(
                outcome.is_failure(),
                "{what}: configured write failure must be visible"
            );
            assert!(
                !outcome.is_disabled(),
                "{what}: a failure is not 'disabled'"
            );
            let SaveOutcome::Failed(error) = &outcome else {
                panic!("{what}: expected a Failed outcome with the real error");
            };
            assert!(!error.is_empty(), "{what}: the real error must be carried");
        }

        // The delete path fails for the same reason.
        let delete_outcome = delete_watched(2);
        assert!(delete_outcome.is_failure());

        // No canonical artefacts are created; RESTORE_CACHE_DIR is a file.
        assert!(!file.join("sessions_1.json").exists());
        assert!(
            std::fs::read_dir(&file).is_err(),
            "RESTORE_CACHE_DIR is a file, so it cannot contain cache artefacts"
        );

        std::fs::remove_file(&file).unwrap();
    }
}
