use dashmap::DashMap;
use dashmap::mapref::entry::Entry;
use rustc_hash::FxBuildHasher;
use std::borrow::Cow;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, OnceLock, Weak};
use std::time::Duration;
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::{UnixListener, UnixStream};
use tokio_util::sync::CancellationToken;
use tracing::{error, info, warn};

use crate::bot::BotInstance;
use crate::config::{FilterKind, SocketConfig, WsConfig, presence_value_to_string};
#[cfg(feature = "metrics")]
use crate::metrics::METRICS;
use crate::priority_queue::Priority;
use crate::session::{clear_all, save_config, save_config_watched};

pub type BotMap = DashMap<u64, Arc<BotInstance>, FxBuildHasher>;

/// Serializes `SET_BOT`/`DEL_BOT` per bot id. Without this, two concurrent
/// SET_BOTs for the same new id can both pass the `bots.get` check and spawn,
/// orphaning the loser's shard/saver/reshard tasks.
static BOT_LOCKS: OnceLock<DashMap<u64, Weak<tokio::sync::Mutex<()>>, FxBuildHasher>> =
    OnceLock::new();

/// Calls to `bot_lock` since the last opportunistic prune of dead entries.
static BOT_LOCK_PRUNE_COUNTER: AtomicU64 = AtomicU64::new(0);
/// Prune roughly every 1024 calls — cheap enough to be negligible, frequent
/// enough that stale entries cannot accumulate without bound.
const BOT_LOCK_PRUNE_EVERY: u64 = 1024;

pub fn bot_lock(bot_id: u64) -> Arc<tokio::sync::Mutex<()>> {
    let locks = BOT_LOCKS.get_or_init(DashMap::default);
    // Weak references free the mutex once no command is using it, but would
    // otherwise leave one dead DashMap entry (key + Weak) per bot id forever.
    // Opportunistically drop entries whose mutex is already gone; do this at
    // the top before taking any map guard so the shard locks cannot deadlock.
    if BOT_LOCK_PRUNE_COUNTER
        .fetch_add(1, Ordering::Relaxed)
        .is_multiple_of(BOT_LOCK_PRUNE_EVERY)
    {
        locks.retain(|_, weak| weak.upgrade().is_some());
    }
    // `entry()` handles hits and misses in one lookup; a get-then-insert
    // would be racy. Only a miss allocates: the cache hit needs no Arc.
    let entry = locks.entry(bot_id);
    if let Entry::Occupied(e) = &entry
        && let Some(existing) = e.get().upgrade()
    {
        return existing;
    }
    let fresh = Arc::new(tokio::sync::Mutex::new(()));
    entry.insert(Arc::downgrade(&fresh));
    fresh
}

/// Fixed wire replies, shared by every command site so the exact text cannot
/// drift between branches. (Tests keep their own literal assertions.)
const ERR_BOT_NOT_FOUND: &str = "ERR bot not found";
/// Bot is absent from the map but its per-bot lock is held — a SET_BOT or
/// restore is constructing it. Retryable, unlike "not found".
const ERR_BOT_LOADING: &str = "ERR bot loading";
const OK_REPLY: &str = "OK";
const ERR_INVALID_BOT_ID: &str = "ERR invalid bot_id";
/// A cache unlink failed during DEL_BOT: stale files can resurrect the bot on
/// the next boot, so replying OK would hide an incomplete deletion.
const ERR_CACHE_CLEAR: &str = "ERR failed to clear bot cache";
/// Shutdown raced a SET_BOT; the command was reported as unapplied.
const ERR_SHUTDOWN_SET_BOT: &str = "ERR shutting down; SET_BOT not applied";

/// A command reply. `BLOCKING_GET_EVENT` blocks its connection until an event arrives
/// (like Redis BLPOP) — callers use a dedicated connection for the event loop,
/// so a blocking wait never stalls other commands. `Cow` keeps static replies
/// allocation-free.
enum OutResponse {
    Line {
        id: u64,
        payload: Cow<'static, str>,
    },
    Payload {
        id: u64,
        keyword: &'static str,
        payload: String,
    },
}

/// Accepts connections from either listener type.
trait Accept {
    type Stream: tokio::io::AsyncRead + tokio::io::AsyncWrite + Send + Unpin + 'static;
    fn accept(&self) -> impl std::future::Future<Output = std::io::Result<Self::Stream>> + Send;
}

impl Accept for UnixListener {
    type Stream = UnixStream;
    async fn accept(&self) -> std::io::Result<Self::Stream> {
        UnixListener::accept(self).await.map(|(stream, _)| stream)
    }
}

impl Accept for tokio::net::TcpListener {
    type Stream = tokio::net::TcpStream;
    async fn accept(&self) -> std::io::Result<Self::Stream> {
        tokio::net::TcpListener::accept(self)
            .await
            .map(|(stream, _)| stream)
    }
}

async fn serve<L: Accept>(
    listener: L,
    bots: Arc<BotMap>,
) -> Result<(), Box<dyn std::error::Error>> {
    // Track connection tasks so shutdown can wait for in-flight commands
    // (SET_BOT / DEL_BOT) before main snapshots and saves bot state.
    let tracker = tokio_util::task::TaskTracker::new();
    // Cancel on signal so every parked BLOCKING_GET_EVENT connection wakes;
    // idle clients must not hold shutdown past the drain window.
    let shutdown = CancellationToken::new();
    // Pin the signal future ONCE — recreating it each loop iteration can miss
    // a signal that arrives in the gap.
    let sig = shutdown_signal();
    tokio::pin!(sig);
    loop {
        tokio::select! {
            conn = listener.accept() => {
                let stream = match conn {
                    Ok(stream) => stream,
                    Err(e) => {
                        // A persistent accept error would otherwise spin the
                        // CPU hot; log it and back off briefly. The pinned
                        // signal branch still interrupts this sleep.
                        warn!(error = %e, "Listener accept failed");
                        tokio::time::sleep(Duration::from_millis(50)).await;
                        continue;
                    }
                };
                let bots = Arc::clone(&bots);
                // SIGTERM-only token. The per-connection EOF token is created
                // inside handle_connection so a half-close can never look like
                // a server shutdown to SET_BOT/DEL_BOT's post-abort guards.
                let conn_shutdown = shutdown.child_token();
                tracker.spawn(async move {
                    if let Err(e) = handle_connection(stream, bots, conn_shutdown).await {
                        error!(error = %e, "Socket connection error");
                    }
                });
            }
            _ = &mut sig => {
                shutdown.cancel();
                break;
            }
        }
    }
    tracker.close();
    // Parked consumers wake on the cancel token; in-flight commands get a
    // short drain before main snapshots bots.
    let _ = tokio::time::timeout(Duration::from_secs(1), tracker.wait()).await;
    Ok(())
}

pub async fn run_unix(
    socket_path: String,
    bots: Arc<BotMap>,
    startup: tokio::sync::oneshot::Sender<Result<(), String>>,
) -> Result<(), Box<dyn std::error::Error>> {
    use std::fs;

    let listener = (|| -> std::io::Result<UnixListener> {
        // Unlink only on ConnectionRefused: a live owner or an unrelated file
        // must never be deleted, or clients split across competing proxies.
        if fs::exists(&socket_path)? {
            match std::os::unix::net::UnixStream::connect(&socket_path) {
                Ok(_) => {
                    return Err(std::io::Error::new(
                        std::io::ErrorKind::AddrInUse,
                        format!("WS_SOCKET {socket_path:?} is already in use"),
                    ));
                }
                Err(e) if e.kind() == std::io::ErrorKind::ConnectionRefused => {
                    fs::remove_file(&socket_path)?;
                }
                Err(e) => return Err(e),
            }
        }
        let listener = UnixListener::bind(&socket_path)?;
        // The socket exposes tokens, so set 0600 regardless of umask.
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            fs::set_permissions(&socket_path, fs::Permissions::from_mode(0o600))?;
        }
        Ok(listener)
    })();
    let listener = match listener {
        Ok(listener) => listener,
        Err(e) => {
            let _ = startup.send(Err(e.to_string()));
            return Err(e.into());
        }
    };
    info!(path = %socket_path, "Unix socket server listening");
    let _ = startup.send(Ok(()));
    serve(listener, bots).await
}

pub async fn run_tcp(
    addr: std::net::SocketAddr,
    bots: Arc<BotMap>,
    startup: tokio::sync::oneshot::Sender<Result<(), String>>,
) -> Result<(), Box<dyn std::error::Error>> {
    let listener = match tokio::net::TcpListener::bind(addr).await {
        Ok(listener) => listener,
        Err(e) => {
            let _ = startup.send(Err(e.to_string()));
            return Err(e.into());
        }
    };
    info!(%addr, "TCP socket server listening");
    let _ = startup.send(Ok(()));
    serve(listener, bots).await
}

async fn handle_connection<S>(
    stream: S,
    bots: Arc<BotMap>,
    shutdown: CancellationToken,
) -> anyhow::Result<()>
where
    S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Send + Unpin + 'static,
{
    // Client EOF is not server shutdown: keep the connection-local `disconnect`
    // separate from `shutdown` so half-closed clients still apply SET_BOT/DEL_BOT.
    let disconnect = CancellationToken::new();
    let (read_half, mut write_half) = tokio::io::split(stream);
    let (cmd_tx, mut cmd_rx) = tokio::sync::mpsc::channel::<String>(64);

    let reader_cancel = disconnect.clone();
    let reader = tokio::spawn(async move {
        let mut reader = BufReader::new(read_half);
        // Bounded reusable buffer + `take`: a client can't force unbounded
        // memory with one endless line. Lines past MAX_LINE_LEN drop the
        // connection (no complete command can be recovered).
        const MAX_LINE_LEN: usize = 1024 * 1024;
        let mut line_buf: Vec<u8> = Vec::new();
        loop {
            line_buf.clear();
            match (&mut reader)
                .take(MAX_LINE_LEN as u64 + 1)
                .read_until(b'\n', &mut line_buf)
                .await
            {
                Ok(0) => break,  // EOF: dropping cmd_tx ends the writer after queued lines
                Err(_) => break, // I/O error: no complete line to recover
                Ok(_) => {}
            }
            if line_buf.len() > MAX_LINE_LEN {
                break; // oversized line: no complete command
            }
            let line = match std::str::from_utf8(&line_buf) {
                Ok(line) => line,
                Err(_) => break, // invalid UTF-8: no complete line to recover
            };
            let cmd = line.trim();
            // Blank lines are keepalives, not commands — don't turn
            // them into spurious "missing correlation id" errors.
            if cmd.is_empty() {
                continue;
            }
            // The channel owns the command, so copy it into a String.
            let cmd = cmd.to_string();
            if cmd_tx.send(cmd).await.is_err() {
                break;
            }
        }
        reader_cancel.cancel(); // EOF/reader error: wake THIS connection's parked consumers
    });

    // One reused buffer avoids repeated growth for large GUILD_CREATE payloads.
    let mut write_buf = Vec::with_capacity(256);
    // EOF drops cmd_tx; recv() returns None only after queued lines are done.
    while let Some(cmd) = cmd_rx.recv().await {
        let response = process_command(&cmd, &bots, &shutdown, &disconnect).await;
        if let Some(resp) = response {
            write_response(&mut write_half, resp, &mut write_buf).await?;
        }
    }
    reader.abort();
    Ok(())
}

/// Write one reply. `write_all` handles partial writes, so this is just a
/// buffer build + one call — no vectored-write machinery to reason about.
async fn write_response<W: tokio::io::AsyncWrite + Unpin>(
    writer: &mut W,
    response: OutResponse,
    buf: &mut Vec<u8>,
) -> std::io::Result<()> {
    // Reserve the full reply up front so a large payload cannot reallocate mid-format.
    buf.clear();
    // 20 digits cover any u64 id; add separators and the trailing newline.
    let needed = match &response {
        OutResponse::Line { payload, .. } => payload.len() + 21, // 20 id + space + newline
        OutResponse::Payload {
            keyword, payload, ..
        } => payload.len() + keyword.len() + 22, // 20 id + 2 spaces + newline
    };
    buf.reserve(needed);
    let mut nbuf = core::fmt::NumBuffer::new();
    match response {
        OutResponse::Line { id, payload } => {
            buf.extend_from_slice(id.format_into(&mut nbuf).as_bytes());
            buf.push(b' ');
            buf.extend_from_slice(payload.as_bytes());
        }
        OutResponse::Payload {
            id,
            keyword,
            payload,
        } => {
            buf.extend_from_slice(id.format_into(&mut nbuf).as_bytes());
            buf.push(b' ');
            buf.extend_from_slice(keyword.as_bytes());
            buf.push(b' ');
            buf.extend_from_slice(payload.as_bytes());
        }
    }
    // Every wire reply is newline-terminated in one place. Embedded newlines
    // would inject extra protocol lines, so reject them in debug builds.
    debug_assert!(
        !buf.contains(&b'\n'),
        "reply payload must not contain a newline"
    );
    buf.push(b'\n');
    writer.write_all(buf.as_slice()).await
}

/// Malformed presence normalizes to `None` so it cannot trigger a soft swap
/// that wipes a valid presence.
fn normalized_presence(raw: Option<&str>) -> Option<String> {
    raw.and_then(WsConfig::parse_presence)
        .and_then(|p| serde_json::to_string(&p).ok())
}

/// Merge a partial presence update with the current value. Returns the JSON
/// value for the merged config and whether presence actually changed (only a
/// real change needs a shard swap). Absent/malformed keeps the current value;
/// explicit JSON `null` clears it if anything was set.
fn merged_presence(
    requested: &Option<serde_json::Value>,
    current: &Option<String>,
) -> (serde_json::Value, bool) {
    let Some(requested) = requested else {
        return (presence_value(current.clone()), false);
    };
    let current_norm = normalized_presence(current.as_deref());
    let (new, changed) = if requested.is_null() {
        (None, current_norm.is_some())
    } else {
        let n = presence_value_to_string(requested).and_then(|s| normalized_presence(Some(&s)));
        let changed = n.as_ref().is_some_and(|n| Some(n) != current_norm.as_ref());
        (n, changed)
    };
    (
        presence_value(if changed { new } else { current.clone() }),
        changed,
    )
}

fn presence_value(json: Option<String>) -> serde_json::Value {
    match json {
        Some(json) => serde_json::Value::String(json),
        None => serde_json::Value::Null,
    }
}

/// Split the next whitespace-delimited token from `s`, returning the token and
/// the remainder with its leading whitespace trimmed.
///
/// Runs of spaces/tabs are separators; internal JSON whitespace survives.
fn split_token(s: &str) -> Option<(&str, &str)> {
    let s = s.trim_ascii_start();
    if s.is_empty() {
        return None;
    }
    match s.find(|c: char| c.is_ascii_whitespace()) {
        Some(i) => Some((&s[..i], s[i..].trim_ascii_start())),
        None => Some((s, "")),
    }
}

async fn process_command(
    line: &str,
    bots: &BotMap,
    shutdown: &CancellationToken,
    disconnect: &CancellationToken,
) -> Option<OutResponse> {
    // First token must be the correlation id (u64).
    let Some((id, rest)) =
        split_token(line).and_then(|(id_str, rest)| id_str.parse().ok().map(|id| (id, rest)))
    else {
        return Some(OutResponse::Line {
            id: 0,
            payload: "ERR missing correlation id".into(),
        });
    };

    // Global commands (no bot_id): PING, SET_BOT, DEL_BOT, LIST_BOTS. These are
    // bare tokens, so they must be checked before bot-scoped parsing below.
    if rest == "PING" {
        return Some(OutResponse::Line {
            id,
            payload: "PONG".into(),
        });
    }
    // One tokenization serves both the global probe and the bot-scoped parse:
    // the first token is either a global command name or the bot id.
    let (head, tail) = match split_token(rest) {
        Some(parts) => parts,
        None => {
            return Some(OutResponse::Line {
                id,
                payload: "ERR missing bot_id".into(),
            });
        }
    };
    match head {
        "LIST_BOTS" => {
            let ids: Vec<u64> = bots.iter().map(|entry| *entry.key()).collect();
            return Some(OutResponse::Payload {
                id,
                keyword: "BOTS",
                payload: serde_json::to_string(&ids).unwrap_or_default(),
            });
        }
        "SET_BOT" => {
            // Only `shutdown` gates the post-abort guard: a client EOF must not
            // silently skip the state change while still replying "OK".
            return Some(OutResponse::Line {
                id,
                payload: handle_set_bot(tail, bots, shutdown).await,
            });
        }
        "DEL_BOT" => {
            return Some(OutResponse::Line {
                id,
                payload: handle_del_bot(tail, bots, shutdown).await,
            });
        }
        _ => {}
    }

    // Bot-scoped commands: <bot_id> <subcmd> <args>
    let bot_id = match head.parse() {
        Ok(id) => id,
        Err(_) => {
            return Some(OutResponse::Line {
                id,
                payload: ERR_INVALID_BOT_ID.into(),
            });
        }
    };

    // Commands are uppercase on the wire; no case-normalising allocation.
    let (subcmd, args) = split_token(tail).unwrap_or((tail, ""));

    // SET_CONFIG/WATCHED take the bot lock before lookup so a slow token-change
    // spawn cannot make their changes vanish with the replaced instance.
    // BLOCKING_GET_EVENT takes no lock: a long wait would stall SET_BOT/DEL_BOT.
    let config_lock = matches!(subcmd, "SET_CONFIG" | "WATCHED").then(|| bot_lock(bot_id));
    let _bot_guard = match &config_lock {
        Some(lock) => Some(lock.lock().await),
        None => None,
    };

    // Drop the map guard before any await: holding it across a block would
    // deadlock a concurrent DEL_BOT/SET_BOT on that shard.
    let Some(bot) = bots.get(&bot_id).map(|entry| Arc::clone(entry.value())) else {
        // No bot in the map. For read commands, a held lock means a SET_BOT /
        // restore is mid-spawn — tell the client to retry rather than "not
        // found" (which would make it re-issue SET_BOT and race that spawn).
        // Config commands hold the lock themselves, so try_lock() would only
        // see our own guard — for them, a missing bot is genuinely not found.
        let loading = config_lock.is_none() && bot_lock(bot_id).try_lock().is_err();
        return Some(OutResponse::Line {
            id,
            payload: if loading {
                ERR_BOT_LOADING
            } else {
                ERR_BOT_NOT_FOUND
            }
            .into(),
        });
    };

    let response = match subcmd {
        "GET_EVENT" => match bot.queue.try_pop() {
            Some((event, priority)) => {
                #[cfg(feature = "metrics")]
                METRICS.inc_delivered(priority);
                #[cfg(not(feature = "metrics"))]
                let _ = priority;
                return Some(OutResponse::Payload {
                    id,
                    keyword: "EVENT",
                    payload: event,
                });
            }
            None => "EMPTY".into(),
        },
        "BLOCKING_GET_EVENT" => {
            // Optional timeout: `BLOCKING_GET_EVENT [secs]`, 0/absent = block forever.
            let timeout_secs = if args.is_empty() {
                0
            } else {
                match args.parse() {
                    Ok(t) => t,
                    Err(_) => {
                        return Some(OutResponse::Line {
                            id,
                            payload: "ERR usage: BLOCKING_GET_EVENT [timeout_secs]".into(),
                        });
                    }
                }
            };
            // All wake sources share one select so timed and untimed replies
            // cannot drift apart. On cancel/timeout, pass the Notify permit on
            // so a dropped pop cannot strand events for other waiters.
            enum WaitOutcome {
                Popped(Option<(String, Priority)>),
                Cancelled,
                Timeout,
            }
            let outcome = tokio::select! {
                biased; // a completed pop must win over a simultaneous cancel
                e = bot.queue.pop() => WaitOutcome::Popped(e),
                _ = disconnect.cancelled() => WaitOutcome::Cancelled,
                _ = shutdown.cancelled() => WaitOutcome::Cancelled,
                // Disabled when timeout_secs == 0: block indefinitely.
                _ = tokio::time::sleep(Duration::from_secs(timeout_secs)), if timeout_secs > 0 => {
                    WaitOutcome::Timeout
                }
            };
            match outcome {
                WaitOutcome::Popped(Some((event, priority))) => {
                    #[cfg(feature = "metrics")]
                    METRICS.inc_delivered(priority);
                    #[cfg(not(feature = "metrics"))]
                    let _ = priority;
                    return Some(OutResponse::Payload {
                        id,
                        keyword: "EVENT",
                        payload: event,
                    });
                }
                WaitOutcome::Popped(None) => {
                    // A closed queue means the bot is deleted and producers are gone.
                    return Some(OutResponse::Line {
                        id,
                        payload: ERR_BOT_NOT_FOUND.into(),
                    });
                }
                WaitOutcome::Timeout => {
                    bot.queue.wake_one();
                    return Some(OutResponse::Line {
                        id,
                        payload: "TIMEOUT".into(),
                    });
                }
                WaitOutcome::Cancelled => {
                    bot.queue.wake_one();
                    return None;
                }
            }
        }
        "SET_CONFIG" => {
            if shutdown.is_cancelled() {
                return Some(OutResponse::Line {
                    id,
                    payload: "ERR shutting down; config not applied".into(),
                });
            }
            match serde_json::from_str::<SocketConfig>(args) {
                Ok(SocketConfig {
                    events,
                    event_config,
                    intents,
                    presence: requested,
                    auto_resharding,
                }) => {
                    let base = bot.config.as_socket_config();
                    let current_intents = bot.config.intents();
                    let current_raw = bot.config.presence_json();
                    let new_intents = intents.unwrap_or(current_intents);
                    let (presence, presence_changed) = merged_presence(&requested, &current_raw);
                    let merged = SocketConfig {
                        events: events.or(base.events),
                        event_config: event_config.or(base.event_config),
                        intents: Some(new_intents),
                        presence: Some(presence),
                        auto_resharding: auto_resharding.or(base.auto_resharding),
                    };
                    if new_intents != current_intents || presence_changed {
                        // events/event_config are runtime fields — apply
                        // them now so a later command during the (slow) swap
                        // cannot be reverted when it commits.
                        bot.config.update_runtime_from_socket(&merged);
                        bot.mark_state_changed();
                        // Intents/presence are identify-time fields — a live
                        // config write alone would leave Discord using the old
                        // values until the next restart.
                        bot.start_swap(bot.token.clone(), merged.into_ws_config())
                            .await;
                    } else {
                        bot.config.update_from_socket(&merged);
                        bot.mark_state_changed();
                    }
                    OK_REPLY.into()
                }
                Err(e) => format!("ERR invalid config: {e}").into(),
            }
        }
        "GET_CONFIG" => {
            let json = bot.config.to_socket_json();
            format!("CONFIG {json}").into()
        }
        "WATCHED" => {
            if shutdown.is_cancelled() {
                return Some(OutResponse::Line {
                    id,
                    payload: "ERR shutting down; cache not cleared".into(),
                });
            }
            // Top-level `WATCHED RESET` clears every filter kind and the
            // persisted snapshot. Checked before per-kind parsing so RESET is
            // not mistaken for an unknown kind token.
            let (first, rest) = split_token(args).unwrap_or(("", ""));
            if first == "RESET" {
                bot.config.reset_all_watched(bot.bot_id);
                let outcome = save_config_watched(bot.bot_id, Arc::clone(&bot.config)).await;
                if outcome.is_failure() {
                    bot.mark_state_changed();
                }
                return Some(OutResponse::Line {
                    id,
                    payload: OK_REPLY.into(),
                });
            }
            // `<kind> <action> <args>`: kind is MESSAGE_CHANNELS or CHANNELS.
            let kind = match first {
                "MESSAGE_CHANNELS" => Some(FilterKind::MessageChannels),
                "CHANNELS" => Some(FilterKind::Channels),
                _ => None,
            };
            let Some(kind) = kind else {
                return Some(OutResponse::Line {
                    id,
                    payload: format!("ERR unknown WATCHED type: {first}").into(),
                });
            };
            let (action, action_args) = split_token(rest).unwrap_or(("", ""));
            let (response, mutated) =
                handle_watched(&bot.config, bot.bot_id, kind, action, action_args);
            if mutated {
                // Per-kind RESET clears memory only; rewrite the shared file
                // now so surviving kinds are not lost to an unclean exit.
                let outcome = save_config_watched(bot.bot_id, Arc::clone(&bot.config)).await;
                if outcome.is_failure() {
                    bot.mark_state_changed();
                }
            }
            response
        }
        "QUEUE_STATS" => {
            let (high, medium, low) = bot.queue.len();
            format!("STATS {{\"high\":{high},\"medium\":{medium},\"low\":{low}}}").into()
        }
        _ => format!("ERR unknown command: {subcmd}").into(),
    };

    Some(OutResponse::Line {
        id,
        payload: response,
    })
}

async fn handle_set_bot(
    payload: &str,
    bots: &BotMap,
    shutdown: &CancellationToken,
) -> Cow<'static, str> {
    // `<bot_id> <token> <config_json>`: normalise whitespace between the first
    // two tokens, then take the REST verbatim (leading whitespace trimmed) so
    // spaces inside the JSON blob are preserved exactly.
    let (bot_id_str, rest) = match split_token(payload) {
        Some(parts) => parts,
        None => return ERR_INVALID_BOT_ID.into(),
    };
    let bot_id = match bot_id_str.parse() {
        Ok(id) => id,
        Err(_) => return ERR_INVALID_BOT_ID.into(),
    };
    let (token, config_json) = split_token(rest).unwrap_or(("", ""));
    let token = token.to_string();

    let incoming_cfg: SocketConfig = if config_json.is_empty() {
        SocketConfig::default()
    } else {
        match serde_json::from_str::<SocketConfig>(config_json) {
            Ok(cfg) => cfg,
            Err(e) => return format!("ERR invalid config: {e}").into(),
        }
    };

    // Serialize with concurrent SET_BOT/DEL_BOT for this id. The bots map
    // guard must still be dropped before awaits (DashMap guards aren't Send),
    // so a per-bot mutex provides the atomicity the check-then-act needs.
    let lock = bot_lock(bot_id);
    let _guard = lock.lock().await;

    // All map mutations take this same per-bot lock, so the entry cannot change
    // while we hold `_guard`. Grab the Arc once and reuse it below.
    let old = bots.get(&bot_id).map(|entry| Arc::clone(entry.value()));

    if let Some(existing) = &old {
        let existing_config = &existing.config;
        let base = existing_config.as_socket_config();
        // Merge partial updates over the current config so omitted fields
        // (especially intents/presence) are not silently reset to defaults.
        // Move fields; this block always returns, so the else branch below
        // still owns `incoming_cfg` intact.
        let SocketConfig {
            events,
            event_config,
            intents,
            presence: requested,
            auto_resharding,
        } = incoming_cfg;
        let mut incoming = SocketConfig {
            events: events.or(base.events),
            event_config: event_config.or(base.event_config),
            intents: intents.or(base.intents),
            presence: base.presence,
            auto_resharding: auto_resharding.or(base.auto_resharding),
        };
        let existing_intents = existing_config.intents();
        let current_raw = existing_config.presence_json();
        let (presence, presence_changed) = merged_presence(&requested, &current_raw);
        incoming.presence = Some(presence);
        let config_changed = existing_intents != incoming.intents.unwrap_or(0) || presence_changed;

        if existing.token != token {
            info!(bot_id = bot_id, "Token changed, hard restarting bot");
            // New tokens invalidate old sessions; spawn_with_queue discards
            // them because the reused queue already holds live state.

            // Pass the old queue into spawn so new producers and parked
            // waiters share it; reassigning after spawn orphans the waiters.
            let config = incoming.into_ws_config();
            // Spawned INACTIVE: the old shards are still dispatching into this
            // shared queue until hand_off_dispatch below. Active-at-spawn would
            // double-deliver every event during the gateway fetch / identify.
            let new_bot = BotInstance::spawn_with_queue(
                bot_id,
                token.clone(),
                config,
                Arc::clone(&existing.queue),
                false,
                shutdown.clone(),
            )
            .await;
            let new_bot = match new_bot {
                Ok(bot) => bot,
                Err(e) => return format!("ERR failed to create bot: {e}").into(),
            };

            if shutdown.is_cancelled() {
                // Shutdown may snapshot the map during the gateway fetch;
                // inserting now would restore config without sessions on boot.
                new_bot.abort().await;
                // The old token stays live; report the command as unapplied.
                return ERR_SHUTDOWN_SET_BOT.into();
            }

            // Watched channels are token-independent config and must
            // survive the hard restart just like intents/events.
            for kind in FilterKind::ALL {
                new_bot.config.copy_watched_from_for(kind, &existing.config);
            }
            let new_bot = Arc::new(new_bot);
            // Swap the map entry before abort: a slow abort must not expose
            // concurrent consumers to "bot not found".
            bots.insert(bot_id, Arc::clone(&new_bot));
            // Atomically quiesce the old shards and activate the replacements.
            // Both lock guards are taken before either flag flips, so there is
            // no await between the two steps and no duplicate-dispatch window.
            BotInstance::hand_off_dispatch(&existing.client, &new_bot.client).await;
            existing.abort().await;
            if shutdown.is_cancelled() {
                // A slow abort lets main snapshot and save new_bot;
                // consume_snapshot() would delete those fresh files.
                return ERR_SHUTDOWN_SET_BOT.into();
            }
            // Persist the new token/config immediately so a crash before the
            // next shutdown does not resurrect the old one.
            let ok_cfg = save_config(bot_id, token.clone(), Arc::clone(&new_bot.config)).await;
            let ok_watched = save_config_watched(bot_id, Arc::clone(&new_bot.config)).await;
            if ok_cfg.is_failure() || ok_watched.is_failure() {
                new_bot.mark_state_changed(); // hourly saver retries
            }
            if shutdown.is_cancelled() {
                // A slow save can outlast the drain; consuming here would
                // delete the sessions and events main just saved.
                return ERR_SHUTDOWN_SET_BOT.into();
            }
            new_bot.consume_snapshot(shutdown).await;
            return OK_REPLY.into();
        }

        if config_changed {
            info!(
                bot_id = bot_id,
                "Intents/presence changed, soft restarting bot in background"
            );
            // Runtime fields take effect immediately; the slow swap only
            // owns intents/presence and must not revert them on commit.
            existing.config.update_runtime_from_socket(&incoming);
            existing.mark_state_changed();
            // swap_config applies the config and swaps shards; it can take
            // minutes, so never block the command processor on it.
            existing
                .start_swap(token.clone(), incoming.into_ws_config())
                .await;
        } else {
            // These runtime fields need no shard swap but must still be persisted — flag dirty like SET_CONFIG does.
            existing.config.update_from_socket(&incoming);
            existing.mark_state_changed();
        }
        return OK_REPLY.into();
    }

    match BotInstance::spawn(
        bot_id,
        token.clone(),
        incoming_cfg.into_ws_config(),
        shutdown.clone(),
    )
    .await
    {
        Ok(bot) => {
            if shutdown.is_cancelled() {
                // Like the token-change path, a config written after the
                // drain would outlive an unsaved bot.
                bot.abort().await;
                // The bot stays out of the map; report the command as unapplied.
                return ERR_SHUTDOWN_SET_BOT.into();
            }
            // Insert before the slow saves so a SIGTERM snapshot cannot
            // restore config without sessions.
            let bot = Arc::new(bot);
            bots.insert(bot_id, Arc::clone(&bot));
            bot.consume_snapshot(shutdown).await;
            // Persist immediately: otherwise a crash right after SET_BOT loses
            // the bot entirely because there is no config_<id>.json to restore.
            let ok_cfg = save_config(bot_id, token.clone(), Arc::clone(&bot.config)).await;
            let ok_watched = save_config_watched(bot_id, Arc::clone(&bot.config)).await;
            if ok_cfg.is_failure() || ok_watched.is_failure() {
                bot.mark_state_changed();
            }
            OK_REPLY.into()
        }
        Err(e) => format!("ERR failed to create bot: {e}").into(),
    }
}

async fn handle_del_bot(
    payload: &str,
    bots: &BotMap,
    shutdown: &CancellationToken,
) -> Cow<'static, str> {
    // Once shutdown starts, deleting cache files can race a snapshot and
    // resurrect the bot on the next boot.
    if shutdown.is_cancelled() {
        return "ERR shutting down; bot not deleted".into();
    }
    let bot_id = match split_token(payload).map(|(id, _)| id.parse()) {
        Some(Ok(id)) => id,
        _ => return ERR_INVALID_BOT_ID.into(),
    };

    // Same per-bot serialization as SET_BOT, so a DEL_BOT cannot interleave
    // with a spawn and be undone by a later insert (or vice versa).
    let lock = bot_lock(bot_id);
    let _guard = lock.lock().await;

    match bots.remove(&bot_id) {
        Some((_, bot)) => {
            // Mark deleted before abort so a concurrent save cannot rewrite
            // the files DEL_BOT is about to unlink.
            bot.deleted.store(true, std::sync::atomic::Ordering::SeqCst);
            // Close the queue so parked consumers wake; with no producers,
            // a client with no timeout would wait forever.
            bot.queue.close();
            bot.abort().await;
            // Always unlink, including on SIGTERM, so a deleted bot is not
            // restored on boot. Report a failed unlink instead of claiming OK.
            if clear_all(bot_id).is_failure() {
                ERR_CACHE_CLEAR.into()
            } else {
                OK_REPLY.into()
            }
        }
        None => ERR_BOT_NOT_FOUND.into(),
    }
}

/// Returns `(response, mutated)`; the caller flags watched filters dirty on mutation.
fn handle_watched(
    config: &WsConfig,
    _bot_id: u64,
    kind: FilterKind,
    action: &str,
    args: &str,
) -> (Cow<'static, str>, bool) {
    let kind_name = match kind {
        FilterKind::MessageChannels => "MESSAGE_CHANNELS",
        FilterKind::Channels => "CHANNELS",
    };
    match action {
        "SET" => {
            let Some((guild_str, ch_str)) = split_token(args) else {
                return (
                    format!("ERR usage: WATCHED {kind_name} SET <guild_id> <ch1,ch2,...>").into(),
                    false,
                );
            };
            let Ok(guild_id) = guild_str.parse() else {
                return ("ERR invalid guild_id".into(), false);
            };
            if ch_str.trim().is_empty() {
                return ("ERR no valid channel_ids".into(), false);
            }
            let mut channels = Vec::new();
            for s in ch_str.split(',') {
                match s.trim().parse::<u64>() {
                    Ok(id) => channels.push(id),
                    Err(_) => return ("ERR invalid channel_id".into(), false),
                }
            }
            config.set_watched_for(kind, guild_id, channels);
            (OK_REPLY.into(), true)
        }
        "DEL" => {
            let Ok(guild_id) = args.parse() else {
                return ("ERR invalid guild_id".into(), false);
            };
            config.del_guild_for(kind, guild_id);
            (OK_REPLY.into(), true)
        }
        "RESET" => {
            if kind == FilterKind::MessageChannels {
                config.reset_message_channels();
            } else {
                config.reset_watched_for(kind);
            }
            (OK_REPLY.into(), true)
        }
        _ => (
            format!("ERR unknown WATCHED {kind_name} action: {action}").into(),
            false,
        ),
    }
}

/// Not an `async fn`: tokio registers signal listeners when `signal()` is
/// called, not when the future is polled, so a signal cannot be lost before
/// main polls.
pub fn shutdown_signal() -> impl std::future::Future<Output = ()> {
    #[cfg(windows)]
    {
        async { tokio::signal::ctrl_c().await.expect("failed") }
    }
    #[cfg(unix)]
    {
        use tokio::signal::unix::{SignalKind, signal};
        let mut sigint = signal(SignalKind::interrupt()).expect("sigint");
        let mut sigterm = signal(SignalKind::terminate()).expect("sigterm");
        // SIGHUP is commonly used by supervisors for reload/rotate; treat it
        // as a graceful shutdown instead of letting the default handler kill
        // in-flight work.
        let mut sighup = signal(SignalKind::hangup()).expect("sighup");
        async move {
            tokio::select! {
                _ = sigint.recv() => {},
                _ = sigterm.recv() => {},
                _ = sighup.recv() => {}
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{
        BotMap, OutResponse, handle_connection, handle_watched, merged_presence, process_command,
        split_token,
    };
    use crate::config::{FilterKind, SocketConfig, WsConfig, presence_value_to_string};
    use std::sync::Arc;
    use std::time::Duration;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio_util::sync::CancellationToken;

    fn reply_text(response: OutResponse) -> String {
        match response {
            OutResponse::Line { id, payload } => format!("{id} {payload}\n"),
            OutResponse::Payload {
                id,
                keyword,
                payload,
            } => format!("{id} {keyword} {payload}\n"),
        }
    }

    async fn run_command(line: &str, bots: &BotMap) -> Option<OutResponse> {
        process_command(
            line,
            bots,
            &CancellationToken::new(),
            &CancellationToken::new(),
        )
        .await
    }

    /// Send `input`, half-close the client, run one connection, return every
    /// reply. The caller controls `shutdown` so a cancelled-server case can be
    /// distinguished from an ordinary client EOF.
    async fn round_trip(input: &[u8], shutdown: CancellationToken) -> String {
        let (mut client, server) = tokio::io::duplex(128 * 1024);
        client.write_all(input).await.unwrap();
        client.shutdown().await.unwrap(); // half-close: reader sees EOF
        let server_task = tokio::spawn(handle_connection(
            server,
            Arc::new(BotMap::default()),
            shutdown,
        ));
        let mut replies = String::new();
        tokio::time::timeout(Duration::from_secs(5), client.read_to_string(&mut replies))
            .await
            .expect("timed out waiting for replies")
            .unwrap();
        server_task.await.unwrap().unwrap();
        replies
    }

    /// Connection framing: buffered replies survive both client EOF and server
    /// shutdown, and blank/whitespace lines are keepalives.
    #[tokio::test]
    async fn connection_framing_pipelining_eof_and_keepalives() {
        // --- 3 pipelined PINGs after EOF all replied ---
        // A half-closed client must still receive replies for every command
        // that was already buffered in the command channel.
        // The reader cancels the connection-local `disconnect` on EOF; the server
        // `shutdown` token stays live, exactly as during an ordinary half-close.
        assert_eq!(
            round_trip(b"1 PING\n2 PING\n3 PING\n", CancellationToken::new()).await,
            "1 PONG\n2 PONG\n3 PONG\n"
        );

        // --- replies when the server shutdown was cancelled BEFORE spawn ---
        // A real server shutdown must not discard commands already buffered for
        // a connection. Only SET_BOT/DEL_BOT consult `shutdown` (post-abort);
        // ordinary commands still get their replies while listeners drain.
        let shutdown = CancellationToken::new();
        shutdown.cancel();
        assert_eq!(
            round_trip(b"20 PING\n21 PING\n", shutdown).await,
            "20 PONG\n21 PONG\n"
        );

        // --- blank/whitespace lines are ignored (keepalives) ---
        assert_eq!(
            round_trip(b"\n1 PING\n\n    \n2 PING\n", CancellationToken::new()).await,
            "1 PONG\n2 PONG\n"
        );
    }

    #[test]
    fn presence_resolution_handles_set_clear_keep_and_malformed() {
        let raw = r#"{"activities":[],"afk":false,"since":null,"status":"dnd"}"#.to_string();
        let current = Some(raw.clone());

        // Absent, malformed, and unchanged values keep the current presence.
        assert_eq!(
            merged_presence(&None, &current),
            (super::presence_value(current.clone()), false)
        );
        // The keep case returns Null unchanged when nothing is set, without
        // needing to normalize a current value that does not exist.
        assert_eq!(
            merged_presence(&None, &None),
            (serde_json::Value::Null, false)
        );
        assert_eq!(
            merged_presence(&Some(serde_json::Value::String("not json".into())), &None),
            (serde_json::Value::Null, false)
        );
        assert_eq!(
            merged_presence(
                &Some(serde_json::Value::String("not json".into())),
                &current
            ),
            (super::presence_value(current.clone()), false)
        );
        assert_eq!(
            merged_presence(&Some(serde_json::Value::String(raw.clone())), &current),
            (super::presence_value(current.clone()), false)
        );

        // Explicit null clears an existing presence, but is a no-op when none is set.
        assert_eq!(
            merged_presence(&Some(serde_json::Value::Null), &current),
            (serde_json::Value::Null, true)
        );
        assert_eq!(
            merged_presence(&Some(serde_json::Value::Null), &None),
            (serde_json::Value::Null, false)
        );

        // A real change reports `true` and returns the new value.
        let changed = r#"{"activities":[],"afk":false,"since":null,"status":"online"}"#;
        let (value, did_change) = merged_presence(
            &Some(serde_json::Value::String(changed.to_string())),
            &current,
        );
        assert!(did_change);
        assert_eq!(
            value,
            super::presence_value(super::normalized_presence(Some(changed)))
        );

        // An object-form presence value (not an escaped JSON string) is also
        // accepted: presence_value_to_string serializes it before parsing.
        let object = serde_json::json!({
            "activities": [], "afk": false, "since": null, "status": "online"
        });
        let object_string = presence_value_to_string(&object).unwrap();
        let (value, did_change) = merged_presence(&Some(object), &current);
        assert!(did_change);
        assert_eq!(
            value,
            super::presence_value(super::normalized_presence(Some(&object_string)))
        );
    }

    #[tokio::test]
    async fn command_protocol_and_tokenization() {
        let bots = BotMap::default();

        // --- split_token: spaces/tabs normalized, JSON blobs preserved ---
        assert_eq!(split_token("  a  b  c  "), Some(("a", "b  c  ")));
        assert_eq!(split_token("a\tb\tc"), Some(("a", "b\tc")));
        assert_eq!(split_token("a  \t b"), Some(("a", "b")));
        assert_eq!(split_token("a"), Some(("a", "")));
        assert_eq!(split_token("   "), None);

        // Walk a SET_CONFIG line exactly like process_command does: the JSON
        // blob keeps every internal space so serde_json still parses it.
        let json = "{ \"events\" : [\"MESSAGE_CREATE\"], \"intents\" : 513 }";
        let line = format!("7  5  SET_CONFIG   {json}");
        let (_id, rest) = split_token(&line).unwrap();
        let (_bot_id, rest) = split_token(rest).unwrap();
        let (subcmd, args) = split_token(rest).unwrap();
        assert_eq!(subcmd, "SET_CONFIG");
        assert_eq!(args, json);
        let cfg: SocketConfig = serde_json::from_str(args).unwrap();
        assert_eq!(cfg.events, Some(serde_json::json!(["MESSAGE_CREATE"])));
        assert_eq!(cfg.intents, Some(513));

        // --- canonical replies: PING (global) / LIST_BOTS / unknown ---
        assert_eq!(
            run_command("1 PING", &bots)
                .await
                .map(reply_text)
                .as_deref(),
            Some("1 PONG\n")
        );
        assert_eq!(
            run_command("3 LIST_BOTS", &bots)
                .await
                .map(reply_text)
                .as_deref(),
            Some("3 BOTS []\n") // no bots registered
        );
        assert_eq!(
            run_command("2 5 FROB", &bots)
                .await
                .map(reply_text)
                .as_deref(),
            Some("2 ERR bot not found\n")
        );
        // Bare PING is global; with extra tokens it falls through to the
        // bot-scoped parse, where "PING" is not a valid bot id.
        assert_eq!(
            run_command("1 PING extra", &bots)
                .await
                .map(reply_text)
                .as_deref(),
            Some("1 ERR invalid bot_id\n")
        );

        // --- malformed frames: missing/non-numeric id, invalid bot_id ---
        assert_eq!(
            run_command("   ", &bots).await.map(reply_text).as_deref(),
            Some("0 ERR missing correlation id\n")
        );
        assert_eq!(
            run_command("abc 5 PING", &bots)
                .await
                .map(reply_text)
                .as_deref(),
            Some("0 ERR missing correlation id\n")
        );
        // A correlation id with no following token has no bot id to parse;
        // the reply still echoes the valid id.
        assert_eq!(
            run_command("1", &bots).await.map(reply_text).as_deref(),
            Some("1 ERR missing bot_id\n")
        );
        assert_eq!(
            run_command("4 SET_BOT abc tok {}", &bots)
                .await
                .map(reply_text)
                .as_deref(),
            Some("4 ERR invalid bot_id\n")
        );
        assert_eq!(
            run_command("9 abc PING", &bots)
                .await
                .map(reply_text)
                .as_deref(),
            Some("9 ERR invalid bot_id\n") // non-numeric bot_id, bot-scoped command
        );

        // --- whitespace between command tokens is normalized ---
        // Bot-scoped commands: double spaces and tabs between every token.
        // QUEUE_STATS is bot-scoped (PING is global) and errors on a missing bot,
        // which still exercises the tokenizer end to end.
        assert_eq!(
            run_command("1  5  QUEUE_STATS", &bots)
                .await
                .map(reply_text)
                .as_deref(),
            Some("1 ERR bot not found\n")
        );
        assert_eq!(
            run_command("2\t5\tQUEUE_STATS", &bots)
                .await
                .map(reply_text)
                .as_deref(),
            Some("2 ERR bot not found\n")
        );
        assert_eq!(
            run_command("  3 \t 5 \t\t QUEUE_STATS", &bots)
                .await
                .map(reply_text)
                .as_deref(),
            Some("3 ERR bot not found\n")
        );

        // Global commands use the same tokenizer.
        assert_eq!(
            run_command("4  LIST_BOTS", &bots)
                .await
                .map(reply_text)
                .as_deref(),
            Some("4 BOTS []\n")
        );
        assert_eq!(
            run_command("5\tDEL_BOT", &bots)
                .await
                .map(reply_text)
                .as_deref(),
            Some("5 ERR invalid bot_id\n")
        );
        // SET_BOT with runs of whitespace between id/token/JSON; the invalid
        // id short-circuits before any spawn.
        assert_eq!(
            run_command("6  SET_BOT  abc   tok   {\"events\" : []}", &bots)
                .await
                .map(reply_text)
                .as_deref(),
            Some("6 ERR invalid bot_id\n")
        );
    }

    #[test]
    fn split_token_ascii_whitespace_variants() {
        // Spaces, tabs, and CRLF are all ASCII whitespace separators.
        assert_eq!(
            split_token(" \t\r\nalpha\tbeta\r\n"),
            Some(("alpha", "beta\r\n"))
        );
        assert_eq!(split_token("alpha\r\nbeta"), Some(("alpha", "beta")));
        assert_eq!(
            split_token("  alpha  \t  beta  "),
            Some(("alpha", "beta  "))
        );
        // U+00A0 is NOT ASCII whitespace, so it stays part of the token.
        assert_eq!(
            split_token("\u{a0}alpha\tbeta"),
            Some(("\u{a0}alpha", "beta"))
        );
        assert_eq!(
            split_token("alpha\u{a0}beta"),
            Some(("alpha\u{a0}beta", ""))
        );
        assert_eq!(split_token("\u{a0}"), Some(("\u{a0}", "")));
        assert_eq!(split_token(" \t\r\n"), None);
    }

    #[test]
    fn bot_lock_reuses_live_lock_and_replaces_dead_weak() {
        // Ids isolated from other tests so a concurrent prune cannot interfere.
        let a = super::bot_lock(9_000_001);
        let b = super::bot_lock(9_000_001);
        assert!(Arc::ptr_eq(&a, &b)); // cache hit returns the same Arc
        drop(a);
        drop(b);
        // Only a dead Weak remains; the next call must install a fresh lock.
        let c = super::bot_lock(9_000_001);
        let d = super::bot_lock(9_000_001);
        assert!(Arc::ptr_eq(&c, &d));
    }

    /// A pre-cancelled server shutdown must never produce an "OK" reply from
    /// the state-changing commands, and must leave the bot map untouched.
    ///
    /// Reaching the exact post-spawn / post-remove shutdown-race branches needs
    /// a live `BotInstance`: `BotInstance::spawn` fetches gateway info over the
    /// network (hardcoded Discord URL) and its fields are private to bot.rs, so
    /// it is impractical to construct one here — the existing
    /// `watched_top_level_reset_form` test documents the same limitation. The
    /// runtime checks below cover every path reachable without a live bot.
    #[tokio::test]
    async fn pre_cancelled_shutdown_never_replies_ok() {
        let bots = BotMap::default();
        let shutdown = CancellationToken::new();
        shutdown.cancel();
        let disconnect = CancellationToken::new();

        // DEL_BOT is rejected at entry once shutdown starts: no deletion, no
        // cache clear, and never an OK reply that would hide a post-snapshot
        // mutation racing a concurrent save_state().
        let text = reply_text(
            process_command("1 DEL_BOT 42", &bots, &shutdown, &disconnect)
                .await
                .unwrap(),
        );
        assert_ne!(text, "1 OK\n");
        assert_eq!(text, "1 ERR shutting down; bot not deleted\n");
        assert!(bots.is_empty());

        // SET_BOT validation short-circuits BEFORE any spawn/network call, so
        // these are deterministic even with shutdown pre-cancelled. None may
        // claim success, and none may insert into the map.
        for (line, expected) in [
            ("2 SET_BOT abc tok {}", "2 ERR invalid bot_id\n"),
            ("3 SET_BOT 42 tok not-json", "3 ERR invalid config: "),
        ] {
            let text = reply_text(
                process_command(line, &bots, &shutdown, &disconnect)
                    .await
                    .unwrap(),
            );
            assert!(text.starts_with(expected), "unexpected reply: {text}");
            assert!(!text.contains(" OK\n"));
            assert!(bots.is_empty());
        }
    }

    /// `WATCHED RESET` is recognized as the top-level form (checked before
    /// kind parsing). With no bot registered it reports "bot not found" — this
    /// exercises the detection path without a gateway-backed BotInstance. A
    /// full success-path test would need a live bot: BotInstance::spawn fetches
    /// gateway info over the network and its fields are private to bot.rs, so
    /// it is impractical to construct one here.
    #[tokio::test]
    async fn watched_top_level_reset_form() {
        let bots = BotMap::default();
        assert_eq!(
            run_command("1 5 WATCHED RESET", &bots)
                .await
                .map(reply_text)
                .as_deref(),
            Some("1 ERR bot not found\n")
        );
        // Without top-level detection RESET would fall through to kind parsing.
        assert_eq!(
            run_command("2 5 WATCHED BOGUS RESET", &bots)
                .await
                .map(reply_text)
                .as_deref(),
            Some("2 ERR bot not found\n")
        );
    }

    #[test]
    fn watched_channels_command_actions() {
        // --- SET then DEL ---
        let cfg = WsConfig::new();
        assert_eq!(
            handle_watched(&cfg, 0, FilterKind::MessageChannels, "SET", "456 789,101"),
            ("OK".into(), true)
        );
        assert!(
            cfg.watched_snapshot_for(FilterKind::MessageChannels)
                .get(&456)
                .is_some_and(|v| v.contains(&789))
        );
        assert_eq!(
            handle_watched(&cfg, 0, FilterKind::MessageChannels, "DEL", "456"),
            ("OK".into(), true)
        );
        assert!(
            cfg.watched_snapshot_for(FilterKind::MessageChannels)
                .is_empty()
        );

        // --- SET tolerates spaces around individual channel IDs ---
        let cfg = WsConfig::new();
        assert_eq!(
            handle_watched(
                &cfg,
                0,
                FilterKind::MessageChannels,
                "SET",
                "456   789 , 101"
            ),
            ("OK".into(), true)
        );
        assert_eq!(
            cfg.watched_snapshot_for(FilterKind::MessageChannels)
                .get(&456),
            Some(&vec![101, 789])
        );

        // --- a lone 0 is the block-all sentinel for a guild ---
        let cfg = WsConfig::new();
        assert_eq!(
            handle_watched(&cfg, 0, FilterKind::MessageChannels, "SET", "456 0"),
            ("OK".into(), true)
        );
        assert_eq!(
            cfg.watched_snapshot_for(FilterKind::MessageChannels)
                .get(&456),
            Some(&vec![])
        );

        // --- CHANNELS kind drives the separate parent_id channel filter ---
        let cfg = WsConfig::new();
        assert_eq!(
            handle_watched(&cfg, 0, FilterKind::Channels, "SET", "777 888,999"),
            ("OK".into(), true)
        );
        let snapshot = cfg.watched_snapshot_for(FilterKind::Channels);
        assert_eq!(snapshot.len(), 1);
        let mut channels = snapshot.get(&777).unwrap().clone();
        channels.sort_unstable();
        assert_eq!(channels, vec![888, 999]);
        // The message-channel filter is a different registry and stays empty.
        assert!(
            cfg.watched_snapshot_for(FilterKind::MessageChannels)
                .is_empty()
        );

        // --- RESET clears every guild ---
        let cfg = WsConfig::new();
        assert_eq!(
            handle_watched(&cfg, 0, FilterKind::MessageChannels, "SET", "456 789,101"),
            ("OK".into(), true)
        );
        assert_eq!(
            handle_watched(&cfg, 0, FilterKind::MessageChannels, "SET", "999 0"),
            ("OK".into(), true)
        );
        assert_eq!(
            handle_watched(&cfg, 0, FilterKind::MessageChannels, "RESET", ""),
            ("OK".into(), true)
        );
        assert!(
            cfg.watched_snapshot_for(FilterKind::MessageChannels)
                .is_empty()
        );

        // --- usage errors + unknown action ---
        let cfg = WsConfig::new();
        assert!(
            handle_watched(&cfg, 0, FilterKind::MessageChannels, "SET", "456")
                .0
                .starts_with("ERR")
        );
        assert!(
            handle_watched(&cfg, 0, FilterKind::MessageChannels, "BOGUS", "")
                .0
                .starts_with("ERR")
        );
    }
}
