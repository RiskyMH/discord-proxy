use discord_proxy_ws::bot::BotInstance;
#[cfg(feature = "metrics")]
use discord_proxy_ws::metrics::run_http;
use discord_proxy_ws::session;
use discord_proxy_ws::socket::{self, BotMap};
#[cfg(feature = "mimalloc")]
use mimalloc::MiMalloc;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::oneshot;
use tokio::task::JoinSet;
use tokio_util::sync::CancellationToken;
use tracing::{error, info, warn};

#[cfg(feature = "mimalloc")]
#[global_allocator]
static GLOBAL: MiMalloc = MiMalloc;

/// Max simultaneous cache restores. Each fetch does a TCP+TLS handshake, so
/// restores stay bounded: sequential restores are too slow, unbounded ones
/// stampede Discord's identify budget.
const MAX_CONCURRENT_RESTORES: usize = 12;

async fn restore_all_bots(bots: Arc<BotMap>, cancel: CancellationToken) {
    let mut tasks = JoinSet::new();
    for bot_id in session::list_bot_ids() {
        // A signal fires `cancel` in `run`; do not start any more restores and
        // do not let a finished task insert a bot after the shutdown snapshot.
        if cancel.is_cancelled() {
            break;
        }
        // Bounded concurrency: wait for a slot before spawning the next bot.
        // Cancellation must break this wait immediately so abort_all+join
        // completes and main can snapshot without a child inserting behind it.
        'slot: while tasks.len() >= MAX_CONCURRENT_RESTORES {
            tokio::select! {
                _ = cancel.cancelled() => break 'slot,
                finished = tasks.join_next() => {
                    if finished.is_none() {
                        break 'slot;
                    }
                }
            }
        }
        if cancel.is_cancelled() {
            break;
        }

        let bots = Arc::clone(&bots);
        let cancel = cancel.clone();
        tasks.spawn(async move {
            // Hold the same per-bot lock SET_BOT uses, so a client that sends
            // SET_BOT during restore cannot spawn a duplicate (the socket is
            // listening at this point). The lock is per bot id, so
            // different bots restore concurrently without contending.
            let lock = socket::bot_lock(bot_id);
            let _guard = lock.lock().await;
            // Re-check under the lock: a SET_BOT may have won, or a signal may
            // have arrived while waiting for the lock.
            if cancel.is_cancelled() || bots.contains_key(&bot_id) {
                return;
            }
            match session::load_config(bot_id).await {
                Some((token, cfg)) => {
                    let config = cfg.into_ws_config();
                    let watched = session::load_watched(bot_id).await;
                    for kind in discord_proxy_ws::config::FilterKind::ALL {
                        config.restore_watched_for(kind, watched.for_kind(kind));
                    }
                    match BotInstance::spawn(bot_id, token, config, cancel.clone()).await {
                        Ok(bot) => {
                            // The gateway fetch is blocking and may have
                            // completed just as the signal arrived. Never
                            // insert into the map after the shutdown snapshot;
                            // abort the newly spawned bot instead.
                            if cancel.is_cancelled() {
                                bot.abort().await;
                                return;
                            }
                            // Insert first, then consume the one-boot snapshot.
                            // Both operations are synchronous (no await between
                            // them), so no signal can interleave and a SIGKILL in
                            // the gap cannot discard a snapshot for a bot that
                            // never reached the map.
                            let bot = Arc::new(bot);
                            bots.insert(bot_id, Arc::clone(&bot));
                            bot.consume_snapshot(&cancel).await;
                            info!(bot_id = bot_id, "Restored bot from cache");
                        }
                        Err(e) => {
                            warn!(bot_id = bot_id, error = %e, "Failed to restore bot from cache");
                        }
                    }
                }
                None => {
                    warn!(bot_id = bot_id, "No config found for cached bot, skipping");
                }
            }
        });
    }

    // On cancellation, stop in-flight restores rather than waiting on fetches.
    if cancel.is_cancelled() {
        tasks.abort_all();
    }
    while tasks.join_next().await.is_some() {}
}

/// Where the ws proxy listens for client commands, selected by `WS_SOCKET`.
/// A bare port means TCP on `0.0.0.0`; anything else is a Unix socket path.
enum ListenerTarget {
    Unix(String),
    Tcp(std::net::SocketAddr),
}

#[cfg_attr(feature = "multi-thread", tokio::main(flavor = "multi_thread"))]
#[cfg_attr(not(feature = "multi-thread"), tokio::main(flavor = "current_thread"))]
async fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt::init();
    discord_proxy_ws::priority_queue::init_queue_limit();
    rustls::crypto::aws_lc_rs::default_provider()
        .install_default()
        .map_err(|e| anyhow::anyhow!("failed to install rustls provider: {e:?}"))?;

    let socket = std::env::var("WS_SOCKET").map_err(|_| anyhow::anyhow!("Set WS_SOCKET"))?;
    // A bare port selects TCP on all interfaces; anything else is a Unix
    // socket path. There is no separate TCP env var — the two forms coexist
    // behind this single setting.
    let target = if socket.bytes().all(|b| b.is_ascii_digit()) {
        match socket.parse::<u16>() {
            Ok(port) => ListenerTarget::Tcp(std::net::SocketAddr::from(([0, 0, 0, 0], port))),
            Err(_) => ListenerTarget::Unix(socket),
        }
    } else {
        ListenerTarget::Unix(socket)
    };

    // Register the signal before binding or starting restore. The signal
    // stream buffers notifications, so an early signal is not lost during
    // startup. The listener also registers its own handler.
    let signal = socket::shutdown_signal();
    tokio::pin!(signal);

    let bots: Arc<BotMap> = Arc::new(BotMap::default());

    // Start the listener first so the socket exists immediately; restore runs
    // in the background without delaying clients. The listener reports its
    // bind result so a failure is not swallowed by the detached task.
    let (ready_tx, ready_rx) = oneshot::channel();
    let bots_clone = Arc::clone(&bots);
    let server = tokio::spawn(async move {
        match target {
            ListenerTarget::Unix(path) => {
                if let Err(e) = socket::run_unix(path, bots_clone, ready_tx).await {
                    error!(error = %e, "Socket server error");
                }
            }
            ListenerTarget::Tcp(addr) => {
                if let Err(e) = socket::run_tcp(addr, bots_clone, ready_tx).await {
                    error!(error = %e, "TCP server error");
                }
            }
        }
    });

    #[cfg(feature = "metrics")]
    {
        if let Ok(port) = std::env::var("WS_METRICS_PORT")
            && !port.is_empty()
        {
            let port: u16 = port
                .parse()
                .map_err(|_| anyhow::anyhow!("invalid WS_METRICS_PORT: {port:?}"))?;
            let metrics_addr = format!("0.0.0.0:{port}");
            let bots = Arc::clone(&bots);
            tokio::spawn(async move {
                if let Err(e) = run_http(metrics_addr, bots).await {
                    error!(error = %e, "Metrics HTTP server error");
                }
            });
        }
    }

    // Fail fast on a bind error before restoration starts, so main never
    // waits on a signal with no live listener.
    let startup_failure = match ready_rx.await {
        Ok(Ok(())) => None,
        Ok(Err(e)) => Some(format!("listener failed to start: {e}")),
        Err(_) => Some("listener exited before reporting startup".to_owned()),
    };

    if let Some(message) = startup_failure {
        // Abort the failed listener and await briefly so sockets close before
        // the runtime tears down. No commands are in flight at startup, so a
        // hard abort is safe.
        server.abort();
        let _ = tokio::time::timeout(Duration::from_millis(200), async move {
            let _ = server.await;
        })
        .await;
        return Err(anyhow::anyhow!(message));
    }

    // A SIGTERM mid-restore cancels these tasks before any insert, leaving
    // unprocessed snapshots on disk while shutdown saves spawned bots.
    let bots_for_restore = Arc::clone(&bots);
    // Shared with the restore tasks: a signal cancels them before any insert,
    // so no bot can appear in the map after the shutdown snapshot is taken.
    let restore_cancel = CancellationToken::new();
    let restore_token = restore_cancel.child_token();
    let mut restore =
        tokio::spawn(async move { restore_all_bots(bots_for_restore, restore_token).await });
    // The pinned signal buffers any signal delivered during startup.
    tokio::select! {
        _ = &mut signal => {
            // Signal during restore: cancel the driver's token and await the
            // task. Aborting would detach the JoinSet and let a child insert
            // after the shutdown snapshot.
            restore_cancel.cancel();
            let _ = (&mut restore).await;
        }
        _ = &mut restore => {
            // Restore finishing is not a shutdown trigger; keep the pinned
            // signal and wait for the real shutdown signal.
            signal.await;
        }
    }

    // Register the force-exit listener before the drain so a second signal
    // is always observed.
    let force_signal = socket::shutdown_signal();
    tokio::pin!(force_signal);

    // Bound the drain wait: a signal seen only by main leaves `server`
    // undrained and skips saves.
    let _ = tokio::time::timeout(Duration::from_secs(2), server).await;

    info!("Shutting down; press CTRL-C again to abort");
    let save_all = async {
        // Snapshot first so no map read guard is held across the abort/save
        // awaits. Abort+save bots concurrently — a large bot count must not
        // serialize on each bot's resharding lock.
        let snapshot: Vec<Arc<BotInstance>> =
            bots.iter().map(|entry| Arc::clone(entry.value())).collect();
        let mut tasks = tokio::task::JoinSet::new();
        for bot in snapshot {
            tasks.spawn(async move {
                bot.abort().await;
                bot.save_state().await;
            });
        }
        while tasks.join_next().await.is_some() {}
    };
    // A second Ctrl-C/SIGTERM abandons the saves and exits immediately.
    // `shutdown_signal()` stays a pure signal future — the force-exit choice
    // belongs to the caller, not the helper.
    tokio::select! {
        _ = &mut force_signal => {
            warn!("Second shutdown signal; aborting state save");
        }
        _ = save_all => {
            info!("Shutdown complete");
        }
    }

    Ok(())
}
