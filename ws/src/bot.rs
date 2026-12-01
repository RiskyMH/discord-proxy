use crate::config::WsConfig;
use crate::gateway::{make_config, make_config_with_queue, refresh_queue_limits};
use crate::gateway_info::{GatewayInfo, get_gateway_info};
use crate::priority_queue::{Priority, PriorityQueue};
use crate::session::{
    SaveOutcome, SessionData, consume_snapshot, load_events, load_sessions, persistence_enabled,
    save_config, save_config_watched, save_events, save_sessions,
};
use crate::shard::{SessionSlot, ShardClient, spawn_single_shard};
use rustc_hash::FxHashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use tokio_util::sync::CancellationToken;
use tracing::{debug, error, info, warn};
use twilight_gateway::Shard;
use twilight_gateway::queue::InMemoryQueue;

/// A swap refused because Discord's daily identify budget cannot cover a full
/// fresh-identify of the shard set. Retrying cannot help — only more time can —
/// so `start_swap` treats this as non-retryable.
#[derive(Debug)]
struct InsufficientBudgetError {
    remaining: u32,
    need: u32,
}

impl std::fmt::Display for InsufficientBudgetError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "insufficient session start budget (remaining={}, need={}): swap skipped",
            self.remaining, self.need
        )
    }
}

impl std::error::Error for InsufficientBudgetError {}

/// The parts of a freshly-identified replacement shard that has reached READY
/// and is ready to be installed (still inactive until the old shard retires).
struct ReadyShard {
    shard: Arc<tokio::sync::Mutex<Shard>>,
    handle: tokio::task::JoinHandle<()>,
    slot: SessionSlot,
    active: Arc<AtomicBool>,
}

/// Outcome of spawning one replacement shard with bounded READY retries.
enum SpawnReady {
    Ready(ReadyShard),
    /// Teardown observed: no retry and no config commit.
    Cancelled,
    /// The shard never became ready after all attempts (shard id).
    Failed(u32),
    /// Aborted before a fresh IDENTIFY because the shared daily identify
    /// budget cannot cover another session start (shard id). Non-retryable:
    /// only time (a Discord reset) can restore budget.
    OutOfBudget(u32),
}

impl SpawnReady {
    /// `None` = teardown (caller returns Ok); `Err` = no config commit.
    fn unwrap_ready(self, bot_id: u64) -> anyhow::Result<Option<ReadyShard>> {
        match self {
            Self::Ready(shard) => Ok(Some(shard)),
            Self::Cancelled => Ok(None),
            Self::Failed(id) => Err(anyhow::anyhow!(
                "replacement shard {id} never became ready after 2 attempts"
            )),
            Self::OutOfBudget(id) => {
                warn!(
                    bot_id,
                    shard = id,
                    "Swap aborted: identify budget exhausted mid-retry"
                );
                Err(InsufficientBudgetError {
                    remaining: 0,
                    need: 1,
                }
                .into())
            }
        }
    }
}

/// Install a READY shard pair atomically: replace existing slots (retiring the
/// old shards) or push new ones, then activate the replacements only after the
/// old tasks are aborted, so there is no duplicate-dispatch window. Returns
/// `false` on teardown (both new handles are aborted).
async fn install_pair(
    client: &Arc<tokio::sync::Mutex<ShardClient>>,
    cancel: &tokio_util::sync::CancellationToken,
    lo: (usize, ReadyShard),
    hi: (usize, ReadyShard),
) -> bool {
    let (lo_i, lo) = lo;
    let (hi_i, hi) = hi;
    let active_lo = Arc::clone(&lo.active);
    let active_hi = Arc::clone(&hi.active);
    let retired = {
        let mut client = client.lock().await;
        if cancel.is_cancelled() {
            lo.handle.abort();
            hi.handle.abort();
            return false;
        }
        let mut retired = Vec::with_capacity(2);
        for (index, shard) in [(lo_i, lo), (hi_i, hi)] {
            // Reshard installs new high-half slots that do not exist yet.
            if index < client.shards.len() {
                retired.push(client.replace_shard(
                    index,
                    shard.shard,
                    shard.handle,
                    shard.active,
                    shard.slot,
                ));
            } else {
                client.push_shard(shard.shard, shard.handle, shard.active, shard.slot);
            }
        }
        retired
    };
    for (handle, active) in retired {
        ShardClient::retire_shard(handle, active);
    }
    active_lo.store(true, Ordering::SeqCst);
    active_hi.store(true, Ordering::SeqCst);
    true
}

/// Seconds from `now_secs` (unix epoch) until the next `hour:00 UTC`. If that
/// is within `skip_within`, aim one day further out (used at startup so a bot
/// that boots just before the check window does not immediately reshard).
fn secs_until_hour(now_secs: u64, hour: u64, skip_within: Duration) -> Duration {
    const DAY: u64 = 86_400;
    let target = hour * 3600;
    let secs_of_day = now_secs % DAY;
    let mut delta = (target + DAY - secs_of_day) % DAY;
    if delta == 0 {
        delta = DAY; // never fire twice at the exact boundary
    }
    if delta < skip_within.as_secs() {
        delta += DAY;
    }
    Duration::from_secs(delta)
}

/// Fetch gateway info off the runtime thread. The token is cloned into the
/// blocking task so cancellation interrupts its sleep.
async fn fetch_gateway_info(
    token: &str,
    cancel: &CancellationToken,
) -> anyhow::Result<GatewayInfo> {
    let owned = token.to_string();
    let cancel = cancel.clone();
    tokio::task::spawn_blocking(move || get_gateway_info(&owned, &cancel)).await?
}

/// Drop sessions that cannot resume safely: a fingerprint mismatch means stale
/// identify fields, and an implausible `total` would size a huge Vec.
fn resumable_sessions(
    saved: FxHashMap<u32, SessionData>,
    config: &WsConfig,
    recommended_shards: u32,
    bot_id: u64,
) -> FxHashMap<u32, SessionData> {
    // Self-heal config/session skew: only sessions stamped with the current
    // identify fingerprint can RESUME without lying about intents/presence.
    let fp = config.identify_fingerprint();
    let before = saved.len();
    let saved: FxHashMap<u32, SessionData> = saved
        .into_iter()
        .filter(|(_, data)| data.identify_fingerprint != 0 && data.identify_fingerprint == fp)
        .collect();
    if saved.len() < before {
        warn!(
            bot_id = bot_id,
            discarded = before - saved.len(),
            fingerprint = fp,
            "Discarding sessions with stale identify fingerprint; forcing fresh identify"
        );
    }

    // An implausible `total` would allocate for a count the mapping cannot
    // support; 0 is the unknown sentinel and stays.
    let limit = (recommended_shards as f64 * 2.5).ceil() as u32;
    let before = saved.len();
    let saved: FxHashMap<u32, SessionData> = saved
        .into_iter()
        .filter(|(_, data)| data.total == 0 || data.total <= limit)
        .collect();
    if saved.len() < before {
        warn!(
            bot_id = bot_id,
            discarded = before - saved.len(),
            limit = limit,
            "Discarding sessions with implausible shard total; forcing fresh identify"
        );
    }
    saved
}

pub struct BotInstance {
    pub bot_id: u64,
    pub token: String,
    pub client: Arc<tokio::sync::Mutex<ShardClient>>,
    pub queue: Arc<PriorityQueue>,
    pub config: Arc<WsConfig>,
    pub shard_count: Arc<AtomicU32>,
    /// Set by DEL_BOT before abort/clear_all so an in-flight save_state()
    /// refuses to rewrite the deleted bot's cache files.
    pub deleted: Arc<AtomicBool>,
    pub resharding: Arc<tokio::sync::Mutex<()>>,
    reshard_cancel: tokio_util::sync::CancellationToken,
    /// In-flight background swap and its private cancel token. Cancelling the
    /// token (rather than hard-aborting the task) lets the swap clean up any
    /// replacement shard it has spawned but not yet installed.
    swap_handle: tokio::sync::Mutex<
        Option<(
            tokio::task::JoinHandle<()>,
            tokio_util::sync::CancellationToken,
        )>,
    >,
    /// Set by config/channel mutations; the hourly task persists if dirty.
    state_dirty: Arc<AtomicBool>,
    /// Hourly saver task. `abort()` joins it so an in-flight `save_config`
    /// cannot complete AFTER DEL_BOT's `clear_all` and resurrect the bot.
    state_saver: tokio::sync::Mutex<Option<tokio::task::JoinHandle<()>>>,
    /// Serializes every config write for this bot (swap commit, hourly saver,
    /// abort) so a detached swap cannot write state after DEL_BOT's clear_all.
    config_write: Arc<tokio::sync::Mutex<()>>,
    /// The identify-rate queue created at spawn. Every shard batch (cold start,
    /// warm swap, gradual reshard) MUST build its config with a CLONE of this
    /// queue so they all share one runner and respect Discord's
    /// `max_concurrency` instead of each opening its own limiter.
    identify_queue: InMemoryQueue,
}

impl BotInstance {
    pub async fn spawn(
        bot_id: u64,
        token: String,
        config: WsConfig,
        cancel: CancellationToken,
    ) -> anyhow::Result<Self> {
        Self::spawn_inner(bot_id, token, config, None, true, cancel).await
    }

    /// Spawn a replacement bot that SHARES the old bot's queue. Shard tasks
    /// capture the queue `Arc` at spawn time, so it must be passed in here —
    /// reassigning `BotInstance.queue` afterwards would leave producers writing
    /// to an orphan queue and BLOCKING_GET_EVENT waiters parked forever.
    ///
    /// Replacements start with dispatch DISABLED (`active = false`). The caller
    /// must call `hand_off_dispatch` once the old shards are quiesced; spawning
    /// them active would let both sets push the same event into the shared queue
    /// during the (slow) gateway fetch + identify window.
    pub async fn spawn_with_queue(
        bot_id: u64,
        token: String,
        config: WsConfig,
        queue: Arc<PriorityQueue>,
        active: bool,
        cancel: CancellationToken,
    ) -> anyhow::Result<Self> {
        Self::spawn_inner(bot_id, token, config, Some(queue), active, cancel).await
    }

    async fn spawn_inner(
        bot_id: u64,
        token: String,
        config: WsConfig,
        existing_queue: Option<Arc<PriorityQueue>>,
        active: bool,
        cancel: CancellationToken,
    ) -> anyhow::Result<Self> {
        // Fetch gateway info before loading snapshots so a failed fetch aborts startup before any state is restored.
        let mut info = fetch_gateway_info(&token, &cancel).await?;

        // Only a fresh bot loads disk snapshots; a replacement shares live
        // events and its old-token sessions are invalid. Restored events keep
        // their saved priority so a High interaction is not demoted on restart.
        let (saved, cached_events) = if existing_queue.is_none() {
            (load_sessions(bot_id).await, load_events(bot_id).await)
        } else {
            (FxHashMap::default(), Vec::new())
        };
        let queue = existing_queue.unwrap_or_else(|| Arc::new(PriorityQueue::new()));
        for (event, priority) in cached_events {
            queue.push(event, priority);
        }

        let config = Arc::new(config);

        let saved = resumable_sessions(saved, &config, info.shards, bot_id);

        // Decide shard count: resume all saved shards even if Discord
        // recommends fewer. Cold-start only when saved shards exceed 2.5x the
        // recommendation — that mapping would not work.
        let saved_max = saved
            .keys()
            .copied()
            .max()
            .map_or(0, |n| n.saturating_add(1));
        // A snapshot taken mid-reshard carries mixed totals. The minimum is
        // the pre-reshard baseline the next doubling must resume from.
        let saved_total_min = saved
            .values()
            .filter(|s| s.total > 0)
            .map(|s| s.total)
            .min();
        let mut reshard_base = info.shards;
        let saved_sessions = if saved_max > 0 {
            let threshold = (info.shards as f64 * 2.5).ceil() as u32;
            if saved_max > threshold {
                warn!(
                    bot_id = bot_id,
                    saved = saved_max,
                    recommended = info.shards,
                    "Saved shard count >2.5x recommendation — cold starting"
                );
                FxHashMap::default() // discard sessions
            } else {
                // Restore only the pre-reshard shard set. Mid-reshard snapshots
                // contain high-half shards overlapping the low shards; spawning
                // both duplicates events. The daily check owns all growth.
                reshard_base = saved_total_min.unwrap_or(saved_max);
                info.shards = reshard_base;
                saved
                    .into_iter()
                    .filter(|(id, data)| {
                        *id < reshard_base && (data.total == 0 || data.total == reshard_base)
                    })
                    .map(|(id, mut data)| {
                        data.total = reshard_base;
                        (id, data)
                    })
                    .collect()
            }
        } else {
            saved
        };

        info!(
            bot_id = bot_id,
            shards = info.shards,
            resumed = saved_sessions.len(),
            "Bot instance starting"
        );
        // Persistence is optional. Say so ONCE at startup rather than emitting
        // a misleading "failed to persist" warning for every bot at shutdown.
        if !persistence_enabled() {
            info!(
                bot_id = bot_id,
                "Restore cache persistence disabled (RESTORE_CACHE_DIR unset or empty)"
            );
        }

        // Build ONE base config here and reuse it (via clones) for cold start,
        // swap and reshard. `Config<InMemoryQueue>::clone` shares the identify
        // queue's background runner, so all three batches obey the SAME
        // max_concurrency / session-start budget instead of competing with
        // independent runners. The shard count in this base config is
        // irrelevant — `ShardId::new(id, total)` sets it per shard.
        let base = make_config(&token, &info, &config);
        let identify_queue = base.queue().clone();
        let client = Self::build_shard_client(
            base,
            &info,
            &saved_sessions,
            queue.clone(),
            config.clone(),
            active,
        )
        .await;

        let instance = Self {
            bot_id,
            token,
            client: Arc::new(tokio::sync::Mutex::new(client)),
            queue,
            config,
            shard_count: Arc::new(AtomicU32::new(reshard_base)),
            deleted: Arc::new(AtomicBool::new(false)),
            resharding: Arc::new(tokio::sync::Mutex::new(())),
            reshard_cancel: tokio_util::sync::CancellationToken::new(),
            swap_handle: tokio::sync::Mutex::new(None),
            state_dirty: Arc::new(AtomicBool::new(false)),
            state_saver: tokio::sync::Mutex::new(None),
            config_write: Arc::new(tokio::sync::Mutex::new(())),
            identify_queue,
        };

        // The one-boot snapshots are consumed by the CALLER, not here. Keeping
        // consumption outside spawn lets callers decide when the bot is live.
        instance.run_reshard_loop();
        let saver = instance.run_state_saver();
        *instance.state_saver.lock().await = Some(saver);
        Ok(instance)
    }

    /// Build the cold-start shard set from a single shared base config.
    /// `active` is false only for a replacement sharing an older bot's queue.
    async fn build_shard_client(
        base: twilight_gateway::Config,
        info: &GatewayInfo,
        saved: &FxHashMap<u32, SessionData>,
        queue: Arc<PriorityQueue>,
        ws_cfg: Arc<WsConfig>,
        active: bool,
    ) -> ShardClient {
        let cap = info.shards as usize;
        let mut shards = Vec::with_capacity(cap);
        let mut handles = Vec::with_capacity(cap);
        let mut shard_active = Vec::with_capacity(cap);
        let mut session_slots = Vec::with_capacity(cap);
        for n in 0..info.shards {
            let active = Arc::new(AtomicBool::new(active));
            // `spawn_single_shard` applies any saved session (resume) and
            // tags the shard with the right total.
            // Its one-shot readiness receiver is dropped: the sender's `send`
            // simply fails on READY and is ignored by `run_shard`.
            let (shard, _ready_rx, handle, slot) = spawn_single_shard(
                base.clone(),
                n,
                info.shards,
                saved.get(&n),
                queue.clone(),
                ws_cfg.clone(),
                active.clone(),
            )
            .await;
            shards.push(shard);
            handles.push(handle);
            shard_active.push(active);
            session_slots.push(slot);
        }
        ShardClient {
            shards,
            handles,
            shard_active,
            session_slots,
        }
    }

    /// Consume this bot's one-boot session/event snapshot. Called by the owner
    /// only after the bot is live in the map. Holds `config_write` so a
    /// concurrent shutdown saver cannot have its freshly-written files deleted,
    /// and re-checks shutdown after acquiring it (the caller's pre-await check
    /// goes stale while waiting for the lock).
    pub async fn consume_snapshot(&self, shutdown: &CancellationToken) {
        let _write = self.config_write.lock().await;
        if shutdown.is_cancelled() {
            return;
        }
        consume_snapshot(self.bot_id);
    }

    /// Flag that config or watched channels changed; the hourly task persists.
    pub fn mark_state_changed(&self) {
        self.state_dirty.store(true, Ordering::SeqCst);
    }

    /// Persist config and watched filters at most once an hour, only if changed.
    fn run_state_saver(&self) -> tokio::task::JoinHandle<()> {
        let bot_id = self.bot_id;
        let token = self.token.clone();
        let dirty = Arc::clone(&self.state_dirty);
        let config = Arc::clone(&self.config);
        let cancel = self.reshard_cancel.clone();
        let config_write = Arc::clone(&self.config_write);
        tokio::spawn(async move {
            loop {
                tokio::select! {
                    _ = tokio::time::sleep(Duration::from_secs(3600)) => {}
                    _ = cancel.cancelled() => return,
                }
                if dirty.swap(false, Ordering::SeqCst) {
                    let _write = config_write.lock().await;
                    // Cancellation may have fired while waiting for the lock.
                    if cancel.is_cancelled() {
                        return;
                    }
                    let config_outcome =
                        save_config(bot_id, token.clone(), Arc::clone(&config)).await;
                    let watched_outcome = save_config_watched(bot_id, Arc::clone(&config)).await;
                    if config_outcome.is_failure() || watched_outcome.is_failure() {
                        // Transient I/O failure — retry next interval. A disabled
                        // cache is not a failure and must not set the dirty flag.
                        dirty.store(true, Ordering::SeqCst);
                    }
                }
            }
        })
    }

    /// Start a background config swap. Cancelled automatically on abort/removal.
    pub async fn start_swap(self: &Arc<Self>, token: String, config: WsConfig) {
        // A bot being torn down must not spawn a swap that writes after deletion.
        if self.reshard_cancel.is_cancelled() {
            return;
        }
        let mut slot = self.swap_handle.lock().await;
        // Cancel and detach the previous swap. Hard-aborting would drop a
        // replacement's JoinHandle before retirement, leaving a live ghost
        // connection. swap_config observes cancellation and retires cleanly.
        if let Some((old_handle, old_cancel)) = slot.take() {
            old_cancel.cancel();
            drop(old_handle);
        }
        let cancel = self.reshard_cancel.child_token();
        let child = cancel.clone();
        let bot = Arc::clone(self);
        // A swap config is immutable for the identify fields it owns, so wrap
        // it once and let every retry reuse the SAME Arc. (WsConfig is not
        // Clone — rebuilding it per attempt would also risk drifting values.)
        let config = Arc::new(config);
        let handle = tokio::spawn(async move {
            // A shard can stall on a transient identify rate-limit. Retry the
            // WHOLE swap a bounded number of times with a short delay; the
            // config is only committed at the very end of a successful run, so
            // a failed attempt leaves the canonical config untouched and the
            // live shards fully consistent with it.
            //
            // Amplification bound: SWAP_ATTEMPTS (2) x READY_ATTEMPTS (2, see
            // `spawn_ready_shard`) caps one logical config change at 4x the
            // shard count in fresh IDENTIFYs in the worst case.
            // Retries that can RESUME a matching-fingerprint session are free,
            // so the real cost is usually lower.
            const SWAP_ATTEMPTS: u32 = 2;
            const SWAP_RETRY_DELAY: Duration = Duration::from_secs(5);
            for attempt in 1..=SWAP_ATTEMPTS {
                if child.is_cancelled() {
                    return; // teardown — swap_config already retired its shards
                }
                match bot
                    .swap_config(token.clone(), Arc::clone(&config), child.clone())
                    .await
                {
                    Ok(()) => return,
                    Err(e) => {
                        // An exhausted identify budget cannot be fixed by
                        // retrying — stop immediately and say so loudly.
                        if e.downcast_ref::<InsufficientBudgetError>().is_some() {
                            error!(bot_id = bot.bot_id, error = %e, "Config swap skipped");
                            return;
                        }
                        if attempt == SWAP_ATTEMPTS {
                            error!(
                                bot_id = bot.bot_id,
                                error = %e,
                                attempts = SWAP_ATTEMPTS,
                                "Background soft restart failed after all attempts"
                            );
                            return;
                        }
                        warn!(
                            bot_id = bot.bot_id,
                            error = %e,
                            attempt,
                            "Config swap failed; retrying"
                        );
                        tokio::select! {
                            _ = tokio::time::sleep(SWAP_RETRY_DELAY) => {}
                            _ = child.cancelled() => return,
                        }
                    }
                }
            }
        });
        *slot = Some((handle, cancel));
    }

    pub async fn abort(&self) {
        // Stop the reshard loop and any in-flight swap. The resharding lock
        // serializes with a mid-install swap; bound the wait so SIGTERM stays
        // inside the stop timeout even during a slow gateway fetch.
        self.reshard_cancel.cancel();
        let _guard = tokio::time::timeout(Duration::from_secs(2), self.resharding.lock())
            .await
            .ok();
        if let Some((handle, cancel)) = self.swap_handle.lock().await.take() {
            cancel.cancel();
            // Same reasoning as start_swap: cancel, don't hard-abort, so an
            // installed-but-not-yet-activated replacement shard gets retired.
            let _ = tokio::time::timeout(Duration::from_secs(2), handle).await;
        }
        // Join the hourly saver BEFORE taking the config write lock, so a saver
        // blocked on that lock still observes cancellation before it can write
        // after clear_all.
        if let Some(handle) = self.state_saver.lock().await.take() {
            let _ = tokio::time::timeout(Duration::from_secs(3), handle).await;
        }
        // Take the config write lock unconditionally so no detached task can
        // write after this returns (the caller calls `clear_all`). No deadlock:
        // lock order is resharding -> config_write -> client, and this lock is
        // held only across the short client abort.
        let _write = self.config_write.lock().await;
        self.client.lock().await.abort();
    }

    /// Transfer dispatch ownership from an old bot to its replacement. Both
    /// bots share one queue, so the only correctness requirement is that the
    /// two sets are never active at the same time (duplicate events) — and
    /// that the replacement is active before the old bot is aborted.
    ///
    /// Both client locks are acquired BEFORE either flag is flipped, so there
    /// is no `.await` between `deactivate()` and activation: another task can
    /// never observe a duplicate-dispatch window.
    pub async fn hand_off_dispatch(
        old: &tokio::sync::Mutex<ShardClient>,
        new: &tokio::sync::Mutex<ShardClient>,
    ) {
        let old_client = old.lock().await;
        let new_client = new.lock().await;
        old_client.deactivate();
        for flag in &new_client.shard_active {
            flag.store(true, Ordering::SeqCst);
        }
    }

    /// Snapshot sessions from the slots the shard tasks publish to. Never lock
    /// the shards themselves — `run_shard` holds those guards for its lifetime.
    /// Each slot stamps its OWN spawn-time identify fingerprint: the canonical
    /// config Arc is mutable and may have changed since the shard identified,
    /// so a caller-supplied (current) fingerprint would mislabel the session.
    async fn live_sessions(
        client: &Arc<tokio::sync::Mutex<ShardClient>>,
    ) -> FxHashMap<u32, SessionData> {
        let client = client.lock().await;
        client
            .session_slots
            .iter()
            .filter_map(|slot| {
                // Read ONCE: two reads could straddle a READY and persist an
                // empty session id (a doomed RESUME on the next boot). The slot
                // carries the fingerprint of the config it identified with.
                let data = slot.read();
                (!data.session_id.is_empty()).then_some((slot.id(), data))
            })
            .collect()
    }

    pub async fn save_state(&self) {
        if self.deleted.load(Ordering::SeqCst) {
            return;
        }
        let started = Instant::now();
        let bot_id = self.bot_id;
        let token = self.token.clone();
        let config = Arc::clone(&self.config);

        // Snapshot in-memory state first. Save ALL shard sessions, not just
        // Active ones — during resharding some shards may be Connecting while
        // others are Active. Smaller snapshots also mean a shorter hold of any
        // lock taken below.
        let sessions = Self::live_sessions(&self.client).await;
        // DEL_BOT sets `deleted` before abort/clear_all. Check again after the
        // client lock wait — never rewrite files it removed.
        if self.deleted.load(Ordering::SeqCst) {
            return;
        }
        let session_count = sessions.len();
        let events: Arc<Vec<(String, Priority)>>;

        // Serialize the writes so a detached writer cannot land after DEL_BOT's clear_all.
        // One `join!` dispatches all four saves at once; the event snapshot gets
        // the full shutdown budget.
        let (sessions_outcome, events_outcome, config_outcome, watched_outcome) = {
            // A timeout yields no guard; the saves still proceed. Any guard held
            // stays alive through the `join!`, serializing the writes.
            let _write_guard =
                tokio::time::timeout(Duration::from_secs(2), self.config_write.lock())
                    .await
                    .ok();
            // DEL_BOT can clear the cache while waiting for the lock. Re-check
            // before draining or writing anything.
            if self.deleted.load(Ordering::SeqCst) {
                return;
            }
            events = Arc::new(self.queue.drain());
            tokio::join!(
                save_sessions(bot_id, sessions),
                save_events(bot_id, Arc::clone(&events)),
                save_config_watched(bot_id, Arc::clone(&config)),
                save_config(bot_id, token, config),
            )
        };
        let event_count = events.len();

        // Warn only on real I/O failures; `Disabled` is intentional and must not
        // look like a failed save.
        for (what, outcome) in [
            ("bot config", &config_outcome),
            ("watched channels", &watched_outcome),
            ("sessions", &sessions_outcome),
            ("queued events", &events_outcome),
        ] {
            if let SaveOutcome::Failed(error) = outcome {
                warn!(
                    bot_id = bot_id,
                    error = %error,
                    "Failed to persist {what} during shutdown"
                );
            }
        }
        // A failed event save pushes the drained backlog back for a later retry.
        if events_outcome.is_failure() {
            for (payload, priority) in events.iter() {
                self.queue.push(payload.clone(), *priority);
            }
        }

        // Log counts and elapsed time; do not claim a snapshot was saved when
        // persistence is off.
        if config_outcome.is_disabled()
            && watched_outcome.is_disabled()
            && sessions_outcome.is_disabled()
            && events_outcome.is_disabled()
        {
            debug!(
                bot_id = bot_id,
                sessions = session_count,
                events = event_count,
                "State persistence disabled; no snapshot written"
            );
        } else {
            info!(
                bot_id = bot_id,
                sessions = session_count,
                events = event_count,
                elapsed_ms = started.elapsed().as_millis(),
                "State snapshot saved"
            );
        }
    }

    /// Wait for a shard's first READY/RESUMED, or for cancellation. Returns
    /// `false` if the task died before signalling readiness or on cancellation.
    async fn await_ready(
        ready_rx: &mut tokio::sync::oneshot::Receiver<()>,
        cancel: &tokio_util::sync::CancellationToken,
        secs: u64,
    ) -> bool {
        tokio::select! {
            r = tokio::time::timeout(Duration::from_secs(secs), &mut *ready_rx) =>
                matches!(r, Ok(Ok(()))),
            _ = cancel.cancelled() => false,
        }
    }

    /// Spawn one replacement shard and wait for READY/RESUMED, retrying a
    /// stalled connect a bounded number of times.
    ///
    /// A retry RESUMEs the shard's published session only when its fingerprint
    /// matches the new config. RESUME keeps the session's original intents, so
    /// a stale-fingerprint RESUME would pin old intents and defeat the swap.
    ///
    /// `budget` is the remaining fresh-identify allowance; each fresh IDENTIFY
    /// spends one and a retry is refused at zero. Cancellation is a teardown.
    async fn spawn_ready_shard(
        &self,
        base: &twilight_gateway::Config,
        id: u32,
        total: u32,
        cancel: &tokio_util::sync::CancellationToken,
        identify_fingerprint: u64,
        budget: &mut u32,
    ) -> SpawnReady {
        const READY_ATTEMPTS: u32 = 2;
        const READY_RETRY_BACKOFF: Duration = Duration::from_secs(5);

        // Sessions eligible for a cheap RESUME. RESUME spends no daily
        // session-start, so it is preferred over a fresh IDENTIFY when intents
        // match the new config (fingerprint checks below).
        let mut resume: Option<SessionData> = None;

        // A prior swap attempt may have installed a replacement for this slot.
        // RESUME it only when stamped with the new fingerprint; an old one gets
        // a fresh IDENTIFY. A live duplicate connection is retired once the
        // replacement installs.
        {
            let client = self.client.lock().await;
            if let Some(slot) = client.session_slots.get(id as usize) {
                let data = slot.read();
                if !data.session_id.is_empty() && data.identify_fingerprint == identify_fingerprint
                {
                    resume = Some(data);
                }
            }
        }

        for attempt in 1..=READY_ATTEMPTS {
            if cancel.is_cancelled() {
                return SpawnReady::Cancelled;
            }
            // A fresh IDENTIFY spends one from the shared daily budget; a
            // RESUME is free. Never start a fresh IDENTIFY with no budget left.
            if resume.is_none() {
                if *budget == 0 {
                    return SpawnReady::OutOfBudget(id);
                }
                *budget -= 1;
            }

            // Shards must read the CANONICAL config Arc (still carrying the OLD
            // identify fields until the final commit); `new_config` is baked
            // into `base` for the identify itself only. If shards held it,
            // later runtime mutations on self.config would never reach them.
            let active = Arc::new(AtomicBool::new(false));
            let (shard, mut ready_rx, handle, mut slot) = spawn_single_shard(
                base.clone(),
                id,
                total,
                resume.as_ref(),
                self.queue.clone(),
                Arc::clone(&self.config),
                Arc::clone(&active),
            )
            .await;
            // IDENTIFY used `base` (built from the pending config), not the
            // canonical Arc. Stamp the slot with the identity actually used so
            // a SIGTERM mid-swap cannot persist a NEW-intent session under the
            // OLD fingerprint.
            slot.set_fingerprint(identify_fingerprint);

            if Self::await_ready(&mut ready_rx, cancel, 30).await {
                return SpawnReady::Ready(ReadyShard {
                    shard,
                    handle,
                    slot,
                    active,
                });
            }

            // `await_ready` returns false for both timeout and cancellation.
            if cancel.is_cancelled() {
                handle.abort();
                return SpawnReady::Cancelled;
            }

            // Timeout: the shard may have reached READY just after our 30s
            // deadline and published a session into THIS replacement's slot.
            // Recover it for a cheap RESUME — but only if it carries the new
            // fingerprint. Otherwise a resume keeps the session's old intents.
            let published = slot.read();
            if !published.session_id.is_empty()
                && published.identify_fingerprint == identify_fingerprint
            {
                resume = Some(published);
            }
            handle.abort();

            warn!(
                bot_id = self.bot_id,
                shard = id,
                attempt,
                resumable = resume.is_some(),
                "Replacement shard did not become ready within 30s; retrying"
            );

            if attempt >= READY_ATTEMPTS {
                return SpawnReady::Failed(id);
            }
            // Do not back off into an unaffordable fresh IDENTIFY.
            if resume.is_none() && *budget == 0 {
                return SpawnReady::OutOfBudget(id);
            }
            // Back off, but stay responsive to cancellation.
            tokio::select! {
                _ = tokio::time::sleep(READY_RETRY_BACKOFF) => {}
                _ = cancel.cancelled() => return SpawnReady::Cancelled,
            }
        }
        SpawnReady::Failed(id)
    }

    /// Warm swap: reidentify each live shard one at a time with new
    /// intents/presence. The old shard stays live until its replacement is
    /// READY, so there is never a coverage gap. A fresh identify is required —
    /// resuming would keep the OLD intents.
    ///
    /// The identify fields are committed to the canonical config and disk ONLY
    /// after every replacement shard is live. If any shard times out, this
    /// returns `Err` with NO commit so `start_swap` can retry the whole swap:
    /// config never claims values some live shards don't use, and a restart
    /// can't RESUME those shards with stale intents forever. Cancellation is a
    /// teardown and always returns `Ok` (never retried).
    async fn swap_config(
        &self,
        token: String,
        new_config: Arc<WsConfig>,
        cancel: tokio_util::sync::CancellationToken,
    ) -> anyhow::Result<()> {
        let _guard = self.resharding.lock().await;
        // Refuse to start work if cancelled while waiting for the lock.
        if cancel.is_cancelled() {
            return Ok(());
        }
        let gateway_info = fetch_gateway_info(&token, &cancel).await?;
        // A deleted bot or changed token during the fetch must not reach config;
        // writing would resurrect the bot or overwrite the new token.
        if cancel.is_cancelled() {
            return Ok(());
        }

        // The identify queue is built once at cold start. Refresh it from this
        // fresh gateway info so its remaining/max_concurrency match Discord's
        // current limits for every live shard (cold start / swap / reshard all
        // share this one runner). Do it even if the budget check below refuses
        // the swap — live shards still need correct limits.
        refresh_queue_limits(&self.identify_queue, &gateway_info);

        // Every slot is replaced with a FRESH identify, so the whole uniform
        // set needs a session-start from Discord. REFUSE the swap before
        // touching any shard if the daily identify budget cannot cover it —
        // retrying cannot conjure budget, and the dedicated error type makes
        // this non-retryable in `start_swap`. A partially-resharded slot list
        // can carry mixed totals; use the largest total for EVERY replacement
        // so all shards identify with one consistent `num_shards`.
        let (count, total) = {
            let client = self.client.lock().await;
            (
                client.shards.len() as u32,
                client
                    .session_slots
                    .iter()
                    .map(|s| s.total())
                    .max()
                    .unwrap_or(gateway_info.shards),
            )
        };
        if gateway_info.shards != total {
            warn!(
                current = total,
                recommended = gateway_info.shards,
                "Gateway shard count differs; applying config at current count"
            );
        }
        let remaining = gateway_info.session_start_limit.remaining;
        if remaining < total {
            // A refused swap must still persist the identify fields: callers
            // have seen success. Write under the normal lock/cancel discipline
            // so an abort cannot write for a deleted bot. The new config paired
            // with old sessions makes boot discard them and re-identify.
            {
                let _write = self.config_write.lock().await;
                if cancel.is_cancelled() {
                    // Teardown in progress — do not write for a deleted bot.
                    return Err(InsufficientBudgetError {
                        remaining,
                        need: total,
                    }
                    .into());
                }
                self.config.overwrite_identify_from(new_config.as_ref());
                let config_outcome =
                    save_config(self.bot_id, self.token.clone(), Arc::clone(&self.config)).await;
                if config_outcome.is_failure() {
                    // Transient I/O failure: let the hourly saver retry rather
                    // than lose the operator's intent entirely. A disabled
                    // cache needs no retry.
                    self.mark_state_changed();
                }
            }
            warn!(
                bot_id = self.bot_id,
                remaining,
                need = total,
                "Config swap skipped: identify fields persisted, but LIVE shards keep the OLD identify until a later swap or restart"
            );
            return Err(InsufficientBudgetError {
                remaining,
                need: total,
            }
            .into());
        }

        // Runtime fields changed during the swap are applied by command
        // handlers and must not be reverted at commit time. Build
        // the identify config from the SHARED spawn-time queue so this batch
        // obeys the same max_concurrency as cold start and reshard. The shard
        // count baked into `base` is irrelevant — `ShardId` sets it per shard.
        //
        // Thread the fresh budget through every shard: each fresh IDENTIFY
        // spends one, so a retry is refused once this reaches 0 instead of
        // burning into a 429. (RESUMEs are free and do not spend from it.)
        let mut budget = remaining;
        let base = make_config_with_queue(
            &token,
            &gateway_info,
            new_config.as_ref(),
            self.identify_queue.clone(),
        );

        // Spawn the full uniform set: an interrupted reshard leaves `count < total`,
        // and stopping at `count` leaves an incomplete set.
        // A low shard at the old total covers both halves, so install its high
        // sibling as a pair rather than leaving a coverage gap.
        let old_half = total / 2;
        let paired = count < total && total % 2 == 0 && old_half > 0;
        let identify_fp = new_config.identify_fingerprint();

        for i in 0..total {
            if cancel.is_cancelled() {
                return Ok(());
            }
            // In pair mode the high sibling is installed together with its low
            // shard; do not process it again as a standalone index.
            if paired && i >= old_half {
                continue;
            }

            let Some(low) = self
                .spawn_ready_shard(&base, i, total, &cancel, identify_fp, &mut budget)
                .await
                .unwrap_ready(self.bot_id)?
            else {
                return Ok(());
            };

            if paired {
                // Spawn + await the high sibling BEFORE retiring the old low
                // shard so its high-half guilds stay covered the whole time.
                let high = match self
                    .spawn_ready_shard(
                        &base,
                        i + old_half,
                        total,
                        &cancel,
                        identify_fp,
                        &mut budget,
                    )
                    .await
                    .unwrap_ready(self.bot_id)
                {
                    Ok(Some(p)) => p,
                    Ok(None) => {
                        low.handle.abort();
                        return Ok(());
                    }
                    Err(e) => {
                        low.handle.abort();
                        return Err(e);
                    }
                };

                if !install_pair(
                    &self.client,
                    &cancel,
                    (i as usize, low),
                    ((i + old_half) as usize, high),
                )
                .await
                {
                    return Ok(());
                }
                continue;
            }

            // Uniform case: one-at-a-time. Keep a handle to flip AFTER the old
            // shard is retired — activating first would briefly run both,
            // duplicating events into the queue.
            let new_active = Arc::clone(&low.active);
            let old = {
                let mut client = self.client.lock().await;
                // Cancellation may have fired while waiting for the lock.
                // Never install into a torn-down client.
                if cancel.is_cancelled() {
                    low.handle.abort();
                    return Ok(());
                }
                // Reshard installs new high-half slots that do not exist yet.
                if (i as usize) < client.shards.len() {
                    Some(
                        client
                            .replace_shard(i as usize, low.shard, low.handle, low.active, low.slot),
                    )
                } else {
                    client.push_shard(low.shard, low.handle, low.active, low.slot);
                    None
                }
            };
            if let Some((old_handle, old_active)) = old {
                ShardClient::retire_shard(old_handle, old_active);
            }
            // Old shard is off; no await between these two steps, so there is
            // no coverage gap and no duplicate-dispatch window.
            new_active.store(true, Ordering::SeqCst);
        }

        // Commit the identify fields only after all replacements are live,
        // under the write lock shared with the hourly saver and `abort()`.
        // Re-check cancellation inside the lock: `abort()` cancels then takes
        // this lock before DEL_BOT's clear_all.
        {
            let _write = self.config_write.lock().await;
            if cancel.is_cancelled() {
                // Teardown: installed shards abort with the bot. Do not retry
                // or persist values for a deleted bot. Replacements carry the
                // new fingerprint; on boot the filter discards their sessions
                // and re-identifies with the canonical config's intents.
                return Ok(());
            }
            self.config.overwrite_identify_from(new_config.as_ref());
            // A swap can complete a partial reshard (all slots aligned to
            // `total`); keep the counter in sync so the daily check doesn't
            // repeat a no-op doubling just to advance it.
            self.shard_count.store(total, Ordering::SeqCst);
            let config_outcome =
                save_config(self.bot_id, self.token.clone(), Arc::clone(&self.config)).await;
            // Write NEW sessions back-to-back with the config, still under
            // `config_write`, so a SIGKILL can't pair NEW config with OLD-intent
            // sessions (which would RESUME with the stale intents forever).
            let sessions_outcome =
                save_sessions(self.bot_id, Self::live_sessions(&self.client).await).await;
            if sessions_outcome.is_failure() {
                warn!(
                    bot_id = self.bot_id,
                    "Failed to persist sessions after config swap; the next boot will re-identify"
                );
            }
            if config_outcome.is_failure() {
                // The hourly saver may consume the dirty flag; mark dirty to
                // retry a failed config commit. It persists config and watched
                // filters.
                self.mark_state_changed();
            }
        }

        info!(shards = total, "Warm swap complete");
        Ok(())
    }

    fn run_reshard_loop(&self) {
        let token = self.token.clone();
        let client = self.client.clone();
        let queue = self.queue.clone();
        let config = self.config.clone();
        let shard_count = self.shard_count.clone();
        let resharding = self.resharding.clone();
        let cancel = self.reshard_cancel.clone();
        // Share the spawn-time identify queue with reshard batches too.
        let identify_queue = self.identify_queue.clone();

        tokio::spawn(async move {
            let mut first = true;
            loop {
                // Daily at 05:00 UTC (Discord's lowest-activity window). At
                // startup, skip a target less than an hour away so a just-started
                // bot is not resharded immediately.
                let now = SystemTime::now()
                    .duration_since(UNIX_EPOCH)
                    .expect("system clock is before the Unix epoch")
                    .as_secs();
                let wait = if first {
                    first = false;
                    secs_until_hour(now, 5, Duration::from_secs(3600))
                } else {
                    secs_until_hour(now, 5, Duration::ZERO)
                };
                tokio::select! {
                    _ = cancel.cancelled() => break,
                    _ = tokio::time::sleep(wait) => {}
                }
                let new_info = fetch_gateway_info(&token, &cancel).await;
                // A SIGTERM during the fetch stops mutation before it can race
                // save_state.
                if cancel.is_cancelled() {
                    break;
                }

                // This daily fetch is our only chance to notice a Discord-side
                // limit change (reset of `remaining`, new `max_concurrency`).
                // Refresh the SHARED identify queue even when no reshard is
                // scheduled — all live shards use this one runner.
                if let Ok(ref info) = new_info {
                    refresh_queue_limits(&identify_queue, info);
                }

                match new_info {
                    Ok(new_info) => {
                        let old_count = shard_count.load(Ordering::SeqCst);
                        let double = old_count * 2;
                        if config.auto_resharding() && double <= new_info.shards {
                            info!(
                                old_shards = old_count,
                                new_shards = double,
                                "Gradual resharding"
                            );
                            let complete = Self::gradual_reshard(
                                &token,
                                new_info,
                                old_count,
                                &client,
                                &queue,
                                &config,
                                resharding.clone(),
                                cancel.clone(),
                                identify_queue.clone(),
                            )
                            .await;
                            // Only adopt the new count once every pair is live;
                            // a partial run is resumable via the extra slots.
                            if complete {
                                // We only ever spawn exactly 2x, not Discord's
                                // full recommendation — the next check handles
                                // further growth.
                                shard_count.store(double, Ordering::SeqCst);
                            }
                        }
                    }
                    Err(e) => error!(error = %e, "Reshard check failed"),
                }
            }
        });
    }

    /// Split the shard set one pair at a time: old shard i is replaced by new
    /// shards i and i+old_count (total 2N). At any instant only that one pair
    /// is an extra connection — the old shard is retired as soon as the pair is
    /// READY — so two full sets are never held at once. Each completed pair adds
    /// one high-half slot, so a cancelled/failed run resumes from where it left
    /// off on the next check. Returns `true` only when all pairs are done.
    #[allow(clippy::too_many_arguments)]
    async fn gradual_reshard(
        token: &str,
        new_info: GatewayInfo,
        old_count: u32,
        client_arc: &Arc<tokio::sync::Mutex<ShardClient>>,
        queue: &Arc<PriorityQueue>,
        config: &Arc<WsConfig>,
        resharding: Arc<tokio::sync::Mutex<()>>,
        cancel: tokio_util::sync::CancellationToken,
        identify_queue: InMemoryQueue,
    ) -> bool {
        let _guard = resharding.lock().await;
        if cancel.is_cancelled() {
            return false;
        }

        // Never jump more than one doubling: splitting into more than two
        // needs a shallow reshard, which is risky. Recheck periodically.
        let new_count = old_count * 2;
        let mut target_info = new_info;
        target_info.shards = new_count;

        // Every new shard needs a fresh identify, so the target must fit the
        // remaining daily session-start budget. Refuse before touching any
        // slot; a partial install burns the remaining identifies.
        //
        // Completed pairs form a contiguous prefix, so resume at the first
        // low-half shard still at the old total. Compute this before the
        // budget check so only the remaining pairs are counted.
        let start = {
            let client = client_arc.lock().await;
            client
                .session_slots
                .iter()
                .take(old_count as usize)
                .take_while(|slot| slot.total() == new_count)
                .count() as u32
        };
        let needed = 2 * (old_count - start);
        let remaining = target_info.session_start_limit.remaining;
        if remaining < needed {
            warn!(
                old = old_count,
                new = new_count,
                start,
                remaining,
                needed,
                "Reshard skipped: insufficient session start budget for remaining pairs"
            );
            return false;
        }

        // One shared base config for every new shard in this reshard batch,
        // built on the SAME identify queue as cold start + swaps so all three
        // batches respect one max_concurrency. The base's shard count is
        // irrelevant — `ShardId::new(id, total)` sets it per shard below.
        let base = make_config_with_queue(token, &target_info, config.as_ref(), identify_queue);

        for i in start..old_count {
            if cancel.is_cancelled() {
                return false;
            }

            let active_lo = Arc::new(AtomicBool::new(false));
            let active_hi = Arc::new(AtomicBool::new(false));
            let (shard_lo, mut rx_lo, handle_lo, slot_lo) = spawn_single_shard(
                base.clone(),
                i,
                new_count,
                None,
                queue.clone(),
                config.clone(),
                Arc::clone(&active_lo),
            )
            .await;
            let (shard_hi, mut rx_hi, handle_hi, slot_hi) = spawn_single_shard(
                base.clone(),
                i + old_count,
                new_count,
                None,
                queue.clone(),
                config.clone(),
                Arc::clone(&active_hi),
            )
            .await;

            let ready_lo = Self::await_ready(&mut rx_lo, &cancel, 30).await;
            let ready_hi = if ready_lo {
                Self::await_ready(&mut rx_hi, &cancel, 30).await
            } else {
                false
            };
            if !ready_hi || cancel.is_cancelled() {
                handle_lo.abort();
                handle_hi.abort();
                return false;
            }

            let lo = ReadyShard {
                shard: shard_lo,
                handle: handle_lo,
                slot: slot_lo,
                active: active_lo,
            };
            let hi = ReadyShard {
                shard: shard_hi,
                handle: handle_hi,
                slot: slot_hi,
                active: active_hi,
            };
            if !install_pair(
                client_arc,
                &cancel,
                (i as usize, lo),
                ((i + old_count) as usize, hi),
            )
            .await
            {
                return false;
            }
        }

        info!(old = old_count, new = new_count, "Gradual reshard complete");
        true
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn resumable_sessions_rejects_implausible_total() {
        use crate::session::SessionData;

        let config = WsConfig::new();
        let fp = config.identify_fingerprint();
        let session = |total: u32| SessionData {
            session_id: "abc".into(),
            sequence: 7,
            resume_url: None,
            total,
            identify_fingerprint: fp,
        };
        let mut saved = FxHashMap::default();
        saved.insert(0, session(1)); // legitimate: recommended 1 shard
        saved.insert(1, session(u32::MAX)); // corrupt: would size a Vec
        saved.insert(2, session(0)); // legacy "unknown total"

        let out = resumable_sessions(saved, &config, 1, 99);
        assert!(out.contains_key(&0) && out.contains_key(&2));
        assert!(
            !out.contains_key(&1),
            "u32::MAX total must not reach shard sizing"
        );
    }

    #[test]
    fn secs_until_hour_wraps_and_respects_skip_window() {
        // With no skip window: next 05:00 UTC, wrapping to the next day.
        let skip = Duration::ZERO;
        // 03:00 -> 2 hours to 05:00
        assert_eq!(
            secs_until_hour(3 * 3600, 5, skip),
            Duration::from_secs(2 * 3600)
        );
        // 04:30 -> 30 minutes
        assert_eq!(
            secs_until_hour(4 * 3600 + 1800, 5, skip),
            Duration::from_secs(1800)
        );
        // 06:00 -> 23 hours (next day)
        assert_eq!(
            secs_until_hour(6 * 3600, 5, skip),
            Duration::from_secs(23 * 3600)
        );
        // exactly 05:00 -> a full day, never immediately
        assert_eq!(
            secs_until_hour(5 * 3600, 5, skip),
            Duration::from_secs(86400)
        );

        // With a one-hour skip window: a too-close target is pushed a day out.
        let skip = Duration::from_secs(3600);
        // 04:30 is only 30m away -> pushed to tomorrow (24.5h)
        assert_eq!(
            secs_until_hour(4 * 3600 + 1800, 5, skip),
            Duration::from_secs(86400 + 1800)
        );
        // 03:00 is 2h away -> not skipped
        assert_eq!(
            secs_until_hour(3 * 3600, 5, skip),
            Duration::from_secs(2 * 3600)
        );
    }
}
