use crate::config::{EventKey, FastFilter, WsConfig};
use crate::event::EventEnvelope;
#[cfg(feature = "metrics")]
use crate::metrics::{METRICS, ShardConnectionEvent};
use crate::priority_queue::PriorityQueue;
use crate::session::SessionData;
use rustc_hash::FxHashSet;
use sonic_rs::JsonValueTrait;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, Instant};
use tokio_stream::StreamExt;
use tracing::{error, info, warn};
use twilight_gateway::{ConfigBuilder, Message, Session, Shard, ShardId};
use twilight_model::gateway::event::{EventType, GatewayEventDeserializer};
use twilight_model::gateway::{CloseCode, OpCode};

#[derive(Default)]
struct SessionIdentity {
    id: Option<Arc<str>>,
    resume_url: Option<Arc<str>>,
}

/// A shard publishes its latest session here after every gateway message.
/// `run_shard` holds the `Shard` mutex for its whole lifetime (it owns the
/// stream), so readers must never lock the shard itself to snapshot sessions.
#[derive(Clone)]
pub struct SessionSlot {
    /// session_id + resume_url change together once per session. One lock and
    /// one Arc instead of two; the per-dispatch path only touches `sequence`.
    identity: Arc<parking_lot::RwLock<SessionIdentity>>,
    sequence: Arc<AtomicU64>,
    /// The identity of the shard this slot belongs to. Stored with the slot
    /// (not in a parallel vec) so it stays correct when slots are replaced or
    /// appended during a partial reshard, where totals can differ per slot.
    id: u32,
    total: u32,
    /// Identify-time fingerprint (intents + presence) captured at spawn. The
    /// shared config Arc can be mutated by a swap commit, so the fingerprint is
    /// frozen here: each persisted session describes the config it identified
    /// with.
    fingerprint: u64,
}

impl SessionSlot {
    fn new(id: u32, total: u32, ws_cfg: &WsConfig) -> Self {
        Self {
            identity: Arc::new(parking_lot::RwLock::new(SessionIdentity::default())),
            sequence: Arc::new(AtomicU64::new(0)),
            id,
            total,
            fingerprint: ws_cfg.identify_fingerprint(),
        }
    }

    pub fn id(&self) -> u32 {
        self.id
    }

    pub fn total(&self) -> u32 {
        self.total
    }

    /// Override the frozen fingerprint for shards built with a pending config:
    /// a swap's replacements identify with `new_config` while their runtime
    /// filtering still reads the canonical Arc, so their sessions must be
    /// stamped with the config actually sent in IDENTIFY.
    pub fn set_fingerprint(&mut self, fingerprint: u64) {
        self.fingerprint = fingerprint;
    }

    /// Hot path: one relaxed atomic store per dispatch, zero locks/allocations.
    fn publish_sequence(&self, seq: u64) {
        self.sequence.store(seq, Ordering::Relaxed);
    }

    /// Publish the restored sequence before the first dispatch; otherwise a
    /// shutdown persists seq 0 and boot RESUMEs at an invalid sequence.
    /// The compare_exchange keeps later dispatches from being overwritten.
    fn init_sequence(&self, seq: u64) {
        let _ = self
            .sequence
            .compare_exchange(0, seq, Ordering::Relaxed, Ordering::Relaxed);
    }

    /// Cold path: called only on READY/RESUMED and at connection start. One
    /// lock for both strings; allocates only when they actually change.
    fn publish_identity(&self, shard: &Shard) {
        let mut guard = self.identity.write();
        // Clear the previous id when the shard has NO session (fresh identify,
        // or a non-resumable InvalidSession). Otherwise a stale id survives and
        // shutdown persists it, wasting a doomed RESUME on the next boot.
        let new_id = shard.session().map(|s| Arc::from(s.id()));
        if guard.id.as_deref() != new_id.as_deref() {
            guard.id = new_id;
        }
        let url = shard.resume_url();
        if guard.resume_url.as_deref() != url {
            guard.resume_url = url.map(Arc::from);
        }
    }

    /// Snapshot for persistence, stamped with the spawn-time fingerprint rather
    /// than the mutable config, so boot discards sessions with stale intents.
    pub fn read(&self) -> SessionData {
        let (session_id, resume_url) = {
            let g = self.identity.read();
            (
                g.id.as_deref().unwrap_or("").to_string(),
                g.resume_url.as_deref().map(String::from),
            )
        };
        SessionData {
            session_id,
            sequence: self.sequence.load(Ordering::Relaxed),
            resume_url,
            total: self.total,
            identify_fingerprint: self.fingerprint,
        }
    }
}

/// READY/RESUMED only carry shard bookkeeping — their `d` is never inspected,
/// so they are handled straight from the header scan without a full parse.
fn record_ready(
    is_ready: bool,
    first_loop: &mut bool,
    expected: u32,
    shard_id: u32,
    single_ready_tx: &mut Option<tokio::sync::oneshot::Sender<()>>,
) {
    let first = *first_loop;
    if !is_ready {
        info!("{}/{}: Shard RESUMED", shard_id, expected);
    } else if first {
        info!("{}/{}: Shard READY", shard_id, expected);
    } else {
        info!("{}/{}: Shard reconnected and READY", shard_id, expected);
    }
    if first {
        *first_loop = false;
        // Signal readiness on either event: a resumed shard sends RESUMED,
        // not READY.
        if let Some(tx) = single_ready_tx.take() {
            let _ = tx.send(());
        }
    }
}

/// Publish everything the slot needs about a freshly created/rebuilt shard
/// before any dispatch arrives: identity (id + resume URL) and the session
/// sequence. Called at both shard creation points so a shutdown (or a
/// `spawn_ready_shard` retry) before the first dispatch still snapshots the
/// restored session intact instead of seq 0.
fn publish_session_start(slot: &SessionSlot, shard: &Shard) {
    // Seed the sequence BEFORE the identity becomes visible: a concurrent
    // saver must never observe a valid session id paired with seq 0.
    slot.init_sequence(shard.session().map(|s| s.sequence()).unwrap_or(0));
    slot.publish_identity(shard);
}

/// Guilds whose READY-replay GUILD_CREATE is suppressed; per-connection so
/// parallel shards stay independent, and timed from the last consumption.
type PendingReadyGuilds = Option<(FxHashSet<u64>, Instant)>;

/// Consume a pending guild id; the caller drops GUILD_CREATE but forwards
/// GUILD_DELETE. The set clears when empty or idle for 60 s.
fn take_ready_guild_at(pending: &mut PendingReadyGuilds, guild_id: u64, now: Instant) -> bool {
    // Force-expire only after 60 s of INACTIVITY, so a stale id can't suppress
    // a future create without cutting a slow, ongoing replay short.
    if pending.as_ref().is_some_and(|(_, last_seen)| {
        now.saturating_duration_since(*last_seen) >= Duration::from_secs(60)
    }) {
        pending.take();
        return false;
    }
    let was_pending = match pending.as_mut() {
        Some((ids, last_seen)) => {
            let removed = ids.remove(&guild_id);
            if removed {
                *last_seen = now;
            }
            removed
        }
        None => false,
    };
    if was_pending && pending.as_ref().is_some_and(|(ids, _)| ids.is_empty()) {
        pending.take();
    }
    was_pending
}

/// `d.id` from a GUILD_CREATE/GUILD_DELETE frame. Read it with a targeted
/// `get`; snowflakes are JSON strings, so parse the string.
fn guild_id_from_json(json: &str) -> Option<u64> {
    let value = sonic_rs::get(json, ["d", "id"]).ok()?;
    value
        .as_str()
        .and_then(|s| s.parse().ok())
        .or_else(|| value.as_u64())
}

#[allow(clippy::too_many_arguments)]
fn run_shard(
    shard_arc: Arc<tokio::sync::Mutex<Shard>>,
    session_slot: SessionSlot,
    queue: Arc<PriorityQueue>,
    ws_cfg: Arc<WsConfig>,
    active: Arc<AtomicBool>,
    expected_shards: u32,
    mut single_ready_tx: Option<tokio::sync::oneshot::Sender<()>>,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        let mut s = shard_arc.lock().await;
        let shard_id = s.id().number();
        publish_session_start(&session_slot, &s);
        let mut first_loop = true;
        // Backoff for consecutive connection failures. Rebuilding a Shard
        // discards twilight's own backoff state, so without this a fatal close
        // (bad token / disallowed intents) becomes a tight reconnect loop.
        const INITIAL_BACKOFF: Duration = Duration::from_secs(1);
        const MAX_BACKOFF: Duration = Duration::from_secs(30);
        // A "session" that dies almost immediately is a failure, not a
        // successful connection. Otherwise a gateway that accepts, sends READY,
        // then closes produces ~4 reconnects/sec per shard forever.
        const MIN_HEALTHY_SESSION: Duration = Duration::from_secs(10);
        // A close that invalidates the session or sequence requires a fresh
        // IDENTIFY; fatal config errors are included and never RESUMEd. The
        // fatal counter holds their backoff at MAX_BACKOFF. No give-up state:
        // losing coverage is worse than a slow retry.
        //
        // Codes come from Twilight's enum; 4006 is numeric (absent from it).
        // 4008 is excluded: the session stays valid, so RESUME wins.
        const REIDENTIFY_CLOSE_CODES: &[u16] = &[
            CloseCode::AuthenticationFailed as u16, // 4004 bad token
            CloseCode::AlreadyAuthenticated as u16, // 4005
            4006, // invalid session (not in Twilight's gateway enum)
            CloseCode::InvalidSequence as u16, // 4007
            CloseCode::SessionTimedOut as u16, // 4009
            CloseCode::InvalidShard as u16, // 4010
            CloseCode::ShardingRequired as u16, // 4011
            CloseCode::InvalidApiVersion as u16, // 4012
            CloseCode::InvalidIntents as u16, // 4013
            CloseCode::DisallowedIntents as u16, // 4014
        ];
        let mut backoff = INITIAL_BACKOFF;
        // Number of consecutive fatal closes (no healthy session in between).
        // Kept across reconnects so a bad config backs off hard instead of
        // looping; reset on any genuinely healthy session.
        let mut consecutive_fatal = 0u32;
        loop {
            let mut session_started = None;
            // Guild ids whose READY replay GUILD_CREATE is still expected.
            // Scoped to this connection, so parallel shards and reconnects are
            // independent. Populated on READY only when configured + GUILDS
            // intent is present.
            let mut pending_ready_guilds: PendingReadyGuilds = None;
            let mut must_reidentify = false;
            'brk: loop {
                match s.next().await {
                    Some(Ok(Message::Text(json))) => {
                        // Every early `continue` below means "this frame needs
                        // no payload parse". Only the final block parses `d`.
                        let header = GatewayEventDeserializer::from_json(&json);
                        // Control frames are counted by opcode here. Dispatch
                        // is counted by event type below, avoiding a doubled
                        // increment of the hottest counter.
                        #[cfg(feature = "metrics")]
                        if let Some(ref h) = header
                            && h.op() != OpCode::Dispatch as u8
                        {
                            METRICS.inc_gateway_frame(h.op());
                        }
                        // A dispatch (op==0) is "received" the moment Discord
                        // sends it — later filters move it from received to
                        // filtered_out, never backward. An unscannable header
                        // is treated as a dispatch with an unknown name.
                        #[cfg(feature = "metrics")]
                        let is_dispatch = header.as_ref().is_none_or(|h| h.op() == 0);
                        // Hot path: only dispatches advance the sequence, via one atomic store. Identity is set at READY/RESUMED, not here.
                        if header.as_ref().is_none_or(|h| h.op() == 0)
                            && let Some(session) = s.session()
                        {
                            session_slot.publish_sequence(session.sequence());
                        }

                        // Non-dispatch opcodes never carry a filterable `d`.
                        if let Some(ref h) = header
                            && h.op() != OpCode::Dispatch as u8
                        {
                            match OpCode::from(h.op()) {
                                Some(OpCode::Reconnect) => {
                                    info!("{}/{}: Shard RECONNECT", shard_id, expected_shards);
                                    break 'brk;
                                }
                                Some(OpCode::InvalidSession) => {
                                    // A non-resumable InvalidSession clears the
                                    // cached identity; a resumable one keeps it.
                                    // Break in both cases so the outer backoff
                                    // state machine handles the reconnect.
                                    session_slot.publish_identity(&s);
                                    break 'brk;
                                }
                                Some(_) => continue,
                                // Unknown opcode: fall through and let the full
                                // parse (and twilight) decide.
                                None => {}
                            }
                        }

                        // `route_key` borrows from `route_event_type`, so both
                        // live for the whole frame and the name is parsed once.
                        let route_event_type = header.and_then(|h| h.into_parts().2);
                        let route_key = route_event_type.as_deref().map(EventKey::parse);
                        // Start of the funnel: count ALL dispatch frames here,
                        // before FastFilter/subscription/ready-replay/active
                        // checks. Frames with a non-dispatch opcode that fell
                        // through the scan above are not dispatch events.
                        #[cfg(feature = "metrics")]
                        if is_dispatch {
                            METRICS.inc_events_received(
                                route_key.unwrap_or(EventKey::Unknown("UNKNOWN")),
                            );
                        }
                        let filter_guard = ws_cfg.event_filter();
                        // Borrowed Guard snapshot: no refcount RMW. Dropped
                        // before the next `.await`.
                        let filter = filter_guard.as_ref().map(|f| f.as_ref());
                        // READY/RESUMED are pure shard bookkeeping — no `d`.
                        // Handle them before the activity guard: even an
                        // inactive shard (warm swap / reshard) must still
                        // track its session.
                        if let Some(EventKey::Known(
                            kind @ (EventType::Ready | EventType::Resumed),
                        )) = route_key
                        {
                            // READY / RESUMED is the one "connection established"
                            // signal per connection. `session_started` resets at
                            // the top of every reconnect iteration, so a re-READY
                            // counts as a new connection, not a duplicate.
                            #[cfg(feature = "metrics")]
                            if session_started.is_none() {
                                METRICS.inc_shard_connection(if kind == EventType::Resumed {
                                    ShardConnectionEvent::Resumed
                                } else {
                                    ShardConnectionEvent::Identified
                                });
                            }
                            session_started.get_or_insert_with(Instant::now);
                            session_slot.publish_identity(&s);
                            // READY's `d.guilds` lists replays to suppress on this connection.
                            // Gate on the intents this shard identified with: during a swap the
                            // canonical config still reports the pre-swap intents.
                            if kind == EventType::Ready
                                && !ws_cfg.ready_creates()
                                && s.config()
                                    .intents()
                                    .contains(twilight_gateway::Intents::GUILDS)
                                && let Ok(envelope) = sonic_rs::from_str::<EventEnvelope>(&json)
                                && let Some(guilds) = envelope.data.and_then(|d| d.guilds)
                            {
                                let ids = guilds
                                    .into_iter()
                                    .filter_map(|g| g.id)
                                    .map(|id| id.get())
                                    .collect::<FxHashSet<_>>();
                                if !ids.is_empty() {
                                    pending_ready_guilds = Some((ids, Instant::now()));
                                }
                            }
                            record_ready(
                                kind == EventType::Ready,
                                &mut first_loop,
                                expected_shards,
                                shard_id,
                                &mut single_ready_tx,
                            );
                            // READY/RESUMED are also forwardable — clients that
                            // subscribe to them get the raw frame; otherwise they
                            // are pure bookkeeping and don't reach the queue.
                            let key = EventKey::Known(kind);
                            let subscribed = filter.is_some_and(|f| f.contains(&key));
                            if subscribed && active.load(Ordering::SeqCst) {
                                let priority = crate::config::WsConfig::priority_for(&key, filter);
                                #[cfg(feature = "metrics")]
                                let known_event = key.known();
                                if queue.push(json, priority) {
                                    #[cfg(feature = "metrics")]
                                    METRICS.inc_queued(known_event, priority);
                                }
                            } else {
                                #[cfg(feature = "metrics")]
                                METRICS
                                    .inc_filtered_out(key, crate::metrics::FilterReason::Lifecycle);
                            }
                            continue;
                        }

                        // Consume pending READY-replay ids. GUILD_CREATE
                        // replays are dropped; GUILD_DELETEs also consume the
                        // id but are ALWAYS forwarded (a delete is a real
                        // state change the client must see).
                        if matches!(
                            route_key,
                            Some(EventKey::Known(
                                EventType::GuildCreate | EventType::GuildDelete
                            ))
                        ) && pending_ready_guilds.is_some()
                        {
                            let is_create =
                                matches!(route_key, Some(EventKey::Known(EventType::GuildCreate)));
                            if let Some(id) = guild_id_from_json(&json)
                                && take_ready_guild_at(
                                    &mut pending_ready_guilds,
                                    id,
                                    Instant::now(),
                                )
                                && is_create
                            {
                                #[cfg(feature = "metrics")]
                                METRICS.inc_filtered_out(
                                    route_key.unwrap_or(EventKey::Unknown("UNKNOWN")),
                                    crate::metrics::FilterReason::ReadyReplay,
                                );
                                continue;
                            }
                        }

                        // One activity guard for every dispatch path, before
                        // any parsing — an inactive shard must not pay the
                        // parse cost or dispatch events.
                        if !active.load(Ordering::SeqCst) {
                            #[cfg(feature = "metrics")]
                            METRICS.inc_filtered_out(
                                route_key.unwrap_or(EventKey::Unknown("UNKNOWN")),
                                crate::metrics::FilterReason::InactiveShard,
                            );
                            continue;
                        }

                        if let Some(key) = route_key {
                            match ws_cfg.fast_filter_with(&key, filter) {
                                FastFilter::Drop => {
                                    #[cfg(feature = "metrics")]
                                    METRICS.inc_filtered_out(
                                        key,
                                        crate::metrics::FilterReason::NotSubscribed,
                                    );
                                    continue;
                                }
                                FastFilter::Ready(priority) => {
                                    #[cfg(feature = "metrics")]
                                    let known_event = key.known();
                                    if queue.push(json, priority) {
                                        #[cfg(feature = "metrics")]
                                        METRICS.inc_queued(known_event, priority);
                                    }
                                    continue;
                                }
                                FastFilter::NeedData => {} // fall through and parse `d`
                            }
                        }

                        // Reached for every message event (one parse shared
                        // with `should_broadcast_with`) and for channel/thread
                        // events whose filter needs `d`.
                        let envelope: EventEnvelope = match sonic_rs::from_str(&json) {
                            Ok(e) => e,
                            Err(e) => {
                                error!(
                                    shard=shard_id,
                                    error = %e,
                                    json_len = json.len(),
                                    "Failed to parse event envelope, skipping"
                                );
                                #[cfg(feature = "metrics")]
                                METRICS.inc_filtered_out(
                                    route_key.unwrap_or(EventKey::Unknown("UNKNOWN")),
                                    crate::metrics::FilterReason::ParseError,
                                );
                                continue;
                            }
                        };

                        let key = route_key.unwrap_or(EventKey::Unknown("UNKNOWN"));
                        if let Some(priority) =
                            ws_cfg.should_broadcast_with(&key, &envelope, filter)
                        {
                            #[cfg(feature = "metrics")]
                            let known_event = key.known();
                            if queue.push(json, priority) {
                                #[cfg(feature = "metrics")]
                                METRICS.inc_queued(known_event, priority);
                            }
                        } else {
                            // Failed a content filter (bot mode or watched
                            // channel). The exact sub-reason is not worth
                            // duplicating config.rs's logic to distinguish.
                            #[cfg(feature = "metrics")]
                            METRICS
                                .inc_filtered_out(key, crate::metrics::FilterReason::ContentFilter);
                        }
                    }
                    Some(Ok(Message::Close(e))) => {
                        if let Some(error) = e.as_ref() {
                            warn!(
                                shard=shard_id,
                                code = error.code,
                                reason = %error.reason,
                                "Shard closed"
                            );
                            // These codes mean Discord has rejected the session
                            // or sequence. Twilight leaves `Shard::session()`
                            // populated for gateway-initiated closes, so drop it
                            // below and send a fresh IDENTIFY instead of a
                            // doomed RESUME that would just close again.
                            if REIDENTIFY_CLOSE_CODES.contains(&error.code) {
                                must_reidentify = true;
                                consecutive_fatal = consecutive_fatal.saturating_add(1);
                                warn!(
                                    shard = shard_id,
                                    code = error.code,
                                    consecutive_fatal,
                                    "Session invalidated by gateway close, re-identifying"
                                );
                            } else {
                                // A non-fatal close (e.g. plain Reconnect or a
                                // transient transport error) is not evidence of
                                // a bad config — stop the fatal backoff ramp.
                                consecutive_fatal = 0;
                            }
                        }
                        break 'brk;
                    }
                    Some(Err(e)) => {
                        error!(shard=shard_id, error = %e, "Shard error");
                        break 'brk;
                    }
                    None => break 'brk,
                }
            }

            // Single end-of-connection site: reached once from every
            // `break 'brk` path (close, error, EOF, reconnect, invalid session)
            // before the reconnect/backoff work starts. Gate on an established
            // session so a failed connect is not counted as a disconnect.
            #[cfg(feature = "metrics")]
            if session_started.is_some() {
                METRICS.inc_shard_connection(ShardConnectionEvent::Disconnected);
            }

            // Only a session that lasted a meaningful amount of time resets
            // the backoff. A connect → READY → immediate close is a failure,
            // not a healthy session. A fatal close must not earn the 250 ms
            // retry, even for a healthy session.
            let healthy = session_started.is_some_and(|t| t.elapsed() >= MIN_HEALTHY_SESSION);
            if healthy && !must_reidentify {
                backoff = INITIAL_BACKOFF;
                consecutive_fatal = 0;
                tokio::time::sleep(Duration::from_millis(250)).await;
            } else {
                // A fatal close (bad token / invalid intents / invalidated
                // session) that ended an otherwise >=10s healthy session must
                // NOT reset backoff: re-identifying would just fail again, and
                // a 250ms retry would hammer Discord. Keep the capped backoff
                // and the consecutive-fatal counter instead.
                if consecutive_fatal > 0 {
                    // Fatal config error: re-identify will likely fail again.
                    // Do not hammer Discord's identify endpoint with a short
                    // backoff — hold at the cap between attempts. There is no
                    // give-up state (coverage loss is worse); backoff holds at
                    // the ceiling.
                    backoff = MAX_BACKOFF;
                }
                tokio::time::sleep(backoff).await;
                backoff = (backoff * 2).min(MAX_BACKOFF);
            }

            let config = s.config().clone();
            // `Shard::with_config` takes the session/resume_url out of the
            // config at construction, so `config` here never carries them —
            // they are re-applied explicitly below. On forced re-identify,
            // apply neither so the new shard has no session and connects with
            // an IDENTIFY rather than a doomed RESUME.
            let (session_data, resume_url) = if must_reidentify {
                (None, None)
            } else {
                (
                    s.session()
                        .map(|sess| (sess.sequence(), sess.id().to_string())),
                    s.resume_url().map(String::from),
                )
            };
            drop(s);

            let mut builder = ConfigBuilder::from(config);
            if let Some((seq, id)) = session_data {
                builder = builder.session(Session::new(seq, id));
            }
            if let Some(url) = resume_url {
                builder = builder.resume_url(url);
            }
            let new_shard =
                Shard::with_config(ShardId::new(shard_id, expected_shards), builder.build());
            s = shard_arc.lock().await;
            *s = new_shard;
            // After a forced re-identify the new shard has no session/resume
            // URL, so this clears the cached identity. Shutdown cannot persist
            // a session that triggers a doomed RESUME on boot.
            // Seed the sequence from the rebuilt shard too — a RESUME carries a
            // valid seq even before the first dispatch.
            publish_session_start(&session_slot, &s);
        }
    })
}

/// Apply a saved session (if any) to a base shard config. Shared by cold
/// start and one-at-a-time reidentify so resume semantics cannot drift.
fn with_resume(
    base: twilight_gateway::Config,
    saved: Option<&SessionData>,
) -> twilight_gateway::Config {
    let Some(data) = saved else {
        return base;
    };
    let mut builder = ConfigBuilder::from(base);
    if let Some(ref url) = data.resume_url {
        builder = builder.resume_url(url.clone());
    }
    builder
        .session(Session::new(data.sequence, data.session_id.clone()))
        .build()
}

pub async fn spawn_single_shard(
    base: twilight_gateway::Config,
    shard_id: u32,
    total: u32,
    saved: Option<&SessionData>,
    queue: Arc<PriorityQueue>,
    ws_cfg: Arc<WsConfig>,
    active: Arc<AtomicBool>,
) -> (
    Arc<tokio::sync::Mutex<Shard>>,
    tokio::sync::oneshot::Receiver<()>,
    tokio::task::JoinHandle<()>,
    SessionSlot,
) {
    // `base` is built once per batch and cloned here. Config<InMemoryQueue>'s
    // Clone shares the identify queue and TLS connector, so every shard in a
    // batch uses one rate-limit runner instead of competing ones.
    let c = with_resume(base, saved);
    let shard = Shard::with_config(ShardId::new(shard_id, total), c);
    let shard_arc = Arc::new(tokio::sync::Mutex::new(shard));

    let (single_ready_tx, single_ready_rx) = tokio::sync::oneshot::channel();
    let slot = SessionSlot::new(shard_id, total, &ws_cfg);
    let handle = run_shard(
        shard_arc.clone(),
        slot.clone(),
        queue.clone(),
        ws_cfg.clone(),
        active.clone(),
        total,
        Some(single_ready_tx),
    );

    (shard_arc, single_ready_rx, handle, slot)
}

pub struct ShardClient {
    pub shards: Vec<Arc<tokio::sync::Mutex<Shard>>>,
    pub handles: Vec<tokio::task::JoinHandle<()>>,
    pub shard_active: Vec<Arc<AtomicBool>>,
    pub session_slots: Vec<SessionSlot>,
}

impl ShardClient {
    /// Replace one shard in place (warm swap / reshard). Returns the old parts
    /// so the caller can abort the old task and close its connection.
    pub fn replace_shard(
        &mut self,
        index: usize,
        shard: Arc<tokio::sync::Mutex<Shard>>,
        handle: tokio::task::JoinHandle<()>,
        active: Arc<AtomicBool>,
        slot: SessionSlot,
    ) -> (tokio::task::JoinHandle<()>, Arc<AtomicBool>) {
        let old_handle = std::mem::replace(&mut self.handles[index], handle);
        let old_active = std::mem::replace(&mut self.shard_active[index], active);
        self.shards[index] = shard;
        self.session_slots[index] = slot;
        (old_handle, old_active)
    }

    /// Add a new shard to the end (the high half of a reshard).
    pub fn push_shard(
        &mut self,
        shard: Arc<tokio::sync::Mutex<Shard>>,
        handle: tokio::task::JoinHandle<()>,
        active: Arc<AtomicBool>,
        slot: SessionSlot,
    ) {
        self.shards.push(shard);
        self.handles.push(handle);
        self.shard_active.push(active);
        self.session_slots.push(slot);
    }

    /// Abort a single old shard after its replacement is live. The slot is
    /// overwritten by `replace_shard`, so live-shard count is unchanged.
    pub fn retire_shard(handle: tokio::task::JoinHandle<()>, active: Arc<AtomicBool>) {
        active.store(false, Ordering::SeqCst);
        handle.abort();
    }

    /// Stop dispatching without aborting the tasks. Used when a replacement
    /// bot with the same queue is live: deactivating the old shards
    /// synchronously closes the window where both sets push duplicate events.
    pub fn deactivate(&self) {
        for flag in &self.shard_active {
            flag.store(false, Ordering::SeqCst);
        }
    }

    /// Stops all shard tasks. Sessions are persisted separately and resume on
    /// the next boot regardless. Aborting drops each task's `Shard` guard,
    /// which closes the socket.
    pub fn abort(&self) {
        self.deactivate();
        for handle in &self.handles {
            handle.abort();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::SocketConfig;

    #[test]
    fn ready_guild_replay_suppression() {
        // Both GUILD_CREATE and GUILD_DELETE carry the guild id in `d.id`.
        assert_eq!(
            guild_id_from_json(r#"{"t":"GUILD_CREATE","op":0,"d":{"id":"42"}}"#),
            Some(42)
        );
        assert_eq!(
            guild_id_from_json(r#"{"t":"GUILD_DELETE","op":0,"d":{"id":"42"}}"#),
            Some(42)
        );
        assert_eq!(
            guild_id_from_json(r#"{"t":"GUILD_CREATE","op":0,"d":{}}"#),
            None
        );

        // Each connection owns its own set: two disjoint sets coexist without
        // clobbering each other.
        let mut shard_a: PendingReadyGuilds =
            Some(([42u64, 43].into_iter().collect(), Instant::now()));
        let mut shard_b: PendingReadyGuilds = Some(([99u64].into_iter().collect(), Instant::now()));
        let now = Instant::now();
        assert!(take_ready_guild_at(&mut shard_a, 42, now)); // CREATE -> dropped
        assert!(take_ready_guild_at(&mut shard_b, 99, now)); // DELETE -> forwarded
        // shard_a still holds 43; shard_b's set is now empty and cleared.
        assert!(shard_a.is_some());
        assert!(shard_b.is_none());
        assert!(take_ready_guild_at(&mut shard_a, 43, now));
        assert!(shard_a.is_none(), "set clears when everything resolves");
        assert!(
            !take_ready_guild_at(&mut shard_a, 42, now),
            "future creates pass through"
        );

        // 60s of IDLE time forces stale entries out so they can't suppress a
        // later legitimate GUILD_CREATE.
        let mut expired: PendingReadyGuilds = Some((
            [7u64].into_iter().collect(),
            Instant::now() - Duration::from_secs(61),
        ));
        assert!(!take_ready_guild_at(&mut expired, 7, Instant::now()));
        assert!(expired.is_none());
    }

    #[test]
    fn ready_replay_expiry_follows_activity_not_ready_time() {
        let start = Instant::now();
        let recent = start - Duration::from_secs(59);
        let old = start - Duration::from_secs(61);
        let mut pending: PendingReadyGuilds = Some(([1u64, 2, 3].into_iter().collect(), recent));

        // Each successful playout (59s apart) refreshes the idle clock, so a
        // replay lasting well over 60s is never cut off mid-stream.
        for (at, id) in [
            (start, 1),
            (start + Duration::from_secs(59), 2),
            (start + Duration::from_secs(118), 3),
        ] {
            assert!(take_ready_guild_at(&mut pending, id, at));
        }
        assert!(pending.is_none(), "the set clears when fully resolved");

        // Total inactivity still expires: nothing consumed the id for 60s.
        let mut idle: PendingReadyGuilds = Some(([9u64, 10].into_iter().collect(), old));
        assert!(!take_ready_guild_at(
            &mut idle,
            9,
            old + Duration::from_secs(60)
        ));
        assert!(idle.is_none());

        // GUILD_DELETEs consume ids too; they refresh the clock and are still
        // forwarded by the caller.
        let mut with_delete: PendingReadyGuilds = Some(([42u64, 43].into_iter().collect(), start));
        assert!(take_ready_guild_at(
            &mut with_delete,
            42,
            start + Duration::from_secs(1)
        ));
        assert!(take_ready_guild_at(
            &mut with_delete,
            43,
            start + Duration::from_secs(60)
        ));
        assert!(with_delete.is_none());
    }

    #[test]
    fn session_slot_snapshot_semantics() {
        // ---- read() snapshot fields ----
        let cfg = WsConfig::new();
        let spawn_fp = cfg.identify_fingerprint();
        let mut slot = SessionSlot::new(3, 8, &cfg);

        let data = slot.read();
        assert_eq!(slot.id(), 3);
        assert_eq!(slot.total(), 8);
        assert_eq!(data.session_id, "");
        assert_eq!(data.sequence, 0);
        assert_eq!(data.resume_url, None);
        assert_eq!(data.total, 8);
        assert_eq!(data.identify_fingerprint, spawn_fp);

        // ---- canonical config mutation doesn't change the slot fingerprint ----
        cfg.update_from_socket(&SocketConfig {
            intents: Some(513),
            ..Default::default()
        });
        assert_ne!(cfg.identify_fingerprint(), spawn_fp);

        let data = slot.read();
        assert_eq!(data.identify_fingerprint, spawn_fp);

        // ---- set_fingerprint() override ----
        // A swap's replacements identify with the new config even though the
        // canonical Arc may still be the old one at save time.
        let swapped_fp = cfg.identify_fingerprint();
        slot.set_fingerprint(swapped_fp);
        assert_eq!(slot.read().identify_fingerprint, swapped_fp);
        slot.set_fingerprint(99);
        let data = slot.read();
        assert_eq!(data.identify_fingerprint, 99);
        assert_eq!(data.total, 8, "the override touches only the fingerprint");

        // ---- init_sequence seeds 0 -> saved but never regresses ----
        let cfg = WsConfig::new();
        let slot = SessionSlot::new(0, 1, &cfg);

        // A restored session's seq is published at shard creation even before
        // the first dispatch — that is what survives a SIGTERM before READY.
        slot.init_sequence(1234);
        assert_eq!(slot.read().sequence, 1234);

        // Rebuilding with no session (seq 0) must not clobber the checkpoint.
        slot.init_sequence(0);
        assert_eq!(
            slot.read().sequence,
            1234,
            "seq 0 must not overwrite a good value"
        );

        // ---- publish_sequence advances; a stale seed can't regress it ----
        slot.publish_sequence(2000);
        slot.init_sequence(1234);
        assert_eq!(
            slot.read().sequence,
            2000,
            "seed must not regress a checkpoint"
        );

        slot.publish_sequence(3000);
        assert_eq!(
            slot.read().sequence,
            3000,
            "publish must advance the checkpoint"
        );
        slot.init_sequence(2000);
        assert_eq!(
            slot.read().sequence,
            3000,
            "stale seed must not regress an advanced checkpoint"
        );
    }

    #[test]
    fn message_frames_reach_the_single_parse_path() {
        // `GatewayEventDeserializer::from_json` is only a header scanner
        // (op/t/s) — it never validates `d`. With the unified path every
        // message event is routed to NeedData, even in mode ALL, so the one
        // EventEnvelope parse in run_shard is the sole fail-closed gate.
        let all = SocketConfig {
            event_config: Some(serde_json::json!({"messages": {"bot_messages": true}})),
            ..Default::default()
        }
        .into_ws_config();
        for name in [
            "MESSAGE_CREATE",
            "MESSAGE_UPDATE",
            "MESSAGE_DELETE",
            "MESSAGE_DELETE_BULK",
        ] {
            assert!(
                matches!(
                    all.fast_filter_with(&EventKey::parse(name), None),
                    FastFilter::NeedData
                ),
                "{name} must reach the parse path"
            );
        }

        let malformed = r#"{"t":"MESSAGE_CREATE","op":0,"s":1,"d":{"guild_id":"nope"}}"#;
        assert!(
            GatewayEventDeserializer::from_json(malformed).is_some(),
            "header scan must accept a frame with malformed d"
        );
        assert!(
            sonic_rs::from_str::<EventEnvelope>(malformed).is_err(),
            "the single parse drops this frame"
        );

        // Missing `d` parses as data=None; should_broadcast_with fails closed.
        let missing = r#"{"t":"MESSAGE_UPDATE","op":0,"s":2}"#;
        assert!(GatewayEventDeserializer::from_json(missing).is_some());
        let envelope = sonic_rs::from_str::<EventEnvelope>(missing).unwrap();
        assert_eq!(
            all.should_broadcast_with(&EventKey::parse("MESSAGE_UPDATE"), &envelope, None),
            None
        );

        // A well-formed `d` is forwarded by that same path.
        let valid = r#"{"t":"MESSAGE_CREATE","op":0,"s":3,"d":{"guild_id":"1","channel_id":"2"}}"#;
        let envelope = sonic_rs::from_str::<EventEnvelope>(valid).unwrap();
        assert!(
            all.should_broadcast_with(&EventKey::parse("MESSAGE_CREATE"), &envelope, None)
                .is_some()
        );
    }
}
