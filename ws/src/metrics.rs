use crate::config::{EventKey, FilterKind, WsConfig};
use crate::priority_queue::Priority;
use crate::socket::BotMap;
use dashmap::DashMap;
use rustc_hash::FxBuildHasher;
use std::fmt::Write as _;
use std::io;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tracing::info;
use twilight_gateway::EventType;
use twilight_model::gateway::OpCode;

/// Escape a wire-derived string for use inside a Prometheus label value.
fn escape_label(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for c in s.chars() {
        match c {
            '\\' => out.push_str("\\\\"),
            '"' => out.push_str("\\\""),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            _ => out.push(c),
        }
    }
    out
}

/// Indexed by `Priority::index()`.
const PRIORITY_LABELS: [&str; 3] = ["high", "medium", "low"];

/// Cache-line padding so hot counters on different cores don't bounce the
/// same line (false sharing) at high event rates.
#[repr(align(64))]
struct PaddedCounter(AtomicU64);

/// One slot per known EventType. Indexed by the enum discriminant, so the
/// per-event cost is one array index + one atomic add — no hashing, no shard
/// lock. The name is cached lazily for rendering. `align(64)` keeps the hot
/// MESSAGE_CREATE/UPDATE counters on separate cache lines.
#[repr(align(64))]
struct EventCounter {
    name: OnceLock<&'static str>,
    count: AtomicU64,
    /// Filtered-out counts by `FilterReason` — colocated with the received
    /// counter so one array index serves both, no DashMap on the hot path.
    filtered: [AtomicU64; FilterReason::COUNT],
    /// Events of this type accepted by the queue, per priority. This is the
    /// single queued/proxied counter: both "by priority" and "by type" panels
    /// read it, so nothing is counted twice.
    queued: [AtomicU64; 3],
}

impl EventCounter {
    const fn new() -> Self {
        Self {
            name: OnceLock::new(),
            count: AtomicU64::new(0),
            filtered: [const { AtomicU64::new(0) }; FilterReason::COUNT],
            queued: [const { AtomicU64::new(0) }; 3],
        }
    }
}

/// Headroom above the current EventType variant count so a discriminant can
/// index directly (and a future twilight upgrade adding a few variants does
/// not silently drop metrics). Memory cost is ~32 KB with 64-byte alignment.
const EVENT_SLOTS: usize = 512;

/// Why a dispatch never reached the queue. Enum instead of strings so the
/// hot path pays one `as usize` instead of a linear string scan.
#[derive(Clone, Copy)]
#[repr(u8)]
pub enum FilterReason {
    NotSubscribed,
    ReadyReplay,
    InactiveShard,
    ContentFilter,
    ParseError,
    /// READY/RESUMED are gateway bookkeeping, never proxied to clients.
    Lifecycle,
}

impl FilterReason {
    const NAME: [&str; 6] = [
        "not_subscribed",
        "ready_replay",
        "inactive_shard",
        "content_filter",
        "parse_error",
        "lifecycle",
    ];
    const COUNT: usize = 6;
    fn index(self) -> usize {
        self as usize
    }
}

/// How a shard connection was established, or that it ended.
#[derive(Clone, Copy)]
#[repr(u8)]
pub enum ShardConnectionEvent {
    Identified,
    Resumed,
    Disconnected,
}

impl ShardConnectionEvent {
    const NAME: [&str; 3] = ["identified", "resumed", "disconnected"];
    fn index(self) -> usize {
        self as usize
    }
}

/// Why an event left the queue without reaching a client.
#[derive(Clone, Copy)]
#[repr(u8)]
pub enum DropReason {
    /// An incoming event was rejected at the byte cap.
    ByteCap,
    /// An already-queued event was evicted to make room.
    Evicted,
}

impl DropReason {
    const NAME: [&str; 2] = ["byte_cap", "evicted"];
    fn index(self) -> usize {
        self as usize
    }
}

pub struct Metrics {
    /// Instrumentation is inert unless WS_METRICS_PORT is set.
    enabled: bool,
    /// ALL op=0 dispatch frames, counted at the header scan before any filter.
    events_received: [EventCounter; EVENT_SLOTS],
    /// Unknown names (forward compatibility) use the string map.
    unknown_received: DashMap<String, AtomicU64, FxBuildHasher>,
    /// Filtered-out events with unknown wire names (rare forward-compat).
    unknown_filtered: DashMap<String, [AtomicU64; FilterReason::COUNT], FxBuildHasher>,
    /// Every gateway frame by opcode (0..255).
    gateway_frames: [AtomicU64; 256],
    /// Shard connections established/ended, by event.
    shard_connections: [AtomicU64; ShardConnectionEvent::NAME.len()],
    /// Queued events with an unrecognised wire name (rare). Keeps the
    /// priority breakdown complete without per-name allocation.
    unknown_queued: [AtomicU64; 3],
    /// Events discarded by the queue, by reason.
    events_dropped: [AtomicU64; 2],
    /// Events popped from the queue and returned to a client.
    events_delivered: [PaddedCounter; 3],
}

impl Metrics {
    // `Default` is deliberately not implemented: the lazy global is the only
    // production constructor, so a second way to build one would be redundant.
    #[allow(clippy::new_without_default)]
    pub fn new() -> Self {
        assert!(
            (EventType::WebhooksUpdate as usize) < EVENT_SLOTS,
            "EVENT_SLOTS too small for EventType"
        );
        let events_received: [EventCounter; EVENT_SLOTS] =
            std::array::from_fn(|_| EventCounter::new());
        Self {
            enabled: false,
            events_received,
            unknown_received: DashMap::with_hasher(FxBuildHasher),
            unknown_filtered: DashMap::with_hasher(FxBuildHasher),
            gateway_frames: std::array::from_fn(|_| AtomicU64::new(0)),
            shard_connections: [const { AtomicU64::new(0) }; ShardConnectionEvent::NAME.len()],
            unknown_queued: [const { AtomicU64::new(0) }; 3],
            events_dropped: [const { AtomicU64::new(0) }; 2],
            events_delivered: [
                PaddedCounter(AtomicU64::new(0)),
                PaddedCounter(AtomicU64::new(0)),
                PaddedCounter(AtomicU64::new(0)),
            ],
        }
    }

    /// Enables instrumentation. Only exists when the `metrics` feature is on,
    /// so calling it with the feature off is a compile error rather than a
    /// silent no-op.
    #[cfg(feature = "metrics")]
    pub fn with_enabled(mut self, enabled: bool) -> Self {
        self.enabled = enabled;
        self
    }

    /// Count one dispatch frame. Called at the header scan, before any filter.
    pub fn inc_events_received(&self, key: EventKey<'_>) {
        if !self.enabled {
            return;
        }
        match key {
            EventKey::Known(event) => {
                let idx = event as usize;
                // Future twilight versions adding beyond EVENT_SLOTS variants
                // must not panic the event path; skip the metric instead.
                if idx >= EVENT_SLOTS {
                    return;
                }
                let slot = &self.events_received[idx];
                // get_or_init avoids re-evaluating name() once the slot is warm
                // (~1 ns — a clarity win, not a measurable speedup).
                slot.name.get_or_init(|| event.name().unwrap_or("UNKNOWN"));
                slot.count.fetch_add(1, Ordering::Relaxed);
            }
            EventKey::Unknown(name) => {
                // Rare forward-compatibility names get their own label; no cap
                // is needed because Discord's event set is finite.
                // The occupied case is the hot one: `get` avoids allocating
                // a `String` for the key on every repeated unknown event.
                if let Some(counter) = self.unknown_received.get(name) {
                    counter.fetch_add(1, Ordering::Relaxed);
                } else {
                    // `or_insert_with` returns any entry inserted between `get` and
                    // `entry`, so every concurrent first sight still counts once.
                    self.unknown_received
                        .entry(name.to_owned())
                        .or_insert_with(|| AtomicU64::new(0))
                        .fetch_add(1, Ordering::Relaxed);
                }
            }
        }
    }

    /// Count a gateway frame by its (u8) opcode.
    pub fn inc_gateway_frame(&self, opcode: u8) {
        if !self.enabled {
            return;
        }
        self.gateway_frames[opcode as usize].fetch_add(1, Ordering::Relaxed);
    }

    /// Count a shard connection lifecycle transition.
    pub fn inc_shard_connection(&self, event: ShardConnectionEvent) {
        if !self.enabled {
            return;
        }
        self.shard_connections[event.index()].fetch_add(1, Ordering::Relaxed);
    }

    /// Count a dispatch that was filtered out. Known events use the same
    /// array slot as `inc_events_received` — one index, no hash, no lock.
    pub fn inc_filtered_out(&self, key_or_name: EventKey<'_>, reason: FilterReason) {
        if !self.enabled {
            return;
        }
        match key_or_name {
            EventKey::Known(event) => {
                let idx = event as usize;
                if idx < EVENT_SLOTS {
                    self.events_received[idx].filtered[reason.index()]
                        .fetch_add(1, Ordering::Relaxed);
                }
            }
            EventKey::Unknown(name) => {
                if let Some(counters) = self.unknown_filtered.get(name) {
                    counters[reason.index()].fetch_add(1, Ordering::Relaxed);
                } else {
                    self.unknown_filtered
                        .entry(name.to_owned())
                        .or_insert_with(|| [const { AtomicU64::new(0) }; FilterReason::COUNT])
                        [reason.index()]
                    .fetch_add(1, Ordering::Relaxed);
                }
            }
        }
    }

    /// Count an event accepted by the priority queue. The same counter feeds
    /// both the priority and event-type breakdowns — one atomic add per event.
    pub fn inc_queued(&self, event: Option<EventType>, priority: Priority) {
        if !self.enabled {
            return;
        }
        let p = priority.index();
        match event {
            Some(event) => {
                let idx = event as usize;
                if idx < EVENT_SLOTS {
                    let slot = &self.events_received[idx];
                    slot.name.get_or_init(|| event.name().unwrap_or("UNKNOWN"));
                    slot.queued[p].fetch_add(1, Ordering::Relaxed);
                }
            }
            None => {
                self.unknown_queued[p].fetch_add(1, Ordering::Relaxed);
            }
        }
    }

    /// Count an event the queue discarded.
    pub fn inc_dropped(&self, reason: DropReason) {
        if !self.enabled {
            return;
        }
        self.events_dropped[reason.index()].fetch_add(1, Ordering::Relaxed);
    }

    /// Count an event popped from the queue and returned to a client.
    pub fn inc_delivered(&self, priority: Priority) {
        if !self.enabled {
            return;
        }
        self.events_delivered[priority.index()]
            .0
            .fetch_add(1, Ordering::Relaxed);
    }

    /// `active_bots`/`active_shards`/`watched` are passed in by the scrape
    /// path, derived from the live BotMap — no duplicate counters to keep in
    /// sync. `watched` holds one rule count per `FilterKind`.
    pub fn render(
        &self,
        queue_len: (usize, usize, usize),
        active_bots: usize,
        active_shards: usize,
        watched: [usize; 2],
    ) -> String {
        let mut out = String::with_capacity(4096);

        out.push_str("# HELP ws_events_received_total Total events received by type\n");
        out.push_str("# TYPE ws_events_received_total counter\n");
        // Emit only event types actually seen — a series that has never had a
        // sample is noise, and Prometheus does not create it until first use.
        let mut pseudo = 0u64;
        for slot in self.events_received.iter() {
            let count = slot.count.load(Ordering::Relaxed);
            if count == 0 {
                continue;
            }
            match slot.name.get() {
                Some(&"UNKNOWN") | None => pseudo += count,
                Some(name) => {
                    let _ = writeln!(
                        out,
                        "ws_events_received_total{{event_type=\"{name}\"}} {count}"
                    );
                }
            }
        }
        for entry in self.unknown_received.iter() {
            // A literal "UNKNOWN" wire name is the same label set as the
            // pseudo-event bucket above; merge it instead of emitting a
            // duplicate series.
            if entry.key() == "UNKNOWN" {
                pseudo += entry.value().load(Ordering::Relaxed);
                continue;
            }
            // Unknown event names come from the gateway wire. Escape them so a
            // malicious/odd name cannot inject extra Prometheus label lines.
            let name = escape_label(entry.key());
            let _ = writeln!(
                out,
                "ws_events_received_total{{event_type=\"{}\"}} {}",
                name,
                entry.value().load(Ordering::Relaxed)
            );
        }
        if pseudo > 0 {
            let _ = writeln!(
                out,
                "ws_events_received_total{{event_type=\"UNKNOWN\"}} {pseudo}"
            );
        }

        out.push_str("\n# HELP ws_gateway_frames_total Total control (non-dispatch) gateway frames by opcode\n");
        out.push_str("# TYPE ws_gateway_frames_total counter\n");
        // Opcodes are numeric; a zero-valued frame type is not interesting, so
        // only observed opcodes are rendered (no label blow-up from 256 slots).
        for (opcode, counter) in self.gateway_frames.iter().enumerate() {
            let count = counter.load(Ordering::Relaxed);
            if count != 0 {
                // Twilight's OpCode has no name() — map the ones it defines to
                // readable labels, fall back to the number for unknown ones.
                let label = match OpCode::from(opcode as u8) {
                    Some(OpCode::Dispatch) => "dispatch",
                    Some(OpCode::Heartbeat) => "heartbeat",
                    Some(OpCode::HeartbeatAck) => "heartbeat_ack",
                    Some(OpCode::Hello) => "hello",
                    Some(OpCode::InvalidSession) => "invalid_session",
                    Some(OpCode::Reconnect) => "reconnect",
                    Some(OpCode::Identify) => "identify",
                    Some(OpCode::Resume) => "resume",
                    Some(OpCode::PresenceUpdate) => "presence_update",
                    Some(OpCode::VoiceStateUpdate) => "voice_state_update",
                    Some(OpCode::RequestGuildMembers) => "request_guild_members",
                    Some(_) | None => continue, // unknown/future opcode — no label
                };
                let _ = writeln!(out, "ws_gateway_frames_total{{opcode=\"{label}\"}} {count}");
            }
        }

        out.push_str(
            "\n# HELP ws_shard_connections_total Total shard connections by lifecycle event\n",
        );
        out.push_str("# TYPE ws_shard_connections_total counter\n");
        for (idx, event) in ShardConnectionEvent::NAME.iter().enumerate() {
            let _ = writeln!(
                out,
                "ws_shard_connections_total{{event=\"{event}\"}} {}",
                self.shard_connections[idx].load(Ordering::Relaxed)
            );
        }

        out.push_str(
            "\n# HELP ws_events_filtered_out_total Total events filtered out by type and reason\n",
        );
        out.push_str("# TYPE ws_events_filtered_out_total counter\n");
        // Only observed combinations get a series. Pseudo events render as
        // "UNKNOWN" and accumulate so a literal "UNKNOWN" wire name merges into
        // the same series.
        let mut pseudo_filtered = [0u64; FilterReason::COUNT];
        for slot in self.events_received.iter() {
            let Some(name) = slot.name.get() else {
                continue;
            };
            if *name == "UNKNOWN" {
                for (idx, count) in slot.filtered.iter().enumerate() {
                    pseudo_filtered[idx] += count.load(Ordering::Relaxed);
                }
                continue;
            }
            for (idx, reason) in FilterReason::NAME.iter().enumerate() {
                let count = slot.filtered[idx].load(Ordering::Relaxed);
                if count != 0 {
                    let _ = writeln!(
                        out,
                        "ws_events_filtered_out_total{{event_type=\"{name}\",reason=\"{reason}\"}} {count}"
                    );
                }
            }
        }
        // Unknown wire names (rare).
        for entry in self.unknown_filtered.iter() {
            if entry.key() == "UNKNOWN" {
                for (idx, count) in entry.value().iter().enumerate() {
                    pseudo_filtered[idx] += count.load(Ordering::Relaxed);
                }
                continue;
            }
            let name = escape_label(entry.key());
            for (idx, reason) in FilterReason::NAME.iter().enumerate() {
                let count = entry.value()[idx].load(Ordering::Relaxed);
                if count != 0 {
                    let _ = writeln!(
                        out,
                        "ws_events_filtered_out_total{{event_type=\"{name}\",reason=\"{reason}\"}} {count}"
                    );
                }
            }
        }
        for (idx, reason) in FilterReason::NAME.iter().enumerate() {
            let count = pseudo_filtered[idx];
            if count != 0 {
                let _ = writeln!(
                    out,
                    "ws_events_filtered_out_total{{event_type=\"UNKNOWN\",reason=\"{reason}\"}} {count}"
                );
            }
        }

        // One family for both breakdowns. `sum by (priority)` gives the
        // funnel/queue graph, `sum by (event_type)` gives "what got proxied".
        // READY/RESUMED have no series here unless a client subscribed to them.
        out.push_str("\n# HELP ws_events_queued_total Total events accepted by the queue\n");
        out.push_str("# TYPE ws_events_queued_total counter\n");
        // Pseudo events render as "UNKNOWN"; accumulate them together with
        // the nameless-event counters so each priority is one merged series.
        let mut pseudo_queued = [0u64; PRIORITY_LABELS.len()];
        for slot in self.events_received.iter() {
            let Some(name) = slot.name.get() else {
                continue;
            };
            if *name == "UNKNOWN" {
                for (p, count) in slot.queued.iter().enumerate() {
                    pseudo_queued[p] += count.load(Ordering::Relaxed);
                }
                continue;
            }
            for (p, label) in PRIORITY_LABELS.iter().enumerate() {
                let count = slot.queued[p].load(Ordering::Relaxed);
                if count != 0 {
                    let _ = writeln!(
                        out,
                        "ws_events_queued_total{{event_type=\"{name}\",priority=\"{label}\"}} {count}"
                    );
                }
            }
        }
        for (p, count) in self.unknown_queued.iter().enumerate() {
            pseudo_queued[p] += count.load(Ordering::Relaxed);
        }
        for (p, label) in PRIORITY_LABELS.iter().enumerate() {
            let count = pseudo_queued[p];
            if count != 0 {
                let _ = writeln!(
                    out,
                    "ws_events_queued_total{{event_type=\"UNKNOWN\",priority=\"{label}\"}} {count}"
                );
            }
        }
        out.push_str("\n# HELP ws_events_dropped_total Total events dropped by reason\n");
        out.push_str("# TYPE ws_events_dropped_total counter\n");
        for (idx, reason) in DropReason::NAME.iter().enumerate() {
            let _ = writeln!(
                out,
                "ws_events_dropped_total{{reason=\"{reason}\"}} {}",
                self.events_dropped[idx].load(Ordering::Relaxed)
            );
        }

        out.push_str("\n# HELP ws_events_delivered_total Total events delivered by priority\n");
        out.push_str("# TYPE ws_events_delivered_total counter\n");
        for (label, priority) in [
            ("high", Priority::High),
            ("medium", Priority::Medium),
            ("low", Priority::Low),
        ] {
            let _ = writeln!(
                out,
                "ws_events_delivered_total{{priority=\"{label}\"}} {}",
                self.events_delivered[priority.index()]
                    .0
                    .load(Ordering::Relaxed)
            );
        }

        out.push_str("\n# HELP ws_active_bots Number of active bot instances\n");
        out.push_str("# TYPE ws_active_bots gauge\n");
        let _ = writeln!(out, "ws_active_bots {active_bots}");

        out.push_str("\n# HELP ws_active_shards Number of active shards\n");
        out.push_str("# TYPE ws_active_shards gauge\n");
        let _ = writeln!(out, "ws_active_shards {active_shards}");

        // Watched-filter gauge comes from the live WsConfig at scrape time —
        // no mutation hooks that could drift from the actual filter maps.
        out.push_str("\n# HELP ws_watched_filters Number of watched filter rules by kind\n");
        out.push_str("# TYPE ws_watched_filters gauge\n");
        for (idx, kind) in FilterKind::ALL.iter().enumerate() {
            let _ = writeln!(
                out,
                "ws_watched_filters{{kind=\"{}\"}} {}",
                kind.name(),
                watched[idx]
            );
        }

        out.push_str(
            "\n# HELP ws_events_queued_current Current events waiting in queue by priority\n",
        );
        out.push_str("# TYPE ws_events_queued_current gauge\n");
        for (label, count) in [
            ("high", queue_len.0),
            ("medium", queue_len.1),
            ("low", queue_len.2),
        ] {
            let _ = writeln!(
                out,
                "ws_events_queued_current{{priority=\"{label}\"}} {count}"
            );
        }

        out
    }
}

pub static METRICS: std::sync::LazyLock<Metrics> = std::sync::LazyLock::new(|| {
    let enabled = std::env::var("WS_METRICS_PORT").is_ok_and(|p| !p.is_empty());
    Metrics::new().with_enabled(enabled)
});

/// Aggregate watched filter-rule counts per `FilterKind` from live bot configs.
/// Cold path only — scrape iterates the BotMap once and reads each filter map
/// directly, so there are no mutation hooks to keep in sync.
fn watched_counts_from(configs: impl IntoIterator<Item = Arc<WsConfig>>) -> [usize; 2] {
    let mut counts = [0usize; 2];
    for config in configs {
        for (idx, kind) in FilterKind::ALL.iter().enumerate() {
            counts[idx] += config.watched_rule_count(*kind);
        }
    }
    counts
}

/// Accept loop for the scrape listener. A transient `accept` failure (e.g.
/// EMFILE) must not take the metrics endpoint down: warn, back off, retry.
async fn serve_http(listener: TcpListener, bots: Arc<BotMap>) {
    loop {
        let stream = match TcpListener::accept(&listener).await {
            Ok((stream, _)) => stream,
            Err(e) => {
                tracing::warn!(error = %e, "metrics accept failed; retrying");
                tokio::time::sleep(Duration::from_millis(50)).await;
                continue;
            }
        };
        let bots = Arc::clone(&bots);
        tokio::spawn(handle_scrape(stream, bots));
    }
}

async fn handle_scrape(mut stream: TcpStream, bots: Arc<BotMap>) {
    // Accumulate until the full request line arrives — a single read can be
    // split across TCP segments and yield a spurious 404.
    let mut buf = Vec::with_capacity(1024);
    let mut chunk = [0u8; 512];
    // A silent client must not hold this task forever.
    let read = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let n = stream.read(&mut chunk).await?;
            if n == 0 {
                break;
            }
            buf.extend_from_slice(&chunk[..n]);
            if buf.windows(4).any(|w| w == b"\r\n\r\n") || buf.len() >= 8192 {
                break;
            }
        }
        Ok::<(), io::Error>(())
    })
    .await;
    // `read` is Result<Result<(), io::Error>, Elapsed>: an outer Ok only means
    // "no timeout". Serving on an inner read error would answer a broken,
    // half-received request with a full metrics body.
    if let Ok(Ok(())) = read {
        let request = String::from_utf8_lossy(&buf);
        // Only GET /metrics or / is a scrape. The listener is dedicated to
        // scraping, but exploratory requests must not be served metrics.
        let mut parts = request.lines().next().unwrap_or("").split_whitespace();
        if matches!(
            (parts.next(), parts.next()),
            (Some("GET"), Some("/metrics" | "/"))
        ) {
            // Derive all gauges from the live BotMap.
            let mut queue_len = (0usize, 0usize, 0usize);
            let mut active_shards = 0usize;
            for entry in bots.iter() {
                let bot = entry.value();
                let (high, medium, low) = bot.queue.len();
                queue_len.0 += high;
                queue_len.1 += medium;
                queue_len.2 += low;
                // Prefer the live shard count: `shard_count` tracks the
                // reshard BASE and lags until a doubling completes, so
                // it under-reports during/after a partial reshard.
                active_shards += if let Ok(client) = bot.client.try_lock() {
                    client.shards.len()
                } else {
                    bot.shard_count.load(Ordering::Relaxed) as usize
                };
            }
            let watched = watched_counts_from(bots.iter().map(|e| Arc::clone(&e.value().config)));
            let body = METRICS.render(queue_len, bots.len(), active_shards, watched);
            let response = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: text/plain; version=0.0.4; charset=utf-8\r\nContent-Length: {}\r\n\r\n{}",
                body.len(),
                body
            );
            let _ = stream.write_all(response.as_bytes()).await;
        } else {
            let response = "HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\n\r\n";
            let _ = stream.write_all(response.as_bytes()).await;
        }
    }
    let _ = stream.shutdown().await;
}

pub async fn run_http(addr: String, bots: Arc<BotMap>) -> Result<(), Box<dyn std::error::Error>> {
    let listener = TcpListener::bind(&addr).await?;
    // Log the ACTUAL bound address — with `:0` / port 0 the OS picks an
    // ephemeral port and the configured string is misleading.
    info!(addr = %listener.local_addr()?, "Metrics HTTP server listening");
    serve_http(listener, bots).await;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::{
        DropReason, FilterReason, Metrics, ShardConnectionEvent, escape_label, handle_scrape,
        watched_counts_from,
    };
    use crate::config::{EventKey, FilterKind, WsConfig};
    use crate::priority_queue::Priority;
    use crate::socket::BotMap;
    use dashmap::DashMap;
    use rustc_hash::FxBuildHasher;
    use std::sync::{Arc, Barrier};
    use std::time::Duration;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::{TcpListener, TcpStream};
    use twilight_gateway::EventType;

    fn family_lines<'a>(rendered: &'a str, family: &str) -> Vec<&'a str> {
        rendered
            .lines()
            .filter(|line| line.starts_with(family))
            .collect()
    }

    #[test]
    fn metrics_counters_render_and_unknown_events() {
        let metrics = Metrics::new().with_enabled(true);
        metrics.inc_events_received(EventKey::Known(EventType::MessageCreate));
        metrics.inc_events_received(EventKey::Known(EventType::MessageCreate));
        metrics.inc_events_received(EventKey::Unknown("SOME_FUTURE_EVENT"));
        metrics.inc_gateway_frame(0);
        metrics.inc_gateway_frame(0);
        metrics.inc_gateway_frame(10);
        metrics.inc_filtered_out(
            EventKey::Known(EventType::MessageCreate),
            FilterReason::NotSubscribed,
        );
        metrics.inc_queued(Some(EventType::MessageCreate), Priority::High);
        metrics.inc_queued(Some(EventType::MessageCreate), Priority::Low);
        metrics.inc_queued(Some(EventType::MessageCreate), Priority::Low);
        metrics.inc_dropped(DropReason::ByteCap);
        metrics.inc_delivered(Priority::High);
        metrics.inc_delivered(Priority::Medium);
        metrics.inc_delivered(Priority::Medium);

        // Lifecycle events are received and filtered but never queued.
        metrics.inc_events_received(EventKey::Known(EventType::Resumed));
        metrics.inc_filtered_out(EventKey::Known(EventType::Resumed), FilterReason::Lifecycle);
        metrics.inc_events_received(EventKey::Known(EventType::InteractionCreate));
        let rendered = metrics.render((3, 2, 1), 7, 9, [0; FilterKind::ALL.len()]);
        assert!(rendered.contains("ws_events_received_total{event_type=\"MESSAGE_CREATE\"} 2"));
        assert!(rendered.contains("ws_events_received_total{event_type=\"INTERACTION_CREATE\"} 1"));
        assert!(
            !rendered.contains("ws_events_filtered_out_total{event_type=\"INTERACTION_CREATE\""),
            "never-filtered type must have no filtered series"
        );
        assert!(
            !rendered.contains("ws_events_received_total{event_type=\"GUILD_CREATE\"}"),
            "never-seen events must not produce a series"
        );
        assert!(rendered.contains("ws_events_received_total{event_type=\"SOME_FUTURE_EVENT\"} 1"));
        assert!(rendered.contains("ws_gateway_frames_total{opcode=\"dispatch\"} 2"));
        assert!(rendered.contains("ws_gateway_frames_total{opcode=\"hello\"} 1"));
        assert!(rendered.contains(
            "ws_events_filtered_out_total{event_type=\"MESSAGE_CREATE\",reason=\"not_subscribed\"} 1"
        ));
        assert!(
            rendered.contains(
                "ws_events_queued_total{event_type=\"MESSAGE_CREATE\",priority=\"high\"} 1"
            )
        );
        assert!(
            rendered.contains(
                "ws_events_queued_total{event_type=\"MESSAGE_CREATE\",priority=\"low\"} 2"
            )
        );
        assert!(
            !rendered.contains("ws_events_queued_total{event_type=\"RESUMED\""),
            "lifecycle-filtered events must not produce a queued series"
        );
        assert!(rendered.contains("ws_events_dropped_total{reason=\"byte_cap\"} 1"));
        assert!(rendered.contains("ws_events_delivered_total{priority=\"medium\"} 2"));

        // No duplicate label sets in any counter family.
        for family in [
            "ws_events_received_total",
            "ws_gateway_frames_total",
            "ws_events_filtered_out_total",
            "ws_events_queued_total",
            "ws_events_dropped_total",
            "ws_events_delivered_total",
        ] {
            let lines = family_lines(&rendered, family);
            let mut unique = lines.clone();
            unique.sort_unstable();
            unique.dedup();
            assert_eq!(lines.len(), unique.len(), "duplicate labels in {family}");
        }
    }

    #[test]
    fn shard_connection_counter_counts_connect_disconnect_pairs() {
        let metrics = Metrics::new().with_enabled(true);
        // Two simulated lifecycles; counters are cumulative.
        metrics.inc_shard_connection(ShardConnectionEvent::Identified);
        metrics.inc_shard_connection(ShardConnectionEvent::Disconnected);
        metrics.inc_shard_connection(ShardConnectionEvent::Resumed);
        metrics.inc_shard_connection(ShardConnectionEvent::Disconnected);
        metrics.inc_shard_connection(ShardConnectionEvent::Identified);
        metrics.inc_shard_connection(ShardConnectionEvent::Disconnected);
        metrics.inc_shard_connection(ShardConnectionEvent::Resumed);
        metrics.inc_shard_connection(ShardConnectionEvent::Disconnected);

        let rendered = metrics.render((0, 0, 0), 0, 0, [0; FilterKind::ALL.len()]);
        assert_eq!(
            family_lines(&rendered, "ws_shard_connections_total"),
            vec![
                "ws_shard_connections_total{event=\"identified\"} 2",
                "ws_shard_connections_total{event=\"resumed\"} 2",
                "ws_shard_connections_total{event=\"disconnected\"} 4",
            ]
        );
    }

    #[test]
    fn rendered_families_are_byte_identical_to_legacy_formatting() {
        // Byte-stable golden for fixed-cardinality families.
        let metrics = Metrics::new().with_enabled(true);
        metrics.inc_gateway_frame(0);
        metrics.inc_gateway_frame(10);
        metrics.inc_queued(Some(EventType::MessageCreate), Priority::High);
        metrics.inc_queued(Some(EventType::MessageCreate), Priority::Medium);
        metrics.inc_queued(Some(EventType::MessageCreate), Priority::Medium);
        metrics.inc_queued(Some(EventType::MessageCreate), Priority::Medium);
        metrics.inc_queued(Some(EventType::MessageCreate), Priority::Low);
        metrics.inc_delivered(Priority::High);
        metrics.inc_delivered(Priority::Medium);

        let rendered = metrics.render((3, 2, 1), 7, 9, [0; FilterKind::ALL.len()]);
        assert_eq!(
            family_lines(&rendered, "ws_gateway_frames_total"),
            vec![
                "ws_gateway_frames_total{opcode=\"dispatch\"} 1",
                "ws_gateway_frames_total{opcode=\"hello\"} 1",
            ]
        );
        assert_eq!(
            family_lines(&rendered, "ws_events_queued_total"),
            vec![
                "ws_events_queued_total{event_type=\"MESSAGE_CREATE\",priority=\"high\"} 1",
                "ws_events_queued_total{event_type=\"MESSAGE_CREATE\",priority=\"medium\"} 3",
                "ws_events_queued_total{event_type=\"MESSAGE_CREATE\",priority=\"low\"} 1",
            ]
        );
        assert_eq!(
            family_lines(&rendered, "ws_events_delivered_total"),
            vec![
                "ws_events_delivered_total{priority=\"high\"} 1",
                "ws_events_delivered_total{priority=\"medium\"} 1",
                "ws_events_delivered_total{priority=\"low\"} 0",
            ]
        );
        assert_eq!(
            family_lines(&rendered, "ws_events_dropped_total"),
            vec![
                "ws_events_dropped_total{reason=\"byte_cap\"} 0",
                "ws_events_dropped_total{reason=\"evicted\"} 0",
            ]
        );
        assert_eq!(
            family_lines(&rendered, "ws_active_bots"),
            vec!["ws_active_bots 7"]
        );
        assert_eq!(
            family_lines(&rendered, "ws_active_shards"),
            vec!["ws_active_shards 9"]
        );
        assert_eq!(
            family_lines(&rendered, "ws_events_queued_current"),
            vec![
                "ws_events_queued_current{priority=\"high\"} 3",
                "ws_events_queued_current{priority=\"medium\"} 2",
                "ws_events_queued_current{priority=\"low\"} 1",
            ]
        );
    }

    #[test]
    fn watched_counts_are_derived_from_live_configs() {
        // `BotInstance::spawn` needs a live gateway; model the scrape's
        // iteration directly.
        let bots: DashMap<u64, Arc<WsConfig>, FxBuildHasher> = DashMap::default();
        let first = Arc::new(WsConfig::new());
        first.set_watched_for(FilterKind::MessageChannels, 100, vec![1, 2, 3]);
        first.set_watched_for(FilterKind::MessageChannels, 200, vec![4]);
        first.set_watched_for(FilterKind::Channels, 100, vec![7, 8]);
        bots.insert(1, Arc::clone(&first));

        let second = Arc::new(WsConfig::new());
        second.set_watched_for(FilterKind::Channels, 300, vec![9]);
        bots.insert(2, second);

        // The `SET <guild> 0` sentinel is still one filter rule.
        let third = Arc::new(WsConfig::new());
        third.set_watched_for(FilterKind::MessageChannels, 400, vec![0]);
        bots.insert(3, third);

        assert_eq!(first.watched_rule_count(FilterKind::MessageChannels), 2);
        assert_eq!(first.watched_rule_count(FilterKind::Channels), 1);

        let counts = watched_counts_from(bots.iter().map(|e| Arc::clone(e.value())));
        assert_eq!(counts, [3, 2]);

        let rendered = Metrics::new().render((0, 0, 0), 3, 0, counts);
        assert_eq!(
            family_lines(&rendered, "ws_watched_filters"),
            vec![
                "ws_watched_filters{kind=\"message_channels\"} 3",
                "ws_watched_filters{kind=\"channels\"} 2",
            ]
        );

        // Metrics disabled still renders both series with zeros.
        let empty = Metrics::new().render((0, 0, 0), 0, 0, [0; FilterKind::ALL.len()]);
        assert_eq!(
            family_lines(&empty, "ws_watched_filters"),
            vec![
                "ws_watched_filters{kind=\"message_channels\"} 0",
                "ws_watched_filters{kind=\"channels\"} 0",
            ]
        );
    }

    #[test]
    fn escape_label_escapes_odd_wire_names() {
        assert_eq!(escape_label("a\"b\\c\nd\re\tf"), "a\\\"b\\\\c\\nd\\re\\tf");
        let escaped = Metrics::new().with_enabled(true);
        escaped.inc_events_received(EventKey::Unknown("A\"B\\C\nD\rE\tF"));
        let rendered = escaped.render((0, 0, 0), 0, 0, [0; FilterKind::ALL.len()]);
        assert!(
            rendered.contains("event_type=\"A\\\"B\\\\C\\nD\\rE\\tF\"} 1"),
            "odd wire names cannot inject extra label lines"
        );
    }

    #[test]
    fn concurrent_first_sight_counts_every_increment() {
        const THREADS: usize = 8;
        const ROUNDS: usize = 200;
        let metrics = Arc::new(Metrics::new().with_enabled(true));
        let barrier = Arc::new(Barrier::new(THREADS));
        let mut handles = Vec::new();
        for _ in 0..THREADS {
            let metrics = Arc::clone(&metrics);
            let barrier = Arc::clone(&barrier);
            handles.push(std::thread::spawn(move || {
                barrier.wait();
                for _ in 0..ROUNDS {
                    metrics.inc_events_received(EventKey::Unknown("CONCURRENT_FIRST_SIGHT"));
                }
            }));
        }
        for handle in handles {
            handle.join().unwrap();
        }

        let expected = (THREADS * ROUNDS) as u64;
        let rendered = metrics.render((0, 0, 0), 0, 0, [0; FilterKind::ALL.len()]);
        assert!(
            rendered.contains(&format!(
                "ws_events_received_total{{event_type=\"CONCURRENT_FIRST_SIGHT\"}} {expected}"
            )),
            "lost first-sight increments: {rendered}"
        );
    }

    #[test]
    fn unknown_series_are_merged_without_duplicate_labels() {
        // Name-less pseudo-events fall back to UNKNOWN.
        assert!(EventType::GatewayHello.name().is_none());
        let pseudo = Metrics::new().with_enabled(true);
        pseudo.inc_events_received(EventKey::Known(EventType::GatewayHello));
        assert!(
            pseudo
                .render((0, 0, 0), 0, 0, [0; FilterKind::ALL.len()])
                .contains("event_type=\"UNKNOWN\"} 1"),
            "name-less pseudo-events fall back to UNKNOWN"
        );
        let metrics = Metrics::new().with_enabled(true);
        // Pseudo events and a literal "UNKNOWN" wire name collapse to one
        // series.
        metrics.inc_events_received(EventKey::Known(EventType::GatewayHello));
        metrics.inc_events_received(EventKey::Unknown("UNKNOWN"));
        metrics.inc_events_received(EventKey::Unknown("OTHER_FUTURE_EVENT"));

        metrics.inc_filtered_out(
            EventKey::Known(EventType::GatewayHello),
            FilterReason::NotSubscribed,
        );
        metrics.inc_filtered_out(EventKey::Unknown("UNKNOWN"), FilterReason::NotSubscribed);
        metrics.inc_filtered_out(EventKey::Unknown("UNKNOWN"), FilterReason::ParseError);

        metrics.inc_queued(Some(EventType::GatewayHello), Priority::High);
        metrics.inc_queued(None, Priority::High);
        metrics.inc_queued(None, Priority::Low);

        let rendered = metrics.render((0, 0, 0), 0, 0, [0; FilterKind::ALL.len()]);

        for family in [
            "ws_events_received_total",
            "ws_events_filtered_out_total",
            "ws_events_queued_total",
        ] {
            let lines = family_lines(&rendered, family);
            let mut unique = lines.clone();
            unique.sort_unstable();
            unique.dedup();
            assert_eq!(
                lines.len(),
                unique.len(),
                "duplicate labels in {family}: {lines:?}"
            );
        }

        assert!(rendered.contains("ws_events_received_total{event_type=\"UNKNOWN\"} 2"));
        assert!(rendered.contains(
            "ws_events_filtered_out_total{event_type=\"UNKNOWN\",reason=\"not_subscribed\"} 2"
        ));
        assert!(rendered.contains(
            "ws_events_filtered_out_total{event_type=\"UNKNOWN\",reason=\"parse_error\"} 1"
        ));
        assert!(
            rendered.contains("ws_events_queued_total{event_type=\"UNKNOWN\",priority=\"high\"} 2")
        );
        assert!(
            rendered.contains("ws_events_queued_total{event_type=\"UNKNOWN\",priority=\"low\"} 1")
        );
        // The unrelated unknown name still gets its own series.
        assert!(rendered.contains("ws_events_received_total{event_type=\"OTHER_FUTURE_EVENT\"} 1"));
    }

    #[tokio::test]
    async fn complete_request_is_served() {
        // A well-formed scrape gets 200 and a metrics body.
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let bots = Arc::new(BotMap::default());
        let server = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            handle_scrape(stream, bots).await;
        });

        let mut client = TcpStream::connect(("127.0.0.1", port)).await.unwrap();
        client
            .write_all(b"GET /metrics HTTP/1.1\r\nHost: localhost\r\n\r\n")
            .await
            .unwrap();
        let mut response = Vec::new();
        tokio::time::timeout(Duration::from_secs(2), client.read_to_end(&mut response))
            .await
            .expect("server should answer promptly")
            .unwrap();
        let response = String::from_utf8_lossy(&response);
        assert!(response.starts_with("HTTP/1.1 200 OK\r\n"), "{response:?}");
        assert!(response.contains("ws_active_bots 0"), "{response:?}");
        // An empty BotMap scrape still emits both series.
        for line in [
            "ws_watched_filters{kind=\"message_channels\"} 0",
            "ws_watched_filters{kind=\"channels\"} 0",
        ] {
            assert!(response.contains(line), "missing {line}: {response:?}");
        }
        server.await.unwrap();
    }
}
