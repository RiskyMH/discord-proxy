use arc_swap::{ArcSwap, ArcSwapOption, Guard};

use crate::event::EventEnvelope;
use crate::priority_queue::Priority;
use crate::session::{SaveOutcome, delete_watched};
use dashmap::DashMap;
use rustc_hash::{FxBuildHasher, FxHashMap, FxHashSet};
use serde::{Deserialize, Serialize, ser::SerializeMap};
use serde_json::Value;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU8, AtomicU64, Ordering};
use twilight_gateway::EventType;
use twilight_model::gateway::payload::outgoing::update_presence::UpdatePresencePayload;

/// A dispatch event name. Events twilight knows are a compact enum; names it
/// doesn't know yet stay as strings so newer Discord events still work.
#[derive(Clone, Copy, Debug)]
pub enum EventKey<'a> {
    Known(EventType),
    Unknown(&'a str),
}

impl<'a> EventKey<'a> {
    pub fn parse(name: &'a str) -> Self {
        match EventType::try_from(name) {
            Ok(event) => Self::Known(event),
            Err(_) => Self::Unknown(name),
        }
    }

    /// Copy out the known variant so the metric counter can be updated after
    /// the frame's `String` is moved into the queue (no borrow of `json`).
    /// Only used on `#[cfg(feature = "metrics")]` paths.
    #[cfg(feature = "metrics")]
    pub(crate) fn known(self) -> Option<EventType> {
        match self {
            Self::Known(event) => Some(event),
            Self::Unknown(_) => None,
        }
    }
}

/// Which watched-channel set an event is checked against. Each kind owns one
/// DashMap and one `AtomicBool`, keeping the hot path parsing-free.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FilterKind {
    /// `MESSAGE_*` events, filtered by `d.channel_id`.
    MessageChannels,
    /// `CHANNEL_*` / `THREAD_*` events, filtered by `d.parent_id`.
    Channels,
    // future: Roles,
}

impl FilterKind {
    /// All kinds, in the same order as the `FilterRegistry` arrays.
    pub const ALL: [Self; 2] = [Self::MessageChannels, Self::Channels];

    /// Stable key used in the persisted watched-filters file. Adding a kind
    /// only needs a variant + `ALL` entry + this arm — persistence follows
    /// from `ALL` automatically.
    pub const fn name(self) -> &'static str {
        match self {
            Self::MessageChannels => "message_channels",
            Self::Channels => "channels",
        }
    }

    #[inline(always)]
    fn index(self) -> usize {
        match self {
            Self::MessageChannels => 0,
            Self::Channels => 1,
        }
    }

    /// Map a dispatch name to the filter that governs it. Events with no
    /// channel filter broadcast unconditionally.
    #[inline]
    pub fn from_key(key: &EventKey<'_>) -> Option<Self> {
        match key {
            EventKey::Known(
                EventType::MessageCreate
                | EventType::MessageUpdate
                | EventType::MessageDelete
                | EventType::MessageDeleteBulk
                | EventType::ReactionAdd
                | EventType::ReactionRemove
                | EventType::ReactionRemoveAll
                | EventType::ReactionRemoveEmoji
                | EventType::MessagePollVoteAdd
                | EventType::MessagePollVoteRemove,
            ) => Some(Self::MessageChannels),
            EventKey::Known(
                EventType::ChannelCreate
                | EventType::ChannelUpdate
                | EventType::ChannelDelete
                | EventType::ThreadCreate
                | EventType::ThreadUpdate
                | EventType::ThreadDelete
                | EventType::ThreadMembersUpdate
                | EventType::ChannelPinsUpdate,
            ) => Some(Self::Channels),
            _ => None,
        }
    }
}

/// Outcome of the cheap, no-`d` filter used before deciding whether to parse
/// the full JSON payload.
pub enum FastFilter {
    /// Not subscribed — drop the frame without parsing it.
    Drop,
    /// Subscribed, and the priority is knowable from the event type alone.
    Ready(Priority),
    /// Subscribed, but `d` is needed to apply a bot/channel filter.
    NeedData,
}

/// Canonical wire name for any event-name string (known or forward-compat).
fn canonical_event_name(name: &str) -> String {
    match EventKey::parse(name) {
        EventKey::Known(event) => event_type_name(event).to_owned(),
        EventKey::Unknown(raw) => raw.to_owned(),
    }
}

/// Canonical wire name for a twilight event type.
///
/// `EventType::name()` returns `None` for internal pseudo-events (HELLO,
/// HEARTBEAT, RECONNECT, ...) even though they are perfectly valid config
/// values. Pseudo-events have no `name()`, so fall back to wire names.
fn event_type_name(event: EventType) -> &'static str {
    match event {
        EventType::GatewayClose => "GATEWAY_CLOSE",
        EventType::GatewayHeartbeat => "GATEWAY_HEARTBEAT",
        EventType::GatewayHeartbeatAck => "GATEWAY_HEARTBEAT_ACK",
        EventType::GatewayHello => "GATEWAY_HELLO",
        EventType::GatewayInvalidateSession => "GATEWAY_INVALIDATE_SESSION",
        EventType::GatewayReconnect => "GATEWAY_RECONNECT",
        // Every other variant has a wire name. This is only a safety net for a
        // future twilight version that adds another name-less variant.
        other => other.name().unwrap_or("UNKNOWN"),
    }
}

/// Configured subscription set. Known events hash a tiny enum; only the
/// forward-compatible fallback hashes a string, and only for names twilight
/// doesn't recognise.
#[derive(Clone)]
pub struct EventFilter {
    known: FxHashSet<EventType>,
    unknown: FxHashSet<String>,
    /// Per-event priority override keyed by canonical wire name. Empty means
    /// "no override"; absent names use [`WsConfig::default_priority`]. Set by
    /// the `events` object form `{"high":[...],"medium":[...],"low":[...]}`.
    priority: FxHashMap<String, Priority>,
}

impl EventFilter {
    /// Stream names straight into both sets, sized from the incoming iterator's
    /// upper bound. No intermediate `Vec<String>`: known events never need an
    /// owned `String` at all, and only unknowns pay for one.
    fn from_names<N: AsRef<str>>(names: impl IntoIterator<Item = N>) -> Self {
        let names = names.into_iter();
        let (lower, upper) = names.size_hint();
        let capacity = upper.unwrap_or(lower);
        let mut filter = Self {
            known: FxHashSet::with_capacity_and_hasher(capacity, FxBuildHasher),
            unknown: FxHashSet::with_capacity_and_hasher(capacity, FxBuildHasher),
            priority: FxHashMap::default(),
        };
        for name in names {
            let name: &str = name.as_ref();
            match EventKey::parse(name) {
                EventKey::Known(event) => {
                    filter.known.insert(event);
                }
                EventKey::Unknown(_) => {
                    filter.unknown.insert(name.to_owned());
                }
            }
        }
        filter
    }

    /// Build from `events` object `{"high":[names],"medium":[names],"low":[names]}`.
    /// Listed names are subscribed AND pinned to that priority; a name listed
    /// in more than one list takes the highest priority (High > Medium > Low);
    /// unlisted events are excluded.
    pub fn from_priority_lists(high: &[Value], medium: &[Value], low: &[Value]) -> Self {
        let mut filter = Self::from_names(
            high.iter()
                .chain(medium)
                .chain(low)
                .filter_map(Value::as_str),
        );
        for (names, prio) in [
            (high, Priority::High),
            (medium, Priority::Medium),
            (low, Priority::Low),
        ] {
            for name in names.iter().filter_map(Value::as_str) {
                let canonical = canonical_event_name(name);
                // `or_insert` + iteration order (high, medium, low) => highest wins.
                filter.priority.entry(canonical).or_insert(prio);
            }
        }
        filter
    }

    /// Canonical wire name for `key`, matching `names()` output. Borrows; no
    /// allocation on the per-event hot path.
    pub fn key_name<'k>(key: &'k EventKey<'k>) -> &'k str {
        match key {
            EventKey::Known(event) => event_type_name(*event),
            EventKey::Unknown(name) => name,
        }
    }

    /// Per-event priority override, if any. `FxHashMap::get(&str)` on a
    /// `String`-keyed map does NOT allocate.
    pub fn priority_override(&self, key: &EventKey<'_>) -> Option<Priority> {
        self.priority.get(Self::key_name(key)).copied()
    }

    /// Whether any per-event priority overrides are set.
    pub fn has_priority_overrides(&self) -> bool {
        !self.priority.is_empty()
    }

    pub(crate) fn contains(&self, key: &EventKey<'_>) -> bool {
        match key {
            EventKey::Known(event) => self.known.contains(event),
            EventKey::Unknown(name) => self.unknown.contains(*name),
        }
    }

    pub fn names(&self) -> Vec<String> {
        let mut names = self
            .known
            .iter()
            .copied()
            .map(event_type_name)
            .map(str::to_owned)
            .chain(self.unknown.iter().cloned())
            .collect::<Vec<_>>();
        // FxHashSet iteration order is arbitrary. GET_CONFIG and the persisted
        // config must be byte-stable for a given subscription set, so sort.
        names.sort_unstable();
        names
    }

    /// `events` object form `{"high":[...],"medium":[...],"low":[...]}` when
    /// per-event overrides are present. Every listed name lands in exactly one
    /// list (override present); sorted for byte-stable output.
    pub fn to_priority_json(&self) -> Value {
        let mut high = Vec::new();
        let mut medium = Vec::new();
        let mut low = Vec::new();
        for name in self.names() {
            match self.priority.get(&name).copied() {
                Some(Priority::High) => high.push(Value::String(name)),
                Some(Priority::Medium) => medium.push(Value::String(name)),
                // listed names always have an override in object form; be safe
                _ => low.push(Value::String(name)),
            }
        }
        let mut map = serde_json::Map::new();
        map.insert("high".to_owned(), Value::Array(high));
        map.insert("medium".to_owned(), Value::Array(medium));
        map.insert("low".to_owned(), Value::Array(low));
        Value::Object(map)
    }
}

/// Values stored in `WsConfig::bot_message_mode`.
///
/// Kept as plain constants (not an enum) so the hot path is a single atomic
/// `u8` load followed by integer comparisons — no parse, no allocation.
pub const BOT_MODE_DROP: u8 = 0;
pub const BOT_MODE_ALL: u8 = 1;
pub const BOT_MODE_INTERACTIONS: u8 = 2;

/// Wire value for `BOT_MODE_INTERACTIONS`, shared by parse and serialize.
const INTERACTIONS_MODE: &str = "interactions";

pub type AsyncFastMap = DashMap<u64, ChannelFilter, FxBuildHasher>;

#[derive(Clone)]
pub enum ChannelFilter {
    None,
    Single(u64),
    /// Only two variants with data, both thin pointers → whole enum is 16 B.
    /// Benchmarks showed FxHashSet is already faster than a linear small-vec
    /// scan at 2+ channels (1.4 ns vs 2.0 ns), so no small-list variant.
    Heaps(Box<FxHashSet<u64>>),
}

impl ChannelFilter {
    pub fn from_vec(channels: Vec<u64>) -> Self {
        // `0` is not a real Discord snowflake, so a lone 0 is the
        // "block every channel in this guild" sentinel (`SET <guild> 0`).
        if channels.is_empty() || channels.as_slice() == [0] {
            return Self::None;
        }
        match channels.len() {
            1 => Self::Single(channels[0]),
            _ => Self::Heaps(Box::new(channels.into_iter().collect())),
        }
    }

    #[inline(always)]
    pub fn contains(&self, channel_id: u64) -> bool {
        match self {
            Self::None => false,
            Self::Single(ch) => *ch == channel_id,
            Self::Heaps(set) => set.contains(&channel_id),
        }
    }

    pub fn to_vec(&self) -> Vec<u64> {
        match self {
            Self::None => Vec::new(),
            Self::Single(ch) => vec![*ch],
            Self::Heaps(set) => set.iter().copied().collect(),
        }
    }
}

/// One watched-channel registry per `FilterKind`. The arrays are indexed by
/// `FilterKind::index()`; `by_kind[0]` is the message-channel map.
/// `has_any[k]` is the cheap emptiness flag for kind `k` ( DashMap::is_empty
/// locks every shard, so the hot path reads this AtomicBool instead).
pub struct FilterRegistry {
    by_kind: [AsyncFastMap; FilterKind::ALL.len()],
    has_any: [AtomicBool; FilterKind::ALL.len()],
}

impl FilterRegistry {
    fn new() -> Self {
        Self {
            by_kind: std::array::from_fn(|_| AsyncFastMap::default()),
            has_any: std::array::from_fn(|_| AtomicBool::new(false)),
        }
    }

    /// Borrow the DashMap for a kind. Hot-path callers then do a single
    /// `get(&guild_id)`.
    #[inline(always)]
    pub fn map(&self, kind: FilterKind) -> &AsyncFastMap {
        &self.by_kind[kind.index()]
    }

    #[inline(always)]
    fn has_any(&self, kind: FilterKind) -> bool {
        self.has_any[kind.index()].load(Ordering::Relaxed)
    }

    #[inline(always)]
    fn set_has_any(&self, kind: FilterKind, value: bool) {
        self.has_any[kind.index()].store(value, Ordering::Relaxed);
    }

    #[inline(always)]
    fn refresh_has_any(&self, kind: FilterKind) {
        let empty = self.map(kind).is_empty();
        self.set_has_any(kind, !empty);
    }
}

pub struct WsConfig {
    /// Lock-free reads on the per-event hot path. Config updates are rare, so
    /// the Arc replacement cost is irrelevant; readers pay one atomic load.
    events: ArcSwapOption<EventFilter>,
    /// `messages.filtered_list`: a guild with no entry in the MessageChannels
    /// map is allowed when true ("open", the default) and denied when false
    /// ("closed"). DMs (no `guild_id`) are always allowed. One atomic load.
    default_open: AtomicBool,
    /// `channels.filtered_list`: same policy as `default_open`, but for
    /// CHANNEL_*/THREAD_* events (the `Channels` filter kind). One atomic load.
    channels_default_open: AtomicBool,
    /// `bot_messages` mode: see `BOT_MODE_*`. Hot path = one atomic load.
    bot_message_mode: AtomicU8,
    /// `guild_create.ready_creates`: when false, suppress the GUILD_CREATE
    /// events Discord replays right after READY for guilds the bot is already
    /// in. Hot path = one atomic load (only on GUILD_CREATE).
    ready_creates: AtomicBool,
    /// `auto_resharding`: when true, run the daily automatic doubling check.
    auto_resharding: AtomicBool,
    /// All watched-channel maps, one per `FilterKind`; index 0 is the
    /// message-channel map.
    pub filters: FilterRegistry,
    /// Serializes channel mutations so a kind's `has_any` flag can be set to
    /// false safely (hot path only reads the atomic, never takes this lock).
    pub(crate) watched_mutations: parking_lot::Mutex<()>,
    pub intents: AtomicU64,
    /// One logical value (parsed presence) with lock-free reads. The raw JSON
    /// is re-serialized only on cold paths (save / GET_CONFIG) — no duplicate
    /// field or sync logic to keep in step.
    presence: ArcSwap<Option<UpdatePresencePayload>>,
}

impl WsConfig {
    #[allow(clippy::too_many_arguments)]
    fn with_fields(
        events: Option<EventFilter>,
        intents: u64,
        presence: Option<UpdatePresencePayload>,
        default_open: bool,
        channels_default_open: bool,
        bot_message_mode: u8,
        ready_creates: bool,
        auto_resharding: bool,
    ) -> Self {
        Self {
            events: ArcSwapOption::from(events.map(Arc::new)),
            default_open: AtomicBool::new(default_open),
            channels_default_open: AtomicBool::new(channels_default_open),
            bot_message_mode: AtomicU8::new(bot_message_mode),
            ready_creates: AtomicBool::new(ready_creates),
            auto_resharding: AtomicBool::new(auto_resharding),
            filters: FilterRegistry::new(),
            watched_mutations: parking_lot::Mutex::new(()),
            intents: AtomicU64::new(intents),
            presence: ArcSwap::from(Arc::new(presence)),
        }
    }

    pub fn new() -> Self {
        Self::with_fields(None, 0, None, true, true, BOT_MODE_DROP, true, false)
    }

    /// Commit only identify-time fields after a swap. Runtime-mutable fields
    /// stay untouched: a stale snapshot would revert concurrent updates.
    pub fn overwrite_identify_from(&self, other: &WsConfig) {
        self.intents.store(other.intents(), Ordering::Relaxed);
        self.presence.store(other.presence.load_full());
    }

    /// Apply only the runtime-mutable config fields (no identify-time change,
    /// so no shard swap needed). Used before starting a swap so those fields
    /// take effect immediately and cannot be reverted when the swap commits.
    pub fn update_runtime_from_socket(&self, cfg: &SocketConfig) {
        if let Some(parsed) = events_value_to_filter(cfg.events.as_ref()) {
            // `null`/empty list => all events; object/array => subscribed set.
            self.events.store(parsed.map(Arc::new));
        }
        // Nested partial update: absent keeps values, null resets to defaults,
        // object applies only the fields it contains.
        match cfg.event_config.as_ref() {
            None => {}
            Some(value) if value.is_null() => {
                self.default_open.store(true, Ordering::Relaxed);
                self.channels_default_open.store(true, Ordering::Relaxed);
                self.bot_message_mode
                    .store(BOT_MODE_DROP, Ordering::Relaxed);
                self.ready_creates.store(true, Ordering::Relaxed);
            }
            Some(value) => {
                if let Some(config) = event_config_from_value(value) {
                    let (open, channels_open, mode, ready_creates) = resolve_event_config(
                        Some(&config),
                        self.default_open(),
                        self.channels_default_open(),
                        self.bot_message_mode(),
                        self.ready_creates(),
                    );
                    self.default_open.store(open, Ordering::Relaxed);
                    self.channels_default_open
                        .store(channels_open, Ordering::Relaxed);
                    self.bot_message_mode.store(mode, Ordering::Relaxed);
                    self.ready_creates.store(ready_creates, Ordering::Relaxed);
                }
            }
        }
        // `auto_resharding` is runtime-mutable. Apply it here too (not only in
        // `update_from_socket`) so it isn't dropped when a SET_BOT/SET_CONFIG
        // also changes intents/presence and goes through the swap branch which
        // calls `update_runtime_from_socket`. `None`=absent keeps, explicit
        // `null` resets to `false`, bool sets.
        match &cfg.auto_resharding {
            None => {}
            Some(v) if v.is_null() => self.auto_resharding.store(false, Ordering::Relaxed),
            Some(v) if let Some(b) = v.as_bool() => {
                self.auto_resharding.store(b, Ordering::Relaxed)
            }
            Some(_) => {} // malformed: keep current
        }
    }

    fn insert_watched_filter(&self, kind: FilterKind, guild_id: u64, filter: ChannelFilter) {
        self.filters.map(kind).insert(guild_id, filter);
    }

    /// Set the watched channels for one filter kind. `MessageChannels` is
    /// `WATCHED MESSAGE_CHANNELS`; `Channels` covers CHANNEL_*/THREAD_* events.
    pub fn set_watched_for(&self, kind: FilterKind, guild_id: u64, channels: Vec<u64>) {
        let _lock = self.watched_mutations.lock();
        // Set the flag BEFORE inserting so a concurrent event that sees `true`
        // takes the NeedData path and reads the real map.
        self.filters.set_has_any(kind, true);
        self.insert_watched_filter(kind, guild_id, ChannelFilter::from_vec(channels));
    }

    pub fn del_guild_for(&self, kind: FilterKind, guild_id: u64) {
        let _lock = self.watched_mutations.lock();
        self.filters.map(kind).remove(&guild_id);
        self.filters.refresh_has_any(kind);
    }

    /// Clear all in-memory entries for one kind (no persistence side effects).
    pub fn reset_watched_for(&self, kind: FilterKind) {
        let _lock = self.watched_mutations.lock();
        self.filters.map(kind).clear();
        self.filters.set_has_any(kind, false);
    }

    /// Clear the message-channel filter in memory. The caller rewrites the
    /// shared watched file so other kinds survive the reset.
    pub fn reset_message_channels(&self) {
        let _lock = self.watched_mutations.lock();
        self.filters.map(FilterKind::MessageChannels).clear();
        self.filters.set_has_any(FilterKind::MessageChannels, false);
    }

    /// Top-level `WATCHED RESET`: clear every filter kind and unlink the
    /// persisted watched-filters snapshot under one lock.
    pub fn reset_all_watched(&self, bot_id: u64) {
        let _lock = self.watched_mutations.lock();
        for kind in FilterKind::ALL {
            self.filters.map(kind).clear();
            self.filters.set_has_any(kind, false);
        }
        if let SaveOutcome::Failed(error) = delete_watched(bot_id) {
            tracing::warn!(
                bot_id = bot_id,
                error = %error,
                "Failed to delete watched filters cache during WATCHED RESET"
            );
        }
    }

    pub fn intents(&self) -> u64 {
        self.intents.load(Ordering::Relaxed)
    }

    /// Whether daily automatic resharding is enabled. Default false.
    #[inline(always)]
    pub fn auto_resharding(&self) -> bool {
        self.auto_resharding.load(Ordering::Relaxed)
    }

    /// Whether initial GUILD_CREATE events are forwarded (config field).
    #[inline(always)]
    pub fn ready_creates(&self) -> bool {
        self.ready_creates.load(Ordering::Relaxed)
    }

    /// Effective `messages.filtered_list`: true = "open" (guilds with no
    /// MessageChannels entry receive events), false = "closed".
    pub fn default_open(&self) -> bool {
        self.default_open_for(FilterKind::MessageChannels)
    }

    /// Effective `channels.filtered_list` for CHANNEL_*/THREAD_* events.
    pub fn channels_default_open(&self) -> bool {
        self.default_open_for(FilterKind::Channels)
    }

    /// One atomic load resolving the `filtered_list` policy for a kind.
    #[inline(always)]
    fn default_open_for(&self, kind: FilterKind) -> bool {
        match kind {
            FilterKind::MessageChannels => self.default_open.load(Ordering::Relaxed),
            FilterKind::Channels => self.channels_default_open.load(Ordering::Relaxed),
        }
    }

    /// True when a kind has at least one watched-guild entry. Cheap emptiness
    /// check for cold paths (e.g. deciding whether to persist a snapshot).
    pub fn has_watched(&self, kind: FilterKind) -> bool {
        !self.filters.map(kind).is_empty()
    }

    /// Effective `bot_messages` mode (`BOT_MODE_DROP` / `BOT_MODE_ALL` /
    /// `BOT_MODE_INTERACTIONS`).
    pub fn bot_message_mode(&self) -> u8 {
        self.bot_message_mode.load(Ordering::Relaxed)
    }

    /// Raw JSON for persistence / GET_CONFIG. Cold path — serialize on demand.
    pub fn presence_json(&self) -> Option<String> {
        let guard = self.presence.load_full();
        (*guard)
            .as_ref()
            .and_then(|p| serde_json::to_string(p).ok())
    }

    /// Parsed presence used when building shard configs (one atomic load).
    pub fn presence_payload(&self) -> Option<UpdatePresencePayload> {
        (*self.presence.load_full()).as_ref().cloned()
    }

    /// Fingerprint of the identify-time fields (intents + presence). Config and
    /// sessions save separately, so each session carries this hash: boot discards
    /// skew and forces a fresh identify instead of resuming with stale intents.
    pub fn identify_fingerprint(&self) -> u64 {
        use std::collections::hash_map::DefaultHasher;
        use std::hash::{Hash, Hasher};
        let mut hasher = DefaultHasher::new();
        self.intents.load(Ordering::Relaxed).hash(&mut hasher);
        self.presence_json().hash(&mut hasher);
        hasher.finish()
    }

    pub(crate) fn parse_presence(raw: &str) -> Option<UpdatePresencePayload> {
        match serde_json::from_str(raw) {
            Ok(p) => Some(p),
            Err(e) => {
                tracing::warn!(error = %e, "Ignoring invalid presence payload");
                None
            }
        }
    }

    pub fn update_from_socket(&self, cfg: &SocketConfig) {
        // `update_runtime_from_socket` applies `auto_resharding`.
        self.update_runtime_from_socket(cfg);
        if let Some(intents) = cfg.intents {
            self.intents.store(intents, Ordering::Relaxed);
        }
        match &cfg.presence {
            // Explicit JSON `null` means "remove the configured presence".
            Some(v) if v.is_null() => self.clear_presence(),
            Some(v) => {
                if let Some(parsed) = presence_value_to_string(v)
                    .as_deref()
                    .and_then(Self::parse_presence)
                {
                    self.presence.store(Arc::new(Some(parsed)));
                }
                // Invalid presence JSON is ignored — don't wipe a valid one.
            }
            None => {} // field absent: keep the current value
        }
    }

    /// Remove the configured presence entirely.
    pub fn clear_presence(&self) {
        self.presence.store(Arc::new(None));
    }

    /// Fully-resolved nested event config for cold paths (GET_CONFIG,
    /// snapshots, persistence). All fields are explicit, never absent/null,
    /// so a later partial update can merge individual fields.
    fn event_config_json(&self) -> Value {
        serde_json::to_value(EventConfig::resolved(self))
            .expect("EventConfig serialization is infallible")
    }

    /// Snapshot as a full `SocketConfig`, used as the base when merging a
    /// partial `SET_BOT`/`SET_CONFIG` so omitted fields keep their values.
    pub fn as_socket_config(&self) -> SocketConfig {
        // A full snapshot carries the effective events value: a subscription
        // as a sorted array, or a `{"high","medium","low"}` priority-order
        // object when per-event overrides are set; `null` events (all) is
        // emitted as `[]`, never `null`, which means "clear" on a partial.
        let events = match self.events_to_json() {
            Value::Null => Value::Array(Vec::new()),
            other => other,
        };
        SocketConfig {
            events: Some(events),
            // A full snapshot carries the resolved nested config so a later
            // partial SET_CONFIG can merge individual nested fields.
            event_config: Some(self.event_config_json()),
            intents: Some(self.intents()),
            // A snapshot is a full state, so presence is explicitly set (or
            // explicitly null) — never "absent/keep".
            presence: Some(match self.presence_json() {
                Some(json) => Value::String(json),
                None => Value::Null,
            }),
            auto_resharding: Some(Value::Bool(self.auto_resharding())),
        }
    }

    pub fn to_socket_json(&self) -> String {
        // GET_CONFIG emits the same full snapshot used as a merge base, so
        // serialization has a single implementation (and a single key order).
        serde_json::to_string(&self.as_socket_config())
            .expect("SocketConfig serialization is infallible")
    }

    /// Number of filter rules (guild entries) for one kind, derived from the
    /// live map at call time. Cold path only (scrape).
    pub fn watched_rule_count(&self, kind: FilterKind) -> usize {
        self.filters.map(kind).len()
    }

    /// Plain-data snapshot of one kind's watched channels, used for
    /// persistence and carrying them across a token change.
    pub fn watched_snapshot_for(&self, kind: FilterKind) -> FxHashMap<u64, Vec<u64>> {
        self.filters
            .map(kind)
            .iter()
            .map(|entry| (*entry.key(), entry.value().to_vec()))
            .collect()
    }

    /// Restore one kind's watched channels from a snapshot. Replaces the
    /// complete state for that kind — pre-existing entries are removed first.
    pub fn restore_watched_for(&self, kind: FilterKind, channels: &FxHashMap<u64, Vec<u64>>) {
        let _lock = self.watched_mutations.lock();
        self.filters.set_has_any(kind, !channels.is_empty());
        self.filters.map(kind).clear();
        for (guild_id, list) in channels {
            self.insert_watched_filter(kind, *guild_id, ChannelFilter::from_vec(list.clone()));
        }
    }

    /// Copy one kind from another config in place (token change). Clones the
    /// filter directly — no Vec round-trip per entry.
    pub fn copy_watched_from_for(&self, kind: FilterKind, other: &WsConfig) {
        let _lock = self.watched_mutations.lock();
        // Set the flag first: shards of the new bot are already live when this
        // runs, so they must take the NeedData path from the first event.
        self.filters
            .set_has_any(kind, !other.filters.map(kind).is_empty());
        // Replace the complete state, don't merge into whatever was here.
        self.filters.map(kind).clear();
        for entry in other.filters.map(kind).iter() {
            self.insert_watched_filter(kind, *entry.key(), entry.value().clone());
        }
    }

    /// Decide as much as possible from the event type alone. Every message
    /// event needs `d` (the bot/channel filters read the parsed envelope), as
    /// do channel/thread events with a watched guild or a closed policy.
    /// Everything else stays on the zero-parse fast path.
    pub fn fast_filter(&self, key: &EventKey<'_>) -> FastFilter {
        let guard = self.event_filter();
        self.fast_filter_with(key, guard.as_ref().map(|f| f.as_ref()))
    }

    /// Same as fast_filter, but reuses the caller's filter snapshot to avoid a second atomic load.
    pub fn fast_filter_with(&self, key: &EventKey<'_>, filter: Option<&EventFilter>) -> FastFilter {
        if let Some(filter) = filter
            && !filter.contains(key)
        {
            return FastFilter::Drop;
        }

        let kind = FilterKind::from_key(key);
        // Message events need `d` for the bot/channel filters, parsed once in
        // `should_broadcast_with`; malformed `d` fails closed there.
        if kind == Some(FilterKind::MessageChannels) {
            return FastFilter::NeedData;
        }

        if let Some(kind) = kind {
            // A closed policy drops guilds with no entry, so `d` is needed even
            // with no watched channels; an open policy with entries needs `d`.
            if !self.default_open_for(kind) || self.filters.has_any(kind) {
                return FastFilter::NeedData;
            }
        }

        FastFilter::Ready(Self::priority_for(key, filter))
    }

    /// Borrowed snapshot of the filter. A `Guard` avoids the two refcount
    /// RMWs of `load_full()`, so callers must hold it synchronously only —
    /// never across an `.await`.
    pub fn event_filter(&self) -> Guard<Option<Arc<EventFilter>>> {
        self.events.load()
    }

    /// Effective priority: a per-event override from the `events`
    /// high/medium/low object wins; otherwise `default_priority`. There is no
    /// way to set priority outside `events`.
    pub(crate) fn priority_for(key: &EventKey<'_>, filter: Option<&EventFilter>) -> Priority {
        // Fast path: no per-event pins -> skip `key_name` + `FxHashMap::get`;
        // `Some(filter)` with empty `priority` costs ~nothing. Same as `None`.
        if let Some(f) = filter
            && !f.priority.is_empty()
            && let Some(p) = f.priority_override(key)
        {
            return p;
        }
        Self::default_priority(key)
    }

    /// Default priority from the event type alone: interactions High, messages
    /// Medium, everything else Low. Uses the same `FilterKind` mapping that
    /// drives channel filtering, so there is one source of truth.
    pub(crate) fn default_priority(key: &EventKey<'_>) -> Priority {
        if matches!(key, EventKey::Known(EventType::InteractionCreate)) {
            Priority::High
        } else if FilterKind::from_key(key) == Some(FilterKind::MessageChannels) {
            Priority::Medium
        } else {
            Priority::Low
        }
    }

    /// Cold-path serialization of the effective `events` value for GET_CONFIG
    /// and persistence: `null` for all events; a sorted array of names; or a
    /// `{"high","medium","low"}` object when per-event priority is set.
    pub(crate) fn events_to_json(&self) -> Value {
        let guard = self.event_filter();
        match guard.as_ref().map(|f| f.as_ref()) {
            None => Value::Null,
            Some(filter) if filter.has_priority_overrides() => filter.to_priority_json(),
            Some(filter) => Value::Array(filter.names().into_iter().map(Value::String).collect()),
        }
    }

    /// `key` comes from the cheap header scan; the envelope holds only `d`.
    pub fn should_broadcast(
        &self,
        key: &EventKey<'_>,
        envelope: &EventEnvelope,
    ) -> Option<Priority> {
        let guard = self.event_filter();
        self.should_broadcast_with(key, envelope, guard.as_ref().map(|f| f.as_ref()))
    }

    /// Same as `should_broadcast`, reusing the caller's filter guard.
    pub fn should_broadcast_with(
        &self,
        key: &EventKey<'_>,
        envelope: &EventEnvelope,
        filter: Option<&EventFilter>,
    ) -> Option<Priority> {
        if let Some(filter) = filter
            && !filter.contains(key)
        {
            return None;
        }

        if let Some(kind) = FilterKind::from_key(key) {
            // Fail closed: an unparseable payload must not be broadcast
            // without filters.
            let data = envelope.data.as_ref()?;

            // Only create/update carry `author`, so restrict the bot check to
            // them.
            if kind == FilterKind::MessageChannels
                && matches!(
                    key,
                    EventKey::Known(EventType::MessageCreate | EventType::MessageUpdate)
                )
                && data.author.as_ref().and_then(|a| a.bot) == Some(true)
            {
                let allow_bot = match self.bot_message_mode.load(Ordering::Relaxed) {
                    BOT_MODE_DROP => false,
                    BOT_MODE_ALL => true,
                    // Mode 2: bot messages only when tied to an interaction.
                    _ => data.interaction_metadata.is_some(),
                };
                if !allow_bot {
                    return None;
                }
            }

            let default_open = self.default_open_for(kind);
            // Mutators keep `has_any == false` equivalent to an empty map, so an
            // open policy skips the lookup; a closed policy still needs it.
            if !self.filters.has_any(kind) && default_open {
                return Some(Self::priority_for(key, filter));
            }

            // A missing/null channel key fails closed: 0 matches no watched
            // channel, so a closed policy drops the guild event.
            let Some(gid) = data.guild_id.map(|x| x.get()) else {
                return Some(Self::priority_for(key, filter));
            };
            let cid = match kind {
                FilterKind::MessageChannels => data.channel_id.map(|x| x.get()),
                FilterKind::Channels => match key {
                    // Creates are the only case where the object's own id is
                    // unknowable in advance: match the container instead
                    // (category for channels, parent channel for threads).
                    EventKey::Known(EventType::ChannelCreate | EventType::ThreadCreate) => {
                        data.parent_id.map(|x| x.get())
                    }
                    // Pins are thin events: `channel_id`, no id/parent_id.
                    EventKey::Known(EventType::ChannelPinsUpdate) => {
                        data.channel_id.map(|x| x.get())
                    }
                    // Once it exists, subscribe to the channel/thread itself.
                    EventKey::Known(
                        EventType::ChannelUpdate
                        | EventType::ChannelDelete
                        | EventType::ThreadUpdate
                        | EventType::ThreadDelete
                        | EventType::ThreadMembersUpdate,
                    ) => data.id.map(|x| x.get()),
                    // Unreachable: from_key only maps Known variants.
                    _ => data.parent_id.map(|x| x.get()),
                },
            }
            .unwrap_or(0);

            let guild_allowed = match self.filters.map(kind).get(&gid) {
                Some(filter) => filter.contains(cid),
                None => default_open,
            };
            if !guild_allowed {
                return None;
            }
        }

        Some(Self::priority_for(key, filter))
    }
}

fn serialize_watched<S: serde::Serializer>(
    cfg: &WsConfig,
    kind: FilterKind,
    serializer: S,
) -> Result<S::Ok, S::Error> {
    let map = cfg.filters.map(kind);
    let mut serializer = serializer.serialize_map(Some(map.len()))?;
    for entry in map.iter() {
        serializer.serialize_entry(entry.key(), &entry.value().to_vec())?;
    }
    serializer.end()
}

/// Serializes EVERY filter kind in one object, keyed by `FilterKind::name()`.
/// Adding a kind to `FilterKind::ALL` is all that's needed for it to be
/// persisted — no changes to session.rs / main.rs / socket.rs.
pub struct WatchedJson<'a>(pub &'a WsConfig);

struct OneKind<'a>(&'a WsConfig, FilterKind);
impl Serialize for OneKind<'_> {
    fn serialize<S: serde::Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        serialize_watched(self.0, self.1, s)
    }
}

impl Serialize for WatchedJson<'_> {
    fn serialize<S: serde::Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        let mut map = s.serialize_map(Some(FilterKind::ALL.len()))?;
        for kind in FilterKind::ALL {
            map.serialize_entry(kind.name(), &OneKind(self.0, kind))?;
        }
        map.end()
    }
}

/// Deserialized form of the watched-filters file. Keyed by `FilterKind::name()`
/// rather than a fixed set of fields so new kinds need no format change.
#[derive(Default, Deserialize)]
pub struct WatchedData(FxHashMap<String, FxHashMap<u64, Vec<u64>>>);

impl WatchedData {
    pub fn for_kind(&self, kind: FilterKind) -> &FxHashMap<u64, Vec<u64>> {
        static EMPTY: std::sync::OnceLock<FxHashMap<u64, Vec<u64>>> = std::sync::OnceLock::new();
        self.0
            .get(kind.name())
            .unwrap_or_else(|| EMPTY.get_or_init(FxHashMap::default))
    }

    pub fn is_empty(&self) -> bool {
        self.0.values().all(|m| m.is_empty())
    }
}

impl Default for WsConfig {
    fn default() -> Self {
        Self::new()
    }
}

/// Nested, optional event configuration carried by `SocketConfig.event_config`.
///
/// Each field is optional: an absent field keeps the current runtime value.
#[derive(Deserialize, Serialize, Default, Clone)]
pub struct EventConfig {
    /// `None` keeps the current message settings. A JSON `null` here is
    /// normalized by `event_config_from_value` into an explicit object with
    /// both fields null, which resets both to their defaults.
    pub messages: Option<MessageConfig>,
    /// `None` keeps the current CHANNEL_*/THREAD_* settings. Mirrors `messages`
    /// (a JSON `null` resets `filtered_list` to its default, "open").
    pub channels: Option<ChannelConfig>,
    /// `None` keeps the current GUILD_CREATE setting. A JSON `null` here is
    /// normalized by `event_config_from_value` into an object with a null
    /// `ready_creates`, which resets it to its default (true).
    pub guild_create: Option<GuildCreateConfig>,
}

/// The `guild_create` sub-object. `ready_creates` defaults to true (forward all
/// GUILD_CREATE events); false suppresses the replay of already-known guilds.
/// Same absent/null semantics as `MessageConfig`: an absent field keeps the
/// current value, an explicit `null` resets it to true.
#[derive(Deserialize, Serialize, Default, Clone)]
pub struct GuildCreateConfig {
    #[serde(default, deserialize_with = "deserialize_some_value")]
    pub ready_creates: Option<Value>,
}

impl EventConfig {
    /// Fully-resolved config for cold paths (GET_CONFIG, snapshots,
    /// persistence): every field is explicit, never absent/null.
    pub(crate) fn resolved(cfg: &WsConfig) -> Self {
        Self {
            messages: Some(MessageConfig {
                bot_messages: Some(bot_message_mode_value_json(cfg.bot_message_mode())),
                filtered_list: Some(default_open_value_json(cfg.default_open())),
            }),
            channels: Some(ChannelConfig {
                filtered_list: Some(default_open_value_json(cfg.channels_default_open())),
            }),
            guild_create: Some(GuildCreateConfig {
                ready_creates: Some(Value::Bool(cfg.ready_creates())),
            }),
        }
    }
}

/// `events` value normalization. Outer `None` = field absent/malformed (keep
/// current). Inner `None` = explicit `null`/empty (clear filter => all events).
/// Inner `Some(filter)` = subscribed set, with optional per-event priority
/// overrides. Two accepted shapes:
///   - array of names: `["MESSAGE_CREATE", ...]` (default priority)
///   - object: `{"high":[names],"medium":[names],"low":[names]}` pinned priority
///
/// A non-string item poisons the whole value; a malformed object member
/// contributes no names.
fn events_value_to_filter(value: Option<&Value>) -> Option<Option<EventFilter>> {
    let value = value?;
    match value {
        Value::Null => Some(None),
        Value::Array(items) if items.iter().all(Value::is_string) => {
            if items.is_empty() {
                Some(None)
            } else {
                Some(Some(EventFilter::from_names(
                    items.iter().filter_map(Value::as_str),
                )))
            }
        }
        Value::Object(map) => {
            let list = |k: &str| -> Vec<Value> {
                map.get(k)
                    .and_then(Value::as_array)
                    .cloned()
                    .unwrap_or_default()
            };
            let (high, medium, low) = (list("high"), list("medium"), list("low"));
            // An empty object (no usable lists) is malformed => keep current.
            if !map.contains_key("high") && !map.contains_key("medium") && !map.contains_key("low")
            {
                return None;
            }
            Some(Some(EventFilter::from_priority_lists(&high, &medium, &low)))
        }
        _ => None,
    }
}

/// The `messages` sub-object of `event_config`. `Option<Value>` with
/// `deserialize_some_value` distinguishes an absent field (`None` = keep the
/// current value) from an explicit `null` (`Some(Value::Null)` = reset to the
/// documented default).
#[derive(Deserialize, Serialize, Default, Clone)]
pub struct MessageConfig {
    #[serde(default, deserialize_with = "deserialize_some_value")]
    pub bot_messages: Option<Value>,
    #[serde(default, deserialize_with = "deserialize_some_value")]
    pub filtered_list: Option<Value>,
}

/// The `channels` sub-object of `event_config`. Same absent/null semantics as
/// `MessageConfig`: `filtered_list` accepts "open"/"closed" (and null → open).
#[derive(Deserialize, Serialize, Default, Clone)]
pub struct ChannelConfig {
    #[serde(default, deserialize_with = "deserialize_some_value")]
    pub filtered_list: Option<Value>,
}

/// Fields are alphabetical so GET_CONFIG output is byte-stable.
#[derive(Deserialize, Serialize, Default, Clone)]
pub struct SocketConfig {
    /// Nested event settings. `None` = field absent (keep every current value),
    /// `Some(Value::Null)` = reset all event settings to defaults (open + DROP),
    /// `Some(object)` = a partial `EventConfig` parsed with
    /// `serde_json::from_value`. `Value` keeps explicit `null` distinguishable
    /// from absence.
    #[serde(default, deserialize_with = "deserialize_some_value")]
    pub event_config: Option<Value>,
    /// `None` = field absent (keep current), `Some(Value::Null)` = explicit
    /// JSON `null` (clear the filter, i.e. allow all), `Some(Value::Array(names))`
    /// = set the filter. `Value` is used because serde maps an explicit `null`
    /// to `None` for `Option<Vec<_>>`, which would make "clear" indistinguishable
    /// from "omitted" (same trick as `presence`).
    #[serde(default, deserialize_with = "deserialize_some_value")]
    pub events: Option<Value>,
    #[serde(default)]
    pub intents: Option<u64>,
    /// `None` = field absent (keep current), `Some(Value::Null)` = explicit
    /// JSON `null` (clear), `Some(Value::String(json))` = set. `Value` is used
    /// because serde maps an explicit `null` to `None` for `Option<Option<_>>`,
    /// which would make "clear" indistinguishable from "omitted".
    #[serde(default, deserialize_with = "deserialize_some_value")]
    pub presence: Option<Value>,
    /// `None` = keep current; `null` resets to `false`. Daily automatic
    /// resharding is opt-in.
    #[serde(default, deserialize_with = "deserialize_some_value")]
    pub auto_resharding: Option<Value>,
}

fn deserialize_some_value<'de, D: serde::Deserializer<'de>>(
    d: D,
) -> Result<Option<Value>, D::Error> {
    Ok(Some(Value::deserialize(d)?))
}

/// Parse `event_config` per sub-object: a malformed sibling cannot discard
/// valid fields, and an explicit null resets that sub-object's fields only.
fn event_config_from_value(value: &Value) -> Option<EventConfig> {
    let Value::Object(map) = value else {
        return None;
    };
    let messages = match map.get("messages") {
        None => None,
        Some(Value::Null) => Some(MessageConfig {
            bot_messages: Some(Value::Null),
            filtered_list: Some(Value::Null),
        }),
        Some(value) => serde_json::from_value(value.clone()).ok(),
    };
    let channels = match map.get("channels") {
        None => None,
        Some(Value::Null) => Some(ChannelConfig {
            filtered_list: Some(Value::Null),
        }),
        Some(value) => serde_json::from_value(value.clone()).ok(),
    };
    let guild_create = match map.get("guild_create") {
        None => None,
        Some(Value::Null) => Some(GuildCreateConfig {
            ready_creates: Some(Value::Null),
        }),
        Some(value) => serde_json::from_value(value.clone()).ok(),
    };
    Some(EventConfig {
        messages,
        channels,
        guild_create,
    })
}

/// Resolve the effective `(messages_open, channels_open, bot_mode,
/// ready_creates)` from an optional `EventConfig`, falling back to the current
/// values for absent/malformed nested fields. `None` keeps all.
fn resolve_event_config(
    config: Option<&EventConfig>,
    current_open: bool,
    current_channels_open: bool,
    current_mode: u8,
    current_ready_creates: bool,
) -> (bool, bool, u8, bool) {
    let Some(config) = config else {
        return (
            current_open,
            current_channels_open,
            current_mode,
            current_ready_creates,
        );
    };
    let mut open = current_open;
    let mut channels_open = current_channels_open;
    let mut mode = current_mode;
    if let Some(messages) = config.messages.as_ref() {
        if let Some(next) = filtered_list_value(messages.filtered_list.as_ref()) {
            open = next;
        }
        if let Some(next) = bot_message_mode_value(messages.bot_messages.as_ref(), mode) {
            mode = next;
        }
    }
    if let Some(channels) = config.channels.as_ref()
        && let Some(next) = filtered_list_value(channels.filtered_list.as_ref())
    {
        channels_open = next;
    }
    let mut ready_creates = current_ready_creates;
    if let Some(gc) = config.guild_create.as_ref()
        && let Some(next) = ready_creates_value(gc.ready_creates.as_ref())
    {
        ready_creates = next;
    }
    (open, channels_open, mode, ready_creates)
}

/// Normalize `filtered_list`: `null` → open (the default), `"open"`/`"closed"`
/// set it, absent or malformed → keep the current value (`None`).
fn filtered_list_value(value: Option<&Value>) -> Option<bool> {
    match value {
        None => None,
        Some(Value::Null) => Some(true),
        Some(Value::String(s)) if s == "open" => Some(true),
        Some(Value::String(s)) if s == "closed" => Some(false),
        Some(_) => None,
    }
}

/// Normalize `ready_creates`: `null` → true (the documented default), bool →
/// that value, absent or malformed → keep the current value (`None`).
fn ready_creates_value(value: Option<&Value>) -> Option<bool> {
    match value {
        None => None,
        Some(Value::Null) => Some(true),
        Some(Value::Bool(value)) => Some(*value),
        Some(_) => None,
    }
}

/// Resolve `bot_messages` into the single atomic mode. `None` (absent) keeps
/// the current value; `null` → DROP; `"interactions"` → INTERACTIONS; bool →
/// ALL/DROP; malformed → keep the current value.
fn bot_message_mode_value(bot_messages: Option<&Value>, current: u8) -> Option<u8> {
    match bot_messages {
        None => None,
        Some(Value::Null) => Some(BOT_MODE_DROP),
        Some(Value::Bool(true)) => Some(BOT_MODE_ALL),
        Some(Value::Bool(false)) => Some(BOT_MODE_DROP),
        Some(Value::String(s)) if s == INTERACTIONS_MODE => Some(BOT_MODE_INTERACTIONS),
        Some(_) => Some(current),
    }
}

fn default_open_value_json(open: bool) -> Value {
    Value::String(if open { "open" } else { "closed" }.to_owned())
}

fn bot_message_mode_value_json(mode: u8) -> Value {
    match mode {
        BOT_MODE_ALL => Value::Bool(true),
        BOT_MODE_INTERACTIONS => Value::String(INTERACTIONS_MODE.to_owned()),
        _ => Value::Bool(false),
    }
}

/// Normalize a presence JSON value to a string the payload parser accepts.
/// Both the documented object form and the escaped-string form are supported.
pub(crate) fn presence_value_to_string(v: &Value) -> Option<String> {
    match v {
        Value::String(s) => Some(s.clone()),
        Value::Null => None,
        other => serde_json::to_string(other).ok(),
    }
}

impl SocketConfig {
    pub fn into_ws_config(self) -> WsConfig {
        // An empty list (including explicit JSON `null`) means all events;
        // a `{"high","medium","low"}` object pins per-event priority.
        let events = events_value_to_filter(self.events.as_ref()).flatten();
        // A fresh bot has no "current" values, so absent/malformed nested
        // fields keep the documented defaults (open + DROP). An explicit
        // top-level `null` resets everything to those same defaults.
        let (default_open, channels_default_open, mode, ready_creates) = match self
            .event_config
            .as_ref()
        {
            Some(value) if value.is_null() => (true, true, BOT_MODE_DROP, true),
            Some(value) => event_config_from_value(value)
                .map(|config| resolve_event_config(Some(&config), true, true, BOT_MODE_DROP, true))
                .unwrap_or((true, true, BOT_MODE_DROP, true)),
            None => (true, true, BOT_MODE_DROP, true),
        };
        let intents = self.intents.unwrap_or(0);
        let payload = self
            .presence
            .as_ref()
            .and_then(presence_value_to_string)
            .as_deref()
            .and_then(WsConfig::parse_presence);

        let auto_resharding = match self.auto_resharding {
            Some(Value::Bool(b)) => b,
            Some(Value::Null) => false,
            _ => false,
        };

        WsConfig::with_fields(
            events,
            intents,
            payload,
            default_open,
            channels_default_open,
            mode,
            ready_creates,
            auto_resharding,
        )
    }
}

#[cfg(test)]
mod tests {

    #[test]
    fn channels_filter_matches_container_on_create_self_on_update() {
        let cfg = WsConfig::new();
        cfg.update_from_socket(&SocketConfig {
            event_config: Some(serde_json::json!({"channels":{"filtered_list":"closed"}})),
            ..Default::default()
        });
        cfg.set_watched_for(FilterKind::Channels, 1, vec![777]);

        // A watched guild with no parent_id must not fail open under closed policy.
        let (_, e) =
            envelope(r#"{"t":"CHANNEL_CREATE","op":0,"d":{"guild_id":"1","parent_id":null}}"#);
        assert_eq!(
            cfg.should_broadcast(&EventKey::parse("CHANNEL_CREATE"), &e),
            None,
            "watched guild with no parent_id must not fail open under closed policy"
        );

        // A create's own id is unknown; it is matched by its container.
        let (_, e) = envelope(
            r#"{"t":"CHANNEL_CREATE","op":0,"d":{"guild_id":"1","id":"100","parent_id":"777"}}"#,
        );
        assert!(
            cfg.should_broadcast(&EventKey::parse("CHANNEL_CREATE"), &e)
                .is_some()
        );
        let (_, e) = envelope(
            r#"{"t":"THREAD_CREATE","op":0,"d":{"guild_id":"1","id":"200","parent_id":"777"}}"#,
        );
        assert!(
            cfg.should_broadcast(&EventKey::parse("THREAD_CREATE"), &e)
                .is_some()
        );

        let (_, e) = envelope(
            r#"{"t":"CHANNEL_UPDATE","op":0,"d":{"guild_id":"1","id":"777","parent_id":"999"}}"#,
        );
        assert!(
            cfg.should_broadcast(&EventKey::parse("CHANNEL_UPDATE"), &e)
                .is_some()
        );
        let (_, e) = envelope(
            r#"{"t":"CHANNEL_UPDATE","op":0,"d":{"guild_id":"1","id":"999","parent_id":"777"}}"#,
        );
        assert_eq!(
            cfg.should_broadcast(&EventKey::parse("CHANNEL_UPDATE"), &e),
            None
        );

        let (_, e) = envelope(
            r#"{"t":"CHANNEL_PINS_UPDATE","op":0,"d":{"guild_id":"1","channel_id":"777"}}"#,
        );
        assert!(
            cfg.should_broadcast(&EventKey::parse("CHANNEL_PINS_UPDATE"), &e)
                .is_some()
        );
    }

    fn event_type_allowed(cfg: &WsConfig, key: &EventKey<'_>) -> bool {
        match cfg.event_filter().as_ref() {
            Some(filter) => filter.contains(key),
            None => true,
        }
    }

    use super::{
        BOT_MODE_ALL, BOT_MODE_DROP, BOT_MODE_INTERACTIONS, ChannelFilter, EventFilter, EventKey,
        EventType, FastFilter, FilterKind, SocketConfig, WsConfig, event_type_name,
    };
    use crate::event::EventEnvelope;
    use crate::priority_queue::Priority;
    use serde_json::Value;

    /// Nested `event_config` with both message fields present. Passing
    /// `Value::Null` for a field is an explicit reset of that field.
    fn nested_config(bot_messages: Value, filtered_list: Value) -> Value {
        serde_json::json!({
            "messages": {
                "bot_messages": bot_messages,
                "filtered_list": filtered_list
            }
        })
    }

    #[test]
    fn config_events_and_names_round_trip() {
        let missing: SocketConfig = serde_json::from_str("{}").unwrap();
        assert!(missing.events.is_none());

        let null: SocketConfig = serde_json::from_str(r#"{"events":null}"#).unwrap();
        assert_eq!(null.events, Some(Value::Null));

        let cfg = WsConfig::new();
        cfg.update_from_socket(&SocketConfig {
            events: Some(serde_json::json!(["MESSAGE_CREATE"])),
            ..Default::default()
        });
        assert!(event_type_allowed(&cfg, &EventKey::parse("MESSAGE_CREATE")));
        assert!(!event_type_allowed(&cfg, &EventKey::parse("GUILD_CREATE")));
        assert_eq!(
            cfg.as_socket_config().events,
            Some(serde_json::json!(["MESSAGE_CREATE"]))
        );

        // Malformed `events` updates are ignored.
        cfg.update_from_socket(&SocketConfig {
            events: Some(Value::String("nope".to_string())),
            ..Default::default()
        });
        assert!(event_type_allowed(&cfg, &EventKey::parse("MESSAGE_CREATE")));
        assert!(!event_type_allowed(&cfg, &EventKey::parse("GUILD_CREATE")));

        cfg.update_from_socket(&SocketConfig::default());
        assert!(!event_type_allowed(&cfg, &EventKey::parse("GUILD_CREATE")));

        // Explicit null clears the filter; GET_CONFIG emits `[]`.
        cfg.update_from_socket(&SocketConfig {
            events: Some(Value::Null),
            ..Default::default()
        });
        assert!(event_type_allowed(&cfg, &EventKey::parse("GUILD_CREATE")));
        let json: Value = serde_json::from_str(&cfg.to_socket_json()).unwrap();
        assert_eq!(json["events"], serde_json::json!([]));
        assert_eq!(cfg.as_socket_config().events, Some(serde_json::json!([])));

        let fresh = SocketConfig {
            events: Some(Value::Null),
            ..Default::default()
        }
        .into_ws_config();
        assert!(event_type_allowed(&fresh, &EventKey::parse("GUILD_CREATE")));

        assert_eq!(event_type_name(EventType::GatewayHello), "GATEWAY_HELLO");
        assert_eq!(
            event_type_name(EventType::GatewayReconnect),
            "GATEWAY_RECONNECT"
        );
        assert_eq!(event_type_name(EventType::GatewayClose), "GATEWAY_CLOSE");
        assert_eq!(
            event_type_name(EventType::GatewayHeartbeat),
            "GATEWAY_HEARTBEAT"
        );
        assert_eq!(
            event_type_name(EventType::GatewayHeartbeatAck),
            "GATEWAY_HEARTBEAT_ACK"
        );
        assert_eq!(
            event_type_name(EventType::GatewayInvalidateSession),
            "GATEWAY_INVALIDATE_SESSION"
        );
        assert_eq!(event_type_name(EventType::MessageCreate), "MESSAGE_CREATE");
        assert_eq!(event_type_name(EventType::BanAdd), "GUILD_BAN_ADD");

        let mut known = rustc_hash::FxHashSet::default();
        known.insert(EventType::GatewayHello);
        known.insert(EventType::MessageCreate);
        known.insert(EventType::GatewayReconnect);
        let filter = EventFilter {
            known,
            unknown: ["ZZZ_FUTURE_EVENT".to_string()].into_iter().collect(),
            priority: rustc_hash::FxHashMap::default(),
        };
        assert_eq!(
            filter.names(),
            vec![
                "GATEWAY_HELLO".to_string(),
                "GATEWAY_RECONNECT".to_string(),
                "MESSAGE_CREATE".to_string(),
                "ZZZ_FUTURE_EVENT".to_string(),
            ]
        );

        // Insertion order does not change output.
        let a = EventFilter::from_names(vec![
            "MESSAGE_CREATE".to_owned(),
            "GUILD_CREATE".to_owned(),
            "SOME_FUTURE_EVENT".to_owned(),
        ]);
        let b = EventFilter::from_names(vec![
            "SOME_FUTURE_EVENT".to_owned(),
            "GUILD_CREATE".to_owned(),
            "MESSAGE_CREATE".to_owned(),
        ]);
        assert_eq!(a.names(), b.names());
        assert_eq!(
            a.names(),
            vec![
                "GUILD_CREATE".to_string(),
                "MESSAGE_CREATE".to_string(),
                "SOME_FUTURE_EVENT".to_string(),
            ]
        );

        let dupes = EventFilter::from_names(vec![
            "MESSAGE_CREATE".to_owned(),
            "MESSAGE_CREATE".to_owned(),
            "SOME_FUTURE_EVENT".to_owned(),
            "SOME_FUTURE_EVENT".to_owned(),
        ]);
        assert_eq!(
            dupes.names(),
            vec![
                "MESSAGE_CREATE".to_string(),
                "SOME_FUTURE_EVENT".to_string(),
            ]
        );

        let unknown_only = EventFilter::from_names(vec![
            "ZZZ_FUTURE_EVENT".to_owned(),
            "AAA_FUTURE_EVENT".to_owned(),
            "MMM_FUTURE_EVENT".to_owned(),
        ]);
        assert_eq!(
            unknown_only.names(),
            vec![
                "AAA_FUTURE_EVENT".to_string(),
                "MMM_FUTURE_EVENT".to_string(),
                "ZZZ_FUTURE_EVENT".to_string(),
            ]
        );

        let cfg = WsConfig::new();
        cfg.update_from_socket(&SocketConfig {
            events: Some(serde_json::json!(["MESSAGE_CREATE", "GUILD_CREATE"])),
            ..Default::default()
        });
        let json: serde_json::Value = serde_json::from_str(&cfg.to_socket_json()).unwrap();
        assert_eq!(
            json["events"],
            serde_json::json!(["GUILD_CREATE", "MESSAGE_CREATE"])
        );

        let cfg = WsConfig::new();
        cfg.update_from_socket(&SocketConfig {
            events: Some(serde_json::json!(["SOME_FUTURE_EVENT"])),
            ..Default::default()
        });
        assert!(cfg.to_socket_json().contains("SOME_FUTURE_EVENT"));
    }

    #[test]
    fn identify_fields_presence_and_fingerprint() {
        let raw =
            r#"{"activities":[{"name":"hi","type":0}],"afk":false,"since":null,"status":"online"}"#;
        let cfg = SocketConfig {
            presence: Some(Value::String(raw.to_string())),
            ..Default::default()
        }
        .into_ws_config();
        let payload = cfg.presence_payload().expect("presence should parse");
        assert_eq!(
            payload.status,
            twilight_model::gateway::presence::Status::Online
        );
        assert_eq!(payload.activities.len(), 1);

        let bad = SocketConfig {
            presence: Some(Value::String("not json".to_string())),
            ..Default::default()
        }
        .into_ws_config();
        assert!(bad.presence_payload().is_none());

        let object_ws = serde_json::from_str::<SocketConfig>(
            r#"{"presence":{"activities":[],"afk":false,"since":null,"status":"dnd"}}"#,
        )
        .unwrap()
        .into_ws_config();
        assert!(
            object_ws.presence_payload().is_some(),
            "object presence must parse"
        );

        object_ws.update_from_socket(&SocketConfig {
            presence: Some(serde_json::json!({
                "activities": [],
                "afk": false,
                "since": null,
                "status": "dnd"
            })),
            ..Default::default()
        });
        assert!(
            object_ws.presence_payload().is_some(),
            "object presence via update_from_socket must parse"
        );

        let raw = r#"{"activities":[],"afk":false,"since":null,"status":"dnd"}"#;
        let cfg = SocketConfig {
            presence: Some(Value::String(raw.to_string())),
            ..Default::default()
        }
        .into_ws_config();
        assert!(cfg.presence_payload().is_some());

        cfg.update_from_socket(&SocketConfig::default());
        assert!(cfg.presence_payload().is_some());

        cfg.update_from_socket(&SocketConfig {
            presence: Some(Value::Null),
            ..Default::default()
        });
        assert!(cfg.presence_payload().is_none());

        let missing: SocketConfig = serde_json::from_str("{}").unwrap();
        assert!(missing.presence.is_none());
        let null: SocketConfig = serde_json::from_str(r#"{"presence":null}"#).unwrap();
        assert_eq!(null.presence, Some(Value::Null));
        let set: SocketConfig = serde_json::from_str(r#"{"presence":"{}"}"#).unwrap();
        assert_eq!(set.presence, Some(Value::String("{}".to_string())));

        let cfg = WsConfig::new();
        cfg.set_watched_for(FilterKind::MessageChannels, 7, vec![8]);
        let channels_before = cfg.watched_snapshot_for(FilterKind::MessageChannels);
        cfg.update_from_socket(&SocketConfig {
            events: Some(serde_json::json!(["MESSAGE_CREATE"])),
            event_config: Some(nested_config(Value::Bool(true), Value::Null)),
            ..Default::default()
        });
        let fresh = SocketConfig {
            intents: Some(513),
            presence: Some(Value::String(
                r#"{"activities":[],"afk":false,"since":null,"status":"dnd"}"#.to_string(),
            )),
            ..Default::default()
        }
        .into_ws_config();
        cfg.overwrite_identify_from(&fresh);
        assert_eq!(cfg.intents(), 513);
        assert!(cfg.presence_payload().is_some());
        assert!(
            cfg.presence_json().unwrap().contains("dnd"),
            "presence is overwritten by the commit"
        );
        assert_eq!(cfg.bot_message_mode(), BOT_MODE_ALL);
        let filter_guard = cfg.event_filter();
        assert_eq!(
            (*filter_guard).as_ref().unwrap().names(),
            vec!["MESSAGE_CREATE".to_string()]
        );
        // Watched channels are runtime-managed and survive.
        assert_eq!(
            cfg.watched_snapshot_for(FilterKind::MessageChannels),
            channels_before
        );

        let cfg = WsConfig::new();
        let baseline = cfg.identify_fingerprint();
        assert_eq!(cfg.identify_fingerprint(), baseline);
        // Two independent configs with the same identify fields agree.
        assert_eq!(WsConfig::new().identify_fingerprint(), baseline);

        // Runtime-only fields do not change the fingerprint.
        cfg.update_from_socket(&SocketConfig {
            events: Some(serde_json::json!(["MESSAGE_CREATE"])),
            event_config: Some(nested_config(Value::Bool(true), Value::Null)),
            ..Default::default()
        });
        assert_eq!(cfg.identify_fingerprint(), baseline);

        // Intents are identify-time; changing them changes the fingerprint.
        let intents_socket = SocketConfig {
            intents: Some(513),
            ..Default::default()
        };
        let with_intents = intents_socket.clone().into_ws_config();
        assert_ne!(with_intents.identify_fingerprint(), baseline);
        assert_eq!(
            with_intents.identify_fingerprint(),
            intents_socket.into_ws_config().identify_fingerprint()
        );

        let with_presence = SocketConfig {
            presence: Some(Value::String(
                r#"{"activities":[],"afk":false,"since":null,"status":"dnd"}"#.to_string(),
            )),
            ..Default::default()
        }
        .into_ws_config();
        assert_ne!(with_presence.identify_fingerprint(), baseline);
        let with_other_presence = SocketConfig {
            presence: Some(Value::String(
                r#"{"activities":[],"afk":false,"since":null,"status":"online"}"#.to_string(),
            )),
            ..Default::default()
        }
        .into_ws_config();
        assert_ne!(
            with_presence.identify_fingerprint(),
            with_other_presence.identify_fingerprint()
        );

        // Clearing presence restores the no-presence baseline.
        with_presence.clear_presence();
        assert_eq!(with_presence.identify_fingerprint(), baseline);
    }

    #[test]
    fn event_config_nested_and_bot_message_modes() {
        let missing: SocketConfig = serde_json::from_str("{}").unwrap();
        assert!(missing.event_config.is_none());
        let nulls: SocketConfig = serde_json::from_str(r#"{"event_config":null}"#).unwrap();
        assert_eq!(nulls.event_config, Some(Value::Null));
        let nested: SocketConfig = serde_json::from_str(
            r#"{"event_config":{"messages":{"bot_messages":false,"filtered_list":"open"}}}"#,
        )
        .unwrap();
        assert!(nested.event_config.is_some());
        let flat: SocketConfig = serde_json::from_str(
            r#"{"send_bot_events":true,"default_guild_policy":"closed","bot_messages":true}"#,
        )
        .unwrap();
        assert!(flat.event_config.is_none());

        let cfg = SocketConfig::default().into_ws_config();
        assert!(cfg.default_open());
        assert_eq!(cfg.bot_message_mode(), BOT_MODE_DROP);

        let closed = SocketConfig {
            event_config: Some(nested_config(
                Value::Bool(false),
                Value::String("closed".into()),
            )),
            ..Default::default()
        }
        .into_ws_config();
        assert!(!closed.default_open());
        let opened = SocketConfig {
            event_config: Some(nested_config(
                Value::Bool(false),
                Value::String("open".into()),
            )),
            ..Default::default()
        }
        .into_ws_config();
        assert!(opened.default_open());
        let malformed_policy = SocketConfig {
            event_config: Some(nested_config(
                Value::Bool(false),
                Value::String("banana".into()),
            )),
            ..Default::default()
        }
        .into_ws_config();
        assert!(
            malformed_policy.default_open(),
            "malformed policy keeps the default"
        );
        let null_policy = SocketConfig {
            event_config: Some(nested_config(Value::Bool(false), Value::Null)),
            ..Default::default()
        }
        .into_ws_config();
        assert!(null_policy.default_open());

        let interactions = SocketConfig {
            event_config: Some(nested_config(
                Value::String("interactions".into()),
                Value::Null,
            )),
            ..Default::default()
        }
        .into_ws_config();
        assert_eq!(interactions.bot_message_mode(), BOT_MODE_INTERACTIONS);
        let all = SocketConfig {
            event_config: Some(nested_config(Value::Bool(true), Value::Null)),
            ..Default::default()
        }
        .into_ws_config();
        assert_eq!(all.bot_message_mode(), BOT_MODE_ALL);
        let drop = SocketConfig {
            event_config: Some(nested_config(Value::Bool(false), Value::Null)),
            ..Default::default()
        }
        .into_ws_config();
        assert_eq!(drop.bot_message_mode(), BOT_MODE_DROP);
        let null_mode = SocketConfig {
            event_config: Some(nested_config(Value::Null, Value::Null)),
            ..Default::default()
        }
        .into_ws_config();
        assert_eq!(null_mode.bot_message_mode(), BOT_MODE_DROP);
        let malformed_mode = SocketConfig {
            event_config: Some(nested_config(
                Value::Number(serde_json::Number::from(7)),
                Value::Null,
            )),
            ..Default::default()
        }
        .into_ws_config();
        assert_eq!(
            malformed_mode.bot_message_mode(),
            BOT_MODE_DROP,
            "malformed bot_messages keeps the default"
        );
        let reset = SocketConfig {
            event_config: Some(Value::Null),
            ..Default::default()
        }
        .into_ws_config();
        assert!(reset.default_open());
        assert_eq!(reset.bot_message_mode(), BOT_MODE_DROP);

        let cfg = WsConfig::new();
        cfg.update_from_socket(&SocketConfig {
            event_config: Some(nested_config(
                Value::Bool(true),
                Value::String("closed".into()),
            )),
            ..Default::default()
        });
        assert!(!cfg.default_open());
        assert_eq!(cfg.bot_message_mode(), BOT_MODE_ALL);
        cfg.update_from_socket(&SocketConfig::default());
        assert!(!cfg.default_open(), "absent field keeps the current policy");
        assert_eq!(cfg.bot_message_mode(), BOT_MODE_ALL);
        cfg.update_from_socket(&SocketConfig {
            event_config: Some(serde_json::json!({
                "messages": {"bot_messages": 7, "filtered_list": "nope"}
            })),
            ..Default::default()
        });
        assert!(
            !cfg.default_open(),
            "malformed field keeps the current policy"
        );
        assert_eq!(cfg.bot_message_mode(), BOT_MODE_ALL);

        cfg.update_from_socket(&SocketConfig {
            event_config: Some(serde_json::json!({
                "messages": {"bot_messages": "interactions"}
            })),
            ..Default::default()
        });
        assert_eq!(cfg.bot_message_mode(), BOT_MODE_INTERACTIONS);
        assert!(
            !cfg.default_open(),
            "omitted filtered_list keeps the current policy"
        );
        cfg.update_from_socket(&SocketConfig {
            event_config: Some(serde_json::json!({
                "messages": {"filtered_list": "open"}
            })),
            ..Default::default()
        });
        assert!(cfg.default_open());
        assert_eq!(
            cfg.bot_message_mode(),
            BOT_MODE_INTERACTIONS,
            "omitted bot_messages keeps the current mode"
        );

        cfg.update_from_socket(&SocketConfig {
            event_config: Some(serde_json::json!({"messages": null})),
            ..Default::default()
        });
        assert!(cfg.default_open());
        assert_eq!(cfg.bot_message_mode(), BOT_MODE_DROP);

        cfg.update_from_socket(&SocketConfig {
            event_config: Some(nested_config(
                Value::Bool(true),
                Value::String("closed".into()),
            )),
            ..Default::default()
        });
        assert_eq!(cfg.bot_message_mode(), BOT_MODE_ALL);
        assert!(!cfg.default_open());
        cfg.update_from_socket(&SocketConfig {
            event_config: Some(Value::Null),
            ..Default::default()
        });
        assert!(cfg.default_open());
        assert_eq!(cfg.bot_message_mode(), BOT_MODE_DROP);

        cfg.update_from_socket(&SocketConfig {
            event_config: Some(Value::String("nope".into())),
            ..Default::default()
        });
        assert!(cfg.default_open());
        assert_eq!(cfg.bot_message_mode(), BOT_MODE_DROP);

        let cfg = SocketConfig {
            event_config: Some(nested_config(
                Value::String("interactions".into()),
                Value::String("closed".into()),
            )),
            ..Default::default()
        }
        .into_ws_config();
        let mut expected = nested_config(
            Value::String("interactions".into()),
            Value::String("closed".into()),
        );
        if let Value::Object(ref mut map) = expected {
            map.insert(
                "channels".to_owned(),
                serde_json::json!({"filtered_list": "open"}),
            );
            map.insert(
                "guild_create".to_owned(),
                serde_json::json!({"ready_creates": true}),
            );
        }
        assert_eq!(cfg.as_socket_config().event_config, Some(expected.clone()));
        let json: Value = serde_json::from_str(&cfg.to_socket_json()).unwrap();
        assert_eq!(json["event_config"], expected);
        assert!(json.get("send_bot_events").is_none());
        assert!(json.get("default_guild_policy").is_none());
        assert!(json.get("bot_messages").is_none());

        let cfg = SocketConfig {
            event_config: Some(nested_config(
                Value::String("interactions".into()),
                Value::Null,
            )),
            ..Default::default()
        }
        .into_ws_config();
        assert!(matches!(
            cfg.fast_filter(&EventKey::parse("MESSAGE_CREATE")),
            FastFilter::NeedData
        ));
        let cfg = SocketConfig {
            event_config: Some(nested_config(
                Value::Bool(true),
                Value::String("closed".into()),
            )),
            ..Default::default()
        }
        .into_ws_config();
        assert!(matches!(
            cfg.fast_filter(&EventKey::parse("MESSAGE_CREATE")),
            FastFilter::NeedData
        ));
        assert!(matches!(
            cfg.fast_filter(&EventKey::parse("GUILD_CREATE")),
            FastFilter::Ready(Priority::Low)
        ));

        let (_, guild_msg) =
            envelope(r#"{"t":"MESSAGE_CREATE","op":0,"d":{"guild_id":"1","channel_id":"2"}}"#);
        let (_, dm_msg) = envelope(r#"{"t":"MESSAGE_CREATE","op":0,"d":{"channel_id":"2"}}"#);
        assert_eq!(
            cfg.should_broadcast(&EventKey::parse("MESSAGE_CREATE"), &guild_msg),
            None,
            "closed policy denies a guild with no entry"
        );
        assert_eq!(
            cfg.should_broadcast(&EventKey::parse("MESSAGE_CREATE"), &dm_msg),
            Some(Priority::Medium),
            "DMs ignore the guild policy"
        );
        cfg.set_watched_for(FilterKind::MessageChannels, 1, vec![2]);
        assert_eq!(
            cfg.should_broadcast(&EventKey::parse("MESSAGE_CREATE"), &guild_msg),
            Some(Priority::Medium),
            "an explicit entry still allows its channels"
        );
        cfg.set_watched_for(FilterKind::MessageChannels, 1, vec![0]);
        assert_eq!(
            cfg.should_broadcast(&EventKey::parse("MESSAGE_CREATE"), &guild_msg),
            None,
            "the 0 sentinel blocks all channels of that guild"
        );

        let cfg = SocketConfig {
            event_config: Some(nested_config(
                Value::String("interactions".into()),
                Value::Null,
            )),
            ..Default::default()
        }
        .into_ws_config();
        let (key, plain_bot) = envelope(
            r#"{"t":"MESSAGE_CREATE","op":0,"d":{"guild_id":"1","channel_id":"2","author":{"bot":true}}}"#,
        );
        let (_, interaction_bot) = envelope(
            r#"{"t":"MESSAGE_CREATE","op":0,"d":{"guild_id":"1","channel_id":"2","author":{"bot":true},"interaction_metadata":{}}}"#,
        );
        let (_, user) =
            envelope(r#"{"t":"MESSAGE_CREATE","op":0,"d":{"guild_id":"1","channel_id":"2"}}"#);
        assert_eq!(priority(&cfg, &(key, plain_bot)), None);
        assert_eq!(
            cfg.should_broadcast(&EventKey::parse("MESSAGE_CREATE"), &interaction_bot),
            Some(Priority::Medium)
        );
        assert_eq!(
            cfg.should_broadcast(&EventKey::parse("MESSAGE_CREATE"), &user),
            Some(Priority::Medium)
        );
    }

    #[test]
    fn malformed_event_config_sibling_keeps_valid_fields() {
        // A malformed `messages` must not swallow a valid sibling.
        let cfg = WsConfig::new();
        cfg.update_from_socket(&SocketConfig {
            event_config: Some(serde_json::json!({
                "messages": 5,
                "channels": {"filtered_list": "closed"},
                "guild_create": {"ready_creates": false}
            })),
            ..Default::default()
        });
        assert!(
            !cfg.channels_default_open(),
            "valid channels sibling must be applied"
        );
        assert!(
            !cfg.ready_creates(),
            "valid guild_create sibling must apply"
        );
        assert!(cfg.default_open(), "malformed messages keeps the default");
        assert_eq!(cfg.bot_message_mode(), BOT_MODE_DROP);

        cfg.update_from_socket(&SocketConfig {
            event_config: Some(serde_json::json!({
                "messages": {"bot_messages": true, "filtered_list": "closed"},
                "channels": 5
            })),
            ..Default::default()
        });
        assert_eq!(cfg.bot_message_mode(), BOT_MODE_ALL);
        assert!(
            !cfg.default_open(),
            "valid messages fields still apply with a malformed sibling"
        );
        assert!(
            !cfg.channels_default_open(),
            "malformed channels keeps the current policy"
        );

        // Null resets, omission keeps, a malformed value keeps its field.
        cfg.update_from_socket(&SocketConfig {
            event_config: Some(serde_json::json!({
                "messages": null,
                "channels": null
            })),
            ..Default::default()
        });
        assert!(cfg.default_open());
        assert_eq!(cfg.bot_message_mode(), BOT_MODE_DROP);
        assert!(cfg.channels_default_open());
        cfg.update_from_socket(&SocketConfig {
            event_config: Some(serde_json::json!({
                "messages": {"bot_messages": 7, "filtered_list": "closed"}
            })),
            ..Default::default()
        });
        assert!(!cfg.default_open(), "valid filtered_list still applies");
        assert_eq!(
            cfg.bot_message_mode(),
            BOT_MODE_DROP,
            "malformed mode keeps"
        );
    }

    #[test]
    fn guild_create_ready_creates_null_resets_to_default() {
        let cfg = SocketConfig {
            event_config: Some(serde_json::json!({
                "guild_create": {"ready_creates": false}
            })),
            ..Default::default()
        }
        .into_ws_config();
        assert!(!cfg.ready_creates());

        cfg.update_from_socket(&SocketConfig {
            event_config: Some(serde_json::json!({
                "guild_create": {"ready_creates": null}
            })),
            ..Default::default()
        });
        assert!(cfg.ready_creates(), "nested null resets ready_creates");
        assert_eq!(
            cfg.as_socket_config().event_config.unwrap()["guild_create"]["ready_creates"],
            Value::Bool(true)
        );

        cfg.update_from_socket(&SocketConfig {
            event_config: Some(serde_json::json!({"guild_create": {"ready_creates": false}})),
            ..Default::default()
        });
        cfg.update_from_socket(&SocketConfig {
            event_config: Some(serde_json::json!({"guild_create": {}})),
            ..Default::default()
        });
        assert!(!cfg.ready_creates(), "absent keeps the current value");
        cfg.update_from_socket(&SocketConfig {
            event_config: Some(serde_json::json!({
                "guild_create": {"ready_creates": 7}
            })),
            ..Default::default()
        });
        assert!(!cfg.ready_creates(), "malformed keeps the current value");

        cfg.update_from_socket(&SocketConfig {
            event_config: Some(serde_json::json!({"guild_create": null})),
            ..Default::default()
        });
        assert!(cfg.ready_creates(), "top-level null resets ready_creates");
    }

    fn key_of(json: &str) -> EventKey<'_> {
        // Recover `t` from the JSON; the real header scan supplies it.
        json.find("\"t\":\"")
            .and_then(|i| json[i + 5..].find('"').map(|j| &json[i + 5..i + 5 + j]))
            .map(EventKey::parse)
            .unwrap_or(EventKey::Unknown("UNKNOWN"))
    }

    fn envelope(json: &str) -> (EventKey<'_>, EventEnvelope) {
        (
            key_of(json),
            serde_json::from_str(json).expect("valid envelope json"),
        )
    }

    fn priority(cfg: &WsConfig, e: &(EventKey<'_>, EventEnvelope)) -> Option<Priority> {
        cfg.should_broadcast(&e.0, &e.1)
    }

    /// Mirror run_shard's per-frame decision; fast filter first, then one
    /// envelope parse for NeedData.
    fn decision(cfg: &WsConfig, json: &str) -> Option<Priority> {
        let key = key_of(json);
        match cfg.fast_filter(&key) {
            FastFilter::Drop => None,
            FastFilter::Ready(priority) => Some(priority),
            FastFilter::NeedData => {
                let envelope = serde_json::from_str::<EventEnvelope>(json).ok()?;
                cfg.should_broadcast(&key, &envelope)
            }
        }
    }

    #[test]
    fn message_events_share_one_parse_path() {
        // `bot_messages=all`, no watched guilds; every message event takes
        // NeedData.
        let all = SocketConfig {
            event_config: Some(nested_config(Value::Bool(true), Value::Null)),
            ..Default::default()
        }
        .into_ws_config();
        assert_eq!(all.bot_message_mode(), BOT_MODE_ALL);

        const MESSAGE_EVENTS: [&str; 4] = [
            "MESSAGE_CREATE",
            "MESSAGE_UPDATE",
            "MESSAGE_DELETE",
            "MESSAGE_DELETE_BULK",
        ];
        for name in MESSAGE_EVENTS {
            assert!(
                matches!(
                    all.fast_filter(&EventKey::parse(name)),
                    FastFilter::NeedData
                ),
                "{name} must take NeedData even in mode ALL"
            );
        }

        // Malformed `d` fails closed for all four message kinds.
        for name in MESSAGE_EVENTS {
            let missing = format!(r#"{{"t":"{name}","op":0}}"#);
            let null_d = format!(r#"{{"t":"{name}","op":0,"d":null}}"#);
            let unparseable = format!(r#"{{"t":"{name}","op":0,"d":{{"guild_id":"nope"}}}}"#);
            assert_eq!(decision(&all, &missing), None, "{name}: missing d");
            assert_eq!(decision(&all, &null_d), None, "{name}: d:null");
            assert_eq!(decision(&all, &unparseable), None, "{name}: unparseable d");
        }

        let valid = r#"{"t":"MESSAGE_CREATE","op":0,"d":{"guild_id":"1","channel_id":"2"}}"#;
        assert_eq!(decision(&all, valid), Some(Priority::Medium));
        let bot = r#"{"t":"MESSAGE_CREATE","op":0,"d":{"guild_id":"1","channel_id":"2","author":{"bot":true}}}"#;
        assert_eq!(decision(&all, bot), Some(Priority::Medium));
        let drop = WsConfig::new();
        assert_eq!(
            decision(&drop, bot),
            None,
            "mode DROP still drops bot authors"
        );
        // A bot-authored DELETE has no `author`, still fail-closed on a
        // malformed envelope.
        let bot_delete = r#"{"t":"MESSAGE_DELETE","op":0,"d":{"guild_id":"1"}}"#;
        assert_eq!(decision(&all, bot_delete), Some(Priority::Medium));

        // Non-message events are zero-parse even when `d` is missing.
        assert!(matches!(
            all.fast_filter(&EventKey::parse("CHANNEL_CREATE")),
            FastFilter::Ready(Priority::Low)
        ));
        let channel_no_d = r#"{"t":"CHANNEL_CREATE","op":0}"#;
        assert_eq!(decision(&all, channel_no_d), Some(Priority::Low));
    }

    #[test]
    fn event_filter_priority_and_channel_gating() {
        let cfg = WsConfig::new(); // bot filter on by default, no channels
        assert!(matches!(
            cfg.fast_filter(&EventKey::parse("GUILD_CREATE")),
            FastFilter::Ready(Priority::Low)
        ));
        assert!(matches!(
            cfg.fast_filter(&EventKey::parse("INTERACTION_CREATE")),
            FastFilter::Ready(Priority::High)
        ));
        assert!(matches!(
            cfg.fast_filter(&EventKey::parse("SOME_FUTURE_EVENT")),
            FastFilter::Ready(Priority::Low)
        ));
        assert!(matches!(
            cfg.fast_filter(&EventKey::parse("MESSAGE_CREATE")),
            FastFilter::NeedData
        ));

        cfg.update_from_socket(&SocketConfig {
            event_config: Some(nested_config(Value::Bool(true), Value::Null)),
            ..Default::default()
        });
        cfg.set_watched_for(FilterKind::MessageChannels, 1, vec![2]);
        assert!(matches!(
            cfg.fast_filter(&EventKey::parse("MESSAGE_CREATE")),
            FastFilter::NeedData
        ));

        let cfg = WsConfig::new();
        cfg.update_from_socket(&SocketConfig {
            events: Some(serde_json::json!(["INTERACTION_CREATE"])),
            event_config: Some(nested_config(Value::Bool(true), Value::Null)),
            ..Default::default()
        });
        assert!(matches!(
            cfg.fast_filter(&EventKey::parse("MESSAGE_CREATE")),
            FastFilter::Drop
        ));
        assert!(matches!(
            cfg.fast_filter(&EventKey::parse("INTERACTION_CREATE")),
            FastFilter::Ready(Priority::High)
        ));

        let cfg = WsConfig::new();
        assert!(
            event_type_allowed(&cfg, &EventKey::parse("MESSAGE_CREATE")),
            "no filter subscribed: everything is allowed"
        );

        cfg.update_from_socket(&SocketConfig {
            events: Some(serde_json::json!(["MESSAGE_CREATE", "SOME_FUTURE_EVENT"])),
            ..Default::default()
        });

        assert!(event_type_allowed(&cfg, &EventKey::parse("MESSAGE_CREATE")));
        assert!(event_type_allowed(
            &cfg,
            &EventKey::parse("SOME_FUTURE_EVENT")
        ));
        assert!(!event_type_allowed(&cfg, &EventKey::parse("GUILD_CREATE")));

        cfg.update_from_socket(&SocketConfig {
            events: Some(serde_json::json!([])),
            ..Default::default()
        });
        assert!(
            event_type_allowed(&cfg, &EventKey::parse("GUILD_CREATE")),
            "an empty events list clears the filter and allows everything"
        );

        let cfg = WsConfig::new();
        let interaction = envelope(r#"{"t":"INTERACTION_CREATE","op":0,"d":{}}"#);
        assert_eq!(priority(&cfg, &interaction), Some(Priority::High));

        let message =
            envelope(r#"{"t":"MESSAGE_CREATE","op":0,"d":{"guild_id":"1","channel_id":"2"}}"#);
        assert_eq!(priority(&cfg, &message), Some(Priority::Medium));

        let bot = envelope(
            r#"{"t":"MESSAGE_CREATE","op":0,"d":{"guild_id":"1","channel_id":"2","author":{"bot":true}}}"#,
        );
        assert_eq!(priority(&cfg, &bot), None);

        let unknown = envelope(r#"{"t":"GUILD_UPDATE","op":0,"d":{}}"#);
        assert_eq!(priority(&cfg, &unknown), Some(Priority::Low));

        let cfg = WsConfig::new();
        cfg.update_from_socket(&SocketConfig {
            events: Some(serde_json::json!(["SOME_FUTURE_EVENT"])),
            ..Default::default()
        });

        let matching = envelope(r#"{"t":"SOME_FUTURE_EVENT","op":0,"d":{}}"#);
        assert_eq!(priority(&cfg, &matching), Some(Priority::Low));

        let other = envelope(r#"{"t":"GUILD_UPDATE","op":0,"d":{}}"#);
        assert_eq!(priority(&cfg, &other), None);

        let other_with_data =
            envelope(r#"{"t":"GUILD_UPDATE","op":0,"d":{"guild_id":"1","channel_id":"2"}}"#);
        assert_eq!(priority(&cfg, &other_with_data), None);

        let cfg = WsConfig::new();
        cfg.update_from_socket(&SocketConfig {
            events: Some(serde_json::json!(["INTERACTION_CREATE"])),
            ..Default::default()
        });
        assert_eq!(priority(&cfg, &message), None);

        assert!(serde_json::from_str::<EventEnvelope>(
            r#"{"t":"MESSAGE_CREATE","op":0,"d":{"guild_id":"1","channel_id":"2","author":{"bot":"yes"}}}"#
        )
        .is_err());

        let cfg = WsConfig::new();
        let missing = envelope(r#"{"t":"MESSAGE_CREATE","op":0}"#);
        assert_eq!(priority(&cfg, &missing), None);

        for (channels, expected) in [
            (vec![], "None"),
            (vec![1], "Single"),
            (vec![1, 2, 3, 4, 5], "Heaps"),
            (vec![1, 2, 3, 4, 5, 6], "Heaps"),
        ] {
            let variant = match ChannelFilter::from_vec(channels) {
                ChannelFilter::None => "None",
                ChannelFilter::Single(_) => "Single",
                ChannelFilter::Heaps(_) => "Heaps",
            };
            assert_eq!(variant, expected);
        }

        let single = ChannelFilter::from_vec(vec![42]);
        assert!(single.contains(42));
        assert!(!single.contains(43));
        assert_eq!(single.to_vec(), vec![42]);

        let many = ChannelFilter::from_vec(vec![1, 2, 3, 4, 5]);
        assert!(many.contains(3));
        assert!(!many.contains(9));
        let mut many_vec = many.to_vec();
        many_vec.sort_unstable();
        assert_eq!(many_vec, vec![1, 2, 3, 4, 5]);

        let heap = ChannelFilter::from_vec(vec![1, 2, 3, 4, 5, 6]);
        assert!(heap.contains(6));
        assert!(!heap.contains(7));
        assert_eq!(heap.to_vec().len(), 6);

        let none = ChannelFilter::None;
        assert!(!none.contains(1));
        assert!(none.to_vec().is_empty());

        let dupes = ChannelFilter::from_vec(vec![1, 2, 2, 3, 3, 3]);
        assert!(matches!(dupes, ChannelFilter::Heaps(_)));
        let mut dupe_vec = dupes.to_vec();
        dupe_vec.sort_unstable();
        assert_eq!(dupe_vec, vec![1, 2, 3]);

        let cfg = WsConfig::new();
        cfg.set_watched_for(FilterKind::MessageChannels, 1, vec![2]);

        let in_scope =
            envelope(r#"{"t":"MESSAGE_CREATE","op":0,"d":{"guild_id":"1","channel_id":"2"}}"#);
        assert_eq!(priority(&cfg, &in_scope), Some(Priority::Medium));

        let out_of_scope =
            envelope(r#"{"t":"MESSAGE_CREATE","op":0,"d":{"guild_id":"1","channel_id":"3"}}"#);
        assert_eq!(priority(&cfg, &out_of_scope), None);

        let cfg = WsConfig::new();
        cfg.set_watched_for(FilterKind::MessageChannels, 1, vec![2]);
        cfg.set_watched_for(FilterKind::MessageChannels, 3, vec![0]);
        cfg.update_from_socket(&SocketConfig {
            event_config: Some(nested_config(Value::Bool(true), Value::Null)),
            ..Default::default()
        });
        assert_eq!(
            cfg.watched_snapshot_for(FilterKind::MessageChannels).len(),
            2
        );
        assert!(matches!(
            cfg.fast_filter(&EventKey::parse("MESSAGE_CREATE")),
            FastFilter::NeedData
        ));

        cfg.del_guild_for(FilterKind::MessageChannels, 1);
        cfg.del_guild_for(FilterKind::MessageChannels, 3);
        assert!(
            cfg.watched_snapshot_for(FilterKind::MessageChannels)
                .is_empty()
        );
        // Message events stay on NeedData after the last watched guild.
        assert!(matches!(
            cfg.fast_filter(&EventKey::parse("MESSAGE_CREATE")),
            FastFilter::NeedData
        ));

        let cfg = WsConfig::new();
        cfg.set_watched_for(FilterKind::MessageChannels, 1, vec![2]);
        cfg.set_watched_for(FilterKind::MessageChannels, 3, vec![0]);
        cfg.update_from_socket(&SocketConfig {
            event_config: Some(nested_config(Value::Bool(true), Value::Null)),
            ..Default::default()
        });
        assert_eq!(
            cfg.watched_snapshot_for(FilterKind::MessageChannels).len(),
            2
        );
        cfg.reset_message_channels();
        assert!(
            cfg.watched_snapshot_for(FilterKind::MessageChannels)
                .is_empty()
        );
        assert!(matches!(
            cfg.fast_filter(&EventKey::parse("MESSAGE_CREATE")),
            FastFilter::NeedData
        ));
    }

    #[test]
    fn filter_kind_and_channel_event_gating() {
        for name in [
            "MESSAGE_CREATE",
            "MESSAGE_UPDATE",
            "MESSAGE_DELETE",
            "MESSAGE_DELETE_BULK",
        ] {
            assert_eq!(
                FilterKind::from_key(&EventKey::parse(name)),
                Some(FilterKind::MessageChannels),
                "{name}"
            );
        }
        for name in [
            "CHANNEL_CREATE",
            "CHANNEL_UPDATE",
            "CHANNEL_DELETE",
            "THREAD_CREATE",
            "THREAD_UPDATE",
            "THREAD_DELETE",
            "THREAD_MEMBERS_UPDATE",
        ] {
            assert_eq!(
                FilterKind::from_key(&EventKey::parse(name)),
                Some(FilterKind::Channels),
                "{name}"
            );
        }
        for name in [
            "GUILD_CREATE",
            "INTERACTION_CREATE",
            "READY",
            "FUTURE_EVENT",
        ] {
            assert_eq!(FilterKind::from_key(&EventKey::parse(name)), None, "{name}");
        }

        let cfg = WsConfig::new();
        assert!(cfg.channels_default_open());
        assert!(matches!(
            cfg.fast_filter(&EventKey::parse("CHANNEL_CREATE")),
            FastFilter::Ready(Priority::Low)
        ));
        let channel_evt =
            envelope(r#"{"t":"CHANNEL_CREATE","op":0,"d":{"guild_id":"1","parent_id":"2"}}"#);
        assert_eq!(
            cfg.should_broadcast(&EventKey::parse("CHANNEL_CREATE"), &channel_evt.1),
            Some(Priority::Low)
        );

        cfg.set_watched_for(FilterKind::Channels, 1, vec![2, 3]); // honeypot + log
        assert!(matches!(
            cfg.fast_filter(&EventKey::parse("CHANNEL_CREATE")),
            FastFilter::NeedData
        ));
        let other =
            envelope(r#"{"t":"CHANNEL_UPDATE","op":0,"d":{"guild_id":"1","parent_id":"999"}}"#);
        let dm = envelope(r#"{"t":"CHANNEL_CREATE","op":0,"d":{"parent_id":"999"}}"#);
        assert_eq!(
            cfg.should_broadcast(&EventKey::parse("CHANNEL_CREATE"), &channel_evt.1),
            Some(Priority::Low)
        );
        assert_eq!(
            cfg.should_broadcast(&EventKey::parse("CHANNEL_UPDATE"), &other.1),
            None,
            "channel events in unlisted channels are dropped"
        );
        assert_eq!(
            cfg.should_broadcast(&EventKey::parse("CHANNEL_CREATE"), &dm.1),
            Some(Priority::Low),
            "DMs are always allowed"
        );

        let thread_keep =
            envelope(r#"{"t":"THREAD_CREATE","op":0,"d":{"guild_id":"1","parent_id":"3"}}"#);
        let thread_drop =
            envelope(r#"{"t":"THREAD_DELETE","op":0,"d":{"guild_id":"1","parent_id":"999"}}"#);
        assert_eq!(
            cfg.should_broadcast(&EventKey::parse("THREAD_CREATE"), &thread_keep.1),
            Some(Priority::Low)
        );
        assert_eq!(
            cfg.should_broadcast(&EventKey::parse("THREAD_DELETE"), &thread_drop.1),
            None
        );

        // Message events are not affected by the Channels filter.
        let msg =
            envelope(r#"{"t":"MESSAGE_CREATE","op":0,"d":{"guild_id":"1","channel_id":"777"}}"#);
        assert_eq!(
            cfg.should_broadcast(&EventKey::parse("MESSAGE_CREATE"), &msg.1),
            Some(Priority::Medium)
        );

        cfg.set_watched_for(FilterKind::Channels, 1, vec![0]);
        assert_eq!(
            cfg.should_broadcast(&EventKey::parse("CHANNEL_CREATE"), &channel_evt.1),
            None,
            "the 0 sentinel blocks all channels of the guild"
        );
        cfg.del_guild_for(FilterKind::Channels, 1);
        assert!(matches!(
            cfg.fast_filter(&EventKey::parse("CHANNEL_CREATE")),
            FastFilter::Ready(Priority::Low)
        ));
        assert_eq!(
            cfg.should_broadcast(&EventKey::parse("CHANNEL_CREATE"), &other.1),
            Some(Priority::Low),
            "no entries + open default → watch all"
        );

        let closed = SocketConfig {
            event_config: Some(serde_json::json!({
                "channels": {"filtered_list": "closed"}
            })),
            ..Default::default()
        }
        .into_ws_config();
        assert!(!closed.channels_default_open());
        assert!(closed.default_open(), "the messages policy is unaffected");
        assert!(matches!(
            closed.fast_filter(&EventKey::parse("CHANNEL_CREATE")),
            FastFilter::NeedData
        ));
        assert_eq!(
            closed.should_broadcast(&EventKey::parse("CHANNEL_CREATE"), &channel_evt.1),
            None,
            "closed policy denies an unconfigured guild"
        );
        assert_eq!(
            closed.should_broadcast(&EventKey::parse("CHANNEL_CREATE"), &dm.1),
            Some(Priority::Low),
            "DMs ignore the channel policy"
        );
        let json: Value = serde_json::from_str(&closed.to_socket_json()).unwrap();
        assert_eq!(json["event_config"]["channels"]["filtered_list"], "closed");

        closed.update_from_socket(&SocketConfig::default());
        assert!(
            !closed.channels_default_open(),
            "absent keeps the current value"
        );
        closed.update_from_socket(&SocketConfig {
            event_config: Some(serde_json::json!({"channels": null})),
            ..Default::default()
        });
        assert!(closed.channels_default_open(), "null resets to open");
        closed.update_from_socket(&SocketConfig {
            event_config: Some(serde_json::json!({"channels": {"filtered_list": "closed"}})),
            ..Default::default()
        });
        assert!(!closed.channels_default_open());

        let cfg = WsConfig::new();
        cfg.set_watched_for(FilterKind::MessageChannels, 1, vec![10]);
        cfg.set_watched_for(FilterKind::Channels, 1, vec![20]);
        assert_eq!(
            cfg.watched_snapshot_for(FilterKind::Channels).get(&1),
            Some(&vec![20])
        );
        cfg.reset_watched_for(FilterKind::Channels);
        assert!(cfg.watched_snapshot_for(FilterKind::Channels).is_empty());
        assert_eq!(
            cfg.watched_snapshot_for(FilterKind::MessageChannels)
                .get(&1),
            Some(&vec![10])
        );
    }

    #[test]
    fn thread_members_update_respects_channels_filter() {
        let cfg = WsConfig::new();
        cfg.update_from_socket(&SocketConfig {
            event_config: Some(serde_json::json!({"channels": {"filtered_list": "closed"}})),
            ..Default::default()
        });
        cfg.set_watched_for(FilterKind::Channels, 1, vec![777]);

        assert!(matches!(
            cfg.fast_filter(&EventKey::parse("THREAD_MEMBERS_UPDATE")),
            FastFilter::NeedData
        ));
        let key = EventKey::parse("THREAD_MEMBERS_UPDATE");
        let watched = envelope(
            r#"{"t":"THREAD_MEMBERS_UPDATE","op":0,"d":{"guild_id":"1","id":"777","member_count":1}}"#,
        );
        let unwatched = envelope(
            r#"{"t":"THREAD_MEMBERS_UPDATE","op":0,"d":{"guild_id":"1","id":"999","member_count":1}}"#,
        );
        assert_eq!(cfg.should_broadcast(&key, &watched.1), Some(Priority::Low));
        assert_eq!(
            cfg.should_broadcast(&key, &unwatched.1),
            None,
            "THREAD_MEMBERS_UPDATE must be filtered like THREAD_UPDATE"
        );
    }

    #[test]
    fn to_socket_json_is_byte_stable() {
        // Keys alphabetical.
        let default_json = r#"{"event_config":{"channels":{"filtered_list":"open"},"guild_create":{"ready_creates":true},"messages":{"bot_messages":false,"filtered_list":"open"}},"events":[],"intents":0,"presence":null,"auto_resharding":false}"#;
        assert_eq!(WsConfig::default().to_socket_json(), default_json);

        let explicit = SocketConfig {
            events: Some(serde_json::json!(["MESSAGE_CREATE"])),
            ..Default::default()
        }
        .into_ws_config();
        assert_eq!(
            explicit.to_socket_json(),
            r#"{"event_config":{"channels":{"filtered_list":"open"},"guild_create":{"ready_creates":true},"messages":{"bot_messages":false,"filtered_list":"open"}},"events":["MESSAGE_CREATE"],"intents":0,"presence":null,"auto_resharding":false}"#
        );

        let nulls = SocketConfig {
            events: Some(Value::Null),
            presence: Some(Value::Null),
            ..Default::default()
        }
        .into_ws_config();
        assert_eq!(nulls.to_socket_json(), default_json);

        let nested = SocketConfig {
            events: Some(serde_json::json!(["MESSAGE_CREATE", "GUILD_CREATE"])),
            event_config: Some(serde_json::json!({
                "messages": {"bot_messages": "interactions", "filtered_list": "closed"},
                "channels": {"filtered_list": "closed"},
                "guild_create": {"ready_creates": false}
            })),
            intents: Some(513),
            presence: Some(Value::String(
                r#"{"activities":[],"afk":false,"since":null,"status":"dnd"}"#.to_string(),
            )),
            auto_resharding: None,
        }
        .into_ws_config();
        assert_eq!(
            nested.to_socket_json(),
            r#"{"event_config":{"channels":{"filtered_list":"closed"},"guild_create":{"ready_creates":false},"messages":{"bot_messages":"interactions","filtered_list":"closed"}},"events":["GUILD_CREATE","MESSAGE_CREATE"],"intents":513,"presence":"{\"activities\":[],\"afk\":false,\"since\":null,\"status\":\"dnd\"}","auto_resharding":false}"#
        );
    }

    #[test]
    fn reset_all_watched_clears_every_kind() {
        let cfg = WsConfig::new();
        cfg.set_watched_for(FilterKind::MessageChannels, 1, vec![10]);
        cfg.set_watched_for(FilterKind::Channels, 1, vec![20]);
        assert_eq!(
            cfg.watched_snapshot_for(FilterKind::MessageChannels)
                .get(&1),
            Some(&vec![10])
        );
        assert_eq!(
            cfg.watched_snapshot_for(FilterKind::Channels).get(&1),
            Some(&vec![20])
        );

        cfg.reset_all_watched(0);
        assert!(
            cfg.watched_snapshot_for(FilterKind::MessageChannels)
                .is_empty()
        );
        assert!(cfg.watched_snapshot_for(FilterKind::Channels).is_empty());
    }

    #[test]
    fn events_priority_order_object_form() {
        let cfg = WsConfig::new();
        cfg.update_from_socket(&SocketConfig {
            events: Some(serde_json::json!({
                "high": ["GUILD_CREATE"],
                "medium": ["MESSAGE_CREATE"],
                "low": ["GUILD_UPDATE", "GUILD_DELETE"]
            })),
            ..Default::default()
        });
        let gc = EventKey::parse("GUILD_CREATE");
        let mc = EventKey::parse("MESSAGE_CREATE");
        let gupd = EventKey::parse("GUILD_UPDATE");
        let other = EventKey::parse("TYPING_START");
        // subscribed + pinned
        assert!(!matches!(cfg.fast_filter(&gc), FastFilter::Drop));
        let g = cfg.event_filter();
        let filter = g.as_ref().map(|a| a.as_ref());
        assert_eq!(WsConfig::priority_for(&gc, filter), Priority::High);
        assert_eq!(WsConfig::priority_for(&mc, filter), Priority::Medium);
        assert_eq!(WsConfig::priority_for(&gupd, filter), Priority::Low);
        // unlisted excluded
        assert!(matches!(cfg.fast_filter(&other), FastFilter::Drop));
        // default: MESSAGE_CREATE medium, not-overridden unknown low
        assert_eq!(WsConfig::priority_for(&mc, None), Priority::Medium);
        assert_eq!(WsConfig::priority_for(&gupd, None), Priority::Low);
        // round-trip json object
        let json = cfg.to_socket_json();
        let v: Value = serde_json::from_str(&json).unwrap();
        assert!(
            v["events"].is_object(),
            "events emits priority object: {json}"
        );
        assert_eq!(v["events"]["high"][0], "GUILD_CREATE");
    }

    #[test]
    fn auto_resharding_applied_when_combined_with_intents_change() {
        let cfg = WsConfig::new();
        assert!(!cfg.auto_resharding());
        // SET_* path that also changes intents uses update_runtime_from_socket.
        cfg.update_runtime_from_socket(&SocketConfig {
            intents: Some(513),
            auto_resharding: Some(Value::Bool(true)),
            ..Default::default()
        });
        assert!(cfg.auto_resharding(), "auto_resharding must not be dropped");
        // `null` resets to false, omitted keeps.
        cfg.update_runtime_from_socket(&SocketConfig {
            auto_resharding: Some(Value::Null),
            ..Default::default()
        });
        assert!(!cfg.auto_resharding());
        cfg.update_runtime_from_socket(&SocketConfig::default());
        assert!(!cfg.auto_resharding());
    }

    #[test]
    fn intents_zero_is_valid_and_null_keeps() {
        let cfg = WsConfig::new();
        cfg.update_from_socket(&SocketConfig {
            intents: Some(513),
            ..Default::default()
        });
        assert_eq!(cfg.intents(), 513);
        // explicit 0 = no intents (e.g. interaction-only)
        cfg.update_from_socket(&SocketConfig {
            intents: Some(0),
            ..Default::default()
        });
        assert_eq!(cfg.intents(), 0);
        // null => None => keep (does NOT reset intents)
        cfg.update_from_socket(&SocketConfig {
            intents: Some(513),
            ..Default::default()
        });
        let null_intents: SocketConfig = serde_json::from_str(r#"{"intents":null}"#).unwrap();
        cfg.update_from_socket(&null_intents);
        assert_eq!(
            cfg.intents(),
            513,
            "intents:null keeps current, does not reset"
        );
    }
}
