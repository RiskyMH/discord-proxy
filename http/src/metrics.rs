//! Prometheus metrics, implemented with plain atomics — no external recorder.
//!
//! Hot path: resolve the normalised route through an FxHash map (one lookup),
//! then a relaxed atomic add on a counter indexed by a `#[repr(usize)]` enum.
//! Status codes stay as `u16` keys; reason phrases and `le` labels are built
//! only at scrape time. Zero metric runtime dependencies.
//!
//! Cardinality is bounded: method (6), route (Discord's finite route set),
//! status (only codes actually seen), and scope (4).

use dashmap::DashMap;
use rustc_hash::FxBuildHasher;
#[cfg(feature = "metrics")]
use std::fmt::Write as _;
use std::sync::atomic::{AtomicI64, AtomicU16, AtomicU64, Ordering};
use std::sync::{Arc, LazyLock};
use std::time::Duration;

pub type RouteLabel = Arc<str>;

pub(crate) fn empty_route() -> &'static RouteLabel {
    static EMPTY: LazyLock<RouteLabel> = LazyLock::new(|| Arc::from(""));
    &EMPTY
}

/// Prometheus labels for the six counter slots. Index 5 collects every
/// method we do not chart (405s), hence "OTHER".
const METHOD_NAMES: [&str; 6] = ["GET", "POST", "PUT", "PATCH", "DELETE", "OTHER"];
const METHOD_COUNT: usize = METHOD_NAMES.len();

/// Map an `http::Method` to a dense counter index: 0-4 for the methods we
/// chart, 5 for everything else. Methods have no numeric discriminant, so
/// matching is the way to get stable, compact counter slots.
fn method_index(method: &http::Method) -> usize {
    match *method {
        http::Method::GET => 0,
        http::Method::POST => 1,
        http::Method::PUT => 2,
        http::Method::PATCH => 3,
        http::Method::DELETE => 4,
        _ => 5,
    }
}

/// Rate-limit scope returned by `parse_rate_limit_response`. The same enum
/// drives the `is_global()` decision and the metric label — one source of
/// truth. `#[repr(usize)]` so it indexes counters directly.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(usize)]
pub enum Scope {
    Global,
    User,
    Shared,
    Unknown,
}

impl Scope {
    const ALL: [Self; 4] = [Self::Global, Self::User, Self::Shared, Self::Unknown];
    const COUNT: usize = Self::ALL.len();

    pub(crate) fn from_header(value: Option<&str>) -> Self {
        let Some(value) = value else {
            return Self::User; // Discord's documented default
        };
        let value = value.trim();
        if value.eq_ignore_ascii_case("global") {
            Self::Global
        } else if value.eq_ignore_ascii_case("shared") {
            Self::Shared
        } else if value.eq_ignore_ascii_case("user") {
            Self::User
        } else {
            Self::Unknown
        }
    }

    pub(crate) fn is_global(self) -> bool {
        self == Self::Global
    }

    #[cfg(feature = "metrics")]
    fn as_str(self) -> &'static str {
        match self {
            Self::Global => "global",
            Self::User => "user",
            Self::Shared => "shared",
            Self::Unknown => "unknown",
        }
    }
}

#[derive(Clone, Copy)]
#[repr(usize)]
enum LocalError {
    InvalidMethod,
    RatelimitRejected,
    UpstreamTransport,
}

impl LocalError {
    const ALL: [Self; 3] = [
        Self::InvalidMethod,
        Self::RatelimitRejected,
        Self::UpstreamTransport,
    ];
    const COUNT: usize = Self::ALL.len();

    fn from_str(s: &str) -> Option<Self> {
        match s {
            "invalid_method" => Some(Self::InvalidMethod),
            "ratelimit_rejected" => Some(Self::RatelimitRejected),
            "upstream_transport" => Some(Self::UpstreamTransport),
            _ => None,
        }
    }

    #[cfg(feature = "metrics")]
    fn as_str(self) -> &'static str {
        match self {
            Self::InvalidMethod => "invalid_method",
            Self::RatelimitRejected => "ratelimit_rejected",
            Self::UpstreamTransport => "upstream_transport",
        }
    }
}

/// Reason phrase, computed at render time only (never on the hot path).
#[cfg(feature = "metrics")]
fn canonical_reason(status: u16) -> &'static str {
    http::StatusCode::from_u16(status)
        .ok()
        .and_then(|s| s.canonical_reason())
        .unwrap_or("Unknown")
}

/// `(prometheus le label, upper bound in nanoseconds)`.
type Bounds = [(&'static str, u64); 15];
type RequestDurationBounds = [(&'static str, u64); 19];

const DURATION_BOUNDS: Bounds = [
    ("0.001", 1_000_000),
    ("0.0025", 2_500_000),
    ("0.005", 5_000_000),
    ("0.01", 10_000_000),
    ("0.05", 50_000_000),
    ("0.1", 100_000_000),
    ("0.25", 250_000_000),
    ("0.5", 500_000_000),
    ("1", 1_000_000_000),
    ("2.5", 2_500_000_000),
    ("5", 5_000_000_000),
    ("10", 10_000_000_000),
    ("30", 30_000_000_000),
    ("60", 60_000_000_000),
    ("+Inf", u64::MAX),
];

/// Requests can spend much longer in rate-limit queues than individual
/// upstream calls can take. Keep extra long-tail buckets local to this metric.
const REQUEST_DURATION_BOUNDS: RequestDurationBounds = [
    ("0.001", 1_000_000),
    ("0.0025", 2_500_000),
    ("0.005", 5_000_000),
    ("0.01", 10_000_000),
    ("0.05", 50_000_000),
    ("0.1", 100_000_000),
    ("0.25", 250_000_000),
    ("0.5", 500_000_000),
    ("1", 1_000_000_000),
    ("2.5", 2_500_000_000),
    ("5", 5_000_000_000),
    ("10", 10_000_000_000),
    ("30", 30_000_000_000),
    ("60", 60_000_000_000),
    ("120", 120_000_000_000),
    ("300", 300_000_000_000),
    ("600", 600_000_000_000),
    ("1200", 1_200_000_000_000),
    ("+Inf", u64::MAX),
];

const RATELIMIT_BOUNDS: [(&str, u64); 36] = [
    ("0", 0),
    ("0.0001", 100_000),
    ("0.0005", 500_000),
    ("0.001", 1_000_000),
    ("0.0025", 2_500_000),
    ("0.005", 5_000_000),
    ("0.01", 10_000_000),
    ("0.025", 25_000_000),
    ("0.05", 50_000_000),
    ("0.1", 100_000_000),
    ("0.25", 250_000_000),
    ("0.5", 500_000_000),
    ("1", 1_000_000_000),
    ("1.5", 1_500_000_000),
    ("2", 2_000_000_000),
    ("2.5", 2_500_000_000),
    ("3", 3_000_000_000),
    ("4", 4_000_000_000),
    ("5", 5_000_000_000),
    ("7.5", 7_500_000_000),
    ("10", 10_000_000_000),
    ("15", 15_000_000_000),
    ("30", 30_000_000_000),
    ("45", 45_000_000_000),
    ("60", 60_000_000_000),
    ("120", 120_000_000_000),
    ("180", 180_000_000_000),
    ("240", 240_000_000_000),
    ("300", 300_000_000_000),
    ("360", 360_000_000_000),
    ("420", 420_000_000_000),
    ("480", 480_000_000_000),
    ("540", 540_000_000_000),
    ("600", 600_000_000_000),
    ("1200", 1_200_000_000_000),
    ("+Inf", u64::MAX),
];

/// Integer-nanosecond histogram. Buckets store *per-bucket* counts, not
/// cumulative — one atomic increment per observation. The renderer computes
/// the cumulative sums Prometheus expects. The sum stays an integer and
/// becomes seconds only at render time.
struct Histogram<const N: usize> {
    buckets: [AtomicU64; N],
    sum_ns: AtomicU64,
    count: AtomicU64,
}

impl<const N: usize> Histogram<N> {
    fn new() -> Self {
        Self {
            buckets: std::array::from_fn(|_| AtomicU64::new(0)),
            sum_ns: AtomicU64::new(0),
            count: AtomicU64::new(0),
        }
    }

    fn record(&self, ns: u64, bounds: &[(&str, u64); N]) {
        self.sum_ns.fetch_add(ns, Ordering::Relaxed);
        // Binary search: first bucket whose upper bound >= ns. One atomic,
        // not one per bucket. `+Inf` is always the last bound, so this is
        // always in range.
        let idx = bounds.partition_point(|&(_, bound)| bound < ns);
        self.buckets[idx].fetch_add(1, Ordering::Relaxed);
        // Count last: scrapes read buckets before `_count`, so an observation
        // can never be missing from a bucket that was already visible in the
        // count. This keeps `+Inf` consistent with `_count` under a concurrent
        // scrape, without a lock or seqlock on the hot path.
        self.count.fetch_add(1, Ordering::Relaxed);
    }
}

/// Distinct status codes tracked per route. Discord emits 4xx/5xx codes
/// beyond the common set (413/415/422/503...); 64 slots cover real traffic
/// without a per-route map. Empty slots are skipped at render time.
const STATUS_SLOTS: usize = 64;

/// All counters for one normalised route.
#[repr(align(64))]
pub struct RouteCounters {
    #[allow(dead_code)]
    name: Arc<str>,
    incoming: [AtomicU64; METHOD_COUNT],
    /// Status codes seen on this route (0 = empty) and per-method counts.
    /// Fixed slots avoid a per-route DashMap (64 shards = ~10 KB each).
    statuses: [AtomicU16; STATUS_SLOTS],
    responses: [[AtomicU64; METHOD_COUNT]; STATUS_SLOTS],
    errors_429: [AtomicU64; METHOD_COUNT * Scope::COUNT],
    request_duration: [Histogram<19>; METHOD_COUNT],
    upstream_duration: [Histogram<15>; METHOD_COUNT],
}

impl RouteCounters {
    fn new(name: Arc<str>) -> Self {
        Self {
            name,
            incoming: std::array::from_fn(|_| AtomicU64::new(0)),
            statuses: std::array::from_fn(|_| AtomicU16::new(0)),
            responses: std::array::from_fn(|_| std::array::from_fn(|_| AtomicU64::new(0))),
            errors_429: std::array::from_fn(|_| AtomicU64::new(0)),
            request_duration: std::array::from_fn(|_| Histogram::new()),
            upstream_duration: std::array::from_fn(|_| Histogram::new()),
        }
    }
}

struct Registry {
    routes: DashMap<Arc<str>, Arc<RouteCounters>, FxBuildHasher>,
    local_errors: [AtomicU64; LocalError::COUNT],
    in_flight: AtomicI64,
    upstream_in_flight: AtomicI64,
    ratelimit_wait: [Histogram<36>; METHOD_COUNT],
    global_cooldown: Histogram<15>,
}

impl Registry {
    fn new() -> Self {
        Self {
            routes: DashMap::with_hasher(FxBuildHasher),
            local_errors: std::array::from_fn(|_| AtomicU64::new(0)),
            in_flight: AtomicI64::new(0),
            upstream_in_flight: AtomicI64::new(0),
            ratelimit_wait: std::array::from_fn(|_| Histogram::new()),
            global_cooldown: Histogram::new(),
        }
    }

    fn resolve(&self, route: &RouteLabel) -> Arc<RouteCounters> {
        if let Some(entry) = self.routes.get(route) {
            return Arc::clone(entry.value());
        }
        use dashmap::mapref::entry::Entry;
        match self.routes.entry(Arc::clone(route)) {
            Entry::Occupied(e) => Arc::clone(e.get()),
            Entry::Vacant(e) => {
                let counters = Arc::new(RouteCounters::new(Arc::clone(route)));
                e.insert(Arc::clone(&counters));
                counters
            }
        }
    }
}

static REGISTRY: LazyLock<Registry> = LazyLock::new(Registry::new);

/// Zero-sized marker for the scrape listener.
#[derive(Clone, Copy)]
pub struct MetricsHandle;

impl MetricsHandle {
    #[cfg(feature = "metrics")]
    pub fn render(&self) -> String {
        render()
    }
}

pub fn install() -> MetricsHandle {
    LazyLock::force(&REGISTRY);
    MetricsHandle
}

/// Cloneable, `Copy`, inert until `with_enabled(true)`.
#[derive(Clone, Copy, Default)]
pub struct Metrics {
    enabled: bool,
}

impl Metrics {
    pub fn new() -> Self {
        Self { enabled: false }
    }

    /// Resolve the route to its counter block once per request, so every
    /// metric call indexes directly without another hash lookup.
    pub fn resolve(&self, route: &RouteLabel) -> Option<Arc<RouteCounters>> {
        if !self.enabled {
            return None;
        }
        Some(REGISTRY.resolve(route))
    }

    /// Enables instrumentation. Only exists when the `metrics` feature is on,
    /// so calling it with the feature off is a compile error rather than a
    /// silent no-op.
    #[cfg(feature = "metrics")]
    pub fn with_enabled(mut self, enabled: bool) -> Self {
        self.enabled = enabled;
        self
    }

    pub fn enabled(&self) -> bool {
        // With the feature off this is a compile-time `false`, so LLVM folds
        // every `if !metrics.enabled()` gate to a constant and removes the
        // whole instrumentation chain — no cfg attributes at call sites.
        cfg!(feature = "metrics") && self.enabled
    }

    pub fn incoming_request(&self, method: &http::Method, route: &RouteCounters) {
        if !self.enabled {
            return;
        }
        route.incoming[method_index(method)].fetch_add(1, Ordering::Relaxed);
    }

    /// Status stays an integer; the reason phrase is computed at render time.
    pub fn upstream_response(&self, method: &http::Method, route: &RouteCounters, status: u16) {
        if !self.enabled {
            return;
        }
        let mi = method_index(method);
        let mut slot = None;
        for (i, status_slot) in route.statuses.iter().enumerate() {
            let current = status_slot.load(Ordering::Relaxed);
            if current == status {
                slot = Some(i);
                break;
            }
            if current == 0
                && status_slot
                    .compare_exchange(0, status, Ordering::Relaxed, Ordering::Relaxed)
                    .is_ok()
            {
                slot = Some(i);
                break;
            }
        }
        if let Some(i) = slot {
            route.responses[i][mi].fetch_add(1, Ordering::Relaxed);
        }
    }

    pub fn local_error(&self, reason: &str) {
        if !self.enabled {
            return;
        }
        if let Some(r) = LocalError::from_str(reason) {
            REGISTRY.local_errors[r as usize].fetch_add(1, Ordering::Relaxed);
        }
    }

    pub fn ratelimit_wait(&self, method: &http::Method, waited: Duration) {
        if !self.enabled {
            return;
        }
        REGISTRY.ratelimit_wait[method_index(method)]
            .record(waited.as_nanos() as u64, &RATELIMIT_BOUNDS);
    }

    pub fn response_429(&self, method: &http::Method, scope: Scope, route: &RouteCounters) {
        if !self.enabled {
            return;
        }
        route.errors_429[method_index(method) * Scope::COUNT + scope as usize]
            .fetch_add(1, Ordering::Relaxed);
    }

    pub fn global_cooldown(&self, duration: Duration) {
        if !self.enabled {
            return;
        }
        REGISTRY
            .global_cooldown
            .record(duration.as_nanos() as u64, &DURATION_BOUNDS);
    }

    pub fn in_flight_inc(&self) {
        if !self.enabled {
            return;
        }
        REGISTRY.in_flight.fetch_add(1, Ordering::Relaxed);
    }

    pub fn in_flight_dec(&self) {
        if !self.enabled {
            return;
        }
        REGISTRY.in_flight.fetch_sub(1, Ordering::Relaxed);
    }

    pub fn upstream_in_flight_inc(&self) {
        if !self.enabled {
            return;
        }
        REGISTRY.upstream_in_flight.fetch_add(1, Ordering::Relaxed);
    }

    pub fn upstream_in_flight_dec(&self) {
        if !self.enabled {
            return;
        }
        REGISTRY.upstream_in_flight.fetch_sub(1, Ordering::Relaxed);
    }

    pub fn request_duration(
        &self,
        method: &http::Method,
        route: &RouteCounters,
        duration: Duration,
    ) {
        if !self.enabled {
            return;
        }
        route.request_duration[method_index(method)]
            .record(duration.as_nanos() as u64, &REQUEST_DURATION_BOUNDS);
    }

    pub fn upstream_duration(
        &self,
        method: &http::Method,
        route: &RouteCounters,
        duration: Duration,
    ) {
        if !self.enabled {
            return;
        }
        route.upstream_duration[method_index(method)]
            .record(duration.as_nanos() as u64, &DURATION_BOUNDS);
    }
}

// ---- Render (cold path) ----------------------------------------------------

#[cfg(feature = "metrics")]
fn emit_histogram<const N: usize>(
    out: &mut String,
    name: &str,
    inner: &str,
    h: &Histogram<N>,
    bounds: &[(&'static str, u64); N],
) {
    let mut cumulative = 0u64;
    for (i, (le, _)) in bounds.iter().enumerate() {
        cumulative += h.buckets[i].load(Ordering::Relaxed);
        let _ = writeln!(out, "{name}_bucket{{{inner}le=\"{le}\"}} {cumulative}");
    }
    let sum = h.sum_ns.load(Ordering::Relaxed) as f64 / 1e9;
    let count = h.count.load(Ordering::Relaxed);
    if inner.is_empty() {
        let _ = writeln!(out, "{name}_sum {sum}");
        let _ = writeln!(out, "{name}_count {count}");
    } else {
        let labels = &inner[..inner.len() - 1];
        let _ = writeln!(out, "{name}_sum{{{labels}}} {sum}");
        let _ = writeln!(out, "{name}_count{{{labels}}} {count}");
    }
}

#[cfg(feature = "metrics")]
fn emit_ratelimit_histogram(
    out: &mut String,
    prefix: &mut String,
    method: &str,
    h: &Histogram<36>,
) {
    // Reuse the renderer's scratch instead of reformatting the same method
    // label into every bucket line.
    prefix.clear();
    let _ = write!(prefix, "method=\"{method}\",");
    const NAME: &str = "discord_proxy_ratelimit_wait_seconds";
    let labels = &prefix[..prefix.len() - 1]; // sum/count have no trailing comma

    let mut cumulative = 0u64;
    for (i, (le, _)) in RATELIMIT_BOUNDS.iter().enumerate() {
        cumulative += h.buckets[i].load(Ordering::Relaxed);
        out.push_str(NAME);
        out.push_str("_bucket{");
        out.push_str(prefix);
        out.push_str("le=\"");
        out.push_str(le);
        out.push_str("\"} ");
        let _ = write!(out, "{cumulative}");
        out.push('\n');
    }
    out.push_str(NAME);
    out.push_str("_sum{");
    out.push_str(labels);
    out.push_str("} ");
    let _ = write!(out, "{}", h.sum_ns.load(Ordering::Relaxed) as f64 / 1e9);
    out.push('\n');
    out.push_str(NAME);
    out.push_str("_count{");
    out.push_str(labels);
    out.push_str("} ");
    let _ = write!(out, "{}", h.count.load(Ordering::Relaxed));
    out.push('\n');
}

#[cfg(feature = "metrics")]
fn render() -> String {
    // Single walk over the route shards; all five per-route families below
    // reuse this snapshot instead of re-walking the map each time.
    let routes: Vec<Arc<RouteCounters>> = REGISTRY
        .routes
        .iter()
        .map(|e| Arc::clone(e.value()))
        .collect();
    let mut out = String::with_capacity(16 * 1024 + routes.len() * 9_000);
    // Scratch label prefix reused across both duration families and every
    // method/route iteration to avoid a fresh allocation per histogram.
    let mut prefix = String::with_capacity(64);

    out.push_str("# HELP discord_proxy_incoming_requests_total Total incoming requests by method and route.\n");
    out.push_str("# TYPE discord_proxy_incoming_requests_total counter\n");
    for c in &routes {
        for (i, method) in METHOD_NAMES.iter().enumerate() {
            let count = c.incoming[i].load(Ordering::Relaxed);
            if count != 0 {
                let _ = writeln!(
                    out,
                    "discord_proxy_incoming_requests_total{{method=\"{}\",route=\"{}\"}} {count}",
                    method, c.name
                );
            }
        }
    }

    out.push_str("\n# HELP discord_proxy_upstream_responses_total Total upstream responses by method, route, status and canonical reason.\n");
    out.push_str("# TYPE discord_proxy_upstream_responses_total counter\n");
    for c in &routes {
        for i in 0..c.statuses.len() {
            let status = c.statuses[i].load(Ordering::Relaxed);
            if status == 0 {
                continue;
            }
            for (m, method) in METHOD_NAMES.iter().enumerate() {
                let count = c.responses[i][m].load(Ordering::Relaxed);
                if count != 0 {
                    let _ = writeln!(
                        out,
                        "discord_proxy_upstream_responses_total{{method=\"{}\",route=\"{}\",status=\"{}\",canonical_reason=\"{}\"}} {count}",
                        method,
                        c.name,
                        status,
                        canonical_reason(status),
                    );
                }
            }
        }
    }

    out.push_str(
        "\n# HELP discord_proxy_429_total Upstream 429 responses by method, scope and route.\n",
    );
    out.push_str("# TYPE discord_proxy_429_total counter\n");
    for c in &routes {
        for (m, method) in METHOD_NAMES.iter().enumerate() {
            for scope in Scope::ALL {
                let count = c.errors_429[m * Scope::COUNT + scope as usize].load(Ordering::Relaxed);
                if count != 0 {
                    let _ = writeln!(
                        out,
                        "discord_proxy_429_total{{method=\"{}\",scope=\"{}\",route=\"{}\"}} {count}",
                        method,
                        scope.as_str(),
                        c.name
                    );
                }
            }
        }
    }

    out.push_str(
        "\n# HELP discord_proxy_local_errors_total Errors generated locally by the proxy.\n",
    );
    out.push_str("# TYPE discord_proxy_local_errors_total counter\n");
    for reason in LocalError::ALL {
        let _ = writeln!(
            out,
            "discord_proxy_local_errors_total{{reason=\"{}\"}} {}",
            reason.as_str(),
            REGISTRY.local_errors[reason as usize].load(Ordering::Relaxed)
        );
    }

    out.push_str("\n# HELP discord_proxy_in_flight Current inbound requests being handled.\n");
    out.push_str("# TYPE discord_proxy_in_flight gauge\n");
    let _ = writeln!(
        out,
        "discord_proxy_in_flight {}",
        REGISTRY.in_flight.load(Ordering::Relaxed)
    );
    out.push_str(
        "\n# HELP discord_proxy_upstream_in_flight Current requests dispatched to Discord.\n",
    );
    out.push_str("# TYPE discord_proxy_upstream_in_flight gauge\n");
    let _ = writeln!(
        out,
        "discord_proxy_upstream_in_flight {}",
        REGISTRY.upstream_in_flight.load(Ordering::Relaxed)
    );

    out.push_str("\n# HELP discord_proxy_request_duration_seconds Total request duration including rate-limit waiting.\n");
    out.push_str("# TYPE discord_proxy_request_duration_seconds histogram\n");
    for c in &routes {
        for (i, method) in METHOD_NAMES.iter().enumerate() {
            if c.request_duration[i].count.load(Ordering::Relaxed) != 0 {
                prefix.clear();
                let _ = write!(prefix, "method=\"{}\",route=\"{}\",", method, c.name);
                emit_histogram(
                    &mut out,
                    "discord_proxy_request_duration_seconds",
                    &prefix,
                    &c.request_duration[i],
                    &REQUEST_DURATION_BOUNDS,
                );
            }
        }
    }

    out.push_str("\n# HELP discord_proxy_upstream_duration_seconds Upstream duration from send to response headers.\n");
    out.push_str("# TYPE discord_proxy_upstream_duration_seconds histogram\n");
    for c in &routes {
        for (i, method) in METHOD_NAMES.iter().enumerate() {
            if c.upstream_duration[i].count.load(Ordering::Relaxed) != 0 {
                prefix.clear();
                let _ = write!(prefix, "method=\"{}\",route=\"{}\",", method, c.name);
                emit_histogram(
                    &mut out,
                    "discord_proxy_upstream_duration_seconds",
                    &prefix,
                    &c.upstream_duration[i],
                    &DURATION_BOUNDS,
                );
            }
        }
    }

    out.push_str("\n# HELP discord_proxy_ratelimit_wait_seconds Time spent waiting for a rate-limit permit.\n");
    out.push_str("# TYPE discord_proxy_ratelimit_wait_seconds histogram\n");
    for (i, method) in METHOD_NAMES.iter().enumerate() {
        if REGISTRY.ratelimit_wait[i].count.load(Ordering::Relaxed) != 0 {
            emit_ratelimit_histogram(&mut out, &mut prefix, method, &REGISTRY.ratelimit_wait[i]);
        }
    }

    out.push_str("\n# HELP discord_proxy_global_cooldown_duration_seconds Observed global 429 cooldown durations.\n");
    out.push_str("# TYPE discord_proxy_global_cooldown_duration_seconds histogram\n");
    if REGISTRY.global_cooldown.count.load(Ordering::Relaxed) != 0 {
        emit_histogram(
            &mut out,
            "discord_proxy_global_cooldown_duration_seconds",
            "",
            &REGISTRY.global_cooldown,
            &DURATION_BOUNDS,
        );
    }

    out
}

#[cfg(all(test, feature = "metrics"))]
mod tests {
    use super::{Metrics, RouteLabel, Scope};
    use http::Method as HttpMethod;
    use std::time::Duration;

    fn label(s: &str) -> RouteLabel {
        std::sync::Arc::from(s)
    }

    fn counters(route: &RouteLabel) -> std::sync::Arc<super::RouteCounters> {
        Metrics::new().with_enabled(true).resolve(route).unwrap()
    }

    #[test]
    fn ratelimit_wait_has_zero_and_submillisecond_buckets() {
        let handle = super::install();
        Metrics::new()
            .with_enabled(true)
            .ratelimit_wait(&HttpMethod::GET, Duration::ZERO);
        let body = handle.render();
        assert!(body.contains(r#",le="0"} 1"#), "missing le=0: {body}");
        assert!(
            body.contains(r#",le="0.0001"} 1"#),
            "missing le=0.0001: {body}"
        );
    }

    #[test]
    fn histograms_emit_inf_bucket_for_histogram_quantile() {
        let handle = super::install();
        let route = label("inf-bucket-probe");
        let m = Metrics::new().with_enabled(true);
        m.request_duration(
            &HttpMethod::GET,
            &counters(&route),
            Duration::from_millis(5),
        );
        m.upstream_duration(
            &HttpMethod::GET,
            &counters(&route),
            Duration::from_millis(3),
        );
        m.ratelimit_wait(&HttpMethod::GET, Duration::from_millis(2));
        let body = handle.render();
        for family in [
            "discord_proxy_request_duration_seconds_bucket",
            "discord_proxy_upstream_duration_seconds_bucket",
            "discord_proxy_ratelimit_wait_seconds_bucket",
        ] {
            assert!(
                body.lines()
                    .any(|l| l.starts_with(family) && l.contains(r#"le="+Inf""#)),
                "{family} missing +Inf bucket (histogram_quantile will return NaN): {body}"
            );
        }
    }

    #[test]
    fn disabled_facade_emits_nothing() {
        let m = Metrics::new();
        assert!(!m.enabled());
        let r = label("no-recorder-probe-route");
        m.incoming_request(&HttpMethod::GET, &counters(&r));
        m.upstream_response(&HttpMethod::GET, &counters(&r), 200);
        m.local_error("upstream_transport");
        m.response_429(&HttpMethod::GET, Scope::User, &counters(&r));
        m.global_cooldown(Duration::from_secs(1));
        m.request_duration(&HttpMethod::GET, &counters(&r), Duration::from_millis(5));
        let rendered = super::render();
        assert!(
            !rendered.contains("no-recorder-probe-route"),
            "disabled facade emitted: {rendered}"
        );
    }

    #[test]
    fn upstream_response_renders_status_and_canonical_reason() {
        let handle = super::install();
        let route = label("status-render-probe");
        Metrics::new().with_enabled(true).upstream_response(
            &HttpMethod::GET,
            &counters(&route),
            401,
        );
        let rendered = handle.render();
        assert!(
            rendered.contains(r#"discord_proxy_upstream_responses_total{method="GET",route="status-render-probe",status="401",canonical_reason="Unauthorized"} 1"#),
            "missing 401 line: {rendered}"
        );
    }
}
