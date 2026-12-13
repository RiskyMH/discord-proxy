//! Per-token rate-limit state and its cache.
//!
//! Every request carrying the same `Authorization` token shares one
//! [`TokenState`], which combines:
//!
//! * a Twilight [`RateLimiter`] for per-endpoint bucket scheduling, and
//! * a proxy-owned global 429 cooldown shared by all routes of the token.
//!
//! Requests without an `Authorization` header share one state keyed by the
//! [`NO_TOKEN_KEY`] sentinel (`b"\0<none>"`), which no valid header value can
//! contain. Keys are raw header bytes so non-UTF-8 credentials keep their own
//! state instead of folding into the anonymous bucket.
//!
//! # Cache correctness
//!
//! Entries are only evicted or expired when no request holds a reference to
//! them ([`Arc::strong_count`] == 1, i.e. only the map itself). Creation of a
//! missing entry is serialised by [`RatelimiterMap::create_lock`], so
//! concurrent requests for the same token can never end up with two
//! independent rate-limit states. Capacity is therefore a *soft* limit: if
//! every entry is in use, the map grows beyond the configured capacity
//! rather than splitting a token's state.

use parking_lot::Mutex;
use rustc_hash::FxHashMap;
use std::{
    num::NonZero,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::{Duration, Instant},
};
use tokio_util::sync::CancellationToken;
use twilight_http_ratelimiting::RateLimiter;

use crate::metrics::Metrics;

/// Cache key used for requests without an `Authorization` header.
///
/// NUL cannot appear in an HTTP field value, so this is structurally distinct
/// from every real credential (including an empty `Authorization` header).
const NO_TOKEN_KEY: &[u8] = b"\0<none>";

/// Per-token rate-limit state shared by all in-flight requests of that token.
pub struct TokenState {
    /// Twilight rate limiter owning per-endpoint bucket scheduling, bucket
    /// discovery, and the proactive global budget.
    pub limiter: RateLimiter,

    /// Monotonic origin for offsets, so `fetch_max` keeps the longest deadline.
    cooldown_base: tokio::time::Instant,

    /// Deadline offset in nanoseconds; `0` means no cooldown (`+1` keeps a
    /// zero offset distinct from the sentinel).
    cooldown_until: AtomicU64,

    metrics: Metrics,
}

impl TokenState {
    fn new(limiter: RateLimiter, metrics: Metrics) -> Self {
        Self {
            limiter,
            cooldown_base: tokio::time::Instant::now(),
            cooldown_until: AtomicU64::new(0),
            metrics,
        }
    }

    /// Decode a stored offset back into a deadline.
    fn deadline_from_offset(&self, offset: u64) -> tokio::time::Instant {
        self.cooldown_base + Duration::from_nanos(offset - 1)
    }

    /// Waits out the global cooldown, re-checking extensions before dispatch.
    pub async fn wait_for_cooldown(&self) {
        loop {
            let offset = self.cooldown_until.load(Ordering::Acquire);
            if offset == 0 {
                return;
            }
            let until = self.deadline_from_offset(offset);
            let now = tokio::time::Instant::now();
            if until <= now {
                // A failed exchange means the deadline was extended; loop.
                if self
                    .cooldown_until
                    .compare_exchange(offset, 0, Ordering::AcqRel, Ordering::Acquire)
                    .is_ok()
                {
                    return;
                }
                continue;
            }
            tokio::time::sleep(until - now).await;
        }
    }

    /// True while a global-429 cooldown is still active. Cache eviction must
    /// not drop such states — that would discard the cooldown entirely and let
    /// the next request dispatch immediately.
    fn has_active_cooldown(&self) -> bool {
        let offset = self.cooldown_until.load(Ordering::Acquire);
        offset != 0 && self.deadline_from_offset(offset) > tokio::time::Instant::now()
    }

    /// Non-blocking check for the `x-reject-on-ratelimit` fast path. Returns
    /// the remaining cooldown so the caller can put it in `retry-after`.
    pub fn cooldown_remaining(&self) -> Option<Duration> {
        let offset = self.cooldown_until.load(Ordering::Acquire);
        if offset == 0 {
            return None;
        }
        self.deadline_from_offset(offset)
            .checked_duration_since(tokio::time::Instant::now())
    }

    /// Records a global 429 cooldown; `fetch_max` only ever extends it.
    pub fn record_global_cooldown(&self, retry_after: Duration) {
        let until = tokio::time::Instant::now() + retry_after;
        let offset = until
            .saturating_duration_since(self.cooldown_base)
            .as_nanos() as u64
            + 1;
        self.cooldown_until.fetch_max(offset, Ordering::AcqRel);
        // The histogram's `_count` doubles as the activation count.
        self.metrics.global_cooldown(retry_after);
    }
}

struct CacheEntry {
    state: Arc<TokenState>,
    last_used: Instant,
}

impl CacheEntry {
    /// Evicting a referenced or cooling entry splits one token's state.
    fn referenced_or_cooling(&self) -> bool {
        Arc::strong_count(&self.state) > 1 || self.state.has_active_cooldown()
    }

    /// Live within the TTL, while referenced, or while cooling.
    fn live(&self, now: Instant, ttl: Duration) -> bool {
        self.last_used
            .checked_add(ttl)
            .is_none_or(|deadline| deadline > now)
            || self.referenced_or_cooling()
    }

    fn evictable(&self) -> bool {
        !self.referenced_or_cooling()
    }
}

/// Cache of per-token rate-limit states with idle TTL and a soft capacity.
pub struct RatelimiterMap {
    inner: Arc<Mutex<FxHashMap<Vec<u8>, CacheEntry>>>,
    ttl: Duration,
    cap: Option<usize>,
    /// Serialises creation so a token never gets two independent states.
    create_lock: Mutex<()>,
    metrics: Metrics,
    /// Without cancellation the sweeper's `Arc` keeps the cache alive after drop.
    cancel: CancellationToken,
}

impl RatelimiterMap {
    pub fn new(ttl: Duration, cap: Option<NonZero<usize>>, metrics: Metrics) -> Self {
        let this = Self {
            inner: Arc::new(Mutex::new(FxHashMap::default())),
            ttl,
            cap: cap.map(NonZero::get),
            create_lock: Mutex::new(()),
            metrics,
            cancel: CancellationToken::new(),
        };
        this.spawn_sweeper();
        this
    }

    /// Expired-but-referenced or cooling entries stay live to avoid splitting state.
    fn find_live(&self, key: &[u8]) -> Option<Arc<TokenState>> {
        let mut guard = self.inner.lock();
        let now = Instant::now();
        guard.get_mut(key).and_then(|entry| {
            if entry.live(now, self.ttl) {
                entry.last_used = now;
                Some(Arc::clone(&entry.state))
            } else {
                None
            }
        })
    }

    /// Returns the shared state for `token`, creating it on first use.
    pub async fn get_or_insert(
        &self,
        token: Option<&[u8]>,
        global_rate_limit: Option<u16>,
    ) -> Arc<TokenState> {
        let key = token.unwrap_or(NO_TOKEN_KEY);

        // Fast path: a live entry exists.
        if let Some(state) = self.find_live(key) {
            return state;
        }

        let _create = self.create_lock.lock();
        // Another creator may have inserted while we waited for the lock.
        if let Some(state) = self.find_live(key) {
            return state;
        }

        let limiter = match global_rate_limit {
            Some(limit) => RateLimiter::new(limit),
            None => RateLimiter::default(),
        };
        let state = Arc::new(TokenState::new(limiter, self.metrics));

        let mut guard = self.inner.lock();
        guard.insert(
            key.to_vec(),
            CacheEntry {
                state: Arc::clone(&state),
                last_used: Instant::now(),
            },
        );
        self.enforce_capacity(&mut guard);
        state
    }

    /// Returns the current entry for `key` without touching it.
    #[cfg(test)]
    fn get(&self, key: &[u8]) -> Option<Arc<TokenState>> {
        self.inner.lock().get(key).map(|e| Arc::clone(&e.state))
    }

    fn enforce_capacity(
        &self,
        guard: &mut parking_lot::MutexGuard<FxHashMap<Vec<u8>, CacheEntry>>,
    ) {
        let Some(cap) = self.cap else {
            return;
        };
        // Under capacity there is nothing to evict, so skip the scan.
        // Expired entries are ignored by `find_live` and removed by the
        // sweeper.
        if guard.len() <= cap {
            return;
        }

        // One clock read for every expiry check in this pass.
        let now = Instant::now();

        let mut expired = 0;
        guard.retain(|_, entry| {
            if entry.live(now, self.ttl) {
                true
            } else {
                expired += 1;
                false
            }
        });

        // Evict down to capacity, choosing the oldest evictable victims.
        let excess = guard.len().saturating_sub(cap);
        if excess == 0 {
            return;
        }

        // Borrow the keys for ranking; clone only the victims.
        let mut candidates: Vec<(Instant, &Vec<u8>)> = guard
            .iter()
            .filter(|(_, e)| e.evictable())
            .map(|(k, e)| (e.last_used, k))
            .collect();
        let to_evict = excess.min(candidates.len());
        if to_evict > 0 {
            // The pivot yields the oldest entries; ties are arbitrary.
            candidates.select_nth_unstable_by_key(to_evict - 1, |(used, _)| *used);
            let victims: Vec<Vec<u8>> = candidates[..to_evict]
                .iter()
                .map(|(_, key)| (*key).clone())
                .collect();
            drop(candidates);
            for key in victims {
                guard.remove(&key);
            }
        }
    }

    fn spawn_sweeper(&self) {
        // Without a Tokio runtime, expiry stays lazy.
        let Ok(handle) = tokio::runtime::Handle::try_current() else {
            return;
        };
        let inner = Arc::clone(&self.inner);
        let ttl = self.ttl;
        let cancel = self.cancel.clone();
        handle.spawn(async move {
            // Sweep often enough to keep expiry close to the TTL.
            let sweep_period = (ttl / 2)
                .min(Duration::from_secs(60))
                .max(Duration::from_secs(1));
            let mut interval = tokio::time::interval(sweep_period);
            loop {
                tokio::select! {
                    // Cancellation is non-blocking, so Drop never awaits.
                    _ = cancel.cancelled() => break,
                    _ = interval.tick() => sweep(&inner, ttl),
                }
            }
        });
    }
}

impl Drop for RatelimiterMap {
    fn drop(&mut self) {
        // Signal without waiting; the sweeper releases the cache at the next select.
        self.cancel.cancel();
    }
}

fn sweep(inner: &Mutex<FxHashMap<Vec<u8>, CacheEntry>>, ttl: Duration) {
    let mut guard = inner.lock();
    // One clock read for the whole pass; referenced or cooling entries stay.
    let now = Instant::now();
    guard.retain(|_, entry| entry.live(now, ttl));
}

#[cfg(test)]
mod tests {
    use super::{CacheEntry, RatelimiterMap, TokenState};
    use crate::metrics::Metrics;
    use std::num::NonZero;
    use std::sync::Arc;
    use std::time::{Duration, Instant};
    use twilight_http_ratelimiting::RateLimiter;

    fn test_state() -> Arc<TokenState> {
        Arc::new(TokenState::new(RateLimiter::default(), Metrics::new()))
    }

    fn cache_entry(last_used: Instant) -> CacheEntry {
        CacheEntry {
            state: test_state(),
            last_used,
        }
    }

    // ---- Liveness / evictability predicates ----
    #[tokio::test]
    async fn cache_entry_predicates_preserve_short_circuit() {
        let now = Instant::now();
        let live_ttl = Duration::from_secs(60);
        // `last_used == now`, so a zero TTL makes the entry exactly stale
        // without relying on clock arithmetic that could underflow.
        let no_ttl = Duration::ZERO;

        // Fresh: live via the TTL clause alone, even with a cooldown — the
        // cooldown mutex must not be needed on the fresh path.
        let fresh = cache_entry(now);
        fresh.state.record_global_cooldown(Duration::from_secs(30));
        assert!(fresh.live(now, live_ttl), "fresh entry must be live");

        // Stale but still referenced: live, never evictable.
        let referenced = cache_entry(now);
        let _holder = Arc::clone(&referenced.state); // strong_count == 2
        assert!(referenced.live(now, no_ttl));
        assert!(!referenced.evictable());

        // Stale, unreferenced, cooling: live, never evictable.
        let cooling = cache_entry(now);
        cooling
            .state
            .record_global_cooldown(Duration::from_secs(30));
        assert!(cooling.live(now, no_ttl));
        assert!(!cooling.evictable());

        // Stale, unreferenced, no cooldown: expired (not live) and evictable.
        let dead = cache_entry(now);
        assert!(!dead.live(now, no_ttl));
        assert!(dead.evictable());

        // Evictability ignores age: a fresh, idle entry is evictable too.
        let idle = cache_entry(now);
        assert!(idle.live(now, live_ttl));
        assert!(idle.evictable());
    }

    // ---- Cache identity ----
    #[tokio::test]
    async fn token_state_cache_identity() {
        let map = RatelimiterMap::new(Duration::from_secs(60), None, Metrics::new());

        // Different tokens never share state.
        let a = map.get_or_insert(Some(b"token-a"), None).await;
        let b = map.get_or_insert(Some(b"token-b"), None).await;
        assert!(!Arc::ptr_eq(&a, &b));

        // Unauthenticated requests share their own state, but never an
        // authenticated token's state.
        let anon = map.get_or_insert(None, None).await;
        let authed = map.get_or_insert(Some(b"token"), None).await;
        assert!(!Arc::ptr_eq(&anon, &authed));
        let anon2 = map.get_or_insert(None, None).await;
        assert!(Arc::ptr_eq(&anon, &anon2));

        // Raw bytes keep non-UTF-8 credentials distinct from anonymous state:
        // such a credential has no valid string form and must not collapse
        // into the sentinel bucket.
        let raw = http::HeaderValue::from_bytes(b"\xff").unwrap();
        let opaque = map.get_or_insert(Some(raw.as_bytes()), None).await;
        assert!(!Arc::ptr_eq(&anon, &opaque));
        assert!(Arc::ptr_eq(
            &opaque,
            &map.get_or_insert(Some(raw.as_bytes()), None).await
        ));
    }

    #[tokio::test]
    async fn concurrent_creation_yields_single_state() {
        let map = Arc::new(RatelimiterMap::new(
            Duration::from_secs(60),
            None,
            Metrics::new(),
        ));
        let mut handles = Vec::new();
        for _ in 0..64 {
            let map = Arc::clone(&map);
            handles.push(tokio::spawn(async move {
                map.get_or_insert(Some(b"token"), None).await
            }));
        }
        let mut states = Vec::new();
        for h in handles {
            states.push(h.await.unwrap());
        }
        for s in &states[1..] {
            assert!(Arc::ptr_eq(&states[0], s));
        }
    }

    // ---- TTL and capacity ----
    #[tokio::test]
    async fn entry_expires_after_ttl() {
        let map = RatelimiterMap::new(Duration::from_millis(50), None, Metrics::new());
        let a = map.get_or_insert(Some(b"token"), None).await;
        let b = map.get_or_insert(Some(b"token"), None).await;
        assert!(Arc::ptr_eq(&a, &b));
        let old = Arc::as_ptr(&a);
        drop(a);
        drop(b); // no in-flight requests — expiry may replace the entry
        tokio::time::sleep(Duration::from_millis(120)).await;
        let c = map.get_or_insert(Some(b"token"), None).await;
        assert_ne!(Arc::as_ptr(&c), old);
    }

    #[tokio::test]
    async fn cache_eviction_only_touches_unreferenced_entries() {
        // An in-use entry is never chosen as the eviction victim.
        {
            let map =
                RatelimiterMap::new(Duration::from_secs(3600), NonZero::new(2), Metrics::new());
            let a = map.get_or_insert(Some(b"a"), None).await;
            // Touch "b" but drop the reference immediately so it can be evicted.
            // (A named binding like `_b` would keep it alive until end of scope.)
            drop(map.get_or_insert(Some(b"b"), None).await);
            let _c = map.get_or_insert(Some(b"c"), None).await;

            let a2 = map.get(b"a").expect("referenced entry must not be evicted");
            assert!(Arc::ptr_eq(&a, &a2));
            assert!(
                map.get(b"b").is_none(),
                "unreferenced LRU entry should have been evicted"
            );
        }

        // Capacity is a soft limit when all entries are still referenced.
        {
            let map =
                RatelimiterMap::new(Duration::from_secs(3600), NonZero::new(1), Metrics::new());
            let _a = map.get_or_insert(Some(b"a"), None).await;
            let _b = map.get_or_insert(Some(b"b"), None).await;
            assert_eq!(map.inner.lock().len(), 2);
        }
    }

    #[tokio::test]
    async fn entry_with_active_cooldown_survives_ttl_and_capacity() {
        let map = RatelimiterMap::new(Duration::from_millis(50), NonZero::new(1), Metrics::new());
        let a = map.get_or_insert(Some(b"a"), None).await;
        let a_ptr = Arc::as_ptr(&a);
        a.record_global_cooldown(Duration::from_secs(30));
        drop(a);

        // Outlive the idle TTL with no caller holding the state: its active
        // cooldown must keep it cached rather than expiring.
        tokio::time::sleep(Duration::from_millis(120)).await;
        // Inserting another token hits capacity (1) but must not evict "a".
        let _b = map.get_or_insert(Some(b"b"), None).await;
        let still_a = map
            .get(b"a")
            .expect("active cooldown must survive eviction");
        assert_eq!(Arc::as_ptr(&still_a), a_ptr);
    }

    // ---- Sweeper lifecycle ----
    #[tokio::test]
    async fn dropping_map_stops_sweeper_and_releases_cache() {
        let map = RatelimiterMap::new(Duration::from_secs(60), None, Metrics::new());
        drop(map.get_or_insert(Some(b"token"), None).await);

        // The map, its sweeper, and our local clone all hold the inner cache.
        let inner = Arc::clone(&map.inner);
        assert_eq!(Arc::strong_count(&inner), 3);

        drop(map);

        // Cancellation is synchronous; the sweeper must observe it and drop
        // its Arc promptly instead of keeping the cache alive forever.
        let deadline = Instant::now() + Duration::from_secs(2);
        while Arc::strong_count(&inner) > 1 && Instant::now() < deadline {
            tokio::task::yield_now().await;
        }
        assert_eq!(
            Arc::strong_count(&inner),
            1,
            "orphaned sweeper kept the cache alive after drop"
        );
    }

    // ---- Global cooldown ----
    #[tokio::test(start_paused = true)]
    async fn cooldown_deadline_only_extends() {
        // A shorter retry-after must not shorten the existing deadline.
        {
            let state = test_state();
            state.record_global_cooldown(Duration::from_secs(2));
            state.record_global_cooldown(Duration::from_secs(1));
            let t = tokio::time::Instant::now();
            state.wait_for_cooldown().await;
            let elapsed = t.elapsed();
            assert!(elapsed >= Duration::from_secs(2), "took {elapsed:?}");
            assert!(elapsed < Duration::from_secs(3), "took {elapsed:?}");
        }

        // A longer retry-after extends it.
        {
            let state = test_state();
            state.record_global_cooldown(Duration::from_secs(2));
            state.record_global_cooldown(Duration::from_secs(10));
            let t = tokio::time::Instant::now();
            state.wait_for_cooldown().await;
            let elapsed = t.elapsed();
            assert!(elapsed >= Duration::from_secs(10), "took {elapsed:?}");
        }
    }

    #[tokio::test(start_paused = true)]
    async fn cooldown_expires_and_clears() {
        let state = test_state();
        state.record_global_cooldown(Duration::from_millis(100));
        state.wait_for_cooldown().await;
        // Never dispatch into an active cooldown: after the wait, none remains.
        assert!(state.cooldown_remaining().is_none());
        // A second wait returns immediately once the deadline has cleared.
        let t = tokio::time::Instant::now();
        state.wait_for_cooldown().await;
        assert!(t.elapsed() < Duration::from_millis(50));
    }

    #[tokio::test(start_paused = true)]
    async fn cooldown_only_extends_under_concurrency() {
        let state = test_state();
        // Racing records with shorter retries must never shorten the longest
        // deadline. Paused time keeps every computed deadline deterministic.
        std::thread::scope(|scope| {
            for retry in [10u64, 90, 30, 80, 20, 100] {
                let state = &state;
                scope.spawn(move || {
                    state.record_global_cooldown(Duration::from_millis(retry));
                });
            }
        });
        let remaining = state.cooldown_remaining().expect("cooldown must be active");
        // The paused clock may auto-advance slightly while threads run; what
        // matters is that the longest deadline was never shortened.
        assert!(remaining >= Duration::from_millis(100), "{remaining:?}");
        assert!(remaining < Duration::from_millis(500), "{remaining:?}");
    }

    #[tokio::test(start_paused = true)]
    async fn waiter_observes_extension_while_sleeping() {
        let state = test_state();
        let start = tokio::time::Instant::now();
        state.record_global_cooldown(Duration::from_millis(50));
        let waiter_state = Arc::clone(&state);
        let waiter = tokio::spawn(async move {
            waiter_state.wait_for_cooldown().await;
            tokio::time::Instant::now()
        });
        tokio::task::yield_now().await;

        // Extend while the waiter is parked on the original deadline.
        tokio::time::advance(Duration::from_millis(10)).await;
        state.record_global_cooldown(Duration::from_millis(100));
        let done = waiter.await.unwrap();
        assert!(done - start >= Duration::from_millis(110), "{done:?}");
        assert!(state.cooldown_remaining().is_none());
    }

    #[tokio::test]
    async fn cooldown_isolated_between_tokens() {
        let map = RatelimiterMap::new(Duration::from_secs(60), None, Metrics::new());
        let a = map.get_or_insert(Some(b"a"), None).await;
        let b = map.get_or_insert(Some(b"b"), None).await;
        a.record_global_cooldown(Duration::from_secs(30));
        // Token B has no cooldown: waiting on it returns immediately.
        let t = tokio::time::Instant::now();
        b.wait_for_cooldown().await;
        assert!(t.elapsed() < Duration::from_secs(1));
    }

    #[cfg(feature = "metrics")]
    #[tokio::test]
    async fn cooldown_records_metric_on_every_429() {
        let handle = crate::metrics::install();
        let state = Arc::new(TokenState::new(
            RateLimiter::default(),
            Metrics::new().with_enabled(true),
        ));
        state.record_global_cooldown(Duration::from_secs(2));
        state.record_global_cooldown(Duration::from_secs(1)); // no deadline extension
        let rendered = handle.render();
        let count = rendered
            .lines()
            .filter_map(|line| line.split_once(' '))
            .find_map(|(name, value)| {
                (name == "discord_proxy_global_cooldown_duration_seconds_count")
                    .then(|| value.trim().parse::<u64>().ok())
                    .flatten()
            })
            .expect("cooldown histogram should have observations");
        assert_eq!(count, 2, "one histogram observation per 429");
    }
}
