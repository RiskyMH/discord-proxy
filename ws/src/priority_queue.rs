use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use std::collections::VecDeque;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use tokio::sync::Notify;

#[derive(Clone, Copy, PartialEq, Eq, Debug, Serialize, Deserialize)]
pub enum Priority {
    High,
    Medium,
    Low,
}

/// Default cap when neither WS_MAX_QUEUE_BYTES nor a cgroup memory limit is
/// available. Override explicitly with WS_MAX_QUEUE_BYTES.
const DEFAULT_MAX_BYTES: usize = 512 * 1024 * 1024;

/// The one byte budget, set once at startup. WS_MAX_QUEUE_BYTES wins; otherwise
/// 80% of the cgroup memory limit if present, otherwise DEFAULT_MAX_BYTES.
/// Nothing changes this at runtime — no PSI monitor, no silent clamping.
static QUEUE_BYTES_LIMIT: AtomicUsize = AtomicUsize::new(DEFAULT_MAX_BYTES);
/// Live queue count. The cap is an AGGREGATE budget shared across all bots.
static ACTIVE_QUEUES: AtomicUsize = AtomicUsize::new(0);

/// Read the cgroup v2 memory.max (bytes, or "max"). Returns None on cgroup v1,
/// non-Linux, or any read/parse failure.
fn cgroup_memory_max() -> Option<usize> {
    let s = std::fs::read_to_string("/sys/fs/cgroup/memory.max").ok()?;
    let s = s.trim();
    if s == "max" {
        return None;
    }
    s.parse().ok()
}

/// Initialize the queue byte budget from env / cgroup. Called once at startup.
pub fn init_queue_limit() {
    let bytes = if let Ok(raw) = std::env::var("WS_MAX_QUEUE_BYTES") {
        match raw.parse::<usize>() {
            Ok(v) => v,
            Err(_) => {
                tracing::warn!("Invalid WS_MAX_QUEUE_BYTES={raw:?}; using default");
                DEFAULT_MAX_BYTES
            }
        }
    } else if let Some(max) = cgroup_memory_max() {
        // 80% of the container limit leaves room for the runtime, TLS buffers,
        // and everything else that is NOT the event queue.
        let v = (max / 10) * 8;
        if v == 0 {
            DEFAULT_MAX_BYTES
        } else {
            tracing::info!(
                cgroup_max = max,
                queue_bytes = v,
                "Using 80% of cgroup memory limit for queue"
            );
            v
        }
    } else {
        DEFAULT_MAX_BYTES
    };
    QUEUE_BYTES_LIMIT.store(bytes, Ordering::Relaxed);
}

/// State guarded by one lock. `bytes` is the sum of all queued payload lengths
/// — no extra map, just one usize updated alongside the vecs.
struct Queues {
    queues: [VecDeque<String>; 3],
    bytes: usize,
    /// High-water mark since the last trim: glibc retains freed mid-size
    /// payloads in arena free lists instead of returning them to the OS.
    peak_bytes: usize,
}

/// A backlog larger than this is worth an explicit allocator trim when it drains.
const TRIM_THRESHOLD: usize = 64 * 1024 * 1024;

#[cfg(all(target_os = "linux", not(feature = "mimalloc")))]
fn trim_allocator() {
    unsafe extern "C" {
        fn malloc_trim(pad: usize) -> i32;
    }
    // Ignore spawn failures: under process limits a panic here aborts the proxy.
    let _ = std::thread::Builder::new()
        .name("malloc-trim".into())
        .spawn(|| {
            unsafe { malloc_trim(1024 * 1024) };
        });
}
#[cfg(not(all(target_os = "linux", not(feature = "mimalloc"))))]
fn trim_allocator() {}

pub struct PriorityQueue {
    inner: Mutex<Queues>,
    /// One notification per pushed event wakes exactly one waiter (no watch
    /// broadcast thundering herd). A stored notification covers the gap
    /// between a waiter's queue check and parking.
    notify: Notify,
    /// Register `Notified` before reading this flag: tokio snapshots the
    /// `notify_waiters` generation at creation, so the close wakeup cannot
    /// be missed.
    closed: AtomicBool,
}

impl Priority {
    pub(crate) fn index(self) -> usize {
        match self {
            Priority::High => 0,
            Priority::Medium => 1,
            Priority::Low => 2,
        }
    }

    fn from_index(index: usize) -> Self {
        match index {
            0 => Priority::High,
            1 => Priority::Medium,
            _ => Priority::Low,
        }
    }
}

impl PriorityQueue {
    pub fn new() -> Self {
        ACTIVE_QUEUES.fetch_add(1, Ordering::Relaxed);
        Self {
            inner: Mutex::new(Queues {
                queues: std::array::from_fn(|_| VecDeque::new()),
                bytes: 0,
                peak_bytes: 0,
            }),
            notify: Notify::new(),
            closed: AtomicBool::new(false),
        }
    }

    /// This queue's share of the aggregate byte budget.
    fn effective_limit(&self) -> usize {
        let total = QUEUE_BYTES_LIMIT.load(Ordering::Relaxed);
        // Unit tests run concurrently in one process and set the global limit
        // to tiny values; let each test queue see the full limit.
        #[cfg(test)]
        {
            total.max(1)
        }
        #[cfg(not(test))]
        {
            let count = ACTIVE_QUEUES.load(Ordering::Relaxed).max(1);
            (total / count).max(1)
        }
    }

    /// Returns `true` if the event was queued, `false` if it was dropped by the
    /// byte cap (callers use this to keep the `dispatched` metric accurate).
    pub fn push(&self, event: String, priority: Priority) -> bool {
        let len = event.len();
        let mut inner = self.inner.lock();
        let limit = self.effective_limit();

        // An event larger than the whole cap can never fit — drop it without
        // disturbing the queue.
        if len > limit {
            #[cfg(feature = "metrics")]
            crate::metrics::METRICS.inc_dropped(crate::metrics::DropReason::ByteCap);
            return false;
        }
        // Evict oldest from lowest priority first, but never evict a
        // higher-priority event to make room for a lower-priority one.
        while inner.bytes + len > limit {
            // Reversed indexes are Low → Medium → High, starting at this priority.
            let victim = (priority.index()..inner.queues.len())
                .rev()
                .find(|&i| !inner.queues[i].is_empty());
            match victim {
                Some(i) => {
                    let dropped = inner.queues[i].pop_front().unwrap();
                    #[cfg(feature = "metrics")]
                    crate::metrics::METRICS.inc_dropped(crate::metrics::DropReason::Evicted);
                    inner.bytes -= dropped.len();
                    let queue = &mut inner.queues[i];
                    if queue.is_empty() && queue.capacity() > 1024 {
                        queue.shrink_to_fit();
                    }
                }
                // Nothing we're allowed to evict — drop the new event.
                None => {
                    #[cfg(feature = "metrics")]
                    crate::metrics::METRICS.inc_dropped(crate::metrics::DropReason::ByteCap);
                    return false;
                }
            }
        }
        inner.queues[priority.index()].push_back(event);
        inner.bytes += len;
        inner.peak_bytes = inner.peak_bytes.max(inner.bytes);
        drop(inner);
        self.notify.notify_one();
        true
    }

    /// The trim flag travels with the event so the queue lock drops before
    /// `trim_allocator` walks glibc's heaps.
    fn take_one(inner: &mut Queues) -> Option<(String, Priority, bool)> {
        for (index, queue) in inner.queues.iter_mut().enumerate() {
            if let Some(event) = queue.pop_front() {
                inner.bytes -= event.len();
                // Release oversized buffers when empty to avoid realloc thrashing.
                if queue.is_empty() && queue.capacity() > 1024 {
                    queue.shrink_to_fit();
                }
                let should_trim = inner.bytes == 0 && inner.peak_bytes > TRIM_THRESHOLD;
                if should_trim {
                    inner.peak_bytes = 0;
                }
                return Some((event, Priority::from_index(index), should_trim));
            }
        }
        None
    }

    fn pop_inner(&self) -> Option<(String, Priority)> {
        let (event, priority, should_trim) = {
            let mut inner = self.inner.lock();
            Self::take_one(&mut inner)?
        };
        if should_trim {
            trim_allocator();
        }
        Some((event, priority))
    }

    /// Non-blocking pop. Returns `None` if all queues are empty.
    pub fn try_pop(&self) -> Option<(String, Priority)> {
        self.pop_inner()
    }

    /// Hand off a cancelled consumer's permit so another waiter can take its
    /// event; a spare permit only causes one empty re-check.
    pub fn wake_one(&self) {
        self.notify.notify_one();
    }

    /// Close the queue and release every parked consumer. After this, `pop()`
    /// returns `None` immediately instead of parking forever with no producers
    /// left. Used when the owning bot is deleted.
    pub fn close(&self) {
        // Store first, then wake: earlier waiters use the generation,
        // later ones read the flag.
        self.closed.store(true, Ordering::Release);
        self.notify.notify_waiters();
    }

    /// Try the queue before registering a waiter so ready events avoid Notify.
    /// Returns `None` only after `close()`, so deleted bots' consumers never park.
    pub async fn pop(&self) -> Option<(String, Priority)> {
        loop {
            // `notify_one` only wakes waiters that called `enable()`; register
            // before the check, then re-check, or two permits coalesce and
            // strand an event. Ready events skip this on the fast path.
            if let Some(event) = self.pop_inner() {
                return Some(event);
            }
            let notified = self.notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if let Some(event) = self.pop_inner() {
                return Some(event);
            }
            if self.closed.load(Ordering::Acquire) {
                return None;
            }
            notified.await;
        }
    }

    pub fn len(&self) -> (usize, usize, usize) {
        let inner = self.inner.lock();
        (
            inner.queues[0].len(),
            inner.queues[1].len(),
            inner.queues[2].len(),
        )
    }

    pub fn bytes(&self) -> usize {
        self.inner.lock().bytes
    }

    /// Drain every queue, preserving each event's priority. Events come out in
    /// High → Medium → Low order (FIFO within each priority), so a snapshot
    /// written from the result can restore the exact dispatch order on boot.
    pub fn drain(&self) -> Vec<(String, Priority)> {
        let (out, should_trim) = {
            let mut inner = self.inner.lock();
            let mut out = Vec::new();
            for (index, queue) in inner.queues.iter_mut().enumerate() {
                let priority = Priority::from_index(index);
                out.extend(queue.drain(..).map(|event| (event, priority)));

                if queue.capacity() > 1024 {
                    queue.shrink_to_fit();
                }
            }
            inner.bytes = 0;
            let peak = inner.peak_bytes;
            inner.peak_bytes = 0;
            (out, peak > TRIM_THRESHOLD)
        }; // release the queue lock before spawning the trim thread
        if should_trim {
            trim_allocator();
        }
        out
    }
}

impl Default for PriorityQueue {
    fn default() -> Self {
        Self::new()
    }
}

impl Drop for PriorityQueue {
    fn drop(&mut self) {
        ACTIVE_QUEUES.fetch_sub(1, Ordering::Relaxed);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;

    // Serialize tests that mutate the global byte limit. Tokio's mutex lets a
    // test hold it across its awaits; a std guard would (a) trip
    // clippy::await_holding_lock and (b) let a concurrent test shrink the cap
    // between this test's cap section and its cap-independent sections.
    async fn limit_lock() -> tokio::sync::MutexGuard<'static, ()> {
        static LOCK: std::sync::OnceLock<tokio::sync::Mutex<()>> = std::sync::OnceLock::new();
        LOCK.get_or_init(|| tokio::sync::Mutex::new(()))
            .lock()
            .await
    }

    /// Restores the global budget on every exit path, including a failed
    /// assertion — a leaked tiny limit would poison unrelated tests.
    struct LimitGuard(usize);
    impl Drop for LimitGuard {
        fn drop(&mut self) {
            QUEUE_BYTES_LIMIT.store(self.0, Ordering::Relaxed);
        }
    }

    #[tokio::test]
    async fn priority_queue_cap_ordering_and_waiters() {
        // Held for the WHOLE test: a concurrent test setting the cap to 10
        // would otherwise break the FIFO/len assertions below (5+6+7 > 10).
        let _lock = limit_lock().await;
        // ---- cap / eviction ----
        {
            let _restore = LimitGuard(QUEUE_BYTES_LIMIT.load(Ordering::Relaxed));

            // The byte cap evicts lowest priority first, and drops oversized events.
            QUEUE_BYTES_LIMIT.store(1_000, Ordering::Relaxed);
            {
                let q = PriorityQueue::new();
                let payload = "x".repeat(400);

                assert!(
                    q.push(payload.clone(), Priority::Low),
                    "successful push returns true"
                );
                assert!(q.push(payload.clone(), Priority::High));
                assert!(q.push(payload.clone(), Priority::Medium)); // would be 1200 -> evict Low
                assert_eq!(q.len(), (1, 1, 0), "lowest-priority dropped first");
                assert_eq!(q.bytes(), 800);

                assert!(
                    !q.push("y".repeat(2_000), Priority::High),
                    "oversized event is rejected"
                );
                assert_eq!(q.bytes(), 800, "oversized event dropped, queue untouched");
            }

            // A low-priority arrival may not evict a higher-priority event.
            QUEUE_BYTES_LIMIT.store(1_500, Ordering::Relaxed);
            {
                let q = PriorityQueue::new();
                // Fill with one high-priority 1KB event, then try to push a low one.
                assert!(q.push("h".repeat(1_000), Priority::High));
                assert!(
                    !q.push("l".repeat(1_000), Priority::Low),
                    "low cannot evict high"
                ); // 2000 > 1500, needs eviction
                assert_eq!(q.len(), (1, 0, 0), "high event kept, low incoming dropped");
                assert_eq!(q.bytes(), 1_000);
            }

            // One push can evict several victims. 900 queued + 600 High means
            // 500 bytes must be freed, so a single 400-byte Low is not enough:
            // both Lows go in the same push.
            QUEUE_BYTES_LIMIT.store(1_000, Ordering::Relaxed);
            {
                let q = PriorityQueue::new();
                let low = "l".repeat(400);
                assert!(q.push(low.clone(), Priority::Low));
                assert!(q.push(low, Priority::Low));
                assert!(q.push("n".repeat(100), Priority::Medium));
                assert_eq!(q.len(), (0, 1, 2));
                assert_eq!(q.bytes(), 900);

                assert!(q.push("h".repeat(600), Priority::High));
                assert_eq!(q.len(), (1, 1, 0), "both Low victims evicted in one push");
                assert_eq!(q.bytes(), 700, "100 Medium + 600 High remain");
            }

            // len == cap is accepted — the budget is inclusive.
            QUEUE_BYTES_LIMIT.store(1_000, Ordering::Relaxed);
            {
                let q = PriorityQueue::new();
                assert!(q.push("a".repeat(500), Priority::High));
                assert!(q.push("b".repeat(500), Priority::Medium));
                assert_eq!(q.bytes(), 1_000);
                assert_eq!(q.len(), (1, 1, 0));
            }
        }

        // ---- ordering / try_pop across priorities ----
        {
            let q = PriorityQueue::new();
            q.push("low".to_string(), Priority::Low);
            q.push("normal".to_string(), Priority::Medium);
            q.push("high".to_string(), Priority::High);
            assert_eq!(q.try_pop(), Some(("high".to_string(), Priority::High)));
            assert_eq!(q.try_pop(), Some(("normal".to_string(), Priority::Medium)));
            assert_eq!(q.try_pop(), Some(("low".to_string(), Priority::Low)));
            assert_eq!(q.try_pop(), None);
        }

        // FIFO within one priority via try_pop().
        {
            let q = PriorityQueue::new();
            q.push("first".to_string(), Priority::Medium);
            q.push("second".to_string(), Priority::Medium);
            q.push("third".to_string(), Priority::Medium);
            assert_eq!(q.try_pop(), Some(("first".to_string(), Priority::Medium)));
            assert_eq!(q.try_pop(), Some(("second".to_string(), Priority::Medium)));
            assert_eq!(q.try_pop(), Some(("third".to_string(), Priority::Medium)));
            assert_eq!(q.try_pop(), None);
        }

        // ---- len / bytes / drain ----
        {
            let q = PriorityQueue::new();
            q.push("h".into(), Priority::High);
            q.push("n".into(), Priority::Medium);
            q.push("n2".into(), Priority::Medium);
            q.push("l".into(), Priority::Low);
            assert_eq!(q.len(), (1, 2, 1));
            assert!(q.bytes() > 0);
            let drained = q.drain();
            assert_eq!(
                drained,
                vec![
                    ("h".to_string(), Priority::High),
                    ("n".to_string(), Priority::Medium),
                    ("n2".to_string(), Priority::Medium),
                    ("l".to_string(), Priority::Low),
                ],
                "drain preserves payloads, priorities, and High→Medium→Low order"
            );
            assert_eq!(q.len(), (0, 0, 0));
            assert_eq!(q.bytes(), 0);
        }

        // ---- blocked pop wakes on push and returns the event's priority ----
        {
            let q = Arc::new(PriorityQueue::new());
            let waiter = {
                let q = Arc::clone(&q);
                tokio::spawn(async move { q.pop().await })
            };
            tokio::task::yield_now().await;
            q.push("payload".to_string(), Priority::High);
            let (event, priority) = waiter.await.unwrap().unwrap();
            assert_eq!(event, "payload");
            assert_eq!(priority, Priority::High);
        }

        // ---- one push per waiting consumer: two pushes wake two waiters ----
        {
            let q = Arc::new(PriorityQueue::new());
            let waiters: Vec<_> = (0..2)
                .map(|_| {
                    let q = Arc::clone(&q);
                    tokio::spawn(async move { q.pop().await })
                })
                .collect();
            tokio::task::yield_now().await;
            q.push("first".into(), Priority::High);
            q.push("second".into(), Priority::Medium);
            for waiter in waiters {
                let (event, _) = tokio::time::timeout(std::time::Duration::from_secs(1), waiter)
                    .await
                    .expect("waiter should not hang")
                    .unwrap()
                    .unwrap();
                assert!(event == "first" || event == "second");
            }
        }

        // ---- an idle pop blocks until an event arrives ----
        {
            let q = Arc::new(PriorityQueue::new());
            let result = tokio::time::timeout(std::time::Duration::from_millis(50), q.pop()).await;
            assert!(
                result.is_err(),
                "idle pop must block until an event arrives"
            );
        }

        // ---- a blocked pop can be aborted ----
        {
            let q = Arc::new(PriorityQueue::new());
            let waiter = {
                let q = Arc::clone(&q);
                tokio::spawn(async move { q.pop().await })
            };
            tokio::task::yield_now().await;
            waiter.abort();
            assert!(waiter.await.is_err());
        }

        // ---- wake_one permit handoff ----
        // Cancelling a woken consumer loses its permit; wake_one passes the
        // permit on so a remaining parked consumer can take the queued event.
        {
            let q = Arc::new(PriorityQueue::new());
            let waiter_a = {
                let q = Arc::clone(&q);
                tokio::spawn(async move { q.pop().await })
            };
            tokio::task::yield_now().await;
            let waiter_b = {
                let q = Arc::clone(&q);
                tokio::spawn(async move { q.pop().await })
            };
            tokio::task::yield_now().await;

            // One event, one permit. Cancel the first waiter before it can
            // re-check, stranding the event behind the still-parked second one.
            q.push("only".into(), Priority::High);
            waiter_a.abort();

            q.wake_one();
            let (event, priority) =
                tokio::time::timeout(std::time::Duration::from_secs(1), waiter_b)
                    .await
                    .expect("surviving waiter should be woken by wake_one")
                    .unwrap()
                    .unwrap();
            assert_eq!(event, "only");
            assert_eq!(priority, Priority::High);
        }

        // ---- redundant wake_one() twice with a parked waiter is harmless ----
        {
            let q = Arc::new(PriorityQueue::new());
            let waiter = {
                let q = Arc::clone(&q);
                tokio::spawn(async move { q.pop().await })
            };
            tokio::task::yield_now().await;
            q.push("redundant".into(), Priority::Medium);
            q.wake_one();
            q.wake_one(); // extra permit only causes one empty re-check
            let (event, priority) = tokio::time::timeout(std::time::Duration::from_secs(1), waiter)
                .await
                .expect("waiter should not hang")
                .unwrap()
                .unwrap();
            assert_eq!(event, "redundant");
            assert_eq!(priority, Priority::Medium);
        }

        // ---- wake_one with no waiters is harmless ----
        {
            let q = PriorityQueue::new();
            q.wake_one(); // permit is stored, but nobody is parked
            assert_eq!(q.try_pop(), None);
        }

        // ---- queued events drain after close; push + pop still work ----
        {
            let q = PriorityQueue::new();
            q.push("before".into(), Priority::High);
            q.close();
            assert_eq!(q.pop().await, Some(("before".into(), Priority::High)));
            assert_eq!(
                q.pop().await,
                None,
                "closed queue returns None once drained"
            );
            q.push("after".into(), Priority::High);
            assert_eq!(q.pop().await, Some(("after".into(), Priority::High)));
        }
    }

    #[tokio::test]
    async fn eviction_victim_order_and_priority_ceiling() {
        let _lock = limit_lock().await;
        let _restore = LimitGuard(QUEUE_BYTES_LIMIT.load(Ordering::Relaxed));

        // Incoming High: victims come Low → Medium → High, and one push may
        // evict several. Higher events survive while lower ones remain.
        QUEUE_BYTES_LIMIT.store(10, Ordering::Relaxed);
        {
            let q = PriorityQueue::new();
            assert!(q.push("l1".into(), Priority::Low));
            assert!(q.push("l2".into(), Priority::Low));
            assert!(q.push("n1".into(), Priority::Medium));
            assert!(q.push("h1".into(), Priority::High));
            assert_eq!(q.len(), (1, 1, 2));
            assert_eq!(q.bytes(), 8);

            // 8 + 8 > 10: both Lows and the Medium go; the High is untouched.
            assert!(q.push("zzzzzzzz".into(), Priority::High));
            assert_eq!(q.len(), (2, 0, 0), "victims were Low, Low, then Medium");
            assert_eq!(q.bytes(), 10);
            assert_eq!(q.try_pop(), Some(("h1".to_string(), Priority::High)));
            assert_eq!(q.try_pop(), Some(("zzzzzzzz".to_string(), Priority::High)));

            // With every lower queue empty a High arrival may evict a High.
            assert!(q.push("zzzzzzzz".into(), Priority::High));
            assert!(q.push("hh".into(), Priority::High));
            assert_eq!(q.len(), (2, 0, 0));
            assert!(q.push("w".into(), Priority::High)); // 10 + 1 > 10
            assert_eq!(q.len(), (2, 0, 0));
            assert_eq!(q.try_pop(), Some(("hh".to_string(), Priority::High)));
            assert_eq!(q.try_pop(), Some(("w".to_string(), Priority::High)));
        }

        // Incoming Medium may evict Low, but never High.
        QUEUE_BYTES_LIMIT.store(10, Ordering::Relaxed);
        {
            let q = PriorityQueue::new();
            assert!(q.push("hhhhhh".into(), Priority::High));
            assert!(q.push("ll".into(), Priority::Low));
            assert!(q.push("nn".into(), Priority::Medium));
            assert_eq!(q.len(), (1, 1, 1));
            assert_eq!(q.bytes(), 10);

            // 10 + 1 > 10: the Low (not the High) is the victim.
            assert!(q.push("x".into(), Priority::Medium));
            assert_eq!(q.len(), (1, 2, 0), "Medium arrival evicts Low, keeps High");
            assert_eq!(q.bytes(), 9);
            assert_eq!(
                q.drain(),
                vec![
                    ("hhhhhh".to_string(), Priority::High),
                    ("nn".to_string(), Priority::Medium),
                    ("x".to_string(), Priority::Medium),
                ]
            );
        }

        // Incoming Low cannot evict Normal or High: the new event is dropped
        // and the existing queue is untouched.
        QUEUE_BYTES_LIMIT.store(10, Ordering::Relaxed);
        {
            let q = PriorityQueue::new();
            assert!(q.push("hhhhh".into(), Priority::High));
            assert!(q.push("nnnnn".into(), Priority::Medium));
            assert_eq!(q.len(), (1, 1, 0));
            assert!(!q.push("l".into(), Priority::Low));
            assert_eq!(
                q.len(),
                (1, 1, 0),
                "low arrival must not evict higher priorities"
            );
            assert_eq!(q.bytes(), 10);
        }
    }

    // Needs a real multi-threaded runtime; the `multi-thread` feature pulls in
    // tokio `rt-multi-thread`. Skipped when building `--no-default-features`.
    #[cfg(feature = "multi-thread")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn close_releases_every_parked_consumer() {
        // Multi-thread close must release every parked consumer: many create
        // their `Notified`, check `closed == false`, and park before `close()`
        // fires. Tokio's `notify_waiters` generation makes even not-yet-polled
        // waiters observe the close, so none may be left parked.
        let q = Arc::new(PriorityQueue::new());
        let waiters: Vec<_> = (0..64)
            .map(|_| {
                let q = Arc::clone(&q);
                tokio::spawn(async move { q.pop().await })
            })
            .collect();

        // Let every consumer run up to the park point before closing.
        for _ in 0..16 {
            tokio::task::yield_now().await;
        }
        q.close();

        let results = tokio::time::timeout(std::time::Duration::from_secs(2), async {
            let mut out = Vec::with_capacity(waiters.len());
            for waiter in waiters {
                out.push(waiter.await.expect("consumer task panicked"));
            }
            out
        })
        .await
        .expect("every parked consumer must be released by close()");

        for result in results {
            assert!(
                result.is_none(),
                "a closed queue must return None to every waiter"
            );
        }
    }
}
