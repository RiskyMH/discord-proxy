//! Regression tests for the vendored limiter's actor lifetime: a dropped
//! `RateLimiter` must let its actor task exit (once nothing is outstanding),
//! instead of leaking one task per token forever.

use std::time::{Duration, Instant};
use twilight_http_ratelimiting::{Endpoint, Method, RateLimitHeaders, RateLimiter};

fn endpoint() -> Endpoint {
    Endpoint {
        method: Method::Get,
        path: String::from("applications/@me"),
    }
}

#[tokio::test(flavor = "current_thread")]
async fn actor_exits_when_limiter_dropped() {
    let handle = tokio::runtime::Handle::current();
    tokio::time::sleep(Duration::from_millis(50)).await;
    let base = handle.metrics().num_alive_tasks();

    {
        let limiter = RateLimiter::default();
        limiter.acquire(endpoint()).await.complete(None);
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert_eq!(handle.metrics().num_alive_tasks(), base + 1);
    }

    let deadline = Instant::now() + Duration::from_secs(2);
    loop {
        if handle.metrics().num_alive_tasks() == base {
            return;
        }
        assert!(Instant::now() < deadline, "actor still alive after drop");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn actor_stays_while_permit_pending_then_exits() {
    use std::{
        future::Future,
        task::{Context, Poll},
    };

    let handle = tokio::runtime::Handle::current();
    tokio::time::sleep(Duration::from_millis(50)).await;
    let base = handle.metrics().num_alive_tasks();

    let limiter = RateLimiter::default();
    // Exhaust the bucket for 60s.
    limiter
        .acquire(endpoint())
        .await
        .complete(Some(RateLimitHeaders {
            bucket: vec![1, 2, 3],
            limit: 5,
            remaining: 0,
            reset_at: Instant::now() + Duration::from_secs(60),
        }));
    tokio::time::sleep(Duration::from_millis(50)).await;

    // This request queues behind the exhausted bucket.
    let mut pending = Box::pin(limiter.acquire(endpoint()));
    tokio::task::yield_now().await;
    let waker = std::task::Waker::noop();
    assert!(matches!(
        pending.as_mut().poll(&mut Context::from_waker(waker)),
        Poll::Pending
    ));

    // Dropping the limiter must not kill the actor out from under the
    // pending future (its sender would vanish and polling would panic).
    drop(limiter);
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(handle.metrics().num_alive_tasks(), base + 1);
    let waker = std::task::Waker::noop();
    assert!(matches!(
        pending.as_mut().poll(&mut Context::from_waker(waker)),
        Poll::Pending
    ));

    // Cancel the waiter: its sender clone goes with it, so the actor
    // exits at once instead of lingering until the bucket reset.
    drop(pending);
    for _ in 0..200 {
        if handle.metrics().num_alive_tasks() == base {
            return;
        }
        tokio::task::yield_now().await;
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("actor still alive after pending drained");
}

#[tokio::test(flavor = "current_thread")]
async fn actor_stays_while_permit_live_then_exits() {
    let handle = tokio::runtime::Handle::current();
    tokio::time::sleep(Duration::from_millis(50)).await;
    let base = handle.metrics().num_alive_tasks();

    let limiter = RateLimiter::default();
    let permit = limiter.acquire(endpoint()).await;

    // The live permit holds a sender clone, so dropping the limiter
    // must not kill the actor out from under `Permit::complete`.
    drop(limiter);
    tokio::time::sleep(Duration::from_millis(100)).await;
    // Actor task plus the in-flight receiver task parked on the permit.
    assert_eq!(handle.metrics().num_alive_tasks(), base + 2);

    permit.complete(None);

    let deadline = Instant::now() + Duration::from_secs(2);
    loop {
        if handle.metrics().num_alive_tasks() == base {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "actor still alive after completion"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}
