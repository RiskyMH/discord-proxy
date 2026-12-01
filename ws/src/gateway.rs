//! Shard config construction and the shared identify-queue settings.

use std::time::Duration;
use tracing::info;
use twilight_gateway::ConfigBuilder;
use twilight_gateway::queue::InMemoryQueue;

use crate::config::WsConfig;
use crate::gateway_info::GatewayInfo;

/// Cap a (possibly malicious/buggy) `reset_after` at 24 hours before turning it
/// into a `Duration` for the identify queue runner.
const MAX_RESET_AFTER_MS: u64 = 24 * 60 * 60 * 1000;

/// Build a shard config with intents and presence from `WsConfig`, using the
/// caller's identify queue.
///
/// Every `InMemoryQueue` clone is a sender to the same background runner, so
/// cold-start, swap and reshard shards share one identify-rate limiter.
pub fn make_config_with_queue(
    token: &str,
    info: &GatewayInfo,
    cfg: &WsConfig,
    queue: InMemoryQueue,
) -> twilight_gateway::Config {
    let mut builder = ConfigBuilder::new(
        token.to_string(),
        twilight_gateway::Intents::from_bits_truncate(cfg.intents()),
    )
    .queue(queue)
    .resume_url(info.url.clone());
    if let Some(presence) = cfg.presence_payload() {
        builder = builder.presence(presence);
    }
    builder.build()
}

/// Clamp session-start limits from Get Gateway Bot before they reach twilight.
///
/// `InMemoryQueue::new`/`update` assert `total >= remaining`, divide by
/// `max_concurrency`, and schedule a reset from `reset_after`. A malicious or
/// simply buggy upstream response (e.g. `remaining > total`,
/// `max_concurrency == 0`, `reset_after == u64::MAX`) must not abort the
/// process. Returns `(max_concurrency, remaining, reset_after_ms, total)`;
/// callers build the `Duration` at the twilight API (and log) boundary.
fn clamped_queue_settings(info: &GatewayInfo) -> (u16, u32, u64, u32) {
    let limits = &info.session_start_limit;
    let total = limits.total.max(limits.remaining);
    let max_concurrency = limits.max_concurrency.max(1);
    let reset_after_ms = limits.reset_after.min(MAX_RESET_AFTER_MS);
    (max_concurrency, limits.remaining, reset_after_ms, total)
}

/// Build a shard config with a NEW identify queue. Only used for cold start;
/// every subsequent batch (swap / reshard) must reuse the queue captured at
/// spawn via [`make_config_with_queue`].
pub fn make_config(token: &str, info: &GatewayInfo, cfg: &WsConfig) -> twilight_gateway::Config {
    // Clamp at the fresh-queue construction point; shared queues arrive clamped.
    let (max_concurrency, remaining, reset_after_ms, total) = clamped_queue_settings(info);
    let queue = InMemoryQueue::new(
        max_concurrency,
        remaining,
        Duration::from_millis(reset_after_ms),
        total,
    );
    make_config_with_queue(token, info, cfg, queue)
}

/// Apply fresh Get Gateway Bot session-start limits to a SHARED identify queue.
///
/// `InMemoryQueue::update` sends the new settings to the runner every clone
/// uses, so all live shards share the refreshed limiter. Rebuilding the queue
/// would create a competing runner and break that invariant.
///
/// Refresh even with no reshard scheduled: a daily reset can raise `remaining`
/// or change `max_concurrency`, and a stale queue can grant permits Discord no
/// longer offers.
pub fn refresh_queue_limits(queue: &InMemoryQueue, info: &GatewayInfo) {
    let (max_concurrency, remaining, reset_after_ms, total) = clamped_queue_settings(info);
    queue.update(
        max_concurrency,
        remaining,
        Duration::from_millis(reset_after_ms),
        total,
    );
    info!(
        max_concurrency,
        remaining, total, reset_after_ms, "Refreshed shared identify queue from fresh gateway info"
    );
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::gateway_info::SessionStartLimit;

    #[tokio::test]
    async fn hostile_gateway_limits_are_clamped_and_do_not_panic() {
        let info = GatewayInfo {
            url: "wss://gateway.discord.gg".to_owned(),
            shards: 1,
            session_start_limit: SessionStartLimit {
                total: 1,
                remaining: 100,
                reset_after: u64::MAX,
                max_concurrency: 0,
            },
        };
        let cfg = WsConfig::default();

        // Huge reset_after clamps to the 24h cap; ordinary values pass through.
        assert_eq!(clamped_queue_settings(&info).2, MAX_RESET_AFTER_MS);
        let normal = GatewayInfo {
            session_start_limit: SessionStartLimit {
                reset_after: 5_000,
                ..info.session_start_limit.clone()
            },
            ..info.clone()
        };
        assert_eq!(clamped_queue_settings(&normal).2, 5_000);

        // Hostile upstream limits must not panic on either path.
        let _config = make_config("test-token", &info, &cfg);
        let queue = InMemoryQueue::default();
        refresh_queue_limits(&queue, &info);
    }
}
