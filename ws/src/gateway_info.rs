//! Fetch `GET /gateway/bot` from Discord. This is a cold path (startup and the
//! daily reshard check), so it uses a blocking client off the async runtime
//! rather than adding an HTTP stack to the gateway's hot path.

use serde::Deserialize;
use std::time::{Duration, Instant};
use tokio_util::sync::CancellationToken;
use tracing::warn;

/// Cap a `retry-after` header so a 429 cannot put the bot to sleep forever.
const MAX_RETRY_AFTER: Duration = Duration::from_secs(3 * 60);

#[derive(Deserialize, Debug, Clone)]
pub struct GatewayInfo {
    pub url: String,
    pub shards: u32,
    pub session_start_limit: SessionStartLimit,
}

#[derive(Deserialize, Debug, Clone)]
pub struct SessionStartLimit {
    pub total: u32,
    pub remaining: u32,
    pub reset_after: u64,
    pub max_concurrency: u16,
}

/// Parse the `Retry-After` header's delay-seconds form (the form Discord sends).
///
/// `None` for an absent/unparseable value so the caller keeps its default
/// backoff. The caller applies [`MAX_RETRY_AFTER`]; this is deliberately just a
/// parser so it stays easy to test in isolation.
fn parse_retry_after(value: &str) -> Option<Duration> {
    let secs = value.trim().parse::<u64>().ok()?;
    Some(Duration::from_secs(secs))
}

fn http_error(status: u16) -> anyhow::Error {
    anyhow::anyhow!("Failed to get gateway info: HTTP {}", status)
}

fn cancelled_error() -> anyhow::Error {
    anyhow::anyhow!("Gateway info fetch cancelled")
}

/// Endpoint override for the fake-gateway shutdown repro. Unset (or empty)
/// always means the real Discord endpoint, so this cannot change production
/// behaviour by accident.
fn gateway_info_url() -> String {
    std::env::var("WS_GATEWAY_INFO_URL")
        .ok()
        .filter(|url| !url.is_empty())
        .unwrap_or_else(|| "https://discord.com/api/v10/gateway/bot".to_owned())
}

/// Blocking sleep that also observes cancellation. Checked in short slices:
/// this runs inside `spawn_blocking`, whose tasks runtime shutdown waits for,
/// so a cancelled 429 backoff must not keep a worker pinned for up to 180s.
fn sleep_or_cancelled(delay: Duration, cancel: &CancellationToken) -> bool {
    const SLICE: Duration = Duration::from_millis(50);
    let deadline = Instant::now() + delay;
    loop {
        if cancel.is_cancelled() {
            return true;
        }
        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            return false;
        }
        std::thread::sleep(remaining.min(SLICE));
    }
}

/// One attempt at the authenticated gateway-info GET. Returns the status, the
/// optional `Retry-After` deadline, and the raw body — status handling stays in
/// [`get_gateway_info`] so retries see the real response.
fn request_gateway_info(token: &str) -> anyhow::Result<(u16, Option<Duration>, Vec<u8>)> {
    let response = minreq::get(gateway_info_url())
        .with_header("authorization", format!("Bot {token}"))
        .with_timeout(10)
        .send()?;
    let retry_after = response
        .headers
        .iter()
        .find(|(key, _)| key.eq_ignore_ascii_case("retry-after"))
        .and_then(|(_, value)| parse_retry_after(value));
    Ok((
        response.status_code,
        retry_after,
        response.as_bytes().to_vec(),
    ))
}

/// Fetch gateway info, retrying transient failures and 429s.
///
/// Called inside `spawn_blocking`, so sleeps and the blocking HTTP client are
/// fine here. Up to three attempts: 4xx (bad token etc.) fail immediately,
/// 5xx and a bad body consume the retry budget, and a 429 honours the capped
/// `Retry-After` for the next attempt's delay. `cancel` is checked before every
/// attempt and throughout each backoff so a cancelled restore (SIGTERM) exits
/// promptly instead of pinning the blocking pool for 180s.
pub fn get_gateway_info(token: &str, cancel: &CancellationToken) -> anyhow::Result<GatewayInfo> {
    let mut last_err = None;
    let mut retry_delay = Duration::from_millis(200);
    for attempt in 0..3 {
        if cancel.is_cancelled() {
            return Err(cancelled_error());
        }
        if attempt > 0 {
            if sleep_or_cancelled(retry_delay, cancel) {
                return Err(cancelled_error());
            }
            retry_delay = (retry_delay * 2).min(Duration::from_secs(5));
        }
        match request_gateway_info(token) {
            Ok((status, retry_after, body)) => match status {
                429 => {
                    retry_delay = retry_after
                        .map(|delay| delay.min(MAX_RETRY_AFTER))
                        .unwrap_or_else(|| retry_delay.max(Duration::from_secs(1)));
                    warn!(
                        status,
                        attempt,
                        delay_ms = retry_delay.as_millis(),
                        "Gateway info rate limited; retrying"
                    );
                    last_err = Some(http_error(status));
                    continue;
                }
                status if (500..600).contains(&status) => {
                    last_err = Some(http_error(status));
                    continue;
                }
                status if (200..300).contains(&status) => {
                    // A truncated body or bad JSON is transient: consume the
                    // retry budget instead of failing on the first hiccup.
                    match serde_json::from_slice::<GatewayInfo>(&body) {
                        Ok(info) => return Ok(info),
                        Err(e) => {
                            warn!(error = %e, attempt, "Failed to read gateway info body; retrying");
                            last_err =
                                Some(anyhow::anyhow!("Failed to read gateway info body: {e}"));
                            continue;
                        }
                    }
                }
                status => {
                    return Err(http_error(status));
                }
            },
            Err(e) => {
                last_err = Some(anyhow::anyhow!("Failed to get gateway info: {e}"));
            }
        }
    }
    Err(last_err.unwrap_or_else(|| anyhow::anyhow!("Failed to get gateway info")))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_retry_after_seconds() {
        assert_eq!(parse_retry_after("5"), Some(Duration::from_secs(5)));
        assert_eq!(parse_retry_after(" 60 "), Some(Duration::from_secs(60)));
        assert_eq!(parse_retry_after("0"), Some(Duration::ZERO));
        // Unparseable/absent values must yield None so the min-1s fallback wins.
        assert_eq!(parse_retry_after(""), None);
        assert_eq!(parse_retry_after("abc"), None);
        assert_eq!(parse_retry_after("-1"), None);
        assert_eq!(parse_retry_after("1.5"), None);
        // A huge value parses; the 60s cap is applied by the caller.
        assert_eq!(
            parse_retry_after("999999999999"),
            Some(Duration::from_secs(999_999_999_999))
        );
    }

    #[test]
    fn cancellation_interrupts_long_backoff() {
        let cancel = CancellationToken::new();
        let fire = cancel.clone();
        std::thread::spawn(move || {
            std::thread::sleep(Duration::from_millis(30));
            fire.cancel();
        });
        let started = Instant::now();
        assert!(sleep_or_cancelled(Duration::from_secs(180), &cancel));
        assert!(
            started.elapsed() < Duration::from_secs(2),
            "cancelled 180s backoff must return promptly"
        );
    }
}
