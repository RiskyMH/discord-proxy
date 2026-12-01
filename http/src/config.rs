//! Environment-only configuration for the HTTP proxy.
//!
//! One `HTTP_SOCKET` selects the listener (a port means TCP on `0.0.0.0`,
//! anything else is a Unix socket path), and `HTTP_METRICS_PORT` enables the
//! metrics endpoint (also on `0.0.0.0`). Everything is read from the
//! environment; there is no CLI parsing or aliases.

use std::net::SocketAddr;
use std::time::Duration;

/// Where the HTTP proxy listens for client requests.
#[derive(Debug)]
pub enum ListenerTarget {
    Unix(String),
    Tcp(SocketAddr),
}

#[derive(Debug)]
pub struct Opts {
    pub socket: ListenerTarget,
    /// Deadline for upstream response headers; the body streams without a
    /// deadline. Always positive.
    pub request_timeout: Duration,
    pub discord_url: url::Url,
    pub token_decay: u64,
    pub token_cache_size: Option<usize>,
    pub global_rate_limit: Option<u16>,
    /// Disable h2 ALPN: use HTTP/1.1 only to the upstream.
    pub disable_http2: bool,
    /// `None` = metrics disabled. The listener binds `0.0.0.0`.
    pub metrics_port: Option<u16>,
}

/// A bare decimal port selects TCP; any other value is a Unix socket path.
fn parse_socket_target(value: &str) -> ListenerTarget {
    // `u16::from_str` accepts a leading `+`; that must remain a path. The
    // existing parse fallback keeps out-of-range digit strings as paths too.
    if !value.bytes().all(|b| b.is_ascii_digit()) {
        return ListenerTarget::Unix(value.to_owned());
    }
    match value.parse::<u16>() {
        Ok(port) => ListenerTarget::Tcp(SocketAddr::from(([0, 0, 0, 0], port))),
        Err(_) => ListenerTarget::Unix(value.to_owned()),
    }
}

fn parse_request_timeout_ms(value: &str) -> Result<u64, String> {
    let ms: u64 = value
        .parse()
        .map_err(|e| format!("invalid HTTP_REQUEST_TIMEOUT_MS={value:?}: {e}"))?;
    if ms == 0 {
        return Err("HTTP_REQUEST_TIMEOUT_MS must be positive".to_owned());
    }
    Ok(ms)
}

pub fn from_env() -> Result<Opts, String> {
    let socket_value = std::env::var("HTTP_SOCKET")
        .ok()
        .ok_or_else(|| "Set HTTP_SOCKET".to_owned())?;
    if socket_value.is_empty() {
        return Err("HTTP_SOCKET must be a port or path".to_owned());
    }
    let socket = parse_socket_target(&socket_value);

    let timeout_ms = match std::env::var("HTTP_REQUEST_TIMEOUT_MS").ok() {
        None => 30_000u64,
        Some(value) => parse_request_timeout_ms(&value)?,
    };
    let request_timeout = Duration::from_millis(timeout_ms);

    let discord_url = match std::env::var("HTTP_DISCORD_URL").ok() {
        None => "https://discord.com".to_owned(),
        Some(value) => value,
    };
    let discord_url =
        url::Url::parse(&discord_url).map_err(|e| format!("invalid HTTP_DISCORD_URL: {e}"))?;

    let token_decay = match std::env::var("HTTP_TOKEN_DECAY").ok() {
        None => 3600u64,
        Some(value) => value
            .parse()
            .map_err(|e| format!("invalid HTTP_TOKEN_DECAY={value:?}: {e}"))?,
    };
    if token_decay == 0 {
        return Err("HTTP_TOKEN_DECAY must be positive".to_owned());
    }
    let token_cache_size = match std::env::var("HTTP_TOKEN_CACHE_SIZE").ok() {
        None => None,
        Some(value) => value
            .parse::<usize>()
            .map(Some)
            .map_err(|e| format!("invalid HTTP_TOKEN_CACHE_SIZE={value:?}: {e}"))?,
    };
    if token_cache_size == Some(0) {
        return Err("HTTP_TOKEN_CACHE_SIZE must be positive".to_owned());
    }
    let global_rate_limit = match std::env::var("HTTP_GLOBAL_RATE_LIMIT").ok() {
        None => None,
        Some(value) => value
            .parse::<u16>()
            .map(Some)
            .map_err(|e| format!("invalid HTTP_GLOBAL_RATE_LIMIT={value:?}: {e}"))?,
    };
    if global_rate_limit == Some(0) {
        return Err("HTTP_GLOBAL_RATE_LIMIT must be positive".to_owned());
    }

    let disable_http2 = std::env::var_os("DISABLE_HTTP2").is_some();
    let metrics_port = match std::env::var("HTTP_METRICS_PORT").ok() {
        None => None,
        Some(value) => value
            .parse::<u16>()
            .map(Some)
            .map_err(|e| format!("invalid HTTP_METRICS_PORT={value:?}: {e}"))?,
    };

    Ok(Opts {
        socket,
        request_timeout,
        discord_url,
        token_decay,
        token_cache_size,
        global_rate_limit,
        disable_http2,
        metrics_port,
    })
}

#[cfg(test)]
mod tests {
    use super::{ListenerTarget, parse_request_timeout_ms, parse_socket_target};

    #[test]
    fn only_bare_ports_select_tcp() {
        for port in ["0", "18081", "65535"] {
            assert!(
                matches!(parse_socket_target(port), ListenerTarget::Tcp(_)),
                "{port} should select TCP"
            );
        }
        for path in [
            "+18081",
            "-18081",
            " /tmp/http.sock",
            "/tmp/http.sock",
            "18o81",
            "65536", // all digits, but out of u16 range
        ] {
            assert!(
                matches!(parse_socket_target(path), ListenerTarget::Unix(_)),
                "{path} should be a Unix socket path"
            );
        }
    }

    #[test]
    fn request_timeout_rejects_zero_and_nonnumeric() {
        assert_eq!(parse_request_timeout_ms("30000"), Ok(30_000));
        for value in ["0", "nope"] {
            assert!(
                parse_request_timeout_ms(value).is_err(),
                "{value} should be rejected"
            );
        }
    }
}
