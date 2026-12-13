//! HTTP proxying with Discord rate-limit coordination.
//!
//! Rate-limit behaviour is split between two layers:
//!
//! * [`twilight_http_ratelimiting::RateLimiter`] owns per-endpoint bucket
//!   scheduling, bucket discovery from response headers, and the proactive
//!   global budget.
//! * The proxy owns the behaviour Twilight cannot express through its public
//!   API: a shared per-token global 429 cooldown and proxy-level
//!   observability.
//!
//! # 429 handling
//!
//! The proxy never retries a 429. The response — status, rate-limit headers
//! and body — is passed straight through to the client, which owns the retry
//! policy. The proxy still records a shared cooldown for global 429s and
//! reports upstream bucket headers to the limiter, so later requests benefit
//! from the rate-limit state learned from a response the client chose not to
//! retry.
//!
//! # Global 429 guarantees
//!
//! When Discord reports a global 429, the token's cooldown is recorded and
//! every subsequent request for that token waits before dispatching. Requests
//! using other tokens are unaffected. Requests that were already in flight
//! when the cooldown was recorded cannot be recalled and may still receive
//! 429; the guarantee is that no request *starts* dispatching while a
//! cooldown recorded beforehand is active.

use http::{
    Method as HttpMethod, Request, Response, StatusCode, header,
    header::{HeaderMap, HeaderName, HeaderValue},
};
use http_body_util::{BodyExt, Full, combinators::BoxBody};
use hyper::body::Incoming;
use hyper_rustls::{HttpsConnector, HttpsConnectorBuilder};
use hyper_util::client::legacy::Client;
use hyper_util::client::legacy::connect::HttpConnector;
use hyper_util::rt::TokioExecutor;
use std::borrow::Cow;
use std::cell::RefCell;
use std::convert::Infallible;
use std::sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
};
use std::time::{Duration, Instant};
use tokio_util::sync::CancellationToken;
use tokio_util::task::TaskTracker;
use twilight_http_ratelimiting::{Endpoint, Method, Permit, RateLimitHeaders};
use url::Url;

use crate::metrics::{self, Metrics, Scope};
use crate::ratelimiter_map::{RatelimiterMap, TokenState};
use crate::route::{endpoint_path, normalize_route_into};

/// Policy cap: headers over an hour would park cooldowns far too long.
const MAX_DURATION_SECS: f64 = 60.0 * 60.0;

/// Missing `retry-after` still records a conservative cooldown.
const DEFAULT_GLOBAL_COOLDOWN: Duration = Duration::from_secs(5);

/// How long to wait for in-flight connections to finish on shutdown.
const SHUTDOWN_GRACE: Duration = Duration::from_secs(20);

thread_local! {
    /// Reused scratch for metric route labels: one allocation per worker
    /// thread instead of one per request. Cleared and refilled before use.
    static ROUTE_SCRATCH: RefCell<String> = RefCell::new(String::with_capacity(128));
}

/// Without a pause a failing listener spins and starves the runtime.
const ACCEPT_RETRY_DELAY: Duration = Duration::from_millis(50);

/// Typed header names avoid re-lowercasing the string on every lookup.
const X_REJECT_ON_RATELIMIT: HeaderName = HeaderName::from_static("x-reject-on-ratelimit");
const X_RATELIMIT_SCOPE: HeaderName = HeaderName::from_static("x-ratelimit-scope");
const X_RATELIMIT_GLOBAL: HeaderName = HeaderName::from_static("x-ratelimit-global");
const X_RATELIMIT_BUCKET: HeaderName = HeaderName::from_static("x-ratelimit-bucket");
const X_RATELIMIT_LIMIT: HeaderName = HeaderName::from_static("x-ratelimit-limit");
const X_RATELIMIT_REMAINING: HeaderName = HeaderName::from_static("x-ratelimit-remaining");
const X_RATELIMIT_RESET_AFTER: HeaderName = HeaderName::from_static("x-ratelimit-reset-after");
const X_REJECTED_BY_PROXY: HeaderName = HeaderName::from_static("x-rejected-by-proxy");

// ---------------------------------------------------------------------------
// Connection serving
// ---------------------------------------------------------------------------

/// A listener that yields streams usable by `handle_connection`.
pub trait Accept {
    type Stream: tokio::io::AsyncRead + tokio::io::AsyncWrite + Send + Sync + Unpin + 'static;
    fn accept(&self) -> impl std::future::Future<Output = std::io::Result<Self::Stream>> + Send;
}

impl Accept for tokio::net::TcpListener {
    type Stream = tokio::net::TcpStream;
    async fn accept(&self) -> std::io::Result<Self::Stream> {
        let (stream, _) = tokio::net::TcpListener::accept(self).await?;
        _ = stream.set_nodelay(true);
        Ok(stream)
    }
}

#[cfg(unix)]
impl Accept for tokio::net::UnixListener {
    type Stream = tokio::net::UnixStream;
    async fn accept(&self) -> std::io::Result<Self::Stream> {
        tokio::net::UnixListener::accept(self)
            .await
            .map(|(stream, _)| stream)
    }
}

async fn accept_with_backoff<L: Accept>(listener: &L) -> L::Stream {
    loop {
        match listener.accept().await {
            Ok(stream) => return stream,
            Err(e) => {
                tracing::warn!(error = %e, "accept failed; retrying");
                tokio::time::sleep(ACCEPT_RETRY_DELAY).await;
            }
        }
    }
}

/// Per-serve shutdown context. A caller passes `(metrics, shutdown, force)`;
/// the two tokens are separate: one ends the accept loop, the other is reserved
/// for a second signal during the drain.
pub struct ServeContext {
    metrics: Metrics,
    shutdown: CancellationToken,
    force: CancellationToken,
}

impl From<(Metrics, CancellationToken, CancellationToken)> for ServeContext {
    fn from((metrics, shutdown, force): (Metrics, CancellationToken, CancellationToken)) -> Self {
        Self {
            metrics,
            shutdown,
            force,
        }
    }
}

/// Serves HTTP connections from any [`Accept`] listener until `shutdown` is
/// cancelled. `force` abandons the drain when a second signal arrives.
pub async fn serve<L: Accept>(
    listener: L,
    ratelimiter_map: Arc<RatelimiterMap>,
    discord_url: Arc<Url>,
    client: UpstreamClient,
    global_rate_limit: Option<u16>,
    ctx: impl Into<ServeContext>,
) -> std::io::Result<()> {
    let ServeContext {
        metrics,
        shutdown,
        force,
    } = ctx.into();
    let tracker = TaskTracker::new();
    // Per-serve, not process-global: a fresh `serve` starts with a clear flag.
    let tearing_down = Arc::new(AtomicBool::new(false));

    loop {
        tokio::select! {
            stream = accept_with_backoff(&listener) => {
                let rm = Arc::clone(&ratelimiter_map);
                let du = Arc::clone(&discord_url);
                let c = client.clone();
                let td = Arc::clone(&tearing_down);
                tracker.spawn(handle_connection(stream, rm, du, c, global_rate_limit, metrics, td));
            }
            _ = shutdown.cancelled() => break,
        }
    }

    graceful_shutdown(tracker, force, tearing_down).await;
    Ok(())
}

/// Stops accepting and waits briefly for in-flight connections to finish.
async fn graceful_shutdown(
    tracker: TaskTracker,
    force: CancellationToken,
    tearing_down: Arc<AtomicBool>,
) {
    tracker.close();
    tracing::info!("shutdown: waiting for {} connection(s)", tracker.len());
    tokio::select! {
        _ = tokio::time::timeout(SHUTDOWN_GRACE, tracker.wait()) => {}
        _ = force.cancelled() => {
            tracing::warn!("Second shutdown signal; abandoning in-flight drain");
        }
    }
    // After the grace window (or a second signal), dropped permits belong to
    // runtime shutdown. Twilight's actor may be gone; completing one can abort.
    tearing_down.store(true, Ordering::Relaxed);
}

async fn handle_connection<S>(
    stream: S,
    ratelimiter_map: Arc<RatelimiterMap>,
    discord_url: Arc<Url>,
    client: UpstreamClient,
    global_rate_limit: Option<u16>,
    metrics: Metrics,
    tearing_down: Arc<AtomicBool>,
) where
    S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Send + Sync + Unpin + 'static,
{
    let service_fn = hyper::service::service_fn(move |request| {
        let ratelimiter_map = Arc::clone(&ratelimiter_map);
        let discord_url = Arc::clone(&discord_url);
        let client = client.clone();
        let tearing_down = Arc::clone(&tearing_down);

        async move {
            // Clone the typed value (refcount bump for long tokens), not the
            // full string. The cache keys on raw bytes so non-UTF-8 credentials
            // keep their own state; the original value is forwarded unchanged.
            let token = request.headers().get(header::AUTHORIZATION).cloned();
            let state = ratelimiter_map
                .get_or_insert(token.as_ref().map(|v| v.as_bytes()), global_rate_limit)
                .await;

            let response = handle_request(
                client,
                state,
                token,
                discord_url,
                request,
                metrics,
                tearing_down,
            )
            .await;
            Ok::<_, Infallible>(response)
        }
    });

    let io = hyper_util::rt::TokioIo::new(stream);

    let mut builder = hyper_util::server::conn::auto::Builder::new(TokioExecutor::new());
    builder
        .http2()
        .max_concurrent_streams(1024)
        .initial_stream_window_size(4 * 1024 * 1024)
        .initial_connection_window_size(16 * 1024 * 1024);
    let _ = builder.serve_connection(io, service_fn).await;
}

/// Serves Prometheus scrapes on a dedicated listener.
///
/// This is a *separate* listener from the proxy, so a scrape request can
/// never be forwarded to Discord and proxy traffic can never be served as
/// metrics.
/// Context for [`serve_metrics`]. Callers pass `(handle, shutdown)`.
#[cfg(feature = "metrics")]
pub struct MetricsContext {
    handle: crate::metrics::MetricsHandle,
    shutdown: CancellationToken,
}

#[cfg(feature = "metrics")]
impl From<(crate::metrics::MetricsHandle, CancellationToken)> for MetricsContext {
    fn from((handle, shutdown): (crate::metrics::MetricsHandle, CancellationToken)) -> Self {
        Self { handle, shutdown }
    }
}

#[cfg(feature = "metrics")]
pub async fn serve_metrics(listener: tokio::net::TcpListener, ctx: impl Into<MetricsContext>) {
    let MetricsContext { handle, shutdown } = ctx.into();
    // The detached listener stops accepting when main cancels the shared token.
    loop {
        let accepted = tokio::select! {
            accepted = listener.accept() => accepted,
            _ = shutdown.cancelled() => break,
        };
        let (stream, _) = match accepted {
            Ok(pair) => pair,
            Err(e) => {
                tracing::warn!(error = %e, "metrics accept failed; retrying");
                tokio::time::sleep(ACCEPT_RETRY_DELAY).await;
                continue;
            }
        };
        tokio::spawn(async move {
            let service = hyper::service::service_fn(move |req: Request<Incoming>| {
                async move {
                    // `Uri::path()` excludes the query string, so cache-busting
                    // params do not change the route.
                    if req.method() != HttpMethod::GET
                        || !matches!(req.uri().path(), "/metrics" | "/")
                    {
                        return Ok::<_, Infallible>(
                            Response::builder()
                                .status(StatusCode::NOT_FOUND)
                                .body(Full::new(bytes::Bytes::new()).boxed())
                                .unwrap(),
                        );
                    }
                    Ok::<_, Infallible>(
                        Response::builder()
                            .status(StatusCode::OK)
                            .header(
                                header::CONTENT_TYPE,
                                "text/plain; version=0.0.4; charset=utf-8",
                            )
                            .body(Full::new(bytes::Bytes::from(handle.render())).boxed())
                            .unwrap(),
                    )
                }
            });
            let io = hyper_util::rt::TokioIo::new(stream);
            let _ = hyper::server::conn::http1::Builder::new()
                .serve_connection(io, service)
                .await;
        });
    }
}

// ---------------------------------------------------------------------------
// Upstream clients
// ---------------------------------------------------------------------------

/// Boxed error type used for upstream exchanges and response bodies.
pub type BoxError = Box<dyn std::error::Error + Send + Sync>;

/// Hyper hides the cause chain; GOAWAY(NO_ERROR) reads as a non-error.
fn upstream_error_reason(e: &BoxError) -> String {
    let mut cur: &(dyn std::error::Error + 'static) = &**e;
    loop {
        if let Some(h) = cur.downcast_ref::<h2::Error>().filter(|h| h.is_go_away()) {
            return format!(
                "GOAWAY({:?}, remote={})",
                h.reason().unwrap_or(h2::Reason::NO_ERROR),
                h.is_remote()
            );
        }
        match cur.source() {
            Some(src) => cur = src,
            None => return e.to_string(),
        }
    }
}

/// The pooled hyper client used for upstream Discord requests, together with
/// the per-request timeout applied to each upstream exchange.
#[derive(Clone)]
pub struct UpstreamClient {
    inner: Client<HttpsConnector<HttpConnector>, Incoming>,
    request_timeout: Duration,
}

/// `request_timeout` keeps a hung upstream from holding a permit forever.
pub fn build_client(request_timeout: Duration, disable_http2: bool) -> UpstreamClient {
    let mut http = HttpConnector::new();
    // TCP_NODELAY avoids the Nagle delay on small headers.
    http.set_nodelay(true);
    // `enforce_http(false)` lets TLS-wrapped streams keep their https URI.
    http.enforce_http(false);

    // Required: tests point the upstream at plain http:// mocks.
    let https = if disable_http2 {
        HttpsConnectorBuilder::new()
            .with_webpki_roots()
            .https_or_http()
            .enable_http1()
            .wrap_connector(http)
    } else {
        HttpsConnectorBuilder::new()
            .with_webpki_roots()
            .https_or_http()
            .enable_http1()
            .enable_http2()
            .wrap_connector(http)
    };

    UpstreamClient {
        inner: Client::builder(TokioExecutor::new()).build(https),
        request_timeout,
    }
}

/// The body streams through unbuffered; memory stays bounded by backpressure.
fn build_upstream_request(
    method: &HttpMethod,
    uri: http::Uri,
    token: Option<&http::HeaderValue>,
    headers: &http::HeaderMap,
    body: Incoming,
) -> Result<Request<Incoming>, http::Error> {
    let mut req = Request::new(body);
    *req.method_mut() = method.clone();
    // The absolute URI gives the legacy client the authority it needs to
    // derive the pool key and inject `Host`.
    *req.uri_mut() = uri;
    // Reserve the known upper bound to avoid repeated reallocation.
    let header_count = headers.len() + usize::from(token.is_some());
    req.headers_mut().reserve(header_count + 1);

    if let Some(t) = token {
        req.headers_mut().append(header::AUTHORIZATION, t.clone());
    }
    // The client injects Host from the URI, so inbound Host is not forwarded.
    let tokens = connection_tokens(headers);
    for (k, v) in headers.iter() {
        if should_forward(k.as_str(), &tokens, is_hop_by_hop_request) {
            req.headers_mut().append(k, v.clone());
        }
    }
    Ok(req)
}

// ---------------------------------------------------------------------------
// Request handling
// ---------------------------------------------------------------------------

/// Client opt-in to fail-fast behaviour while a global cooldown is active.
fn wants_reject_on_ratelimit(headers: &http::HeaderMap) -> bool {
    // Raw-byte comparison excludes non-UTF-8 values from opting in.
    headers
        .get(&X_REJECT_ON_RATELIMIT)
        .is_some_and(|v| v.as_bytes().eq_ignore_ascii_case(b"true"))
}

#[allow(clippy::too_many_arguments)]
async fn handle_request(
    client: UpstreamClient,
    state: Arc<TokenState>,
    token: Option<http::HeaderValue>,
    discord_url: Arc<Url>,
    request: Request<Incoming>,
    metrics: Metrics,
    tearing_down: Arc<AtomicBool>,
) -> Response<BoxBody<bytes::Bytes, BoxError>> {
    metrics.in_flight_inc();
    let _in_flight = InFlightGuard { metrics };

    let (parts, body) = request.into_parts();

    let path = parts.uri.path();
    let route = endpoint_path(path);
    // Resolve the normalised route through the thread-local scratch
    // borrowed, so the common already-registered case allocates nothing.
    let route_counters = metrics
        .enabled()
        .then(|| {
            ROUTE_SCRATCH.with(|scratch| {
                let mut scratch = scratch.borrow_mut();
                scratch.clear();
                normalize_route_into(&mut scratch, route);
                metrics.resolve(&scratch)
            })
        })
        .flatten();

    let tw_method = match parts.method {
        HttpMethod::DELETE => Method::Delete,
        HttpMethod::GET => Method::Get,
        HttpMethod::PATCH => Method::Patch,
        HttpMethod::POST => Method::Post,
        HttpMethod::PUT => Method::Put,
        _ => {
            // Count rejected methods consistently with the 405 counter and
            // in-flight gauge.
            if let Some(c) = route_counters.as_deref() {
                metrics.incoming_request(&parts.method, c);
            }
            let _duration =
                RequestDurationGuard::new(metrics, &parts.method, route_counters.as_deref());
            return proxy_error(
                metrics,
                StatusCode::METHOD_NOT_ALLOWED,
                "invalid_method",
                "invalid method",
                None,
            );
        }
    };

    let _duration = RequestDurationGuard::new(metrics, &parts.method, route_counters.as_deref());

    let query = parts.uri.query();
    if let Some(c) = route_counters.as_deref() {
        metrics.incoming_request(&parts.method, c);
    }

    let headers = parts.headers;

    // Opt-in callers get an immediate 429 instead of waiting out a cooldown.
    let reject_on_ratelimit = wants_reject_on_ratelimit(&headers);

    // This metric includes the cooldown, usually the dominant component.
    let wait_start = metrics.enabled().then(Instant::now);

    let endpoint = Endpoint {
        method: tw_method,
        path: route.to_owned(),
    };

    let permit = if reject_on_ratelimit {
        // The cooldown lives outside twilight; check it before acquiring.
        if let Some(remaining) = state.cooldown_remaining() {
            metrics.local_error("ratelimit_rejected");
            return rate_limit_response(remaining, "global");
        }
        // Twilight checks the predicate before queueing; `None` means no
        // endpoint permits remain.
        let maybe = state
            .limiter
            .acquire_if(endpoint, |bucket| bucket.is_none_or(|b| b.remaining > 0))
            .await;
        match maybe {
            Some(permit) => {
                // A cooldown recorded while queued must still block dispatch.
                if let Some(remaining) = state.cooldown_remaining() {
                    permit.complete(None);
                    metrics.local_error("ratelimit_rejected");
                    return rate_limit_response(remaining, "global");
                }
                permit
            }
            None => {
                metrics.local_error("ratelimit_rejected");
                return rate_limit_response(Duration::from_secs(1), "user");
            }
        }
    } else {
        state.wait_for_cooldown().await;
        let permit = state.limiter.acquire(endpoint).await;
        // A cooldown may be recorded while waiting for the permit.
        if state.cooldown_remaining().is_some() {
            state.wait_for_cooldown().await;
        }
        permit
    };
    let mut permit_guard = PermitGuard(Some(permit), tearing_down);
    if let Some(start) = wait_start {
        metrics.ratelimit_wait(&parts.method, start.elapsed());
    }

    let upstream_start = metrics.enabled().then(Instant::now);
    // Unlike the inbound gauge, this counts only dispatched requests.
    metrics.upstream_in_flight_inc();
    let _upstream_guard = UpstreamInFlightGuard { metrics };
    // All failure modes take the same 502 path.
    let request = build_uri(&discord_url, path, query)
        .map_err(|e| Box::new(e) as BoxError)
        .and_then(|uri| {
            build_upstream_request(&parts.method, uri, token.as_ref(), &headers, body)
                .map_err(|e| Box::new(e) as BoxError)
        });
    let send_result = match request {
        Ok(req) => {
            match tokio::time::timeout(client.request_timeout, client.inner.request(req)).await {
                Ok(result) => result.map_err(|e| Box::new(e) as BoxError),
                Err(e) => Err(Box::new(e) as BoxError),
            }
        }
        Err(e) => Err(e),
    };

    match send_result {
        Ok(resp) => {
            if let (Some(c), Some(start)) = (route_counters.as_deref(), upstream_start) {
                metrics.upstream_duration(&parts.method, c, start.elapsed());
            }
            let status = resp.status();
            if let Some(c) = route_counters.as_deref() {
                metrics.upstream_response(&parts.method, c, status.as_u16());
            }

            // Read headers first: dropping the body forfeits the pooled
            // connection.
            let is_429 = status == StatusCode::TOO_MANY_REQUESTS;
            let parsed = parse_rate_limit_response(resp.headers(), is_429);
            if is_429 {
                if let Some(c) = route_counters.as_deref() {
                    metrics.response_429(&parts.method, parsed.scope, c);
                }
                if parsed.scope.is_global() {
                    state.record_global_cooldown(
                        parsed.retry_after.unwrap_or(DEFAULT_GLOBAL_COOLDOWN),
                    );
                }
            }
            // Report bucket headers so later requests share learned state.
            if let Some(p) = permit_guard.0.take() {
                p.complete(parsed.bucket_headers);
            }
            build_upstream_response(resp)
        }
        Err(e) => {
            // A dropped permit refunds the budget and bursts the queue;
            // `complete(None)` spends the slot instead.
            if let Some(p) = permit_guard.0.take() {
                p.complete(None);
            }
            let reason = upstream_error_reason(&e);
            tracing::warn!(error = %reason, "upstream request failed");
            proxy_error(
                metrics,
                StatusCode::BAD_GATEWAY,
                "upstream_transport",
                format!("upstream error: {e}"),
                Some("0"),
            )
        }
    }
}

// ---------------------------------------------------------------------------
// Rate-limit response parsing
// ---------------------------------------------------------------------------

/// Defensively parsed rate-limit information from upstream response headers.
struct ParsedRateLimit {
    /// Drives both the cooldown decision and the metric label.
    scope: Scope,
    /// Present only when all four bucket headers parse.
    bucket_headers: Option<RateLimitHeaders>,
    retry_after: Option<Duration>,
}

fn parse_rate_limit_response(headers: &http::HeaderMap, is_429: bool) -> ParsedRateLimit {
    // On success these fields are unused; skip the flag scan and float parse.
    let (scope, retry_after) = if is_429 {
        let scope = Scope::from_header(
            headers
                .get(&X_RATELIMIT_SCOPE)
                .and_then(|v| v.to_str().ok()),
        );
        // Either the scope header or the global flag marks a 429 as global.
        let global = headers
            .get(&X_RATELIMIT_GLOBAL)
            .and_then(|v| v.to_str().ok())
            .is_some_and(|v| {
                let v = v.trim();
                v.eq_ignore_ascii_case("true") || v == "1"
            });
        let scope = if global { Scope::Global } else { scope };
        let retry_after = parse_duration_secs(headers.get(header::RETRY_AFTER));
        (scope, retry_after)
    } else {
        (Scope::User, None)
    };

    let bucket = headers
        .get(&X_RATELIMIT_BUCKET)
        .map(|v| v.as_bytes().to_vec());
    let limit = parse_u16(headers.get(&X_RATELIMIT_LIMIT));
    let remaining = parse_u16(headers.get(&X_RATELIMIT_REMAINING));
    let reset_after = parse_duration_secs(headers.get(&X_RATELIMIT_RESET_AFTER));

    let bucket_headers = match (bucket, limit, remaining, reset_after) {
        (Some(bucket), Some(limit), Some(remaining), Some(reset_after)) => Some(RateLimitHeaders {
            bucket,
            limit,
            remaining,
            reset_at: Instant::now() + reset_after,
        }),
        _ => None,
    };

    ParsedRateLimit {
        scope,
        bucket_headers,
        retry_after,
    }
}

fn parse_u16(value: Option<&http::HeaderValue>) -> Option<u16> {
    let v = value?;
    // Accept `5.0` so a decimal integer does not drop the bucket.
    let s = v.to_str().ok()?;
    s.parse::<u16>()
        .ok()
        .or_else(|| s.split_once('.').and_then(|(whole, _)| whole.parse().ok()))
}

/// Returns `None` rather than panicking or inventing a default.
fn parse_duration_secs(value: Option<&http::HeaderValue>) -> Option<Duration> {
    let v = value?;
    let secs: f64 = v.to_str().ok()?.parse().ok()?;
    // The range check also rejects NaN and infinities.
    if !(0.0..=MAX_DURATION_SECS).contains(&secs) {
        return None;
    }
    // Panic-safety does not depend on the policy cap above.
    Duration::try_from_secs_f64(secs).ok()
}

// ---------------------------------------------------------------------------
// HTTP correctness
// ---------------------------------------------------------------------------

/// Upstream `Uri` from the base's scheme/authority plus the inbound path
/// (base adds only origin and an optional mount prefix; inbound parts are
/// already-validated `Uri` parts, copied verbatim, `%XX` included).
fn build_uri(base: &Url, path: &str, query: Option<&str>) -> Result<http::Uri, http::Error> {
    let trimmed = path.trim_start_matches('/');
    let mount = base.path().trim_end_matches('/');
    let composed: Cow<'_, str> = if mount.is_empty() && path.len() == trimmed.len() + 1 {
        Cow::Borrowed(path)
    } else {
        let mut s = String::with_capacity(mount.len() + trimmed.len() + 1);
        s.push_str(mount);
        s.push('/');
        s.push_str(trimmed);
        Cow::Owned(s)
    };
    let path_and_query: Cow<'_, str> = match query {
        None => composed,
        Some(q) => Cow::Owned(match composed {
            Cow::Borrowed(b) => format!("{b}?{q}"),
            Cow::Owned(mut s) => {
                s.push('?');
                s.push_str(q);
                s
            }
        }),
    };

    http::Uri::builder()
        .scheme(base.scheme())
        .authority(base.authority())
        .path_and_query(path_and_query.as_ref())
        .build()
}

/// Request headers that must not be forwarded upstream: hop-by-hop headers,
/// `Host` and `Authorization` (set explicitly from the parsed token), and
/// `Content-Length` (hyper re-derives it from the body's size hint).
fn is_hop_by_hop_request(name: &str) -> bool {
    matches!(
        name,
        "host"
            | "authorization"
            | "connection"
            | "keep-alive"
            | "proxy-connection"
            | "proxy-authorization"
            | "proxy-authenticate"
            | "te"
            | "trailer"
            | "trailers"
            | "transfer-encoding"
            | "upgrade"
            | "content-length"
    )
}

/// Response headers that must not be forwarded to the client: hop-by-hop
/// headers, `Host`, `Content-Length` (hyper computes it from the body), and
/// HTTP/3 advertisements. `Trailer` is exempt: hyper's h1 encoder needs that
/// declaration to emit trailers. The `Trailers` connection token stays
/// stripped.
fn is_hop_by_hop_response(name: &str) -> bool {
    (is_hop_by_hop_request(name) && name != "trailer") || name == "alt-svc"
}

/// RFC 9110 §7.6.1: headers named in `Connection` must not be forwarded.
fn connection_tokens(headers: &http::HeaderMap) -> Vec<&str> {
    let all = headers.get_all(header::CONNECTION);
    let mut out = Vec::with_capacity(all.iter().count().saturating_mul(2));
    for v in all.iter() {
        let Ok(s) = v.to_str() else { continue };
        for token in s.split(',').map(str::trim) {
            if !token.is_empty() {
                out.push(token);
            }
        }
    }
    out
}

/// Shared by both paths so the `Connection`-token rule cannot drift.
fn should_forward(name: &str, tokens: &[&str], is_hop: fn(&str) -> bool) -> bool {
    !is_hop(name) && !tokens.iter().any(|token| token.eq_ignore_ascii_case(name))
}

/// Builds the client response from an upstream response, preserving status,
/// body, and safe headers.
fn build_upstream_response(resp: Response<Incoming>) -> Response<BoxBody<bytes::Bytes, BoxError>> {
    let (mut parts, body) = resp.into_parts();
    let tokens = connection_tokens(&parts.headers);
    // Few headers are dropped, so inline slots avoid a Vec allocation.
    let mut inline: [Option<HeaderName>; 4] = [None, None, None, None];
    let mut spilled: Vec<HeaderName> = Vec::new();
    let mut n = 0;
    for (k, _) in parts.headers.iter() {
        if !should_forward(k.as_str(), &tokens, is_hop_by_hop_response) {
            if n < inline.len() {
                inline[n] = Some(k.clone());
            } else {
                spilled.push(k.clone());
            }
            n += 1;
        }
    }
    drop(tokens);
    for name in inline.into_iter().flatten().chain(spilled) {
        parts.headers.remove(name);
    }

    // Post-header errors surface on the downstream connection, not the status.
    let body = body.map_err(|e| Box::new(e) as BoxError).boxed();
    Response::from_parts(parts, body)
}

fn full_body(bytes: bytes::Bytes) -> BoxBody<bytes::Bytes, BoxError> {
    Full::new(bytes).map_err(|e: Infallible| match e {}).boxed()
}

fn proxy_error(
    metrics: Metrics,
    status: StatusCode,
    reason: &'static str,
    msg: impl Into<bytes::Bytes>,
    retry_after: Option<&str>,
) -> Response<BoxBody<bytes::Bytes, BoxError>> {
    metrics.local_error(reason);
    // Lets clients tell a transport hiccup from a real upstream 502.
    let mut builder = Response::builder()
        .status(status)
        .header("x-proxy-error", reason);
    if let Some(v) = retry_after {
        builder = builder.header(header::RETRY_AFTER, v);
    }
    builder.body(full_body(msg.into())).unwrap()
}

/// A dropped permit refunds the budget and bursts the queue; spend it instead.
/// The per-serve flag suppresses `complete` once the drain has ended.
struct PermitGuard(Option<Permit>, Arc<AtomicBool>);

impl Drop for PermitGuard {
    fn drop(&mut self) {
        if let Some(permit) = self.0.take()
            && !self.1.load(Ordering::Relaxed)
        {
            // During teardown `complete` can assert on a closed channel and
            // abort; refunding is safe once serve() is returning.
            permit.complete(None);
        }
    }
}

/// A synthetic 429 flagged so logs distinguish it from an upstream 429.
fn rate_limit_response(
    retry_after: Duration,
    scope: &'static str,
) -> Response<BoxBody<bytes::Bytes, BoxError>> {
    use std::fmt::Write as _;

    let secs = retry_after.as_secs_f64().ceil().max(1.0) as u64;
    let global = scope == "global";

    // Pre-sized static headers avoid re-parsing on this path.
    let mut headers = HeaderMap::with_capacity(4);
    headers.insert(header::RETRY_AFTER, HeaderValue::from(secs));
    headers.insert(&X_RATELIMIT_SCOPE, HeaderValue::from_static(scope));
    headers.insert(&X_REJECTED_BY_PROXY, HeaderValue::from_static("true"));
    if global {
        headers.insert(&X_RATELIMIT_GLOBAL, HeaderValue::from_static("true"));
    }

    // One allocation covers every possible `secs` value.
    let mut body = String::with_capacity(96);
    let _ = write!(
        body,
        "{{\"message\":\"rate limited (reject-on-ratelimit)\",\"retry_after\":{secs},\"global\":{global}}}"
    );

    let mut response = Response::new(full_body(bytes::Bytes::from(body)));
    *response.status_mut() = StatusCode::TOO_MANY_REQUESTS;
    *response.headers_mut() = headers;
    response
}

// ---------------------------------------------------------------------------
// Metrics guards
// ---------------------------------------------------------------------------

/// Tracks in-flight requests; decrements on every exit path.
struct InFlightGuard {
    metrics: Metrics,
}

impl Drop for InFlightGuard {
    fn drop(&mut self) {
        self.metrics.in_flight_dec();
    }
}

/// Tracks requests actually sent upstream; decrements on every exit path.
struct UpstreamInFlightGuard {
    metrics: Metrics,
}

impl Drop for UpstreamInFlightGuard {
    fn drop(&mut self) {
        self.metrics.upstream_in_flight_dec();
    }
}

/// Records total request duration on every exit path.
struct RequestDurationGuard<'a> {
    metrics: Metrics,
    method: &'a HttpMethod,
    route: Option<&'a metrics::RouteCounters>,
    start: Option<Instant>,
}

impl<'a> RequestDurationGuard<'a> {
    fn new(
        metrics: Metrics,
        method: &'a HttpMethod,
        route: Option<&'a metrics::RouteCounters>,
    ) -> Self {
        Self {
            metrics,
            method,
            route,
            start: route.map(|_| Instant::now()),
        }
    }
}

impl Drop for RequestDurationGuard<'_> {
    fn drop(&mut self) {
        if let (Some(start), Some(route)) = (self.start, self.route) {
            self.metrics
                .request_duration(self.method, route, start.elapsed());
        }
    }
}

// ---------------------------------------------------------------------------
// Shutdown
// ---------------------------------------------------------------------------

/// Not an `async fn`: tokio registers signal listeners when `signal()` is
/// called, not when the future is polled, so a signal cannot be lost before
/// main polls. The caller must create and pin it early (before any bind).
pub fn shutdown_signal() -> impl std::future::Future<Output = ()> {
    #[cfg(windows)]
    {
        async {
            tokio::signal::ctrl_c()
                .await
                .expect("failed to install CTRL+C signal handler")
        }
    }
    #[cfg(unix)]
    {
        use tokio::signal::unix::{SignalKind, signal};
        let mut sigint = signal(SignalKind::interrupt()).expect("failed to install SIGINT handler");
        let mut sigterm =
            signal(SignalKind::terminate()).expect("failed to install SIGTERM handler");
        // SIGHUP: graceful shutdown rather than the default immediate kill.
        let mut sighup = signal(SignalKind::hangup()).expect("failed to install SIGHUP handler");
        async move {
            tokio::select! {
                _ = sigint.recv() => {},
                _ = sigterm.recv() => {},
                _ = sighup.recv() => {},
            }
        }
    }
}

#[cfg(test)]
mod tests {
    #[cfg(feature = "metrics")]
    use super::serve_metrics;
    use super::{
        MAX_DURATION_SECS, Metrics, RatelimiterMap, RequestDurationGuard, Scope, build_client,
        build_uri, connection_tokens, header, is_hop_by_hop_request, is_hop_by_hop_response,
        parse_duration_secs, parse_rate_limit_response, serve, should_forward,
        wants_reject_on_ratelimit,
    };
    use http::header::{HeaderMap, HeaderName, HeaderValue};
    use std::sync::Arc;
    use std::time::{Duration, Instant};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::{TcpListener, TcpStream};
    use tokio_util::sync::CancellationToken;
    use url::Url;

    #[test]
    fn duration_guard_skips_clock_without_route_counters() {
        // No route counters means instrumentation is off; the guard must
        // not read the clock.
        let off = RequestDurationGuard::new(Metrics::new(), &http::Method::GET, None);
        assert!(off.start.is_none());
        drop(off);
    }

    fn headers(pairs: &[(&str, &str)]) -> HeaderMap {
        let mut map = HeaderMap::new();
        for (k, v) in pairs {
            map.insert(
                HeaderName::from_bytes(k.as_bytes()).unwrap(),
                HeaderValue::from_str(v).unwrap(),
            );
        }
        map
    }

    #[test]
    fn build_uri_merges_base_mount_and_upstream_path() {
        // The client sends the full upstream path; the base contributes
        // only origin and optional mount prefix.
        let cases: &[(&str, &str, Option<&str>, &str)] = &[
            (
                "https://discord.com",
                "/api/v10/channels/123/messages",
                Some("limit=10"),
                "https://discord.com/api/v10/channels/123/messages?limit=10",
            ),
            (
                "https://discord.com",
                "/api/v10/channels/123/messages",
                None,
                "https://discord.com/api/v10/channels/123/messages",
            ),
            (
                "https://discord.com/",
                "api/v10/foo",
                None,
                "https://discord.com/api/v10/foo",
            ),
            (
                "https://example.com",
                "api/v10/foo",
                None,
                "https://example.com/api/v10/foo",
            ),
            // A custom mount prefix is preserved.
            (
                "https://example.com/proxy/v1",
                "/api/v10/foo",
                None,
                "https://example.com/proxy/v1/api/v10/foo",
            ),
            // Pre-encoded emoji must survive verbatim.
            (
                "https://discord.com",
                "/api/v10/channels/1/messages/2/reactions/%F0%9F%98%80/@me",
                Some("a=1"),
                "https://discord.com/api/v10/channels/1/messages/2/reactions/%F0%9F%98%80/@me?a=1",
            ),
            // Userinfo in the base authority is preserved by `http::Uri`.
            (
                "https://user:pass@discord.com",
                "/api/v10/foo",
                None,
                "https://user:pass@discord.com/api/v10/foo",
            ),
            // A fragment on the base is dropped, never sent upstream.
            (
                "https://discord.com/#frag",
                "/api/v10/foo",
                None,
                "https://discord.com/api/v10/foo",
            ),
        ];
        for &(base, path, query, expected) in cases {
            let base = Url::parse(base).unwrap();
            assert_eq!(build_uri(&base, path, query).unwrap().to_string(), expected);
        }
    }

    #[test]
    fn reject_on_ratelimit_parsing() {
        let name = HeaderName::from_static("x-reject-on-ratelimit");
        let mut map = HeaderMap::new();
        assert!(!wants_reject_on_ratelimit(&map));
        map.insert(&name, HeaderValue::from_static("true"));
        assert!(wants_reject_on_ratelimit(&map));
        map.insert(&name, HeaderValue::from_static("TRUE"));
        assert!(wants_reject_on_ratelimit(&map));
        map.insert(&name, HeaderValue::from_static("yes"));
        assert!(!wants_reject_on_ratelimit(&map));
        map.insert(&name, HeaderValue::from_bytes(b"\xff").unwrap());
        assert!(!wants_reject_on_ratelimit(&map));
    }

    #[test]
    fn parse_rate_limit_headers() {
        // Complete bucket headers.
        let map = headers(&[
            ("x-ratelimit-bucket", "bucket-1"),
            ("x-ratelimit-limit", "5"),
            ("x-ratelimit-remaining", "3"),
            ("x-ratelimit-reset-after", "1.5"),
            ("x-ratelimit-scope", "user"),
        ]);
        let parsed = parse_rate_limit_response(&map, true);
        let bucket = parsed
            .bucket_headers
            .clone()
            .expect("bucket headers should parse");
        assert_eq!(bucket.bucket, b"bucket-1");
        assert_eq!(bucket.limit, 5);
        assert_eq!(bucket.remaining, 3);
        let reset_in = bucket.reset_at.saturating_duration_since(Instant::now());
        assert!(reset_in >= Duration::from_millis(1400));
        assert!(reset_in <= Duration::from_millis(1500));
        assert_eq!(parsed.scope, Scope::User);
        assert!(!parsed.scope.is_global());

        // Decimal integers still parse.
        let map = headers(&[
            ("x-ratelimit-bucket", "b"),
            ("x-ratelimit-limit", "5.0"),
            ("x-ratelimit-remaining", "3"),
            ("x-ratelimit-reset-after", "1"),
        ]);
        // Bucket state is learned from every response, even non-429 ones.
        let parsed = parse_rate_limit_response(&map, false);
        let bucket = parsed.bucket_headers.expect("bucket headers parse");
        assert_eq!(bucket.limit, 5);
        assert_eq!(bucket.remaining, 3);

        // A malformed field prevents bucket state reporting, even when
        // other headers parse.
        let map = headers(&[
            ("x-ratelimit-bucket", "bucket-1"),
            ("x-ratelimit-limit", "not-a-number"),
            ("x-ratelimit-remaining", "3"),
            ("x-ratelimit-reset-after", "1.5"),
        ]);
        let parsed = parse_rate_limit_response(&map, false);
        assert!(parsed.bucket_headers.is_none());
    }

    #[test]
    fn parse_scope_and_global_detection() {
        // Explicit scope header on a 429.
        let map = headers(&[("x-ratelimit-scope", "global"), ("retry-after", "2")]);
        let parsed = parse_rate_limit_response(&map, true);
        assert!(parsed.scope.is_global());
        assert_eq!(parsed.scope, Scope::Global);
        assert_eq!(parsed.retry_after, Some(Duration::from_secs(2)));

        // A 429 with the global flag and no scope header is still global.
        for flag in ["true", "1"] {
            let map = headers(&[("x-ratelimit-global", flag), ("retry-after", "1")]);
            let parsed = parse_rate_limit_response(&map, true);
            assert!(parsed.scope.is_global(), "{flag} should mark a global 429");
            assert_eq!(parsed.scope, Scope::Global);
        }

        // A whitespace-padded scope is trimmed before classification.
        let map = headers(&[("x-ratelimit-scope", " global "), ("retry-after", "2")]);
        let parsed = parse_rate_limit_response(&map, true);
        assert!(
            parsed.scope.is_global(),
            "padded global scope must be trimmed"
        );
        assert_eq!(parsed.scope, Scope::Global);

        // No scope and no flag; Discord's documented default is user.
        let map = headers(&[("x-ratelimit-bucket", "b")]);
        let parsed = parse_rate_limit_response(&map, true);
        assert!(!parsed.scope.is_global());
        assert_eq!(parsed.scope, Scope::User);

        // A global 429 passed through still records cooldown and bucket
        // headers.
        let map = headers(&[
            ("x-ratelimit-scope", "global"),
            ("retry-after", "0.25"),
            ("x-ratelimit-bucket", "b"),
            ("x-ratelimit-limit", "1"),
            ("x-ratelimit-remaining", "0"),
            ("x-ratelimit-reset-after", "0.25"),
        ]);
        let parsed = parse_rate_limit_response(&map, true);
        assert!(parsed.scope.is_global());
        assert_eq!(parsed.retry_after, Some(Duration::from_millis(250)));
        assert!(parsed.bucket_headers.is_some());

        // A 503 carrying Retry-After and a global flag is not a 429.
        let map = headers(&[
            ("retry-after", "2"),
            ("x-ratelimit-global", "true"),
            ("x-ratelimit-scope", "global"),
            ("x-ratelimit-bucket", "b"),
            ("x-ratelimit-limit", "5"),
            ("x-ratelimit-remaining", "4"),
            ("x-ratelimit-reset-after", "1.5"),
        ]);
        let parsed = parse_rate_limit_response(&map, false);
        assert!(parsed.retry_after.is_none());
        assert_eq!(parsed.scope, Scope::User);
        assert!(!parsed.scope.is_global());
        assert!(
            parsed.bucket_headers.is_some(),
            "bucket state is still parsed"
        );
    }

    #[test]
    fn connection_named_headers_are_not_forwarded() {
        let mut map = HeaderMap::new();
        // Duplicated Connection values, mixed-case and padded tokens.
        map.append(
            header::CONNECTION,
            HeaderValue::from_static("X-Internal, x-OTHER"),
        );
        map.append(
            header::CONNECTION,
            HeaderValue::from_static("  mixed-Case , , third-token "),
        );
        // Non-UTF-8 values are skipped in their entirety.
        map.append(
            header::CONNECTION,
            HeaderValue::from_bytes(b"bad-token, \xff").unwrap(),
        );
        for name in [
            "x-internal",
            "x-other",
            "mixed-case",
            "third-token",
            "bad-token",
        ] {
            map.insert(HeaderName::from_static(name), HeaderValue::from_static("v"));
        }
        // Duplicate headers survive the filter.
        map.append(
            HeaderName::from_static("x-safe"),
            HeaderValue::from_static("one"),
        );
        map.append(
            HeaderName::from_static("x-safe"),
            HeaderValue::from_static("two"),
        );

        let tokens = connection_tokens(&map);
        assert_eq!(
            tokens,
            ["X-Internal", "x-OTHER", "mixed-Case", "third-token"]
        );

        for (is_hop, is_response) in [
            (is_hop_by_hop_request as fn(&str) -> bool, false),
            (is_hop_by_hop_response, true),
        ] {
            // Connection-named headers are stripped case-insensitively.
            for name in ["x-internal", "x-other", "mixed-case", "third-token"] {
                assert!(!should_forward(name, &tokens, is_hop), "{name}");
            }
            // The skipped non-UTF-8 value's tokens are not honoured.
            assert!(should_forward("bad-token", &tokens, is_hop));
            // Standard hop-by-hop set.
            for name in [
                "connection",
                "authorization",
                "content-length",
                "transfer-encoding",
            ] {
                assert!(!should_forward(name, &tokens, is_hop), "{name}");
            }
            // alt-svc is response-only; trailer must be kept on responses
            // for h1 trailers.
            assert_eq!(should_forward("alt-svc", &tokens, is_hop), !is_response);
            assert_eq!(should_forward("trailer", &tokens, is_hop), is_response);
            // The Connection-style token and Content-Length stay stripped.
            assert!(!should_forward("trailers", &tokens, is_hop));
            assert!(!should_forward("content-length", &tokens, is_hop));

            // Unrelated headers survive with all duplicate values.
            assert!(should_forward("x-safe", &tokens, is_hop));
            let safe: Vec<_> = map
                .iter()
                .filter(|(k, _)| should_forward(k.as_str(), &tokens, is_hop))
                .filter(|(k, _)| k.as_str() == "x-safe")
                .map(|(_, v)| v.clone())
                .collect();
            assert_eq!(
                safe,
                [
                    HeaderValue::from_static("one"),
                    HeaderValue::from_static("two")
                ]
            );
        }
    }

    #[tokio::test]
    async fn h1_client_receives_trailer_header_and_trailers() {
        // hyper's h1 server emits trailers only when the client sends
        // `TE: trailers` and the response declares `Trailer`.
        let upstream = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let upstream_addr = upstream.local_addr().unwrap();
        tokio::spawn(async move {
            loop {
                let Ok((mut stream, _)) = upstream.accept().await else {
                    continue;
                };
                tokio::spawn(async move {
                    let mut buf = [0u8; 1024];
                    let _ = stream.read(&mut buf).await;
                    let _ = stream
                        .write_all(
                            b"HTTP/1.1 200 OK\r\nTrailer: x-checksum\r\nTransfer-Encoding: chunked\r\n\r\n12\r\nbody-with-trailers\r\n0\r\nx-checksum: abc123\r\n\r\n",
                        )
                        .await;
                });
            }
        });

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let du = Arc::new(Url::parse(&format!("http://{upstream_addr}")).unwrap());
        tokio::spawn(serve(
            listener,
            Arc::new(RatelimiterMap::new(
                Duration::from_secs(3600),
                None,
                Metrics::new(),
            )),
            du,
            build_client(Duration::from_secs(5), false),
            None,
            (
                Metrics::new(),
                CancellationToken::new(),
                CancellationToken::new(),
            ),
        ));

        let mut stream = TcpStream::connect(("127.0.0.1", port)).await.unwrap();
        stream
            .write_all(
                b"GET /api/v10/trailers HTTP/1.1\r\nHost: localhost\r\nAuthorization: Bot t\r\nTE: trailers\r\nConnection: close\r\n\r\n",
            )
            .await
            .unwrap();

        // Read until the trailer field arrives.
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        let mut buf = Vec::new();
        while !buf.windows(6).any(|w| w == b"abc123") {
            let n = tokio::time::timeout_at(deadline, stream.read_buf(&mut buf))
                .await
                .expect("proxy response timed out")
                .unwrap();
            assert_ne!(
                n,
                0,
                "connection closed before trailers arrived: {}",
                String::from_utf8_lossy(&buf)
            );
        }
        let text = String::from_utf8_lossy(&buf).to_ascii_lowercase();
        assert!(text.contains("trailer: x-checksum"), "response: {text}");
        assert!(text.contains("x-checksum: abc123"), "response: {text}");
    }

    #[test]
    fn scope_label_is_clamped_for_metrics() {
        // Real values pass through normalised to lowercase.
        for scope in ["global", "user", "shared", "GLOBAL", "Shared"] {
            let map = headers(&[("x-ratelimit-scope", scope)]);
            let parsed = parse_rate_limit_response(&map, true);
            assert_eq!(
                parsed.scope,
                Scope::from_header(Some(scope)),
                "known scope {scope} should pass through"
            );
        }

        // Anything else collapses to a bounded `unknown` label.
        for scope in ["bogus", "global-ish", "12345", "", "global,nope"] {
            let map = headers(&[("x-ratelimit-scope", scope)]);
            let parsed = parse_rate_limit_response(&map, true);
            assert_eq!(
                parsed.scope,
                Scope::Unknown,
                "unknown scope {scope:?} should clamp"
            );
        }

        // An absent header keeps Discord's documented default.
        let empty = HeaderMap::new();
        let parsed = parse_rate_limit_response(&empty, true);
        assert_eq!(parsed.scope, Scope::User);

        // Clamping only affects the metric label; global scope still
        // drives global-429 behaviour.
        let map = headers(&[("x-ratelimit-scope", "global")]);
        let parsed = parse_rate_limit_response(&map, true);
        assert!(parsed.scope.is_global());
    }

    #[test]
    fn parse_duration_bounds() {
        for value in ["NaN", "inf", "-1", "1e30", "99999999999"] {
            let map = headers(&[("retry-after", value)]);
            let parsed = parse_rate_limit_response(&map, true);
            assert!(parsed.retry_after.is_none(), "{value} should be rejected");
        }

        let absurd = HeaderValue::from_str(&format!("{MAX_DURATION_SECS}")).unwrap();
        let absurd = absurd.to_str().unwrap().parse::<f64>().unwrap() + 1.0;
        let v = HeaderValue::from_str(&absurd.to_string()).unwrap();
        assert_eq!(parse_duration_secs(Some(&v)), None);

        let at_bound = HeaderValue::from_str(&format!("{MAX_DURATION_SECS}")).unwrap();
        assert_eq!(
            parse_duration_secs(Some(&at_bound)),
            Some(Duration::from_secs_f64(MAX_DURATION_SECS))
        );

        let map = headers(&[("retry-after", "0.25")]);
        let parsed = parse_rate_limit_response(&map, true);
        let retry_after = parsed.retry_after.expect("retry-after should parse");
        assert!(retry_after >= Duration::from_millis(250));

        // Non-429 responses never parse Retry-After.
        let parsed = parse_rate_limit_response(&map, false);
        assert!(parsed.retry_after.is_none());
    }

    #[cfg(feature = "metrics")]
    #[tokio::test]
    async fn serve_metrics_only_serves_get_on_metrics_paths() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio_util::sync::CancellationToken;

        /// Minimal HTTP/1.1 client; one request per connection.
        async fn request(addr: &str, method: &str, target: &str) -> (u16, String, String) {
            let mut stream = tokio::net::TcpStream::connect(addr).await.unwrap();
            let req =
                format!("{method} {target} HTTP/1.1\r\nHost: {addr}\r\nConnection: close\r\n\r\n");
            stream.write_all(req.as_bytes()).await.unwrap();
            let mut buf = Vec::new();
            stream.read_to_end(&mut buf).await.unwrap();
            let text = String::from_utf8_lossy(&buf);
            let status = text.split_whitespace().nth(1).unwrap().parse().unwrap();
            let (head, body) = text.split_once("\r\n\r\n").unwrap();
            (status, head.to_ascii_lowercase(), body.to_owned())
        }

        let handle = crate::metrics::install();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("metrics bind");
        let addr = listener.local_addr().unwrap().to_string();
        tokio::spawn(serve_metrics(listener, (handle, CancellationToken::new())));

        // The documented scrape paths are allowed; query strings ignored.
        for path in ["/metrics", "/", "/metrics?t=123"] {
            let (status, head, _) = request(&addr, "GET", path).await;
            assert_eq!(status, 200, "GET {path} should be served");
            assert!(
                head.contains("content-type: text/plain"),
                "GET {path} should return the Prometheus text payload"
            );
        }

        // Wrong path or method: 404 with no metric data leaked.
        for (method, path) in [("POST", "/metrics"), ("PUT", "/"), ("GET", "/not-metrics")] {
            let (status, _, body) = request(&addr, method, path).await;
            assert_eq!(status, 404, "{method} {path} should be rejected");
            assert!(
                !body.contains("discord_proxy_"),
                "404 body must not expose metrics: {body}"
            );
        }
    }
}
