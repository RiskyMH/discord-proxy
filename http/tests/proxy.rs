//! End-to-end tests: proxy + mock Discord upstream over real TCP.
//!
//! The mock upstream is a hyper server whose responses are scripted per
//! route. No live Discord requests are made.

mod common;

use bytes::Bytes;
use common::{TestClient, TestResponse};
use discord_proxy_http::{metrics::Metrics, proxy, ratelimiter_map::RatelimiterMap};
use http::{HeaderMap, Method, Version, header};
use http_body_util::{BodyExt, Empty, Full, combinators::BoxBody};
use hyper::body::{Body, Frame, Incoming, SizeHint};
use hyper::client::conn::http2;
use hyper::{Request, Response};
use hyper_util::rt::{TokioExecutor, TokioIo};
use rustc_hash::FxHashMap;
use std::{
    collections::VecDeque,
    convert::Infallible,
    pin::Pin,
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
    task::{Context, Poll},
    time::{Duration, Instant},
};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio_util::sync::CancellationToken;
use url::Url;

type TestBody = BoxBody<Bytes, std::convert::Infallible>;

// ---------------------------------------------------------------------------
// Mock upstream
// ---------------------------------------------------------------------------

#[derive(Clone)]
struct ScriptedResponse {
    status: u16,
    headers: Vec<(&'static str, String)>,
    body: &'static str,
}

impl ScriptedResponse {
    fn into_response(self) -> Response<TestBody> {
        let mut builder = Response::builder().status(self.status);
        for (k, v) in self.headers {
            builder = builder.header(k, v);
        }
        builder
            .body(Full::new(Bytes::from_static(self.body.as_bytes())).boxed())
            .unwrap()
    }
}

fn rate_limit_headers(
    bucket: &str,
    limit: u16,
    remaining: u16,
    reset_after: &str,
) -> Vec<(&'static str, String)> {
    vec![
        ("x-ratelimit-bucket", bucket.to_string()),
        ("x-ratelimit-limit", limit.to_string()),
        ("x-ratelimit-remaining", remaining.to_string()),
        ("x-ratelimit-reset-after", reset_after.to_string()),
    ]
}

#[derive(Clone)]
enum RouteBehavior {
    Always(ScriptedResponse),
    Script(VecDeque<ScriptedResponse>),
}

impl RouteBehavior {
    /// Resolves the response for one hit, advancing scripted queues.
    fn next_response(&mut self) -> ScriptedResponse {
        match self {
            RouteBehavior::Always(r) => r.clone(),
            RouteBehavior::Script(queue) => {
                assert!(!queue.is_empty(), "script queue must not be empty");
                queue.remove(0).expect("script queue must not be empty")
            }
        }
    }
}

#[derive(Clone)]
struct RecordedRequest {
    method: String,
    path: String,
    query: Option<String>,
    authorization: Option<String>,
    content_type: Option<String>,
    body: String,
    has_connection_header: bool,
    has_content_length_header: bool,
}

#[derive(Clone)]
struct MockUpstream {
    inner: Arc<Mutex<MockInner>>,
}

struct MockInner {
    routes: FxHashMap<String, RouteBehavior>,
    default: RouteBehavior,
    requests: Vec<RecordedRequest>,
}

impl MockUpstream {
    fn new() -> Self {
        Self {
            inner: Arc::new(Mutex::new(MockInner {
                routes: FxHashMap::default(),
                default: RouteBehavior::Always(ScriptedResponse {
                    status: 200,
                    headers: vec![],
                    body: "default",
                }),
                requests: Vec::new(),
            })),
        }
    }

    fn route(&self, method: &str, path: &str, behavior: RouteBehavior) {
        self.inner
            .lock()
            .unwrap()
            .routes
            .insert(format!("{} {}", method, path), behavior);
    }

    fn requests(&self) -> Vec<RecordedRequest> {
        self.inner.lock().unwrap().requests.clone()
    }

    fn request_count(&self, method: &str, path: &str) -> usize {
        let inner = self.inner.lock().unwrap();
        let key = format!("{} {}", method, path);
        inner
            .requests
            .iter()
            .filter(|r| format!("{} {}", r.method, r.path) == key)
            .count()
    }
}

/// Serves the mock on an ephemeral port. Returns the API base URL.
async fn serve_mock(mock: MockUpstream) -> String {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();

    tokio::spawn(async move {
        loop {
            let (stream, _) = listener.accept().await.unwrap();
            let mock = mock.clone();
            tokio::spawn(async move {
                let service = hyper::service::service_fn(move |req: Request<Incoming>| {
                    let mock = mock.clone();
                    async move {
                        let (parts, body) = req.into_parts();
                        let body = body.collect().await.unwrap_or_default().to_bytes();
                        let key = format!("{} {}", parts.method, parts.uri.path());
                        let behavior = {
                            let mut inner = mock.inner.lock().unwrap();
                            inner.requests.push(RecordedRequest {
                                method: parts.method.as_str().to_owned(),
                                path: parts.uri.path().to_owned(),
                                query: parts.uri.query().map(str::to_owned),
                                authorization: parts
                                    .headers
                                    .get(header::AUTHORIZATION)
                                    .and_then(|v| v.to_str().ok())
                                    .map(str::to_owned),
                                content_type: parts
                                    .headers
                                    .get(header::CONTENT_TYPE)
                                    .and_then(|v| v.to_str().ok())
                                    .map(str::to_owned),
                                body: String::from_utf8_lossy(&body).into_owned(),
                                has_connection_header: parts
                                    .headers
                                    .contains_key(header::CONNECTION),
                                has_content_length_header: parts
                                    .headers
                                    .contains_key(header::CONTENT_LENGTH),
                            });
                            match inner.routes.get_mut(&key) {
                                // Scripts advance in place; the final entry
                                // repeats once the queue is exhausted.
                                Some(route) => route.next_response(),
                                None => inner.default.clone().next_response(),
                            }
                        };
                        let resp = behavior.into_response();
                        Ok::<_, std::convert::Infallible>(resp)
                    }
                });
                let io = hyper_util::rt::TokioIo::new(stream);
                let _ = hyper::server::conn::http1::Builder::new()
                    .serve_connection(io, service)
                    .await;
            });
        }
    });

    format!("http://127.0.0.1:{port}")
}

/// A mock upstream with a deliberately slow handler. Counts requests that
/// reach the handler and requests that finish, so a cancelled upstream
/// request is observable as `started > completed`.
async fn serve_slow_upstream(delay: Duration) -> (String, Arc<AtomicUsize>, Arc<AtomicUsize>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let started = Arc::new(AtomicUsize::new(0));
    let completed = Arc::new(AtomicUsize::new(0));
    let started_server = Arc::clone(&started);
    let completed_server = Arc::clone(&completed);

    tokio::spawn(async move {
        loop {
            let Ok((stream, _)) = listener.accept().await else {
                continue;
            };
            let started = Arc::clone(&started_server);
            let completed = Arc::clone(&completed_server);
            tokio::spawn(async move {
                let service = hyper::service::service_fn(move |_req: Request<Incoming>| {
                    let started = Arc::clone(&started);
                    let completed = Arc::clone(&completed);
                    async move {
                        started.fetch_add(1, Ordering::SeqCst);
                        tokio::time::sleep(delay).await;
                        completed.fetch_add(1, Ordering::SeqCst);
                        Ok::<_, std::convert::Infallible>(
                            Response::builder()
                                .status(200)
                                .body(Full::new(Bytes::from_static(b"slow-ok")).boxed())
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
    });

    (format!("http://127.0.0.1:{port}"), started, completed)
}

// ---------------------------------------------------------------------------
// Proxy harness
// ---------------------------------------------------------------------------

struct ProxyHarness {
    client: TestClient,
    base: String,
}

async fn spawn_proxy(discord_url: &str) -> ProxyHarness {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let state = Arc::new(RatelimiterMap::new(
        Duration::from_secs(3600),
        None,
        Metrics::new(),
    ));
    let upstream = proxy::build_client(Duration::from_secs(30), false);
    let du = Arc::new(Url::parse(discord_url).unwrap());
    tokio::spawn(proxy::serve(
        listener,
        state,
        du,
        upstream,
        None,
        (
            Metrics::new(),
            CancellationToken::new(),
            CancellationToken::new(),
        ),
    ));
    ProxyHarness {
        client: TestClient::new(),
        base: format!("http://127.0.0.1:{port}"),
    }
}

impl ProxyHarness {
    async fn get(&self, path: &str, token: Option<&str>) -> TestResponse {
        let mut req = self.client.get(format!("{}{}", self.base, path));
        if let Some(t) = token {
            req = req.header(header::AUTHORIZATION, t);
        }
        req.send().await.unwrap()
    }
}

/// Sends one h2c (cleartext HTTP/2, prior knowledge) request over an existing
/// stream. The proxy's `auto::Builder` sniffs the HTTP/2 preface, so no
/// upgrade or TLS is involved.
async fn h2c_get<S>(io: S, path: &str) -> (u16, Version, String)
where
    S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + Send + 'static,
{
    let (mut sender, conn) = http2::handshake(TokioExecutor::new(), TokioIo::new(io))
        .await
        .expect("h2c handshake");
    tokio::spawn(async move {
        let _ = conn.await;
    });

    let request = Request::builder()
        .method(Method::GET)
        .uri(format!("http://localhost{path}"))
        .header(header::AUTHORIZATION, "Bot h2-test")
        .body(Empty::<Bytes>::new())
        .unwrap();
    let response = sender.send_request(request).await.expect("h2 request");
    let status = response.status().as_u16();
    // The proxy no longer injects `x-inbound-http-version`. Assert the wire
    // protocol directly: hyper reports the response's actual HTTP version.
    let version = response.version();
    let body = response
        .into_body()
        .collect()
        .await
        .expect("h2 body")
        .to_bytes();
    (status, version, String::from_utf8_lossy(&body).into_owned())
}

/// Shared setup for the Unix-socket test: script `mock` on a fresh proxy
/// listening on a temporary socket. The returned guard removes the socket and
/// its directory when it is dropped.
#[cfg(unix)]
struct UnixTestSocket {
    sock_path: std::path::PathBuf,
    dir: std::path::PathBuf,
}

#[cfg(unix)]
impl Drop for UnixTestSocket {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.sock_path);
        let _ = std::fs::remove_dir(&self.dir);
    }
}

#[cfg(unix)]
async fn spawn_unix_proxy(mock: MockUpstream, name: &str) -> UnixTestSocket {
    let base = serve_mock(mock).await;
    let dir = std::env::temp_dir().join(format!("dpr-{name}-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let sock_path = dir.join("proxy.sock");
    let _ = std::fs::remove_file(&sock_path);

    let listener = tokio::net::UnixListener::bind(&sock_path).unwrap();
    let state = Arc::new(RatelimiterMap::new(
        Duration::from_secs(3600),
        None,
        Metrics::new(),
    ));
    let client = proxy::build_client(Duration::from_secs(30), false);
    let du = Arc::new(Url::parse(&base).unwrap());
    tokio::spawn(proxy::serve(
        listener,
        state,
        du,
        client,
        None,
        (
            Metrics::new(),
            CancellationToken::new(),
            CancellationToken::new(),
        ),
    ));

    UnixTestSocket { sock_path, dir }
}

// ---------------------------------------------------------------------------
// Streaming-response helpers
// ---------------------------------------------------------------------------

/// A body that yields scripted frames in order, optionally pausing for
/// `delays[i]` before frame `i`. Its size hint is deliberately unknown so hyper
/// frames the response as chunked (no `Content-Length`), which is what a
/// streaming upstream response looks like on the wire.
struct ScriptedBody {
    frames: std::vec::IntoIter<Frame<Bytes>>,
    delays: std::vec::IntoIter<Duration>,
    pending: Option<Frame<Bytes>>,
    sleep: Option<Pin<Box<tokio::time::Sleep>>>,
}

impl ScriptedBody {
    fn new(frames: Vec<Frame<Bytes>>, delays: Vec<Duration>) -> Self {
        assert_eq!(frames.len(), delays.len());
        Self {
            frames: frames.into_iter(),
            delays: delays.into_iter(),
            pending: None,
            sleep: None,
        }
    }
}

impl Body for ScriptedBody {
    type Data = Bytes;
    type Error = Infallible;

    fn poll_frame(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, Infallible>>> {
        let this = self.get_mut();
        loop {
            if this.pending.is_some() {
                if let Some(sleep) = this.sleep.as_mut() {
                    match sleep.as_mut().poll(cx) {
                        Poll::Pending => return Poll::Pending,
                        Poll::Ready(()) => this.sleep = None,
                    }
                }
                return Poll::Ready(this.pending.take().map(Ok));
            }
            let delay = this.delays.next().unwrap_or_default();
            match this.frames.next() {
                Some(frame) => {
                    this.pending = Some(frame);
                    if !delay.is_zero() {
                        this.sleep = Some(Box::pin(tokio::time::sleep(delay)));
                    }
                }
                None => return Poll::Ready(None),
            }
        }
    }

    fn size_hint(&self) -> SizeHint {
        SizeHint::new()
    }
}

/// Builds a fresh streaming body from the given data chunks, optional trailing
/// headers, and per-frame delays. `Frame` is not `Clone`, so every response
/// gets its own set of frames built from the source `Bytes` (cheap to clone).
fn scripted_body(
    chunks: Vec<Bytes>,
    delays: Vec<Duration>,
    trailers: Option<HeaderMap>,
) -> TestBody {
    let mut frames: Vec<Frame<Bytes>> = chunks.into_iter().map(Frame::data).collect();
    if let Some(t) = trailers {
        frames.push(Frame::trailers(t));
    }
    ScriptedBody::new(frames, delays).boxed()
}

/// Serves a mock upstream whose response for every request is produced by
/// `make_response`. Used for responses the scripted `MockUpstream` cannot
/// express: unknown-length (chunked) bodies and delayed streams.
async fn serve_body_mock<F>(make_response: F) -> String
where
    F: Fn() -> Response<TestBody> + Send + Sync + 'static,
{
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let make_response = Arc::new(make_response);
    tokio::spawn(async move {
        loop {
            let (stream, _) = listener.accept().await.unwrap();
            let make_response = Arc::clone(&make_response);
            tokio::spawn(async move {
                let service = hyper::service::service_fn(move |_req: Request<Incoming>| {
                    let resp = make_response();
                    async move { Ok::<_, std::convert::Infallible>(resp) }
                });
                let io = TokioIo::new(stream);
                let _ = hyper::server::conn::http1::Builder::new()
                    .serve_connection(io, service)
                    .await;
            });
        }
    });
    format!("http://127.0.0.1:{port}")
}

/// A raw HTTP/1.1 upstream that writes a chunked response with trailers
/// directly on the wire. A hyper *server* only emits trailers when the incoming
/// request carries `TE: trailers`, which the proxy strips as hop-by-hop, so a
/// raw server keeps this test focused on the proxy's forwarding path.
async fn serve_trailers_upstream() -> String {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    tokio::spawn(async move {
        loop {
            let (mut stream, _) = listener.accept().await.unwrap();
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
    format!("http://127.0.0.1:{port}")
}

/// Minimal HTTP/1.1 client that collects the whole response, including
/// trailers. Hyper exposes the response headers as received (so a proxy-added
/// `Content-Length` is visible) and surfaces trailers from a chunked body via
/// `Collected::trailers`.
async fn h1_collect(port: u16, path: &str) -> (u16, HeaderMap, Bytes, Option<HeaderMap>) {
    let stream = TcpStream::connect(("127.0.0.1", port)).await.unwrap();
    let (mut sender, conn) = hyper::client::conn::http1::handshake(TokioIo::new(stream))
        .await
        .expect("h1 handshake");
    tokio::spawn(async move {
        let _ = conn.await;
    });
    let request = Request::builder()
        .method(Method::GET)
        .uri(format!("http://127.0.0.1{path}"))
        .header(header::AUTHORIZATION, "Bot t")
        .body(Empty::<Bytes>::new())
        .unwrap();
    let response = sender.send_request(request).await.expect("h1 request");
    let status = response.status().as_u16();
    let headers = response.headers().clone();
    let collected = response
        .into_body()
        .collect()
        .await
        .expect("h1 body collect");
    let trailers = collected.trailers().cloned();
    (status, headers, collected.to_bytes(), trailers)
}

/// h2c client that also retains response trailers. On HTTP/2 trailers are
/// HEADERS frames, so unlike HTTP/1.1 they do not require a `Trailer` header
/// to be delivered.
async fn h2c_collect_with_trailers<S>(io: S, path: &str) -> (u16, Version, Bytes, Option<HeaderMap>)
where
    S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + Send + 'static,
{
    let (mut sender, conn) = http2::handshake(TokioExecutor::new(), TokioIo::new(io))
        .await
        .expect("h2c handshake");
    tokio::spawn(async move {
        let _ = conn.await;
    });
    let request = Request::builder()
        .method(Method::GET)
        .uri(format!("http://localhost{path}"))
        .header(header::AUTHORIZATION, "Bot t")
        .body(Empty::<Bytes>::new())
        .unwrap();
    let response = sender.send_request(request).await.expect("h2 request");
    let status = response.status().as_u16();
    let version = response.version();
    let collected = response
        .into_body()
        .collect()
        .await
        .expect("h2 body collect");
    let trailers = collected.trailers().cloned();
    (status, version, collected.to_bytes(), trailers)
}

/// Deterministic, position-dependent bytes so body corruption (not just
/// truncation) is detectable. The alphabet is ASCII so the same body can be
/// compared as a `String` in the h2c test.
fn pattern_bytes(len: usize) -> Bytes {
    const ALPHABET: &[u8] = b"0123456789abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ";
    let mut out = Vec::with_capacity(len);
    for i in 0..len {
        out.push(ALPHABET[i % ALPHABET.len()]);
    }
    Bytes::from(out)
}

fn proxy_port(proxy: &ProxyHarness) -> u16 {
    proxy.base.rsplit(':').next().unwrap().parse().unwrap()
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[tokio::test]
async fn forwards_request_response_headers_and_body() {
    let mock = MockUpstream::new();
    mock.route(
        "GET",
        "/api/v10/applications/@me",
        RouteBehavior::Always(ScriptedResponse {
            status: 200,
            headers: rate_limit_headers("bucket-1", 5, 4, "1.5"),
            body: r#"{"id":"123"}"#,
        }),
    );
    mock.route(
        "POST",
        "/api/v10/channels/123/messages",
        RouteBehavior::Always(ScriptedResponse {
            status: 201,
            headers: vec![("content-type", "application/json".to_string())],
            body: r#"{"id":"456"}"#,
        }),
    );
    let base = serve_mock(mock.clone()).await;
    let proxy = spawn_proxy(&base).await;

    // -- GET: request path/query/auth and response headers/body --
    let resp = proxy
        .get("/api/v10/applications/@me?limit=10", Some("Bot test-token"))
        .await;
    assert_eq!(resp.status(), 200);
    // The proxy forwards upstream headers untouched and injects no version or
    // retry headers of its own.
    assert!(!resp.headers().contains_key("x-upstream-http-version"));
    assert!(!resp.headers().contains_key("x-inbound-http-version"));
    assert!(!resp.headers().contains_key("x-retries"));
    assert_eq!(resp.text().await.unwrap(), r#"{"id":"123"}"#);

    // -- POST: request body and content-type --
    let resp = proxy
        .client
        .post(format!("{}/api/v10/channels/123/messages", proxy.base))
        .header(header::AUTHORIZATION, "Bot tok")
        .header(header::CONTENT_TYPE, "application/json")
        .body(r#"{"content":"hello"}"#)
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 201);

    let reqs = mock.requests();
    assert_eq!(reqs.len(), 2);
    let get = reqs
        .iter()
        .find(|r| r.method == "GET")
        .expect("GET request");
    assert_eq!(get.path, "/api/v10/applications/@me");
    assert_eq!(get.query.as_deref(), Some("limit=10"));
    assert_eq!(get.authorization.as_deref(), Some("Bot test-token"));
    // Hop-by-hop request headers must not be forwarded.
    assert!(!get.has_connection_header);
    assert!(!get.has_content_length_header);

    let post = reqs
        .iter()
        .find(|r| r.method == "POST")
        .expect("POST request");
    assert_eq!(post.method, "POST");
    assert_eq!(post.content_type.as_deref(), Some("application/json"));
    assert_eq!(post.body, r#"{"content":"hello"}"#);
}

#[tokio::test]
async fn strips_hop_by_hop_response_headers() {
    let mock = MockUpstream::new();
    mock.route(
        "GET",
        "/api/v10/foo",
        RouteBehavior::Always(ScriptedResponse {
            status: 200,
            headers: vec![
                ("connection", "keep-alive".to_string()),
                ("keep-alive", "timeout=5".to_string()),
                ("te", "trailers".to_string()),
                ("upgrade", "h2c".to_string()),
                ("alt-svc", "h3=\":443\"".to_string()),
            ],
            body: "hi",
        }),
    );
    let base = serve_mock(mock.clone()).await;
    let proxy = spawn_proxy(&base).await;

    let resp = proxy.get("/api/v10/foo", Some("Bot t")).await;
    assert_eq!(resp.status(), 200);
    assert!(!resp.headers().contains_key("connection"));
    assert!(!resp.headers().contains_key("keep-alive"));
    assert!(!resp.headers().contains_key("te"));
    assert!(!resp.headers().contains_key("upgrade"));
    assert!(!resp.headers().contains_key("alt-svc"));
    // Content-length must describe the body actually proxied.
    assert_eq!(resp.headers().get("content-length").unwrap(), "2");
    assert_eq!(resp.text().await.unwrap(), "hi");
}

#[tokio::test]
async fn malformed_rate_limit_headers_do_not_panic() {
    let mock = MockUpstream::new();
    mock.route(
        "GET",
        "/api/v10/foo",
        RouteBehavior::Always(ScriptedResponse {
            status: 200,
            headers: vec![
                ("x-ratelimit-bucket", "bucket-1".to_string()),
                ("x-ratelimit-limit", "not-a-number".to_string()),
                ("x-ratelimit-remaining", "-3".to_string()),
                ("x-ratelimit-reset-after", "NaN".to_string()),
            ],
            body: "ok",
        }),
    );
    let base = serve_mock(mock.clone()).await;
    let proxy = spawn_proxy(&base).await;

    let resp = proxy.get("/api/v10/foo", Some("Bot t")).await;
    assert_eq!(resp.status(), 200);
    assert_eq!(resp.text().await.unwrap(), "ok");
}

#[tokio::test]
async fn global_429_cooldown_scoping() {
    // -- The same token observes its own cooldown --
    {
        let mock = MockUpstream::new();
        mock.route(
            "GET",
            "/api/v10/foo",
            RouteBehavior::Always(ScriptedResponse {
                status: 429,
                headers: vec![
                    ("x-ratelimit-scope", "global".to_string()),
                    ("retry-after", "0.2".to_string()),
                ],
                body: "{}",
            }),
        );
        let base = serve_mock(mock.clone()).await;
        // 429s pass straight through to the caller.
        let proxy = spawn_proxy(&base).await;

        let start = Instant::now();
        let resp = proxy.get("/api/v10/foo", Some("Bot tok-a")).await;
        assert_eq!(resp.status(), 429);
        assert!(
            start.elapsed() < Duration::from_millis(150),
            "first request must not wait, took {:?}",
            start.elapsed()
        );

        let start = Instant::now();
        let resp = proxy.get("/api/v10/foo", Some("Bot tok-a")).await;
        assert_eq!(resp.status(), 429);
        assert!(
            start.elapsed() >= Duration::from_millis(150),
            "second request should wait out the cooldown, took {:?}",
            start.elapsed()
        );
    }

    // -- A cooldown is isolated between tokens --
    {
        let mock = MockUpstream::new();
        mock.route(
            "GET",
            "/api/v10/limited",
            RouteBehavior::Always(ScriptedResponse {
                status: 429,
                headers: vec![
                    ("x-ratelimit-scope", "global".to_string()),
                    ("retry-after", "0.3".to_string()),
                ],
                body: "{}",
            }),
        );
        mock.route(
            "GET",
            "/api/v10/open",
            RouteBehavior::Always(ScriptedResponse {
                status: 200,
                headers: vec![],
                body: "open",
            }),
        );
        let base = serve_mock(mock.clone()).await;
        let proxy = spawn_proxy(&base).await;

        // Token A gets globally rate limited.
        let resp = proxy.get("/api/v10/limited", Some("Bot tok-a")).await;
        assert_eq!(resp.status(), 429);

        // Token B (different token) must not be blocked by A's cooldown.
        let start = Instant::now();
        let resp = proxy.get("/api/v10/open", Some("Bot tok-b")).await;
        assert_eq!(resp.status(), 200);
        assert!(
            start.elapsed() < Duration::from_millis(200),
            "other token must not wait, took {:?}",
            start.elapsed()
        );

        // Same token A must observe the cooldown.
        let start = Instant::now();
        let resp = proxy.get("/api/v10/limited", Some("Bot tok-a")).await;
        assert_eq!(resp.status(), 429);
        assert!(
            start.elapsed() >= Duration::from_millis(200),
            "same token should wait out the cooldown, took {:?}",
            start.elapsed()
        );
    }

    // -- Unauthenticated requests use state isolated from tokens --
    {
        let mock = MockUpstream::new();
        mock.route(
            "GET",
            "/api/v10/foo",
            RouteBehavior::Always(ScriptedResponse {
                status: 429,
                headers: vec![
                    ("x-ratelimit-scope", "global".to_string()),
                    ("retry-after", "0.2".to_string()),
                ],
                body: "{}",
            }),
        );
        let base = serve_mock(mock.clone()).await;
        let proxy = spawn_proxy(&base).await;

        // No token: gets a global 429 and records a cooldown on the anon state.
        let resp = proxy.get("/api/v10/foo", None).await;
        assert_eq!(resp.status(), 429);

        // Second unauthenticated request observes the same cooldown.
        let start = Instant::now();
        let resp = proxy.get("/api/v10/foo", None).await;
        assert_eq!(resp.status(), 429);
        assert!(start.elapsed() >= Duration::from_millis(150));

        // An authenticated request uses a different state: no cooldown.
        let start = Instant::now();
        let resp = proxy.get("/api/v10/foo", Some("Bot t")).await;
        assert_eq!(resp.status(), 429);
        assert!(
            start.elapsed() < Duration::from_millis(150),
            "authenticated state must be separate, took {:?}",
            start.elapsed()
        );
    }
}

#[tokio::test]
async fn global_429_passes_through() {
    // -- A global 429 without retry-after still passes straight through --
    {
        let mock = MockUpstream::new();
        mock.route(
            "GET",
            "/api/v10/foo",
            RouteBehavior::Always(ScriptedResponse {
                status: 429,
                headers: vec![("x-ratelimit-scope", "global".to_string())],
                body: "{}",
            }),
        );
        let base = serve_mock(mock.clone()).await;
        let proxy = spawn_proxy(&base).await;

        let start = Instant::now();
        let resp = proxy.get("/api/v10/foo", Some("Bot t")).await;
        assert_eq!(resp.status(), 429);
        assert!(
            start.elapsed() < Duration::from_millis(200),
            "429 should pass through without waiting, took {:?}",
            start.elapsed()
        );
        assert_eq!(mock.request_count("GET", "/api/v10/foo"), 1);
    }

    // -- A single upstream 429 is passed through unchanged --
    {
        let mock = MockUpstream::new();
        mock.route(
            "GET",
            "/api/v10/foo",
            RouteBehavior::Always(ScriptedResponse {
                status: 429,
                headers: vec![
                    ("x-ratelimit-scope", "global".to_string()),
                    ("retry-after", "60".to_string()),
                ],
                body: "{}",
            }),
        );
        let base = serve_mock(mock.clone()).await;
        let proxy = spawn_proxy(&base).await;

        let resp = proxy.get("/api/v10/foo", Some("Bot t")).await;
        assert_eq!(resp.status(), 429);
        // The real upstream 429 is passed through, not a synthetic error.
        assert_eq!(resp.text().await.unwrap(), "{}");
        assert_eq!(mock.request_count("GET", "/api/v10/foo"), 1);
    }
}

#[tokio::test]
async fn rate_limited_429_is_returned_without_a_second_upstream_request() {
    // The script's second response (200) exists only to detect a retry: if the
    // proxy retried the 429, the caller would see 200 and the upstream would
    // be hit twice. Under the new contract the 429 must reach the client and
    // the client decides whether to retry.
    let mut script = VecDeque::new();
    script.push_back(ScriptedResponse {
        status: 429,
        headers: vec![
            ("x-ratelimit-scope", "user".to_string()),
            ("retry-after", "0.01".to_string()),
        ],
        body: "slow-down",
    });
    script.push_back(ScriptedResponse {
        status: 200,
        headers: vec![],
        body: "retried-ok",
    });
    let mock = MockUpstream::new();
    mock.route("GET", "/api/v10/no-retry", RouteBehavior::Script(script));
    let base = serve_mock(mock.clone()).await;
    let proxy = spawn_proxy(&base).await;

    let start = Instant::now();
    let resp = proxy.get("/api/v10/no-retry", Some("Bot t")).await;
    assert_eq!(resp.status(), 429, "429 must reach the caller unchanged");
    assert_eq!(resp.text().await.unwrap(), "slow-down");
    assert_eq!(
        mock.request_count("GET", "/api/v10/no-retry"),
        1,
        "proxy must not issue a second upstream request"
    );
    assert!(
        start.elapsed() < Duration::from_millis(150),
        "proxy must not sleep before returning the 429, took {:?}",
        start.elapsed()
    );
}

#[tokio::test]
async fn rate_limit_isolation_between_routes() {
    // -- A shared 429 does not block an unrelated route --
    {
        let mock = MockUpstream::new();
        mock.route(
            "GET",
            "/api/v10/route-a",
            RouteBehavior::Always(ScriptedResponse {
                status: 429,
                headers: vec![
                    ("x-ratelimit-scope", "shared".to_string()),
                    ("retry-after", "0.4".to_string()),
                ],
                body: "{}",
            }),
        );
        mock.route(
            "GET",
            "/api/v10/route-b",
            RouteBehavior::Always(ScriptedResponse {
                status: 200,
                headers: vec![],
                body: "b-ok",
            }),
        );
        let base = serve_mock(mock.clone()).await;
        let proxy = spawn_proxy(&base).await;

        // Shared 429 on route A passes through to the caller.
        let resp = proxy.get("/api/v10/route-a", Some("Bot t")).await;
        assert_eq!(resp.status(), 429);

        // Route B shares the token but not the bucket: must proceed at once.
        let start = Instant::now();
        let resp = proxy.get("/api/v10/route-b", Some("Bot t")).await;
        assert_eq!(resp.status(), 200);
        assert!(
            start.elapsed() < Duration::from_millis(300),
            "unrelated route must not wait, took {:?}",
            start.elapsed()
        );
    }

    // -- A learned bucket is reused only for the same route --
    {
        // A bucket is keyed by (method, path-without-version), so a route that
        // exhausts its bucket must serialize the next request to that same
        // route, while a different route proceeds immediately.
        let mut script = VecDeque::new();
        script.push_back(ScriptedResponse {
            status: 200,
            headers: rate_limit_headers("bucket-shared", 1, 0, "0.3"),
            body: "first",
        });
        script.push_back(ScriptedResponse {
            status: 200,
            headers: rate_limit_headers("bucket-shared", 1, 1, "0.3"),
            body: "second",
        });
        let mock = MockUpstream::new();
        mock.route(
            "GET",
            "/api/v10/reactions/@me",
            RouteBehavior::Script(script),
        );
        mock.route(
            "GET",
            "/api/v10/other",
            RouteBehavior::Always(ScriptedResponse {
                status: 200,
                headers: vec![],
                body: "other",
            }),
        );
        let base = serve_mock(mock.clone()).await;
        let proxy = spawn_proxy(&base).await;

        let resp = proxy.get("/api/v10/reactions/@me", Some("Bot t")).await;
        assert_eq!(resp.status(), 200);
        assert_eq!(resp.text().await.unwrap(), "first");

        // A different route is unaffected by the exhausted bucket.
        let start = Instant::now();
        let resp = proxy.get("/api/v10/other", Some("Bot t")).await;
        assert_eq!(resp.status(), 200);
        assert_eq!(resp.text().await.unwrap(), "other");
        assert!(
            start.elapsed() < Duration::from_millis(250),
            "unrelated route must not wait, took {:?}",
            start.elapsed()
        );

        // The same route must wait for its bucket to reset.
        let start = Instant::now();
        let resp = proxy.get("/api/v10/reactions/@me", Some("Bot t")).await;
        assert_eq!(resp.status(), 200);
        assert_eq!(resp.text().await.unwrap(), "second");
        assert!(
            start.elapsed() >= Duration::from_millis(250),
            "exhausted bucket should serialize requests, took {:?}",
            start.elapsed()
        );
    }
}

#[tokio::test]
async fn bucket_exhaustion_coordinated_by_twilight() {
    let mut script = VecDeque::new();
    // First response: limit reached, reset in 0.4s.
    let mut first_headers = rate_limit_headers("bucket-x", 1, 0, "0.4");
    script.push_back(ScriptedResponse {
        status: 200,
        headers: first_headers.clone(),
        body: "first",
    });
    // Second response: fresh bucket.
    script.push_back(ScriptedResponse {
        status: 200,
        headers: rate_limit_headers("bucket-x", 1, 1, "0.4"),
        body: "second",
    });
    first_headers.clear();
    let mock = MockUpstream::new();
    mock.route("GET", "/api/v10/limited", RouteBehavior::Script(script));
    let base = serve_mock(mock.clone()).await;
    let proxy = spawn_proxy(&base).await;

    let mut handles = Vec::new();
    for _ in 0..2 {
        let proxy = ProxyHarness {
            client: proxy.client.clone(),
            base: proxy.base.clone(),
        };
        handles.push(tokio::spawn(async move {
            let start = Instant::now();
            let resp = proxy.get("/api/v10/limited", Some("Bot t")).await;
            (resp.text().await.unwrap(), start.elapsed())
        }));
    }

    let mut results: Vec<(String, Duration)> = Vec::new();
    for h in handles {
        results.push(h.await.unwrap());
    }
    results.sort_by_key(|(_, d)| *d);

    // One request is served immediately; the other waits for the reset.
    assert_eq!(results[0].0, "first");
    assert!(results[0].1 < Duration::from_millis(350));
    assert_eq!(results[1].0, "second");
    assert!(
        results[1].1 >= Duration::from_millis(350),
        "second request should wait for bucket reset, took {:?}",
        results[1].1
    );
}

#[tokio::test]
async fn server_errors_pass_through_without_retry() {
    let mock = MockUpstream::new();
    mock.route(
        "GET",
        "/api/v10/foo",
        RouteBehavior::Always(ScriptedResponse {
            status: 500,
            headers: vec![],
            body: "boom",
        }),
    );
    let base = serve_mock(mock.clone()).await;
    let proxy = spawn_proxy(&base).await;

    let resp = proxy.get("/api/v10/foo", Some("Bot t")).await;
    assert_eq!(resp.status(), 500);
    assert_eq!(resp.text().await.unwrap(), "boom");
    assert_eq!(mock.request_count("GET", "/api/v10/foo"), 1);
}

#[tokio::test]
async fn transport_error_returns_502() {
    // Nothing listens on this port.
    let proxy = spawn_proxy("http://127.0.0.1:1").await;
    let resp = proxy.get("/api/v10/foo", Some("Bot t")).await;
    assert_eq!(resp.status(), 502);
}

#[tokio::test]
async fn unsupported_method_returns_405() {
    let mock = MockUpstream::new();
    let base = serve_mock(mock.clone()).await;
    let proxy = spawn_proxy(&base).await;

    let resp = proxy
        .client
        .request(
            Method::from_bytes(b"FROBNICATE").unwrap(),
            format!("{}/api/v10/x", proxy.base),
        )
        .header(header::AUTHORIZATION, "Bot t")
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 405);
    assert_eq!(mock.request_count("FROBNICATE", "/api/v10/x"), 0);
}

#[tokio::test]
async fn aborting_a_request_waiting_on_cooldown_is_safe() {
    // -- Cancelling a request parked on a cooldown must not block others --
    {
        let mock = MockUpstream::new();
        mock.route(
            "GET",
            "/api/v10/slow",
            RouteBehavior::Always(ScriptedResponse {
                status: 429,
                headers: vec![
                    ("x-ratelimit-scope", "global".to_string()),
                    ("retry-after", "30".to_string()),
                ],
                body: "{}",
            }),
        );
        mock.route(
            "GET",
            "/api/v10/fast",
            RouteBehavior::Always(ScriptedResponse {
                status: 200,
                headers: vec![],
                body: "fast",
            }),
        );
        let base = serve_mock(mock.clone()).await;
        // The 429 passes straight through, so only the cooldown is recorded.
        let proxy = spawn_proxy(&base).await;

        // Record a long cooldown for token A.
        let resp = proxy.get("/api/v10/slow", Some("Bot a")).await;
        assert_eq!(resp.status(), 429);

        // Token A's next request would wait 30s; cancel it quickly.
        let base = proxy.base.clone();
        let fut = tokio::spawn(async move {
            let client = TestClient::new();
            client
                .get(format!("{}/api/v10/slow", base))
                .header(header::AUTHORIZATION, "Bot a")
                .send()
                .await
        });
        tokio::time::sleep(Duration::from_millis(50)).await;
        fut.abort();
        assert!(fut.await.is_err());

        // The proxy must still serve other traffic.
        let start = Instant::now();
        let resp = proxy.get("/api/v10/fast", Some("Bot b")).await;
        assert_eq!(resp.status(), 200);
        assert!(start.elapsed() < Duration::from_millis(200));
    }

    // -- An aborted waiter leaves that token's state usable after expiry --
    {
        let mock = MockUpstream::new();
        mock.route(
            "GET",
            "/api/v10/limited",
            RouteBehavior::Always(ScriptedResponse {
                status: 429,
                headers: vec![
                    ("x-ratelimit-scope", "global".to_string()),
                    ("retry-after", "0.3".to_string()),
                ],
                body: "{}",
            }),
        );
        mock.route(
            "GET",
            "/api/v10/open",
            RouteBehavior::Always(ScriptedResponse {
                status: 200,
                headers: vec![],
                body: "ok",
            }),
        );
        let base = serve_mock(mock.clone()).await;
        let proxy = spawn_proxy(&base).await;

        // Record a 300ms global cooldown for token A.
        let resp = proxy.get("/api/v10/limited", Some("Bot a")).await;
        assert_eq!(resp.status(), 429);

        // This request for A would wait out the cooldown. A short client timeout
        // drops the future mid-wait, like a disconnect.
        let abort_base = proxy.base.clone();
        let aborted = tokio::time::timeout(Duration::from_millis(50), async {
            TestClient::new()
                .get(format!("{abort_base}/api/v10/open"))
                .header(header::AUTHORIZATION, "Bot a")
                .send()
                .await
        })
        .await;
        assert!(
            aborted.is_err(),
            "request should still be waiting on cooldown"
        );
        // It never left the proxy: a parked request must not reach the upstream.
        assert_eq!(mock.request_count("GET", "/api/v10/open"), 0);

        // Other tokens are unaffected.
        let resp = proxy.get("/api/v10/open", Some("Bot b")).await;
        assert_eq!(resp.status(), 200);

        // After expiry, the aborted token must proceed immediately: no leaked
        // waiter, permit or lock left behind by the cancelled request.
        tokio::time::sleep(Duration::from_millis(350)).await;
        let start = Instant::now();
        let resp = proxy.get("/api/v10/open", Some("Bot a")).await;
        assert_eq!(resp.status(), 200);
        assert!(
            start.elapsed() < Duration::from_millis(200),
            "aborted waiter leaked ratelimit state: {:?}",
            start.elapsed()
        );
    }
}

/// Aborting a client while the proxy is actually sending to the upstream must
/// cancel the upstream request too. The custom upstream sleeps and counts how
/// far its handler got, so a leaked request shows up as `completed == 1`.
#[tokio::test]
async fn abort_while_sending_cancels_upstream_request() {
    let (base, started, completed) = serve_slow_upstream(Duration::from_secs(2)).await;
    let proxy = spawn_proxy(&base).await;
    let proxy_base = proxy.base.clone();

    let task = tokio::spawn(async move {
        TestClient::new()
            .get(format!("{proxy_base}/api/v10/slow"))
            .header(header::AUTHORIZATION, "Bot t")
            .send()
            .await
    });

    // Wait until the upstream handler has really started, so the abort lands
    // during the send rather than before dispatch.
    let deadline = Instant::now() + Duration::from_secs(2);
    while started.load(Ordering::SeqCst) == 0 {
        assert!(
            Instant::now() < deadline,
            "upstream never received the request"
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    }

    task.abort();
    assert!(task.await.is_err());
    assert_eq!(started.load(Ordering::SeqCst), 1);
    assert_eq!(completed.load(Ordering::SeqCst), 0);

    // Control: an un-cancelled request does finish, so the counters are real.
    // Its 2s delay also lets the aborted handler's original delay elapse.
    let resp = TestClient::new()
        .get(format!("{base}/api/v10/slow"))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
    assert_eq!(started.load(Ordering::SeqCst), 2);
    assert_eq!(
        completed.load(Ordering::SeqCst),
        1,
        "cancelled client request left the upstream handler running"
    );
}

/// Cleartext HTTP/2 works over TCP with no TLS and no extra dependencies:
/// hyper's `auto::Builder` detects the h2 preface on the first bytes.
#[tokio::test]
async fn h2c_over_tcp_is_served_as_http2() {
    let mock = MockUpstream::new();
    mock.route(
        "GET",
        "/api/v10/gateway",
        RouteBehavior::Always(ScriptedResponse {
            status: 200,
            headers: vec![],
            body: "tcp-h2",
        }),
    );
    let base = serve_mock(mock.clone()).await;
    let proxy = spawn_proxy(&base).await;
    let port: u16 = proxy.base.rsplit(':').next().unwrap().parse().unwrap();

    let stream = tokio::net::TcpStream::connect(("127.0.0.1", port))
        .await
        .unwrap();
    let (status, version, body) = h2c_get(stream, "/api/v10/gateway").await;

    assert_eq!(status, 200);
    assert_eq!(version, Version::HTTP_2, "proxy should have served HTTP/2");
    assert_eq!(body, "tcp-h2");
}

#[cfg(unix)]
#[tokio::test]
async fn unix_socket_serves_http1_and_http2() {
    // -- Raw HTTP/1.1 over the Unix socket --
    let mock = MockUpstream::new();
    mock.route(
        "GET",
        "/api/v10/foo",
        RouteBehavior::Always(ScriptedResponse {
            status: 200,
            headers: vec![],
            body: "unix-ok",
        }),
    );
    let sock = spawn_unix_proxy(mock, "http1").await;

    let mut stream = tokio::net::UnixStream::connect(&sock.sock_path)
        .await
        .unwrap();
    tokio::io::AsyncWriteExt::write_all(
        &mut stream,
        b"GET /api/v10/foo HTTP/1.1\r\nHost: localhost\r\nAuthorization: Bot t\r\nConnection: close\r\n\r\n",
    )
    .await
    .unwrap();

    let mut buf = Vec::new();
    tokio::io::AsyncReadExt::read_to_end(&mut stream, &mut buf)
        .await
        .unwrap();
    let text = String::from_utf8_lossy(&buf);
    assert!(
        text.starts_with("HTTP/1.1 200"),
        "unexpected response: {text}"
    );
    assert!(text.contains("unix-ok"));
    // No proxy-injected version/retry headers on the wire.
    let lowered = text.to_ascii_lowercase();
    assert!(!lowered.contains("x-inbound-http-version"));
    assert!(!lowered.contains("x-upstream-http-version"));
    assert!(!lowered.contains("x-retries"));

    // -- h2c (cleartext HTTP/2) over the same kind of Unix socket --
    let mock = MockUpstream::new();
    mock.route(
        "GET",
        "/api/v10/gateway",
        RouteBehavior::Always(ScriptedResponse {
            status: 200,
            headers: vec![],
            body: "unix-h2",
        }),
    );
    let sock = spawn_unix_proxy(mock, "h2c").await;

    let stream = tokio::net::UnixStream::connect(&sock.sock_path)
        .await
        .unwrap();
    let (status, version, body) = h2c_get(stream, "/api/v10/gateway").await;

    assert_eq!(status, 200);
    assert_eq!(version, Version::HTTP_2, "proxy should have served HTTP/2");
    assert_eq!(body, "unix-h2");
}

/// A body larger than the old 256 MiB buffering cap would have been rejected
/// with 413 is now streamed through. 1 MiB of `x` is written in pieces over raw
/// TCP with a known Content-Length; the proxy must forward it intact without
/// materialising it in a buffer of its own.
#[tokio::test]
async fn large_body_streams_through_without_buffering() {
    let mock = MockUpstream::new();
    let base = serve_mock(mock.clone()).await;
    let proxy = spawn_proxy(&base).await;
    let port: u16 = proxy.base.rsplit(':').next().unwrap().parse().unwrap();

    const BODY_LEN: usize = 1024 * 1024;
    let mut stream = tokio::net::TcpStream::connect(("127.0.0.1", port))
        .await
        .unwrap();
    tokio::io::AsyncWriteExt::write_all(
        &mut stream,
        format!(
            "POST /api/v10/foo HTTP/1.1\r\nHost: localhost\r\nAuthorization: Bot t\r\nContent-Length: {BODY_LEN}\r\n\r\n"
        )
        .as_bytes(),
    )
    .await
    .unwrap();
    let chunk = vec![b'x'; 64 * 1024];
    for _ in 0..(BODY_LEN / chunk.len()) {
        tokio::io::AsyncWriteExt::write_all(&mut stream, &chunk)
            .await
            .unwrap();
    }

    let mut buf = [0u8; 512];
    let n = tokio::time::timeout(
        Duration::from_secs(10),
        tokio::io::AsyncReadExt::read(&mut stream, &mut buf),
    )
    .await
    .expect("response timed out")
    .unwrap();
    let text = String::from_utf8_lossy(&buf[..n]);
    assert!(
        text.starts_with("HTTP/1.1 200"),
        "unexpected response: {text}"
    );

    let reqs = mock.requests();
    assert_eq!(reqs.len(), 1);
    assert_eq!(reqs[0].method, "POST");
    assert_eq!(
        reqs[0].body.len(),
        BODY_LEN,
        "body length changed in transit"
    );
    assert!(
        reqs[0].body.bytes().all(|b| b == b'x'),
        "streamed body was corrupted"
    );
    assert!(
        reqs[0].has_content_length_header,
        "Content-Length must be re-derived from the size hint"
    );
}

#[tokio::test]
async fn post_with_content_length_body_is_forwarded_intact() {
    let mock = MockUpstream::new();
    let base = serve_mock(mock.clone()).await;
    let proxy = spawn_proxy(&base).await;

    let body = r#"{"content":"a known-length body"}"#;
    let resp = proxy
        .client
        .post(format!("{}/api/v10/channels/123/messages", proxy.base))
        .header(header::AUTHORIZATION, "Bot t")
        .header(header::CONTENT_TYPE, "application/json")
        .body(body)
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);

    let reqs = mock.requests();
    assert_eq!(reqs.len(), 1);
    assert_eq!(reqs[0].method, "POST");
    assert_eq!(reqs[0].body, body);
    assert_eq!(reqs[0].content_type.as_deref(), Some("application/json"));
    assert!(
        reqs[0].has_content_length_header,
        "hyper should re-derive Content-Length from the size hint"
    );
}

#[tokio::test]
async fn post_with_chunked_body_is_forwarded_intact() {
    let mock = MockUpstream::new();
    let base = serve_mock(mock.clone()).await;
    let proxy = spawn_proxy(&base).await;
    let port: u16 = proxy.base.rsplit(':').next().unwrap().parse().unwrap();

    let mut stream = tokio::net::TcpStream::connect(("127.0.0.1", port))
        .await
        .unwrap();
    tokio::io::AsyncWriteExt::write_all(
        &mut stream,
        b"POST /api/v10/channels/123/messages HTTP/1.1\r\nHost: localhost\r\nAuthorization: Bot t\r\nTransfer-Encoding: chunked\r\n\r\n",
    )
    .await
    .unwrap();
    for chunk in [&b"hello "[..], &b"chunked "[..], &b"world"[..]] {
        tokio::io::AsyncWriteExt::write_all(
            &mut stream,
            format!("{:x}\r\n", chunk.len()).as_bytes(),
        )
        .await
        .unwrap();
        tokio::io::AsyncWriteExt::write_all(&mut stream, chunk)
            .await
            .unwrap();
        tokio::io::AsyncWriteExt::write_all(&mut stream, b"\r\n")
            .await
            .unwrap();
    }
    tokio::io::AsyncWriteExt::write_all(&mut stream, b"0\r\n\r\n")
        .await
        .unwrap();

    let mut buf = [0u8; 512];
    let n = tokio::time::timeout(
        Duration::from_secs(5),
        tokio::io::AsyncReadExt::read(&mut stream, &mut buf),
    )
    .await
    .expect("response timed out")
    .unwrap();
    let text = String::from_utf8_lossy(&buf[..n]);
    assert!(
        text.starts_with("HTTP/1.1 200"),
        "unexpected response: {text}"
    );

    let reqs = mock.requests();
    assert_eq!(reqs.len(), 1);
    assert_eq!(reqs[0].method, "POST");
    assert_eq!(reqs[0].body, "hello chunked world");
    assert!(
        !reqs[0].has_content_length_header,
        "an unknown-length stream must stay chunked, not gain a Content-Length"
    );
}

#[tokio::test]
async fn get_without_body_has_no_content_length() {
    let mock = MockUpstream::new();
    let base = serve_mock(mock.clone()).await;
    let proxy = spawn_proxy(&base).await;

    let resp = proxy.get("/api/v10/gateway", Some("Bot t")).await;
    assert_eq!(resp.status(), 200);

    let reqs = mock.requests();
    assert_eq!(reqs.len(), 1);
    assert_eq!(reqs[0].method, "GET");
    assert!(reqs[0].body.is_empty(), "GET must not gain a body");
    assert!(
        !reqs[0].has_content_length_header,
        "attaching the empty Incoming must not produce a spurious Content-Length"
    );
}

#[tokio::test]
async fn upstream_x_retries_header_is_preserved() {
    // -- An upstream-supplied x-retries passes through untouched --
    let mock = MockUpstream::new();
    mock.route(
        "GET",
        "/api/v10/foo",
        RouteBehavior::Always(ScriptedResponse {
            status: 200,
            headers: vec![("x-retries", "999".to_string())],
            body: "ok",
        }),
    );
    let base = serve_mock(mock.clone()).await;
    let proxy = spawn_proxy(&base).await;

    let resp = proxy.get("/api/v10/foo", Some("Bot t")).await;
    assert_eq!(resp.status(), 200);
    assert_eq!(
        resp.headers().get("x-retries").unwrap(),
        "999",
        "an upstream-supplied x-retries must pass through unchanged"
    );
    assert_eq!(resp.text().await.unwrap(), "ok");

    // -- It is preserved on a 429 that is passed straight through too --
    let mock = MockUpstream::new();
    mock.route(
        "GET",
        "/api/v10/limited",
        RouteBehavior::Always(ScriptedResponse {
            status: 429,
            headers: vec![
                ("x-retries", "999".to_string()),
                ("x-ratelimit-scope", "user".to_string()),
            ],
            body: "rate-limited",
        }),
    );
    let base = serve_mock(mock).await;
    let proxy = spawn_proxy(&base).await;

    let resp = proxy.get("/api/v10/limited", Some("Bot t")).await;
    assert_eq!(resp.status(), 429);
    assert_eq!(
        resp.headers().get("x-retries").unwrap(),
        "999",
        "an upstream-supplied x-retries must pass through, even on a 429"
    );
    assert_eq!(resp.text().await.unwrap(), "rate-limited");
}

#[tokio::test]
async fn legacy_global_429_without_scope_records_cooldown() {
    let mock = MockUpstream::new();
    mock.route(
        "GET",
        "/api/v10/legacy",
        RouteBehavior::Always(ScriptedResponse {
            status: 429,
            headers: vec![
                ("x-ratelimit-global", "true".to_string()),
                ("retry-after", "0.2".to_string()),
            ],
            body: "{}",
        }),
    );
    let base = serve_mock(mock.clone()).await;
    let proxy = spawn_proxy(&base).await;

    let resp = proxy.get("/api/v10/legacy", Some("Bot t")).await;
    assert_eq!(resp.status(), 429);

    // No scope header, but the legacy flag must still be parsed for a 429 and
    // must record a cooldown for this token.
    let start = Instant::now();
    let resp = proxy.get("/api/v10/legacy", Some("Bot t")).await;
    assert_eq!(resp.status(), 429);
    assert!(
        start.elapsed() >= Duration::from_millis(150),
        "legacy global flag should have recorded a cooldown, took {:?}",
        start.elapsed()
    );
}

#[tokio::test]
async fn retry_after_on_503_is_ignored() {
    let mock = MockUpstream::new();
    mock.route(
        "GET",
        "/api/v10/flaky",
        RouteBehavior::Always(ScriptedResponse {
            status: 503,
            headers: vec![
                ("retry-after", "0.2".to_string()),
                ("x-ratelimit-global", "true".to_string()),
            ],
            body: "unavailable",
        }),
    );
    let base = serve_mock(mock.clone()).await;
    let proxy = spawn_proxy(&base).await;

    let start = Instant::now();
    let resp = proxy.get("/api/v10/flaky", Some("Bot t")).await;
    assert_eq!(resp.status(), 503);
    assert_eq!(resp.text().await.unwrap(), "unavailable");
    // No retry and no cooldown: these headers are only parsed for 429s.
    assert_eq!(mock.request_count("GET", "/api/v10/flaky"), 1);
    assert!(
        start.elapsed() < Duration::from_millis(150),
        "503 must not wait, took {:?}",
        start.elapsed()
    );

    let start = Instant::now();
    let resp = proxy.get("/api/v10/flaky", Some("Bot t")).await;
    assert_eq!(resp.status(), 503);
    assert!(
        start.elapsed() < Duration::from_millis(150),
        "503 must not record a cooldown, took {:?}",
        start.elapsed()
    );
}

#[tokio::test]
async fn passed_through_429_records_global_cooldown() {
    let mock = MockUpstream::new();
    mock.route(
        "GET",
        "/api/v10/exhausted",
        RouteBehavior::Always(ScriptedResponse {
            status: 429,
            headers: vec![
                ("x-ratelimit-scope", "global".to_string()),
                ("retry-after", "0.2".to_string()),
            ],
            body: "rate-limited",
        }),
    );
    let base = serve_mock(mock.clone()).await;
    let proxy = spawn_proxy(&base).await;

    // The single upstream 429 is passed straight through to the caller.
    let resp = proxy.get("/api/v10/exhausted", Some("Bot t")).await;
    assert_eq!(resp.status(), 429);
    assert_eq!(resp.text().await.unwrap(), "rate-limited");
    assert_eq!(mock.request_count("GET", "/api/v10/exhausted"), 1);

    // It is still classified as a global 429, so a cooldown is recorded for
    // this token: the next request waits it out before dispatching.
    let start = Instant::now();
    let resp = proxy.get("/api/v10/exhausted", Some("Bot t")).await;
    assert_eq!(resp.status(), 429);
    assert!(
        start.elapsed() >= Duration::from_millis(150),
        "passed-through 429 should have recorded a cooldown, took {:?}",
        start.elapsed()
    );
    assert_eq!(mock.request_count("GET", "/api/v10/exhausted"), 2);
}

#[tokio::test]
async fn upstream_headers_pass_through_and_duplicates_survive() {
    let mock = MockUpstream::new();
    mock.route(
        "GET",
        "/api/v10/headers",
        RouteBehavior::Always(ScriptedResponse {
            status: 200,
            headers: vec![
                ("x-upstream-http-version", "9.9".to_string()),
                ("x-retries", "3".to_string()),
                ("set-cookie", "a=1".to_string()),
                ("set-cookie", "b=2".to_string()),
                ("authorization", "leaked".to_string()),
            ],
            body: "ok",
        }),
    );
    let base = serve_mock(mock).await;
    let proxy = spawn_proxy(&base).await;

    let resp = proxy.get("/api/v10/headers", Some("Bot t")).await;
    assert_eq!(resp.status(), 200);
    // Upstream-supplied version/retry headers pass through unchanged; the
    // proxy injects none of its own.
    assert_eq!(
        resp.headers().get("x-upstream-http-version").unwrap(),
        "9.9"
    );
    assert_eq!(resp.headers().get("x-retries").unwrap(), "3");
    assert!(!resp.headers().contains_key("x-inbound-http-version"));
    // Hop-by-hop response headers are still stripped.
    assert!(!resp.headers().contains_key("authorization"));
    let cookies: Vec<_> = resp.headers().get_all("set-cookie").iter().collect();
    assert_eq!(
        cookies.len(),
        2,
        "duplicate headers must survive the filter"
    );
    assert_eq!(cookies[0], "a=1");
    assert_eq!(cookies[1], "b=2");
    assert_eq!(resp.text().await.unwrap(), "ok");
}

#[tokio::test]
async fn reject_on_ratelimit_is_a_noop_without_the_header() {
    let mock = MockUpstream::new();
    mock.route(
        "GET",
        "/api/v10/gateway",
        RouteBehavior::Always(ScriptedResponse {
            status: 200,
            headers: vec![],
            body: "ok",
        }),
    );
    let base = serve_mock(mock).await;
    let proxy = spawn_proxy(&base).await;

    let resp = proxy.get("/api/v10/gateway", Some("Bot t")).await;
    assert_eq!(resp.status(), 200);
    assert!(!resp.headers().contains_key("x-rejected-by-proxy"));
}

#[tokio::test]
async fn reject_on_ratelimit_returns_429_during_global_cooldown() {
    let mock = MockUpstream::new();
    mock.route(
        "GET",
        "/api/v10/limited",
        RouteBehavior::Always(ScriptedResponse {
            status: 429,
            headers: vec![
                ("x-ratelimit-scope", "global".to_string()),
                ("retry-after", "30".to_string()),
            ],
            body: "{}",
        }),
    );
    let base = serve_mock(mock).await;
    let proxy = spawn_proxy(&base).await;

    // First request records the 30s cooldown (passes through).
    let first = proxy.get("/api/v10/limited", Some("Bot a")).await;
    assert_eq!(first.status(), 429);
    let _ = first.text().await;

    // Second request with the header must be rejected immediately, not wait.
    let start = Instant::now();
    let rejected = proxy
        .client
        .get(format!("{}/api/v10/limited", proxy.base))
        .header(header::AUTHORIZATION, "Bot a")
        .header(
            http::HeaderName::from_static("x-reject-on-ratelimit"),
            "true",
        )
        .send()
        .await
        .unwrap();
    assert_eq!(rejected.status(), 429);
    assert!(
        start.elapsed() < Duration::from_millis(500),
        "took {:?}",
        start.elapsed()
    );
    assert_eq!(
        rejected.headers().get("x-rejected-by-proxy").unwrap(),
        "true"
    );
    assert!(rejected.headers().contains_key(header::RETRY_AFTER));
}

/// Regression test for the streamed-body rate-limit bypass.
///
/// When a request's body errors after dispatch, the proxy finalizes its
/// permit in the error arm of `handle_request`. Finalizing with `drop` makes
/// twilight treat the permit as a *cancellation*: it refunds the global
/// budget slot and immediately releases the next request parked on the same
/// endpoint queue. With many stale bodies queued, every failure refunds a
/// slot and the whole queue is dispatched in milliseconds, bypassing the
/// configured rate limit. Finalizing with `complete(None)` spends the slot
/// instead, so parked requests stay queued until the budget actually resets.
///
/// The private actor internals are not observable, but the permit lifecycle
/// is fully exposed through twilight's public API, so the invariant the fix
/// relies on is reproduced directly: hold the only global slot, park a batch
/// of requests behind it on one endpoint, and finalize each dispatched
/// permit the way the proxy's error arm does for a body that errored.
#[tokio::test]
async fn failed_streamed_request_does_not_refund_its_rate_limit_permit() {
    use twilight_http_ratelimiting::{Endpoint, Method, Permit, RateLimiter};

    fn endpoint() -> Endpoint {
        Endpoint {
            method: Method::Post,
            path: "channels/1/messages".to_owned(),
        }
    }

    /// Drives a limiter with `parked` requests queued behind one held slot.
    /// Each permit that gets dispatched is finalized with `finalize`,
    /// simulating the proxy's error arm for a body that errored on dispatch.
    /// Returns how many parked requests were dispatched within the window.
    async fn dispatched_with(parked: usize, finalize: impl Fn(Permit)) -> usize {
        // A global budget of one makes the refund effect unambiguous.
        let limiter = RateLimiter::new(1);

        // Occupy the only global slot. With the endpoint serialized, every
        // subsequent acquire for the same path parks in that endpoint's queue.
        let held = limiter.acquire(endpoint()).await;
        let mut queued: Vec<_> = (0..parked).map(|_| limiter.acquire(endpoint())).collect();

        // First failure: finalize the held permit the way the error arm does.
        finalize(held);

        // Walk the queue in FIFO order. A permit dispatched within the short
        // window is finalized the same way; if none arrives, the budget was
        // not refunded and the burst stopped.
        let mut dispatched = 0;
        for fut in &mut queued {
            match tokio::time::timeout(Duration::from_millis(50), fut).await {
                Ok(permit) => {
                    dispatched += 1;
                    finalize(permit);
                }
                Err(_) => break,
            }
        }
        dispatched
    }

    // Buggy behaviour: dropping refunds every slot, so the entire queue is
    // released immediately (the stress-test burst).
    assert_eq!(
        dispatched_with(8, drop).await,
        8,
        "a dropped permit must refund — this demonstrates the bug"
    );

    // Fixed behaviour: complete(None) spends the slot, so not even one parked
    // request is released before the global timer fires (1s, far beyond the
    // 50ms window).
    assert_eq!(
        dispatched_with(8, |permit| permit.complete(None)).await,
        0,
        "a completed permit must not refund: parked requests must stay queued"
    );
}

/// A multi-megabyte upstream response must stream through with both its
/// declared length and every byte intact. The upstream uses a known-length
/// body, so a correct proxy re-derives the same `Content-Length` after
/// stripping the upstream's copy.
#[tokio::test]
async fn large_response_streams_through_intact() {
    const LEN: usize = 3 * 1024 * 1024;
    let expected = pattern_bytes(LEN);
    let body = expected.clone();
    let base = serve_body_mock(move || {
        Response::builder()
            .status(200)
            .body(Full::new(body.clone()).boxed())
            .unwrap()
    })
    .await;
    let proxy = spawn_proxy(&base).await;
    let port = proxy_port(&proxy);

    let (status, headers, got, trailers) =
        tokio::time::timeout(Duration::from_secs(15), h1_collect(port, "/api/v10/large"))
            .await
            .expect("large response timed out");

    assert_eq!(status, 200);
    assert_eq!(
        headers
            .get(header::CONTENT_LENGTH)
            .expect("Content-Length must be present for a known-length body")
            .to_str()
            .unwrap()
            .parse::<usize>()
            .unwrap(),
        LEN,
        "Content-Length must describe the streamed body exactly"
    );
    assert_eq!(got.len(), LEN, "body length changed in transit");
    assert_eq!(got, expected, "large streamed body was corrupted");
    assert!(trailers.is_none());
}

/// A client that reads only a few bytes and disconnects must not wedge the
/// proxy. The upstream stalls after its first chunk, so the disconnect lands
/// while the proxy is still streaming. A subsequent request must then succeed
/// within a bounded time, proving the connection task exited and the proxy is
/// still accepting traffic.
#[tokio::test]
async fn client_disconnect_mid_response_does_not_hang_proxy() {
    let hits = Arc::new(AtomicUsize::new(0));
    let first_chunk = Bytes::from_static(b"stream-start-");
    let rest = pattern_bytes(1024 * 1024);
    let chunks = vec![first_chunk, rest];
    let hits_mock = Arc::clone(&hits);
    let base = serve_body_mock(move || {
        hits_mock.fetch_add(1, Ordering::SeqCst);
        // No delay before the first chunk; a 300ms stall before the second.
        let delays = vec![Duration::ZERO, Duration::from_millis(300)];
        Response::builder()
            .status(200)
            .body(scripted_body(chunks.clone(), delays, None))
            .unwrap()
    })
    .await;
    let proxy = spawn_proxy(&base).await;
    let port = proxy_port(&proxy);

    tokio::time::timeout(Duration::from_secs(10), async {
        // Read only the status line / headers (and perhaps the first bytes),
        // then drop the socket mid-stream.
        let mut stream = TcpStream::connect(("127.0.0.1", port)).await.unwrap();
        stream
            .write_all(
                b"GET /api/v10/stream HTTP/1.1\r\nHost: localhost\r\nAuthorization: Bot t\r\n\r\n",
            )
            .await
            .unwrap();
        let mut buf = [0u8; 128];
        let n = stream.read(&mut buf).await.unwrap();
        assert!(
            String::from_utf8_lossy(&buf[..n]).starts_with("HTTP/1.1 200"),
            "unexpected response: {}",
            String::from_utf8_lossy(&buf[..n])
        );
        drop(stream);

        // Give the proxy a moment to hit the write error from the dropped
        // socket; the upstream is still stalled at this point.
        tokio::time::sleep(Duration::from_millis(50)).await;

        // A brand-new request must go through and finish, not hang.
        let resp = TestClient::new()
            .get(format!("{}/api/v10/stream", proxy.base))
            .header(header::AUTHORIZATION, "Bot t")
            .timeout(Duration::from_secs(5))
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), 200);
        let body = resp.bytes().await.unwrap();
        assert_eq!(body.len(), "stream-start-".len() + 1024 * 1024);
        assert!(
            body.starts_with(b"stream-start-"),
            "subsequent response body was corrupted"
        );
    })
    .await
    .expect("client-disconnect scenario timed out");

    assert_eq!(
        hits.load(Ordering::SeqCst),
        2,
        "both the dropped request and the follow-up must have reached the upstream"
    );
}

/// A chunked upstream response (no `Content-Length`) must stay chunked: the
/// proxy must not inject a spurious `Content-Length`, and the body must arrive
/// byte-for-byte intact.
#[tokio::test]
async fn chunked_upstream_response_has_no_content_length() {
    const TOTAL: usize = 256 * 1024;
    let expected = pattern_bytes(TOTAL);
    let chunks: Vec<Bytes> = expected
        .chunks(8 * 1024)
        .map(Bytes::copy_from_slice)
        .collect();
    let delays = vec![Duration::ZERO; chunks.len()];
    let base = serve_body_mock(move || {
        Response::builder()
            .status(200)
            .body(scripted_body(chunks.clone(), delays.clone(), None))
            .unwrap()
    })
    .await;
    let proxy = spawn_proxy(&base).await;
    let port = proxy_port(&proxy);

    let (status, headers, got, trailers) = tokio::time::timeout(
        Duration::from_secs(10),
        h1_collect(port, "/api/v10/chunked"),
    )
    .await
    .expect("chunked response timed out");

    assert_eq!(status, 200);
    assert!(
        !headers.contains_key(header::CONTENT_LENGTH),
        "an unknown-length stream must not gain a Content-Length: {headers:?}"
    );
    assert_eq!(got.len(), TOTAL);
    assert_eq!(got, expected, "chunked body was corrupted");
    assert!(trailers.is_none());
}

/// Trailers carried by the upstream's streaming body must survive the proxy
/// rather than being dropped with the old buffering path. This is exercised
/// over h2c, where trailers are independent HEADERS frames.
///
/// Note: the same assertion cannot be made over HTTP/1.1 with the current
/// proxy — it strips the `Trailer` response header as hop-by-hop, and hyper's
/// HTTP/1 server only encodes trailers declared by that header.
#[tokio::test]
async fn upstream_trailers_are_forwarded() {
    let base = serve_trailers_upstream().await;
    let proxy = spawn_proxy(&base).await;
    let port = proxy_port(&proxy);

    let stream = TcpStream::connect(("127.0.0.1", port)).await.unwrap();
    let (status, version, got, trailers) = tokio::time::timeout(
        Duration::from_secs(10),
        h2c_collect_with_trailers(stream, "/api/v10/trailers"),
    )
    .await
    .expect("trailers response timed out");

    assert_eq!(status, 200);
    assert_eq!(version, Version::HTTP_2);
    assert_eq!(
        got,
        Bytes::from_static(b"body-with-trailers"),
        "body preceding the trailers was corrupted"
    );
    let trailers = trailers.expect("upstream trailers must reach the client");
    assert_eq!(trailers.get("x-checksum").unwrap(), "abc123");
}

/// An h2c (HTTP/2 prior knowledge) request must receive a streamed response
/// intact. The upstream is plain HTTP/1.1; the proxy translates the stream to
/// HTTP/2 on the way out.
#[tokio::test]
async fn h2c_prior_knowledge_receives_streamed_response_intact() {
    const LEN: usize = 512 * 1024;
    let expected = pattern_bytes(LEN);
    let body = expected.clone();
    let base = serve_body_mock(move || {
        Response::builder()
            .status(200)
            .body(Full::new(body.clone()).boxed())
            .unwrap()
    })
    .await;
    let proxy = spawn_proxy(&base).await;
    let port = proxy_port(&proxy);

    let stream = TcpStream::connect(("127.0.0.1", port)).await.unwrap();
    let (status, version, body) = tokio::time::timeout(
        Duration::from_secs(10),
        h2c_get(stream, "/api/v10/h2-stream"),
    )
    .await
    .expect("h2c streamed response timed out");

    assert_eq!(status, 200);
    assert_eq!(version, Version::HTTP_2, "proxy should have served HTTP/2");
    assert_eq!(body.len(), LEN, "h2c body length changed in transit");
    assert_eq!(body.as_bytes(), expected.as_ref(), "h2c body was corrupted");
}
