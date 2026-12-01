//! Metrics exposition tests.
//!
//! These assert what an operator actually queries: which routes are in use,
//! and which status codes they return.

#[cfg(feature = "metrics")]
mod common;

#[cfg(feature = "metrics")]
mod metrics_tests {
    use super::common::TestClient;
    use std::{sync::Arc, time::Duration};

    use bytes::Bytes;
    use discord_proxy_http::{metrics::Metrics, proxy, ratelimiter_map::RatelimiterMap};
    use http_body_util::{BodyExt, Full, combinators::BoxBody};
    use hyper::body::Incoming;
    use hyper::{Request, Response};
    use tokio::net::TcpListener;
    use tokio_util::sync::CancellationToken;
    use url::Url;

    type TestBody = BoxBody<Bytes, std::convert::Infallible>;

    fn scripted_response(status: u16, body: &'static str) -> Response<TestBody> {
        Response::builder()
            .status(status)
            .body(Full::new(Bytes::from_static(body.as_bytes())).boxed())
            .unwrap()
    }

    /// Serves a mock upstream that always answers with `status`.
    async fn serve_mock(status: u16) -> String {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        tokio::spawn(async move {
            loop {
                let Ok((stream, _)) = listener.accept().await else {
                    continue;
                };
                tokio::spawn(async move {
                    let service =
                        hyper::service::service_fn(move |_req: Request<Incoming>| async move {
                            Ok::<_, std::convert::Infallible>(scripted_response(status, "ok"))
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

    /// Boots a proxy plus a metrics listener and returns
    /// `(client, proxy_base, metrics_base)`.
    async fn spawn(upstream_status: u16) -> (TestClient, String, String) {
        let handle = discord_proxy_http::metrics::install();
        let metrics_listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("metrics bind");
        let metrics_port = metrics_listener.local_addr().unwrap().port();
        tokio::spawn(proxy::serve_metrics(
            metrics_listener,
            (handle, CancellationToken::new()),
        ));

        let base = serve_mock(upstream_status).await;
        let proxy_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let proxy_port = proxy_listener.local_addr().unwrap().port();

        // These tests install a recorder, so enable instrumentation explicitly.
        let metrics = Metrics::new().with_enabled(true);
        let state = Arc::new(RatelimiterMap::new(
            Duration::from_secs(3600),
            None,
            metrics,
        ));
        // `serve` takes the pooled upstream client; `client` below stays a
        // plain HTTP client used only by the test to make requests.
        let upstream = proxy::build_client(Duration::from_secs(30), false);
        let client = TestClient::new();
        let du = Arc::new(Url::parse(&base).unwrap());
        tokio::spawn(proxy::serve(
            proxy_listener,
            state,
            du,
            upstream,
            None,
            (metrics, CancellationToken::new(), CancellationToken::new()),
        ));

        (
            client,
            format!("http://127.0.0.1:{proxy_port}"),
            format!("http://127.0.0.1:{metrics_port}"),
        )
    }

    async fn scrape(client: &TestClient, metrics_base: &str) -> String {
        let resp = client
            .get(format!("{metrics_base}/metrics"))
            .send()
            .await
            .expect("metrics request");
        assert_eq!(resp.status(), 200);
        resp.text().await.expect("metrics body")
    }

    #[tokio::test]
    async fn metrics_scrape_exposes_bounded_route_labels() {
        let (client, proxy_base, metrics_base) = spawn(200).await;

        // -- Counters are exposed; credentials never are --
        let resp = client
            .get(format!("{proxy_base}/api/v10/test"))
            .send()
            .await
            .expect("proxy request");
        assert_eq!(resp.status(), 200);

        let body = scrape(&client, &metrics_base).await;
        assert!(
            body.contains("discord_proxy_incoming_requests_total"),
            "missing request counter in: {body}"
        );
        assert!(
            body.contains("discord_proxy_upstream_responses_total"),
            "missing upstream counter in: {body}"
        );
        assert!(
            !body.contains("Bot test-token"),
            "authorization header leaked into metrics"
        );

        // -- Snowflakes collapse to the normalised route template --
        // Two different snowflakes on the same route template, using values
        // unique to this test so a concurrently running test cannot produce
        // them.
        for channel in ["700000000000000001", "700000000000000002"] {
            let resp = client
                .get(format!("{proxy_base}/api/v10/channels/{channel}/messages"))
                .send()
                .await
                .expect("proxy request");
            assert_eq!(resp.status(), 200);
        }

        let body = scrape(&client, &metrics_base).await;
        assert!(
            body.contains(r#"route="/channels/{id}/messages""#),
            "missing normalised route label in: {body}"
        );
        // Raw snowflakes must not appear as label values.
        assert!(
            !body.contains("700000000000000001") && !body.contains("700000000000000002"),
            "raw snowflake leaked into metrics: {body}"
        );

        // -- Webhook tokens are masked, never labelled --
        // A webhook token is a credential in the URL path.
        const TOKEN: &str = "MTIzNDU2Nzg5MDEyMzQ1Njc4.GsBcVa";
        let resp = client
            .post(format!("{proxy_base}/api/v10/webhooks/12345/{TOKEN}"))
            .send()
            .await
            .expect("proxy request");
        assert_eq!(resp.status(), 200);

        let body = scrape(&client, &metrics_base).await;
        assert!(
            !body.contains(TOKEN),
            "webhook token leaked into metrics: {body}"
        );
        assert!(
            body.contains(r#"route="/webhooks/{id}/{token}""#),
            "missing masked webhook route in: {body}"
        );
    }

    #[tokio::test]
    async fn response_status_is_labelled_per_route() {
        // Upstream answers 401 for every request.
        let (client, proxy_base, metrics_base) = spawn(401).await;

        let resp = client
            .get(format!("{proxy_base}/api/v10/users/@me"))
            .send()
            .await
            .expect("proxy request");
        assert_eq!(resp.status(), 401);

        let body = scrape(&client, &metrics_base).await;
        // This is the "am I getting too many 401s" signal, broken down by route.
        assert!(
            body.contains(r#"discord_proxy_upstream_responses_total{method="GET",route="/users/@me",status="401",canonical_reason="Unauthorized"}"#),
            "missing per-route 401 counter in: {body}"
        );
    }

    #[tokio::test]
    async fn histogram_route_label_is_always_present() {
        let (client, proxy_base, metrics_base) = spawn(200).await;

        // A route unique to this test, so the assertion cannot pick up a
        // histogram recorded by a concurrently running test.
        let resp = client
            .get(format!("{proxy_base}/api/v10/histogram-route-probe"))
            .send()
            .await
            .expect("proxy request");
        assert_eq!(resp.status(), 200);

        let body = scrape(&client, &metrics_base).await;
        let lines: Vec<&str> = body
            .lines()
            .filter(|l| l.starts_with("discord_proxy_request_duration_seconds_bucket"))
            .filter(|l| l.contains(r#"route="/histogram-route-probe""#))
            .collect();
        assert!(
            !lines.is_empty(),
            "request duration histogram should always carry a route label in: {body}"
        );
    }
}
