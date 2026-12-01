#![allow(dead_code)] // each integration test crate uses a different subset

//! Minimal hyper-based HTTP client for integration tests.
//!
//! The tests point at local `http://` mocks, so a plain `HttpConnector` is
//! enough — no TLS stack, and no separate client crate.

use bytes::Bytes;
use http::{HeaderMap, HeaderName, HeaderValue, Method, Request};
use http_body_util::{BodyExt, Full};
use hyper_util::client::legacy::{Client, connect::HttpConnector};
use hyper_util::rt::TokioExecutor;
use std::time::Duration;

type Error = Box<dyn std::error::Error + Send + Sync>;

#[derive(Clone)]
pub struct TestClient {
    inner: Client<HttpConnector, Full<Bytes>>,
}

impl TestClient {
    pub fn new() -> Self {
        Self {
            inner: Client::builder(TokioExecutor::new()).build_http(),
        }
    }

    pub fn get(&self, url: impl AsRef<str>) -> TestRequest<'_> {
        self.request(Method::GET, url)
    }

    pub fn post(&self, url: impl AsRef<str>) -> TestRequest<'_> {
        self.request(Method::POST, url)
    }

    pub fn request(&self, method: Method, url: impl AsRef<str>) -> TestRequest<'_> {
        TestRequest {
            client: &self.inner,
            method,
            uri: url.as_ref().to_owned(),
            headers: HeaderMap::new(),
            body: Bytes::new(),
            timeout: None,
        }
    }
}

pub struct TestRequest<'a> {
    client: &'a Client<HttpConnector, Full<Bytes>>,
    method: Method,
    uri: String,
    headers: HeaderMap,
    body: Bytes,
    timeout: Option<Duration>,
}

impl TestRequest<'_> {
    pub fn header(mut self, name: HeaderName, value: impl AsRef<str>) -> Self {
        self.headers
            .insert(name, HeaderValue::from_str(value.as_ref()).unwrap());
        self
    }

    pub fn body(mut self, body: impl AsRef<str>) -> Self {
        self.body = Bytes::copy_from_slice(body.as_ref().as_bytes());
        self
    }

    pub fn timeout(mut self, duration: Duration) -> Self {
        self.timeout = Some(duration);
        self
    }

    pub async fn send(self) -> Result<TestResponse, Error> {
        let mut request = Request::builder()
            .method(self.method)
            .uri(&self.uri)
            .body(Full::new(self.body))?;
        *request.headers_mut() = self.headers;

        let future = self.client.request(request);
        let response = match self.timeout {
            Some(duration) => tokio::time::timeout(duration, future).await?,
            None => future.await,
        }?;
        let status = response.status().as_u16();
        let headers = response.headers().clone();
        let body = response.into_body().collect().await?.to_bytes();
        Ok(TestResponse {
            status,
            headers,
            body,
        })
    }
}

pub struct TestResponse {
    status: u16,
    headers: HeaderMap,
    body: Bytes,
}

impl TestResponse {
    pub fn status(&self) -> u16 {
        self.status
    }

    pub fn headers(&self) -> &HeaderMap {
        &self.headers
    }

    pub async fn text(self) -> Result<String, Error> {
        Ok(String::from_utf8_lossy(&self.body).into_owned())
    }

    pub async fn bytes(self) -> Result<Bytes, Error> {
        Ok(self.body)
    }
}
