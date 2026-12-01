//! Ratelimited HTTP proxy for the Discord REST API.
//!
//! See [`proxy`] for the request path, [`ratelimiter_map`] for per-token
//! state, and [`metrics`] for the optional Prometheus endpoint.

pub mod config;
pub mod metrics;
pub mod proxy;
pub mod ratelimiter_map;
pub mod route;
