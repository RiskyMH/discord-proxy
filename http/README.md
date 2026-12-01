# discord-proxy-http

Rate-limited HTTP proxy for the [Discord REST API](https://discord.com/developers/docs/reference).
Point your bot's REST client at it instead of `discord.com`. Method, path, query
and body pass through; safe headers are forwarded, hop-by-hop headers are
dropped, and `Host`, `Authorization` and `Content-Length` are rebuilt or
stripped as required.

## Quick start

```bash
HTTP_SOCKET=3000 cargo run -p discord-proxy-http              # TCP on 0.0.0.0:3000
HTTP_SOCKET=/tmp/discord-http.sock cargo run -p discord-proxy-http   # Unix socket
```

## Environment variables

| Variable | Default | Description |
|---|---|---|
| `HTTP_SOCKET` | — (required) | Bare port → TCP `0.0.0.0:<port>`; anything else → Unix socket path |
| `HTTP_DISCORD_URL` | `https://discord.com` | Upstream base URL; client paths are appended verbatim (e.g. `/api/v10/...`) |
| `HTTP_REQUEST_TIMEOUT_MS` | `30000` | Deadline for upstream response headers; the response body streams without a deadline |
| `HTTP_GLOBAL_RATE_LIMIT` | Twilight default (50/s) | Per-token global budget; must be > 0 when set |
| `HTTP_TOKEN_DECAY` | `3600` | Seconds before unused token state is evicted |
| `HTTP_TOKEN_CACHE_SIZE` | unlimited | Soft cap on cached token states; must be > 0 when set |
| `HTTP_METRICS_PORT` | — (off) | Enables Prometheus metrics on a separate `0.0.0.0` listener |
| `DISABLE_HTTP2` | — (unset) | When set, use HTTP/1.1 upstream instead of negotiating HTTP/2 |

## Rate limiting

- **429s pass through.** The proxy never retries. It sends Discord's real
  status, body and rate-limit headers to the client, which owns its retry
  policy.
- **Global 429s are coordinated.** When one token is globally limited, every
  request for that token waits out the cooldown before being dispatched.
  Cooldowns are only extended, never shortened.
- **Per-token isolation.** Each `Authorization` value has an independent
  limiter; requests without one share a single anonymous state.
- **Fail-fast option.** `x-reject-on-ratelimit: true` returns a synthetic `429`
  with `retry-after` immediately instead of waiting out a limit; other values
  are ignored.
- **Live state is never evicted.** Entries are removed only when unreferenced,
  so the cache cap is a soft limit under load. Set it comfortably above your
  real token count — a fresh limiter has lost its learned buckets.

## Metrics

Metrics are served at `http://<host>:<port>/metrics`, never on the proxy socket.
The `metrics` feature is compiled in by default.

Request/response counters and duration histograms carry both `method` and
`route`; upstream responses also carry `status` and `canonical_reason`.
Operational counters are unlabelled except proxy errors (`status`). Snowflake
IDs become `{id}` and webhook/interaction tokens become `{token}` — those
tokens are credentials.

```promql
# Requests per second by method and route
sum by (method, route) (rate(discord_proxy_incoming_requests_total[5m]))

# Which routes are returning 401s
sum by (method, route) (rate(discord_proxy_upstream_responses_total{status="401"}[5m]))

# Rate limits by method, route and scope
sum by (method, route, scope) (rate(discord_proxy_429_total[5m]))

# Rate-limit wait count is the histogram's _count (no separate counter)
sum(rate(discord_proxy_ratelimit_wait_seconds_count[5m]))
```

[`dashboard.json`](dashboard.json) is a ready-to-import Grafana dashboard with
a `Route` template variable.

## Caveats

- Not a general HTTP CONNECT proxy — only forwards to the configured Discord URL.
- HTTP/2 over Unix sockets requires h2c prior knowledge (no TLS ALPN).
- Request and response bodies stream straight through without buffering, so
  memory is bounded by backpressure and there is no fixed per-request cap.
  Response headers reach the client as soon as upstream sends them; an upstream
  error after headers cannot change the status code.

## Logging

INFO for this proxy, WARN for all `twilight*` targets — their INFO logs expose
rate-limit bucket internals. The filter is a prefix match on the target;
`RUST_LOG` is not parsed.
