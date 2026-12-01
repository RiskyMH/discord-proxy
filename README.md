# discord-proxy-rs

> Note: This is a work-in-progress. The API and protocol are not stable yet.

Two small Rust proxies that sit between your bot and Discord. Point your bot at
them instead of Discord directly and it can be stateless and disposable.

| | [`http/`](http/README.md) | [`ws/`](ws/README.md) |
|---|---|---|
| Talks to | Discord REST API | Discord Gateway |
| Your client uses | HTTP over TCP or a Unix socket | Line protocol over TCP or a Unix socket |
| Owns | Per-token rate limits, global-429 cooldowns | Shards, sessions, event queue, filters |
| State on disk | None | Sessions, queued events, bot config, watched filters |

Clients are trusted: whoever can reach a proxy socket can register a bot with
its token and read its events. Keep the sockets local to the host or container
network; do not publish them. Cache directories and sockets are created with
owner-only permissions.

With the default `metrics` feature, both expose Prometheus metrics on a
**separate** listener, off until you set the matching `*_METRICS_PORT` env var.
Each crate ships a Grafana dashboard.

## Run

Fastest way to see both with a real bot is the
[Docker Compose example](example/README.md).

Or run either proxy directly. Both are configured entirely through environment
variables.

```bash
# REST proxy — TCP on 0.0.0.0:3000
HTTP_SOCKET=3000 cargo run -p discord-proxy-http

# Gateway proxy — Unix socket
WS_SOCKET=/tmp/discord-ws.sock cargo run -p discord-proxy-ws
```

See the crate READMEs for the full configuration reference and protocol details.

---

By [RiskyMH](https://riskymh.dev) and designed for [Honeypot](https://github.com/riskymh/honeypot)
