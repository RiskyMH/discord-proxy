# Example

A stateless Bun worker running with both proxies. It never talks to Discord
directly: REST goes through the `http` proxy's Unix socket and gateway events
come from the `ws` proxy's line protocol. Kill or redeploy the worker and
undelivered events keep queuing — `BLOCKING_GET_EVENT` delivers them to the
next worker that connects.

```
                    shared `sockets` volume (/run/discord)
   ┌──────────────┐   http.sock          ┌────────────────────────┐
   │              │ ───────────────────► │ discord-proxy-http     │ ──► discord.com/api
   │  Bun worker  │  fetch({ unix })     │ per-token rate limits  │
   │  (bun/src)   │                      └────────────────────────┘
   │              │   ws.sock            ┌────────────────────────┐
   │              │ ───────────────────► │ discord-proxy-ws       │ ──► gateway.discord.gg
   └──────────────┘  Bun.connect({unix}) │ shards, queue, filters │
                                         └────────────────────────┘
```

## Run with Docker

```bash
cd example
echo "DISCORD_TOKEN=your_token_here" > bun/.env
docker compose up
```

Three containers sharing one volume of Unix sockets. Only the metrics listeners
are published: `localhost:8001` (gateway) and `localhost:8002` (REST). The
proxies are built from the repo's own Dockerfiles; the worker uses the stock
`oven/bun` image.

The shipped `MESSAGE_CREATE` handler implements `!ping`, `!only-watch-here`,
`!watch-all-here` and `!unwatch-all`. `!ping` and reading message content need
the privileged `MESSAGE_CONTENT` intent (it is already in the hardcoded
`33281`); `!ping` also needs it enabled in the Discord developer portal.
`INTERACTION_CREATE` is handled separately.

## Run locally

```bash
# Terminal 1 — HTTP proxy
HTTP_SOCKET=/tmp/discord-http.sock cargo run -p discord-proxy-http

# Terminal 2 — gateway proxy (persistence optional)
WS_SOCKET=/tmp/discord-ws.sock RESTORE_CACHE_DIR=/tmp/discord-ws-cache \
  cargo run -p discord-proxy-ws

# Terminal 3 — worker
cd example/bun
echo "DISCORD_TOKEN=your_token_here" > .env
export HTTP_SOCKET=/tmp/discord-http.sock WS_SOCKET=/tmp/discord-ws.sock
bun run --env-file=.env src/index.ts
```

The worker reads the socket paths from `HTTP_SOCKET` and `WS_SOCKET` in `.env`.

## Client patterns

**HTTP — `fetch` with a `unix` option.** The REST call is an ordinary fetch;
only the socket path is unusual:

```ts
// Either use http:// (not https) with unix socket OR use the tcp address instead of discord.com.
const res = await fetch("http://discord.com/api/v10/channels/123/messages", {
  method: "POST",
  unix: "/run/discord/http.sock",
  headers: { authorization: `Bot ${token}`, "content-type": "application/json" },
  body: JSON.stringify({ content: "pong" }),
});
```

**Events — `Bun.connect` on a line protocol.** One command per line; every
response starts with the correlation id you sent:

```ts
const socket = await Bun.connect({
  unix: "/run/discord/ws.sock",
  socket: {
    open(s) { s.write(`1 SET_BOT 123 ${token} {"events":["MESSAGE_CREATE"]}\n`); },
    data(s, chunk) { /* "1 OK", "2 EVENT {...}", ... */ },
  },
});
```

`bun/src/gateway.ts` wraps this with line buffering, correlation ids and
rejected in-flight promises on close, using a separate connection for
`BLOCKING_GET_EVENT`.

## Files

| File | Purpose |
|---|---|
| `bun/src/index.ts` | worker boot, event loop, shutdown |
| `bun/src/http.ts` | REST via `fetch({ unix })` |
| `bun/src/gateway.ts` | gateway line protocol via `Bun.connect` |
| `bun/src/events.ts` | event handlers |
| `docker-compose.yml` | the three services |

## Notes

- Intents are hardcoded as `33281` (`GUILDS` | `GUILD_MESSAGES` | `MESSAGE_CONTENT`)
  in `bun/src/index.ts`; `MESSAGE_CONTENT` is privileged and must be enabled
  in the Discord developer portal.
- The worker subscribes to the event names in the handler list on boot via
  `SET_BOT`, so adding a handler in `events.ts` is enough.
- The compose file enables metrics on `8001` (gateway) and `8002` (REST).
  The Grafana dashboards are `ws/dashboard.json` and `http/dashboard.json`.
