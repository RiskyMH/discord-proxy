# discord-proxy-ws

Gateway event proxy. It maintains shards, applies your filters, and holds events
in a priority queue until a client pulls them. Clients are stateless: sessions,
queued events, bot config and watched filters live in the proxy and survive
client restarts.

## Quick start

```bash
export WS_SOCKET=/tmp/discord-ws.sock          # or a bare port, e.g. 9090
export RESTORE_CACHE_DIR=/var/lib/discord-ws   # recommended: persistence
cargo run -p discord-proxy-ws
```

On SIGTERM/SIGINT the proxy saves all bot state before exiting; send a second
signal to abandon the save and exit immediately. Allow time for the write and
set Docker's `stop_grace_period` accordingly.

## Environment variables

| Variable | Required | Description |
|---|---|---|
| `WS_SOCKET` | yes | Unix socket path or bare port (TCP `0.0.0.0`) |
| `RESTORE_CACHE_DIR` | no | Persist sessions, queued events, bot config and watched filters across proxy restarts; auto-restored on boot. A restart needs no re-identify and keeps the queue. **Contains bot tokens in plaintext** — treat as secret. |
| `WS_METRICS_PORT` | no | Enables Prometheus metrics on `0.0.0.0:<port>/metrics` |
| `WS_MAX_QUEUE_BYTES` | no | Total in-memory event budget, split evenly across active bots. Default: 80% of cgroup `memory.max`, else 512 MB. At the cap, oldest lowest-priority events are evicted — a hard memory bound, not lossless. |
| `TOKIO_WORKER_THREADS` | no | Amount of Tokio runtime threads; default: available logical CPU cores. |

## Client protocol

Newline-delimited commands over the socket. Every reply is prefixed with the
correlation id you send, and replies stay ordered per connection.

```
<id> PING                                      -> PONG          (global: no bot id)
<id> SET_BOT <bot_id> <token> <config_json>    -> OK
<id> DEL_BOT <bot_id>                          -> OK
<id> LIST_BOTS                                 -> BOTS [ids]

<id> <bot_id> GET_EVENT                        -> EVENT {json} | EMPTY
<id> <bot_id> BLOCKING_GET_EVENT [secs]        -> EVENT {json} | TIMEOUT
<id> <bot_id> SET_CONFIG <json>                -> OK
<id> <bot_id> GET_CONFIG                       -> CONFIG {json}
<id> <bot_id> QUEUE_STATS                      -> STATS {"high":N,"medium":N,"low":N}
<id> <bot_id> WATCHED MESSAGE_CHANNELS SET <guild> <ch1,ch2,...>   -> OK
<id> <bot_id> WATCHED MESSAGE_CHANNELS DEL <guild>                 -> OK
<id> <bot_id> WATCHED MESSAGE_CHANNELS RESET                       -> OK
<id> <bot_id> WATCHED CHANNELS SET <guild> <ch1,ch2,...>           -> OK
<id> <bot_id> WATCHED CHANNELS DEL <guild>                         -> OK
<id> <bot_id> WATCHED CHANNELS RESET                               -> OK
<id> <bot_id> WATCHED RESET                    -> OK (all filter kinds)
```

Both `GET_EVENT` forms consume the event. An absent or zero timeout on
`BLOCKING_GET_EVENT` waits indefinitely. Use a **dedicated connection** for it:
it parks that connection until an event arrives, the timeout expires, or the
client disconnects. `DEL_BOT` removes the bot and clears its cached state.

Channel filters match these exact event sets:

- `WATCHED MESSAGE_CHANNELS` matches `d.channel_id` for `MESSAGE_CREATE`,
  `MESSAGE_UPDATE`, `MESSAGE_DELETE`, `MESSAGE_DELETE_BULK`,
  `MESSAGE_REACTION_ADD`, `MESSAGE_REACTION_REMOVE`,
  `MESSAGE_REACTION_REMOVE_ALL`, `MESSAGE_REACTION_REMOVE_EMOJI`,
  `MESSAGE_POLL_VOTE_ADD` and `MESSAGE_POLL_VOTE_REMOVE`.
- `WATCHED CHANNELS` matches `d.parent_id` for `CHANNEL_CREATE` and
  `THREAD_CREATE` (the new object's own id is not known yet), and `d.id` for
  `CHANNEL_UPDATE`, `CHANNEL_DELETE`, `THREAD_UPDATE`, `THREAD_DELETE` and
  `THREAD_MEMBERS_UPDATE`. `CHANNEL_PINS_UPDATE` has neither id, so it matches
  `d.channel_id`.

A lone `0` as the channel list blocks every channel in that guild. `DEL`
removes a guild's entry so it falls back to the global policy. A guild event
with a missing/null channel key is treated as channel `0`, so a closed policy
drops it. DMs (no `guild_id`) are always delivered, regardless of filters.

## Bot config

`config_json` for `SET_BOT` / `SET_CONFIG`. On updates all fields are optional:
omit to keep the current value, `null` to reset to the documented default.

```json
{
  "events": ["MESSAGE_CREATE", "INTERACTION_CREATE"],
  "event_config": {
    "messages": { "bot_messages": "interactions", "filtered_list": "closed" },
    "channels": { "filtered_list": "closed" },
    "guild_create": { "ready_creates": false }
  },
  "intents": 33281,
  "presence": { "since": null, "activities": [], "status": "online", "afk": false }
}
```

| Field | Meaning |
|---|---|
| `events` | Event names to receive; `null` = all dispatch events, omit = keep. `READY` and `RESUMED` are lifecycle-only unless named explicitly — `null` does not forward them. Array form `[names]` uses default priorities; object form `{"high":[names],"medium":[names],"low":[names]}` subscribes those names AND pins per-event priority. Default (no object): interactions high, messages medium, everything else low. |
| `messages.bot_messages` | `true` = all bot messages, `"interactions"` = only those tied to an interaction, `false` (default) = drop them |
| `messages.filtered_list` | `"closed"` = guilds with no watched-channel entry get none of the `MESSAGE_CHANNELS` events above; `"open"` (default) = all guilds unless filtered. |
| `channels.filtered_list` | Same policy for the `CHANNELS` events above (including `CHANNEL_PINS_UPDATE`) filtered by `WATCHED CHANNELS` |
| `guild_create.ready_creates` | `false` suppresses the `GUILD_CREATE` replay after READY for guilds the bot is already in |
| `intents` | Gateway intents bitfield — no proxy-side default (`0` if omitted); `intents: 0` = no intents (e.g. interaction-only); omit to keep current; `null`/omitted does NOT reset intents, set `intents: 0` to clear |
| `presence` | `null` removes it; omitting keeps it |
| `auto_resharding` | Enable daily automatic gradual resharding |

## Operations

- **Config changes** — event and filter changes take effect instantly. Intent
  or presence changes cycle shards one at a time with no coverage gap; a token
  change replaces all shards.
- **Resharding** — off by default. With `auto_resharding`, once a day the proxy
  checks Discord's recommendation and, if more shards are needed, doubles
  gradually, one doubling per check, paced by Discord's identify queue.
- **Compression** — gateway zstd-stream is opt-in at build time (`--features zstd`);
  it costs extra CPU but saves network traffic.

## Metrics

Metrics cover received and dispatched events, queue depth by priority, active
bots and shards. [`dashboard.json`](dashboard.json) is a ready-to-import Grafana
dashboard.
