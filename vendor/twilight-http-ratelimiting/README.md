# twilight-http-ratelimiting

Ratelimiting functionality for HTTP requests.

Discord ratelimits requests to the HTTP API both globally and per-route.
For more information on the specifics, please take a look at
[Discord's documentation].

[Discord's documentation]: https://discord.com/developers/docs/topics/rate-limits

---

Patched to change a few things (i.e. [unmerged queue orphan prune fix](https://github.com/twilight-rs/twilight/pull/2674), ensuring drop behavior exits cleanly, using fxhash, making GC more frequent, and not exposing as much private info in logs)