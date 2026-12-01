use discord_proxy_http::config::{self, ListenerTarget};
use discord_proxy_http::{metrics, proxy, ratelimiter_map::RatelimiterMap};
#[cfg(feature = "mimalloc")]
use mimalloc::MiMalloc;
use std::{num::NonZero, sync::Arc};
use tokio::net::TcpListener;
use tokio_util::sync::CancellationToken;

#[cfg(feature = "mimalloc")]
#[global_allocator]
static GLOBAL: MiMalloc = MiMalloc;

/// INFO for our own crates, WARN for every `twilight*` target — their INFO
/// logs expose rate-limit bucket internals. `Targets` is a plain prefix
/// match, so this costs no regex/env-filter machinery in the binary.
fn init_tracing() {
    use tracing_subscriber::prelude::*;
    tracing_subscriber::registry()
        .with(
            tracing_subscriber::filter::Targets::new()
                .with_default(tracing::Level::INFO)
                .with_target("twilight", tracing::Level::WARN),
        )
        .with(tracing_subscriber::fmt::layer())
        .init();
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> anyhow::Result<()> {
    // Install the TLS provider before any connector is built.
    rustls::crypto::aws_lc_rs::default_provider()
        .install_default()
        .map_err(|e| anyhow::anyhow!("failed to install rustls provider: {e:?}"))?;
    init_tracing();

    // Register the signal BEFORE any bind or spawn. `shutdown_signal()`
    // constructs tokio's signal streams at call time, so a SIGTERM in the
    // startup window is buffered here instead of being seen only by metrics.
    let signal = proxy::shutdown_signal();
    tokio::pin!(signal);
    // One token shared by every listener; main cancels it on the first signal.
    let shutdown = CancellationToken::new();
    // Cancelled only by a *second* signal, after the drain has begun.
    let force = CancellationToken::new();

    let opts = config::from_env().map_err(|e| anyhow::anyhow!("config error: {e}"))?;

    // Pooled hyper client; h2 is negotiated over TCP via ALPN. A per-request
    // timeout bounds the wait for upstream response headers so a hung request
    // cannot hold a rate-limit permit forever; the body streams without a
    // deadline.
    let client = proxy::build_client(opts.request_timeout, opts.disable_http2);

    // HTTP_METRICS_PORT both enables the endpoint and selects its port; its
    // listener binds 0.0.0.0 separately from the client-facing socket.
    #[cfg(feature = "metrics")]
    if let Some(port) = opts.metrics_port {
        let handle = metrics::install();
        let addr = std::net::SocketAddr::from(([0, 0, 0, 0], port));
        let listener = TcpListener::bind(addr).await?;
        // With port 0 the OS assigns a port at bind time; report the real one.
        let local_addr = listener.local_addr()?;
        tracing::info!("Metrics listening on http://{local_addr}/metrics");
        tokio::spawn(proxy::serve_metrics(
            listener,
            (handle, shutdown.child_token()),
        ));
    }

    #[cfg(feature = "metrics")]
    let metrics = metrics::Metrics::new().with_enabled(opts.metrics_port.is_some());
    #[cfg(not(feature = "metrics"))]
    let metrics = metrics::Metrics::new();

    let ratelimiter_map = Arc::new(RatelimiterMap::new(
        std::time::Duration::from_secs(opts.token_decay),
        opts.token_cache_size.and_then(NonZero::new),
        metrics,
    ));

    let discord_url = Arc::new(opts.discord_url);

    // Both listener kinds produce the same future type once boxed, so the
    // signal wait below is written once. The signal was pinned before either
    // listener bound, so it is already buffered if SIGTERM arrived meanwhile.
    let mut serve: std::pin::Pin<Box<dyn std::future::Future<Output = std::io::Result<()>>>> =
        match opts.socket {
            ListenerTarget::Unix(socket_path) => {
                use std::fs;
                #[cfg(unix)]
                use std::os::unix::fs::{FileTypeExt, PermissionsExt};
                use tokio::net::UnixListener;

                // Only unlink a stale *socket*. A regular file (or a symlink to
                // one) at this path is almost certainly a typo — deleting it would
                // destroy unrelated data, so fail loudly instead.
                match fs::symlink_metadata(&socket_path) {
                    Ok(metadata) if metadata.file_type().is_socket() => {
                        fs::remove_file(&socket_path)?;
                    }
                    Ok(_) => {
                        return Err(anyhow::anyhow!(
                            "HTTP_SOCKET path {socket_path:?} exists and is not a socket; refusing to delete it"
                        ));
                    }
                    Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                    Err(e) => return Err(e.into()),
                }
                let listener = UnixListener::bind(&socket_path)?;
                #[cfg(unix)]
                fs::set_permissions(&socket_path, fs::Permissions::from_mode(0o600))?;
                tracing::info!(socket = %socket_path, upstream = %discord_url, "Listening on unix socket");

                Box::pin(proxy::serve(
                    listener,
                    ratelimiter_map,
                    discord_url,
                    client,
                    opts.global_rate_limit,
                    (metrics, shutdown.child_token(), force.child_token()),
                ))
            }
            ListenerTarget::Tcp(addr) => {
                let listener = TcpListener::bind(addr).await?;
                tracing::info!(addr = %listener.local_addr()?, upstream = %discord_url, "Listening on TCP");

                Box::pin(proxy::serve(
                    listener,
                    ratelimiter_map,
                    discord_url,
                    client,
                    opts.global_rate_limit,
                    (metrics, shutdown.child_token(), force.child_token()),
                ))
            }
        };

    tokio::select! {
        _ = &mut signal => {
            shutdown.cancel();
            tracing::info!("Shutting down; second signal will abandon the drain");
            // Register the force-exit listener NOW, before `serve` begins its
            // grace wait. Creating it at the final select would leave a window
            // where two back-to-back signals had no listener at all and the
            // drain ran to completion. The stream is installed eagerly, so a
            // second signal arriving in this window is already buffered.
            let force_signal = proxy::shutdown_signal();
            let force_cancel = force.clone();
            tokio::spawn(async move {
                force_signal.await;
                force_cancel.cancel();
            });
        }
        res = &mut serve => res?,
    }
    serve.await?;

    Ok(())
}
