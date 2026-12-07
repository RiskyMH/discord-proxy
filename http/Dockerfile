# syntax=docker/dockerfile:1

FROM rust:alpine AS chef
RUN apk add --no-cache clang llvm musl-dev binutils
RUN SYSROOT="$(rustc --print sysroot)" \
    && HOST="$(rustc -vV | sed -n 's/^host: //p')" \
    && RUST_LLD="$SYSROOT/lib/rustlib/$HOST/bin/rust-lld" \
    && ln -sf "$RUST_LLD" /usr/local/bin/ld.lld \
    && ln -sf "$RUST_LLD" /usr/bin/ld.lld
RUN find /usr/lib -maxdepth 1 -name 'crt*.o' -exec objcopy --strip-debug {} \;
RUN cargo install cargo-chef --locked
WORKDIR /app

FROM chef AS planner
COPY . .
RUN cargo chef prepare --recipe-path recipe.json --bin discord-proxy-http

FROM chef AS builder
COPY --from=planner /app/recipe.json recipe.json
COPY .cargo .cargo
COPY .cargo/config-dockerfile.toml .cargo/config.toml
COPY vendor ./vendor

RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/usr/local/cargo/git \
    cargo chef cook --release --recipe-path recipe.json --bin discord-proxy-http

COPY . .
COPY .cargo/config-dockerfile.toml .cargo/config.toml
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/usr/local/cargo/git \
    cargo build --release --bin discord-proxy-http

FROM alpine:latest AS final
ENV MIMALLOC_ARENA_EAGER_COMMIT=0 \
    MIMALLOC_ALLOW_THP=0 \
    MIMALLOC_PURGE_DELAY=100 \
    MIMALLOC_PURGE_DECOMMITS=1 \
    MIMALLOC_ARENA_RESERVE=64M
WORKDIR /app
COPY --from=builder /app/target/release/discord-proxy-http .
CMD ["./discord-proxy-http"]
