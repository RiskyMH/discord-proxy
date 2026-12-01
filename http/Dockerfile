# syntax=docker/dockerfile:1

# 1. Planner stage: installs cargo-chef
FROM rust:alpine AS chef
RUN apk add --no-cache musl-dev
RUN cargo install cargo-chef --locked
WORKDIR /app

# 2. Recipe stage: computes dependency lockfile recipe
FROM chef AS planner
COPY . .
RUN cargo chef prepare --recipe-path recipe.json --bin discord-proxy-http

# 3. Builder stage: caches dependencies, then builds your app
FROM chef AS builder
COPY --from=planner /app/recipe.json recipe.json

# Build dependencies - cached unless Cargo.toml / Cargo.lock changes
COPY .cargo/config.toml .cargo/config.toml
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/usr/local/cargo/git \
    cargo chef cook --release --recipe-path recipe.json --bin discord-proxy-http

# Copy source code and build the specific workspace member
COPY . .
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/usr/local/cargo/git \
    cargo build --release --bin discord-proxy-http

# 4. Final runtime stage
FROM alpine:latest AS final
WORKDIR /root/
COPY --from=builder /app/target/release/discord-proxy-http .
CMD ["./discord-proxy-http"]
