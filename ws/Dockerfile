# syntax=docker/dockerfile:1

# 1. Planner stage: Ubuntu + Rust + cargo-chef
FROM ubuntu:latest AS chef
ENV DEBIAN_FRONTEND=noninteractive
RUN apt-get update && apt-get install -y --no-install-recommends \
    curl \
    ca-certificates \
    build-essential \
    pkg-config \
    && rm -rf /var/lib/apt/lists/*

# Install Rust toolchain and cargo-chef
ENV RUSTUP_HOME=/usr/local/rustup \
    CARGO_HOME=/usr/local/cargo \
    PATH=/usr/local/cargo/bin:$PATH
RUN curl --proto '=https' --tlsv1.2 -sSf https://sh.rustup.rs | sh -s -- -y --default-toolchain stable --profile minimal \
    && cargo install cargo-chef --locked

WORKDIR /app

# 2. Recipe stage: computes dependency lockfile recipe
FROM chef AS planner
COPY . .
RUN cargo chef prepare --recipe-path recipe.json --bin discord-proxy-ws

# 3. Builder stage: caches dependencies, then builds your app
FROM chef AS builder
COPY --from=planner /app/recipe.json recipe.json

# Build dependencies - cached unless Cargo.toml / Cargo.lock changes
COPY .cargo/config.toml .cargo/config.toml
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/usr/local/cargo/git \
    cargo chef cook --release --recipe-path recipe.json --bin discord-proxy-ws

# Copy source code and build the specific workspace member
COPY . .
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/usr/local/cargo/git \
    cargo build --release --bin discord-proxy-ws

# 4. Final runtime stage (Ubuntu minimal base)
FROM ubuntu:latest AS final

WORKDIR /root/
COPY --from=builder /app/target/release/discord-proxy-ws .
CMD ["./discord-proxy-ws"]
