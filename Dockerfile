# Whisper Relay Server - Multi-stage Docker Build

# Stage 1: Build
FROM rust:1.75-slim as builder

WORKDIR /app

# Install build dependencies
RUN apt-get update && apt-get install -y \
    pkg-config \
    libssl-dev \
    && rm -rf /var/lib/apt/lists/*

# Copy manifests first for layer caching
COPY Cargo.toml Cargo.lock ./

# Create dummy src to build dependencies
RUN mkdir src && \
    echo "fn main() {}" > src/main.rs && \
    echo "pub fn dummy() {}" > src/lib.rs

# Build dependencies only
RUN cargo build --release && \
    rm -rf src target/release/deps/whisper_relay*

# Copy actual source
COPY src ./src

# Build the actual binary
RUN cargo build --release

# Stage 2: Runtime
FROM debian:bookworm-slim

WORKDIR /app

# Install runtime dependencies
RUN apt-get update && apt-get install -y \
    ca-certificates \
    curl \
    libssl3 \
    && rm -rf /var/lib/apt/lists/*

# Create non-root user
RUN useradd -r -s /bin/false whisper

# Copy binary from builder
COPY --from=builder /app/target/release/whisper-relay /usr/local/bin/

# Create data directory
RUN mkdir -p /data && chown whisper:whisper /data

# Switch to non-root user
USER whisper

# Default port
EXPOSE 8080

# Health check
HEALTHCHECK --interval=30s --timeout=3s --start-period=5s --retries=3 \
    CMD curl -f http://localhost:8080/health || exit 1

# Environment defaults
ENV RELAY_PORT=8080 \
    RELAY_HOST=0.0.0.0 \
    RELAY_DB_PATH=/data/relay.db \
    RELAY_LOG_LEVEL=info

# Run the server
ENTRYPOINT ["whisper-relay"]
