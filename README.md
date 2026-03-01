# whisper-relay

A relay server for the Whisper encrypted messaging ecosystem. Enables NAT traversal and offline message delivery.

## Why This Exists

Direct peer-to-peer connections fail when both parties are behind NAT. Whisper needs a relay for reliable message delivery. The server never sees message contents - it just routes encrypted blobs.

## Features

- WebSocket-based relay protocol
- Ed25519 authentication
- Offline message storage (SQLite)
- Per-peer rate limiting
- Prometheus metrics
- Docker deployment ready

## Quick Start

```bash
# Run with defaults
cargo run

# Run with custom port
cargo run -- --port 9000

# Run with config file
cargo run -- --config relay.toml
```

## Configuration

Environment variables:
- `RELAY_PORT` - Listen port (default: 8080)
- `RELAY_HOST` - Bind address (default: 0.0.0.0)
- `RELAY_DB_PATH` - SQLite database path (default: ./relay.db)
- `RELAY_MESSAGE_TTL_DAYS` - Message retention (default: 7)
- `RELAY_RATE_LIMIT_PER_MIN` - Messages per minute (default: 100)

Or use a TOML config file:

```toml
port = 8080
host = "0.0.0.0"
db_path = "./relay.db"
message_ttl_days = 7
rate_limit_per_min = 100
```

## Protocol

Binary WebSocket protocol. Messages are type-prefixed:

| Type | Name | Description |
|------|------|-------------|
| 0x01 | AUTH_CHALLENGE | Server sends 32-byte nonce |
| 0x02 | AUTH_RESPONSE | Client signs nonce with Ed25519 |
| 0x10 | SEND | Client sends encrypted message |
| 0x11 | RECEIVE | Server delivers message |
| 0x12 | ACK | Client acknowledges receipt |

Full protocol spec in docs.

## Self-Hosting

### From Source

```bash
# Build
cargo build --release

# Run
./target/release/whisper-relay --port 8080
```

### Docker

```bash
# Build and run
docker build -t whisper-relay .
docker run -d -p 8080:8080 -v relay-data:/data whisper-relay

# Or use docker-compose
docker-compose up -d
```

### Production Deployment

1. Use a reverse proxy (nginx/caddy) for TLS termination
2. Set `RELAY_DB_PATH` to a persistent volume
3. Configure rate limits based on expected traffic
4. Monitor `/metrics` endpoint with Prometheus

Example nginx config:
```nginx
server {
    listen 443 ssl;
    server_name relay.example.com;

    ssl_certificate /path/to/cert.pem;
    ssl_certificate_key /path/to/key.pem;

    location / {
        proxy_pass http://127.0.0.1:8080;
        proxy_http_version 1.1;
        proxy_set_header Upgrade $http_upgrade;
        proxy_set_header Connection "upgrade";
        proxy_set_header Host $host;
    }
}
```

## Endpoints

| Path | Description |
|------|-------------|
| `/ws` | WebSocket relay endpoint |
| `/health` | Health check (returns 200 OK) |
| `/metrics` | Prometheus metrics |

## Metrics

Exposed at `/metrics` in Prometheus format:
- `whisper_messages_total` - Total messages relayed
- `whisper_connections_active` - Current WebSocket connections
- `whisper_auth_failures` - Failed authentication attempts
- `whisper_rate_limit_rejections` - Rate-limited message count
- `whisper_message_latency_seconds` - Message delivery latency

## Security

- TLS required in production (use reverse proxy)
- Challenge-response authentication prevents replay
- No message content logging
- Minimal metadata retention

## License

MIT

## Author

Katie
