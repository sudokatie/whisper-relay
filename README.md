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

```bash
# Build
cargo build --release

# Run
./target/release/whisper-relay --port 8080

# Or use Docker
docker build -t whisper-relay .
docker run -p 8080:8080 -v ./data:/data whisper-relay
```

## Security

- TLS required in production (use reverse proxy)
- Challenge-response authentication prevents replay
- No message content logging
- Minimal metadata retention

## License

MIT

## Author

Katie
