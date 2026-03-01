//! Integration tests for whisper-relay server
//!
//! Tests the full end-to-end flows including authentication,
//! message delivery, offline storage, and rate limiting.

use ed25519_dalek::{Signer, SigningKey, VerifyingKey};
use futures::{SinkExt, StreamExt};
use rand::RngCore;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;
use tokio::net::TcpListener;
use tokio::time::timeout;
use tokio_tungstenite::{connect_async, tungstenite::Message};
use whisper_relay::config::Config;
use whisper_relay::protocol::codec::RelayCodec;
use whisper_relay::protocol::types::{RelayMessage, SendStatus};
use whisper_relay::server::Server;

/// Helper to generate a signing key and its verifying key
fn generate_keypair() -> (SigningKey, [u8; 32]) {
    let mut secret = [0u8; 32];
    rand::thread_rng().fill_bytes(&mut secret);
    let signing_key = SigningKey::from_bytes(&secret);
    let peer_id = signing_key.verifying_key().to_bytes();
    (signing_key, peer_id)
}

/// Helper to start a test server on a random port
async fn start_test_server() -> (SocketAddr, Arc<Server>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();

    let config = Config {
        port: addr.port(),
        host: "127.0.0.1".to_string(),
        db_path: ":memory:".into(),
        message_ttl_days: 7,
        rate_limit_per_min: 10, // Low for testing
        max_message_size: 65536,
        connections_per_ip: 10,
        log_level: "warn".to_string(),
    };

    let server = Arc::new(Server::in_memory(config).await.unwrap());
    let router = server.router();

    tokio::spawn(async move {
        axum::serve(listener, router).await.unwrap();
    });

    // Give server time to start
    tokio::time::sleep(Duration::from_millis(50)).await;

    (addr, server)
}

/// Helper to connect and authenticate a client
/// Returns the websocket and any pending messages that were auto-delivered
async fn connect_and_auth(
    addr: SocketAddr,
    signing_key: &SigningKey,
) -> (
    tokio_tungstenite::WebSocketStream<
        tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>,
    >,
    Vec<RelayMessage>,
) {
    let url = format!("ws://{}/ws", addr);
    let (mut ws, _) = connect_async(&url).await.unwrap();

    // Receive auth challenge
    let msg = ws.next().await.unwrap().unwrap();
    let data = msg.into_data();
    let challenge = match RelayCodec::decode(&data).unwrap() {
        RelayMessage::AuthChallenge { nonce } => nonce,
        other => panic!("Expected AuthChallenge, got {:?}", other),
    };

    // Send auth response
    let peer_id = signing_key.verifying_key().to_bytes();
    let signature = signing_key.sign(&challenge);
    let response = RelayMessage::AuthResponse {
        peer_id,
        signature: signature.to_bytes(),
    };
    ws.send(Message::Binary(RelayCodec::encode(&response).into()))
        .await
        .unwrap();

    // Receive auth success
    let msg = ws.next().await.unwrap().unwrap();
    let data = msg.into_data();
    match RelayCodec::decode(&data).unwrap() {
        RelayMessage::AuthSuccess => {}
        RelayMessage::AuthFailure { reason } => panic!("Auth failed: {}", reason),
        other => panic!("Expected AuthSuccess, got {:?}", other),
    }

    // Drain any auto-delivered pending messages (server delivers on connect)
    let mut pending = Vec::new();
    loop {
        match timeout(Duration::from_millis(100), ws.next()).await {
            Ok(Some(Ok(msg))) => {
                let decoded = RelayCodec::decode(&msg.into_data()).unwrap();
                match &decoded {
                    RelayMessage::Receive { .. } | RelayMessage::PendingCount { .. } => {
                        pending.push(decoded);
                    }
                    _ => {
                        // Non-pending message, we're done draining
                        pending.push(decoded);
                        break;
                    }
                }
            }
            _ => break, // Timeout or error means no more messages
        }
    }

    (ws, pending)
}

/// Helper to receive a message with timeout
async fn recv_msg(
    ws: &mut tokio_tungstenite::WebSocketStream<
        tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>,
    >,
) -> RelayMessage {
    let msg = timeout(Duration::from_secs(5), ws.next())
        .await
        .expect("Timeout waiting for message")
        .unwrap()
        .unwrap();
    RelayCodec::decode(&msg.into_data()).unwrap()
}

// ============================================================
// TEST 1: Full auth flow
// ============================================================

#[tokio::test]
async fn test_full_auth_flow() {
    let (addr, _server) = start_test_server().await;
    let (signing_key, _peer_id) = generate_keypair();

    let url = format!("ws://{}/ws", addr);
    let (mut ws, _) = connect_async(&url).await.unwrap();

    // Step 1: Receive auth challenge
    let msg = ws.next().await.unwrap().unwrap();
    let data = msg.into_data();
    let challenge = match RelayCodec::decode(&data).unwrap() {
        RelayMessage::AuthChallenge { nonce } => nonce,
        other => panic!("Expected AuthChallenge, got {:?}", other),
    };
    assert_eq!(challenge.len(), 32);

    // Step 2: Send auth response with valid signature
    let peer_id = signing_key.verifying_key().to_bytes();
    let signature = signing_key.sign(&challenge);
    let response = RelayMessage::AuthResponse {
        peer_id,
        signature: signature.to_bytes(),
    };
    ws.send(Message::Binary(RelayCodec::encode(&response).into()))
        .await
        .unwrap();

    // Step 3: Receive auth success
    let msg = ws.next().await.unwrap().unwrap();
    let data = msg.into_data();
    match RelayCodec::decode(&data).unwrap() {
        RelayMessage::AuthSuccess => {}
        other => panic!("Expected AuthSuccess, got {:?}", other),
    }

    // Step 4: Verify ping works (proves we're authenticated)
    ws.send(Message::Binary(RelayCodec::encode(&RelayMessage::Ping).into()))
        .await
        .unwrap();

    let msg = ws.next().await.unwrap().unwrap();
    let data = msg.into_data();
    match RelayCodec::decode(&data).unwrap() {
        RelayMessage::Pong => {}
        other => panic!("Expected Pong, got {:?}", other),
    }
}

// ============================================================
// TEST 2: Online message delivery
// ============================================================

#[tokio::test]
async fn test_online_message_delivery() {
    let (addr, _server) = start_test_server().await;

    // Connect two clients
    let (signing_key_a, peer_id_a) = generate_keypair();
    let (signing_key_b, peer_id_b) = generate_keypair();

    let (mut ws_a, _) = connect_and_auth(addr, &signing_key_a).await;
    let (mut ws_b, _) = connect_and_auth(addr, &signing_key_b).await;

    // Client A sends to Client B (online)
    let message_id: [u8; 16] = rand::random();
    let payload = b"Hello from A!".to_vec();

    let send_msg = RelayMessage::Send {
        recipient: peer_id_b,
        message_id,
        payload: payload.clone(),
    };
    ws_a
        .send(Message::Binary(RelayCodec::encode(&send_msg).into()))
        .await
        .unwrap();

    // Client A should receive SendAck with Delivered status
    let ack = recv_msg(&mut ws_a).await;
    match ack {
        RelayMessage::SendAck { message_id: ack_id, status } => {
            assert_eq!(ack_id, message_id);
            assert_eq!(status, SendStatus::Delivered);
        }
        other => panic!("Expected SendAck, got {:?}", other),
    }

    // Client B should receive the message
    let received = recv_msg(&mut ws_b).await;
    match received {
        RelayMessage::Receive {
            sender,
            message_id: recv_id,
            payload: recv_payload,
            ..
        } => {
            assert_eq!(sender, peer_id_a);
            assert_eq!(recv_id, message_id);
            assert_eq!(recv_payload, payload);
        }
        other => panic!("Expected Receive, got {:?}", other),
    }
}

// ============================================================
// TEST 3: Offline message storage
// ============================================================

#[tokio::test]
async fn test_offline_message_storage() {
    let (addr, _server) = start_test_server().await;

    // Connect only client A
    let (signing_key_a, _peer_id_a) = generate_keypair();
    let (_signing_key_b, peer_id_b) = generate_keypair();

    let (mut ws_a, _) = connect_and_auth(addr, &signing_key_a).await;

    // Client A sends to offline Client B
    let message_id: [u8; 16] = rand::random();
    let payload = b"Hello offline B!".to_vec();

    let send_msg = RelayMessage::Send {
        recipient: peer_id_b,
        message_id,
        payload,
    };
    ws_a
        .send(Message::Binary(RelayCodec::encode(&send_msg).into()))
        .await
        .unwrap();

    // Client A should receive SendAck with Queued status
    let ack = recv_msg(&mut ws_a).await;
    match ack {
        RelayMessage::SendAck { message_id: ack_id, status } => {
            assert_eq!(ack_id, message_id);
            assert_eq!(status, SendStatus::Queued);
        }
        other => panic!("Expected SendAck with Queued, got {:?}", other),
    }
}

// ============================================================
// TEST 4: Pending fetch and ack
// ============================================================

#[tokio::test]
async fn test_pending_fetch_and_ack() {
    let (addr, _server) = start_test_server().await;

    let (signing_key_a, peer_id_a) = generate_keypair();
    let (signing_key_b, peer_id_b) = generate_keypair();

    // Client A sends message while B is offline
    let (mut ws_a, _) = connect_and_auth(addr, &signing_key_a).await;

    let message_id: [u8; 16] = rand::random();
    let payload = b"Pending message".to_vec();

    let send_msg = RelayMessage::Send {
        recipient: peer_id_b,
        message_id,
        payload: payload.clone(),
    };
    ws_a
        .send(Message::Binary(RelayCodec::encode(&send_msg).into()))
        .await
        .unwrap();

    // Wait for ack (should be Queued since B is offline)
    let ack = recv_msg(&mut ws_a).await;
    match ack {
        RelayMessage::SendAck { status, .. } => {
            assert_eq!(status, SendStatus::Queued);
        }
        other => panic!("Expected SendAck Queued, got {:?}", other),
    }

    // Now Client B connects - server auto-delivers pending on connect
    let (mut ws_b, pending) = connect_and_auth(addr, &signing_key_b).await;

    // Check that pending message was auto-delivered
    let received = pending
        .iter()
        .find(|m| matches!(m, RelayMessage::Receive { .. }));
    assert!(received.is_some(), "Expected auto-delivered message");

    match received.unwrap() {
        RelayMessage::Receive {
            sender,
            message_id: recv_id,
            payload: recv_payload,
            ..
        } => {
            assert_eq!(*sender, peer_id_a);
            assert_eq!(*recv_id, message_id);
            assert_eq!(*recv_payload, payload);
        }
        _ => unreachable!(),
    }

    // Client B sends Ack to confirm receipt
    let ack_msg = RelayMessage::Ack { message_id };
    ws_b
        .send(Message::Binary(RelayCodec::encode(&ack_msg).into()))
        .await
        .unwrap();

    // Small delay to let ack process
    tokio::time::sleep(Duration::from_millis(100)).await;

    // Fetch pending - should be empty now after ack
    ws_b
        .send(Message::Binary(
            RelayCodec::encode(&RelayMessage::FetchPending).into(),
        ))
        .await
        .unwrap();

    let count_msg = recv_msg(&mut ws_b).await;
    match count_msg {
        RelayMessage::PendingCount { count } => {
            assert_eq!(count, 0);
        }
        other => panic!("Expected PendingCount 0, got {:?}", other),
    }
}

// ============================================================
// TEST 5: Rate limit enforcement
// ============================================================

#[tokio::test]
async fn test_rate_limit_enforcement() {
    let (addr, _server) = start_test_server().await;

    let (signing_key_a, _peer_id_a) = generate_keypair();
    let (_signing_key_b, peer_id_b) = generate_keypair();

    let (mut ws_a, _) = connect_and_auth(addr, &signing_key_a).await;

    // Send messages until rate limited (limit is 10/min)
    let mut rejected_count = 0;
    for i in 0..15 {
        let message_id: [u8; 16] = rand::random();
        let send_msg = RelayMessage::Send {
            recipient: peer_id_b,
            message_id,
            payload: format!("Message {}", i).into_bytes(),
        };
        ws_a
            .send(Message::Binary(RelayCodec::encode(&send_msg).into()))
            .await
            .unwrap();

        let ack = recv_msg(&mut ws_a).await;
        if let RelayMessage::SendAck { status, .. } = ack {
            if status == SendStatus::Rejected {
                rejected_count += 1;
            }
        }
    }

    // Should have been rate limited at least once
    assert!(rejected_count > 0, "Expected rate limiting, but none occurred");
}

// ============================================================
// TEST 6: Multiple peers
// ============================================================

#[tokio::test]
async fn test_multiple_peers() {
    let (addr, _server) = start_test_server().await;

    // Connect 4 clients
    let (signing_key_a, peer_id_a) = generate_keypair();
    let (signing_key_b, peer_id_b) = generate_keypair();
    let (signing_key_c, peer_id_c) = generate_keypair();
    let (signing_key_d, peer_id_d) = generate_keypair();

    let (mut ws_a, _) = connect_and_auth(addr, &signing_key_a).await;
    let (mut ws_b, _) = connect_and_auth(addr, &signing_key_b).await;
    let (mut ws_c, _) = connect_and_auth(addr, &signing_key_c).await;
    let (mut ws_d, _) = connect_and_auth(addr, &signing_key_d).await;

    // A sends to B
    let msg_ab: [u8; 16] = rand::random();
    ws_a
        .send(Message::Binary(
            RelayCodec::encode(&RelayMessage::Send {
                recipient: peer_id_b,
                message_id: msg_ab,
                payload: b"A to B".to_vec(),
            })
            .into(),
        ))
        .await
        .unwrap();

    // C sends to D
    let msg_cd: [u8; 16] = rand::random();
    ws_c
        .send(Message::Binary(
            RelayCodec::encode(&RelayMessage::Send {
                recipient: peer_id_d,
                message_id: msg_cd,
                payload: b"C to D".to_vec(),
            })
            .into(),
        ))
        .await
        .unwrap();

    // A gets ack
    let ack = recv_msg(&mut ws_a).await;
    assert!(matches!(ack, RelayMessage::SendAck { .. }));

    // C gets ack
    let ack = recv_msg(&mut ws_c).await;
    assert!(matches!(ack, RelayMessage::SendAck { .. }));

    // B receives from A
    let msg = recv_msg(&mut ws_b).await;
    match msg {
        RelayMessage::Receive { sender, .. } => assert_eq!(sender, peer_id_a),
        other => panic!("Expected Receive from A, got {:?}", other),
    }

    // D receives from C
    let msg = recv_msg(&mut ws_d).await;
    match msg {
        RelayMessage::Receive { sender, .. } => assert_eq!(sender, peer_id_c),
        other => panic!("Expected Receive from C, got {:?}", other),
    }
}

// ============================================================
// TEST 7: Reconnection handling
// ============================================================

#[tokio::test]
async fn test_reconnection_handling() {
    let (addr, _server) = start_test_server().await;

    let (signing_key_a, peer_id_a) = generate_keypair();
    let (signing_key_b, peer_id_b) = generate_keypair();

    // Client B connects and then disconnects
    let (ws_b, _) = connect_and_auth(addr, &signing_key_b).await;
    drop(ws_b);

    // Small delay for disconnect to register
    tokio::time::sleep(Duration::from_millis(100)).await;

    // Client A sends message (B offline)
    let (mut ws_a, _) = connect_and_auth(addr, &signing_key_a).await;
    let message_id: [u8; 16] = rand::random();
    let payload = b"Message for reconnected B".to_vec();

    ws_a
        .send(Message::Binary(
            RelayCodec::encode(&RelayMessage::Send {
                recipient: peer_id_b,
                message_id,
                payload: payload.clone(),
            })
            .into(),
        ))
        .await
        .unwrap();

    // Should be queued
    let ack = recv_msg(&mut ws_a).await;
    match ack {
        RelayMessage::SendAck { status, .. } => {
            assert_eq!(status, SendStatus::Queued);
        }
        other => panic!("Expected Queued, got {:?}", other),
    }

    // Client B reconnects - server auto-delivers pending on connect
    let (_ws_b_new, pending) = connect_and_auth(addr, &signing_key_b).await;

    // Check that pending message was auto-delivered on reconnect
    let received = pending
        .iter()
        .find(|m| matches!(m, RelayMessage::Receive { .. }));
    assert!(
        received.is_some(),
        "Expected auto-delivered message on reconnect"
    );

    match received.unwrap() {
        RelayMessage::Receive {
            sender, payload: p, ..
        } => {
            assert_eq!(*sender, peer_id_a);
            assert_eq!(*p, payload);
        }
        _ => unreachable!(),
    }
}

// ============================================================
// TEST 8: Invalid messages rejected
// ============================================================

#[tokio::test]
async fn test_invalid_messages_rejected() {
    let (addr, _server) = start_test_server().await;

    // Part 1: Test unauthenticated message rejection
    let url = format!("ws://{}/ws", addr);
    let (mut ws, _) = connect_async(&url).await.unwrap();

    // Receive challenge (but don't auth)
    let _challenge = ws.next().await;

    // Try to send a message without authenticating
    let send_msg = RelayMessage::Send {
        recipient: [0u8; 32],
        message_id: [0u8; 16],
        payload: b"Should fail".to_vec(),
    };
    ws.send(Message::Binary(RelayCodec::encode(&send_msg).into()))
        .await
        .unwrap();

    // Should get an error (with timeout in case server closes instead)
    match timeout(Duration::from_secs(2), ws.next()).await {
        Ok(Some(Ok(msg))) => {
            let data = msg.into_data();
            match RelayCodec::decode(&data).unwrap() {
                RelayMessage::Error { code, message } => {
                    assert_eq!(code, 0x02); // Not authenticated error
                    assert!(message.contains("authenticated"));
                }
                other => panic!("Expected Error, got {:?}", other),
            }
        }
        Ok(Some(Err(_))) | Ok(None) => {
            // Connection closed - also acceptable behavior
        }
        Err(_) => panic!("Timeout waiting for error response"),
    }

    // Part 2: Test malformed data rejection (after auth)
    let (signing_key, _) = generate_keypair();
    let (mut ws_auth, _) = connect_and_auth(addr, &signing_key).await;

    // Send garbage bytes (0x99 is not a valid message type)
    ws_auth
        .send(Message::Binary(vec![0x99, 0x01, 0x02].into()))
        .await
        .unwrap();

    // Should get an error for malformed data
    match timeout(Duration::from_secs(2), ws_auth.next()).await {
        Ok(Some(Ok(msg))) => {
            let data = msg.into_data();
            match RelayCodec::decode(&data).unwrap() {
                RelayMessage::Error { code, message } => {
                    assert_eq!(code, 0x01); // Invalid format error
                    assert!(message.contains("Invalid"));
                }
                other => panic!("Expected Error for malformed data, got {:?}", other),
            }
        }
        Ok(Some(Err(_))) | Ok(None) => {
            // Connection closed - also acceptable for malformed data
        }
        Err(_) => panic!("Timeout waiting for error response to malformed data"),
    }
}
