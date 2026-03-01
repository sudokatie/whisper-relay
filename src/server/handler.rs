//! WebSocket connection handler

use crate::protocol::auth::Authenticator;
use crate::protocol::codec::RelayCodec;
use crate::protocol::types::RelayMessage;
use crate::router::routing::MessageRouter;
use crate::server::state::ServerState;
use axum::extract::ws::{Message, WebSocket};
use futures::{SinkExt, StreamExt};
use std::sync::Arc;
use tokio::sync::mpsc;
use tracing::{debug, info, warn};

/// Handle a WebSocket connection
pub async fn handle_connection(ws: WebSocket, state: Arc<ServerState>) {
    let mut handler = ConnectionHandler::new(state);
    handler.run(ws).await;
}

/// Connection handler state machine
struct ConnectionHandler {
    state: Arc<ServerState>,
    peer_id: Option<[u8; 32]>,
    challenge: Option<[u8; 32]>,
    authenticated: bool,
}

impl ConnectionHandler {
    fn new(state: Arc<ServerState>) -> Self {
        Self {
            state,
            peer_id: None,
            challenge: None,
            authenticated: false,
        }
    }

    async fn run(&mut self, ws: WebSocket) {
        let (mut ws_sender, mut ws_receiver) = ws.split();

        // Send auth challenge
        let challenge = Authenticator::generate_challenge();
        self.challenge = Some(challenge);

        let challenge_msg = RelayMessage::AuthChallenge { nonce: challenge };
        let encoded = RelayCodec::encode(&challenge_msg);

        if ws_sender.send(Message::Binary(encoded)).await.is_err() {
            return;
        }

        // Create channel for outbound messages
        let (tx, mut rx) = mpsc::channel::<Vec<u8>>(100);

        // Spawn task to forward outbound messages to WebSocket
        let send_task = tokio::spawn(async move {
            while let Some(msg) = rx.recv().await {
                if ws_sender.send(Message::Binary(msg)).await.is_err() {
                    break;
                }
            }
        });

        // Process incoming messages
        while let Some(msg) = ws_receiver.next().await {
            let msg = match msg {
                Ok(Message::Binary(data)) => data.to_vec(),
                Ok(Message::Close(_)) => break,
                Ok(_) => continue, // Ignore text/ping/pong
                Err(e) => {
                    debug!("WebSocket error: {}", e);
                    break;
                }
            };

            if let Some(response) = self.handle_message(&msg, &tx).await {
                if tx.send(response).await.is_err() {
                    break;
                }
            }
        }

        // Cleanup
        if let Some(peer_id) = self.peer_id {
            self.state.unregister_connection(&peer_id);
            info!("Peer disconnected: {:02x?}", &peer_id[..8]);
        }

        send_task.abort();
    }

    async fn handle_message(&mut self, data: &[u8], tx: &mpsc::Sender<Vec<u8>>) -> Option<Vec<u8>> {
        let msg = match RelayCodec::decode(data) {
            Ok(m) => m,
            Err(e) => {
                warn!("Failed to decode message: {}", e);
                return Some(RelayCodec::encode(&RelayMessage::Error {
                    code: 0x01,
                    message: "Invalid message format".to_string(),
                }));
            }
        };

        match msg {
            RelayMessage::AuthResponse { peer_id, signature } => {
                self.handle_auth_response(peer_id, signature, tx).await
            }
            _ if !self.authenticated => {
                // Reject all other messages before auth
                Some(RelayCodec::encode(&RelayMessage::Error {
                    code: 0x02,
                    message: "Not authenticated".to_string(),
                }))
            }
            RelayMessage::Send {
                recipient,
                message_id,
                payload,
            } => self.handle_send(recipient, message_id, payload).await,
            RelayMessage::Ack { message_id } => {
                self.handle_ack(message_id).await;
                None
            }
            RelayMessage::FetchPending => self.handle_fetch_pending(tx).await,
            RelayMessage::Ping => Some(RelayCodec::encode(&RelayMessage::Pong)),
            _ => None,
        }
    }

    async fn handle_auth_response(
        &mut self,
        peer_id: [u8; 32],
        signature: [u8; 64],
        tx: &mpsc::Sender<Vec<u8>>,
    ) -> Option<Vec<u8>> {
        let challenge = match self.challenge {
            Some(c) => c,
            None => {
                return Some(RelayCodec::encode(&RelayMessage::AuthFailure {
                    reason: "No challenge pending".to_string(),
                }));
            }
        };

        if !Authenticator::verify_signature(&peer_id, &challenge, &signature) {
            warn!("Auth failed for peer: {:02x?}", &peer_id[..8]);
            return Some(RelayCodec::encode(&RelayMessage::AuthFailure {
                reason: "Invalid signature".to_string(),
            }));
        }

        // Auth successful
        self.peer_id = Some(peer_id);
        self.authenticated = true;
        self.challenge = None;

        // Register connection
        self.state.register_connection(peer_id, tx.clone());
        info!("Peer authenticated: {:02x?}", &peer_id[..8]);

        // Send AuthSuccess FIRST (before delivering pending messages)
        let _ = tx
            .send(RelayCodec::encode(&RelayMessage::AuthSuccess))
            .await;

        // Now deliver pending messages
        let router = MessageRouter::new(self.state.clone());
        let delivered = router.deliver_pending(&peer_id).await;
        if delivered > 0 {
            debug!(
                "Delivered {} pending messages to {:02x?}",
                delivered,
                &peer_id[..8]
            );
        }

        None // Already sent AuthSuccess via tx
    }

    async fn handle_send(
        &mut self,
        recipient: [u8; 32],
        message_id: [u8; 16],
        payload: Vec<u8>,
    ) -> Option<Vec<u8>> {
        let sender = self.peer_id?;

        let router = MessageRouter::new(self.state.clone());
        let status = router
            .route(&sender, &recipient, &message_id, &payload)
            .await;

        Some(RelayCodec::encode(&RelayMessage::SendAck {
            message_id,
            status,
        }))
    }

    async fn handle_ack(&mut self, message_id: [u8; 16]) {
        let router = MessageRouter::new(self.state.clone());
        router.ack_message(&message_id).await;
    }

    async fn handle_fetch_pending(&mut self, _tx: &mpsc::Sender<Vec<u8>>) -> Option<Vec<u8>> {
        let peer_id = self.peer_id?;

        let router = MessageRouter::new(self.state.clone());
        let delivered = router.deliver_pending(&peer_id).await;

        Some(RelayCodec::encode(&RelayMessage::PendingCount {
            count: delivered,
        }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::db::Database;

    async fn setup() -> Arc<ServerState> {
        let db = Database::in_memory().await.unwrap();
        db.migrate().await.unwrap();
        Arc::new(ServerState::new(db, 100, 7))
    }

    #[tokio::test]
    async fn test_handler_creates() {
        let state = setup().await;
        let handler = ConnectionHandler::new(state);
        assert!(!handler.authenticated);
        assert!(handler.peer_id.is_none());
    }

    // Note: Full WebSocket integration tests would require mocking
    // the WebSocket connection. These are covered in integration_test.rs
}
