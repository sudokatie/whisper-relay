//! Message routing logic

use crate::protocol::types::SendStatus;
use crate::server::state::ServerState;
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

/// Message router handles delivery of messages between peers
pub struct MessageRouter {
    state: Arc<ServerState>,
}

impl MessageRouter {
    pub fn new(state: Arc<ServerState>) -> Self {
        Self { state }
    }

    /// Route a message to a recipient
    /// Returns the delivery status
    pub async fn route(
        &self,
        sender: &[u8; 32],
        recipient: &[u8; 32],
        message_id: &[u8; 16],
        payload: &[u8],
    ) -> SendStatus {
        // Check rate limit
        if !self.state.rate_limiter.check_and_record(sender) {
            return SendStatus::Rejected;
        }

        // Try to deliver directly if recipient is connected
        if let Some(peer_sender) = self.state.get_connection(recipient) {
            // Build the RECEIVE message
            let timestamp = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_secs();

            let msg = crate::protocol::types::RelayMessage::Receive {
                sender: *sender,
                message_id: *message_id,
                timestamp,
                payload: payload.to_vec(),
            };
            let encoded = crate::protocol::codec::RelayCodec::encode(&msg);

            // Try to send
            if peer_sender.send(encoded).await.is_ok() {
                return SendStatus::Delivered;
            }
            // If send failed, peer disconnected - fall through to store
        }

        // Store for offline delivery
        if let Err(e) = self
            .state
            .pending
            .store(
                recipient,
                sender,
                message_id,
                payload,
                self.state.message_ttl_days,
            )
            .await
        {
            tracing::error!("Failed to store pending message: {}", e);
            return SendStatus::Rejected;
        }

        SendStatus::Queued
    }

    /// Deliver all pending messages to a newly connected peer
    /// Returns the number of messages delivered
    pub async fn deliver_pending(&self, peer_id: &[u8; 32]) -> u32 {
        let sender = match self.state.get_connection(peer_id) {
            Some(s) => s,
            None => return 0,
        };

        let messages = match self.state.pending.fetch(peer_id).await {
            Ok(m) => m,
            Err(e) => {
                tracing::error!("Failed to fetch pending messages: {}", e);
                return 0;
            }
        };

        let mut delivered = 0;
        for msg in messages {
            let relay_msg = crate::protocol::types::RelayMessage::Receive {
                sender: msg.sender,
                message_id: msg.message_id,
                timestamp: msg.timestamp,
                payload: msg.payload,
            };
            let encoded = crate::protocol::codec::RelayCodec::encode(&relay_msg);

            if sender.send(encoded).await.is_ok() {
                delivered += 1;
                // Note: Messages are deleted when ACK is received, not here
            }
        }

        delivered
    }

    /// Delete a message after ACK
    pub async fn ack_message(&self, message_id: &[u8; 16]) -> bool {
        match self.state.pending.delete(message_id).await {
            Ok(deleted) => deleted,
            Err(e) => {
                tracing::error!("Failed to delete message: {}", e);
                false
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::db::Database;
    use tokio::sync::mpsc;

    async fn setup() -> (Arc<ServerState>, MessageRouter) {
        let db = Database::in_memory().await.unwrap();
        db.migrate().await.unwrap();
        let state = Arc::new(ServerState::new(db, 100, 7));
        let router = MessageRouter::new(state.clone());
        (state, router)
    }

    #[tokio::test]
    async fn test_route_to_online_peer_returns_delivered() {
        let (state, router) = setup().await;
        let sender = [1u8; 32];
        let recipient = [2u8; 32];
        let message_id = [3u8; 16];
        let payload = vec![4u8; 100];

        // Connect recipient
        let (tx, mut rx) = mpsc::channel(10);
        state.register_connection(recipient, tx);

        let status = router
            .route(&sender, &recipient, &message_id, &payload)
            .await;
        assert_eq!(status, SendStatus::Delivered);

        // Verify message was sent
        let received = rx.recv().await.unwrap();
        assert!(!received.is_empty());
    }

    #[tokio::test]
    async fn test_route_to_offline_peer_returns_queued() {
        let (_state, router) = setup().await;
        let sender = [1u8; 32];
        let recipient = [2u8; 32];
        let message_id = [3u8; 16];
        let payload = vec![4u8; 100];

        // Don't connect recipient
        let status = router
            .route(&sender, &recipient, &message_id, &payload)
            .await;
        assert_eq!(status, SendStatus::Queued);
    }

    #[tokio::test]
    async fn test_route_rate_limited_returns_rejected() {
        let (state, router) = setup().await;
        let sender = [1u8; 32];
        let recipient = [2u8; 32];

        // Create state with very low rate limit
        let db = Database::in_memory().await.unwrap();
        db.migrate().await.unwrap();
        let state = Arc::new(ServerState::new(db, 2, 7)); // Only 2 per minute
        let router = MessageRouter::new(state.clone());

        // Send 2 messages (should succeed)
        for i in 0..2u8 {
            let message_id = [i; 16];
            let status = router.route(&sender, &recipient, &message_id, &[i]).await;
            assert_eq!(status, SendStatus::Queued); // Offline, so queued
        }

        // 3rd should be rejected
        let message_id = [99u8; 16];
        let status = router.route(&sender, &recipient, &message_id, &[99]).await;
        assert_eq!(status, SendStatus::Rejected);
    }

    #[tokio::test]
    async fn test_deliver_pending_sends_all_messages() {
        let (state, router) = setup().await;
        let sender = [1u8; 32];
        let recipient = [2u8; 32];

        // Store some pending messages directly
        for i in 0..3u8 {
            let message_id = [i; 16];
            state
                .pending
                .store(&recipient, &sender, &message_id, &[i], 7)
                .await
                .unwrap();
        }

        // Connect recipient
        let (tx, mut rx) = mpsc::channel(10);
        state.register_connection(recipient, tx);

        // Deliver pending
        let delivered = router.deliver_pending(&recipient).await;
        assert_eq!(delivered, 3);

        // Verify messages received
        for _ in 0..3 {
            let msg = rx.recv().await.unwrap();
            assert!(!msg.is_empty());
        }
    }

    #[tokio::test]
    async fn test_deliver_pending_returns_count() {
        let (state, router) = setup().await;
        let recipient = [2u8; 32];

        // No pending messages, no connection
        let delivered = router.deliver_pending(&recipient).await;
        assert_eq!(delivered, 0);
    }

    #[tokio::test]
    async fn test_ack_deletes_message() {
        let (state, router) = setup().await;
        let sender = [1u8; 32];
        let recipient = [2u8; 32];
        let message_id = [3u8; 16];

        // Store a message
        state
            .pending
            .store(&recipient, &sender, &message_id, &[1, 2, 3], 7)
            .await
            .unwrap();

        assert_eq!(state.pending.count(&recipient).await.unwrap(), 1);

        // ACK it
        let deleted = router.ack_message(&message_id).await;
        assert!(deleted);

        assert_eq!(state.pending.count(&recipient).await.unwrap(), 0);
    }
}
