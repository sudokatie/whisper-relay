//! Pending message storage operations

use super::db::Database;
use sqlx::Row;
use std::time::{SystemTime, UNIX_EPOCH};
use thiserror::Error;

#[derive(Debug, Error)]
pub enum PendingError {
    #[error("Database error: {0}")]
    Database(#[from] sqlx::Error),
}

/// A pending message waiting for delivery
#[derive(Debug, Clone)]
pub struct PendingMessage {
    pub sender: [u8; 32],
    pub message_id: [u8; 16],
    pub payload: Vec<u8>,
    pub timestamp: u64,
}

/// Storage for pending messages
#[derive(Clone)]
pub struct PendingStore {
    pub(crate) db: Database,
}

impl PendingStore {
    pub fn new(db: Database) -> Self {
        Self { db }
    }

    /// Store a pending message for later delivery
    pub async fn store(
        &self,
        recipient: &[u8; 32],
        sender: &[u8; 32],
        message_id: &[u8; 16],
        payload: &[u8],
        ttl_days: u32,
    ) -> Result<(), PendingError> {
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_secs() as i64;

        let expires_at = now + (ttl_days as i64 * 24 * 60 * 60);

        sqlx::query(
            r#"
            INSERT INTO pending_messages 
            (recipient_peer_id, sender_peer_id, message_id, encrypted_payload, created_at, expires_at)
            VALUES (?, ?, ?, ?, ?, ?)
            "#,
        )
        .bind(recipient.as_slice())
        .bind(sender.as_slice())
        .bind(message_id.as_slice())
        .bind(payload)
        .bind(now)
        .bind(expires_at)
        .execute(self.db.pool())
        .await?;

        Ok(())
    }

    /// Fetch all pending messages for a peer
    pub async fn fetch(&self, recipient: &[u8; 32]) -> Result<Vec<PendingMessage>, PendingError> {
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_secs() as i64;

        let rows = sqlx::query(
            r#"
            SELECT sender_peer_id, message_id, encrypted_payload, created_at
            FROM pending_messages
            WHERE recipient_peer_id = ? AND expires_at > ?
            ORDER BY created_at ASC
            "#,
        )
        .bind(recipient.as_slice())
        .bind(now)
        .fetch_all(self.db.pool())
        .await?;

        let mut messages = Vec::new();
        for row in rows {
            let sender_bytes: Vec<u8> = row.get("sender_peer_id");
            let message_id_bytes: Vec<u8> = row.get("message_id");
            let payload: Vec<u8> = row.get("encrypted_payload");
            let timestamp: i64 = row.get("created_at");

            let mut sender = [0u8; 32];
            let mut message_id = [0u8; 16];
            sender.copy_from_slice(&sender_bytes);
            message_id.copy_from_slice(&message_id_bytes);

            messages.push(PendingMessage {
                sender,
                message_id,
                payload,
                timestamp: timestamp as u64,
            });
        }

        Ok(messages)
    }

    /// Delete a message by ID
    pub async fn delete(&self, message_id: &[u8; 16]) -> Result<bool, PendingError> {
        let result = sqlx::query("DELETE FROM pending_messages WHERE message_id = ?")
            .bind(message_id.as_slice())
            .execute(self.db.pool())
            .await?;

        Ok(result.rows_affected() > 0)
    }

    /// Count pending messages for a peer
    pub async fn count(&self, recipient: &[u8; 32]) -> Result<u32, PendingError> {
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_secs() as i64;

        let result: (i64,) = sqlx::query_as(
            r#"
            SELECT COUNT(*) FROM pending_messages
            WHERE recipient_peer_id = ? AND expires_at > ?
            "#,
        )
        .bind(recipient.as_slice())
        .bind(now)
        .fetch_one(self.db.pool())
        .await?;

        Ok(result.0 as u32)
    }

    /// Delete all expired messages
    pub async fn delete_expired(&self) -> Result<u64, PendingError> {
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_secs() as i64;

        let result = sqlx::query("DELETE FROM pending_messages WHERE expires_at <= ?")
            .bind(now)
            .execute(self.db.pool())
            .await?;

        Ok(result.rows_affected())
    }

    /// Count all pending messages (for metrics)
    pub async fn count_all(&self) -> Result<u64, PendingError> {
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_secs() as i64;

        let result: (i64,) =
            sqlx::query_as("SELECT COUNT(*) FROM pending_messages WHERE expires_at > ?")
                .bind(now)
                .fetch_one(self.db.pool())
                .await?;

        Ok(result.0 as u64)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    async fn setup() -> PendingStore {
        let db = Database::in_memory().await.unwrap();
        db.migrate().await.unwrap();
        PendingStore::new(db)
    }

    #[tokio::test]
    async fn test_store_message() {
        let store = setup().await;
        let recipient = [1u8; 32];
        let sender = [2u8; 32];
        let message_id = [3u8; 16];
        let payload = vec![4u8; 100];

        store
            .store(&recipient, &sender, &message_id, &payload, 7)
            .await
            .unwrap();

        let count = store.count(&recipient).await.unwrap();
        assert_eq!(count, 1);
    }

    #[tokio::test]
    async fn test_fetch_returns_stored() {
        let store = setup().await;
        let recipient = [1u8; 32];
        let sender = [2u8; 32];
        let message_id = [3u8; 16];
        let payload = vec![4u8; 100];

        store
            .store(&recipient, &sender, &message_id, &payload, 7)
            .await
            .unwrap();

        let messages = store.fetch(&recipient).await.unwrap();
        assert_eq!(messages.len(), 1);
        assert_eq!(messages[0].sender, sender);
        assert_eq!(messages[0].message_id, message_id);
        assert_eq!(messages[0].payload, payload);
    }

    #[tokio::test]
    async fn test_fetch_returns_empty_when_none() {
        let store = setup().await;
        let recipient = [1u8; 32];

        let messages = store.fetch(&recipient).await.unwrap();
        assert!(messages.is_empty());
    }

    #[tokio::test]
    async fn test_delete_removes_message() {
        let store = setup().await;
        let recipient = [1u8; 32];
        let sender = [2u8; 32];
        let message_id = [3u8; 16];
        let payload = vec![4u8; 100];

        store
            .store(&recipient, &sender, &message_id, &payload, 7)
            .await
            .unwrap();

        let deleted = store.delete(&message_id).await.unwrap();
        assert!(deleted);

        let count = store.count(&recipient).await.unwrap();
        assert_eq!(count, 0);
    }

    #[tokio::test]
    async fn test_delete_returns_false_when_not_found() {
        let store = setup().await;
        let message_id = [99u8; 16];

        let deleted = store.delete(&message_id).await.unwrap();
        assert!(!deleted);
    }

    #[tokio::test]
    async fn test_count_is_accurate() {
        let store = setup().await;
        let recipient = [1u8; 32];
        let sender = [2u8; 32];

        for i in 0..5u8 {
            let message_id = [i; 16];
            store
                .store(&recipient, &sender, &message_id, &[i], 7)
                .await
                .unwrap();
        }

        let count = store.count(&recipient).await.unwrap();
        assert_eq!(count, 5);
    }

    #[tokio::test]
    async fn test_multiple_recipients_isolated() {
        let store = setup().await;
        let recipient1 = [1u8; 32];
        let recipient2 = [2u8; 32];
        let sender = [3u8; 32];

        // Store 3 for recipient1, 2 for recipient2
        for i in 0..3u8 {
            let message_id = [i; 16];
            store
                .store(&recipient1, &sender, &message_id, &[i], 7)
                .await
                .unwrap();
        }
        for i in 10..12u8 {
            let message_id = [i; 16];
            store
                .store(&recipient2, &sender, &message_id, &[i], 7)
                .await
                .unwrap();
        }

        assert_eq!(store.count(&recipient1).await.unwrap(), 3);
        assert_eq!(store.count(&recipient2).await.unwrap(), 2);
    }

    #[tokio::test]
    async fn test_delete_expired() {
        let store = setup().await;
        let recipient = [1u8; 32];
        let sender = [2u8; 32];

        // Store with 0 TTL (already expired)
        let message_id = [3u8; 16];
        let payload: &[u8] = &[0u8; 10];
        sqlx::query(
            r#"
            INSERT INTO pending_messages 
            (recipient_peer_id, sender_peer_id, message_id, encrypted_payload, created_at, expires_at)
            VALUES (?, ?, ?, ?, ?, ?)
            "#,
        )
        .bind(recipient.as_slice())
        .bind(sender.as_slice())
        .bind(message_id.as_slice())
        .bind(payload)
        .bind(1000i64)
        .bind(1001i64) // Expired long ago
        .execute(store.db.pool())
        .await
        .unwrap();

        // Store a valid message
        store
            .store(&recipient, &sender, &[4u8; 16], &[0u8; 10], 7)
            .await
            .unwrap();

        // Should have 1 valid, 1 expired
        let deleted = store.delete_expired().await.unwrap();
        assert_eq!(deleted, 1);

        // Only valid message remains
        let count = store.count(&recipient).await.unwrap();
        assert_eq!(count, 1);
    }

    #[tokio::test]
    async fn test_count_all() {
        let store = setup().await;
        let sender = [2u8; 32];

        // Store messages for different recipients
        for i in 0..3u8 {
            let recipient = [i + 10; 32];
            let message_id = [i; 16];
            store
                .store(&recipient, &sender, &message_id, &[i], 7)
                .await
                .unwrap();
        }

        let count = store.count_all().await.unwrap();
        assert_eq!(count, 3);
    }
}
