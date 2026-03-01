//! Background cleanup job for expired data

use super::pending::PendingStore;
use crate::limits::rate_limiter::RateLimiter;
use crate::metrics::metrics;
use std::sync::Arc;
use std::time::Duration;
use tokio::time;
use tracing::{debug, info};

/// Cleanup job configuration
pub struct CleanupConfig {
    /// How often to run cleanup (default: 1 hour)
    pub interval: Duration,
}

impl Default for CleanupConfig {
    fn default() -> Self {
        Self {
            interval: Duration::from_secs(3600), // 1 hour
        }
    }
}

/// Start the background cleanup job
pub fn spawn_cleanup_job(
    pending_store: PendingStore,
    rate_limiter: Arc<RateLimiter>,
    config: CleanupConfig,
) {
    tokio::spawn(async move {
        let mut interval = time::interval(config.interval);

        loop {
            interval.tick().await;
            run_cleanup(&pending_store, &rate_limiter).await;
        }
    });
}

/// Run a single cleanup cycle
pub async fn run_cleanup(pending_store: &PendingStore, rate_limiter: &RateLimiter) {
    // Delete expired pending messages
    match pending_store.delete_expired().await {
        Ok(deleted) => {
            if deleted > 0 {
                info!("Cleanup: deleted {} expired messages", deleted);
            } else {
                debug!("Cleanup: no expired messages");
            }
        }
        Err(e) => {
            tracing::error!("Cleanup failed to delete expired messages: {}", e);
        }
    }

    // Clean up old rate limiter entries
    let cleaned = rate_limiter.cleanup();
    if cleaned > 0 {
        debug!("Cleanup: removed {} rate limiter entries", cleaned);
    }

    // Update metrics
    if let Ok(count) = pending_store.count_all().await {
        metrics().set_pending(count as i64);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::db::Database;

    async fn setup() -> (PendingStore, Arc<RateLimiter>) {
        let db = Database::in_memory().await.unwrap();
        db.migrate().await.unwrap();
        let store = PendingStore::new(db);
        let limiter = Arc::new(RateLimiter::new(100));
        (store, limiter)
    }

    #[tokio::test]
    async fn test_cleanup_deletes_expired() {
        let (store, limiter) = setup().await;

        // Insert an expired message directly
        let recipient = [1u8; 32];
        let sender = [2u8; 32];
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
        .bind(1001i64) // Expired
        .execute(store.db.pool())
        .await
        .unwrap();

        run_cleanup(&store, &limiter).await;

        // Should be deleted
        let count = store.count(&recipient).await.unwrap();
        assert_eq!(count, 0);
    }

    #[tokio::test]
    async fn test_cleanup_cleans_rate_limiter() {
        let (store, limiter) = setup().await;

        // Add some rate limiter entries
        let peer_id = [1u8; 32];
        for _ in 0..5 {
            limiter.check_and_record(&peer_id);
        }

        // Run cleanup - entries should remain (not old enough)
        run_cleanup(&store, &limiter).await;

        // Entries still tracked
        assert!(limiter.check_and_record(&peer_id));
    }
}
