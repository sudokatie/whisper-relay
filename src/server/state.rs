//! Shared server state

use crate::limits::rate_limiter::RateLimiter;
use crate::storage::db::Database;
use crate::storage::pending::PendingStore;
use dashmap::DashMap;
use tokio::sync::mpsc::Sender;

/// Message to send to a connected peer
pub type PeerSender = Sender<Vec<u8>>;

/// Shared server state accessible by all connection handlers
pub struct ServerState {
    /// Database connection
    pub db: Database,
    /// Pending message store
    pub pending: PendingStore,
    /// Active connections: peer_id -> sender channel
    connections: DashMap<[u8; 32], PeerSender>,
    /// Rate limiter
    pub rate_limiter: RateLimiter,
    /// Message TTL in days
    pub message_ttl_days: u32,
}

impl ServerState {
    /// Create new server state
    pub fn new(db: Database, rate_limit_per_min: u32, message_ttl_days: u32) -> Self {
        let pending = PendingStore::new(db.clone());
        Self {
            db,
            pending,
            connections: DashMap::new(),
            rate_limiter: RateLimiter::new(rate_limit_per_min),
            message_ttl_days,
        }
    }

    /// Register a new connection
    pub fn register_connection(&self, peer_id: [u8; 32], sender: PeerSender) {
        self.connections.insert(peer_id, sender);
    }

    /// Unregister a connection
    pub fn unregister_connection(&self, peer_id: &[u8; 32]) {
        self.connections.remove(peer_id);
    }

    /// Get a sender for a connected peer
    pub fn get_connection(&self, peer_id: &[u8; 32]) -> Option<PeerSender> {
        self.connections.get(peer_id).map(|r| r.clone())
    }

    /// Check if a peer is connected
    pub fn is_connected(&self, peer_id: &[u8; 32]) -> bool {
        self.connections.contains_key(peer_id)
    }

    /// Get count of active connections
    pub fn connection_count(&self) -> usize {
        self.connections.len()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::sync::mpsc;

    async fn setup() -> ServerState {
        let db = Database::in_memory().await.unwrap();
        db.migrate().await.unwrap();
        ServerState::new(db, 100, 7)
    }

    #[tokio::test]
    async fn test_register_adds_connection() {
        let state = setup().await;
        let peer_id = [1u8; 32];
        let (tx, _rx) = mpsc::channel(10);

        state.register_connection(peer_id, tx);
        assert!(state.is_connected(&peer_id));
        assert_eq!(state.connection_count(), 1);
    }

    #[tokio::test]
    async fn test_unregister_removes_connection() {
        let state = setup().await;
        let peer_id = [1u8; 32];
        let (tx, _rx) = mpsc::channel(10);

        state.register_connection(peer_id, tx);
        assert!(state.is_connected(&peer_id));

        state.unregister_connection(&peer_id);
        assert!(!state.is_connected(&peer_id));
        assert_eq!(state.connection_count(), 0);
    }

    #[tokio::test]
    async fn test_get_returns_sender_when_connected() {
        let state = setup().await;
        let peer_id = [1u8; 32];
        let (tx, mut rx) = mpsc::channel(10);

        state.register_connection(peer_id, tx);

        let sender = state.get_connection(&peer_id);
        assert!(sender.is_some());

        // Verify we can send through it
        let sender = sender.unwrap();
        sender.send(vec![1, 2, 3]).await.unwrap();
        let received = rx.recv().await.unwrap();
        assert_eq!(received, vec![1, 2, 3]);
    }

    #[tokio::test]
    async fn test_get_returns_none_when_not_connected() {
        let state = setup().await;
        let peer_id = [1u8; 32];

        let sender = state.get_connection(&peer_id);
        assert!(sender.is_none());
    }

    #[tokio::test]
    async fn test_is_connected_accurate() {
        let state = setup().await;
        let peer1 = [1u8; 32];
        let peer2 = [2u8; 32];
        let (tx, _rx) = mpsc::channel(10);

        assert!(!state.is_connected(&peer1));
        assert!(!state.is_connected(&peer2));

        state.register_connection(peer1, tx);

        assert!(state.is_connected(&peer1));
        assert!(!state.is_connected(&peer2));
    }
}
