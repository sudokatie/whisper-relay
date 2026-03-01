//! Per-peer rate limiting

use dashmap::DashMap;
use std::time::{Duration, Instant};

/// Rate window tracking for a single peer
struct RateWindow {
    window_start: Instant,
    count: u32,
}

/// Per-peer rate limiter using sliding window
pub struct RateLimiter {
    limits: DashMap<[u8; 32], RateWindow>,
    limit_per_min: u32,
    window_duration: Duration,
}

impl RateLimiter {
    /// Create a new rate limiter with specified limit per minute
    pub fn new(limit_per_min: u32) -> Self {
        Self {
            limits: DashMap::new(),
            limit_per_min,
            window_duration: Duration::from_secs(60),
        }
    }

    /// Check if a peer is under the rate limit (doesn't increment)
    pub fn check(&self, peer_id: &[u8; 32]) -> bool {
        let now = Instant::now();

        if let Some(window) = self.limits.get(peer_id) {
            // Check if window has expired
            if now.duration_since(window.window_start) >= self.window_duration {
                return true; // Window expired, would reset
            }
            window.count < self.limit_per_min
        } else {
            true // No window yet, allowed
        }
    }

    /// Record a message sent by a peer (increments counter)
    pub fn record(&self, peer_id: &[u8; 32]) {
        let now = Instant::now();

        self.limits
            .entry(*peer_id)
            .and_modify(|window| {
                // Check if window has expired
                if now.duration_since(window.window_start) >= self.window_duration {
                    // Reset window
                    window.window_start = now;
                    window.count = 1;
                } else {
                    window.count += 1;
                }
            })
            .or_insert(RateWindow {
                window_start: now,
                count: 1,
            });
    }

    /// Check and record in one operation (returns true if allowed)
    pub fn check_and_record(&self, peer_id: &[u8; 32]) -> bool {
        if self.check(peer_id) {
            self.record(peer_id);
            true
        } else {
            false
        }
    }

    /// Cleanup old rate limit entries (call periodically)
    /// Returns the number of entries removed
    pub fn cleanup(&self) -> usize {
        let now = Instant::now();
        let before = self.limits.len();
        self.limits.retain(|_, window| {
            now.duration_since(window.window_start) < self.window_duration * 2
        });
        before - self.limits.len()
    }

    /// Get current count for a peer (for testing/monitoring)
    pub fn get_count(&self, peer_id: &[u8; 32]) -> u32 {
        self.limits
            .get(peer_id)
            .map(|w| w.count)
            .unwrap_or(0)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_under_limit_returns_true() {
        let limiter = RateLimiter::new(10);
        let peer_id = [1u8; 32];

        // Should be allowed when under limit
        assert!(limiter.check(&peer_id));
        
        // Record a few
        for _ in 0..5 {
            limiter.record(&peer_id);
        }
        
        // Still under limit
        assert!(limiter.check(&peer_id));
    }

    #[test]
    fn test_at_limit_returns_false() {
        let limiter = RateLimiter::new(5);
        let peer_id = [1u8; 32];

        // Fill up to limit
        for _ in 0..5 {
            limiter.record(&peer_id);
        }

        // At limit, should return false
        assert!(!limiter.check(&peer_id));
    }

    #[test]
    fn test_check_and_record() {
        let limiter = RateLimiter::new(3);
        let peer_id = [1u8; 32];

        // First 3 should succeed
        assert!(limiter.check_and_record(&peer_id));
        assert!(limiter.check_and_record(&peer_id));
        assert!(limiter.check_and_record(&peer_id));

        // 4th should fail
        assert!(!limiter.check_and_record(&peer_id));
    }

    #[test]
    fn test_multiple_peers_isolated() {
        let limiter = RateLimiter::new(2);
        let peer1 = [1u8; 32];
        let peer2 = [2u8; 32];

        // Fill peer1's limit
        limiter.record(&peer1);
        limiter.record(&peer1);
        assert!(!limiter.check(&peer1));

        // peer2 should still be allowed
        assert!(limiter.check(&peer2));
        limiter.record(&peer2);
        assert!(limiter.check(&peer2));
    }

    #[test]
    fn test_cleanup_removes_old_entries() {
        let limiter = RateLimiter::new(10);
        let peer_id = [1u8; 32];

        // Record something
        limiter.record(&peer_id);
        assert_eq!(limiter.get_count(&peer_id), 1);

        // Cleanup shouldn't remove recent entries
        limiter.cleanup();
        assert_eq!(limiter.get_count(&peer_id), 1);

        // Note: Can't easily test time-based expiry without mocking time
        // The cleanup will remove entries after 2x window duration
    }
}
