//! Prometheus metrics export

use prometheus::{
    Counter, CounterVec, Gauge, Histogram, HistogramOpts, IntCounter, IntCounterVec, IntGauge,
    Opts, Registry,
};
use std::sync::OnceLock;

/// Global metrics registry
static REGISTRY: OnceLock<Metrics> = OnceLock::new();

/// Get the global metrics instance
pub fn metrics() -> &'static Metrics {
    REGISTRY.get_or_init(Metrics::new)
}

/// Metrics collection
pub struct Metrics {
    /// Total messages sent through the relay
    pub messages_total: IntCounter,
    /// Messages by status (delivered, queued, rejected)
    pub messages_by_status: IntCounterVec,
    /// Currently connected clients
    pub connections_active: IntGauge,
    /// Total connections since start
    pub connections_total: IntCounter,
    /// Authentication attempts
    pub auth_attempts: IntCounter,
    /// Failed authentication attempts
    pub auth_failures: IntCounter,
    /// Pending messages in storage
    pub pending_messages: IntGauge,
    /// Message latency in seconds
    pub message_latency: Histogram,
    /// Rate limit rejections
    pub rate_limit_rejections: IntCounter,
}

impl Metrics {
    /// Create a new metrics collection
    pub fn new() -> Self {
        let messages_total = IntCounter::new("messages_total", "Total messages sent through relay")
            .expect("valid counter");

        let messages_by_status = IntCounterVec::new(
            Opts::new("messages_by_status", "Messages by delivery status"),
            &["status"],
        )
        .expect("valid counter vec");

        let connections_active =
            IntGauge::new("connections_active", "Currently connected clients")
                .expect("valid gauge");

        let connections_total =
            IntCounter::new("connections_total", "Total connections since start")
                .expect("valid counter");

        let auth_attempts =
            IntCounter::new("auth_attempts_total", "Total authentication attempts")
                .expect("valid counter");

        let auth_failures =
            IntCounter::new("auth_failures_total", "Failed authentication attempts")
                .expect("valid counter");

        let pending_messages =
            IntGauge::new("pending_messages", "Pending messages in storage").expect("valid gauge");

        let message_latency = Histogram::with_opts(
            HistogramOpts::new("message_latency_seconds", "Message delivery latency")
                .buckets(vec![0.001, 0.005, 0.01, 0.05, 0.1, 0.5, 1.0, 5.0]),
        )
        .expect("valid histogram");

        let rate_limit_rejections =
            IntCounter::new("rate_limit_rejections_total", "Rate limit rejections")
                .expect("valid counter");

        Self {
            messages_total,
            messages_by_status,
            connections_active,
            connections_total,
            auth_attempts,
            auth_failures,
            pending_messages,
            message_latency,
            rate_limit_rejections,
        }
    }

    /// Increment message counter
    pub fn inc_message(&self) {
        self.messages_total.inc();
    }

    /// Increment message by status
    pub fn inc_message_status(&self, status: &str) {
        self.messages_by_status.with_label_values(&[status]).inc();
    }

    /// Record a new connection
    pub fn inc_connection(&self) {
        self.connections_active.inc();
        self.connections_total.inc();
    }

    /// Record a disconnection
    pub fn dec_connection(&self) {
        self.connections_active.dec();
    }

    /// Record auth attempt
    pub fn inc_auth_attempt(&self) {
        self.auth_attempts.inc();
    }

    /// Record auth failure
    pub fn inc_auth_failure(&self) {
        self.auth_failures.inc();
    }

    /// Update pending message count
    pub fn set_pending(&self, count: i64) {
        self.pending_messages.set(count);
    }

    /// Record message latency
    pub fn observe_latency(&self, seconds: f64) {
        self.message_latency.observe(seconds);
    }

    /// Record rate limit rejection
    pub fn inc_rate_limit(&self) {
        self.rate_limit_rejections.inc();
    }

    /// Export metrics in Prometheus text format
    pub fn export(&self) -> String {
        use prometheus::Encoder;
        use prometheus::TextEncoder;

        let mut buffer = Vec::new();
        let encoder = TextEncoder::new();

        // Create a temporary registry for encoding
        let registry = Registry::new();
        registry
            .register(Box::new(self.messages_total.clone()))
            .ok();
        registry
            .register(Box::new(self.messages_by_status.clone()))
            .ok();
        registry
            .register(Box::new(self.connections_active.clone()))
            .ok();
        registry
            .register(Box::new(self.connections_total.clone()))
            .ok();
        registry.register(Box::new(self.auth_attempts.clone())).ok();
        registry.register(Box::new(self.auth_failures.clone())).ok();
        registry
            .register(Box::new(self.pending_messages.clone()))
            .ok();
        registry
            .register(Box::new(self.message_latency.clone()))
            .ok();
        registry
            .register(Box::new(self.rate_limit_rejections.clone()))
            .ok();

        encoder.encode(&registry.gather(), &mut buffer).ok();
        String::from_utf8(buffer).unwrap_or_default()
    }
}

impl Default for Metrics {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_counters_increment() {
        let m = Metrics::new();
        assert_eq!(m.messages_total.get(), 0);
        m.inc_message();
        assert_eq!(m.messages_total.get(), 1);
        m.inc_message();
        assert_eq!(m.messages_total.get(), 2);
    }

    #[test]
    fn test_gauges_update() {
        let m = Metrics::new();
        assert_eq!(m.connections_active.get(), 0);
        m.inc_connection();
        assert_eq!(m.connections_active.get(), 1);
        m.dec_connection();
        assert_eq!(m.connections_active.get(), 0);
    }

    #[test]
    fn test_message_by_status() {
        let m = Metrics::new();
        m.inc_message_status("delivered");
        m.inc_message_status("queued");
        m.inc_message_status("delivered");

        assert_eq!(m.messages_by_status.with_label_values(&["delivered"]).get(), 2);
        assert_eq!(m.messages_by_status.with_label_values(&["queued"]).get(), 1);
    }

    #[test]
    fn test_export_format() {
        let m = Metrics::new();
        m.inc_message();
        m.inc_connection();

        let output = m.export();
        assert!(output.contains("messages_total"));
        assert!(output.contains("connections_active"));
    }
}
