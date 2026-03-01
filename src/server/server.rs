//! Server setup - axum router and WebSocket handling

use crate::config::Config;
use crate::metrics::metrics;
use crate::server::handler::handle_connection;
use crate::server::state::ServerState;
use crate::storage::db::Database;
use axum::{
    extract::{ws::WebSocketUpgrade, State},
    http::StatusCode,
    response::IntoResponse,
    routing::get,
    Router,
};
use std::net::SocketAddr;
use std::sync::Arc;
use tokio::net::TcpListener;
use tokio::signal;
use tracing::{info, warn};

/// Server instance
pub struct Server {
    config: Config,
    state: Arc<ServerState>,
}

impl Server {
    /// Create a new server with the given config
    pub async fn new(config: Config) -> Result<Self, Box<dyn std::error::Error>> {
        // Initialize database
        let db = Database::new(&config.db_path).await?;
        db.migrate().await?;

        // Create server state
        let state = Arc::new(ServerState::new(
            db,
            config.rate_limit_per_min,
            config.message_ttl_days,
        ));

        Ok(Self { config, state })
    }

    /// Create a server with an in-memory database (for testing)
    pub async fn in_memory(config: Config) -> Result<Self, Box<dyn std::error::Error>> {
        let db = Database::in_memory().await?;
        db.migrate().await?;

        let state = Arc::new(ServerState::new(
            db,
            config.rate_limit_per_min,
            config.message_ttl_days,
        ));

        Ok(Self { config, state })
    }

    /// Get the server state (for testing)
    pub fn state(&self) -> Arc<ServerState> {
        self.state.clone()
    }

    /// Build the axum router
    pub fn router(&self) -> Router {
        Router::new()
            .route("/ws", get(ws_handler))
            .route("/health", get(health_handler))
            .route("/metrics", get(metrics_handler))
            .route("/", get(root_handler))
            .with_state(self.state.clone())
    }

    /// Run the server
    pub async fn run(&self) -> Result<(), Box<dyn std::error::Error>> {
        let addr = SocketAddr::from(([0, 0, 0, 0], self.config.port));
        let listener = TcpListener::bind(addr).await?;

        info!("whisper-relay listening on {}", addr);

        let router = self.router();

        axum::serve(listener, router)
            .with_graceful_shutdown(shutdown_signal())
            .await?;

        info!("Server shutdown complete");
        Ok(())
    }

    /// Run on a specific address (for testing)
    pub async fn run_on(&self, addr: SocketAddr) -> Result<(), Box<dyn std::error::Error>> {
        let listener = TcpListener::bind(addr).await?;

        info!("whisper-relay listening on {}", addr);

        let router = self.router();

        axum::serve(listener, router)
            .with_graceful_shutdown(shutdown_signal())
            .await?;

        Ok(())
    }
}

/// WebSocket upgrade handler
async fn ws_handler(
    ws: WebSocketUpgrade,
    State(state): State<Arc<ServerState>>,
) -> impl IntoResponse {
    ws.on_upgrade(move |socket| handle_connection(socket, state))
}

/// Health check endpoint
async fn health_handler() -> impl IntoResponse {
    (StatusCode::OK, "ok")
}

/// Metrics endpoint (Prometheus format)
async fn metrics_handler() -> impl IntoResponse {
    let output = metrics().export();
    (
        StatusCode::OK,
        [("content-type", "text/plain; version=0.0.4")],
        output,
    )
}

/// Root handler (info page)
async fn root_handler() -> impl IntoResponse {
    (
        StatusCode::OK,
        "whisper-relay - Encrypted messaging relay server\n\nEndpoints:\n  /ws     - WebSocket connection\n  /health - Health check\n",
    )
}

/// Graceful shutdown signal handler
async fn shutdown_signal() {
    let ctrl_c = async {
        signal::ctrl_c()
            .await
            .expect("Failed to install Ctrl+C handler");
    };

    #[cfg(unix)]
    let terminate = async {
        signal::unix::signal(signal::unix::SignalKind::terminate())
            .expect("Failed to install SIGTERM handler")
            .recv()
            .await;
    };

    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();

    tokio::select! {
        _ = ctrl_c => {
            info!("Received Ctrl+C, starting graceful shutdown");
        }
        _ = terminate => {
            info!("Received SIGTERM, starting graceful shutdown");
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::body::Body;
    use axum::http::Request;
    use tower::util::ServiceExt;

    async fn setup() -> Server {
        let config = Config::from_env();
        Server::in_memory(config).await.unwrap()
    }

    #[tokio::test]
    async fn test_health_check_returns_ok() {
        let server = setup().await;
        let router = server.router();

        let response = router
            .oneshot(
                Request::builder()
                    .uri("/health")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();

        assert_eq!(response.status(), StatusCode::OK);
    }

    #[tokio::test]
    async fn test_root_returns_info() {
        let server = setup().await;
        let router = server.router();

        let response = router
            .oneshot(
                Request::builder()
                    .uri("/")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();

        assert_eq!(response.status(), StatusCode::OK);
    }

    #[tokio::test]
    async fn test_server_creates() {
        let config = Config::from_env();
        let server = Server::in_memory(config).await;
        assert!(server.is_ok());
    }

    #[tokio::test]
    async fn test_metrics_endpoint() {
        let server = setup().await;
        let router = server.router();

        let response = router
            .oneshot(
                Request::builder()
                    .uri("/metrics")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();

        assert_eq!(response.status(), StatusCode::OK);
    }
}
