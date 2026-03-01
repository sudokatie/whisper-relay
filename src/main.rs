use clap::Parser;
use std::path::PathBuf;
use tracing::info;
use whisper_relay::config::Config;
use whisper_relay::server::Server;

#[derive(Parser)]
#[command(name = "whisper-relay")]
#[command(version)]
#[command(about = "Relay server for Whisper encrypted messaging")]
struct Cli {
    /// Port to listen on
    #[arg(short, long, default_value = "8080")]
    port: u16,

    /// Config file path
    #[arg(short, long)]
    config: Option<PathBuf>,

    /// Database path
    #[arg(short, long)]
    db: Option<PathBuf>,

    /// Enable verbose logging
    #[arg(short, long)]
    verbose: bool,
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let cli = Cli::parse();

    // Initialize logging
    let log_level = if cli.verbose { "debug" } else { "info" };
    tracing_subscriber::fmt()
        .with_env_filter(log_level)
        .init();

    // Load config
    let mut config = if let Some(ref path) = cli.config {
        Config::from_file(path)?
    } else {
        Config::load()
    };

    // Override with CLI args
    config.port = cli.port;
    if let Some(db) = cli.db {
        config.db_path = db;
    }

    // Validate
    config.validate().map_err(|e| e.to_string())?;

    info!("whisper-relay v{}", env!("CARGO_PKG_VERSION"));
    info!("Listening on {}:{}", config.host, config.port);
    info!("Database: {:?}", config.db_path);

    // Start server
    let server = Server::new(config).await?;
    server.run().await?;

    Ok(())
}
