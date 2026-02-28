use serde::Deserialize;
use std::env;
use std::path::{Path, PathBuf};

#[derive(Debug, Clone, Deserialize)]
pub struct Config {
    #[serde(default = "default_port")]
    pub port: u16,
    #[serde(default = "default_host")]
    pub host: String,
    #[serde(default = "default_db_path")]
    pub db_path: PathBuf,
    #[serde(default = "default_message_ttl")]
    pub message_ttl_days: u32,
    #[serde(default = "default_rate_limit")]
    pub rate_limit_per_min: u32,
    #[serde(default = "default_max_message_size")]
    pub max_message_size: usize,
    #[serde(default = "default_connections_per_ip")]
    pub connections_per_ip: u32,
    #[serde(default = "default_log_level")]
    pub log_level: String,
}

fn default_port() -> u16 {
    8080
}
fn default_host() -> String {
    "0.0.0.0".to_string()
}
fn default_db_path() -> PathBuf {
    PathBuf::from("./relay.db")
}
fn default_message_ttl() -> u32 {
    7
}
fn default_rate_limit() -> u32 {
    100
}
fn default_max_message_size() -> usize {
    65536
}
fn default_connections_per_ip() -> u32 {
    10
}
fn default_log_level() -> String {
    "info".to_string()
}

impl Default for Config {
    fn default() -> Self {
        Self {
            port: default_port(),
            host: default_host(),
            db_path: default_db_path(),
            message_ttl_days: default_message_ttl(),
            rate_limit_per_min: default_rate_limit(),
            max_message_size: default_max_message_size(),
            connections_per_ip: default_connections_per_ip(),
            log_level: default_log_level(),
        }
    }
}

impl Config {
    pub fn load() -> Self {
        Self::from_env()
    }

    pub fn from_file(path: &Path) -> Result<Self, Box<dyn std::error::Error>> {
        let content = std::fs::read_to_string(path)?;
        let config: Config = toml::from_str(&content)?;
        Ok(config)
    }

    pub fn from_env() -> Self {
        Config {
            port: env::var("RELAY_PORT")
                .ok()
                .and_then(|v| v.parse().ok())
                .unwrap_or_else(default_port),
            host: env::var("RELAY_HOST").unwrap_or_else(|_| default_host()),
            db_path: env::var("RELAY_DB_PATH")
                .map(PathBuf::from)
                .unwrap_or_else(|_| default_db_path()),
            message_ttl_days: env::var("RELAY_MESSAGE_TTL_DAYS")
                .ok()
                .and_then(|v| v.parse().ok())
                .unwrap_or_else(default_message_ttl),
            rate_limit_per_min: env::var("RELAY_RATE_LIMIT_PER_MIN")
                .ok()
                .and_then(|v| v.parse().ok())
                .unwrap_or_else(default_rate_limit),
            max_message_size: env::var("RELAY_MAX_MESSAGE_SIZE")
                .ok()
                .and_then(|v| v.parse().ok())
                .unwrap_or_else(default_max_message_size),
            connections_per_ip: env::var("RELAY_CONNECTIONS_PER_IP")
                .ok()
                .and_then(|v| v.parse().ok())
                .unwrap_or_else(default_connections_per_ip),
            log_level: env::var("RELAY_LOG_LEVEL").unwrap_or_else(|_| default_log_level()),
        }
    }

    pub fn validate(&self) -> Result<(), String> {
        if self.port == 0 {
            return Err("Port cannot be 0".to_string());
        }
        if self.rate_limit_per_min == 0 {
            return Err("Rate limit must be > 0".to_string());
        }
        if self.max_message_size == 0 {
            return Err("Max message size must be > 0".to_string());
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Write;
    use tempfile::NamedTempFile;

    #[test]
    fn test_default_values() {
        let config = Config::default();
        assert_eq!(config.port, 8080);
        assert_eq!(config.host, "0.0.0.0");
        assert_eq!(config.message_ttl_days, 7);
        assert_eq!(config.rate_limit_per_min, 100);
    }

    #[test]
    fn test_from_file() {
        let mut file = NamedTempFile::new().unwrap();
        writeln!(file, "port = 9000\nhost = \"127.0.0.1\"").unwrap();
        let config = Config::from_file(file.path()).unwrap();
        assert_eq!(config.port, 9000);
        assert_eq!(config.host, "127.0.0.1");
    }

    #[test]
    fn test_validation_fails_zero_port() {
        let mut config = Config::default();
        config.port = 0;
        assert!(config.validate().is_err());
    }

    #[test]
    fn test_validation_fails_zero_rate_limit() {
        let mut config = Config::default();
        config.rate_limit_per_min = 0;
        assert!(config.validate().is_err());
    }

    #[test]
    fn test_validation_passes() {
        let config = Config::default();
        assert!(config.validate().is_ok());
    }
}
