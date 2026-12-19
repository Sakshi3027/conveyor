use std::env;

#[derive(Clone, Debug)]
pub struct Config {
    pub database_url: String,
    pub addr: String,
    pub max_connections: u32,
    /// concurrent jobs this process runs. 0 means api only
    pub workers: usize,
    pub lease_ms: u64,
}

impl Config {
    pub fn from_env() -> Self {
        Self {
            database_url: env::var("DATABASE_URL")
                .unwrap_or_else(|_| "postgres://conveyor:conveyor@localhost:5432/conveyor".into()),
            addr: env::var("CONVEYOR_ADDR").unwrap_or_else(|_| "0.0.0.0:8080".into()),
            max_connections: env::var("CONVEYOR_DB_POOL")
                .ok()
                .and_then(|v| v.parse().ok())
                .unwrap_or(20),
            workers: env::var("CONVEYOR_WORKERS")
                .ok()
                .and_then(|v| v.parse().ok())
                .unwrap_or(8),
            lease_ms: env::var("CONVEYOR_LEASE_MS")
                .ok()
                .and_then(|v| v.parse().ok())
                .unwrap_or(30_000),
        }
    }
}
