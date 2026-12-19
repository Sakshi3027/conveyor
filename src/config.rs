use std::env;
use std::time::Duration;

#[derive(Clone, Debug)]
pub struct Config {
    pub database_url: String,
    pub addr: String,
    pub max_connections: u32,
    /// queues this process works, each with its own concurrency.
    /// empty means api only
    pub queues: Vec<(String, usize)>,
    pub lease: Duration,
    pub drain: Duration,
    pub retention: crate::retention::Retention,
    pub batch_completions: bool,
}

fn num<T: std::str::FromStr>(key: &str, default: T) -> T {
    env::var(key)
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(default)
}

/// "default:8,emails:2" -> [("default", 8), ("emails", 2)]. a bare name gets 8.
pub fn parse_queues(spec: &str) -> Result<Vec<(String, usize)>, String> {
    spec.split(',')
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(|part| match part.split_once(':') {
            None => Ok((part.to_string(), 8)),
            Some((name, n)) => match n.parse::<usize>() {
                Ok(n) if n > 0 && !name.is_empty() => Ok((name.to_string(), n)),
                _ => Err(format!("bad queue spec '{part}'")),
            },
        })
        .collect()
}

impl Config {
    pub fn from_env() -> anyhow::Result<Self> {
        let queues = match env::var("CONVEYOR_QUEUES") {
            Ok(v) => parse_queues(&v).map_err(anyhow::Error::msg)?,
            Err(_) => vec![("default".into(), 8)],
        };
        Ok(Self {
            database_url: env::var("DATABASE_URL")
                .unwrap_or_else(|_| "postgres://conveyor:conveyor@localhost:5432/conveyor".into()),
            addr: env::var("CONVEYOR_ADDR").unwrap_or_else(|_| "0.0.0.0:8080".into()),
            max_connections: num("CONVEYOR_DB_POOL", 20),
            queues,
            lease: Duration::from_millis(num("CONVEYOR_LEASE_MS", 30_000)),
            drain: Duration::from_millis(num("CONVEYOR_DRAIN_MS", 20_000)),
            batch_completions: num("CONVEYOR_BATCH_COMPLETE", 1) == 1,
            retention: crate::retention::Retention {
                archive_after: Duration::from_secs(num("CONVEYOR_ARCHIVE_AFTER_SECS", 24 * 3600)),
                keep_history: Duration::from_secs(num("CONVEYOR_HISTORY_DAYS", 30) * 24 * 3600),
                ..Default::default()
            },
        })
    }
}

#[cfg(test)]
mod tests {
    use super::parse_queues;

    #[test]
    fn queue_specs() {
        assert_eq!(
            parse_queues("default:4, emails:1,reports").unwrap(),
            vec![
                ("default".into(), 4),
                ("emails".into(), 1),
                ("reports".into(), 8)
            ]
        );
        assert!(parse_queues("").unwrap().is_empty());
        assert!(parse_queues("x:0").is_err());
        assert!(parse_queues(":3").is_err());
    }
}
