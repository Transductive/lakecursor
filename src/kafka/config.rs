use anyhow::{Context, ensure};
use krafka::auth::{AuthConfig, TlsConfig};
use std::{
    collections::{BTreeMap, BTreeSet},
    env,
    time::Duration,
};

pub(super) struct Config {
    pub(super) bootstrap: String,
    pub(super) cluster: String,
    pub(super) interval: Duration,
    pub(super) topics: BTreeSet<String>,
    pub(super) groups: BTreeSet<String>,
    pub(super) security: AuthConfig,
    pub(super) table_topics: BTreeMap<String, String>,
    pub(super) metrics_endpoints: BTreeMap<String, String>,
}
impl Config {
    pub(super) fn from_env() -> anyhow::Result<Option<Self>> {
        let bootstrap = env::var("LAKECURSOR_KAFKA_BOOTSTRAP_SERVERS").unwrap_or_default();
        if bootstrap.trim().is_empty() {
            return Ok(None);
        }
        let cluster = env::var("LAKECURSOR_KAFKA_CLUSTER").unwrap_or_else(|_| "default".into());
        ensure!(
            !cluster.is_empty()
                && cluster.len() <= 256
                && cluster.trim() == cluster
                && !cluster.chars().any(char::is_control),
            "invalid Kafka cluster alias"
        );
        let secs = env::var("LAKECURSOR_KAFKA_POLL_SECONDS")
            .unwrap_or_else(|_| "30".into())
            .parse::<u64>()
            .context("invalid Kafka polling interval")?;
        ensure!(
            (5..=3600).contains(&secs),
            "Kafka poll interval must be 5 to 3600 seconds"
        );
        let mut topics: BTreeSet<String> = env::var("LAKECURSOR_KAFKA_TOPICS")
            .unwrap_or_default()
            .split(',')
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_owned)
            .collect();
        let groups = env::var("LAKECURSOR_KAFKA_GROUPS")
            .unwrap_or_default()
            .split(',')
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_owned)
            .collect();
        let protocol =
            env::var("LAKECURSOR_KAFKA_SECURITY_PROTOCOL").unwrap_or_else(|_| "PLAINTEXT".into());
        let mut security = match protocol.as_str() {
            "PLAINTEXT" | "SSL" => AuthConfig::plaintext(),
            "SASL_PLAINTEXT" | "SASL_SSL" => {
                let user = env::var("LAKECURSOR_KAFKA_SASL_USERNAME")
                    .context("Kafka SASL username required")?;
                let password = match env::var("LAKECURSOR_KAFKA_SASL_PASSWORD_FILE") {
                    Ok(path) => std::fs::read_to_string(path)
                        .context("unable to read Kafka password file")?
                        .trim_end_matches(['\r', '\n'])
                        .to_owned(),
                    Err(_) => env::var("LAKECURSOR_KAFKA_SASL_PASSWORD")
                        .context("Kafka SASL password required")?,
                };
                ensure!(
                    !user.is_empty() && !password.is_empty(),
                    "Kafka SASL credentials must not be empty"
                );
                match env::var("LAKECURSOR_KAFKA_SASL_MECHANISM")
                    .unwrap_or_else(|_| "SCRAM-SHA-512".into())
                    .as_str()
                {
                    "PLAIN" => AuthConfig::sasl_plain(user, password),
                    "SCRAM-SHA-256" => AuthConfig::sasl_scram_sha256(user, password),
                    "SCRAM-SHA-512" => AuthConfig::sasl_scram_sha512(user, password),
                    _ => anyhow::bail!("unsupported Kafka SASL mechanism"),
                }
            }
            _ => anyhow::bail!("unsupported Kafka security protocol"),
        };
        if protocol.ends_with("SSL") {
            let mut tls = TlsConfig::new();
            if let Ok(ca) = env::var("LAKECURSOR_KAFKA_CA_FILE") {
                tls = tls.with_ca_cert(ca);
            }
            security = security.with_tls(tls);
        }
        let table_topics: BTreeMap<String, String> = serde_json::from_str(
            &env::var("LAKECURSOR_AUTOMQ_TABLE_TOPICS").unwrap_or_else(|_| "{}".into()),
        )
        .context("invalid AutoMQ Table Topic mapping")?;
        ensure!(
            table_topics.len() <= 32
                && table_topics.iter().all(|(topic, uri)| !topic.is_empty()
                    && topic.len() <= 249
                    && !matches!(topic.as_str(), "." | "..")
                    && topic
                        .bytes()
                        .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'))
                    && (uri.starts_with("http://") || uri.starts_with("https://"))),
            "invalid AutoMQ Table Topic mapping"
        );
        if !topics.is_empty() {
            topics.extend(table_topics.keys().cloned());
        }
        let metrics_endpoints: BTreeMap<String, String> = serde_json::from_str(
            &env::var("LAKECURSOR_AUTOMQ_METRICS_ENDPOINTS").unwrap_or_else(|_| "{}".into()),
        )
        .context("invalid AutoMQ metrics endpoints")?;
        ensure!(
            metrics_endpoints.len() <= 32
                && metrics_endpoints.iter().all(|(name, uri)| !name.is_empty()
                    && name.len() <= 256
                    && !name.chars().any(char::is_control)
                    && uri.len() <= 2048
                    && (uri.starts_with("http://") || uri.starts_with("https://"))),
            "invalid AutoMQ metrics endpoints"
        );
        Ok(Some(Self {
            bootstrap,
            cluster,
            interval: Duration::from_secs(secs),
            topics,
            groups,
            security,
            table_topics,
            metrics_endpoints,
        }))
    }
}
