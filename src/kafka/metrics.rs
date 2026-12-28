//! Optional AutoMQ broker Prometheus samples. These describe the entire broker.
use super::automq::http_agent;
use crate::store::{BrokerCacheSample, Store};
use std::{collections::BTreeMap, time::Duration};

pub(super) async fn run(
    store: Store,
    cluster: String,
    endpoints: BTreeMap<String, String>,
    interval: Duration,
) {
    while store.available() {
        let mut tasks = tokio::task::JoinSet::new();
        for (broker, uri) in &endpoints {
            let (broker, uri) = (broker.clone(), uri.clone());
            tasks.spawn_blocking(move || {
                let body = http_agent()
                    .get(&uri)
                    .call()
                    .ok()?
                    .body_mut()
                    .with_config()
                    .limit(4 * 1024 * 1024)
                    .read_to_string()
                    .ok()?;
                let mut sample = parse(&body);
                sample.broker = broker;
                sample.observed_ms = chrono::Utc::now().timestamp_millis();
                sample.stale_after_ms = (interval.as_millis() as i64 * 3).max(120_000);
                Some(sample)
            });
        }
        let mut latest = store
            .broker_cache
            .read()
            .await
            .get(&cluster)
            .cloned()
            .unwrap_or_default();
        while let Some(result) = tasks.join_next().await {
            if let Ok(Some(sample)) = result {
                latest.retain(|old| old.broker != sample.broker);
                latest.push(sample);
            }
        }
        latest.sort_by(|a, b| a.broker.cmp(&b.broker));
        store
            .broker_cache
            .write()
            .await
            .insert(cluster.clone(), latest);
        tokio::time::sleep(interval).await;
    }
}

fn parse(body: &str) -> BrokerCacheSample {
    let mut sample = BrokerCacheSample::default();
    for line in body.lines().filter(|l| !l.starts_with('#')) {
        let Some((metric, value)) = line.rsplit_once(' ') else {
            continue;
        };
        let Ok(value) = value.parse::<f64>() else {
            continue;
        };
        if !value.is_finite() || value < 0.0 || value >= u64::MAX as f64 {
            continue;
        }
        let value = value as u64;
        let name = metric
            .split('{')
            .next()
            .unwrap_or_default()
            .to_ascii_lowercase();
        if name.ends_with("delta_wal_cache_size") || name.ends_with("delta_wal_cache_size_bytes") {
            sample.wal_cache_bytes = Some(value);
        } else if name.ends_with("block_cache_size") || name.ends_with("block_cache_size_bytes") {
            sample.block_cache_bytes = Some(value);
        } else if name.contains("operation_latency") && name.ends_with("_count") {
            let target = match (
                metric.contains("operation_name=\"read_log_cache\""),
                metric.contains("operation_name=\"read_block_cache\""),
                metric.contains("status=\"hit\""),
                metric.contains("status=\"miss\""),
            ) {
                (true, false, true, false) => &mut sample.log_hits,
                (true, false, false, true) => &mut sample.log_misses,
                (false, true, true, false) => &mut sample.block_hits,
                (false, true, false, true) => &mut sample.block_misses,
                _ => continue,
            };
            *target = Some(target.unwrap_or(0).saturating_add(value));
        }
    }
    sample
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn cache_metrics_are_optional_and_broker_wide() {
        let sample = parse(
            "Kafka_stream_delta_wal_cache_size_bytes 1024\nKafka_stream_operation_latency_count{operation_name=\"read_log_cache\",status=\"hit\"} 42\nKafka_stream_operation_latency_count{operation_name=\"read_block_cache\",status=\"miss\"} 3\n",
        );
        assert_eq!(sample.wal_cache_bytes, Some(1024));
        assert_eq!(sample.log_hits, Some(42));
        assert_eq!(sample.block_misses, Some(3));
        assert_eq!(sample.block_cache_bytes, None);
    }
}
