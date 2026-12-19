//! Periodic OTLP/gRPC export of the same reader projection as the dashboard.
use crate::{model::Model, store::Store};
use opentelemetry_proto::tonic::{
    collector::metrics::v1::{
        ExportMetricsServiceRequest, metrics_service_client::MetricsServiceClient,
    },
    common::v1::{AnyValue, KeyValue, any_value},
    metrics::v1::{
        AggregationTemporality, Gauge, Metric, NumberDataPoint, ResourceMetrics, ScopeMetrics, Sum,
        metric::Data, number_data_point::Value,
    },
    resource::v1::Resource,
};
use std::{collections::BTreeMap, time::Duration};
use tonic::transport::{ClientTlsConfig, Endpoint};

fn attr(key: &str, value: &str) -> KeyValue {
    KeyValue {
        key: key.into(),
        value: Some(AnyValue {
            value: Some(any_value::Value::StringValue(value.into())),
        }),
        ..Default::default()
    }
}

fn collect(model: &Model, now: i64) -> ExportMetricsServiceRequest {
    let mut metrics = BTreeMap::new();
    for (dataset, d) in &model.datasets {
        for (reference, b) in &d.refs {
            for ((consumer, instance), r) in &b.readers {
                if r.current.is_empty() && r.checkpoint.is_empty() {
                    continue;
                }
                let mut attrs = vec![
                    attr("dataset", dataset),
                    attr("branch", reference),
                    attr("consumer", consumer),
                ];
                if !instance.is_empty() {
                    attrs.push(attr("instance", instance));
                }
                let mut emit =
                    |name: &'static str, unit: &str, value: Option<Value>, start: Option<i64>| {
                        let Some(value) = value else {
                            return;
                        };
                        let point = NumberDataPoint {
                            attributes: attrs.clone(),
                            time_unix_nano: now as u64 * 1_000_000,
                            start_time_unix_nano: start.unwrap_or_default() as u64 * 1_000_000,
                            value: Some(value),
                            ..Default::default()
                        };
                        let m = metrics.entry(name).or_insert_with(|| Metric {
                            name: format!("lakewatch.reader.{name}"),
                            unit: unit.into(),
                            data: Some(if start.is_some() {
                                Data::Sum(Sum {
                                    aggregation_temporality: AggregationTemporality::Cumulative
                                        .into(),
                                    is_monotonic: true,
                                    ..Default::default()
                                })
                            } else {
                                Data::Gauge(Gauge::default())
                            }),
                            ..Default::default()
                        });
                        match &mut m.data {
                            Some(Data::Sum(s)) => s.data_points.push(point),
                            Some(Data::Gauge(g)) => g.data_points.push(point),
                            _ => unreachable!(),
                        }
                    };
                let lag = d.lag(&b.head, &r.checkpoint);
                emit(
                    "processed.rate",
                    "By/s",
                    r.work.last_throughput_bps.map(Value::AsInt),
                    None,
                );
                let pace = d.pace(b, r, &lag, now);
                let seconds = |ms: i64| Value::AsDouble(ms.max(0) as f64 / 1000.);
                emit("lag.bytes", "By", lag.bytes.map(Value::AsInt), None);
                emit(
                    "lag.records",
                    "{record}",
                    lag.records.map(Value::AsInt),
                    None,
                );
                emit(
                    "lag.snapshots",
                    "{snapshot}",
                    lag.revisions.map(|n| Value::AsInt(n as i64)),
                    None,
                );
                emit("lag.seconds", "s", lag.milliseconds.map(seconds), None);
                emit(
                    "head.age",
                    "s",
                    (b.updated > 0).then(|| seconds(now - b.updated)),
                    None,
                );
                emit(
                    "checkpoint.age",
                    "s",
                    (r.completed > 0).then(|| seconds(now - r.completed)),
                    None,
                );
                emit(
                    "snapshot.duration",
                    "s",
                    r.work.duration_ms.map(seconds),
                    None,
                );
                emit(
                    "processed.bytes",
                    "By",
                    r.work.bytes.map(Value::AsInt),
                    r.work.since,
                );
                emit(
                    "processed.records",
                    "{record}",
                    r.work.records.map(Value::AsInt),
                    r.work.since,
                );
                emit(
                    "advance.rate",
                    "By/s",
                    pace.advanced_bps.map(Value::AsInt),
                    None,
                );
                emit(
                    "incoming.rate",
                    "By/s",
                    pace.incoming_bps.map(Value::AsInt),
                    None,
                );
                emit(
                    "catch_up.duration",
                    "s",
                    pace.catch_up_ms.map(seconds),
                    None,
                );
                emit(
                    "replaying",
                    "1",
                    Some(Value::AsInt(i64::from(!r.replay_until.is_empty()))),
                    None,
                );
                emit(
                    "checkpoint.expiration_confirmed",
                    "1",
                    (r.completed > 0).then(|| Value::AsInt(i64::from(d.expired(&r.checkpoint)))),
                    None,
                );
            }
        }
    }
    ExportMetricsServiceRequest {
        resource_metrics: vec![ResourceMetrics {
            resource: Some(Resource {
                attributes: vec![attr("service.name", "lakewatch")],
                ..Default::default()
            }),
            scope_metrics: vec![ScopeMetrics {
                metrics: metrics.into_values().collect(),
                ..Default::default()
            }],
            ..Default::default()
        }],
    }
}

pub fn start(store: Store, url: String, interval_ms: u64) -> anyhow::Result<()> {
    anyhow::ensure!(
        interval_ms >= 1000,
        "OTEL_METRIC_EXPORT_INTERVAL must be at least 1000 ms"
    );
    let secure = url.starts_with("https://");
    anyhow::ensure!(
        secure || url.starts_with("http://"),
        "expected http(s) OTLP/gRPC endpoint"
    );
    let mut endpoint = Endpoint::from_shared(url)?.connect_timeout(Duration::from_secs(4));
    anyhow::ensure!(
        endpoint.uri().path() == "/",
        "OTLP/gRPC endpoint must not include a path"
    );
    if secure {
        endpoint = endpoint.tls_config(ClientTlsConfig::new().with_webpki_roots())?;
    }
    let mut client = MetricsServiceClient::new(endpoint.connect_lazy());
    tokio::spawn(async move {
        let mut ticker = tokio::time::interval(Duration::from_millis(interval_ms));
        ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        while store.available() {
            ticker.tick().await;
            let batch = {
                let model = store.view.read().await;
                collect(&model, chrono::Utc::now().timestamp_millis())
            };
            if batch.resource_metrics[0].scope_metrics[0]
                .metrics
                .is_empty()
            {
                continue;
            }
            match tokio::time::timeout(Duration::from_secs(10), client.export(batch)).await {
                Ok(Ok(response)) => {
                    if let Some(partial) = response.into_inner().partial_success {
                        eprintln!(
                            "OTLP rejected {} data points: {}",
                            partial.rejected_data_points, partial.error_message
                        );
                    }
                }
                Ok(Err(e)) => eprintln!("OTLP export failed: {e}"),
                Err(_) => eprintln!("OTLP export timed out"),
            }
        }
    });
    Ok(())
}
