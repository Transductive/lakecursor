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

fn collect(model: &Model, now: i64, checkpoint_lag: bool) -> ExportMetricsServiceRequest {
    let mut metrics = BTreeMap::new();
    for (dataset, d) in &model.datasets {
        for (reference, b) in &d.refs {
            for ((consumer, instance), r) in &b.readers {
                if r.current.is_empty() && r.position().is_empty() {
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
                let hudi = d.format.eq_ignore_ascii_case("hudi");
                let distance_unit = if hudi { "{instant}" } else { "{snapshot}" };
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
                            name: format!("lakecursor.reader.{name}"),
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
                let (lag, durable) = d.reader_lag(&b.head, r, checkpoint_lag);
                emit(
                    "processed.rate",
                    "By/s",
                    r.work.last_throughput_bps.map(Value::AsInt),
                    None,
                );
                let pace = d.pace(b, r, &lag, now);
                let seconds = |ms: i64| Value::AsDouble(ms.max(0) as f64 / 1000.);
                if let Some(batch) = &r.spark_batch {
                    emit(
                        "spark.batch.input.rows",
                        "{row}",
                        batch.input_rows.map(Value::AsInt),
                        None,
                    );
                    emit(
                        "spark.batch.duration",
                        "s",
                        batch.duration_ms.map(seconds),
                        None,
                    );
                    emit(
                        "spark.batch.input.rate",
                        "{row}/s",
                        batch.input_rows_per_second.map(Value::AsDouble),
                        None,
                    );
                    emit(
                        "spark.batch.processed.rate",
                        "{row}/s",
                        batch.processed_rows_per_second.map(Value::AsDouble),
                        None,
                    );
                    emit(
                        "spark.batch.file.position",
                        "{file}",
                        batch.file_position.map(Value::AsInt),
                        None,
                    );
                    emit(
                        "spark.batch.files",
                        "{file}",
                        batch.added_files.map(Value::AsInt),
                        None,
                    );
                }
                emit("lag.bytes", "By", lag.bytes.map(Value::AsInt), None);
                emit(
                    "lag.records",
                    "{record}",
                    lag.records.map(Value::AsInt),
                    None,
                );
                emit(
                    if hudi {
                        "lag.instants"
                    } else {
                        "lag.snapshots"
                    },
                    distance_unit,
                    lag.revisions.map(|n| Value::AsInt(n as i64)),
                    None,
                );
                emit("lag.seconds", "s", lag.milliseconds.map(seconds), None);
                if let Some(durable) = durable {
                    emit(
                        "checkpoint.lag.bytes",
                        "By",
                        durable.bytes.map(Value::AsInt),
                        None,
                    );
                    emit(
                        "checkpoint.lag.records",
                        "{record}",
                        durable.records.map(Value::AsInt),
                        None,
                    );
                    emit(
                        if hudi {
                            "checkpoint.lag.instants"
                        } else {
                            "checkpoint.lag.snapshots"
                        },
                        distance_unit,
                        durable.revisions.map(|n| Value::AsInt(n as i64)),
                        None,
                    );
                    emit(
                        "checkpoint.lag.seconds",
                        "s",
                        durable.milliseconds.map(seconds),
                        None,
                    );
                }
                emit(
                    "processed.age",
                    "s",
                    (r.position_ms() > 0).then(|| seconds(now - r.position_ms())),
                    None,
                );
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
                    if hudi {
                        "instant.duration"
                    } else {
                        "snapshot.duration"
                    },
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
                attributes: vec![attr("service.name", "lakecursor")],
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
    start_with_options(store, url, interval_ms, true)
}

pub fn start_with_options(
    store: Store,
    url: String,
    interval_ms: u64,
    checkpoint_lag: bool,
) -> anyhow::Result<()> {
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
            tokio::select! {
                _ = store.closed() => break,
                _ = ticker.tick() => {},
            }
            let batch = {
                let model = store.view.read().await;
                collect(
                    &model,
                    chrono::Utc::now().timestamp_millis(),
                    checkpoint_lag,
                )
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        model::{CHECKPOINT, OBSERVE, PROCESSED},
        protocol::Event,
    };

    fn gauges(model: &Model, enabled: bool) -> BTreeMap<String, Value> {
        let request = collect(model, 1000, enabled);
        request.resource_metrics[0].scope_metrics[0]
            .metrics
            .iter()
            .filter_map(|m| {
                let Data::Gauge(g) = m.data.as_ref()? else {
                    return None;
                };
                Some((m.name.clone(), g.data_points[0].value?))
            })
            .collect()
    }

    #[test]
    fn spark_gauges_require_a_reported_value() {
        let mut model = Model::default();
        let mut event = Event {
            kind: PROCESSED.into(),
            dataset: "orders".into(),
            reference: "main".into(),
            consumer: "reader".into(),
            engine: "Flink".into(),
            revision: "1".into(),
            ..Default::default()
        };
        model.apply(event.clone(), 100);
        assert!(
            !gauges(&model, true)
                .keys()
                .any(|key| key.contains("spark."))
        );
        event.engine = "Spark".into();
        event.spark_batch = Some(crate::protocol::SparkBatch {
            revision: "1".into(),
            file_position: Some(2),
            added_files: Some(2),
            input_rows: Some(0),
            duration_ms: Some(125),
            ..Default::default()
        });
        model.apply(event, 200);
        let values = gauges(&model, true);
        assert_eq!(
            values["lakecursor.reader.spark.batch.input.rows"],
            Value::AsInt(0)
        );
        assert_eq!(
            values["lakecursor.reader.spark.batch.duration"],
            Value::AsDouble(0.125)
        );
        assert!(!values.contains_key("lakecursor.reader.spark.batch.processed.rate"));
    }

    #[test]
    fn hudi_gauges_count_instants_and_omit_unmeasured_files() {
        let mut model = Model::default();
        let event = Event {
            dataset: "orders".into(),
            format: "Hudi".into(),
            consumer: "rollup".into(),
            engine: "Spark".into(),
            revision: "20261219122000100".into(),
            ..Default::default()
        };
        model.apply(
            Event {
                kind: OBSERVE.into(),
                observed_head: true,
                ..event.clone()
            },
            100,
        );
        model.apply(
            Event {
                kind: PROCESSED.into(),
                spark_batch: Some(crate::protocol::SparkBatch {
                    revision: event.revision.clone(),
                    input_rows: Some(5),
                    ..Default::default()
                }),
                ..event.clone()
            },
            200,
        );
        model.apply(
            Event {
                kind: CHECKPOINT.into(),
                ..event
            },
            300,
        );
        let values = gauges(&model, true);
        assert_eq!(values["lakecursor.reader.lag.instants"], Value::AsInt(0));
        assert_eq!(
            values["lakecursor.reader.checkpoint.lag.instants"],
            Value::AsInt(0)
        );
        assert_eq!(
            values["lakecursor.reader.spark.batch.input.rows"],
            Value::AsInt(5)
        );
        assert!(
            !values
                .keys()
                .any(|k| k.contains("snapshot") || k.contains("file"))
        );
    }

    #[test]
    fn processing_lag_and_optional_durable_lag_are_independent() {
        let mut model = Model::default();
        let event = |kind: &str, rev: &str| Event {
            dataset: "orders".into(),
            consumer: "reader".into(),
            reference: "main".into(),
            kind: kind.into(),
            revision: rev.into(),
            ..Default::default()
        };
        model.apply(
            Event {
                parent: "base".into(),
                observed_head: true,
                bytes: Some(1200),
                ..event(OBSERVE, "head")
            },
            500,
        );
        model.apply(event(PROCESSED, "head"), 600);
        let values = gauges(&model, true);
        assert_eq!(values["lakecursor.reader.lag.bytes"], Value::AsInt(0));
        assert!(!values.keys().any(|k| k.contains("checkpoint")));
        model.apply(event(CHECKPOINT, "base"), 700);
        let values = gauges(&model, true);
        assert_eq!(values["lakecursor.reader.lag.bytes"], Value::AsInt(0));
        assert_eq!(
            values["lakecursor.reader.checkpoint.lag.bytes"],
            Value::AsInt(1200)
        );
        assert!(
            !gauges(&model, false)
                .keys()
                .any(|k| k.contains("checkpoint.lag."))
        );
    }
}
