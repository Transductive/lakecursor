use crate::{
    model::{Lag, MINUTE, Model, STALE_MS},
    protocol::Event,
    server::App,
    store::Error,
};
use askama::Template;
use axum::{
    Json,
    extract::{Query, State},
    response::Html,
};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use std::collections::BTreeSet;
pub(crate) mod materialization;

#[derive(Deserialize, Default)]
pub struct Options {
    page: Option<String>,
    range: Option<u32>,
    oldest: Option<bool>,
    cursor: Option<i64>,
    table: Option<String>,
    cluster: Option<String>,
    topic: Option<String>,
    limit: Option<usize>,
}

#[derive(Serialize)]
struct ReaderRow {
    #[serde(skip_serializing_if = "Option::is_none")]
    kafka: Option<crate::protocol::KafkaOffsets>,
    #[serde(skip_serializing_if = "Option::is_none")]
    offset_lag: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    kafka_pace: Option<crate::model::KafkaPace>,
    #[serde(skip_serializing_if = "Option::is_none")]
    spark_batch: Option<crate::protocol::SparkBatch>,
    split_progress: Option<crate::protocol::SplitProgress>,
    name: String,
    instance: String,
    engine: String,
    format: String,
    dataset: String,
    reference: String,
    processed: String,
    processed_ms: Option<i64>,
    lag_source: Option<&'static str>,
    checkpoint_lag: Option<Lag>,
    checkpoint: String,
    current: String,
    next: String,
    head: String,
    lag: Lag,
    status: &'static str,
    last_seen_ms: i64,
    checkpoint_ms: Option<i64>,
    head_observed_ms: Option<i64>,
    replay_until: String,
    checkpoint_expired: bool,
    processed_bytes: Option<i64>,
    processed_records: Option<i64>,
    last_throughput_bps: Option<i64>,
    duration_ms: Option<i64>,
    pace: crate::pace::Pace,
}
impl ReaderRow {
    fn offset_pace_sort(&self) -> i64 {
        self.kafka_pace
            .as_ref()
            .and_then(|pace| pace.committed_per_second)
            .map_or(-1, |rate| (rate * 1000.) as i64)
    }
    fn has_pace(&self) -> bool {
        self.pace.advanced_bps.is_some()
            || self.pace.incoming_bps.is_some()
            || self.pace.catch_up_ms.is_some()
            || self.last_throughput_bps.is_some()
            || self.duration_ms.is_some()
            || self.processed_bytes.is_some()
            || self.processed_records.is_some()
    }
}
#[derive(Serialize)]
struct DatasetRow {
    #[serde(skip_serializing_if = "Option::is_none")]
    kafka: Option<crate::protocol::KafkaOffsets>,
    reference_type: &'static str,
    name: String,
    format: String,
    reference: String,
    head: String,
    consumers: usize,
    updated_ms: Option<i64>,
}
impl DatasetRow {
    fn topic_name(&self) -> &str {
        self.name.strip_prefix("kafka:").unwrap_or(&self.name)
    }
}
#[derive(Serialize)]
struct Bucket {
    start_ms: i64,
    commits: u64,
    processed: u64,
    checkpoints: u64,
}
#[derive(Serialize)]
pub struct Overview {
    as_of_ms: i64,
    dataset_count: usize,
    consumer_count: usize,
    has_kafka: bool,
    datasets: Vec<DatasetRow>,
    consumers: Vec<ReaderRow>,
    activity: Vec<Bucket>,
    bucket_minutes: i64,
}
fn range(options: &Options) -> i64 {
    match options.range {
        Some(15) => 15,
        Some(360) => 360,
        Some(1440) => 1440,
        _ => 60,
    }
}
fn snapshot(model: &Model, minutes: i64) -> Overview {
    let now = Utc::now().timestamp_millis();
    let mut datasets = vec![];
    let mut consumers = vec![];
    let mut readers = BTreeSet::new();
    for (dataset, d) in &model.datasets {
        for (reference, b) in &d.refs {
            let topic = b.topic_view(now);
            datasets.push(DatasetRow {
                kafka: b.kafka_offsets.as_deref().cloned(),
                reference_type: if d.format == "Kafka" {
                    "cluster"
                } else if b.tag {
                    "tag"
                } else {
                    "branch"
                },
                name: dataset.clone(),
                format: d.format.clone(),
                reference: reference.clone(),
                head: b.head.clone(),
                consumers: b
                    .readers
                    .values()
                    .filter(|r| {
                        topic.as_ref().is_some_and(|t| t.includes(r))
                            || !r.position().is_empty()
                            || !r.current.is_empty()
                    })
                    .count(),
                updated_ms: (b.updated > 0).then_some(b.updated),
            });
            for ((name, instance), r) in &b.readers {
                if let Some(progress) = topic.as_ref().and_then(|t| t.group(r)) {
                    readers.insert((name.as_str(), "Kafka", reference.as_str()));
                    consumers.push(kafka_row(dataset, reference, name, r, progress));
                    continue;
                }
                if r.current.is_empty() && r.position().is_empty() {
                    continue;
                }
                readers.insert((name.as_str(), "", ""));
                let (lag, checkpoint_lag) = d.reader_lag(&b.head, r, true);
                let status = if lag.history_evicted {
                    "Unknown"
                } else if now - r.seen > STALE_MS {
                    "Stale"
                } else if lag.diverged {
                    "Diverged"
                } else {
                    match lag.revisions {
                        Some(0) => "Healthy",
                        Some(_) if r.behind_since > 0 && now - r.behind_since >= 5 * MINUTE => {
                            "Stalled"
                        }
                        Some(_) => "Lagging",
                        None => "Unknown",
                    }
                };
                consumers.push(ReaderRow {
                    kafka: None,
                    offset_lag: None,
                    kafka_pace: None,
                    spark_batch: r.spark_batch.clone(),
                    split_progress: r.split_progress.clone(),
                    name: name.clone(),
                    instance: instance.clone(),
                    engine: r.engine.clone(),
                    format: d.format.clone(),
                    dataset: dataset.clone(),
                    reference: reference.clone(),
                    processed: r.position().to_owned(),
                    processed_ms: (r.position_ms() > 0).then(|| r.position_ms()),
                    lag_source: r.lag_source(),
                    checkpoint_lag,
                    checkpoint: r.checkpoint.clone(),
                    current: r.current.clone(),
                    next: r.next.clone(),
                    head: b.head.clone(),
                    head_observed_ms: (b.updated > 0).then_some(b.updated),
                    replay_until: r.replay_until.clone(),
                    checkpoint_expired: d.expired(&r.checkpoint),
                    processed_bytes: r.work.bytes,
                    processed_records: r.work.records,
                    last_throughput_bps: r.work.last_throughput_bps,
                    duration_ms: r.work.duration_ms,
                    pace: d.pace(b, r, &lag, now),
                    lag,
                    status,
                    last_seen_ms: r.seen,
                    checkpoint_ms: (r.completed > 0).then_some(r.completed),
                });
            }
        }
    }
    consumers.sort_by(|a, b| a.name.cmp(&b.name));
    let bucket_minutes = (minutes / 60).max(1);
    let end = now / MINUTE + 1;
    let activity = (end - minutes..end)
        .step_by(bucket_minutes as usize)
        .map(|m| {
            let mut bucket = Bucket {
                start_ms: m * MINUTE,
                commits: 0,
                processed: model
                    .processed_minutes
                    .range(m..m + bucket_minutes)
                    .map(|(_, v)| v)
                    .sum(),
                checkpoints: 0,
            };
            for (_, v) in model.minutes.range(m..m + bucket_minutes) {
                bucket.commits += v[0];
                bucket.checkpoints += v[1];
            }
            bucket
        })
        .collect();
    Overview {
        as_of_ms: now,
        has_kafka: model.datasets.values().any(|d| d.format == "Kafka"),
        dataset_count: model.datasets.len(),
        consumer_count: readers.len(),
        datasets,
        consumers,
        activity,
        bucket_minutes,
    }
}

fn kafka_row(
    dataset: &str,
    reference: &str,
    name: &str,
    reader: &crate::model::Reader,
    progress: crate::model::GroupProgress<'_>,
) -> ReaderRow {
    let offset_lag = progress.lag;
    let stale = progress.stale;
    ReaderRow {
        kafka: Some(progress.offsets.into_owned()),
        offset_lag,
        kafka_pace: (!stale).then_some(progress.pace),
        spark_batch: None,
        split_progress: None,
        name: name.into(),
        instance: String::new(),
        engine: "Kafka".into(),
        format: "Kafka".into(),
        dataset: dataset.into(),
        reference: reference.into(),
        processed: String::new(),
        processed_ms: None,
        lag_source: Some("committed_offset"),
        checkpoint_lag: None,
        checkpoint: String::new(),
        current: String::new(),
        next: String::new(),
        head: String::new(),
        lag: Lag::default(),
        status: if stale {
            "Stale"
        } else if offset_lag.is_none() {
            "Unknown"
        } else if offset_lag == Some(0) {
            "At head"
        } else {
            "Lagging"
        },
        last_seen_ms: reader.seen,
        checkpoint_ms: None,
        head_observed_ms: Some(reader.seen),
        replay_until: String::new(),
        checkpoint_expired: false,
        processed_bytes: None,
        processed_records: None,
        last_throughput_bps: None,
        duration_ms: None,
        pace: Default::default(),
    }
}

pub async fn overview(
    State(app): State<App>,
    Query(opts): Query<Options>,
) -> Result<Json<Overview>, Error> {
    if !app.store.available() {
        return Err(Error::Unavailable);
    }
    let model = app.store.view.read().await;
    Ok(Json(snapshot(&model, range(&opts))))
}
pub async fn events(State(app): State<App>) -> Json<Vec<Event>> {
    Json(app.store.view.read().await.recent.iter().cloned().collect())
}

struct Chart {
    top: u64,
    paths: [String; 2],
    ticks: Vec<String>,
}
impl Chart {
    fn new(data: &Overview) -> Self {
        let peak = data
            .activity
            .iter()
            .map(|b| b.commits.max(b.processed))
            .max()
            .unwrap_or_default();
        let top = peak.max(4).div_ceil(4) * 4;
        let max = data.activity.len() - 1;
        let ticks = (0..=5)
            .map(|i| clock(data.activity[i * max / 5].start_ms))
            .collect();
        let paths = [false, true].map(|processing| {
            let mut path = String::new();
            let mut last_y = 0.;
            for (i, b) in data.activity.iter().enumerate() {
                let x = 1000. * i as f64 / max as f64;
                let v = if processing { b.processed } else { b.commits };
                let y = 200. - 200. * v as f64 / top as f64;
                if i == 0 {
                    path = format!("M0 {y:.2}");
                } else {
                    let k = 400. / max as f64;
                    path += &format!(
                        " C{:.2} {last_y:.2} {:.2} {y:.2} {x:.2} {y:.2}",
                        x - 1.5 * k,
                        x - k
                    );
                }
                last_y = y;
            }
            path
        });
        Self { top, paths, ticks }
    }
}
fn clock(ms: i64) -> String {
    DateTime::<Utc>::from_timestamp_millis(ms)
        .map(|v| v.format("%H:%M").to_string())
        .unwrap_or_default()
}

pub(crate) fn grouped(n: i64) -> String {
    let raw = n.unsigned_abs().to_string();
    let mut text = if n < 0 {
        String::from("-")
    } else {
        String::new()
    };
    for (i, c) in raw.chars().enumerate() {
        if i > 0 && (raw.len() - i).is_multiple_of(3) {
            text.push(',');
        }
        text.push(c);
    }
    text
}

// SI units, rounded to three significant digits, with promotion at unit boundaries.
pub(crate) fn format_bytes(n: Option<i64>) -> String {
    let Some(bytes) = n else { return "—".into() };
    let units = ["B", "kB", "MB", "GB", "TB", "PB", "EB"];
    let mut size = bytes as f64;
    for unit in units {
        if size >= 999.5 {
            size /= 1000.;
            continue;
        }
        let precision = if size < 9.995 {
            2
        } else if size < 99.95 {
            1
        } else {
            0
        };
        let mut number = format!("{size:.precision$}");
        if precision > 0 {
            number = number
                .trim_end_matches('0')
                .trim_end_matches('.')
                .to_owned();
        }
        return format!("{number} {unit}");
    }
    unreachable!("i64 byte counts fit in EB")
}

fn format_duration(ms: Option<i64>) -> String {
    let Some(ms) = ms else { return "—".into() };
    if ms == 0 {
        return "0s".into();
    }
    if ms < 1000 {
        return format!("{ms} ms");
    }
    let s = ms / 1000;
    let (large, u, small, v) = match s {
        0..=59 => return format!("{s}s"),
        60..=3599 => (s / 60, "m", s % 60, "s"),
        3600..=86399 => (s / 3600, "h", s / 60 % 60, "m"),
        _ => (s / 86400, "d", s / 3600 % 24, "h"),
    };
    if small == 0 {
        format!("{large}{u}")
    } else {
        format!("{large}{u} {small}{v}")
    }
}

#[derive(Template)]
#[template(path = "dashboard.html")]
struct Dashboard {
    data: Overview,
    history: crate::store::History,
    names: Vec<String>,
    topics: Vec<(String, String)>,
    chart: Chart,
    max_bytes: Option<i64>,
    demo: bool,
    ui_behavior: bool,
    grpc: u16,
    page: String,
    title: &'static str,
    minutes: i64,
    table_topics: Vec<materialization::Link>,
    inspector: Option<materialization::Inspector>,
    selected_topic: Option<usize>,
}
impl Dashboard {
    fn topic_selected(&self, index: &usize) -> bool {
        self.selected_topic.as_ref() == Some(index)
    }
    fn topic(&self) -> Option<&DatasetRow> {
        self.selected_topic.and_then(|i| self.data.datasets.get(i))
    }
    fn table_topic_for(&self, dataset: &str, reference: &str) -> Option<&materialization::Link> {
        self.table_topics.iter().find(|link| {
            (link.table == dataset && reference == "main")
                || (dataset == format!("kafka:{}", link.topic) && reference == link.cluster)
        })
    }
    fn largest_offset_lag(&self) -> Option<i64> {
        self.data
            .consumers
            .iter()
            .filter_map(|reader| reader.offset_lag)
            .max()
    }
    fn has_table_readers(&self) -> bool {
        self.data
            .datasets
            .iter()
            .any(|dataset| dataset.format != "Kafka")
    }
    fn age(&self, ms: i64) -> String {
        let elapsed = (self.data.as_of_ms - ms).max(0);
        if elapsed < 1000 {
            "Just now".into()
        } else {
            format!("{} ago", format_duration(Some(elapsed)))
        }
    }
    fn time(&self, ms: i64) -> String {
        clock(ms)
    }
    fn value<'a>(&self, s: &'a str) -> &'a str {
        if s.is_empty() { "—" } else { s }
    }
    fn metric(&self, n: Option<i64>) -> String {
        n.map(grouped).unwrap_or_else(|| "—".into())
    }
    fn integer(&self, n: i64) -> String {
        grouped(n)
    }
    fn timestamp_ms(&self, n: i64) -> String {
        self.timestamp(Some(n))
    }
    fn rows_per_second(&self, n: f64) -> String {
        if n >= 1000.0 {
            format!("{} rows/s", grouped(n.round() as i64))
        } else if n > 0.0 && n < 0.01 {
            "<0.01 rows/s".to_owned()
        } else {
            format!("{n:.2} rows/s")
        }
    }
    fn bytes(&self, n: Option<i64>) -> String {
        format_bytes(n)
    }
    fn rate(&self, n: Option<i64>) -> String {
        n.map(|_| format!("{}/s", format_bytes(n)))
            .unwrap_or_else(|| "—".into())
    }
    fn offset_rate(&self, rate: Option<f64>) -> String {
        rate.map(|rate| {
            if rate < 10. {
                format!("{rate:.2} offsets/s")
            } else {
                format!("{} offsets/s", grouped(rate.round() as i64))
            }
        })
        .unwrap_or_else(|| "—".into())
    }
    fn duration(&self, n: Option<i64>) -> String {
        format_duration(n)
    }
    fn bar_width(&self, bytes: Option<i64>) -> f64 {
        match (bytes, self.max_bytes) {
            (Some(n), Some(max)) if max > 0 => 100.0 * n as f64 / max as f64,
            _ => 0.0,
        }
    }
    fn timestamp(&self, n: Option<i64>) -> String {
        n.and_then(DateTime::<Utc>::from_timestamp_millis)
            .map(|t| t.format("%F %T UTC").to_string())
            .unwrap_or_else(|| "—".into())
    }
}

pub async fn page(
    State(app): State<App>,
    Query(opts): Query<Options>,
) -> Result<Html<String>, Error> {
    if !app.store.available() {
        return Err(Error::Unavailable);
    }
    let minutes = range(&opts);
    let (page, title) = match opts.page.as_deref() {
        Some("consumers") => ("consumers", "Consumers"),
        Some("datasets") => ("datasets", "Datasets"),
        Some("storage") => ("storage", "Lakecursor storage"),
        Some("topics") => ("topics", "Kafka topics"),
        Some("table-topic") => ("table-topic", "Table Topic inspector"),
        Some("activity") => ("activity", "Activity"),
        _ => ("overview", "Overview"),
    };
    let history = if page == "activity" {
        app.store
            .history(opts.oldest.unwrap_or(false), opts.cursor)
            .await?
    } else {
        Default::default()
    };
    let model = app.store.view.read().await;
    let mut data = snapshot(&model, minutes);
    let table_topics = materialization::links(&model);
    // A topic name may occur on several clusters. Never mix their groups or offsets.
    let selected_topic = if page == "topics" {
        data.datasets.retain(|row| row.format == "Kafka");
        let selected = data.datasets.iter().position(|row| {
            opts.cluster
                .as_ref()
                .is_none_or(|cluster| cluster == &row.reference)
                && opts
                    .topic
                    .as_deref()
                    .is_none_or(|topic| row.name.strip_prefix("kafka:") == Some(topic))
        });
        data.consumers.retain(|reader| {
            selected.is_some_and(|i| {
                let row = &data.datasets[i];
                reader.kafka.is_some()
                    && reader.dataset == row.name
                    && reader.reference == row.reference
            })
        });
        selected
    } else {
        None
    };
    let inspector = if page == "table-topic" {
        materialization::project(
            &model,
            &table_topics,
            &materialization::Selection {
                table: opts.table,
                cluster: opts.cluster,
                topic: opts.topic,
                limit: opts.limit,
            },
            data.as_of_ms,
        )
    } else {
        None
    };
    let topics = if page == "datasets" {
        data.datasets
            .iter()
            .filter(|row| row.format == "Kafka")
            .map(|row| (row.topic_name().to_string(), row.reference.clone()))
            .collect()
    } else {
        vec![]
    };
    let names = if page == "datasets" {
        model
            .datasets
            .iter()
            .filter(|(_, dataset)| dataset.format != "Kafka")
            .map(|(name, _)| name.clone())
            .collect()
    } else {
        vec![]
    };
    drop(model);
    // Keep the JSON API in name order. Render the biggest known backlogs first.
    data.consumers
        .sort_by_key(|r| std::cmp::Reverse((r.lag.bytes, r.lag.revisions)));
    let max_bytes = data.consumers.first().and_then(|r| r.lag.bytes);
    let chart = Chart::new(&data);
    let view = Dashboard {
        names,
        topics,
        data,
        history,
        chart,
        max_bytes,
        demo: app.demo,
        ui_behavior: app.store.policy.ui_behavior(),
        grpc: app.grpc_port,
        page: page.into(),
        title,
        minutes,
        table_topics,
        inspector,
        selected_topic,
    };
    view.render().map(Html).map_err(|_| Error::Unavailable)
}

#[cfg(test)]
mod tests {
    use super::{format_bytes, format_duration, grouped};

    #[test]
    fn decimal_sizes_preserve_unknown_zero_and_unit_boundaries() {
        assert_eq!(format_bytes(None), "—");
        for (n, label) in [
            (0, "0 B"),
            (100, "100 B"),
            (999, "999 B"),
            (1_000, "1 kB"),
            (999_499, "999 kB"),
            (999_500, "1 MB"),
            (1_200_000, "1.2 MB"),
            (128_000_000, "128 MB"),
            (1_843_000_000, "1.84 GB"),
            (10_500_000_000_000, "10.5 TB"),
            (i64::MAX, "9.22 EB"),
        ] {
            assert_eq!(format_bytes(Some(n)), label);
        }
        assert_eq!(grouped(9007199254740993), "9,007,199,254,740,993");
    }
    #[test]
    fn times_have_readable_units() {
        assert_eq!(format_duration(None), "—");
        for (n, label) in [
            (0, "0s"),
            (500, "500 ms"),
            (60_000, "1m"),
            (271_000, "4m 31s"),
            (3_720_000, "1h 2m"),
            (90_000_000, "1d 1h"),
        ] {
            assert_eq!(format_duration(Some(n)), label);
        }
    }
}
