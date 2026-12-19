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

#[derive(Deserialize, Default)]
pub struct Options {
    page: Option<String>,
    range: Option<u32>,
}

#[derive(Serialize)]
struct ReaderRow {
    name: String,
    instance: String,
    engine: String,
    dataset: String,
    reference: String,
    checkpoint: String,
    current: String,
    next: String,
    head: String,
    lag: Lag,
    status: &'static str,
    last_seen_ms: i64,
    checkpoint_ms: Option<i64>,
}
#[derive(Serialize)]
struct DatasetRow {
    name: String,
    format: String,
    reference: String,
    head: String,
    consumers: usize,
    producers: usize,
    updated_ms: Option<i64>,
}
#[derive(Serialize)]
struct WriterRow {
    name: String,
    dataset: String,
    reference: String,
    last_seen_ms: i64,
    status: &'static str,
}
#[derive(Serialize)]
struct Bucket {
    start_ms: i64,
    commits: u64,
    checkpoints: u64,
}
#[derive(Serialize)]
pub struct Overview {
    as_of_ms: i64,
    dataset_count: usize,
    producer_count: usize,
    consumer_count: usize,
    datasets: Vec<DatasetRow>,
    producers: Vec<WriterRow>,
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
    let mut producers = vec![];
    let mut consumers = vec![];
    let mut writers = BTreeSet::new();
    let mut readers = BTreeSet::new();
    for (dataset, d) in &model.datasets {
        for (reference, b) in &d.refs {
            datasets.push(DatasetRow {
                name: dataset.clone(),
                format: d.format.clone(),
                reference: reference.clone(),
                head: b.head.clone(),
                consumers: b.readers.len(),
                producers: b.writers.len(),
                updated_ms: (b.updated > 0).then_some(b.updated),
            });
            for (name, &seen) in &b.writers {
                writers.insert(name);
                producers.push(WriterRow {
                    name: name.clone(),
                    dataset: dataset.clone(),
                    reference: reference.clone(),
                    last_seen_ms: seen,
                    status: if now - seen > STALE_MS {
                        "Stale"
                    } else {
                        "Active"
                    },
                });
            }
            for ((name, instance), r) in &b.readers {
                readers.insert(name);
                let lag = d.lag(&b.head, &r.checkpoint);
                let status = if now - r.seen > STALE_MS {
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
                    name: name.clone(),
                    instance: instance.clone(),
                    engine: r.engine.clone(),
                    dataset: dataset.clone(),
                    reference: reference.clone(),
                    checkpoint: r.checkpoint.clone(),
                    current: r.current.clone(),
                    next: r.next.clone(),
                    head: b.head.clone(),
                    lag,
                    status,
                    last_seen_ms: r.seen,
                    checkpoint_ms: (r.completed > 0).then_some(r.completed),
                });
            }
        }
    }
    consumers.sort_by(|a, b| a.name.cmp(&b.name));
    producers.sort_by(|a, b| a.name.cmp(&b.name));
    let bucket_minutes = (minutes / 60).max(1);
    let end = now / MINUTE + 1;
    let activity = (end - minutes..end)
        .step_by(bucket_minutes as usize)
        .map(|m| {
            let mut bucket = Bucket {
                start_ms: m * MINUTE,
                commits: 0,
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
        dataset_count: model.datasets.len(),
        producer_count: writers.len(),
        consumer_count: readers.len(),
        datasets,
        producers,
        consumers,
        activity,
        bucket_minutes,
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

struct Segment {
    name: &'static str,
    count: usize,
    start: f64,
    length: f64,
}
struct Chart {
    top: u64,
    paths: [String; 2],
    ticks: Vec<String>,
    segments: Vec<Segment>,
}
impl Chart {
    fn new(data: &Overview) -> Self {
        let total = data.consumers.len();
        let mut start = 0.;
        let mut segments = vec![];
        for name in [
            "Healthy", "Lagging", "Stale", "Stalled", "Diverged", "Unknown",
        ] {
            let count = data.consumers.iter().filter(|r| r.status == name).count();
            if count == 0 && matches!(name, "Stalled" | "Diverged" | "Unknown") {
                continue;
            }
            let share = count as f64 * 100. / total.max(1) as f64;
            let length = if count == total {
                share
            } else {
                (share - 0.7_f64.min(share * 0.15)).max(0.)
            };
            segments.push(Segment {
                name,
                count,
                start,
                length,
            });
            start += share;
        }
        let peak = data
            .activity
            .iter()
            .map(|b| b.commits.max(b.checkpoints))
            .max()
            .unwrap_or_default();
        let top = peak.max(4).div_ceil(4) * 4;
        let max = data.activity.len() - 1;
        let ticks = (0..=5)
            .map(|i| clock(data.activity[i * max / 5].start_ms))
            .collect();
        let paths = [false, true].map(|checks| {
            let mut path = String::new();
            let mut last_y = 0.;
            for (i, b) in data.activity.iter().enumerate() {
                let x = 1000. * i as f64 / max as f64;
                let v = if checks { b.checkpoints } else { b.commits };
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
        Self {
            top,
            paths,
            ticks,
            segments,
        }
    }
}
fn clock(ms: i64) -> String {
    DateTime::<Utc>::from_timestamp_millis(ms)
        .map(|v| v.format("%H:%M").to_string())
        .unwrap_or_default()
}

#[derive(Template)]
#[template(path = "dashboard.html")]
struct Dashboard {
    data: Overview,
    events: Vec<Event>,
    chart: Chart,
    demo: bool,
    grpc: u16,
    page: String,
    title: &'static str,
    minutes: i64,
}
impl Dashboard {
    fn max_lag(&self) -> String {
        self.data
            .consumers
            .iter()
            .filter_map(|r| r.lag.revisions)
            .max()
            .map(|v| v.to_string())
            .unwrap_or_else(|| "—".into())
    }
    fn age(&self, ms: i64) -> String {
        let seconds = (self.data.as_of_ms - ms).max(0) / 1000;
        match seconds {
            0..=4 => "Just now".into(),
            5..=59 => format!("{seconds}s ago"),
            60..=3599 => format!("{}m ago", seconds / 60),
            3600..=86399 => format!("{}h ago", seconds / 3600),
            _ => format!("{}d ago", seconds / 86400),
        }
    }
    fn time(&self, ms: i64) -> String {
        clock(ms)
    }
    fn percent(&self, n: usize) -> usize {
        (100 * n + self.data.consumers.len() / 2) / self.data.consumers.len().max(1)
    }
    fn value<'a>(&self, s: &'a str) -> &'a str {
        if s.is_empty() { "—" } else { s }
    }
    fn metric(&self, n: Option<i64>) -> String {
        n.map(|v| v.to_string()).unwrap_or_else(|| "—".into())
    }
    fn duration(&self, n: Option<i64>) -> String {
        match n {
            None => "—".into(),
            Some(t) if t < 1000 => format!("{t} ms"),
            Some(t) => format!("{}s", t / 1000),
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
        Some("producers") => ("producers", "Producers"),
        Some("activity") => ("activity", "Activity"),
        _ => ("overview", "Overview"),
    };
    let model = app.store.view.read().await;
    let data = snapshot(&model, minutes);
    let events = if page == "activity" {
        model.recent.iter().cloned().collect()
    } else {
        vec![]
    };
    drop(model);
    let chart = Chart::new(&data);
    let view = Dashboard {
        data,
        events,
        chart,
        demo: app.demo,
        grpc: app.grpc_port,
        page: page.into(),
        title,
        minutes,
    };
    view.render().map(Html).map_err(|_| Error::Unavailable)
}
