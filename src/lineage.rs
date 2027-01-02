use crate::{
    server::App,
    store::Error,
    web::{format_bytes, grouped},
};
use axum::{
    Json,
    extract::{Query, State},
};
use serde::{Deserialize, Serialize};

mod topic;

#[derive(Serialize)]
#[serde(untagged)]
pub enum Graph {
    Table(Lineage),
    Topic(topic::Graph),
}

#[derive(Deserialize)]
pub struct Options {
    #[serde(default)]
    summary: bool,
    cluster: Option<String>,
    partition: Option<i32>,
    after: Option<String>,
    dataset: String,
    limit: Option<usize>,
}

#[derive(Serialize)]
pub struct Lineage {
    dataset: String,
    format: String,
    total: usize,
    as_of_ms: i64,
    revisions: Vec<Node>,
    references: Vec<Pointer>,
    consumers: Vec<Position>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    table_topics: Vec<crate::web::materialization::GraphTopic>,
}
#[derive(Serialize)]
struct Node {
    id: String,
    parent: String,
    root: bool,
    children: usize,
    kind: String,
    operation: String,
    expired: bool,
    timestamp_ms: i64,
    committed: bool,
    size: String,
    records: Option<String>,
    files: Option<String>,
}
#[derive(Serialize)]
struct Pointer {
    name: String,
    kind: &'static str,
    head: String,
}
#[derive(Serialize)]
struct Position {
    #[serde(skip_serializing_if = "Option::is_none")]
    spark_batch: Option<crate::protocol::SparkBatch>,
    split_progress: Option<crate::protocol::SplitProgress>,
    consumer: String,
    engine: String,
    instance: String,
    reference: String,
    processed: String,
    lag_source: Option<&'static str>,
    checkpoint_lag: Option<crate::model::Lag>,
    checkpoint_byte_lag: Option<String>,
    checkpoint: String,
    current: String,
    next: String,
    byte_lag: String,
    revisions_behind: Option<u64>,
    diverged: bool,
    history_evicted: bool,
    replay_until: String,
    position_expired: bool,
    checkpoint_expired: bool,
    head_observed_ms: Option<i64>,
}
pub async fn get(
    State(app): State<App>,
    Query(opts): Query<Options>,
) -> Result<Json<Graph>, Error> {
    let limit = opts.limit.unwrap_or(100);
    if !(1..=500).contains(&limit) {
        return Err(Error::Invalid("limit must be 1 to 500"));
    }
    if !app.store.available() {
        return Err(Error::Unavailable);
    }
    let cache = app.store.broker_cache.read().await;
    let view = app.store.view.read().await;
    let dataset = view
        .datasets
        .get(&opts.dataset)
        .ok_or(Error::Invalid("unknown dataset"))?;
    let now = chrono::Utc::now().timestamp_millis();
    if dataset.format == "Kafka" {
        let graph = topic::project(&view, &opts, limit, now)?;
        return Ok(Json(Graph::Topic(graph)));
    }
    let mut consumers = vec![];
    let mut references = vec![];
    for (name, branch) in &dataset.refs {
        if !branch.head.is_empty() {
            references.push(Pointer {
                name: name.clone(),
                kind: if branch.tag { "tag" } else { "branch" },
                head: branch.head.clone(),
            });
        }
        for ((consumer, instance), r) in &branch.readers {
            if r.current.is_empty() && r.position().is_empty() {
                continue;
            }
            let (mut lag, checkpoint_lag) = dataset.reader_lag(&branch.head, r, true);
            // The graph preserves an expired pointer for inspection, but it
            // cannot be used as a resumable Iceberg streaming position.
            let position_expired = dataset.expired(r.position());
            if position_expired {
                lag = crate::model::Lag::default();
            }
            consumers.push(Position {
                spark_batch: r.spark_batch.clone(),
                split_progress: r.split_progress.clone(),
                consumer: consumer.clone(),
                engine: r.engine.clone(),
                instance: instance.clone(),
                reference: name.clone(),
                processed: r.position().to_owned(),
                lag_source: r.lag_source(),
                checkpoint_byte_lag: checkpoint_lag.as_ref().map(|lag| format_bytes(lag.bytes)),
                checkpoint_lag,
                checkpoint: r.checkpoint.clone(),
                current: r.current.clone(),
                next: r.next.clone(),
                byte_lag: format_bytes(lag.bytes),
                revisions_behind: lag.revisions,
                diverged: lag.diverged,
                history_evicted: lag.history_evicted,
                replay_until: r.replay_until.clone(),
                position_expired,
                checkpoint_expired: dataset.expired(&r.checkpoint),
                head_observed_ms: (branch.updated > 0).then_some(branch.updated),
            });
        }
    }
    let revisions: Vec<Node> = dataset
        .timeline
        .iter()
        .rev()
        .take(limit)
        .map(|(_, _, id)| {
            let r = &dataset.revisions[id];
            let kind = if !r.kind.is_empty() {
                &r.kind
            } else if dataset.format.eq_ignore_ascii_case("iceberg") {
                "snapshot"
            } else if dataset.format.eq_ignore_ascii_case("hudi") {
                "instant"
            } else if dataset.format.eq_ignore_ascii_case("delta lake") {
                "version"
            } else {
                "revision"
            };
            Node {
                id: id.clone(),
                parent: r.parent.clone(),
                root: r.root,
                children: r.children,
                kind: kind.into(),
                operation: r.operation.clone(),
                expired: r.expired,
                timestamp_ms: r.timestamp.or(r.observed).expect("indexed observation"),
                committed: r.timestamp.is_some(),
                size: format_bytes(r.counts[1]),
                records: r.counts[0].map(grouped),
                files: r.counts[2].map(grouped),
            }
        })
        .collect();
    let visible = revisions.iter().map(|node| node.id.as_str()).collect();
    let table_topics =
        crate::web::materialization::graph_topics(&view, &opts.dataset, &visible, now, &cache);
    Ok(Json(Graph::Table(Lineage {
        dataset: opts.dataset,
        format: dataset.format.clone(),
        total: dataset.timeline.len(),
        as_of_ms: now,
        revisions,
        references,
        consumers,
        table_topics,
    })))
}
