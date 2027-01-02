//! Polls describe a vector of exclusive end offsets. They are neither Kafka
//! transactions nor table commits. Retain decimal strings up to the JS boundary.
use crate::{
    model::{
        Model,
        coverage::{Coverage, Window},
        polls::Poll,
    },
    store::Error,
};
use serde::Serialize;

#[derive(Serialize)]
pub struct Graph {
    dataset: String,
    format: &'static str,
    topic: String,
    cluster: String,
    topic_id: String,
    as_of_ms: i64,
    stale: bool,
    total: usize,
    partition: Option<i32>,
    partition_ids: Vec<i32>,
    window: Vec<String>,
    revisions: Vec<Observation>,
    consumers: Vec<Group>,
}

#[derive(Serialize)]
struct Observation {
    id: String,
    timestamp_ms: i64,
    partitions: Vec<Boundary>,
}

#[derive(Serialize)]
struct Boundary {
    partition: i32,
    earliest: Option<String>,
    end: Option<String>,
}

#[derive(Serialize)]
struct Group {
    consumer: String,
    reference: String,
    engine: &'static str,
    last_seen_ms: i64,
    offset_lag: Option<String>,
    stale: bool,
    group_state: String,
    processed: Option<String>,
    position: &'static str,
    partitions: Vec<Cursor>,
}

#[derive(Serialize)]
struct Cursor {
    partition: i32,
    committed: Option<String>,
    end: Option<String>,
    lag: Option<String>,
    gap: Option<String>,
}

fn offset(value: Option<i64>) -> Option<String> {
    value.map(|n| n.to_string())
}

pub(super) fn project(
    model: &Model,
    opts: &super::Options,
    limit: usize,
    now: i64,
) -> Result<Graph, Error> {
    let dataset = &opts.dataset;
    let refs = &model.datasets[dataset].refs;
    let (cluster, branch) = match opts.cluster.as_deref() {
        Some(name) => refs.get_key_value(name),
        None if refs.len() == 1 => refs.first_key_value(),
        None => return Err(Error::Invalid("choose a Kafka cluster")),
    }
    .ok_or(Error::Invalid("unknown Kafka cluster"))?;
    let view = branch
        .topic_view(now)
        .ok_or(Error::Invalid("no Kafka observations"))?;
    let head = view.head;
    let mut partition_ids = head
        .partitions
        .iter()
        .map(|p| p.partition)
        .collect::<Vec<_>>();
    if opts
        .partition
        .is_some_and(|id| !partition_ids.contains(&id))
    {
        return Err(Error::Invalid("unknown Kafka partition"));
    }
    // The topic queue only needs the reconciled group totals. Keep per-partition
    // details for history, including direct links to one partition.
    let summary = opts.summary && opts.partition.is_none();
    if summary {
        partition_ids.clear();
    }
    // The protected head survives cleanup even if its report is gone.
    let fallback = branch
        .polls
        .latest()
        .next()
        .is_none_or(|p| p.time != view.seen)
        .then(|| Poll::new(view.seen, 0, head));
    let history = Window::new(
        fallback.iter().chain(branch.polls.latest()),
        opts.partition,
        limit,
    );
    let total = branch.polls.latest().count() + usize::from(fallback.is_some());
    let window = history
        .samples
        .iter()
        .map(|p| p.id.clone())
        .collect::<Vec<_>>();
    // A cursor is valid only within this exact window. Keep the ID list
    // authoritative, so even non-prefix cleanup removes cached samples.
    let since = opts
        .after
        .as_ref()
        .and_then(|id| history.samples.iter().find(|s| &s.id == id))
        .map(|s| s.seq);
    let revisions = history
        .samples
        .iter()
        .filter(|p| since.is_none_or(|seq| p.seq > seq || p.seq == 0))
        .map(|p| Observation {
            id: p.id.clone(),
            timestamp_ms: p.time,
            partitions: if summary {
                Vec::new()
            } else {
                p.bounds
                    .iter()
                    .map(|b| Boundary {
                        partition: b.partition,
                        earliest: offset(b.earliest),
                        end: offset(b.end),
                    })
                    .collect()
            },
        })
        .collect();
    let consumers = branch
        .readers
        .iter()
        .filter_map(|((name, _), reader)| {
            let progress = view.group(reader)?;
            let selected = history.position(&progress);
            let (processed, position) = match selected.coverage {
                Coverage::Covered(id) => (Some(id.to_owned()), "covered"),
                Coverage::BeforeWindow => (None, "before_window"),
                Coverage::Unavailable => (None, "unavailable"),
            };
            Some(Group {
                consumer: name.clone(),
                reference: cluster.clone(),
                engine: "Kafka",
                last_seen_ms: reader.seen,
                offset_lag: offset(selected.lag),
                stale: progress.stale,
                group_state: progress.offsets.group_state.clone(),
                processed,
                position,
                partitions: if summary {
                    Vec::new()
                } else {
                    selected
                        .cursors
                        .iter()
                        .map(|p| Cursor {
                            partition: p.partition,
                            committed: offset(p.committed),
                            end: offset(p.end),
                            lag: if progress.stale {
                                None
                            } else {
                                offset(p.lag())
                            },
                            gap: offset(p.retention_gap()),
                        })
                        .collect()
                },
            })
        })
        .collect();
    Ok(Graph {
        dataset: dataset.clone(),
        format: "Kafka",
        topic: head.topic.clone(),
        cluster: cluster.clone(),
        topic_id: head.topic_id.clone(),
        as_of_ms: now,
        stale: view.stale,
        partition: opts.partition,
        partition_ids,
        window,
        total,
        revisions,
        consumers,
    })
}
