//! Polls describe a vector of exclusive end offsets. They are neither Kafka
//! transactions nor table commits. Retain decimal strings up to the JS boundary.
use crate::{
    model::{Model, polls::Poll},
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
    let partition_ids = head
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
    let relevant = |id| opts.partition.is_none_or(|p| p == id);
    // The protected head survives cleanup even if its report is gone.
    let fallback = branch
        .polls
        .latest()
        .next()
        .is_none_or(|p| p.time != view.seen)
        .then(|| Poll::new(view.seen, 0, head));
    let history = fallback
        .iter()
        .chain(branch.polls.latest())
        .collect::<Vec<_>>();
    let total = history.len();
    let window = history
        .iter()
        .take(limit)
        .map(|p| p.id())
        .collect::<Vec<_>>();
    // Clients keep only IDs still in this window. A replaced or evicted
    // cursor requires a full response, including after a server restart.
    let since = opts
        .after
        .as_ref()
        .and_then(|id| window.iter().position(|item| item == id))
        .map(|i| history[i].seq);
    let revisions = history
        .iter()
        .take(limit)
        .filter(|p| since.is_none_or(|seq| p.seq > seq || p.seq == 0))
        .map(|p| Observation {
            id: p.id(),
            timestamp_ms: p.time,
            partitions: p
                .parts
                .iter()
                .filter(|b| relevant(b.partition))
                .map(|b| Boundary {
                    partition: b.partition,
                    earliest: offset(b.earliest),
                    end: offset(b.end),
                })
                .collect(),
        })
        .collect();
    let consumers = branch
        .readers
        .iter()
        .filter_map(|((name, _), reader)| {
            let progress = view.group(reader)?;
            let sample = &progress.offsets;
            let old = progress.stale;
            Some(Group {
                consumer: name.clone(),
                reference: cluster.clone(),
                engine: "Kafka",
                last_seen_ms: reader.seen,
                offset_lag: offset(if let Some(id) = opts.partition {
                    sample
                        .partitions
                        .iter()
                        .find(|p| p.partition == id && !old)
                        .and_then(|p| p.lag())
                } else {
                    progress.lag
                }),
                stale: old,
                group_state: sample.group_state.clone(),
                partitions: sample
                    .partitions
                    .iter()
                    .filter(|p| relevant(p.partition))
                    .map(|p| Cursor {
                        partition: p.partition,
                        committed: offset(p.committed),
                        end: offset(p.end),
                        lag: if old { None } else { offset(p.lag()) },
                        gap: offset(p.retention_gap()),
                    })
                    .collect(),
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
        partition_ids,
        window,
        total,
        revisions,
        consumers,
    })
}
