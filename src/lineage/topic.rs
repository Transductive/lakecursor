//! Polls describe a vector of exclusive end offsets. They are neither Kafka
//! transactions nor table commits. Retain decimal strings up to the JS boundary.
use crate::{
    model::{KAFKA_TOPIC, Model},
    protocol::KafkaOffsets,
    store::Error,
};
use serde::Serialize;
use std::collections::BTreeMap;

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
    dataset: &str,
    cluster: Option<&str>,
    limit: usize,
) -> Result<Graph, Error> {
    let refs = &model.datasets[dataset].refs;
    let (cluster, branch) = match cluster {
        Some(name) => refs.get_key_value(name),
        None if refs.len() == 1 => refs.first_key_value(),
        None => return Err(Error::Invalid("choose a Kafka cluster")),
    }
    .ok_or(Error::Invalid("unknown Kafka cluster"))?;
    // An SDK may report only group samples, which also include log ends.
    let (seen, head) = branch
        .kafka_offsets
        .as_deref()
        .map(|s| (branch.updated, s))
        .or_else(|| {
            branch
                .readers
                .values()
                .filter_map(|r| Some((r.seen, &r.kafka.as_ref()?.offsets)))
                .max_by_key(|(time, _)| *time)
        })
        .ok_or(Error::Invalid("no Kafka observations"))?;
    let now = chrono::Utc::now().timestamp_millis();
    let stale = head.is_stale(now, seen);
    let mut history = BTreeMap::<i64, &KafkaOffsets>::new();
    history.insert(seen, head);
    for event in &model.recent {
        if event.kind != KAFKA_TOPIC || event.dataset != dataset || event.reference != *cluster {
            continue;
        }
        if let (Some(time), Some(sample)) = (event.timestamp_ms, event.kafka_offsets.as_ref())
            && time < seen
            && sample.topic_id == head.topic_id
        {
            history.entry(time).or_insert(sample);
        }
    }
    let total = history.len();
    let revisions = history
        .into_iter()
        .rev()
        .take(limit)
        .map(|(time, sample)| Observation {
            id: time.to_string(),
            timestamp_ms: time,
            partitions: sample
                .partitions
                .iter()
                .map(|p| Boundary {
                    partition: p.partition,
                    earliest: offset(p.earliest),
                    end: offset(p.end),
                })
                .collect(),
        })
        .collect();

    let consumers = branch
        .readers
        .iter()
        .filter_map(|((name, _), reader)| {
            let sample = &reader.kafka.as_ref()?.offsets;
            if sample.topic_id != head.topic_id {
                return None;
            }
            let old = sample.is_stale(now, reader.seen);
            Some(Group {
                consumer: name.clone(),
                reference: cluster.clone(),
                engine: "Kafka",
                last_seen_ms: reader.seen,
                offset_lag: offset(reader.kafka_lag(now)),
                stale: old,
                group_state: sample.group_state.clone(),
                partitions: sample
                    .partitions
                    .iter()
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
        dataset: dataset.into(),
        format: "Kafka",
        topic: head.topic.clone(),
        cluster: cluster.clone(),
        topic_id: head.topic_id.clone(),
        as_of_ms: now,
        stale,
        total,
        revisions,
        consumers,
    })
}
