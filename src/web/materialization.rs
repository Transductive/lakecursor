use super::{format_duration, grouped};
use crate::{
    model::{Dataset, Model},
    protocol::{KafkaOffsets, MaterializedPartition, TableMaterialization},
    server::App,
    store::{BrokerCacheSample, Error},
};
use axum::{
    Json,
    extract::{Query, State},
};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};

#[derive(Default, Deserialize)]
pub struct Selection {
    pub table: Option<String>,
    pub cluster: Option<String>,
    pub topic: Option<String>,
    pub limit: Option<usize>,
}

#[derive(Clone, Serialize)]
pub(super) struct Link {
    pub table: String,
    pub cluster: String,
    pub topic: String,
    pub topic_id: String,
}

#[derive(Serialize)]
pub(super) struct Batch {
    pub snapshot: String,
    pub commit: String,
    pub timestamp: i64,
    pub watermark: Option<i64>,
    pub partitions: Vec<MaterializedPartition>,
    pub groups: Vec<String>,
    pub partial_groups: Vec<String>,
    pub readers: Vec<String>,
    pub head: bool,
    pub expired: bool,
}

#[derive(Serialize)]
pub(super) struct ReaderPosition {
    pub name: String,
    pub engine: String,
    pub position: String,
    pub lag: String,
}

#[derive(Serialize)]
pub(crate) struct Inspector {
    pub(super) link: Link,
    pub head: String,
    pub partition_count: usize,
    pub lag: Option<i64>,
    pub watermark_delay: String,
    pub(super) batches: Vec<Batch>,
    pub(super) groups: Vec<ReaderPosition>,
    pub(super) readers: Vec<ReaderPosition>,
    pub limit: usize,
}

pub(super) fn links(model: &Model) -> Vec<Link> {
    model
        .datasets
        .iter()
        .flat_map(|(table, dataset)| table_links(table, dataset))
        .collect()
}

fn table_links(table: &str, dataset: &Dataset) -> Vec<Link> {
    let mut links = BTreeMap::new();
    for (_, _, id) in dataset.timeline.iter().rev() {
        if let Some(link) = &dataset.revisions[id].materialization {
            links
                .entry((link.cluster.clone(), link.topic.clone()))
                .or_insert_with(|| Link {
                    table: table.to_owned(),
                    cluster: link.cluster.clone(),
                    topic: link.topic.clone(),
                    topic_id: link.topic_id.clone(),
                });
        }
    }
    links.into_values().collect()
}

/// The graph keeps offset coordinates as strings so browsers never round an i64.
#[derive(Serialize)]
pub(crate) struct GraphTopic {
    cluster: String,
    topic: String,
    topic_id: String,
    lag: Option<String>,
    batches: Vec<GraphBatch>,
    groups: Vec<GraphGroup>,
    boundaries: Vec<GraphBoundary>,
    pending: Option<GraphPending>,
    broker_cache: Vec<BrokerCacheSample>,
}

#[derive(Serialize)]
struct GraphBoundary {
    partition: i32,
    earliest: Option<String>,
    materialized: Option<String>,
    head: Option<String>,
}

#[derive(Serialize)]
struct GraphPending {
    partitions: Vec<GraphRange>,
    groups: Vec<String>,
    partial_groups: Vec<String>,
}

#[derive(Serialize)]
struct GraphBatch {
    on_main: bool,
    snapshot: String,
    commit: String,
    watermark: Option<i64>,
    partitions: Vec<GraphRange>,
    groups: Vec<String>,
    partial_groups: Vec<String>,
}

#[derive(Serialize)]
struct GraphRange {
    partition: i32,
    start: String,
    end: String,
}

#[derive(Serialize)]
struct GraphGroup {
    name: String,
    lag: String,
    position: String,
    preferred_snapshot: Option<String>,
    partitions: Vec<GraphCursor>,
    stale: bool,
}

#[derive(Serialize)]
struct GraphCursor {
    partition: i32,
    committed: Option<String>,
    end: Option<String>,
}

impl From<&MaterializedPartition> for GraphRange {
    fn from(p: &MaterializedPartition) -> Self {
        Self {
            partition: p.partition,
            start: p.start.to_string(),
            end: p.end.to_string(),
        }
    }
}

fn boundaries(
    sample: Option<&KafkaOffsets>,
    latest: &[MaterializedPartition],
) -> Vec<GraphBoundary> {
    let mut result = BTreeMap::new();
    for part in latest {
        result.insert(
            part.partition,
            GraphBoundary {
                partition: part.partition,
                earliest: None,
                materialized: Some(part.end.to_string()),
                head: None,
            },
        );
    }
    if let Some(sample) = sample {
        for part in &sample.partitions {
            let boundary = result.entry(part.partition).or_insert(GraphBoundary {
                partition: part.partition,
                earliest: None,
                materialized: None,
                head: None,
            });
            boundary.earliest = part.earliest.map(|n| n.to_string());
            boundary.head = part.end.map(|n| n.to_string());
        }
    }
    result.into_values().collect()
}

fn pending_ranges(
    sample: &KafkaOffsets,
    latest: &[MaterializedPartition],
) -> Option<Vec<MaterializedPartition>> {
    if latest.is_empty() || latest.len() != sample.partitions.len() {
        return None;
    }
    let ranges: Vec<_> = sample
        .partitions
        .iter()
        .map(|p| {
            let start = latest.iter().find(|m| m.partition == p.partition)?.end;
            let end = p.end?;
            (start <= end).then_some(MaterializedPartition {
                partition: p.partition,
                start,
                end,
            })
        })
        .collect::<Option<_>>()?;
    ranges.iter().any(|p| p.end > p.start).then_some(ranges)
}

pub(crate) fn graph_topics(
    model: &Model,
    table: &str,
    visible: &BTreeSet<&str>,
    now: i64,
    cache: &BTreeMap<String, Vec<BrokerCacheSample>>,
) -> Vec<GraphTopic> {
    let Some(dataset) = model.datasets.get(table) else {
        return Vec::new();
    };
    let choices = table_links(table, dataset);
    choices
        .iter()
        .filter_map(|link| {
            let inspector = project(
                model,
                &choices,
                &Selection {
                    table: Some(table.to_owned()),
                    cluster: Some(link.cluster.clone()),
                    topic: Some(link.topic.clone()),
                    limit: Some(500),
                },
                now,
            )?;
            let topic = model
                .datasets
                .get(&format!("kafka:{}", link.topic))
                .and_then(|d| d.refs.get(&link.cluster));
            let sample = topic.and_then(|b| {
                b.kafka_offsets
                    .as_deref()
                    .filter(|s| same_topic(link, s) && !s.is_stale(now, b.updated))
            });
            let latest = inspector
                .batches
                .first()
                .map(|batch| batch.partitions.as_slice())
                .unwrap_or_default();
            let boundaries = boundaries(sample, latest);
            let tail = sample.and_then(|s| pending_ranges(s, latest));
            let pending = tail.as_ref().map(|ranges| {
                let mut groups = Vec::new();
                let mut partial_groups = Vec::new();
                if let Some(topic) = topic
                    && let Some(current) = topic.topic_view(now)
                {
                    for ((name, _), reader) in &topic.readers {
                        let Some(state) = current
                            .group(reader)
                            .filter(|s| same_topic(link, &s.offsets) && !s.stale)
                        else {
                            continue;
                        };
                        if covers(&state.offsets, ranges) {
                            groups.push(name.clone());
                        } else if partial_coverage(&state.offsets, ranges) {
                            partial_groups.push(name.clone());
                        }
                    }
                }
                GraphPending {
                    partitions: ranges.iter().map(GraphRange::from).collect(),
                    groups,
                    partial_groups,
                }
            });
            let groups = inspector
                .groups
                .into_iter()
                .map(|group| {
                    let preferred_snapshot = inspector
                        .batches
                        .iter()
                        .find(|batch| {
                            batch.groups.contains(&group.name)
                                || batch.partial_groups.contains(&group.name)
                        })
                        .map(|batch| batch.snapshot.clone());
                    let reader = topic.and_then(|branch| {
                        branch.readers.get(&(group.name.clone(), String::new()))
                    });
                    let sample = topic
                        .and_then(|b| b.topic_view(now))
                        .and_then(|view| view.group(reader?));
                    GraphGroup {
                        name: group.name,
                        lag: group.lag,
                        position: group.position,
                        preferred_snapshot,
                        stale: sample.as_ref().is_none_or(|sample| sample.stale),
                        partitions: sample
                            .map(|sample| {
                                sample
                                    .offsets
                                    .partitions
                                    .iter()
                                    .map(|p| GraphCursor {
                                        partition: p.partition,
                                        committed: p.committed.map(|n| n.to_string()),
                                        end: p.end.map(|n| n.to_string()),
                                    })
                                    .collect()
                            })
                            .unwrap_or_default(),
                    }
                })
                .collect();
            let mut coverage: BTreeMap<_, _> = inspector
                .batches
                .into_iter()
                .map(|batch| (batch.snapshot.clone(), batch))
                .collect();
            let batches = visible
                .iter()
                .filter_map(|id| {
                    let materialization = dataset.revisions.get(*id)?.materialization.as_ref()?;
                    if materialization.cluster != link.cluster
                        || materialization.topic != link.topic
                        || materialization.topic_id != link.topic_id
                    {
                        return None;
                    }
                    let evidence = coverage.remove(*id);
                    let on_main = evidence.is_some();
                    let (groups, partial_groups) = evidence
                        .map(|batch| (batch.groups, batch.partial_groups))
                        .unwrap_or_default();
                    Some(GraphBatch {
                        on_main,
                        snapshot: (*id).to_owned(),
                        commit: materialization.commit_id.clone(),
                        watermark: materialization.watermark_ms,
                        partitions: materialization
                            .partitions
                            .iter()
                            .map(GraphRange::from)
                            .collect(),
                        groups,
                        partial_groups,
                    })
                })
                .collect();
            Some(GraphTopic {
                cluster: link.cluster.clone(),
                topic: link.topic.clone(),
                topic_id: link.topic_id.clone(),
                lag: inspector.lag.map(grouped),
                batches,
                groups,
                boundaries,
                pending,
                broker_cache: cache.get(&link.cluster).cloned().unwrap_or_default(),
            })
        })
        .collect()
}

fn same_topic(link: &Link, sample: &KafkaOffsets) -> bool {
    sample.topic_id == link.topic_id && sample.topic == link.topic
}

// A group has covered a snapshot only when every partition's committed next
// offset reaches that commit's end. Kafka offsets cannot be ordered globally.
fn covers(sample: &KafkaOffsets, batch: &[MaterializedPartition]) -> bool {
    !batch.is_empty()
        && batch.iter().all(|part| {
            part.end == 0
                || sample
                    .partitions
                    .iter()
                    .find(|p| p.partition == part.partition)
                    .and_then(|p| p.committed.zip(p.end))
                    .is_some_and(|(offset, end)| offset >= part.end && offset <= end)
        })
}

fn partial_coverage(sample: &KafkaOffsets, batch: &[MaterializedPartition]) -> bool {
    !covers(sample, batch)
        && batch.iter().any(|part| {
            part.end > part.start
                && sample
                    .partitions
                    .iter()
                    .find(|p| p.partition == part.partition)
                    .and_then(|p| p.committed.zip(p.end))
                    .is_some_and(|(position, end)| position > part.start && position <= end)
        })
}

fn lag(sample: &KafkaOffsets, link: &TableMaterialization) -> Option<i64> {
    if link.partitions.is_empty() || sample.partitions.len() != link.partitions.len() {
        return None;
    }
    sample.partitions.iter().try_fold(0i64, |acc, part| {
        let cursor = link
            .partitions
            .iter()
            .find(|p| p.partition == part.partition)?
            .end;
        let end = part.end?;
        if cursor > end {
            return None;
        }
        acc.checked_add(end - cursor)
    })
}

pub(super) fn project(
    model: &Model,
    choices: &[Link],
    selection: &Selection,
    now: i64,
) -> Option<Inspector> {
    let link = choices
        .iter()
        .find(|link| {
            selection
                .table
                .as_ref()
                .is_none_or(|table| table == &link.table)
                && selection
                    .cluster
                    .as_ref()
                    .is_none_or(|cluster| cluster == &link.cluster)
                && selection
                    .topic
                    .as_ref()
                    .is_none_or(|topic| topic == &link.topic)
        })?
        .clone();
    let dataset = model.datasets.get(&link.table)?;
    let branch = dataset.refs.get("main")?;
    let topic = model
        .datasets
        .get(&format!("kafka:{}", link.topic))
        .and_then(|d| d.refs.get(&link.cluster));
    let sample = topic.and_then(|b| {
        b.kafka_offsets
            .as_deref()
            .filter(|s| same_topic(&link, s) && !s.is_stale(now, b.updated))
    });
    let limit = selection
        .limit
        .filter(|n| matches!(n, 10 | 25 | 50 | 100 | 250 | 500))
        .unwrap_or(100);
    let mut batches = Vec::new();
    let mut latest = None;
    // Only the current branch ancestry is comparable with its head.
    let mut id = branch.head.as_str();
    for _ in 0..=dataset.revisions.len() {
        let Some(revision) = dataset.revisions.get(id) else {
            break;
        };
        if revision.evicted {
            break;
        }
        if let Some(materialization) = &revision.materialization
            && materialization.cluster == link.cluster
            && materialization.topic == link.topic
            && materialization.topic_id == link.topic_id
        {
            latest.get_or_insert(materialization.as_ref());
            batches.push(Batch {
                snapshot: id.into(),
                commit: materialization.commit_id.clone(),
                timestamp: revision.timestamp.unwrap_or(0),
                watermark: materialization.watermark_ms,
                partitions: materialization.partitions.clone(),
                groups: Vec::new(),
                partial_groups: Vec::new(),
                readers: Vec::new(),
                head: id == branch.head,
                expired: revision.expired,
            });
            if batches.len() >= limit {
                break;
            }
        }
        if revision.parent.is_empty() {
            break;
        }
        id = &revision.parent;
    }
    let mut groups = Vec::new();
    if let Some(topic) = topic
        && let Some(current) = topic.topic_view(now)
    {
        for ((name, _), reader) in &topic.readers {
            let Some(state) = current
                .group(reader)
                .filter(|s| same_topic(&link, &s.offsets))
            else {
                continue;
            };
            let coverage = if state.stale {
                None
            } else {
                for batch in &mut batches {
                    if partial_coverage(&state.offsets, &batch.partitions) {
                        batch.partial_groups.push(name.clone());
                    }
                }
                batches
                    .iter_mut()
                    .find(|batch| covers(&state.offsets, &batch.partitions))
            };
            let position = if let Some(batch) = coverage {
                batch.groups.push(name.clone());
                format!("Through snapshot {}", batch.snapshot)
            } else {
                "Snapshot coverage unknown".into()
            };
            groups.push(ReaderPosition {
                name: name.clone(),
                engine: "Kafka".into(),
                position,
                lag: state
                    .lag
                    .map(|n| format!("{} offsets behind", grouped(n)))
                    .unwrap_or_else(|| "Offset lag unknown".into()),
            });
        }
    }
    let mut readers = Vec::new();
    for ((name, instance), reader) in &branch.readers {
        if reader.position().is_empty() && reader.current.is_empty() {
            continue;
        }
        let label = if instance.is_empty() {
            name.clone()
        } else {
            format!("{name} · {instance}")
        };
        if let Some(batch) = batches
            .iter_mut()
            .find(|batch| batch.snapshot == reader.position())
        {
            batch.readers.push(label.clone());
        }
        let distance = dataset.lag(&branch.head, reader.position());
        readers.push(ReaderPosition {
            name: label,
            engine: reader.engine.clone(),
            position: if reader.position().is_empty() {
                "Position unknown".into()
            } else {
                format!("Snapshot {}", reader.position())
            },
            lag: distance
                .revisions
                .filter(|_| !dataset.expired(reader.position()))
                .map(|n| format!("{n} snapshots behind"))
                .unwrap_or_else(|| "Snapshot lag unknown".into()),
        });
    }
    Some(Inspector {
        link,
        head: branch.head.clone(),
        partition_count: sample.map_or(0, |s| s.partitions.len()),
        lag: sample.zip(latest).and_then(|(s, l)| lag(s, l)),
        watermark_delay: latest
            .and_then(|m| m.watermark_ms)
            .zip(batches.first().map(|b| b.timestamp))
            .map(|(watermark, commit)| format_duration(Some((commit - watermark).max(0))))
            .unwrap_or_else(|| "Unknown".into()),
        batches,
        groups,
        readers,
        limit,
    })
}

pub(crate) async fn get(
    State(app): State<App>,
    Query(selection): Query<Selection>,
) -> Result<Json<Inspector>, Error> {
    if !app.store.available() {
        return Err(Error::Unavailable);
    }
    let model = app.store.view.read().await;
    let result = project(
        &model,
        &links(&model),
        &selection,
        chrono::Utc::now().timestamp_millis(),
    );
    result
        .map(Json)
        .ok_or(Error::Invalid("unknown Table Topic"))
}
