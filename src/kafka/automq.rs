//! Read-only correlation of AutoMQ's internal commit protocol with Iceberg REST metadata.
//! A worker response alone is provisional. The next coordinator request must
//! corroborate its offset vector, and the catalog must contain the commit UUID.
use crate::{
    model::{EXPIRE, OBSERVE},
    protocol::{Event, MaterializedPartition, TableMaterialization},
    store::Store,
};
use apache_avro::{Schema, from_avro_datum, types::Value};
use chrono::Utc;
use krafka::{
    Kafka,
    consumer::{AutoOffsetReset, Consumer},
};
use std::{
    collections::{BTreeMap, HashMap, HashSet, VecDeque},
    time::{Duration, Instant},
};

const CONTROL: &str = "__automq_table_control";
const DATA: &str = "__automq_table_data";
const MAX_COMMIT_RECORDS: i64 = 2048;
const MAX_ROUNDS: usize = 256;
type Offsets = BTreeMap<i32, i64>;

#[derive(Debug)]
struct Message {
    topic: String,
    id: String,
    offsets: Offsets,
    request: bool,
    accepted: bool,
}

fn field<'a>(record: &'a Value, name: &str) -> Option<&'a Value> {
    let Value::Record(fields) = record else {
        return None;
    };
    fields
        .iter()
        .find(|(key, _)| key == name)
        .map(|(_, value)| value)
}

fn preserve_fixed_uuid(schema: &mut serde_json::Value) {
    match schema {
        serde_json::Value::Object(fields) => {
            // Java writes a fixed UUID as 16 raw bytes. The Rust Avro decoder's
            // logical UUID variant expects a length prefix, so decode its
            // underlying fixed representation instead.
            if fields.get("type").and_then(serde_json::Value::as_str) == Some("fixed")
                && fields
                    .get("logicalType")
                    .and_then(serde_json::Value::as_str)
                    == Some("uuid")
            {
                fields.remove("logicalType");
            }
            fields.values_mut().for_each(preserve_fixed_uuid);
        }
        serde_json::Value::Array(items) => items.iter_mut().for_each(preserve_fixed_uuid),
        _ => {}
    }
}

fn decode(bytes: &[u8]) -> Option<Message> {
    if bytes.len() > 4 * 1024 * 1024 || !bytes.starts_with(&[0x23, 0x33]) {
        return None;
    }
    // AutoMQ's magic bytes precede DataOutputStream.writeUTF, which prefixes
    // the embedded ASCII Avro schema with
    // a two-byte length; AutoMQ's schema uses only ASCII field names.
    let len = u16::from_be_bytes(bytes.get(2..4)?.try_into().ok()?) as usize;
    let mut json = serde_json::from_slice(bytes.get(4..4 + len)?).ok()?;
    preserve_fixed_uuid(&mut json);
    let schema = Schema::parse(&json).ok()?;
    let mut body = bytes.get(4 + len..)?;
    let event = from_avro_datum(&schema, &mut body, None).ok()?;
    if !body.is_empty() {
        return None;
    }
    let payload = field(&event, "payload")?;
    let Value::Int(kind) = field(&event, "type")? else {
        return None;
    };
    let request = match kind {
        0 => true,
        1 => false,
        _ => return None,
    };
    let Value::String(topic) = field(payload, "topic")? else {
        return None;
    };
    let id = match field(payload, "commitId")? {
        Value::Uuid(id) => id.to_string(),
        Value::Fixed(16, bytes) if bytes.len() == 16 => {
            let hex = bytes.iter().map(|b| format!("{b:02x}")).collect::<String>();
            format!(
                "{}-{}-{}-{}-{}",
                &hex[..8],
                &hex[8..12],
                &hex[12..16],
                &hex[16..20],
                &hex[20..]
            )
        }
        _ => return None,
    };
    let Value::Array(parts) = field(payload, if request { "offsets" } else { "nextOffsets" })?
    else {
        return None;
    };
    if parts.len() > 4096 {
        return None;
    }
    let mut offsets = Offsets::new();
    for part in parts {
        let Value::Int(p) = field(part, "partition")? else {
            return None;
        };
        let Value::Long(o) = field(part, "offset")? else {
            return None;
        };
        if *p < 0 || *o < 0 || offsets.insert(*p, *o).is_some() {
            return None;
        }
    }
    let accepted = request || matches!(field(payload, "code"), Some(Value::Int(0 | 2)));
    Some(Message {
        topic: topic.clone(),
        id,
        offsets,
        request,
        accepted,
    })
}

#[derive(Default)]
struct Round {
    start: Option<Offsets>,
    responses: Offsets,
    next: Option<Offsets>,
    rejected: bool,
}

impl Round {
    fn ranges(&self) -> Option<Vec<MaterializedPartition>> {
        let (start, next) = (self.start.as_ref()?, self.next.as_ref()?);
        if self.rejected || start.is_empty() || start.len() != next.len() || &self.responses != next
        {
            return None;
        }
        start
            .iter()
            .map(|(&partition, &start)| {
                let end = *next.get(&partition)?;
                (end >= start).then_some(MaterializedPartition {
                    partition,
                    start,
                    end,
                })
            })
            .collect()
    }
}

#[derive(Default)]
struct Journal {
    rounds: HashMap<(String, String), Round>,
    order: VecDeque<(String, String)>,
    last_request: HashMap<String, String>,
    published: HashMap<String, VecDeque<(String, bool)>>,
    catalogs: HashMap<String, CatalogWindow>,
}

// Compare only complete Iceberg REST inventories from the same table.
// Never infer expiration from the bounded projection or from a refs-only load.
struct CatalogWindow {
    uuid: String,
    updated: i64,
    observed: Vec<i64>,
}

impl CatalogWindow {
    fn advance(
        windows: &mut HashMap<String, Self>,
        topic: &str,
        metadata: &serde_json::Value,
    ) -> Option<Vec<i64>> {
        let uuid = metadata["table-uuid"]
            .as_str()
            .filter(|id| !id.is_empty())?;
        let updated = metadata["last-updated-ms"].as_i64()?;
        let head = metadata["current-snapshot-id"].as_i64()?;
        let snapshots = metadata["snapshots"].as_array()?;
        let ids = snapshots
            .iter()
            .map(|s| s["snapshot-id"].as_i64())
            .collect::<Option<HashSet<_>>>()?;
        if !ids.contains(&head) || ids.len() != snapshots.len() {
            return None;
        }
        let mut expired = Vec::new();
        if let Some(last) = windows.get(topic).filter(|w| w.uuid == uuid) {
            if updated <= last.updated {
                return None;
            }
            expired.extend(last.observed.iter().copied().filter(|id| !ids.contains(id)));
        }
        let observed = snapshots
            .iter()
            .rev()
            .take(MAX_ROUNDS)
            .filter_map(|s| s["snapshot-id"].as_i64())
            .collect();
        windows.insert(
            topic.to_owned(),
            Self {
                uuid: uuid.to_owned(),
                updated,
                observed,
            },
        );
        Some(expired)
    }
}

impl Journal {
    fn ingest(&mut self, message: Message) {
        let key = (message.topic.clone(), message.id.clone());
        if !self.rounds.contains_key(&key) {
            self.order.push_back(key.clone());
            self.rounds.insert(key.clone(), Round::default());
        }
        if message.request {
            if let Some(previous) = self
                .last_request
                .insert(message.topic.clone(), message.id.clone())
                && previous != message.id
                && let Some(round) = self.rounds.get_mut(&(message.topic.clone(), previous))
            {
                round.next = Some(message.offsets.clone());
            }
            let round = self.rounds.get_mut(&key).expect("inserted round");
            round.rejected |= round
                .start
                .as_ref()
                .is_some_and(|old| old != &message.offsets);
            round.start = Some(message.offsets);
        } else {
            let round = self.rounds.get_mut(&key).expect("inserted round");
            round.rejected |= !message.accepted;
            for (partition, offset) in message.offsets {
                round
                    .responses
                    .entry(partition)
                    .and_modify(|old| *old = (*old).max(offset))
                    .or_insert(offset);
            }
        }
        while self.order.len() > MAX_ROUNDS {
            if let Some(key) = self.order.pop_front() {
                self.rounds.remove(&key);
            }
        }
        // A large partition count must not turn the correlation cache into
        // an unbounded second history store.
        while self
            .rounds
            .values()
            .map(|round| {
                round.start.as_ref().map_or(0, Offsets::len)
                    + round.responses.len()
                    + round.next.as_ref().map_or(0, Offsets::len)
            })
            .sum::<usize>()
            > 64_000
        {
            if let Some(key) = self.order.pop_front() {
                self.rounds.remove(&key);
            } else {
                break;
            }
        }
    }

    fn already_published(&self, topic: &str, revision: &str, complete: bool) -> bool {
        self.published.get(topic).is_some_and(|rows| {
            rows.iter()
                .any(|(id, known)| id == revision && (*known || !complete))
        })
    }

    fn published(&mut self, topic: &str, revision: String, complete: bool) {
        let rows = self.published.entry(topic.to_string()).or_default();
        rows.retain(|(id, _)| id != &revision);
        rows.push_back((revision, complete));
        while rows.len() > MAX_ROUNDS {
            rows.pop_front();
        }
    }
}

fn data_partition(topic: &str, partitions: i32) -> i32 {
    let hash = topic.encode_utf16().fold(0i32, |hash, char| {
        hash.wrapping_mul(31).wrapping_add(i32::from(char))
    });
    (hash % partitions).abs()
}

async fn subscribe(kafka: &Kafka, topics: &BTreeMap<String, String>) -> anyhow::Result<Consumer> {
    let consumer = kafka
        .consumer_without_group()
        .enable_auto_commit(false)
        .auto_offset_reset(AutoOffsetReset::None)
        .max_poll_records(64)
        .max_partition_fetch_bytes(4 * 1024 * 1024)
        .fetch_max_bytes(8 * 1024 * 1024)
        .build()
        .await?;
    let metadata = consumer.fetch_metadata(Some(DATA)).await?;
    let count = metadata
        .topics
        .iter()
        .find(|t| t.name == DATA)
        .map(|t| t.partition_count())
        .unwrap_or(0);
    anyhow::ensure!(count > 0, "AutoMQ commit topic not available");
    let mut parts = topics
        .keys()
        .map(|topic| data_partition(topic, count as i32))
        .collect::<Vec<_>>();
    parts.sort_unstable();
    parts.dedup();
    for (topic, partitions) in [(CONTROL, vec![0]), (DATA, parts)] {
        consumer.assign(topic, partitions.clone()).await?;
        for partition in partitions {
            let (low, high) = consumer.fetch_watermarks(topic, partition).await?;
            consumer
                .seek(
                    topic,
                    partition,
                    low.max(high.saturating_sub(MAX_COMMIT_RECORDS)),
                )
                .await?;
        }
    }
    Ok(consumer)
}

// Use the same ring backend as tonic and SQLx to keep the service small.
#[allow(deprecated)]
pub(super) fn http_agent() -> ureq::Agent {
    ureq::Agent::config_builder()
        .timeout_global(Some(Duration::from_secs(8)))
        .tls_config(
            ureq::tls::TlsConfig::builder()
                .unversioned_rustls_crypto_provider(std::sync::Arc::new(
                    rustls::crypto::ring::default_provider(),
                ))
                .build(),
        )
        .build()
        .into()
}

fn catalog(uri: &str) -> anyhow::Result<serde_json::Value> {
    Ok(http_agent()
        .get(uri)
        .call()?
        .body_mut()
        .with_config()
        .limit(16 * 1024 * 1024)
        .read_json()?)
}

async fn observe(
    store: &Store,
    cluster: &str,
    topic: &str,
    uri: &str,
    journal: &mut Journal,
) -> anyhow::Result<()> {
    let topic_id = {
        let view = store.view.read().await;
        view.datasets
            .get(&format!("kafka:{topic}"))
            .and_then(|d| d.refs.get(cluster))
            .and_then(|b| b.kafka_offsets.as_ref())
            .map(|p| p.topic_id.clone())
    };
    let Some(topic_id) = topic_id.filter(|id| !id.is_empty() && id.bytes().any(|b| b != b'0'))
    else {
        return Ok(());
    };
    let uri = uri.to_string();
    // LoadTable defaults to all snapshots. Custom query parameters can
    // restrict the response, so rely on explicit expiry events in that case.
    let full_inventory = !uri.contains('?') || uri.ends_with("?snapshots=all");
    let response = tokio::task::spawn_blocking(move || catalog(&uri)).await??;
    let metadata = &response["metadata"];
    let location = metadata["location"]
        .as_str()
        .ok_or_else(|| anyhow::anyhow!("missing table location"))?;
    let head = metadata["current-snapshot-id"].as_i64();
    let Some(snapshots) = metadata["snapshots"].as_array() else {
        return Ok(());
    };
    if full_inventory
        && let Some(expired) = CatalogWindow::advance(&mut journal.catalogs, topic, metadata)
    {
        for id in expired {
            let revision = id.to_string();
            if !store
                .view
                .read()
                .await
                .datasets
                .get(location)
                .and_then(|d| d.revisions.get(&revision))
                .is_some_and(|r| r.observed.is_some() && !r.expired && !r.evicted)
            {
                continue;
            }
            let event = Event {
                event_id: format!("{:032x}", rand::random::<u128>()),
                kind: EXPIRE.into(),
                dataset: location.to_owned(),
                format: "Iceberg".into(),
                revision,
                ..Default::default()
            };
            if let Err(error) = store.report(event).await {
                eprintln!("Table Topic expiration rejected: {error:?}");
            }
        }
    }
    for snapshot in snapshots.iter().rev().take(MAX_ROUNDS) {
        let (Some(id), Some(timestamp)) = (
            snapshot["snapshot-id"].as_i64(),
            snapshot["timestamp-ms"].as_i64(),
        ) else {
            continue;
        };
        let revision = id.to_string();
        let mut link = snapshot["summary"]["automq.commit.id"]
            .as_str()
            .map(|commit_id| TableMaterialization {
                cluster: cluster.to_owned(),
                topic: topic.to_owned(),
                topic_id: topic_id.clone(),
                commit_id: commit_id.to_owned(),
                watermark_ms: snapshot["summary"]["automq.watermark"]
                    .as_str()
                    .and_then(|s| s.parse::<i64>().ok())
                    .filter(|ms| *ms > 0),
                partitions: journal
                    .rounds
                    .get(&(topic.to_owned(), commit_id.to_owned()))
                    .and_then(Round::ranges)
                    .unwrap_or_default(),
            });
        let mut head_changed = false;
        {
            let view = store.view.read().await;
            if head == Some(id) {
                head_changed = view
                    .datasets
                    .get(location)
                    .and_then(|d| d.refs.get("main"))
                    .is_none_or(|b| b.head != revision);
            }
            if let Some(old) = view
                .datasets
                .get(location)
                .and_then(|d| d.revisions.get(&revision))
            {
                if let Some(previous) = &old.materialization
                    && (link.as_ref() == Some(previous.as_ref()) || !previous.partitions.is_empty())
                {
                    link = Some(previous.as_ref().clone());
                    if !head_changed {
                        journal.published(topic, revision, !previous.partitions.is_empty());
                        continue;
                    }
                } else if link.is_none() && old.observed.is_some() && !head_changed {
                    journal.published(topic, revision, true);
                    continue;
                }
            }
        }
        let complete = link.as_ref().is_none_or(|link| !link.partitions.is_empty());
        if !head_changed && journal.already_published(topic, &revision, complete) {
            continue;
        }
        let event = Event {
            event_id: format!("{:032x}", rand::random::<u128>()),
            kind: OBSERVE.into(),
            dataset: location.to_owned(),
            reference: "main".into(),
            format: "Iceberg".into(),
            revision: revision.clone(),
            revision_type: "snapshot".into(),
            parent: snapshot["parent-snapshot-id"]
                .as_i64()
                .map(|id| id.to_string())
                .unwrap_or_default(),
            root: snapshot["parent-snapshot-id"].is_null(),
            observed_head: head == Some(id),
            committed_at_ms: Some(timestamp),
            timestamp_ms: Some(Utc::now().timestamp_millis()),
            operation: snapshot["summary"]["operation"]
                .as_str()
                .filter(|s| matches!(*s, "append" | "replace" | "delete" | "overwrite"))
                .unwrap_or_default()
                .into(),
            table_materialization: link,
            ..Default::default()
        };
        match store.report(event).await {
            Ok(_) => journal.published(topic, revision, complete),
            Err(error) => eprintln!("Table Topic observation rejected: {error:?}"),
        }
    }
    Ok(())
}

pub(super) async fn run(
    store: Store,
    kafka: Kafka,
    cluster: String,
    topics: BTreeMap<String, String>,
    interval: Duration,
) {
    let mut journal = Journal::default();
    loop {
        if !store.available() {
            return;
        }
        let consumer = match subscribe(&kafka, &topics).await {
            Ok(consumer) => consumer,
            Err(_) => {
                tokio::time::sleep(interval).await;
                continue;
            }
        };
        let mut last_poll = Instant::now() - interval;
        while store.available() {
            match consumer.poll(Duration::from_millis(500)).await {
                Ok(records) => {
                    for record in records {
                        if let Some(message) = record.value.as_deref().and_then(decode)
                            && topics.contains_key(&message.topic)
                            && message.request == (record.topic.as_ref() == CONTROL)
                        {
                            journal.ingest(message);
                        }
                    }
                }
                Err(_) => break,
            }
            if last_poll.elapsed() >= interval {
                for (topic, uri) in &topics {
                    let _ = observe(&store, &cluster, topic, uri, &mut journal).await;
                }
                last_poll = Instant::now();
            }
        }
        let _ = consumer.close().await;
        journal.rounds.clear();
        journal.order.clear();
        journal.last_request.clear();
        tokio::time::sleep(interval).await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn expiration_requires_newer_complete_inventory_for_the_same_table() {
        let mut windows = HashMap::new();
        let mut observe = |uuid, time, ids: Vec<i64>| {
            let meta = serde_json::json!({
                "table-uuid": uuid, "last-updated-ms": time, "current-snapshot-id": 2,
                "snapshots": ids.iter().map(|id| serde_json::json!({"snapshot-id":id})).collect::<Vec<_>>()
            });
            CatalogWindow::advance(&mut windows, "orders", &meta)
        };
        assert_eq!(observe("a", 10, vec![1, 2]), Some(vec![]));
        assert_eq!(observe("a", 11, vec![1]), None);
        assert_eq!(observe("a", 9, vec![2]), None);
        assert_eq!(observe("a", 12, (1..300).collect()), Some(vec![]));
        assert_eq!(observe("a", 13, (1..299).collect()), Some(vec![299]));
        assert_eq!(observe("b", 14, vec![2]), Some(vec![]));
    }

    #[test]
    fn requires_both_worker_response_and_following_request() {
        let mut journal = Journal::default();
        let message = |id: &str, request, accepted, offsets| Message {
            topic: "orders".into(),
            id: id.into(),
            request,
            accepted,
            offsets,
        };
        journal.ingest(message("a", true, true, [(0, 2), (1, 7)].into()));
        journal.ingest(message("a", false, true, [(0, 5)].into()));
        journal.ingest(message("a", false, true, [(1, 11)].into()));
        let key = ("orders".to_string(), "a".to_string());
        assert!(journal.rounds[&key].ranges().is_none());
        journal.ingest(message("b", true, true, [(0, 5), (1, 11)].into()));
        assert_eq!(journal.rounds[&key].ranges().unwrap()[1].end, 11);
        journal.ingest(message("a", false, true, [(1, 12)].into()));
        assert!(journal.rounds[&key].ranges().is_none());
    }

    #[test]
    fn decodes_java_fixed_uuid_without_a_length_prefix() {
        let original = r#"{"type":"record","name":"Event","fields":[{"name":"timestamp","type":"long"},{"name":"type","type":"int"},{"name":"payload","type":{"type":"record","name":"CommitRequest","fields":[{"name":"commitId","type":{"type":"fixed","name":"uuid","size":16,"logicalType":"uuid"}},{"name":"topic","type":"string"},{"name":"offsets","type":{"type":"array","items":{"type":"record","name":"WorkerOffset","fields":[{"name":"partition","type":"int"},{"name":"epoch","type":"int"},{"name":"offset","type":"long"}]}}}]}}]}"#;
        let mut schema = serde_json::from_str(original).unwrap();
        preserve_fixed_uuid(&mut schema);
        let schema = Schema::parse(&schema).unwrap();
        let value = Value::Record(vec![
            ("timestamp".into(), Value::Long(123)),
            ("type".into(), Value::Int(0)),
            (
                "payload".into(),
                Value::Record(vec![
                    ("commitId".into(), Value::Fixed(16, vec![0xff; 16])),
                    ("topic".into(), Value::String("orders".into())),
                    (
                        "offsets".into(),
                        Value::Array(vec![Value::Record(vec![
                            ("partition".into(), Value::Int(0)),
                            ("epoch".into(), Value::Int(2)),
                            ("offset".into(), Value::Long(8)),
                        ])]),
                    ),
                ]),
            ),
        ]);
        let mut record = vec![0x23, 0x33];
        record.extend((original.len() as u16).to_be_bytes());
        record.extend(original.as_bytes());
        record.extend(apache_avro::to_avro_datum(&schema, value).unwrap());
        let decoded = decode(&record).unwrap();
        assert_eq!(decoded.id, "ffffffff-ffff-ffff-ffff-ffffffffffff");
        assert_eq!(decoded.offsets, [(0, 8)].into());
    }
}
