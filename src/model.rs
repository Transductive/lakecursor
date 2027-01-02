pub(crate) mod coverage;
mod footprint;
pub(crate) use footprint::ReaderAddress;
mod kafka;
mod kafka_progress;
pub(crate) use kafka_progress::GroupProgress;
mod lineage;
pub(crate) mod polls;
pub use kafka::{KafkaPace, KafkaReaderState};
mod projection;
mod validation;

use crate::protocol::Event;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet, HashMap, VecDeque};

pub const OBSERVE: &str = "revision.observed";
pub const EXPIRE: &str = "revision.expired";
pub const UPDATE: &str = "reference.updated";
pub const PROGRESS: &str = "consumer.progress";
pub const PROCESSED: &str = "consumer.processed";
pub const CHECKPOINT: &str = "consumer.checkpoint";
pub const KAFKA_TOPIC: &str = "kafka.topic";
pub const KAFKA_GROUP: &str = "kafka.group";
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum EventKind {
    RevisionObserved,
    RevisionExpired,
    ReferenceUpdated,
    ReaderProgress,
    ReaderProcessed,
    ReaderCheckpoint,
    KafkaTopic,
    KafkaGroup,
}

impl EventKind {
    pub(crate) fn parse(value: &str) -> Option<Self> {
        Some(match value {
            OBSERVE => Self::RevisionObserved,
            EXPIRE => Self::RevisionExpired,
            UPDATE => Self::ReferenceUpdated,
            PROGRESS => Self::ReaderProgress,
            PROCESSED => Self::ReaderProcessed,
            CHECKPOINT => Self::ReaderCheckpoint,
            KAFKA_TOPIC => Self::KafkaTopic,
            KAFKA_GROUP => Self::KafkaGroup,
            _ => return None,
        })
    }

    pub(crate) fn is_reader(self) -> bool {
        matches!(
            self,
            Self::ReaderProgress | Self::ReaderProcessed | Self::ReaderCheckpoint
        )
    }
}

pub const STALE_MS: i64 = 120_000;
pub const MINUTE: i64 = 60_000;

#[derive(Clone, Default, Serialize, Deserialize)]
pub struct Model {
    #[serde(default)]
    pub(crate) last_sequence: i64,
    pub datasets: BTreeMap<String, Dataset>,
    #[serde(skip)]
    pub recent: VecDeque<Event>,
    #[serde(default)]
    pub processed_minutes: BTreeMap<i64, u64>,
    pub minutes: BTreeMap<i64, [u64; 2]>,
    #[serde(default)]
    pub rolled_reports: u64,
    #[serde(default)]
    pub last_roll_ms: Option<i64>,
    #[serde(default)]
    pub last_roll_count: u64,
}
#[derive(Clone, Default, Serialize, Deserialize)]
pub struct Dataset {
    #[serde(skip)]
    pub(crate) last_viewed_ms: Option<i64>,
    pub format: String,
    // Ordered by Delta version, Hudi completion instant or event time, then first-seen order.
    pub(crate) next_ordinal: usize,
    pub(crate) timeline: BTreeSet<(i64, usize, String)>,
    pub revisions: HashMap<String, Revision>,
    pub refs: BTreeMap<String, Branch>,
}
#[derive(Clone, Default, Serialize, Deserialize)]
pub struct Branch {
    #[serde(skip)]
    pub(crate) polls: polls::Polls,
    pub tag: bool,
    pub head: String,
    pub updated: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub kafka_offsets: Option<Box<crate::protocol::KafkaOffsets>>,
    #[serde(with = "readers")]
    pub readers: BTreeMap<(String, String), Reader>,
}
#[derive(Clone, Default, Serialize, Deserialize)]
pub struct Reader {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub kafka: Option<Box<KafkaReaderState>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub spark_batch: Option<crate::protocol::SparkBatch>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub run_started_ms: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub split_progress: Option<crate::protocol::SplitProgress>,
    pub engine: String,
    pub seen: i64,
    #[serde(default)]
    pub processed: String,
    #[serde(default)]
    pub processed_at: i64,
    pub checkpoint: String,
    pub completed: i64,
    pub behind_since: i64,
    pub current: String,
    pub next: String,
    pub progress: i64,
    pub replay_until: String,
    pub work: crate::pace::Work,
}
impl Reader {
    // Savepoints can resume far behind the last position. Never compare different
    // executions for replay or carry a checkpoint forward into a new execution.
    fn accept_run(&mut self, start: Option<i64>, time: i64) -> bool {
        let Some(start) = start else {
            return self.run_started_ms.is_none_or(|current| time >= current);
        };
        if Some(start) > self.run_started_ms && (self.run_started_ms.is_some() || time >= self.seen)
        {
            *self = Self {
                run_started_ms: Some(start),
                ..Self::default()
            };
        }
        self.run_started_ms == Some(start)
    }

    pub fn position(&self) -> &str {
        if self.processed.is_empty() {
            &self.checkpoint
        } else {
            &self.processed
        }
    }
    pub fn position_ms(&self) -> i64 {
        if self.processed.is_empty() {
            self.completed
        } else {
            self.processed_at
        }
    }
    pub fn lag_source(&self) -> Option<&'static str> {
        if !self.processed.is_empty() {
            Some("processed")
        } else if !self.checkpoint.is_empty() {
            Some("checkpoint")
        } else {
            None
        }
    }
}

#[derive(Clone, Default, Serialize, Deserialize)]
pub struct Revision {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) materialization: Option<Box<crate::protocol::TableMaterialization>>,
    pub(crate) parent: String,
    pub(crate) root: bool,
    pub(crate) timestamp: Option<i64>,
    pub(crate) counts: [Option<i64>; 3],
    pub(crate) observed: Option<i64>,
    pub(crate) ordinal: usize,
    pub(crate) kind: String,
    pub(crate) children: usize,
    pub operation: String,
    pub last_received: i64,
    #[serde(default)]
    pub(crate) last_seq: i64,
    #[serde(default)]
    pub(crate) evicted: bool,
    pub expired: bool,
}
#[derive(Clone, Copy, Debug, Default, Serialize, PartialEq, Eq)]
pub struct Lag {
    pub revisions: Option<u64>,
    pub milliseconds: Option<i64>,
    pub records: Option<i64>,
    pub bytes: Option<i64>,
    pub files: Option<i64>,
    pub diverged: bool,
    pub history_evicted: bool,
}
// JSON object keys cannot represent (consumer, instance) pairs.
pub(crate) mod readers {
    use super::{BTreeMap, Reader};
    use serde::{Deserialize, Serialize};
    type Readers = BTreeMap<(String, String), Reader>;
    pub fn serialize<S: serde::Serializer>(r: &Readers, s: S) -> Result<S::Ok, S::Error> {
        r.iter().collect::<Vec<_>>().serialize(s)
    }
    pub fn deserialize<'de, D: serde::Deserializer<'de>>(d: D) -> Result<Readers, D::Error> {
        Ok(Vec::<((String, String), Reader)>::deserialize(d)?
            .into_iter()
            .collect())
    }
}
