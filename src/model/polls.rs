//! Small per-topic index of retained log boundaries. Rebuilt from retained
//! reports on reopen, never serialized into protected reader state.
use super::{Branch, KAFKA_TOPIC, Model};
use crate::protocol::{Event, KafkaOffsets};
use std::{collections::BTreeMap, sync::Arc};

pub(crate) const MAX_POLLS: usize = 500;

#[derive(Clone, Copy)]
pub(crate) struct Boundary {
    pub partition: i32,
    pub earliest: Option<i64>,
    pub end: Option<i64>,
}

#[derive(Clone)]
pub(crate) struct Poll {
    pub time: i64,
    pub seq: i64,
    pub parts: Arc<[Boundary]>,
}

impl Poll {
    pub fn new(time: i64, seq: i64, sample: &KafkaOffsets) -> Self {
        let parts = sample
            .partitions
            .iter()
            .map(|p| Boundary {
                partition: p.partition,
                earliest: p.earliest,
                end: p.end,
            })
            .collect();
        Self { time, seq, parts }
    }
    pub fn id(&self) -> String {
        format!("{}-{}", self.time, self.seq)
    }
}

#[derive(Clone, Default)]
pub(crate) struct Polls(BTreeMap<i64, Poll>);

impl Polls {
    pub fn latest(&self) -> impl Iterator<Item = &Poll> {
        self.0.values().rev()
    }
    pub fn clear(&mut self) {
        self.0.clear();
    }
    pub fn insert(&mut self, time: i64, seq: i64, sample: &KafkaOffsets) {
        if self.0.get(&time).is_some_and(|p| p.seq >= seq) {
            return;
        }
        self.0.insert(time, Poll::new(time, seq, sample));
        if self.0.len() > MAX_POLLS {
            self.0.pop_first();
        }
    }
}

impl Branch {
    pub(crate) fn current_topic(&self) -> Option<(i64, &KafkaOffsets)> {
        self.kafka_offsets
            .as_deref()
            .map(|s| (self.updated, s))
            .or_else(|| {
                self.readers
                    .values()
                    .filter_map(|r| Some((r.seen, &r.kafka.as_ref()?.offsets)))
                    .max_by_key(|(t, _)| *t)
            })
    }
}

impl Model {
    pub(crate) fn forget_polls(&mut self, mut removed: impl FnMut(i64) -> bool) {
        for d in self.datasets.values_mut().filter(|d| d.format == "Kafka") {
            for b in d.refs.values_mut() {
                b.polls.0.retain(|_, p| !removed(p.seq));
            }
        }
    }

    pub(crate) fn restore_poll(&mut self, e: &Event, received: i64, seq: i64) {
        if e.kind == KAFKA_TOPIC
            && let Some(sample) = &e.kafka_offsets
            && let Some(branch) = self
                .datasets
                .get_mut(&e.dataset)
                .and_then(|d| d.refs.get_mut(&e.reference))
            && branch
                .kafka_offsets
                .as_ref()
                .is_some_and(|head| head.topic_id == sample.topic_id)
        {
            branch
                .polls
                .insert(e.timestamp_ms.unwrap_or(received), seq, sample);
        }
    }
}
