//! Kafka offsets are independent per partition. They do not have table ancestry.
use super::{Dataset, EventKind, Reader, STALE_MS};
use crate::protocol::{Event, KafkaOffsets, KafkaPartition};
use serde::{Deserialize, Serialize};
use std::{collections::BTreeSet, mem::size_of};

#[derive(Clone, Default, Serialize, Deserialize)]
pub struct KafkaPace {
    pub committed_per_second: Option<f64>,
    pub catch_up_ms: Option<i64>,
    pub lag_change: Option<i64>,
}

#[derive(Clone, Serialize, Deserialize)]
pub struct KafkaReaderState {
    pub offsets: KafkaOffsets,
    pub pace: KafkaPace,
}

impl KafkaPartition {
    pub fn lag(&self) -> Option<i64> {
        let (end, committed) = (self.end?, self.committed?);
        (end >= committed).then(|| end - committed)
    }

    pub fn retention_gap(&self) -> Option<i64> {
        Some((self.earliest? - self.committed?).max(0))
    }
}

impl KafkaOffsets {
    pub fn lag(&self) -> Option<i64> {
        if self.partitions.is_empty() {
            return None;
        }
        self.partitions
            .iter()
            .try_fold(0i64, |sum, p| sum.checked_add(p.lag()?))
    }

    pub fn committed_count(&self) -> usize {
        self.partitions
            .iter()
            .filter(|p| p.committed.is_some())
            .count()
    }

    pub fn is_stale(&self, now: i64, seen: i64) -> bool {
        now.saturating_sub(seen) > STALE_MS.max(i64::from(self.poll_interval_seconds) * 3000)
    }

    pub fn retained_bytes(&self) -> usize {
        size_of::<Self>()
            + self.topic.capacity()
            + self.topic_id.capacity()
            + self.group_state.capacity()
            + self.partitions.capacity() * size_of::<KafkaPartition>()
            + self
                .partitions
                .iter()
                .map(|p| p.member_id.capacity() + p.client_id.capacity())
                .sum::<usize>()
    }
}

impl Reader {
    pub fn kafka_lag(&self, now: i64) -> Option<i64> {
        let sample = &self.kafka.as_ref()?.offsets;
        if sample.is_stale(now, self.seen) {
            return None;
        }
        sample.lag()
    }
}

impl KafkaPace {
    fn between(previous: &KafkaOffsets, next: &KafkaOffsets, elapsed: i64) -> Self {
        if elapsed <= 0
            || previous.topic_id != next.topic_id
            || previous.partitions.len() != next.partitions.len()
        {
            return Self::default();
        }
        let Some((old_lag, lag)) = previous.lag().zip(next.lag()) else {
            return Self::default();
        };
        let advanced =
            previous
                .partitions
                .iter()
                .zip(&next.partitions)
                .try_fold(0i64, |sum, (a, b)| {
                    if a.partition != b.partition || b.end? < a.end? || b.committed? < a.committed?
                    {
                        return None;
                    }
                    sum.checked_add(b.committed? - a.committed?)
                });
        let Some(advanced) = advanced else {
            return Self::default();
        };
        let change = lag - old_lag;
        let catch_up_ms = if lag == 0 {
            Some(0)
        } else if change < 0 {
            i64::try_from(i128::from(lag) * i128::from(elapsed) / -i128::from(change)).ok()
        } else {
            None
        };
        Self {
            committed_per_second: Some(advanced as f64 * 1000. / elapsed as f64),
            catch_up_ms,
            lag_change: Some(change),
        }
    }
}

impl Dataset {
    pub(super) fn apply_kafka(&mut self, event: &Event, time: i64, seq: i64) {
        let Some(sample) = &event.kafka_offsets else {
            return;
        };
        self.format = "Kafka".into();
        let branch = self.refs.entry(event.reference.clone()).or_default();
        if event.kind == super::KAFKA_TOPIC {
            if time >= branch.updated {
                if branch
                    .kafka_offsets
                    .as_ref()
                    .is_some_and(|old| old.topic_id != sample.topic_id)
                {
                    branch.polls.clear();
                }
                branch.kafka_offsets = Some(Box::new(sample.clone()));
                branch.updated = time;
            }
            if branch
                .kafka_offsets
                .as_ref()
                .is_some_and(|head| head.topic_id == sample.topic_id)
            {
                branch.polls.insert(time, seq, sample);
            }
            return;
        }
        let reader = branch
            .readers
            .entry((event.consumer.clone(), String::new()))
            .or_default();
        if time < reader.seen {
            return;
        }
        let pace = reader
            .kafka
            .as_ref()
            .map_or_else(KafkaPace::default, |old| {
                KafkaPace::between(&old.offsets, sample, time - reader.seen)
            });
        reader.engine = "Kafka".into();
        reader.seen = time;
        reader.kafka = Some(Box::new(KafkaReaderState {
            offsets: sample.clone(),
            pace,
        }));
    }
}

impl Event {
    pub(super) fn normalize_kafka(
        &mut self,
        kind: EventKind,
        now: i64,
    ) -> Result<(), &'static str> {
        let invalid = "invalid Kafka offset sample";
        let Some(sample) = &mut self.kafka_offsets else {
            return Err(invalid);
        };
        let text_valid =
            |s: &str| s.len() <= 256 && s.trim() == s && !s.chars().any(char::is_control);
        if !matches!(kind, EventKind::KafkaTopic | EventKind::KafkaGroup)
            || self.format != "Kafka"
            || self.engine != "Kafka"
            || self.dataset != format!("kafka:{}", sample.topic)
            || sample.topic.is_empty()
            || sample.topic.len() > 249
            || matches!(sample.topic.as_str(), "." | "..")
            || !sample
                .topic
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'))
            || !text_valid(&sample.topic)
            || !text_valid(&sample.topic_id)
            || !text_valid(&sample.group_state)
            || self.reference.is_empty()
            || !self.instance.is_empty()
            || (kind == EventKind::KafkaTopic) != self.consumer.is_empty()
            || self
                .timestamp_ms
                .is_some_and(|t| t <= 0 || t > now + 30_000)
            || sample.partitions.is_empty()
            || sample.partitions.len() > 4096
            || sample.poll_interval_seconds > 3600
            || self.spark_batch.is_some()
            || self.split_progress.is_some()
            || self.run_started_ms.is_some()
            || self.observed_head
            || self.root
            || [
                &self.revision,
                &self.current,
                &self.next,
                &self.parent,
                &self.reference_type,
                &self.revision_type,
                &self.operation,
            ]
            .iter()
            .any(|s| !s.is_empty())
            || [
                self.records,
                self.bytes,
                self.files,
                self.committed_at_ms,
                self.processed_bytes,
                self.processed_records,
                self.duration_ms,
            ]
            .iter()
            .any(Option::is_some)
        {
            return Err(invalid);
        }
        let mut ids = BTreeSet::new();
        for p in &sample.partitions {
            if p.partition < 0
                || !ids.insert(p.partition)
                || [p.earliest, p.end, p.committed]
                    .iter()
                    .flatten()
                    .any(|n| *n < 0)
                || p.earliest.zip(p.end).is_some_and(|(a, b)| a > b)
                || !text_valid(&p.member_id)
                || !text_valid(&p.client_id)
                || (kind == EventKind::KafkaTopic
                    && (p.committed.is_some()
                        || !p.member_id.is_empty()
                        || !p.client_id.is_empty()))
            {
                return Err(invalid);
            }
        }
        if kind == EventKind::KafkaTopic
            && (!sample.group_state.is_empty() || sample.member_count.is_some())
        {
            return Err(invalid);
        }
        sample.partitions.sort_by_key(|p| p.partition);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample(committed: Option<i64>, end: i64) -> KafkaOffsets {
        KafkaOffsets {
            topic: "orders".into(),
            partitions: vec![KafkaPartition {
                partition: 0,
                earliest: Some(5),
                end: Some(end),
                committed,
                ..Default::default()
            }],
            ..Default::default()
        }
    }
    #[test]
    fn missing_offsets_resets_and_retention_are_explicit() {
        assert_eq!(sample(None, 10).lag(), None);
        assert_eq!(sample(Some(11), 10).lag(), None);
        assert_eq!(sample(Some(0), 10).partitions[0].retention_gap(), Some(5));
        let pace = KafkaPace::between(&sample(Some(5), 15), &sample(Some(10), 15), 1000);
        assert_eq!(pace.committed_per_second, Some(5.));
        assert_eq!(pace.catch_up_ms, Some(1000));
        assert_eq!(
            KafkaPace::between(&sample(Some(5), 15), &sample(Some(0), 15), 1000).lag_change,
            None
        );
    }
}
