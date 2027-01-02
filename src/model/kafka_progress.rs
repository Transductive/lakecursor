//! Resolve a group commit against one broker head. No changes to the stored
//! group sample: its original log end is still needed for commit pace.
use super::{Branch, KafkaPace, Reader};
use crate::protocol::{KafkaOffsets, KafkaPartition};
use std::borrow::Cow;

pub(crate) struct TopicView<'a> {
    pub seen: i64,
    pub head: &'a KafkaOffsets,
    pub stale: bool,
    now: i64,
}

pub(crate) struct GroupProgress<'a> {
    pub offsets: Cow<'a, KafkaOffsets>,
    pub lag: Option<i64>,
    pub stale: bool,
    pub pace: KafkaPace,
}

impl Branch {
    pub(crate) fn topic_view(&self, now: i64) -> Option<TopicView<'_>> {
        let (seen, head) = self.current_topic()?;
        Some(TopicView {
            seen,
            head,
            stale: head.is_stale(now, seen),
            now,
        })
    }
}

impl<'a> TopicView<'a> {
    pub fn includes(&self, r: &Reader) -> bool {
        r.kafka
            .as_ref()
            .is_some_and(|s| s.offsets.topic_id == self.head.topic_id)
    }

    pub fn group(&self, reader: &'a Reader) -> Option<GroupProgress<'a>> {
        if !self.includes(reader) {
            return None;
        }
        let state = reader.kafka.as_ref()?;
        let sample = &state.offsets;
        let stale = self.stale || sample.is_stale(self.now, reader.seen);
        let aligned = sample.partitions.len() == self.head.partitions.len()
            && sample
                .partitions
                .iter()
                .zip(&self.head.partitions)
                .all(|(a, b)| {
                    a.partition == b.partition && a.end == b.end && a.earliest == b.earliest
                });
        let offsets = if aligned {
            Cow::Borrowed(sample)
        } else {
            // Both vectors are normalized in partition order. Leave missing
            // assignments uncommitted so a subset cannot imply zero lag.
            let mut resolved = KafkaOffsets {
                partitions: Vec::with_capacity(self.head.partitions.len()),
                topic: sample.topic.clone(),
                topic_id: sample.topic_id.clone(),
                member_count: sample.member_count,
                group_state: sample.group_state.clone(),
                poll_interval_seconds: sample.poll_interval_seconds,
            };
            for bound in &self.head.partitions {
                let mut cursor = sample
                    .partitions
                    .binary_search_by_key(&bound.partition, |p| p.partition)
                    .map(|i| sample.partitions[i].clone())
                    .unwrap_or_else(|_| KafkaPartition {
                        partition: bound.partition,
                        ..Default::default()
                    });
                cursor.earliest = bound.earliest;
                cursor.end = bound.end;
                resolved.partitions.push(cursor);
            }
            Cow::Owned(resolved)
        };
        let lag = if stale { None } else { offsets.lag() };
        let mut pace = state.pace.clone();
        if !aligned {
            pace.catch_up_ms = None;
            pace.lag_change = None;
        }
        Some(GroupProgress {
            offsets,
            lag,
            stale,
            pace,
        })
    }
}
