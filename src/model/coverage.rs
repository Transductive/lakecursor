//! A poll is covered only when every selected partition has a valid
//! committed next offset at least as large as that poll's exclusive end.
use super::{
    GroupProgress,
    polls::{Boundary, Poll},
};
use crate::protocol::KafkaPartition;

pub(crate) struct Window<'a> {
    pub samples: Vec<Sample<'a>>,
    partition: Option<i32>,
}

pub(crate) struct Sample<'a> {
    pub id: String,
    pub seq: i64,
    pub time: i64,
    pub bounds: &'a [Boundary],
}

pub(crate) enum Coverage<'a> {
    Covered(&'a str),
    BeforeWindow,
    Unavailable,
}

pub(crate) struct Position<'a> {
    pub coverage: Coverage<'a>,
    pub cursors: &'a [KafkaPartition],
    pub lag: Option<i64>,
}

fn select<T>(parts: &[T], partition: Option<i32>, key: impl Fn(&T) -> i32) -> &[T] {
    match partition {
        None => parts,
        Some(id) => parts
            .binary_search_by_key(&id, key)
            .map_or(&[], |i| &parts[i..=i]),
    }
}

fn continuous(older: &[Boundary], newer: &[Boundary]) -> bool {
    older.len() == newer.len()
        && older.iter().zip(newer).all(|(a, b)| {
            a.partition == b.partition && a.end.zip(b.end).is_some_and(|(start, end)| start <= end)
        })
}

impl<'a> Window<'a> {
    // Polls are newest first. Never infer continuity across a missing
    // partition, unknown end, truncation or change to the partition set.
    pub fn new(
        polls: impl Iterator<Item = &'a Poll>,
        partition: Option<i32>,
        limit: usize,
    ) -> Self {
        let mut samples = Vec::<Sample>::new();
        for poll in polls.take(limit) {
            let bounds = select(&poll.parts, partition, |b| b.partition);
            if bounds.is_empty()
                || samples
                    .last()
                    .is_some_and(|n| !continuous(bounds, n.bounds))
            {
                break;
            }
            samples.push(Sample {
                id: poll.id(),
                seq: poll.seq,
                time: poll.time,
                bounds,
            });
        }
        Self { samples, partition }
    }

    pub fn position<'b>(&'b self, group: &'b GroupProgress<'_>) -> Position<'b> {
        let cursors = select(&group.offsets.partitions, self.partition, |p| p.partition);
        let lag = if group.stale {
            None
        } else if self.partition.is_some() {
            cursors.first().and_then(KafkaPartition::lag)
        } else {
            group.lag
        };
        let valid = lag.is_some()
            && self.samples.first().is_some_and(|head| {
                head.bounds.len() == cursors.len()
                    && head.bounds.iter().zip(cursors).all(|(p, c)| {
                        p.partition == c.partition
                            && c.committed.zip(p.end).is_some_and(|(commit, end)| {
                                commit <= end && p.earliest.is_none_or(|start| commit >= start)
                            })
                    })
            });
        let coverage = if !valid {
            Coverage::Unavailable
        } else {
            // The continuity check above guarantees a monotone vector, so
            // find the first covered sample without scanning every poll per group.
            let index = self.samples.partition_point(|s| {
                s.bounds
                    .iter()
                    .zip(cursors)
                    .any(|(p, c)| p.end > c.committed)
            });
            self.samples
                .get(index)
                .map_or(Coverage::BeforeWindow, |s| Coverage::Covered(&s.id))
        };
        Position {
            coverage,
            cursors,
            lag,
        }
    }
}
