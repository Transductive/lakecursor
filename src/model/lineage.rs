use super::{Dataset, Lag, OBSERVE, Reader, UPDATE};
use crate::protocol::Event;

impl Dataset {
    // Avoid a second ancestry walk when both positions match.
    pub fn reader_lag(
        &self,
        head: &str,
        reader: &Reader,
        include_checkpoint: bool,
    ) -> (Lag, Option<Lag>) {
        let position = reader.position();
        let processing = self.lag(head, position);
        let durable = if !include_checkpoint || reader.checkpoint.is_empty() {
            None
        } else if reader.checkpoint == position {
            Some(processing)
        } else {
            Some(self.lag(head, &reader.checkpoint))
        };
        (processing, durable)
    }

    // Walk only the reported ancestry. Missing edges cannot prove divergence.
    pub fn lag(&self, head: &str, position: &str) -> Lag {
        if head.is_empty() || position.is_empty() {
            return Lag::default();
        }
        let mut id = head;
        let mut counts = [Some(0_i64); 3];
        for depth in 0..=self.revisions.len() {
            if id == position {
                let time = |id: &str| self.revisions.get(id)?.timestamp;
                let milliseconds = if depth == 0 {
                    Some(0)
                } else {
                    time(head)
                        .zip(time(position))
                        .map(|(h, c)| h - c)
                        .filter(|v| *v >= 0)
                };
                return Lag {
                    revisions: Some(depth as u64),
                    milliseconds,
                    records: counts[0],
                    bytes: counts[1],
                    files: counts[2],
                    diverged: false,
                    history_evicted: false,
                };
            }
            let Some(node) = self.revisions.get(id) else {
                break;
            };
            if node.evicted {
                return Lag {
                    history_evicted: true,
                    ..Lag::default()
                };
            }
            if node.root {
                return Lag {
                    diverged: self.revisions.contains_key(position),
                    ..Lag::default()
                };
            }
            if node.parent.is_empty() {
                break;
            }
            match node.operation.as_str() {
                "replace" => {} // physical rewrite, zero appended data
                "delete" | "overwrite" => counts = [None; 3],
                _ => {
                    for (sum, n) in counts.iter_mut().zip(node.counts) {
                        *sum = sum.zip(n).and_then(|(a, b)| a.checked_add(b));
                    }
                }
            }
            id = &node.parent;
        }
        Lag::default()
    }

    pub(super) fn check(&self, e: &Event) -> Result<(), &'static str> {
        if !self.format.is_empty() && !e.format.is_empty() && self.format != e.format {
            return Err("dataset format conflicts with previous reports");
        }
        if let Some(reference) = self.refs.get(&e.reference)
            && reference.updated > 0
        {
            if e.observed_head && reference.tag {
                return Err("commits cannot advance a tag");
            }
            if e.kind == UPDATE
                && !e.reference_type.is_empty()
                && reference.tag != (e.reference_type == "tag")
            {
                return Err("reference type conflicts with previous reports");
            }
        }
        if e.kind != OBSERVE {
            return Ok(());
        }
        if let Some(old) = self.revisions.get(&e.revision) {
            if let (Some(old), Some(new)) = (&old.materialization, &e.table_materialization)
                && (old.cluster != new.cluster
                    || old.topic_id != new.topic_id
                    || old.topic != new.topic
                    || old.commit_id != new.commit_id
                    || (!old.partitions.is_empty() && old.partitions != new.partitions))
            {
                return Err("conflicting materialization evidence");
            }
            if !old.operation.is_empty() && !e.operation.is_empty() && old.operation != e.operation
            {
                return Err("conflicting revision operation");
            }
            if old
                .timestamp
                .zip(e.committed_at_ms)
                .is_some_and(|(a, b)| a != b)
            {
                return Err("conflicting commit time");
            }
            if !old.kind.is_empty() && !e.revision_type.is_empty() && old.kind != e.revision_type {
                return Err("conflicting revision type");
            }
            if (!old.parent.is_empty()
                && (e.root || (!e.parent.is_empty() && old.parent != e.parent)))
                || (old.root && !e.parent.is_empty())
            {
                return Err("conflicting revision parent");
            }
            if old
                .counts
                .iter()
                .zip([e.records, e.bytes, e.files])
                .any(|(a, b)| a.zip(b).is_some_and(|(a, b)| a != b))
            {
                return Err("conflicting revision counts");
            }
        }
        // A new leaf cannot form a cycle unless an earlier node already points to it.
        if self.revisions.contains_key(&e.revision) {
            let mut parent = &e.parent;
            while !parent.is_empty() {
                if *parent == e.revision {
                    return Err("revision cycle");
                }
                let Some(p) = self.revisions.get(parent) else {
                    break;
                };
                parent = &p.parent;
            }
        }
        Ok(())
    }
}
