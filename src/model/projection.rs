use super::{Branch, Dataset, EventKind, MINUTE, Model, Reader, Revision};
use crate::protocol::Event;
use std::collections::HashMap;

fn revision_order(format: &str, id: &str, fallback: i64) -> i64 {
    if format.eq_ignore_ascii_case("delta lake") {
        return id.parse().unwrap_or(fallback);
    }
    // A Hudi completion instant sorts chronologically but need not be in UTC.
    if format.eq_ignore_ascii_case("hudi")
        && id.len() == 17
        && id.bytes().all(|b| b.is_ascii_digit())
    {
        return id.parse().unwrap_or(fallback);
    }
    fallback
}

impl Model {
    pub fn check(&self, e: &Event) -> Result<(), &'static str> {
        if let Some(d) = self.datasets.get(&e.dataset) {
            d.check(e)?;
        }
        Ok(())
    }
    pub fn apply(&mut self, e: Event, received: i64) {
        self.apply_at(e, received, 0);
    }
    pub(crate) fn apply_at(&mut self, mut e: Event, received: i64, seq: i64) {
        let Some(kind) = EventKind::parse(&e.kind) else {
            return;
        };
        self.last_sequence = self.last_sequence.max(seq);
        let t = e.timestamp_ms.unwrap_or(received);
        e.timestamp_ms = Some(t);
        let d = self.datasets.entry(e.dataset.clone()).or_default();
        if matches!(kind, EventKind::KafkaTopic | EventKind::KafkaGroup) {
            d.apply_kafka(&e, t, seq);
            self.recent.push_front(e);
            self.recent.truncate(100);
            return;
        }
        let discovered = d.apply_metadata(&e, kind, t, received, seq);
        let b = d.refs.entry(e.reference.clone()).or_default();
        // Delayed observations can fill metadata gaps without moving the head.
        let reader_event = kind.is_reader();
        let key = (e.consumer.clone(), e.instance.clone());
        let active = e.consumer.is_empty()
            || (!reader_event && e.run_started_ms.is_none())
            || b.readers
                .entry(key.clone())
                .or_default()
                .accept_run(e.run_started_ms, t);
        if active && (kind == EventKind::ReferenceUpdated || e.observed_head) && t >= b.updated {
            b.observe_head(&e, t);
        }
        let processing = if active && reader_event && !e.consumer.is_empty() {
            let context = ReferenceContext {
                head: &b.head,
                updated: b.updated,
                revisions: &d.revisions,
                received,
            };
            b.readers
                .get_mut(&key)
                .expect("active reader")
                .apply_report(&e, kind, t, &context)
        } else {
            false
        };
        let cutoff = received / MINUTE - 1440;
        if processing && t / MINUTE >= cutoff {
            *self.processed_minutes.entry(t / MINUTE).or_default() += 1;
            while self
                .processed_minutes
                .first_key_value()
                .is_some_and(|(m, _)| *m < cutoff)
            {
                self.processed_minutes.pop_first();
            }
        }
        if (discovered || kind == EventKind::ReaderCheckpoint) && t / MINUTE >= cutoff {
            self.minutes.entry(t / MINUTE).or_default()
                [usize::from(kind == EventKind::ReaderCheckpoint)] += 1;
        }
        while self
            .minutes
            .first_key_value()
            .is_some_and(|(m, _)| *m < cutoff)
        {
            self.minutes.pop_first();
        }
        self.recent.push_front(e);
        self.recent.truncate(100);
    }
}

impl Dataset {
    fn apply_metadata(
        &mut self,
        e: &Event,
        kind: EventKind,
        t: i64,
        received: i64,
        seq: i64,
    ) -> bool {
        if !e.format.is_empty() {
            if self.format.is_empty()
                && (e.format.eq_ignore_ascii_case("hudi")
                    || e.format.eq_ignore_ascii_case("delta lake"))
                && !self.timeline.is_empty()
            {
                // A custom reporter may identify the table format after the first observations.
                self.timeline = std::mem::take(&mut self.timeline)
                    .into_iter()
                    .map(|(t, order, id)| (revision_order(&e.format, &id, t), order, id))
                    .collect();
            }
            self.format.clone_from(&e.format);
        }
        if kind == EventKind::RevisionExpired {
            let rev = self.revisions.entry(e.revision.clone()).or_default();
            rev.expired = true;
            rev.last_received = received;
            rev.last_seq = seq;
        }
        let mut discovered = false;
        if kind == EventKind::RevisionObserved {
            if !e.parent.is_empty()
                && self
                    .revisions
                    .get(&e.revision)
                    .is_none_or(|r| r.parent.is_empty())
            {
                self.revisions.entry(e.parent.clone()).or_default().children += 1;
            }
            let order = |t| revision_order(&self.format, &e.revision, t);
            let rev = self.revisions.entry(e.revision.clone()).or_default();
            rev.last_received = received;
            rev.last_seq = seq;
            rev.evicted = false;
            if let Some(materialization) = &e.table_materialization
                && (rev.materialization.is_none() || !materialization.partitions.is_empty())
            {
                rev.materialization = Some(Box::new(materialization.clone()));
            }
            if let Some(previous) = rev.timestamp.or(rev.observed) {
                self.timeline
                    .remove(&(order(previous), rev.ordinal, e.revision.clone()));
            } else {
                discovered = true;
                rev.ordinal = self.next_ordinal;
                self.next_ordinal += 1;
            }
            rev.observed = Some(rev.observed.map_or(t, |old| old.min(t)));
            if !e.revision_type.is_empty() {
                rev.kind.clone_from(&e.revision_type);
            }
            if !e.parent.is_empty() {
                rev.parent.clone_from(&e.parent);
            }
            rev.root |= e.root;
            if !e.operation.is_empty() {
                rev.operation.clone_from(&e.operation);
            }
            if let Some(time) = e.committed_at_ms {
                rev.timestamp = Some(time);
            }
            self.timeline.insert((
                order(rev.timestamp.or(rev.observed).unwrap_or(t)),
                rev.ordinal,
                e.revision.clone(),
            ));
            for (x, n) in rev.counts.iter_mut().zip([e.records, e.bytes, e.files]) {
                *x = x.or(n);
            }
        }
        discovered
    }
}

impl Branch {
    fn observe_head(&mut self, e: &Event, t: i64) {
        for reader in self.readers.values_mut() {
            if reader.position() == e.revision {
                reader.behind_since = 0;
            } else if reader.behind_since == 0 {
                reader.behind_since = t;
            }
        }
        if !e.reference_type.is_empty() {
            self.tag = e.reference_type == "tag";
        }
        self.head.clone_from(&e.revision);
        self.updated = t;
    }
}

struct ReferenceContext<'a> {
    head: &'a str,
    updated: i64,
    revisions: &'a HashMap<String, Revision>,
    received: i64,
}

impl ReferenceContext<'_> {
    fn is_ancestor(&self, child: &str, parent: &str) -> bool {
        let mut id = child;
        for _ in 0..=self.revisions.len() {
            if id.is_empty() {
                break;
            }
            if id == parent {
                return true;
            }
            let Some(node) = self.revisions.get(id) else {
                break;
            };
            id = &node.parent;
        }
        false
    }
}

impl Reader {
    fn apply_report(
        &mut self,
        e: &Event,
        kind: EventKind,
        t: i64,
        context: &ReferenceContext<'_>,
    ) -> bool {
        if t >= self.seen && !e.engine.is_empty() {
            self.engine.clone_from(&e.engine);
        }
        self.seen = self.seen.max(t);
        if kind == EventKind::ReaderProgress && t >= self.progress && t >= self.position_ms() {
            self.spark_batch.clone_from(&e.spark_batch);
            self.split_progress.clone_from(&e.split_progress);
            self.progress = t;
            self.current.clone_from(&e.current);
            self.next.clone_from(&e.next);
        }
        let processing = kind == EventKind::ReaderProcessed
            || (kind == EventKind::ReaderCheckpoint && self.processed.is_empty());
        if processing {
            self.work.record(e, context.received);
        }
        // Checkpoint-only readers use their durable position for processing lag.
        // After the first explicit completion the two clocks are independent.
        let previous_time = if kind == EventKind::ReaderProcessed {
            self.processed_at
        } else {
            self.completed
        };
        if processing && t >= previous_time {
            let previous = self.position().to_owned();
            if !previous.is_empty() && previous != e.revision {
                if !context.is_ancestor(&e.revision, &previous) {
                    self.work.reset_window();
                    if context.is_ancestor(&previous, &e.revision) {
                        if self.replay_until.is_empty() {
                            self.replay_until.clone_from(&previous);
                        }
                    } else {
                        self.replay_until.clear();
                    }
                }
                if !self.replay_until.is_empty()
                    && context.is_ancestor(&e.revision, &self.replay_until)
                {
                    self.replay_until.clear();
                }
            }
            self.work.sample(t, e, context.head);
            if previous != e.revision {
                self.behind_since = if context.head.is_empty() || context.head == e.revision {
                    0
                } else {
                    t.max(if self.behind_since > 0 {
                        self.behind_since
                    } else {
                        context.updated
                    })
                };
            }
            if kind == EventKind::ReaderProcessed {
                self.processed.clone_from(&e.revision);
                self.processed_at = t;
            }
            if t >= self.progress {
                self.spark_batch.clone_from(&e.spark_batch);
                self.split_progress.clone_from(&e.split_progress);
                self.current.clear();
                self.next.clear();
            }
        }
        if kind == EventKind::ReaderCheckpoint && t >= self.completed {
            self.completed = t;
            self.checkpoint.clone_from(&e.revision);
        }
        // A stable reader name can move to a different engine.
        if self.engine == "Spark" {
            self.split_progress = None;
        } else {
            self.spark_batch = None;
        }
        processing
    }
}
