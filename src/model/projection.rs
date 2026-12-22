use super::{CHECKPOINT, EXPIRE, MINUTE, Model, OBSERVE, PROCESSED, PROGRESS, UPDATE};
use crate::protocol::Event;

fn completion_order(id: &str, fallback: i64) -> i64 {
    // A Hudi completion instant sorts chronologically but need not be in UTC.
    if id.len() == 17 && id.bytes().all(|b| b.is_ascii_digit()) {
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
        self.last_sequence = self.last_sequence.max(seq);
        let t = e.timestamp_ms.unwrap_or(received);
        e.timestamp_ms = Some(t);
        let d = self.datasets.entry(e.dataset.clone()).or_default();
        if !e.format.is_empty() {
            if d.format.is_empty()
                && e.format.eq_ignore_ascii_case("hudi")
                && !d.timeline.is_empty()
            {
                // A custom reporter may identify the table format after the first observations.
                d.timeline = std::mem::take(&mut d.timeline)
                    .into_iter()
                    .map(|(t, order, id)| (completion_order(&id, t), order, id))
                    .collect();
            }
            d.format.clone_from(&e.format);
        }
        if e.kind == EXPIRE {
            let rev = d.revisions.entry(e.revision.clone()).or_default();
            rev.expired = true;
            rev.last_received = received;
            rev.last_seq = seq;
        }
        let mut discovered = false;
        if e.kind == OBSERVE {
            if !e.parent.is_empty()
                && d.revisions
                    .get(&e.revision)
                    .is_none_or(|r| r.parent.is_empty())
            {
                d.revisions.entry(e.parent.clone()).or_default().children += 1;
            }
            let order = |t| {
                if d.format.eq_ignore_ascii_case("hudi") {
                    completion_order(&e.revision, t)
                } else {
                    t
                }
            };
            let rev = d.revisions.entry(e.revision.clone()).or_default();
            rev.last_received = received;
            rev.last_seq = seq;
            rev.evicted = false;
            if let Some(previous) = rev.timestamp.or(rev.observed) {
                d.timeline
                    .remove(&(order(previous), rev.ordinal, e.revision.clone()));
            } else {
                discovered = true;
                rev.ordinal = d.next_ordinal;
                d.next_ordinal += 1;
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
            d.timeline.insert((
                order(rev.timestamp.or(rev.observed).unwrap_or(t)),
                rev.ordinal,
                e.revision.clone(),
            ));
            for (x, n) in rev.counts.iter_mut().zip([e.records, e.bytes, e.files]) {
                *x = x.or(n);
            }
        }
        let b = d.refs.entry(e.reference.clone()).or_default();
        // Delayed observations can fill metadata gaps without moving the head.
        let reader_event = matches!(e.kind.as_str(), PROGRESS | PROCESSED | CHECKPOINT);
        let key = (e.consumer.clone(), e.instance.clone());
        let active = e.consumer.is_empty()
            || (!reader_event && e.run_started_ms.is_none())
            || b.readers
                .entry(key.clone())
                .or_default()
                .accept_run(e.run_started_ms, t);
        if active && (e.kind == UPDATE || e.observed_head) && t >= b.updated {
            for reader in b.readers.values_mut() {
                if reader.position() == e.revision {
                    reader.behind_since = 0;
                } else if reader.behind_since == 0 {
                    reader.behind_since = t;
                }
            }
            if !e.reference_type.is_empty() {
                b.tag = e.reference_type == "tag";
            }
            b.head.clone_from(&e.revision);
            b.updated = t;
        }
        let mut processing = false;
        if active && reader_event && !e.consumer.is_empty() {
            let r = b.readers.get_mut(&key).expect("active reader");
            if t >= r.seen && !e.engine.is_empty() {
                r.engine.clone_from(&e.engine);
            }
            r.seen = r.seen.max(t);
            if e.kind == PROGRESS && t >= r.progress && t >= r.position_ms() {
                r.spark_batch.clone_from(&e.spark_batch);
                r.split_progress.clone_from(&e.split_progress);
                r.progress = t;
                r.current.clone_from(&e.current);
                r.next.clone_from(&e.next);
            }
            processing = e.kind == PROCESSED || (e.kind == CHECKPOINT && r.processed.is_empty());
            if processing {
                r.work.record(&e, received);
            }
            // Checkpoint-only readers use their durable position for processing lag.
            // After the first explicit completion the two clocks are independent.
            let previous_time = if e.kind == PROCESSED {
                r.processed_at
            } else {
                r.completed
            };
            if processing && t >= previous_time {
                let previous = r.position().to_owned();
                if !previous.is_empty() && previous != e.revision {
                    let ancestor = |child: &str, parent: &str| {
                        let mut id = child;
                        while !id.is_empty() {
                            if id == parent {
                                return true;
                            }
                            let Some(node) = d.revisions.get(id) else {
                                break;
                            };
                            id = &node.parent;
                        }
                        false
                    };
                    if !ancestor(&e.revision, &previous) {
                        r.work.reset_window();
                        if ancestor(&previous, &e.revision) {
                            if r.replay_until.is_empty() {
                                r.replay_until.clone_from(&previous);
                            }
                        } else {
                            r.replay_until.clear();
                        }
                    }
                    if !r.replay_until.is_empty() && ancestor(&e.revision, &r.replay_until) {
                        r.replay_until.clear();
                    }
                }
                r.work.sample(t, &e, &b.head);
                if previous != e.revision {
                    r.behind_since = if b.head.is_empty() || b.head == e.revision {
                        0
                    } else {
                        t.max(if r.behind_since > 0 {
                            r.behind_since
                        } else {
                            b.updated
                        })
                    };
                }
                if e.kind == PROCESSED {
                    r.processed.clone_from(&e.revision);
                    r.processed_at = t;
                }
                if t >= r.progress {
                    r.spark_batch.clone_from(&e.spark_batch);
                    r.split_progress.clone_from(&e.split_progress);
                    r.current.clear();
                    r.next.clear();
                }
            }
            if e.kind == CHECKPOINT && t >= r.completed {
                r.completed = t;
                r.checkpoint.clone_from(&e.revision);
            }
            // A stable reader name can move to a different engine.
            if r.engine == "Spark" {
                r.split_progress = None;
            } else {
                r.spark_batch = None;
            }
        }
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
        if (discovered || e.kind == CHECKPOINT) && t / MINUTE >= cutoff {
            self.minutes.entry(t / MINUTE).or_default()[usize::from(e.kind == CHECKPOINT)] += 1;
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
