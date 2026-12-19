use crate::protocol::Event;
use serde::Serialize;
use std::collections::{BTreeMap, HashMap, VecDeque};

pub const COMMIT: &str = "revision.committed";
pub const OBSERVE: &str = "revision.observed";
pub const UPDATE: &str = "reference.updated";
pub const PROGRESS: &str = "consumer.progress";
pub const CHECKPOINT: &str = "consumer.checkpoint";
pub const HEARTBEAT: &str = "heartbeat";
pub const STALE_MS: i64 = 120_000;
pub const MINUTE: i64 = 60_000;

impl Event {
    pub fn normalize(&mut self, now: i64) -> Result<(), &'static str> {
        if self.reference.is_empty() {
            self.reference = "main".into();
        }
        for s in [
            &self.event_id,
            &self.dataset,
            &self.reference,
            &self.format,
            &self.producer,
            &self.consumer,
            &self.instance,
            &self.engine,
            &self.revision,
            &self.parent,
            &self.current,
            &self.next,
        ] {
            if s.len() > 256 || s.trim() != s || s.chars().any(char::is_control) {
                return Err(
                    "identifiers must be trimmed and at most 256 bytes without control characters",
                );
            }
        }
        if self.event_id.is_empty() || self.dataset.is_empty() {
            return Err("event_id and dataset are required");
        }
        if self
            .timestamp_ms
            .is_some_and(|t| t <= 0 || t > now + 30_000)
        {
            return Err("invalid timestamp_ms or clock more than 30s ahead");
        }
        let producer = !self.producer.is_empty();
        let consumer = !self.consumer.is_empty();
        if producer && consumer || (!consumer && !self.instance.is_empty()) {
            return Err("provide one reporter, instance belongs to a consumer");
        }
        if !matches!(self.kind.as_str(), COMMIT | OBSERVE)
            && (self.root
                || !self.parent.is_empty()
                || self.records.is_some()
                || self.bytes.is_some()
                || self.files.is_some())
        {
            return Err("lineage and counts belong to revision events");
        }
        if self.kind != PROGRESS && (!self.current.is_empty() || !self.next.is_empty()) {
            return Err("current and next belong to consumer.progress");
        }
        if [self.records, self.bytes, self.files]
            .into_iter()
            .flatten()
            .any(|n| n < 0)
        {
            return Err("counts cannot be negative");
        }
        match self.kind.as_str() {
            COMMIT | OBSERVE => {
                if self.revision.is_empty() || consumer || (self.kind == COMMIT && !producer) {
                    return Err("revision required, commits also require producer");
                }
                if self.parent == self.revision || (self.root && !self.parent.is_empty()) {
                    return Err("invalid revision parent");
                }
            }
            UPDATE if !consumer && !self.revision.is_empty() => (),
            CHECKPOINT if consumer && !self.revision.is_empty() => (),
            PROGRESS if consumer && !self.current.is_empty() && self.revision.is_empty() => (),
            HEARTBEAT if (producer || consumer) && self.revision.is_empty() => (),
            _ => return Err("unsupported event type or missing/invalid reporter or position"),
        }
        Ok(())
    }
}

#[derive(Default)]
pub struct Model {
    pub datasets: BTreeMap<String, Dataset>,
    pub recent: VecDeque<Event>,
    pub minutes: BTreeMap<i64, [u64; 2]>,
}
#[derive(Default)]
pub struct Dataset {
    pub format: String,
    pub revisions: HashMap<String, Revision>,
    pub refs: BTreeMap<String, Branch>,
}
#[derive(Default)]
pub struct Branch {
    pub head: String,
    pub updated: i64,
    pub readers: BTreeMap<(String, String), Reader>,
    pub writers: BTreeMap<String, i64>,
}
#[derive(Default)]
pub struct Reader {
    pub engine: String,
    pub seen: i64,
    pub checkpoint: String,
    pub completed: i64,
    pub behind_since: i64,
    pub current: String,
    pub next: String,
    pub progress: i64,
}
#[derive(Default)]
pub struct Revision {
    parent: String,
    root: bool,
    timestamp: Option<i64>,
    counts: [Option<i64>; 3],
}
#[derive(Debug, Default, Serialize, PartialEq, Eq)]
pub struct Lag {
    pub revisions: Option<u64>,
    pub milliseconds: Option<i64>,
    pub records: Option<i64>,
    pub bytes: Option<i64>,
    pub files: Option<i64>,
    pub diverged: bool,
}
impl Dataset {
    // Walk only the reported ancestry. Missing edges cannot prove divergence.
    pub fn lag(&self, head: &str, checkpoint: &str) -> Lag {
        if head.is_empty() || checkpoint.is_empty() {
            return Lag::default();
        }
        let mut id = head;
        let mut counts = [Some(0_i64); 3];
        for depth in 0..=self.revisions.len() {
            if id == checkpoint {
                let time = |id: &str| self.revisions.get(id)?.timestamp;
                let milliseconds = if depth == 0 {
                    Some(0)
                } else {
                    time(head)
                        .zip(time(checkpoint))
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
                };
            }
            let Some(node) = self.revisions.get(id) else {
                break;
            };
            if node.root {
                return Lag {
                    diverged: self.revisions.contains_key(checkpoint),
                    ..Lag::default()
                };
            }
            if node.parent.is_empty() {
                break;
            }
            for (sum, n) in counts.iter_mut().zip(node.counts) {
                *sum = sum.zip(n).and_then(|(a, b)| a.checked_add(b));
            }
            id = &node.parent;
        }
        Lag::default()
    }

    fn check(&self, e: &Event) -> Result<(), &'static str> {
        if !self.format.is_empty() && !e.format.is_empty() && self.format != e.format {
            return Err("dataset format conflicts with previous reports");
        }
        if !matches!(e.kind.as_str(), COMMIT | OBSERVE) {
            return Ok(());
        }
        if let Some(old) = self.revisions.get(&e.revision) {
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
impl Model {
    pub fn check(&self, e: &Event) -> Result<(), &'static str> {
        if let Some(d) = self.datasets.get(&e.dataset) {
            d.check(e)?;
        }
        Ok(())
    }
    pub fn apply(&mut self, mut e: Event, received: i64) {
        let t = e.timestamp_ms.unwrap_or(received);
        e.timestamp_ms = Some(t);
        let d = self.datasets.entry(e.dataset.clone()).or_default();
        if !e.format.is_empty() {
            d.format.clone_from(&e.format);
        }
        if matches!(e.kind.as_str(), COMMIT | OBSERVE) {
            if !e.parent.is_empty() {
                d.revisions.entry(e.parent.clone()).or_default();
            }
            let rev = d.revisions.entry(e.revision.clone()).or_default();
            if !e.parent.is_empty() {
                rev.parent.clone_from(&e.parent);
            }
            rev.root |= e.root;
            if e.kind == COMMIT {
                rev.timestamp = Some(rev.timestamp.map_or(t, |old| old.min(t)));
            }
            for (x, n) in rev.counts.iter_mut().zip([e.records, e.bytes, e.files]) {
                *x = x.or(n);
            }
        }
        let b = d.refs.entry(e.reference.clone()).or_default();
        if matches!(e.kind.as_str(), COMMIT | UPDATE) && t >= b.updated {
            for reader in b.readers.values_mut() {
                if reader.checkpoint == e.revision {
                    reader.behind_since = 0;
                } else if reader.behind_since == 0 {
                    reader.behind_since = t;
                }
            }
            b.head.clone_from(&e.revision);
            b.updated = t;
        }
        if !e.producer.is_empty() {
            let w = b.writers.entry(e.producer.clone()).or_default();
            *w = (*w).max(t);
        }
        if !e.consumer.is_empty() {
            let r = b
                .readers
                .entry((e.consumer.clone(), e.instance.clone()))
                .or_default();
            if t >= r.seen && !e.engine.is_empty() {
                r.engine.clone_from(&e.engine);
            }
            r.seen = r.seen.max(t);
            if e.kind == PROGRESS && t >= r.progress && t >= r.completed {
                r.progress = t;
                r.current.clone_from(&e.current);
                r.next.clone_from(&e.next);
            }
            if e.kind == CHECKPOINT && t >= r.completed {
                if r.checkpoint != e.revision {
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
                r.completed = t;
                r.checkpoint.clone_from(&e.revision);
                if t >= r.progress {
                    r.current.clear();
                    r.next.clear();
                }
            }
        }
        let cutoff = received / MINUTE - 1440;
        if matches!(e.kind.as_str(), COMMIT | CHECKPOINT) && t / MINUTE >= cutoff {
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
