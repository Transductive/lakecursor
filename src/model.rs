use crate::protocol::Event;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet, HashMap, VecDeque};

pub const COMMIT: &str = "revision.committed";
pub const OBSERVE: &str = "revision.observed";
pub const EXPIRE: &str = "revision.expired";
pub const UPDATE: &str = "reference.updated";
pub const PROGRESS: &str = "consumer.progress";
pub const PROCESSED: &str = "consumer.processed";
pub const CHECKPOINT: &str = "consumer.checkpoint";
pub const HEARTBEAT: &str = "heartbeat";
pub const STALE_MS: i64 = 120_000;
pub const MINUTE: i64 = 60_000;

impl Event {
    // Original v1 protobuf senders omitted the scalar at position zero.
    pub(crate) fn restore_proto_defaults(&mut self) {
        if self.kind == PROGRESS
            && !self.format.eq_ignore_ascii_case("hudi")
            && let Some(batch) = &mut self.spark_batch
        {
            batch.file_position.get_or_insert(0);
        }
    }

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
            &self.revision_type,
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
        if !self.reference_type.is_empty()
            && (self.kind != UPDATE || !matches!(self.reference_type.as_str(), "branch" | "tag"))
        {
            return Err("reference_type must be branch or tag on reference.updated");
        }
        if !self.revision_type.is_empty() && !matches!(self.kind.as_str(), COMMIT | OBSERVE) {
            return Err("revision_type belongs to a revision event");
        }
        if self.observed_head && self.kind != OBSERVE {
            return Err("observed_head belongs to revision.observed");
        }
        if self
            .committed_at_ms
            .is_some_and(|ms| self.kind != OBSERVE || ms <= 0 || ms > now + 30_000)
        {
            return Err("invalid observation commit time");
        }
        if !self.operation.is_empty()
            && (!matches!(self.kind.as_str(), OBSERVE | COMMIT)
                || !matches!(
                    self.operation.as_str(),
                    "append" | "replace" | "delete" | "overwrite"
                ))
        {
            return Err("invalid revision operation");
        }
        if [
            self.processed_bytes,
            self.processed_records,
            self.duration_ms,
        ]
        .into_iter()
        .flatten()
        .any(|n| !matches!(self.kind.as_str(), PROCESSED | CHECKPOINT) || n < 0)
        {
            return Err(
                "measured work must be nonnegative and belongs to a processing completion or checkpoint",
            );
        }
        let producer = !self.producer.is_empty();
        let consumer = !self.consumer.is_empty();
        if self.run_started_ms.is_some_and(|start| {
            !consumer
                || !matches!(
                    self.kind.as_str(),
                    OBSERVE | PROGRESS | PROCESSED | CHECKPOINT
                )
                || start <= 0
                || start > self.timestamp_ms.unwrap_or(now)
        }) {
            return Err("run_started_ms requires a reader report at or after the run start");
        }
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
        if let Some(p) = &self.spark_batch {
            let matches_position =
                match (self.format.eq_ignore_ascii_case("hudi"), self.kind.as_str()) {
                    (true, PROCESSED) => {
                        p.revision == self.revision
                            && p.file_position.is_none()
                            && p.added_files.is_none()
                    }
                    (false, PROGRESS) => {
                        p.revision == self.current
                            && p.file_position.is_some_and(|pos| {
                                pos >= 0 && p.added_files.is_none_or(|n| pos < n)
                            })
                    }
                    (false, PROCESSED) => {
                        p.revision == self.revision
                            && p.added_files == p.file_position
                            && p.file_position.is_some_and(|pos| pos > 0)
                    }
                    _ => false,
                };
            if self.engine != "Spark"
                || self.split_progress.is_some()
                || !matches_position
                || p.batch_id < 0
                || [p.input_rows, p.duration_ms]
                    .into_iter()
                    .flatten()
                    .any(|n| n < 0)
                || [p.input_rows_per_second, p.processed_rows_per_second]
                    .into_iter()
                    .flatten()
                    .any(|n| !n.is_finite() || n < 0.0)
            {
                return Err("invalid Spark batch or source offset");
            }
        }
        if let Some(p) = &self.split_progress {
            let valid = match self.kind.as_str() {
                PROCESSED => p.revision == self.revision && p.finished == p.total,
                PROGRESS => p.revision == self.current && p.finished < p.total,
                _ => false,
            };
            let mut ids = BTreeSet::new();
            if self.engine == "Spark"
                || !valid
                || p.workers.len() > 1024
                || p.workers.iter().any(|w| {
                    !ids.insert(w.subtask)
                        || w.current.is_empty() != (w.split == 0)
                        || w.last_finished.is_empty() != (w.last_split == 0)
                        || (w.current == p.revision && w.split > p.total)
                        || (w.last_finished == p.revision && w.last_split > p.total)
                        || [&w.current, &w.last_finished].iter().any(|v| {
                            v.len() > 256
                                || v.trim() != v.as_str()
                                || v.chars().any(char::is_control)
                        })
                })
            {
                return Err("invalid split progress or worker positions");
            }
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
                if self.revision.is_empty() || (self.kind == COMMIT && !producer) {
                    return Err("revision required, commits also require producer");
                }
                if self.parent == self.revision || (self.root && !self.parent.is_empty()) {
                    return Err("invalid revision parent");
                }
            }
            UPDATE | EXPIRE if !self.revision.is_empty() => (),
            PROCESSED | CHECKPOINT if consumer && !self.revision.is_empty() => (),
            PROGRESS if consumer && !self.current.is_empty() && self.revision.is_empty() => (),
            HEARTBEAT if (producer || consumer) && self.revision.is_empty() => (),
            _ => return Err("unsupported event type or missing/invalid reporter or position"),
        }
        Ok(())
    }
}

#[derive(Clone, Default, Serialize, Deserialize)]
pub struct Model {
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
    // Ordered by Hudi completion instant or event time, then first-seen order.
    pub(crate) next_ordinal: usize,
    pub(crate) timeline: BTreeSet<(i64, usize, String)>,
    pub revisions: HashMap<String, Revision>,
    pub refs: BTreeMap<String, Branch>,
}
#[derive(Clone, Default, Serialize, Deserialize)]
pub struct Branch {
    pub tag: bool,
    pub head: String,
    pub updated: i64,
    #[serde(with = "crate::retention::readers")]
    pub readers: BTreeMap<(String, String), Reader>,
    pub writers: BTreeMap<String, i64>,
}
#[derive(Clone, Default, Serialize, Deserialize)]
pub struct Reader {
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
    pub(crate) parent: String,
    pub(crate) root: bool,
    pub(crate) timestamp: Option<i64>,
    pub(crate) counts: [Option<i64>; 3],
    pub(crate) observed: Option<i64>,
    pub(crate) ordinal: usize,
    pub(crate) producer: String,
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
fn completion_order(id: &str, fallback: i64) -> i64 {
    // A Hudi completion instant sorts chronologically but need not be in UTC.
    if id.len() == 17 && id.bytes().all(|b| b.is_ascii_digit()) {
        return id.parse().unwrap_or(fallback);
    }
    fallback
}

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

    fn check(&self, e: &Event) -> Result<(), &'static str> {
        if !self.format.is_empty() && !e.format.is_empty() && self.format != e.format {
            return Err("dataset format conflicts with previous reports");
        }
        if let Some(reference) = self.refs.get(&e.reference)
            && reference.updated > 0
        {
            if (e.kind == COMMIT || e.observed_head) && reference.tag {
                return Err("commits cannot advance a tag");
            }
            if e.kind == UPDATE
                && !e.reference_type.is_empty()
                && reference.tag != (e.reference_type == "tag")
            {
                return Err("reference type conflicts with previous reports");
            }
        }
        if !matches!(e.kind.as_str(), COMMIT | OBSERVE) {
            return Ok(());
        }
        if let Some(old) = self.revisions.get(&e.revision) {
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
        if matches!(e.kind.as_str(), COMMIT | OBSERVE) {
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
            if !e.producer.is_empty() && (rev.producer.is_empty() || e.kind == COMMIT) {
                rev.producer.clone_from(&e.producer);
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
            if e.kind == COMMIT {
                rev.timestamp = Some(rev.timestamp.map_or(t, |old| old.min(t)));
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
        let reader_event = matches!(
            e.kind.as_str(),
            PROGRESS | PROCESSED | CHECKPOINT | HEARTBEAT
        );
        let key = (e.consumer.clone(), e.instance.clone());
        let active = e.consumer.is_empty()
            || (!reader_event && e.run_started_ms.is_none())
            || b.readers
                .entry(key.clone())
                .or_default()
                .accept_run(e.run_started_ms, t);
        if active
            && (matches!(e.kind.as_str(), COMMIT | UPDATE) || e.observed_head)
            && t >= b.updated
        {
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
        if !e.producer.is_empty() {
            let w = b.writers.entry(e.producer.clone()).or_default();
            *w = (*w).max(t);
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
            // A checkpoint is a conservative completion only for legacy readers.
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
