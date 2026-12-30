use super::{EventKind, EventKind::*, PROGRESS};
use crate::protocol::Event;
use std::collections::BTreeSet;

impl Event {
    fn versioned_spark_batch(&self) -> bool {
        self.format.eq_ignore_ascii_case("hudi") || self.format.eq_ignore_ascii_case("delta lake")
    }

    // Original v1 protobuf senders omitted the scalar at position zero.
    pub(crate) fn restore_proto_defaults(&mut self) {
        if self.kind == PROGRESS
            && !self.versioned_spark_batch()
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
        let kind = EventKind::parse(&self.kind)
            .ok_or("unsupported event type or missing/invalid reporter or position")?;
        if let Some(link) = &mut self.table_materialization {
            let valid_text = |s: &str| {
                !s.is_empty() && s.len() <= 256 && s.trim() == s && !s.chars().any(char::is_control)
            };
            let mut partitions = BTreeSet::new();
            if kind != RevisionObserved
                || self.format != "Iceberg"
                || self.reference != "main"
                || self.kafka_offsets.is_some()
                || !valid_text(&link.cluster)
                || !valid_text(&link.topic)
                || !valid_text(&link.topic_id)
                || !valid_text(&link.commit_id)
                || link
                    .watermark_ms
                    .is_some_and(|ms| ms <= 0 || ms > now + 30_000)
                || link.partitions.len() > 4096
                || link.partitions.iter().any(|p| {
                    p.partition < 0
                        || p.start < 0
                        || p.end < p.start
                        || !partitions.insert(p.partition)
                })
            {
                return Err("invalid Table Topic materialization");
            }
            link.partitions.sort_by_key(|p| p.partition);
        }
        if matches!(kind, KafkaTopic | KafkaGroup)
            || self.kafka_offsets.is_some()
            || self.format == "Kafka"
        {
            return self.normalize_kafka(kind, now);
        }
        if self
            .timestamp_ms
            .is_some_and(|t| t <= 0 || t > now + 30_000)
        {
            return Err("invalid timestamp_ms or clock more than 30s ahead");
        }
        if !self.reference_type.is_empty()
            && (kind != ReferenceUpdated
                || !matches!(self.reference_type.as_str(), "branch" | "tag"))
        {
            return Err("reference_type must be branch or tag on reference.updated");
        }
        if !self.revision_type.is_empty() && kind != RevisionObserved {
            return Err("revision_type belongs to a revision event");
        }
        if self.observed_head && kind != RevisionObserved {
            return Err("observed_head belongs to revision.observed");
        }
        if self
            .committed_at_ms
            .is_some_and(|ms| kind != RevisionObserved || ms <= 0 || ms > now + 30_000)
        {
            return Err("invalid observation commit time");
        }
        if !self.operation.is_empty()
            && (kind != RevisionObserved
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
        .any(|n| !matches!(kind, ReaderProcessed | ReaderCheckpoint) || n < 0)
        {
            return Err(
                "measured work must be nonnegative and belongs to a processing completion or checkpoint",
            );
        }
        let consumer = !self.consumer.is_empty();
        if self.run_started_ms.is_some_and(|start| {
            !consumer
                || !matches!(
                    kind,
                    RevisionObserved | ReaderProgress | ReaderProcessed | ReaderCheckpoint
                )
                || start <= 0
                || start > self.timestamp_ms.unwrap_or(now)
        }) {
            return Err("run_started_ms requires a reader report at or after the run start");
        }
        if !consumer && !self.instance.is_empty() {
            return Err("instance requires a consumer");
        }
        if kind != RevisionObserved
            && (self.root
                || !self.parent.is_empty()
                || self.records.is_some()
                || self.bytes.is_some()
                || self.files.is_some())
        {
            return Err("lineage and counts belong to revision events");
        }
        if kind != ReaderProgress && (!self.current.is_empty() || !self.next.is_empty()) {
            return Err("current and next belong to consumer.progress");
        }
        if let Some(p) = &self.spark_batch {
            if let Some(version) = &p.engine_version
                && (version.is_empty()
                    || version.len() > 128
                    || version.trim() != version
                    || version.chars().any(char::is_control))
            {
                return Err("invalid Spark engine version");
            }
            if self.format.eq_ignore_ascii_case("delta lake")
                && !p
                    .revision
                    .parse::<i64>()
                    .is_ok_and(|v| v >= 0 && v.to_string() == p.revision)
            {
                return Err("invalid Delta commit version");
            }
            let matches_position = match (self.versioned_spark_batch(), kind) {
                (true, ReaderProcessed) => {
                    p.revision == self.revision
                        && p.file_position.is_none()
                        && p.added_files.is_none()
                }
                (false, ReaderProgress) => {
                    p.revision == self.current
                        && p.file_position
                            .is_some_and(|pos| pos >= 0 && p.added_files.is_none_or(|n| pos < n))
                }
                (false, ReaderProcessed) => {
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
            let valid = match kind {
                ReaderProcessed => p.revision == self.revision && p.finished == p.total,
                ReaderProgress => p.revision == self.current && p.finished < p.total,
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
        match kind {
            RevisionObserved => {
                if self.revision.is_empty() {
                    return Err("revision required");
                }
                if self.parent == self.revision || (self.root && !self.parent.is_empty()) {
                    return Err("invalid revision parent");
                }
            }
            ReferenceUpdated | RevisionExpired if !self.revision.is_empty() => {}
            ReaderProcessed | ReaderCheckpoint if consumer && !self.revision.is_empty() => {}
            ReaderProgress if consumer && !self.current.is_empty() && self.revision.is_empty() => {}
            _ => return Err("unsupported event type or missing/invalid reporter or position"),
        }
        Ok(())
    }
}
