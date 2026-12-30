//! Logical memory estimate for protected state. Graph history is governed by
//! eviction; identities and current reader detail have a separate budget.
use super::{Branch, Dataset, Model, Reader, Revision};
use crate::protocol::{Event, SparkBatch, SplitProgress, WorkerPosition};
use std::mem::size_of;

/// Owned address used to account for the same reader before and after moving a report.
pub(crate) struct ReaderAddress {
    dataset: String,
    reference: String,
    reader: (String, String),
}

impl From<&Event> for ReaderAddress {
    fn from(event: &Event) -> Self {
        Self {
            dataset: event.dataset.clone(),
            reference: event.reference.clone(),
            reader: (event.consumer.clone(), event.instance.clone()),
        }
    }
}

impl Model {
    pub(crate) fn protected_bytes_for(&self, address: &ReaderAddress) -> usize {
        let Some(dataset) = self.datasets.get(&address.dataset) else {
            return 0;
        };
        let mut bytes = size_of::<Dataset>() + address.dataset.len() + dataset.format.capacity();
        let Some(reference) = dataset.refs.get(&address.reference) else {
            return bytes;
        };
        // A retained head also owns one revision record and its identifiers.
        bytes += size_of::<Branch>()
            + address.reference.len()
            + reference.head.capacity()
            + size_of::<Revision>()
            + 4 * 256
            + reference
                .kafka_offsets
                .as_ref()
                .map_or(0, |sample| sample.retained_bytes())
            + dataset
                .revisions
                .get(&reference.head)
                .and_then(|rev| rev.materialization.as_ref())
                .map_or(0, |link| {
                    size_of::<crate::protocol::TableMaterialization>()
                        + link.cluster.capacity()
                        + link.topic.capacity()
                        + link.topic_id.capacity()
                        + link.commit_id.capacity()
                        + link.partitions.capacity()
                            * size_of::<crate::protocol::MaterializedPartition>()
                });
        if let Some(reader) = reference.readers.get(&address.reader) {
            bytes += address.reader.0.len() + address.reader.1.len() + reader.protected_bytes();
        }
        bytes
    }
}

impl Reader {
    fn protected_bytes(&self) -> usize {
        let positions = [
            &self.engine,
            &self.processed,
            &self.checkpoint,
            &self.current,
            &self.next,
            &self.replay_until,
        ]
        .iter()
        .map(|value| value.capacity())
        .sum::<usize>();
        let batch = self.spark_batch.as_ref().map_or(0, |batch| {
            size_of::<SparkBatch>()
                + batch.revision.capacity()
                + batch.engine_version.as_ref().map_or(0, String::capacity)
        });
        let splits = self.split_progress.as_ref().map_or(0, |splits| {
            size_of::<SplitProgress>()
                + splits.revision.capacity()
                + splits.workers.capacity() * size_of::<WorkerPosition>()
                + splits
                    .workers
                    .iter()
                    .map(|worker| worker.current.capacity() + worker.last_finished.capacity())
                    .sum::<usize>()
        });
        let kafka = self.kafka.as_ref().map_or(0, |state| {
            state.offsets.retained_bytes() + size_of::<super::KafkaPace>()
        });
        size_of::<Reader>() + positions + batch + splits + kafka + self.work.retained_bytes()
    }
}
