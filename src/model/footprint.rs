//! Logical memory estimate for protected state. Graph history is governed by
//! eviction; identities and current reader detail have a separate budget.
use super::{Branch, Dataset, Model, Reader, Revision};
use crate::protocol::{Event, SparkBatch, SplitProgress, WorkerPosition};
use std::mem::size_of;

impl Model {
    pub(crate) fn protected_bytes_for(&self, event: &Event) -> usize {
        let Some(dataset) = self.datasets.get(&event.dataset) else {
            return 0;
        };
        let mut bytes = size_of::<Dataset>() + event.dataset.len() + dataset.format.capacity();
        let Some(reference) = dataset.refs.get(&event.reference) else {
            return bytes;
        };
        // A retained head also owns one revision record and its identifiers.
        bytes += size_of::<Branch>()
            + event.reference.len()
            + reference.head.capacity()
            + size_of::<Revision>()
            + 4 * 256;
        if let Some(reader) = reference
            .readers
            .get(&(event.consumer.clone(), event.instance.clone()))
        {
            bytes += event.consumer.len() + event.instance.len() + reader.protected_bytes();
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
            size_of::<SparkBatch>() + batch.revision.capacity()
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
        size_of::<Reader>() + positions + batch + splits + self.work.retained_bytes()
    }
}
