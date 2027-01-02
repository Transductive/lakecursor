//! Volatile report storage. Only the last batch is mutable. SQL snapshots
//! share the sealed Arrow buffers and copy at most one small write buffer.
use super::{AppendOutcome, Backend, Error, History, Usage, UsageQuery};
use crate::{
    disk,
    model::{Model, ReaderAddress},
    protocol::Event,
    retention::{Evicted, Filter, Plan, Policy},
};
use anyhow::Context;
use chrono::Utc;
use datafusion::{
    arrow::{
        array::{
            Array, ArrayBuilder, ArrayRef, AsArray, BinaryBuilder, BooleanArray, Int64Builder,
            StringBuilder,
        },
        compute::filter_record_batch,
        datatypes::Int64Type,
        record_batch::RecordBatch,
    },
    datasource::MemTable,
    prelude::{SessionConfig, SessionContext},
};
use prost::Message;
use std::{
    collections::{BTreeMap, HashMap, VecDeque},
    sync::Arc,
};
use tokio::sync::RwLock;

// Bound eviction granularity even with the smallest supported budget (1 MB).
const BATCH_BYTES: i64 = 48_000;
const BATCH_ROWS: usize = 512;

#[derive(Default)]
struct Tail {
    seq: Int64Builder,
    received: Int64Builder,
    ids: StringBuilder,
    datasets: StringBuilder,
    bodies: BinaryBuilder,
}
impl Tail {
    fn bytes(&self) -> i64 {
        let rows = self.seq.len();
        if rows == 0 {
            return 0;
        }
        // Two Int64 columns and three variable-length columns, all non-null.
        (16 * rows
            + 3 * 4 * (rows + 1)
            + self.ids.values_slice().len()
            + self.datasets.values_slice().len()
            + self.bodies.values_slice().len()) as i64
    }

    fn batch(&self) -> anyhow::Result<RecordBatch> {
        Ok(RecordBatch::try_from_iter([
            ("seq", Arc::new(self.seq.finish_cloned()) as ArrayRef),
            (
                "received",
                Arc::new(self.received.finish_cloned()) as ArrayRef,
            ),
            ("event_id", Arc::new(self.ids.finish_cloned()) as ArrayRef),
            (
                "dataset",
                Arc::new(self.datasets.finish_cloned()) as ArrayRef,
            ),
            ("payload", Arc::new(self.bodies.finish_cloned()) as ArrayRef),
        ])?)
    }
}

fn bytes(batch: &RecordBatch) -> i64 {
    batch
        .columns()
        .iter()
        .map(|column| {
            column
                .to_data()
                .buffers()
                .iter()
                .map(|b| b.len() as i64)
                .sum::<i64>()
        })
        .sum()
}

struct Row<'a> {
    seq: i64,
    received: i64,
    id: &'a str,
    dataset: &'a str,
    body: &'a [u8],
}
impl Row<'_> {
    fn byte_len(&self) -> usize {
        self.id.len() + self.dataset.len() + self.body.len() + 28
    }
    fn decode(&self) -> anyhow::Result<Event> {
        let mut e = Event::decode(self.body)?;
        e.restore_proto_defaults();
        e.event_id = self.id.into();
        e.dataset = self.dataset.into();
        Ok(e)
    }
}
fn rows(batch: &RecordBatch) -> impl DoubleEndedIterator<Item = Row<'_>> {
    let seq = batch.column(0).as_primitive::<Int64Type>();
    let received = batch.column(1).as_primitive::<Int64Type>();
    let ids = batch.column(2).as_string::<i32>();
    let datasets = batch.column(3).as_string::<i32>();
    let bodies = batch.column(4).as_binary::<i32>();
    (0..batch.num_rows()).map(move |i| Row {
        seq: seq.value(i),
        received: received.value(i),
        id: ids.value(i),
        dataset: datasets.value(i),
        body: bodies.value(i),
    })
}

#[derive(Default)]
pub(super) struct Memory {
    sealed: VecDeque<RecordBatch>,
    sealed_bytes: i64,
    tail: Tail,
    retries: HashMap<String, i64>,
    seq: i64,
    last_received: i64,
    protected_bytes: usize,
}
impl Memory {
    fn allocated(&self) -> i64 {
        self.sealed_bytes + self.tail.bytes()
    }

    fn seal(&mut self) -> anyhow::Result<()> {
        if self.tail.seq.len() > 0 {
            let batch = self.tail.batch()?;
            debug_assert_eq!(bytes(&batch), self.tail.bytes());
            self.sealed_bytes += self.tail.bytes();
            self.sealed.push_back(batch);
            self.tail = Tail::default();
        }
        Ok(())
    }
    fn snapshot(&self) -> anyhow::Result<Vec<RecordBatch>> {
        let mut batches: Vec<_> = self.sealed.iter().cloned().collect();
        if self.tail.seq.len() > 0 {
            batches.push(self.tail.batch()?);
        }
        Ok(batches)
    }

    fn original(&self, seq: i64) -> anyhow::Result<Event> {
        let index = self
            .sealed
            .partition_point(|b| rows(b).next_back().unwrap().seq < seq);
        let tail;
        let batch = if let Some(batch) = self.sealed.get(index) {
            batch
        } else {
            tail = self.tail.batch()?;
            &tail
        };
        rows(batch)
            .find(|r| r.seq == seq)
            .context("missing retry receipt")?
            .decode()
    }

    fn scan(&self, policy: &Policy, now: i64, filter: Option<&Filter>) -> anyhow::Result<Plan> {
        let mut plan = Plan::default();
        let cutoff = policy.cutoff(now, filter);
        for row in self
            .snapshot()?
            .iter()
            .flat_map(rows)
            .take_while(|r| r.received < cutoff)
        {
            let event = row.decode()?;
            if policy.eligible(&event, row.received, now, filter) {
                plan.ids.push(row.seq);
                plan.bytes += row.byte_len();
            }
        }
        Ok(plan)
    }

    // Plans are sorted by sequence. Rebuild only affected batches, so a
    // retained slice cannot keep the removed bodies alive in a shared buffer.
    fn remove(&mut self, plan: Plan, model: &mut Model) -> anyhow::Result<()> {
        if plan.ids.is_empty() {
            return Ok(());
        }
        self.seal()?;
        model.forget_polls(|seq| plan.ids.binary_search(&seq).is_ok());
        let mut drop_ids = plan.ids.into_iter().peekable();
        for batch in &mut self.sealed {
            let Some(&first) = drop_ids.peek() else { break };
            if rows(batch).next_back().unwrap().seq < first {
                continue;
            }
            let keep = BooleanArray::from_iter(rows(batch).map(|r| {
                if drop_ids.next_if_eq(&r.seq).is_some() {
                    self.retries.remove(r.id);
                    Some(false)
                } else {
                    Some(true)
                }
            }));
            self.sealed_bytes -= bytes(batch);
            *batch = filter_record_batch(batch, &keep)?;
            if batch.num_rows() > 0 {
                self.sealed_bytes += bytes(batch);
            }
        }
        self.sealed.retain(|b| b.num_rows() > 0);
        self.recent(model)
    }
    fn recent(&self, model: &mut Model) -> anyhow::Result<()> {
        model.recent.clear();
        for row in self.snapshot()?.iter().flat_map(rows).rev().take(100) {
            let mut e = row.decode()?;
            e.timestamp_ms.get_or_insert(row.received);
            model.recent.push_back(e);
        }
        Ok(())
    }
    fn evict(&mut self, model: &mut Model, policy: &Policy, now: i64) -> anyhow::Result<()> {
        let mut evicted = Evicted::default();
        let target = policy.limit() * 95 / 100;
        let mut count = 0;
        if policy.ui_behavior() {
            // Find the cutoff by bytes per view time. A second pass picks
            // only the required IDs in sequence order, without copying the log.
            self.seal()?;
            let mut groups = BTreeMap::new();
            for r in self.sealed.iter().flat_map(rows) {
                let priority = model.datasets[r.dataset].last_viewed_ms;
                *groups.entry(priority).or_insert(0_i64) += r.byte_len() as i64;
            }
            let mut needed = self.allocated() - target;
            let mut cutoff = None;
            for (priority, size) in groups {
                cutoff = priority;
                if size >= needed {
                    break;
                }
                needed -= size;
            }
            let mut plan = Plan::default();
            for r in self.sealed.iter().flat_map(rows) {
                let priority = model.datasets[r.dataset].last_viewed_ms;
                if priority > cutoff || (priority == cutoff && needed <= 0) {
                    continue;
                }
                if priority == cutoff {
                    needed -= r.byte_len() as i64;
                }
                plan.ids.push(r.seq);
                evicted.record(r.dataset, r.received, r.seq);
            }
            count = plan.ids.len() as u64;
            self.remove(plan, model)?;
        } else {
            let mut through = 0;
            while self.allocated() > target && !self.sealed.is_empty() {
                let batch = self.sealed.pop_front().unwrap();
                self.sealed_bytes -= bytes(&batch);
                for r in rows(&batch) {
                    evicted.record(r.dataset, r.received, r.seq);
                    self.retries.remove(r.id);
                    through = r.seq;
                }
                count += batch.num_rows() as u64;
            }
            model.forget_polls(|seq| seq <= through);
            self.recent(model)?;
        }
        model.trim_history(policy, now, &evicted);
        model.rolled_reports += count;
        model.last_roll_ms = Some(now);
        model.last_roll_count = count;
        Ok(())
    }
}

#[tonic::async_trait]
impl Backend for Memory {
    async fn append(
        &mut self,
        view: &RwLock<Model>,
        mut event: Event,
        policy: &Policy,
    ) -> anyhow::Result<Result<AppendOutcome, Error>> {
        let event_id = event.event_id.clone();
        if let Some(&seq) = self.retries.get(&event_id) {
            return Ok(if self.original(seq)? == event {
                Ok(AppendOutcome::duplicate(event_id))
            } else {
                Err(Error::Conflict(
                    "event_id already used for different content",
                ))
            });
        }
        let mut model = view.write().await;
        if let Err(e) = model.check(&event) {
            return Ok(Err(Error::Conflict(e)));
        }
        // Keep receipt order monotone across small wall-clock adjustments.
        let now = Utc::now().timestamp_millis().max(self.last_received);
        let seq = self.seq + 1;
        let address = ReaderAddress::from(&event);
        let previous = model.protected_bytes_for(&address);
        // Small reports normally change one reader. Near the protected-state
        // budget, validate the actual candidate before modifying either store.
        let kafka_growth = event
            .kafka_offsets
            .as_ref()
            .map_or(0, |sample| sample.retained_bytes());
        let growth_bound = 8192usize
            .saturating_add(event.encoded_len().saturating_mul(8))
            .saturating_add(kafka_growth);
        let candidate =
            if self.protected_bytes.saturating_add(growth_bound) > policy.limit() as usize {
                let mut next = model.clone();
                next.apply_at(event.clone(), now, seq);
                let retained = self.protected_bytes - previous + next.protected_bytes_for(&address);
                if retained > policy.limit() as usize {
                    return Ok(Err(Error::Full));
                }
                Some(next)
            } else {
                None
            };
        self.last_received = now;
        self.seq = seq;
        self.tail.seq.append_value(self.seq);
        self.tail.received.append_value(now);
        self.tail.ids.append_value(&event_id);
        self.tail.datasets.append_value(&event.dataset);
        self.tail.bodies.append_value(disk::encode(&mut event));
        self.retries.insert(event_id.clone(), self.seq);
        if self.tail.seq.len() >= BATCH_ROWS || self.tail.bytes() >= BATCH_BYTES {
            self.seal()?;
        }
        if let Some(next) = candidate {
            *model = next;
        } else {
            model.apply_at(event, now, self.seq);
        }
        self.protected_bytes =
            self.protected_bytes - previous + model.protected_bytes_for(&address);
        debug_assert!(self.protected_bytes <= policy.limit() as usize);
        let history_reconciled = self.allocated() > policy.limit();
        if history_reconciled {
            self.evict(&mut model, policy, now)?;
        }
        Ok(Ok(AppendOutcome::written(event_id, history_reconciled)))
    }

    async fn history_page(&mut self, oldest: bool, start: Option<i64>) -> anyhow::Result<History> {
        let batches = self.snapshot()?;
        let iter = batches.iter().flat_map(rows);
        let ordered: Box<dyn Iterator<Item = Row<'_>>> = if oldest {
            Box::new(iter)
        } else {
            Box::new(iter.rev())
        };
        let mut page = History {
            oldest,
            ..Default::default()
        };
        let mut cursor = start.unwrap_or(if oldest { 0 } else { i64::MAX });
        for r in ordered {
            if (oldest && r.seq <= cursor) || (!oldest && r.seq >= cursor) {
                continue;
            }
            let event = r.decode()?;
            if page.reports.len() == 100 {
                page.cursor = Some(cursor);
                break;
            }
            page.reports.push((r.received, event));
            cursor = r.seq;
        }
        Ok(page)
    }

    async fn prepare_usage(&mut self) -> anyhow::Result<UsageQuery> {
        let batches = self.snapshot()?;
        let mut usage = Usage {
            engine: "DataFusion",
            allocated: self.allocated(),
            protected_state_bytes: Some(self.protected_bytes),
            arrow_batches: batches.len(),
            ..Default::default()
        };
        if batches.is_empty() {
            return Ok(UsageQuery::Ready(usage));
        }
        Ok(UsageQuery::Snapshot(Box::pin(async move {
            // Scope the catalog to this snapshot: a session must never pin an
            // evicted batch. Only fixed internal SQL is accepted.
            let ctx =
                SessionContext::new_with_config(SessionConfig::new().with_target_partitions(1));
            let table = MemTable::try_new(batches[0].schema(), vec![batches])?;
            ctx.register_table("reports", Arc::new(table))?;
            let result = ctx
            .sql(
                "SELECT dataset, count(*), sum(octet_length(event_id)+28+octet_length(dataset)+octet_length(payload)),
          sum(octet_length(payload)), min(received), max(received) FROM reports GROUP BY dataset",
            )
            .await?
            .collect()
            .await?;
            for batch in result {
                let names = batch.column(0).as_string::<i32>();
                for i in 0..batch.num_rows() {
                    let n = |col| batch.column(col).as_primitive::<Int64Type>().value(i);
                    usage.add(names.value(i).into(), n(1), n(2), n(3), n(4), n(5));
                }
            }
            usage.stored = usage.body;
            Ok(usage)
        })))
    }

    async fn sweep(
        &mut self,
        view: &RwLock<Model>,
        policy: &Policy,
        now: i64,
    ) -> anyhow::Result<()> {
        let plan = self.scan(policy, now, None)?;
        let mut model = view.write().await;
        self.remove(plan, &mut model)?;
        model.trim_history(policy, now, &Evicted::default());
        Ok(())
    }
    async fn preview(
        &mut self,
        policy: &Policy,
        now: i64,
        filter: &Filter,
    ) -> anyhow::Result<Plan> {
        self.scan(policy, now, Some(filter))
    }
    async fn clear(
        &mut self,
        view: &RwLock<Model>,
        _policy: &Policy,
        plan: Plan,
    ) -> anyhow::Result<()> {
        self.remove(plan, &mut *view.write().await)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::retention::DAY;
    #[tokio::test]
    async fn expiry_respects_consumer_rules_and_keeps_positions() {
        let policy = Policy::new(7, r#"{"orders":{"days":4,"consumers":{"audit":10}}}"#).unwrap();
        let mut memory = Memory::default();
        let view = RwLock::new(Model::default());
        for reader in ["fast", "audit"] {
            let e = Event {
                event_id: reader.into(),
                dataset: "orders".into(),
                consumer: reader.into(),
                kind: crate::model::CHECKPOINT.into(),
                revision: "v1".into(),
                reference: "main".into(),
                ..Default::default()
            };
            memory.append(&view, e, &policy).await.unwrap().unwrap();
        }
        let now = memory.last_received;
        memory.sweep(&view, &policy, now + 8 * DAY).await.unwrap();
        let stats = memory
            .prepare_usage()
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        assert_eq!(stats.count, 1);
        assert_eq!(stats.allocated, stats.raw + 12);
        assert_eq!(view.read().await.recent[0].consumer, "audit");
        memory.sweep(&view, &policy, now + 11 * DAY).await.unwrap();
        assert_eq!(memory.allocated(), 0);
        assert!(memory.retries.is_empty());
        let model = view.read().await;
        assert_eq!(model.datasets["orders"].refs["main"].readers.len(), 2);
        assert_eq!(model.rolled_reports, 0);
        assert!(model.recent.is_empty());
    }
}
