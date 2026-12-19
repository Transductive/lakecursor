use crate::{model::*, protocol::Event, store::Store};
use chrono::{DateTime, Utc};
use std::collections::VecDeque;
use std::time::Duration;

const HUDI: usize = 1;
const TABLES: [&str; 6] = [
    "commerce.orders",
    "analytics.clickstream",
    "payments.transactions",
    "warehouse.inventory",
    "commerce.customers",
    "platform.sessions",
];
// Consumer, engine, dataset, distance from head. The last reader stops reporting.
const JOBS: [(&str, &str, usize, usize); 12] = [
    ("orders-enrichment", "Flink", 0, 0),
    ("clickstream-aggregator", "Spark", 1, 4),
    ("fraud-detection", "Flink", 2, 0),
    ("inventory-sync", "Spark", 3, 12),
    ("customer-segments", "Spark", 4, 0),
    ("session-windowing", "Flink", 5, 0),
    ("revenue-rollup", "Spark", 0, 3),
    ("funnel-analysis", "Flink", 1, 0),
    ("settlement-export", "Spark", 2, 0),
    ("stock-alerts", "Flink", 3, 0),
    ("customer-index", "Flink", 4, 0),
    ("session-archive", "Spark", 5, 7),
];

#[derive(Default)]
struct Simulation {
    seq: [usize; 6],
    instants: VecDeque<String>,
    id: u64,
    sizes: [std::collections::VecDeque<(i64, i64)>; 6],
    last_fork: [usize; 6],
}
impl Simulation {
    fn revision(&self, i: usize, n: usize) -> String {
        if i == HUDI {
            return self.instants[self.seq[i] - n].clone();
        }
        format!(
            "{}",
            8_352_631_084_u64 + ((n as u64 * 7919 + i as u64 * 99991) % 10_000_019)
        )
    }
    async fn send(&mut self, store: &Store, i: usize, t: i64, mut e: Event) -> anyhow::Result<()> {
        self.id += 1;
        e.event_id = format!("demo-{}", self.id);
        e.dataset = TABLES[i].into();
        e.format = if i == HUDI { "Hudi" } else { "Iceberg" }.into();
        e.timestamp_ms = Some(t);
        store
            .report(e)
            .await
            .map_err(|err| anyhow::anyhow!("demo ingest: {err:?}"))?;
        Ok(())
    }
    async fn tick(&mut self, store: &Store, t: i64, start: i64) -> anyhow::Result<()> {
        let slot = t / 10_000;
        for (i, _) in TABLES.iter().enumerate() {
            let observer = JOBS[i].0;
            let wave = (slot as f64 / 17.).sin() * 0.14 + (slot as f64 / 6.).cos() * 0.12;
            let x = ((slot * 397 + i as i64 * 313 + slot / 6 * 97) % 1009) as f64 / 1009.;
            let commit = self.seq[i] == 0 || x < 0.41 + wave || (t >= start && i == 1);
            let n = self.seq[i];
            if commit {
                self.seq[i] += 1;
                if i == HUDI {
                    self.instants.push_front(
                        DateTime::from_timestamp_millis(t)
                            .unwrap()
                            .format("%Y%m%d%H%M%S%3f")
                            .to_string(),
                    );
                    self.instants.truncate(14);
                }
                // Vary reported sizes by dataset so the same revision lag can
                // represent very different amounts of outstanding work.
                let records = (1100 + (slot % 15) * 271) * [65, 470, 55, 22, 15, 165][i];
                let bytes = records * [230, 345, 495, 805, 115, 218][i];
                let rewrite = i != HUDI && (n + 1).is_multiple_of(12);
                self.sizes[i].push_front(if rewrite { (0, 0) } else { (bytes, records) });
                self.sizes[i].truncate(13);
                self.send(
                    store,
                    i,
                    t,
                    Event {
                        kind: OBSERVE.into(),
                        observed_head: true,
                        committed_at_ms: Some(t),
                        consumer: observer.into(),
                        operation: if rewrite { "replace" } else { "append" }.into(),
                        revision: self.revision(i, n + 1),
                        root: n == 0,
                        parent: if n > 0 {
                            self.revision(i, n)
                        } else {
                            String::new()
                        },
                        records: Some(records),
                        bytes: Some(bytes),
                        files: Some(1 + bytes / 128_000_000),
                        ..Default::default()
                    },
                )
                .await?;
            }
            // The demo's QA branch periodically rebases onto a recent main
            // snapshot. Report the actual edges and a separate release tag.
            let head = self.seq[i];
            if i != HUDI && t >= start && head >= 5 && head >= self.last_fork[i] + 3 {
                self.last_fork[i] = head;
                let mut parent = self.revision(i, head - 2);
                for step in 1..=2 {
                    let id = format!("{}", 9_100_000_000u64 + head as u64 * 10 + step);
                    self.send(
                        store,
                        i,
                        t,
                        Event {
                            kind: OBSERVE.into(),
                            observed_head: true,
                            committed_at_ms: Some(t),
                            reference: "qa".into(),
                            consumer: observer.into(),
                            operation: "append".into(),
                            revision: id.clone(),
                            parent,
                            records: Some(104_000 * step as i64),
                            bytes: Some(37_500_000 * step as i64),
                            files: Some(2),
                            ..Default::default()
                        },
                    )
                    .await?;
                    parent = id;
                }
                self.send(
                    store,
                    i,
                    t,
                    Event {
                        kind: UPDATE.into(),
                        consumer: observer.into(),
                        reference: "release".into(),
                        reference_type: "tag".into(),
                        revision: self.revision(i, head - 1),
                        ..Default::default()
                    },
                )
                .await?;
            }
            for (j, &(name, engine, table, lag)) in JOBS.iter().enumerate() {
                if table != i || self.seq[i] <= lag || (j == 11 && t > start - 380_000) {
                    continue;
                }
                let job = Event {
                    consumer: name.into(),
                    engine: engine.into(),
                    instance: format!("worker-{:02}", j + 1),
                    ..Default::default()
                };
                let done = self.seq[i] - lag;
                let (bytes, records) = self.sizes[i][lag];
                if commit {
                    self.send(
                        store,
                        i,
                        t,
                        Event {
                            kind: PROCESSED.into(),
                            revision: self.revision(i, done),
                            spark_batch: (i == HUDI && engine == "Spark").then(|| {
                                crate::protocol::SparkBatch {
                                    batch_id: done as i64,
                                    revision: self.revision(i, done),
                                    input_rows: Some(records),
                                    duration_ms: Some(1000 + slot % 3000),
                                    ..Default::default()
                                }
                            }),
                            processed_bytes: Some(bytes),
                            processed_records: Some(records),
                            duration_ms: Some(1000 + slot % 3000),
                            ..job.clone()
                        },
                    )
                    .await?;
                    // Some readers have no durable checkpoints. Others
                    // checkpoint every third processed snapshot.
                    if j % 3 != 1 && done.is_multiple_of(3) {
                        self.send(
                            store,
                            i,
                            t,
                            Event {
                                kind: CHECKPOINT.into(),
                                revision: self.revision(i, done),
                                ..job.clone()
                            },
                        )
                        .await?;
                    }
                    if lag > 0 && i != HUDI {
                        self.send(
                            store,
                            i,
                            t,
                            Event {
                                kind: PROGRESS.into(),
                                current: self.revision(i, done + 1),
                                next: self.revision(i, done + 2),
                                ..job
                            },
                        )
                        .await?;
                    }
                }
            }
        }
        Ok(())
    }
}
pub async fn start(store: Store) -> anyhow::Result<()> {
    let mut sim = Simulation::default();
    let start = Utc::now().timestamp_millis();
    // Leave one reader at the first snapshot. With a 1 MB budget the
    // pointer survives while the path to the observed head rolls off.
    sim.send(
        &store,
        0,
        start - 900 * 10_000,
        Event {
            kind: CHECKPOINT.into(),
            consumer: "orders-audit".into(),
            revision: sim.revision(0, 1),
            ..Default::default()
        },
    )
    .await?;
    for i in (0..=900).rev() {
        sim.tick(&store, start - i * 10_000, start).await?;
    }
    // Rewind one reader and explicitly confirm one expired checkpoint.
    let archived = store.view.read().await.datasets[TABLES[5]].refs["main"].readers
        [&("session-archive".into(), "worker-12".into())]
        .checkpoint
        .clone();
    sim.send(
        &store,
        5,
        start,
        Event {
            kind: EXPIRE.into(),
            consumer: "session-windowing".into(),
            revision: archived,
            ..Default::default()
        },
    )
    .await?;
    sim.send(
        &store,
        3,
        start,
        Event {
            kind: PROCESSED.into(),
            consumer: "inventory-sync".into(),
            instance: "worker-04".into(),
            revision: sim.revision(3, sim.seq[3] - 18),
            ..Default::default()
        },
    )
    .await?;
    tokio::spawn(async move {
        loop {
            tokio::time::sleep(Duration::from_secs(6)).await;
            if let Err(e) = sim.tick(&store, Utc::now().timestamp_millis(), start).await {
                eprintln!("{e}");
                break;
            }
        }
    });
    Ok(())
}
