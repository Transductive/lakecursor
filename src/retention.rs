use crate::{
    archive, disk,
    model::{CHECKPOINT, HEARTBEAT, MINUTE, Model, PROGRESS, Reader},
    protocol::Event,
};
use serde::{Deserialize, Serialize};
use sqlx::{AnyConnection, Connection, Row};
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use tokio::sync::RwLock;

pub(crate) const DAY: i64 = 1440 * MINUTE;
#[derive(Serialize)]
pub struct Policy {
    pub days: u32,
    pub tables: BTreeMap<String, Rule>,
    pub budget_mb: u32,
}
#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Rule {
    days: Option<u32>,
    #[serde(default)]
    consumers: BTreeMap<String, u32>,
}
impl Policy {
    pub fn new(days: u32, rules: &str) -> anyhow::Result<Self> {
        let tables: BTreeMap<String, Rule> = serde_json::from_str(rules)?;
        anyhow::ensure!(
            days > 0
                && tables
                    .values()
                    .all(|r| r.days != Some(0) && r.consumers.values().all(|n| *n > 0)),
            "retention days must be positive"
        );
        Ok(Self {
            days,
            tables,
            budget_mb: 50,
        })
    }
    pub(crate) fn limit(&self) -> i64 {
        i64::from(self.budget_mb) * 1_000_000
    }
    pub fn days_for(&self, dataset: &str, consumer: &str) -> u32 {
        self.tables
            .get(dataset)
            .and_then(|t| {
                t.consumers
                    .get(consumer)
                    .copied()
                    .filter(|_| !consumer.is_empty())
                    .or(t.days)
            })
            .unwrap_or(self.days)
    }
    pub fn minimum_days(&self) -> u32 {
        self.tables
            .values()
            .flat_map(|r| r.days.into_iter().chain(r.consumers.values().copied()))
            .fold(self.days, u32::min)
    }
}

// JSON object keys cannot represent (consumer, instance) pairs.
pub(crate) mod readers {
    use super::*;
    type Readers = BTreeMap<(String, String), Reader>;
    pub fn serialize<S: serde::Serializer>(r: &Readers, s: S) -> Result<S::Ok, S::Error> {
        r.iter().collect::<Vec<_>>().serialize(s)
    }
    pub fn deserialize<'de, D: serde::Deserializer<'de>>(d: D) -> Result<Readers, D::Error> {
        Ok(Vec::<((String, String), Reader)>::deserialize(d)?
            .into_iter()
            .collect())
    }
}

impl Model {
    pub(crate) fn trim_history(&mut self, policy: &Policy, now: i64, floor: i64) {
        for (name, d) in &mut self.datasets {
            let cutoff = (now - i64::from(policy.days_for(name, "")) * DAY).max(floor);
            let mut keep = HashSet::new();
            for b in d.refs.values() {
                keep.insert(b.head.clone());
                for r in b.readers.values() {
                    for id in [&r.current, &r.next, &r.checkpoint, &r.replay_until] {
                        keep.insert(id.clone());
                    }
                    // Preserve the path used to compute lag, including a proven fork.
                    for anchor in std::iter::once(r.checkpoint.as_str()).chain(r.work.anchors(now))
                    {
                        if anchor.is_empty() {
                            continue;
                        }
                        keep.insert(anchor.into());
                        let lag = d.lag(&b.head, anchor);
                        if lag.revisions.is_none() && !lag.diverged {
                            continue;
                        }
                        let mut id = b.head.as_str();
                        while !id.is_empty() && id != anchor {
                            let Some(n) = d.revisions.get(id) else { break };
                            keep.insert(id.into());
                            id = &n.parent;
                        }
                    }
                }
            }
            d.revisions
                .retain(|id, r| r.last_received >= cutoff || keep.contains(id));
            d.timeline.retain(|(_, _, id)| d.revisions.contains_key(id));
            // An evicted parent remains an unobserved boundary, never an inferred root.
            let mut edges = BTreeMap::new();
            for r in d.revisions.values_mut() {
                r.children = 0;
                if !r.parent.is_empty() {
                    *edges.entry(r.parent.clone()).or_default() += 1usize;
                }
            }
            for (parent, n) in edges {
                d.revisions.entry(parent).or_default().children = n;
            }
        }
        self.minutes
            .retain(|minute, _| *minute >= now / MINUTE - 1440);
    }
}

pub(crate) async fn recent(db: &mut AnyConnection, model: &mut Model) -> anyhow::Result<()> {
    model.recent.clear();
    let rows = sqlx::query(&format!("{} ORDER BY seq DESC LIMIT 100", archive::SELECT))
        .fetch_all(&mut *db)
        .await?;
    for report in archive::read(db, rows).await? {
        let mut event = report.event;
        event.timestamp_ms.get_or_insert(report.received);
        model.recent.push_back(event);
    }
    Ok(())
}

#[derive(Debug, Deserialize, Serialize, Clone, PartialEq)]
#[serde(rename_all = "snake_case")]
pub enum Category {
    All,
    Progress,
    Checkpoints,
    Metadata,
    Heartbeats,
}
fn category(e: &Event) -> Category {
    match e.kind.as_str() {
        PROGRESS => Category::Progress,
        CHECKPOINT => Category::Checkpoints,
        HEARTBEAT => Category::Heartbeats,
        _ => Category::Metadata,
    }
}
#[derive(Deserialize, Serialize, Clone)]
#[serde(deny_unknown_fields)]
pub struct Filter {
    pub dataset: String,
    pub consumer: String,
    pub category: Category,
    pub older_than_days: u32,
}
impl Filter {
    pub(crate) fn matches(&self, e: &Event) -> bool {
        (self.dataset.is_empty() || self.dataset == e.dataset)
            && (self.consumer.is_empty() || self.consumer == e.consumer)
            && (self.category == Category::All || self.category == category(e))
    }
}
#[derive(Default)]
pub struct Plan {
    pub ids: Vec<i64>,
    pub bytes: usize,
}

pub async fn scan(
    db: &mut AnyConnection,
    policy: &Policy,
    now: i64,
    filter: Option<&Filter>,
) -> anyhow::Result<Plan> {
    let cutoff =
        now - DAY * i64::from(filter.map_or_else(|| policy.minimum_days(), |f| f.older_than_days));
    let mut plan = Plan::default();
    let mut seq = 0i64;
    loop {
        let rows = sqlx::query(&format!(
            "{} WHERE received < $1 AND seq > $2 ORDER BY seq LIMIT 1024",
            archive::SELECT
        ))
        .bind(cutoff)
        .bind(seq)
        .fetch_all(&mut *db)
        .await?;
        if rows.is_empty() {
            break;
        }
        for report in archive::read(db, rows).await? {
            seq = report.seq;
            let received = report.received;
            let e = report.event;
            let eligible = match filter {
                Some(f) => f.matches(&e),
                None => received < now - DAY * i64::from(policy.days_for(&e.dataset, &e.consumer)),
            };
            if eligible {
                plan.ids.push(seq);
                plan.bytes += report.size;
            }
        }
    }
    Ok(plan)
}

/// The writer tracks allocated bytes, including index pages, independently
/// from the report payload size shown in the table breakdown.
pub struct Capacity {
    pub sqlite: bool,
    pub allocated: i64,
    pub limit: i64,
    pub(crate) names: HashMap<String, i32>,
    pub(crate) next: i64,
}
impl Capacity {
    pub fn new(sqlite: bool, policy: &Policy) -> Self {
        Self {
            sqlite,
            allocated: 0,
            next: 1,
            names: HashMap::new(),
            limit: policy.limit(),
        }
    }
    pub(crate) async fn refresh(&mut self, db: &mut AnyConnection) -> anyhow::Result<()> {
        self.next =
            sqlx::query_scalar::<_, i64>("SELECT COALESCE(MAX(seq),0) FROM lakewatch_events")
                .fetch_one(&mut *db)
                .await?
                + 1;
        self.names.clear();
        for row in sqlx::query("SELECT id,name FROM lakewatch_datasets")
            .fetch_all(db)
            .await?
        {
            self.names.insert(row.try_get("name")?, row.try_get("id")?);
        }
        Ok(())
    }

    pub async fn sweep(
        &mut self,
        db: &mut AnyConnection,
        view: &RwLock<Model>,
        policy: &Policy,
        now: i64,
    ) -> anyhow::Result<()> {
        self.refresh(db).await?;
        self.allocated = disk::allocation(db, self.sqlite).await?;
        let plan = scan(db, policy, now, None).await?;
        self.compact(db, view, plan, policy, Some(now)).await
    }

    // Age cleanup, manual cleanup, and size-based rollover share one checkpoint.
    pub async fn compact(
        &mut self,
        db: &mut AnyConnection,
        view: &RwLock<Model>,
        plan: Plan,
        policy: &Policy,
        sweep: Option<i64>,
    ) -> anyhow::Result<()> {
        let mut model = view.read().await.clone();
        let before: usize = model.datasets.values().map(|d| d.timeline.len()).sum();
        if let Some(now) = sweep {
            model.trim_history(policy, now, 0);
        }
        if self.allocated <= self.limit
            && plan.ids.is_empty()
            && before
                == model
                    .datasets
                    .values()
                    .map(|d| d.timeline.len())
                    .sum::<usize>()
        {
            return Ok(());
        }
        let mut tx = db.begin().await?;
        archive::remove(&mut tx, &plan.ids.iter().copied().collect()).await?;
        for chunk in plan.ids.chunks(500) {
            let ids = chunk
                .iter()
                .map(i64::to_string)
                .collect::<Vec<_>>()
                .join(",");
            sqlx::query(&format!(
                "DELETE FROM lakewatch_events WHERE seq IN ({ids})"
            ))
            .execute(&mut *tx)
            .await?;
        }
        sqlx::query("DELETE FROM lakewatch_datasets WHERE id NOT IN (SELECT dataset_id FROM lakewatch_events)").execute(&mut *tx).await?;
        save(&mut tx, &model).await?;
        let mut allocated = disk::allocation(&mut tx, self.sqlite).await?;
        if allocated > self.limit {
            allocated = self
                .roll(
                    &mut tx,
                    &mut model,
                    policy,
                    chrono::Utc::now().timestamp_millis(),
                )
                .await?;
        }
        recent(&mut tx, &mut model).await?;
        tx.commit().await?;
        self.refresh(db).await?;
        self.allocated = allocated;
        *view.write().await = model;
        Ok(())
    }

    // Run inside the writer's transaction. DELETE alone leaves the physical
    // high-water mark unchanged in PostgreSQL. Repack only under pressure.
    pub async fn roll(
        &self,
        db: &mut AnyConnection,
        model: &mut Model,
        policy: &Policy,
        now: i64,
    ) -> anyhow::Result<i64> {
        let count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM lakewatch_events")
            .fetch_one(&mut *db)
            .await?;
        let previously_rolled = model.rolled_reports;
        let mut keep = count;
        let mut remaining = count;
        let mut floor = 0;
        // First recover dead space. If live data still exceeds the cap, cut
        // an oldest-first batch with ~5% headroom to amortize the rewrite.
        loop {
            if keep < remaining {
                let oldest = sqlx::query_scalar::<_, i64>(
                    "SELECT seq FROM lakewatch_events ORDER BY received,seq LIMIT $1",
                )
                .bind(remaining - keep)
                .fetch_all(&mut *db)
                .await?;
                archive::remove(db, &oldest.into_iter().collect::<BTreeSet<_>>()).await?;
            }
            repack(db, self.sqlite, keep).await?;
            remaining = keep;
            if keep < count {
                let first: i64 =
                    sqlx::query_scalar("SELECT COALESCE(MIN(received),0) FROM lakewatch_events")
                        .fetch_one(&mut *db)
                        .await?;
                floor = floor.max(first);
                model.rolled_reports = previously_rolled + (count - keep) as u64;
                model.last_roll_ms = Some(now);
                model.last_roll_count = (count - keep) as u64;
            }
            model.trim_history(policy, now, floor);
            save(db, model).await?;
            let bytes = disk::allocation(db, self.sqlite).await?;
            if bytes <= self.limit {
                return Ok(bytes);
            }
            if keep > 1 {
                let target = self.limit * 95 / 100;
                keep = ((keep as i128 * target as i128 / bytes as i128) as i64).clamp(1, keep - 1);
            } else if floor != i64::MAX {
                // Even a single receipt timestamp can span many revisions.
                floor = i64::MAX;
            } else {
                return Err(CapacityExceeded.into());
            }
        }
    }
}

// All tables belong to the same transaction. Stage only the surviving
// payloads so that deleted pages do not count toward the next allocation.
async fn repack(db: &mut AnyConnection, sqlite: bool, keep: i64) -> anyhow::Result<()> {
    if !sqlite {
        archive::reclaim(db).await?;
    }
    sqlx::query("CREATE TEMP TABLE lakewatch_window AS SELECT * FROM lakewatch_events ORDER BY received DESC,seq DESC LIMIT $1")
        .bind(keep).execute(&mut *db).await?;
    sqlx::query("CREATE TEMP TABLE lakewatch_names AS SELECT * FROM lakewatch_datasets WHERE id IN (SELECT dataset_id FROM lakewatch_window)").execute(&mut *db).await?;
    sqlx::query("CREATE TEMP TABLE lakewatch_frames AS SELECT * FROM lakewatch_payloads")
        .execute(&mut *db)
        .await?;
    if sqlite {
        for name in [
            "lakewatch_events",
            "lakewatch_datasets",
            "lakewatch_payloads",
            "lakewatch_state",
        ] {
            sqlx::query(&format!("DELETE FROM {name}"))
                .execute(&mut *db)
                .await?;
        }
    } else {
        sqlx::query(
            "TRUNCATE lakewatch_events,lakewatch_datasets,lakewatch_payloads,lakewatch_state",
        )
        .execute(&mut *db)
        .await?;
    }
    for (target, source) in [
        ("lakewatch_datasets", "lakewatch_names"),
        ("lakewatch_events", "lakewatch_window"),
        ("lakewatch_payloads", "lakewatch_frames"),
    ] {
        sqlx::query(&format!(
            "INSERT INTO {target} SELECT * FROM {source} ORDER BY 1"
        ))
        .execute(&mut *db)
        .await?;
        sqlx::query(&format!("DROP TABLE {source}"))
            .execute(&mut *db)
            .await?;
    }
    Ok(())
}

#[derive(Debug)]
pub struct CapacityExceeded;
impl std::fmt::Display for CapacityExceeded {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("The storage cap cannot fit the protected reader state. Increase LAKEWATCH_STORAGE_BUDGET_MB.")
    }
}
impl std::error::Error for CapacityExceeded {}

// Checkpoint through the last retained sequence. New rows use MAX(seq)+1
// under the exclusive writer lock, including after clearing the entire log.
async fn save(db: &mut AnyConnection, model: &Model) -> anyhow::Result<()> {
    sqlx::query("INSERT INTO lakewatch_state (id,watermark,payload) VALUES (1,(SELECT COALESCE(MAX(seq),0) FROM lakewatch_events),$1)
        ON CONFLICT (id) DO UPDATE SET watermark=excluded.watermark,payload=excluded.payload")
        .bind(disk::pack(model)?).execute(db).await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::model::{CHECKPOINT, OBSERVE};
    #[tokio::test]
    async fn policy_expires_raw_reports_but_keeps_an_idle_readers_path() {
        let policy = Policy::new(7, r#"{"orders":{"days":4,"consumers":{"audit":10}}}"#).unwrap();
        assert_eq!(policy.days_for("other", "audit"), 7);
        assert!(Policy::new(0, "{}").is_err());
        assert!(Policy::new(7, r#"{"orders":{"days":0}}"#).is_err());
        sqlx::any::install_default_drivers();
        let mut db = AnyConnection::connect("sqlite::memory:").await.unwrap();
        disk::initialize(&mut db, true).await.unwrap();
        let mut cap = Capacity::new(true, &policy);
        disk::dataset_id(&mut db, "orders").await.unwrap();
        let now = 20 * DAY;
        let mut model = Model::default();
        for (i, (id, parent, consumer)) in [
            ("old", "", ""),
            ("base", "old", ""),
            ("mid", "base", ""),
            ("head", "mid", ""),
            ("base", "", "quiet"),
            ("head", "", "audit"),
        ]
        .iter()
        .enumerate()
        {
            let mut event = Event {
                event_id: i.to_string(),
                dataset: "orders".into(),
                consumer: consumer.to_string(),
                revision: id.to_string(),
                parent: parent.to_string(),
                kind: if consumer.is_empty() {
                    OBSERVE
                } else {
                    CHECKPOINT
                }
                .into(),
                bytes: consumer.is_empty().then_some(10),
                observed_head: *id == "head" && consumer.is_empty(),
                ..Default::default()
            };
            event.normalize(now).unwrap();
            let received = now - 8 * DAY;
            let body = disk::encode(&mut event);
            sqlx::query("INSERT INTO lakewatch_events(received,body_bytes,event_id,dataset_id) VALUES ($1,$2,$3,1)")
                .bind(received).bind(body.len() as i32).bind(&event.event_id).execute(&mut db).await.unwrap();
            archive::migrate_page(&mut db, vec![(i as i64 + 1, body)], false)
                .await
                .unwrap();
            model.apply(event, received);
        }
        let view = RwLock::new(model);
        cap.sweep(&mut db, &view, &policy, now).await.unwrap();
        {
            let model = view.read().await;
            assert_eq!(model.recent.len(), 1);
            assert_eq!(model.recent[0].consumer, "audit");
            let d = &model.datasets["orders"];
            assert_eq!(d.timeline.len(), 3);
            assert_eq!(d.lag("head", "base").bytes, Some(20));
        }
        cap.sweep(&mut db, &view, &policy, now + 3 * DAY)
            .await
            .unwrap();
        assert!(view.read().await.recent.is_empty());
        let payload: Vec<u8> = sqlx::query_scalar("SELECT payload FROM lakewatch_state")
            .fetch_one(&mut db)
            .await
            .unwrap();
        let restored = disk::unpack(&payload).unwrap();
        assert_eq!(
            restored.datasets["orders"].refs["main"].readers
                [&("quiet".to_string(), "".to_string())]
                .checkpoint,
            "base"
        );
    }
}
