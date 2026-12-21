use crate::{
    archive, disk,
    model::{CHECKPOINT, MINUTE, Model, PROCESSED, PROGRESS, Reader},
    protocol::Event,
};
use serde::{Deserialize, Serialize};
use sqlx::{AnyConnection, Connection, Row};
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use tokio::sync::RwLock;

pub(crate) const DAY: i64 = 1440 * MINUTE;
#[derive(Clone, Copy, Debug, Serialize, PartialEq, Eq, clap::ValueEnum)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum EvictionPolicy {
    #[value(name = "OLDEST_FIRST")]
    OldestFirst,
    #[value(name = "UI_BEHAVIOR")]
    UiBehavior,
}
#[derive(Serialize)]
pub struct Policy {
    pub days: u32,
    pub tables: BTreeMap<String, Rule>,
    pub budget_mb: u32,
    pub eviction_policy: EvictionPolicy,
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
            eviction_policy: EvictionPolicy::OldestFirst,
        })
    }
    pub(crate) fn ui_behavior(&self) -> bool {
        self.eviction_policy == EvictionPolicy::UiBehavior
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

// A table can lose newer reports than its neighbours. Include sequence in
// the boundary so reports arriving in the same millisecond stay ordered.
#[derive(Default)]
pub(crate) struct Evicted {
    through: HashMap<String, (i64, i64)>,
    all: bool,
}
impl Evicted {
    pub(crate) fn record(&mut self, name: &str, received: i64, seq: i64) {
        let key = (received, seq);
        if let Some(last) = self.through.get_mut(name) {
            *last = (*last).max(key);
        } else {
            self.through.insert(name.to_string(), key);
        }
    }
}

impl Model {
    pub(crate) fn trim_history(&mut self, policy: &Policy, now: i64, evicted: &Evicted) {
        for (name, d) in &mut self.datasets {
            let cutoff = now - i64::from(policy.days_for(name, "")) * DAY;
            let boundary = evicted.through.get(name);
            let heads: HashSet<_> = d.refs.values().map(|b| b.head.as_str()).collect();
            let positions: HashSet<_> = d
                .refs
                .values()
                .flat_map(|b| {
                    b.readers
                        .values()
                        .flat_map(|r| [r.checkpoint.as_str(), r.processed.as_str()])
                })
                .collect();
            // The reader already owns its pointer. No reader or pace sample
            // retains a chain of revisions. Preserve source-confirmed expiry
            // on a position even if its other metadata ages out.
            let mut removed = HashSet::new();
            d.revisions.retain(|id, r| {
                let retain = heads.contains(id.as_str())
                    || (!evicted.all
                        && r.last_received >= cutoff
                        && !boundary.is_some_and(|&end| (r.last_received, r.last_seq) <= end));
                if retain {
                    return true;
                }
                if r.evicted || r.observed.is_some() {
                    removed.insert(id.clone());
                }
                if r.expired && positions.contains(id.as_str()) {
                    *r = crate::model::Revision {
                        expired: true,
                        evicted: removed.contains(id),
                        ..Default::default()
                    };
                    return true;
                }
                false
            });
            d.timeline
                .retain(|(_, _, id)| d.revisions.get(id).is_some_and(|r| r.observed.is_some()));
            // Keep one marker at each retained edge, never a list of old IDs.
            let mut edges = BTreeMap::new();
            for r in d.revisions.values_mut() {
                r.children = 0;
                if !r.parent.is_empty() {
                    *edges.entry(r.parent.clone()).or_default() += 1usize;
                }
            }
            for (id, children) in edges {
                let was_removed = removed.contains(&id);
                let node = d.revisions.entry(id).or_default();
                node.children = children;
                node.evicted |= was_removed;
            }
        }
        self.processed_minutes
            .retain(|minute, _| *minute >= now / MINUTE - 1440);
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
    Processed,
    Checkpoints,
    Metadata,
}
fn category(e: &Event) -> Category {
    match e.kind.as_str() {
        PROGRESS => Category::Progress,
        PROCESSED => Category::Processed,
        CHECKPOINT => Category::Checkpoints,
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
            sqlx::query_scalar::<_, i64>("SELECT COALESCE(MAX(seq),0) FROM lakecursor_events")
                .fetch_one(&mut *db)
                .await?
                + 1;
        self.names.clear();
        for row in sqlx::query("SELECT id,name FROM lakecursor_datasets")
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
            model.trim_history(policy, now, &Evicted::default());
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
        delete_headers(&mut tx, &plan.ids).await?;
        sqlx::query("DELETE FROM lakecursor_datasets WHERE last_viewed_ms=0 AND id NOT IN (SELECT dataset_id FROM lakecursor_events)").execute(&mut *tx).await?;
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
        let count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM lakecursor_events")
            .fetch_one(&mut *db)
            .await?;
        let previously_rolled = model.rolled_reports;
        let mut keep = count;
        let mut remaining = count;
        let mut evicted = Evicted::default();
        // Select once per pass. Delete exactly those headers and payloads
        // before rebuilding the tables, even when batches mix datasets.
        loop {
            if keep < remaining {
                let order = if policy.ui_behavior() {
                    "d.last_viewed_ms,"
                } else {
                    ""
                };
                let rows = sqlx::query(&format!(
                    "SELECT e.seq,e.received,d.name FROM lakecursor_events e
                     JOIN lakecursor_datasets d ON e.dataset_id=d.id
                     ORDER BY {order}e.received,e.seq LIMIT $1"
                ))
                .bind(remaining - keep)
                .fetch_all(&mut *db)
                .await?;
                let mut ids = BTreeSet::new();
                for row in rows {
                    let seq = row.try_get("seq")?;
                    evicted.record(
                        &row.try_get::<String, _>("name")?,
                        row.try_get("received")?,
                        seq,
                    );
                    ids.insert(seq);
                }
                archive::remove(db, &ids).await?;
                delete_headers(db, &ids.into_iter().collect::<Vec<_>>()).await?;
            }
            repack(db, self.sqlite).await?;
            remaining = keep;
            if keep < count {
                model.rolled_reports = previously_rolled + (count - keep) as u64;
                model.last_roll_ms = Some(now);
                model.last_roll_count = (count - keep) as u64;
            }
            model.trim_history(policy, now, &evicted);
            save(db, model).await?;
            let bytes = disk::allocation(db, self.sqlite).await?;
            if bytes <= self.limit {
                return Ok(bytes);
            }
            if keep > 1 {
                let target = self.limit * 95 / 100;
                keep = ((keep as i128 * target as i128 / bytes as i128) as i64).clamp(1, keep - 1);
            } else if !evicted.all {
                // Discard any remaining unprotected projection history.
                evicted.all = true;
            } else {
                return Err(CapacityExceeded.into());
            }
        }
    }
}

async fn delete_headers(db: &mut AnyConnection, ids: &[i64]) -> anyhow::Result<()> {
    for chunk in ids.chunks(500) {
        let list = chunk
            .iter()
            .map(i64::to_string)
            .collect::<Vec<_>>()
            .join(",");
        sqlx::query(&format!(
            "DELETE FROM lakecursor_events WHERE seq IN ({list})"
        ))
        .execute(&mut *db)
        .await?;
    }
    Ok(())
}

// All tables belong to the same transaction. Stage only the surviving
// payloads so that deleted pages do not count toward the next allocation.
async fn repack(db: &mut AnyConnection, sqlite: bool) -> anyhow::Result<()> {
    if !sqlite {
        archive::reclaim(db).await?;
    }
    sqlx::query("CREATE TEMP TABLE lakecursor_window AS SELECT * FROM lakecursor_events")
        .execute(&mut *db)
        .await?;
    sqlx::query("CREATE TEMP TABLE lakecursor_names AS SELECT * FROM lakecursor_datasets WHERE last_viewed_ms>0 OR id IN (SELECT dataset_id FROM lakecursor_window)").execute(&mut *db).await?;
    sqlx::query("CREATE TEMP TABLE lakecursor_frames AS SELECT * FROM lakecursor_payloads")
        .execute(&mut *db)
        .await?;
    if sqlite {
        for name in [
            "lakecursor_events",
            "lakecursor_datasets",
            "lakecursor_payloads",
            "lakecursor_state",
        ] {
            sqlx::query(&format!("DELETE FROM {name}"))
                .execute(&mut *db)
                .await?;
        }
    } else {
        sqlx::query(
            "TRUNCATE lakecursor_events,lakecursor_datasets,lakecursor_payloads,lakecursor_state",
        )
        .execute(&mut *db)
        .await?;
    }
    for (target, source) in [
        ("lakecursor_datasets", "lakecursor_names"),
        ("lakecursor_events", "lakecursor_window"),
        ("lakecursor_payloads", "lakecursor_frames"),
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
        f.write_str("The storage cap cannot fit the protected reader state. Increase LAKECURSOR_STORAGE_BUDGET_MB.")
    }
}
impl std::error::Error for CapacityExceeded {}

// Checkpoint through the last retained sequence. New rows use MAX(seq)+1
// under the exclusive writer lock, including after clearing the entire log.
async fn save(db: &mut AnyConnection, model: &Model) -> anyhow::Result<()> {
    sqlx::query("INSERT INTO lakecursor_state (id,watermark,payload) VALUES (1,(SELECT COALESCE(MAX(seq),0) FROM lakecursor_events),$1)
        ON CONFLICT (id) DO UPDATE SET watermark=excluded.watermark,payload=excluded.payload")
        .bind(disk::pack(model)?).execute(db).await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::model::{CHECKPOINT, OBSERVE};
    #[tokio::test]
    async fn policy_keeps_an_idle_pointer_without_pinning_ancestry() {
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
            sqlx::query("INSERT INTO lakecursor_events(received,body_bytes,event_id,dataset_id) VALUES ($1,$2,$3,1)")
                .bind(received).bind(body.len() as i32).bind(&event.event_id).execute(&mut db).await.unwrap();
            sqlx::query("INSERT INTO lakecursor_hot(seq,payload) VALUES ($1,$2)")
                .bind(i as i64 + 1)
                .bind(body)
                .execute(&mut db)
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
            assert_eq!(d.timeline.len(), 1);
            let lag = d.lag("head", "base");
            assert!(lag.history_evicted && !lag.diverged);
            assert_eq!(lag.revisions, None);
            assert_eq!(lag.bytes, None);
            assert!(!d.revisions.contains_key("base"));
        }
        cap.sweep(&mut db, &view, &policy, now + 3 * DAY)
            .await
            .unwrap();
        assert!(view.read().await.recent.is_empty());
        let payload: Vec<u8> = sqlx::query_scalar("SELECT payload FROM lakecursor_state")
            .fetch_one(&mut db)
            .await
            .unwrap();
        let restored = disk::unpack(&payload).unwrap();
        assert!(
            restored.datasets["orders"]
                .lag("head", "base")
                .history_evicted
        );
        assert_eq!(
            restored.datasets["orders"].refs["main"].readers
                [&("quiet".to_string(), "".to_string())]
                .checkpoint,
            "base"
        );
    }
}
