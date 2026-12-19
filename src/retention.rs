use crate::{
    model::{CHECKPOINT, HEARTBEAT, MINUTE, Model, PROGRESS, Reader},
    protocol::Event,
};
use serde::{Deserialize, Serialize};
use sqlx::{AnyConnection, Connection, Row};
use std::collections::{BTreeMap, HashSet};
use tokio::sync::RwLock;

const DAY: i64 = 1440 * MINUTE;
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
    fn trim_history(&mut self, policy: &Policy, now: i64) {
        for (name, d) in &mut self.datasets {
            let cutoff = now - i64::from(policy.days_for(name, "")) * DAY;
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
    for row in
        sqlx::query("SELECT received,payload FROM lakewatch_events ORDER BY seq DESC LIMIT 100")
            .fetch_all(db)
            .await?
    {
        let mut e: Event = serde_json::from_str(&row.try_get::<String, _>("payload")?)?;
        e.timestamp_ms.get_or_insert(row.try_get("received")?);
        model.recent.push_back(e);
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
    fn matches(&self, e: &Event) -> bool {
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
        let rows=sqlx::query("SELECT seq,received,payload FROM lakewatch_events WHERE received < $1 AND seq > $2 ORDER BY seq LIMIT 1024").bind(cutoff).bind(seq).fetch_all(&mut *db).await?;
        if rows.is_empty() {
            break;
        }
        for row in rows {
            seq = row.try_get("seq")?;
            let received: i64 = row.try_get("received")?;
            let raw: String = row.try_get("payload")?;
            let e: Event = serde_json::from_str(&raw)?;
            let eligible = match filter {
                Some(f) => f.matches(&e),
                None => received < now - DAY * i64::from(policy.days_for(&e.dataset, &e.consumer)),
            };
            if eligible {
                plan.ids.push(seq);
                plan.bytes += raw.len();
            }
        }
    }
    Ok(plan)
}

pub async fn sweep(
    db: &mut AnyConnection,
    view: &RwLock<Model>,
    policy: &Policy,
    now: i64,
) -> anyhow::Result<()> {
    let plan = scan(db, policy, now, None).await?;
    compact(db, view, plan, Some((policy, now))).await
}

// Only the single writer may call this. The state and pruned log change atomically.
// Store the remaining high watermark because SQLite may reuse a deleted last rowid.
pub async fn compact(
    db: &mut AnyConnection,
    view: &RwLock<Model>,
    plan: Plan,
    sweep: Option<(&Policy, i64)>,
) -> anyhow::Result<()> {
    let mut model = view.read().await.clone();
    let before: usize = model.datasets.values().map(|d| d.timeline.len()).sum();
    if let Some((policy, now)) = sweep {
        model.trim_history(policy, now);
    }
    if plan.ids.is_empty()
        && before
            == model
                .datasets
                .values()
                .map(|d| d.timeline.len())
                .sum::<usize>()
    {
        return Ok(());
    }
    let state = serde_json::to_string(&model)?;
    let mut tx = db.begin().await?;
    for chunk in plan.ids.chunks(500) {
        // All ids are integers selected directly from this log.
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
    sqlx::query("INSERT INTO lakewatch_state (id,watermark,payload) VALUES (1,(SELECT COALESCE(MAX(seq),0) FROM lakewatch_events),$1)
        ON CONFLICT (id) DO UPDATE SET watermark=excluded.watermark,payload=excluded.payload")
        .bind(state).execute(&mut *tx).await?;
    recent(&mut tx, &mut model).await?;
    tx.commit().await?;
    *view.write().await = model;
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
        sqlx::query(
            "CREATE TABLE lakewatch_events(seq INTEGER PRIMARY KEY,received BIGINT,payload TEXT)",
        )
        .execute(&mut db)
        .await
        .unwrap();
        sqlx::query(
            "CREATE TABLE lakewatch_state(id INTEGER PRIMARY KEY,watermark BIGINT,payload TEXT)",
        )
        .execute(&mut db)
        .await
        .unwrap();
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
            sqlx::query("INSERT INTO lakewatch_events(received,payload) VALUES ($1,$2)")
                .bind(received)
                .bind(serde_json::to_string(&event).unwrap())
                .execute(&mut db)
                .await
                .unwrap();
            model.apply(event, received);
        }
        let view = RwLock::new(model);
        sweep(&mut db, &view, &policy, now).await.unwrap();
        {
            let model = view.read().await;
            assert_eq!(model.recent.len(), 1);
            assert_eq!(model.recent[0].consumer, "audit");
            let d = &model.datasets["orders"];
            assert_eq!(d.timeline.len(), 3);
            assert_eq!(d.lag("head", "base").bytes, Some(20));
        }
        sweep(&mut db, &view, &policy, now + 3 * DAY).await.unwrap();
        assert!(view.read().await.recent.is_empty());
        let payload: String = sqlx::query_scalar("SELECT payload FROM lakewatch_state")
            .fetch_one(&mut db)
            .await
            .unwrap();
        let restored: Model = serde_json::from_str(&payload).unwrap();
        assert_eq!(
            restored.datasets["orders"].refs["main"].readers
                [&("quiet".to_string(), "".to_string())]
                .checkpoint,
            "base"
        );
    }
}
