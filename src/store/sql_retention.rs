use crate::{
    archive, disk,
    model::Model,
    retention::{CapacityExceeded, Evicted, Filter, Plan, Policy},
};
use sqlx::{AnyConnection, Connection, Row};
use std::collections::{BTreeSet, HashMap};
use tokio::sync::RwLock;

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

pub async fn scan(
    db: &mut AnyConnection,
    policy: &Policy,
    now: i64,
    filter: Option<&Filter>,
) -> anyhow::Result<Plan> {
    let cutoff = policy.cutoff(now, filter);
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
            if policy.eligible(&e, received, now, filter) {
                plan.ids.push(seq);
                plan.bytes += report.size;
            }
        }
    }
    Ok(plan)
}

/// The writer tracks allocated bytes, including index pages, independently
/// from the report payload size shown in the table breakdown.
#[derive(Clone)]
pub(super) struct Capacity {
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
    pub(super) fn from_projection(sqlite: bool, policy: &Policy, model: &Model) -> Self {
        let mut cap = Self::new(sqlite, policy);
        cap.next = model.last_sequence + 1;
        cap
    }
    pub(crate) async fn refresh(&mut self, db: &mut AnyConnection) -> anyhow::Result<()> {
        let next =
            sqlx::query_scalar::<_, i64>("SELECT COALESCE(MAX(seq),0) FROM (SELECT MAX(seq) AS seq FROM lakecursor_events UNION ALL SELECT watermark FROM lakecursor_state) AS watermarks")
                .fetch_one(&mut *db)
                .await?
                + 1;
        self.next = self.next.max(next);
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
        model.forget_polls(|seq| plan.ids.binary_search(&seq).is_ok());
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
        let mut refreshed = self.clone();
        refreshed.refresh(&mut tx).await?;
        refreshed.allocated = allocated;
        tx.commit().await?;
        *self = refreshed;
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
                model.forget_polls(|seq| ids.contains(&seq));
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

// The checkpoint covers every applied report, including those removed by retention.
// New sequence numbers never reuse a cursor from a previously cleared log.
async fn save(db: &mut AnyConnection, model: &Model) -> anyhow::Result<()> {
    sqlx::query(
        "INSERT INTO lakecursor_state (id,watermark,payload) VALUES (1,$1,$2)
        ON CONFLICT (id) DO UPDATE SET watermark=excluded.watermark,payload=excluded.payload",
    )
    .bind(model.last_sequence)
    .bind(disk::pack(model)?)
    .execute(db)
    .await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        model::{CHECKPOINT, OBSERVE},
        protocol::Event,
        retention::DAY,
    };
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
            model.apply_at(event, received, i as i64 + 1);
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
