use super::{
    AppendOutcome, Backend, Error, History, Usage, UsageQuery,
    sql_retention::{self, Capacity},
};
use crate::{
    archive, disk,
    model::Model,
    protocol::Event,
    retention::{Filter, Plan, Policy},
};
use anyhow::Context;
use chrono::Utc;
use sqlx::{AnyConnection, Connection, Row};
use tokio::sync::RwLock;

pub(super) struct Sql {
    db: AnyConnection,
    cap: Capacity,
}
impl Sql {
    pub(super) async fn open(url: &str, policy: &Policy) -> anyhow::Result<(Self, Model)> {
        let sqlite = url.starts_with("sqlite:");
        sqlx::any::install_default_drivers();
        let mut db = AnyConnection::connect(url)
            .await
            .context("connecting to event database")?;
        if sqlite {
            // Hold an exclusive writer lock for this single-process projection.
            sqlx::query("PRAGMA locking_mode=EXCLUSIVE")
                .execute(&mut db)
                .await?;
            sqlx::query("BEGIN EXCLUSIVE").execute(&mut db).await?;
            sqlx::query("COMMIT").execute(&mut db).await?;
        } else {
            let locked: i32 = sqlx::query_scalar(
                "SELECT CASE WHEN pg_try_advisory_lock(740048310) THEN 1 ELSE 0 END",
            )
            .fetch_one(&mut db)
            .await?;
            anyhow::ensure!(
                locked == 1,
                "another Lakecursor instance owns this database"
            );
        }
        disk::initialize(&mut db, sqlite).await?;
        let (mut model, mut seq) = if let Some(row) =
            sqlx::query("SELECT watermark,payload FROM lakecursor_state WHERE id=1")
                .fetch_optional(&mut db)
                .await?
        {
            (
                disk::unpack(&row.try_get::<Vec<u8>, _>("payload")?)?,
                row.try_get::<i64, _>("watermark")?,
            )
        } else {
            (Model::default(), 0i64)
        };
        // A saved projection contains only the latest pointers. Rebuild the
        // broker index from retained Kafka reports before applying new events.
        if seq > 0 && model.datasets.values().any(|d| d.format == "Kafka") {
            let mut cursor = 0i64;
            loop {
                let rows=sqlx::query(&format!("{} WHERE e.seq > $1 AND e.seq <= $2 AND d.name LIKE 'kafka:%' ORDER BY e.seq LIMIT 100", archive::SELECT))
                    .bind(cursor).bind(seq).fetch_all(&mut db).await?;
                if rows.is_empty() {
                    break;
                }
                for report in archive::read(&mut db, rows).await? {
                    cursor = report.seq;
                    model.restore_poll(&report.event, report.received, report.seq);
                }
            }
        }
        model.last_sequence = model.last_sequence.max(seq);
        loop {
            let rows = sqlx::query(&format!(
                "{} WHERE seq > $1 ORDER BY seq LIMIT 1024",
                archive::SELECT
            ))
            .bind(seq)
            .fetch_all(&mut db)
            .await?;
            if rows.is_empty() {
                break;
            }
            for report in archive::read(&mut db, rows).await? {
                seq = report.seq;
                model.apply_at(report.event, report.received, seq);
            }
        }
        if policy.ui_behavior() {
            for row in sqlx::query(
                "SELECT name,last_viewed_ms FROM lakecursor_datasets WHERE last_viewed_ms>0",
            )
            .fetch_all(&mut db)
            .await?
            {
                if let Some(d) = model.datasets.get_mut(&row.try_get::<String, _>("name")?) {
                    d.last_viewed_ms = Some(row.try_get("last_viewed_ms")?);
                }
            }
        }
        sql_retention::recent(&mut db, &mut model).await?;

        Ok((
            Self {
                db,
                cap: Capacity::from_projection(sqlite, policy, &model),
            },
            model,
        ))
    }
}
/// Encoded report headers and body are always inserted inside the caller's
/// transaction. PostgreSQL can return allocation in the same statement; SQLite
/// measures its page count after both writes.
struct ReportInsert<'a> {
    sequence: i64,
    received: i64,
    dataset_id: i32,
    event_id: &'a str,
    body: &'a [u8],
}

enum Insertion {
    Duplicate,
    Written { allocation: Option<i64> },
}

impl ReportInsert<'_> {
    async fn write(&self, db: &mut AnyConnection, sqlite: bool) -> anyhow::Result<Insertion> {
        let Self {
            sequence,
            received,
            dataset_id,
            event_id,
            body,
        } = *self;
        if sqlite {
            let added = sqlx::query(
                "INSERT INTO lakecursor_events(seq,received,dataset_id,body_bytes,event_id)
                 VALUES ($1,$2,$3,$4,$5) ON CONFLICT(event_id) DO NOTHING",
            )
            .bind(sequence)
            .bind(received)
            .bind(dataset_id)
            .bind(body.len() as i32)
            .bind(event_id)
            .execute(&mut *db)
            .await?;
            if added.rows_affected() == 0 {
                return Ok(Insertion::Duplicate);
            }
            sqlx::query("INSERT INTO lakecursor_hot(seq,payload) VALUES($1,$2)")
                .bind(sequence)
                .bind(body)
                .execute(db)
                .await?;
            Ok(Insertion::Written { allocation: None })
        } else {
            let allocation = sqlx::query_scalar::<_, i64>(&format!(
                "WITH added AS (
                   INSERT INTO lakecursor_events(seq,received,dataset_id,body_bytes,event_id)
                   VALUES($1,$2,$3,$4,$5) ON CONFLICT(event_id) DO NOTHING RETURNING seq)
                 INSERT INTO lakecursor_hot(seq,payload)
                 SELECT seq,$6 FROM added RETURNING {}",
                disk::PG_SIZE
            ))
            .bind(sequence)
            .bind(received)
            .bind(dataset_id)
            .bind(body.len() as i32)
            .bind(event_id)
            .bind(body)
            .fetch_optional(db)
            .await?;
            Ok(match allocation {
                Some(bytes) => Insertion::Written {
                    allocation: Some(bytes),
                },
                None => Insertion::Duplicate,
            })
        }
    }
}

#[tonic::async_trait]
impl Backend for Sql {
    async fn viewed(
        &mut self,
        view: &RwLock<Model>,
        policy: &Policy,
        name: &str,
        now: i64,
    ) -> anyhow::Result<bool> {
        let mut tx = self.db.begin().await?;
        let new = !self.cap.names.contains_key(name);
        if new {
            disk::dataset_id(&mut tx, name).await?;
        }
        sqlx::query("UPDATE lakecursor_datasets SET last_viewed_ms=$1 WHERE name=$2")
            .bind(now)
            .bind(name)
            .execute(&mut *tx)
            .await?;
        let mut bytes = disk::allocation(&mut tx, self.cap.sqlite).await?;
        let mut candidate = None;
        if bytes > self.cap.limit {
            let mut next = view.read().await.clone();
            bytes = self.cap.roll(&mut tx, &mut next, policy, now).await?;
            sql_retention::recent(&mut tx, &mut next).await?;
            candidate = Some(next);
        }
        let mut refreshed = self.cap.clone();
        if new || candidate.is_some() {
            refreshed.refresh(&mut tx).await?;
        }
        refreshed.allocated = bytes;
        tx.commit().await?;
        self.cap = refreshed;
        let history_reconciled = candidate.is_some();
        if let Some(next) = candidate {
            *view.write().await = next;
        }
        Ok(history_reconciled)
    }
    async fn sweep(
        &mut self,
        view: &RwLock<Model>,
        policy: &Policy,
        now: i64,
    ) -> anyhow::Result<()> {
        self.cap.sweep(&mut self.db, view, policy, now).await
    }
    async fn preview(
        &mut self,
        policy: &Policy,
        now: i64,
        filter: &Filter,
    ) -> anyhow::Result<Plan> {
        sql_retention::scan(&mut self.db, policy, now, Some(filter)).await
    }
    async fn clear(
        &mut self,
        view: &RwLock<Model>,
        policy: &Policy,
        plan: Plan,
    ) -> anyhow::Result<()> {
        self.cap
            .compact(&mut self.db, view, plan, policy, None)
            .await
    }
    async fn history_page(&mut self, oldest: bool, start: Option<i64>) -> anyhow::Result<History> {
        let db = &mut self.db;
        let mut page = History {
            oldest,
            ..Default::default()
        };
        let order = if oldest {
            "seq > $1 ORDER BY seq ASC"
        } else {
            "seq < $1 ORDER BY seq DESC"
        };
        let cursor = start.unwrap_or(if oldest { 0 } else { i64::MAX });
        let mut rows = sqlx::query(&format!("{} WHERE {order} LIMIT 101", archive::SELECT))
            .bind(cursor)
            .fetch_all(&mut *db)
            .await?;
        let more = rows.len() > 100;
        rows.truncate(100);
        for report in archive::read(db, rows).await? {
            if more {
                page.cursor = Some(report.seq);
            }
            page.reports.push((report.received, report.event));
        }
        Ok(page)
    }

    // A write, its capacity reconciliation, and any recovery checkpoint
    // share a transaction. Publish the projection only after commit succeeds.
    async fn append(
        &mut self,
        view: &RwLock<Model>,
        mut event: Event,
        policy: &Policy,
    ) -> anyhow::Result<Result<AppendOutcome, Error>> {
        let Self { db, cap } = self;
        let conflict = view.read().await.check(&event).err();
        let event_id = event.event_id.clone();
        if conflict.is_none() {
            let body = disk::encode(&mut event);
            let now = Utc::now().timestamp_millis();
            let seq = cap.next;
            let seal = seq % archive::BATCH as i64 == 0;
            let mut tx = db.begin().await?;
            let known = cap.names.get(&event.dataset).copied();
            let id = match known {
                Some(id) => id,
                None => disk::dataset_id(&mut tx, &event.dataset).await?,
            };
            let insertion = ReportInsert {
                sequence: seq,
                received: now,
                dataset_id: id,
                event_id: &event_id,
                body: &body,
            }
            .write(&mut tx, cap.sqlite)
            .await?;
            if let Insertion::Written { allocation } = insertion {
                if seal {
                    archive::seal(
                        &mut tx,
                        !cap.sqlite && seq % (5 * archive::BATCH as i64) == 0,
                    )
                    .await?;
                }
                let mut bytes = match (seal, allocation) {
                    (false, Some(bytes)) => bytes,
                    _ => disk::allocation(&mut tx, cap.sqlite).await?,
                };
                let mut rolled = None;
                if bytes > cap.limit {
                    let mut next = view.read().await.clone();
                    next.apply_at(event.clone(), now, seq);
                    bytes = match cap.roll(&mut tx, &mut next, policy, now).await {
                        Ok(bytes) => bytes,
                        Err(err) => {
                            tx.rollback().await?;
                            return Err(err);
                        }
                    };
                    sql_retention::recent(&mut tx, &mut next).await?;
                    let mut refreshed = cap.clone();
                    refreshed.next = seq + 1;
                    refreshed.refresh(&mut tx).await?;
                    refreshed.allocated = bytes;
                    rolled = Some((next, refreshed));
                }
                tx.commit().await?;
                let mut model = view.write().await;
                let history_reconciled = rolled.is_some();
                if let Some((next, refreshed)) = rolled {
                    *cap = refreshed;
                    *model = next;
                } else {
                    cap.allocated = bytes;
                    cap.next = seq + 1;
                    if known.is_none() {
                        cap.names.insert(event.dataset.clone(), id);
                    }
                    model.apply_at(event, now, seq);
                }
                return Ok(Ok(AppendOutcome::written(event_id, history_reconciled)));
            }
            // A duplicate may have registered a dataset; discard that insert.
            tx.rollback().await?;
        }
        // Preserve idempotence even if a previously valid event would now conflict.
        let rows = sqlx::query(&format!("{} WHERE event_id=$1", archive::SELECT))
            .bind(&event_id)
            .fetch_all(&mut *db)
            .await?;
        if let Some(report) = archive::read(db, rows).await?.pop() {
            if report.event == event {
                return Ok(Ok(AppendOutcome::duplicate(event_id)));
            }
            return Ok(Err(Error::Conflict(
                "event_id already used for different content",
            )));
        }
        Ok(Err(Error::Conflict(
            conflict.unwrap_or("report could not be stored"),
        )))
    }

    async fn prepare_usage(&mut self) -> anyhow::Result<UsageQuery> {
        let Self { db, cap } = self;
        let allocated = disk::allocation(db, cap.sqlite).await?;
        let (engine, bytes, id_size) = if cap.sqlite {
            ("SQLite", "length", "length(CAST(event_id AS BLOB))")
        } else {
            ("PostgreSQL", "octet_length", "octet_length(event_id)")
        };
        let rows=sqlx::query(&format!(
                "SELECT d.name AS dataset, COUNT(*) AS reports, CAST(SUM(e.body_bytes+4+{id_size}) AS BIGINT) AS raw,
                MIN(received) AS oldest, MAX(received) AS newest,CAST(SUM(e.body_bytes) AS BIGINT) AS body
                FROM lakecursor_events e JOIN lakecursor_datasets d ON e.dataset_id=d.id GROUP BY d.name"
            )).fetch_all(&mut *db).await?;
        let storage=sqlx::query(&format!(
                "SELECT CAST(COALESCE(SUM({bytes}(payload)),0)+(SELECT COALESCE(SUM({bytes}(payload)),0) FROM lakecursor_hot) AS BIGINT) AS stored,
                CAST(COALESCE(SUM(CASE WHEN entries>1 THEN entries ELSE 0 END),0) AS BIGINT) AS archived,
                COUNT(CASE WHEN entries>1 THEN 1 END) AS batches FROM lakecursor_payloads"
            )).fetch_one(&mut *db).await?;

        let mut usage = Usage {
            engine,
            allocated,
            stored: storage.try_get("stored")?,
            archived: storage.try_get("archived")?,
            batches: storage.try_get("batches")?,
            ..Default::default()
        };
        for row in rows {
            usage.add(
                row.try_get("dataset")?,
                row.try_get("reports")?,
                row.try_get("raw")?,
                row.try_get("body")?,
                row.try_get("oldest")?,
                row.try_get("newest")?,
            );
        }
        usage.saved = sqlx::query_scalar::<_, i64>(&format!(
            "SELECT CAST({bytes}(payload) AS BIGINT) FROM lakecursor_state WHERE id=1"
        ))
        .fetch_optional(&mut *db)
        .await?
        .unwrap_or(0);

        Ok(UsageQuery::Ready(usage))
    }
}
