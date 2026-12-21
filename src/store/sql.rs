use super::{Backend, Error, History, Pending, Usage};
use crate::{
    archive, disk,
    model::Model,
    protocol::{Event, Receipt},
    retention::{self, Capacity, Filter, Plan, Policy},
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
        retention::recent(&mut db, &mut model).await?;

        Ok((
            Self {
                db,
                cap: Capacity::new(sqlite, policy),
            },
            model,
        ))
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
        pending: &mut Pending,
    ) -> anyhow::Result<()> {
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
            *pending = None;
            let mut next = view.read().await.clone();
            bytes = self.cap.roll(&mut tx, &mut next, policy, now).await?;
            retention::recent(&mut tx, &mut next).await?;
            candidate = Some(next);
        }
        tx.commit().await?;
        if new || candidate.is_some() {
            self.cap.refresh(&mut self.db).await?;
        }
        if let Some(next) = candidate {
            *view.write().await = next;
        }
        self.cap.allocated = bytes;
        Ok(())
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
        retention::scan(&mut self.db, policy, now, Some(filter)).await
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
        let mut cursor = start.unwrap_or(if oldest { 0 } else { i64::MAX });
        loop {
            let rows = sqlx::query(&format!("{} WHERE {order} LIMIT 101", archive::SELECT))
                .bind(cursor)
                .fetch_all(&mut *db)
                .await?;
            let more = rows.len() == 101;
            for report in archive::read(db, rows).await? {
                let event = report.event;
                if event.kind != crate::model::HEARTBEAT && event.producer.is_empty() {
                    if page.reports.len() == 100 {
                        page.cursor = Some(cursor);
                        return Ok(page);
                    }
                    page.reports.push((report.received, event));
                }
                cursor = report.seq;
            }
            if !more {
                return Ok(page);
            }
        }
    }

    // Most PostgreSQL reports need one round trip. The server returns allocation
    // with the insert. Near the cap, keep the insert and any eviction atomic.
    async fn append(
        &mut self,
        view: &RwLock<Model>,
        mut event: Event,
        policy: &Policy,
        pending: &mut Pending,
    ) -> anyhow::Result<Result<Receipt, Error>> {
        let Self { db, cap } = self;
        let conflict = view.read().await.check(&event).err();
        let event_id = event.event_id.clone();
        if conflict.is_none() {
            let body = disk::encode(&mut event);
            let now = Utc::now().timestamp_millis();
            let seq = cap.next;
            let seal = seq % (archive::BATCH as i64) == 0;
            let known = cap.names.get(&event.dataset).copied();
            let guarded =
                cap.sqlite || known.is_none() || seal || cap.allocated + 262144 >= cap.limit;
            let mut transaction;
            let mut candidate = None;
            let mut registered = None;
            let inserted = if guarded {
                let mut tx = db.begin().await?;
                let id = if let Some(id) = known {
                    id
                } else {
                    let id = disk::dataset_id(&mut tx, &event.dataset).await?;
                    registered = Some(id);
                    id
                };
                let added = sqlx::query(
                    "INSERT INTO lakecursor_events(seq,received,dataset_id,body_bytes,event_id)
                VALUES ($1,$2,$3,$4,$5) ON CONFLICT(event_id) DO NOTHING",
                )
                .bind(seq)
                .bind(now)
                .bind(id)
                .bind(body.len() as i32)
                .bind(&event_id)
                .execute(&mut *tx)
                .await?;
                let result = if added.rows_affected() == 1 {
                    sqlx::query("INSERT INTO lakecursor_hot(seq,payload) VALUES($1,$2)")
                        .bind(seq)
                        .bind(body)
                        .execute(&mut *tx)
                        .await?;
                    if seal {
                        archive::seal(
                            &mut tx,
                            !cap.sqlite && seq % (5 * archive::BATCH as i64) == 0,
                        )
                        .await?;
                    }
                    Some(disk::allocation(&mut tx, cap.sqlite).await?)
                } else {
                    None
                };
                transaction = Some(tx);
                result
            } else {
                // The PostgreSQL fast path writes both rows or neither in one statement.
                let result = sqlx::query_scalar::<_, i64>(&format!(
                    "WITH added AS (
                INSERT INTO lakecursor_events(seq,received,dataset_id,body_bytes,event_id)
                VALUES($1,$2,$3,$4,$5) ON CONFLICT(event_id) DO NOTHING RETURNING seq)
                INSERT INTO lakecursor_hot(seq,payload)
                SELECT seq,$6 FROM added RETURNING {}",
                    disk::PG_SIZE
                ))
                .bind(seq)
                .bind(now)
                .bind(known)
                .bind(body.len() as i32)
                .bind(&event_id)
                .bind(body)
                .fetch_optional(&mut *db)
                .await?;
                transaction = if result.is_some_and(|bytes| bytes > cap.limit) {
                    Some(db.begin().await?)
                } else {
                    None
                };
                result
            };
            if let Some(mut bytes) = inserted {
                if bytes > cap.limit {
                    *pending = None;
                    let mut next = view.read().await.clone();
                    next.apply_at(event.clone(), now, seq);
                    let conn = transaction
                        .as_deref_mut()
                        .context("rollover requires a transaction")?;
                    bytes = cap.roll(conn, &mut next, policy, now).await?;
                    retention::recent(conn, &mut next).await?;
                    cap.refresh(conn).await?;
                    candidate = Some(next);
                }
                if let Some(tx) = transaction {
                    tx.commit().await?;
                }
                cap.allocated = bytes;
                if candidate.is_none() {
                    cap.next += 1;
                    if let Some(id) = registered {
                        cap.names.insert(event.dataset.clone(), id);
                    }
                }
                let mut model = view.write().await;
                if let Some(next) = candidate {
                    *model = next;
                } else {
                    model.apply_at(event, now, seq);
                }
                return Ok(Ok(Receipt {
                    event_id,
                    duplicate: false,
                }));
            }
        }
        // Preserve idempotence even if a previously valid event would now conflict.
        let rows = sqlx::query(&format!("{} WHERE event_id=$1", archive::SELECT))
            .bind(&event_id)
            .fetch_all(&mut *db)
            .await?;
        if let Some(report) = archive::read(db, rows).await?.pop() {
            if report.event == event {
                return Ok(Ok(Receipt {
                    event_id,
                    duplicate: true,
                }));
            }
            return Ok(Err(Error::Conflict(
                "event_id already used for different content",
            )));
        }
        Ok(Err(Error::Conflict(
            conflict.unwrap_or("report could not be stored"),
        )))
    }

    async fn usage(&mut self) -> anyhow::Result<Usage> {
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

        Ok(usage)
    }
}
