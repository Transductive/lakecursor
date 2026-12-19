use crate::{
    model::Model,
    protocol::{Event, Receipt},
    retention::{self, Filter, Plan, Policy},
};
use anyhow::Context;
use chrono::Utc;
use serde_json::{Value, json};
use sqlx::{AnyConnection, Connection, Row};
use std::sync::Arc;
use tokio::sync::{RwLock, mpsc, oneshot};

#[derive(Debug)]
pub enum Error {
    Invalid(&'static str),
    Conflict(&'static str),
    Unavailable,
}

type Reply = oneshot::Sender<Result<Receipt, Error>>;

enum Command {
    Report(Box<Event>, Reply),
    Admin(Action, oneshot::Sender<Result<Value, Error>>),
}
pub enum Action {
    Usage,
    Preview(Filter),
    Confirm(String),
}
#[derive(Clone)]
pub struct Store {
    pub(crate) view: Arc<RwLock<Model>>,
    tx: mpsc::Sender<Command>,
    pub policy: Arc<Policy>,
}

impl Store {
    pub async fn open(url: &str) -> anyhow::Result<Self> {
        Self::open_with_policy(url, Policy::new(7, "{}")?).await
    }
    pub async fn open_with_policy(url: &str, policy: Policy) -> anyhow::Result<Self> {
        let sqlite = url.starts_with("sqlite:");
        sqlx::any::install_default_drivers();
        let mut db = AnyConnection::connect(url)
            .await
            .context("connecting to event database")?;
        let sequence = if url.starts_with("sqlite:") {
            // Hold an exclusive writer lock for this single-process projection.
            sqlx::query("PRAGMA locking_mode=EXCLUSIVE")
                .execute(&mut db)
                .await?;
            sqlx::query("BEGIN EXCLUSIVE").execute(&mut db).await?;
            sqlx::query("COMMIT").execute(&mut db).await?;
            "INTEGER PRIMARY KEY"
        } else {
            let locked: i32 = sqlx::query_scalar(
                "SELECT CASE WHEN pg_try_advisory_lock(740048310) THEN 1 ELSE 0 END",
            )
            .fetch_one(&mut db)
            .await?;
            anyhow::ensure!(locked == 1, "another Lakewatch instance owns this database");
            "BIGSERIAL PRIMARY KEY"
        };
        sqlx::query(&format!("CREATE TABLE IF NOT EXISTS lakewatch_events (
            seq {sequence}, event_id TEXT UNIQUE NOT NULL, received BIGINT NOT NULL, payload TEXT NOT NULL
        )")).execute(&mut db).await?;
        sqlx::query("CREATE TABLE IF NOT EXISTS lakewatch_state (id INTEGER PRIMARY KEY, watermark BIGINT NOT NULL, payload TEXT NOT NULL)").execute(&mut db).await?;
        let (mut model, mut seq) = if let Some(row) =
            sqlx::query("SELECT watermark,payload FROM lakewatch_state WHERE id=1")
                .fetch_optional(&mut db)
                .await?
        {
            (
                serde_json::from_str::<Model>(&row.try_get::<String, _>("payload")?)?,
                row.try_get::<i64, _>("watermark")?,
            )
        } else {
            (Model::default(), 0i64)
        };
        loop {
            let rows=sqlx::query("SELECT seq,received,payload FROM lakewatch_events WHERE seq > $1 ORDER BY seq LIMIT 1024").bind(seq).fetch_all(&mut db).await?;
            if rows.is_empty() {
                break;
            }
            for row in rows {
                seq = row.try_get("seq")?;
                let event: Event = serde_json::from_str(&row.try_get::<String, _>("payload")?)?;
                model.apply(event, row.try_get("received")?);
            }
        }
        retention::recent(&mut db, &mut model).await?;
        let view = Arc::new(RwLock::new(model));
        let (tx, mut rx) = mpsc::channel::<Command>(256);
        let policy = Arc::new(policy);
        let rules = policy.clone();
        retention::sweep(&mut db, &view, &policy, Utc::now().timestamp_millis()).await?;
        let projection = view.clone();
        // A disconnected caller must never cancel a write between commit and projection.
        tokio::spawn(async move {
            let mut pending: Option<(String, i64, Plan)> = None;
            let period = std::time::Duration::from_secs(3600);
            let mut timer = tokio::time::interval_at(tokio::time::Instant::now() + period, period);
            loop {
                let cmd = tokio::select! {
                    _=timer.tick()=>{
                        pending=None;
                        if let Err(err)=retention::sweep(&mut db,&projection,&rules,Utc::now().timestamp_millis()).await {
                            eprintln!("retention failed, restart to recover: {err}");
                            break;
                        }
                        continue;
                    }
                    cmd=rx.recv()=>cmd,
                };
                let (event, reply) = match cmd {
                    None => break,
                    Some(Command::Report(event, reply)) => (*event, reply),
                    Some(Command::Admin(action, reply)) => {
                        let modifying = matches!(action, Action::Confirm(_));
                        match admin(&mut db, &projection, &rules, sqlite, &mut pending, action)
                            .await
                        {
                            Ok(result) => {
                                let _ = reply.send(result);
                            }
                            Err(err) => {
                                eprintln!("storage operation failed: {err}");
                                let _ = reply.send(Err(Error::Unavailable));
                                if modifying {
                                    break;
                                }
                            }
                        }
                        continue;
                    }
                };
                match append(&mut db, &projection, event).await {
                    Ok(result) => {
                        let _ = reply.send(result);
                    }
                    Err(err) => {
                        eprintln!("event log unavailable, restart to recover: {err}");
                        let _ = reply.send(Err(Error::Unavailable));
                        break;
                    }
                }
            }
        });
        Ok(Self { view, tx, policy })
    }

    pub async fn report(&self, mut e: Event) -> Result<Receipt, Error> {
        e.normalize(Utc::now().timestamp_millis())
            .map_err(Error::Invalid)?;
        let (tx, rx) = oneshot::channel();
        self.tx
            .send(Command::Report(Box::new(e), tx))
            .await
            .map_err(|_| Error::Unavailable)?;
        rx.await.map_err(|_| Error::Unavailable)?
    }

    pub async fn admin(&self, action: Action) -> Result<Value, Error> {
        let (tx, rx) = oneshot::channel();
        self.tx
            .send(Command::Admin(action, tx))
            .await
            .map_err(|_| Error::Unavailable)?;
        rx.await.map_err(|_| Error::Unavailable)?
    }
    pub fn available(&self) -> bool {
        !self.tx.is_closed()
    }
}

async fn append(
    db: &mut AnyConnection,
    view: &RwLock<Model>,
    event: Event,
) -> anyhow::Result<Result<Receipt, Error>> {
    let mut compact = serde_json::to_value(&event)?;
    if let Some(fields) = compact.as_object_mut() {
        fields.retain(|_, v| !v.is_null() && v.as_bool() != Some(false) && v.as_str() != Some(""));
    }
    let payload = serde_json::to_string(&compact)?;
    let event_id = event.event_id.clone();
    let old: Option<String> =
        sqlx::query_scalar("SELECT payload FROM lakewatch_events WHERE event_id=$1")
            .bind(&event_id)
            .fetch_optional(&mut *db)
            .await?;
    if let Some(old) = old {
        if serde_json::from_str::<Event>(&old)? != event {
            return Ok(Err(Error::Conflict(
                "event_id already used for different content",
            )));
        }
        return Ok(Ok(Receipt {
            event_id,
            duplicate: true,
        }));
    }
    if let Err(msg) = view.read().await.check(&event) {
        return Ok(Err(Error::Conflict(msg)));
    }
    let now = Utc::now().timestamp_millis();
    sqlx::query("INSERT INTO lakewatch_events (event_id,received,payload) VALUES ($1,$2,$3)")
        .bind(&event_id)
        .bind(now)
        .bind(payload)
        .execute(db)
        .await?;
    view.write().await.apply(event, now);
    Ok(Ok(Receipt {
        event_id,
        duplicate: false,
    }))
}

async fn admin(
    db: &mut AnyConnection,
    view: &RwLock<Model>,
    policy: &Policy,
    sqlite: bool,
    pending: &mut Option<(String, i64, Plan)>,
    action: Action,
) -> anyhow::Result<Result<Value, Error>> {
    let now = Utc::now().timestamp_millis();
    match action {
        Action::Usage => {
            let (engine, allocated, bytes) = if sqlite {
                let pages: i64 = sqlx::query_scalar("PRAGMA page_count")
                    .fetch_one(&mut *db)
                    .await?;
                let size: i64 = sqlx::query_scalar("PRAGMA page_size")
                    .fetch_one(&mut *db)
                    .await?;
                ("SQLite", pages * size, "length(CAST(payload AS BLOB))")
            } else {
                let size:i64=sqlx::query_scalar("SELECT pg_total_relation_size('lakewatch_events') + pg_total_relation_size('lakewatch_state')").fetch_one(&mut *db).await?;
                ("PostgreSQL", size, "octet_length(payload)")
            };
            let dataset = if sqlite {
                "json_extract(payload,'$.dataset')"
            } else {
                "(payload::json->>'dataset')"
            };
            let rows=sqlx::query(&format!(
                "SELECT {dataset} AS dataset, COUNT(*) AS reports, CAST(SUM({bytes}) AS BIGINT) AS raw,
                 MIN(received) AS oldest FROM lakewatch_events GROUP BY 1"
            )).fetch_all(&mut *db).await?;
            let mut totals = std::collections::BTreeMap::new();
            let mut oldest = None;
            let mut report_count = 0;
            let mut report_bytes = 0;
            for row in rows {
                let reports: i64 = row.try_get("reports")?;
                let raw: i64 = row.try_get("raw")?;
                let first: i64 = row.try_get("oldest")?;
                report_count += reports;
                report_bytes += raw;
                oldest = Some(oldest.map_or(first, |t: i64| t.min(first)));
                totals.insert(row.try_get::<String, _>("dataset")?, (reports, raw));
            }
            let saved: i64 = sqlx::query_scalar(&format!(
                "SELECT CAST({bytes} AS BIGINT) FROM lakewatch_state WHERE id=1"
            ))
            .fetch_optional(&mut *db)
            .await?
            .unwrap_or(0);
            let model = view.read().await;
            let tables: Vec<_> = model
                .datasets
                .iter()
                .map(|(name, d)| {
                    let consumers: std::collections::BTreeMap<_, _> = d
                        .refs
                        .values()
                        .flat_map(|b| b.readers.keys())
                        .map(|(c, _)| (c, policy.days_for(name, c)))
                        .collect();
                    let (reports, raw) = totals.get(name).copied().unwrap_or_default();
                    json!({
                        "name":name,"days":policy.days_for(name,""),"consumers":consumers,
                        "revisions":d.timeline.len(),"reports":reports,"report_bytes":raw
                    })
                })
                .collect();
            Ok(Ok(json!({
                "engine":engine,"allocated_bytes":allocated,"reports":report_count,
                "report_bytes":report_bytes,"oldest_ms":oldest,"state_bytes":saved,
                "tables":tables,"policy":policy
            })))
        }
        Action::Preview(filter) => {
            let plan = retention::scan(db, policy, now, Some(&filter)).await?;
            let token = format!("{:032x}", rand::random::<u128>());
            let result = json!({"reports":plan.ids.len(),"bytes":plan.bytes,"token":token});
            *pending = Some((token, now, plan));
            Ok(Ok(result))
        }
        Action::Confirm(token) => {
            if pending
                .as_ref()
                .is_none_or(|(key, ts, _)| token != *key || now - *ts > 120000)
            {
                return Ok(Err(Error::Conflict(
                    "Preview expired. Review the selection again.",
                )));
            }
            let (_, _, plan) = pending.take().unwrap();
            let count = plan.ids.len();
            if count > 0 {
                retention::compact(db, view, plan, None).await?;
            }
            Ok(Ok(json!({"cleared":count})))
        }
    }
}
