use crate::{
    disk,
    model::Model,
    protocol::{Event, Receipt},
    retention::{self, Capacity, CapacityExceeded, Filter, Plan, Policy},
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
    Full,
}

type Reply = oneshot::Sender<Result<Receipt, Error>>;

#[derive(Default)]
pub(crate) struct History {
    pub reports: Vec<(i64, Event)>,
    pub cursor: Option<i64>,
    pub oldest: bool,
}

async fn history_page(
    db: &mut AnyConnection,
    oldest: bool,
    start: Option<i64>,
) -> anyhow::Result<History> {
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
        let rows=sqlx::query(&format!("SELECT seq,received,event_id,dataset,payload FROM lakewatch_events WHERE {order} LIMIT 101"))
            .bind(cursor).fetch_all(&mut *db).await?;
        let more = rows.len() == 101;
        for row in rows {
            let event = disk::decode(&row)?;
            if event.kind != crate::model::HEARTBEAT && event.producer.is_empty() {
                if page.reports.len() == 100 {
                    page.cursor = Some(cursor);
                    return Ok(page);
                }
                page.reports.push((row.try_get("received")?, event));
            }
            cursor = row.try_get("seq")?;
        }
        if !more {
            return Ok(page);
        }
    }
}

enum Command {
    History(bool, Option<i64>, oneshot::Sender<Result<History, Error>>),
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
            anyhow::ensure!(locked == 1, "another Lakewatch instance owns this database");
        }
        disk::initialize(&mut db, sqlite).await?;
        let (mut model, mut seq) = if let Some(row) =
            sqlx::query("SELECT watermark,payload FROM lakewatch_state WHERE id=1")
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
            let rows=sqlx::query("SELECT seq,received,dataset,event_id,payload FROM lakewatch_events WHERE seq > $1 ORDER BY seq LIMIT 1024").bind(seq).fetch_all(&mut db).await?;
            if rows.is_empty() {
                break;
            }
            for row in rows {
                seq = row.try_get("seq")?;
                let event = disk::decode(&row)?;
                model.apply(event, row.try_get("received")?);
            }
        }
        retention::recent(&mut db, &mut model).await?;
        let view = Arc::new(RwLock::new(model));
        let (tx, mut rx) = mpsc::channel::<Command>(256);
        let policy = Arc::new(policy);
        let rules = policy.clone();
        let mut cap = Capacity::new(sqlite, &policy);
        cap.sweep(&mut db, &view, &policy, Utc::now().timestamp_millis())
            .await?;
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
                        if let Err(err)=cap.sweep(&mut db,&projection,&rules,Utc::now().timestamp_millis()).await {
                            if err.is::<CapacityExceeded>() {
                                eprintln!("cleanup rolled back: {err}");
                                continue;
                            }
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
                    Some(Command::History(oldest, start, reply)) => {
                        let _ = reply.send(
                            history_page(&mut db, oldest, start)
                                .await
                                .map_err(|_| Error::Unavailable),
                        );
                        continue;
                    }
                    Some(Command::Admin(action, reply)) => {
                        let modifying = matches!(action, Action::Confirm(_));
                        match admin(&mut db, &projection, &rules, &mut cap, &mut pending, action)
                            .await
                        {
                            Ok(result) => {
                                let _ = reply.send(result);
                            }
                            Err(err) if err.is::<CapacityExceeded>() => {
                                let _ = reply.send(Err(Error::Full));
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
                match append(&mut db, &projection, event, &rules, &mut cap, &mut pending).await {
                    Ok(result) => {
                        let _ = reply.send(result);
                    }
                    Err(err) if err.is::<CapacityExceeded>() => {
                        let _ = reply.send(Err(Error::Full));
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

    pub(crate) async fn history(&self, oldest: bool, start: Option<i64>) -> Result<History, Error> {
        let (tx, rx) = oneshot::channel();
        self.tx
            .send(Command::History(oldest, start, tx))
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

// Most PostgreSQL reports need one round trip. The server returns allocation
// with the insert. Near the cap, keep the insert and any eviction atomic.
async fn append(
    db: &mut AnyConnection,
    view: &RwLock<Model>,
    mut event: Event,
    policy: &Policy,
    cap: &mut Capacity,
    pending: &mut Option<(String, i64, Plan)>,
) -> anyhow::Result<Result<Receipt, Error>> {
    let conflict = view.read().await.check(&event).err();
    let event_id = event.event_id.clone();
    if conflict.is_none() {
        let body = disk::encode(&mut event);
        let now = Utc::now().timestamp_millis();
        let insert = "INSERT INTO lakewatch_events(seq,received,event_id,dataset,payload)
          VALUES ((SELECT COALESCE(MAX(seq),0)+1 FROM lakewatch_events),$1,$2,$3,$4)
          ON CONFLICT(event_id) DO NOTHING";
        // A bounded report can only split a few pages. Reserve 32 standard
        // PostgreSQL pages for the heap, TOAST and index changes on the fast path.
        let guarded = cap.sqlite || cap.allocated + 262144 >= cap.limit;
        let sql = if cap.sqlite {
            format!("{insert} RETURNING seq")
        } else {
            format!("{insert} RETURNING {}", disk::PG_SIZE)
        };
        let query = sqlx::query_scalar::<_, i64>(&sql)
            .bind(now)
            .bind(&event_id)
            .bind(&event.dataset)
            .bind(body);
        let mut transaction;
        let mut candidate = None;
        let inserted = if guarded {
            let mut tx = db.begin().await?;
            let result = query.fetch_optional(&mut *tx).await?;
            let bytes = if cap.sqlite && result.is_some() {
                Some(disk::allocation(&mut tx, true).await?)
            } else {
                result
            };
            transaction = Some(tx);
            bytes
        } else {
            let result = query.fetch_optional(&mut *db).await?;
            // A background maintenance operation can change allocation since
            // the previous observation. Recheck even on the usual fast path.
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
                next.apply(event.clone(), now);
                let conn = transaction
                    .as_deref_mut()
                    .context("rollover requires a transaction")?;
                bytes = cap.roll(conn, &mut next, policy, now).await?;
                retention::recent(conn, &mut next).await?;
                candidate = Some(next);
            }
            if let Some(tx) = transaction {
                tx.commit().await?;
            }
            cap.allocated = bytes;
            let mut model = view.write().await;
            if let Some(next) = candidate {
                *model = next;
            } else {
                model.apply(event, now);
            }
            return Ok(Ok(Receipt {
                event_id,
                duplicate: false,
            }));
        }
    }
    // Preserve idempotence even if a previously valid event would now conflict.
    let row =
        sqlx::query("SELECT event_id,dataset,payload FROM lakewatch_events WHERE event_id=$1")
            .bind(&event_id)
            .fetch_optional(db)
            .await?;
    if let Some(row) = row {
        if disk::decode(&row)? == event {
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

async fn admin(
    db: &mut AnyConnection,
    view: &RwLock<Model>,
    policy: &Policy,
    cap: &mut Capacity,
    pending: &mut Option<(String, i64, Plan)>,
    action: Action,
) -> anyhow::Result<Result<Value, Error>> {
    let now = Utc::now().timestamp_millis();
    match action {
        Action::Usage => {
            let allocated = disk::allocation(db, cap.sqlite).await?;
            let (engine, bytes, raw_size) = if cap.sqlite {
                (
                    "SQLite",
                    "length",
                    "length(payload)+length(CAST(event_id AS BLOB))+length(CAST(dataset AS BLOB))",
                )
            } else {
                (
                    "PostgreSQL",
                    "octet_length",
                    "octet_length(payload)+octet_length(event_id)+octet_length(dataset)",
                )
            };
            let rows=sqlx::query(&format!(
                "SELECT dataset, COUNT(*) AS reports, CAST(SUM({raw_size}) AS BIGINT) AS raw,
                MIN(received) AS oldest, MAX(received) AS newest FROM lakewatch_events GROUP BY dataset"
            )).fetch_all(&mut *db).await?;
            let mut newest = None;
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
                let last: i64 = row.try_get("newest")?;
                newest = Some(newest.map_or(last, |t: i64| t.max(last)));
                totals.insert(
                    row.try_get::<String, _>("dataset")?,
                    (reports, raw, Some(first), Some(last)),
                );
            }
            let saved: i64 = sqlx::query_scalar(&format!(
                "SELECT CAST({bytes}(payload) AS BIGINT) FROM lakewatch_state WHERE id=1"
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
                    let (reports, raw,first,last) = totals.get(name).copied().unwrap_or_default();
                    json!({
                        "name":name,"days":policy.days_for(name,""),"consumers":consumers,
                        "oldest_ms":first,"newest_ms":last,"revisions":d.timeline.len(),"reports":reports,"report_bytes":raw
                    })
                })
                .collect();
            Ok(Ok(json!({
                "engine":engine,"allocated_bytes":allocated,"cap_bytes":cap.limit,
                "last_roll_ms":model.last_roll_ms,"rolled_reports":model.rolled_reports,"as_of_ms":now,"newest_ms":newest,"reports":report_count,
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
                cap.compact(db, view, plan, policy, None).await?;
            }
            Ok(Ok(json!({"cleared":count})))
        }
    }
}
