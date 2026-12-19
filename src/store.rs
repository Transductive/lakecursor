use crate::{
    model::Model,
    protocol::{Event, Receipt},
};
use anyhow::Context;
use chrono::Utc;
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

#[derive(Clone)]
pub struct Store {
    pub(crate) view: Arc<RwLock<Model>>,
    tx: mpsc::Sender<(Event, Reply)>,
}

impl Store {
    pub async fn open(url: &str) -> anyhow::Result<Self> {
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
        let mut model = Model::default();
        let mut seq = 0_i64;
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
        let view = Arc::new(RwLock::new(model));
        let (tx, mut rx) = mpsc::channel::<(Event, Reply)>(256);
        let projection = view.clone();
        // A disconnected caller must never cancel a write between commit and projection.
        tokio::spawn(async move {
            while let Some((event, reply)) = rx.recv().await {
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
        Ok(Self { view, tx })
    }

    pub async fn report(&self, mut e: Event) -> Result<Receipt, Error> {
        e.normalize(Utc::now().timestamp_millis())
            .map_err(Error::Invalid)?;
        let (tx, rx) = oneshot::channel();
        self.tx
            .send((e, tx))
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
    let payload = serde_json::to_string(&event)?;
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
