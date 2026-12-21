//! The SQL header identifies each report independently of its archived body.
use crate::{model::Model, protocol::Event};
use prost::Message;
use sqlx::{AnyConnection, Connection};

pub fn encode(e: &mut Event) -> Vec<u8> {
    let id = std::mem::take(&mut e.event_id);
    let dataset = std::mem::take(&mut e.dataset);
    let body = e.encode_to_vec();
    e.event_id = id;
    e.dataset = dataset;
    body
}
pub fn pack(model: &Model) -> anyhow::Result<Vec<u8>> {
    let mut encoder = zstd::Encoder::new(Vec::new(), 1)?;
    {
        use std::io::Write;
        let mut buf = std::io::BufWriter::new(&mut encoder);
        serde_json::to_writer(&mut buf, model)?;
        buf.flush()?;
    }
    Ok(encoder.finish()?)
}
pub fn unpack(bytes: &[u8]) -> anyhow::Result<Model> {
    Ok(serde_json::from_reader(std::io::BufReader::new(
        zstd::Decoder::new(bytes)?,
    ))?)
}

pub const PG_SIZE: &str = "pg_total_relation_size('lakecursor_events') + pg_total_relation_size('lakecursor_state') + pg_total_relation_size('lakecursor_datasets') + pg_total_relation_size('lakecursor_payloads') + pg_total_relation_size('lakecursor_hot')";
pub async fn allocation(db: &mut AnyConnection, sqlite: bool) -> anyhow::Result<i64> {
    let bytes = if sqlite {
        // FULL auto-vacuum releases free pages on commit. Inside the transaction
        // these pages are still included in page_count.
        sqlx::query_scalar("SELECT (page_count - freelist_count)*page_size FROM pragma_page_count, pragma_freelist_count, pragma_page_size").fetch_one(db).await?
    } else {
        sqlx::query_scalar(&format!("SELECT {PG_SIZE}"))
            .fetch_one(db)
            .await?
    };
    Ok(bytes)
}

pub async fn initialize(db: &mut AnyConnection, sqlite: bool) -> anyhow::Result<()> {
    if sqlite {
        let mode: i64 = sqlx::query_scalar("PRAGMA auto_vacuum")
            .fetch_one(&mut *db)
            .await?;
        if mode != 1 {
            sqlx::query("PRAGMA auto_vacuum=FULL")
                .execute(&mut *db)
                .await?;
            sqlx::query("VACUUM").execute(&mut *db).await?;
        }
    }
    let mut tx = db.begin().await?;
    let (seq, blob) = if sqlite {
        ("INTEGER", "BLOB")
    } else {
        ("BIGINT", "BYTEA")
    };
    sqlx::query(
        "CREATE TABLE IF NOT EXISTS lakecursor_datasets (
        id INTEGER PRIMARY KEY, name TEXT UNIQUE NOT NULL, last_viewed_ms BIGINT NOT NULL DEFAULT 0
    )",
    )
    .execute(&mut *tx)
    .await?;
    sqlx::query(&format!("CREATE TABLE IF NOT EXISTS lakecursor_events (
        seq {seq} PRIMARY KEY, received BIGINT NOT NULL, dataset_id INTEGER NOT NULL REFERENCES lakecursor_datasets(id),
        body_bytes INTEGER NOT NULL, event_id TEXT UNIQUE NOT NULL
    )")).execute(&mut *tx).await?;
    sqlx::query(&format!(
        "CREATE TABLE IF NOT EXISTS lakecursor_hot (
        seq {seq} PRIMARY KEY, payload {blob} NOT NULL
    )"
    ))
    .execute(&mut *tx)
    .await?;
    sqlx::query(&format!("CREATE TABLE IF NOT EXISTS lakecursor_payloads (
        first_seq {seq} PRIMARY KEY, last_seq BIGINT NOT NULL, entries INTEGER NOT NULL, payload {blob} NOT NULL
    )")).execute(&mut *tx).await?;
    sqlx::query(&format!(
        "CREATE TABLE IF NOT EXISTS lakecursor_state (
        id INTEGER PRIMARY KEY, watermark BIGINT NOT NULL, payload {blob} NOT NULL
    )"
    ))
    .execute(&mut *tx)
    .await?;
    tx.commit().await?;
    Ok(())
}

pub async fn dataset_id(db: &mut AnyConnection, name: &str) -> anyhow::Result<i32> {
    Ok(sqlx::query_scalar(
        "INSERT INTO lakecursor_datasets(id,name)
        VALUES ((SELECT COALESCE(MAX(id),0)+1 FROM lakecursor_datasets),$1) RETURNING id",
    )
    .bind(name)
    .fetch_one(db)
    .await?)
}
