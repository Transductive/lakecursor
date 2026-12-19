//! The two identifiers used by SQL are stored once, outside the Protobuf body.
use crate::{model::Model, protocol::Event};
use prost::Message;
use sqlx::{AnyConnection, Connection, Row, any::AnyRow};

pub fn encode(e: &mut Event) -> Vec<u8> {
    let id = std::mem::take(&mut e.event_id);
    let dataset = std::mem::take(&mut e.dataset);
    let body = e.encode_to_vec();
    e.event_id = id;
    e.dataset = dataset;
    body
}
pub fn decode(row: &AnyRow) -> anyhow::Result<Event> {
    let body: Vec<u8> = row.try_get("payload")?;
    let mut event = Event::decode(body.as_slice())?;
    event.dataset = row.try_get("dataset")?;
    event.event_id = row.try_get("event_id")?;
    Ok(event)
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

pub const PG_SIZE: &str =
    "pg_total_relation_size('lakewatch_events') + pg_total_relation_size('lakewatch_state')";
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
    let legacy:i64=sqlx::query_scalar(if sqlite{
        "SELECT COUNT(*) FROM pragma_table_info('lakewatch_events') WHERE name='payload' AND upper(type)='TEXT'"
    }else{
        "SELECT COUNT(*) FROM pg_attribute WHERE attrelid=to_regclass('lakewatch_events') AND attname='payload' AND atttypid='text'::regtype"
    }).fetch_one(&mut *tx).await?;
    if legacy != 0 {
        sqlx::query("ALTER TABLE lakewatch_events RENAME TO lakewatch_json_events")
            .execute(&mut *tx)
            .await?;
        // The earliest log-only installations have no recovery table.
        sqlx::query("CREATE TABLE IF NOT EXISTS lakewatch_state(id INTEGER PRIMARY KEY, watermark BIGINT NOT NULL,payload TEXT NOT NULL)").execute(&mut *tx).await?;
        sqlx::query("ALTER TABLE lakewatch_state RENAME TO lakewatch_json_state")
            .execute(&mut *tx)
            .await?;
    }
    let (seq, blob) = if sqlite {
        ("INTEGER", "BLOB")
    } else {
        ("BIGINT", "BYTEA")
    };
    sqlx::query(&format!(
        "CREATE TABLE IF NOT EXISTS lakewatch_events (
        seq {seq} PRIMARY KEY, received BIGINT NOT NULL, event_id TEXT UNIQUE NOT NULL,
        dataset TEXT NOT NULL, payload {blob} NOT NULL
    )"
    ))
    .execute(&mut *tx)
    .await?;
    sqlx::query(&format!(
        "CREATE TABLE IF NOT EXISTS lakewatch_state (
        id INTEGER PRIMARY KEY, watermark BIGINT NOT NULL, payload {blob} NOT NULL
    )"
    ))
    .execute(&mut *tx)
    .await?;
    if legacy != 0 {
        let mut seq = 0i64;
        loop {
            let rows=sqlx::query("SELECT seq,received,payload FROM lakewatch_json_events WHERE seq > $1 ORDER BY seq LIMIT 256").bind(seq).fetch_all(&mut *tx).await?;
            if rows.is_empty() {
                break;
            }
            let mut insert = String::from(
                "INSERT INTO lakewatch_events (seq,received,event_id,dataset,payload) VALUES ",
            );
            for i in 0..rows.len() {
                if i > 0 {
                    insert.push(',');
                }
                let k = i * 5;
                insert.push_str(&format!(
                    "(${},${},${},${},${})",
                    k + 1,
                    k + 2,
                    k + 3,
                    k + 4,
                    k + 5
                ));
            }
            let mut query = sqlx::query(&insert);
            for row in rows {
                seq = row.try_get("seq")?;
                let mut event: Event = serde_json::from_str(&row.try_get::<String, _>("payload")?)?;
                let body = encode(&mut event);
                query = query
                    .bind(seq)
                    .bind(row.try_get::<i64, _>("received")?)
                    .bind(event.event_id)
                    .bind(event.dataset)
                    .bind(body);
            }
            query.execute(&mut *tx).await?;
        }
        if let Some(row) =
            sqlx::query("SELECT watermark,payload FROM lakewatch_json_state WHERE id=1")
                .fetch_optional(&mut *tx)
                .await?
        {
            let model: Model = serde_json::from_str(&row.try_get::<String, _>("payload")?)?;
            sqlx::query("INSERT INTO lakewatch_state(id,watermark,payload) VALUES(1,$1,$2)")
                .bind(row.try_get::<i64, _>("watermark")?)
                .bind(pack(&model)?)
                .execute(&mut *tx)
                .await?;
        }
        sqlx::query("DROP TABLE lakewatch_json_events")
            .execute(&mut *tx)
            .await?;
        sqlx::query("DROP TABLE lakewatch_json_state")
            .execute(&mut *tx)
            .await?;
    }
    tx.commit().await?;
    Ok(())
}
