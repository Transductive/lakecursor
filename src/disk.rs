//! The SQL header identifies each report independently of its archived body.
use crate::{archive, model::Model, protocol::Event};
use prost::Message;
use sqlx::{AnyConnection, Connection, Row};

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

const TABLES: [&str; 5] = ["datasets", "events", "state", "payloads", "hot"];

// Run under the writer lock and in the same transaction as the schema upgrades.
// Do not combine two independent stores if an operator points at the wrong database.
async fn rename_legacy_tables(db: &mut AnyConnection, sqlite: bool) -> anyhow::Result<()> {
    let tables: Vec<String> = sqlx::query_scalar(if sqlite {
        "SELECT name FROM sqlite_master WHERE type='table' AND (name LIKE 'lakewatch_%' OR name LIKE 'lakecursor_%')"
    } else {
        "SELECT relname::text FROM pg_class WHERE relkind='r' AND pg_table_is_visible(oid)
         AND (relname LIKE 'lakewatch_%' OR relname LIKE 'lakecursor_%')"
    })
    .fetch_all(&mut *db)
    .await?;
    let has = |prefix: &str| {
        TABLES
            .iter()
            .any(|suffix| tables.contains(&format!("{prefix}_{suffix}")))
    };
    if !has("lakewatch") {
        return Ok(());
    }
    anyhow::ensure!(
        !has("lakecursor"),
        "Both Lakewatch and Lakecursor tables exist. Choose one store before upgrading."
    );
    for suffix in TABLES {
        let old = format!("lakewatch_{suffix}");
        if tables.contains(&old) {
            sqlx::query(&format!("ALTER TABLE {old} RENAME TO lakecursor_{suffix}"))
                .execute(&mut *db)
                .await?;
        }
    }
    Ok(())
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
    rename_legacy_tables(&mut tx, sqlite).await?;
    // v1 stored JSON. v2 stored individual Protobuf bodies with dataset text.
    let version:i64=sqlx::query_scalar(if sqlite {
        "SELECT COALESCE(MAX(CASE WHEN upper(type)='TEXT' THEN 1 ELSE 2 END),0)
         FROM pragma_table_info('lakecursor_events') WHERE name='payload'"
    } else {
        "SELECT CAST(COALESCE(MAX(CASE WHEN atttypid='text'::regtype THEN 1 ELSE 2 END),0) AS BIGINT)
         FROM pg_attribute WHERE attrelid=to_regclass('lakecursor_events') AND attname='payload'"
    }).fetch_one(&mut *tx).await?;
    if version != 0 {
        sqlx::query("ALTER TABLE lakecursor_events RENAME TO lakecursor_old_events")
            .execute(&mut *tx)
            .await?;
    }
    if version == 1 {
        sqlx::query("CREATE TABLE IF NOT EXISTS lakecursor_state(id INTEGER PRIMARY KEY, watermark BIGINT NOT NULL,payload TEXT NOT NULL)").execute(&mut *tx).await?;
        sqlx::query("ALTER TABLE lakecursor_state RENAME TO lakecursor_json_state")
            .execute(&mut *tx)
            .await?;
    }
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
    let has_views:i64=sqlx::query_scalar(if sqlite {
        "SELECT COUNT(*) FROM pragma_table_info('lakecursor_datasets') WHERE name='last_viewed_ms'"
    } else {
        "SELECT COUNT(*) FROM pg_attribute WHERE attrelid='lakecursor_datasets'::regclass AND attname='last_viewed_ms'"
    }).fetch_one(&mut *tx).await?;
    if has_views == 0 {
        sqlx::query(
            "ALTER TABLE lakecursor_datasets ADD COLUMN last_viewed_ms BIGINT NOT NULL DEFAULT 0",
        )
        .execute(&mut *tx)
        .await?;
    }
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
    if version != 0 {
        migrate(&mut tx, version).await?;
        sqlx::query("DROP TABLE lakecursor_old_events")
            .execute(&mut *tx)
            .await?;
    }
    if version == 1 {
        if let Some(row) =
            sqlx::query("SELECT watermark,payload FROM lakecursor_json_state WHERE id=1")
                .fetch_optional(&mut *tx)
                .await?
        {
            let model: Model = serde_json::from_str(&row.try_get::<String, _>("payload")?)?;
            sqlx::query("INSERT INTO lakecursor_state(id,watermark,payload) VALUES(1,$1,$2)")
                .bind(row.try_get::<i64, _>("watermark")?)
                .bind(pack(&model)?)
                .execute(&mut *tx)
                .await?;
        }
        sqlx::query("DROP TABLE lakecursor_json_state")
            .execute(&mut *tx)
            .await?;
    }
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

async fn migrate(db: &mut AnyConnection, version: i64) -> anyhow::Result<()> {
    let mut ids = std::collections::HashMap::new();
    let mut left: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM lakecursor_old_events")
        .fetch_one(&mut *db)
        .await?;
    let mut seq = 0i64;
    while left > 0 {
        let rows =
            sqlx::query("SELECT * FROM lakecursor_old_events WHERE seq>$1 ORDER BY seq LIMIT $2")
                .bind(seq)
                .bind(archive::BATCH as i64)
                .fetch_all(&mut *db)
                .await?;
        anyhow::ensure!(!rows.is_empty(), "invalid legacy event sequence");
        let mut insert = String::from(
            "INSERT INTO lakecursor_events(seq,received,dataset_id,body_bytes,event_id) VALUES ",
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
        let mut items = Vec::with_capacity(rows.len());
        for row in rows {
            seq = row.try_get("seq")?;
            let (name, body) = if version == 1 {
                let mut event: Event = serde_json::from_str(&row.try_get::<String, _>("payload")?)?;
                let body = encode(&mut event);
                (event.dataset, body)
            } else {
                let body: Vec<u8> = row.try_get("payload")?;
                Event::decode(body.as_slice())?;
                (row.try_get("dataset")?, body)
            };
            let id = if let Some(id) = ids.get(&name) {
                *id
            } else {
                let id = dataset_id(db, &name).await?;
                ids.insert(name, id);
                id
            };
            query = query
                .bind(seq)
                .bind(row.try_get::<i64, _>("received")?)
                .bind(id)
                .bind(body.len() as i32)
                .bind(row.try_get::<String, _>("event_id")?);
            items.push((seq, body));
        }
        query.execute(&mut *db).await?;
        left -= items.len() as i64;
        archive::migrate_page(db, items, left >= archive::BATCH as i64).await?;
    }
    Ok(())
}
