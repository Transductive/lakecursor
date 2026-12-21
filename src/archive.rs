//! Reports retain their SQL identity. Only the Protobuf bodies are batched.
//! Frames have disjoint sequence ranges. Gaps from cleanup are legal.
use crate::protocol::Event;
use anyhow::{Context, ensure};
use prost::Message;
use sqlx::{AnyConnection, Row, any::AnyRow};
use std::collections::{BTreeMap, BTreeSet};

pub const BATCH: usize = 100;
// Bound decompression independently of today's ingress setting. This also
// accommodates frames written before reports could exceed 16 KiB.
const MAX_FRAME: usize = 2 * 1024 * 1024;

#[derive(Message)]
struct Entry {
    #[prost(int64, tag = "1")]
    seq: i64,
    #[prost(bytes = "vec", tag = "2")]
    body: Vec<u8>,
}

#[derive(Message)]
struct Frame {
    #[prost(message, repeated, tag = "1")]
    items: Vec<Entry>,
}

impl Frame {
    fn read(row: &AnyRow) -> anyhow::Result<Self> {
        let first: i64 = row.try_get("first_seq")?;
        let last: i64 = row.try_get("last_seq")?;
        let count: i32 = row.try_get("entries")?;
        let payload: Vec<u8> = row.try_get("payload")?;
        let frame = if first == last {
            Self {
                items: vec![Entry {
                    seq: first,
                    body: payload,
                }],
            }
        } else {
            let bytes = zstd::bulk::decompress(&payload, MAX_FRAME)?;
            Self::decode(bytes.as_slice())?
        };
        ensure!(
            (1..=BATCH).contains(&frame.items.len())
                && frame.items.len() == count as usize
                && frame.items[0].seq == first
                && frame.items.last().unwrap().seq == last
                && frame.items.windows(2).all(|w| w[0].seq < w[1].seq),
            "invalid Lakecursor frame at {first}"
        );
        Ok(frame)
    }

    async fn insert(self, db: &mut AnyConnection) -> anyhow::Result<()> {
        let mut frame = Self::default();
        let mut size = 0;
        for item in self.items {
            let bytes = prost::length_delimiter_len(item.encoded_len()) + item.encoded_len() + 1;
            if !frame.items.is_empty() && size + bytes > MAX_FRAME {
                std::mem::take(&mut frame).write(db).await?;
                size = 0;
            }
            size += bytes;
            frame.items.push(item);
        }
        // Singletons are stored uncompressed, even for an oversized entry.
        frame.write(db).await
    }

    async fn write(mut self, db: &mut AnyConnection) -> anyhow::Result<()> {
        let count = self.items.len();
        ensure!((1..=BATCH).contains(&count), "invalid report batch size");
        let first = self.items[0].seq;
        let last = self.items[count - 1].seq;
        let payload = if count == 1 {
            self.items.pop().unwrap().body
        } else {
            let bytes = self.encode_to_vec();
            ensure!(bytes.len() <= MAX_FRAME, "oversized Lakecursor frame");
            zstd::bulk::compress(&bytes, 1)?
        };
        sqlx::query("INSERT INTO lakecursor_payloads(first_seq,last_seq,entries,payload) VALUES($1,$2,$3,$4)")
            .bind(first).bind(last).bind(count as i32).bind(payload).execute(db).await?;
        Ok(())
    }
}

// The hot table stays small even during sustained PostgreSQL writes.
// Reclaim its dead rows periodically without rewriting the entire archive.
pub async fn reclaim(db: &mut AnyConnection) -> anyhow::Result<()> {
    let rows = sqlx::query("SELECT seq,payload FROM lakecursor_hot ORDER BY seq")
        .fetch_all(&mut *db)
        .await?;
    sqlx::query("TRUNCATE lakecursor_hot")
        .execute(&mut *db)
        .await?;
    let items = rows
        .into_iter()
        .map(|r| Ok((r.try_get("seq")?, r.try_get("payload")?)))
        .collect::<Result<_, sqlx::Error>>()?;
    insert_hot(db, items).await
}

async fn insert_hot(db: &mut AnyConnection, items: Vec<(i64, Vec<u8>)>) -> anyhow::Result<()> {
    if items.is_empty() {
        return Ok(());
    }
    let params = (0..items.len())
        .map(|i| format!("(${},${})", 2 * i + 1, 2 * i + 2))
        .collect::<Vec<_>>()
        .join(",");
    let sql = format!("INSERT INTO lakecursor_hot (seq,payload) VALUES {params}");
    let mut query = sqlx::query(&sql);
    for (seq, body) in items {
        query = query.bind(seq).bind(body);
    }
    query.execute(db).await?;
    Ok(())
}

// Move a complete group into history while leaving the last 100 bodies
// individually accessible. Sequence gaps are legal after manual cleanup.
pub async fn seal(db: &mut AnyConnection, shrink: bool) -> anyhow::Result<()> {
    let rows = sqlx::query(
        "SELECT seq,payload FROM lakecursor_hot
        WHERE seq < (SELECT seq FROM lakecursor_hot ORDER BY seq DESC LIMIT 1 OFFSET $1)
        ORDER BY seq LIMIT $2",
    )
    .bind((BATCH - 1) as i64)
    .bind(BATCH as i64)
    .fetch_all(&mut *db)
    .await?;
    if rows.len() == BATCH {
        let mut items = Vec::with_capacity(BATCH);
        for row in rows {
            items.push(Entry {
                seq: row.try_get("seq")?,
                body: row.try_get("payload")?,
            });
        }
        sqlx::query("DELETE FROM lakecursor_hot WHERE seq <= $1")
            .bind(items[BATCH - 1].seq)
            .execute(&mut *db)
            .await?;
        Frame { items }.insert(db).await?;
    }
    if shrink {
        reclaim(db).await?;
    }
    Ok(())
}

pub struct Report {
    pub seq: i64,
    pub received: i64,
    pub size: usize,
    pub event: Event,
}

// Fetch the payload ranges for a page in one query. The lower bound uses
// the primary key even when a page starts in the middle of a batch.
pub async fn read(db: &mut AnyConnection, rows: Vec<AnyRow>) -> anyhow::Result<Vec<Report>> {
    if rows.is_empty() {
        return Ok(vec![]);
    }
    let a: i64 = rows[0].try_get("seq")?;
    let b: i64 = rows.last().unwrap().try_get("seq")?;
    let mut bodies = BTreeMap::new();
    let mut cursor = a.min(b);
    let mut index = 0;
    // Bound decompression even if a sparse time filter spans a large log.
    let mut wanted: Vec<i64> = rows
        .iter()
        .map(|r| r.try_get("seq"))
        .collect::<Result<_, _>>()?;
    wanted.sort_unstable();
    while index < wanted.len() {
        let parts = sqlx::query(
            "SELECT first_seq,last_seq,entries,payload FROM lakecursor_payloads
          WHERE first_seq >= COALESCE((SELECT MAX(first_seq) FROM lakecursor_payloads WHERE first_seq <= $1),$1)
          AND first_seq <= $2 AND last_seq >= $1
          UNION ALL SELECT seq,seq,1,payload FROM lakecursor_hot WHERE seq BETWEEN $1 AND $2
          ORDER BY first_seq LIMIT 256",
        )
        .bind(cursor)
        .bind(a.max(b))
        .fetch_all(&mut *db)
        .await?;
        let before = index;
        for part in parts {
            if index == wanted.len() {
                break;
            }
            if part.try_get::<i64, _>("last_seq")? < wanted[index] {
                continue;
            }
            for entry in Frame::read(&part)?.items {
                if index == wanted.len() {
                    break;
                }
                if entry.seq == wanted[index] {
                    bodies.insert(entry.seq, entry.body);
                    index += 1;
                }
            }
        }
        ensure!(index > before, "missing report payload at {cursor}");
        if index < wanted.len() {
            cursor = wanted[index];
        }
    }
    rows.into_iter()
        .map(|row| {
            let seq = row.try_get("seq")?;
            let body = bodies.remove(&seq).context("missing report body")?;
            ensure!(
                body.len() == row.try_get::<i32, _>("body_bytes")? as usize,
                "wrong payload size for report {seq}"
            );
            let mut event = Event::decode(body.as_slice())?;
            event.restore_proto_defaults();
            event.dataset = row.try_get("dataset")?;
            event.event_id = row.try_get("event_id")?;
            Ok(Report {
                seq,
                received: row.try_get("received")?,
                size: body.len() + event.event_id.len() + 4,
                event,
            })
        })
        .collect()
}

pub const SELECT: &str = "SELECT e.seq,e.received,e.event_id,e.body_bytes,d.name AS dataset
    FROM lakecursor_events e JOIN lakecursor_datasets d ON e.dataset_id=d.id";

// Purge exactly the selected sequence IDs. Only partially removed frames
// need decoding. Fully removed frames are deleted in bulk.
pub async fn remove(db: &mut AnyConnection, deleted: &BTreeSet<i64>) -> anyhow::Result<()> {
    if deleted.is_empty() {
        return Ok(());
    }
    let rows = sqlx::query(
        "SELECT first_seq,last_seq,entries FROM lakecursor_payloads
        WHERE last_seq >= $1 AND first_seq <= $2 ORDER BY first_seq",
    )
    .bind(*deleted.first().unwrap())
    .bind(*deleted.last().unwrap())
    .fetch_all(&mut *db)
    .await?;
    let mut drop_ids = vec![];
    let mut removed = 0;
    let hot = sqlx::query_scalar::<_, i64>("SELECT seq FROM lakecursor_hot")
        .fetch_all(&mut *db)
        .await?;
    let ids = hot
        .iter()
        .filter(|id| deleted.contains(id))
        .map(i64::to_string)
        .collect::<Vec<_>>();
    if !ids.is_empty() {
        sqlx::query(&format!(
            "DELETE FROM lakecursor_hot WHERE seq IN ({})",
            ids.join(",")
        ))
        .execute(&mut *db)
        .await?;
        removed += ids.len();
    }
    for row in rows {
        let first: i64 = row.try_get("first_seq")?;
        let last: i64 = row.try_get("last_seq")?;
        let n = deleted.range(first..=last).count();
        if n == 0 {
            continue;
        }
        removed += n;
        if n != row.try_get::<i32, _>("entries")? as usize {
            let row=sqlx::query("SELECT first_seq,last_seq,entries,payload FROM lakecursor_payloads WHERE first_seq=$1")
                .bind(first).fetch_one(&mut *db).await?;
            let mut frame = Frame::read(&row)?;
            let len = frame.items.len();
            frame.items.retain(|e| !deleted.contains(&e.seq));
            ensure!(frame.items.len() + n == len, "missing archived report");
            sqlx::query("DELETE FROM lakecursor_payloads WHERE first_seq=$1")
                .bind(first)
                .execute(&mut *db)
                .await?;
            frame.insert(db).await?;
        } else {
            drop_ids.push(first);
        }
    }
    ensure!(removed == deleted.len(), "missing payloads during cleanup");
    for chunk in drop_ids.chunks(500) {
        let ids = chunk
            .iter()
            .map(i64::to_string)
            .collect::<Vec<_>>()
            .join(",");
        sqlx::query(&format!(
            "DELETE FROM lakecursor_payloads WHERE first_seq IN ({ids})"
        ))
        .execute(&mut *db)
        .await?;
    }
    Ok(())
}

pub async fn migrate_page(
    db: &mut AnyConnection,
    items: Vec<(i64, Vec<u8>)>,
    cold: bool,
) -> anyhow::Result<()> {
    if cold {
        Frame {
            items: items
                .into_iter()
                .map(|(seq, body)| Entry { seq, body })
                .collect(),
        }
        .insert(db)
        .await?;
    } else {
        insert_hot(db, items).await?;
    }
    Ok(())
}
