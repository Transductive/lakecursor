//! Materialize a schema-registry-backed AutoMQ topic, then read it independently through Kafka and Iceberg.
use super::{BOOTSTRAP, Environment, TOPIC, get, wait_for};
use crate::Run;
use anyhow::{Context, Result, ensure};
use serde_json::{Value, json};
use std::{
    io::Write,
    process::Stdio,
    thread,
    time::{Duration, Instant},
};

const TABLE_TOPIC: &str = "table_orders";
const SUBJECT: &str = "table_orders-value";
const SCHEMA: &str = r#"{"type":"record","name":"Order","namespace":"lakecursor.smoke","fields":[{"name":"order_id","type":"long"},{"name":"amount","type":"int"}]}"#;

struct Snapshot {
    location: String,
    id: i64,
}

fn create_topics(env: &Environment) -> Result<()> {
    env.kafka(
        "kafka-topics",
        &[
            "--bootstrap-server",
            BOOTSTRAP,
            "--create",
            "--topic",
            TOPIC,
            "--partitions",
            "2",
            "--replication-factor",
            "1",
        ],
    )
    .run()?;
    env.kafka(
        "kafka-topics",
        &[
            "--bootstrap-server",
            BOOTSTRAP,
            "--create",
            "--topic",
            TABLE_TOPIC,
            "--partitions",
            "2",
            "--replication-factor",
            "1",
            "--config",
            "automq.table.topic.enable=true",
            "--config",
            "automq.table.topic.schema.type=schema",
            "--config",
            "automq.table.topic.namespace=smoke",
            "--config",
            "automq.table.topic.commit.interval.ms=3000",
        ],
    )
    .run()
}

fn publish_orders(env: &Environment, start: u32, end: u32) -> Result<()> {
    let mut child = env
        .compose(&[
            "exec",
            "-T",
            "schema-registry",
            "kafka-avro-console-producer",
            "--bootstrap-server",
            BOOTSTRAP,
            "--topic",
            TABLE_TOPIC,
            "--producer-property",
            "partitioner.class=org.apache.kafka.clients.producer.RoundRobinPartitioner",
            "--producer-property",
            "batch.size=0",
            "--property",
            "schema.registry.url=http://schema-registry:8081",
            "--property",
            &format!("value.schema={SCHEMA}"),
        ])
        .stdin(Stdio::piped())
        .stdout(Stdio::null())
        .spawn()?;
    {
        let stdin = child
            .stdin
            .as_mut()
            .context("Avro producer input unavailable")?;
        for id in start..=end {
            writeln!(stdin, "{}", json!({"order_id":id, "amount":id*10}))?;
        }
    }
    drop(child.stdin.take());
    ensure!(
        child.wait()?.success(),
        "Schema Registry Avro producer failed"
    );
    let registry: Value = serde_json::from_str(
        &env.compose(&[
            "exec",
            "-T",
            "schema-registry",
            "curl",
            "-fsS",
            &format!("http://localhost:8081/subjects/{SUBJECT}/versions/latest"),
        ])
        .read()?,
    )?;
    let schema: Value = serde_json::from_str(
        registry["schema"]
            .as_str()
            .context("Schema Registry subject missing")?,
    )?;
    ensure!(
        registry["id"].as_i64().is_some_and(|id| id > 0)
            && schema == serde_json::from_str::<Value>(SCHEMA)?,
        "Wrong registered schema: {registry}"
    );
    Ok(())
}

fn await_snapshot(env: &Environment, expected: u64) -> Result<Snapshot> {
    let deadline = Instant::now() + Duration::from_secs(150);
    while Instant::now() < deadline {
        let response = env
            .compose(&[
                "exec",
                "-T",
                "iceberg-rest",
                "curl",
                "-sS",
                "http://localhost:8181/v1/namespaces/smoke/tables/table_orders",
            ])
            .read();
        if let Ok(response) = response
            && let Ok(value) = serde_json::from_str::<Value>(&response)
            && let Some(id) = value["metadata"]["current-snapshot-id"]
                .as_i64()
                .filter(|id| *id > 0)
            && let Some(snapshot) = value["metadata"]["snapshots"]
                .as_array()
                .and_then(|rows| rows.iter().find(|r| r["snapshot-id"] == id))
            && let Some(records) = snapshot["summary"]["total-records"]
                .as_str()
                .and_then(|count| count.parse::<u64>().ok())
        {
            ensure!(
                records <= expected,
                "AutoMQ mirrored too many records: {records}, expected {expected}"
            );
            if records == expected {
                let location = value["metadata"]["location"]
                    .as_str()
                    .context("Missing mirrored table location")?
                    .to_owned();
                ensure!(
                    location.starts_with("s3://lakecursor-table-warehouse/iceberg/"),
                    "Unexpected mirrored table location {location}"
                );
                let schema_id = value["metadata"]["current-schema-id"]
                    .as_i64()
                    .context("Missing current table schema")?;
                let fields = value["metadata"]["schemas"]
                    .as_array()
                    .and_then(|schemas| schemas.iter().find(|s| s["schema-id"] == schema_id))
                    .and_then(|s| s["fields"].as_array())
                    .context("Missing mirrored schema fields")?;
                ensure!(
                    fields
                        .iter()
                        .any(|f| f["name"] == "order_id" && f["type"] == "long")
                        && fields
                            .iter()
                            .any(|f| f["name"] == "amount" && f["type"] == "int"),
                    "Registry schema was not materialized in Iceberg: {fields:?}"
                );
                println!("AutoMQ mirrored {records} orders at snapshot {id} into {location}");
                return Ok(Snapshot { location, id });
            }
        }
        thread::sleep(Duration::from_secs(2));
    }
    anyhow::bail!("AutoMQ did not commit {expected} orders to Iceberg")
}

fn topic_lag(rows: &[Value], group: &str, topic: &str, lag: i64) -> bool {
    rows.iter().any(|row| {
        row["name"] == group
            && row["format"] == "Kafka"
            && row["reference"] == "automq-smoke"
            && row["kafka"]["topic"] == topic
            && row["offset_lag"] == lag
            && row["kafka"]["partitions"]
                .as_array()
                .is_some_and(|parts| parts.len() == 2)
    })
}

fn table_readers(rows: &[Value], snapshot: &Snapshot) -> bool {
    let id = snapshot.id.to_string();
    [
        ("flink-table-orders", "Flink"),
        ("spark-table-orders", "Spark"),
    ]
    .iter()
    .all(|(name, engine)| {
        rows.iter().any(|row| {
            row["name"] == *name
                && row["engine"] == *engine
                && row["format"] == "Iceberg"
                && row["dataset"] == snapshot.location
                && row["processed"].as_str() == Some(id.as_str())
                && row["head"].as_str() == Some(id.as_str())
                && row["lag"]["revisions"] == 0
        })
    })
}

fn await_correlation(url: &str, first: &Snapshot, second: &Snapshot) -> Result<()> {
    let deadline = Instant::now() + Duration::from_secs(90);
    let endpoint = format!("{url}/api/v1/table-topics");
    while Instant::now() < deadline {
        if let Ok(mut body) = get(&endpoint)
            && let Ok(view) = body.read_json::<Value>()
            && let Some(batches) = view["batches"].as_array()
        {
            let find_batch = |snapshot: &Snapshot| {
                let id = snapshot.id.to_string();
                batches
                    .iter()
                    .find(|batch| batch["snapshot"].as_str() == Some(id.as_str()))
            };
            let vector = |batch: &Value| -> Option<(i64, i64)> {
                let parts = batch["partitions"].as_array()?;
                if parts.len() != 2 {
                    return None;
                }
                parts.iter().try_fold((0i64, 0i64), |(start, end), p| {
                    Some((start + p["start"].as_i64()?, end + p["end"].as_i64()?))
                })
            };
            if let (Some(first), Some(second)) = (find_batch(first), find_batch(second))
                && vector(first) == Some((0, 12))
                && vector(second) == Some((12, 24))
                && view["lag"] == 0
                && first["groups"]
                    .as_array()
                    .is_some_and(|groups| groups.iter().any(|group| group == "table-batch-audit"))
                && second["readers"].as_array().is_some_and(|readers| {
                    ["flink-table-orders", "spark-table-orders"]
                        .iter()
                        .all(|name| readers.iter().any(|reader| reader == *name))
                })
            {
                println!("Verified AutoMQ offset vectors and two corresponding Iceberg snapshots");
                return Ok(());
            }
        }
        thread::sleep(Duration::from_secs(2));
    }
    anyhow::bail!("AutoMQ offset vectors were not corroborated against both Iceberg snapshots")
}

fn run(env: &Environment) -> Result<()> {
    if env.published_tag.is_some() {
        env.compose(&[
            "pull",
            "lakecursor",
            "flink",
            "spark",
            "automq",
            "automq-buckets",
            "rustfs",
            "registry-topic",
            "iceberg-rest",
            "schema-registry",
        ])
        .run()?;
    } else if std::env::var("LAKECURSOR_SMOKE_REUSE_LOCAL_IMAGES").as_deref() != Ok("true") {
        env.compose(&["build", "lakecursor", "flink", "spark"])
            .run()?;
    }
    env.compose(&[
        "up",
        "--no-build",
        "--wait",
        "schema-registry",
        "lakecursor",
    ])
    .run()?;
    let url = env.url()?;
    println!(
        "Watch table-topic readers at {url}/?page=consumers (disposable smoke credentials: smoke / disposable-kafka-smoke)"
    );
    create_topics(env)?;
    env.produce("20")?;
    env.consume(TOPIC, "plain-audit", "5").run()?;
    publish_orders(env, 1, 12)?;
    env.consume(TABLE_TOPIC, "table-audit", "6").run()?;
    env.consume(TABLE_TOPIC, "table-batch-audit", "12").run()?;

    let first = await_snapshot(env, 12)?;
    env.compose(&["up", "--no-build", "-d", "flink", "spark"])
        .run()?;
    wait_for(&url, |rows| {
        topic_lag(rows, "plain-audit", TOPIC, 15)
            && topic_lag(rows, "table-audit", TABLE_TOPIC, 6)
            && topic_lag(rows, "table-batch-audit", TABLE_TOPIC, 0)
            && table_readers(rows, &first)
    })?;
    println!(
        "First mirrored snapshot: Flink and Spark caught up, plain Kafka lag 15, table-topic Kafka lag 6"
    );

    publish_orders(env, 13, 24)?;
    let second = await_snapshot(env, 24)?;
    ensure!(
        first.location == second.location && first.id != second.id,
        "Expected a new snapshot of the same mirrored table"
    );
    wait_for(&url, |rows| {
        topic_lag(rows, "plain-audit", TOPIC, 15)
            && topic_lag(rows, "table-audit", TABLE_TOPIC, 18)
            && topic_lag(rows, "table-batch-audit", TABLE_TOPIC, 12)
            && table_readers(rows, &second)
    })?;
    println!(
        "Direct Iceberg readers advanced to the new snapshot while the table-topic Kafka group lagged 18 offsets"
    );
    await_correlation(&url, &first, &second)?;
    let encoded =
        percent_encoding::utf8_percent_encode(&second.location, percent_encoding::NON_ALPHANUMERIC);
    let graph: Value =
        get(&format!("{url}/api/v1/lineage?dataset={encoded}&limit=100"))?.read_json()?;
    let topics = graph["table_topics"]
        .as_array()
        .context("Missing Table Topic graph")?;
    let topic = topics
        .iter()
        .find(|topic| topic["topic"] == TABLE_TOPIC)
        .context("Missing linked Kafka topic")?;
    ensure!(
        topic["batches"]
            .as_array()
            .is_some_and(|batches| [first.id, second.id].iter().all(|id| {
                let id = id.to_string();
                batches.iter().any(|batch| {
                    batch["snapshot"].as_str() == Some(id.as_str())
                        && batch["partitions"].as_array().is_some_and(|parts| {
                            parts.len() == 2 && parts.iter().all(|p| p["end"].is_string())
                        })
                })
            })),
        "Missing correlated Kafka batch nodes in revision graph"
    );
    println!("Verified correlated Kafka batch nodes in the revision graph API");
    let hold = std::env::var("LAKECURSOR_TABLE_TOPIC_HOLD_SECONDS")
        .unwrap_or_default()
        .parse::<u64>()
        .unwrap_or(0)
        .min(600);
    if hold > 0 {
        println!(
            "Table Topic inspector at {url}/?page=table-topic (holding {hold}s for inspection)"
        );
        thread::sleep(Duration::from_secs(hold));
    }
    env.consume(TABLE_TOPIC, "table-audit", "18").run()?;
    wait_for(&url, |rows| {
        topic_lag(rows, "plain-audit", TOPIC, 15)
            && topic_lag(rows, "table-audit", TABLE_TOPIC, 0)
            && table_readers(rows, &second)
    })?;
    let html = get(&format!("{url}/?page=consumers"))?.read_to_string()?;
    ensure!(
        html.contains("Offset lag")
            && html.contains("Byte lag")
            && [
                "plain-audit",
                "table-audit",
                "flink-table-orders",
                "spark-table-orders"
            ]
            .iter()
            .all(|name| html.contains(name)),
        "Combined Kafka and Iceberg reader views missing"
    );
    env.compose(&[
        "exec",
        "-T",
        "flink",
        "touch",
        "/shared/table-topic-complete",
    ])
    .run()?;
    env.compose(&["wait", "flink", "spark"]).run()?;
    let logs = env
        .compose(&["logs", "--no-color", "flink", "spark"])
        .read()?;
    for name in ["flink-table-orders", "spark-table-orders"] {
        ensure!(
            logs.contains(&format!("{name} verified 24 distinct orders")),
            "{name} did not verify actual records"
        );
    }
    println!("{logs}");
    println!(
        "Verified regular Kafka, table-topic Kafka, Flink and Spark in the same Lakecursor deployment"
    );
    Ok(())
}

pub(crate) fn smoke(published: bool) -> Result<()> {
    let published_tag = if published {
        Some(match std::env::var("LAKECURSOR_IMAGE_TAG") {
            Ok(tag) => tag,
            Err(_) if std::env::var("GITHUB_REF_TYPE").as_deref() == Ok("tag") => format!(
                "sha-{}",
                std::process::Command::new("git")
                    .args(["rev-parse", "HEAD"])
                    .read()?
            ),
            Err(_) => format!("v{}", crate::release::version()?),
        })
    } else {
        None
    };
    let env = Environment {
        project: format!("lakecursor-table-topic-{}", std::process::id()),
        table_topic: true,
        published_tag,
    };
    let result = run(&env);
    if result.is_err() {
        let _ = env
            .compose(&[
                "logs",
                "--tail",
                "70",
                "automq",
                "iceberg-rest",
                "schema-registry",
                "flink",
                "spark",
                "lakecursor",
            ])
            .run();
    }
    result
}
