//! Exercise genuine consumer commits against AutoMQ and verify the collector through HTTP.
mod table_topic;
pub(crate) use table_topic::smoke as table_topic_smoke;

use crate::{Run, docker};
use anyhow::{Result, ensure};
use base64::{Engine, engine::general_purpose::STANDARD};
use serde_json::Value;
use std::{
    process::{Command, Stdio},
    thread,
    time::{Duration, Instant},
};

const TOPIC: &str = "lakecursor-smoke-orders";
const BOOTSTRAP: &str = "automq:9092";
const USER: &str = "smoke";
const PASSWORD: &str = "disposable-kafka-smoke";

struct Environment {
    project: String,
    table_topic: bool,
    published_tag: Option<String>,
}

impl Environment {
    fn compose(&self, args: &[&str]) -> Command {
        let mut cmd = docker(&["compose", "-p", &self.project, "-f", "compose.yaml"]);
        if let Some(tag) = &self.published_tag {
            cmd.env("LAKECURSOR_IMAGE_TAG", tag);
        } else {
            cmd.args(["-f", "compose.build.yaml"]);
        }
        cmd.args(["-f", "compose.kafka.yaml", "--profile", "kafka"]);
        if self.table_topic {
            cmd.args(["-f", "compose.table-topic.yaml", "--profile", "table-topic"]);
        }
        cmd.args(args)
            .env("LAKECURSOR_HTTP_PORT", "0")
            .env("LAKECURSOR_GRPC_PORT", "0")
            .env("LAKECURSOR_DATABASE_URL", "memory")
            .env("LAKECURSOR_BASE_PATH", "/")
            .env("LAKECURSOR_BASIC_USER", USER)
            .env("LAKECURSOR_BASIC_PASSWORD", PASSWORD)
            .env_remove("LAKECURSOR_BASIC_PASSWORD_FILE")
            .env("LAKECURSOR_DATA_VOLUME", format!("{}_data", self.project))
            .env_remove("OTEL_EXPORTER_OTLP_METRICS_ENDPOINT");
        cmd
    }

    fn kafka(&self, script: &str, args: &[&str]) -> Command {
        let mut cmd = self.compose(&[
            "exec",
            "-T",
            "automq",
            &format!("/opt/automq/kafka/bin/{script}.sh"),
        ]);
        cmd.args(args);
        cmd
    }

    fn produce(&self, count: &str) -> Result<()> {
        self.kafka(
            "kafka-producer-perf-test",
            &[
                "--topic",
                TOPIC,
                "--num-records",
                count,
                "--throughput",
                "-1",
                "--record-size",
                "32",
                "--producer-props",
                "bootstrap.servers=automq:9092",
                "partitioner.class=org.apache.kafka.clients.producer.RoundRobinPartitioner",
                "batch.size=0",
                "linger.ms=0",
            ],
        )
        .run()
    }

    fn consume(&self, topic: &str, group: &str, count: &str) -> Command {
        let mut cmd = self.kafka(
            "kafka-console-consumer",
            &[
                "--bootstrap-server",
                BOOTSTRAP,
                "--topic",
                topic,
                "--group",
                group,
                "--from-beginning",
                "--max-messages",
                count,
                "--timeout-ms",
                "30000",
                "--consumer-property",
                "enable.auto.commit=true",
                "--consumer-property",
                "auto.commit.interval.ms=100",
            ],
        );
        cmd.stdout(Stdio::null());
        cmd
    }

    fn url(&self) -> Result<String> {
        Ok(format!(
            "http://{}",
            self.compose(&["port", "lakecursor", "7878"]).read()?
        ))
    }
}

impl Drop for Environment {
    fn drop(&mut self) {
        if let Err(error) = self
            .compose(&["down", "--volumes", "--remove-orphans"])
            .run()
        {
            eprintln!("Kafka smoke cleanup failed: {error}");
        }
    }
}

fn get(url: &str) -> Result<ureq::Body> {
    let token = STANDARD.encode(format!("{USER}:{PASSWORD}"));
    Ok(ureq::get(url)
        .header("Authorization", format!("Basic {token}"))
        .call()?
        .into_body())
}

fn rows(url: &str) -> Result<Vec<Value>> {
    let model: Value = get(&format!("{url}/api/v1/overview"))?.read_json()?;
    Ok(model["consumers"].as_array().cloned().unwrap_or_default())
}

fn wait_for(url: &str, condition: impl Fn(&[Value]) -> bool) -> Result<()> {
    let deadline = Instant::now() + Duration::from_secs(90);
    while Instant::now() < deadline {
        if let Ok(rows) = rows(url)
            && condition(&rows)
        {
            return Ok(());
        }
        thread::sleep(Duration::from_secs(2));
    }
    anyhow::bail!(
        "Kafka reader positions did not reach expected values: {:?}",
        rows(url)?
    )
}

fn has_lag(rows: &[Value], group: &str, lag: i64) -> bool {
    rows.iter().any(|row| {
        row["name"] == group
            && row["format"] == "Kafka"
            && row["reference"] == "automq-smoke"
            && row["offset_lag"] == lag
            && row["kafka"]["partitions"]
                .as_array()
                .is_some_and(|parts| parts.len() == 2)
    })
}

pub fn smoke() -> Result<()> {
    let env = Environment {
        project: format!("lakecursor-kafka-{}", std::process::id()),
        table_topic: false,
        published_tag: None,
    };
    env.compose(&["up", "--build", "--wait", "automq", "lakecursor"])
        .run()?;
    let url = env.url()?;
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
    env.produce("200")?;
    env.consume(TOPIC, "audit", "20").run()?;
    env.consume(TOPIC, "analytics", "100").run()?;
    wait_for(&url, |rows| {
        has_lag(rows, "audit", 180) && has_lag(rows, "analytics", 100)
    })?;
    println!("AutoMQ groups: audit lag 180 offsets; analytics lag 100 offsets");

    env.consume(TOPIC, "audit", "180").run()?;
    wait_for(&url, |rows| {
        has_lag(rows, "audit", 0) && has_lag(rows, "analytics", 100)
    })?;
    println!("Audit caught up; analytics retained its independent position");

    // Keep a real consumer assigned while it waits for the next record.
    let mut live = env.consume(TOPIC, "live", "201").spawn()?;
    let active = wait_for(&url, |rows| {
        rows.iter().any(|r| {
            r["name"] == "live"
                && r["kafka"]["member_count"].as_u64().is_some_and(|n| n > 0)
                && r["kafka"]["partitions"].as_array().is_some_and(|parts| {
                    parts
                        .iter()
                        .any(|p| p["member_id"].as_str().is_some_and(|s| !s.is_empty()))
                })
        })
    });
    let produced = env.produce("1");
    if produced.is_err() {
        let _ = live.kill();
    }
    let status = live.wait()?;
    active?;
    produced?;
    ensure!(status.success(), "Live Kafka reader failed");
    wait_for(&url, |rows| {
        rows.iter().any(|r| {
            r["name"] == "live"
                && r["offset_lag"] == 0
                && r["kafka"]["member_count"] == 0
                && r["kafka"]["partitions"].as_array().is_some_and(|parts| {
                    parts.iter().map(|p| p["end"].as_i64()).sum::<Option<i64>>() == Some(201)
                        && parts
                            .iter()
                            .map(|p| p["committed"].as_i64())
                            .sum::<Option<i64>>()
                            == Some(201)
                })
        })
    })?;
    let html = get(&format!("{url}/?page=consumers"))?.read_to_string()?;
    ensure!(
        html.contains("Offset lag")
            && html.contains("Partition positions")
            && html.contains("analytics"),
        "Kafka reader detail missing"
    );
    let html = get(&format!("{url}/?page=datasets"))?.read_to_string()?;
    ensure!(
        html.contains(TOPIC) && html.contains("Earliest offset"),
        "Kafka topic view missing"
    );
    println!("Kafka group assignments and reader/topic views verified");
    Ok(())
}
