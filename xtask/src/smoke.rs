use crate::{Container, Run, docker, source_compose, wait_ready};
use anyhow::{Context, Result, ensure};
use serde_json::{Value, json};
use std::{env, fs, process::Command, time::Instant};

const DATABASES: [(&str, &str); 4] = [
    ("LAKECURSOR_TEST_POSTGRES", "lw_test"),
    ("LAKECURSOR_TEST_CAP_POSTGRES", "lw_cap"),
    ("LAKECURSOR_TEST_UI_POSTGRES", "lw_ui"),
    ("LAKECURSOR_TEST_ATOMIC_POSTGRES", "lw_atomic"),
];

fn create_databases(id: &str) -> Result<()> {
    for (_, name) in DATABASES {
        docker(&["exec", id, "createdb", "-U", "postgres", name]).run()?;
    }
    Ok(())
}
fn database() -> Result<Container> {
    let db = Container::start(&[
        "--network",
        "none",
        "-e",
        "POSTGRES_HOST_AUTH_METHOD=trust",
        "postgres:17-alpine",
    ])?;
    wait_ready(|| {
        docker(&[
            "exec",
            &db.0,
            "pg_isready",
            "-q",
            "-h",
            "127.0.0.1",
            "-U",
            "postgres",
        ])
        .status()
        .is_ok_and(|s| s.success())
    })?;
    Ok(db)
}

// Cargo chooses the integration binary's hash and output layout.
pub fn service_test() -> Result<()> {
    let messages = Command::new("cargo")
        .args([
            "test",
            "--locked",
            "--test",
            "service",
            "--no-run",
            "--message-format=json",
        ])
        .read()?;
    for line in messages.lines() {
        let msg: Value = serde_json::from_str(line)?;
        if msg["reason"] == "compiler-artifact"
            && msg["target"]["name"] == "service"
            && let Some(path) = msg["executable"].as_str()
        {
            fs::copy(path, "/service")?;
            return Ok(());
        }
    }
    anyhow::bail!("Cargo did not produce the service integration test")
}

pub fn postgres() -> Result<()> {
    let image = "lakecursor:postgres-test";
    docker(&["build", "--target", "postgres-test", "-t", image, "."]).run()?;
    let db = database()?;
    create_databases(&db.0)?;
    let mut test = docker(&["run", "--rm", "--network", &format!("container:{}", db.0)]);
    for (var, name) in DATABASES {
        test.args(["-e", &format!("{var}=postgres://postgres@127.0.0.1/{name}")]);
    }
    test.arg(image).run()
}

pub fn ci_rust() -> Result<()> {
    create_databases(&env::var("LAKECURSOR_TEST_POSTGRES_CONTAINER")?)?;
    for args in [
        &["fmt", "--check"][..],
        &[
            "clippy",
            "--locked",
            "--all-targets",
            "--",
            "-D",
            "warnings",
        ],
        &["check", "--locked", "--no-default-features"],
        &["test", "--locked", "--", "--include-ignored"],
    ] {
        Command::new("cargo").args(args).run()?;
    }
    Ok(())
}

/// Source builds keep the dashboard running for local development. CI tests
/// the pull-only Compose file in an isolated project and removes its volumes.
pub fn mixed(published: bool) -> Result<()> {
    let revision = Command::new("git").args(["rev-parse", "HEAD"]).read()?;
    let project = format!("lakecursor-release-{}", &revision[..12]);
    let compose = |args: &[&str]| {
        if published {
            let mut cmd = docker(&["compose", "-p", &project, "--profile", "smoke"]);
            cmd.args(args);
            cmd.env("LAKECURSOR_IMAGE_TAG", format!("sha-{revision}"));
            cmd
        } else {
            let mut cmd = source_compose(args);
            cmd.env("LAKECURSOR_BUILD_REVISION", &revision);
            cmd
        }
    };
    let result = (|| {
        if published {
            compose(&["pull"]).run()?;
            compose(&[
                "up",
                "--no-build",
                "--pull",
                "never",
                "--wait",
                "lakecursor",
                "rustfs",
            ])
            .run()?;
            compose(&[
                "up",
                "--no-build",
                "--pull",
                "never",
                "--no-deps",
                "--abort-on-container-failure",
                "flink",
                "spark",
            ])
            .run()?;
        } else {
            compose(&["up", "--build", "--wait", "lakecursor", "rustfs"]).run()?;
            compose(&[
                "up",
                "--build",
                "--no-deps",
                "--abort-on-container-failure",
                "flink",
                "spark",
            ])
            .run()?;
        }
        for engine in ["flink", "spark"] {
            let id = compose(&["ps", "-aq", engine]).read()?;
            let status = docker(&[
                "inspect",
                "-f",
                "{{.State.Status}} {{.State.ExitCode}}",
                &id,
            ])
            .read()?;
            ensure!(
                status == "exited 0",
                "{engine} did not finish successfully: {status}"
            );
        }
        Ok(())
    })();
    let cleanup = if published {
        compose(&["down", "--volumes"]).run()
    } else {
        compose(&["stop", "rustfs"]).run()
    };
    result?;
    cleanup
}

pub fn flink(mode: &str, args: &[String]) -> Result<()> {
    let first = args.first().map(String::as_str);
    let mut job = source_compose(&["run", "--rm", "flink-smoke"]);
    job.env("LAKECURSOR_FLINK_MODE", mode);
    if mode == "catchup" {
        ensure!(
            args.len() <= 2,
            "Expected optional snapshot count and seconds"
        );
        if let Some(count) = first {
            ensure!(
                count.parse::<u32>()? > 0,
                "Expected positive snapshot count"
            );
            job.env("LAKECURSOR_FLINK_BACKLOG", count);
        }
    } else {
        ensure!(args.len() <= 1, "Expected optional seconds");
    }
    if let Some(seconds) = args.get(usize::from(mode == "catchup")) {
        ensure!(
            (30..=1200).contains(&seconds.parse::<u32>()?),
            "Expected 30 to 1200 seconds"
        );
        job.env("LAKECURSOR_FLINK_SECONDS", seconds);
    }
    job.run()
}

fn api(client: &ureq::Agent, path: &str, body: Option<Value>) -> Result<Value> {
    let url = format!("http://127.0.0.1:7878/api/v1/{path}");
    let mut response = match body {
        Some(value) => client.post(url).send_json(value)?,
        None => client.get(url).call()?,
    };
    Ok(response
        .body_mut()
        .with_config()
        .limit(256 * 1024 * 1024)
        .read_json()?)
}

pub fn example(catchup: bool) -> Result<()> {
    let client = ureq::Agent::new_with_defaults();
    let mut events = vec![
        json!({"event_id":"orders-observation-001","type":"revision.observed","dataset":"sales.orders","format":"Iceberg","consumer":"orders-rollup","observed_head":true,"operation":"append","revision":"92841","parent":"72036","records":200,"bytes":1250000,"files":1}),
        json!({"event_id":"orders-read-001","type":"consumer.processed","dataset":"sales.orders","consumer":"orders-rollup","instance":"worker-1","revision":"72036"}),
    ];
    if catchup {
        events = vec![
            json!({"event_id":"orders-read-002","type":"consumer.processed","dataset":"sales.orders","consumer":"orders-rollup","instance":"worker-1","revision":"92841"}),
        ];
    }
    for event in events {
        println!("{}", api(&client, "events", Some(event))?);
    }
    Ok(())
}

// Only the disposable benchmark sidecar reads the Linux server's process namespace.
fn rss() -> Result<u64> {
    let text = fs::read_to_string("/proc/1/status")?;
    let mut parts = text
        .lines()
        .find_map(|s| s.strip_prefix("VmRSS:"))
        .context("No server RSS")?
        .split_whitespace();
    Ok(parts.next().context("Missing RSS")?.parse()?)
}
fn sample(client: &ureq::Agent, count: u32, latency: &mut Vec<f64>) -> Result<()> {
    let before = rss()?;
    let start = Instant::now();
    let view = api(client, "overview", None)?;
    let ms = start.elapsed().as_secs_f64() * 1000.;
    ensure!(
        view["consumers"]
            .as_array()
            .context("Missing consumers")?
            .len()
            == count as usize,
        "Unexpected reader count"
    );
    let after = rss()?;
    let storage = api(client, "storage", None)?;
    latency.sort_by(f64::total_cmp);
    let percentile = |p: usize| {
        if latency.is_empty() {
            0.0
        } else {
            latency[(latency.len() - 1) * p / 100]
        }
    };
    let p50 = percentile(50);
    let p95 = percentile(95);
    println!(
        "{count},{},{},{before},{after},{ms:.1},{p50:.3},{p95:.3}",
        storage["reports"], storage["allocated_bytes"]
    );
    latency.clear();
    Ok(())
}
fn seed_event(client: &ureq::Agent, latency: &mut Vec<f64>, mut body: Value) -> Result<()> {
    body["dataset"] = json!("bench.orders");
    body["format"] = json!("Iceberg");
    let start = Instant::now();
    ensure!(
        api(client, "events", Some(body))?["duplicate"] != true,
        "Duplicate benchmark event"
    );
    latency.push(start.elapsed().as_secs_f64() * 1000.);
    Ok(())
}

fn seed(count: u32) -> Result<()> {
    ensure!(
        fs::read_to_string("/proc/1/comm")?.trim() == "lakecursor",
        "Requires a disposable Lakecursor process namespace"
    );
    let client = ureq::Agent::new_with_defaults();
    wait_ready(|| client.get("http://127.0.0.1:7878/healthz").call().is_ok())?;
    ensure!(
        api(&client, "storage", None)?["reports"] == 0,
        "Expected a fresh store"
    );
    let mut latency = Vec::new();
    println!(
        "readers,reports,allocated_bytes,rss_before_kib,rss_after_kib,overview_ms,ingest_p50_ms,ingest_p95_ms"
    );
    sample(&client, 0, &mut latency)?;
    for i in 1..=100 {
        seed_event(
            &client,
            &mut latency,
            json!({"event_id":format!("snapshot-{i}"),"type":"revision.observed","revision":i.to_string(),
            "parent":if i>1{(i-1).to_string()}else{String::new()},"root":i==1,"bytes":1000000,"records":5000,"files":10,"operation":"append","observed_head":true}),
        )?;
    }
    for i in 1..=count {
        let rev = (1 + i % 100).to_string();
        let mut reader = json!({"consumer":format!("stream-{i:06}"),"revision":rev,"engine":if i%2==1{"Spark"}else{"Flink"}});
        let mut progress = reader.clone();
        progress["type"] = json!("consumer.processed");
        progress["event_id"] = json!(format!("processed-{i}"));
        if i % 2 == 1 {
            progress["spark_batch"] = json!({"batch_id":i,"revision":rev,"file_position":10,"added_files":10,"input_rows":5000,"duration_ms":300});
        } else {
            let workers=(0..3).map(|j|json!({"subtask":j,"current":"","split":0,"last_finished":rev,"last_split":j+1,"completed":if j==0{4}else{3}})).collect::<Vec<_>>();
            progress["split_progress"] =
                json!({"revision":rev,"total":10,"finished":10,"workers":workers});
        }
        seed_event(&client, &mut latency, progress)?;
        reader["type"] = json!("consumer.checkpoint");
        reader["event_id"] = json!(format!("ck-{i}"));
        seed_event(&client, &mut latency, reader)?;
        if [1000, 5000, count].contains(&i) {
            sample(&client, i, &mut latency)?;
        }
    }
    Ok(())
}
/// Keep synthetic reports and browser instrumentation off the developer's
/// normal instance. Both containers use the same isolated loopback network.
pub fn browser_bench(args: &[String]) -> Result<()> {
    ensure!(args.len() <= 1, "usage: bench:browser [seconds]");
    let seconds = args.first().map_or("60", String::as_str);
    ensure!(
        (10..=3600).contains(&seconds.parse::<u32>()?),
        "expected 10 to 3600 seconds"
    );
    let server = docker(&["build", "--quiet", "."]).read()?;
    let browser = docker(&["build", "--quiet", "tools/browser"]).read()?;
    let service = Container::start(&["--network", "none", &server])?;
    docker(&[
        "run",
        "--rm",
        "--init",
        "--shm-size=512m",
        "--network",
        &format!("container:{}", service.0),
        &browser,
        seconds,
    ])
    .run()
}

pub fn bench(args: &[String], client: bool) -> Result<()> {
    let count = args
        .first()
        .map_or("10000", String::as_str)
        .parse::<u32>()?;
    ensure!(
        count > 0 && args.len() <= 2 && args.get(1).is_none_or(|a| a == "postgres"),
        "Expected [reader-count] [postgres]"
    );
    if client {
        return seed(count);
    }
    docker(&[
        "build",
        "--target",
        "task-runner",
        "-t",
        "lakecursor:xtask",
        ".",
    ])
    .run()?;
    let image = env::var("LAKECURSOR_BENCH_IMAGE").unwrap_or_else(|_| "lakecursor:local".into());
    let db;
    let server = if args.len() == 2 {
        db = database()?;
        Container::start(&[
            "--network",
            &format!("container:{}", db.0),
            "-e",
            "LAKECURSOR_DATABASE_URL=postgres://postgres@127.0.0.1/postgres",
            &image,
        ])?
    } else {
        Container::start(&["--network", "none", &image])?
    };
    let namespace = format!("container:{}", server.0);
    docker(&[
        "run",
        "--rm",
        "--pid",
        &namespace,
        "--network",
        &namespace,
        "lakecursor:xtask",
        "bench-client",
        &count.to_string(),
    ])
    .run()
}
