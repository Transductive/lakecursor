use axum::{
    Router,
    body::{Body, to_bytes},
    http::Request,
};
use chrono::Utc;
use lakewatch::{
    protocol::{Event, ingestion_client::IngestionClient, ingestion_server::IngestionServer},
    server::{App, router},
    store::{Error, Store},
};
use serde_json::{Value, json};
use tokio::net::TcpListener;
use tokio_stream::wrappers::TcpListenerStream;
use tower::ServiceExt;

fn api(store: Store) -> Router {
    router(App {
        store,
        demo: false,
        grpc_port: 50051,
    })
}

async fn get(store: &Store, path: &str) -> String {
    let req = Request::get(path).body(Body::empty()).unwrap();
    let r = api(store.clone()).oneshot(req).await.unwrap();
    assert_eq!(r.status(), 200);
    String::from_utf8(to_bytes(r.into_body(), usize::MAX).await.unwrap().to_vec()).unwrap()
}
async fn overview(store: &Store) -> Value {
    serde_json::from_str(&get(store, "/api/v1/overview").await).unwrap()
}
async fn post(store: &Store, e: &Value, status: u16) -> String {
    let req = Request::post("/api/v1/events")
        .header("content-type", "application/json")
        .body(Body::from(e.to_string()))
        .unwrap();
    let r = api(store.clone()).oneshot(req).await.unwrap();
    assert_eq!(r.status().as_u16(), status);
    String::from_utf8(to_bytes(r.into_body(), usize::MAX).await.unwrap().to_vec()).unwrap()
}
async fn memory() -> Store {
    Store::open("sqlite::memory:").await.unwrap()
}
fn event(id: &str, kind: &str, rev: &str) -> Event {
    Event {
        event_id: id.into(),
        dataset: "sales.orders".into(),
        kind: kind.into(),
        revision: rev.into(),
        ..Default::default()
    }
}
fn commit(id: &str, rev: &str, parent: &str) -> Event {
    Event {
        producer: "writer".into(),
        parent: parent.into(),
        ..event(id, "revision.committed", rev)
    }
}
fn checkpoint(id: &str, rev: &str) -> Event {
    Event {
        consumer: "reader".into(),
        ..event(id, "consumer.checkpoint", rev)
    }
}

#[tokio::test]
async fn http_and_grpc_share_the_same_durable_position() {
    let store = memory().await;
    let e = json!({"event_id":"a","type":"revision.committed","dataset":"sales.orders","producer":"writer","revision":"7","parent":"9822442444111234873","records":55});
    assert!(post(&store, &e, 200).await.contains("\"duplicate\":false"));
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let grpc = IngestionServer::new(store.clone());
    let task = tokio::spawn(
        tonic::transport::Server::builder()
            .add_service(grpc)
            .serve_with_incoming(TcpListenerStream::new(listener)),
    );
    let mut client = IngestionClient::connect(url).await.unwrap();
    assert!(
        client
            .report(serde_json::from_value::<Event>(e).unwrap())
            .await
            .unwrap()
            .into_inner()
            .duplicate
    );
    assert_eq!(
        client.report(Event::default()).await.unwrap_err().code(),
        tonic::Code::InvalidArgument
    );
    client
        .report(checkpoint("b", "9822442444111234873"))
        .await
        .unwrap();
    let v = overview(&store).await;
    assert_eq!(v["consumers"][0]["lag"]["revisions"], 1);
    assert_eq!(v["consumers"][0]["lag"]["records"], 55);
    assert_eq!(v["consumers"][0]["lag"]["bytes"], Value::Null);
    assert_eq!(v["consumers"][0]["status"], "Lagging");
    assert_eq!(
        v["activity"]
            .as_array()
            .unwrap()
            .iter()
            .map(|b| b["commits"].as_u64().unwrap())
            .sum::<u64>(),
        1
    );
    task.abort();
}

#[tokio::test]
async fn simultaneous_retries_append_once() {
    let store = memory().await;
    let req = commit("1", "a", "");
    let (a, b) = tokio::join!(store.report(req.clone()), store.report(req));
    assert_ne!(a.unwrap().duplicate, b.unwrap().duplicate);
    assert!(matches!(
        store.report(commit("1", "b", "")).await,
        Err(Error::Conflict(_))
    ));
    assert_eq!(
        serde_json::from_str::<Vec<Event>>(&get(&store, "/api/v1/events").await)
            .unwrap()
            .len(),
        1
    );
}

#[tokio::test]
async fn rejects_bad_reports_and_cycles() {
    let s = memory().await;
    post(
        &s,
        &json!({"type":"unknown","event_id":"1","dataset":"x"}),
        400,
    )
    .await;
    post(
        &s,
        &json!({"type":"heartbeat","event_id":"1","dataset":"x","consumer":"a","typo":1}),
        422,
    )
    .await;
    for bad in [
        commit("1", "same", "same"),
        Event {
            bytes: Some(-1),
            ..commit("1", "a", "")
        },
        checkpoint("1", ""),
        Event {
            producer: "also".into(),
            ..checkpoint("1", "b")
        },
    ] {
        assert!(matches!(s.report(bad).await, Err(Error::Invalid(_))));
    }
    s.report(commit("a", "a", "b")).await.unwrap();
    s.report(commit("b", "b", "c")).await.unwrap();
    for bad in [commit("c", "c", "a"), commit("d", "a", "other")] {
        assert!(matches!(s.report(bad).await, Err(Error::Conflict(_))));
    }
    assert_eq!(overview(&s).await["datasets"][0]["head"], "b");
}

#[tokio::test]
async fn backfill_and_branch_reset_preserve_lineage() {
    let s = memory().await;
    s.report(Event {
        root: true,
        ..commit("1", "base", "")
    })
    .await
    .unwrap();
    s.report(commit("2", "head", "middle")).await.unwrap();
    s.report(checkpoint("3", "base")).await.unwrap();
    assert_eq!(overview(&s).await["consumers"][0]["status"], "Unknown");
    s.report(Event {
        parent: "base".into(),
        ..event("4", "revision.observed", "middle")
    })
    .await
    .unwrap();
    assert_eq!(overview(&s).await["consumers"][0]["lag"]["revisions"], 2);
    s.report(Event {
        reference: "dev".into(),
        ..commit("5", "side", "base")
    })
    .await
    .unwrap();
    s.report(checkpoint("6", "side")).await.unwrap();
    assert_eq!(overview(&s).await["consumers"][0]["status"], "Diverged");
    s.report(event("7", "reference.updated", "side"))
        .await
        .unwrap();
    let data = overview(&s).await;
    assert_eq!(data["consumers"][0]["status"], "Healthy");
    assert_eq!(data["datasets"].as_array().unwrap().len(), 2);
}

#[tokio::test]
async fn out_of_order_and_heartbeat_do_not_move_the_checkpoint() {
    let s = memory().await;
    let now = Utc::now().timestamp_millis();
    s.report(Event {
        timestamp_ms: Some(now - 490000),
        ..commit("a", "head", "base")
    })
    .await
    .unwrap();
    s.report(Event {
        timestamp_ms: Some(now - 500000),
        ..commit("b", "base", "")
    })
    .await
    .unwrap();
    s.report(Event {
        timestamp_ms: Some(now - 400000),
        ..checkpoint("c", "base")
    })
    .await
    .unwrap();
    assert_eq!(overview(&s).await["consumers"][0]["status"], "Stale");
    s.report(Event {
        consumer: "reader".into(),
        ..event("d", "heartbeat", "")
    })
    .await
    .unwrap();
    s.report(Event {
        timestamp_ms: Some(now - 440000),
        ..checkpoint("e", "older")
    })
    .await
    .unwrap();
    let view = overview(&s).await;
    let row = &view["consumers"][0];
    assert_eq!(row["status"], "Stalled");
    assert_eq!(row["checkpoint"], "base");
    assert_eq!(row["lag"]["milliseconds"], 10000);
    s.report(Event {
        consumer: "reader".into(),
        current: "head".into(),
        next: "next".into(),
        ..event("f", "consumer.progress", "")
    })
    .await
    .unwrap();
    let data = overview(&s).await;
    assert_eq!(data["consumers"][0]["current"], "head");
    assert_eq!(data["consumers"][0]["checkpoint"], "base");
    s.report(checkpoint("g", "head")).await.unwrap();
    assert_eq!(overview(&s).await["consumers"][0]["current"], "");
}

#[tokio::test]
async fn renders_empty_and_escaped_pages() {
    let s = memory().await;
    assert!(get(&s, "/").await.contains("Waiting for the first report"));
    let hostile = "<script>alert(0)</script>";
    s.report(Event {
        consumer: hostile.into(),
        ..checkpoint("1", "rev")
    })
    .await
    .unwrap();
    for url in [
        "/?range=15",
        "/?page=consumers",
        "/?page=datasets",
        "/?page=producers",
        "/?page=activity",
    ] {
        let html = get(&s, url).await;
        assert!(html.contains("Lakewatch"));
        assert!(!html.contains(hostile));
    }
}

async fn restart(url: &str) {
    let s = Store::open(url).await.unwrap();
    let id = Utc::now().timestamp_micros().to_string();
    let req = Event {
        dataset: id.clone(),
        ..commit(&id, "abc", "")
    };
    assert!(!s.report(req.clone()).await.unwrap().duplicate);
    drop(s);
    // Wait for the writer task to drain and release its database lock.
    let reopened = tokio::time::timeout(std::time::Duration::from_secs(6), async {
        loop {
            match Store::open(url).await {
                Ok(store) => break store,
                Err(e) => {
                    eprintln!("{e}");
                    tokio::time::sleep(std::time::Duration::from_millis(30)).await;
                }
            }
        }
    })
    .await
    .unwrap();
    assert!(reopened.report(req).await.unwrap().duplicate);
    assert!(
        overview(&reopened).await["datasets"]
            .as_array()
            .unwrap()
            .iter()
            .any(|r| r["name"] == id && r["head"] == "abc")
    );
}

#[tokio::test]
async fn sqlite_reopens_and_deduplicates() {
    let dir = tempfile::tempdir().unwrap();
    restart(&format!(
        "sqlite://{}/events.db?mode=rwc",
        dir.path().display()
    ))
    .await;
}

#[tokio::test]
#[ignore = "requires a disposable LAKEWATCH_TEST_POSTGRES database"]
async fn postgres_reopens_and_deduplicates() {
    let url = std::env::var("LAKEWATCH_TEST_POSTGRES").unwrap();
    assert!(url.starts_with("postgres"));
    restart(&url).await;
    tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    cleanup_restart(&url).await;
}

#[tokio::test]
async fn dashboard_ranks_unrounded_bytes_and_distinguishes_missing_counts() {
    let s = memory().await;
    for (name, size) in [
        ("a-missing", None),
        ("b-zero", Some(0)),
        ("c-smaller", Some(1_230_000_000)),
        ("d-larger", Some(1_230_000_001)),
    ] {
        s.report(Event {
            dataset: name.into(),
            bytes: size,
            records: Some(1234567),
            ..commit(&format!("commit-{name}"), "head", "prev")
        })
        .await
        .unwrap();
        s.report(Event {
            dataset: name.into(),
            consumer: name.into(),
            ..checkpoint(&format!("read-{name}"), "prev")
        })
        .await
        .unwrap();
    }
    for path in ["/", "/?page=consumers"] {
        let html = get(&s, path).await;
        let position = |name: &str| html.find(&format!("data-name=\"{name}\"")).unwrap();
        assert!(position("d-larger") < position("c-smaller"));
        assert!(position("c-smaller") < position("b-zero"));
        assert!(position("b-zero") < position("a-missing"));
        for expected in [
            "1.23 GB",
            "1,230,000,001 bytes",
            "1,234,567",
            "0 B",
            "no usable byte count",
            "Observed head",
        ] {
            assert!(html.contains(expected), "{expected}");
        }
        for unwanted in [
            "Healthy",
            "Consumer health",
            "Stalled",
            "Lagging",
            "All statuses",
        ] {
            assert!(!html.contains(unwanted));
        }
    }
    let api = overview(&s).await;
    assert_eq!(api["consumers"][3]["lag"]["bytes"], 1_230_000_001);
    assert!(api["consumers"][0]["lag"]["bytes"].is_null());
}

async fn lineage(s: &Store) -> Value {
    serde_json::from_str(&get(s, "/api/v1/lineage?dataset=sales.orders").await).unwrap()
}

#[tokio::test]
async fn lineage_tracks_verified_edges_tags_and_pointer_changes_only() {
    let s = memory().await;
    s.report(Event {
        format: "Iceberg".into(),
        root: true,
        ..commit("1", "base", "")
    })
    .await
    .unwrap();
    s.report(commit("2", "843", "base")).await.unwrap();
    s.report(Event {
        reference: "qa".into(),
        ..commit("3", "77", "base")
    })
    .await
    .unwrap();
    s.report(Event {
        parent: "base".into(),
        ..event("4", "revision.observed", "77")
    })
    .await
    .unwrap();
    s.report(Event {
        reference: "release".into(),
        reference_type: "tag".into(),
        ..event("5", "reference.updated", "base")
    })
    .await
    .unwrap();
    let bad = Event {
        reference: "release".into(),
        ..commit("tag-commit", "new", "base")
    };
    assert!(matches!(s.report(bad).await, Err(Error::Conflict(_))));
    s.report(checkpoint("6", "base")).await.unwrap();
    s.report(Event {
        consumer: "reader".into(),
        current: "843".into(),
        next: "pending".into(),
        ..event("7", "consumer.progress", "")
    })
    .await
    .unwrap();
    let before = lineage(&s).await;
    assert_eq!(before["total"], 3);
    let root = before["revisions"]
        .as_array()
        .unwrap()
        .iter()
        .find(|r| r["id"] == "base")
        .unwrap();
    assert_eq!(root["children"], 2);
    assert_eq!(root["kind"], "snapshot");
    assert_eq!(
        before["references"][2],
        json!({"kind":"tag","head":"base","name":"release"})
    );
    assert_eq!(before["references"][1]["head"], "77");
    let reader = &before["consumers"][0];
    assert_eq!(reader["checkpoint"], "base");
    assert_eq!(reader["current"], "843");
    assert_eq!(reader["next"], "pending");
    for name in ["reader", "only-heartbeats"] {
        s.report(Event {
            consumer: name.into(),
            ..event(name, "heartbeat", "")
        })
        .await
        .unwrap();
    }
    let after = lineage(&s).await;
    assert_eq!(after["consumers"], before["consumers"]);
    assert_eq!(after["revisions"], before["revisions"]);
    s.report(checkpoint("8", "843")).await.unwrap();
    let moved = lineage(&s).await;
    assert_eq!(moved["consumers"][0]["checkpoint"], "843");
    assert_eq!(moved["consumers"][0]["current"], "");
}

#[tokio::test]
async fn revision_window_uses_event_time_and_counts_unique_reported_nodes() {
    let s = memory().await;
    let t = Utc::now().timestamp_millis() - 10_000;
    for i in (1..=105).rev() {
        s.report(Event {
            timestamp_ms: Some(t + i),
            revision_type: "manifest".into(),
            ..commit(
                &format!("e-{i}"),
                &format!("r-{i}"),
                &format!("r-{}", i - 1),
            )
        })
        .await
        .unwrap();
    }
    s.report(event("repeat", "revision.observed", "r-1"))
        .await
        .unwrap();
    let data = lineage(&s).await;
    assert_eq!(data["total"], 105);
    assert_eq!(data["revisions"].as_array().unwrap().len(), 100);
    assert_eq!(data["revisions"][0]["id"], "r-105");
    assert_eq!(data["revisions"][99]["parent"], "r-5");
    assert_eq!(data["revisions"][99]["kind"], "manifest");
    let small: Value =
        serde_json::from_str(&get(&s, "/api/v1/lineage?dataset=sales.orders&limit=10").await)
            .unwrap();
    assert_eq!(small["revisions"].as_array().unwrap().len(), 10);
    for n in [0, 501] {
        let req = Request::get(format!("/api/v1/lineage?dataset=sales.orders&limit={n}"))
            .body(Body::empty())
            .unwrap();
        assert_eq!(api(s.clone()).oneshot(req).await.unwrap().status(), 400);
    }
    let html = get(&s, "/?page=datasets").await;
    assert!(html.contains("Go live") && html.contains("Last 100"));
    assert!(!html.contains("id=\"live\""));
}

#[tokio::test]
async fn reader_observations_distinguish_rewrites_replays_and_expiry() {
    let s = memory().await;
    let now = Utc::now().timestamp_millis();
    for (i, (id, parent, bytes, operation)) in [
        ("a", "", 1, "append"),
        ("b", "a", 60000, "append"),
        ("c", "b", 500000000000, "replace"),
        ("d", "c", 20000, "append"),
        ("e", "d", 10000, "append"),
    ]
    .iter()
    .enumerate()
    {
        let t = now - 90000 + i as i64 * 10000;
        s.report(Event {
            consumer: "observer".into(),
            operation: operation.to_string(),
            parent: parent.to_string(),
            bytes: Some(*bytes),
            committed_at_ms: Some(t),
            timestamp_ms: Some(t),
            observed_head: true,
            ..event(id, "revision.observed", id)
        })
        .await
        .unwrap();
        if *id == "d" {
            s.report(Event {
                timestamp_ms: Some(now - 60000),
                ..checkpoint("start", "a")
            })
            .await
            .unwrap();
        }
    }
    let end = Event {
        timestamp_ms: Some(now - 1000),
        processed_bytes: Some(42),
        duration_ms: Some(500),
        ..checkpoint("end", "b")
    };
    s.report(end.clone()).await.unwrap();
    assert!(s.report(end).await.unwrap().duplicate);
    let data = overview(&s).await;
    assert_eq!(data["consumers"].as_array().unwrap().len(), 1);
    let row = &data["consumers"][0];
    assert_eq!(row["lag"]["bytes"], 30000);
    assert_eq!(row["lag"]["revisions"], 3);
    assert_eq!(row["lag"]["milliseconds"], 30000);
    assert_eq!(row["processed_bytes"], 42);
    assert_eq!(row["last_throughput_bps"], 84);
    assert!((36000..37000).contains(&row["pace"]["catch_up_ms"].as_i64().unwrap()));
    s.report(checkpoint("rewind", "a")).await.unwrap();
    s.report(event("expiry", "revision.expired", "a"))
        .await
        .unwrap();
    let data = overview(&s).await;
    let row = &data["consumers"][0];
    assert_eq!(row["replay_until"], "b");
    assert_eq!(row["checkpoint_expired"], true);
    assert!(row["pace"]["catch_up_ms"].is_null());
    s.report(checkpoint("resume", "d")).await.unwrap();
    assert_eq!(overview(&s).await["consumers"][0]["replay_until"], "");
    let html = get(&s, "/").await;
    assert!(!html.contains("Producer"));
    assert!(html.contains("Head seen"));
}

async fn storage_post(s: &Store, action: &str, input: Value, code: u16) -> Value {
    let req = Request::post(format!("/api/v1/storage/{action}"))
        .header("content-type", "application/json")
        .body(Body::from(input.to_string()))
        .unwrap();
    let resp = api(s.clone()).oneshot(req).await.unwrap();
    assert_eq!(resp.status().as_u16(), code);
    serde_json::from_slice(&to_bytes(resp.into_body(), usize::MAX).await.unwrap()).unwrap()
}

async fn cleanup_restart(url: &str) {
    let s = Store::open(url).await.unwrap();
    let id = Utc::now().timestamp_micros().to_string();
    s.report(Event {
        dataset: id.clone(),
        observed_head: true,
        parent: "base".into(),
        bytes: Some(7000),
        ..event(&id, "revision.observed", "head")
    })
    .await
    .unwrap();
    s.report(Event {
        dataset: id.clone(),
        processed_bytes: Some(10),
        ..checkpoint(&format!("{id}-a"), "base")
    })
    .await
    .unwrap();
    tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    let scope =
        json!({"dataset":id,"consumer":"reader","category":"checkpoints","older_than_days":0});
    let preview = storage_post(&s, "preview", scope, 200).await;
    assert_eq!(preview["reports"], 1);
    storage_post(&s, "clear", json!("wrong"), 409).await;
    let newer = Event {
        dataset: id.clone(),
        processed_bytes: Some(20),
        ..checkpoint(&format!("{id}-b"), "base")
    };
    s.report(newer.clone()).await.unwrap();
    storage_post(&s, "clear", preview["token"].clone(), 200).await;
    storage_post(&s, "clear", preview["token"].clone(), 409).await;
    assert!(s.report(newer.clone()).await.unwrap().duplicate);
    let stats: Value = serde_json::from_str(&get(&s, "/api/v1/storage").await).unwrap();
    assert!(stats["state_bytes"].as_i64().unwrap() > 0);
    assert!(stats["allocated_bytes"].as_i64().unwrap() > 0);
    assert_eq!(stats["policy"]["days"], 7);
    let after = Event {
        dataset: id.clone(),
        processed_bytes: Some(30),
        ..checkpoint(&format!("{id}-c"), "base")
    };
    s.report(after).await.unwrap();
    drop(s);
    tokio::time::sleep(std::time::Duration::from_millis(120)).await;
    let s = Store::open(url).await.unwrap();
    let data = overview(&s).await;
    let row = data["consumers"]
        .as_array()
        .unwrap()
        .iter()
        .find(|c| c["dataset"] == id)
        .unwrap();
    assert_eq!(row["processed_bytes"], 60);
    assert_eq!(row["lag"]["bytes"], 7000);
    assert!(s.report(newer).await.unwrap().duplicate);
    assert!(!get(&s, "/api/v1/events").await.contains(&format!("{id}-a")));
}
#[tokio::test]
async fn scoped_cleanup_and_sqlite_recovery() {
    let dir = tempfile::tempdir().unwrap();
    cleanup_restart(&format!(
        "sqlite://{}/state.db?mode=rwc",
        dir.path().display()
    ))
    .await;
}

#[tokio::test]
async fn metrics_arrive_over_otlp_grpc() {
    use opentelemetry_proto::tonic::{
        collector::metrics::v1::{
            ExportMetricsServiceRequest, ExportMetricsServiceResponse,
            metrics_service_server::{MetricsService, MetricsServiceServer},
        },
        metrics::v1::{metric::Data, number_data_point::Value as Number},
    };
    struct Collector(tokio::sync::mpsc::Sender<ExportMetricsServiceRequest>);
    #[tonic::async_trait]
    impl MetricsService for Collector {
        async fn export(
            &self,
            req: tonic::Request<ExportMetricsServiceRequest>,
        ) -> Result<tonic::Response<ExportMetricsServiceResponse>, tonic::Status> {
            let _ = self.0.send(req.into_inner()).await;
            Ok(tonic::Response::new(Default::default()))
        }
    }
    let s = memory().await;
    s.report(Event {
        observed_head: true,
        bytes: Some(600),
        parent: "base".into(),
        ..event("a", "revision.observed", "head")
    })
    .await
    .unwrap();
    s.report(Event {
        processed_records: Some(14),
        ..checkpoint("b", "base")
    })
    .await
    .unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let (tx, mut rx) = tokio::sync::mpsc::channel(1);
    let task = tokio::spawn(
        tonic::transport::Server::builder()
            .add_service(MetricsServiceServer::new(Collector(tx)))
            .serve_with_incoming(TcpListenerStream::new(listener)),
    );
    lakewatch::telemetry::start(s, url, 1000).unwrap();
    let batch = tokio::time::timeout(std::time::Duration::from_secs(5), rx.recv())
        .await
        .unwrap()
        .unwrap();
    let metrics = &batch.resource_metrics[0].scope_metrics[0].metrics;
    let find = |name: &str| {
        metrics
            .iter()
            .find(|m| m.name == format!("lakewatch.reader.{name}"))
    };
    assert!(find("lag.records").is_none());
    let Some(Data::Gauge(g)) = &find("lag.bytes").unwrap().data else {
        panic!()
    };
    assert_eq!(g.data_points[0].value, Some(Number::AsInt(600)));
    assert_eq!(g.data_points[0].attributes.len(), 3);
    let Some(Data::Sum(sum)) = &find("processed.records").unwrap().data else {
        panic!()
    };
    assert_eq!(sum.data_points[0].value, Some(Number::AsInt(14)));
    assert!(sum.is_monotonic);
    task.abort();
}
