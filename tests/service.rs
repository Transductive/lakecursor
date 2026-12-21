use axum::{
    Router,
    body::{Body, to_bytes},
    http::Request,
};
use chrono::Utc;
use lakecursor::{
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
    Store::open("memory").await.unwrap()
}

async fn binary_post(routes: Router, body: Vec<u8>, status: u16) -> Value {
    let response = routes
        .oneshot(
            Request::post("/api/v1/events")
                .header("content-type", "application/protobuf")
                .body(Body::from(body))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status().as_u16(), status);
    if status != 200 {
        return Value::Null;
    }
    assert_eq!(
        response.headers()["accept-post"],
        "application/json, application/protobuf"
    );
    serde_json::from_slice(&to_bytes(response.into_body(), 4096).await.unwrap()).unwrap()
}

#[tokio::test]
async fn binary_http_rejects_corrupt_and_invalid_events() {
    use prost::Message;
    let store = memory().await;
    binary_post(api(store.clone()), vec![0xff], 400).await;
    binary_post(api(store.clone()), Event::default().encode_to_vec(), 400).await;
    let receipt = binary_post(
        api(store.clone()),
        commit("binary", "snap", "").encode_to_vec(),
        200,
    )
    .await;
    assert_eq!(receipt, json!({"event_id":"binary","duplicate":false}));
    assert!(
        store
            .report(commit("binary", "snap", ""))
            .await
            .unwrap()
            .duplicate
    );
}

#[tokio::test]
async fn published_reader_v1_vectors_work_across_transports() {
    use lakecursor::protocol::ingestion_server::Ingestion;
    let s = memory().await;
    let vectors = include_str!("../proto/reader-v1.jsonl");
    for (index, line) in vectors.lines().enumerate() {
        let input: Value = serde_json::from_str(line).unwrap();
        let receipt: Value = serde_json::from_str(&post(&s, &input, 200).await).unwrap();
        assert_eq!(
            receipt,
            json!({"event_id":input["event_id"],"duplicate":false})
        );
        let event: Event = serde_json::from_value(input).unwrap();
        let binary = binary_post(api(s.clone()), prost::Message::encode_to_vec(&event), 200).await;
        assert_eq!(binary, json!({"event_id":event.event_id,"duplicate":true}));
        let retry = Ingestion::report(&s, tonic::Request::new(event))
            .await
            .unwrap()
            .into_inner();
        assert!(retry.duplicate);
        if index == 3 {
            let view = overview(&s).await;
            let r = &view["consumers"][0];
            assert_eq!(r["lag"]["bytes"], 512);
            assert!(r["checkpoint_lag"].is_null());
        }
    }
    let view = overview(&s).await;
    assert_eq!(
        view["consumers"][0]["split_progress"]["workers"][0]["split"],
        2
    );
    let r = &view["consumers"][1];
    assert_eq!(r["lag"]["revisions"], 0);
    assert_eq!(r["checkpoint_lag"]["bytes"], 512);
    assert_eq!(r["checkpoint_expired"], true);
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
    assert_eq!(v["consumers"][0]["lag_source"], "checkpoint");
    assert_eq!(
        v["consumers"][0]["checkpoint_lag"],
        v["consumers"][0]["lag"]
    );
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
        assert!(html.contains("Lakecursor"));
        assert!(!html.contains(hostile));
    }
}

#[tokio::test]
async fn conflicting_prefixes_leave_both_stores_alone() {
    use sqlx::{AnyConnection, Connection};
    let dir = tempfile::tempdir().unwrap();
    let url = format!("sqlite://{}/both.db?mode=rwc", dir.path().display());
    sqlx::any::install_default_drivers();
    let mut db = AnyConnection::connect(&url).await.unwrap();
    for prefix in ["lakewatch", "lakecursor"] {
        sqlx::query(&format!(
            "CREATE TABLE {prefix}_events(seq INTEGER PRIMARY KEY)"
        ))
        .execute(&mut db)
        .await
        .unwrap();
    }
    db.close().await.unwrap();
    let Err(e) = Store::open(&url).await else {
        panic!("ambiguous store accepted")
    };
    assert!(e.to_string().contains("Both Lakewatch and Lakecursor"));
    let mut db = AnyConnection::connect(&url).await.unwrap();
    let count: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM sqlite_master WHERE name IN ('lakewatch_events','lakecursor_events')",
    )
    .fetch_one(&mut db)
    .await
    .unwrap();
    assert_eq!(count, 2);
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
#[ignore = "requires a disposable LAKECURSOR_TEST_POSTGRES database"]
async fn postgres_reopens_and_deduplicates() {
    let url = std::env::var("LAKECURSOR_TEST_POSTGRES").unwrap();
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
    // Compact away all raw processing completions, then reload both pointers.
    s.report(Event {
        dataset: id.clone(),
        kind: "consumer.processed".into(),
        processed_bytes: Some(40),
        ..checkpoint(&format!("{id}-d"), "head")
    })
    .await
    .unwrap();
    tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    let scope =
        json!({"dataset":id,"consumer":"reader","category":"processed","older_than_days":0});
    let preview = storage_post(&s, "preview", scope, 200).await;
    assert_eq!(preview["reports"], 1);
    storage_post(&s, "clear", preview["token"].clone(), 200).await;
    drop(s);
    tokio::time::sleep(std::time::Duration::from_millis(120)).await;
    let reopened = Store::open(url).await.unwrap();
    let data = overview(&reopened).await;
    let row = data["consumers"]
        .as_array()
        .unwrap()
        .iter()
        .find(|c| c["dataset"] == id)
        .unwrap();
    assert_eq!(row["processed"], "head");
    assert_eq!(row["checkpoint"], "base");
    assert_eq!(row["lag"]["bytes"], 0);
    assert_eq!(row["checkpoint_lag"]["bytes"], 7000);
    assert_eq!(row["processed_bytes"], 100);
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
        kind: "consumer.processed".into(),
        ..checkpoint("b", "base")
    })
    .await
    .unwrap();
    s.report(Event {
        consumer: "with-checkpoint".into(),
        kind: "consumer.processed".into(),
        ..checkpoint("read-head", "head")
    })
    .await
    .unwrap();
    s.report(Event {
        consumer: "with-checkpoint".into(),
        ..checkpoint("saved", "base")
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
    lakecursor::telemetry::start(s, url, 1000).unwrap();
    let batch = tokio::time::timeout(std::time::Duration::from_secs(5), rx.recv())
        .await
        .unwrap()
        .unwrap();
    let metrics = &batch.resource_metrics[0].scope_metrics[0].metrics;
    let find = |name: &str| {
        metrics
            .iter()
            .find(|m| m.name == format!("lakecursor.reader.{name}"))
    };
    assert!(find("checkpoint.lag.records").is_none());
    let Some(Data::Gauge(g)) = &find("lag.bytes").unwrap().data else {
        panic!()
    };
    assert_eq!(g.data_points.len(), 2);
    assert_eq!(g.data_points[0].value, Some(Number::AsInt(600)));
    assert_eq!(g.data_points[1].value, Some(Number::AsInt(0)));
    assert_eq!(g.data_points[0].attributes.len(), 3);
    let Some(Data::Gauge(durable)) = &find("checkpoint.lag.bytes").unwrap().data else {
        panic!()
    };
    assert_eq!(durable.data_points.len(), 1);
    assert_eq!(
        durable.data_points[0].attributes,
        g.data_points[1].attributes
    );
    assert_eq!(durable.data_points[0].value, Some(Number::AsInt(600)));
    let Some(Data::Sum(sum)) = &find("processed.records").unwrap().data else {
        panic!()
    };
    assert_eq!(sum.data_points[0].value, Some(Number::AsInt(14)));
    assert!(sum.is_monotonic);
    task.abort();
}

async fn pressure(url: &str) {
    use lakecursor::retention::Policy;
    use sqlx::{AnyConnection, Connection};
    // Start from the previous release's schema with an already saved projection
    // and one report newer than its watermark.
    sqlx::any::install_default_drivers();
    let mut db = AnyConnection::connect(url).await.unwrap();
    sqlx::query("CREATE TABLE lakewatch_events(seq BIGINT PRIMARY KEY,event_id TEXT UNIQUE NOT NULL,received BIGINT NOT NULL,payload TEXT NOT NULL)").execute(&mut db).await.unwrap();
    sqlx::query("CREATE TABLE lakewatch_state(id INTEGER PRIMARY KEY,watermark BIGINT NOT NULL,payload TEXT NOT NULL)").execute(&mut db).await.unwrap();
    let t = Utc::now().timestamp_millis() - 3600000;
    let mut head = Event {
        observed_head: true,
        bytes: Some(142),
        parent: "start".into(),
        ..event("first", "revision.observed", "head")
    };
    head.normalize(t).unwrap();
    let mut model = lakecursor::model::Model::default();
    model.apply(head, t);
    sqlx::query("INSERT INTO lakewatch_state VALUES (1,1,$1)")
        .bind(serde_json::to_string(&model).unwrap())
        .execute(&mut db)
        .await
        .unwrap();
    let mut quiet = Event {
        processed_bytes: Some(24),
        ..checkpoint("second", "start")
    };
    quiet.normalize(t).unwrap();
    sqlx::query("INSERT INTO lakewatch_events VALUES(2,'second',$1,$2)")
        .bind(t)
        .bind(serde_json::to_string(&quiet).unwrap())
        .execute(&mut db)
        .await
        .unwrap();
    db.close().await.unwrap();

    let rules = || {
        let mut p = Policy::new(7, "{}").unwrap();
        p.budget_mb = 1;
        p
    };
    let store = Store::open_with_policy(url, rules()).await.unwrap();
    assert!(store.report(quiet).await.unwrap().duplicate);
    let stats = |s: Store| async move {
        serde_json::from_str::<Value>(&get(&s, "/api/v1/storage").await).unwrap()
    };
    assert_eq!(stats(store.clone()).await["oldest_ms"], t);
    let preview = storage_post(
        &store,
        "preview",
        json!({"category":"all","dataset":"","consumer":"","older_than_days":0}),
        200,
    )
    .await;
    let progress = |n: i64| Event {
        consumer: "fast".into(),
        current: format!("{n:0240}"),
        next: "X".repeat(253),
        engine: "a".repeat(240),
        ..event(&format!("report-{n:0210}"), "consumer.progress", "")
    };
    for n in 0..1600 {
        store.report(progress(n)).await.unwrap();
        if n % 25 == 0 {
            assert!(
                stats(store.clone()).await["allocated_bytes"]
                    .as_i64()
                    .unwrap()
                    <= 1_000_000
            );
        }
    }
    let info = stats(store.clone()).await;
    eprintln!("storage after pressure: {info}");
    assert!(info["rolled_reports"].as_u64().unwrap() > 0);
    assert_eq!(
        info["reports"].as_u64().unwrap() + info["rolled_reports"].as_u64().unwrap(),
        1601
    );
    assert!(info["oldest_ms"].as_i64().unwrap() > t);
    assert_eq!(info["oldest_ms"], info["tables"][0]["oldest_ms"]);
    assert_eq!(info["tables"][0]["newest_ms"], info["newest_ms"]);
    storage_post(&store, "clear", preview["token"].clone(), 409).await;
    drop(store);
    tokio::time::sleep(std::time::Duration::from_millis(120)).await;
    // Recreate the released five-table layout after retention has packed state and history.
    // Both PostgreSQL and SQLite must restore the same pointer and retry IDs.
    let mut db = AnyConnection::connect(url).await.unwrap();
    for suffix in ["datasets", "events", "state", "payloads", "hot"] {
        sqlx::query(&format!(
            "ALTER TABLE lakecursor_{suffix} RENAME TO lakewatch_{suffix}"
        ))
        .execute(&mut db)
        .await
        .unwrap();
    }
    db.close().await.unwrap();
    let store = Store::open_with_policy(url, rules()).await.unwrap();
    assert!(store.report(progress(1599)).await.unwrap().duplicate);
    let rows = overview(&store).await;
    assert_eq!(rows["consumers"][0]["current"], progress(1599).current);
    assert_eq!(rows["consumers"][1]["checkpoint"], "start");
    assert_eq!(rows["consumers"][1]["lag"]["bytes"], 142);
    assert_eq!(rows["consumers"][1]["processed_bytes"], 24);
    let after = stats(store.clone()).await;
    assert_eq!(after["rolled_reports"], info["rolled_reports"]);
    assert!(after["allocated_bytes"].as_i64().unwrap() <= 1_000_000);
    assert_eq!(after["oldest_ms"], info["oldest_ms"]);
    if url.starts_with("sqlite:") {
        assert!(
            std::fs::metadata(
                url.trim_start_matches("sqlite://")
                    .split('?')
                    .next()
                    .unwrap()
            )
            .unwrap()
            .len()
                <= 1_000_000
        );
    }
}
#[tokio::test]
async fn sqlite_migration_and_rollover() {
    let dir = tempfile::tempdir().unwrap();
    pressure(&format!(
        "sqlite://{}/cap.db?mode=rwc",
        dir.path().display()
    ))
    .await;
}

#[tokio::test]
#[ignore = "requires an empty disposable PostgreSQL database"]
async fn postgres_migration_and_rollover() {
    if let Ok(url) = std::env::var("LAKECURSOR_TEST_CAP_POSTGRES") {
        assert!(url.starts_with("postgres"));
        pressure(&url).await;
    }
}

#[tokio::test]
async fn activity_browses_the_retained_log_beyond_the_recent_window() {
    let store = memory().await;
    for n in 1..=105 {
        store
            .report(checkpoint(&format!("event-{n}"), &format!("snap-{n:03}")))
            .await
            .unwrap();
    }
    let latest = get(&store, "/?page=activity").await;
    assert!(latest.contains("snap-105") && !latest.contains("snap-001"));
    let oldest = get(&store, "/?page=activity&oldest=true").await;
    assert!(oldest.contains("snap-001") && !oldest.contains("snap-105"));
    assert!(oldest.contains("cursor=100"));
    let last = get(&store, "/?page=activity&oldest=true&cursor=100").await;
    assert!(last.contains("snap-101") && !last.contains("snap-100"));
    assert!(!last.contains("Newer reports"));
}

#[tokio::test]
async fn protobuf_migration_and_selective_cleanup_across_batches() {
    use prost::Message;
    use sqlx::{AnyConnection, Connection};

    let dir = tempfile::tempdir().unwrap();
    let url = format!("sqlite://{}/old.db?mode=rwc", dir.path().display());
    let now = Utc::now().timestamp_millis();
    let receipt = |n: i64| Event {
        dataset: if n % 2 == 0 {
            "sales.orders"
        } else {
            "sales.café"
        }
        .into(),
        processed_bytes: Some(10),
        ..checkpoint(&format!("receipt-{n}"), &format!("snap-{n:03}"))
    };
    sqlx::any::install_default_drivers();
    let mut db = AnyConnection::connect(&url).await.unwrap();
    let mut tx = db.begin().await.unwrap();
    sqlx::query("CREATE TABLE lakewatch_events(seq INTEGER PRIMARY KEY, received BIGINT NOT NULL, event_id TEXT UNIQUE NOT NULL, dataset TEXT NOT NULL, payload BLOB NOT NULL)")
        .execute(&mut *tx).await.unwrap();
    for n in 1..=299 {
        let mut e = receipt(n);
        e.normalize(now).unwrap();
        let id = std::mem::take(&mut e.event_id);
        let dataset = std::mem::take(&mut e.dataset);
        sqlx::query("INSERT INTO lakewatch_events VALUES($1,$2,$3,$4,$5)")
            .bind(n)
            .bind(now)
            .bind(id)
            .bind(dataset)
            .bind(e.encode_to_vec())
            .execute(&mut *tx)
            .await
            .unwrap();
    }
    tx.commit().await.unwrap();
    db.close().await.unwrap();

    let store = Store::open(&url).await.unwrap();
    let stats: Value = serde_json::from_str(&get(&store, "/api/v1/storage").await).unwrap();
    assert_eq!(stats["reports"], 299);
    assert_eq!(stats["archived_reports"], 100);
    assert_eq!(stats["batches"], 1);
    assert!(stats["stored_body_bytes"].as_i64().unwrap() < stats["body_bytes"].as_i64().unwrap());
    assert!(store.report(receipt(2)).await.unwrap().duplicate);
    let changed = Event {
        dataset: "new.table".into(),
        ..receipt(2)
    };
    assert!(matches!(
        store.report(changed).await,
        Err(Error::Conflict(_))
    ));

    let preview = storage_post(&store,"preview",
        json!({"category":"checkpoints","dataset":"sales.orders","consumer":"reader","older_than_days":0}),200).await;
    assert_eq!(preview["reports"], 149);
    // The new receipt seals another batch after the preview. It must survive.
    store.report(receipt(300)).await.unwrap();
    let cleared = storage_post(&store, "clear", preview["token"].clone(), 200).await;
    assert_eq!(cleared["cleared"], 149);
    drop(store);
    tokio::time::sleep(std::time::Duration::from_millis(120)).await;
    let store = Store::open(&url).await.unwrap();
    let after: Value = serde_json::from_str(&get(&store, "/api/v1/storage").await).unwrap();
    assert_eq!(after["reports"], 151);
    assert_eq!(after["archived_reports"], 100);
    assert_eq!(after["batches"], 2);
    let history = get(&store, "/?page=activity&oldest=true").await;
    assert!(history.contains("snap-001") && history.contains("snap-199"));
    assert!(!history.contains("snap-002"));
    for n in [1, 101, 299, 300] {
        assert!(store.report(receipt(n)).await.unwrap().duplicate);
    }
    for reader in overview(&store).await["consumers"].as_array().unwrap() {
        assert_eq!(reader["processed_bytes"], 1500);
    }
    assert!(!store.report(receipt(2)).await.unwrap().duplicate);
}

async fn usage(s: &Store) -> Value {
    serde_json::from_str(&get(s, "/api/v1/storage").await).unwrap()
}
#[tokio::test]
async fn arrow_eviction_preserves_readers_and_invalidates_previews() {
    let mut policy = lakecursor::retention::Policy::new(7, "{}").unwrap();
    policy.budget_mb = 1;
    let s = Store::open_with_policy("memory", policy).await.unwrap();
    let empty = usage(&s).await;
    assert_eq!(empty["engine"], "DataFusion");
    assert_eq!(empty["allocated_bytes"], 0);
    let first = checkpoint("idle", "original");
    s.report(first.clone()).await.unwrap();
    let preview = storage_post(
        &s,
        "preview",
        json!({"dataset":"","category":"all","consumer":"","older_than_days":0}),
        200,
    )
    .await;
    let report = |n: i64| Event {
        consumer: "moving".into(),
        engine: "x".repeat(200),
        ..checkpoint(&format!("event-{n:0200}"), &format!("snapshot-{n:05}"))
    };
    for n in 1..=3200 {
        s.report(report(n)).await.unwrap();
        if n % 800 == 0 {
            let info = usage(&s).await;
            assert!(info["allocated_bytes"].as_i64().unwrap() <= 1_000_000);
            assert_eq!(info["cap_bytes"], 1_000_000);
            assert_eq!(
                info["reports"].as_i64().unwrap() + info["rolled_reports"].as_i64().unwrap(),
                n + 1
            );
        }
    }
    let info = usage(&s).await;
    let rolled = info["rolled_reports"].as_i64().unwrap();
    assert!(rolled > 1);
    assert!(info["last_roll_count"].as_i64().unwrap() > 0);
    assert!(info["last_roll_ms"].is_number());
    assert_eq!(info["oldest_ms"], info["tables"][0]["oldest_ms"]);
    assert!(info["arrow_batches"].as_i64().unwrap() > 1);
    let oldest = get(&s, "/?page=activity&oldest=true").await;
    assert!(oldest.contains(&format!("snapshot-{rolled:05}")));
    assert!(!oldest.contains(&format!("snapshot-{:05}", rolled - 1)));
    assert!(s.report(report(rolled)).await.unwrap().duplicate);
    assert!(s.report(report(3200)).await.unwrap().duplicate);
    storage_post(&s, "clear", preview["token"].clone(), 409).await;
    let summary = overview(&s).await;
    assert!(
        summary["consumers"]
            .as_array()
            .unwrap()
            .iter()
            .any(|r| r["checkpoint"] == "original")
    );
    assert!(!s.report(first).await.unwrap().duplicate);
}

#[tokio::test]
async fn arrow_clear_rebuilds_partial_batches_and_recent_history() {
    let s = memory().await;
    let report = |n| Event {
        dataset: if n % 2 == 0 { "orders" } else { "sales.café" }.into(),
        ..checkpoint(&format!("r-{n}"), &format!("snapshot-{n:04}"))
    };
    for i in 0..1200 {
        s.report(report(i)).await.unwrap();
    }
    let before = usage(&s).await;
    assert_eq!(before["tables"][0]["reports"], 600);
    assert_eq!(before["tables"][1]["reports"], 600);
    tokio::time::sleep(std::time::Duration::from_millis(3)).await;
    let preview=storage_post(&s,"preview",json!({"dataset":"orders","category":"checkpoints","consumer":"reader","older_than_days":0}),200).await;
    assert_eq!(preview["reports"], 600);
    s.report(report(1200)).await.unwrap();
    storage_post(&s, "clear", preview["token"].clone(), 200).await;
    let after = usage(&s).await;
    assert_eq!(after["reports"], 601);
    assert_eq!(after["tables"][0]["reports"], 1);
    assert!(
        after["allocated_bytes"].as_i64().unwrap() < before["allocated_bytes"].as_i64().unwrap()
    );
    assert_eq!(after["rolled_reports"], 0);
    let recent = get(&s, "/api/v1/events").await;
    assert!(recent.contains("snapshot-1200") && !recent.contains("snapshot-1198"));
    assert!(s.report(report(1)).await.unwrap().duplicate);
    assert!(s.report(report(1200)).await.unwrap().duplicate);
    assert!(!s.report(report(0)).await.unwrap().duplicate);
}

#[tokio::test]
async fn dashboard_views_are_opt_in() {
    let s = memory().await;
    s.report(checkpoint("r", "base")).await.unwrap();
    assert!(!get(&s, "/").await.contains("data-ui-behavior"));
    storage_post(&s, "view", json!({"dataset":"sales.orders"}), 400).await;
    assert!(usage(&s).await["tables"][0]["last_viewed_ms"].is_null());
}

async fn view_priority(url: &str) {
    use lakecursor::retention::{EvictionPolicy, Policy};
    let settings = || {
        let mut p = Policy::new(7, "{}").unwrap();
        p.eviction_policy = EvictionPolicy::UiBehavior;
        p.budget_mb = 1;
        p
    };
    let s = Store::open_with_policy(url, settings()).await.unwrap();
    let receipt = |i: i64| Event {
        dataset: if i % 2 == 0 { "watched" } else { "older" }.into(),
        engine: "x".repeat(225),
        ..checkpoint(&format!("event-{i:0220}"), "same")
    };
    for i in 0..20 {
        s.report(receipt(i)).await.unwrap();
    }
    let observation = |id: &str, rev: &str, parent: &str| Event {
        parent: parent.into(),
        bytes: Some(10),
        observed_head: rev == "head",
        ..event(id, "revision.observed", rev)
    };
    s.report(checkpoint("quiet", "base")).await.unwrap();
    s.report(observation("mid", "middle", "base"))
        .await
        .unwrap();
    s.report(observation("new", "head", "middle"))
        .await
        .unwrap();
    assert!(
        get(&s, "/?page=datasets")
            .await
            .contains("data-ui-behavior")
    );
    let graph = lineage(&s).await;
    assert_eq!(graph["consumers"][0]["revisions_behind"], 2);
    let before = usage(&s).await;
    assert!(
        before["tables"]
            .as_array()
            .unwrap()
            .iter()
            .all(|t| t["last_viewed_ms"].is_null())
    );
    storage_post(&s, "view", json!({"dataset":"absent"}), 400).await;
    let older = storage_post(&s, "view", json!({"dataset":"older"}), 200).await;
    tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    let watched = storage_post(&s, "view", json!({"dataset":"watched"}), 200).await;
    assert!(watched["last_viewed_ms"].as_i64() > older["last_viewed_ms"].as_i64());
    let mut n = 20;
    let info = loop {
        for i in n..n + 50 {
            s.report(receipt(i)).await.unwrap();
        }
        n += 50;
        let info = usage(&s).await;
        assert!(info["allocated_bytes"].as_i64().unwrap() <= 1_000_000);
        if info["rolled_reports"].as_i64().unwrap() > 5 {
            break info;
        }
        assert!(n < 4000);
    };
    let tables = info["tables"].as_array().unwrap();
    assert_eq!(tables[0]["name"], "older");
    assert!(tables[0]["reports"].as_i64().unwrap() < n / 2);
    assert_eq!(tables[1]["name"], "sales.orders");
    assert_eq!(tables[1]["reports"], 0);
    assert_eq!(tables[2]["name"], "watched");
    assert_eq!(tables[2]["reports"], n / 2);
    assert_eq!(
        info["reports"].as_i64().unwrap() + info["rolled_reports"].as_i64().unwrap(),
        n + 3
    );
    if url != "memory" {
        drop(s);
        tokio::time::sleep(std::time::Duration::from_millis(120)).await;
    } else {
        check_evicted(&s, &watched).await;
        return;
    }
    let s = Store::open_with_policy(url, settings()).await.unwrap();
    check_evicted(&s, &watched).await;
    assert!(s.report(receipt(0)).await.unwrap().duplicate);
    assert!(s.report(receipt(n - 1)).await.unwrap().duplicate);
    assert!(!s.report(receipt(1)).await.unwrap().duplicate);
}
async fn check_evicted(s: &Store, watched: &Value) {
    assert_eq!(
        usage(s).await["tables"][2]["last_viewed_ms"],
        watched["last_viewed_ms"]
    );
    let graph = lineage(s).await;
    let quiet = &graph["consumers"][0];
    assert_eq!(quiet["checkpoint"], "base");
    assert_eq!(quiet["history_evicted"], true);
    assert_eq!(quiet["diverged"], false);
    assert_eq!(quiet["checkpoint_expired"], false);
    assert!(quiet["revisions_behind"].is_null());
    assert!(get(s, "/?page=consumers").await.contains("Lag unknown."));
    let snapshot = overview(s).await;
    let row = snapshot["consumers"]
        .as_array()
        .unwrap()
        .iter()
        .find(|r| r["dataset"] == "sales.orders")
        .unwrap();
    for key in ["revisions", "bytes", "records", "files", "milliseconds"] {
        assert!(row["lag"][key].is_null());
    }
    assert_eq!(row["status"], "Unknown");
    s.report(Event {
        parent: "base".into(),
        bytes: Some(10),
        ..event("backfill", "revision.observed", "middle")
    })
    .await
    .unwrap();
    let graph = lineage(s).await;
    assert_eq!(graph["consumers"][0]["history_evicted"], false);
    assert_eq!(graph["consumers"][0]["revisions_behind"], 2);
}

#[tokio::test]
async fn arrow_ui_behavior() {
    view_priority("memory").await;
}
#[tokio::test]
async fn sqlite_ui_behavior() {
    let dir = tempfile::tempdir().unwrap();
    view_priority(&format!("sqlite://{}/ui.db?mode=rwc", dir.path().display())).await;
}
#[tokio::test]
#[ignore = "requires an empty disposable PostgreSQL database"]
async fn postgres_ui_behavior() {
    if let Ok(url) = std::env::var("LAKECURSOR_TEST_UI_POSTGRES") {
        assert!(url.starts_with("postgres"));
        view_priority(&url).await;
    }
}

#[tokio::test]
async fn processing_advances_without_checkpoints_and_late_barriers_are_independent() {
    let s = memory().await;
    let now = Utc::now().timestamp_millis();
    for (rev, parent, n) in [("b", "a", 200), ("c", "b", 300)] {
        s.report(Event {
            bytes: Some(n),
            ..commit(rev, rev, parent)
        })
        .await
        .unwrap();
    }
    let progress = |id: &str, current: &str, t| Event {
        current: current.into(),
        consumer: "reader".into(),
        timestamp_ms: Some(t),
        ..event(id, "consumer.progress", "")
    };
    s.report(progress("start", "b", now - 4)).await.unwrap();
    let initial = overview(&s).await;
    assert!(initial["consumers"][0]["lag"]["bytes"].is_null());
    assert!(initial["consumers"][0]["lag_source"].is_null());
    s.report(Event {
        kind: "consumer.processed".into(),
        timestamp_ms: Some(now - 3),
        processed_bytes: Some(200),
        ..checkpoint("done", "b")
    })
    .await
    .unwrap();
    let row = &overview(&s).await["consumers"][0];
    assert_eq!(row["current"], "");
    assert_eq!(row["lag_source"], "processed");
    assert_eq!(row["lag"]["bytes"], 300);
    assert!(row["checkpoint_lag"].is_null());
    assert!(row["checkpoint_ms"].is_null());
    let html = get(&s, "/?page=consumers").await;
    assert!(html.contains("Processing lag"));
    assert!(!html.contains("Checkpoint lag"));
    s.report(progress("next", "c", now - 2)).await.unwrap();
    s.report(Event {
        timestamp_ms: Some(now),
        processed_bytes: Some(200),
        ..checkpoint("durable", "a")
    })
    .await
    .unwrap();
    s.report(Event {
        kind: "consumer.processed".into(),
        timestamp_ms: Some(now - 5),
        ..checkpoint("late", "a")
    })
    .await
    .unwrap();
    let row = &overview(&s).await["consumers"][0];
    assert_eq!(row["processed"], "b");
    assert_eq!(row["processed_bytes"], 200);
    assert_eq!(row["lag"]["bytes"], 300);
    assert_eq!(row["current"], "c");
    assert_eq!(row["checkpoint_lag"]["bytes"], 500);
    assert_eq!(row["replay_until"], "");
    assert!(get(&s, "/?page=consumers").await.contains("Checkpoint lag"));
    let pointer = &lineage(&s).await["consumers"][0];
    assert_eq!(pointer["processed"], "b");
    assert_eq!(pointer["checkpoint"], "a");
    assert_eq!(pointer["revisions_behind"], 1);
    assert_eq!(pointer["checkpoint_lag"]["revisions"], 2);
}

fn large_report(n: u32) -> Event {
    use lakecursor::protocol::{SplitProgress, WorkerPosition};
    let current = "1".repeat(96);
    Event {
        kind: "consumer.progress".into(),
        event_id: format!("large-{n}"),
        dataset: "sales.orders".into(),
        consumer: "reader".into(),
        engine: "Flink".into(),
        current: current.clone(),
        split_progress: Some(SplitProgress {
            revision: current.clone(),
            total: 256,
            finished: 0,
            workers: (0..256)
                .map(|subtask| WorkerPosition {
                    subtask,
                    current: current.clone(),
                    split: subtask + 1,
                    ..Default::default()
                })
                .collect(),
        }),
        ..Default::default()
    }
}

#[tokio::test]
async fn report_limit_applies_to_both_encodings() {
    use lakecursor::server::{DEFAULT_MAX_REPORT_BYTES, router_with_limit};
    use prost::Message;
    let event = large_report(0);
    assert!(event.encoded_len() > 16_384);
    for (limit, accepted) in [(DEFAULT_MAX_REPORT_BYTES as usize, true), (16_384, false)] {
        let store = memory().await;
        let api = router_with_limit(
            App {
                store: store.clone(),
                demo: false,
                grpc_port: 0,
            },
            limit,
        );
        binary_post(
            api.clone(),
            large_report(2).encode_to_vec(),
            if accepted { 200 } else { 413 },
        )
        .await;
        let res = api
            .oneshot(
                Request::post("/api/v1/events")
                    .header("content-type", "application/json")
                    .body(Body::from(serde_json::to_vec(&event).unwrap()))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(res.status(), if accepted { 200 } else { 413 });
        let socket = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", socket.local_addr().unwrap());
        let task = tokio::spawn(
            tonic::transport::Server::builder()
                .add_service(IngestionServer::new(store).max_decoding_message_size(limit))
                .serve_with_incoming(TcpListenerStream::new(socket)),
        );
        let mut client = IngestionClient::connect(url).await.unwrap();
        let result = client.report(large_report(1)).await;
        if accepted {
            assert_eq!(result.unwrap().into_inner().event_id, "large-1");
        } else {
            assert_eq!(result.unwrap_err().code(), tonic::Code::OutOfRange);
        }
        task.abort();
    }
}

#[tokio::test]
async fn large_worker_reports_split_archive_frames_and_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let url = format!("sqlite://{}/large.db?mode=rwc", dir.path().display());
    let store = Store::open(&url).await.unwrap();
    for n in 0..200 {
        store.report(large_report(n)).await.unwrap();
    }
    let stats: Value = serde_json::from_str(&get(&store, "/api/v1/storage").await).unwrap();
    assert_eq!(stats["archived_reports"], 100);
    assert!(stats["batches"].as_u64().unwrap() > 1);
    drop(store);
    let store = Store::open(&url).await.unwrap();
    assert!(store.report(large_report(0)).await.unwrap().duplicate);
    assert_eq!(
        overview(&store).await["consumers"][0]["split_progress"]["workers"]
            .as_array()
            .unwrap()
            .len(),
        256
    );
}

#[tokio::test]
async fn source_workers_are_scoped_to_one_reader_and_replace_previous_assignments() {
    let s = memory().await;
    let now = Utc::now().timestamp_millis();
    s.report(commit("a", "1", "")).await.unwrap();
    s.report(commit("b", "2", "1")).await.unwrap();
    let mut report = json!({
        "dataset":"sales.orders","consumer":"orders-reader","type":"consumer.progress",
        "event_id":"open","timestamp_ms":now-3,"current":"1",
        "split_progress":{"revision":"1","total":4,"finished":1,"workers":[
            {"subtask":0,"current":"1","split":3,"last_finished":"1","last_split":1,"completed":1},
            {"subtask":1,"current":"2","split":2,"last_finished":"","last_split":0,"completed":0}
        ]}
    });
    post(&s, &report, 200).await;
    let open = overview(&s).await;
    assert_eq!(open["consumers"].as_array().unwrap().len(), 1);
    assert_eq!(open["consumers"][0]["split_progress"]["finished"], 1);
    assert!(open["consumers"][0]["lag"]["revisions"].is_null());
    assert_eq!(
        lineage(&s).await["consumers"][0]["split_progress"],
        report["split_progress"]
    );
    let html = get(&s, "/?page=consumers").await;
    assert!(html.contains("Worker 0") && html.contains("Worker 1") && html.contains("Split 3"));
    let mut invalid = report.clone();
    invalid["event_id"] = json!("invalid");
    invalid["split_progress"]["workers"][1]["subtask"] = json!(0);
    post(&s, &invalid, 400).await;
    let mut done = report.clone();
    done["type"] = json!("consumer.processed");
    done["revision"] = json!("1");
    done.as_object_mut().unwrap().remove("current");
    done["timestamp_ms"] = json!(now - 2);
    done["event_id"] = json!("processed");
    post(&s, &done, 400).await;
    done["split_progress"]["finished"] = json!(4);
    done["split_progress"]["workers"] = json!([
        {"subtask":0,"current":"","split":0,"last_finished":"1","last_split":4,"completed":4}
    ]);
    post(&s, &done, 200).await;
    s.report(checkpoint("cp", "1")).await.unwrap();
    report["event_id"] = json!("delayed");
    post(&s, &report, 200).await;
    let row = &overview(&s).await["consumers"][0];
    assert_eq!(row["split_progress"], done["split_progress"]);
    assert_eq!(row["lag"]["revisions"], 1);
    assert_eq!(row["current"], "");
}

#[tokio::test]
async fn savepoint_restart_discards_previous_run_but_preserves_real_lag() {
    let store = memory().await;
    for n in 1..=31 {
        store
            .report(Event {
                bytes: Some(100),
                timestamp_ms: Some(n),
                ..commit(&format!("commit-{n}"), &n.to_string(), &(n - 1).to_string())
            })
            .await
            .unwrap();
    }
    let report = |id: &str, kind: &str, rev: &str, run, t| Event {
        kind: kind.into(),
        run_started_ms: Some(run),
        timestamp_ms: Some(t),
        ..checkpoint(id, rev)
    };
    store
        .report(Event {
            processed_bytes: Some(1200),
            ..report("prev", "consumer.processed", "31", 100, 110)
        })
        .await
        .unwrap();
    store
        .report(report(
            "prev-checkpoint",
            "consumer.checkpoint",
            "30",
            100,
            120,
        ))
        .await
        .unwrap();
    store
        .report(Event {
            observed_head: true,
            ..report("first-poll", "revision.observed", "31", 200, 201)
        })
        .await
        .unwrap();
    assert_eq!(overview(&store).await["consumers"], json!([]));
    store
        .report(Event {
            current: "1".into(),
            ..report("open", "consumer.progress", "", 200, 202)
        })
        .await
        .unwrap();
    let row = &overview(&store).await["consumers"][0];
    assert!(row["lag"]["revisions"].is_null());
    assert!(row["checkpoint_lag"].is_null());
    assert!(row["processed_bytes"].is_null());
    store
        .report(report("done", "consumer.processed", "1", 200, 203))
        .await
        .unwrap();
    store
        .report(report("late", "consumer.checkpoint", "31", 100, 210))
        .await
        .unwrap();
    store
        .report(Event {
            observed_head: true,
            ..report("stale-head", "revision.observed", "2", 100, 220)
        })
        .await
        .unwrap();
    let view = overview(&store).await;
    assert_eq!(view["consumers"].as_array().unwrap().len(), 1);
    let row = &view["consumers"][0];
    assert_eq!(row["processed"], "1");
    assert_eq!(row["replay_until"], "");
    assert_eq!(row["checkpoint"], "");
    assert_eq!(row["lag"]["revisions"], 30);
    assert_eq!(row["lag"]["bytes"], 3000);
    assert!(
        store
            .report(report("invalid", "consumer.processed", "2", 250, 230))
            .await
            .is_err()
    );
}

#[tokio::test]
async fn hudi_offsets_use_completed_instants_without_iceberg_file_counts() {
    let s = memory().await;
    let done = "20261219130523704";
    let head = "20261219130524897";
    post(
        &s,
        &json!({"event_id":"head","dataset":"sales.orders",
        "consumer":"audit","type":"revision.observed","parent":done,"revision":head,
        "observed_head":true}),
        200,
    )
    .await;
    post(
        &s,
        &json!({"event_id":"late-history","dataset":"sales.orders","format":"Hudi",
        "consumer":"audit","type":"revision.observed","revision":done}),
        200,
    )
    .await;
    let latest: Value =
        serde_json::from_str(&get(&s, "/api/v1/lineage?dataset=sales.orders&limit=1").await)
            .unwrap();
    assert_eq!(latest["revisions"][0]["id"], head);
    assert!(
        latest["revisions"][0]["timestamp_ms"].as_i64().unwrap() <= Utc::now().timestamp_millis()
    );
    let mut batch = json!({"event_id":"processed","dataset":"sales.orders","format":"Hudi",
        "consumer":"audit","engine":"Spark","type":"consumer.processed","revision":done,
        "spark_batch":{"revision":done,"batch_id":12,"input_rows":4}});
    post(&s, &batch, 200).await;
    let row = &overview(&s).await["consumers"][0];
    assert_eq!(row["format"], "Hudi");
    assert_eq!(row["lag"]["revisions"], 1);
    assert!(row["lag"]["bytes"].is_null());
    assert_eq!(row["spark_batch"], batch["spark_batch"]);
    let graph = lineage(&s).await;
    assert_eq!(graph["revisions"][0]["kind"], "instant");
    assert_eq!(graph["consumers"][0]["engine"], "Spark");
    let html = get(&s, "/?page=consumers").await;
    assert!(html.contains("Through instant") && html.contains("Spark micro-batch 12"));
    assert!(html.contains("./marks/hudi.ico") && html.contains("./marks/spark.ico"));
    assert!(!html.contains("File position"));
    batch["event_id"] = json!("bad-position");
    batch["spark_batch"]["file_position"] = json!(0);
    post(&s, &batch, 400).await;
}

#[tokio::test]
async fn legacy_spark_zero_offsets_survive_grpc() {
    use lakecursor::protocol::ingestion_server::Ingestion;
    let s = memory().await;
    let event: Event = serde_json::from_value(json!({"event_id":"legacy","dataset":"sales.orders",
        "engine":"Spark","format":"Iceberg","consumer":"reader","type":"consumer.progress",
        "current":"321","spark_batch":{"revision":"321","batch_id":1}}))
    .unwrap();
    Ingestion::report(&s, tonic::Request::new(event))
        .await
        .unwrap();
    assert_eq!(
        overview(&s).await["consumers"][0]["spark_batch"]["file_position"],
        0
    );
}

#[tokio::test]
async fn spark_batches_are_scoped_to_spark_and_optional_fields_stay_absent() {
    let store = memory().await;
    let mut report = json!({
        "dataset":"sales.orders","consumer":"orders","engine":"Flink","event_id":"flink",
        "type":"consumer.progress","current":"1","timestamp_ms":100
    });
    post(&store, &report, 200).await;
    assert!(
        !get(&store, "/?page=consumers")
            .await
            .contains("Spark micro-batch")
    );
    assert!(
        overview(&store).await["consumers"][0]
            .get("spark_batch")
            .is_none()
    );
    assert!(
        lineage(&store).await["consumers"][0]
            .get("spark_batch")
            .is_none()
    );
    report["event_id"] = json!("batch");
    report["timestamp_ms"] = json!(200);
    report["spark_batch"] = json!({
        "batch_id":0,"revision":"1","file_position":1,"added_files":3,"input_rows":0
    });
    post(&store, &report, 400).await;
    report["engine"] = json!("Spark");
    report["run_started_ms"] = json!(150);
    post(&store, &report, 200).await;
    let row = &overview(&store).await["consumers"][0];
    assert_eq!(row["spark_batch"], report["spark_batch"]);
    assert_eq!(
        lineage(&store).await["consumers"][0]["spark_batch"],
        report["spark_batch"]
    );
    assert!(row["processed_ms"].is_null());
    assert!(row["checkpoint_lag"].is_null());
    let html = get(&store, "/?page=consumers").await;
    assert!(html.contains("Spark micro-batch 0") && html.contains("Input rows</dt><dd>0"));
    assert!(!html.contains("Trigger duration") && !html.contains("Source workers"));
    for (field, value) in [
        ("revision", json!("2")),
        ("file_position", json!(3)),
        ("duration_ms", json!(-1)),
        ("processed_rows_per_second", json!(-0.5)),
    ] {
        let mut invalid = report.clone();
        invalid["event_id"] = json!(field);
        invalid["spark_batch"][field] = value;
        post(&store, &invalid, 400).await;
    }
    report["type"] = json!("consumer.processed");
    report["event_id"] = json!("done");
    report["revision"] = json!("1");
    report.as_object_mut().unwrap().remove("current");
    post(&store, &report, 400).await;
    report["spark_batch"]["file_position"] = json!(3);
    report["spark_batch"]["batch_id"] = json!(1);
    report["spark_batch"]["processed_rows_per_second"] = json!(9.75);
    post(&store, &report, 200).await;
    let row = &overview(&store).await["consumers"][0];
    assert_eq!(row["processed"], "1");
    assert_eq!(row["spark_batch"], report["spark_batch"]);
    assert!(
        get(&store, "/?page=consumers")
            .await
            .contains("9.75 rows/s")
    );
    let mut flink = checkpoint("switched", "1");
    flink.consumer = "orders".into();
    flink.engine = "Flink".into();
    store.report(flink).await.unwrap();
    assert!(
        overview(&store).await["consumers"][0]
            .get("spark_batch")
            .is_none()
    );
    assert!(
        !get(&store, "/?page=consumers")
            .await
            .contains("Spark micro-batch")
    );
}
