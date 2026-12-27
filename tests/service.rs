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

#[path = "service/dashboard_tests.rs"]
mod dashboard_tests;
#[path = "service/kafka_tests.rs"]
mod kafka_tests;
#[path = "service/lineage_tests.rs"]
mod lineage_tests;
#[path = "service/protocol_tests.rs"]
mod protocol_tests;
#[path = "service/readers_tests.rs"]
mod readers_tests;
#[path = "service/storage_tests.rs"]
mod storage_tests;
#[path = "service/telemetry_tests.rs"]
mod telemetry_tests;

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
        observed_head: true,
        parent: parent.into(),
        ..event(id, "revision.observed", rev)
    }
}
fn checkpoint(id: &str, rev: &str) -> Event {
    Event {
        consumer: "reader".into(),
        ..event(id, "consumer.checkpoint", rev)
    }
}

async fn lineage(s: &Store) -> Value {
    serde_json::from_str(&get(s, "/api/v1/lineage?dataset=sales.orders").await).unwrap()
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
