use super::*;
use lakecursor::{
    retention::{Category, Filter},
    store::Action,
};

fn sample(id: &str, group: &str, committed: Option<i64>, time: i64) -> Value {
    json!({
        "event_id": id, "type": if group.is_empty() { "kafka.topic" } else { "kafka.group" },
        "dataset": "kafka:orders", "reference": "test-broker", "format": "Kafka", "engine": "Kafka",
        "consumer": group, "timestamp_ms": time,
        "kafka_offsets": {
            "topic": "orders", "topic_id": "abc",
            "partitions": [
                {"partition": 0, "earliest": 0, "end": 100, "committed": committed},
                {"partition": 1, "earliest": 2, "end": 60, "committed": if group.is_empty() { None } else { Some(30) }}
            ]
        }
    })
}

#[tokio::test]
async fn kafka_groups_share_reader_views_and_keep_unknown_offsets() {
    let store = memory().await;
    let now = Utc::now().timestamp_millis();
    post(&store, &sample("topic", "", None, now), 200).await;
    post(&store, &sample("group-1", "audit", None, now), 200).await;
    let data = overview(&store).await;
    assert_eq!(data["datasets"][0]["reference_type"], "cluster");
    assert_eq!(data["consumers"][0]["status"], "Unknown");
    assert!(data["consumers"][0]["offset_lag"].is_null());
    post(&store, &sample("group-2", "audit", Some(20), now + 1), 200).await;
    post(
        &store,
        &sample("group-3", "analytics", Some(40), now + 1),
        200,
    )
    .await;
    post(
        &store,
        &sample("stale", "old", Some(10), now - 300_000),
        200,
    )
    .await;
    let data = overview(&store).await;
    let rows = data["consumers"].as_array().unwrap();
    let row = |name: &str| rows.iter().find(|r| r["name"] == name).unwrap();
    assert_eq!(row("audit")["offset_lag"], 110);
    assert_eq!(row("analytics")["offset_lag"], 90);
    assert!(row("audit")["lag"]["bytes"].is_null());
    assert!(row("audit")["checkpoint_lag"].is_null());
    assert_eq!(row("old")["status"], "Stale");
    assert!(row("old")["offset_lag"].is_null());
    let page = get(&store, "/?page=consumers").await;
    assert!(page.contains("Offset lag") && page.contains("Partition positions"));
    assert!(!page.contains("Byte lag"));
    post(&store, &json!({"event_id":"table-head","type":"revision.observed","dataset":"sales.orders","format":"Iceberg","revision":"101","observed_head":true}), 200).await;
    let mixed = get(&store, "/?page=consumers").await;
    assert!(mixed.contains("Offset lag") && mixed.contains("Byte lag"));
    let page = get(&store, "/?page=datasets").await;
    assert!(page.contains("Earliest offset") && page.contains("test-broker"));

    let mut malformed = sample("bad", "audit", Some(10), now);
    malformed["kafka_offsets"]["partitions"][1]["partition"] = json!(0);
    post(&store, &malformed, 400).await;
}

#[tokio::test]
async fn kafka_group_projection_survives_history_cleanup_and_reopen() {
    let temp = tempfile::tempdir().unwrap();
    let url = format!("sqlite://{}/kafka.db?mode=rwc", temp.path().display());
    let store = Store::open(&url).await.unwrap();
    let now = Utc::now().timestamp_millis();
    post(&store, &sample("topic", "", None, now), 200).await;
    post(&store, &sample("cursor", "audit", Some(90), now), 200).await;
    let preview = store
        .admin(Action::Preview(Filter {
            dataset: "kafka:orders".into(),
            consumer: "audit".into(),
            category: Category::Progress,
            older_than_days: 0,
        }))
        .await
        .unwrap();
    assert_eq!(preview["reports"], 1);
    store
        .admin(Action::Confirm(preview["token"].as_str().unwrap().into()))
        .await
        .unwrap();
    assert_eq!(overview(&store).await["consumers"][0]["offset_lag"], 40);
    store.shutdown().await.unwrap();
    let reopened = Store::open(&url).await.unwrap();
    let view = overview(&reopened).await;
    assert_eq!(
        view["datasets"][0]["kafka"]["partitions"]
            .as_array()
            .unwrap()
            .len(),
        2
    );
    assert_eq!(view["consumers"][0]["offset_lag"], 40);
    reopened.shutdown().await.unwrap();
}
