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
async fn topics_keep_clusters_separate_without_a_table_topic() {
    let store = memory().await;
    assert!(
        get(&store, "/?page=topics")
            .await
            .contains("No Kafka topics observed")
    );
    let now = Utc::now().timestamp_millis();
    post(&store, &sample("topic", "", None, now), 200).await;
    post(&store, &sample("audit", "audit", Some(20), now), 200).await;
    let mut other = sample("other", "external-reader", None, now);
    other["reference"] = json!("second");
    post(&store, &other, 200).await;
    let page = get(&store, "/?page=topics&cluster=test-broker&topic=orders").await;
    assert!(page.contains("Kafka topics") && page.contains("Log end offset"));
    assert!(page.contains("audit") && page.contains("110"));
    assert!(!page.contains("external-reader"));
    let second = get(&store, "/?page=topics&cluster=second&topic=orders").await;
    assert!(second.contains("external-reader") && !second.contains("audit"));
    let missing = get(&store, "/?page=topics&topic=missing").await;
    assert!(missing.contains("Topic unavailable") && !missing.contains("audit"));
    assert!(get(&store, "/?page=datasets").await.contains("kafka-jump"));
}

#[tokio::test]
async fn kafka_lineage_tracks_real_broker_samples_by_cluster_and_topic_id() {
    let store = memory().await;
    let now = Utc::now().timestamp_millis();
    let end = 9_007_199_254_740_993i64;
    let mut old = sample("recreated", "", None, now - 5);
    old["kafka_offsets"]["topic_id"] = json!("retired");
    post(&store, &old, 200).await;
    post(&store, &sample("broker1", "", None, now - 3), 200).await;
    let mut other = sample("other", "", None, now - 2);
    other["reference"] = json!("west");
    post(&store, &other, 200).await;
    let mut head = sample("broker2", "", None, now);
    head["kafka_offsets"]["partitions"][0]["end"] = json!(end);
    post(&store, &head, 200).await;
    post(&store, &sample("lagging", "audit", Some(90), now), 200).await;
    post(&store, &sample("partial", "loading", None, now), 200).await;
    post(
        &store,
        &sample("stale", "offline", Some(90), now - 300_000),
        200,
    )
    .await;
    let page = get(&store, "/?page=datasets").await;
    assert!(
        page.contains("Kafka topics")
            && page.contains("value=\"kafka:orders\" data-cluster=\"west\"")
    );
    let path = "/api/v1/lineage?dataset=kafka%3Aorders&cluster=test-broker";
    let graph: Value = serde_json::from_str(&get(&store, path).await).unwrap();
    assert_eq!(graph["format"], "Kafka");
    assert_eq!(graph["total"], 2);
    assert_eq!(
        graph["revisions"][0]["partitions"][0]["end"],
        end.to_string()
    );
    assert_eq!(graph["revisions"][1]["partitions"][0]["end"], "100");
    assert_eq!(graph["consumers"][0]["offset_lag"], "40");
    assert!(graph["consumers"][1]["offset_lag"].is_null());
    assert!(graph["consumers"][2]["stale"].as_bool().unwrap());
    let limited: Value =
        serde_json::from_str(&get(&store, &format!("{path}&limit=1")).await).unwrap();
    assert_eq!(limited["revisions"].as_array().unwrap().len(), 1);
    let west: Value = serde_json::from_str(
        &get(
            &store,
            "/api/v1/lineage?dataset=kafka%3Aorders&cluster=west",
        )
        .await,
    )
    .unwrap();
    assert_eq!(west["total"], 1);
    assert_eq!(west["consumers"], json!([]));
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
    // Retention compares the server receipt time strictly against the cutoff,
    // even for zero days. The event's timestamp does not control eligibility.
    let posted = Utc::now().timestamp_millis();
    tokio::time::timeout(std::time::Duration::from_secs(1), async {
        while Utc::now().timestamp_millis() <= posted {
            tokio::time::sleep(std::time::Duration::from_millis(1)).await;
        }
    })
    .await
    .expect("clock did not advance past the Kafka report");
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

#[tokio::test]
async fn lineage_keeps_offset_batches_and_group_coverage_distinct_from_table_positions() {
    let store = memory().await;
    let now = Utc::now().timestamp_millis();
    let end = 9_007_199_254_740_993i64;
    for (id, group, committed, time) in [
        ("topic", "", None, now),
        ("group", "audit", Some(end - 5), now),
        ("stale", "old", Some(end - 5), now - 300_000),
    ] {
        let mut event = sample(id, group, committed, time);
        event["kafka_offsets"]["partitions"][0]["end"] = json!(end);
        post(&store, &event, 200).await;
    }
    for (id, parent, start, stop, head) in [
        ("base", "", end - 20, end - 10, true),
        ("side", "base", end - 10, end - 2, false),
        ("head", "base", end - 10, end, true),
    ] {
        post(&store, &json!({
            "event_id": id, "type": "revision.observed", "dataset": "sales.orders", "format": "Iceberg", "revision": id,
            "parent": parent, "root": parent.is_empty(), "observed_head": head,
            "table_materialization": {"cluster": "test-broker", "topic": "orders", "topic_id": "abc", "commit_id": id,
                "partitions": [{"partition": 0, "start": start, "end": stop}, {"partition": 1, "start": 0, "end": 30}]}
        }), 200).await;
    }
    let view = lineage(&store).await;
    assert_eq!(view["total"], 3);
    assert_eq!(view["consumers"].as_array().unwrap().len(), 0);
    let topic = &view["table_topics"][0];
    let batch = |id: &str| {
        topic["batches"]
            .as_array()
            .unwrap()
            .iter()
            .find(|b| b["snapshot"] == id)
            .unwrap()
    };
    assert_eq!(batch("head")["partitions"][0]["end"], end.to_string());
    assert_eq!(batch("base")["groups"], json!(["audit"]));
    assert_eq!(batch("head")["partial_groups"], json!(["audit"]));
    assert_eq!(batch("side")["groups"], json!([]));
    assert_eq!(batch("side")["partial_groups"], json!([]));
    let group = |name: &str| {
        topic["groups"]
            .as_array()
            .unwrap()
            .iter()
            .find(|g| g["name"] == name)
            .unwrap()
    };
    assert_eq!(group("audit")["preferred_snapshot"], "head");
    assert_eq!(
        group("audit")["partitions"][0]["committed"],
        (end - 5).to_string()
    );
    assert_eq!(group("old")["stale"], true);
    assert!(group("old")["preferred_snapshot"].is_null());
    assert_eq!(topic["boundaries"][0]["head"], end.to_string());
    assert_eq!(topic["boundaries"][0]["materialized"], end.to_string());
    assert_eq!(
        topic["pending"]["partitions"][1],
        json!({"partition":1,"start":"30","end":"60"})
    );
    let mut ahead = sample("ahead", "tail-reader", Some(end), now);
    ahead["kafka_offsets"]["partitions"][0]["end"] = json!(end);
    ahead["kafka_offsets"]["partitions"][1]["committed"] = json!(45);
    post(&store, &ahead, 200).await;
    let with_tail = lineage(&store).await;
    assert_eq!(
        with_tail["table_topics"][0]["pending"]["partial_groups"],
        json!(["tail-reader"])
    );
    let short: Value =
        serde_json::from_str(&get(&store, "/api/v1/lineage?dataset=sales.orders&limit=1").await)
            .unwrap();
    assert_eq!(
        short["table_topics"][0]["batches"]
            .as_array()
            .unwrap()
            .len(),
        1
    );
}

#[tokio::test]
async fn a_rewrite_does_not_reassign_offsets_or_advance_readers() {
    let store = memory().await;
    let now = Utc::now().timestamp_millis();
    post(&store, &sample("topic", "", None, now), 200).await;
    for (id, parent, start, end) in [("s1", "", 0, 40), ("s2", "s1", 40, 80)] {
        post(&store, &json!({
            "event_id": id, "type": "revision.observed", "dataset": "sales.orders",
            "format": "Iceberg", "revision": id, "operation":"append",
            "parent": parent, "observed_head": true,
            "table_materialization": {"cluster":"test-broker", "topic":"orders","topic_id":"abc","commit_id":id,
            "partitions":[{"partition":0,"start":start,"end":end},{"partition":1,"start":0,"end":60}]}
        }),200).await;
    }
    store
        .report(Event {
            consumer: "audit".into(),
            ..event("processed", "consumer.processed", "s1")
        })
        .await
        .unwrap();
    store
        .report(Event {
            operation: "replace".into(),
            ..commit("rewrite", "s3", "s2")
        })
        .await
        .unwrap();
    store
        .report(event("expire", "revision.expired", "s1"))
        .await
        .unwrap();
    let graph = lineage(&store).await;
    let topic = &graph["table_topics"][0];
    assert_eq!(topic["boundaries"][0]["materialized"], "80");
    assert_eq!(topic["lag"], "20");
    let batches = topic["batches"].as_array().unwrap();
    assert_eq!(batches.len(), 2);
    assert!(
        batches
            .iter()
            .all(|b| b["on_main"] == true && b["snapshot"] != "s3")
    );
    assert!(
        graph["revisions"]
            .as_array()
            .unwrap()
            .iter()
            .any(|r| r["id"] == "s1" && r["expired"] == true)
    );
    let reader = &graph["consumers"][0];
    assert_eq!(reader["processed"], "s1");
    assert_eq!(reader["position_expired"], true);
    assert!(reader["revisions_behind"].is_null());
}
