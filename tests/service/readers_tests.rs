use super::*;

#[tokio::test]
async fn out_of_order_and_progress_do_not_move_the_checkpoint() {
    let s = memory().await;
    let now = Utc::now().timestamp_millis();
    s.report(Event {
        timestamp_ms: Some(now - 490000),
        committed_at_ms: Some(now - 490000),
        ..commit("a", "head", "base")
    })
    .await
    .unwrap();
    s.report(Event {
        timestamp_ms: Some(now - 500000),
        committed_at_ms: Some(now - 500000),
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
        current: "head".into(),
        ..event("d", "consumer.progress", "")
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
async fn delta_versions_order_numerically_and_accept_zero_without_file_offsets() {
    let s = memory().await;
    for (v, parent) in [("10", "9"), ("9", "8"), ("0", "")] {
        post(
            &s,
            &json!({"event_id":v,"dataset":"sales.orders","format":"Delta Lake",
            "type":"revision.observed","revision":v,"parent":parent,"observed_head":v=="10"}),
            200,
        )
        .await;
    }
    let mut batch = json!({"event_id":"initial","dataset":"sales.orders","format":"Delta Lake",
        "consumer":"audit","engine":"Spark","type":"consumer.processed","revision":"0",
        "spark_batch":{"revision":"0","batch_id":0,"input_rows":4,"engine_version":"4.1.4"}});
    post(&s, &batch, 200).await;
    assert_eq!(overview(&s).await["consumers"][0]["processed"], "0");
    batch["event_id"] = json!("nine");
    batch["revision"] = json!("9");
    batch["spark_batch"]["revision"] = json!("9");
    batch["spark_batch"]["batch_id"] = json!(1);
    post(&s, &batch, 200).await;
    let row = &overview(&s).await["consumers"][0];
    assert_eq!(row["lag"]["revisions"], 1);
    assert!(row["checkpoint_lag"].is_null());
    assert!(row["lag"]["bytes"].is_null());
    let latest: Value =
        serde_json::from_str(&get(&s, "/api/v1/lineage?dataset=sales.orders&limit=1").await)
            .unwrap();
    assert_eq!(latest["revisions"][0]["id"], "10");
    assert_eq!(latest["revisions"][0]["kind"], "version");
    let html = get(&s, "/?page=consumers").await;
    assert!(html.contains("Through _commit_version") && !html.contains("File position"));
    batch["event_id"] = json!("file");
    batch["spark_batch"]["file_position"] = json!(1);
    post(&s, &batch, 400).await;
    batch["event_id"] = json!("negative");
    batch["spark_batch"] = json!({"revision":"-1","batch_id":2});
    batch["revision"] = json!("-1");
    post(&s, &batch, 400).await;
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
        "batch_id":0,"revision":"1","file_position":1,"added_files":3,"input_rows":0,
        "engine_version":"4.1.4"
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
    assert!(html.contains("Engine</dt><dd>Spark 4.1.4</dd>"));
    assert!(html.contains("Spark micro-batch 0") && html.contains("Input rows</dt><dd>0"));
    assert!(!html.contains("Trigger duration") && !html.contains("Source workers"));
    for (field, value) in [
        ("revision", json!("2")),
        ("file_position", json!(3)),
        ("duration_ms", json!(-1)),
        ("processed_rows_per_second", json!(-0.5)),
        ("engine_version", json!("")),
        ("engine_version", json!("4.1\n4")),
        ("engine_version", json!("x".repeat(129))),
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
    report["spark_batch"]
        .as_object_mut()
        .unwrap()
        .remove("engine_version");
    report["spark_batch"]["processed_rows_per_second"] = json!(9.75);
    post(&store, &report, 200).await;
    let row = &overview(&store).await["consumers"][0];
    assert_eq!(row["processed"], "1");
    assert_eq!(row["spark_batch"], report["spark_batch"]);
    let html = get(&store, "/?page=consumers").await;
    assert!(html.contains("9.75 rows/s"));
    assert!(html.contains("Engine</dt><dd>Spark</dd>"));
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
