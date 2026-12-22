use super::*;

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
    for kind in ["heartbeat", "revision.committed"] {
        let unsupported = Event {
            consumer: "reader".into(),
            ..event(kind, kind, "")
        };
        assert!(matches!(
            s.report(unsupported).await,
            Err(Error::Invalid(_))
        ));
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
