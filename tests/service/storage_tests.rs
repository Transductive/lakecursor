use super::*;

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

async fn pressure(url: &str) {
    use lakecursor::retention::Policy;
    let head = Event {
        observed_head: true,
        bytes: Some(142),
        parent: "start".into(),
        ..event("first", "revision.observed", "head")
    };
    let quiet = Event {
        processed_bytes: Some(24),
        ..checkpoint("second", "start")
    };
    let rules = || {
        let mut p = Policy::new(7, "{}").unwrap();
        p.budget_mb = 1;
        p
    };
    let store = Store::open_with_policy(url, rules()).await.unwrap();
    store.report(head).await.unwrap();
    store.report(quiet.clone()).await.unwrap();
    assert!(store.report(quiet).await.unwrap().duplicate);
    let stats = |s: Store| async move {
        serde_json::from_str::<Value>(&get(&s, "/api/v1/storage").await).unwrap()
    };
    let t = stats(store.clone()).await["oldest_ms"].as_i64().unwrap();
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
        1602
    );
    assert!(info["oldest_ms"].as_i64().unwrap() > t);
    assert_eq!(info["oldest_ms"], info["tables"][0]["oldest_ms"]);
    assert_eq!(info["tables"][0]["newest_ms"], info["newest_ms"]);
    storage_post(&store, "clear", preview["token"].clone(), 409).await;
    drop(store);
    tokio::time::sleep(std::time::Duration::from_millis(120)).await;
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
async fn sqlite_rollover_and_restart() {
    let dir = tempfile::tempdir().unwrap();
    pressure(&format!(
        "sqlite://{}/cap.db?mode=rwc",
        dir.path().display()
    ))
    .await;
}

#[tokio::test]
#[ignore = "requires an empty disposable PostgreSQL database"]
async fn postgres_rollover_and_restart() {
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
async fn selective_cleanup_across_batches() {
    let dir = tempfile::tempdir().unwrap();
    let url = format!("sqlite://{}/history.db?mode=rwc", dir.path().display());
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
    let store = Store::open(&url).await.unwrap();
    for n in 1..=299 {
        store.report(receipt(n)).await.unwrap();
    }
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

fn one_mb_policy() -> lakecursor::retention::Policy {
    let mut policy = lakecursor::retention::Policy::new(7, "{}").unwrap();
    policy.budget_mb = 1;
    policy
}

fn large_distinct_reader(n: u32) -> Event {
    use rand::{Rng, SeedableRng, distributions::Alphanumeric, rngs::StdRng};
    let mut event = large_report(n);
    event.consumer = format!("distinct-{n}");
    let mut rng = StdRng::seed_from_u64(u64::from(n));
    for worker in &mut event.split_progress.as_mut().unwrap().workers {
        worker.current = (&mut rng)
            .sample_iter(Alphanumeric)
            .take(250)
            .map(char::from)
            .collect();
        worker.last_finished = (&mut rng)
            .sample_iter(Alphanumeric)
            .take(250)
            .map(char::from)
            .collect();
        worker.last_split = 1;
    }
    event
}

async fn reject_protected_overflow(url: &str) {
    let store = Store::open_with_policy(url, one_mb_policy()).await.unwrap();
    let mut accepted = 0;
    let mut rejected = None;
    for n in 0..32 {
        let report = large_distinct_reader(n);
        match store.report(report.clone()).await {
            Ok(receipt) => {
                assert!(!receipt.duplicate);
                accepted += 1;
            }
            Err(Error::Full) => {
                rejected = Some(report);
                break;
            }
            Err(error) => panic!("unexpected storage failure: {error:?}"),
        }
    }
    let rejected = rejected.expect("protected reader details exceed the budget");
    assert!(accepted > 0);
    let view = overview(&store).await;
    assert_eq!(view["consumer_count"], accepted);
    assert!(
        !view["consumers"]
            .as_array()
            .unwrap()
            .iter()
            .any(|row| row["name"] == rejected.consumer)
    );
    assert!(store.available());
    store.shutdown().await.unwrap();
    if url != "memory" {
        use sqlx::{AnyConnection, Connection};
        let mut db = AnyConnection::connect(url).await.unwrap();
        let raw: i64 =
            sqlx::query_scalar("SELECT COUNT(*) FROM lakecursor_events WHERE event_id=$1")
                .bind(&rejected.event_id)
                .fetch_one(&mut db)
                .await
                .unwrap();
        assert_eq!(
            raw, 0,
            "a rejected report must never survive a rolled-back append"
        );
        drop(db);
        let reopened = Store::open_with_policy(url, one_mb_policy()).await.unwrap();
        assert_eq!(overview(&reopened).await["consumer_count"], accepted);
        reopened.shutdown().await.unwrap();
    }
}

#[tokio::test]
async fn memory_rejects_protected_state_overflow() {
    reject_protected_overflow("memory").await;
}

#[tokio::test]
#[ignore = "requires a clean PostgreSQL database"]
async fn postgres_rejects_capacity_without_committing_the_report() {
    let url = std::env::var("LAKECURSOR_TEST_ATOMIC_POSTGRES").unwrap();
    reject_protected_overflow(&url).await;
}

#[tokio::test]
async fn sqlite_preserves_sequence_after_clearing_the_log() {
    use sqlx::{AnyConnection, Connection};
    let dir = tempfile::tempdir().unwrap();
    let url = format!("sqlite://{}/cursor.db?mode=rwc", dir.path().display());
    let store = Store::open(&url).await.unwrap();
    store.report(checkpoint("before", "a")).await.unwrap();
    tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    let preview = storage_post(
        &store,
        "preview",
        json!({
            "category":"all", "dataset":"", "consumer":"", "older_than_days":0
        }),
        200,
    )
    .await;
    storage_post(&store, "clear", preview["token"].clone(), 200).await;
    store.shutdown().await.unwrap();
    let reopened = Store::open(&url).await.unwrap();
    reopened.report(checkpoint("after", "b")).await.unwrap();
    reopened.shutdown().await.unwrap();
    let mut db = AnyConnection::connect(&url).await.unwrap();
    let sequence: i64 =
        sqlx::query_scalar("SELECT seq FROM lakecursor_events WHERE event_id='after'")
            .fetch_one(&mut db)
            .await
            .unwrap();
    assert_eq!(sequence, 2);
}
