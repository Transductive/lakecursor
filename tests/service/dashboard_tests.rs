use super::*;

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
        "/?page=activity",
    ] {
        let html = get(&s, url).await;
        assert!(html.contains("Lakecursor"));
        assert!(!html.contains(hostile));
    }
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
