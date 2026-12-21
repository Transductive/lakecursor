use axum::{
    body::{Body, to_bytes},
    http::Request,
};
use lakecursor::{
    protocol::Event,
    server::{App, router},
    store::Store,
};
use serde_json::Value;
use tower::ServiceExt;

fn report(kind: &str, id: &str, revision: &str) -> Event {
    Event {
        event_id: id.into(),
        kind: kind.into(),
        revision: revision.into(),
        dataset: "orders".into(),
        format: "Iceberg".into(),
        ..Default::default()
    }
}

#[tokio::test]
async fn compacted_and_expired_ancestry_across_forks_and_rollbacks() {
    let store = Store::open("memory").await.unwrap();
    // 32 branches behind one tag, 2,048 revisions, 512 rewrites and 512 expirations.
    store
        .report(Event {
            root: true,
            observed_head: true,
            ..report("revision.observed", "origin", "root")
        })
        .await
        .unwrap();
    store
        .report(Event {
            reference: "baseline".into(),
            reference_type: "tag".into(),
            ..report("reference.updated", "tag", "root")
        })
        .await
        .unwrap();
    for b in 0..32 {
        let branch = format!("branch-{b}");
        let mut parent = "root".to_string();
        for n in 1..=64 {
            let id = format!("{b}-{n}");
            let rewrite = n % 4 == 0;
            let observation = Event {
                reference: branch.clone(),
                observed_head: true,
                parent,
                operation: if rewrite { "replace" } else { "append" }.into(),
                bytes: Some(if rewrite { 1_000_000_000 } else { 100 }),
                records: Some(2),
                files: Some(1),
                ..report("revision.observed", &id, &id)
            };
            store.report(observation.clone()).await.unwrap();
            if rewrite {
                assert!(store.report(observation).await.unwrap().duplicate);
                store
                    .report(Event {
                        reference: branch.clone(),
                        ..report(
                            "revision.expired",
                            &format!("expire-{id}"),
                            &format!("{b}-{}", n - 1),
                        )
                    })
                    .await
                    .unwrap();
            }
            parent = id;
        }
        for (kind, suffix, n) in [
            ("consumer.checkpoint", "durable", 3),
            ("consumer.processed", "reader", 4),
        ] {
            store
                .report(Event {
                    reference: branch.clone(),
                    consumer: "reader".into(),
                    ..report(kind, &format!("{suffix}-{b}"), &format!("{b}-{n}"))
                })
                .await
                .unwrap();
        }
        // Every other branch switches to a sibling's head by explicit pointer change.
        if b % 2 == 1 {
            store
                .report(Event {
                    reference: branch.clone(),
                    ..report(
                        "reference.updated",
                        &format!("fork-{b}"),
                        &format!("{}-64", b - 1),
                    )
                })
                .await
                .unwrap();
        }
    }
    let api = router(App {
        store: store.clone(),
        demo: false,
        grpc_port: 50051,
    });
    let load = || async {
        let res = api
            .clone()
            .oneshot(
                Request::get("/api/v1/overview")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        serde_json::from_slice::<Value>(&to_bytes(res.into_body(), usize::MAX).await.unwrap())
            .unwrap()
    };
    let view = load().await;
    assert_eq!(view["consumers"].as_array().unwrap().len(), 32);
    for row in view["consumers"].as_array().unwrap() {
        let b: usize = row["reference"]
            .as_str()
            .unwrap()
            .strip_prefix("branch-")
            .unwrap()
            .parse()
            .unwrap();
        assert_eq!(row["checkpoint_expired"], true);
        assert_eq!(row["processed"], format!("{b}-4"));
        assert_eq!(row["lag"]["diverged"], b % 2 == 1);
        if b % 2 == 1 {
            assert!(row["lag"]["bytes"].is_null());
            store
                .report(Event {
                    reference: format!("branch-{b}"),
                    ..report(
                        "reference.updated",
                        &format!("rollback-{b}"),
                        &format!("{b}-4"),
                    )
                })
                .await
                .unwrap();
        } else {
            assert_eq!(row["lag"]["revisions"], 60);
            assert_eq!(row["lag"]["bytes"], 4500);
            assert_eq!(row["lag"]["records"], 90);
            assert_eq!(row["lag"]["files"], 45);
        }
    }
    let restored = load().await;
    let rows = restored["consumers"].as_array().unwrap();
    assert!(rows.iter().all(|r| r["lag"]["diverged"] == false));
    assert_eq!(
        rows.iter().filter(|r| r["lag"]["revisions"] == 0).count(),
        16
    );
}
