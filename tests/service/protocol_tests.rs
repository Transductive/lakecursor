use super::*;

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
    let vectors = include_str!("../../proto/reader-v1.jsonl");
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
#[tokio::test]
async fn http_and_grpc_share_the_same_durable_position() {
    let store = memory().await;
    let e = json!({"event_id":"a","type":"revision.observed","dataset":"sales.orders","observed_head":true,"revision":"7","parent":"9822442444111234873","records":55});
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
            instance: "worker-1".into(),
            ..event("1", "revision.observed", "b")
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
async fn spark_zero_offsets_survive_grpc() {
    use lakecursor::protocol::ingestion_server::Ingestion;
    let s = memory().await;
    let event: Event =
        serde_json::from_value(json!({"event_id":"batch-zero","dataset":"sales.orders",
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
