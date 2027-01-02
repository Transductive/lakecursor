use axum::{body::Body, http::Request};
use lakecursor::{
    auth::BasicAuth,
    protocol::{Event, ingestion_client::IngestionClient, ingestion_server::IngestionServer},
    server::{App, router},
    store::Store,
};
use tokio::net::TcpListener;
use tokio_stream::wrappers::TcpListenerStream;
use tower::ServiceExt;

#[test]
fn partial_credentials_fail_closed() {
    for pair in [
        (None, Some("pw")),
        (Some("u"), None),
        (Some(""), Some("p")),
        (Some("u"), Some("")),
        (Some("u:x"), Some("p")),
        (Some("u"), Some("p\n")),
    ] {
        assert!(BasicAuth::new(pair.0, pair.1).is_err());
    }
    assert!(BasicAuth::new(None, None).is_ok());
}

#[tokio::test]
async fn basic_covers_routes_and_rpc() {
    let auth = BasicAuth::new(Some("user"), Some("p:ass")).unwrap();
    let token = "Basic dXNlcjpwOmFzcw==";
    let store = Store::open("memory").await.unwrap();
    let routes = auth.clone().protect(router(App {
        store: store.clone(),
        demo: false,
        grpc_port: 50051,
    }));
    for path in [
        "/",
        "/?page=storage",
        "/app.js",
        "/marks/flink.png",
        "/healthz",
        "/lakecursor.proto",
        "/api/v1/events",
        "/api/v1/lineage",
        "/api/v1/overview",
        "/api/v1/storage",
        "/api/v1/storage/clear",
    ] {
        for bad in ["", "Bearer abc", "Basic invalid"] {
            let mut req = if path.ends_with("clear") || path.ends_with("events") {
                Request::post(path)
            } else {
                Request::get(path)
            };
            if !bad.is_empty() {
                req = req.header("authorization", bad);
            }
            let res = routes
                .clone()
                .oneshot(
                    req.header("x-forwarded-user", "user")
                        .body(Body::empty())
                        .unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(res.status(), 401);
            assert!(
                res.headers()["www-authenticate"]
                    .to_str()
                    .unwrap()
                    .starts_with("Basic ")
            );
        }
    }
    let req = Request::get("/")
        .header("authorization", token)
        .body(Body::empty())
        .unwrap();
    let res = routes.oneshot(req).await.unwrap();
    assert_eq!(res.status(), 200);
    let html = String::from_utf8(
        axum::body::to_bytes(res.into_body(), usize::MAX)
            .await
            .unwrap()
            .to_vec(),
    )
    .unwrap();
    assert!(!html.contains("href=\"/") && !html.contains("src=\"/"));
    assert!(!html.contains(token));

    let socket = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", socket.local_addr().unwrap());
    let task = tokio::spawn(
        tonic::transport::Server::builder()
            .add_service(IngestionServer::with_interceptor(store, auth))
            .serve_with_incoming(TcpListenerStream::new(socket)),
    );
    let mut client = IngestionClient::connect(url).await.unwrap();
    assert_eq!(
        client.report(Event::default()).await.unwrap_err().code(),
        tonic::Code::Unauthenticated
    );
    let mut req = tonic::Request::new(Event {
        event_id: "ok".into(),
        dataset: "sales".into(),
        kind: "revision.observed".into(),
        revision: "7".into(),
        ..Event::default()
    });
    req.metadata_mut()
        .insert("authorization", token.parse().unwrap());
    assert_eq!(
        client.report(req).await.unwrap().into_inner().event_id,
        "ok"
    );
    task.abort();
}

#[tokio::test]
async fn proxy_prefix_has_one_canonical_root() {
    use lakecursor::server::mount;
    let app = router(App {
        store: Store::open("memory").await.unwrap(),
        demo: false,
        grpc_port: 50051,
    });
    for invalid in ["//host", "https://host", "/../", "/foo//", "/{id}"] {
        assert!(mount(app.clone(), invalid).is_err());
    }
    let routes = mount(app, "/tools/watch/").unwrap();
    for (path, status) in [
        ("/", 404),
        ("/tools/watch?page=storage", 308),
        ("/tools/watch/", 200),
        ("/tools/watch/style.css", 200),
        ("/tools/watch/theme.js", 200),
        ("/tools/watch/design/transductive.css", 200),
        ("/tools/watch/design/fonts/dm-sans.woff2", 200),
        ("/tools/watch/design/fonts/plex-mono-400.woff2", 200),
        ("/tools/watch/design/fonts/plex-mono-600.woff2", 200),
        ("/tools/watch/design/fonts/unknown.woff2", 404),
        ("/tools/watch/queue-layout.mjs", 200),
        ("/tools/watch/partition-view.mjs", 200),
        ("/tools/watch/lineage-camera.mjs", 200),
        ("/tools/watch/lineage-interactions.mjs", 200),
        ("/tools/watch/lineage-state.mjs", 200),
        ("/tools/watch/lineage-details.mjs", 200),
        ("/tools/watch/lineage-graph.mjs", 200),
        ("/tools/watch/lineage-picker.mjs", 200),
        ("/tools/watch/lineage-poller.mjs", 200),
        ("/tools/watch/lineage-layout.mjs", 200),
        ("/tools/watch/lineage-source.mjs", 200),
        ("/tools/watch/lineage-nodes.mjs", 200),
        ("/tools/watch/lineage-inspector.mjs", 200),
        ("/tools/watch/lineage-edges.mjs", 200),
        ("/tools/watch/lineage-view.mjs", 200),
        ("/tools/watch/marks/flink.png", 200),
        ("/tools/watch/marks/spark.ico", 200),
        ("/tools/watch/marks/iceberg.png", 200),
        ("/tools/watch/marks/hudi.ico", 200),
        ("/tools/watch/marks/unknown", 404),
        ("/tools/watch/api/v1/overview", 200),
        ("/tools/watch/lakecursor.proto", 200),
        ("/api/v1/overview", 404),
    ] {
        let res = routes
            .clone()
            .oneshot(Request::get(path).body(Body::empty()).unwrap())
            .await
            .unwrap();
        assert_eq!(res.status(), status, "{path}");
        if status == 200 && path.ends_with(".woff2") {
            assert_eq!(res.headers()["content-type"], "font/woff2");
        }
        if status == 308 {
            assert_eq!(res.headers()["location"], "/tools/watch/?page=storage");
        }
    }
}
