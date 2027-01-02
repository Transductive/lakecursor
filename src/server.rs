use crate::{
    protocol::{Event, Receipt, ingestion_server::Ingestion},
    store::{Action, Error, Store},
    web,
};
use axum::{
    Json, Router,
    body::Bytes,
    extract::{DefaultBodyLimit, FromRequest, Request as HttpRequest, State},
    http::StatusCode,
    response::{IntoResponse, Response},
    routing::{get, post},
};
use prost::Message;
use tonic::{Request, Status};

#[derive(Clone)]
pub struct App {
    pub store: Store,
    pub demo: bool,
    pub grpc_port: u16,
}

impl IntoResponse for Error {
    fn into_response(self) -> Response {
        let (code, message) = match self {
            Error::Invalid(s) => (StatusCode::BAD_REQUEST, s),
            Error::Conflict(s) => (StatusCode::CONFLICT, s),
            Error::Full => (
                StatusCode::INSUFFICIENT_STORAGE,
                "storage cap cannot fit protected reader state",
            ),
            Error::Unavailable => (StatusCode::SERVICE_UNAVAILABLE, "event log unavailable"),
            Error::Busy => (
                StatusCode::SERVICE_UNAVAILABLE,
                "report queue busy; retry later",
            ),
        };
        (code, Json(serde_json::json!({"error":message}))).into_response()
    }
}

async fn project_mark(axum::extract::Path(name): axum::extract::Path<String>) -> Response {
    let (mime, bytes): (&str, &[u8]) = match name.as_str() {
        "flink.png" => ("image/png", include_bytes!("../static/marks/flink.png")),
        "spark.ico" => ("image/x-icon", include_bytes!("../static/marks/spark.ico")),
        "hudi.ico" => ("image/x-icon", include_bytes!("../static/marks/hudi.ico")),
        "iceberg.png" => ("image/png", include_bytes!("../static/marks/iceberg.png")),
        _ => return StatusCode::NOT_FOUND.into_response(),
    };
    (
        [
            ("content-type", mime),
            ("cache-control", "private, max-age=86400"),
        ],
        bytes,
    )
        .into_response()
}

// Both encodings feed the same generated Event and the same store projection.
struct ReportBody(Event, tokio::sync::OwnedSemaphorePermit);

impl FromRequest<App> for ReportBody {
    type Rejection = Response;

    async fn from_request(request: HttpRequest, state: &App) -> Result<Self, Response> {
        let permit = state.store.admit().map_err(IntoResponse::into_response)?;
        let binary = request
            .headers()
            .get("content-type")
            .and_then(|value| value.to_str().ok())
            .and_then(|value| value.split(';').next())
            .is_some_and(|mime| mime.trim().eq_ignore_ascii_case("application/protobuf"));
        if !binary {
            return Json::<Event>::from_request(request, state)
                .await
                .map(|Json(event)| Self(event, permit))
                .map_err(IntoResponse::into_response);
        }
        let bytes = Bytes::from_request(request, state)
            .await
            .map_err(IntoResponse::into_response)?;
        let mut event = Event::decode(bytes)
            .map_err(|_| Error::Invalid("malformed Protobuf event").into_response())?;
        event.restore_proto_defaults();
        Ok(Self(event, permit))
    }
}

async fn report(
    State(app): State<App>,
    ReportBody(event, _permit): ReportBody,
) -> Result<impl IntoResponse, Error> {
    let receipt = app.store.report(event).await?;
    Ok((
        [("accept-post", "application/json, application/protobuf")],
        Json(receipt),
    ))
}

#[tonic::async_trait]
impl Ingestion for Store {
    async fn report(&self, req: Request<Event>) -> Result<tonic::Response<Receipt>, Status> {
        let _permit = self
            .admit()
            .map_err(|_| Status::unavailable("report queue busy; retry later"))?;
        let mut event = req.into_inner();
        event.restore_proto_defaults();
        self.report(event)
            .await
            .map(tonic::Response::new)
            .map_err(|err| match err {
                Error::Invalid(s) => Status::invalid_argument(s),
                Error::Conflict(s) => Status::already_exists(s),
                Error::Full => {
                    Status::resource_exhausted("storage cap cannot fit protected reader state")
                }
                Error::Unavailable => Status::unavailable("event log unavailable"),
                Error::Busy => Status::unavailable("report queue busy; retry later"),
            })
    }
}

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct DatasetView {
    dataset: String,
}

pub const DEFAULT_MAX_REPORT_BYTES: u32 = 1_048_576;

fn font(bytes: &'static [u8]) -> axum::routing::MethodRouter<App> {
    get(move || async move {
        (
            [
                ("content-type", "font/woff2"),
                ("cache-control", "private, max-age=86400"),
            ],
            bytes,
        )
    })
}

fn javascript(source: &'static str) -> axum::routing::MethodRouter<App> {
    get(move || async move { ([("content-type", "text/javascript")], source) })
}

pub fn router(app: App) -> Router {
    router_with_limit(app, DEFAULT_MAX_REPORT_BYTES as usize)
}

pub fn router_with_limit(app: App, max_report_bytes: usize) -> Router {
    Router::new()
        .route(
            "/healthz",
            get(async |State(app): State<App>| {
                if app.store.available() {
                    StatusCode::OK
                } else {
                    StatusCode::SERVICE_UNAVAILABLE
                }
            }),
        )
        .route(
            "/api/v1/storage",
            get(async |State(app): State<App>| app.store.admin(Action::Usage).await.map(Json)),
        )
        .route(
            "/api/v1/storage/view",
            post(
                async |State(app): State<App>, Json(input): Json<DatasetView>| {
                    app.store
                        .admin(Action::Viewed(input.dataset))
                        .await
                        .map(Json)
                },
            ),
        )
        .route(
            "/api/v1/storage/preview",
            post(
                async |State(app): State<App>, Json(filter): Json<crate::retention::Filter>| {
                    app.store.admin(Action::Preview(filter)).await.map(Json)
                },
            ),
        )
        .route(
            "/api/v1/storage/clear",
            post(async |State(app): State<App>, Json(token): Json<String>| {
                app.store.admin(Action::Confirm(token)).await.map(Json)
            }),
        )
        .route(
            "/storage.js",
            get(async || {
                (
                    [("content-type", "text/javascript")],
                    include_str!("../static/storage.js"),
                )
            }),
        )
        .route("/marks/{name}", get(project_mark))
        .route("/theme.js", javascript(include_str!("../static/theme.js")))
        .route(
            "/design/transductive.css",
            get(|| async {
                (
                    [("content-type", "text/css")],
                    include_str!("../static/design/transductive.css"),
                )
            }),
        )
        .route(
            "/design/fonts/dm-sans.woff2",
            font(include_bytes!("../static/design/fonts/dm-sans.woff2")),
        )
        .route(
            "/design/fonts/plex-mono-400.woff2",
            font(include_bytes!("../static/design/fonts/plex-mono-400.woff2")),
        )
        .route(
            "/design/fonts/plex-mono-600.woff2",
            font(include_bytes!("../static/design/fonts/plex-mono-600.woff2")),
        )
        .layer(DefaultBodyLimit::max(16 * 1024))
        .route(
            "/api/v1/events",
            post(report)
                .get(web::events)
                .layer(DefaultBodyLimit::max(max_report_bytes)),
        )
        .route("/api/v1/overview", get(web::overview))
        .route("/api/v1/table-topics", get(web::materialization::get))
        .route(
            "/table-topic.css",
            get(async || {
                (
                    [("content-type", "text/css")],
                    include_str!("../static/table-topic.css"),
                )
            }),
        )
        .route(
            "/table-topic.js",
            get(async || {
                (
                    [("content-type", "text/javascript")],
                    include_str!("../static/table-topic.js"),
                )
            }),
        )
        .route("/api/v1/lineage", get(crate::lineage::get))
        .route(
            "/queue-layout.mjs",
            javascript(include_str!("../static/queue-layout.mjs")),
        )
        .route(
            "/partition-view.mjs",
            javascript(include_str!("../static/partition-view.mjs")),
        )
        .route(
            "/lineage-camera.mjs",
            javascript(include_str!("../static/lineage-camera.mjs")),
        )
        .route(
            "/lineage-interactions.mjs",
            javascript(include_str!("../static/lineage-interactions.mjs")),
        )
        .route(
            "/lineage-state.mjs",
            javascript(include_str!("../static/lineage-state.mjs")),
        )
        .route(
            "/lineage-details.mjs",
            javascript(include_str!("../static/lineage-details.mjs")),
        )
        .route(
            "/lineage-graph.mjs",
            javascript(include_str!("../static/lineage-graph.mjs")),
        )
        .route(
            "/lineage-picker.mjs",
            javascript(include_str!("../static/lineage-picker.mjs")),
        )
        .route(
            "/lineage-poller.mjs",
            javascript(include_str!("../static/lineage-poller.mjs")),
        )
        .route(
            "/lineage-layout.mjs",
            javascript(include_str!("../static/lineage-layout.mjs")),
        )
        .route(
            "/lineage-source.mjs",
            javascript(include_str!("../static/lineage-source.mjs")),
        )
        .route(
            "/lineage-nodes.mjs",
            javascript(include_str!("../static/lineage-nodes.mjs")),
        )
        .route(
            "/lineage-inspector.mjs",
            javascript(include_str!("../static/lineage-inspector.mjs")),
        )
        .route(
            "/lineage-edges.mjs",
            javascript(include_str!("../static/lineage-edges.mjs")),
        )
        .route(
            "/lineage-view.mjs",
            javascript(include_str!("../static/lineage-view.mjs")),
        )
        .route(
            "/lineage.js",
            javascript(include_str!("../static/lineage.js")),
        )
        .route(
            "/lineage.css",
            get(async || {
                (
                    [("content-type", "text/css")],
                    include_str!("../static/lineage.css"),
                )
            }),
        )
        .route(
            "/lakecursor.proto",
            get(async || include_str!("../proto/lakecursor.proto")),
        )
        .route(
            "/style.css",
            get(async || {
                (
                    [("content-type", "text/css")],
                    include_str!("../static/style.css"),
                )
            }),
        )
        .route(
            "/app.js",
            get(async || {
                (
                    [("content-type", "text/javascript")],
                    include_str!("../static/app.js"),
                )
            }),
        )
        .route(
            "/SDK-v1.md",
            get(async || include_str!("../proto/SDK-v1.md")),
        )
        .route(
            "/reader-v1.jsonl",
            get(async || include_str!("../proto/reader-v1.jsonl")),
        )
        .route("/", get(web::page))
        .with_state(app)
}

/// A proxy may preserve the external prefix or strip it before forwarding.
pub fn mount(routes: Router, base: &str) -> anyhow::Result<Router> {
    if base.is_empty() || base == "/" {
        return Ok(routes);
    }
    let prefix = base.strip_suffix('/').unwrap_or(base);
    anyhow::ensure!(
        prefix.starts_with('/')
            && prefix[1..]
                .split('/')
                .all(|part| !matches!(part, "" | "." | "..")
                    && part
                        .bytes()
                        .all(|c| c.is_ascii_alphanumeric() || b"-._~".contains(&c))),
        "LAKECURSOR_BASE_PATH must be an absolute URL path with literal segments"
    );
    Ok(Router::new()
        .route(
            prefix,
            get(async |uri: axum::http::Uri| {
                let path = format!("{}/", uri.path());
                let location = uri
                    .query()
                    .map_or_else(|| path.clone(), |q| format!("{path}?{q}"));
                axum::response::Redirect::permanent(&location)
            }),
        )
        .nest(&format!("{prefix}/"), routes))
}
