use crate::{
    protocol::{Event, Receipt, ingestion_server::Ingestion},
    store::{Action, Error, Store},
    web,
};
use axum::{
    Json, Router,
    extract::{DefaultBodyLimit, State},
    http::StatusCode,
    response::{IntoResponse, Response},
    routing::{get, post},
};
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

async fn report(State(app): State<App>, Json(event): Json<Event>) -> Result<Json<Receipt>, Error> {
    app.store.report(event).await.map(Json)
}

#[tonic::async_trait]
impl Ingestion for Store {
    async fn report(&self, req: Request<Event>) -> Result<tonic::Response<Receipt>, Status> {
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
            })
    }
}

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct DatasetView {
    dataset: String,
}

pub const DEFAULT_MAX_REPORT_BYTES: u32 = 1_048_576;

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
        .layer(DefaultBodyLimit::max(16 * 1024))
        .route(
            "/api/v1/events",
            post(report)
                .get(web::events)
                .layer(DefaultBodyLimit::max(max_report_bytes)),
        )
        .route("/api/v1/overview", get(web::overview))
        .route("/api/v1/lineage", get(crate::lineage::get))
        .route(
            "/lineage.js",
            get(async || {
                (
                    [("content-type", "text/javascript")],
                    include_str!("../static/lineage.js"),
                )
            }),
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
            "/lakewatch.proto",
            get(async || include_str!("../proto/lakewatch.proto")),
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
        "LAKEWATCH_BASE_PATH must be an absolute URL path with literal segments"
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
