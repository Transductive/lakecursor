use crate::{
    protocol::{Event, Receipt, ingestion_server::Ingestion},
    store::{Error, Store},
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
            Error::Unavailable => (StatusCode::SERVICE_UNAVAILABLE, "event log unavailable"),
        };
        (code, Json(serde_json::json!({"error":message}))).into_response()
    }
}

async fn report(State(app): State<App>, Json(event): Json<Event>) -> Result<Json<Receipt>, Error> {
    app.store.report(event).await.map(Json)
}

#[tonic::async_trait]
impl Ingestion for Store {
    async fn report(&self, req: Request<Event>) -> Result<tonic::Response<Receipt>, Status> {
        self.report(req.into_inner())
            .await
            .map(tonic::Response::new)
            .map_err(|err| match err {
                Error::Invalid(s) => Status::invalid_argument(s),
                Error::Conflict(s) => Status::already_exists(s),
                Error::Unavailable => Status::unavailable("event log unavailable"),
            })
    }
}

pub fn router(app: App) -> Router {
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
        .route("/api/v1/events", post(report).get(web::events))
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
        .route("/", get(web::page))
        .layer(DefaultBodyLimit::max(16384))
        .with_state(app)
}
