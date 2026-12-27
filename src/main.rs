use clap::Parser;
use lakecursor::{
    demo,
    protocol::ingestion_server::IngestionServer,
    server::{App, DEFAULT_MAX_REPORT_BYTES, router_with_limit},
    store::Store,
};
use std::net::SocketAddr;
use tokio::net::TcpListener;
use tokio_stream::wrappers::TcpListenerStream;
use tonic::transport::Server;

#[derive(Parser)]
#[command(version, about)]
struct Options {
    #[arg(long, env = "LAKECURSOR_HTTP", default_value = "127.0.0.1:7878")]
    http: SocketAddr,
    /// HTTP mount point when the reverse proxy forwards the full path.
    #[arg(long, env = "LAKECURSOR_BASE_PATH", default_value = "/")]
    base_path: String,
    #[arg(long, env = "LAKECURSOR_GRPC", default_value = "127.0.0.1:50051")]
    grpc: SocketAddr,
    /// Maximum bytes per Protobuf message or HTTP JSON report.
    #[arg(long, env="LAKECURSOR_MAX_REPORT_BYTES", default_value_t=DEFAULT_MAX_REPORT_BYTES, value_parser=clap::value_parser!(u32).range(1..))]
    max_report_bytes: u32,
    /// Use memory (Arrow + DataFusion), or pass a PostgreSQL or SQLite URL for persistence.
    #[arg(
        long,
        env = "LAKECURSOR_DATABASE_URL",
        hide_env_values = true,
        default_value = "memory"
    )]
    database_url: String,
    /// OTLP/gRPC metrics collector. Export is disabled until configured.
    #[arg(
        long,
        env = "OTEL_EXPORTER_OTLP_METRICS_ENDPOINT",
        hide_env_values = true
    )]
    otlp_endpoint: Option<String>,
    #[arg(long, env = "OTEL_METRIC_EXPORT_INTERVAL", default_value_t = 60000)]
    export_interval_ms: u64,
    /// Also export durable lag for readers that have reported a checkpoint.
    #[arg(
        long,
        env = "LAKECURSOR_OTEL_CHECKPOINT_LAG",
        default_value_t = true,
        action = clap::ArgAction::Set
    )]
    otel_checkpoint_lag: bool,
    #[arg(long, env = "LAKECURSOR_RETENTION_DAYS", default_value_t = 7)]
    retention_days: u32,
    #[arg(long, env = "LAKECURSOR_RETENTION_RULES", default_value = "{}")]
    retention_rules: String,
    /// Capacity priority. UI_BEHAVIOR tracks deliberate dataset views.
    #[arg(
        long,
        env = "LAKECURSOR_EVICTION_POLICY",
        value_enum,
        ignore_case = true,
        default_value = "OLDEST_FIRST"
    )]
    eviction_policy: lakecursor::retention::EvictionPolicy,
    /// Maximum retained storage in decimal MB.
    #[arg(long, env="LAKECURSOR_STORAGE_BUDGET_MB", default_value_t=50, value_parser=clap::value_parser!(u32).range(1..))]
    storage_budget_mb: u32,
    /// Run simulated activity in an isolated Arrow store.
    #[arg(long)]
    demo: bool,
}

async fn shutdown_signal() -> anyhow::Result<()> {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{SignalKind, signal};
        let mut terminate = signal(SignalKind::terminate())?;
        tokio::select! {
            result = tokio::signal::ctrl_c() => result?,
            _ = terminate.recv() => {},
        }
    }
    #[cfg(not(unix))]
    tokio::signal::ctrl_c().await?;
    Ok(())
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let opts = Options::parse();
    let auth = lakecursor::auth::BasicAuth::from_env()?;
    let http = TcpListener::bind(opts.http).await?;
    let grpc = TcpListener::bind(opts.grpc).await?;
    let mut retention =
        lakecursor::retention::Policy::new(opts.retention_days, &opts.retention_rules)?;
    retention.budget_mb = opts.storage_budget_mb;
    retention.eviction_policy = opts.eviction_policy;
    let store = Store::open_with_policy(
        if opts.demo {
            "memory"
        } else {
            &opts.database_url
        },
        retention,
    )
    .await?;
    if opts.demo || opts.database_url == "memory" {
        println!(
            "Arrow + DataFusion | {} MB report budget | volatile, cleared on restart",
            opts.storage_budget_mb
        );
    }
    if opts.demo {
        demo::start(store.clone()).await?;
    }
    #[cfg(feature = "kafka")]
    let kafka = if opts.demo {
        None
    } else {
        lakecursor::kafka::start_from_env(store.clone())?
    };
    #[cfg(not(feature = "kafka"))]
    anyhow::ensure!(
        opts.demo
            || std::env::var("LAKECURSOR_KAFKA_BOOTSTRAP_SERVERS")
                .unwrap_or_default()
                .trim()
                .is_empty(),
        "this build does not include Kafka integration"
    );
    if let Some(endpoint) = opts.otlp_endpoint.filter(|s| !s.is_empty()) {
        lakecursor::telemetry::start_with_options(
            store.clone(),
            endpoint,
            opts.export_interval_ms,
            opts.otel_checkpoint_lag,
        )?;
    }
    let app = App {
        store: store.clone(),
        demo: opts.demo,
        grpc_port: grpc.local_addr()?.port(),
    };
    println!(
        "Lakecursor{} | http://{} | gRPC {}",
        if opts.demo { " (demo)" } else { "" },
        http.local_addr()?,
        grpc.local_addr()?
    );
    let max_bytes = opts.max_report_bytes as usize;
    println!("Maximum report size | {max_bytes} bytes");
    let routes = auth.clone().protect(lakecursor::server::mount(
        router_with_limit(app, max_bytes),
        &opts.base_path,
    )?);
    let service = tonic::service::interceptor::InterceptedService::new(
        IngestionServer::new(store.clone()).max_decoding_message_size(max_bytes),
        auth,
    );
    tokio::select! {
        result=axum::serve(http,routes)=>result?,
        result=Server::builder().add_service(service).serve_with_incoming(TcpListenerStream::new(grpc))=>result?,
        result=shutdown_signal()=>result?,
    }
    #[cfg(feature = "kafka")]
    if let Some(task) = kafka {
        task.abort();
        let _ = task.await;
    }
    if store.available() {
        store
            .shutdown()
            .await
            .map_err(|error| anyhow::anyhow!("storage shutdown failed: {error:?}"))?;
    }
    Ok(())
}
