use clap::Parser;
use lakewatch::{
    demo,
    protocol::ingestion_server::IngestionServer,
    server::{App, router},
    store::Store,
};
use std::net::SocketAddr;
use tokio::net::TcpListener;
use tokio_stream::wrappers::TcpListenerStream;
use tonic::transport::Server;

#[derive(Parser)]
#[command(version, about)]
struct Options {
    #[arg(long, env = "LAKEWATCH_HTTP", default_value = "127.0.0.1:7878")]
    http: SocketAddr,
    #[arg(long, env = "LAKEWATCH_GRPC", default_value = "127.0.0.1:50051")]
    grpc: SocketAddr,
    #[arg(
        long,
        env = "LAKEWATCH_DATABASE_URL",
        hide_env_values = true,
        default_value = "sqlite://lakewatch.db?mode=rwc"
    )]
    database_url: String,
    /// Run simulated activity in an isolated, temporary SQLite database.
    #[arg(long)]
    demo: bool,
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let opts = Options::parse();
    let http = TcpListener::bind(opts.http).await?;
    let grpc = TcpListener::bind(opts.grpc).await?;
    let store = Store::open(if opts.demo {
        "sqlite::memory:"
    } else {
        &opts.database_url
    })
    .await?;
    if opts.demo {
        demo::start(store.clone()).await?;
    }
    let app = App {
        store: store.clone(),
        demo: opts.demo,
        grpc_port: grpc.local_addr()?.port(),
    };
    println!(
        "Lakewatch{} | http://{} | gRPC {}",
        if opts.demo { " (demo)" } else { "" },
        http.local_addr()?,
        grpc.local_addr()?
    );
    tokio::select! {
        result=axum::serve(http,router(app))=>result?,
        result=Server::builder().add_service(IngestionServer::new(store).max_decoding_message_size(16384)).serve_with_incoming(TcpListenerStream::new(grpc))=>result?,
        _=tokio::signal::ctrl_c()=>{},
    }
    Ok(())
}
