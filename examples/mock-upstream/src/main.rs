use std::net::SocketAddr;

use clap::Parser;
use tokio::net::TcpListener;
use tracing_subscriber::EnvFilter;

#[derive(Parser, Debug)]
#[command(
    name = "mock-upstream",
    about = "Local axum echo server for ferrum-gateway"
)]
struct Args {
    /// Address to bind on, e.g. 127.0.0.1:9090.
    #[arg(long, default_value = "127.0.0.1:9090")]
    bind: SocketAddr,
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")),
        )
        .init();

    let args = Args::parse();
    let listener = TcpListener::bind(args.bind).await?;
    tracing::info!(bind = %args.bind, "mock-upstream listening");
    mock_upstream::serve(listener).await?;
    Ok(())
}
