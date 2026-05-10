use std::net::SocketAddr;

use clap::Parser;
use tokio::net::TcpListener;
use tracing_subscriber::EnvFilter;

#[derive(Parser, Debug)]
#[command(
    name = "mock-mcp",
    about = "JSON-RPC MCP mock upstream for ferrum-gateway"
)]
struct Args {
    /// Address to bind on, e.g. 127.0.0.1:9400.
    #[arg(long, default_value = "127.0.0.1:9400")]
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
    tracing::info!(bind = %args.bind, "mock-mcp listening");
    mock_mcp::serve(listener).await?;
    Ok(())
}
