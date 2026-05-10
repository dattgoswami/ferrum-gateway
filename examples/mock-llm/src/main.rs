use std::net::SocketAddr;

use clap::Parser;
use mock_llm::{FailMode, MockProfile};
use tokio::net::TcpListener;
use tracing_subscriber::EnvFilter;

#[derive(Parser, Debug)]
#[command(
    name = "mock-llm",
    about = "OpenAI-compatible mock provider for ferrum-gateway"
)]
struct Args {
    /// Address to bind on, e.g. 127.0.0.1:9201.
    #[arg(long, default_value = "127.0.0.1:9201")]
    bind: SocketAddr,

    /// Failure profile: `ok`, `503`, or `timeout`.
    #[arg(long, default_value = "ok")]
    fail_mode: String,

    /// Friendly name used in synthetic completion content (so demos
    /// can tell which mock answered).
    #[arg(long, default_value = "mock-llm")]
    profile: String,
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")),
        )
        .init();

    let args = Args::parse();
    let fail_mode = FailMode::parse(&args.fail_mode)?;
    let profile = MockProfile {
        name: args.profile,
        fail_mode,
    };
    let listener = TcpListener::bind(args.bind).await?;
    tracing::info!(bind = %args.bind, profile = %profile.name, fail_mode = ?profile.fail_mode, "mock-llm listening");
    mock_llm::serve(listener, profile).await?;
    Ok(())
}
