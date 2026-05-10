use std::net::SocketAddr;

use clap::Parser;
use mock_tokengate::{router, AppState, FailMode};
use tokio::net::TcpListener;
use tracing_subscriber::EnvFilter;

#[derive(Parser, Debug)]
#[command(
    name = "mock-tokengate",
    about = "Local tokengate-compatible mock for ferrum-gateway demos and tests"
)]
struct Args {
    /// Address to bind on.
    #[arg(long, default_value = "127.0.0.1:9300")]
    bind: SocketAddr,

    /// Failure profile: `ok`, `500`, or `timeout`.
    #[arg(long, default_value = "ok")]
    fail_mode: String,
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")),
        )
        .init();

    let args = Args::parse();
    let fail_mode = FailMode::parse(&args.fail_mode).ok_or_else(|| {
        format!(
            "invalid --fail-mode {:?}: expected ok | 500 | timeout",
            args.fail_mode
        )
    })?;
    let state = AppState::new(fail_mode);
    let app = router(state);
    let listener = TcpListener::bind(args.bind).await?;
    tracing::info!(bind = %args.bind, fail_mode = ?fail_mode, "mock-tokengate listening");
    axum::serve(listener, app).await?;
    Ok(())
}
