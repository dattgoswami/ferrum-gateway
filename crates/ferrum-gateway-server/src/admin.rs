//! Admin / control plane: tiny axum service bound to `admin_bind`.
//!
//! Phase 2 endpoints:
//! - `GET /healthz` → 200 `{"status":"ok"}`
//! - `GET /readyz`  → 200 `{"status":"ready"}`
//!
//! Phase 3 endpoint:
//! - `GET /metrics` → 200 Prometheus text exposition format.
//!
//! The admin service runs in its own dedicated OS thread with its own
//! tokio runtime so it can coexist with Pingora's runtime, which owns
//! the calling thread once `Server::run_forever` is invoked.

use std::net::SocketAddr;
use std::sync::Arc;
use std::thread::JoinHandle;

use axum::extract::State;
use axum::http::header;
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use axum::{Json, Router as AxumRouter};
use serde_json::{json, Value};

use ferrum_gateway_core::GatewayEvent;

use crate::state::GatewayState;

/// Snapshot of the in-memory audit ring buffer. Cheap to call from
/// admin endpoints + tests.
pub fn events_snapshot(state: &GatewayState) -> Vec<GatewayEvent> {
    state.events_buffer.snapshot()
}

/// Spawn the admin axum service. Returns the join handle for its OS
/// thread; the runtime is owned by that thread.
pub fn spawn_admin(state: Arc<GatewayState>, bind: SocketAddr) -> std::io::Result<JoinHandle<()>> {
    std::thread::Builder::new()
        .name("ferrum-admin".into())
        .spawn(move || {
            let rt = match tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
            {
                Ok(rt) => rt,
                Err(e) => {
                    eprintln!("ferrum-gateway: failed to build admin runtime: {e}");
                    return;
                }
            };
            rt.block_on(async move {
                if let Err(e) = serve(state, bind).await {
                    eprintln!("ferrum-gateway: admin service error: {e}");
                }
            });
        })
}

async fn serve(state: Arc<GatewayState>, bind: SocketAddr) -> std::io::Result<()> {
    let app = AxumRouter::new()
        .route("/healthz", get(healthz))
        .route("/readyz", get(readyz))
        .route("/metrics", get(metrics))
        .with_state(state);
    let listener = tokio::net::TcpListener::bind(bind).await?;
    tracing::info!(target: "ferrum_gateway::admin", bind = %bind, "admin listening");
    axum::serve(listener, app).await?;
    Ok(())
}

async fn healthz(State(state): State<Arc<GatewayState>>) -> Json<Value> {
    Json(json!({
        "status": "ok",
        "service": state.service_name,
        "uptime_ms": state.started_at.elapsed().as_millis() as u64,
    }))
}

async fn readyz(State(_state): State<Arc<GatewayState>>) -> Json<Value> {
    Json(json!({ "status": "ready" }))
}

async fn metrics(State(state): State<Arc<GatewayState>>) -> Response {
    let body = state.metrics.render_text();
    ([(header::CONTENT_TYPE, "text/plain; version=0.0.4")], body).into_response()
}
