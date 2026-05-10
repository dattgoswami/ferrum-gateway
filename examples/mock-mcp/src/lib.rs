//! Mock MCP upstream for ferrum-gateway demos + integration tests.
//!
//! Endpoints:
//!
//! * `POST /mcp` — accepts a JSON-RPC 2.0 request. For `tools/call`
//!   returns `{ "result": { "content": [{"type":"text","text":"ok"}],
//!   "isError": false }, ... }`. For `tools/list` returns a static
//!   tools manifest. Records every received request in a process-local
//!   ring so tests can assert what reached the upstream.
//! * `GET  /healthz`
//! * `GET  /_test/seen`  — JSON array of received requests.
//! * `GET  /_test/count` — `{"count":N}`.
//! * `GET  /_test/clear` — empties the recorder.

use std::sync::Arc;

use axum::{
    extract::{Json, State},
    http::StatusCode,
    routing::{get, post},
    Router,
};
use parking_lot::Mutex;
use serde::Serialize;
use serde_json::{json, Value};

#[derive(Debug, Default)]
pub struct AppState {
    pub recorder: Mutex<Vec<Value>>,
}

impl AppState {
    pub fn new() -> Arc<Self> {
        Arc::new(Self::default())
    }
}

#[derive(Debug, Serialize)]
pub struct CountReply {
    pub count: usize,
}

pub fn router(state: Arc<AppState>) -> Router {
    Router::new()
        .route("/healthz", get(healthz))
        .route("/mcp", post(handle_mcp))
        .route("/_test/seen", get(seen))
        .route("/_test/count", get(count))
        .route("/_test/clear", get(clear))
        .with_state(state)
}

async fn healthz() -> Json<Value> {
    Json(json!({ "status": "ok", "service": "mock-mcp" }))
}

async fn handle_mcp(
    State(s): State<Arc<AppState>>,
    Json(body): Json<Value>,
) -> Result<Json<Value>, StatusCode> {
    {
        let mut g = s.recorder.lock();
        g.push(body.clone());
    }

    let id = body.get("id").cloned().unwrap_or(Value::Null);
    let method = body
        .get("method")
        .and_then(|v| v.as_str())
        .unwrap_or("")
        .to_string();

    let result = match method.as_str() {
        "tools/call" => {
            let name = body
                .pointer("/params/name")
                .and_then(|v| v.as_str())
                .unwrap_or("");
            json!({
                "content": [{"type":"text","text": format!("ok: {name}")}],
                "isError": false
            })
        }
        "tools/list" => json!({
            "tools": [
                { "name": "coding/read_file", "description": "Read a file" },
                { "name": "coding/write_file", "description": "Write a file" }
            ]
        }),
        _ => json!({ "ok": true, "method": method }),
    };

    Ok(Json(json!({
        "jsonrpc": "2.0",
        "id": id,
        "result": result,
    })))
}

async fn seen(State(s): State<Arc<AppState>>) -> Json<Vec<Value>> {
    Json(s.recorder.lock().clone())
}

async fn count(State(s): State<Arc<AppState>>) -> Json<CountReply> {
    Json(CountReply {
        count: s.recorder.lock().len(),
    })
}

async fn clear(State(s): State<Arc<AppState>>) -> StatusCode {
    s.recorder.lock().clear();
    StatusCode::NO_CONTENT
}

/// Bind and serve the mock router on `listener`. Returns when the
/// server stops. Used by the binary entrypoint and integration tests.
pub async fn serve(listener: tokio::net::TcpListener) -> std::io::Result<()> {
    let state = AppState::new();
    let app = router(state);
    axum::serve(listener, app).await
}
