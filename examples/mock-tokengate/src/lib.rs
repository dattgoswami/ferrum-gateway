//! Local mock of tokengate's `/v1/events` endpoint.
//!
//! Used by integration tests + the developer demo. Records every
//! accepted event in a process-local Mutex<Vec<...>> so tests can
//! assert "the gateway shipped a usage event for request_id X".
//!
//! Endpoints:
//!
//! * `POST /v1/events` — accepts the tokengate `{events:[...]}` body.
//!   Returns `{"accepted":N}`. Honors `--fail-mode` for resilience tests.
//! * `GET /_test/seen` — lists all received events as a JSON array.
//! * `GET /_test/count` — `{"count":N}`.
//! * `GET /_test/clear` — empties the recorder.
//! * `GET /healthz` — `{"status":"ok"}`.

use std::sync::Arc;
use std::time::Duration;

use axum::{
    extract::{Json, State},
    http::StatusCode,
    routing::{get, post},
    Router,
};
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum FailMode {
    /// Always accept and record.
    #[default]
    Ok,
    /// Always return 500.
    Err500,
    /// Sleep > the test's HTTP timeout, never reply.
    Timeout,
}

impl FailMode {
    pub fn parse(s: &str) -> Option<Self> {
        match s {
            "ok" => Some(Self::Ok),
            "500" | "err500" => Some(Self::Err500),
            "timeout" => Some(Self::Timeout),
            _ => None,
        }
    }
}

/// One usage event as received from the gateway. Mirrors the wire
/// shape; we keep a `serde_json::Value` for forward compatibility so
/// new fields don't break the recorder.
#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(transparent)]
pub struct RecordedEvent(pub serde_json::Value);

#[derive(Debug, Deserialize)]
pub struct EventsBody {
    pub events: Vec<serde_json::Value>,
}

#[derive(Debug, Serialize)]
pub struct AcceptedReply {
    pub accepted: usize,
}

#[derive(Debug, Serialize)]
pub struct CountReply {
    pub count: usize,
}

#[derive(Debug, Default)]
pub struct AppState {
    pub recorder: Mutex<Vec<RecordedEvent>>,
    pub fail_mode: Mutex<FailMode>,
}

impl AppState {
    pub fn new(fail_mode: FailMode) -> Arc<Self> {
        Arc::new(Self {
            recorder: Mutex::new(Vec::new()),
            fail_mode: Mutex::new(fail_mode),
        })
    }
}

pub fn router(state: Arc<AppState>) -> Router {
    Router::new()
        .route("/healthz", get(healthz))
        .route("/v1/events", post(post_events))
        .route("/_test/seen", get(seen))
        .route("/_test/count", get(count))
        .route("/_test/clear", get(clear))
        .with_state(state)
}

async fn healthz() -> Json<serde_json::Value> {
    Json(serde_json::json!({"status": "ok", "service": "mock-tokengate"}))
}

async fn post_events(
    State(s): State<Arc<AppState>>,
    Json(body): Json<EventsBody>,
) -> Result<Json<AcceptedReply>, StatusCode> {
    let mode = *s.fail_mode.lock();
    match mode {
        FailMode::Ok => {
            let mut g = s.recorder.lock();
            for e in &body.events {
                g.push(RecordedEvent(e.clone()));
            }
            Ok(Json(AcceptedReply {
                accepted: body.events.len(),
            }))
        }
        FailMode::Err500 => Err(StatusCode::INTERNAL_SERVER_ERROR),
        FailMode::Timeout => {
            // Hold the connection open well past the gateway's
            // configured request_timeout_ms.
            tokio::time::sleep(Duration::from_secs(60)).await;
            Err(StatusCode::REQUEST_TIMEOUT)
        }
    }
}

async fn seen(State(s): State<Arc<AppState>>) -> Json<Vec<RecordedEvent>> {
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
