//! Mock OpenAI-compatible provider for ferrum-gateway demos and tests.
//!
//! Endpoints:
//! - `GET  /healthz` — `{"status":"ok"}`
//! - `POST /v1/chat/completions` — see [`FailMode`].
//!
//! The mock supports a small set of failure modes so integration tests
//! can drive provider fallback deterministically without hand-rolling
//! a TCP server. Phase 6 step 4 exercises `Ok` + `Status503`; step 5
//! adds streaming and `Timeout`.

use std::convert::Infallible;
use std::sync::Arc;
use std::time::Duration;

use axum::{
    body::{Body, Bytes},
    extract::State,
    http::{HeaderMap, StatusCode},
    response::{IntoResponse, Response},
    routing::{get, post},
    Json, Router,
};
use futures::stream::Stream;
use serde::Deserialize;
use serde_json::{json, Value};
use tokio::net::TcpListener;

/// Server-wide failure profile. Selected at startup and applied to
/// every chat-completions request.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum FailMode {
    /// Always return a normal completion (or SSE stream).
    #[default]
    Ok,
    /// Always return `503 Service Unavailable`. Drives provider fallback.
    Status503,
    /// Hold the connection open without responding so the client times out.
    Timeout,
}

impl FailMode {
    pub fn parse(s: &str) -> Result<Self, String> {
        match s {
            "ok" => Ok(Self::Ok),
            "503" => Ok(Self::Status503),
            "timeout" => Ok(Self::Timeout),
            other => Err(format!("unknown fail-mode `{other}` (try ok|503|timeout)")),
        }
    }
}

/// Logical "which mock am I" tag — used only to make the synthetic
/// completion content distinguishable in tests.
#[derive(Debug, Clone)]
pub struct MockProfile {
    pub name: String,
    pub fail_mode: FailMode,
}

impl Default for MockProfile {
    fn default() -> Self {
        Self {
            name: "mock-llm".into(),
            fail_mode: FailMode::Ok,
        }
    }
}

#[derive(Clone)]
struct AppState {
    profile: Arc<MockProfile>,
}

pub fn router(profile: MockProfile) -> Router {
    let state = AppState {
        profile: Arc::new(profile),
    };
    Router::new()
        .route("/healthz", get(healthz))
        .route("/v1/chat/completions", post(chat_completions))
        .with_state(state)
}

async fn healthz(State(state): State<AppState>) -> impl IntoResponse {
    Json(json!({
        "status": "ok",
        "service": "mock-llm",
        "profile": state.profile.name,
        "fail_mode": format!("{:?}", state.profile.fail_mode),
    }))
}

#[derive(Deserialize, Default, Debug)]
struct ChatRequest {
    #[serde(default)]
    model: Option<String>,
    #[serde(default)]
    stream: Option<bool>,
}

async fn chat_completions(
    State(state): State<AppState>,
    _headers: HeaderMap,
    body: Bytes,
) -> Response {
    let req: ChatRequest = serde_json::from_slice(&body).unwrap_or_default();
    let want_stream = req.stream.unwrap_or(false);
    let model = req.model.unwrap_or_else(|| "axon-sim".into());

    match state.profile.fail_mode {
        FailMode::Status503 => {
            let body = json!({
                "error": "upstream busy",
                "profile": state.profile.name,
            });
            (StatusCode::SERVICE_UNAVAILABLE, Json(body)).into_response()
        }
        FailMode::Timeout => {
            // Hold the connection for far longer than any sane policy
            // timeout so the executor's per-policy timeout fires.
            tokio::time::sleep(Duration::from_secs(60)).await;
            (StatusCode::OK, Json(json!({"unreachable": true}))).into_response()
        }
        FailMode::Ok => {
            if want_stream {
                streaming_response(&state.profile.name, &model)
            } else {
                non_streaming_response(&state.profile.name, &model)
            }
        }
    }
}

fn non_streaming_response(profile: &str, model: &str) -> Response {
    let body: Value = json!({
        "id": format!("cmpl-{profile}-1"),
        "object": "chat.completion",
        "created": 1_700_000_000,
        "model": model,
        "choices": [{
            "index": 0,
            "message": {
                "role": "assistant",
                "content": format!("hello from {profile}"),
            },
            "finish_reason": "stop",
        }],
        "usage": {
            "prompt_tokens": 7,
            "completion_tokens": 13,
            "total_tokens": 20,
        }
    });
    (StatusCode::OK, Json(body)).into_response()
}

/// Emit OpenAI-style SSE chunks: a few `data: { ...delta... }` events
/// followed by `data: [DONE]`. Body is `text/event-stream`.
fn streaming_response(profile: &str, model: &str) -> Response {
    let profile = profile.to_string();
    let model = model.to_string();
    let stream = async_stream::stream! {
        // Five token deltas with 60ms spacing → easy to detect time
        // separation from a raw-TCP test client.
        let words = ["hello", " from", " ", profile.as_str(), "!"];
        for (i, word) in words.iter().enumerate() {
            tokio::time::sleep(Duration::from_millis(60)).await;
            let frame = json!({
                "id": format!("cmpl-{profile}-stream"),
                "object": "chat.completion.chunk",
                "created": 1_700_000_000,
                "model": model,
                "choices": [{
                    "index": 0,
                    "delta": { "content": word },
                    "finish_reason": null,
                }],
            });
            let line = format!("data: {}\n\n", serde_json::to_string(&frame).unwrap());
            yield Ok::<Bytes, Infallible>(Bytes::from(line));
            let _ = i;
        }
        // Final stop frame.
        tokio::time::sleep(Duration::from_millis(40)).await;
        let stop = json!({
            "id": format!("cmpl-{profile}-stream"),
            "object": "chat.completion.chunk",
            "model": model,
            "choices": [{ "index": 0, "delta": {}, "finish_reason": "stop" }],
        });
        let line = format!("data: {}\n\n", serde_json::to_string(&stop).unwrap());
        yield Ok::<Bytes, Infallible>(Bytes::from(line));
        // SSE terminator.
        yield Ok::<Bytes, Infallible>(Bytes::from_static(b"data: [DONE]\n\n"));
    };
    let body = Body::from_stream(stream);
    Response::builder()
        .status(StatusCode::OK)
        .header("content-type", "text/event-stream")
        .header("cache-control", "no-cache")
        .body(body)
        .expect("static response builder")
}

/// Bind and serve the mock router on `listener`. Returns when the
/// server stops. Used by the binary entrypoint and integration tests.
pub async fn serve(listener: TcpListener, profile: MockProfile) -> std::io::Result<()> {
    let app = router(profile);
    axum::serve(listener, app).await
}

#[doc(hidden)]
pub fn _check_stream_compiles<S>(_s: S)
where
    S: Stream<Item = Result<Bytes, Infallible>>,
{
}
