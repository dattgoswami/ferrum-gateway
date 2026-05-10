//! Mock upstream service for ferrum-gateway demos and integration tests.
//!
//! Exposes a small axum router with:
//! - `GET  /healthz` — returns `{"status":"ok"}`
//! - `GET  /api/echo` — returns `{path, method, headers, query}`
//! - `POST /api/echo` — echoes the request body verbatim
//! - `GET  /api/slow?ms=N` — sleeps then returns 200 (Phase 5 hook)
//! - `GET  /sse?count=N&interval_ms=M` — emits `N` SSE `data:` events
//!   with `M` ms spacing. Used by Phase 4 streaming tests.
//! - `GET  /chunked?count=N&interval_ms=M` — emits `N` plain
//!   `text/plain` chunks with `M` ms spacing using HTTP/1.1 chunked
//!   transfer encoding. Each chunk is one line: `chunk-<i>\n`.

use std::collections::BTreeMap;
use std::convert::Infallible;
use std::time::Duration;

use axum::{
    body::{Body, Bytes},
    extract::Query,
    http::{HeaderMap, Method, StatusCode, Uri},
    response::{
        sse::{Event, KeepAlive, Sse},
        IntoResponse, Response,
    },
    routing::get,
    Json, Router,
};
use futures::stream::Stream;
use serde::Deserialize;
use serde_json::json;
use tokio::net::TcpListener;

pub fn router() -> Router {
    Router::new()
        .route("/healthz", get(healthz))
        .route("/api/echo", get(echo_get).post(echo_post))
        .route("/api/slow", get(slow))
        .route("/sse", get(sse))
        .route("/chunked", get(chunked))
}

async fn healthz() -> impl IntoResponse {
    Json(json!({ "status": "ok", "service": "mock-upstream" }))
}

async fn echo_get(
    method: Method,
    uri: Uri,
    headers: HeaderMap,
    Query(q): Query<BTreeMap<String, String>>,
) -> impl IntoResponse {
    let header_map: BTreeMap<String, String> = headers
        .iter()
        .filter_map(|(k, v)| {
            v.to_str()
                .ok()
                .map(|s| (k.as_str().to_string(), s.to_string()))
        })
        .collect();
    Json(json!({
        "method": method.as_str(),
        "path": uri.path(),
        "query": q,
        "headers": header_map,
    }))
}

async fn echo_post(method: Method, uri: Uri, headers: HeaderMap, body: Bytes) -> impl IntoResponse {
    let header_map: BTreeMap<String, String> = headers
        .iter()
        .filter_map(|(k, v)| {
            v.to_str()
                .ok()
                .map(|s| (k.as_str().to_string(), s.to_string()))
        })
        .collect();
    let body_str = String::from_utf8_lossy(&body).to_string();
    (
        StatusCode::OK,
        Json(json!({
            "method": method.as_str(),
            "path": uri.path(),
            "headers": header_map,
            "body": body_str,
        })),
    )
}

#[derive(Deserialize)]
struct SlowQuery {
    #[serde(default)]
    ms: Option<u64>,
}

async fn slow(Query(SlowQuery { ms }): Query<SlowQuery>) -> impl IntoResponse {
    let dur = Duration::from_millis(ms.unwrap_or(0));
    if !dur.is_zero() {
        tokio::time::sleep(dur).await;
    }
    (StatusCode::OK, Json(json!({ "slept_ms": ms.unwrap_or(0) })))
}

#[derive(Deserialize)]
struct StreamQuery {
    #[serde(default)]
    count: Option<u32>,
    #[serde(default)]
    interval_ms: Option<u64>,
}

fn stream_params(q: &StreamQuery) -> (u32, Duration) {
    let count = q.count.unwrap_or(5).min(1024);
    let interval = Duration::from_millis(q.interval_ms.unwrap_or(50).min(10_000));
    (count, interval)
}

/// SSE endpoint. Emits `count` events, each `data: chunk-<i>`, spaced
/// by `interval_ms`. The keep-alive is intentionally short for tests.
async fn sse(Query(q): Query<StreamQuery>) -> Sse<impl Stream<Item = Result<Event, Infallible>>> {
    let (count, interval) = stream_params(&q);
    let stream = async_stream::stream! {
        for i in 0..count {
            tokio::time::sleep(interval).await;
            yield Ok(Event::default().data(format!("chunk-{i}")));
        }
    };
    Sse::new(stream).keep_alive(KeepAlive::new().interval(Duration::from_secs(15)))
}

/// Plain chunked transfer-encoding endpoint. Emits `count` lines, each
/// `chunk-<i>\n`, spaced by `interval_ms`. Returned as a streaming
/// `Body` so axum/hyper write each chunk as it is produced — exactly
/// the path SSE rides on, but without the `text/event-stream` framing.
async fn chunked(Query(q): Query<StreamQuery>) -> Response {
    let (count, interval) = stream_params(&q);
    let stream = async_stream::stream! {
        for i in 0..count {
            tokio::time::sleep(interval).await;
            let line = format!("chunk-{i}\n");
            yield Ok::<Bytes, Infallible>(Bytes::from(line));
        }
    };
    let body = Body::from_stream(stream);
    Response::builder()
        .status(StatusCode::OK)
        .header("content-type", "text/plain; charset=utf-8")
        .body(body)
        .expect("static response builder")
}

/// Bind and serve the mock router on `listener`. Returns when the server
/// stops. Used by the binary entrypoint and by integration tests.
pub async fn serve(listener: TcpListener) -> std::io::Result<()> {
    let app = router();
    axum::serve(listener, app).await
}
