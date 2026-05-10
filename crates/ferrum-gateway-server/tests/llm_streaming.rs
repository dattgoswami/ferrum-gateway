//! Phase 6 step 5 — streaming integration + all-providers-fail.
//!
//! Boots three `mock-llm` instances:
//!   * `mock-ok-1` (Ok)        — primary for the success route.
//!   * `mock-503`  (Status503) — fails before headers, drives fallback
//!                                  and all-providers-fail.
//!   * `mock-ok-2` (Ok)        — fallback for the fallback route.
//!
//! Routes:
//!   * `POST /llm/stream`           policy primary=mock-ok-1 → success
//!   * `POST /llm/stream-fallback`  policy primary=mock-503, fallback=mock-ok-2
//!   * `POST /llm/stream-fail`      policy primary=mock-503, fallback=mock-503
//!
//! Assertions:
//!   1. Streaming pass-through delivers SSE chunks visibly time-separated.
//!   2. Pre-byte fallback delivers SSE from the fallback when the
//!      primary returns 503.
//!   3. All-providers-failed path returns `502` with
//!      `gateway_rejections_total{reason="llm_all_providers_failed"}`.

use std::io::{Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};

use ferrum_gateway_core::Config;
use ferrum_gateway_server::{admin, GatewayProxy, GatewayState};
use mock_llm::{FailMode, MockProfile};

fn pick_free_port() -> u16 {
    let l = TcpListener::bind("127.0.0.1:0").expect("bind :0");
    let port = l.local_addr().expect("local_addr").port();
    drop(l);
    port
}

fn wait_until_open(addr: SocketAddr, deadline: Instant) -> bool {
    while Instant::now() < deadline {
        if TcpStream::connect_timeout(&addr, Duration::from_millis(100)).is_ok() {
            return true;
        }
        thread::sleep(Duration::from_millis(40));
    }
    false
}

fn spawn_mock_llm(name: &str, addr: SocketAddr, fail_mode: FailMode) {
    let label = name.to_string();
    let thread_name = format!("{label}-srv");
    thread::Builder::new()
        .name(thread_name)
        .spawn(move || {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            rt.block_on(async move {
                let listener = tokio::net::TcpListener::bind(addr).await.unwrap();
                mock_llm::serve(
                    listener,
                    MockProfile {
                        name: label,
                        fail_mode,
                    },
                )
                .await
                .unwrap();
            });
        })
        .unwrap();
}

fn config_toml(
    bind: SocketAddr,
    admin_bind: SocketAddr,
    primary_ok: SocketAddr,
    primary_503: SocketAddr,
    fallback_ok: SocketAddr,
) -> String {
    format!(
        r#"
[server]
bind = "{bind}"
admin_bind = "{admin_bind}"
service_name = "ferrum-gateway-llm-stream-test"
log_format = "pretty"

[events]
in_memory_capacity = 64

[[routes]]
id = "llm-stream"
kind = "llm"
match.path_prefix = "/llm/stream-fallback"
match.methods = ["POST"]
llm_policy = "stream-fallback-policy"

[[routes]]
id = "llm-stream-fail"
kind = "llm"
match.path_prefix = "/llm/stream-fail"
match.methods = ["POST"]
llm_policy = "stream-fail-policy"

[[routes]]
id = "llm-stream-success"
kind = "llm"
match.path_prefix = "/llm/stream"
match.methods = ["POST"]
llm_policy = "stream-success-policy"

[[llm.providers]]
id = "mock-ok-1"
kind = "openai-compatible"
base_url = "http://{primary_ok}"
default_model = "axon-sim"

[[llm.providers]]
id = "mock-503"
kind = "openai-compatible"
base_url = "http://{primary_503}"
default_model = "axon-sim"

[[llm.providers]]
id = "mock-ok-2"
kind = "openai-compatible"
base_url = "http://{fallback_ok}"
default_model = "axon-sim"

[llm.policies.stream-success-policy]
primary = "mock-ok-1"
fallbacks = ["mock-503"]
timeout_ms = 8000

[llm.policies.stream-fallback-policy]
primary = "mock-503"
fallbacks = ["mock-ok-2"]
timeout_ms = 8000

[llm.policies.stream-fail-policy]
primary = "mock-503"
fallbacks = ["mock-503"]
timeout_ms = 8000
"#
    )
}

/// Issue a raw HTTP/1.1 POST and read until `Connection: close` EOF or
/// `deadline`. Returns the bytes received plus per-read wall-clock
/// offsets so a streaming test can detect time-separated arrivals.
fn raw_post_with_timings(
    addr: SocketAddr,
    path: &str,
    body: &str,
    deadline: Instant,
) -> (Vec<u8>, Vec<Duration>) {
    let mut s =
        TcpStream::connect_timeout(&addr, Duration::from_millis(500)).expect("connect to gateway");
    s.set_read_timeout(Some(Duration::from_millis(30)))
        .expect("set read_timeout");
    let req = format!(
        "POST {path} HTTP/1.1\r\nHost: {addr}\r\nContent-Type: application/json\r\n\
         Content-Length: {clen}\r\nConnection: close\r\n\r\n{body}",
        clen = body.len(),
    );
    s.write_all(req.as_bytes()).expect("write request");

    let start = Instant::now();
    let mut total = Vec::with_capacity(4096);
    let mut buf = [0u8; 4096];
    let mut timings = Vec::<Duration>::new();
    while Instant::now() < deadline {
        match s.read(&mut buf) {
            Ok(0) => break,
            Ok(n) => {
                timings.push(start.elapsed());
                total.extend_from_slice(&buf[..n]);
            }
            Err(e)
                if e.kind() == std::io::ErrorKind::WouldBlock
                    || e.kind() == std::io::ErrorKind::TimedOut =>
            {
                continue;
            }
            Err(_) => break,
        }
    }
    (total, timings)
}

fn count_separated(timings: &[Duration], gap: Duration) -> usize {
    let mut count = 0;
    let mut prev: Option<Duration> = None;
    for t in timings {
        if let Some(p) = prev {
            if t.saturating_sub(p) >= gap {
                count += 1;
            }
        }
        prev = Some(*t);
    }
    count
}

#[test]
fn phase6_llm_streaming_and_all_providers_fail() {
    // ---- 0. Reserve ports ----
    let primary_ok_port = pick_free_port();
    let primary_503_port = pick_free_port();
    let fallback_ok_port = pick_free_port();
    let bind_port = pick_free_port();
    let admin_port = pick_free_port();

    let primary_ok: SocketAddr = format!("127.0.0.1:{primary_ok_port}").parse().unwrap();
    let primary_503: SocketAddr = format!("127.0.0.1:{primary_503_port}").parse().unwrap();
    let fallback_ok: SocketAddr = format!("127.0.0.1:{fallback_ok_port}").parse().unwrap();
    let bind_addr: SocketAddr = format!("127.0.0.1:{bind_port}").parse().unwrap();
    let admin_addr: SocketAddr = format!("127.0.0.1:{admin_port}").parse().unwrap();

    // ---- 1. Spawn three mock-llms ----
    spawn_mock_llm("mock-ok-1", primary_ok, FailMode::Ok);
    spawn_mock_llm("mock-503", primary_503, FailMode::Status503);
    spawn_mock_llm("mock-ok-2", fallback_ok, FailMode::Ok);

    // ---- 2. Build state ----
    let raw = config_toml(bind_addr, admin_addr, primary_ok, primary_503, fallback_ok);
    let cfg = Config::from_toml_str(&raw).expect("test config must validate");
    let state = Arc::new(GatewayState::from_config(&cfg).expect("state"));

    // ---- 3. Admin + Pingora ----
    let _admin_handle = admin::spawn_admin(state.clone(), admin_addr).expect("spawn admin");
    let proxy_state = state.clone();
    thread::Builder::new()
        .name("pingora-llm-stream".into())
        .spawn(move || {
            let mut server = pingora_core::server::Server::new(None).unwrap();
            server.bootstrap();
            let mut svc = pingora_proxy::http_proxy_service(
                &server.configuration,
                GatewayProxy::new(proxy_state),
            );
            svc.add_tcp(&bind_addr.to_string());
            server.add_service(svc);
            server.run_forever();
        })
        .unwrap();

    let deadline = Instant::now() + Duration::from_secs(20);
    for (label, addr) in [
        ("primary-ok", primary_ok),
        ("primary-503", primary_503),
        ("fallback-ok", fallback_ok),
        ("admin", admin_addr),
        ("gateway", bind_addr),
    ] {
        assert!(
            wait_until_open(addr, deadline),
            "{label} never started on {addr}"
        );
    }

    let req_body =
        r#"{"model":"axon-sim","stream":true,"messages":[{"role":"user","content":"hi"}]}"#;

    // ---- 4. Streaming pass-through (success on primary) ----
    let stream_deadline = Instant::now() + Duration::from_secs(8);
    let (body, timings) =
        raw_post_with_timings(bind_addr, "/llm/stream", req_body, stream_deadline);
    let body_str = String::from_utf8_lossy(&body);
    assert!(
        body_str.contains("text/event-stream"),
        "expected SSE content-type in headers; got: {body_str:?}"
    );
    assert!(
        body_str.contains("x-ferrum-upstream: mock-ok-1")
            || body_str.contains("X-Ferrum-Upstream: mock-ok-1"),
        "expected x-ferrum-upstream=mock-ok-1; got: {body_str}"
    );
    assert!(
        body_str.contains("hello") && body_str.contains("mock-ok-1"),
        "expected SSE deltas containing 'hello' from mock-ok-1; got: {body_str}"
    );
    assert!(
        body_str.contains("[DONE]"),
        "expected SSE [DONE] terminator; got: {body_str}"
    );
    let separated = count_separated(&timings, Duration::from_millis(40));
    assert!(
        separated >= 2,
        "expected >=2 time-separated reads; got {separated} \
         (timings: {timings:?}, body bytes: {})",
        body.len()
    );

    // ---- 5. Streaming fallback (primary 503 → fallback OK) ----
    let stream_deadline = Instant::now() + Duration::from_secs(8);
    let (body, _timings) =
        raw_post_with_timings(bind_addr, "/llm/stream-fallback", req_body, stream_deadline);
    let body_str = String::from_utf8_lossy(&body);
    assert!(
        body_str.contains("x-ferrum-upstream: mock-ok-2")
            || body_str.contains("X-Ferrum-Upstream: mock-ok-2"),
        "expected fallback provider in upstream header; got: {body_str}"
    );
    assert!(
        body_str.contains("mock-ok-2"),
        "expected SSE deltas from mock-ok-2; got: {body_str}"
    );

    // ---- 6. All providers failed (502) ----
    let fail_deadline = Instant::now() + Duration::from_secs(4);
    let (body, _) = raw_post_with_timings(bind_addr, "/llm/stream-fail", req_body, fail_deadline);
    let body_str = String::from_utf8_lossy(&body);
    assert!(
        body_str.starts_with("HTTP/1.1 502"),
        "expected 502 response; got: {body_str}"
    );
    assert!(
        body_str.contains("all providers failed"),
        "expected 'all providers failed' in body; got: {body_str}"
    );

    // ---- 7. /metrics asserts ----
    let client = reqwest::blocking::Client::builder()
        .timeout(Duration::from_secs(2))
        .build()
        .unwrap();
    let metrics = client
        .get(format!("http://{admin_addr}/metrics"))
        .send()
        .expect("metrics req")
        .text()
        .expect("metrics body");

    assert!(
        metrics.contains(
            "gateway_llm_provider_attempts_total{outcome=\"success\",provider=\"mock-ok-1\",route=\"llm-stream-success\"} 1"
        ),
        "expected success counter for streaming primary; metrics:\n{metrics}"
    );
    assert!(
        metrics.contains(
            "gateway_llm_provider_attempts_total{outcome=\"success\",provider=\"mock-ok-2\",route=\"llm-stream\"} 1"
        ),
        "expected success counter for streaming fallback; metrics:\n{metrics}"
    );
    // Total fail route attempts both providers (mock-503 twice). The
    // fallback path also increments mock-503 once. So mock-503's
    // upstream_error count is at least 3.
    let mock503_errors = metrics
        .lines()
        .filter(|l| {
            l.starts_with("gateway_llm_provider_attempts_total{")
                && l.contains("provider=\"mock-503\"")
                && l.contains("outcome=\"upstream_error\"")
        })
        .filter_map(|l| l.split_whitespace().last())
        .filter_map(|n| n.parse::<u64>().ok())
        .sum::<u64>();
    assert!(
        mock503_errors >= 3,
        "expected mock-503 upstream_error count >= 3 across routes; got {mock503_errors}\n{metrics}"
    );
    assert!(
        metrics.contains(
            "gateway_rejections_total{reason=\"llm_all_providers_failed\",route=\"llm-stream-fail\"} 1"
        ),
        "expected llm_all_providers_failed rejection counter; metrics:\n{metrics}"
    );
}
