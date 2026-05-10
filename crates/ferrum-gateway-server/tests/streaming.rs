//! Phase 4 — streaming integration test.
//!
//! Boots `mock-upstream` (axum), the gateway admin plane (axum), and the
//! gateway data plane (Pingora). Drives the gateway with a *raw* TCP
//! socket so we can observe the response body arriving in time-separated
//! chunks rather than as a coalesced buffer.
//!
//! Two routes are exercised:
//!   * `/sse`     — `text/event-stream` from `mock-upstream::sse`.
//!   * `/chunked` — `text/plain` chunked transfer-encoding.
//!
//! Both routes are configured with `streaming = true`. The test asserts:
//!   * The full sequence of upstream chunks is observed downstream.
//!   * The reads are spread out across multiple wall-clock buckets,
//!     proving Pingora forwards each chunk as it arrives instead of
//!     buffering the whole response.
//!   * `/metrics` records the streaming request with route id and the
//!     final 200 status (proving Phase 3 metrics still work for
//!     streaming routes).

use std::io::{Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};

use ferrum_gateway_core::Config;
use ferrum_gateway_server::{admin, GatewayProxy, GatewayState};

fn pick_free_port() -> u16 {
    let l = TcpListener::bind("127.0.0.1:0").expect("bind :0");
    let port = l.local_addr().expect("local_addr").port();
    drop(l);
    port
}

fn config_toml(bind: SocketAddr, admin_bind: SocketAddr, mock_addr: SocketAddr) -> String {
    format!(
        r#"
[server]
bind = "{bind}"
admin_bind = "{admin_bind}"
service_name = "ferrum-gateway-streaming-test"
log_format = "pretty"

[[routes]]
id = "stream-sse"
match.path_prefix = "/sse"
match.methods = ["GET"]
upstreams = ["http://{mock_addr}"]
streaming = true
timeout_ms = 60000

[[routes]]
id = "stream-chunked"
match.path_prefix = "/chunked"
match.methods = ["GET"]
upstreams = ["http://{mock_addr}"]
streaming = true
timeout_ms = 60000
"#
    )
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

/// Issue a raw HTTP/1.1 GET to `addr` and read until the connection
/// closes or `deadline` passes. Returns:
///   * the full received bytes
///   * a list of wall-clock offsets (from request send) at which a read
///     of >0 bytes returned. The number of *time-separated* reads is
///     what proves streaming.
fn raw_get_with_timings(
    addr: SocketAddr,
    path: &str,
    deadline: Instant,
) -> (Vec<u8>, Vec<Duration>) {
    let mut s =
        TcpStream::connect_timeout(&addr, Duration::from_millis(500)).expect("connect to gateway");
    s.set_read_timeout(Some(Duration::from_millis(30)))
        .expect("set read_timeout");
    // Connection: close so the server signals EOS by closing the socket
    // once the last chunk is sent.
    let req =
        format!("GET {path} HTTP/1.1\r\nHost: {addr}\r\nAccept: */*\r\nConnection: close\r\n\r\n",);
    s.write_all(req.as_bytes()).expect("write request");

    let start = Instant::now();
    let mut total = Vec::with_capacity(4096);
    let mut buf = [0u8; 4096];
    let mut timings = Vec::<Duration>::new();
    while Instant::now() < deadline {
        match s.read(&mut buf) {
            Ok(0) => break, // EOF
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
fn streams_sse_and_chunked_through_gateway() {
    // Reserve three ports.
    let mock_port = pick_free_port();
    let bind_port = pick_free_port();
    let admin_port = pick_free_port();
    let mock_addr: SocketAddr = format!("127.0.0.1:{mock_port}").parse().unwrap();
    let bind_addr: SocketAddr = format!("127.0.0.1:{bind_port}").parse().unwrap();
    let admin_addr: SocketAddr = format!("127.0.0.1:{admin_port}").parse().unwrap();

    // ---- 1. mock upstream on its own thread+runtime ----
    thread::Builder::new()
        .name("mock-upstream-streaming".into())
        .spawn(move || {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            rt.block_on(async move {
                let listener = tokio::net::TcpListener::bind(mock_addr).await.unwrap();
                mock_upstream::serve(listener).await.unwrap();
            });
        })
        .unwrap();

    // ---- 2. parse the test config and build state ----
    let raw = config_toml(bind_addr, admin_addr, mock_addr);
    let cfg = Config::from_toml_str(&raw).expect("test config must validate");
    let state = Arc::new(GatewayState::from_config(&cfg).expect("state"));

    // ---- 3. admin axum on its own thread+runtime ----
    let _admin_handle = admin::spawn_admin(state.clone(), admin_addr).expect("spawn admin");

    // ---- 4. Pingora data plane on its own OS thread (run_forever blocks) ----
    let proxy_state = state.clone();
    thread::Builder::new()
        .name("pingora-streaming".into())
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
    assert!(
        wait_until_open(mock_addr, deadline),
        "mock upstream never started"
    );
    assert!(
        wait_until_open(admin_addr, deadline),
        "admin plane never started"
    );
    assert!(
        wait_until_open(bind_addr, deadline),
        "gateway never started"
    );

    // ---- 5. /chunked: 5 chunks at 80 ms intervals ----
    // Total wall-clock budget: 5 * 80ms + slack.
    let chunked_deadline = Instant::now() + Duration::from_secs(8);
    let (body, timings) = raw_get_with_timings(
        bind_addr,
        "/chunked?count=5&interval_ms=80",
        chunked_deadline,
    );
    let body_str = String::from_utf8_lossy(&body);
    // All five chunk markers must be present in the proxied body.
    for i in 0..5 {
        assert!(
            body_str.contains(&format!("chunk-{i}")),
            "expected chunk-{i} in body, got: {body_str:?}"
        );
    }
    // Streaming proof: at least three reads separated by >= 40 ms.
    // (5 chunks × 80 ms intervals → ~4 inter-chunk gaps observable.)
    let separated = count_separated(&timings, Duration::from_millis(40));
    assert!(
        separated >= 2,
        "expected >=2 time-separated reads; got {separated} \
         (timings: {timings:?}, body bytes: {})",
        body.len()
    );

    // ---- 6. /sse: same shape, but text/event-stream ----
    let sse_deadline = Instant::now() + Duration::from_secs(8);
    let (sse_body, sse_timings) =
        raw_get_with_timings(bind_addr, "/sse?count=4&interval_ms=80", sse_deadline);
    let sse_str = String::from_utf8_lossy(&sse_body);
    assert!(
        sse_str.contains("text/event-stream"),
        "expected SSE content-type in headers, got: {sse_str:?}"
    );
    for i in 0..4 {
        assert!(
            sse_str.contains(&format!("data: chunk-{i}")),
            "expected SSE event chunk-{i}, got: {sse_str:?}"
        );
    }
    let sse_separated = count_separated(&sse_timings, Duration::from_millis(40));
    assert!(
        sse_separated >= 2,
        "expected >=2 time-separated SSE reads; got {sse_separated} \
         (timings: {sse_timings:?}, body bytes: {})",
        sse_body.len()
    );

    // ---- 7. /metrics still records the streaming requests ----
    let client = reqwest::blocking::Client::builder()
        .timeout(Duration::from_secs(2))
        .build()
        .unwrap();
    let metrics_url = format!("http://{admin_addr}/metrics");
    let metrics = client
        .get(&metrics_url)
        .send()
        .expect("metrics req")
        .text()
        .expect("metrics body");
    assert!(
        metrics.contains("gateway_requests_total"),
        "metrics body missing requests_total: {metrics}"
    );
    assert!(
        metrics.contains("route=\"stream-chunked\"") || metrics.contains("route=\"stream-sse\""),
        "expected streaming route label in metrics, got: {metrics}"
    );
    assert!(
        metrics.contains("status=\"200\""),
        "expected 200 status in metrics, got: {metrics}"
    );
}
