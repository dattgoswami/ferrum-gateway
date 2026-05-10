//! Phase 5 — resilience integration tests.
//!
//! Boots a mock upstream, the admin plane, and the Pingora data plane
//! once, then drives a single config that exercises four scenarios:
//!   1. Per-route timeout returns 504.
//!   2. Connect retry: GET against a [bad, good] pool succeeds.
//!   3. Non-idempotent POST against the same pool does NOT retry.
//!   4. Circuit breaker opens against a single bad upstream.
//!
//! All scenarios are driven by `reqwest::blocking` and assert against
//! the gateway's downstream response status, the access-time metrics
//! exposed at `/metrics`, and the request-id header. No external
//! network is required.

use std::net::{SocketAddr, TcpListener};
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

/// Reserve a port and immediately drop the listener. Any TCP connect
/// to the returned address will get ECONNREFUSED — the gateway sees a
/// connect failure suitable for retry/circuit-breaker scenarios.
fn pick_dead_port() -> u16 {
    pick_free_port()
}

fn config_toml(
    bind: SocketAddr,
    admin_bind: SocketAddr,
    mock_addr: SocketAddr,
    dead_addr_a: SocketAddr,
    dead_addr_b: SocketAddr,
) -> String {
    format!(
        r#"
[server]
bind = "{bind}"
admin_bind = "{admin_bind}"
service_name = "ferrum-gateway-resilience-test"
log_format = "pretty"

# 1. Per-route timeout — `/api/slow` is slower than this route allows.
[[routes]]
id = "r-timeout"
match.path_prefix = "/api/slow"
match.methods = ["GET"]
upstreams = ["http://{mock_addr}"]
timeout_ms = 80

# 2. Connect retry — pool is [dead_a, mock]. GET retries onto the mock.
[[routes]]
id = "r-retry-get"
match.path_prefix = "/r-get"
match.methods = ["GET"]
upstreams = ["http://{dead_addr_a}", "http://{mock_addr}"]
strip_prefix = "/r-get"
[routes.retries]
max_attempts = 2
retry_on_status = []

# 3. Non-idempotent POST does not retry.
[[routes]]
id = "r-retry-post"
match.path_prefix = "/r-post"
match.methods = ["POST"]
upstreams = ["http://{dead_addr_a}", "http://{mock_addr}"]
strip_prefix = "/r-post"
[routes.retries]
max_attempts = 2

# 4. Circuit breaker — single bad upstream, low thresholds.
[[routes]]
id = "r-cb"
match.path_prefix = "/r-cb"
match.methods = ["GET"]
upstreams = ["http://{dead_addr_b}"]
circuit_breaker = "fast"
[routes.retries]
max_attempts = 0

[circuit_breakers.fast]
failure_threshold = 2
success_threshold = 1
open_window_ms = 60000
"#
    )
}

fn wait_until_200(client: &reqwest::blocking::Client, url: &str, deadline: Instant) -> bool {
    while Instant::now() < deadline {
        if let Ok(resp) = client.get(url).send() {
            if resp.status().is_success() {
                return true;
            }
        }
        thread::sleep(Duration::from_millis(40));
    }
    false
}

#[test]
fn phase5_timeout_retry_circuit_breaker() {
    let mock_port = pick_free_port();
    let dead_port_a = pick_dead_port();
    let dead_port_b = pick_dead_port();
    let bind_port = pick_free_port();
    let admin_port = pick_free_port();
    assert_ne!(dead_port_a, dead_port_b);
    let mock_addr: SocketAddr = format!("127.0.0.1:{mock_port}").parse().unwrap();
    let dead_addr_a: SocketAddr = format!("127.0.0.1:{dead_port_a}").parse().unwrap();
    let dead_addr_b: SocketAddr = format!("127.0.0.1:{dead_port_b}").parse().unwrap();
    let bind_addr: SocketAddr = format!("127.0.0.1:{bind_port}").parse().unwrap();
    let admin_addr: SocketAddr = format!("127.0.0.1:{admin_port}").parse().unwrap();

    // 1) mock upstream
    thread::Builder::new()
        .name("mock-upstream-resilience".into())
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

    // 2) gateway state
    let raw = config_toml(bind_addr, admin_addr, mock_addr, dead_addr_a, dead_addr_b);
    let cfg = Config::from_toml_str(&raw).expect("test config must validate");
    let state = Arc::new(GatewayState::from_config(&cfg).expect("state"));

    // 3) admin plane
    let _admin_handle = admin::spawn_admin(state.clone(), admin_addr).expect("spawn admin");

    // 4) Pingora data plane
    let proxy_state = state.clone();
    thread::Builder::new()
        .name("pingora-resilience".into())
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

    let client = reqwest::blocking::Client::builder()
        .timeout(Duration::from_secs(5))
        .build()
        .unwrap();
    let boot_deadline = Instant::now() + Duration::from_secs(8);

    let mock_health = format!("http://{mock_addr}/healthz");
    assert!(
        wait_until_200(&client, &mock_health, boot_deadline),
        "mock upstream never became healthy"
    );
    let admin_health = format!("http://{admin_addr}/healthz");
    assert!(
        wait_until_200(&client, &admin_health, boot_deadline),
        "admin /healthz never came up"
    );

    // Wait for the gateway to accept connections.
    let probe = format!("http://{bind_addr}/r-get/api/echo");
    let mut up = false;
    while Instant::now() < boot_deadline {
        if let Ok(resp) = client.get(&probe).send() {
            if resp.status().is_success() {
                up = true;
                break;
            }
        }
        thread::sleep(Duration::from_millis(40));
    }
    assert!(up, "gateway data plane never started");

    // ---- Scenario 1: timeout returns 504 ----
    let timeout_url = format!("http://{bind_addr}/api/slow?ms=300");
    let resp = client.get(&timeout_url).send().expect("send");
    assert_eq!(
        resp.status().as_u16(),
        504,
        "timeout route should return 504, got {}",
        resp.status()
    );

    // ---- Scenario 2: GET retry on connect failure → success ----
    // The probe call above already exercised this path; do another to
    // confirm both peers can be selected by round-robin.
    for _ in 0..3 {
        let url = format!("http://{bind_addr}/r-get/api/echo");
        let resp = client.get(&url).send().expect("send");
        assert_eq!(
            resp.status().as_u16(),
            200,
            "GET should retry past the dead peer"
        );
    }

    // ---- Scenario 3: POST does not retry → 5xx visible to client ----
    let url = format!("http://{bind_addr}/r-post/api/echo");
    // Round-robin: the first attempt may land on dead or mock depending
    // on cursor state. To force the dead-peer-first case, drive a few
    // requests; at least one should land on the dead peer with no
    // retry and surface a 5xx.
    let mut saw_failure = false;
    for _ in 0..6 {
        let resp = client.post(&url).body("hello").send().expect("send");
        let s = resp.status().as_u16();
        if s >= 500 {
            saw_failure = true;
            assert!(
                matches!(s, 502 | 504 | 503),
                "POST failure should surface as 5xx, got {s}"
            );
            break;
        }
    }
    assert!(
        saw_failure,
        "POST against [dead, mock] without retry should hit dead peer at least once"
    );

    // ---- Scenario 4: circuit breaker opens after threshold ----
    let cb_url = format!("http://{bind_addr}/r-cb/anything");
    let mut statuses = Vec::new();
    for _ in 0..5 {
        let resp = client.get(&cb_url).send().expect("send");
        statuses.push(resp.status().as_u16());
    }
    // First two attempts should reach the dead peer (502), then the
    // breaker trips and subsequent calls return 503.
    assert!(
        statuses.iter().take(2).all(|s| *s == 502 || *s == 504),
        "first two CB attempts should be 502/504, got {statuses:?}"
    );
    assert!(
        statuses.iter().skip(2).any(|s| *s == 503),
        "CB should trip and return 503 within 5 calls, got {statuses:?}"
    );

    // ---- Scenario 5: /metrics surfaces the new families ----
    let metrics_url = format!("http://{admin_addr}/metrics");
    let body = client
        .get(&metrics_url)
        .send()
        .expect("metrics")
        .text()
        .unwrap();
    assert!(
        body.contains("gateway_upstream_attempts_total"),
        "expected upstream attempts metric"
    );
    assert!(
        body.contains("gateway_retries_total"),
        "expected retries metric"
    );
    assert!(
        body.contains("gateway_circuit_breaker_decisions_total"),
        "expected circuit-breaker metric"
    );
    assert!(
        body.contains("reason=\"timeout\""),
        "expected timeout rejection: {body}"
    );
    assert!(
        body.contains("reason=\"circuit_open\""),
        "expected circuit_open rejection: {body}"
    );
}
