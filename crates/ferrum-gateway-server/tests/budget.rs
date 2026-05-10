//! Phase 7 — budget gate integration test.
//!
//! Boots one OK mock-llm + admin + Pingora with a `[llm.budgets.run-cap]`
//! block referenced by the policy. Asserts that:
//!
//! 1. The first request succeeds and emits a `gateway_budget_decisions_total{decision="allow"}`.
//! 2. A request that would exceed the budget is rejected with `402` + the
//!    `x-ferrum-budget-exceeded: 1` header, and bumps the `deny` counter
//!    plus `gateway_rejections_total{reason="budget_exceeded"}`.
//!
//! The cap is sized so the policy's `max_input + max_output = 100`
//! tokens but the cap is `10` — the very first call's *estimate* alone
//! exceeds the cap, so the gate deterministically denies it without
//! racing the upstream.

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
    cap: u64,
    max_input: u32,
    max_output: u32,
) -> String {
    format!(
        r#"
[server]
bind = "{bind}"
admin_bind = "{admin_bind}"
service_name = "ferrum-gateway-budget-test"
log_format = "pretty"

[events]
in_memory_capacity = 64

[[routes]]
id = "budget-chat"
kind = "llm"
match.path_prefix = "/v1/chat/completions"
match.methods = ["POST"]
llm_policy = "default-chat"

[[llm.providers]]
id = "mock-ok"
kind = "openai-compatible"
base_url = "http://{primary_ok}"
default_model = "axon-sim"

[llm.budgets.run-cap]
scope = "run"
max_total_tokens = {cap}

[llm.policies.default-chat]
primary = "mock-ok"
fallbacks = []
max_input_tokens = {max_input}
max_output_tokens = {max_output}
budget = "run-cap"
timeout_ms = 5000
"#
    )
}

#[test]
fn phase7_budget_exceeded_returns_402_and_metrics() {
    let mock_port = pick_free_port();
    let bind_port = pick_free_port();
    let admin_port = pick_free_port();
    let mock_addr: SocketAddr = format!("127.0.0.1:{mock_port}").parse().unwrap();
    let bind_addr: SocketAddr = format!("127.0.0.1:{bind_port}").parse().unwrap();
    let admin_addr: SocketAddr = format!("127.0.0.1:{admin_port}").parse().unwrap();

    spawn_mock_llm("mock-ok", mock_addr, FailMode::Ok);

    // Tight cap: estimate (60+40 = 100) > cap (10) → deterministic deny
    // on the very first call.
    let raw = config_toml(bind_addr, admin_addr, mock_addr, 10, 60, 40);
    let cfg = Config::from_toml_str(&raw).expect("test config must validate");
    let state = Arc::new(GatewayState::from_config(&cfg).expect("state"));

    let _admin_handle = admin::spawn_admin(state.clone(), admin_addr).expect("spawn admin");

    let proxy_state = state.clone();
    thread::Builder::new()
        .name("pingora-budget-test".into())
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
        ("mock", mock_addr),
        ("admin", admin_addr),
        ("gateway", bind_addr),
    ] {
        assert!(
            wait_until_open(addr, deadline),
            "{label} never started on {addr}"
        );
    }

    let client = reqwest::blocking::Client::builder()
        .timeout(Duration::from_secs(5))
        .build()
        .unwrap();
    let url = format!("http://{bind_addr}/v1/chat/completions");
    let req_body = r#"{"model":"axon-sim","messages":[{"role":"user","content":"hi"}]}"#;

    // First call carries a run-id; budget gate denies it pre-call.
    let resp = client
        .post(&url)
        .header("content-type", "application/json")
        .header("x-ferrum-run-id", "run-should-deny")
        .body(req_body)
        .send()
        .expect("budget request");
    assert_eq!(resp.status().as_u16(), 402, "expected budget_exceeded 402");
    assert_eq!(
        resp.headers()
            .get("x-ferrum-budget-exceeded")
            .and_then(|v| v.to_str().ok()),
        Some("1"),
        "budget header missing"
    );
    let body = resp.text().expect("body text");
    assert!(
        body.contains("\"error\":\"budget_exceeded\""),
        "expected JSON budget body; got {body}"
    );
    assert!(body.contains("\"scope\":\"run\""));
    assert!(body.contains("\"limit\":10"));

    // Metrics surface the deny + the rejection reason.
    let metrics = client
        .get(format!("http://{admin_addr}/metrics"))
        .send()
        .expect("metrics req")
        .text()
        .expect("metrics body");
    assert!(
        metrics.contains(
            "gateway_budget_decisions_total{decision=\"deny\",policy=\"default-chat\",scope=\"run\"} 1"
        ),
        "expected budget deny counter:\n{metrics}"
    );
    assert!(
        metrics.contains(
            "gateway_rejections_total{reason=\"budget_exceeded\",route=\"budget-chat\"} 1"
        ),
        "expected rejection counter:\n{metrics}"
    );
}

#[test]
fn phase7_budget_under_cap_admits_and_records_actual_usage() {
    let mock_port = pick_free_port();
    let bind_port = pick_free_port();
    let admin_port = pick_free_port();
    let mock_addr: SocketAddr = format!("127.0.0.1:{mock_port}").parse().unwrap();
    let bind_addr: SocketAddr = format!("127.0.0.1:{bind_port}").parse().unwrap();
    let admin_addr: SocketAddr = format!("127.0.0.1:{admin_port}").parse().unwrap();

    spawn_mock_llm("mock-ok", mock_addr, FailMode::Ok);

    // Generous cap: 10_000 tokens, estimate ~200 → first call always
    // admitted. Mock returns 7+13 = 20 actual tokens.
    let raw = config_toml(bind_addr, admin_addr, mock_addr, 10_000, 100, 100);
    let cfg = Config::from_toml_str(&raw).expect("test config must validate");
    let state = Arc::new(GatewayState::from_config(&cfg).expect("state"));

    let _admin_handle = admin::spawn_admin(state.clone(), admin_addr).expect("spawn admin");

    let proxy_state = state.clone();
    thread::Builder::new()
        .name("pingora-budget-test-2".into())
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
        ("mock", mock_addr),
        ("admin", admin_addr),
        ("gateway", bind_addr),
    ] {
        assert!(wait_until_open(addr, deadline), "{label} never started");
    }

    let client = reqwest::blocking::Client::builder()
        .timeout(Duration::from_secs(5))
        .build()
        .unwrap();
    let url = format!("http://{bind_addr}/v1/chat/completions");
    let req_body = r#"{"model":"axon-sim","messages":[{"role":"user","content":"hi"}]}"#;

    let resp = client
        .post(&url)
        .header("content-type", "application/json")
        .header("x-ferrum-run-id", "run-should-allow")
        .body(req_body)
        .send()
        .expect("happy request");
    assert_eq!(resp.status().as_u16(), 200, "happy path should succeed");

    let metrics = client
        .get(format!("http://{admin_addr}/metrics"))
        .send()
        .expect("metrics req")
        .text()
        .expect("metrics body");
    assert!(
        metrics.contains(
            "gateway_budget_decisions_total{decision=\"allow\",policy=\"default-chat\",scope=\"run\"} 1"
        ),
        "expected budget allow counter:\n{metrics}"
    );
    assert!(
        metrics.contains("kind=\"prompt\""),
        "expected token counter:\n{metrics}"
    );
}
