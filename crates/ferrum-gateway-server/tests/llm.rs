//! Phase 6 — LLM routing integration test.
//!
//! Boots three `mock-llm` instances (an OK primary, a 503 primary, and
//! an OK fallback), one `mock-upstream` (for the generic-HTTP
//! regression check), the gateway admin plane, and the Pingora data
//! plane. Drives them with `reqwest::blocking` and asserts:
//!
//! 1. Non-streaming success on the primary provider.
//! 2. Provider fallback when the primary returns 503.
//! 3. The generic-HTTP route still proxies normally (no Phase 1–5
//!    regression).
//!
//! All-providers-failed (502) and the streaming SSE path are added in
//! step 5 of Phase 6 — see `tests/llm_streaming.rs` (TBD).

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

fn spawn_mock_upstream(addr: SocketAddr) {
    thread::Builder::new()
        .name("mock-upstream-llm-test".into())
        .spawn(move || {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            rt.block_on(async move {
                let listener = tokio::net::TcpListener::bind(addr).await.unwrap();
                mock_upstream::serve(listener).await.unwrap();
            });
        })
        .unwrap();
}

fn config_toml(
    bind: SocketAddr,
    admin_bind: SocketAddr,
    mock_upstream: SocketAddr,
    primary_ok: SocketAddr,
    primary_503: SocketAddr,
    fallback_ok: SocketAddr,
) -> String {
    format!(
        r#"
[server]
bind = "{bind}"
admin_bind = "{admin_bind}"
service_name = "ferrum-gateway-llm-test"
log_format = "pretty"

[events]
in_memory_capacity = 64

# --- Generic HTTP route (regression check) ---
[[routes]]
id = "api-echo"
match.path_prefix = "/api/echo"
upstreams = ["http://{mock_upstream}"]
timeout_ms = 5000

# --- LLM route: success path (primary mock-ok-1 always succeeds) ---
[[routes]]
id = "llm-success"
kind = "llm"
match.path_prefix = "/llm/success"
match.methods = ["POST"]
llm_policy = "success-policy"

# --- LLM route: fallback path (primary 503 → fallback ok) ---
[[routes]]
id = "llm-fallback"
kind = "llm"
match.path_prefix = "/llm/fallback"
match.methods = ["POST"]
llm_policy = "fallback-policy"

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

[llm.policies.success-policy]
primary = "mock-ok-1"
fallbacks = ["mock-503"]
timeout_ms = 5000

[llm.policies.fallback-policy]
primary = "mock-503"
fallbacks = ["mock-ok-2"]
timeout_ms = 5000
"#
    )
}

#[test]
fn phase6_llm_nonstreaming_success_and_fallback() {
    // ---- 0. Reserve ports ----
    let primary_ok_port = pick_free_port();
    let primary_503_port = pick_free_port();
    let fallback_ok_port = pick_free_port();
    let mock_upstream_port = pick_free_port();
    let bind_port = pick_free_port();
    let admin_port = pick_free_port();

    let primary_ok: SocketAddr = format!("127.0.0.1:{primary_ok_port}").parse().unwrap();
    let primary_503: SocketAddr = format!("127.0.0.1:{primary_503_port}").parse().unwrap();
    let fallback_ok: SocketAddr = format!("127.0.0.1:{fallback_ok_port}").parse().unwrap();
    let mock_upstream_addr: SocketAddr = format!("127.0.0.1:{mock_upstream_port}").parse().unwrap();
    let bind_addr: SocketAddr = format!("127.0.0.1:{bind_port}").parse().unwrap();
    let admin_addr: SocketAddr = format!("127.0.0.1:{admin_port}").parse().unwrap();

    // ---- 1. Spawn three mock-llms + mock-upstream ----
    spawn_mock_llm("mock-ok-1", primary_ok, FailMode::Ok);
    spawn_mock_llm("mock-503", primary_503, FailMode::Status503);
    spawn_mock_llm("mock-ok-2", fallback_ok, FailMode::Ok);
    spawn_mock_upstream(mock_upstream_addr);

    // ---- 2. Build state from config ----
    let raw = config_toml(
        bind_addr,
        admin_addr,
        mock_upstream_addr,
        primary_ok,
        primary_503,
        fallback_ok,
    );
    let cfg = Config::from_toml_str(&raw).expect("test config must validate");
    let state = Arc::new(GatewayState::from_config(&cfg).expect("state"));

    // ---- 3. Admin plane ----
    let _admin_handle = admin::spawn_admin(state.clone(), admin_addr).expect("spawn admin");

    // ---- 4. Pingora data plane ----
    let proxy_state = state.clone();
    thread::Builder::new()
        .name("pingora-llm".into())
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

    // ---- 5. Wait for everything ----
    let deadline = Instant::now() + Duration::from_secs(20);
    for (label, addr) in [
        ("primary-ok", primary_ok),
        ("primary-503", primary_503),
        ("fallback-ok", fallback_ok),
        ("mock-upstream", mock_upstream_addr),
        ("admin", admin_addr),
        ("gateway", bind_addr),
    ] {
        assert!(
            wait_until_open(addr, deadline),
            "{label} never started on {addr}"
        );
    }

    let client = reqwest::blocking::Client::builder()
        .timeout(Duration::from_secs(8))
        .build()
        .unwrap();

    // ---- 6. Non-streaming success on primary ----
    let req_body = r#"{"model":"axon-sim","messages":[{"role":"user","content":"hi"}]}"#;
    let url_success = format!("http://{bind_addr}/llm/success");
    let resp = client
        .post(&url_success)
        .header("content-type", "application/json")
        .body(req_body)
        .send()
        .expect("success request");
    assert_eq!(resp.status().as_u16(), 200, "primary should succeed");
    assert_eq!(
        resp.headers()
            .get("x-ferrum-upstream")
            .and_then(|v| v.to_str().ok()),
        Some("mock-ok-1")
    );
    let request_id_success = resp
        .headers()
        .get("x-ferrum-request-id")
        .and_then(|v| v.to_str().ok())
        .map(|s| s.to_string())
        .expect("x-ferrum-request-id present");
    assert_eq!(request_id_success.len(), 36, "uuid v4 length");
    let body_text = resp.text().expect("body text");
    assert!(
        body_text.contains("hello from mock-ok-1"),
        "expected mock content; got {body_text}"
    );
    assert!(body_text.contains("\"prompt_tokens\":7"));

    // ---- 7. Fallback on primary 503 ----
    let url_fallback = format!("http://{bind_addr}/llm/fallback");
    let resp = client
        .post(&url_fallback)
        .header("content-type", "application/json")
        .body(req_body)
        .send()
        .expect("fallback request");
    assert_eq!(
        resp.status().as_u16(),
        200,
        "fallback provider should answer"
    );
    assert_eq!(
        resp.headers()
            .get("x-ferrum-upstream")
            .and_then(|v| v.to_str().ok()),
        Some("mock-ok-2"),
        "response must come from the fallback"
    );
    let body_text = resp.text().expect("body text");
    assert!(
        body_text.contains("hello from mock-ok-2"),
        "expected fallback mock content; got {body_text}"
    );

    // ---- 8. Generic HTTP route still works ----
    let resp = client
        .get(format!("http://{bind_addr}/api/echo?phase=6"))
        .send()
        .expect("generic http request");
    assert_eq!(resp.status().as_u16(), 200);

    // ---- 9. /metrics asserts ----
    let metrics = client
        .get(format!("http://{admin_addr}/metrics"))
        .send()
        .expect("metrics req")
        .text()
        .expect("metrics body");

    // Success on primary, no attempt on its (would-be) fallback.
    assert!(
        metrics.contains(
            "gateway_llm_provider_attempts_total{outcome=\"success\",provider=\"mock-ok-1\",route=\"llm-success\"} 1"
        ),
        "expected success counter for primary, metrics:\n{metrics}"
    );
    // Fallback path: error on mock-503, success on mock-ok-2.
    assert!(
        metrics.contains(
            "gateway_llm_provider_attempts_total{outcome=\"upstream_error\",provider=\"mock-503\",route=\"llm-fallback\"} 1"
        ),
        "expected upstream_error counter for primary on fallback path:\n{metrics}"
    );
    assert!(
        metrics.contains(
            "gateway_llm_provider_attempts_total{outcome=\"success\",provider=\"mock-ok-2\",route=\"llm-fallback\"} 1"
        ),
        "expected success counter for fallback provider:\n{metrics}"
    );
    // Tokens counted at least once for the primary success.
    assert!(
        metrics.contains("gateway_llm_tokens_total"),
        "expected token counter to appear in metrics:\n{metrics}"
    );
    assert!(
        metrics.contains("kind=\"prompt\""),
        "expected prompt-token kind label:\n{metrics}"
    );
    // Final-status counters.
    assert!(
        metrics.contains(
            "gateway_llm_requests_total{provider=\"mock-ok-1\",route=\"llm-success\",status=\"200\"} 1"
        ),
        "expected llm_requests_total for success route:\n{metrics}"
    );
    assert!(
        metrics.contains(
            "gateway_llm_requests_total{provider=\"mock-ok-2\",route=\"llm-fallback\",status=\"200\"} 1"
        ),
        "expected llm_requests_total for fallback route:\n{metrics}"
    );
    // Generic-HTTP regression: counter still produced for HTTP route.
    assert!(
        metrics.contains("route=\"api-echo\""),
        "generic HTTP route metric missing:\n{metrics}"
    );
}
