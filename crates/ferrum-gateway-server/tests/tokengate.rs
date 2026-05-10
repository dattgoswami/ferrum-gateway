//! Phase 7 — tokengate metering sink integration test.
//!
//! Three scenarios share the same plumbing:
//!
//! 1. **Happy path**: gateway is configured with `[metering.tokengate]`
//!    pointing at the mock tokengate. After a successful LLM call we
//!    poll `/_test/seen` on the mock and assert at least one event
//!    arrived with the expected api_key_id and run_id.
//! 2. **Lenient sink down**: tokengate URL points at a dead port. The
//!    LLM request still succeeds (200) — `gateway_metering_events_total`
//!    eventually shows `failed`/`dropped`, but the gateway never
//!    blocks the user response.
//! 3. **Strict sink down**: same as (2) but `required = true`. The
//!    gateway returns 503 `metering_required`.
//!
//! The metering runtime is a dedicated multi-thread tokio runtime
//! held alive by a dedicated OS thread that simply parks once it has
//! built the runtime — same lifetime trick the production server uses.

use std::net::{SocketAddr, TcpListener, TcpStream};
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};

use ferrum_gateway_core::Config;
use ferrum_gateway_server::{admin, GatewayProxy, GatewayState};
use mock_llm::{FailMode, MockProfile};
use mock_tokengate::{router, AppState, FailMode as TgFailMode};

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

fn spawn_mock_tokengate(addr: SocketAddr) -> Arc<AppState> {
    let state = AppState::new(TgFailMode::Ok);
    let app_state = state.clone();
    thread::Builder::new()
        .name("mock-tokengate-srv".into())
        .spawn(move || {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            rt.block_on(async move {
                let app = router(app_state);
                let listener = tokio::net::TcpListener::bind(addr).await.unwrap();
                axum::serve(listener, app).await.unwrap();
            });
        })
        .unwrap();
    state
}

fn dedicated_metering_handle() -> tokio::runtime::Handle {
    let (tx, rx) = std::sync::mpsc::channel();
    thread::Builder::new()
        .name("test-metering-rt".into())
        .spawn(move || {
            let rt = tokio::runtime::Builder::new_multi_thread()
                .worker_threads(2)
                .enable_all()
                .build()
                .unwrap();
            tx.send(rt.handle().clone()).unwrap();
            // Park forever to keep the runtime alive for the test.
            loop {
                thread::park();
            }
        })
        .unwrap();
    rx.recv().unwrap()
}

fn config_toml(
    bind: SocketAddr,
    admin_bind: SocketAddr,
    primary_ok: SocketAddr,
    tokengate: SocketAddr,
    required: bool,
) -> String {
    let required = if required { "true" } else { "false" };
    format!(
        r#"
[server]
bind = "{bind}"
admin_bind = "{admin_bind}"
service_name = "ferrum-gateway-tokengate-test"
log_format = "pretty"

[events]
in_memory_capacity = 64

[metering.tokengate]
endpoint = "http://{tokengate}"
queue_capacity = 64
batch_size = 8
flush_interval_ms = 50
request_timeout_ms = 1000
required = {required}

[[routes]]
id = "tg-chat"
kind = "llm"
match.path_prefix = "/v1/chat/completions"
match.methods = ["POST"]
llm_policy = "default-chat"

[[llm.providers]]
id = "mock-ok"
kind = "openai-compatible"
base_url = "http://{primary_ok}"
default_model = "axon-sim"

[llm.policies.default-chat]
primary = "mock-ok"
fallbacks = []
timeout_ms = 5000
"#
    )
}

fn boot_gateway(
    cfg: &Config,
    bind_addr: SocketAddr,
    admin_addr: SocketAddr,
    handle: &tokio::runtime::Handle,
    label: &'static str,
) -> Arc<GatewayState> {
    let state = Arc::new(
        GatewayState::from_config_with_runtime(cfg, Some(handle)).expect("state must build"),
    );
    let _admin = admin::spawn_admin(state.clone(), admin_addr).expect("spawn admin");
    let proxy_state = state.clone();
    thread::Builder::new()
        .name(label.into())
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
    state
}

#[test]
fn phase7_usage_event_reaches_mock_tokengate() {
    let mock_port = pick_free_port();
    let tokengate_port = pick_free_port();
    let bind_port = pick_free_port();
    let admin_port = pick_free_port();
    let mock_addr: SocketAddr = format!("127.0.0.1:{mock_port}").parse().unwrap();
    let tokengate_addr: SocketAddr = format!("127.0.0.1:{tokengate_port}").parse().unwrap();
    let bind_addr: SocketAddr = format!("127.0.0.1:{bind_port}").parse().unwrap();
    let admin_addr: SocketAddr = format!("127.0.0.1:{admin_port}").parse().unwrap();

    spawn_mock_llm("mock-ok", mock_addr, FailMode::Ok);
    let _tg_state = spawn_mock_tokengate(tokengate_addr);
    let metering = dedicated_metering_handle();

    let raw = config_toml(bind_addr, admin_addr, mock_addr, tokengate_addr, false);
    let cfg = Config::from_toml_str(&raw).expect("test config must validate");
    let _state = boot_gateway(&cfg, bind_addr, admin_addr, &metering, "pingora-tg-happy");

    let deadline = Instant::now() + Duration::from_secs(20);
    for (label, addr) in [
        ("mock-llm", mock_addr),
        ("tokengate", tokengate_addr),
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
        .header("x-ferrum-run-id", "run-tg-1")
        .body(req_body)
        .send()
        .expect("send");
    assert_eq!(resp.status().as_u16(), 200);

    // Poll mock-tokengate's /_test/seen until at least one event arrives
    // (the worker batches with a 50 ms flush interval).
    let seen_url = format!("http://{tokengate_addr}/_test/seen");
    let deadline = Instant::now() + Duration::from_secs(10);
    let mut seen: Vec<serde_json::Value> = Vec::new();
    while Instant::now() < deadline {
        let body = client
            .get(&seen_url)
            .send()
            .and_then(|r| r.text())
            .unwrap_or_default();
        if let Ok(v) = serde_json::from_str::<Vec<serde_json::Value>>(&body) {
            if !v.is_empty() {
                seen = v;
                break;
            }
        }
        thread::sleep(Duration::from_millis(50));
    }
    assert!(!seen.is_empty(), "mock tokengate never received events");
    let evt = &seen[0];
    assert_eq!(evt.get("run_id").and_then(|v| v.as_str()), Some("run-tg-1"));
    assert_eq!(evt.get("input_tokens").and_then(|v| v.as_u64()), Some(7));
    assert_eq!(evt.get("output_tokens").and_then(|v| v.as_u64()), Some(13));
    assert!(evt.get("api_key_id").and_then(|v| v.as_str()).is_some());

    // Metering metric: at least `accepted` and one `flushed`.
    let metrics = client
        .get(format!("http://{admin_addr}/metrics"))
        .send()
        .expect("metrics req")
        .text()
        .expect("metrics body");
    assert!(
        metrics.contains("outcome=\"accepted\""),
        "expected accepted in metrics:\n{metrics}"
    );
    assert!(
        metrics.contains("outcome=\"flushed\""),
        "expected flushed in metrics:\n{metrics}"
    );
}

#[test]
fn phase7_lenient_mode_succeeds_when_tokengate_is_unreachable() {
    let mock_port = pick_free_port();
    let tokengate_port = pick_free_port(); // never started
    let bind_port = pick_free_port();
    let admin_port = pick_free_port();
    let mock_addr: SocketAddr = format!("127.0.0.1:{mock_port}").parse().unwrap();
    let tokengate_addr: SocketAddr = format!("127.0.0.1:{tokengate_port}").parse().unwrap();
    let bind_addr: SocketAddr = format!("127.0.0.1:{bind_port}").parse().unwrap();
    let admin_addr: SocketAddr = format!("127.0.0.1:{admin_port}").parse().unwrap();

    spawn_mock_llm("mock-ok", mock_addr, FailMode::Ok);
    let metering = dedicated_metering_handle();

    let raw = config_toml(bind_addr, admin_addr, mock_addr, tokengate_addr, false);
    let cfg = Config::from_toml_str(&raw).expect("test config must validate");
    let _state = boot_gateway(&cfg, bind_addr, admin_addr, &metering, "pingora-tg-down");

    let deadline = Instant::now() + Duration::from_secs(20);
    for (label, addr) in [
        ("mock-llm", mock_addr),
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

    // Even though tokengate is dead, the LLM call must still succeed.
    let resp = client
        .post(&url)
        .header("content-type", "application/json")
        .header("x-ferrum-run-id", "run-down")
        .body(req_body)
        .send()
        .expect("send");
    assert_eq!(
        resp.status().as_u16(),
        200,
        "lenient mode must not fail user requests"
    );

    // The metering counter should reflect the worker tried.
    // We can't time the failure deterministically in this short window,
    // but `accepted` should always be ≥ 1.
    let metrics = client
        .get(format!("http://{admin_addr}/metrics"))
        .send()
        .expect("metrics req")
        .text()
        .expect("metrics body");
    assert!(
        metrics.contains("outcome=\"accepted\""),
        "expected accepted (event was queued):\n{metrics}"
    );
}

#[test]
fn phase7_strict_mode_returns_503_when_tokengate_unreachable() {
    let mock_port = pick_free_port();
    let tokengate_port = pick_free_port(); // never started
    let bind_port = pick_free_port();
    let admin_port = pick_free_port();
    let mock_addr: SocketAddr = format!("127.0.0.1:{mock_port}").parse().unwrap();
    let tokengate_addr: SocketAddr = format!("127.0.0.1:{tokengate_port}").parse().unwrap();
    let bind_addr: SocketAddr = format!("127.0.0.1:{bind_port}").parse().unwrap();
    let admin_addr: SocketAddr = format!("127.0.0.1:{admin_port}").parse().unwrap();

    spawn_mock_llm("mock-ok", mock_addr, FailMode::Ok);
    let metering = dedicated_metering_handle();

    let raw = config_toml(bind_addr, admin_addr, mock_addr, tokengate_addr, true);
    let cfg = Config::from_toml_str(&raw).expect("test config must validate");
    let _state = boot_gateway(&cfg, bind_addr, admin_addr, &metering, "pingora-tg-strict");

    let deadline = Instant::now() + Duration::from_secs(20);
    for (label, addr) in [
        ("mock-llm", mock_addr),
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
        .body(req_body)
        .send()
        .expect("send");
    assert_eq!(
        resp.status().as_u16(),
        503,
        "strict mode must reject when tokengate is unhealthy"
    );
    let body = resp.text().unwrap_or_default();
    assert!(
        body.contains("metering_required"),
        "expected metering_required body; got {body}"
    );

    let metrics = client
        .get(format!("http://{admin_addr}/metrics"))
        .send()
        .expect("metrics req")
        .text()
        .expect("metrics body");
    assert!(
        metrics
            .contains("gateway_rejections_total{reason=\"metering_required\",route=\"tg-chat\"} 1"),
        "expected rejection counter:\n{metrics}"
    );
}
