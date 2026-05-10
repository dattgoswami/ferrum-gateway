//! Phase 8 — MCP / Tool Governance integration test.
//!
//! Boots one `mock-mcp` (the upstream JSON-RPC server), one
//! `mock-upstream` (for the generic-HTTP regression check), the
//! gateway admin plane, and the Pingora data plane. Drives them with
//! `reqwest::blocking` and asserts the four Phase 8 acceptance gates:
//!
//! 1. Allowed tool reaches the mock upstream.
//! 2. Denied tool is blocked before reaching the upstream.
//! 3. Approval-required tool returns an explicit JSON-RPC error.
//! 4. Protected paths (`.env`, `.git/HEAD`) are rejected before the
//!    upstream sees them, even when the surrounding tool is allowed.
//!
//! Plus: `/metrics` carries the `gateway_tool_policy_decisions_total`
//! and `gateway_tool_calls_total` counters, the generic-HTTP route
//! still proxies (no Phase 1–5 regression), and the in-memory event
//! sink records `ToolPolicyDecision` events with the request_id /
//! run_id / session_id fields populated.

use std::net::{SocketAddr, TcpListener, TcpStream};
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};

use ferrum_gateway_core::Config;
use ferrum_gateway_server::{admin, GatewayProxy, GatewayState};
use serde_json::Value;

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

fn spawn_mock_mcp(addr: SocketAddr) {
    thread::Builder::new()
        .name("mock-mcp-srv".into())
        .spawn(move || {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            rt.block_on(async move {
                let listener = tokio::net::TcpListener::bind(addr).await.unwrap();
                mock_mcp::serve(listener).await.unwrap();
            });
        })
        .unwrap();
}

fn spawn_mock_upstream(addr: SocketAddr) {
    thread::Builder::new()
        .name("mock-upstream-mcp-test".into())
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
    mcp_upstream: SocketAddr,
) -> String {
    format!(
        r#"
[server]
bind = "{bind}"
admin_bind = "{admin_bind}"
service_name = "ferrum-gateway-mcp-test"
log_format = "pretty"

[events]
in_memory_capacity = 256

# --- Generic HTTP route (regression check) ---
[[routes]]
id = "api-echo"
match.path_prefix = "/api/echo"
upstreams = ["http://{mock_upstream}"]
timeout_ms = 5000

# --- MCP route ---
[[routes]]
id = "mcp-tools"
kind = "mcp"
match.path_prefix = "/mcp"
match.methods = ["POST"]
upstreams = ["http://{mcp_upstream}/mcp"]
body_limit_bytes = 1048576
timeout_ms = 5000

# --- Global MCP policy ---
[mcp.policy]
default_action = "deny"
allow_tools = ["coding/read_file", "coding/grep"]
approval_required = ["coding/write_file"]
deny_tools = ["secrets/read"]
protected_paths = [".env", ".git/**", ".ssh/**"]
"#
    )
}

fn post_json(
    client: &reqwest::blocking::Client,
    url: &str,
    body: &str,
) -> reqwest::blocking::Response {
    client
        .post(url)
        .header("content-type", "application/json")
        .header("x-ferrum-session-id", "session-abc")
        .header("x-ferrum-run-id", "run-xyz")
        .body(body.to_string())
        .send()
        .expect("post")
}

#[test]
fn phase8_mcp_allow_deny_approval_protected_path() {
    // ---- 0. Reserve ports ----
    let mcp_port = pick_free_port();
    let mock_upstream_port = pick_free_port();
    let bind_port = pick_free_port();
    let admin_port = pick_free_port();

    let mcp_addr: SocketAddr = format!("127.0.0.1:{mcp_port}").parse().unwrap();
    let mock_upstream_addr: SocketAddr = format!("127.0.0.1:{mock_upstream_port}").parse().unwrap();
    let bind_addr: SocketAddr = format!("127.0.0.1:{bind_port}").parse().unwrap();
    let admin_addr: SocketAddr = format!("127.0.0.1:{admin_port}").parse().unwrap();

    // ---- 1. Spawn mocks ----
    spawn_mock_mcp(mcp_addr);
    spawn_mock_upstream(mock_upstream_addr);

    // ---- 2. Build state ----
    let raw = config_toml(bind_addr, admin_addr, mock_upstream_addr, mcp_addr);
    let cfg = Config::from_toml_str(&raw).expect("test config must validate");
    let state = Arc::new(GatewayState::from_config(&cfg).expect("state"));

    // ---- 3. Admin plane ----
    let _admin_handle = admin::spawn_admin(state.clone(), admin_addr).expect("spawn admin");

    // ---- 4. Pingora data plane ----
    let proxy_state = state.clone();
    thread::Builder::new()
        .name("pingora-mcp".into())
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
        ("mcp-upstream", mcp_addr),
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
    let mcp_url = format!("http://{bind_addr}/mcp");
    let mock_seen_url = format!("http://{mcp_addr}/_test/seen");
    let mock_clear_url = format!("http://{mcp_addr}/_test/clear");

    // Helper to count what reached the upstream by tool name.
    let upstream_calls_with = |name: &str| -> usize {
        let v: Vec<Value> = client
            .get(&mock_seen_url)
            .send()
            .expect("seen")
            .json()
            .expect("seen json");
        v.iter()
            .filter(|e| {
                e.pointer("/params/name")
                    .and_then(|v| v.as_str())
                    .map(|s| s == name)
                    .unwrap_or(false)
            })
            .count()
    };

    // ---- 6. Allowed tool reaches the upstream ----
    let _ = client.get(&mock_clear_url).send();
    let req = r#"{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"coding/read_file","arguments":{"path":"src/lib.rs"}}}"#;
    let resp = post_json(&client, &mcp_url, req);
    assert_eq!(resp.status().as_u16(), 200, "allowed tool returns HTTP 200");
    assert_eq!(
        resp.headers()
            .get("x-ferrum-upstream")
            .and_then(|v| v.to_str().ok()),
        Some(format!("http://{mcp_addr}/mcp").as_str()),
        "x-ferrum-upstream should reflect the upstream URL"
    );
    let body: Value = resp.json().expect("json body");
    assert!(
        body.get("result").is_some(),
        "result block expected: {body}"
    );
    assert_eq!(
        body.pointer("/result/content/0/text"),
        Some(&Value::String("ok: coding/read_file".into()))
    );
    assert_eq!(
        upstream_calls_with("coding/read_file"),
        1,
        "allowed tool should reach the upstream exactly once"
    );

    // ---- 7. Denied tool blocked before upstream ----
    let _ = client.get(&mock_clear_url).send();
    let req = r#"{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"secrets/read","arguments":{}}}"#;
    let resp = post_json(&client, &mcp_url, req);
    assert_eq!(resp.status().as_u16(), 200, "policy denial still HTTP 200");
    assert_eq!(
        resp.headers()
            .get("x-ferrum-mcp-rejection")
            .and_then(|v| v.to_str().ok()),
        Some("mcp_denied"),
        "rejection header should label the denial"
    );
    let body: Value = resp.json().expect("json body");
    assert_eq!(body["error"]["code"], -32001);
    assert_eq!(body["id"], 2);
    assert_eq!(
        upstream_calls_with("secrets/read"),
        0,
        "denied tool must NOT reach the upstream"
    );

    // ---- 8. Approval-required tool returns explicit response ----
    let _ = client.get(&mock_clear_url).send();
    let req = r#"{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"coding/write_file","arguments":{"path":"out.txt","content":"hi"}}}"#;
    let resp = post_json(&client, &mcp_url, req);
    assert_eq!(resp.status().as_u16(), 200);
    assert_eq!(
        resp.headers()
            .get("x-ferrum-mcp-rejection")
            .and_then(|v| v.to_str().ok()),
        Some("mcp_approval_required")
    );
    let body: Value = resp.json().expect("json body");
    assert_eq!(body["error"]["code"], -32002);
    assert_eq!(body["error"]["message"], "approval required");
    assert_eq!(body["id"], 3);
    assert_eq!(
        upstream_calls_with("coding/write_file"),
        0,
        "approval-required tool must NOT reach the upstream"
    );

    // ---- 9. Protected path (.env) blocked even when tool is allowed ----
    let _ = client.get(&mock_clear_url).send();
    let req = r#"{"jsonrpc":"2.0","id":4,"method":"tools/call","params":{"name":"coding/read_file","arguments":{"path":".env"}}}"#;
    let resp = post_json(&client, &mcp_url, req);
    assert_eq!(resp.status().as_u16(), 200);
    assert_eq!(
        resp.headers()
            .get("x-ferrum-mcp-rejection")
            .and_then(|v| v.to_str().ok()),
        Some("mcp_protected_path")
    );
    let body: Value = resp.json().expect("json body");
    assert_eq!(body["error"]["code"], -32003);
    assert_eq!(body["error"]["data"]["pattern"], ".env");
    assert_eq!(
        upstream_calls_with("coding/read_file"),
        0,
        "protected-path tool must NOT reach the upstream"
    );

    // ---- 10. Protected path (.git/HEAD) blocked under .git/** ----
    let _ = client.get(&mock_clear_url).send();
    let req = r#"{"jsonrpc":"2.0","id":5,"method":"tools/call","params":{"name":"coding/read_file","arguments":{"path":".git/HEAD"}}}"#;
    let resp = post_json(&client, &mcp_url, req);
    assert_eq!(resp.status().as_u16(), 200);
    let body: Value = resp.json().expect("json body");
    assert_eq!(body["error"]["code"], -32003);
    assert_eq!(body["error"]["data"]["pattern"], ".git/**");

    // ---- 11. Generic HTTP route still works ----
    let resp = client
        .get(format!("http://{bind_addr}/api/echo?phase=8"))
        .send()
        .expect("generic http request");
    assert_eq!(resp.status().as_u16(), 200);

    // ---- 12. Metrics surface tool decisions and tool calls ----
    let metrics = client
        .get(format!("http://{admin_addr}/metrics"))
        .send()
        .expect("metrics req")
        .text()
        .expect("metrics body");

    assert!(
        metrics.contains("gateway_tool_policy_decisions_total"),
        "tool_policy counter missing:\n{metrics}"
    );
    assert!(
        metrics.contains("decision=\"allow\""),
        "allow decision missing:\n{metrics}"
    );
    assert!(
        metrics.contains("decision=\"deny\""),
        "deny decision missing:\n{metrics}"
    );
    assert!(
        metrics.contains("decision=\"approval_required\""),
        "approval_required missing:\n{metrics}"
    );
    assert!(
        metrics.contains("decision=\"protected_path\""),
        "protected_path decision missing:\n{metrics}"
    );
    assert!(
        metrics.contains("gateway_tool_calls_total"),
        "tool_calls counter missing:\n{metrics}"
    );
    assert!(
        metrics.contains("outcome=\"forwarded\""),
        "forwarded outcome missing:\n{metrics}"
    );
    assert!(
        metrics.contains("reason=\"mcp_denied\""),
        "mcp_denied rejection counter missing:\n{metrics}"
    );
    assert!(
        metrics.contains("reason=\"mcp_protected_path\""),
        "mcp_protected_path rejection counter missing:\n{metrics}"
    );
    assert!(
        metrics.contains("reason=\"mcp_approval_required\""),
        "mcp_approval_required rejection counter missing:\n{metrics}"
    );

    // ---- 13. Audit events recorded with run_id / session_id ----
    let events = ferrum_gateway_server::admin::events_snapshot(&state);
    let policy_events: Vec<_> = events
        .iter()
        .filter(|e| {
            matches!(
                e.event_type,
                ferrum_gateway_core::GatewayEventType::ToolPolicyDecision
            )
        })
        .collect();
    assert!(
        !policy_events.is_empty(),
        "expected ToolPolicyDecision events in the in-memory ring buffer"
    );
    let any_with_scope = policy_events.iter().any(|e| {
        e.fields.get("run_id") == Some(&Value::String("run-xyz".into()))
            && e.fields.get("session_id") == Some(&Value::String("session-abc".into()))
    });
    assert!(
        any_with_scope,
        "at least one decision event should carry run_id + session_id from headers"
    );
    let any_with_request_id = policy_events.iter().any(|e| {
        e.fields
            .get("request_id")
            .and_then(|v| v.as_str())
            .is_some()
    });
    assert!(
        any_with_request_id,
        "decision events should also carry request_id"
    );
}
