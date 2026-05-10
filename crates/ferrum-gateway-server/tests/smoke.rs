//! End-to-end smoke test for the Phase 2 data + admin planes.
//!
//! Spins up `mock-upstream` (axum), the gateway admin plane (axum), and
//! the gateway data plane (Pingora), then drives them with `reqwest`.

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

fn config_toml(bind: SocketAddr, admin_bind: SocketAddr, mock_addr: SocketAddr) -> String {
    format!(
        r#"
[server]
bind = "{bind}"
admin_bind = "{admin_bind}"
service_name = "ferrum-gateway-test"
log_format = "pretty"

[[routes]]
id = "api-echo"
match.path_prefix = "/api/echo"
match.methods = ["GET", "POST"]
upstreams = ["http://{mock_addr}"]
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
fn proxies_to_mock_and_serves_admin_healthz() {
    // Reserve three ports.
    let mock_port = pick_free_port();
    let bind_port = pick_free_port();
    let admin_port = pick_free_port();
    let mock_addr: SocketAddr = format!("127.0.0.1:{mock_port}").parse().unwrap();
    let bind_addr: SocketAddr = format!("127.0.0.1:{bind_port}").parse().unwrap();
    let admin_addr: SocketAddr = format!("127.0.0.1:{admin_port}").parse().unwrap();

    // ---- 1. mock upstream on its own thread+runtime ----
    thread::Builder::new()
        .name("mock-upstream-test".into())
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
        .name("pingora-test".into())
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

    // ---- 5. drive with reqwest ----
    let client = reqwest::blocking::Client::builder()
        .timeout(Duration::from_secs(2))
        .build()
        .unwrap();
    let deadline = Instant::now() + Duration::from_secs(8);

    // mock upstream must be alive first (proves the test is wired right)
    let mock_health = format!("http://{mock_addr}/healthz");
    assert!(
        wait_until_200(&client, &mock_health, deadline),
        "mock upstream never became healthy"
    );

    // admin /healthz on admin_bind
    let admin_health = format!("http://{admin_addr}/healthz");
    assert!(
        wait_until_200(&client, &admin_health, deadline),
        "admin /healthz never became healthy"
    );
    let admin_body = client.get(&admin_health).send().unwrap().text().unwrap();
    assert!(admin_body.contains("\"status\":\"ok\""));

    // proxy: GET /api/echo through gateway should reach mock
    let proxied = format!("http://{bind_addr}/api/echo");
    let mut got_proxy = false;
    while Instant::now() < deadline {
        match client.get(&proxied).send() {
            Ok(resp) if resp.status().is_success() => {
                let text = resp.text().unwrap_or_default();
                assert!(
                    text.contains("\"path\":\"/api/echo\""),
                    "expected echoed path in body, got {text}"
                );
                got_proxy = true;
                break;
            }
            _ => thread::sleep(Duration::from_millis(50)),
        }
    }
    assert!(got_proxy, "gateway never proxied successfully to mock");

    // proxy: unknown route returns 404
    let unknown = format!("http://{bind_addr}/not-a-route");
    let resp = client.get(&unknown).send().expect("send");
    assert_eq!(resp.status().as_u16(), 404);

    // proxy injects x-request-id into the downstream response
    let resp = client.get(&proxied).send().expect("send");
    let id = resp
        .headers()
        .get("x-request-id")
        .expect("x-request-id header")
        .to_str()
        .unwrap()
        .to_string();
    assert_eq!(id.len(), 36, "expected uuid v4 string in x-request-id");

    // The Pingora and admin threads outlive the test; the process exits
    // when cargo test's runner tears down. That's intentional.
}
