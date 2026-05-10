//! Phase 3 integration test: API-key auth, rate limit, body limit, /metrics.
//!
//! Boots a mock upstream + admin axum + Pingora data plane on
//! ephemeral ports, then drives the gateway with `reqwest::blocking`
//! to exercise each rejection path and the metrics surface.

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
    // `tight` rate-limit: 1 rps, burst 2, route-scoped (so the test
    // doesn't need an api-key burning down a per-key bucket).
    format!(
        r#"
[server]
bind = "{bind}"
admin_bind = "{admin_bind}"
service_name = "ferrum-gateway-phase3"
log_format = "pretty"

[[routes]]
id = "guarded-echo"
match.path_prefix = "/api/echo"
match.methods = ["GET", "POST"]
upstreams = ["http://{mock_addr}"]
auth = "api-key"
rate_limit = "tight"
body_limit_bytes = 256

[auth.api_keys]
demo = "fgw_demo_key"

[rate_limits.tight]
requests_per_second = 1
burst = 2
scope = "route"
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

fn wait_until_status(
    client: &reqwest::blocking::Client,
    url: &str,
    expect: u16,
    deadline: Instant,
) -> bool {
    while Instant::now() < deadline {
        if let Ok(resp) = client.get(url).send() {
            if resp.status().as_u16() == expect {
                return true;
            }
        }
        thread::sleep(Duration::from_millis(30));
    }
    false
}

#[test]
fn phase3_auth_rate_limit_body_limit_metrics() {
    let mock_port = pick_free_port();
    let bind_port = pick_free_port();
    let admin_port = pick_free_port();
    let mock_addr: SocketAddr = format!("127.0.0.1:{mock_port}").parse().unwrap();
    let bind_addr: SocketAddr = format!("127.0.0.1:{bind_port}").parse().unwrap();
    let admin_addr: SocketAddr = format!("127.0.0.1:{admin_port}").parse().unwrap();

    // ---- 1. mock upstream on its own thread+runtime ----
    thread::Builder::new()
        .name("mock-upstream-phase3".into())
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

    // ---- 4. Pingora data plane ----
    let proxy_state = state.clone();
    thread::Builder::new()
        .name("pingora-phase3".into())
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

    // ---- 5. drive ----
    let client = reqwest::blocking::Client::builder()
        .timeout(Duration::from_secs(2))
        .build()
        .unwrap();
    let deadline = Instant::now() + Duration::from_secs(8);

    // Mock + admin must come up first.
    let mock_health = format!("http://{mock_addr}/healthz");
    assert!(
        wait_until_200(&client, &mock_health, deadline),
        "mock upstream never healthy"
    );
    let admin_health = format!("http://{admin_addr}/healthz");
    assert!(
        wait_until_200(&client, &admin_health, deadline),
        "admin /healthz never healthy"
    );

    // The guarded route is up once it can return 401 to an unauth'd GET.
    let guarded = format!("http://{bind_addr}/api/echo");
    assert!(
        wait_until_status(&client, &guarded, 401, deadline),
        "gateway never returned 401 on guarded route"
    );

    // ---- A. missing key → 401 ----
    let resp = client.get(&guarded).send().unwrap();
    assert_eq!(resp.status().as_u16(), 401);

    // ---- B. wrong key → 403 ----
    let resp = client
        .get(&guarded)
        .header("x-api-key", "wrong")
        .send()
        .unwrap();
    assert_eq!(resp.status().as_u16(), 403);

    // ---- C. correct key → 200 (one request, room left for one more burst) ----
    let resp = client
        .get(&guarded)
        .header("x-api-key", "fgw_demo_key")
        .send()
        .unwrap();
    assert_eq!(resp.status().as_u16(), 200);

    // ---- D. body too large → 413 ----
    // body limit 256; send 1024 bytes with a valid key so we trip the
    // body-limit gate, not auth. Body-limit is checked before auth, so
    // we don't strictly need a key, but a real client would send one.
    let big_body = vec![b'x'; 1024];
    let resp = client
        .post(&guarded)
        .header("x-api-key", "fgw_demo_key")
        .header("content-type", "application/octet-stream")
        .body(big_body)
        .send()
        .unwrap();
    assert_eq!(resp.status().as_u16(), 413);

    // ---- E. drive over the rate limit until at least one 429 ----
    // burst=2 minus the one we used in step C means we should see a
    // 429 within ~6 attempts. Scope is route-wide so unauth and
    // auth requests share the same bucket.
    let mut saw_429 = false;
    for _ in 0..30 {
        let r = client
            .get(&guarded)
            .header("x-api-key", "fgw_demo_key")
            .send()
            .unwrap();
        if r.status().as_u16() == 429 {
            // Retry-After must be present and parse as a positive integer.
            let ra = r
                .headers()
                .get("retry-after")
                .and_then(|v| v.to_str().ok())
                .and_then(|s| s.parse::<u64>().ok())
                .expect("retry-after header");
            assert!(ra >= 1, "retry-after = {ra}");
            saw_429 = true;
            break;
        }
        thread::sleep(Duration::from_millis(20));
    }
    assert!(saw_429, "expected at least one 429 from rate limit");

    // ---- F. /metrics exposes counters ----
    let metrics_url = format!("http://{admin_addr}/metrics");
    let body = client.get(&metrics_url).send().unwrap().text().unwrap();
    assert!(
        body.contains("gateway_requests_total"),
        "metrics body missing gateway_requests_total: {body}"
    );
    assert!(
        body.contains("reason=\"auth_missing\""),
        "metrics body missing auth_missing rejection: {body}"
    );
    assert!(
        body.contains("reason=\"auth_bad\""),
        "metrics body missing auth_bad rejection: {body}"
    );
    assert!(
        body.contains("reason=\"body_too_large\""),
        "metrics body missing body_too_large rejection: {body}"
    );
    assert!(
        body.contains("reason=\"rate_limited\""),
        "metrics body missing rate_limited rejection: {body}"
    );
    assert!(
        body.contains("route=\"guarded-echo\""),
        "metrics body missing guarded-echo route label: {body}"
    );
}
