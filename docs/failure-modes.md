# Failure Modes

Ferrum Gateway has a small, explicit resilience surface:

- request body rejection before proxying;
- API-key auth before rate-limit and upstream selection;
- token-bucket rate limits;
- per-route upstream timeouts;
- bounded retries on connect-level failures for idempotent, non-streaming
  requests;
- passive circuit breakers keyed by `(route, upstream)`;
- Prometheus counters and structured access logs for each decision.

Streaming routes never retry. Once a response byte has moved downstream, the
gateway preserves the stream instead of trying to rewind the client.

## Behavior Matrix

| Situation | Response | Main metric label |
| --- | --- | --- |
| No route matched | `404 no route matched` | `gateway_rejections_total{reason="unmatched"}` |
| Missing API key | `401` | `reason="auth_missing"` |
| Bad API key | `403` | `reason="auth_bad"` |
| Body over `body_limit_bytes` | `413` | `reason="body_too_large"` |
| Rate limit exceeded | `429` + `retry-after` | `reason="rate_limited"` |
| Empty upstream pool | `503 no upstream available` | `reason="no_upstream"` |
| Connect failure, no retry left | `502` | `outcome="connect_error"` |
| Upstream timeout | `504 upstream timeout` | `reason="timeout"` |
| All candidate breakers open | `503 upstream circuit open` | `reason="circuit_open"` |
| LLM providers exhausted | `502` | `reason="llm_all_providers_failed"` |
| MCP policy rejection | HTTP `200` JSON-RPC error | `reason="mcp_*"` |

## Local Scenario Config

These scenarios use only the bundled `mock-upstream`.

Start the mock:

```bash
cargo run -p mock-upstream
```

Create a temporary gateway config:

```bash
cat > /tmp/ferrum-failure-modes.toml <<'EOF'
[server]
bind = "0.0.0.0:8080"
admin_bind = "127.0.0.1:8081"
service_name = "ferrum-gateway-failure-demo"
log_format = "pretty"

[[routes]]
id = "slow"
match.path_prefix = "/api/slow"
match.methods = ["GET"]
upstreams = ["http://127.0.0.1:9090"]
timeout_ms = 80

[[routes]]
id = "retry-to-good"
match.path_prefix = "/retry"
match.methods = ["GET"]
upstreams = ["http://127.0.0.1:59999", "http://127.0.0.1:9090"]
strip_prefix = "/retry"
timeout_ms = 1000

[routes.retries]
max_attempts = 1
retry_on_methods = ["GET"]

[[routes]]
id = "limited"
match.path_prefix = "/limited"
match.methods = ["GET"]
upstreams = ["http://127.0.0.1:9090"]
strip_prefix = "/limited"
auth = "api-key"
rate_limit = "tight"
timeout_ms = 1000

[[routes]]
id = "breaker"
match.path_prefix = "/breaker"
match.methods = ["GET"]
upstreams = ["http://127.0.0.1:59998"]
strip_prefix = "/breaker"
timeout_ms = 200
circuit_breaker = "demo"

[auth.api_keys]
demo = "fgw_demo_key_replace_me"

[rate_limits.tight]
requests_per_second = 1
burst = 1
scope = "api_key"

[circuit_breakers.demo]
failure_threshold = 1
success_threshold = 1
open_window_ms = 30000
EOF
```

Start the gateway:

```bash
cargo run -p ferrum-gateway-server -- --config /tmp/ferrum-failure-modes.toml
```

## Slow Upstream

The `slow` route has an 80 ms timeout. The mock sleeps for 500 ms:

```bash
curl -i "http://127.0.0.1:8080/api/slow?ms=500"
```

Expected:

- status `504`;
- body `upstream timeout`;
- rejection metric with `reason="timeout"`;
- upstream attempt metric with `outcome="timeout"`.

Inspect:

```bash
curl -s http://127.0.0.1:8081/metrics | grep -E \
  'gateway_rejections_total|gateway_upstream_attempts_total'
```

## Failing Upstream With Retry

The `retry-to-good` route first tries an unused local port, then retries the
second peer. The request is idempotent and non-streaming, so it can retry:

```bash
curl -i "http://127.0.0.1:8080/retry/api/echo"
```

Expected:

- final status `200`;
- one failed attempt to `127.0.0.1:59999`;
- one successful retry to `127.0.0.1:9090`;
- `gateway_retries_total{route="retry-to-good",reason="connect_error"}`.

Inspect:

```bash
curl -s http://127.0.0.1:8081/metrics | grep -E \
  'gateway_retries_total|gateway_upstream_attempts_total'
```

## Rate Limit

The `limited` route allows one request burst and one request per second per API
key:

```bash
for i in $(seq 1 4); do
  curl -s -o /dev/null -w "%{http_code}\n" \
    -H 'x-api-key: fgw_demo_key_replace_me' \
    http://127.0.0.1:8080/limited/api/echo
done
```

Expected:

- the first request usually returns `200`;
- subsequent immediate requests return `429`;
- responses include `retry-after`;
- `gateway_rejections_total{route="limited",reason="rate_limited"}`.

## Circuit Breaker

The `breaker` route points only at an unused local port. Its breaker trips
after one connect failure:

```bash
curl -i "http://127.0.0.1:8080/breaker/api/echo"
curl -i "http://127.0.0.1:8080/breaker/api/echo"
```

Expected:

- first request returns `502` and records a connect failure;
- second request returns `503 upstream circuit open`;
- metrics include `gateway_circuit_breaker_decisions_total` with
  `decision="deny"`;
- rejection metric includes `reason="circuit_open"`.

After `open_window_ms`, the breaker admits a half-open probe. A successful
probe closes the breaker; a failed probe opens it again.

## Retry Rules

Retries are intentionally conservative. A retry is allowed only when:

- route retry config permits another attempt;
- the request is not streaming;
- the method is idempotent or explicitly listed in `retry_on_methods`;
- at least one candidate peer is not circuit-open;
- the failure is a connect-level failure or timeout before response bytes are
  committed.

HTTP-status retry is not implemented in this slice. Retrying after response
headers/body begin would require buffering or a downstream retry protocol, both
of which would weaken the streaming guarantee.

## Metrics To Watch

```text
gateway_rejections_total{route,reason}
gateway_retries_total{route,reason}
gateway_upstream_attempts_total{route,upstream,outcome}
gateway_circuit_breaker_decisions_total{route,decision}
gateway_request_duration_ms{route}
gateway_inflight_requests
```

The integration test `crates/ferrum-gateway-server/tests/resilience.rs` is the
executable reference for timeout, retry, no-retry, and circuit-breaker behavior.
