# Ferrum Gateway — Configuration Reference

This document is the field-by-field reference for the gateway's TOML
configuration file. All examples below correspond to keys validated by
`ferrum-gateway-core`. The example file at
`config/gateway.example.toml` exercises every section.

> **Secrets:** API keys and provider credentials must come from the
> environment, not be committed to `config/`. The example file uses
> obvious placeholders (`fgw_demo_key_replace_me`).

## File shape

```toml
[server]               # required
[[routes]]             # required (>= 0)
[auth.api_keys]        # optional, required if any route uses auth = "api-key"
[rate_limits.<name>]   # optional, referenced by route.rate_limit
[llm.providers]        # optional (Phase 6+)
[llm.policies.<name>]  # optional (Phase 6+)
[mcp.policy]           # optional (Phase 8+)
```

Validation is fail-fast: the first error wins, with a field-named
message. Boot exits with code `1` on any error.

---

## `[server]`

| Field | Type | Required | Notes |
| --- | --- | :---: | --- |
| `bind` | `"host:port"` | yes | Public data-plane listener (Pingora). |
| `admin_bind` | `"host:port"` | yes | Admin/control plane listener (axum). Bind to `127.0.0.1` in production. |
| `service_name` | string | no | Default `"ferrum-gateway"`. Appears in logs as `service`. |
| `log_format` | `"pretty"` \| `"json"` | no | Default `pretty`. Use `json` in production. |

---

## `[[routes]]`

Routes are evaluated **first-match-wins** in declaration order. A route
matches when *all* configured criteria match (host AND path_prefix AND
methods AND headers).

| Field | Type | Required | Notes |
| --- | --- | :---: | --- |
| `id` | string | yes | Unique. Appears as a metric/log label. |
| `kind` | `"http"` \| `"llm"` \| `"mcp"` | no | Default `"http"`. Only `"http"` is routed today (Phase 3). |
| `match.host` | string | no | Lowercased on match. |
| `match.path_prefix` | string | no | Must start with `/`. |
| `match.methods` | `[string]` | no | Uppercased ASCII (`"GET"`, `"POST"`, …). |
| `match.headers` | map\<string, string\> | no | Exact-value AND match. |
| `upstreams` | `[url]` | yes for HTTP | http(s) only. Currently round-robin. |
| `strip_prefix` | string | no | Stripped from the upstream-side request URI only. |
| `timeout_ms` | u64 | no | (0, 600_000]. Phase 5 enforces. |
| `body_limit_bytes` | u64 | no | > 0. Enforced today against `Content-Length`. |
| `auth` | `"none"` \| `"api-key"` | no | Phase 3 vocabulary. `"api-key"` requires at least one entry under `[auth.api_keys]`. |
| `rate_limit` | string | no | Name of an entry under `[rate_limits.<name>]`. |
| `streaming` | bool | no | Opt the route into incremental upstream→downstream proxying (SSE, chunked, MCP streamable HTTP). See [Streaming](#streaming) below. |
| `retries.*` | — | no | Phase 5. |
| `llm_policy` | string | required when `kind = "llm"` | Phase 6+. |

### Route examples

```toml
[[routes]]
id = "api-users"
match.path_prefix = "/api/users"
match.methods = ["GET", "POST"]
upstreams = ["http://127.0.0.1:9101"]
strip_prefix = "/api/users"
auth = "api-key"
rate_limit = "standard"
body_limit_bytes = 1048576
timeout_ms = 1500
```

---

## `[auth.api_keys]`

A map of human-friendly key id → secret value.

```toml
[auth.api_keys]
demo = "fgw_demo_key_replace_me"
ci   = "fgw_ci_key_replace_me"
```

Behavior:

- Keys are loaded once at boot, hashed against a process-local random
  salt, and looked up by hash. Plaintext is not retained beyond boot
  and is never logged.
- Two header sources are accepted, in this precedence:
  1. `x-api-key: <secret>`
  2. `Authorization: Bearer <secret>`
- The matched key id is attached to the request context as
  `api_key_id` and used as a rate-limit scope key when policy is
  `scope = "api_key"`.
- `Authorization`, `x-api-key`, `api-key`, `cookie`, `set-cookie`,
  `proxy-authorization`, and common provider-key headers are
  classified as **sensitive** by
  `ferrum-gateway-core::redact::SENSITIVE_HEADERS` and are never
  logged.

Failure modes:

| Situation | Response |
| --- | --- |
| route requires api-key, no header present | `401 missing api key` |
| route requires api-key, value not in `[auth.api_keys]` | `403 invalid api key` |
| route declares `auth = "api-key"` and `[auth.api_keys]` is empty | boot fails with `routes[i].auth: invalid value "api-key" (route requires api-key auth but [auth.api_keys] is empty)` |

---

## `[rate_limits.<name>]`

Token-bucket policies. A route opts in by name via `route.rate_limit`.

| Field | Type | Required | Notes |
| --- | --- | :---: | --- |
| `requests_per_second` | u32 | yes | Refill rate. > 0. |
| `burst` | u32 | no | Bucket capacity. `0` means "use rps as capacity"; otherwise must be ≥ rps. |
| `scope` | `"api_key"` \| `"route"` \| `"tenant"` \| `"global"` | no | Default `"api_key"`. Determines the bucket key. |

```toml
[rate_limits.standard]
requests_per_second = 20
burst = 40
scope = "api_key"
```

### Scope semantics

| Scope | Bucket key |
| --- | --- |
| `api_key` | matched `api_key_id`, or sentinel `_anon` when unauthenticated |
| `route` | route id |
| `tenant` | `x-tenant-id` request header (lowercased), or `_default` |
| `global` | singleton `_global` |

### Behavior on deny

A 429 is returned with:

- `retry-after: <seconds>` — `ceil(retry_after_ms / 1000)`, minimum `1`.
- body: `rate limited\n`.

The bucket-eviction policy is **not** implemented in Phase 3. Long-lived
gateways with high-cardinality keys will see unbounded memory growth in
the rate-limiter map; revisit during hardening.

---

## Body size limits

`route.body_limit_bytes` enforces an upper bound on declared
`Content-Length`. Rejection: `413 request body too large: declared X
bytes exceeds limit Y`.

Phase 3 limitation: **chunked uploads** (no `Content-Length`) are not
checked. The streaming-aware byte cap remains an open item; track it
alongside the streaming feature work below.

---

## Streaming

Setting `streaming = true` on a route opts that route into incremental
proxying for the response body. Use it for any path whose response is a
long-lived stream:

- **Server-Sent Events** (`text/event-stream`)
- **HTTP/1.1 chunked transfer encoding** for long-running plain
  responses
- **MCP streamable HTTP** (Phase 8 reuses this same plumbing)
- **OpenAI-compatible `stream: true` chat completions** (Phase 6 reuses
  this plumbing)

### What the gateway does

1. Each upstream chunk is forwarded to the downstream client in the
   `response_body_filter` hook **without buffering**. The gateway never
   collects the whole body before flushing.
2. No body-buffering hook (compression, transcoding, content rewrite)
   is enabled on streaming routes. The default Pingora response
   compression module is registered disabled.
3. The route's `streaming` flag is propagated into the per-request
   context (`ProxyCtx::streaming`) and is part of the access log:

   ```text
   request{... route_id="stream-sse" status=200 streaming=true chunks=12 ...}
   ```

   The `chunks` count comes from `response_body_filter` and can be used
   to verify in production that responses are actually arriving in
   pieces rather than as one big buffered body.
4. Phase 3 metrics (`gateway_requests_total`,
   `gateway_request_duration_ms`) still record streaming requests; the
   duration includes the entire stream lifetime.

### Demo

Two endpoints in the bundled `mock-upstream` exercise the path:

```bash
# 1) start mock-upstream and the gateway
cargo run -p mock-upstream
cargo run -p ferrum-gateway-server -- --config config/gateway.example.toml

# 2) SSE — five events at 80 ms each
curl -N "http://127.0.0.1:8080/sse?count=5&interval_ms=80"

# 3) chunked transfer-encoding — same shape, plain text
curl -N "http://127.0.0.1:8080/chunked?count=5&interval_ms=80"
```

Use `curl -N` to defer curl's own buffering and watch chunks arrive in
real time. The integration test
`crates/ferrum-gateway-server/tests/streaming.rs` does the same thing
over a raw TCP socket and asserts that successive reads are spaced by
≥ 40 ms — a deterministic check that the response body is not coalesced
into one buffer somewhere in the pipeline.

### Retries and streaming

Streaming and retries are **mutually exclusive**. The gateway records
the route's `streaming = true` flag in `ctx.streaming` before any
upstream peer is selected; the future retry path (Phase 5) must not
re-issue a streaming request once chunks have begun flowing
downstream — there is no way to "rewind" the client. This is a hard
guarantee, called out in `crates/ferrum-gateway-server/src/proxy.rs`.

A request that enters the gateway, matches a streaming route, then
fails *before* the upstream is contacted (e.g. body-limit, auth,
rate-limit) is rejected exactly like any other request — these are
pre-upstream policy decisions and have nothing to do with retry.

### Operational guidance

- Set `timeout_ms` on streaming routes to a deliberately large value
  (e.g. 60_000+) — the timeout bounds the total stream lifetime, not
  per-chunk idle time.
- Avoid combining `body_limit_bytes` with streaming routes unless you
  need it: the limit applies to the *request* body's `Content-Length`
  and is unrelated to the response body, but a future chunked-upload
  cap (deferred from Phase 3) will also affect streaming requests.
- Do not enable compression modules on streaming routes; gzip framing
  would force the gateway to buffer the entire response.

---

## `[llm]`

Validated in Phase 1; not yet routed (Phase 6+). See
[`README.md`](../README.md) and `spec.md` for the schema.

---

## `[mcp.policy]`

Validated in Phase 1; not yet enforced (Phase 8+).

---

## Observability surfaces

| Endpoint | Method | Description |
| --- | --- | --- |
| `<bind>/<your-route>` | per route | Proxied user traffic. |
| `<admin_bind>/healthz` | GET | `{"status":"ok",…}`. |
| `<admin_bind>/readyz` | GET | `{"status":"ready"}`. |
| `<admin_bind>/metrics` | GET | Prometheus text exposition format. |

Metric names exposed today:

- `gateway_requests_total{route, method, status}` — counter
- `gateway_rejections_total{route, reason}` — counter, where `reason ∈
  {unmatched, auth_missing, auth_bad, body_too_large, rate_limited,
  no_upstream}`
- `gateway_request_duration_ms{route}` — histogram (ms)
- `gateway_inflight_requests` — gauge

The `route` label uses `_unmatched` when no route matched.
