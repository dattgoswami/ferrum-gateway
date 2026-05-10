# Ferrum Gateway — Architecture

This document is the design anchor for every implementation phase. It captures
the product boundary, the crate layout, the dependency direction, the mapping
from Pingora and Zuul concepts to Ferrum Gateway modules, the Ferrum adapter
boundary, and the data-plane vs admin-plane decision.

The reading order assumes you have already read `../spec.md`.

---

## 1. Product boundary

Ferrum Gateway is one product with two layers:

- **Generic gateway core.** HTTP routing, upstream selection, auth, rate
  limits, body limits, timeouts, retries, circuit breakers, streaming
  proxying, JSON logs, metrics, tracing, request context. Sufficient as a
  standalone service gateway for normal Web2 traffic.
- **Agent-native control layer.** LLM provider routing, token/cost budgets,
  MCP/tool policy, approval hooks, session/run IDs, tool-call events, agent
  audit trails, Ferrum adapters. Optional. Plugged into the core through
  extension points and events.

**Hard architectural rule.** The generic core compiles, tests, and runs
without the LLM, MCP, or Ferrum crates. The core does not know Ferrum,
agents, MCP, or token billing exist. It exposes traits and event types only.

---

## 2. Crate layout

```
ferrum-gateway/
  Cargo.toml                            # workspace root
  crates/
    ferrum-gateway-core/                # generic gateway primitives
      src/
        lib.rs
        config.rs
        error.rs
        request_context.rs
        routing.rs
        auth.rs
        rate_limit.rs
        resilience/                     # timeouts, retries, circuit breaker
        observability.rs
        events.rs
    ferrum-gateway-server/              # binary: pingora + axum admin
      src/
        main.rs
        pingora_service.rs
        admin.rs
    ferrum-gateway-llm/                 # optional: provider routing, usage
      src/
        lib.rs
        provider.rs
        openai_compat.rs
        policy.rs
        usage.rs
    ferrum-gateway-mcp/                 # optional: tool policy, MCP inspection
      src/
        lib.rs
        policy.rs
        proxy.rs
        approvals.rs
    ferrum-gateway-ferrum/              # optional: Ferrum stack adapters
      src/
        lib.rs
        axon.rs
        tokengate.rs
        mcp.rs
        relay.rs
  config/
    gateway.example.toml
  examples/
    mock-upstream/
    mock-llm/
    mock-mcp/
  tests/integration/
  docs/
    architecture.md                     # this file
    config.md                           # Phase 1
    agent-control-plane.md              # Phase 6+
    failure-modes.md                    # Phase 5+
```

Phase 1 may consolidate `core` and `server` into a smaller starting layout,
but the **module boundaries above are mandatory** even if collapsed into
fewer crates.

### Dependency direction (one-way)

```
server ──► core
llm    ──► core
mcp    ──► core
ferrum ──► core, and ──► llm/mcp adapter traits where needed
core   ──► (no agent/Ferrum-specific crates)
```

`ferrum-gateway-core` must not depend on `-llm`, `-mcp`, or `-ferrum`.
Violating this direction is a build-breaking architectural defect.

---

## 3. Pingora concept map

Source references:
`pingora/pingora-proxy/examples/gateway.rs`,
`pingora/pingora-proxy/examples/load_balancer.rs`,
`pingora/pingora-proxy/examples/rate_limiter.rs`,
`pingora/docs/quick_start.md`,
`pingora/docs/user_guide/index.md`.

| Pingora concept | Ferrum Gateway equivalent | Notes |
| --- | --- | --- |
| `pingora_core::server::Server` | `ferrum-gateway-server::main` | Owns config parsing, signal handling, daemonization, graceful upgrade. We pass `Opt::parse_args()` so Pingora's CLI flags (`-c`, `-d`, `-u`) work alongside our `--config`. |
| `pingora_core::server::configuration::Opt` | reused as-is | No need to reinvent CLI parsing for the data plane. |
| pingora `Service` (`http_proxy_service`) | `pingora_service.rs` registers one service per data-plane bind | Service hosts the `ProxyHttp` impl. |
| `ProxyHttp` trait | core filter pipeline traits | We will *not* implement `ProxyHttp` directly in user code paths. The server crate implements `ProxyHttp` and delegates each phase to core traits so the pipeline is testable without Pingora. |
| `ProxyHttp::request_filter` | inbound stage (`AuthFilter`, `RateLimitFilter`, `BodyLimitFilter`, route match) | Returns `Ok(true)` to short-circuit (e.g. 401, 429, 413). |
| `ProxyHttp::upstream_peer` | endpoint stage upstream selection | Returns `HttpPeer` chosen from the route's upstream pool. |
| `ProxyHttp::upstream_request_filter` | outbound-to-origin stage | Adds gateway headers (`x-ferrum-request-id`, `x-ferrum-route-id`), redacts inbound `authorization` if rewriting. |
| `ProxyHttp::response_filter` | outbound-from-origin stage | Adds response headers, records metrics, emits events. |
| `ProxyHttp::logging` | observability stage | Final JSON log line + audit event emission. |
| `pingora_core::upstreams::peer::HttpPeer` | upstream peer construction | TLS / SNI / scheme selected from route config. |
| `pingora_load_balancing::LoadBalancer<RoundRobin>` | route upstream pool | Phase 2 uses round-robin; weighted variants land in Phase 5. |
| `pingora_load_balancing::health_check::TcpHealthCheck` | passive/active health checks | Wired through `background_service`. |
| `pingora_core::services::background::background_service` | health-check and metering background tasks | Provides `Arc<LoadBalancer>` to the proxy service. |
| `pingora_limits::rate::Rate` | rate-limit primitive | Used by `RateLimitFilter`. Per-key, per-route, per-tenant scopes are mapped to distinct `Rate` keys in core. |
| `pingora_prometheus::prometheus_http_service` | **not used** as the public metrics endpoint | We host `/metrics` on the axum admin service so admin endpoints share one listener (see §6). The Pingora prometheus service remains an option if we want metrics on a third bind. |
| `pingora_core::listeners::tls::TlsSettings` | upstream / downstream TLS | Phase 1 binds plaintext only; TLS enabled later. |
| Graceful upgrade (`SIGQUIT` + `-u`) | inherited free | Worth documenting in `docs/failure-modes.md` later. |
| Streaming proxying | inherited free | Pingora streams request and response bodies by default; we must avoid any code path that reads the full body into memory. |

### Filter pipeline implementation

Borrow Zuul's *stages* but keep the Rust shape static:

```text
Inbound ─► Endpoint ─► Outbound ─► Logging
   │          │           │           │
   ▼          ▼           ▼           ▼
 Auth       Upstream    Response    JSON log
 BodyLimit  selection   headers     metric record
 Match      Proxy /     Usage       event emit
 RateLimit  LLM / MCP   headers
```

`ProxyHttp::request_filter` runs the inbound stage. `ProxyHttp::upstream_peer`
+ `upstream_request_filter` run the endpoint stage. `ProxyHttp::response_filter`
runs the outbound stage. `ProxyHttp::logging` runs the logging stage. The
error stage is realized by Pingora returning `Result<...>` from each phase
plus a central error-classification helper in core.

Static Rust traits are sufficient. We do **not** build dynamic Java-style
filter loading.

---

## 4. Zuul concept map

Source references:
`zuul/zuul-core/src/main/java/com/netflix/zuul/context/SessionContext.java`,
`zuul/zuul-core/src/main/java/com/netflix/zuul/passport/PassportState.java`,
`zuul/zuul-core/src/main/java/com/netflix/zuul/filters/endpoint/ProxyEndpoint.java`,
`zuul/zuul-core/src/main/java/com/netflix/zuul/filters/ZuulFilter.java`,
`zuul/zuul-core/src/main/java/com/netflix/zuul/filters/FilterType.java`,
`zuul/zuul-core/src/main/java/com/netflix/zuul/origins/Origin.java`.

| Zuul concept | Ferrum Gateway equivalent | Notes |
| --- | --- | --- |
| `SessionContext` (untyped `HashMap<String, Object>`) | `RequestContext` struct in `ferrum-gateway-core::request_context` | Strongly typed fields (`request_id`, `session_id`, `run_id`, `route_id`, `api_key_id`, `tenant_id`, `started_at`, `attempts`) plus an `attributes: HashMap<String, serde_json::Value>` for extensions. Pingora `ProxyHttp::CTX` carries `RequestContext`. |
| `Passport` / `PassportState` enum (IN_REQ_*, OUT_REQ_*, IN_RESP_*, OUT_RESP_*, FILTERS_*, ORIGIN_*) | `tracing` span events keyed off matching state names, plus the `RequestAttempt` lifecycle | We do not need every Zuul state. We adopt the categories: inbound headers received, route matched, auth decided, rate-limit decided, upstream attempt started/finished, response headers received, response sent, finished/failed. |
| `RequestAttempt` / `RequestAttempts` | `RequestContext::attempts: Vec<RequestAttempt>` | Each retry / fallback adds an entry recording upstream, status, latency, error. |
| `ZuulFilter` + `FilterType` (`IN_BOUND`, `END_POINT`, `OUT_BOUND`, `ERROR`) | static traits in core (`InboundFilter`, `EndpointHandler`, `OutboundFilter`, `ErrorHandler`) | No dynamic loading. Configuration binds policies to routes, not classes. |
| `ProxyEndpoint` (origin selection, retries, timeouts, attempt tracking) | endpoint stage in core: `EndpointHandler` + resilience submodule | Covers proxy / LLM / MCP endpoint kinds via an enum-dispatched handler. |
| `Origin` / `OriginName` | route upstream pool config + `pingora_load_balancing::Backend` | Origin abstraction is config-only; Pingora's backend type is the runtime form. |
| `OriginManager` | route registry (`ferrum-gateway-core::routing`) | Resolves a matched route to its upstream pool. |
| Filter executions / errors recorded in `SessionContext` | `RequestContext::attempts` + `events::GatewayEvent` stream | Keeps the same observability without the untyped map. |
| Brownout / cancel flags | explicit fields on `RequestContext` only when needed | Avoid carrying every Zuul flag forward; add when a phase requires it. |

### `RequestContext` shape (anchor for Phase 1)

```rust
pub struct RequestContext {
    pub request_id: Uuid,
    pub session_id: Option<String>,
    pub run_id: Option<String>,
    pub route_id: Option<String>,
    pub api_key_id: Option<String>,
    pub tenant_id: Option<String>,
    pub started_at: Instant,
    pub attempts: Vec<RequestAttempt>,
    pub attributes: HashMap<String, serde_json::Value>,
}
```

This becomes Pingora's `type CTX = RequestContext` in the server crate's
`ProxyHttp` impl.

---

## 5. Ferrum adapter boundary

`ferrum-gateway-core` emits `GatewayEvent` values through a generic event sink
trait. It never imports `ferrum-*` crates and never spells the words
"tokengate", "axon", "ferrum-mcp", or "ferrum-memory".

```rust
pub trait EventSink: Send + Sync {
    fn emit(&self, event: GatewayEvent);
}

pub enum GatewayEventType {
    RequestStarted, RouteMatched, AuthDecision, RateLimitDecision,
    UpstreamAttemptStarted, UpstreamAttemptFinished,
    ModelSelected, ModelUsageRecorded,
    ToolPolicyDecision, ToolCallStarted, ToolCallFinished,
    BudgetDecision,
    RequestFinished, RequestFailed,
}
```

Built-in core sinks: stdout JSON logger, in-memory ring buffer (for the local
admin endpoint).

`ferrum-gateway-ferrum` provides additional sink/adapter implementations:

| Ferrum component | Adapter role | Phase |
| --- | --- | --- |
| `ferrum-core` | shared error / log / tracing conventions, optional `Error` re-export | optional after core stable |
| `tokengate` | usage event sink (`/v1/events`-shaped POST), budget query client | Phase 7 |
| `axon` | provider implementation behind the LLM crate's `Provider` trait | Phase 6 demo |
| `ferrum-mcp` / `ferrum-mcp-crypto` | governed MCP upstream target | Phase 8 |
| `ferrum-relay` | async job handoff sink | later |
| `ferrum-memory` | episode / audit event persistence sink | later |
| `ferrum-evals` | eval event and score sink | later |

Every adapter is feature-gated. The `ferrum-gateway-server` binary builds
without any `ferrum-*` feature and produces a working generic gateway.

---

## 6. Data plane vs admin plane decision

**Question.** Should the data plane use Pingora directly, and should admin
endpoints (`/healthz`, `/readyz`, `/metrics`, future `/admin/*`) live in the
Pingora service or in a separate `axum`/`hyper` service?

**Decision.**

- **Data plane: Pingora directly.** Pingora's `ProxyHttp` is purpose-built for
  the proxy, streaming, and connection-pooling shape Ferrum Gateway needs.
  The spec names Pingora as the preferred data-plane choice. Rebuilding this
  on top of `hyper` would lose battle-tested streaming, graceful upgrade,
  load-balancing, and health-check primitives.
- **Admin plane: a small separate `axum` service** bound to `admin_bind`
  (default `127.0.0.1:8081`). It serves `/healthz`, `/readyz`, `/metrics`,
  and future read-only `/admin/*` routes. The Pingora data-plane service does
  not host these.

**Why a separate admin listener.**

1. **Surface area separation.** Admin can default to localhost while the data
   plane binds publicly. Mistakes in route config can never expose admin.
2. **Ergonomics.** `/admin/*` will grow into typed JSON handlers (route dump,
   in-memory event ring, dynamic config later). axum's typed extractors and
   JSON responses are a better fit than `ProxyHttp::request_filter`
   short-circuits and manual `ResponseHeader::build`.
3. **Operational independence.** A wedged data-plane service must not block
   `/healthz` or `/metrics` scrapes. Two listeners give us that for free.
4. **Test isolation.** Admin handlers are pure axum, testable with `tower::ServiceExt`
   and no Pingora server bootstrap.

**Why not `pingora_prometheus::prometheus_http_service`.**

It is a fine option, and we'll keep it on the table. We're choosing not to use
it so that all admin concerns share one listener and one auth model. If
constraints change (e.g. we want metrics from inside the Pingora process for
zero-copy integration), this is a swappable decision.

**Implementation sketch (Phase 2+).**

```text
ferrum-gateway-server::main
├── Pingora Server::new(Some(Opt::parse_args()))
│   └── http_proxy_service(..., FerrumProxy { core })
│       └── add_tcp(server.bind)
└── tokio::spawn(axum_admin_app(core).listen(server.admin_bind))
```

`FerrumProxy` is the single `ProxyHttp` impl; it delegates each phase to core
traits driven by the matched route. The axum admin app holds an `Arc<CoreState>`
shared with the Pingora service so `/metrics` and `/admin/routes` see the same
counters and route table.

---

## 7. Request lifecycle

```text
client ── HTTP ──► Pingora listener
                       │
                       ▼  (ProxyHttp::request_filter)
                  ┌──── Inbound stage ────┐
                  │ assign request_id     │
                  │ parse session/run     │
                  │ match route           │
                  │ enforce body limit    │
                  │ auth decision         │
                  │ rate-limit decision   │
                  └──── short-circuit? ───┘
                       │ no
                       ▼  (ProxyHttp::upstream_peer)
                  ┌──── Endpoint stage ───┐
                  │ select upstream       │
                  │ apply timeout         │
                  │ proxy / LLM / MCP     │
                  │ retry on safe failure │
                  │ circuit-breaker check │
                  └───────────────────────┘
                       │
                       ▼  (ProxyHttp::response_filter)
                  ┌──── Outbound stage ───┐
                  │ add x-ferrum-* headers│
                  │ extract usage (LLM)   │
                  │ record metrics        │
                  │ emit GatewayEvents    │
                  └───────────────────────┘
                       │
                       ▼  (ProxyHttp::logging)
                  ┌──── Logging stage ────┐
                  │ JSON log line         │
                  │ trace span close      │
                  │ audit event emit      │
                  └───────────────────────┘
                       │
                       ▼
                     client

(parallel) admin axum service ── /healthz, /readyz, /metrics, /admin/*
```

Errors at any stage are routed to a common error handler that classifies them
into a small enum (`Auth`, `RateLimit`, `BodyTooLarge`, `RouteNotFound`,
`Timeout`, `UpstreamUnavailable`, `BudgetExceeded`, `PolicyDenied`,
`Internal`) and emits a `RequestFailed` event before producing a safe HTTP
response.

---

## 8. Streaming guarantees

LLM SSE, chunked HTTP, and MCP streamable HTTP must not be buffered.

- We rely on Pingora's native streaming proxy. We do **not** override
  `request_body_filter` / `response_body_filter` to accumulate full bodies.
- `kind = "llm"` routes with `streaming = true` skip any body-buffering hook.
  Usage extraction for streamed responses is deferred or done on the final
  chunk; estimation is acceptable as a fallback.
- MCP routes enforce policy on request **headers and a peeked JSON-RPC envelope**,
  never by reading the full body into a `String`.
- Streaming routes do not retry mid-stream. Retry is only safe before the
  first response byte is sent to the client.

These are testable invariants; Phase 4 adds an SSE integration test that
asserts incremental chunk arrival.

---

## 9. Security posture

Surfaced here because it constrains the architecture, not just the
implementation.

- API keys compared in constant time, never logged.
- Default redaction list: `authorization`, `cookie`, `set-cookie`, `x-api-key`,
  `api-key`, configured provider API key headers, plus user-defined.
- Body logging disabled by default at every stage.
- Body limits enforced before proxying.
- Per-route timeout enforced by Pingora upstream + a core watchdog.
- Retries: only configured idempotent methods/statuses, never streaming.
- Upstream URLs validated at config-load time. SSRF protections come later
  for any dynamic destination feature.
- Admin endpoints bind to localhost by default.
- Tool policy: default-deny unknown tools; explicit allow list; protected
  paths (`.env`, `.env.*`, `.git/**`, `.ssh/**`, `**/*secret*`) blocked.

---

## 10. Observability

Logs, metrics, and traces are first-class core concerns.

- **Logs.** JSON in production mode (`tracing-subscriber` JSON format). Fields:
  `timestamp`, `level`, `service`, `request_id`, `route_id`, `method`, `path`,
  `status`, `duration_ms`, `upstream`, `retry_count`, `error_kind`.
- **Metrics.** Prometheus on the axum admin service. Counters and histograms
  for request count by route/status, request duration by route, upstream
  attempt count by route/upstream/status, rate-limit allow/reject, circuit
  breaker state, in-flight requests. LLM and tool metrics live in their
  respective crates and register against the same registry.
- **Traces.** `tracing` spans for request, route match, upstream attempt,
  provider call, tool call. Optional OTLP export later. Ferrum-compatible
  fields when reasonable: `ferrum.request_id`, `ferrum.route_id`,
  `ferrum.session_id`, `ferrum.run_id`, `ferrum.tool_call.name`,
  `ferrum.model.provider`, `ferrum.model.name`.

---

## 11. Testing strategy

- Unit tests in core for config parsing, routing, auth, rate-limit math,
  resilience state machines, policy decisions.
- Integration tests with mock upstreams (axum-based) for end-to-end proxy
  behavior.
- Streaming integration test with a mock SSE endpoint that emits chunks on a
  delay; assert the client sees them incrementally.
- LLM tests with a mock OpenAI-compatible provider.
- MCP tests with a mock JSON-RPC server.
- No external network in the normal `cargo test --workspace` run.

---

## 12. Open architectural questions (deferred)

These intentionally do not need answers to start Phase 1.

- Hot config reload signal handling: SIGHUP vs admin endpoint vs both.
- Per-tenant quotas: shared-state design once we add multiple data-plane
  threads (Pingora workers).
- TLS termination at the gateway vs upstream-only TLS.
- Distributed rate-limiting backend (out of MVP).
- OTLP exporter selection.

---

## 13. References used

- `pingora/README.md`, `pingora/docs/quick_start.md`,
  `pingora/docs/user_guide/index.md`,
  `pingora/pingora-proxy/examples/gateway.rs`,
  `pingora/pingora-proxy/examples/load_balancer.rs`,
  `pingora/pingora-proxy/examples/rate_limiter.rs`.
- `zuul/README.md`,
  `zuul/zuul-core/src/main/java/com/netflix/zuul/context/SessionContext.java`,
  `zuul/zuul-core/src/main/java/com/netflix/zuul/passport/PassportState.java`,
  `zuul/zuul-core/src/main/java/com/netflix/zuul/filters/endpoint/ProxyEndpoint.java`.
- `../spec.md`.

We treat the Pingora and Zuul repos as read-only references. Code is original;
patterns are borrowed.
