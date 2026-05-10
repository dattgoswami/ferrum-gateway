# Agent Control Plane (Phase 6+)

The generic gateway core (Phases 0–5) does not know that LLMs, agents,
or tools exist. The agent control plane is layered on top of it as
optional crates that depend on the core and plug into the data plane
through extension points the server crate already owns.

This document covers the **LLM module** as it lands in Phase 6. MCP
governance (Phase 8) and tokengate-compatible budget metering
(Phase 7) follow the same crate-boundary rule.

---

## Crate boundary

| Crate | May depend on | Owns |
| --- | --- | --- |
| `ferrum-gateway-core` | nothing in this product | events trait, in-memory sink, label-keyed metric families, generic config |
| `ferrum-gateway-llm` | `ferrum-gateway-core` only | provider/policy registries, OpenAI-compatible types, `LlmExecutor` |
| `ferrum-gateway-server` | `core` + `llm` (optional wiring) | Pingora glue, LLM dispatch in `request_filter` |
| `ferrum-gateway-mcp` | `core` only (Phase 8) | MCP policy + tool gate |
| `ferrum-gateway-ferrum` | `core` + `llm` + `mcp` adapters | Ferrum-specific event sinks |

The hard rule: **the core compiles and runs without the LLM, MCP, or
Ferrum crates**. Only the server crate composes them.

---

## Provider / policy mental model

```
[[llm.providers]]              # an upstream HTTP endpoint
  id = "axon-local"
  kind = "openai-compatible"
  base_url = "http://127.0.0.1:9201"
  default_model = "axon-sim"
  api_key_env = "ANTHROPIC_API_KEY"   # optional; resolved at boot

[llm.policies.default-chat]    # a routing decision
  primary = "axon-local"
  fallbacks = ["openai-paid"]
  timeout_ms = 30000
  max_input_tokens = 100000
  max_output_tokens = 4096

[[routes]]                     # a route binds a path to a policy
  id = "openai-compatible-chat"
  kind = "llm"
  match.path_prefix = "/v1/chat/completions"
  llm_policy = "default-chat"
```

`Policy::provider_chain()` returns `[primary, fallbacks…]` in order;
the executor walks it.

---

## Code path

```
client POST /v1/chat/completions
    │
    ▼
Pingora::request_filter (proxy.rs)
    ├─ route match  →  CompiledRoute { kind: Llm, ... }
    ├─ body-limit gate, auth gate, rate-limit gate (shared with HTTP routes)
    ├─ if route.kind == Llm  →  GatewayProxy::handle_llm
    │
    ▼ (handle_llm)
read_request_body_capped(body_limit_bytes)
    │
peek_request(&body) → ChatCompletionPeek { stream: Some(true|false), ... }
    │
    ├─ stream == false  →  LlmExecutor::execute_nonstreaming
    │       walks chain → reqwest POST → bytes() → extract_usage()
    │       writes headers + buffered body
    │
    └─ stream == true   →  LlmExecutor::execute_streaming
            walks chain → reqwest POST → check status →
            commit at headers; pump bytes_stream() chunk-by-chunk
            via session.write_response_body(Some(chunk), false)
```

Headers attached on success:

* `content-type` — passed through from upstream (or `text/event-stream`
  for streaming when upstream omits it)
* `cache-control: no-cache` — streaming only
* `x-ferrum-request-id` — UUID v4
* `x-ferrum-route-id` — matched route id
* `x-ferrum-upstream` — winning provider id

---

## Fallback rules

Phase 6 falls over to the next provider in the chain on:

* connect error (`reqwest.is_connect()`)
* deadline exceeded — `policy.timeout` per attempt
* upstream HTTP status `>= 500`

It does **not** fall over on:

* HTTP 4xx — these are usually request-shape errors; failing the same
  body against a different provider just adds latency.
* downstream client disconnects mid-stream.

### Pre-byte fallback only (streaming)

For `stream: true`, the executor only walks the chain while no body
bytes have been observed downstream:

| Phase of streaming request | Fallback eligible? |
| --- | --- |
| building outbound request | yes |
| awaiting upstream response headers | yes |
| `response.status() >= 500`, headers received | yes |
| upstream sent first body byte to gateway | **no, committed** |
| client received first body byte | **no, committed** |

This is the same constraint Phase 4 imposes on retries: once the
client sees bytes, there is no rewind.

Mid-stream upstream errors are logged and propagated as a clean
end-of-response on the downstream side (`write_response_body(None,
true)`); they do not retry.

---

## Usage extraction

Strict pass-through. The executor never estimates tokens in Phase 6.

When a non-streaming response includes an OpenAI-style `usage` block:

```json
{
  "usage": { "prompt_tokens": 7, "completion_tokens": 13, "total_tokens": 20 }
}
```

…the executor:

1. Increments `gateway_llm_tokens_total{kind="prompt"|"completion"}` by
   the reported counts.
2. Emits a `ModelUsageRecorded` event carrying the same fields plus
   `provider`, `model`, and `estimated: false`.

For streaming, a placeholder `ModelUsageRecorded` event is emitted at
header time with all token fields `null` so consumers see a stable
event shape regardless of streaming. Real streaming usage extraction
(parsing the SSE `data:` frames for a final usage chunk) is deferred
to Phase 7 alongside budget enforcement.

---

## Events

| Event type | When emitted (Phase 6) | Source |
| --- | --- | --- |
| `ModelSelected` | each provider attempt, before send | LLM executor |
| `ModelUsageRecorded` | non-streaming success or streaming header-commit | LLM executor |
| `RequestFinished` | LLM dispatch completed (any status ≤ 4xx) | server |
| `RequestFailed` | all-providers-failed | server |

The default sink is a bounded in-memory ring buffer
(`InMemoryEventSink`, capacity from `[events] in_memory_capacity`).
Phase 7 adds a tokengate-compatible HTTP transport sink as an
additional implementation of the same `EventSink` trait.

The server publishes via `Arc<dyn EventSink>` on `GatewayState`. The
trait is synchronous and fire-and-forget; the data plane never blocks
on event emission.

---

## Metrics

```
gateway_llm_requests_total{route, provider, status}
gateway_llm_provider_attempts_total{route, provider, outcome}
    outcome ∈ {success, timeout, connect_error, upstream_error}
gateway_llm_tokens_total{route, provider, model, kind}
    kind ∈ {prompt, completion}
gateway_rejections_total{route, reason="llm_all_providers_failed"}
```

Status-based rejection labels stay small on purpose. Adding a new
outcome or rejection reason is a breaking dashboard change.

---

## Operational notes

* The LLM executor is built once at boot and held in `GatewayState.llm
  : Option<Arc<LlmExecutor>>`. It is `None` when no `[llm.providers]`
  are configured — generic-only deployments pay no LLM cost.
* `reqwest::Client` is reused across all providers; per-request
  timeout comes from `Policy::timeout`, not a client-wide deadline.
* Streaming + retries are mutually exclusive — Phase 5's hard rule
  applies here too. The streaming dispatch path never invokes
  Pingora's retry machinery.
* `kind = "anthropic-compatible"` providers parse and validate but the
  Phase 6 executor refuses to dispatch to them
  (`ExecError::UnsupportedProviderKind`). Wiring lands in Phase 7+.

---

## Executable spec

* `crates/ferrum-gateway-llm/src/executor.rs` — unit tests for chain
  walk, success short-circuit, timeout/connect/5xx fallback, and
  unsupported provider kind.
* `crates/ferrum-gateway-server/tests/llm.rs` — non-streaming success
  + fallback + generic-HTTP regression.
* `crates/ferrum-gateway-server/tests/llm_streaming.rs` — SSE
  pass-through, pre-byte streaming fallback, all-providers-failed →
  502.

---

## Phase 7 — Budgets & metering

Phase 7 closes the loop on agent-traffic governance: typed usage events,
per-(api_key | session | run) token budgets, and an optional
tokengate-compatible HTTP sink.

### Schema — `UsageEvent`

A typed companion to `GatewayEvent`, shaped 1:1 to tokengate's
`POST /v1/events` body:

```json
{
  "events": [{
    "api_key_id": "<uuid or sentinel>",
    "model": "axon-sim",
    "input_tokens": 7,
    "output_tokens": 13,
    "request_id": "<uuid v4>",
    "timestamp": "2026-05-09T12:00:00.000Z",
    "session_id": "<optional>",
    "run_id": "<optional>",
    "cost_usd": "<optional decimal-as-string, never set by gateway>"
  }]
}
```

Lives in `ferrum-gateway-core::usage`. Two synchronous default sinks
ship with core: `NoopUsageSink` and a bounded `InMemoryUsageSink` ring
buffer (used by tests + the future `/admin/usage` endpoint).

### Budget tracker

`ferrum-gateway-llm::budget::BudgetTracker` is an in-process
accumulator keyed by `(policy_id, scope, scope_value)`. State is wiped
at restart by design — tokengate is the system of record for billing.

Two operations:

1. **Pre-call** (`would_exceed`): if `committed + estimate > limit`,
   the executor returns `ExecError::BudgetExceeded` and the gateway
   responds **`402 Payment Required`** with body
   `{"error":"budget_exceeded","scope":"<run|session|api_key>","limit":N,"observed":N}`
   and the header `x-ferrum-budget-exceeded: 1`.
2. **Post-call** (`record`): adds the actual reported tokens
   (`prompt_tokens + completion_tokens` from the provider's `usage`
   block) to the bucket.

The pre-call estimate is conservative: `policy.max_input_tokens +
policy.max_output_tokens`. When neither is set the pre-call gate is
effectively disabled (only the post-call accumulator runs); operators
that want strict enforcement must declare both limits on the policy.

Scope identifiers come from request headers:

| Scope     | Header                  | Fallback |
| --------- | ----------------------- | -------- |
| `api_key` | (api-key auth identity) | `_anon`  |
| `session` | `x-ferrum-session-id`   | `_anon`  |
| `run`     | `x-ferrum-run-id`       | `_anon`  |

The `_anon` sentinel keeps a single bucket per policy when no header is
provided; this prevents an unconfigured client from silently bypassing
the cap.

### Tokengate sink (optional adapter)

`ferrum-gateway-ferrum::tokengate::TokengateSink` is the only `UsageSink`
that talks to a real metering service in Phase 7. It is built and
spawned by the server crate when `[metering.tokengate]` is present in
config. It runs on a dedicated multi-thread tokio runtime kept alive
for the gateway's lifetime, separate from Pingora and the admin
runtime.

Operating contract:

* **Non-blocking publish**: synchronous `try_send` only. On queue-full
  the event is dropped and `gateway_metering_events_total{outcome="dropped"}`
  is incremented. The LLM dispatch path is never blocked.
* **Bounded batching**: the worker assembles up to `batch_size` events
  or waits at most `flush_interval_ms`, whichever comes first, and
  POSTs the batch to `{endpoint}/v1/events` with
  `Authorization: Bearer <api_key>` (resolved at boot from
  `api_key_env`).
* **Backoff on failure**: 100 ms → 1 s → 5 s, capped. After three
  consecutive failures the sink reports unhealthy.
* **Lenient default** (`required = false`): a sink failure or a
  shut-down tokengate never fails the user request.
* **Strict mode** (`required = true`): the gateway refuses LLM
  dispatch when the sink is unhealthy and returns
  `503 metering_required` with body
  `{"error":"metering_required"}` and
  `gateway_rejections_total{reason="metering_required"}`.

### Configuration

```toml
[llm.budgets.run-cap]
scope = "run"            # api_key | session | run
max_total_tokens = 100000

[llm.policies.default-chat]
primary = "axon-local"
fallbacks = ["anthropic-fallback"]
max_input_tokens = 100000
max_output_tokens = 4096
budget = "run-cap"        # references the named budget block

# Optional metering transport.
[metering.tokengate]
endpoint = "http://127.0.0.1:9300"
api_key_env = "TOKENGATE_API_KEY"
queue_capacity = 1024
batch_size = 32
flush_interval_ms = 1000
request_timeout_ms = 5000
required = false
```

### Demo workflow

```bash
cargo run -p mock-tokengate -- --bind 127.0.0.1:9300 &
cargo run -p mock-llm -- --bind 127.0.0.1:9201 --profile axon-local &
cargo run -p ferrum-gateway-server -- --config config/gateway.example.toml &

# Drive an LLM call with a run identifier.
curl -sS -X POST http://127.0.0.1:8080/v1/chat/completions \
  -H 'content-type: application/json' \
  -H 'x-ferrum-run-id: run-demo-1' \
  -d '{"model":"axon-sim","messages":[{"role":"user","content":"hi"}]}'

# Inspect events received by the mock tokengate.
curl -s http://127.0.0.1:9300/_test/seen | jq .
```

### Streaming usage extraction

`ferrum-gateway-llm::streaming_usage::TokenAccumulator` wraps the
upstream byte stream and observes each chunk *as it ships downstream*.
It scans for SSE `data: {...usage:{...}}` frames (chunked-tolerant, no
buffering) and stores the latest cumulative totals. After the stream
ends the executor's `finalize_streaming` publishes one `UsageEvent`
with the captured numbers and debits the budget bucket.

### Metric vocabulary (Phase 7 additions)

```
gateway_budget_decisions_total{policy, scope, decision}
    decision ∈ {allow, deny}
gateway_metering_events_total{sink, outcome}
    outcome ∈ {accepted, dropped, failed, flushed}
gateway_rejections_total{route, reason="budget_exceeded"}
gateway_rejections_total{route, reason="metering_required"}
```

### Executable spec

* `crates/ferrum-gateway-core/src/usage.rs` — schema + sink + budget
  primitives, with serialize-shape and ring-buffer tests.
* `crates/ferrum-gateway-llm/src/budget.rs` — pre-call estimate gate,
  post-call accumulator, scope-keying tests.
* `crates/ferrum-gateway-llm/src/streaming_usage.rs` — chunk-split,
  CRLF, ignored-line tests for the SSE accumulator.
* `crates/ferrum-gateway-llm/src/executor.rs` — pre/post-call wiring,
  publish path, finalize_streaming.
* `crates/ferrum-gateway-ferrum/src/tokengate.rs` — bounded async
  worker, payload shape, queue-full path.
* `crates/ferrum-gateway-server/tests/budget.rs` — 402 on budget
  exceeded, allow on under-cap.
* `crates/ferrum-gateway-server/tests/tokengate.rs` — happy path
  (events reach mock), lenient sink down (200), strict sink down (503).

---

## Phase 8 — MCP / Tool Governance

### Goal

Govern agent tool traffic the same way the gateway already governs
ordinary HTTP and LLM traffic. A `kind = "mcp"` route accepts JSON-RPC
2.0 `tools/call` requests, evaluates an allow / deny / approval-required
policy plus a sensitive-path guard, and forwards (or rejects) toward a
configured MCP upstream — emitting audit events for every decision.

The generic gateway core stays untouched: it admits `RouteKind::Mcp` in
the router and exposes a `tool_policy` / `tool_call_outcome` label
vocabulary, but knows nothing about MCP semantics. The
`ferrum-gateway-mcp` crate owns policy, parsing, and forwarding.

### Decision flow

```
incoming POST /mcp body
  └─ jsonrpc::parse
       ├─ ParseError                      → 200 + JSON-RPC error -32600
       ├─ method == "tools/call"
       │    ├─ deny_list match            → 200 + JSON-RPC error -32001
       │    ├─ approval_required match    → 200 + JSON-RPC error -32002
       │    ├─ allow_list / default-allow → path guard
       │    │    ├─ violating arg path    → 200 + JSON-RPC error -32003
       │    │    └─ ok                    → forward to upstream
       │    └─ default-deny / default-approval → as above
       └─ other method (tools/list, initialize, notifications/*, …)
            ├─ safe                       → forward
            └─ falls through to default_action
```

HTTP status is **200** for every gateway-decided outcome — the
JSON-RPC layer carries the failure (`error.code`). This matches how
MCP clients typically parse responses and avoids confusing
intermediaries that retry on non-2xx.

### JSON-RPC error codes

```
-32001  policy_denied        deny_tools or default_action = deny
-32002  approval_required    approval_required list match / default
-32003  protected_path       path guard caught a sensitive arg
-32004  upstream_unavailable transport error before any byte
-32600  invalid_request      malformed body / not JSON-RPC
```

`error.data` carries the matched `tool`, `pattern`, and `reason` so
clients and audit pipelines can react programmatically.

### Path guard

The guard scans `tools/call.params.arguments` recursively. String
values stored under any of these keys are checked against the
configured glob patterns:

```
path, file, file_path, filepath, cwd, workspace, directory, dir
paths[*], files[*]
```

Glob dialect (small, dependency-free):

* `*`  — zero or more chars not crossing `/`
* `**` — zero or more chars including `/`
* `**/` (special) — zero or more `/`-terminated components, including none
* `?`  — exactly one non-`/` char

Default protections recommended in the example config:

```
.env, .env.*, .git/**, .ssh/**, **/*secret*
```

The guard is a **policy hint**, not a substitute for upstream-side
path validation: it does not resolve symlinks or `..`, and it does
not consult the upstream's actual workspace roots. The upstream MCP
server still owns final authorization.

### Header surface

Forwarded responses:
```
x-ferrum-request-id, x-ferrum-route-id, x-ferrum-upstream
```
Rejected responses additionally carry:
```
x-ferrum-mcp-rejection: <mcp_denied | mcp_approval_required |
                         mcp_protected_path | mcp_bad_request |
                         mcp_upstream_error>
```

### Event vocabulary (Phase 8 additions)

The existing `GatewayEventType` enum already lists the relevant
variants; Phase 8 emits them through `ferrum-gateway-mcp`:

| Event type            | When                                  |
|-----------------------|---------------------------------------|
| `ToolPolicyDecision`  | every policy/path-guard decision      |
| `ToolCallStarted`     | just before forwarding a `tools/call` |
| `ToolCallFinished`    | after upstream success or failure     |
| `RequestFinished`     | top-level outcome on the MCP route    |

Every event carries `request_id` plus, when supplied via headers,
`session_id` and `run_id` (`x-ferrum-session-id`,
`x-ferrum-run-id`).

### Metric vocabulary (Phase 8 additions)

```
gateway_tool_policy_decisions_total{route, tool, decision}
    decision ∈ {allow, deny, approval_required, protected_path}
gateway_tool_calls_total{route, tool, outcome}
    outcome ∈ {forwarded, upstream_error, timeout, bad_request}
gateway_rejections_total{route, reason="mcp_denied"}
gateway_rejections_total{route, reason="mcp_approval_required"}
gateway_rejections_total{route, reason="mcp_protected_path"}
gateway_rejections_total{route, reason="mcp_bad_request"}
gateway_rejections_total{route, reason="mcp_upstream_error"}
```

### Demo workflow

```bash
# Start the mock MCP upstream (records every received call).
cargo run -p mock-mcp -- --bind 127.0.0.1:9400 &
# Boot the gateway against the example config.
cargo run -p ferrum-gateway-server -- --config config/gateway.example.toml &

# Allowed: forwarded to the upstream.
curl -sS -X POST http://127.0.0.1:8080/mcp \
  -H 'content-type: application/json' \
  -H 'x-ferrum-run-id: run-demo-1' \
  -d '{"jsonrpc":"2.0","id":1,"method":"tools/call",
       "params":{"name":"coding/read_file","arguments":{"path":"src/lib.rs"}}}'

# Denied: 200 + JSON-RPC error, never touches upstream.
curl -sS -X POST http://127.0.0.1:8080/mcp \
  -H 'content-type: application/json' \
  -d '{"jsonrpc":"2.0","id":2,"method":"tools/call",
       "params":{"name":"secrets/read","arguments":{}}}'

# Approval required.
curl -sS -X POST http://127.0.0.1:8080/mcp \
  -H 'content-type: application/json' \
  -d '{"jsonrpc":"2.0","id":3,"method":"tools/call",
       "params":{"name":"coding/write_file","arguments":{"path":"out.txt","content":"hi"}}}'

# Protected path: 200 + -32003 even though coding/read_file is allowed.
curl -sS -X POST http://127.0.0.1:8080/mcp \
  -H 'content-type: application/json' \
  -d '{"jsonrpc":"2.0","id":4,"method":"tools/call",
       "params":{"name":"coding/read_file","arguments":{"path":".env"}}}'

# Inspect what reached the upstream.
curl -s http://127.0.0.1:9400/_test/seen | jq .
# Inspect tool metrics.
curl -s http://127.0.0.1:8081/metrics | grep gateway_tool_
```

### Out of scope (Phase 8 MVP)

* Persistent approval workflow — the gateway returns "approval
  required" inline; orchestrating a human-in-the-loop is left to a
  later phase (likely a small admin endpoint + queue).
* Streaming MCP `text/event-stream` responses — the executor reads
  the full upstream body. Streaming framing can layer on without
  changing the policy or path-guard surface.
* Per-route MCP policy override — the per-route field
  (`mcp_policy = "<name>"`) is reserved in the schema but Phase 8
  uses only the global `[mcp.policy]` block.
* Symlink resolution / `..` traversal canonicalization — the guard
  is a policy hint; the upstream MCP server still owns final
  authorization.

### Executable spec

* `crates/ferrum-gateway-mcp/src/jsonrpc.rs` — request parsing +
  error envelope shape; rejects batch arrays, bad versions.
* `crates/ferrum-gateway-mcp/src/tools_call.rs` — `tools/call` shape
  extraction tests.
* `crates/ferrum-gateway-mcp/src/policy.rs` — decision-order tests
  (deny > approval > allow > default), safe-method allowlist.
* `crates/ferrum-gateway-mcp/src/path_guard.rs` — glob matcher tests
  (literal, `*`, `**`, `**/`, `?`), nested-object scan, array-key
  scan, normalization.
* `crates/ferrum-gateway-mcp/src/executor.rs` — async tests for
  deny / approval / protected-path / parse-error / upstream-error.
* `crates/ferrum-gateway-server/tests/mcp.rs` — end-to-end allow /
  deny / approval / `.env` / `.git/HEAD` paths through Pingora,
  with metric and audit-event assertions.
