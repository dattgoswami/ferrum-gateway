//! Pingora glue. Implements [`ProxyHttp`] for the generic HTTP gateway.
//!
//! Phase 2 scope: route by host/path/method, pick a peer round-robin from
//! the route's upstream pool, optionally strip a path prefix, attach a
//! request id, emit one structured access log per request.
//!
//! Phase 3 scope additions, applied in order after route match:
//!   1. Body-limit gate (declared `Content-Length` only).
//!   2. API-key auth gate (when route declares `auth = "api-key"`).
//!   3. Per-route rate-limit gate (token bucket).
//! Each gate updates `gateway_rejections_total{route,reason}` on deny.
//! Successful requests update `gateway_requests_total{route,method,status}`
//! and `gateway_request_duration_ms{route}` from `logging`.
//!
//! Phase 4 scope additions:
//!   * `streaming = true` route flag is propagated into [`ProxyCtx`]
//!     and exposed on the access log. Pingora's default `ProxyHttp`
//!     wiring already streams response bodies chunk-by-chunk; the
//!     gateway preserves that by leaving `body` untouched in
//!     `response_body_filter`.
//!
//! Phase 5 scope additions:
//!   * Per-route timeout — applied to each upstream peer via
//!     `PeerOptions::{connection_timeout, total_connection_timeout,
//!     read_timeout}` in `upstream_peer`. On timeout `fail_to_proxy`
//!     translates Pingora's `ConnectTimedout`/`ReadTimedout` into a
//!     controlled 504 with `gateway_rejections_total{reason="timeout"}`.
//!   * Bounded retries on connect-level failures (`fail_to_connect`,
//!     `error_while_proxy`) for idempotent methods only, gated by
//!     `ctx.streaming == false`, attempt budget, and the per-route
//!     circuit breaker (see core's `should_retry_on_connect`).
//!   * Circuit breaker is consulted in `upstream_peer` before peer
//!     selection. If every candidate peer is open, the gateway emits
//!     a 503 with `reason="circuit_open"`; on attempt outcomes the
//!     breaker is updated in the success and failure hooks.
//!   * Each upstream attempt is recorded on `RequestContext.attempts`.
//!
//! HTTP-status-based retry is **not** implemented in Phase 5 by
//! design (see `docs/failure-modes.md`).

use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use bytes::Bytes;
use ferrum_gateway_core::{
    build_scope_key, check_content_length, metrics::cb_decision, rejection,
    should_retry_on_connect, AttemptOutcome, AuthDecision, BodyLimitDecision,
    CircuitBreakerDecision, CircuitBreakerSet, GatewayEvent, GatewayEventType, RateLimitDecision,
    RequestAttempt, RequestContext, RetryDecision, RetryPolicy, RetryReason, RouteKind,
};
use ferrum_gateway_llm::{
    peek_request, BudgetScopeValues, ExecError, LlmResponse, LlmStreamingResponse,
};
use ferrum_gateway_mcp::{McpOutcome, McpScope};
use futures::StreamExt;
use pingora_core::upstreams::peer::HttpPeer;
use pingora_core::{Error, ErrorType};
use pingora_http::{RequestHeader, ResponseHeader};
use pingora_proxy::{ProxyHttp, Session};
use serde_json::json;
use tracing::{info, warn};

use crate::state::{GatewayState, RouteRuntime};

const REQUEST_ID_HEADER: &str = "x-request-id";

#[derive(Default)]
pub struct ProxyCtx {
    pub rc: Option<RequestContext>,
    pub upstream_host: Option<String>,
    pub upstream_port: Option<u16>,
    pub upstream_tls: bool,
    pub upstream_sni: Option<String>,
    pub status: Option<u16>,
    pub matched: bool,
    pub api_key_id: Option<String>,
    pub rejection_reason: Option<&'static str>,
    pub streaming: bool,
    pub chunks_seen: u32,
    /// Phase 5 — uppercase method, cached so retry decisions don't
    /// re-derive it.
    pub method_upper: String,
    /// Phase 5 — true if [`is_idempotent`] returned true for the
    /// downstream method *or* if the route's retry policy explicitly
    /// listed it.
    pub method_retryable: bool,
    /// Per-attempt timeout, copied from `RouteRuntime::timeout`.
    pub timeout: Option<Duration>,
    /// Compiled retry policy for this route. Default-constructed (no
    /// retries) when no route was matched.
    pub retry: RetryPolicy,
    /// Per-(route, upstream) breaker if the route configured one.
    pub circuit_breaker: Option<Arc<CircuitBreakerSet>>,
    /// Counters surfaced in the access log.
    pub retry_count: u32,
}

pub struct GatewayProxy {
    pub state: Arc<GatewayState>,
}

impl GatewayProxy {
    pub fn new(state: Arc<GatewayState>) -> Self {
        Self { state }
    }

    /// Phase 6 — LLM dispatch entry point. Runs entirely inside
    /// `request_filter` (returns `Ok(true)` to skip Pingora's upstream
    /// pipeline). Reads the request body up to the route's
    /// `body_limit_bytes` (default 4 MiB), peeks the JSON for the
    /// `stream` flag, then walks the policy's provider chain via
    /// [`LlmExecutor`].
    async fn handle_llm(
        &self,
        session: &mut Session,
        ctx: &mut ProxyCtx,
        route_id: &str,
        runtime: &RouteRuntime,
    ) -> pingora_core::Result<bool> {
        // Required by the route validator; if missing here, treat as a
        // programmer error and surface a 500.
        let Some(policy_id) = runtime.llm_policy.clone() else {
            return self
                .respond_llm_error(session, ctx, 500, "llm route missing policy", None)
                .await;
        };

        // The executor is `Some` whenever any provider is configured.
        // Validation already guarantees that an LLM route can only
        // exist when `[llm.providers]` is non-empty.
        let Some(executor) = self.state.llm.clone() else {
            return self
                .respond_llm_error(
                    session,
                    ctx,
                    503,
                    "llm route configured but no providers wired",
                    None,
                )
                .await;
        };

        // Drain the request body. Phase 3's body-limit gate has already
        // rejected oversized declared `Content-Length` for this route;
        // here we cap the *streamed* total at the same limit so a
        // chunked body can't bypass it.
        let cap = runtime
            .body_limit_bytes
            .unwrap_or(LLM_DEFAULT_BODY_LIMIT_BYTES);
        let body = match read_request_body_capped(session, cap).await {
            Ok(b) => b,
            Err(BodyReadError::TooLarge) => {
                ctx.rejection_reason = Some(rejection::BODY_TOO_LARGE);
                return self
                    .respond_llm_error(
                        session,
                        ctx,
                        413,
                        "llm request body too large",
                        Some("body_too_large"),
                    )
                    .await;
            }
            Err(BodyReadError::Io) => {
                return self
                    .respond_llm_error(session, ctx, 400, "failed to read request body", None)
                    .await;
            }
        };

        // Phase 7 — strict-metering gate. When operators have opted in
        // via `[metering.tokengate].required = true`, refuse to dispatch
        // an LLM call until the metering sink has reported at least one
        // healthy flush.
        if self.state.metering_strict {
            let healthy = self
                .state
                .tokengate
                .as_ref()
                .map(|t| t.is_healthy())
                .unwrap_or(false);
            if !healthy {
                ctx.rejection_reason = Some(rejection::METERING_REQUIRED);
                ctx.status = Some(503);
                let _ = session
                    .respond_error_with_body(
                        503,
                        Bytes::from_static(b"{\"error\":\"metering_required\"}\n"),
                    )
                    .await;
                return Ok(true);
            }
        }

        // Peek the JSON body for `stream`. We don't reject malformed
        // JSON outright — a 4xx is still useful so client sees a
        // structured error instead of an opaque 502.
        let peek = peek_request(&body);
        let want_stream = peek.as_ref().and_then(|p| p.stream).unwrap_or(false);

        ctx.streaming = want_stream;

        let request_id = ctx.rc.as_ref().map(|r| r.request_id);
        let request_id_str = ctx
            .rc
            .as_ref()
            .map(|r| r.request_id_str())
            .unwrap_or_default();
        let scope_values = scope_values_from_ctx(ctx);

        if want_stream {
            return self
                .handle_llm_streaming(
                    session,
                    ctx,
                    route_id,
                    &policy_id,
                    body,
                    request_id,
                    &request_id_str,
                    &scope_values,
                )
                .await;
        }

        match executor
            .execute_nonstreaming(route_id, &policy_id, body, request_id, &scope_values)
            .await
        {
            Ok(LlmResponse {
                provider_id,
                status,
                content_type,
                body,
            }) => {
                ctx.status = Some(status);
                self.state
                    .metrics
                    .observe_llm_request(route_id, &provider_id, status);
                let mut header = match ResponseHeader::build(status, None) {
                    Ok(h) => h,
                    Err(e) => {
                        return Err(Error::because(
                            ErrorType::InternalError,
                            "build llm response header",
                            e,
                        ));
                    }
                };
                if let Some(ct) = content_type {
                    let _ = header.insert_header("content-type", ct);
                }
                let _ = header.insert_header("x-ferrum-request-id", &request_id_str);
                let _ = header.insert_header("x-ferrum-route-id", route_id);
                let _ = header.insert_header("x-ferrum-upstream", &provider_id);
                let _ = header.insert_header("content-length", body.len().to_string());
                session.set_keepalive(None);
                session
                    .write_response_header(Box::new(header), false)
                    .await?;
                let _ = session.write_response_body(Some(body), true).await;
                self.state.events.publish(GatewayEvent::new(
                    GatewayEventType::RequestFinished,
                    request_id,
                    Some(route_id.to_string()),
                    json!({
                        "provider": provider_id,
                        "status": status,
                        "kind": "llm",
                    }),
                ));
                Ok(true)
            }
            Err(ExecError::AllProvidersFailed { policy, attempts }) => {
                let attempt_count = attempts.len();
                warn!(
                    route = route_id,
                    policy = %policy,
                    attempts = attempt_count,
                    "llm: all providers failed"
                );
                ctx.rejection_reason = Some(rejection::LLM_ALL_PROVIDERS_FAILED);
                ctx.status = Some(502);
                self.state.events.publish(GatewayEvent::new(
                    GatewayEventType::RequestFailed,
                    request_id,
                    Some(route_id.to_string()),
                    json!({
                        "policy": policy,
                        "attempts": attempt_count,
                        "kind": "llm",
                    }),
                ));
                let _ = session
                    .respond_error_with_body(502, Bytes::from_static(b"all providers failed\n"))
                    .await;
                Ok(true)
            }
            Err(ExecError::BudgetExceeded {
                policy,
                scope,
                scope_value,
                limit,
                observed,
            }) => {
                self.respond_budget_exceeded(
                    session,
                    ctx,
                    request_id,
                    route_id,
                    &policy,
                    scope.as_str(),
                    &scope_value,
                    limit,
                    observed,
                )
                .await
            }
            Err(other) => {
                warn!(route = route_id, error = %other, "llm: dispatch error");
                self.respond_llm_error(session, ctx, 500, "llm dispatch error", None)
                    .await
            }
        }
    }

    /// Streaming LLM dispatch. Pre-byte fallback only — once an
    /// upstream's response headers arrive, we commit and pump bytes
    /// through Pingora chunk-by-chunk.
    async fn handle_llm_streaming(
        &self,
        session: &mut Session,
        ctx: &mut ProxyCtx,
        route_id: &str,
        policy_id: &str,
        body: Bytes,
        request_id: Option<uuid::Uuid>,
        request_id_str: &str,
        scope_values: &BudgetScopeValues,
    ) -> pingora_core::Result<bool> {
        let executor = self
            .state
            .llm
            .clone()
            .expect("llm executor presence checked before streaming dispatch");

        let stream_resp = match executor
            .execute_streaming(route_id, policy_id, body, request_id, scope_values)
            .await
        {
            Ok(resp) => resp,
            Err(ExecError::AllProvidersFailed { policy, attempts }) => {
                let attempt_count = attempts.len();
                warn!(
                    route = route_id,
                    policy = %policy,
                    attempts = attempt_count,
                    "llm streaming: all providers failed"
                );
                ctx.rejection_reason = Some(rejection::LLM_ALL_PROVIDERS_FAILED);
                ctx.status = Some(502);
                self.state.events.publish(GatewayEvent::new(
                    GatewayEventType::RequestFailed,
                    request_id,
                    Some(route_id.to_string()),
                    json!({
                        "policy": policy,
                        "attempts": attempt_count,
                        "kind": "llm",
                        "stream": true,
                    }),
                ));
                let _ = session
                    .respond_error_with_body(502, Bytes::from_static(b"all providers failed\n"))
                    .await;
                return Ok(true);
            }
            Err(ExecError::BudgetExceeded {
                policy,
                scope,
                scope_value,
                limit,
                observed,
            }) => {
                return self
                    .respond_budget_exceeded(
                        session,
                        ctx,
                        request_id,
                        route_id,
                        &policy,
                        scope.as_str(),
                        &scope_value,
                        limit,
                        observed,
                    )
                    .await;
            }
            Err(other) => {
                warn!(route = route_id, error = %other, "llm streaming: dispatch error");
                return self
                    .respond_llm_error(session, ctx, 500, "llm dispatch error", None)
                    .await;
            }
        };

        let LlmStreamingResponse {
            provider_id,
            status,
            content_type,
            mut stream,
            usage_handle,
        } = stream_resp;

        ctx.status = Some(status);
        self.state
            .metrics
            .observe_llm_request(route_id, &provider_id, status);

        // Build the downstream response header. Default to
        // text/event-stream when the provider didn't supply one — most
        // OpenAI-compatible providers do, but be defensive.
        let mut header = match ResponseHeader::build(status, None) {
            Ok(h) => h,
            Err(e) => {
                return Err(Error::because(
                    ErrorType::InternalError,
                    "build llm stream response header",
                    e,
                ));
            }
        };
        let ct = content_type.unwrap_or_else(|| "text/event-stream".to_string());
        let _ = header.insert_header("content-type", ct);
        let _ = header.insert_header("cache-control", "no-cache");
        let _ = header.insert_header("x-ferrum-request-id", request_id_str);
        let _ = header.insert_header("x-ferrum-route-id", route_id);
        let _ = header.insert_header("x-ferrum-upstream", provider_id.as_str());
        // Don't keep the connection alive across a streaming response —
        // chunked + keepalive interactions are a known footgun, and we
        // get reliable end-of-stream signaling by closing.
        session.set_keepalive(None);
        session
            .write_response_header(Box::new(header), false)
            .await?;

        // Pump bytes. Mid-stream errors close the response cleanly; we
        // can't recover after the first byte (pre-byte fallback only).
        let mut chunks: u32 = 0;
        while let Some(item) = stream.next().await {
            match item {
                Ok(chunk) if chunk.is_empty() => continue,
                Ok(chunk) => {
                    chunks = chunks.saturating_add(1);
                    if let Err(e) = session.write_response_body(Some(chunk), false).await {
                        warn!(route = route_id, provider = %provider_id, error = ?e,
                            "llm streaming: downstream write failed");
                        break;
                    }
                }
                Err(e) => {
                    warn!(route = route_id, provider = %provider_id, error = %e,
                        "llm streaming: upstream stream error");
                    break;
                }
            }
        }
        // End-of-stream marker.
        let _ = session.write_response_body(None, true).await;
        ctx.streaming = true;
        ctx.chunks_seen = chunks;

        // Phase 7 — finalize: publish typed UsageEvent + debit the
        // budget bucket from observed token totals (best-effort —
        // streaming providers may not include a `usage` block).
        executor.finalize_streaming(&usage_handle);

        self.state.events.publish(GatewayEvent::new(
            GatewayEventType::RequestFinished,
            request_id,
            Some(route_id.to_string()),
            json!({
                "provider": provider_id,
                "status": status,
                "kind": "llm",
                "stream": true,
                "chunks": chunks,
            }),
        ));
        Ok(true)
    }

    /// Phase 8 — MCP / tool-call dispatch. Mirrors `handle_llm`'s
    /// shape: drains the request body up to the route's body limit,
    /// hands it to the [`ferrum_gateway_mcp::McpExecutor`], and
    /// translates the executor's outcome into a Pingora response.
    /// JSON-RPC error envelopes are returned as HTTP 200 — the
    /// JSON-RPC layer carries the failure (per the chosen error
    /// model). Forwarded responses pass through the upstream's status
    /// and content-type verbatim.
    async fn handle_mcp(
        &self,
        session: &mut Session,
        ctx: &mut ProxyCtx,
        route_id: &str,
        runtime: &RouteRuntime,
    ) -> pingora_core::Result<bool> {
        let Some(executor) = self.state.mcp.clone() else {
            return self
                .respond_mcp_error(
                    session,
                    ctx,
                    503,
                    "mcp route configured but executor not wired",
                )
                .await;
        };

        let cap = runtime
            .body_limit_bytes
            .unwrap_or(MCP_DEFAULT_BODY_LIMIT_BYTES);
        let body = match read_request_body_capped(session, cap).await {
            Ok(b) => b,
            Err(BodyReadError::TooLarge) => {
                ctx.rejection_reason = Some(rejection::BODY_TOO_LARGE);
                return self
                    .respond_mcp_error(session, ctx, 413, "mcp request body too large")
                    .await;
            }
            Err(BodyReadError::Io) => {
                return self
                    .respond_mcp_error(session, ctx, 400, "failed to read request body")
                    .await;
            }
        };

        let scope = McpScope {
            request_id: ctx.rc.as_ref().map(|r| r.request_id),
            session_id: ctx.rc.as_ref().and_then(|r| r.session_id.clone()),
            run_id: ctx.rc.as_ref().and_then(|r| r.run_id.clone()),
        };
        let request_id_str = ctx
            .rc
            .as_ref()
            .map(|r| r.request_id_str())
            .unwrap_or_default();

        let outcome = executor.execute(route_id, body, &scope).await;

        match outcome {
            McpOutcome::Forwarded {
                upstream,
                status,
                content_type,
                body,
                tool: _,
                duration_ms: _,
            } => {
                ctx.status = Some(status);
                let mut header = match ResponseHeader::build(status, None) {
                    Ok(h) => h,
                    Err(e) => {
                        return Err(Error::because(
                            ErrorType::InternalError,
                            "build mcp response header",
                            e,
                        ));
                    }
                };
                let ct = content_type.unwrap_or_else(|| "application/json".to_string());
                let _ = header.insert_header("content-type", ct);
                let _ = header.insert_header("x-ferrum-request-id", &request_id_str);
                let _ = header.insert_header("x-ferrum-route-id", route_id);
                let _ = header.insert_header("x-ferrum-upstream", &upstream);
                let _ = header.insert_header("content-length", body.len().to_string());
                session.set_keepalive(None);
                session
                    .write_response_header(Box::new(header), false)
                    .await?;
                let _ = session.write_response_body(Some(body), true).await;
                self.state.events.publish(GatewayEvent::new(
                    GatewayEventType::RequestFinished,
                    scope.request_id,
                    Some(route_id.to_string()),
                    json!({
                        "kind": "mcp",
                        "upstream": upstream,
                        "status": status,
                    }),
                ));
                Ok(true)
            }
            McpOutcome::Rejected {
                body,
                rejection_reason,
                decision_label: _,
                tool: _,
            } => {
                // HTTP 200 — the failure rides inside the JSON-RPC
                // body. The rejection_reason still feeds the
                // gateway_rejections_total metric so dashboards see the
                // policy denial.
                ctx.status = Some(200);
                ctx.rejection_reason = Some(rejection_reason);
                let mut header = match ResponseHeader::build(200, None) {
                    Ok(h) => h,
                    Err(e) => {
                        return Err(Error::because(
                            ErrorType::InternalError,
                            "build mcp rejected header",
                            e,
                        ));
                    }
                };
                let _ = header.insert_header("content-type", "application/json");
                let _ = header.insert_header("x-ferrum-request-id", &request_id_str);
                let _ = header.insert_header("x-ferrum-route-id", route_id);
                let _ = header.insert_header("x-ferrum-mcp-rejection", rejection_reason);
                let _ = header.insert_header("content-length", body.len().to_string());
                session.set_keepalive(None);
                session
                    .write_response_header(Box::new(header), false)
                    .await?;
                let _ = session.write_response_body(Some(body), true).await;
                self.state.events.publish(GatewayEvent::new(
                    GatewayEventType::RequestFinished,
                    scope.request_id,
                    Some(route_id.to_string()),
                    json!({
                        "kind": "mcp",
                        "rejection_reason": rejection_reason,
                        "status": 200,
                    }),
                ));
                Ok(true)
            }
        }
    }

    async fn respond_mcp_error(
        &self,
        session: &mut Session,
        ctx: &mut ProxyCtx,
        status: u16,
        body_msg: &'static str,
    ) -> pingora_core::Result<bool> {
        ctx.status = Some(status);
        let body = format!("{body_msg}\n");
        let _ = session
            .respond_error_with_body(status, Bytes::from(body))
            .await;
        Ok(true)
    }

    /// Map an `ExecError::BudgetExceeded` onto the user-visible 402
    /// response. Emits a `BudgetDecision` audit event and increments
    /// `gateway_rejections_total{reason="budget_exceeded"}`.
    #[allow(clippy::too_many_arguments)]
    async fn respond_budget_exceeded(
        &self,
        session: &mut Session,
        ctx: &mut ProxyCtx,
        request_id: Option<uuid::Uuid>,
        route_id: &str,
        policy: &str,
        scope: &str,
        scope_value: &str,
        limit: u64,
        observed: u64,
    ) -> pingora_core::Result<bool> {
        ctx.rejection_reason = Some(rejection::BUDGET_EXCEEDED);
        ctx.status = Some(402);
        warn!(
            route = route_id,
            policy = %policy,
            scope = %scope,
            limit,
            observed,
            "llm: budget exceeded"
        );
        self.state.events.publish(GatewayEvent::new(
            GatewayEventType::BudgetDecision,
            request_id,
            Some(route_id.to_string()),
            json!({
                "policy": policy,
                "scope": scope,
                "scope_value": scope_value,
                "limit": limit,
                "observed": observed,
                "decision": "deny",
                "kind": "llm",
            }),
        ));
        let body = format!(
            "{{\"error\":\"budget_exceeded\",\"scope\":\"{scope}\",\"limit\":{limit},\"observed\":{observed}}}\n",
        );
        let mut header = match ResponseHeader::build(402, None) {
            Ok(h) => h,
            Err(e) => {
                return Err(Error::because(ErrorType::InternalError, "build 402", e));
            }
        };
        let _ = header.insert_header("content-type", "application/json");
        let _ = header.insert_header("x-ferrum-budget-exceeded", "1");
        let _ = header.insert_header("content-length", body.len().to_string());
        session.set_keepalive(None);
        session
            .write_response_header(Box::new(header), false)
            .await?;
        let _ = session
            .write_response_body(Some(Bytes::from(body)), true)
            .await;
        Ok(true)
    }

    async fn respond_llm_error(
        &self,
        session: &mut Session,
        ctx: &mut ProxyCtx,
        status: u16,
        body_msg: &'static str,
        rejection_reason: Option<&'static str>,
    ) -> pingora_core::Result<bool> {
        ctx.status = Some(status);
        if let Some(r) = rejection_reason {
            ctx.rejection_reason = Some(match r {
                "body_too_large" => rejection::BODY_TOO_LARGE,
                _ => rejection::LLM_BAD_REQUEST,
            });
        } else if status >= 400 && status < 500 && status != 401 && status != 403 && status != 429 {
            ctx.rejection_reason = Some(rejection::LLM_BAD_REQUEST);
        }
        let body = format!("{body_msg}\n");
        let _ = session
            .respond_error_with_body(status, Bytes::from(body))
            .await;
        Ok(true)
    }
}

/// Default cap on LLM request bodies when the route doesn't declare
/// one. Tuned for typical chat/completions payloads (system prompt +
/// long user messages) without giving an attacker a free 10 MB write.
const LLM_DEFAULT_BODY_LIMIT_BYTES: u64 = 4 * 1024 * 1024;

/// Default cap on MCP `tools/call` request bodies. Tool arguments are
/// usually small (paths, search terms, snippets), but `apply_patch` /
/// `write_file` can ship larger payloads. 4 MiB matches the LLM cap
/// for consistency.
const MCP_DEFAULT_BODY_LIMIT_BYTES: u64 = 4 * 1024 * 1024;

#[derive(Debug)]
enum BodyReadError {
    TooLarge,
    Io,
}

/// Drain the downstream request body into one buffer, capped at
/// `limit` bytes. Pingora streams chunks; we sum them.
async fn read_request_body_capped(
    session: &mut Session,
    limit: u64,
) -> Result<Bytes, BodyReadError> {
    let mut total: u64 = 0;
    let mut buf: Vec<u8> = Vec::new();
    loop {
        match session.as_downstream_mut().read_request_body().await {
            Ok(Some(chunk)) => {
                total = total.saturating_add(chunk.len() as u64);
                if total > limit {
                    return Err(BodyReadError::TooLarge);
                }
                buf.extend_from_slice(&chunk);
            }
            Ok(None) => break,
            Err(_) => return Err(BodyReadError::Io),
        }
    }
    Ok(Bytes::from(buf))
}

fn header_value(req: &RequestHeader, name: &str) -> Option<String> {
    req.headers
        .get(name)
        .and_then(|v| v.to_str().ok())
        .map(|s| s.to_string())
}

#[async_trait]
impl ProxyHttp for GatewayProxy {
    type CTX = ProxyCtx;

    fn new_ctx(&self) -> Self::CTX {
        ProxyCtx::default()
    }

    async fn request_filter(
        &self,
        session: &mut Session,
        ctx: &mut Self::CTX,
    ) -> pingora_core::Result<bool> {
        let req = session.req_header();
        let method = req.method.as_str().to_string();
        let path = req.uri.path().to_string();
        let host = req
            .headers
            .get(http::header::HOST)
            .and_then(|v| v.to_str().ok())
            .map(|s| s.split(':').next().unwrap_or(s).to_string());

        let mut rc = RequestContext::new(&method, &path, host.clone());
        // Phase 7 — agent identifiers for budget scoping + audit
        // correlation. Capped at 128 bytes; longer values are dropped
        // silently to bound metric label cardinality.
        rc.session_id = scrub_id_header(header_value(req, "x-ferrum-session-id"));
        rc.run_id = scrub_id_header(header_value(req, "x-ferrum-run-id"));
        ctx.method_upper = method.to_ascii_uppercase();

        let host_ref = host.as_deref();
        let matched = self
            .state
            .router
            .match_request(&method, &path, host_ref, |name| header_value(req, name));

        let Some(route) = matched else {
            ctx.rc = Some(rc);
            ctx.status = Some(404);
            ctx.rejection_reason = Some(rejection::UNMATCHED);
            let _ = session
                .respond_error_with_body(404, Bytes::from_static(b"no route matched\n"))
                .await;
            return Ok(true);
        };

        rc.set_route_id(&route.id);
        ctx.matched = true;
        ctx.streaming = route.streaming;

        let runtime = self
            .state
            .runtime(&route.id)
            .cloned()
            .unwrap_or_else(empty_runtime);

        // Phase 5 — capture resilience knobs.
        ctx.timeout = runtime.timeout;
        ctx.retry = runtime.retry.clone();
        ctx.circuit_breaker = runtime.circuit_breaker.clone();
        ctx.method_retryable = ctx.retry.method_is_retryable(&ctx.method_upper);

        // ---- 1. Body-limit gate (Content-Length only) ----
        if let BodyLimitDecision::TooLarge { declared, limit } =
            check_content_length(|n| header_value(req, n), runtime.body_limit_bytes)
        {
            ctx.rc = Some(rc);
            ctx.status = Some(413);
            ctx.rejection_reason = Some(rejection::BODY_TOO_LARGE);
            let body = format!(
                "request body too large: declared {declared} bytes exceeds limit {limit}\n",
            );
            let _ = session
                .respond_error_with_body(413, Bytes::from(body))
                .await;
            return Ok(true);
        }

        // ---- 2. API-key auth gate ----
        if runtime.auth_required {
            let decision = self.state.auth.decide(|n| header_value(req, n));
            match decision {
                AuthDecision::Missing => {
                    ctx.rc = Some(rc);
                    ctx.status = Some(401);
                    ctx.rejection_reason = Some(rejection::AUTH_MISSING);
                    let _ = session
                        .respond_error_with_body(401, Bytes::from_static(b"missing api key\n"))
                        .await;
                    return Ok(true);
                }
                AuthDecision::Bad => {
                    ctx.rc = Some(rc);
                    ctx.status = Some(403);
                    ctx.rejection_reason = Some(rejection::AUTH_BAD);
                    let _ = session
                        .respond_error_with_body(403, Bytes::from_static(b"invalid api key\n"))
                        .await;
                    return Ok(true);
                }
                AuthDecision::Ok { key_id } => {
                    rc.attributes.insert(
                        "api_key_id".into(),
                        serde_json::Value::String(key_id.clone()),
                    );
                    ctx.api_key_id = Some(key_id);
                }
            }
        }

        // ---- 3. Rate-limit gate ----
        if let Some(binding) = runtime.rate_limit.as_ref() {
            let tenant = header_value(req, "x-tenant-id");
            let scope_key = build_scope_key(
                &binding.scope,
                ctx.api_key_id.as_deref(),
                &route.id,
                tenant.as_deref(),
            );
            let decision = self
                .state
                .rate_limiter
                .check(&binding.policy_name, &scope_key);
            if let RateLimitDecision::Deny { retry_after_ms } = decision {
                ctx.rc = Some(rc);
                ctx.status = Some(429);
                ctx.rejection_reason = Some(rejection::RATE_LIMITED);
                let retry_secs = retry_after_seconds(retry_after_ms);
                let mut header = ResponseHeader::build(429, None).map_err(|e| {
                    pingora_core::Error::because(
                        pingora_core::ErrorType::InternalError,
                        "build 429",
                        e,
                    )
                })?;
                let _ = header.insert_header("retry-after", retry_secs.to_string());
                let _ = header.insert_header("content-type", "text/plain");
                session.set_keepalive(None);
                session
                    .write_response_header(Box::new(header), false)
                    .await?;
                let _ = session
                    .write_response_body(Some(Bytes::from_static(b"rate limited\n")), true)
                    .await;
                return Ok(true);
            }
        }

        // ---- Phase 6: LLM dispatch -----------------------------------
        // LLM routes don't use Pingora's upstream pool. Their dispatch
        // is owned by `ferrum-gateway-llm`: we read the body, walk the
        // policy's provider chain, and write the response inline. This
        // branch must come before the empty-pool short-circuit since
        // LLM routes have no `upstreams`.
        if matches!(runtime.kind, RouteKind::Llm) {
            ctx.rc = Some(rc);
            return self.handle_llm(session, ctx, &route.id, &runtime).await;
        }

        // ---- Phase 8: MCP dispatch -----------------------------------
        // MCP routes also bypass Pingora's upstream pool — the
        // ferrum-gateway-mcp executor owns policy + path-guard +
        // upstream forwarding for JSON-RPC `tools/call` traffic.
        if matches!(runtime.kind, RouteKind::Mcp) {
            ctx.rc = Some(rc);
            return self.handle_mcp(session, ctx, &route.id, &runtime).await;
        }

        // ---- Pre-check: defensive empty-pool short-circuit ----
        let pool = self.state.pool(&route.id);
        if pool.map_or(true, |p| p.is_empty()) {
            ctx.rc = Some(rc);
            ctx.status = Some(503);
            ctx.rejection_reason = Some(rejection::NO_UPSTREAM);
            let _ = session
                .respond_error_with_body(503, Bytes::from_static(b"no upstream available\n"))
                .await;
            return Ok(true);
        }

        // strip_prefix is applied to the upstream-side request URI here
        // (once); upstream_peer below picks the actual peer and may
        // bounce between peers on connect-failure retry.
        if let Some(prefix) = route.strip_prefix.as_deref() {
            if let Some(rest) = path.strip_prefix(prefix) {
                let new_path = if rest.is_empty() { "/" } else { rest };
                let new_uri =
                    build_uri(new_path, req.uri.query()).unwrap_or_else(|| req.uri.clone());
                session.req_header_mut().set_uri(new_uri);
            }
        }

        ctx.rc = Some(rc);
        Ok(false)
    }

    async fn upstream_peer(
        &self,
        _session: &mut Session,
        ctx: &mut Self::CTX,
    ) -> pingora_core::Result<Box<HttpPeer>> {
        // Re-derive the matched route id from the request context.
        let Some(rc) = ctx.rc.as_ref() else {
            return Err(Error::new_str("missing request context"));
        };
        let route_id = rc
            .route_id
            .clone()
            .ok_or_else(|| Error::new_str("missing route id"))?;

        let pool = self
            .state
            .pool(&route_id)
            .ok_or_else(|| Error::new_str("missing upstream pool"))?;

        // Filter peers whose circuit is Open. HalfOpen probes are
        // accepted (they're acquired by `select_avoiding`'s first hit).
        let cb = ctx.circuit_breaker.clone();
        let route_id_clone = route_id.clone();
        let metrics = self.state.metrics.clone();

        let peer_choice = pool.select_avoiding(|peer| {
            let upstream = peer.host_port();
            match cb.as_deref() {
                None => false,
                Some(set) => {
                    let (decision, _state) = set.try_acquire(&route_id_clone, &upstream);
                    match decision {
                        CircuitBreakerDecision::Allow => {
                            metrics.observe_circuit_breaker_decision(
                                Some(&route_id_clone),
                                cb_decision::ALLOW,
                            );
                            false
                        }
                        CircuitBreakerDecision::HalfOpenProbe => {
                            metrics.observe_circuit_breaker_decision(
                                Some(&route_id_clone),
                                cb_decision::HALF_OPEN,
                            );
                            false
                        }
                        CircuitBreakerDecision::Deny => {
                            metrics.observe_circuit_breaker_decision(
                                Some(&route_id_clone),
                                cb_decision::DENY,
                            );
                            true
                        }
                    }
                }
            }
        });

        let Some(peer) = peer_choice else {
            // Every peer's breaker is open: fail-fast 503.
            ctx.rejection_reason = Some(rejection::CIRCUIT_OPEN);
            ctx.status = Some(503);
            // Record a synthetic CircuitOpen attempt for the access log.
            if let Some(rc) = ctx.rc.as_mut() {
                let n = rc.attempt_count() + 1;
                let mut a = RequestAttempt::new(n, "");
                a.complete_failure(AttemptOutcome::CircuitOpen, Some("circuit_open".into()));
                rc.push_attempt(a);
            }
            return Err(Error::because(
                ErrorType::HTTPStatus(503),
                "circuit_open",
                Error::new_str("all upstream circuits open"),
            ));
        };

        ctx.upstream_host = Some(peer.host.clone());
        ctx.upstream_port = Some(peer.port);
        ctx.upstream_tls = peer.tls;
        ctx.upstream_sni = Some(peer.sni.clone());

        // Push a fresh attempt onto the request context.
        if let Some(rc) = ctx.rc.as_mut() {
            let n = rc.attempt_count() + 1;
            rc.push_attempt(RequestAttempt::new(n, peer.host_port()));
        }

        let mut http_peer =
            HttpPeer::new((peer.host.as_str(), peer.port), peer.tls, peer.sni.clone());
        if let Some(d) = ctx.timeout {
            http_peer.options.connection_timeout = Some(d);
            http_peer.options.total_connection_timeout = Some(d);
            http_peer.options.read_timeout = Some(d);
            http_peer.options.write_timeout = Some(d);
        }
        Ok(Box::new(http_peer))
    }

    async fn upstream_request_filter(
        &self,
        _session: &mut Session,
        upstream_request: &mut RequestHeader,
        ctx: &mut Self::CTX,
    ) -> pingora_core::Result<()> {
        if let Some(rc) = &ctx.rc {
            let id = rc.request_id_str();
            let _ = upstream_request.insert_header(REQUEST_ID_HEADER, id);
        }
        Ok(())
    }

    async fn response_filter(
        &self,
        _session: &mut Session,
        upstream_response: &mut ResponseHeader,
        ctx: &mut Self::CTX,
    ) -> pingora_core::Result<()> {
        let status = upstream_response.status.as_u16();
        ctx.status = Some(status);
        // Complete the in-flight attempt as Success; circuit-breaker
        // bookkeeping (record_success) happens here too — the attempt
        // is now considered "delivered" by the upstream.
        if let Some(rc) = ctx.rc.as_mut() {
            if let Some(a) = rc.last_attempt_mut() {
                a.complete_success(status);
            }
        }
        let upstream = match (&ctx.upstream_host, ctx.upstream_port) {
            (Some(h), Some(p)) => format!("{h}:{p}"),
            _ => String::new(),
        };
        if !upstream.is_empty() {
            self.state.metrics.observe_upstream_attempt(
                ctx.rc.as_ref().and_then(|r| r.route_id.as_deref()),
                &upstream,
                AttemptOutcome::Success.label(),
            );
            if let (Some(cb), Some(rid)) = (
                ctx.circuit_breaker.as_ref(),
                ctx.rc.as_ref().and_then(|r| r.route_id.as_deref()),
            ) {
                cb.record_success(rid, &upstream);
            }
        }
        if let Some(rc) = &ctx.rc {
            let id = rc.request_id_str();
            let _ = upstream_response.insert_header(REQUEST_ID_HEADER, id);
        }
        Ok(())
    }

    fn response_body_filter(
        &self,
        _session: &mut Session,
        body: &mut Option<Bytes>,
        _end_of_stream: bool,
        ctx: &mut Self::CTX,
    ) -> pingora_core::Result<Option<std::time::Duration>> {
        if body.as_ref().map_or(false, |b| !b.is_empty()) {
            ctx.chunks_seen = ctx.chunks_seen.saturating_add(1);
        }
        Ok(None)
    }

    /// Connect-level failure hook. Classify, record the attempt, ask
    /// the retry policy, and either flag the error retryable or let
    /// it propagate to `fail_to_proxy`.
    fn fail_to_connect(
        &self,
        _session: &mut Session,
        _peer: &HttpPeer,
        ctx: &mut Self::CTX,
        e: Box<Error>,
    ) -> Box<Error> {
        let upstream = upstream_string(ctx);
        let (outcome, reason) = classify_connect_error(&e);
        let route_id_owned: Option<String> = ctx.rc.as_ref().and_then(|r| r.route_id.clone());

        // Record the attempt outcome.
        if let Some(rc) = ctx.rc.as_mut() {
            if let Some(a) = rc.last_attempt_mut() {
                a.complete_failure(outcome, Some(format!("{:?}", e.etype())));
            }
        }
        self.state.metrics.observe_upstream_attempt(
            route_id_owned.as_deref(),
            &upstream,
            outcome.label(),
        );

        // Update circuit breaker.
        if let (Some(cb), Some(rid)) = (ctx.circuit_breaker.as_ref(), route_id_owned.as_deref()) {
            cb.record_failure(rid, &upstream);
        }

        // Decide retry.
        let attempts_so_far = ctx.rc.as_ref().map(|r| r.attempt_count()).unwrap_or(0);
        let circuit_allows = circuit_allows_more(
            ctx.circuit_breaker.as_deref(),
            self.state.pool(route_id_owned.as_deref().unwrap_or("")),
            route_id_owned.as_deref().unwrap_or(""),
        );
        let decision = should_retry_on_connect(
            &ctx.retry,
            &ctx.method_upper,
            ctx.streaming,
            circuit_allows,
            attempts_so_far,
        );

        let mut retry_e = e;
        if decision == RetryDecision::Retry {
            retry_e.set_retry(true);
            ctx.retry_count = ctx.retry_count.saturating_add(1);
            self.state
                .metrics
                .observe_retry(route_id_owned.as_deref(), reason.label());
        }
        retry_e
    }

    /// Post-connect failure hook. Same retry classification as
    /// `fail_to_connect`, but Pingora's default reuse rules still
    /// apply — non-reused requests with truncated retry buffers will
    /// not retry regardless of our decision.
    fn error_while_proxy(
        &self,
        peer: &HttpPeer,
        session: &mut Session,
        e: Box<Error>,
        ctx: &mut Self::CTX,
        client_reused: bool,
    ) -> Box<Error> {
        let upstream = upstream_string(ctx);
        let (outcome, reason) = classify_proxy_error(&e);
        let route_id_owned: Option<String> = ctx.rc.as_ref().and_then(|r| r.route_id.clone());

        if let Some(rc) = ctx.rc.as_mut() {
            if let Some(a) = rc.last_attempt_mut() {
                a.complete_failure(outcome, Some(format!("{:?}", e.etype())));
            }
        }
        self.state.metrics.observe_upstream_attempt(
            route_id_owned.as_deref(),
            &upstream,
            outcome.label(),
        );
        if let (Some(cb), Some(rid)) = (ctx.circuit_breaker.as_ref(), route_id_owned.as_deref()) {
            cb.record_failure(rid, &upstream);
        }

        let mut e = e.more_context(format!("Peer: {peer}"));
        // Pingora's default safety: only retry when the connection was
        // reused and the retry buffer is intact. Combine that with our
        // policy.
        let attempts_so_far = ctx.rc.as_ref().map(|r| r.attempt_count()).unwrap_or(0);
        let circuit_allows = circuit_allows_more(
            ctx.circuit_breaker.as_deref(),
            self.state.pool(route_id_owned.as_deref().unwrap_or("")),
            route_id_owned.as_deref().unwrap_or(""),
        );
        let policy_decision = should_retry_on_connect(
            &ctx.retry,
            &ctx.method_upper,
            ctx.streaming,
            circuit_allows,
            attempts_so_far,
        );
        let safe_to_reuse = client_reused && !session.as_ref().retry_buffer_truncated();
        if policy_decision == RetryDecision::Retry && safe_to_reuse {
            e.retry.decide_reuse(true);
            ctx.retry_count = ctx.retry_count.saturating_add(1);
            self.state
                .metrics
                .observe_retry(route_id_owned.as_deref(), reason.label());
        } else {
            e.retry.decide_reuse(false);
        }
        e
    }

    /// Final fallback when the request hits a fatal error after all
    /// retry attempts are exhausted. Maps Pingora error types onto
    /// gateway-stable HTTP statuses so dashboards see consistent
    /// shapes.
    async fn fail_to_proxy(
        &self,
        session: &mut Session,
        e: &Error,
        ctx: &mut Self::CTX,
    ) -> pingora_proxy::FailToProxy
    where
        Self::CTX: Send + Sync,
    {
        // Honor a reason already set in upstream_peer (e.g. circuit_open).
        let preset = ctx.rejection_reason;
        let (status, reason) = match preset {
            Some(reason @ rejection::CIRCUIT_OPEN) => (503, reason),
            _ => match e.etype() {
                ErrorType::ConnectTimedout
                | ErrorType::ReadTimedout
                | ErrorType::WriteTimedout
                | ErrorType::TLSHandshakeTimedout => (504, rejection::TIMEOUT),
                ErrorType::HTTPStatus(code) => (*code, ""),
                _ => (502, rejection::NO_UPSTREAM),
            },
        };
        ctx.status = Some(status);
        if !reason.is_empty() && ctx.rejection_reason.is_none() {
            ctx.rejection_reason = static_reason(reason);
        } else if reason.is_empty() {
            // HTTPStatus passthrough — leave rejection_reason as-is.
        }

        // If the in-flight attempt is still pending, finalize it now.
        if let Some(rc) = ctx.rc.as_mut() {
            if let Some(a) = rc.last_attempt_mut() {
                if matches!(a.outcome, AttemptOutcome::Pending) {
                    let outcome = match e.etype() {
                        ErrorType::ConnectTimedout
                        | ErrorType::ReadTimedout
                        | ErrorType::WriteTimedout
                        | ErrorType::TLSHandshakeTimedout => AttemptOutcome::Timeout,
                        ErrorType::ConnectRefused
                        | ErrorType::ConnectNoRoute
                        | ErrorType::ConnectError
                        | ErrorType::ConnectProxyFailure => AttemptOutcome::ConnectError,
                        _ => AttemptOutcome::UpstreamError,
                    };
                    a.complete_failure(outcome, Some(format!("{:?}", e.etype())));
                }
            }
        }

        if status > 0 {
            let body = match status {
                504 => Bytes::from_static(b"upstream timeout\n"),
                503 if matches!(preset, Some(rejection::CIRCUIT_OPEN)) => {
                    Bytes::from_static(b"upstream circuit open\n")
                }
                502 => Bytes::from_static(b"bad gateway\n"),
                _ => Bytes::new(),
            };
            if !body.is_empty() {
                let _ = session.respond_error_with_body(status, body).await;
            } else {
                let _ = session.respond_error(status).await;
            }
        }

        pingora_proxy::FailToProxy {
            error_code: status,
            can_reuse_downstream: false,
        }
    }

    async fn logging(&self, _session: &mut Session, e: Option<&Error>, ctx: &mut Self::CTX) {
        let Some(rc) = &ctx.rc else { return };
        let upstream = match (&ctx.upstream_host, ctx.upstream_port) {
            (Some(h), Some(p)) => format!("{h}:{p}"),
            _ => "-".to_string(),
        };
        let status = ctx.status.unwrap_or(0);
        let duration_ms = rc.elapsed_ms() as u64;
        let request_id = rc.request_id_str();
        let route_id = rc.route_id.as_deref().unwrap_or("-");
        let error_kind = e.map(|err| format!("{:?}", err.etype));

        let route_label = rc.route_id.as_deref();
        if let Some(reason) = ctx.rejection_reason {
            self.state.metrics.observe_rejection(route_label, reason);
        }
        self.state
            .metrics
            .observe_request(route_label, &rc.method, status);
        self.state
            .metrics
            .observe_duration(route_label, duration_ms);

        let final_outcome = rc.attempts.last().map(|a| a.outcome.label()).unwrap_or("-");

        info!(
            target: "ferrum_gateway::access",
            service = self.state.service_name.as_str(),
            request_id = %request_id,
            route_id = %route_id,
            method = %rc.method,
            path = %rc.path,
            status = status,
            duration_ms = duration_ms,
            upstream = %upstream,
            api_key_id = ctx.api_key_id.as_deref().unwrap_or(""),
            rejection_reason = ctx.rejection_reason.unwrap_or(""),
            streaming = ctx.streaming,
            chunks = ctx.chunks_seen,
            attempts = rc.attempt_count(),
            retries = ctx.retry_count,
            final_outcome = final_outcome,
            error_kind = error_kind.as_deref().unwrap_or(""),
            "request"
        );
    }
}

fn empty_runtime() -> RouteRuntime {
    RouteRuntime {
        kind: RouteKind::Http,
        auth_required: false,
        rate_limit: None,
        body_limit_bytes: None,
        streaming: false,
        timeout: None,
        retry: RetryPolicy::default(),
        circuit_breaker: None,
        llm_policy: None,
        mcp_upstream: None,
    }
}

fn build_uri(path: &str, query: Option<&str>) -> Option<http::Uri> {
    let s = match query {
        Some(q) if !q.is_empty() => format!("{path}?{q}"),
        _ => path.to_string(),
    };
    s.parse::<http::Uri>().ok()
}

fn retry_after_seconds(retry_after_ms: u64) -> u64 {
    ((retry_after_ms + 999) / 1000).max(1)
}

/// Map a connect-time Pingora error onto our outcome + retry-reason
/// pair. `RetryReason::ConnectError` is the default for unrecognized
/// types so a new Pingora variant doesn't silently drop a metric.
fn classify_connect_error(e: &Error) -> (AttemptOutcome, RetryReason) {
    use ErrorType::*;
    match e.etype() {
        ConnectTimedout | TLSHandshakeTimedout => (AttemptOutcome::Timeout, RetryReason::Timeout),
        ConnectRefused | ConnectNoRoute | ConnectError | ConnectProxyFailure => {
            (AttemptOutcome::ConnectError, RetryReason::ConnectError)
        }
        _ => (AttemptOutcome::ConnectError, RetryReason::ConnectError),
    }
}

fn classify_proxy_error(e: &Error) -> (AttemptOutcome, RetryReason) {
    use ErrorType::*;
    match e.etype() {
        ReadTimedout | WriteTimedout => (AttemptOutcome::Timeout, RetryReason::Timeout),
        ConnectionClosed | ReadError | WriteError => {
            (AttemptOutcome::UpstreamError, RetryReason::Reset)
        }
        _ => (AttemptOutcome::UpstreamError, RetryReason::Reset),
    }
}

/// Cheap circuit-allows check: if the route has *any* peer whose
/// breaker is not currently open, retry remains a viable option.
/// Avoids consuming a HalfOpen probe by peeking at state only.
fn circuit_allows_more(
    cb: Option<&CircuitBreakerSet>,
    pool: Option<&ferrum_gateway_core::UpstreamPool>,
    route_id: &str,
) -> bool {
    let (Some(cb), Some(pool)) = (cb, pool) else {
        return true;
    };
    if pool.is_empty() {
        return false;
    }
    pool.peers().iter().any(|peer| {
        let upstream = peer.host_port();
        !matches!(
            cb.state(route_id, &upstream),
            ferrum_gateway_core::CircuitState::Open
        )
    })
}

/// Map a runtime-borrowed reason string back to the canonical static
/// constant. Dashboards depend on stable label values; this avoids
/// accidentally widening the cardinality.
fn static_reason(reason: &str) -> Option<&'static str> {
    match reason {
        rejection::TIMEOUT => Some(rejection::TIMEOUT),
        rejection::CIRCUIT_OPEN => Some(rejection::CIRCUIT_OPEN),
        rejection::NO_UPSTREAM => Some(rejection::NO_UPSTREAM),
        rejection::UNMATCHED => Some(rejection::UNMATCHED),
        rejection::AUTH_MISSING => Some(rejection::AUTH_MISSING),
        rejection::AUTH_BAD => Some(rejection::AUTH_BAD),
        rejection::BODY_TOO_LARGE => Some(rejection::BODY_TOO_LARGE),
        rejection::RATE_LIMITED => Some(rejection::RATE_LIMITED),
        _ => None,
    }
}

fn upstream_string(ctx: &ProxyCtx) -> String {
    match (&ctx.upstream_host, ctx.upstream_port) {
        (Some(h), Some(p)) => format!("{h}:{p}"),
        _ => String::new(),
    }
}

/// Phase 7 — assemble the per-request scope values from the context.
/// `api_key_id` comes from the auth gate (if any); `session_id`/`run_id`
/// were stashed on the request context from headers.
fn scope_values_from_ctx(ctx: &ProxyCtx) -> BudgetScopeValues {
    let (session_id, run_id) = ctx
        .rc
        .as_ref()
        .map(|r| (r.session_id.clone(), r.run_id.clone()))
        .unwrap_or((None, None));
    BudgetScopeValues {
        api_key_id: ctx.api_key_id.clone(),
        session_id,
        run_id,
    }
}

/// Phase 7 — accept an inbound `x-ferrum-session-id` / `x-ferrum-run-id`
/// header value if it's reasonable: ASCII-printable, non-empty, ≤ 128
/// chars. Otherwise return `None` so the budget tracker uses its
/// `_anon` sentinel and metric label cardinality stays bounded.
fn scrub_id_header(v: Option<String>) -> Option<String> {
    let v = v?;
    if v.is_empty() || v.len() > 128 {
        return None;
    }
    if !v.chars().all(|c| c.is_ascii_graphic() || c == ' ') {
        return None;
    }
    Some(v)
}
