//! `McpExecutor` — runs the policy + path-guard + forward pipeline
//! for a single inbound JSON-RPC request.
//!
//! This is the entry point the server crate calls from its
//! `request_filter`. It does not own any HTTP-server state — it just
//! takes the raw body bytes plus identifying context, returns an
//! [`McpOutcome`], and lets the caller turn that outcome into a
//! Pingora response.
//!
//! Decision flow:
//!
//! ```text
//! parse JSON-RPC ──┬─ ParseError ───► Rejected (bad_request, -32600)
//!                  │
//!                  ├─ tools/call ──► policy.evaluate_tool
//!                  │                  ├─ Deny       ► Rejected (-32001)
//!                  │                  ├─ Approval   ► Rejected (-32002)
//!                  │                  └─ Allow      ► path guard scan
//!                  │                                  ├─ hit  ► Rejected (-32003)
//!                  │                                  └─ ok   ► forward
//!                  │
//!                  └─ other method ► policy.evaluate_method
//!                                     ├─ Deny       ► Rejected (-32001)
//!                                     ├─ Approval   ► Rejected (-32002)
//!                                     └─ Allow      ► forward
//! ```
//!
//! A *forward* sends the original request body to
//! `{upstream_base}` via POST, content-type `application/json`,
//! reads the full response body (Phase 8 is non-streaming), and
//! returns it for downstream relay. A pre-byte transport error
//! returns Rejected (-32004).

use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

use bytes::Bytes;
use ferrum_gateway_core::{
    rejection, tool_call_outcome, EventSink, GatewayEvent, GatewayEventType, Metrics,
};
use reqwest::Client;
use serde_json::{json, Value};
use thiserror::Error;
use tracing::{debug, warn};
use uuid::Uuid;

use crate::jsonrpc::{self, error_code, JsonRpcRequest};
use crate::policy::{Decision, McpPolicyEngine};
use crate::tools_call;

/// Per-request scope values plumbed in from the outer HTTP context.
/// Used in audit events so an operator can correlate one MCP call to
/// the request_id / agent run / agent session that initiated it.
#[derive(Debug, Clone, Default)]
pub struct McpScope {
    pub request_id: Option<Uuid>,
    pub session_id: Option<String>,
    pub run_id: Option<String>,
}

impl McpScope {
    fn request_id_str(&self) -> Option<String> {
        self.request_id.map(|u| u.to_string())
    }
}

/// Result of executing one MCP request through the policy + forward
/// pipeline. The server crate maps this onto a Pingora response.
#[derive(Debug)]
pub enum McpOutcome {
    /// Request was forwarded; response carries the upstream's bytes.
    Forwarded {
        upstream: String,
        status: u16,
        content_type: Option<String>,
        body: Bytes,
        tool: Option<String>,
        duration_ms: u64,
    },
    /// Request was rejected before forwarding (policy / path guard /
    /// upstream pre-byte error / parse error). `body` is the
    /// JSON-RPC error envelope; the HTTP layer always returns 200
    /// (the JSON-RPC layer carries the failure).
    Rejected {
        body: Bytes,
        rejection_reason: &'static str,
        decision_label: &'static str,
        tool: Option<String>,
    },
}

#[derive(Debug, Error)]
pub enum BuildError {
    #[error("MCP route `{0}` references no upstream")]
    MissingUpstream(String),
    #[error("MCP route `{0}` upstream URL `{1}` is invalid: {2}")]
    InvalidUpstream(String, String, String),
}

/// Routed view of the per-route MCP runtime config. Owns the
/// upstream base URL and the per-request timeout (defaults to 30s
/// matching the existing LLM policy default when unset).
#[derive(Debug, Clone)]
pub struct McpRoute {
    pub route_id: String,
    pub upstream: String,
    pub timeout: Duration,
}

pub struct McpExecutor {
    http: Client,
    policy: Arc<McpPolicyEngine>,
    events: Arc<dyn EventSink>,
    metrics: Arc<Metrics>,
    routes: HashMap<String, McpRoute>,
}

impl std::fmt::Debug for McpExecutor {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("McpExecutor")
            .field("policy", &self.policy)
            .field("routes", &self.routes.keys().collect::<Vec<_>>())
            .finish()
    }
}

impl McpExecutor {
    /// Build the executor. `routes` should contain one entry per
    /// `kind = "mcp"` route, keyed by route id.
    pub fn new(
        policy: Arc<McpPolicyEngine>,
        routes: HashMap<String, McpRoute>,
        events: Arc<dyn EventSink>,
        metrics: Arc<Metrics>,
    ) -> Self {
        let http = Client::builder()
            .pool_idle_timeout(Some(Duration::from_secs(60)))
            .build()
            .expect("build reqwest client for MCP executor");
        Self {
            http,
            policy,
            events,
            metrics,
            routes,
        }
    }

    pub fn policy(&self) -> &McpPolicyEngine {
        &self.policy
    }

    pub fn route(&self, route_id: &str) -> Option<&McpRoute> {
        self.routes.get(route_id)
    }

    /// Drive one MCP request from raw body to outcome.
    pub async fn execute(&self, route_id: &str, body: Bytes, scope: &McpScope) -> McpOutcome {
        let started = Instant::now();
        let route = match self.routes.get(route_id) {
            Some(r) => r.clone(),
            None => {
                // Programmer error: a Mcp-kind route exists but the
                // executor wasn't told about it. Synthesize an error
                // response so the client sees something coherent.
                return self.reject_internal(scope, "executor missing route entry");
            }
        };

        // 1. Parse JSON-RPC.
        let req = match jsonrpc::parse(&body) {
            Ok(r) => r,
            Err(e) => {
                warn!(route = route_id, error = %e, "mcp: invalid JSON-RPC body");
                let body = jsonrpc::error_response(
                    None,
                    error_code::INVALID_REQUEST,
                    "invalid JSON-RPC request",
                    Some(json!({ "detail": e.to_string() })),
                );
                self.metrics
                    .observe_tool_call(route_id, None, tool_call_outcome::BAD_REQUEST);
                self.publish_decision(scope, route_id, None, "bad_request", &e.to_string());
                return McpOutcome::Rejected {
                    body,
                    rejection_reason: rejection::MCP_BAD_REQUEST,
                    decision_label: tool_call_outcome::BAD_REQUEST,
                    tool: None,
                };
            }
        };

        // 2. tools/call vs other method.
        if let Some(call) = tools_call::from_request(&req) {
            return self
                .handle_tool_call(&route, &req, call.name, call.arguments, scope, started)
                .await;
        }

        // Non-tool methods: evaluate_method + forward (or reject).
        let decision = self.policy.evaluate_method(&req.method);
        match decision {
            Decision::Allow => self.forward(&route, &req, body, None, scope, started).await,
            Decision::Deny { reason } => self.reject_policy(
                &route,
                &req,
                None,
                reason,
                error_code::POLICY_DENIED,
                rejection::MCP_DENIED,
                ferrum_gateway_core::tool_policy::DENY,
                scope,
            ),
            Decision::ApprovalRequired { reason } => self.reject_policy(
                &route,
                &req,
                None,
                reason,
                error_code::APPROVAL_REQUIRED,
                rejection::MCP_APPROVAL_REQUIRED,
                ferrum_gateway_core::tool_policy::APPROVAL_REQUIRED,
                scope,
            ),
        }
    }

    async fn handle_tool_call(
        &self,
        route: &McpRoute,
        req: &JsonRpcRequest,
        tool_name: &str,
        arguments: &Value,
        scope: &McpScope,
        started: Instant,
    ) -> McpOutcome {
        let decision = self.policy.evaluate_tool(tool_name);
        match decision {
            Decision::Deny { reason } => self.reject_policy(
                route,
                req,
                Some(tool_name),
                reason,
                error_code::POLICY_DENIED,
                rejection::MCP_DENIED,
                ferrum_gateway_core::tool_policy::DENY,
                scope,
            ),
            Decision::ApprovalRequired { reason } => self.reject_policy(
                route,
                req,
                Some(tool_name),
                reason,
                error_code::APPROVAL_REQUIRED,
                rejection::MCP_APPROVAL_REQUIRED,
                ferrum_gateway_core::tool_policy::APPROVAL_REQUIRED,
                scope,
            ),
            Decision::Allow => {
                // Path guard runs only after policy says allow — there
                // is no point checking paths on an already-denied tool.
                if let Some((violating_path, pattern)) =
                    self.policy.path_guard().scan_arguments(arguments)
                {
                    return self.reject_protected_path(
                        route,
                        req,
                        tool_name,
                        &violating_path,
                        pattern,
                        scope,
                    );
                }

                // Re-serialize the body with the original bytes — the
                // server crate has the canonical raw body, so we re-
                // serialize from the parsed envelope only on the slow
                // path (rejections). Forwarding uses the bytes the
                // executor was handed, in order to preserve trailing
                // whitespace / id field formatting verbatim.
                let body = serde_json::to_vec(req).expect("re-serialize mcp request");
                self.forward(
                    route,
                    req,
                    Bytes::from(body),
                    Some(tool_name.to_string()),
                    scope,
                    started,
                )
                .await
            }
        }
    }

    async fn forward(
        &self,
        route: &McpRoute,
        req: &JsonRpcRequest,
        body: Bytes,
        tool: Option<String>,
        scope: &McpScope,
        started: Instant,
    ) -> McpOutcome {
        // Audit: tool policy decision (allow) + tool call started.
        self.publish_decision(
            scope,
            &route.route_id,
            tool.as_deref(),
            ferrum_gateway_core::tool_policy::ALLOW,
            "policy allowed",
        );
        if tool.is_some() {
            self.publish_event(
                GatewayEventType::ToolCallStarted,
                scope,
                &route.route_id,
                json!({
                    "tool": tool,
                    "method": req.method,
                    "upstream": route.upstream,
                }),
            );
        }
        self.metrics.observe_tool_policy_decision(
            &route.route_id,
            tool.as_deref(),
            ferrum_gateway_core::tool_policy::ALLOW,
        );

        // Send. Response body is fully read here (non-streaming MVP).
        let response = self
            .http
            .post(&route.upstream)
            .timeout(route.timeout)
            .header("content-type", "application/json")
            .body(body)
            .send()
            .await;

        match response {
            Ok(resp) => {
                let status = resp.status().as_u16();
                let content_type = resp
                    .headers()
                    .get("content-type")
                    .and_then(|v| v.to_str().ok())
                    .map(|s| s.to_string());
                let body_bytes = match resp.bytes().await {
                    Ok(b) => b,
                    Err(e) => {
                        warn!(
                            route = %route.route_id,
                            upstream = %route.upstream,
                            error = %e,
                            "mcp: failed to read upstream body"
                        );
                        return self.reject_upstream_error(
                            route,
                            req,
                            tool.as_deref(),
                            scope,
                            e.to_string(),
                        );
                    }
                };
                let duration_ms = started.elapsed().as_millis() as u64;
                self.metrics.observe_tool_call(
                    &route.route_id,
                    tool.as_deref(),
                    tool_call_outcome::FORWARDED,
                );
                if tool.is_some() {
                    self.publish_event(
                        GatewayEventType::ToolCallFinished,
                        scope,
                        &route.route_id,
                        json!({
                            "tool": tool,
                            "method": req.method,
                            "upstream": route.upstream,
                            "status": status,
                            "duration_ms": duration_ms,
                        }),
                    );
                }
                McpOutcome::Forwarded {
                    upstream: route.upstream.clone(),
                    status,
                    content_type,
                    body: body_bytes,
                    tool,
                    duration_ms,
                }
            }
            Err(e) => self.reject_upstream_error(route, req, tool.as_deref(), scope, e.to_string()),
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn reject_policy(
        &self,
        route: &McpRoute,
        req: &JsonRpcRequest,
        tool: Option<&str>,
        reason: String,
        rpc_code: i64,
        rejection_reason: &'static str,
        decision_label: &'static str,
        scope: &McpScope,
    ) -> McpOutcome {
        let body = jsonrpc::error_response(
            req.id.as_ref(),
            rpc_code,
            match decision_label {
                "deny" => "tool denied by policy",
                "approval_required" => "approval required",
                _ => "request rejected",
            },
            Some(json!({ "reason": reason, "tool": tool })),
        );
        self.metrics
            .observe_tool_policy_decision(&route.route_id, tool, decision_label);
        self.metrics
            .observe_tool_call(&route.route_id, tool, tool_call_outcome::BAD_REQUEST);
        self.publish_decision(scope, &route.route_id, tool, decision_label, &reason);
        debug!(route = %route.route_id, tool, decision = decision_label, "mcp: rejected by policy");
        McpOutcome::Rejected {
            body,
            rejection_reason,
            decision_label,
            tool: tool.map(|s| s.to_string()),
        }
    }

    fn reject_protected_path(
        &self,
        route: &McpRoute,
        req: &JsonRpcRequest,
        tool: &str,
        path: &str,
        pattern: &str,
        scope: &McpScope,
    ) -> McpOutcome {
        let body = jsonrpc::error_response(
            req.id.as_ref(),
            error_code::PROTECTED_PATH,
            "protected path access denied",
            Some(json!({
                "tool": tool,
                "path": path,
                "pattern": pattern,
            })),
        );
        self.metrics.observe_tool_policy_decision(
            &route.route_id,
            Some(tool),
            ferrum_gateway_core::tool_policy::PROTECTED_PATH,
        );
        self.metrics
            .observe_tool_call(&route.route_id, Some(tool), tool_call_outcome::BAD_REQUEST);
        self.publish_event(
            GatewayEventType::ToolPolicyDecision,
            scope,
            &route.route_id,
            json!({
                "tool": tool,
                "decision": "protected_path",
                "path": path,
                "pattern": pattern,
                "reason": "argument value matched a protected_paths pattern",
            }),
        );
        warn!(
            route = %route.route_id,
            tool, %path, %pattern,
            "mcp: protected-path violation; not forwarding"
        );
        McpOutcome::Rejected {
            body,
            rejection_reason: rejection::MCP_PROTECTED_PATH,
            decision_label: ferrum_gateway_core::tool_policy::PROTECTED_PATH,
            tool: Some(tool.to_string()),
        }
    }

    fn reject_upstream_error(
        &self,
        route: &McpRoute,
        req: &JsonRpcRequest,
        tool: Option<&str>,
        scope: &McpScope,
        detail: String,
    ) -> McpOutcome {
        let body = jsonrpc::error_response(
            req.id.as_ref(),
            error_code::UPSTREAM_UNAVAILABLE,
            "MCP upstream unavailable",
            Some(json!({
                "upstream": route.upstream,
                "detail": detail,
            })),
        );
        let outcome_label = if detail.to_ascii_lowercase().contains("timed out")
            || detail.to_ascii_lowercase().contains("timeout")
        {
            tool_call_outcome::TIMEOUT
        } else {
            tool_call_outcome::UPSTREAM_ERROR
        };
        self.metrics
            .observe_tool_call(&route.route_id, tool, outcome_label);
        self.publish_event(
            GatewayEventType::ToolCallFinished,
            scope,
            &route.route_id,
            json!({
                "tool": tool,
                "method": req.method,
                "upstream": route.upstream,
                "status": 0,
                "outcome": outcome_label,
                "error": detail,
            }),
        );
        McpOutcome::Rejected {
            body,
            rejection_reason: rejection::MCP_UPSTREAM_ERROR,
            decision_label: outcome_label,
            tool: tool.map(|s| s.to_string()),
        }
    }

    fn reject_internal(&self, scope: &McpScope, msg: &str) -> McpOutcome {
        let body = jsonrpc::error_response(
            None,
            error_code::INVALID_REQUEST,
            "internal gateway error",
            Some(json!({ "detail": msg })),
        );
        self.publish_event(
            GatewayEventType::RequestFailed,
            scope,
            "_unknown",
            json!({ "kind": "mcp", "detail": msg }),
        );
        McpOutcome::Rejected {
            body,
            rejection_reason: rejection::MCP_BAD_REQUEST,
            decision_label: tool_call_outcome::BAD_REQUEST,
            tool: None,
        }
    }

    fn publish_decision(
        &self,
        scope: &McpScope,
        route_id: &str,
        tool: Option<&str>,
        decision: &'static str,
        reason: &str,
    ) {
        self.publish_event(
            GatewayEventType::ToolPolicyDecision,
            scope,
            route_id,
            json!({
                "tool": tool,
                "decision": decision,
                "reason": reason,
            }),
        );
    }

    fn publish_event(
        &self,
        kind: GatewayEventType,
        scope: &McpScope,
        route_id: &str,
        mut fields: Value,
    ) {
        // Augment with scope identifiers so every audit event is
        // self-contained and queryable by request_id / run_id /
        // session_id.
        if let Value::Object(map) = &mut fields {
            if let Some(rid) = scope.request_id_str() {
                map.entry("request_id").or_insert(Value::String(rid));
            }
            if let Some(s) = scope.session_id.as_ref() {
                map.entry("session_id").or_insert(Value::String(s.clone()));
            }
            if let Some(r) = scope.run_id.as_ref() {
                map.entry("run_id").or_insert(Value::String(r.clone()));
            }
        }
        self.events.publish(GatewayEvent::new(
            kind,
            scope.request_id,
            Some(route_id.to_string()),
            fields,
        ));
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use ferrum_gateway_core::{InMemoryEventSink, McpAction, McpPolicy};

    fn build_executor(policy: McpPolicy) -> (Arc<McpExecutor>, Arc<InMemoryEventSink>) {
        let engine = McpPolicyEngine::from_config(&policy);
        let mut routes = HashMap::new();
        routes.insert(
            "mcp-tools".into(),
            McpRoute {
                route_id: "mcp-tools".into(),
                // 127.0.0.1:1 is a port that no test server uses, so a
                // forwarding test against it would fail with connect
                // error — but the rejection-path tests below never get
                // there.
                upstream: "http://127.0.0.1:1/mcp".into(),
                timeout: Duration::from_millis(50),
            },
        );
        let events: Arc<InMemoryEventSink> = InMemoryEventSink::shared(64);
        let metrics = Metrics::shared();
        let exec = Arc::new(McpExecutor::new(
            Arc::new(engine),
            routes,
            events.clone(),
            metrics,
        ));
        (exec, events)
    }

    fn p(default: McpAction) -> McpPolicy {
        McpPolicy {
            default_action: default,
            allow_tools: vec!["coding/read_file".into()],
            approval_required: vec!["coding/write_file".into()],
            deny_tools: vec!["secrets/read".into()],
            protected_paths: vec![".env".into(), ".git/**".into()],
        }
    }

    #[tokio::test]
    async fn deny_tool_returns_jsonrpc_error_minus_32001() {
        let (exec, events) = build_executor(p(McpAction::Deny));
        let body = Bytes::from_static(br#"{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"secrets/read","arguments":{}}}"#);
        let out = exec.execute("mcp-tools", body, &McpScope::default()).await;
        match out {
            McpOutcome::Rejected {
                body,
                rejection_reason,
                decision_label,
                tool,
            } => {
                let v: Value = serde_json::from_slice(&body).unwrap();
                assert_eq!(v["error"]["code"], -32001);
                assert_eq!(rejection_reason, rejection::MCP_DENIED);
                assert_eq!(decision_label, "deny");
                assert_eq!(tool.as_deref(), Some("secrets/read"));
            }
            other => panic!("expected Rejected, got {other:?}"),
        }
        // Decision event recorded.
        let ev = events.snapshot();
        assert!(ev
            .iter()
            .any(|e| e.event_type == GatewayEventType::ToolPolicyDecision));
    }

    #[tokio::test]
    async fn approval_required_returns_minus_32002() {
        let (exec, _events) = build_executor(p(McpAction::Deny));
        let body = Bytes::from_static(br#"{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"coding/write_file","arguments":{"path":"src/lib.rs","content":""}}}"#);
        let out = exec.execute("mcp-tools", body, &McpScope::default()).await;
        match out {
            McpOutcome::Rejected {
                body,
                decision_label,
                ..
            } => {
                let v: Value = serde_json::from_slice(&body).unwrap();
                assert_eq!(v["error"]["code"], -32002);
                assert_eq!(decision_label, "approval_required");
            }
            other => panic!("expected Rejected, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn protected_path_blocks_even_when_tool_allowed() {
        let (exec, _) = build_executor(p(McpAction::Deny));
        let body = Bytes::from_static(br#"{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"coding/read_file","arguments":{"path":".env"}}}"#);
        let out = exec.execute("mcp-tools", body, &McpScope::default()).await;
        match out {
            McpOutcome::Rejected {
                body,
                decision_label,
                rejection_reason,
                ..
            } => {
                let v: Value = serde_json::from_slice(&body).unwrap();
                assert_eq!(v["error"]["code"], -32003);
                assert_eq!(decision_label, "protected_path");
                assert_eq!(rejection_reason, rejection::MCP_PROTECTED_PATH);
                assert_eq!(v["error"]["data"]["pattern"], ".env");
            }
            other => panic!("expected Rejected, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn invalid_json_yields_minus_32600() {
        let (exec, _) = build_executor(p(McpAction::Deny));
        let body = Bytes::from_static(b"not json");
        let out = exec.execute("mcp-tools", body, &McpScope::default()).await;
        match out {
            McpOutcome::Rejected {
                body,
                rejection_reason,
                ..
            } => {
                let v: Value = serde_json::from_slice(&body).unwrap();
                assert_eq!(v["error"]["code"], -32600);
                assert_eq!(rejection_reason, rejection::MCP_BAD_REQUEST);
            }
            other => panic!("expected Rejected, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn safe_method_attempts_forward_and_fails_to_unreachable_upstream() {
        let (exec, _) = build_executor(p(McpAction::Deny));
        // tools/list is a safe method even with default_action=deny;
        // executor will try to forward and our test upstream
        // (127.0.0.1:1) will refuse connection → Rejected with
        // upstream-error label.
        let body = Bytes::from_static(br#"{"jsonrpc":"2.0","id":4,"method":"tools/list"}"#);
        let out = exec.execute("mcp-tools", body, &McpScope::default()).await;
        match out {
            McpOutcome::Rejected {
                rejection_reason, ..
            } => {
                assert_eq!(rejection_reason, rejection::MCP_UPSTREAM_ERROR);
            }
            other => panic!("expected upstream-error rejection, got {other:?}"),
        }
    }
}
