//! Prometheus metrics surface.
//!
//! Built on `prometheus 0.13`. We intentionally use a *local* `Registry`,
//! not `prometheus::default_registry()`, so test instances don't fight
//! over global state (and so two gateway instances in one process —
//! e.g. integration tests — don't pollute each other).
//!
//! `prometheus` is a generic operational dep; placing it in core does
//! not break the agent-vs-core boundary (which only forbids LLM/MCP/
//! Ferrum-specific deps in the core crate).

use std::sync::Arc;

use prometheus::{
    register_histogram_vec_with_registry, register_int_counter_vec_with_registry,
    register_int_gauge_with_registry, Encoder, HistogramVec, IntCounterVec, IntGauge, Registry,
    TextEncoder,
};

/// Stable label values for `gateway_rejections_total`. Adding a new
/// reason is a public-API change for dashboards; do it deliberately.
pub mod rejection {
    pub const UNMATCHED: &str = "unmatched";
    pub const AUTH_MISSING: &str = "auth_missing";
    pub const AUTH_BAD: &str = "auth_bad";
    pub const BODY_TOO_LARGE: &str = "body_too_large";
    pub const RATE_LIMITED: &str = "rate_limited";
    pub const NO_UPSTREAM: &str = "no_upstream";
    /// Phase 5: per-route timeout fired before a response was emitted.
    pub const TIMEOUT: &str = "timeout";
    /// Phase 5: every candidate peer's circuit breaker was open.
    pub const CIRCUIT_OPEN: &str = "circuit_open";
    /// Phase 6: every configured LLM provider failed (timeout / connect
    /// error / 5xx) — gateway gives up rather than block forever.
    pub const LLM_ALL_PROVIDERS_FAILED: &str = "llm_all_providers_failed";
    /// Phase 6: LLM request body did not parse as JSON / not OpenAI-shape.
    pub const LLM_BAD_REQUEST: &str = "llm_bad_request";
    /// Phase 7: a per-(scope) token budget was exhausted before the LLM
    /// call could be admitted.
    pub const BUDGET_EXCEEDED: &str = "budget_exceeded";
    /// Phase 7: strict-metering mode is on and the configured metering
    /// sink is unavailable.
    pub const METERING_REQUIRED: &str = "metering_required";
    /// Phase 8: MCP policy denied a tool call before it reached the
    /// upstream.
    pub const MCP_DENIED: &str = "mcp_denied";
    /// Phase 8: MCP policy required approval; the gateway returned an
    /// approval-required JSON-RPC error.
    pub const MCP_APPROVAL_REQUIRED: &str = "mcp_approval_required";
    /// Phase 8: MCP path-guard caught a sensitive path argument.
    pub const MCP_PROTECTED_PATH: &str = "mcp_protected_path";
    /// Phase 8: MCP request body did not parse as JSON-RPC.
    pub const MCP_BAD_REQUEST: &str = "mcp_bad_request";
    /// Phase 8: MCP upstream was unreachable / returned a transport
    /// error before any byte of the response could be observed.
    pub const MCP_UPSTREAM_ERROR: &str = "mcp_upstream_error";
}

/// Stable label values for `gateway_llm_provider_attempts_total`. Adding
/// a new outcome is a public-API change for dashboards.
pub mod llm_outcome {
    pub const SUCCESS: &str = "success";
    pub const TIMEOUT: &str = "timeout";
    pub const CONNECT_ERROR: &str = "connect_error";
    pub const UPSTREAM_ERROR: &str = "upstream_error";
}

/// Stable label values for `gateway_llm_tokens_total`'s `kind` label.
pub mod llm_token_kind {
    pub const PROMPT: &str = "prompt";
    pub const COMPLETION: &str = "completion";
}

/// Stable label values for `gateway_budget_decisions_total`.
pub mod budget_decision {
    pub const ALLOW: &str = "allow";
    pub const DENY: &str = "deny";
}

/// Stable label values for `gateway_metering_events_total`.
pub mod metering_outcome {
    /// Event was put on the in-process queue successfully.
    pub const ACCEPTED: &str = "accepted";
    /// Queue full — event dropped.
    pub const DROPPED: &str = "dropped";
    /// Worker tried to flush and the upstream rejected/refused.
    pub const FAILED: &str = "failed";
    /// Worker successfully shipped a batch upstream.
    pub const FLUSHED: &str = "flushed";
}

/// Stable label values for `gateway_tool_policy_decisions_total`.
pub mod tool_policy {
    pub const ALLOW: &str = "allow";
    pub const DENY: &str = "deny";
    pub const APPROVAL_REQUIRED: &str = "approval_required";
    pub const PROTECTED_PATH: &str = "protected_path";
}

/// Stable label values for `gateway_tool_calls_total`'s `outcome` label.
pub mod tool_call_outcome {
    pub const FORWARDED: &str = "forwarded";
    pub const UPSTREAM_ERROR: &str = "upstream_error";
    pub const TIMEOUT: &str = "timeout";
    pub const BAD_REQUEST: &str = "bad_request";
}

/// Stable label values for `gateway_circuit_breaker_decisions_total`.
pub mod cb_decision {
    pub const ALLOW: &str = "allow";
    pub const DENY: &str = "deny";
    pub const TRIP: &str = "trip";
    pub const RESET: &str = "reset";
    pub const HALF_OPEN: &str = "half_open";
}

/// Process-wide gateway metrics.
pub struct Metrics {
    pub registry: Registry,
    pub requests_total: IntCounterVec,
    pub rejections_total: IntCounterVec,
    pub request_duration_ms: HistogramVec,
    pub inflight_requests: IntGauge,
    // Phase 5 — resilience.
    pub retries_total: IntCounterVec,
    pub circuit_breaker_decisions_total: IntCounterVec,
    pub upstream_attempts_total: IntCounterVec,
    // Phase 6 — LLM routing.
    pub llm_requests_total: IntCounterVec,
    pub llm_provider_attempts_total: IntCounterVec,
    pub llm_tokens_total: IntCounterVec,
    // Phase 7 — budgets + metering.
    pub budget_decisions_total: IntCounterVec,
    pub metering_events_total: IntCounterVec,
    // Phase 8 — MCP / tool governance.
    pub tool_policy_decisions_total: IntCounterVec,
    pub tool_calls_total: IntCounterVec,
}

impl std::fmt::Debug for Metrics {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Metrics").finish()
    }
}

impl Metrics {
    /// Build a fresh registry and register all gateway metrics.
    pub fn new() -> Self {
        let registry = Registry::new();
        let requests_total = register_int_counter_vec_with_registry!(
            "gateway_requests_total",
            "Total gateway requests by route, method, and downstream status.",
            &["route", "method", "status"],
            registry,
        )
        .expect("register gateway_requests_total");
        let rejections_total = register_int_counter_vec_with_registry!(
            "gateway_rejections_total",
            "Requests rejected by the gateway before the upstream, by route and reason.",
            &["route", "reason"],
            registry,
        )
        .expect("register gateway_rejections_total");
        let request_duration_ms = register_histogram_vec_with_registry!(
            "gateway_request_duration_ms",
            "End-to-end request duration observed at the gateway, in milliseconds.",
            &["route"],
            vec![1.0, 5.0, 10.0, 25.0, 50.0, 100.0, 250.0, 500.0, 1000.0, 2500.0, 5000.0, 10000.0],
            registry,
        )
        .expect("register gateway_request_duration_ms");
        let inflight_requests = register_int_gauge_with_registry!(
            "gateway_inflight_requests",
            "Currently in-flight requests being handled by the gateway.",
            registry,
        )
        .expect("register gateway_inflight_requests");
        let retries_total = register_int_counter_vec_with_registry!(
            "gateway_retries_total",
            "Upstream retries fired by the resilience layer, by route and reason.",
            &["route", "reason"],
            registry,
        )
        .expect("register gateway_retries_total");
        let circuit_breaker_decisions_total = register_int_counter_vec_with_registry!(
            "gateway_circuit_breaker_decisions_total",
            "Circuit breaker decisions, by route and decision label.",
            &["route", "decision"],
            registry,
        )
        .expect("register gateway_circuit_breaker_decisions_total");
        let upstream_attempts_total = register_int_counter_vec_with_registry!(
            "gateway_upstream_attempts_total",
            "Upstream attempts at the gateway, by route, upstream peer, and outcome.",
            &["route", "upstream", "outcome"],
            registry,
        )
        .expect("register gateway_upstream_attempts_total");
        let llm_requests_total = register_int_counter_vec_with_registry!(
            "gateway_llm_requests_total",
            "LLM-route requests handled, by route, provider, and downstream status.",
            &["route", "provider", "status"],
            registry,
        )
        .expect("register gateway_llm_requests_total");
        let llm_provider_attempts_total = register_int_counter_vec_with_registry!(
            "gateway_llm_provider_attempts_total",
            "Per-provider attempts on LLM routes, by route, provider, and outcome.",
            &["route", "provider", "outcome"],
            registry,
        )
        .expect("register gateway_llm_provider_attempts_total");
        let llm_tokens_total = register_int_counter_vec_with_registry!(
            "gateway_llm_tokens_total",
            "LLM tokens reported by the upstream provider, by route, provider, model, and kind.",
            &["route", "provider", "model", "kind"],
            registry,
        )
        .expect("register gateway_llm_tokens_total");
        let budget_decisions_total = register_int_counter_vec_with_registry!(
            "gateway_budget_decisions_total",
            "Pre-call budget decisions on LLM routes, by policy, scope, and decision.",
            &["policy", "scope", "decision"],
            registry,
        )
        .expect("register gateway_budget_decisions_total");
        let metering_events_total = register_int_counter_vec_with_registry!(
            "gateway_metering_events_total",
            "Lifecycle of usage events through the metering sink, by sink and outcome.",
            &["sink", "outcome"],
            registry,
        )
        .expect("register gateway_metering_events_total");
        let tool_policy_decisions_total = register_int_counter_vec_with_registry!(
            "gateway_tool_policy_decisions_total",
            "MCP/tool policy decisions on agent traffic, by route, tool, and decision.",
            &["route", "tool", "decision"],
            registry,
        )
        .expect("register gateway_tool_policy_decisions_total");
        let tool_calls_total = register_int_counter_vec_with_registry!(
            "gateway_tool_calls_total",
            "Tool calls forwarded to (or rejected before) the MCP upstream, by route, tool, and outcome.",
            &["route", "tool", "outcome"],
            registry,
        )
        .expect("register gateway_tool_calls_total");
        Self {
            registry,
            requests_total,
            rejections_total,
            request_duration_ms,
            inflight_requests,
            retries_total,
            circuit_breaker_decisions_total,
            upstream_attempts_total,
            llm_requests_total,
            llm_provider_attempts_total,
            llm_tokens_total,
            budget_decisions_total,
            metering_events_total,
            tool_policy_decisions_total,
            tool_calls_total,
        }
    }

    /// Convenience wrapper that returns an `Arc`. Most call sites want
    /// this; cloning the `Arc` shares the registry.
    pub fn shared() -> Arc<Self> {
        Arc::new(Self::new())
    }

    /// Increment the request counter. `route` falls back to `_unmatched`
    /// when no route matched (so dashboards don't see empty labels).
    pub fn observe_request(&self, route: Option<&str>, method: &str, status: u16) {
        let route = route.unwrap_or("_unmatched");
        let status = status.to_string();
        self.requests_total
            .with_label_values(&[route, method, &status])
            .inc();
    }

    /// Increment a rejection counter.
    pub fn observe_rejection(&self, route: Option<&str>, reason: &str) {
        let route = route.unwrap_or("_unmatched");
        self.rejections_total
            .with_label_values(&[route, reason])
            .inc();
    }

    /// Observe a request duration. `route` falls back like `observe_request`.
    pub fn observe_duration(&self, route: Option<&str>, ms: u64) {
        let route = route.unwrap_or("_unmatched");
        self.request_duration_ms
            .with_label_values(&[route])
            .observe(ms as f64);
    }

    pub fn inflight_inc(&self) {
        self.inflight_requests.inc();
    }
    pub fn inflight_dec(&self) {
        self.inflight_requests.dec();
    }

    /// Increment the retry counter. `reason` should be a stable label
    /// from `RetryReason::label`.
    pub fn observe_retry(&self, route: Option<&str>, reason: &str) {
        let route = route.unwrap_or("_unmatched");
        self.retries_total.with_label_values(&[route, reason]).inc();
    }

    /// Increment a circuit-breaker decision counter. `decision` is a
    /// label from `cb_decision`.
    pub fn observe_circuit_breaker_decision(&self, route: Option<&str>, decision: &str) {
        let route = route.unwrap_or("_unmatched");
        self.circuit_breaker_decisions_total
            .with_label_values(&[route, decision])
            .inc();
    }

    /// Increment an upstream-attempt counter. `outcome` is the label
    /// from `AttemptOutcome::label`.
    pub fn observe_upstream_attempt(&self, route: Option<&str>, upstream: &str, outcome: &str) {
        let route = route.unwrap_or("_unmatched");
        let upstream = if upstream.is_empty() { "-" } else { upstream };
        self.upstream_attempts_total
            .with_label_values(&[route, upstream, outcome])
            .inc();
    }

    // --- Phase 6: LLM helpers ------------------------------------------

    /// Increment the LLM-request counter on a final response.
    pub fn observe_llm_request(&self, route: &str, provider: &str, status: u16) {
        let status = status.to_string();
        self.llm_requests_total
            .with_label_values(&[route, provider, &status])
            .inc();
    }

    /// Increment a per-provider attempt outcome (success / timeout /
    /// connect_error / upstream_error). Use the constants in
    /// `crate::metrics::llm_outcome`.
    pub fn observe_llm_provider_attempt(&self, route: &str, provider: &str, outcome: &str) {
        self.llm_provider_attempts_total
            .with_label_values(&[route, provider, outcome])
            .inc();
    }

    /// Add `tokens` to the prompt/completion counter for a route +
    /// provider + model. Use the constants in
    /// `crate::metrics::llm_token_kind`.
    pub fn observe_llm_tokens(
        &self,
        route: &str,
        provider: &str,
        model: &str,
        kind: &str,
        tokens: u64,
    ) {
        if tokens == 0 {
            return;
        }
        self.llm_tokens_total
            .with_label_values(&[route, provider, model, kind])
            .inc_by(tokens);
    }

    // --- Phase 7: budget + metering helpers -----------------------------

    /// Increment the budget-decision counter. Use the constants in
    /// `crate::metrics::budget_decision`.
    pub fn observe_budget_decision(&self, policy: &str, scope: &str, decision: &str) {
        self.budget_decisions_total
            .with_label_values(&[policy, scope, decision])
            .inc();
    }

    /// Increment the metering-events counter. Use the constants in
    /// `crate::metrics::metering_outcome`.
    pub fn observe_metering_event(&self, sink: &str, outcome: &str) {
        self.metering_events_total
            .with_label_values(&[sink, outcome])
            .inc();
    }

    // --- Phase 8: MCP / tool governance helpers ------------------------

    /// Increment the tool-policy decision counter. `decision` should be
    /// one of the constants in `crate::metrics::tool_policy`. The
    /// `tool` label falls back to `_unknown` when the request did not
    /// carry an identifiable `tools/call`.
    pub fn observe_tool_policy_decision(&self, route: &str, tool: Option<&str>, decision: &str) {
        let tool = tool.unwrap_or("_unknown");
        self.tool_policy_decisions_total
            .with_label_values(&[route, tool, decision])
            .inc();
    }

    /// Increment the tool-call counter. `outcome` should be one of the
    /// constants in `crate::metrics::tool_call_outcome`.
    pub fn observe_tool_call(&self, route: &str, tool: Option<&str>, outcome: &str) {
        let tool = tool.unwrap_or("_unknown");
        self.tool_calls_total
            .with_label_values(&[route, tool, outcome])
            .inc();
    }

    /// Render the Prometheus text exposition format. Suitable for the
    /// `/metrics` endpoint body.
    pub fn render_text(&self) -> String {
        let mut buf = Vec::with_capacity(4096);
        let encoder = TextEncoder::new();
        let mfs = self.registry.gather();
        if encoder.encode(&mfs, &mut buf).is_err() {
            return String::new();
        }
        String::from_utf8(buf).unwrap_or_default()
    }
}

impl Default for Metrics {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn requests_counter_increments_visibly() {
        let m = Metrics::new();
        m.observe_request(Some("api-echo"), "GET", 200);
        m.observe_request(Some("api-echo"), "GET", 200);
        m.observe_request(Some("api-echo"), "POST", 500);
        let txt = m.render_text();
        assert!(txt.contains("# TYPE gateway_requests_total counter"));
        assert!(txt.contains(
            "gateway_requests_total{method=\"GET\",route=\"api-echo\",status=\"200\"} 2"
        ));
        assert!(txt.contains(
            "gateway_requests_total{method=\"POST\",route=\"api-echo\",status=\"500\"} 1"
        ));
    }

    #[test]
    fn rejections_counter_records_reason() {
        let m = Metrics::new();
        m.observe_rejection(Some("api-users"), rejection::AUTH_MISSING);
        m.observe_rejection(Some("api-users"), rejection::RATE_LIMITED);
        let txt = m.render_text();
        assert!(txt.contains("# TYPE gateway_rejections_total counter"));
        assert!(txt.contains("reason=\"auth_missing\""));
        assert!(txt.contains("reason=\"rate_limited\""));
    }

    #[test]
    fn duration_histogram_observes() {
        let m = Metrics::new();
        m.observe_duration(Some("api-echo"), 12);
        m.observe_duration(Some("api-echo"), 250);
        let txt = m.render_text();
        assert!(txt.contains("# TYPE gateway_request_duration_ms histogram"));
        assert!(txt.contains("gateway_request_duration_ms_count{route=\"api-echo\"} 2"));
    }

    #[test]
    fn inflight_gauge_moves() {
        let m = Metrics::new();
        m.inflight_inc();
        m.inflight_inc();
        m.inflight_dec();
        let txt = m.render_text();
        assert!(txt.contains("# TYPE gateway_inflight_requests gauge"));
        assert!(txt.contains("gateway_inflight_requests 1"));
    }

    #[test]
    fn unmatched_route_label_used_when_none() {
        let m = Metrics::new();
        m.observe_rejection(None, rejection::UNMATCHED);
        let txt = m.render_text();
        assert!(txt.contains("route=\"_unmatched\""));
    }

    #[test]
    fn retry_counter_records_reason() {
        let m = Metrics::new();
        m.observe_retry(Some("api-flaky"), "connect_error");
        m.observe_retry(Some("api-flaky"), "timeout");
        m.observe_retry(Some("api-flaky"), "connect_error");
        let txt = m.render_text();
        assert!(txt.contains("# TYPE gateway_retries_total counter"));
        assert!(
            txt.contains("gateway_retries_total{reason=\"connect_error\",route=\"api-flaky\"} 2")
        );
        assert!(txt.contains("gateway_retries_total{reason=\"timeout\",route=\"api-flaky\"} 1"));
    }

    #[test]
    fn circuit_breaker_decision_counter_records_decision() {
        let m = Metrics::new();
        m.observe_circuit_breaker_decision(Some("api-dead"), cb_decision::TRIP);
        m.observe_circuit_breaker_decision(Some("api-dead"), cb_decision::DENY);
        let txt = m.render_text();
        assert!(txt.contains("# TYPE gateway_circuit_breaker_decisions_total counter"));
        assert!(txt.contains("decision=\"trip\""));
        assert!(txt.contains("decision=\"deny\""));
    }

    #[test]
    fn upstream_attempts_counter_records_outcome() {
        let m = Metrics::new();
        m.observe_upstream_attempt(Some("r"), "127.0.0.1:9090", "success");
        m.observe_upstream_attempt(Some("r"), "127.0.0.1:1", "connect_error");
        m.observe_upstream_attempt(Some("r"), "", "timeout");
        let txt = m.render_text();
        assert!(txt.contains("# TYPE gateway_upstream_attempts_total counter"));
        assert!(txt.contains("upstream=\"127.0.0.1:9090\""));
        assert!(txt.contains("upstream=\"127.0.0.1:1\""));
        assert!(txt.contains("upstream=\"-\""));
    }

    #[test]
    fn render_text_emits_help_and_type_blocks_after_observation() {
        let m = Metrics::new();
        // Counters/histograms only emit a metric family once they have
        // labeled observations; the gauge emits unconditionally.
        m.observe_request(Some("r"), "GET", 200);
        m.observe_rejection(Some("r"), rejection::AUTH_BAD);
        m.observe_duration(Some("r"), 1);
        m.observe_retry(Some("r"), "connect_error");
        m.observe_circuit_breaker_decision(Some("r"), cb_decision::ALLOW);
        m.observe_upstream_attempt(Some("r"), "127.0.0.1:9090", "success");
        m.observe_llm_request("chat", "mock-llm-1", 200);
        m.observe_llm_provider_attempt("chat", "mock-llm-1", llm_outcome::SUCCESS);
        m.observe_llm_tokens("chat", "mock-llm-1", "axon-sim", llm_token_kind::PROMPT, 4);
        m.observe_budget_decision("default-chat", "run", budget_decision::ALLOW);
        m.observe_metering_event("tokengate", metering_outcome::ACCEPTED);
        m.observe_tool_policy_decision("mcp-tools", Some("coding/read_file"), tool_policy::ALLOW);
        m.observe_tool_call(
            "mcp-tools",
            Some("coding/read_file"),
            tool_call_outcome::FORWARDED,
        );
        let txt = m.render_text();
        for needle in [
            "# HELP gateway_requests_total",
            "# TYPE gateway_requests_total counter",
            "# HELP gateway_rejections_total",
            "# TYPE gateway_rejections_total counter",
            "# HELP gateway_request_duration_ms",
            "# TYPE gateway_request_duration_ms histogram",
            "# HELP gateway_inflight_requests",
            "# TYPE gateway_inflight_requests gauge",
            "# HELP gateway_retries_total",
            "# TYPE gateway_retries_total counter",
            "# HELP gateway_circuit_breaker_decisions_total",
            "# TYPE gateway_circuit_breaker_decisions_total counter",
            "# HELP gateway_upstream_attempts_total",
            "# TYPE gateway_upstream_attempts_total counter",
            "# HELP gateway_llm_requests_total",
            "# TYPE gateway_llm_requests_total counter",
            "# HELP gateway_llm_provider_attempts_total",
            "# TYPE gateway_llm_provider_attempts_total counter",
            "# HELP gateway_llm_tokens_total",
            "# TYPE gateway_llm_tokens_total counter",
            "# HELP gateway_budget_decisions_total",
            "# TYPE gateway_budget_decisions_total counter",
            "# HELP gateway_metering_events_total",
            "# TYPE gateway_metering_events_total counter",
            "# HELP gateway_tool_policy_decisions_total",
            "# TYPE gateway_tool_policy_decisions_total counter",
            "# HELP gateway_tool_calls_total",
            "# TYPE gateway_tool_calls_total counter",
        ] {
            assert!(
                txt.contains(needle),
                "expected `{needle}` in metrics text:\n{txt}"
            );
        }
    }

    #[test]
    fn llm_request_counter_records_status_label() {
        let m = Metrics::new();
        m.observe_llm_request("chat", "mock-llm-1", 200);
        m.observe_llm_request("chat", "mock-llm-1", 200);
        m.observe_llm_request("chat", "mock-llm-2", 502);
        let txt = m.render_text();
        assert!(txt.contains("provider=\"mock-llm-1\""));
        assert!(txt.contains("status=\"200\""));
        assert!(txt.contains("status=\"502\""));
    }

    #[test]
    fn llm_provider_attempt_counter_records_outcomes() {
        let m = Metrics::new();
        m.observe_llm_provider_attempt("chat", "mock-llm-1", llm_outcome::UPSTREAM_ERROR);
        m.observe_llm_provider_attempt("chat", "mock-llm-2", llm_outcome::SUCCESS);
        let txt = m.render_text();
        assert!(txt.contains("outcome=\"upstream_error\""));
        assert!(txt.contains("outcome=\"success\""));
    }

    #[test]
    fn budget_decisions_counter_records_decision() {
        let m = Metrics::new();
        m.observe_budget_decision("default-chat", "run", budget_decision::ALLOW);
        m.observe_budget_decision("default-chat", "run", budget_decision::DENY);
        m.observe_budget_decision("default-chat", "run", budget_decision::DENY);
        let txt = m.render_text();
        assert!(txt.contains("# TYPE gateway_budget_decisions_total counter"));
        assert!(txt.contains("decision=\"allow\""));
        assert!(txt.contains("decision=\"deny\""));
        assert!(txt.contains("policy=\"default-chat\""));
        assert!(txt.contains("scope=\"run\""));
    }

    #[test]
    fn metering_events_counter_records_outcome() {
        let m = Metrics::new();
        m.observe_metering_event("tokengate", metering_outcome::ACCEPTED);
        m.observe_metering_event("tokengate", metering_outcome::DROPPED);
        m.observe_metering_event("tokengate", metering_outcome::FLUSHED);
        m.observe_metering_event("tokengate", metering_outcome::FAILED);
        let txt = m.render_text();
        assert!(txt.contains("# TYPE gateway_metering_events_total counter"));
        for o in ["accepted", "dropped", "flushed", "failed"] {
            assert!(txt.contains(&format!("outcome=\"{o}\"")), "missing {o}");
        }
        assert!(txt.contains("sink=\"tokengate\""));
    }

    #[test]
    fn tool_policy_decision_counter_records_decision() {
        let m = Metrics::new();
        m.observe_tool_policy_decision("mcp-tools", Some("coding/read_file"), tool_policy::ALLOW);
        m.observe_tool_policy_decision("mcp-tools", Some("secrets/read"), tool_policy::DENY);
        m.observe_tool_policy_decision(
            "mcp-tools",
            Some("coding/write_file"),
            tool_policy::APPROVAL_REQUIRED,
        );
        m.observe_tool_policy_decision("mcp-tools", None, tool_policy::DENY);
        let txt = m.render_text();
        assert!(txt.contains("# TYPE gateway_tool_policy_decisions_total counter"));
        assert!(txt.contains("decision=\"allow\""));
        assert!(txt.contains("decision=\"deny\""));
        assert!(txt.contains("decision=\"approval_required\""));
        assert!(txt.contains("tool=\"_unknown\""), "tool fallback label");
    }

    #[test]
    fn tool_calls_counter_records_outcome() {
        let m = Metrics::new();
        m.observe_tool_call(
            "mcp-tools",
            Some("coding/read_file"),
            tool_call_outcome::FORWARDED,
        );
        m.observe_tool_call(
            "mcp-tools",
            Some("coding/read_file"),
            tool_call_outcome::UPSTREAM_ERROR,
        );
        let txt = m.render_text();
        assert!(txt.contains("# TYPE gateway_tool_calls_total counter"));
        assert!(txt.contains("outcome=\"forwarded\""));
        assert!(txt.contains("outcome=\"upstream_error\""));
        assert!(txt.contains("tool=\"coding/read_file\""));
    }

    #[test]
    fn llm_tokens_counter_skips_zero_and_sums() {
        let m = Metrics::new();
        m.observe_llm_tokens("chat", "p", "m", llm_token_kind::PROMPT, 0);
        m.observe_llm_tokens("chat", "p", "m", llm_token_kind::PROMPT, 7);
        m.observe_llm_tokens("chat", "p", "m", llm_token_kind::PROMPT, 3);
        m.observe_llm_tokens("chat", "p", "m", llm_token_kind::COMPLETION, 11);
        let txt = m.render_text();
        assert!(txt.contains("kind=\"prompt\""));
        assert!(txt.contains("kind=\"completion\""));
        // Sum: 7 + 3 = 10 prompt tokens.
        assert!(
            txt.contains(
                "gateway_llm_tokens_total{kind=\"prompt\",model=\"m\",provider=\"p\",route=\"chat\"} 10"
            ),
            "missing summed prompt token count:\n{txt}"
        );
    }
}
