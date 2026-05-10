//! `ferrum-gateway-core` — generic gateway primitives.
//!
//! Phase 1 surface: config types, parsing, and validation.
//! Phase 2 added: per-request context, router, upstream pool.
//! Phase 3 added: API-key auth, token-bucket rate limiting, body limits,
//! sensitive-header redaction helpers, Prometheus metrics.
//! Phase 5 added: timeouts (carried by config + per-route runtime),
//! retry policy, request-attempt records, and a passive circuit
//! breaker keyed by `(route, upstream)`.
//! Phase 6 added: a generic event-sink primitive (in-memory ring
//! buffer + trait), and label-keyed metric families used by the
//! agent-native LLM module. The core itself remains agent-free.
//! Phase 8 admits `RouteKind::Mcp` in the router and adds the
//! `tool_policy` / `tool_call_outcome` label families used by the
//! optional `ferrum-gateway-mcp` crate. The core still has no
//! knowledge of MCP semantics — it only owns the abstractions.
//!
//! The core crate intentionally has zero dependencies on
//! `ferrum-gateway-llm`, `ferrum-gateway-mcp`, or `ferrum-gateway-ferrum`,
//! and on the heavy I/O frameworks (pingora, axum, hyper). That is a
//! hard architectural rule: the generic gateway must compile and run on
//! its own.

pub mod auth;
pub mod body_limit;
pub mod config;
pub mod context;
pub mod error;
pub mod events;
pub mod metrics;
pub mod rate_limit;
pub mod redact;
pub mod resilience;
pub mod router;
pub mod upstream;
pub mod usage;

pub use auth::{extract_api_key, AuthDecision, AuthIndex};
pub use body_limit::{check_content_length, BodyLimitDecision};
pub use config::{
    AuthConfig, Config, EventsConfig, LlmConfig, LlmPolicy, LlmProvider, LogFormat, McpAction,
    McpConfig, McpPolicy, MeteringConfig, RateLimitConfig, RateLimitScope, RetryConfig,
    RouteConfig, RouteKind, RouteMatch, ServerConfig, TokengateMeteringConfig,
};
pub use context::RequestContext;
pub use error::ConfigError;
pub use events::{EventSink, GatewayEvent, GatewayEventType, InMemoryEventSink, NoopEventSink};
pub use metrics::{
    budget_decision, llm_outcome, llm_token_kind, metering_outcome, rejection, tool_call_outcome,
    tool_policy, Metrics,
};
pub use rate_limit::{
    build_scope_key, Clock, FakeClock, RateLimitDecision, RateLimiter, SystemClock,
};
pub use redact::{is_sensitive, redact_pairs, redact_value, REDACTED, SENSITIVE_HEADERS};
pub use resilience::{
    is_idempotent, should_retry_on_connect, AttemptOutcome, CircuitBreakerConfig,
    CircuitBreakerDecision, CircuitBreakerSet, CircuitState, RequestAttempt, RetryDecision,
    RetryPolicy, RetryReason,
};
pub use router::{CompiledRoute, Router};
pub use upstream::{UpstreamPeer, UpstreamPool};
pub use usage::{
    now_rfc3339, BudgetConfig, BudgetDecision, BudgetScope, InMemoryUsageSink, NoopUsageSink,
    UsageEvent, UsageSink,
};
