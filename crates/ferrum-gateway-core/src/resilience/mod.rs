//! Resilience primitives: timeouts, retry policy, request-attempt
//! tracking, and a passive circuit breaker.
//!
//! All the logic in this module is pure (no I/O). The data plane in
//! `ferrum-gateway-server` wires these primitives into Pingora hooks.
//! Tests inject the same `Clock` trait used by the rate limiter so the
//! circuit-breaker FSM is deterministic.
//!
//! Phase 5 scope:
//!   - Per-route timeout (consumed by the data plane via Pingora
//!     `PeerOptions`).
//!   - Bounded retry on connect-level failures for idempotent methods.
//!   - Per-(route, upstream) circuit breaker with `Closed → Open →
//!     HalfOpen → Closed` transitions.
//!   - Request-attempt records carried on `RequestContext`.
//!
//! Out of scope (deferred to later phases):
//!   - HTTP-status-based retry. The `retries.retry_on_status` field is
//!     parsed and validated, but the data plane does not act on it
//!     yet — Pingora has already started forwarding the upstream
//!     response by the time `response_filter` runs. A retry path that
//!     buffers non-streaming responses lands when LLM/MCP fallback
//!     forces it.

pub mod attempt;
pub mod circuit_breaker;
pub mod retry;

pub use attempt::{AttemptOutcome, RequestAttempt};
pub use circuit_breaker::{
    CircuitBreakerConfig, CircuitBreakerDecision, CircuitBreakerSet, CircuitState,
};
pub use retry::{is_idempotent, should_retry_on_connect, RetryDecision, RetryPolicy, RetryReason};
