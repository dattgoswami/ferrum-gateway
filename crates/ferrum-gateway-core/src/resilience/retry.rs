//! Retry policy: pure decision logic. No I/O, no async.
//!
//! Phase 5 retries cover **connect-level failures** only:
//! `fail_to_connect` and `error_while_proxy` in the Pingora data plane.
//! HTTP-status-based retry is not wired in this phase (see the module
//! doc on `resilience/mod.rs`); this module deliberately does not
//! expose a `should_retry_on_status` API.

use crate::config::RetryConfig;

/// What kind of failure triggered a retry decision. Used for metric
/// labels on `gateway_retries_total{reason=...}`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RetryReason {
    /// TCP connect failed (refused, unreachable, DNS error).
    ConnectError,
    /// Connect or read timeout fired before bytes flowed.
    Timeout,
    /// Connection was reset mid-flight.
    Reset,
}

impl RetryReason {
    pub fn label(&self) -> &'static str {
        match self {
            RetryReason::ConnectError => "connect_error",
            RetryReason::Timeout => "timeout",
            RetryReason::Reset => "reset",
        }
    }
}

/// A retry decision is either "retry" or "give up".
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RetryDecision {
    Retry,
    GiveUp,
}

/// Compiled per-route retry policy.
#[derive(Debug, Clone)]
pub struct RetryPolicy {
    /// Maximum total upstream attempts (initial try + retries). 1 means
    /// "no retries". 0 is normalized to 1.
    pub max_attempts: u32,
    /// Methods that may retry beyond the built-in idempotent set.
    /// Stored uppercased for comparison.
    pub extra_idempotent_methods: Vec<String>,
    /// Statuses configured for HTTP-status retry. Phase 5 records the
    /// list for future use; the data plane ignores it.
    pub retry_on_status: Vec<u16>,
}

impl RetryPolicy {
    /// Build a policy from config. `RetryConfig::max_attempts` is
    /// interpreted as the number of *retries* in the spec/example
    /// (`max_attempts = 2` → up to 2 retries → 3 total tries) to match
    /// `gateway.example.toml`.
    pub fn from_config(c: &RetryConfig) -> Self {
        let total = c.max_attempts.saturating_add(1).max(1);
        Self {
            max_attempts: total,
            extra_idempotent_methods: c
                .retry_on_methods
                .iter()
                .map(|m| m.to_ascii_uppercase())
                .collect(),
            retry_on_status: c.retry_on_status.clone(),
        }
    }

    /// True if this policy allows any retries at all.
    pub fn enabled(&self) -> bool {
        self.max_attempts > 1
    }

    /// True if the method is treated as safe-to-retry.
    pub fn method_is_retryable(&self, method_upper: &str) -> bool {
        if is_idempotent(method_upper) {
            return true;
        }
        self.extra_idempotent_methods
            .iter()
            .any(|m| m == method_upper)
    }
}

impl Default for RetryPolicy {
    fn default() -> Self {
        Self {
            max_attempts: 1,
            extra_idempotent_methods: Vec::new(),
            retry_on_status: Vec::new(),
        }
    }
}

/// Built-in idempotent HTTP methods per RFC 7231 §4.2.2 (sans `CONNECT`).
/// Method must already be uppercased.
pub fn is_idempotent(method_upper: &str) -> bool {
    matches!(
        method_upper,
        "GET" | "HEAD" | "OPTIONS" | "PUT" | "DELETE" | "TRACE"
    )
}

/// Decide whether a connect-level failure should retry.
///
/// All inputs are inexpensive copies; the data plane calls this per
/// failed attempt. The function does **not** mutate any state — the
/// caller is responsible for incrementing attempt counters and
/// bumping metrics on the returned `Retry` branch.
///
/// `attempts_so_far` is the count *including* the attempt that just
/// failed. So with `max_attempts = 3` and `attempts_so_far = 1`, two
/// retries are still permitted.
pub fn should_retry_on_connect(
    policy: &RetryPolicy,
    method_upper: &str,
    streaming: bool,
    circuit_allows_more: bool,
    attempts_so_far: u32,
) -> RetryDecision {
    if !policy.enabled() {
        return RetryDecision::GiveUp;
    }
    if streaming {
        return RetryDecision::GiveUp;
    }
    if !policy.method_is_retryable(method_upper) {
        return RetryDecision::GiveUp;
    }
    if !circuit_allows_more {
        return RetryDecision::GiveUp;
    }
    if attempts_so_far >= policy.max_attempts {
        return RetryDecision::GiveUp;
    }
    RetryDecision::Retry
}

#[cfg(test)]
mod tests {
    use super::*;

    fn policy(max_attempts: u32) -> RetryPolicy {
        RetryPolicy {
            max_attempts,
            extra_idempotent_methods: vec![],
            retry_on_status: vec![],
        }
    }

    #[test]
    fn idempotent_methods_table() {
        for m in ["GET", "HEAD", "OPTIONS", "PUT", "DELETE", "TRACE"] {
            assert!(is_idempotent(m), "{m} should be idempotent");
        }
        for m in ["POST", "PATCH", "CONNECT", "FOO", ""] {
            assert!(!is_idempotent(m), "{m} should NOT be idempotent");
        }
    }

    #[test]
    fn from_config_total_attempts_is_retries_plus_one() {
        let cfg = RetryConfig {
            max_attempts: 2,
            retry_on_status: vec![502, 503],
            retry_on_methods: vec!["POST".into()],
        };
        let p = RetryPolicy::from_config(&cfg);
        assert_eq!(p.max_attempts, 3);
        assert!(p.enabled());
        assert!(p.method_is_retryable("GET"));
        assert!(p.method_is_retryable("POST"));
        assert!(!p.method_is_retryable("PATCH"));
        assert_eq!(p.retry_on_status, vec![502, 503]);
    }

    #[test]
    fn from_config_zero_means_no_retry() {
        let cfg = RetryConfig::default();
        let p = RetryPolicy::from_config(&cfg);
        assert_eq!(p.max_attempts, 1);
        assert!(!p.enabled());
    }

    #[test]
    fn should_retry_disabled_policy() {
        let p = policy(1);
        assert_eq!(
            should_retry_on_connect(&p, "GET", false, true, 1),
            RetryDecision::GiveUp
        );
    }

    #[test]
    fn should_retry_streaming_route_never_retries() {
        let p = policy(3);
        assert_eq!(
            should_retry_on_connect(&p, "GET", true, true, 1),
            RetryDecision::GiveUp
        );
    }

    #[test]
    fn should_retry_non_idempotent_method_does_not_retry() {
        let p = policy(3);
        assert_eq!(
            should_retry_on_connect(&p, "POST", false, true, 1),
            RetryDecision::GiveUp
        );
    }

    #[test]
    fn should_retry_idempotent_method_does_retry() {
        let p = policy(3);
        assert_eq!(
            should_retry_on_connect(&p, "GET", false, true, 1),
            RetryDecision::Retry
        );
    }

    #[test]
    fn should_retry_respects_circuit_open() {
        let p = policy(3);
        assert_eq!(
            should_retry_on_connect(&p, "GET", false, false, 1),
            RetryDecision::GiveUp
        );
    }

    #[test]
    fn should_retry_caps_at_max_attempts() {
        let p = policy(2);
        // 1 attempt done so far, one retry remaining
        assert_eq!(
            should_retry_on_connect(&p, "GET", false, true, 1),
            RetryDecision::Retry
        );
        // 2 attempts done so far, no more retries
        assert_eq!(
            should_retry_on_connect(&p, "GET", false, true, 2),
            RetryDecision::GiveUp
        );
    }

    #[test]
    fn opt_in_method_via_config_can_retry() {
        let cfg = RetryConfig {
            max_attempts: 1,
            retry_on_status: vec![],
            retry_on_methods: vec!["POST".into()],
        };
        let p = RetryPolicy::from_config(&cfg);
        assert_eq!(
            should_retry_on_connect(&p, "POST", false, true, 1),
            RetryDecision::Retry
        );
    }

    #[test]
    fn retry_reason_labels_are_stable() {
        assert_eq!(RetryReason::ConnectError.label(), "connect_error");
        assert_eq!(RetryReason::Timeout.label(), "timeout");
        assert_eq!(RetryReason::Reset.label(), "reset");
    }
}
