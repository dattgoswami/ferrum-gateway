//! Per-upstream-attempt records carried on `RequestContext`.
//!
//! Modeled after Zuul's `RequestAttempt` but reduced to fields the
//! gateway actually populates today. Each retry produces another
//! entry; the final entry's outcome/status is the request's outcome.

use serde::Serialize;
use std::time::{Duration, Instant};

/// What happened on a single upstream attempt. Stable label values for
/// `gateway_upstream_attempts_total{outcome=...}`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum AttemptOutcome {
    /// Upstream returned a response (any status).
    Success,
    /// TCP connect failed (refused, unreachable, DNS error).
    ConnectError,
    /// Connect or read timeout fired.
    Timeout,
    /// Connection error after a successful connect (reset, mid-stream).
    UpstreamError,
    /// All candidate peers were circuit-open.
    CircuitOpen,
    /// Attempt is still in-flight.
    Pending,
}

impl AttemptOutcome {
    pub fn label(&self) -> &'static str {
        match self {
            AttemptOutcome::Success => "success",
            AttemptOutcome::ConnectError => "connect_error",
            AttemptOutcome::Timeout => "timeout",
            AttemptOutcome::UpstreamError => "upstream_error",
            AttemptOutcome::CircuitOpen => "circuit_open",
            AttemptOutcome::Pending => "pending",
        }
    }
}

/// One upstream attempt. Created in `upstream_peer`, completed in the
/// success or failure hook.
#[derive(Debug, Clone, Serialize)]
pub struct RequestAttempt {
    /// 1-based attempt number within the request.
    pub attempt: u32,
    /// `host:port` of the chosen peer. Empty if the request failed
    /// before a peer was selected.
    pub upstream: String,
    #[serde(skip)]
    pub started_at: Instant,
    /// Wall-clock duration of this attempt in milliseconds. `0` while
    /// pending.
    pub duration_ms: u64,
    /// Upstream HTTP status, or `-1` while pending or for connect-level
    /// failures.
    pub status: i32,
    pub outcome: AttemptOutcome,
    /// Short, low-cardinality error label suitable for logs and
    /// metrics. Never includes secrets.
    pub error_kind: Option<String>,
}

impl RequestAttempt {
    pub fn new(attempt: u32, upstream: impl Into<String>) -> Self {
        Self {
            attempt,
            upstream: upstream.into(),
            started_at: Instant::now(),
            duration_ms: 0,
            status: -1,
            outcome: AttemptOutcome::Pending,
            error_kind: None,
        }
    }

    pub fn complete_success(&mut self, status: u16) {
        self.duration_ms = elapsed_ms(self.started_at);
        self.status = status as i32;
        self.outcome = AttemptOutcome::Success;
    }

    pub fn complete_failure(&mut self, outcome: AttemptOutcome, error_kind: Option<String>) {
        debug_assert!(
            !matches!(outcome, AttemptOutcome::Success | AttemptOutcome::Pending),
            "complete_failure called with non-failure outcome {outcome:?}"
        );
        self.duration_ms = elapsed_ms(self.started_at);
        self.outcome = outcome;
        self.error_kind = error_kind;
    }
}

fn elapsed_ms(started: Instant) -> u64 {
    let d: Duration = started.elapsed();
    let ms = d.as_millis();
    u64::try_from(ms).unwrap_or(u64::MAX)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn outcome_labels_are_stable() {
        assert_eq!(AttemptOutcome::Success.label(), "success");
        assert_eq!(AttemptOutcome::ConnectError.label(), "connect_error");
        assert_eq!(AttemptOutcome::Timeout.label(), "timeout");
        assert_eq!(AttemptOutcome::UpstreamError.label(), "upstream_error");
        assert_eq!(AttemptOutcome::CircuitOpen.label(), "circuit_open");
        assert_eq!(AttemptOutcome::Pending.label(), "pending");
    }

    #[test]
    fn complete_success_sets_status_and_outcome() {
        let mut a = RequestAttempt::new(1, "127.0.0.1:8080");
        a.complete_success(200);
        assert_eq!(a.status, 200);
        assert_eq!(a.outcome, AttemptOutcome::Success);
    }

    #[test]
    fn complete_failure_records_outcome_and_kind() {
        let mut a = RequestAttempt::new(2, "127.0.0.1:1");
        a.complete_failure(AttemptOutcome::ConnectError, Some("ECONNREFUSED".into()));
        assert_eq!(a.outcome, AttemptOutcome::ConnectError);
        assert_eq!(a.status, -1);
        assert_eq!(a.error_kind.as_deref(), Some("ECONNREFUSED"));
    }

    #[test]
    fn serialize_is_stable_shape() {
        let mut a = RequestAttempt::new(1, "127.0.0.1:9090");
        a.complete_success(204);
        let v = serde_json::to_value(&a).unwrap();
        assert_eq!(v["attempt"], 1);
        assert_eq!(v["upstream"], "127.0.0.1:9090");
        assert_eq!(v["status"], 204);
        assert_eq!(v["outcome"], "success");
        // started_at is intentionally skipped.
        assert!(v.get("started_at").is_none());
    }
}
