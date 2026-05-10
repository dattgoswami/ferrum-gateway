//! Per-(route, upstream) passive circuit breaker.
//!
//! Pure FSM. Production uses the same `SystemClock` as the rate
//! limiter; tests inject a `FakeClock` for deterministic transitions.
//!
//! State transitions:
//! ```text
//!     ┌──────────┐  failure_count >= threshold      ┌────────┐
//!     │  Closed  ├──────────────────────────────────►  Open  │
//!     └──────────┘                                  └───┬────┘
//!           ▲                                           │ now > opened_at + window_ms
//!  success  │                                           ▼
//!  in       │                                    ┌────────────┐
//!  half-    │                                    │ HalfOpen(p)│
//!  open     │                                    │ p = success_threshold
//!           │                                    └────┬───────┘
//!           │ p reaches 0                             │
//!           └─────────────────────────────────────────┤ failure
//!                                                     ▼
//!                                                  Open (re-armed)
//! ```

use std::collections::HashMap;
use std::sync::Arc;

use parking_lot::Mutex;
use serde::Deserialize;

use crate::error::ConfigError;
use crate::rate_limit::{Clock, SystemClock};

/// Tunables. Each named breaker gets its own instance via
/// `[circuit_breakers.<name>]` in config.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CircuitBreakerConfig {
    /// Consecutive upstream failures that trip the breaker. Must be > 0.
    pub failure_threshold: u32,
    /// Successful probes required in `HalfOpen` to close. 0 is
    /// normalized to 1.
    #[serde(default = "default_success_threshold")]
    pub success_threshold: u32,
    /// How long the breaker stays `Open` before allowing a probe.
    pub open_window_ms: u64,
}

fn default_success_threshold() -> u32 {
    1
}

impl CircuitBreakerConfig {
    pub fn validate(&self, field_prefix: &str) -> Result<(), ConfigError> {
        if self.failure_threshold == 0 {
            return Err(ConfigError::InvalidValue {
                field: format!("{field_prefix}.failure_threshold"),
                value: "0".into(),
                reason: "must be > 0".into(),
            });
        }
        if self.failure_threshold > 1000 {
            return Err(ConfigError::InvalidValue {
                field: format!("{field_prefix}.failure_threshold"),
                value: self.failure_threshold.to_string(),
                reason: "must be <= 1000".into(),
            });
        }
        if self.open_window_ms == 0 {
            return Err(ConfigError::InvalidValue {
                field: format!("{field_prefix}.open_window_ms"),
                value: "0".into(),
                reason: "must be > 0".into(),
            });
        }
        Ok(())
    }
}

/// Snapshot of the breaker state for a single key. Returned to the
/// caller for logs; never mutated directly.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CircuitState {
    Closed,
    Open,
    HalfOpen,
}

impl CircuitState {
    pub fn label(&self) -> &'static str {
        match self {
            CircuitState::Closed => "closed",
            CircuitState::Open => "open",
            CircuitState::HalfOpen => "half_open",
        }
    }
}

/// Outcome of asking the breaker whether to allow a new attempt.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CircuitBreakerDecision {
    /// Closed — request goes through normally.
    Allow,
    /// Open — short-circuit. Caller should fail fast (HTTP 503).
    Deny,
    /// HalfOpen — request goes through as a probe; outcome will
    /// either close or re-arm the breaker.
    HalfOpenProbe,
}

#[derive(Debug, Clone)]
struct BreakerState {
    state: CircuitState,
    consecutive_failures: u32,
    /// When the breaker last entered `Open`, in nanoseconds from the
    /// injected clock.
    opened_at_nanos: u128,
    /// Probes still permitted in `HalfOpen`. Decremented on each
    /// `try_acquire`; bumped back when transitioning into `HalfOpen`.
    half_open_probes_left: u32,
    /// Successes accumulated while in `HalfOpen`. Closes when this
    /// reaches `success_threshold`.
    half_open_successes: u32,
}

impl Default for BreakerState {
    fn default() -> Self {
        Self {
            state: CircuitState::Closed,
            consecutive_failures: 0,
            opened_at_nanos: 0,
            half_open_probes_left: 0,
            half_open_successes: 0,
        }
    }
}

/// Process-wide breaker map. Keyed by `(route_id, upstream host:port)`.
pub struct CircuitBreakerSet {
    config: CircuitBreakerConfig,
    inner: Mutex<HashMap<(String, String), BreakerState>>,
    clock: Arc<dyn Clock>,
}

impl std::fmt::Debug for CircuitBreakerSet {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CircuitBreakerSet")
            .field("config", &self.config)
            .finish()
    }
}

impl CircuitBreakerSet {
    pub fn new(config: CircuitBreakerConfig, clock: Arc<dyn Clock>) -> Self {
        Self {
            config,
            inner: Mutex::new(HashMap::new()),
            clock,
        }
    }

    pub fn with_system_clock(config: CircuitBreakerConfig) -> Self {
        Self::new(config, Arc::new(SystemClock))
    }

    /// Read-only snapshot of the breaker state for one key.
    pub fn state(&self, route_id: &str, upstream: &str) -> CircuitState {
        let g = self.inner.lock();
        g.get(&(route_id.to_string(), upstream.to_string()))
            .map(|s| s.state)
            .unwrap_or(CircuitState::Closed)
    }

    /// Ask whether a new attempt should fire. Drives the
    /// `Open → HalfOpen` transition based on the open window.
    ///
    /// Returns the decision and the *current* state after evaluation
    /// so the caller can log/meter both. Acquiring a half-open probe
    /// decrements the probe budget; if the budget is empty, the
    /// breaker reports `Deny` until the next request allows another
    /// probe.
    pub fn try_acquire(
        &self,
        route_id: &str,
        upstream: &str,
    ) -> (CircuitBreakerDecision, CircuitState) {
        let mut g = self.inner.lock();
        let st = g
            .entry((route_id.to_string(), upstream.to_string()))
            .or_default();

        // Drive open → half_open if the window has passed.
        if st.state == CircuitState::Open {
            let now = self.clock.now_nanos();
            let window_nanos = (self.config.open_window_ms as u128).saturating_mul(1_000_000);
            if now.saturating_sub(st.opened_at_nanos) >= window_nanos {
                st.state = CircuitState::HalfOpen;
                st.half_open_probes_left = self.config.success_threshold.max(1);
                st.half_open_successes = 0;
            }
        }

        match st.state {
            CircuitState::Closed => (CircuitBreakerDecision::Allow, CircuitState::Closed),
            CircuitState::Open => (CircuitBreakerDecision::Deny, CircuitState::Open),
            CircuitState::HalfOpen => {
                if st.half_open_probes_left == 0 {
                    (CircuitBreakerDecision::Deny, CircuitState::HalfOpen)
                } else {
                    st.half_open_probes_left -= 1;
                    (
                        CircuitBreakerDecision::HalfOpenProbe,
                        CircuitState::HalfOpen,
                    )
                }
            }
        }
    }

    /// Record a successful upstream attempt. Closes a half-open
    /// breaker when `success_threshold` is reached.
    pub fn record_success(&self, route_id: &str, upstream: &str) {
        let mut g = self.inner.lock();
        let st = g
            .entry((route_id.to_string(), upstream.to_string()))
            .or_default();
        match st.state {
            CircuitState::Closed => {
                st.consecutive_failures = 0;
            }
            CircuitState::Open => {
                // Stale callback (e.g. fail_to_proxy reordering).
                // Treat as no-op; the breaker will close via the
                // half-open path.
            }
            CircuitState::HalfOpen => {
                st.half_open_successes = st.half_open_successes.saturating_add(1);
                if st.half_open_successes >= self.config.success_threshold.max(1) {
                    st.state = CircuitState::Closed;
                    st.consecutive_failures = 0;
                    st.half_open_probes_left = 0;
                    st.half_open_successes = 0;
                }
            }
        }
    }

    /// Record a failed upstream attempt. May trip the breaker
    /// (closed → open) or re-arm it (half_open → open).
    pub fn record_failure(&self, route_id: &str, upstream: &str) {
        let mut g = self.inner.lock();
        let st = g
            .entry((route_id.to_string(), upstream.to_string()))
            .or_default();
        match st.state {
            CircuitState::Closed => {
                st.consecutive_failures = st.consecutive_failures.saturating_add(1);
                if st.consecutive_failures >= self.config.failure_threshold {
                    st.state = CircuitState::Open;
                    st.opened_at_nanos = self.clock.now_nanos();
                }
            }
            CircuitState::HalfOpen => {
                st.state = CircuitState::Open;
                st.opened_at_nanos = self.clock.now_nanos();
                st.half_open_probes_left = 0;
                st.half_open_successes = 0;
                // Keep consecutive_failures non-zero so a closed
                // re-trip needs threshold consecutive failures from
                // scratch.
                st.consecutive_failures = self.config.failure_threshold;
            }
            CircuitState::Open => {
                // Already open; refresh the open-window so a busy
                // failure stream extends the timeout.
                st.opened_at_nanos = self.clock.now_nanos();
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::rate_limit::FakeClock;
    use std::time::Duration;

    fn cfg(failure_threshold: u32, success_threshold: u32, open_ms: u64) -> CircuitBreakerConfig {
        CircuitBreakerConfig {
            failure_threshold,
            success_threshold,
            open_window_ms: open_ms,
        }
    }

    fn build(
        failure_threshold: u32,
        success_threshold: u32,
        open_ms: u64,
    ) -> (Arc<FakeClock>, CircuitBreakerSet) {
        let clock = Arc::new(FakeClock::new());
        let set = CircuitBreakerSet::new(
            cfg(failure_threshold, success_threshold, open_ms),
            clock.clone(),
        );
        (clock, set)
    }

    #[test]
    fn closed_allows_until_threshold_then_opens() {
        let (_c, set) = build(3, 1, 1_000);
        for _ in 0..3 {
            assert_eq!(set.try_acquire("r", "u").0, CircuitBreakerDecision::Allow);
            set.record_failure("r", "u");
        }
        assert_eq!(set.state("r", "u"), CircuitState::Open);
        assert_eq!(set.try_acquire("r", "u").0, CircuitBreakerDecision::Deny);
    }

    #[test]
    fn open_window_recovers_after_clock_advance() {
        let (clock, set) = build(2, 1, 100);
        set.record_failure("r", "u");
        set.record_failure("r", "u");
        assert_eq!(set.state("r", "u"), CircuitState::Open);
        assert_eq!(set.try_acquire("r", "u").0, CircuitBreakerDecision::Deny);

        clock.advance(Duration::from_millis(101));
        // First call after window: half-open probe granted.
        let (decision, state) = set.try_acquire("r", "u");
        assert_eq!(decision, CircuitBreakerDecision::HalfOpenProbe);
        assert_eq!(state, CircuitState::HalfOpen);
        // Without recording an outcome, no further probe is allowed.
        assert_eq!(set.try_acquire("r", "u").0, CircuitBreakerDecision::Deny);
    }

    #[test]
    fn half_open_success_closes_breaker() {
        let (clock, set) = build(2, 1, 50);
        set.record_failure("r", "u");
        set.record_failure("r", "u");
        clock.advance(Duration::from_millis(60));
        let (d, _) = set.try_acquire("r", "u");
        assert_eq!(d, CircuitBreakerDecision::HalfOpenProbe);
        set.record_success("r", "u");
        assert_eq!(set.state("r", "u"), CircuitState::Closed);
        assert_eq!(set.try_acquire("r", "u").0, CircuitBreakerDecision::Allow);
    }

    #[test]
    fn half_open_failure_reopens() {
        let (clock, set) = build(2, 1, 50);
        set.record_failure("r", "u");
        set.record_failure("r", "u");
        clock.advance(Duration::from_millis(60));
        let (d, _) = set.try_acquire("r", "u");
        assert_eq!(d, CircuitBreakerDecision::HalfOpenProbe);
        set.record_failure("r", "u");
        assert_eq!(set.state("r", "u"), CircuitState::Open);
    }

    #[test]
    fn half_open_requires_success_threshold_to_close() {
        let (clock, set) = build(2, 3, 50);
        set.record_failure("r", "u");
        set.record_failure("r", "u");
        clock.advance(Duration::from_millis(60));
        assert_eq!(
            set.try_acquire("r", "u").0,
            CircuitBreakerDecision::HalfOpenProbe
        );
        set.record_success("r", "u");
        assert_eq!(set.state("r", "u"), CircuitState::HalfOpen);
        set.record_success("r", "u");
        assert_eq!(set.state("r", "u"), CircuitState::HalfOpen);
        set.record_success("r", "u");
        assert_eq!(set.state("r", "u"), CircuitState::Closed);
    }

    #[test]
    fn distinct_keys_are_independent() {
        let (_c, set) = build(2, 1, 100);
        set.record_failure("r1", "u1");
        set.record_failure("r1", "u1");
        assert_eq!(set.state("r1", "u1"), CircuitState::Open);
        assert_eq!(set.state("r1", "u2"), CircuitState::Closed);
        assert_eq!(set.state("r2", "u1"), CircuitState::Closed);
    }

    #[test]
    fn validate_rejects_zero_threshold() {
        let c = cfg(0, 1, 100);
        let err = c.validate("circuit_breakers.x").unwrap_err();
        assert!(matches!(
            err,
            ConfigError::InvalidValue { ref field, .. } if field.ends_with(".failure_threshold")
        ));
    }

    #[test]
    fn validate_rejects_zero_window() {
        let c = cfg(2, 1, 0);
        let err = c.validate("circuit_breakers.x").unwrap_err();
        assert!(matches!(
            err,
            ConfigError::InvalidValue { ref field, .. } if field.ends_with(".open_window_ms")
        ));
    }

    #[test]
    fn validate_caps_threshold() {
        let c = cfg(1001, 1, 100);
        let err = c.validate("circuit_breakers.x").unwrap_err();
        assert!(matches!(err, ConfigError::InvalidValue { .. }));
    }

    #[test]
    fn record_failure_extends_open_window() {
        let (clock, set) = build(2, 1, 100);
        set.record_failure("r", "u");
        set.record_failure("r", "u");
        clock.advance(Duration::from_millis(50));
        // Another failure pushes opened_at forward; the window now
        // restarts from t=50.
        set.record_failure("r", "u");
        clock.advance(Duration::from_millis(60));
        // 110 ms since the original trip but only 60 ms since the
        // last failure → still Open.
        assert_eq!(set.try_acquire("r", "u").0, CircuitBreakerDecision::Deny);
        clock.advance(Duration::from_millis(50));
        // Now 110 ms since the last failure → half-open.
        assert_eq!(
            set.try_acquire("r", "u").0,
            CircuitBreakerDecision::HalfOpenProbe
        );
    }
}
