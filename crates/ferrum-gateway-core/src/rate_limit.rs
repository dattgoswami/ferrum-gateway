//! Token-bucket rate limiter, keyed by `(policy_name, scope_key)`.
//!
//! Pure logic, no I/O. Tests inject a `FakeClock` so behavior is
//! deterministic; production uses `SystemClock`.
//!
//! Policies are sourced from `[rate_limits.<name>]` in config. A route
//! references a policy by name. The data plane chooses the scope key
//! per [`RateLimitScope`]:
//!
//! - `ApiKey`  — the matched key id, or a sentinel for unauthenticated.
//! - `Route`   — the route id.
//! - `Tenant`  — `x-tenant-id` header value (or `_default`).
//! - `Global`  — a single shared bucket.
//!
//! Eviction of stale buckets is intentionally **not** implemented in
//! Phase 3. A long-running gateway with high cardinality keys will see
//! unbounded growth; revisit during hardening.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use parking_lot::Mutex;

use crate::config::{RateLimitConfig, RateLimitScope};

/// Sentinel used as the api-key scope key when the request was not
/// authenticated (e.g. route has rate-limit but no auth requirement).
pub const ANON_KEY_ID: &str = "_anon";
/// Sentinel for the default tenant when no `x-tenant-id` is present.
pub const DEFAULT_TENANT_ID: &str = "_default";
/// Single bucket key for global-scope policies.
pub const GLOBAL_KEY: &str = "_global";

/// Outcome of a rate-limit decision.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RateLimitDecision {
    Allow {
        /// Whole tokens left after the decision (floor).
        remaining: u32,
    },
    Deny {
        /// Suggested wait before the next token will be available.
        retry_after_ms: u64,
    },
}

/// Pluggable monotonic clock.
pub trait Clock: Send + Sync + 'static {
    /// Monotonic-ish nanoseconds since some epoch. Only deltas matter.
    fn now_nanos(&self) -> u128;
}

/// Wall-clock, used in production. Monotonic enough for the second-scale
/// bucket math; we explicitly do **not** assert strict monotonicity.
#[derive(Debug, Default)]
pub struct SystemClock;

impl Clock for SystemClock {
    fn now_nanos(&self) -> u128 {
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos()
    }
}

/// Test-only fake clock with manual advancement.
#[derive(Debug, Default)]
pub struct FakeClock {
    inner: Mutex<u128>,
}

impl FakeClock {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn advance(&self, by: Duration) {
        let mut g = self.inner.lock();
        *g += by.as_nanos();
    }
}

impl Clock for FakeClock {
    fn now_nanos(&self) -> u128 {
        *self.inner.lock()
    }
}

#[derive(Debug, Clone)]
struct PolicySpec {
    /// Tokens granted per second. Stored as milli-tokens/sec to keep
    /// integer math precise without floats.
    refill_milli_per_sec: u64,
    /// Bucket capacity in milli-tokens.
    capacity_milli: u64,
    scope: RateLimitScope,
}

#[derive(Debug, Clone, Copy)]
struct BucketState {
    tokens_milli: i64,
    last_refill_nanos: u128,
}

/// Process-wide rate limiter.
pub struct RateLimiter {
    policies: HashMap<String, PolicySpec>,
    state: Mutex<HashMap<(String, String), BucketState>>,
    clock: Arc<dyn Clock>,
}

impl std::fmt::Debug for RateLimiter {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RateLimiter")
            .field("policies", &self.policies.keys().collect::<Vec<_>>())
            .finish()
    }
}

impl RateLimiter {
    /// Build from a validated `[rate_limits]` map plus an injected clock.
    pub fn new<I>(policies: I, clock: Arc<dyn Clock>) -> Self
    where
        I: IntoIterator<Item = (String, RateLimitConfig)>,
    {
        let policies = policies
            .into_iter()
            .map(|(name, c)| {
                let rps = c.requests_per_second.max(1) as u64;
                let burst = if c.burst == 0 { rps } else { c.burst as u64 };
                let capacity_milli = burst.saturating_mul(1000);
                PolicySpec {
                    refill_milli_per_sec: rps.saturating_mul(1000),
                    capacity_milli,
                    scope: c.scope.clone(),
                }
                .pair(name)
            })
            .collect::<HashMap<_, _>>();
        Self {
            policies,
            state: Mutex::new(HashMap::new()),
            clock,
        }
    }

    /// Convenience: production constructor with a `SystemClock`.
    pub fn with_system_clock<I>(policies: I) -> Self
    where
        I: IntoIterator<Item = (String, RateLimitConfig)>,
    {
        Self::new(policies, Arc::new(SystemClock))
    }

    /// True if the policy name is configured.
    pub fn has(&self, name: &str) -> bool {
        self.policies.contains_key(name)
    }

    /// Scope of a known policy. `None` if the policy name is unknown.
    pub fn scope_of(&self, name: &str) -> Option<&RateLimitScope> {
        self.policies.get(name).map(|p| &p.scope)
    }

    /// Take one token from the bucket identified by
    /// `(policy_name, scope_key)`. Unknown policies allow unconditionally
    /// (defensive — validation already requires the reference resolves).
    pub fn check(&self, policy_name: &str, scope_key: &str) -> RateLimitDecision {
        let Some(spec) = self.policies.get(policy_name).cloned() else {
            return RateLimitDecision::Allow {
                remaining: u32::MAX,
            };
        };
        let now = self.clock.now_nanos();
        let key = (policy_name.to_string(), scope_key.to_string());
        let mut guard = self.state.lock();

        let st = guard.entry(key).or_insert(BucketState {
            tokens_milli: spec.capacity_milli as i64,
            last_refill_nanos: now,
        });

        // Refill.
        let elapsed_nanos = now.saturating_sub(st.last_refill_nanos);
        // milli_tokens added = elapsed_seconds * refill_milli_per_sec
        //                    = (elapsed_nanos / 1e9) * refill_milli_per_sec
        let added_milli = (elapsed_nanos.saturating_mul(spec.refill_milli_per_sec as u128)
            / 1_000_000_000u128) as i64;
        if added_milli > 0 {
            st.tokens_milli = (st.tokens_milli + added_milli).min(spec.capacity_milli as i64);
            st.last_refill_nanos = now;
        }

        if st.tokens_milli >= 1000 {
            st.tokens_milli -= 1000;
            let remaining = (st.tokens_milli / 1000).max(0) as u32;
            RateLimitDecision::Allow { remaining }
        } else {
            // Time until we have one full token (1000 milli-tokens).
            let needed_milli = 1000i64.saturating_sub(st.tokens_milli).max(0) as u128;
            let refill_per_sec = spec.refill_milli_per_sec as u128;
            // ceil(needed_milli * 1000 / refill_per_sec) ms
            let retry_after_ms: u64 = if refill_per_sec == 0 {
                u64::MAX
            } else {
                let v = ((needed_milli * 1000) + (refill_per_sec - 1)) / refill_per_sec;
                u64::try_from(v).unwrap_or(u64::MAX)
            };
            RateLimitDecision::Deny {
                retry_after_ms: retry_after_ms.max(1),
            }
        }
    }
}

impl PolicySpec {
    fn pair(self, name: String) -> (String, PolicySpec) {
        (name, self)
    }
}

/// Build the scope key for a request given the policy scope and the
/// available identity sources. Inputs are accepted as `Option<&str>` so
/// the caller doesn't need to know which fields the scope reads.
pub fn build_scope_key(
    scope: &RateLimitScope,
    api_key_id: Option<&str>,
    route_id: &str,
    tenant_header: Option<&str>,
) -> String {
    match scope {
        RateLimitScope::ApiKey => api_key_id.unwrap_or(ANON_KEY_ID).to_string(),
        RateLimitScope::Route => route_id.to_string(),
        RateLimitScope::Tenant => tenant_header
            .filter(|s| !s.trim().is_empty())
            .map(|s| s.to_ascii_lowercase())
            .unwrap_or_else(|| DEFAULT_TENANT_ID.to_string()),
        RateLimitScope::Global => GLOBAL_KEY.to_string(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;

    fn rl(rps: u32, burst: u32, scope: RateLimitScope) -> RateLimitConfig {
        RateLimitConfig {
            requests_per_second: rps,
            burst,
            scope,
        }
    }

    fn build(rps: u32, burst: u32, scope: RateLimitScope) -> (Arc<FakeClock>, RateLimiter) {
        let clock = Arc::new(FakeClock::new());
        let mut m = HashMap::new();
        m.insert("p".to_string(), rl(rps, burst, scope));
        let limiter = RateLimiter::new(m.into_iter(), clock.clone());
        (clock, limiter)
    }

    #[test]
    fn first_request_is_allowed() {
        let (_c, l) = build(2, 2, RateLimitScope::ApiKey);
        let d = l.check("p", "k1");
        assert!(matches!(d, RateLimitDecision::Allow { .. }));
    }

    #[test]
    fn burst_is_exhausted_then_denied() {
        let (_c, l) = build(2, 2, RateLimitScope::ApiKey);
        assert!(matches!(
            l.check("p", "k1"),
            RateLimitDecision::Allow { .. }
        ));
        assert!(matches!(
            l.check("p", "k1"),
            RateLimitDecision::Allow { .. }
        ));
        let d = l.check("p", "k1");
        match d {
            RateLimitDecision::Deny { retry_after_ms } => {
                assert!(retry_after_ms > 0);
                // 2 rps -> ~500ms per token
                assert!(retry_after_ms <= 500, "got {retry_after_ms}");
            }
            _ => panic!("expected deny"),
        }
    }

    #[test]
    fn refill_after_window_reallows() {
        let (clock, l) = build(2, 2, RateLimitScope::ApiKey);
        // Drain the bucket.
        let _ = l.check("p", "k1");
        let _ = l.check("p", "k1");
        assert!(matches!(l.check("p", "k1"), RateLimitDecision::Deny { .. }));
        // Advance enough for one full token (~500ms at 2 rps).
        clock.advance(Duration::from_millis(600));
        assert!(matches!(
            l.check("p", "k1"),
            RateLimitDecision::Allow { .. }
        ));
    }

    #[test]
    fn distinct_scope_keys_are_independent() {
        let (_c, l) = build(1, 1, RateLimitScope::ApiKey);
        // k1 burns its single token.
        assert!(matches!(
            l.check("p", "k1"),
            RateLimitDecision::Allow { .. }
        ));
        assert!(matches!(l.check("p", "k1"), RateLimitDecision::Deny { .. }));
        // k2 still has its own bucket.
        assert!(matches!(
            l.check("p", "k2"),
            RateLimitDecision::Allow { .. }
        ));
    }

    #[test]
    fn unknown_policy_allows() {
        let (_c, l) = build(1, 1, RateLimitScope::ApiKey);
        assert_eq!(
            l.check("missing", "k1"),
            RateLimitDecision::Allow {
                remaining: u32::MAX
            }
        );
    }

    #[test]
    fn burst_zero_falls_back_to_rps_capacity() {
        // burst=0 means "use rps as capacity"
        let (_c, l) = build(3, 0, RateLimitScope::ApiKey);
        assert!(matches!(
            l.check("p", "k1"),
            RateLimitDecision::Allow { .. }
        ));
        assert!(matches!(
            l.check("p", "k1"),
            RateLimitDecision::Allow { .. }
        ));
        assert!(matches!(
            l.check("p", "k1"),
            RateLimitDecision::Allow { .. }
        ));
        assert!(matches!(l.check("p", "k1"), RateLimitDecision::Deny { .. }));
    }

    #[test]
    fn scope_key_for_api_key_uses_id_or_anon() {
        assert_eq!(
            build_scope_key(&RateLimitScope::ApiKey, Some("demo"), "r1", None),
            "demo"
        );
        assert_eq!(
            build_scope_key(&RateLimitScope::ApiKey, None, "r1", None),
            ANON_KEY_ID
        );
    }

    #[test]
    fn scope_key_for_tenant_normalizes_case() {
        assert_eq!(
            build_scope_key(&RateLimitScope::Tenant, None, "r1", Some("ACME")),
            "acme"
        );
        assert_eq!(
            build_scope_key(&RateLimitScope::Tenant, None, "r1", None),
            DEFAULT_TENANT_ID
        );
        assert_eq!(
            build_scope_key(&RateLimitScope::Tenant, None, "r1", Some("  ")),
            DEFAULT_TENANT_ID
        );
    }

    #[test]
    fn scope_key_for_global_is_singleton() {
        assert_eq!(
            build_scope_key(&RateLimitScope::Global, Some("demo"), "r1", Some("acme")),
            GLOBAL_KEY
        );
    }

    #[test]
    fn scope_key_for_route_uses_route_id() {
        assert_eq!(
            build_scope_key(&RateLimitScope::Route, Some("demo"), "users", Some("acme")),
            "users"
        );
    }
}
