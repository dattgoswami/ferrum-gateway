//! Phase 7 — token budget tracker.
//!
//! In-memory accumulator keyed by `(policy_id, scope, scope_value)`.
//! Two operations:
//!
//! * [`BudgetTracker::would_exceed`] — pre-call gate. Caller passes the
//!   policy's published worst-case input + output token estimate. If
//!   `committed + estimate > limit`, return [`BudgetDecision::Deny`].
//! * [`BudgetTracker::record`] — post-call accumulator. Adds the actual
//!   reported token usage to the bucket so the next pre-call check sees
//!   the real consumption.
//!
//! Phase 7 keeps state in-process. A restart wipes all running totals;
//! that is intentional. Persistence (and per-key sliding windows) belong
//! to tokengate, which is the system of record for billing.

use std::collections::HashMap;
use std::sync::Arc;

use ferrum_gateway_core::{BudgetDecision, BudgetScope};
use parking_lot::Mutex;

/// Resolved policy budget, paired with the policy id it belongs to.
/// Built by `PolicyRegistry` from the named `[llm.budgets]` config.
#[derive(Debug, Clone)]
pub struct BudgetSpec {
    pub policy_id: String,
    pub scope: BudgetScope,
    pub max_total_tokens: u64,
}

#[derive(Default)]
pub struct BudgetTracker {
    /// `(policy_id, scope, scope_value) -> committed_tokens`.
    inner: Mutex<HashMap<BucketKey, u64>>,
}

impl std::fmt::Debug for BudgetTracker {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("BudgetTracker")
            .field("buckets", &self.inner.lock().len())
            .finish()
    }
}

/// One bucket key in the budget map. Cloning is cheap (small strings)
/// and we treat policy/scope_value as opaque caller-supplied identifiers.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct BucketKey {
    policy_id: String,
    scope: BudgetScope,
    scope_value: String,
}

impl BudgetTracker {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn shared() -> Arc<Self> {
        Arc::new(Self::new())
    }

    /// Pre-call check. `estimate_tokens` is what the policy's
    /// declared worst-case totals (`max_input + max_output`) would
    /// imply. The check is *strict* — we deny when the sum would
    /// exceed the cap, not when it would equal it. (Equal-to is
    /// admitted so a policy with a single-call cap can still admit
    /// the first call.)
    pub fn would_exceed(
        &self,
        spec: &BudgetSpec,
        scope_value: &str,
        estimate_tokens: u64,
    ) -> BudgetDecision {
        let key = BucketKey {
            policy_id: spec.policy_id.clone(),
            scope: spec.scope,
            scope_value: scope_value.to_string(),
        };
        let g = self.inner.lock();
        let committed = g.get(&key).copied().unwrap_or(0);
        let projected = committed.saturating_add(estimate_tokens);
        if projected > spec.max_total_tokens {
            BudgetDecision::Deny {
                scope: spec.scope,
                scope_value: scope_value.to_string(),
                limit: spec.max_total_tokens,
                observed: committed,
            }
        } else {
            BudgetDecision::Allow
        }
    }

    /// Post-call accumulator. Adds `actual_tokens` to the running
    /// committed total for the bucket.
    pub fn record(&self, spec: &BudgetSpec, scope_value: &str, actual_tokens: u64) {
        if actual_tokens == 0 {
            return;
        }
        let key = BucketKey {
            policy_id: spec.policy_id.clone(),
            scope: spec.scope,
            scope_value: scope_value.to_string(),
        };
        let mut g = self.inner.lock();
        let entry = g.entry(key).or_insert(0);
        *entry = entry.saturating_add(actual_tokens);
    }

    /// Test/admin helper: read the running total for a bucket.
    pub fn committed(&self, spec: &BudgetSpec, scope_value: &str) -> u64 {
        let key = BucketKey {
            policy_id: spec.policy_id.clone(),
            scope: spec.scope,
            scope_value: scope_value.to_string(),
        };
        self.inner.lock().get(&key).copied().unwrap_or(0)
    }

    /// Test/admin helper: drop all buckets. Useful between integration
    /// scenarios so a leaked total doesn't haunt the next test.
    pub fn reset(&self) {
        self.inner.lock().clear();
    }
}

/// What gets passed into the executor on a single call. The caller
/// (server crate) populates whichever scope identifier is present;
/// the tracker uses the scope from the policy's `BudgetSpec` to pick
/// the right one.
#[derive(Debug, Clone, Default)]
pub struct BudgetScopeValues {
    pub api_key_id: Option<String>,
    pub session_id: Option<String>,
    pub run_id: Option<String>,
}

impl BudgetScopeValues {
    /// Extract the scope_value string for a given budget scope. Falls
    /// back to a stable sentinel `"_anon"` when the requested scope's
    /// identifier was not provided on the request — that way a single
    /// missing-header request still draws against a deterministic bucket
    /// instead of being silently exempt from the budget.
    pub fn pick(&self, scope: BudgetScope) -> String {
        let v = match scope {
            BudgetScope::ApiKey => self.api_key_id.as_deref(),
            BudgetScope::Session => self.session_id.as_deref(),
            BudgetScope::Run => self.run_id.as_deref(),
        };
        v.unwrap_or("_anon").to_string()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn spec(scope: BudgetScope, cap: u64) -> BudgetSpec {
        BudgetSpec {
            policy_id: "default-chat".into(),
            scope,
            max_total_tokens: cap,
        }
    }

    #[test]
    fn empty_tracker_admits_under_cap() {
        let t = BudgetTracker::new();
        let s = spec(BudgetScope::Run, 100);
        let d = t.would_exceed(&s, "run-1", 50);
        assert_eq!(d, BudgetDecision::Allow);
    }

    #[test]
    fn estimate_at_cap_is_admitted() {
        let t = BudgetTracker::new();
        let s = spec(BudgetScope::Run, 100);
        // Exactly at the cap is admitted; only strictly-over is denied.
        assert_eq!(t.would_exceed(&s, "run-1", 100), BudgetDecision::Allow);
    }

    #[test]
    fn estimate_over_cap_is_denied() {
        let t = BudgetTracker::new();
        let s = spec(BudgetScope::Run, 100);
        let d = t.would_exceed(&s, "run-1", 101);
        match d {
            BudgetDecision::Deny {
                limit, observed, ..
            } => {
                assert_eq!(limit, 100);
                assert_eq!(observed, 0);
            }
            _ => panic!("expected Deny"),
        }
    }

    #[test]
    fn record_then_check_reflects_committed() {
        let t = BudgetTracker::new();
        let s = spec(BudgetScope::Run, 100);
        t.record(&s, "run-1", 60);
        // 60 committed + 50 estimate = 110 > 100 → deny.
        let d = t.would_exceed(&s, "run-1", 50);
        match d {
            BudgetDecision::Deny { observed, .. } => assert_eq!(observed, 60),
            _ => panic!("expected Deny"),
        }
        // A different scope value isn't affected.
        assert_eq!(t.would_exceed(&s, "run-2", 50), BudgetDecision::Allow);
    }

    #[test]
    fn record_zero_is_noop() {
        let t = BudgetTracker::new();
        let s = spec(BudgetScope::Run, 100);
        t.record(&s, "run-1", 0);
        assert_eq!(t.committed(&s, "run-1"), 0);
    }

    #[test]
    fn scopes_keyed_independently() {
        let t = BudgetTracker::new();
        let by_key = spec(BudgetScope::ApiKey, 100);
        let by_run = spec(BudgetScope::Run, 100);
        // Same scope_value string under two different scopes ≠ the
        // same bucket.
        t.record(&by_key, "x", 90);
        t.record(&by_run, "x", 10);
        assert_eq!(t.committed(&by_key, "x"), 90);
        assert_eq!(t.committed(&by_run, "x"), 10);
    }

    #[test]
    fn pick_falls_back_to_anon() {
        let v = BudgetScopeValues::default();
        assert_eq!(v.pick(BudgetScope::ApiKey), "_anon");
        assert_eq!(v.pick(BudgetScope::Session), "_anon");
        assert_eq!(v.pick(BudgetScope::Run), "_anon");
    }

    #[test]
    fn pick_returns_set_identifier() {
        let v = BudgetScopeValues {
            api_key_id: Some("k".into()),
            session_id: Some("s".into()),
            run_id: Some("r".into()),
        };
        assert_eq!(v.pick(BudgetScope::ApiKey), "k");
        assert_eq!(v.pick(BudgetScope::Session), "s");
        assert_eq!(v.pick(BudgetScope::Run), "r");
    }

    #[test]
    fn reset_drops_all_buckets() {
        let t = BudgetTracker::new();
        let s = spec(BudgetScope::Run, 100);
        t.record(&s, "run-1", 50);
        t.reset();
        assert_eq!(t.committed(&s, "run-1"), 0);
    }

    #[test]
    fn saturating_add_protects_overflow() {
        let t = BudgetTracker::new();
        let s = spec(BudgetScope::Run, u64::MAX);
        t.record(&s, "run-1", u64::MAX);
        // Saturating: the additional record clamps and the check still
        // returns Allow (cap == u64::MAX).
        t.record(&s, "run-1", 1000);
        let d = t.would_exceed(&s, "run-1", 1);
        // committed is now u64::MAX, projected saturates at u64::MAX,
        // which equals the cap — Allow per the at-cap rule.
        assert_eq!(d, BudgetDecision::Allow);
    }
}
