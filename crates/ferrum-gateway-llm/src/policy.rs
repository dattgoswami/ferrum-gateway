//! Resolved LLM policy + registry.
//!
//! A `Policy` captures the routing decision for a single
//! `[llm.policies.<name>]` block: which provider to try first, which
//! to fall back to, and per-policy guardrails (timeout, token caps).
//! All provider references are resolved at boot.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use ferrum_gateway_core::{ConfigError, LlmConfig};

use crate::budget::BudgetSpec;
use crate::provider::ProviderRegistry;

/// Default per-policy timeout when not overridden in config.
pub const DEFAULT_POLICY_TIMEOUT: Duration = Duration::from_secs(30);

#[derive(Debug, Clone)]
pub struct Policy {
    pub name: String,
    pub primary: String,
    pub fallbacks: Vec<String>,
    pub timeout: Duration,
    pub max_input_tokens: Option<u32>,
    pub max_output_tokens: Option<u32>,
    /// Phase 7 — resolved budget spec, paired with this policy id.
    /// `None` when no budget is configured.
    pub budget: Option<Arc<BudgetSpec>>,
}

impl Policy {
    /// Conservative pre-call estimate: the policy's worst-case
    /// `max_input + max_output`. Returns 0 when neither is set, which
    /// effectively disables the pre-call gate (the post-call accumulator
    /// still applies). Operators that want the gate must declare both
    /// limits on the policy.
    pub fn worst_case_tokens(&self) -> u64 {
        let i = self.max_input_tokens.unwrap_or(0) as u64;
        let o = self.max_output_tokens.unwrap_or(0) as u64;
        i + o
    }
}

impl Policy {
    /// Returns the chain `[primary, fallbacks...]` for the executor to
    /// walk in order.
    pub fn provider_chain(&self) -> Vec<&str> {
        let mut v = Vec::with_capacity(1 + self.fallbacks.len());
        v.push(self.primary.as_str());
        for f in &self.fallbacks {
            v.push(f.as_str());
        }
        v
    }
}

#[derive(Debug, Clone, Default)]
pub struct PolicyRegistry {
    policies: HashMap<String, Policy>,
}

impl PolicyRegistry {
    /// Build the registry from the validated config. Each referenced
    /// provider must already exist in `providers` — the core config
    /// validator enforces that, so failures here are programmer bugs.
    pub fn from_config(cfg: &LlmConfig, providers: &ProviderRegistry) -> Result<Self, ConfigError> {
        let mut out = HashMap::with_capacity(cfg.policies.len());
        for (name, p) in &cfg.policies {
            // Defensive double-check; the core validator already covers
            // this but missing providers here would deadlock the
            // executor at runtime.
            if providers.get(&p.primary).is_none() {
                return Err(ConfigError::UnknownReference {
                    from: format!("llm.policies.{name}.primary"),
                    target_kind: "llm provider",
                    target: p.primary.clone(),
                });
            }
            for (i, fb) in p.fallbacks.iter().enumerate() {
                if providers.get(fb).is_none() {
                    return Err(ConfigError::UnknownReference {
                        from: format!("llm.policies.{name}.fallbacks[{i}]"),
                        target_kind: "llm provider",
                        target: fb.clone(),
                    });
                }
            }
            let timeout = p
                .timeout_ms
                .map(Duration::from_millis)
                .unwrap_or(DEFAULT_POLICY_TIMEOUT);
            let budget = match &p.budget {
                None => None,
                Some(bname) => match cfg.budgets.get(bname) {
                    Some(b) => Some(Arc::new(BudgetSpec {
                        policy_id: name.clone(),
                        scope: b.scope,
                        max_total_tokens: b.max_total_tokens,
                    })),
                    None => {
                        return Err(ConfigError::UnknownReference {
                            from: format!("llm.policies.{name}.budget"),
                            target_kind: "llm budget",
                            target: bname.clone(),
                        })
                    }
                },
            };
            out.insert(
                name.clone(),
                Policy {
                    name: name.clone(),
                    primary: p.primary.clone(),
                    fallbacks: p.fallbacks.clone(),
                    timeout,
                    max_input_tokens: p.max_input_tokens,
                    max_output_tokens: p.max_output_tokens,
                    budget,
                },
            );
        }
        Ok(Self { policies: out })
    }

    pub fn get(&self, name: &str) -> Option<&Policy> {
        self.policies.get(name)
    }

    pub fn len(&self) -> usize {
        self.policies.len()
    }

    pub fn is_empty(&self) -> bool {
        self.policies.is_empty()
    }

    pub fn shared(self) -> Arc<Self> {
        Arc::new(self)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use ferrum_gateway_core::{BudgetScope, LlmPolicy, LlmProvider};

    fn provider(id: &str) -> LlmProvider {
        LlmProvider {
            id: id.into(),
            kind: "openai-compatible".into(),
            base_url: "http://127.0.0.1:9999".into(),
            api_key_env: None,
            default_model: None,
        }
    }

    fn llm_with_policy(primary: &str, fbs: &[&str]) -> LlmConfig {
        let mut policies = HashMap::new();
        policies.insert(
            "default-chat".into(),
            LlmPolicy {
                primary: primary.into(),
                fallbacks: fbs.iter().map(|s| s.to_string()).collect(),
                max_input_tokens: None,
                max_output_tokens: None,
                budget_usd_per_run: None,
                timeout_ms: Some(2_000),
                budget: None,
            },
        );
        LlmConfig {
            providers: vec![provider("p1"), provider("p2")],
            policies,
            budgets: HashMap::new(),
        }
    }

    #[test]
    fn provider_chain_starts_with_primary() {
        let llm = llm_with_policy("p1", &["p2"]);
        let providers = ProviderRegistry::from_config(&llm).unwrap();
        let policies = PolicyRegistry::from_config(&llm, &providers).unwrap();
        let pol = policies.get("default-chat").unwrap();
        let chain = pol.provider_chain();
        assert_eq!(chain, vec!["p1", "p2"]);
        assert_eq!(pol.timeout, Duration::from_millis(2_000));
    }

    #[test]
    fn unknown_primary_provider_rejected() {
        let llm = llm_with_policy("missing", &["p1"]);
        let providers = ProviderRegistry::from_config(&llm).unwrap();
        let err = PolicyRegistry::from_config(&llm, &providers).unwrap_err();
        match err {
            ConfigError::UnknownReference { target, .. } => assert_eq!(target, "missing"),
            other => panic!("expected UnknownReference, got {other:?}"),
        }
    }

    #[test]
    fn budget_reference_resolves() {
        use ferrum_gateway_core::BudgetConfig;
        let mut llm = llm_with_policy("p1", &[]);
        llm.budgets.insert(
            "run-cap".into(),
            BudgetConfig {
                scope: BudgetScope::Run,
                max_total_tokens: 10_000,
            },
        );
        llm.policies.get_mut("default-chat").unwrap().budget = Some("run-cap".into());
        let providers = ProviderRegistry::from_config(&llm).unwrap();
        let policies = PolicyRegistry::from_config(&llm, &providers).unwrap();
        let pol = policies.get("default-chat").unwrap();
        let b = pol.budget.as_ref().expect("budget should resolve");
        assert_eq!(b.scope, BudgetScope::Run);
        assert_eq!(b.max_total_tokens, 10_000);
        assert_eq!(b.policy_id, "default-chat");
    }

    #[test]
    fn unknown_budget_reference_is_rejected() {
        let mut llm = llm_with_policy("p1", &[]);
        llm.policies.get_mut("default-chat").unwrap().budget = Some("missing".into());
        let providers = ProviderRegistry::from_config(&llm).unwrap();
        let err = PolicyRegistry::from_config(&llm, &providers).unwrap_err();
        match err {
            ConfigError::UnknownReference {
                target_kind,
                target,
                ..
            } => {
                assert_eq!(target_kind, "llm budget");
                assert_eq!(target, "missing");
            }
            other => panic!("expected UnknownReference, got {other:?}"),
        }
    }

    #[test]
    fn worst_case_tokens_sums_in_and_out() {
        let mut llm = llm_with_policy("p1", &[]);
        let p = llm.policies.get_mut("default-chat").unwrap();
        p.max_input_tokens = Some(100);
        p.max_output_tokens = Some(50);
        let providers = ProviderRegistry::from_config(&llm).unwrap();
        let policies = PolicyRegistry::from_config(&llm, &providers).unwrap();
        assert_eq!(
            policies.get("default-chat").unwrap().worst_case_tokens(),
            150
        );
    }

    #[test]
    fn default_timeout_when_unset() {
        let mut llm = llm_with_policy("p1", &[]);
        llm.policies.get_mut("default-chat").unwrap().timeout_ms = None;
        let providers = ProviderRegistry::from_config(&llm).unwrap();
        let policies = PolicyRegistry::from_config(&llm, &providers).unwrap();
        assert_eq!(
            policies.get("default-chat").unwrap().timeout,
            DEFAULT_POLICY_TIMEOUT
        );
    }
}
