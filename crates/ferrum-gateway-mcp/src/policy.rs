//! Compiled MCP/tool policy engine.
//!
//! Built once at gateway boot from `[mcp.policy]` (a
//! [`ferrum_gateway_core::McpPolicy`]). The engine is read-only and
//! cheap to share via `Arc`. Decision order is fixed:
//!
//! 1. Exact name in `deny_tools`         → `Decision::Deny`
//! 2. Exact name in `approval_required`  → `Decision::ApprovalRequired`
//! 3. Exact name in `allow_tools`        → `Decision::Allow`
//! 4. Otherwise                          → `default_action`
//!
//! Wildcards are not supported in tool names; tool names must match
//! exactly (e.g. `coding/read_file`). This keeps the policy file
//! auditable — no surprise allow-by-glob.
//!
//! For non-`tools/call` JSON-RPC methods (e.g. `tools/list`,
//! `initialize`, `notifications/*`), the engine has a separate
//! evaluator: those methods are *always allowed* in Phase 8.
//! Operators who want to gate them should do so at the outer HTTP
//! layer (auth, rate-limit), not at the tool-policy layer.

use std::collections::HashSet;
use std::sync::Arc;

use ferrum_gateway_core::{McpAction, McpPolicy};

use crate::path_guard::PathGuard;

/// Compiled, read-only policy state.
#[derive(Debug, Clone)]
pub struct McpPolicyEngine {
    default_action: McpAction,
    allow: HashSet<String>,
    deny: HashSet<String>,
    approval: HashSet<String>,
    guard: Arc<PathGuard>,
}

/// Decision returned for a single tool name.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Decision {
    Allow,
    Deny { reason: String },
    ApprovalRequired { reason: String },
}

impl Decision {
    /// Stable label suitable for `gateway_tool_policy_decisions_total`.
    pub fn metric_label(&self) -> &'static str {
        match self {
            Decision::Allow => ferrum_gateway_core::tool_policy::ALLOW,
            Decision::Deny { .. } => ferrum_gateway_core::tool_policy::DENY,
            Decision::ApprovalRequired { .. } => {
                ferrum_gateway_core::tool_policy::APPROVAL_REQUIRED
            }
        }
    }
}

impl McpPolicyEngine {
    pub fn from_config(policy: &McpPolicy) -> Self {
        Self {
            default_action: policy.default_action.clone(),
            allow: policy.allow_tools.iter().cloned().collect(),
            deny: policy.deny_tools.iter().cloned().collect(),
            approval: policy.approval_required.iter().cloned().collect(),
            guard: Arc::new(PathGuard::new(&policy.protected_paths)),
        }
    }

    /// Returns the configured default action for tool names that don't
    /// appear on any list. Useful for log/diagnostic output.
    pub fn default_action(&self) -> &McpAction {
        &self.default_action
    }

    /// Borrowed handle to the compiled path guard.
    pub fn path_guard(&self) -> &PathGuard {
        &self.guard
    }

    pub fn shared(self) -> Arc<Self> {
        Arc::new(self)
    }

    /// Evaluate a tool name against the policy.
    pub fn evaluate_tool(&self, tool_name: &str) -> Decision {
        if self.deny.contains(tool_name) {
            return Decision::Deny {
                reason: format!("tool `{tool_name}` is on the deny list"),
            };
        }
        if self.approval.contains(tool_name) {
            return Decision::ApprovalRequired {
                reason: format!("tool `{tool_name}` requires explicit approval"),
            };
        }
        if self.allow.contains(tool_name) {
            return Decision::Allow;
        }
        self.default_decision_for(tool_name)
    }

    /// Evaluate a non-tools/call JSON-RPC method. Phase 8: safe MCP
    /// control-plane methods are always allowed regardless of
    /// `default_action`. Anything we don't recognize falls through to
    /// `default_action` so an `mcp.policy.default_action = "deny"`
    /// gateway can still reject novel methods.
    pub fn evaluate_method(&self, method: &str) -> Decision {
        if is_safe_method(method) {
            return Decision::Allow;
        }
        self.default_decision_for(method)
    }

    fn default_decision_for(&self, name: &str) -> Decision {
        match self.default_action {
            McpAction::Allow => Decision::Allow,
            McpAction::Deny => Decision::Deny {
                reason: format!("`{name}` is not on the allow list (default = deny)"),
            },
            McpAction::ApprovalRequired => Decision::ApprovalRequired {
                reason: format!("`{name}` requires approval (default = approval_required)"),
            },
        }
    }
}

/// MCP control-plane methods that the gateway never blocks. These are
/// transport / capability / discovery — they don't *do* anything on
/// the upstream's behalf, so the operator's tool policy doesn't apply.
fn is_safe_method(method: &str) -> bool {
    matches!(method, "tools/list" | "initialize" | "ping")
        || method.starts_with("notifications/")
        || method.starts_with("logging/")
}

#[cfg(test)]
mod tests {
    use super::*;
    use ferrum_gateway_core::{McpAction, McpPolicy};

    fn policy(default: McpAction) -> McpPolicy {
        McpPolicy {
            default_action: default,
            allow_tools: vec!["coding/read_file".into()],
            approval_required: vec!["coding/write_file".into()],
            deny_tools: vec!["secrets/read".into()],
            protected_paths: vec![".env".into(), ".git/**".into()],
        }
    }

    #[test]
    fn deny_wins_over_other_lists() {
        let mut p = policy(McpAction::Allow);
        p.deny_tools.push("conflict".into());
        p.allow_tools.push("conflict".into());
        let eng = McpPolicyEngine::from_config(&p);
        assert!(matches!(
            eng.evaluate_tool("conflict"),
            Decision::Deny { .. }
        ));
    }

    #[test]
    fn approval_wins_over_allow() {
        let mut p = policy(McpAction::Allow);
        p.approval_required.push("dual".into());
        p.allow_tools.push("dual".into());
        let eng = McpPolicyEngine::from_config(&p);
        assert!(matches!(
            eng.evaluate_tool("dual"),
            Decision::ApprovalRequired { .. }
        ));
    }

    #[test]
    fn allow_list_wins_over_default_deny() {
        let eng = McpPolicyEngine::from_config(&policy(McpAction::Deny));
        assert!(matches!(
            eng.evaluate_tool("coding/read_file"),
            Decision::Allow
        ));
    }

    #[test]
    fn unknown_tool_uses_default_deny() {
        let eng = McpPolicyEngine::from_config(&policy(McpAction::Deny));
        assert!(matches!(
            eng.evaluate_tool("coding/unknown"),
            Decision::Deny { .. }
        ));
    }

    #[test]
    fn unknown_tool_uses_default_allow() {
        let eng = McpPolicyEngine::from_config(&policy(McpAction::Allow));
        assert!(matches!(
            eng.evaluate_tool("coding/unknown"),
            Decision::Allow
        ));
    }

    #[test]
    fn deny_list_overrides_default_allow() {
        let eng = McpPolicyEngine::from_config(&policy(McpAction::Allow));
        assert!(matches!(
            eng.evaluate_tool("secrets/read"),
            Decision::Deny { .. }
        ));
    }

    #[test]
    fn approval_required_for_listed_tool() {
        let eng = McpPolicyEngine::from_config(&policy(McpAction::Deny));
        assert!(matches!(
            eng.evaluate_tool("coding/write_file"),
            Decision::ApprovalRequired { .. }
        ));
    }

    #[test]
    fn safe_methods_always_allowed_even_with_default_deny() {
        let eng = McpPolicyEngine::from_config(&policy(McpAction::Deny));
        assert!(matches!(eng.evaluate_method("tools/list"), Decision::Allow));
        assert!(matches!(eng.evaluate_method("initialize"), Decision::Allow));
        assert!(matches!(
            eng.evaluate_method("notifications/cancelled"),
            Decision::Allow
        ));
    }

    #[test]
    fn unknown_method_falls_through_to_default() {
        let eng = McpPolicyEngine::from_config(&policy(McpAction::Deny));
        assert!(matches!(
            eng.evaluate_method("private/admin"),
            Decision::Deny { .. }
        ));
    }

    #[test]
    fn metric_labels_are_stable() {
        assert_eq!(Decision::Allow.metric_label(), "allow");
        assert_eq!(Decision::Deny { reason: "x".into() }.metric_label(), "deny");
        assert_eq!(
            Decision::ApprovalRequired { reason: "x".into() }.metric_label(),
            "approval_required"
        );
    }

    #[test]
    fn path_guard_compiled_from_protected_paths() {
        let eng = McpPolicyEngine::from_config(&policy(McpAction::Deny));
        assert_eq!(eng.path_guard().len(), 2);
    }
}
