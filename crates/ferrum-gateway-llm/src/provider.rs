//! Resolved LLM provider record + registry.
//!
//! A `Provider` is the deployment-time view of a `[[llm.providers]]`
//! entry: base URL, API key (resolved from env or omitted), default
//! model, request timeout. The registry is built once at gateway boot
//! from `ferrum_gateway_core::LlmConfig`.
//!
//! This module does *not* know about HTTP clients, fallback policy, or
//! request shapes — those live in `policy.rs` and `executor.rs`. Keep
//! it boring on purpose: it's the most commonly inspected type when
//! debugging a misconfig.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use ferrum_gateway_core::{ConfigError, LlmConfig, LlmProvider};

/// What HTTP shape we expect to speak to this provider.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ProviderKind {
    /// `POST {base_url}/v1/chat/completions` — OpenAI-compatible.
    OpenAiCompatible,
    /// `POST {base_url}/v1/messages` — Anthropic-compatible. Phase 6
    /// parses this kind for forward-compat but the executor refuses to
    /// dispatch to it (returns a clear error). Wired in Phase 7+.
    AnthropicCompatible,
}

impl ProviderKind {
    fn parse(s: &str, provider_id: &str) -> Result<Self, ConfigError> {
        match s {
            "openai-compatible" => Ok(Self::OpenAiCompatible),
            "anthropic-compatible" => Ok(Self::AnthropicCompatible),
            other => Err(ConfigError::InvalidValue {
                field: format!("llm.providers[id={provider_id}].kind"),
                value: other.to_string(),
                reason: "expected \"openai-compatible\" or \"anthropic-compatible\"".into(),
            }),
        }
    }
}

#[derive(Debug, Clone)]
pub struct Provider {
    pub id: String,
    pub kind: ProviderKind,
    /// Trimmed of trailing slashes so `${base_url}/v1/...` is well-formed.
    pub base_url: String,
    /// Resolved at boot from `api_key_env`. `None` means no auth header
    /// is added (e.g. local axon-style providers).
    pub api_key: Option<String>,
    pub default_model: Option<String>,
    /// Per-provider request timeout (default 30s; overridden by policy).
    pub timeout: Duration,
}

impl Provider {
    pub fn from_config(p: &LlmProvider) -> Result<Self, ConfigError> {
        let kind = ProviderKind::parse(&p.kind, &p.id)?;
        let base_url = p.base_url.trim_end_matches('/').to_string();
        let api_key = p
            .api_key_env
            .as_ref()
            .and_then(|name| std::env::var(name).ok());
        Ok(Self {
            id: p.id.clone(),
            kind,
            base_url,
            api_key,
            default_model: p.default_model.clone(),
            timeout: Duration::from_secs(30),
        })
    }
}

#[derive(Debug, Clone, Default)]
pub struct ProviderRegistry {
    providers: HashMap<String, Provider>,
}

impl ProviderRegistry {
    pub fn from_config(cfg: &LlmConfig) -> Result<Self, ConfigError> {
        let mut providers = HashMap::with_capacity(cfg.providers.len());
        for p in &cfg.providers {
            providers.insert(p.id.clone(), Provider::from_config(p)?);
        }
        Ok(Self { providers })
    }

    pub fn get(&self, id: &str) -> Option<&Provider> {
        self.providers.get(id)
    }

    pub fn len(&self) -> usize {
        self.providers.len()
    }

    pub fn is_empty(&self) -> bool {
        self.providers.is_empty()
    }

    pub fn shared(self) -> Arc<Self> {
        Arc::new(self)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn cfg(kind: &str, base: &str) -> LlmProvider {
        LlmProvider {
            id: "p1".into(),
            kind: kind.into(),
            base_url: base.into(),
            api_key_env: None,
            default_model: Some("m".into()),
        }
    }

    #[test]
    fn build_openai_compatible_provider() {
        let p = Provider::from_config(&cfg("openai-compatible", "http://127.0.0.1:9201/")).unwrap();
        assert_eq!(p.id, "p1");
        assert_eq!(p.kind, ProviderKind::OpenAiCompatible);
        assert_eq!(p.base_url, "http://127.0.0.1:9201"); // trailing slash stripped
        assert!(p.api_key.is_none());
        assert_eq!(p.default_model.as_deref(), Some("m"));
    }

    #[test]
    fn unknown_provider_kind_rejected() {
        let err = Provider::from_config(&cfg("not-a-thing", "http://x")).unwrap_err();
        match err {
            ConfigError::InvalidValue { field, .. } => assert!(field.contains("kind")),
            other => panic!("expected InvalidValue, got {other:?}"),
        }
    }

    #[test]
    fn registry_lookup_works() {
        let llm = LlmConfig {
            providers: vec![
                cfg("openai-compatible", "http://a"),
                LlmProvider {
                    id: "p2".into(),
                    kind: "anthropic-compatible".into(),
                    base_url: "http://b".into(),
                    api_key_env: None,
                    default_model: None,
                },
            ],
            policies: Default::default(),
            budgets: Default::default(),
        };
        let reg = ProviderRegistry::from_config(&llm).unwrap();
        assert_eq!(reg.len(), 2);
        assert!(reg.get("p1").is_some());
        assert!(reg.get("p2").is_some());
        assert!(reg.get("missing").is_none());
    }
}
