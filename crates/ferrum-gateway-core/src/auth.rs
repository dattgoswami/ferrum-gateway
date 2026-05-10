//! API-key authentication.
//!
//! `AuthIndex` is built once at boot from `[auth.api_keys]`. Lookups hash
//! the presented key with a process-local salt, so we never compare raw
//! key strings (eliminates the need for hand-rolled constant-time compare
//! and avoids logging or holding the plaintext beyond boot).
//!
//! The HTTP transport layer is intentionally not modeled here. Callers
//! pass a `header_lookup` closure so this module does not depend on
//! `http`, `hyper`, or `pingora-http`.

use std::collections::HashMap;

use sha2::{Digest, Sha256};

use crate::config::AuthConfig;

/// Result of evaluating auth for one request.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AuthDecision {
    /// No credential header was present.
    Missing,
    /// Credential was present but did not match a configured key.
    Bad,
    /// Credential matched. `key_id` is the human label from
    /// `[auth.api_keys]`, suitable for log fields and rate-limit scoping.
    Ok { key_id: String },
}

/// In-memory, hashed lookup of configured API keys.
#[derive(Debug)]
pub struct AuthIndex {
    /// `Sha256(salt || key)` -> key id.
    by_hash: HashMap<[u8; 32], String>,
    salt: [u8; 32],
}

impl AuthIndex {
    /// Build from the `[auth.api_keys]` config map. The salt is derived
    /// from a UUID v4 generated at boot — process-local, never logged.
    pub fn from_config(cfg: &AuthConfig) -> Self {
        let salt = *uuid::Uuid::new_v4().as_bytes();
        // Pad to 32 bytes (UUIDs are 16). Doubling is fine; this is a
        // domain-separation salt, not a crypto secret.
        let mut full_salt = [0u8; 32];
        full_salt[..16].copy_from_slice(&salt);
        full_salt[16..].copy_from_slice(&salt);

        let mut by_hash = HashMap::with_capacity(cfg.api_keys.len());
        for (id, key) in &cfg.api_keys {
            by_hash.insert(hash_key(&full_salt, key), id.clone());
        }
        Self {
            by_hash,
            salt: full_salt,
        }
    }

    /// True if no API keys are configured. Used by validation to refuse
    /// `auth = "api-key"` routes when no key exists.
    pub fn is_empty(&self) -> bool {
        self.by_hash.is_empty()
    }

    /// Number of configured keys.
    pub fn len(&self) -> usize {
        self.by_hash.len()
    }

    /// Look up a presented key. Returns the key id, or `None` if unknown.
    pub fn check(&self, presented: &str) -> Option<&str> {
        if presented.is_empty() {
            return None;
        }
        let h = hash_key(&self.salt, presented);
        self.by_hash.get(&h).map(String::as_str)
    }

    /// Evaluate auth using the standard precedence:
    ///   1. `x-api-key`
    ///   2. `Authorization: Bearer <key>`
    ///
    /// `header_lookup` is called with **lowercased** header names.
    pub fn decide<F>(&self, header_lookup: F) -> AuthDecision
    where
        F: Fn(&str) -> Option<String>,
    {
        let presented = extract_api_key(&header_lookup);
        match presented {
            None => AuthDecision::Missing,
            Some(key) => match self.check(&key) {
                Some(id) => AuthDecision::Ok {
                    key_id: id.to_string(),
                },
                None => AuthDecision::Bad,
            },
        }
    }
}

/// Extract a presented API key from request headers. Public so other
/// crates (LLM/MCP) can reuse the same precedence rules.
pub fn extract_api_key<F>(header_lookup: &F) -> Option<String>
where
    F: Fn(&str) -> Option<String>,
{
    if let Some(v) = header_lookup("x-api-key") {
        let trimmed = v.trim();
        if !trimmed.is_empty() {
            return Some(trimmed.to_string());
        }
    }
    if let Some(v) = header_lookup("authorization") {
        let trimmed = v.trim();
        // Case-insensitive "Bearer " prefix; reject empty token.
        if trimmed.len() > 7 && trimmed[..7].eq_ignore_ascii_case("bearer ") {
            let token = trimmed[7..].trim();
            if !token.is_empty() {
                return Some(token.to_string());
            }
        }
    }
    None
}

fn hash_key(salt: &[u8; 32], key: &str) -> [u8; 32] {
    let mut h = Sha256::new();
    h.update(salt);
    h.update(key.as_bytes());
    h.finalize().into()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn cfg_with(pairs: &[(&str, &str)]) -> AuthConfig {
        let mut a = AuthConfig::default();
        for (id, key) in pairs {
            a.api_keys.insert((*id).into(), (*key).into());
        }
        a
    }

    fn lookup_from<'a>(pairs: &'a [(&'a str, &'a str)]) -> impl Fn(&str) -> Option<String> + 'a {
        move |name: &str| {
            pairs
                .iter()
                .find(|(k, _)| k.eq_ignore_ascii_case(name))
                .map(|(_, v)| (*v).to_string())
        }
    }

    #[test]
    fn extract_prefers_x_api_key() {
        let l = lookup_from(&[
            ("x-api-key", "fgw_one"),
            ("authorization", "Bearer fgw_two"),
        ]);
        assert_eq!(extract_api_key(&l), Some("fgw_one".to_string()));
    }

    #[test]
    fn extract_falls_back_to_bearer() {
        let l = lookup_from(&[("authorization", "Bearer fgw_two")]);
        assert_eq!(extract_api_key(&l), Some("fgw_two".to_string()));
    }

    #[test]
    fn extract_handles_case_insensitive_bearer() {
        let l = lookup_from(&[("authorization", "bEaReR fgw_xyz")]);
        assert_eq!(extract_api_key(&l), Some("fgw_xyz".to_string()));
    }

    #[test]
    fn extract_rejects_basic_auth() {
        let l = lookup_from(&[("authorization", "Basic dXNlcjpwd2Q=")]);
        assert_eq!(extract_api_key(&l), None);
    }

    #[test]
    fn extract_rejects_empty_bearer() {
        let l = lookup_from(&[("authorization", "Bearer   ")]);
        assert_eq!(extract_api_key(&l), None);
    }

    #[test]
    fn extract_returns_none_when_no_headers() {
        let l = lookup_from(&[]);
        assert_eq!(extract_api_key(&l), None);
    }

    #[test]
    fn check_recognizes_configured_key() {
        let idx = AuthIndex::from_config(&cfg_with(&[("demo", "fgw_one")]));
        assert_eq!(idx.check("fgw_one"), Some("demo"));
    }

    #[test]
    fn check_rejects_unknown_key() {
        let idx = AuthIndex::from_config(&cfg_with(&[("demo", "fgw_one")]));
        assert!(idx.check("fgw_other").is_none());
    }

    #[test]
    fn check_rejects_empty() {
        let idx = AuthIndex::from_config(&cfg_with(&[("demo", "fgw_one")]));
        assert!(idx.check("").is_none());
    }

    #[test]
    fn decide_missing_when_no_header() {
        let idx = AuthIndex::from_config(&cfg_with(&[("demo", "fgw_one")]));
        assert_eq!(idx.decide(lookup_from(&[])), AuthDecision::Missing);
    }

    #[test]
    fn decide_bad_when_unknown() {
        let idx = AuthIndex::from_config(&cfg_with(&[("demo", "fgw_one")]));
        assert_eq!(
            idx.decide(lookup_from(&[("x-api-key", "wrong")])),
            AuthDecision::Bad
        );
    }

    #[test]
    fn decide_ok_when_known() {
        let idx = AuthIndex::from_config(&cfg_with(&[("demo", "fgw_one")]));
        assert_eq!(
            idx.decide(lookup_from(&[("x-api-key", "fgw_one")])),
            AuthDecision::Ok {
                key_id: "demo".into()
            }
        );
    }

    #[test]
    fn salt_differs_between_instances() {
        let a = AuthIndex::from_config(&cfg_with(&[("demo", "fgw_one")]));
        let b = AuthIndex::from_config(&cfg_with(&[("demo", "fgw_one")]));
        // Lookups still succeed in each instance, but the underlying
        // hash keys differ — proving each boot uses its own salt.
        assert!(a.check("fgw_one").is_some());
        assert!(b.check("fgw_one").is_some());
        let a_keys: Vec<_> = a.by_hash.keys().collect();
        let b_keys: Vec<_> = b.by_hash.keys().collect();
        assert_ne!(a_keys, b_keys);
    }

    #[test]
    fn empty_index_reports_empty() {
        let idx = AuthIndex::from_config(&AuthConfig::default());
        assert!(idx.is_empty());
        assert_eq!(idx.len(), 0);
    }
}
