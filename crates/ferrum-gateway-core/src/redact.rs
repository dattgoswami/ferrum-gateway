//! Sensitive-header redaction helpers.
//!
//! Centralized so logs, error responses, and any future header dump path
//! share one definition of "secret-shaped." Comparison is case-insensitive
//! against ASCII names; non-ASCII headers are passed through as not
//! sensitive (the header name itself is non-conforming and we'd rather
//! be loud about that elsewhere).

/// ASCII-lowercase header names treated as sensitive. Update with care.
///
/// Includes the common provider-key headers (`x-api-key`, `api-key`,
/// `proxy-authorization`) so that LLM/MCP modules layered on top of the
/// generic core inherit the same redaction list without re-declaring it.
pub const SENSITIVE_HEADERS: &[&str] = &[
    "authorization",
    "proxy-authorization",
    "cookie",
    "set-cookie",
    "x-api-key",
    "api-key",
    "x-auth-token",
    "x-amz-security-token",
    "x-goog-api-key",
    "openai-api-key",
    "anthropic-api-key",
];

/// Stable sentinel string used in place of secret values.
pub const REDACTED: &str = "<redacted>";

/// Case-insensitive sensitivity check.
pub fn is_sensitive(name: &str) -> bool {
    SENSITIVE_HEADERS
        .iter()
        .any(|s| name.eq_ignore_ascii_case(s))
}

/// Convenience: replace the value if the name is sensitive, otherwise
/// borrow the original. Returned as `String` so callers can build a
/// uniform `Vec<(String, String)>` for log fields.
pub fn redact_value(name: &str, value: &str) -> String {
    if is_sensitive(name) {
        REDACTED.to_string()
    } else {
        value.to_string()
    }
}

/// Map an iterator of `(name, value)` pairs to a redacted version.
/// Preserves order. Useful for any future header-dump code path.
pub fn redact_pairs<'a, I>(pairs: I) -> Vec<(String, String)>
where
    I: IntoIterator<Item = (&'a str, &'a str)>,
{
    pairs
        .into_iter()
        .map(|(k, v)| (k.to_string(), redact_value(k, v)))
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn classifies_authorization_case_insensitive() {
        assert!(is_sensitive("authorization"));
        assert!(is_sensitive("Authorization"));
        assert!(is_sensitive("AUTHORIZATION"));
    }

    #[test]
    fn classifies_cookie_variants() {
        assert!(is_sensitive("cookie"));
        assert!(is_sensitive("Cookie"));
        assert!(is_sensitive("set-cookie"));
        assert!(is_sensitive("Set-Cookie"));
    }

    #[test]
    fn classifies_api_key_variants() {
        assert!(is_sensitive("x-api-key"));
        assert!(is_sensitive("X-API-Key"));
        assert!(is_sensitive("api-key"));
        assert!(is_sensitive("Api-Key"));
    }

    #[test]
    fn classifies_provider_key_headers() {
        assert!(is_sensitive("openai-api-key"));
        assert!(is_sensitive("Anthropic-Api-Key"));
        assert!(is_sensitive("x-goog-api-key"));
    }

    #[test]
    fn arbitrary_header_is_not_sensitive() {
        assert!(!is_sensitive("x-tenant-id"));
        assert!(!is_sensitive("user-agent"));
        assert!(!is_sensitive(""));
    }

    #[test]
    fn redact_value_replaces_only_sensitive() {
        assert_eq!(redact_value("authorization", "Bearer abc"), "<redacted>");
        assert_eq!(redact_value("user-agent", "curl/8"), "curl/8");
    }

    #[test]
    fn redact_pairs_preserves_order_and_redacts_only_secrets() {
        let pairs = vec![
            ("user-agent", "curl/8"),
            ("Authorization", "Bearer abc"),
            ("x-tenant-id", "acme"),
            ("X-API-Key", "fgw_xyz"),
        ];
        let out = redact_pairs(pairs);
        assert_eq!(out.len(), 4);
        assert_eq!(out[0], ("user-agent".to_string(), "curl/8".to_string()));
        assert_eq!(
            out[1],
            ("Authorization".to_string(), "<redacted>".to_string())
        );
        assert_eq!(out[2], ("x-tenant-id".to_string(), "acme".to_string()));
        assert_eq!(out[3], ("X-API-Key".to_string(), "<redacted>".to_string()));
    }
}
