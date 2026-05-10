//! Per-route body-size limit checks.
//!
//! Phase 3 enforces only the declared `Content-Length`. Chunked or
//! `Transfer-Encoding: chunked` requests slip past this gate; the
//! streaming-aware byte cap is a Phase 4 concern (it pairs naturally
//! with the streaming proxy work).

/// Result of a body-limit check.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BodyLimitDecision {
    /// No declared length, or under the limit.
    Allow,
    /// Declared length exceeds the limit.
    TooLarge { declared: u64, limit: u64 },
}

/// Inspect a `Content-Length` header against a configured byte limit.
///
/// `header_lookup` is called with **lowercased** header names so the
/// caller does not need to depend on a specific HTTP types crate.
pub fn check_content_length<F>(header_lookup: F, limit: Option<u64>) -> BodyLimitDecision
where
    F: Fn(&str) -> Option<String>,
{
    let Some(limit) = limit else {
        return BodyLimitDecision::Allow;
    };
    let Some(raw) = header_lookup("content-length") else {
        // Missing CL — chunked or no body. Phase 3 allows; Phase 4 will
        // wire a streaming byte cap.
        return BodyLimitDecision::Allow;
    };
    let parsed: u64 = match raw.trim().parse() {
        Ok(n) => n,
        // Malformed CL: treat as missing rather than synthesizing a 400.
        // Pingora / upstream will reject ill-formed requests at framing.
        Err(_) => return BodyLimitDecision::Allow,
    };
    if parsed > limit {
        BodyLimitDecision::TooLarge {
            declared: parsed,
            limit,
        }
    } else {
        BodyLimitDecision::Allow
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn lookup<'a>(pairs: &'a [(&'a str, &'a str)]) -> impl Fn(&str) -> Option<String> + 'a {
        move |name: &str| {
            pairs
                .iter()
                .find(|(k, _)| k.eq_ignore_ascii_case(name))
                .map(|(_, v)| (*v).to_string())
        }
    }

    #[test]
    fn no_limit_allows() {
        assert_eq!(
            check_content_length(lookup(&[("content-length", "1000000")]), None),
            BodyLimitDecision::Allow
        );
    }

    #[test]
    fn missing_content_length_allows() {
        assert_eq!(
            check_content_length(lookup(&[]), Some(1024)),
            BodyLimitDecision::Allow
        );
    }

    #[test]
    fn under_limit_allows() {
        assert_eq!(
            check_content_length(lookup(&[("content-length", "256")]), Some(1024)),
            BodyLimitDecision::Allow
        );
    }

    #[test]
    fn at_limit_allows() {
        assert_eq!(
            check_content_length(lookup(&[("content-length", "1024")]), Some(1024)),
            BodyLimitDecision::Allow
        );
    }

    #[test]
    fn over_limit_rejects() {
        assert_eq!(
            check_content_length(lookup(&[("content-length", "2048")]), Some(1024)),
            BodyLimitDecision::TooLarge {
                declared: 2048,
                limit: 1024
            }
        );
    }

    #[test]
    fn malformed_content_length_allows() {
        assert_eq!(
            check_content_length(lookup(&[("content-length", "not-a-number")]), Some(1024)),
            BodyLimitDecision::Allow
        );
    }
}
