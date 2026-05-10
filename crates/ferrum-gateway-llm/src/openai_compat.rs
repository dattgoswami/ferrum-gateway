//! Minimal OpenAI-compatible request/response shapes.
//!
//! Phase 6 only types the fields it *uses*: `stream` and `model` on
//! the request side; `usage` on the response side. Everything else is
//! pass-through bytes — we don't re-serialize the request, we just
//! peek at it.

use serde::Deserialize;

/// What we extract from an incoming request body. Only the fields the
/// gateway needs to make routing decisions.
#[derive(Debug, Default, Clone, Deserialize)]
pub struct ChatCompletionPeek {
    #[serde(default)]
    pub model: Option<String>,
    #[serde(default)]
    pub stream: Option<bool>,
}

/// Try to peek at a request body. On parse failure returns `None`,
/// signalling the caller to surface a 400 — but we never panic and
/// never log the raw body.
pub fn peek_request(body: &[u8]) -> Option<ChatCompletionPeek> {
    serde_json::from_slice::<ChatCompletionPeek>(body).ok()
}

/// OpenAI-style usage block. All fields optional because some
/// providers omit one or the other depending on streaming, errors, or
/// model variant.
#[derive(Debug, Default, Clone, Copy, Deserialize)]
pub struct Usage {
    #[serde(default)]
    pub prompt_tokens: Option<u64>,
    #[serde(default)]
    pub completion_tokens: Option<u64>,
    #[serde(default)]
    pub total_tokens: Option<u64>,
}

#[derive(Debug, Default, Clone, Deserialize)]
pub struct ChatCompletionResponsePeek {
    #[serde(default)]
    pub id: Option<String>,
    #[serde(default)]
    pub model: Option<String>,
    #[serde(default)]
    pub usage: Option<Usage>,
}

/// Try to extract the `usage` block from a non-streaming response
/// body. Returns `None` if the body is not JSON, or has no usage
/// block. Never errors — usage extraction is best-effort.
pub fn extract_usage(body: &[u8]) -> Option<Usage> {
    serde_json::from_slice::<ChatCompletionResponsePeek>(body)
        .ok()
        .and_then(|p| p.usage)
}

/// Extract the response `model` field. Useful as a label for tokens
/// metric when the request body did not specify one.
pub fn extract_model(body: &[u8]) -> Option<String> {
    serde_json::from_slice::<ChatCompletionResponsePeek>(body)
        .ok()
        .and_then(|p| p.model)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn peek_request_extracts_stream_and_model() {
        let body = br#"{"model":"axon-sim","stream":true,"messages":[]}"#;
        let p = peek_request(body).unwrap();
        assert_eq!(p.model.as_deref(), Some("axon-sim"));
        assert_eq!(p.stream, Some(true));
    }

    #[test]
    fn peek_request_handles_unknown_fields() {
        let body = br#"{"model":"m","temperature":0.7,"messages":[],"future":42}"#;
        let p = peek_request(body).unwrap();
        assert_eq!(p.model.as_deref(), Some("m"));
        assert_eq!(p.stream, None);
    }

    #[test]
    fn peek_request_returns_none_on_garbage() {
        assert!(peek_request(b"not json").is_none());
        assert!(peek_request(b"").is_none());
    }

    #[test]
    fn extract_usage_finds_block() {
        let body = br#"{
            "id": "cmpl-1",
            "model": "axon-sim",
            "choices": [],
            "usage": {"prompt_tokens": 7, "completion_tokens": 13, "total_tokens": 20}
        }"#;
        let u = extract_usage(body).unwrap();
        assert_eq!(u.prompt_tokens, Some(7));
        assert_eq!(u.completion_tokens, Some(13));
        assert_eq!(u.total_tokens, Some(20));
    }

    #[test]
    fn extract_usage_missing_block_returns_none() {
        let body = br#"{"id":"cmpl-2","choices":[]}"#;
        assert!(extract_usage(body).is_none());
    }

    #[test]
    fn extract_model_works() {
        let body = br#"{"id":"cmpl-3","model":"gpt-x"}"#;
        assert_eq!(extract_model(body).as_deref(), Some("gpt-x"));
        assert_eq!(extract_model(b"not json"), None);
    }
}
