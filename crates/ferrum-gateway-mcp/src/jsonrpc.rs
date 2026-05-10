//! Minimal JSON-RPC 2.0 framing helpers used by the MCP executor.
//!
//! Phase 8 only needs to inspect *requests* (we govern them); responses
//! are forwarded verbatim from the upstream. Batch arrays are not
//! supported — the gateway returns `bad_request` if it sees one. MCP
//! traffic in the wild typically sends one request per HTTP body.

use bytes::Bytes;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use thiserror::Error;

/// JSON-RPC 2.0 error codes we emit. Reserved range -32000..-32099 is
/// the JSON-RPC "implementation-defined server-errors" space; the
/// stable subset below is part of our public surface — alerting and
/// agent integrations may match on these codes.
pub mod error_code {
    /// Tool denied by static deny-list (or by `default_action = "deny"`).
    pub const POLICY_DENIED: i64 = -32001;
    /// Tool flagged for human approval; gateway returned without forwarding.
    pub const APPROVAL_REQUIRED: i64 = -32002;
    /// Path guard caught a sensitive path argument.
    pub const PROTECTED_PATH: i64 = -32003;
    /// Upstream MCP server was unreachable / refused before any byte.
    pub const UPSTREAM_UNAVAILABLE: i64 = -32004;
    /// Standard JSON-RPC "Invalid Request".
    pub const INVALID_REQUEST: i64 = -32600;
}

/// Parsed JSON-RPC request envelope. We deserialize lazily — `params`
/// stays a `serde_json::Value` so each method's interpreter can pull
/// the shape it needs without a second parse.
#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct JsonRpcRequest {
    pub jsonrpc: String,
    /// Notifications carry no `id`; requests do. We pass it back
    /// verbatim in any error we synthesize so the client can correlate.
    #[serde(default)]
    pub id: Option<Value>,
    pub method: String,
    #[serde(default)]
    pub params: Option<Value>,
}

#[derive(Debug, Error)]
pub enum ParseError {
    #[error("body did not deserialize as JSON-RPC: {0}")]
    NotJson(#[from] serde_json::Error),
    #[error("batch JSON-RPC requests are not supported by the gateway")]
    BatchUnsupported,
    #[error("missing required field `{0}`")]
    MissingField(&'static str),
    #[error("invalid `jsonrpc` version: expected \"2.0\", got {0:?}")]
    BadVersion(String),
}

/// Parse a single JSON-RPC request from `body`. Tolerates trailing
/// whitespace; refuses batch arrays.
pub fn parse(body: &[u8]) -> Result<JsonRpcRequest, ParseError> {
    // Cheap shape sniff: a batch starts with `[`.
    let head = body.iter().copied().find(|b| !b.is_ascii_whitespace());
    if head == Some(b'[') {
        return Err(ParseError::BatchUnsupported);
    }
    let req: JsonRpcRequest = serde_json::from_slice(body)?;
    if req.jsonrpc != "2.0" {
        return Err(ParseError::BadVersion(req.jsonrpc));
    }
    if req.method.is_empty() {
        return Err(ParseError::MissingField("method"));
    }
    Ok(req)
}

/// Build a JSON-RPC error response body. `id` is the original request
/// id; pass `None` for parse errors where the id couldn't be recovered.
pub fn error_response(id: Option<&Value>, code: i64, message: &str, data: Option<Value>) -> Bytes {
    let mut err = json!({
        "code": code,
        "message": message,
    });
    if let Some(d) = data {
        err.as_object_mut().unwrap().insert("data".into(), d);
    }
    let body = json!({
        "jsonrpc": "2.0",
        "id": id.cloned().unwrap_or(Value::Null),
        "error": err,
    });
    Bytes::from(serde_json::to_vec(&body).expect("static json shape serializes"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_well_formed_tools_call() {
        let body = br#"{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"coding/read_file","arguments":{"path":"src/lib.rs"}}}"#;
        let req = parse(body).expect("parse ok");
        assert_eq!(req.method, "tools/call");
        assert_eq!(req.id, Some(Value::from(1)));
        assert!(req.params.is_some());
    }

    #[test]
    fn parse_rejects_batch() {
        let body = b"  [ {\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"x\"} ]";
        let err = parse(body).unwrap_err();
        assert!(matches!(err, ParseError::BatchUnsupported));
    }

    #[test]
    fn parse_rejects_bad_version() {
        let body = br#"{"jsonrpc":"1.0","method":"x","id":1}"#;
        let err = parse(body).unwrap_err();
        assert!(matches!(err, ParseError::BadVersion(_)));
    }

    #[test]
    fn parse_rejects_invalid_json() {
        let body = b"not json";
        assert!(matches!(parse(body).unwrap_err(), ParseError::NotJson(_)));
    }

    #[test]
    fn error_response_carries_id_and_code() {
        let id = Value::from(7);
        let bytes = error_response(
            Some(&id),
            error_code::POLICY_DENIED,
            "tool denied by policy",
            None,
        );
        let v: Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(v["jsonrpc"], "2.0");
        assert_eq!(v["id"], 7);
        assert_eq!(v["error"]["code"], -32001);
        assert_eq!(v["error"]["message"], "tool denied by policy");
    }

    #[test]
    fn error_response_uses_null_id_when_unknown() {
        let bytes = error_response(None, error_code::INVALID_REQUEST, "bad", None);
        let v: Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(v["id"], Value::Null);
    }

    #[test]
    fn error_response_includes_optional_data() {
        let bytes = error_response(
            None,
            error_code::PROTECTED_PATH,
            "protected",
            Some(json!({"pattern": ".env"})),
        );
        let v: Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(v["error"]["data"]["pattern"], ".env");
    }
}
