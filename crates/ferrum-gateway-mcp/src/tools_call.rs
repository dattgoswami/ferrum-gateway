//! Extract `tools/call` shape from a parsed JSON-RPC request.
//!
//! MCP `tools/call` params look like:
//!
//! ```json
//! { "name": "coding/read_file",
//!   "arguments": { "path": "src/lib.rs" } }
//! ```
//!
//! `arguments` is optional in the spec, but we treat absent as the
//! empty object so the path-guard sees a uniform shape.

use serde_json::{Map, Value};

use crate::jsonrpc::JsonRpcRequest;

/// MCP method that invokes a tool. Other JSON-RPC methods (e.g.
/// `tools/list`, `initialize`, `ping`) are not governed by tool
/// policy.
pub const TOOLS_CALL_METHOD: &str = "tools/call";

/// Borrowed view of a `tools/call` request. We avoid copying strings
/// — the executor holds the original `JsonRpcRequest` for the lifetime
/// of the policy + forward decision.
#[derive(Debug)]
pub struct ToolCall<'a> {
    pub name: &'a str,
    pub arguments: &'a Value,
}

/// Empty-object sentinel returned when `arguments` is absent.
const EMPTY_ARGS: &Value = &Value::Null;

/// Best-effort extraction. Returns `None` when the request isn't a
/// `tools/call`, when `params` isn't an object, or when `name` is
/// missing or non-string. Callers that get `None` should still apply
/// method-level policy via [`crate::policy::McpPolicyEngine::evaluate_method`].
pub fn from_request<'a>(req: &'a JsonRpcRequest) -> Option<ToolCall<'a>> {
    if req.method != TOOLS_CALL_METHOD {
        return None;
    }
    let params = req.params.as_ref()?;
    let obj: &Map<String, Value> = params.as_object()?;
    let name = obj.get("name")?.as_str()?;
    if name.is_empty() {
        return None;
    }
    let arguments = obj.get("arguments").unwrap_or(EMPTY_ARGS);
    Some(ToolCall { name, arguments })
}

/// Public accessor for the underlying method string. Centralizes the
/// "what method is this" lookup so the executor doesn't depend on the
/// raw struct field.
pub fn method(req: &JsonRpcRequest) -> &str {
    &req.method
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::jsonrpc;

    #[test]
    fn extract_tools_call_with_arguments() {
        let body = br#"{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"coding/read_file","arguments":{"path":"src/lib.rs"}}}"#;
        let req = jsonrpc::parse(body).unwrap();
        let call = from_request(&req).expect("tools/call should parse");
        assert_eq!(call.name, "coding/read_file");
        assert_eq!(call.arguments["path"], "src/lib.rs");
    }

    #[test]
    fn missing_arguments_yields_null_value() {
        let body = br#"{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"coding/read_file"}}"#;
        let req = jsonrpc::parse(body).unwrap();
        let call = from_request(&req).expect("tools/call w/o arguments still ok");
        assert_eq!(call.name, "coding/read_file");
        assert!(call.arguments.is_null());
    }

    #[test]
    fn other_method_returns_none() {
        let body = br#"{"jsonrpc":"2.0","id":1,"method":"tools/list","params":{}}"#;
        let req = jsonrpc::parse(body).unwrap();
        assert!(from_request(&req).is_none());
    }

    #[test]
    fn malformed_params_returns_none() {
        let body = br#"{"jsonrpc":"2.0","id":1,"method":"tools/call","params":[]}"#;
        let req = jsonrpc::parse(body).unwrap();
        assert!(from_request(&req).is_none());
    }

    #[test]
    fn empty_name_returns_none() {
        let body = br#"{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":""}}"#;
        let req = jsonrpc::parse(body).unwrap();
        assert!(from_request(&req).is_none());
    }

    #[test]
    fn non_string_name_returns_none() {
        let body = br#"{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":42}}"#;
        let req = jsonrpc::parse(body).unwrap();
        assert!(from_request(&req).is_none());
    }
}
