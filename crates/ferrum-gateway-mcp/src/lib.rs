//! `ferrum-gateway-mcp` — optional agent-native MCP / tool governance
//! module.
//!
//! Phase 8 surface:
//!
//! * [`McpPolicyEngine`] / [`Decision`] — compiled view of
//!   `[mcp.policy]` from the validated [`ferrum_gateway_core::Config`].
//!   Order of decision: deny → approval_required → allow → default.
//! * [`PathGuard`] — protected-path glob matcher applied to known
//!   filesystem-path argument keys (`path`, `file`, `cwd`, `workspace`,
//!   …). Default-blocks `.env`, `.git/**`, `.ssh/**`, `**/*secret*`,
//!   etc., when those globs are configured by the operator.
//! * [`McpExecutor`] — reads a JSON-RPC `tools/call` body, evaluates
//!   policy + path-guard, forwards to the configured MCP upstream
//!   (Phase 8 is non-streaming), and emits
//!   [`ferrum_gateway_core::GatewayEvent`] audit events for every
//!   decision.
//!
//! ## Crate boundary
//!
//! This crate may import [`ferrum_gateway_core`] but **must not**
//! import any other `ferrum-gateway-*` crate. The composition root
//! (`ferrum-gateway-server`) wires this module into the data plane.
//!
//! Streaming MCP (`text/event-stream` framing) is intentionally
//! out-of-scope for the Phase 8 MVP — the executor reads the full
//! upstream response body. Streaming framing can be added later
//! without changing the policy + path-guard surface.

pub mod executor;
pub mod jsonrpc;
pub mod path_guard;
pub mod policy;
pub mod tools_call;

pub use executor::{BuildError, McpExecutor, McpOutcome, McpRoute, McpScope};
pub use jsonrpc::{error_code, error_response, parse, JsonRpcRequest, ParseError};
pub use path_guard::{GlobPattern, PathGuard, KNOWN_PATH_ARRAY_KEYS, KNOWN_PATH_KEYS};
pub use policy::{Decision, McpPolicyEngine};
pub use tools_call::{
    from_request as parse_tool_call, method as jsonrpc_method, ToolCall, TOOLS_CALL_METHOD,
};
