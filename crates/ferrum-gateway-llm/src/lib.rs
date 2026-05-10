//! `ferrum-gateway-llm` — optional agent-native LLM routing module.
//!
//! Phase 6 surface:
//!
//! * [`Provider`] / [`ProviderRegistry`] — resolved view of
//!   `[[llm.providers]]`.
//! * [`Policy`] / [`PolicyRegistry`] — resolved view of
//!   `[llm.policies.<name>]`. Owns the `primary + fallbacks` chain.
//! * [`LlmExecutor`] — dispatches non-streaming OpenAI-compatible
//!   `/v1/chat/completions` requests to the policy's provider chain,
//!   emits `ModelSelected` / `ModelUsageRecorded` events, updates LLM
//!   metrics, and surfaces `AllProvidersFailed` on total failure.
//!
//! ## Crate boundary
//!
//! This crate may import [`ferrum_gateway_core`] but **must not**
//! import any other `ferrum-gateway-*` crate. The composition root
//! (`ferrum-gateway-server`) wires this module into the data plane.
//!
//! Streaming dispatch (`stream: true` SSE pass-through) is added in
//! step 5 of Phase 6; non-streaming is the entire surface today.

pub mod budget;
pub mod executor;
pub mod openai_compat;
pub mod policy;
pub mod provider;
pub mod streaming_usage;
pub mod usage;

pub use budget::{BudgetScopeValues, BudgetSpec, BudgetTracker};
pub use executor::{
    ExecError, LlmExecutor, LlmResponse, LlmStreamingResponse, ProviderAttemptRecord, StreamError,
    StreamUsageHandle,
};
pub use openai_compat::{extract_model, extract_usage, peek_request, ChatCompletionPeek, Usage};
pub use policy::{Policy, PolicyRegistry, DEFAULT_POLICY_TIMEOUT};
pub use provider::{Provider, ProviderKind, ProviderRegistry};
pub use streaming_usage::{TokenAccumulator, TokenSnapshot};
pub use usage::{build_usage_event, record_usage_metrics};
