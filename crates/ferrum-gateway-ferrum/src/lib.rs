//! `ferrum-gateway-ferrum` — optional Ferrum-stack adapters.
//!
//! Phase 7 lands the **tokengate** usage sink: an async, bounded HTTP
//! transport that ships [`UsageEvent`]s to a tokengate-compatible
//! `/v1/events` endpoint without blocking the LLM dispatch path.
//!
//! Phases 8+ will add: governed `ferrum-mcp` upstream, `ferrum-memory`
//! episode persistence, `ferrum-evals` event sink, and an `axon`
//! provider adapter.
//!
//! Crate boundary: this crate may depend on `ferrum-gateway-core`,
//! `ferrum-gateway-llm`, and `ferrum-gateway-mcp`. The generic core
//! must remain unaware that this crate exists.
//!
//! [`UsageEvent`]: ferrum_gateway_core::UsageEvent

pub mod tokengate;

pub use tokengate::{SpawnedTokengate, TokengateSink, SINK_LABEL};
