//! Convert provider-reported usage into a `GatewayEvent` and metrics.
//!
//! Usage extraction is best-effort. When a provider doesn't return a
//! usage block (Phase 6 never estimates), we still emit a
//! `ModelUsageRecorded` event with empty token counts so downstream
//! consumers see a deterministic event shape.

use ferrum_gateway_core::{llm_token_kind, GatewayEvent, GatewayEventType, Metrics};
use serde_json::json;
use uuid::Uuid;

use crate::openai_compat::Usage;

/// Build a `ModelUsageRecorded` event for the in-memory sink and
/// structured logs. Caller publishes it.
pub fn build_usage_event(
    request_id: Option<Uuid>,
    route_id: &str,
    provider_id: &str,
    model: Option<&str>,
    usage: Option<Usage>,
) -> GatewayEvent {
    let u = usage.unwrap_or_default();
    GatewayEvent::new(
        GatewayEventType::ModelUsageRecorded,
        request_id,
        Some(route_id.to_string()),
        json!({
            "provider": provider_id,
            "model": model.unwrap_or(""),
            "prompt_tokens": u.prompt_tokens,
            "completion_tokens": u.completion_tokens,
            "total_tokens": u.total_tokens,
            "estimated": false,
        }),
    )
}

/// Update token counters. Provider-reported only; missing fields
/// contribute nothing.
pub fn record_usage_metrics(
    metrics: &Metrics,
    route_id: &str,
    provider_id: &str,
    model: &str,
    usage: &Usage,
) {
    if let Some(n) = usage.prompt_tokens {
        metrics.observe_llm_tokens(route_id, provider_id, model, llm_token_kind::PROMPT, n);
    }
    if let Some(n) = usage.completion_tokens {
        metrics.observe_llm_tokens(route_id, provider_id, model, llm_token_kind::COMPLETION, n);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn build_event_carries_provider_and_model() {
        let u = Usage {
            prompt_tokens: Some(4),
            completion_tokens: Some(6),
            total_tokens: Some(10),
        };
        let evt = build_usage_event(None, "chat", "p1", Some("axon-sim"), Some(u));
        assert_eq!(evt.event_type, GatewayEventType::ModelUsageRecorded);
        let s = serde_json::to_string(&evt).unwrap();
        assert!(s.contains("\"provider\":\"p1\""));
        assert!(s.contains("\"model\":\"axon-sim\""));
        assert!(s.contains("\"prompt_tokens\":4"));
        assert!(s.contains("\"completion_tokens\":6"));
        assert!(s.contains("\"total_tokens\":10"));
    }

    #[test]
    fn record_metrics_skips_missing_fields() {
        let m = Metrics::new();
        let u = Usage {
            prompt_tokens: Some(3),
            completion_tokens: None,
            total_tokens: None,
        };
        record_usage_metrics(&m, "chat", "p1", "axon-sim", &u);
        let txt = m.render_text();
        assert!(txt.contains("kind=\"prompt\""));
        // No completion observation since it was None.
        assert!(!txt.contains("kind=\"completion\""));
    }
}
