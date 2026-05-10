//! Phase 7 — typed usage event schema, sink trait, and budget primitives.
//!
//! Where this fits in the boundary:
//!
//! * `GatewayEvent` (in [`crate::events`]) is a *generic* envelope around
//!   `serde_json::Value` and stays the right shape for arbitrary
//!   audit-style facts (auth decisions, route matches, request-finished).
//! * `UsageEvent` is *typed* and shaped 1:1 to the tokengate
//!   `POST /v1/events` payload. Putting it in core means agent-native
//!   modules can publish through one shared trait without leaking a
//!   tokengate-specific type into the core.
//! * The HTTP transport that targets tokengate lives in
//!   `ferrum-gateway-ferrum`. Core only ships `NoopUsageSink` and
//!   `InMemoryUsageSink` (used by tests and the future
//!   `/admin/usage` endpoint).

use std::collections::VecDeque;
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use parking_lot::Mutex;
use serde::{Deserialize, Serialize};

use crate::error::ConfigError;

/// One usage observation. The field names and types map to tokengate's
/// `/v1/events` body (see `tokengate/README.md`):
///
/// ```json
/// { "events": [ { "api_key_id": ..., "model": ...,
///                 "input_tokens": ..., "output_tokens": ...,
///                 "timestamp": "2024-...", "request_id": "..." } ] }
/// ```
///
/// Optional `session_id`, `run_id`, and `cost_usd` are extensions used
/// by the gateway's wider audit story; tokengate ignores fields it does
/// not know.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct UsageEvent {
    pub api_key_id: String,
    pub model: String,
    pub input_tokens: u64,
    pub output_tokens: u64,
    /// Original gateway request id; tokengate uses it for idempotency.
    pub request_id: String,
    /// RFC3339 timestamp string. Generated in core via [`now_rfc3339`]
    /// to keep `chrono` out of the dependency surface.
    pub timestamp: String,
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub session_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub run_id: Option<String>,
    /// Optional pre-computed cost. Phase 7 never sets this; tokengate
    /// owns billing. Reserved for adapters that have their own pricing.
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub cost_usd: Option<String>,
}

impl UsageEvent {
    /// Convenience constructor that fills `timestamp` with the current
    /// wall-clock time.
    pub fn new(
        api_key_id: impl Into<String>,
        model: impl Into<String>,
        input_tokens: u64,
        output_tokens: u64,
        request_id: impl Into<String>,
    ) -> Self {
        Self {
            api_key_id: api_key_id.into(),
            model: model.into(),
            input_tokens,
            output_tokens,
            request_id: request_id.into(),
            timestamp: now_rfc3339(),
            session_id: None,
            run_id: None,
            cost_usd: None,
        }
    }

    pub fn with_session(mut self, session_id: Option<String>) -> Self {
        self.session_id = session_id;
        self
    }

    pub fn with_run(mut self, run_id: Option<String>) -> Self {
        self.run_id = run_id;
        self
    }
}

/// Best-effort RFC3339 stamp without pulling in `chrono`. Format is
/// `YYYY-MM-DDTHH:MM:SS.sssZ`. Adequate for tokengate, which parses any
/// RFC3339 string.
pub fn now_rfc3339() -> String {
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default();
    let secs = now.as_secs();
    let millis = (now.subsec_micros() / 1000) as u64;

    // Civil-time conversion (seconds since Unix epoch -> Y-M-D h:m:s).
    // Handles dates roughly 1970..=9999 — fine for a server uptime.
    let (y, m, d, hh, mm, ss) = unix_to_civil(secs);
    format!(
        "{:04}-{:02}-{:02}T{:02}:{:02}:{:02}.{:03}Z",
        y, m, d, hh, mm, ss, millis
    )
}

fn unix_to_civil(secs: u64) -> (i64, u32, u32, u32, u32, u32) {
    // Algorithm from Howard Hinnant's "date" library, simplified for
    // u64 input. Splits epoch-seconds into civil date + time fields.
    let days = (secs / 86_400) as i64;
    let secs_of_day = (secs % 86_400) as u32;
    let hh = secs_of_day / 3600;
    let mm = (secs_of_day % 3600) / 60;
    let ss = secs_of_day % 60;

    let z = days + 719_468; // shift to 0000-03-01 epoch
    let era = if z >= 0 {
        z / 146_097
    } else {
        (z - 146_096) / 146_097
    };
    let doe = (z - era * 146_097) as u64;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let y = yoe as i64 + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = (doy - (153 * mp + 2) / 5 + 1) as u32;
    let m = if mp < 10 { mp + 3 } else { mp - 9 } as u32;
    let y = if m <= 2 { y + 1 } else { y };
    (y, m, d, hh, mm, ss)
}

/// Synchronous fire-and-forget publish trait for usage observations.
/// Mirrors [`crate::events::EventSink`] — implementations must not
/// block the LLM dispatch path.
pub trait UsageSink: Send + Sync + 'static {
    fn publish(&self, event: UsageEvent);
}

/// Drop-everything sink. The default when no metering transport is
/// configured.
#[derive(Debug, Default, Clone, Copy)]
pub struct NoopUsageSink;

impl UsageSink for NoopUsageSink {
    fn publish(&self, _event: UsageEvent) {}
}

/// Bounded in-memory ring buffer. Used by tests and the future
/// `/admin/usage` endpoint.
pub struct InMemoryUsageSink {
    capacity: usize,
    buf: Mutex<VecDeque<UsageEvent>>,
}

impl std::fmt::Debug for InMemoryUsageSink {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("InMemoryUsageSink")
            .field("capacity", &self.capacity)
            .field("len", &self.buf.lock().len())
            .finish()
    }
}

impl InMemoryUsageSink {
    pub fn new(capacity: usize) -> Self {
        let capacity = capacity.max(1);
        Self {
            capacity,
            buf: Mutex::new(VecDeque::with_capacity(capacity)),
        }
    }

    pub fn shared(capacity: usize) -> Arc<Self> {
        Arc::new(Self::new(capacity))
    }

    pub fn capacity(&self) -> usize {
        self.capacity
    }

    pub fn len(&self) -> usize {
        self.buf.lock().len()
    }

    pub fn is_empty(&self) -> bool {
        self.buf.lock().is_empty()
    }

    pub fn snapshot(&self) -> Vec<UsageEvent> {
        self.buf.lock().iter().cloned().collect()
    }

    pub fn drain(&self) -> Vec<UsageEvent> {
        self.buf.lock().drain(..).collect()
    }
}

impl UsageSink for InMemoryUsageSink {
    fn publish(&self, event: UsageEvent) {
        let mut g = self.buf.lock();
        if g.len() == self.capacity {
            g.pop_front();
        }
        g.push_back(event);
    }
}

// --- Budget primitives ----------------------------------------------------

/// Where a budget is scoped. Picks which identifier the tracker keys
/// the running token total by.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum BudgetScope {
    /// Per authenticated API key.
    #[default]
    ApiKey,
    /// Per `x-ferrum-session-id`.
    Session,
    /// Per `x-ferrum-run-id`.
    Run,
}

impl BudgetScope {
    pub fn as_str(&self) -> &'static str {
        match self {
            BudgetScope::ApiKey => "api_key",
            BudgetScope::Session => "session",
            BudgetScope::Run => "run",
        }
    }
}

impl std::fmt::Display for BudgetScope {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

/// One named budget block, parsed from `[llm.budgets.<name>]`.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BudgetConfig {
    #[serde(default)]
    pub scope: BudgetScope,
    /// Hard cap. Phase 7 only enforces token totals.
    pub max_total_tokens: u64,
}

impl BudgetConfig {
    pub fn validate(&self, field_prefix: &str) -> Result<(), ConfigError> {
        if self.max_total_tokens == 0 {
            return Err(ConfigError::InvalidValue {
                field: format!("{field_prefix}.max_total_tokens"),
                value: "0".into(),
                reason: "must be > 0".into(),
            });
        }
        Ok(())
    }
}

/// Outcome of a pre-call budget consultation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BudgetDecision {
    Allow,
    Deny {
        scope: BudgetScope,
        scope_value: String,
        limit: u64,
        observed: u64,
    },
}

impl BudgetDecision {
    pub fn label(&self) -> &'static str {
        match self {
            BudgetDecision::Allow => "allow",
            BudgetDecision::Deny { .. } => "deny",
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn usage_event_serializes_to_tokengate_shape() {
        let evt = UsageEvent::new("key-uuid", "claude-3-sonnet", 1_000_000, 500_000, "req-1");
        let s = serde_json::to_string(&evt).unwrap();
        assert!(s.contains("\"api_key_id\":\"key-uuid\""));
        assert!(s.contains("\"model\":\"claude-3-sonnet\""));
        assert!(s.contains("\"input_tokens\":1000000"));
        assert!(s.contains("\"output_tokens\":500000"));
        assert!(s.contains("\"request_id\":\"req-1\""));
        assert!(s.contains("\"timestamp\":\""));
        // session_id/run_id/cost_usd are skipped when None.
        assert!(!s.contains("\"session_id\""));
        assert!(!s.contains("\"run_id\""));
        assert!(!s.contains("\"cost_usd\""));
    }

    #[test]
    fn usage_event_with_session_and_run_serializes_optional_fields() {
        let evt = UsageEvent::new("k", "m", 1, 2, "r")
            .with_session(Some("sess-1".into()))
            .with_run(Some("run-1".into()));
        let s = serde_json::to_string(&evt).unwrap();
        assert!(s.contains("\"session_id\":\"sess-1\""));
        assert!(s.contains("\"run_id\":\"run-1\""));
    }

    #[test]
    fn rfc3339_format_is_well_formed() {
        let s = now_rfc3339();
        // YYYY-MM-DDTHH:MM:SS.mmmZ — length 24, ends with Z.
        assert_eq!(s.len(), 24, "got `{s}`");
        assert!(s.ends_with('Z'));
        assert_eq!(&s[4..5], "-");
        assert_eq!(&s[7..8], "-");
        assert_eq!(&s[10..11], "T");
        assert_eq!(&s[13..14], ":");
        assert_eq!(&s[16..17], ":");
    }

    #[test]
    fn unix_to_civil_known_epoch() {
        // 2024-01-15T12:00:00Z -> 1_705_320_000
        let (y, mo, d, h, mi, s) = unix_to_civil(1_705_320_000);
        assert_eq!((y, mo, d, h, mi, s), (2024, 1, 15, 12, 0, 0));
    }

    #[test]
    fn ring_buffer_drops_oldest() {
        let sink = InMemoryUsageSink::new(2);
        sink.publish(UsageEvent::new("k", "m", 1, 1, "a"));
        sink.publish(UsageEvent::new("k", "m", 1, 1, "b"));
        sink.publish(UsageEvent::new("k", "m", 1, 1, "c"));
        let snap = sink.snapshot();
        assert_eq!(snap.len(), 2);
        assert_eq!(snap[0].request_id, "b");
        assert_eq!(snap[1].request_id, "c");
    }

    #[test]
    fn drain_empties_buffer() {
        let sink = InMemoryUsageSink::new(4);
        sink.publish(UsageEvent::new("k", "m", 1, 1, "a"));
        sink.publish(UsageEvent::new("k", "m", 1, 1, "b"));
        let d = sink.drain();
        assert_eq!(d.len(), 2);
        assert!(sink.is_empty());
    }

    #[test]
    fn noop_sink_is_object_safe() {
        let s: Arc<dyn UsageSink> = Arc::new(NoopUsageSink);
        s.publish(UsageEvent::new("k", "m", 1, 1, "r"));
    }

    #[test]
    fn budget_scope_serializes_snake_case() {
        for (bs, expect) in [
            (BudgetScope::ApiKey, "\"api_key\""),
            (BudgetScope::Session, "\"session\""),
            (BudgetScope::Run, "\"run\""),
        ] {
            let s = serde_json::to_string(&bs).unwrap();
            assert_eq!(s, expect);
        }
    }

    #[test]
    fn budget_config_rejects_zero_total() {
        let cfg = BudgetConfig {
            scope: BudgetScope::Run,
            max_total_tokens: 0,
        };
        let err = cfg.validate("llm.budgets.run-cap").unwrap_err();
        match err {
            ConfigError::InvalidValue { field, .. } => {
                assert!(field.ends_with("max_total_tokens"))
            }
            _ => panic!("wrong variant"),
        }
    }

    #[test]
    fn budget_decision_label_stable() {
        assert_eq!(BudgetDecision::Allow.label(), "allow");
        let d = BudgetDecision::Deny {
            scope: BudgetScope::Run,
            scope_value: "x".into(),
            limit: 10,
            observed: 11,
        };
        assert_eq!(d.label(), "deny");
    }
}
