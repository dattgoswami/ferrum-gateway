//! Generic gateway event sink.
//!
//! Phase 6 introduces a tiny pub/sub primitive used by agent-native
//! modules (LLM in this phase, MCP later) to surface decisions and
//! usage records without coupling to a specific transport. The core
//! crate owns only the shape and a default in-memory sink; transport
//! sinks (tokengate HTTP, ferrum-memory persistence, …) plug in from
//! optional crates in later phases.
//!
//! Design notes:
//!
//! * The trait is *synchronous*. Publishing is fire-and-forget and
//!   must not block the data plane. Async transports wrap an
//!   in-process queue and run their I/O on a worker task; that
//!   wrapping lives in the transport crate, not here.
//! * Events carry a millisecond UNIX timestamp rather than a
//!   `chrono::DateTime` to avoid pulling chrono into the core. The
//!   field name `epoch_ms` is part of the public schema.
//! * `GatewayEventType` lists every variant the gateway plans to emit
//!   across phases so that downstream consumers can match exhaustively
//!   without breaking when a new phase wires another emitter.

use std::collections::VecDeque;
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use parking_lot::Mutex;
use serde::Serialize;
use uuid::Uuid;

/// Categorical type of a [`GatewayEvent`]. Stable across phases — new
/// phases may add variants but must not rename or reuse existing ones.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum GatewayEventType {
    RequestStarted,
    RouteMatched,
    AuthDecision,
    RateLimitDecision,
    UpstreamAttemptStarted,
    UpstreamAttemptFinished,
    ModelSelected,
    ModelUsageRecorded,
    ToolPolicyDecision,
    ToolCallStarted,
    ToolCallFinished,
    BudgetDecision,
    RequestFinished,
    RequestFailed,
}

/// A single event observed at the gateway. The `fields` payload is
/// kept as `serde_json::Value` so individual emitters can attach
/// type-specific structure (e.g. provider id, token usage) without
/// extending the core enum.
#[derive(Debug, Clone, Serialize)]
pub struct GatewayEvent {
    pub event_id: Uuid,
    pub event_type: GatewayEventType,
    pub epoch_ms: u64,
    pub request_id: Option<Uuid>,
    pub route_id: Option<String>,
    pub fields: serde_json::Value,
}

impl GatewayEvent {
    /// Build a fresh event with a random `event_id` and the current
    /// wall-clock time.
    pub fn new(
        event_type: GatewayEventType,
        request_id: Option<Uuid>,
        route_id: Option<String>,
        fields: serde_json::Value,
    ) -> Self {
        Self {
            event_id: Uuid::new_v4(),
            event_type,
            epoch_ms: now_epoch_ms(),
            request_id,
            route_id,
            fields,
        }
    }
}

fn now_epoch_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

/// Synchronous fire-and-forget publish trait. Implementations must be
/// cheap; never block the data plane.
pub trait EventSink: Send + Sync + 'static {
    fn publish(&self, event: GatewayEvent);
}

/// A no-op sink. Useful when configuration disables event recording
/// (or in tests that don't care).
#[derive(Debug, Default, Clone, Copy)]
pub struct NoopEventSink;

impl EventSink for NoopEventSink {
    fn publish(&self, _event: GatewayEvent) {}
}

/// Bounded in-memory ring buffer. Oldest events are dropped on
/// overflow. Intended for local demos and the future `/admin/events`
/// endpoint.
pub struct InMemoryEventSink {
    capacity: usize,
    buf: Mutex<VecDeque<GatewayEvent>>,
}

impl std::fmt::Debug for InMemoryEventSink {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("InMemoryEventSink")
            .field("capacity", &self.capacity)
            .field("len", &self.buf.lock().len())
            .finish()
    }
}

impl InMemoryEventSink {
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

    /// Snapshot the current contents in arrival order. Cheap to call
    /// from admin endpoints; not designed for high-throughput readers.
    pub fn snapshot(&self) -> Vec<GatewayEvent> {
        let g = self.buf.lock();
        g.iter().cloned().collect()
    }

    /// Drain the buffer and return the events in arrival order.
    pub fn drain(&self) -> Vec<GatewayEvent> {
        let mut g = self.buf.lock();
        g.drain(..).collect()
    }
}

impl EventSink for InMemoryEventSink {
    fn publish(&self, event: GatewayEvent) {
        let mut g = self.buf.lock();
        if g.len() == self.capacity {
            g.pop_front();
        }
        g.push_back(event);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn evt(kind: GatewayEventType) -> GatewayEvent {
        GatewayEvent::new(kind, None, None, json!({}))
    }

    #[test]
    fn ring_buffer_drops_oldest_on_overflow() {
        let sink = InMemoryEventSink::new(2);
        sink.publish(evt(GatewayEventType::RequestStarted));
        sink.publish(evt(GatewayEventType::RouteMatched));
        sink.publish(evt(GatewayEventType::RequestFinished));
        let snap = sink.snapshot();
        assert_eq!(snap.len(), 2);
        assert_eq!(snap[0].event_type, GatewayEventType::RouteMatched);
        assert_eq!(snap[1].event_type, GatewayEventType::RequestFinished);
    }

    #[test]
    fn capacity_zero_normalizes_to_one() {
        let sink = InMemoryEventSink::new(0);
        assert_eq!(sink.capacity(), 1);
        sink.publish(evt(GatewayEventType::RequestStarted));
        sink.publish(evt(GatewayEventType::RequestFinished));
        let snap = sink.snapshot();
        assert_eq!(snap.len(), 1);
        assert_eq!(snap[0].event_type, GatewayEventType::RequestFinished);
    }

    #[test]
    fn snapshot_preserves_arrival_order() {
        let sink = InMemoryEventSink::new(8);
        let kinds = [
            GatewayEventType::RequestStarted,
            GatewayEventType::RouteMatched,
            GatewayEventType::ModelSelected,
            GatewayEventType::ModelUsageRecorded,
            GatewayEventType::RequestFinished,
        ];
        for k in kinds {
            sink.publish(evt(k));
        }
        let snap = sink.snapshot();
        let got: Vec<_> = snap.iter().map(|e| e.event_type).collect();
        assert_eq!(got, kinds);
    }

    #[test]
    fn drain_empties_buffer() {
        let sink = InMemoryEventSink::new(4);
        sink.publish(evt(GatewayEventType::RequestStarted));
        sink.publish(evt(GatewayEventType::RequestFinished));
        let drained = sink.drain();
        assert_eq!(drained.len(), 2);
        assert!(sink.is_empty());
    }

    #[test]
    fn noop_sink_compiles_as_event_sink() {
        let sink: Arc<dyn EventSink> = Arc::new(NoopEventSink);
        sink.publish(evt(GatewayEventType::RequestStarted));
    }

    #[test]
    fn in_memory_sink_is_object_safe() {
        let sink: Arc<dyn EventSink> = Arc::new(InMemoryEventSink::new(4));
        sink.publish(evt(GatewayEventType::ModelSelected));
        // Down-casting isn't supported; we just exercise object-safety.
    }

    #[test]
    fn epoch_ms_is_populated() {
        let e = evt(GatewayEventType::RequestStarted);
        assert!(e.epoch_ms > 0);
    }

    #[test]
    fn event_serializes_to_snake_case_type() {
        let e = GatewayEvent::new(
            GatewayEventType::ModelUsageRecorded,
            None,
            Some("chat".into()),
            json!({"prompt_tokens": 10}),
        );
        let s = serde_json::to_string(&e).unwrap();
        assert!(s.contains("\"event_type\":\"model_usage_recorded\""));
        assert!(s.contains("\"prompt_tokens\":10"));
    }
}
