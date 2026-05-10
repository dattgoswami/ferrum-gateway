//! Per-request context object threaded through the gateway lifecycle.
//!
//! `RequestContext` is intentionally agent-agnostic. It carries the request
//! ID, the matched route ID, the original method/path/host, and an open
//! `attributes` map for later phases (auth principal, rate-limit decision,
//! retry attempts, agent run IDs, etc.).

use std::collections::HashMap;
use std::time::Instant;

use uuid::Uuid;

use crate::resilience::RequestAttempt;

/// Generic per-request state. Constructed in the data plane on request
/// arrival and propagated across filter stages.
#[derive(Debug)]
pub struct RequestContext {
    pub request_id: Uuid,
    pub route_id: Option<String>,
    pub method: String,
    pub path: String,
    pub host: Option<String>,
    pub started_at: Instant,
    pub attributes: HashMap<String, serde_json::Value>,
    /// Per-attempt records, in order. Phase 5 appends one entry on
    /// each call to [`upstream_peer`] in the data plane and completes
    /// it on success/failure. Empty for requests rejected before peer
    /// selection (auth, rate limit, body limit, no route).
    pub attempts: Vec<RequestAttempt>,
    /// Phase 7 — opaque caller-provided agent session/run identifiers.
    /// Sourced from `x-ferrum-session-id` and `x-ferrum-run-id`. Used
    /// for budget scoping and audit correlation.
    pub session_id: Option<String>,
    pub run_id: Option<String>,
}

impl RequestContext {
    /// Build a new context with a freshly generated v4 request ID.
    pub fn new(method: impl Into<String>, path: impl Into<String>, host: Option<String>) -> Self {
        Self {
            request_id: Uuid::new_v4(),
            route_id: None,
            method: method.into(),
            path: path.into(),
            host,
            started_at: Instant::now(),
            attributes: HashMap::new(),
            attempts: Vec::new(),
            session_id: None,
            run_id: None,
        }
    }

    /// Append a new attempt to the request's history. Returns the
    /// 1-based attempt number that was just added (i.e. the new
    /// length of the attempts vector).
    pub fn push_attempt(&mut self, attempt: RequestAttempt) -> u32 {
        self.attempts.push(attempt);
        self.attempts.len() as u32
    }

    /// Mutable handle to the in-flight (most recent) attempt.
    pub fn last_attempt_mut(&mut self) -> Option<&mut RequestAttempt> {
        self.attempts.last_mut()
    }

    /// Number of attempts started for this request.
    pub fn attempt_count(&self) -> u32 {
        self.attempts.len() as u32
    }

    /// Hyphenated UUID string suitable for headers and log fields.
    pub fn request_id_str(&self) -> String {
        self.request_id.to_string()
    }

    pub fn set_route_id(&mut self, id: impl Into<String>) {
        self.route_id = Some(id.into());
    }

    /// Wall-clock duration since [`Self::new`] was called, in milliseconds.
    pub fn elapsed_ms(&self) -> u128 {
        self.started_at.elapsed().as_millis()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn new_assigns_unique_request_ids() {
        let a = RequestContext::new("GET", "/x", None);
        let b = RequestContext::new("GET", "/x", None);
        assert_ne!(a.request_id, b.request_id);
        assert_eq!(a.method, "GET");
        assert_eq!(a.path, "/x");
        assert!(a.route_id.is_none());
    }

    #[test]
    fn set_route_id_persists() {
        let mut ctx = RequestContext::new("POST", "/api/echo", Some("h.local".into()));
        ctx.set_route_id("api-echo");
        assert_eq!(ctx.route_id.as_deref(), Some("api-echo"));
        assert_eq!(ctx.host.as_deref(), Some("h.local"));
    }

    #[test]
    fn request_id_str_is_36_chars() {
        let ctx = RequestContext::new("GET", "/", None);
        assert_eq!(ctx.request_id_str().len(), 36);
    }

    #[test]
    fn attempts_start_empty_and_grow() {
        use crate::resilience::{AttemptOutcome, RequestAttempt};

        let mut ctx = RequestContext::new("GET", "/", None);
        assert_eq!(ctx.attempt_count(), 0);
        let n = ctx.push_attempt(RequestAttempt::new(1, "127.0.0.1:9090"));
        assert_eq!(n, 1);
        assert_eq!(ctx.attempt_count(), 1);
        ctx.last_attempt_mut().unwrap().complete_success(200);
        assert_eq!(ctx.attempts[0].outcome, AttemptOutcome::Success);
        assert_eq!(ctx.attempts[0].status, 200);
    }
}
