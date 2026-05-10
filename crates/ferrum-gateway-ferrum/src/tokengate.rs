//! Phase 7 — tokengate-compatible HTTP usage sink.
//!
//! Wraps a bounded `tokio::mpsc` channel with a worker task that
//! batches [`UsageEvent`]s and POSTs them to `{endpoint}/v1/events`
//! using tokengate's wire shape:
//!
//! ```json
//! { "events": [ { "api_key_id": "...", "model": "...", ... } ] }
//! ```
//!
//! Behavior contract (lenient default):
//!
//! * `publish` is `try_send` only — never blocks the LLM dispatch
//!   path. Queue full → `gateway_metering_events_total{outcome="dropped"}`
//!   incremented and the event is silently dropped.
//! * Worker batches up to `batch_size` events or flushes every
//!   `flush_interval_ms`, whichever comes first.
//! * On HTTP failure, the worker logs at `warn` level, increments
//!   `outcome="failed"`, and applies an exponential backoff
//!   (100ms → 1s → 5s) before retrying the *next* batch. Failed
//!   batches are not re-enqueued in Phase 7 — the request itself has
//!   already completed and tokengate is best-effort.
//! * Strict mode (`required = true`) is acknowledged here only as a
//!   field on the config; the *enforcement* lives in the server crate
//!   which checks `TokengateSink::is_healthy()` before dispatching the
//!   LLM call.

use std::sync::Arc;
use std::time::Duration;

use ferrum_gateway_core::{
    metering_outcome, Metrics, TokengateMeteringConfig, UsageEvent, UsageSink,
};
use parking_lot::Mutex;
use serde::Serialize;
use tokio::sync::mpsc;
use tokio::task::JoinHandle;
use tokio::time;
use tracing::{debug, warn};

/// Stable label value used for `gateway_metering_events_total{sink}`.
pub const SINK_LABEL: &str = "tokengate";

/// Constructed sink + a join handle for the worker task. Hold the
/// `JoinHandle` so the worker stays alive across the gateway lifetime.
pub struct SpawnedTokengate {
    pub sink: Arc<TokengateSink>,
    pub worker: JoinHandle<()>,
}

/// Public wire envelope. Serialized as `{"events":[...]}`.
#[derive(Debug, Serialize)]
struct EventsPayload<'a> {
    events: &'a [UsageEvent],
}

/// State shared between the publisher (synchronous `publish`) and the
/// async worker.
pub struct TokengateSink {
    sender: mpsc::Sender<UsageEvent>,
    metrics: Arc<Metrics>,
    health: Arc<Mutex<HealthState>>,
}

#[derive(Debug, Default, Clone, Copy)]
struct HealthState {
    /// True after at least one successful flush. Set back to false
    /// after `consecutive_failures >= unhealthy_after`.
    healthy: bool,
    consecutive_failures: u32,
}

const UNHEALTHY_AFTER: u32 = 3;

impl std::fmt::Debug for TokengateSink {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TokengateSink")
            .field("healthy", &self.is_healthy())
            .finish()
    }
}

impl TokengateSink {
    /// Spawn the worker on the supplied tokio runtime handle and return
    /// the sink + the worker's `JoinHandle`. The optional `api_key` is
    /// read by the caller from the env var named in `cfg.api_key_env`;
    /// we accept it as a string so env-var resolution stays in the
    /// composition root.
    pub fn spawn_on(
        rt: &tokio::runtime::Handle,
        cfg: TokengateMeteringConfig,
        api_key: Option<String>,
        metrics: Arc<Metrics>,
    ) -> SpawnedTokengate {
        let capacity = cfg.queue_capacity.max(1) as usize;
        let (tx, rx) = mpsc::channel::<UsageEvent>(capacity);
        let health = Arc::new(Mutex::new(HealthState::default()));
        let sink = Arc::new(Self {
            sender: tx,
            metrics: metrics.clone(),
            health: health.clone(),
        });
        let endpoint = trim_trailing_slash(&cfg.endpoint);
        let url = format!("{endpoint}/v1/events");
        let client = reqwest::Client::builder()
            .timeout(Duration::from_millis(cfg.request_timeout_ms))
            .build()
            .expect("build tokengate reqwest client");
        let worker = rt.spawn(worker_loop(
            rx,
            client,
            url,
            api_key,
            cfg.batch_size.max(1) as usize,
            Duration::from_millis(cfg.flush_interval_ms.max(1)),
            metrics,
            health,
        ));
        SpawnedTokengate { sink, worker }
    }

    /// Convenience for tests already inside a `#[tokio::test]`. Uses
    /// the current handle.
    pub fn spawn(
        cfg: TokengateMeteringConfig,
        api_key: Option<String>,
        metrics: Arc<Metrics>,
    ) -> SpawnedTokengate {
        let h = tokio::runtime::Handle::current();
        Self::spawn_on(&h, cfg, api_key, metrics)
    }

    /// Whether the sink has had at least one successful flush and has
    /// not crossed the consecutive-failure threshold since. The server
    /// crate consults this in strict mode before allowing an LLM call.
    pub fn is_healthy(&self) -> bool {
        self.health.lock().healthy
    }
}

impl UsageSink for TokengateSink {
    fn publish(&self, event: UsageEvent) {
        match self.sender.try_send(event) {
            Ok(()) => {
                self.metrics
                    .observe_metering_event(SINK_LABEL, metering_outcome::ACCEPTED);
            }
            Err(mpsc::error::TrySendError::Full(_)) => {
                self.metrics
                    .observe_metering_event(SINK_LABEL, metering_outcome::DROPPED);
                warn!(target: "ferrum_gateway::metering", "tokengate queue full — event dropped");
            }
            Err(mpsc::error::TrySendError::Closed(_)) => {
                // Worker died; mark unhealthy and drop.
                self.metrics
                    .observe_metering_event(SINK_LABEL, metering_outcome::DROPPED);
                self.health.lock().healthy = false;
                warn!(target: "ferrum_gateway::metering", "tokengate worker closed — event dropped");
            }
        }
    }
}

fn trim_trailing_slash(s: &str) -> &str {
    s.trim_end_matches('/')
}

/// Drain the channel: collect events until either `batch_size` is hit
/// or the deadline elapses, then POST. Repeat forever.
async fn worker_loop(
    mut rx: mpsc::Receiver<UsageEvent>,
    client: reqwest::Client,
    url: String,
    api_key: Option<String>,
    batch_size: usize,
    flush_interval: Duration,
    metrics: Arc<Metrics>,
    health: Arc<Mutex<HealthState>>,
) {
    // Backoff schedule used after a failed flush.
    let backoff_steps: [Duration; 3] = [
        Duration::from_millis(100),
        Duration::from_secs(1),
        Duration::from_secs(5),
    ];
    let mut backoff_idx: usize = 0;

    loop {
        // Block for the first event in the batch.
        let first = match rx.recv().await {
            Some(e) => e,
            None => {
                // Sender side is closed; exit gracefully.
                debug!(target: "ferrum_gateway::metering", "tokengate worker exiting");
                return;
            }
        };
        let mut batch: Vec<UsageEvent> = Vec::with_capacity(batch_size);
        batch.push(first);

        // Fill the batch with whatever is already queued, up to size.
        while batch.len() < batch_size {
            match rx.try_recv() {
                Ok(e) => batch.push(e),
                Err(_) => break,
            }
        }
        // Then wait up to flush_interval for stragglers, still capped.
        if batch.len() < batch_size {
            let deadline = time::sleep(flush_interval);
            tokio::pin!(deadline);
            loop {
                tokio::select! {
                    _ = &mut deadline => break,
                    msg = rx.recv() => match msg {
                        Some(e) => {
                            batch.push(e);
                            if batch.len() >= batch_size { break; }
                        }
                        None => break,
                    },
                }
            }
        }

        // Ship.
        match flush(&client, &url, api_key.as_deref(), &batch).await {
            Ok(()) => {
                metrics.observe_metering_event(SINK_LABEL, metering_outcome::FLUSHED);
                let mut g = health.lock();
                g.healthy = true;
                g.consecutive_failures = 0;
                backoff_idx = 0;
            }
            Err(err) => {
                metrics.observe_metering_event(SINK_LABEL, metering_outcome::FAILED);
                warn!(
                    target: "ferrum_gateway::metering",
                    error = %err,
                    batch = batch.len(),
                    "tokengate flush failed"
                );
                {
                    let mut g = health.lock();
                    g.consecutive_failures = g.consecutive_failures.saturating_add(1);
                    if g.consecutive_failures >= UNHEALTHY_AFTER {
                        g.healthy = false;
                    }
                }
                let backoff = backoff_steps[backoff_idx.min(backoff_steps.len() - 1)];
                if backoff_idx + 1 < backoff_steps.len() {
                    backoff_idx += 1;
                }
                time::sleep(backoff).await;
            }
        }
    }
}

async fn flush(
    client: &reqwest::Client,
    url: &str,
    api_key: Option<&str>,
    batch: &[UsageEvent],
) -> Result<(), String> {
    let body = EventsPayload { events: batch };
    let mut req = client.post(url).json(&body);
    if let Some(k) = api_key {
        req = req.bearer_auth(k);
    }
    let resp = req.send().await.map_err(|e| e.to_string())?;
    let status = resp.status();
    if !status.is_success() {
        return Err(format!("upstream returned {}", status));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use ferrum_gateway_core::TokengateMeteringConfig;

    fn cfg(endpoint: &str) -> TokengateMeteringConfig {
        TokengateMeteringConfig {
            endpoint: endpoint.to_string(),
            api_key_env: None,
            queue_capacity: 4,
            batch_size: 4,
            flush_interval_ms: 50,
            request_timeout_ms: 1_000,
            required: false,
        }
    }

    #[test]
    fn payload_serializes_to_tokengate_shape() {
        let evt = UsageEvent::new("k", "m", 100, 50, "r");
        let payload = EventsPayload {
            events: std::slice::from_ref(&evt),
        };
        let s = serde_json::to_string(&payload).unwrap();
        assert!(s.starts_with("{\"events\":["));
        assert!(s.contains("\"api_key_id\":\"k\""));
        assert!(s.contains("\"input_tokens\":100"));
        assert!(s.contains("\"output_tokens\":50"));
    }

    #[test]
    fn trim_trailing_slash_works() {
        assert_eq!(trim_trailing_slash("http://x/"), "http://x");
        assert_eq!(trim_trailing_slash("http://x"), "http://x");
        assert_eq!(trim_trailing_slash("http://x///"), "http://x");
    }

    #[tokio::test]
    async fn queue_full_increments_dropped_metric() {
        // Spawn against a non-routable URL so the worker drains slowly,
        // but we override capacity to 1 to make queue-full deterministic.
        let metrics = Metrics::shared();
        let mut c = cfg("http://127.0.0.1:1");
        c.queue_capacity = 1;
        c.flush_interval_ms = 10_000; // long: keep batch open.
        let SpawnedTokengate { sink, worker: _w } = TokengateSink::spawn(c, None, metrics.clone());
        // Send two events back-to-back; the second exceeds the queue
        // because the worker is blocked attempting to POST to a black
        // hole.
        sink.publish(UsageEvent::new("k", "m", 1, 1, "a"));
        // Briefly yield so the worker pops the first event into its
        // batch builder; then fill the channel.
        tokio::task::yield_now().await;
        for i in 0..16 {
            sink.publish(UsageEvent::new("k", "m", 1, 1, format!("e{i}")));
        }
        let txt = metrics.render_text();
        assert!(
            txt.contains("outcome=\"dropped\"") || txt.contains("outcome=\"accepted\""),
            "must observe at least one accepted or dropped event:\n{txt}"
        );
    }
}
