//! `LlmExecutor` — the heart of the LLM module.
//!
//! Walks `policy.provider_chain()` in order. For each provider:
//!
//! 1. Build a `POST {base_url}/v1/chat/completions` request with the
//!    raw body bytes received from the client. We do *not* re-serialize.
//! 2. Apply the policy's per-request timeout via reqwest.
//! 3. Add provider auth header when the provider has an `api_key`.
//! 4. Send. If the response headers arrive successfully and status is
//!    < 500, we commit to this provider.
//! 5. On 5xx, timeout, or connect error: increment the per-provider
//!    attempt counter (outcome=upstream_error / timeout / connect_error)
//!    and fall through to the next provider in the chain.
//!
//! Every-provider-failed is reported as `ExecError::AllProvidersFailed`
//! and the server maps it to a 502 with
//! `gateway_rejections_total{reason="llm_all_providers_failed"}`.
//!
//! ## Streaming fallback semantics
//!
//! Streaming uses the same chain, but **commits at the moment the
//! first byte of body would be observable to the downstream client**.
//! Phase 6 implements *only* `execute_nonstreaming` here; the
//! `execute_streaming` method is added in step 5 of Phase 6.

use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use ferrum_gateway_core::{
    budget_decision, llm_outcome, BudgetDecision, BudgetScope, EventSink, GatewayEvent,
    GatewayEventType, Metrics, NoopUsageSink, UsageEvent, UsageSink,
};
use futures::stream::{Stream, StreamExt};
use reqwest::Client;
use serde_json::json;
use thiserror::Error;
use tracing::{debug, warn};
use uuid::Uuid;

use crate::budget::{BudgetScopeValues, BudgetTracker};
use crate::openai_compat;
use crate::policy::{Policy, PolicyRegistry};
use crate::provider::{Provider, ProviderKind, ProviderRegistry};
use crate::streaming_usage::TokenAccumulator;
use crate::usage::{build_usage_event, record_usage_metrics};

/// What we hand back to the server for a non-streaming response.
#[derive(Debug, Clone)]
pub struct LlmResponse {
    pub provider_id: String,
    pub status: u16,
    pub content_type: Option<String>,
    pub body: Bytes,
}

/// Streaming result. Once headers are received successfully we commit
/// to this provider; the byte stream is owned by the caller.
pub struct LlmStreamingResponse {
    pub provider_id: String,
    pub status: u16,
    pub content_type: Option<String>,
    pub stream: Pin<Box<dyn Stream<Item = Result<Bytes, StreamError>> + Send + 'static>>,
    /// Phase 7 — handed back to the caller for post-stream finalize.
    /// Carries the shared accumulator that observed each chunk and the
    /// metadata needed for the final UsageEvent. Once the server has
    /// drained the stream it must call
    /// [`LlmExecutor::finalize_streaming`] with this handle so the
    /// usage event is published and the budget bucket is debited.
    pub usage_handle: StreamUsageHandle,
}

/// Bag of fields the executor needs to publish a usage event after a
/// streaming response completes. Held by the caller across the stream
/// loop and passed back to [`LlmExecutor::finalize_streaming`].
#[derive(Debug, Clone)]
pub struct StreamUsageHandle {
    pub accumulator: Arc<TokenAccumulator>,
    pub provider_id: String,
    pub policy_id: String,
    pub route_id: String,
    pub request_id: Option<Uuid>,
    pub default_model: Option<String>,
    pub api_key_id: Option<String>,
    pub session_id: Option<String>,
    pub run_id: Option<String>,
}

impl std::fmt::Debug for LlmStreamingResponse {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("LlmStreamingResponse")
            .field("provider_id", &self.provider_id)
            .field("status", &self.status)
            .field("content_type", &self.content_type)
            .finish()
    }
}

/// Wraps the underlying transport error so the server can log without
/// pulling reqwest into its surface area.
#[derive(Debug, Error)]
pub enum StreamError {
    #[error("upstream stream interrupted: {0}")]
    Transport(String),
}

/// All-providers-failed wraps the per-provider attempt records so the
/// caller can log meaningfully.
#[derive(Debug, Clone)]
pub struct ProviderAttemptRecord {
    pub provider_id: String,
    pub outcome: &'static str,
    pub status: Option<u16>,
    pub error: Option<String>,
}

#[derive(Debug, Error)]
pub enum ExecError {
    #[error("policy `{0}` not found")]
    UnknownPolicy(String),
    #[error("provider `{0}` referenced by policy is not in registry")]
    UnknownProvider(String),
    #[error("provider `{0}` uses kind `anthropic-compatible`, not supported in Phase 6")]
    UnsupportedProviderKind(String),
    #[error("policy `{policy}` produced no candidate providers")]
    EmptyChain { policy: String },
    #[error("all {} providers failed for policy `{policy}`", attempts.len())]
    AllProvidersFailed {
        policy: String,
        attempts: Vec<ProviderAttemptRecord>,
    },
    /// Phase 7 — pre-call budget gate denied the request.
    #[error(
        "budget exceeded for policy `{policy}` ({scope}={scope_value}): {observed}/{limit} tokens"
    )]
    BudgetExceeded {
        policy: String,
        scope: BudgetScope,
        scope_value: String,
        limit: u64,
        observed: u64,
    },
}

/// HTTP-talking provider router with primary+fallback semantics.
pub struct LlmExecutor {
    client: Client,
    providers: Arc<ProviderRegistry>,
    policies: Arc<PolicyRegistry>,
    events: Arc<dyn EventSink>,
    /// Phase 7 — typed usage observation sink (Noop by default).
    usage_sink: Arc<dyn UsageSink>,
    /// Phase 7 — in-process token budget tracker.
    budgets: Arc<BudgetTracker>,
    metrics: Arc<Metrics>,
}

impl std::fmt::Debug for LlmExecutor {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("LlmExecutor")
            .field("providers", &self.providers.len())
            .field("policies", &self.policies.len())
            .finish()
    }
}

impl LlmExecutor {
    pub fn new(
        providers: Arc<ProviderRegistry>,
        policies: Arc<PolicyRegistry>,
        events: Arc<dyn EventSink>,
        usage_sink: Arc<dyn UsageSink>,
        budgets: Arc<BudgetTracker>,
        metrics: Arc<Metrics>,
    ) -> Self {
        // We set no global timeout on the client itself — the policy's
        // per-request deadline is applied via `RequestBuilder::timeout`
        // so it can be tuned per-policy without rebuilding the client.
        let client = Client::builder()
            .pool_idle_timeout(Some(Duration::from_secs(60)))
            .build()
            .expect("build reqwest client");
        Self {
            client,
            providers,
            policies,
            events,
            usage_sink,
            budgets,
            metrics,
        }
    }

    /// Convenience for tests + composition roots that don't care about
    /// usage metering or budgets. Wires `NoopUsageSink` and a fresh
    /// in-process `BudgetTracker`.
    pub fn with_defaults(
        providers: Arc<ProviderRegistry>,
        policies: Arc<PolicyRegistry>,
        events: Arc<dyn EventSink>,
        metrics: Arc<Metrics>,
    ) -> Self {
        Self::new(
            providers,
            policies,
            events,
            Arc::new(NoopUsageSink),
            BudgetTracker::shared(),
            metrics,
        )
    }

    pub fn providers(&self) -> &ProviderRegistry {
        &self.providers
    }

    pub fn policies(&self) -> &PolicyRegistry {
        &self.policies
    }

    /// Walk the provider chain for non-streaming chat completions. The
    /// returned bytes are the verbatim provider response body.
    pub async fn execute_nonstreaming(
        &self,
        route_id: &str,
        policy_id: &str,
        request_body: Bytes,
        request_id: Option<Uuid>,
        scope_values: &BudgetScopeValues,
    ) -> Result<LlmResponse, ExecError> {
        let policy = self
            .policies
            .get(policy_id)
            .ok_or_else(|| ExecError::UnknownPolicy(policy_id.to_string()))?;

        let chain = policy.provider_chain();
        if chain.is_empty() {
            return Err(ExecError::EmptyChain {
                policy: policy.name.clone(),
            });
        }

        // Phase 7 — pre-call budget gate. Only relevant when the
        // policy has both a budget reference *and* a worst-case
        // estimate (max_input + max_output > 0).
        self.check_budget(policy, scope_values)?;

        let mut attempts: Vec<ProviderAttemptRecord> = Vec::with_capacity(chain.len());
        for provider_id in chain {
            let provider = self
                .providers
                .get(provider_id)
                .ok_or_else(|| ExecError::UnknownProvider(provider_id.to_string()))?;

            if provider.kind == ProviderKind::AnthropicCompatible {
                // Phase 6 boundary — bail loudly so misconfig is obvious.
                return Err(ExecError::UnsupportedProviderKind(provider.id.clone()));
            }

            // Emit ModelSelected before sending so the audit trail
            // captures the chain even if this provider eventually
            // fails.
            self.publish(model_selected_event(request_id, route_id, provider, policy));

            match self
                .send_chat_completions(provider, &policy.timeout, request_body.clone())
                .await
            {
                Ok(SendResult::Success {
                    status,
                    content_type,
                    body,
                }) => {
                    self.metrics.observe_llm_provider_attempt(
                        route_id,
                        &provider.id,
                        llm_outcome::SUCCESS,
                    );
                    // Best-effort usage extraction.
                    let usage = openai_compat::extract_usage(&body);
                    let model = openai_compat::extract_model(&body)
                        .or_else(|| provider.default_model.clone());
                    if let Some(u) = usage {
                        record_usage_metrics(
                            &self.metrics,
                            route_id,
                            &provider.id,
                            model.as_deref().unwrap_or(""),
                            &u,
                        );
                    }
                    self.publish(build_usage_event(
                        request_id,
                        route_id,
                        &provider.id,
                        model.as_deref(),
                        usage,
                    ));

                    // Phase 7 — emit typed UsageEvent + debit budget.
                    let prompt = usage.and_then(|u| u.prompt_tokens).unwrap_or(0);
                    let completion = usage.and_then(|u| u.completion_tokens).unwrap_or(0);
                    self.publish_usage_event(
                        request_id,
                        scope_values,
                        model.as_deref(),
                        prompt,
                        completion,
                    );
                    self.record_budget(policy, scope_values, prompt + completion);
                    return Ok(LlmResponse {
                        provider_id: provider.id.clone(),
                        status,
                        content_type,
                        body,
                    });
                }
                Ok(SendResult::UpstreamStatus(status)) => {
                    warn!(provider = %provider.id, status, "llm provider returned non-success");
                    self.metrics.observe_llm_provider_attempt(
                        route_id,
                        &provider.id,
                        llm_outcome::UPSTREAM_ERROR,
                    );
                    attempts.push(ProviderAttemptRecord {
                        provider_id: provider.id.clone(),
                        outcome: llm_outcome::UPSTREAM_ERROR,
                        status: Some(status),
                        error: None,
                    });
                }
                Err(err) => {
                    let outcome = classify_reqwest_error(&err);
                    warn!(provider = %provider.id, %err, outcome, "llm provider error");
                    self.metrics
                        .observe_llm_provider_attempt(route_id, &provider.id, outcome);
                    attempts.push(ProviderAttemptRecord {
                        provider_id: provider.id.clone(),
                        outcome,
                        status: None,
                        error: Some(err.to_string()),
                    });
                }
            }
        }

        Err(ExecError::AllProvidersFailed {
            policy: policy.name.clone(),
            attempts,
        })
    }

    /// Walk the provider chain for *streaming* chat completions.
    ///
    /// Pre-byte fallback only: the chain is walked while no body bytes
    /// have been observed downstream. Once a provider returns a
    /// success status with response headers, we commit and the
    /// returned `LlmStreamingResponse` carries the byte stream. Any
    /// mid-stream error is the caller's problem (we cannot rewind the
    /// downstream client) and propagates as `StreamError::Transport`.
    pub async fn execute_streaming(
        &self,
        route_id: &str,
        policy_id: &str,
        request_body: Bytes,
        request_id: Option<Uuid>,
        scope_values: &BudgetScopeValues,
    ) -> Result<LlmStreamingResponse, ExecError> {
        let policy = self
            .policies
            .get(policy_id)
            .ok_or_else(|| ExecError::UnknownPolicy(policy_id.to_string()))?;
        let chain = policy.provider_chain();
        if chain.is_empty() {
            return Err(ExecError::EmptyChain {
                policy: policy.name.clone(),
            });
        }

        self.check_budget(policy, scope_values)?;

        let mut attempts: Vec<ProviderAttemptRecord> = Vec::with_capacity(chain.len());
        for provider_id in chain {
            let provider = self
                .providers
                .get(provider_id)
                .ok_or_else(|| ExecError::UnknownProvider(provider_id.to_string()))?;
            if provider.kind == ProviderKind::AnthropicCompatible {
                return Err(ExecError::UnsupportedProviderKind(provider.id.clone()));
            }
            self.publish(model_selected_event(request_id, route_id, provider, policy));

            match self
                .send_chat_completions_headers(provider, &policy.timeout, request_body.clone())
                .await
            {
                Ok(HeaderResult::Success {
                    status,
                    content_type,
                    response,
                }) => {
                    self.metrics.observe_llm_provider_attempt(
                        route_id,
                        &provider.id,
                        llm_outcome::SUCCESS,
                    );
                    // For streaming we don't have a usage block at
                    // header time; emit a placeholder ModelUsageRecorded
                    // so downstream consumers see a deterministic event
                    // shape (estimated=false, all token fields null).
                    self.publish(crate::usage::build_usage_event(
                        request_id,
                        route_id,
                        &provider.id,
                        provider.default_model.as_deref(),
                        None,
                    ));
                    // Phase 7 — wrap the upstream byte stream with a
                    // shared TokenAccumulator. Each chunk passes
                    // through `observe(&chunk)` *as it ships
                    // downstream*, so we extract the final `usage`
                    // frame without buffering or delaying.
                    let accumulator = Arc::new(TokenAccumulator::new());
                    let acc = accumulator.clone();
                    let body_stream = response.bytes_stream();
                    let mapped = body_stream.map(move |item| {
                        item.map(|chunk| {
                            acc.observe(&chunk);
                            chunk
                        })
                        .map_err(|e| StreamError::Transport(e.to_string()))
                    });
                    let usage_handle = StreamUsageHandle {
                        accumulator: accumulator.clone(),
                        provider_id: provider.id.clone(),
                        policy_id: policy.name.clone(),
                        route_id: route_id.to_string(),
                        request_id,
                        default_model: provider.default_model.clone(),
                        api_key_id: scope_values.api_key_id.clone(),
                        session_id: scope_values.session_id.clone(),
                        run_id: scope_values.run_id.clone(),
                    };
                    return Ok(LlmStreamingResponse {
                        provider_id: provider.id.clone(),
                        status,
                        content_type,
                        stream: Box::pin(mapped),
                        usage_handle,
                    });
                }
                Ok(HeaderResult::UpstreamStatus(status)) => {
                    warn!(provider = %provider.id, status, "llm streaming: non-success status");
                    self.metrics.observe_llm_provider_attempt(
                        route_id,
                        &provider.id,
                        llm_outcome::UPSTREAM_ERROR,
                    );
                    attempts.push(ProviderAttemptRecord {
                        provider_id: provider.id.clone(),
                        outcome: llm_outcome::UPSTREAM_ERROR,
                        status: Some(status),
                        error: None,
                    });
                }
                Err(err) => {
                    let outcome = classify_reqwest_error(&err);
                    warn!(provider = %provider.id, %err, outcome, "llm streaming: provider error");
                    self.metrics
                        .observe_llm_provider_attempt(route_id, &provider.id, outcome);
                    attempts.push(ProviderAttemptRecord {
                        provider_id: provider.id.clone(),
                        outcome,
                        status: None,
                        error: Some(err.to_string()),
                    });
                }
            }
        }

        Err(ExecError::AllProvidersFailed {
            policy: policy.name.clone(),
            attempts,
        })
    }

    fn publish(&self, evt: GatewayEvent) {
        debug!(event_type = ?evt.event_type, "publishing gateway event");
        self.events.publish(evt);
    }

    /// Pre-call budget gate. No-ops when the policy carries no budget
    /// reference. Records `gateway_budget_decisions_total` for both
    /// allow and deny outcomes; on deny also emits a `BudgetDecision`
    /// `GatewayEvent` so it lands in the audit ring buffer.
    fn check_budget(
        &self,
        policy: &Policy,
        scope_values: &BudgetScopeValues,
    ) -> Result<(), ExecError> {
        let Some(spec) = policy.budget.as_ref() else {
            return Ok(());
        };
        let estimate = policy.worst_case_tokens();
        let scope_value = scope_values.pick(spec.scope);
        let decision = self.budgets.would_exceed(spec, &scope_value, estimate);
        let label = decision.label();
        self.metrics
            .observe_budget_decision(&policy.name, spec.scope.as_str(), label);
        match decision {
            BudgetDecision::Allow => Ok(()),
            BudgetDecision::Deny {
                scope,
                scope_value,
                limit,
                observed,
            } => {
                self.publish(GatewayEvent::new(
                    GatewayEventType::BudgetDecision,
                    None,
                    None,
                    json!({
                        "policy": policy.name,
                        "scope": scope.as_str(),
                        "scope_value": scope_value,
                        "limit": limit,
                        "observed": observed,
                        "decision": "deny",
                    }),
                ));
                Err(ExecError::BudgetExceeded {
                    policy: policy.name.clone(),
                    scope,
                    scope_value,
                    limit,
                    observed,
                })
            }
        }
    }

    /// Post-call accumulator. Adds the actual reported token total to
    /// the budget bucket. No-op when the policy has no budget or the
    /// total is zero.
    fn record_budget(&self, policy: &Policy, scope_values: &BudgetScopeValues, actual_total: u64) {
        let Some(spec) = policy.budget.as_ref() else {
            return;
        };
        if actual_total == 0 {
            return;
        }
        let scope_value = scope_values.pick(spec.scope);
        self.budgets.record(spec, &scope_value, actual_total);
    }

    /// Build a typed UsageEvent and ship it to the configured sink.
    /// Tokengate consumes this; the in-memory sink is a no-op for it.
    fn publish_usage_event(
        &self,
        request_id: Option<Uuid>,
        scope_values: &BudgetScopeValues,
        model: Option<&str>,
        prompt_tokens: u64,
        completion_tokens: u64,
    ) {
        let api_key_id = scope_values
            .api_key_id
            .clone()
            .unwrap_or_else(|| "_anon".into());
        let request_id_str = request_id
            .map(|u| u.to_string())
            .unwrap_or_else(|| "-".into());
        let evt = UsageEvent::new(
            api_key_id,
            model.unwrap_or("").to_string(),
            prompt_tokens,
            completion_tokens,
            request_id_str,
        )
        .with_session(scope_values.session_id.clone())
        .with_run(scope_values.run_id.clone());
        self.usage_sink.publish(evt);
    }

    /// Phase 7 — finalize a streaming response after the caller has
    /// drained the body. Reads the accumulator, publishes a typed
    /// UsageEvent, debits the budget, and updates the token metric.
    /// Idempotent for concurrent callers in the sense that double-call
    /// would double-publish; the server crate calls it exactly once.
    pub fn finalize_streaming(&self, handle: &StreamUsageHandle) {
        let usage = handle.accumulator.into_usage();
        let model = handle
            .accumulator
            .observed_model()
            .or_else(|| handle.default_model.clone());

        // Update token metrics.
        if let Some(u) = usage {
            record_usage_metrics(
                &self.metrics,
                &handle.route_id,
                &handle.provider_id,
                model.as_deref().unwrap_or(""),
                &u,
            );
        }

        // Publish the audit-style event for the in-memory ring buffer.
        self.publish(build_usage_event(
            handle.request_id,
            &handle.route_id,
            &handle.provider_id,
            model.as_deref(),
            usage,
        ));

        // Publish the typed UsageEvent for the metering sink.
        let prompt = usage.and_then(|u| u.prompt_tokens).unwrap_or(0);
        let completion = usage.and_then(|u| u.completion_tokens).unwrap_or(0);
        let scope_values = BudgetScopeValues {
            api_key_id: handle.api_key_id.clone(),
            session_id: handle.session_id.clone(),
            run_id: handle.run_id.clone(),
        };
        self.publish_usage_event(
            handle.request_id,
            &scope_values,
            model.as_deref(),
            prompt,
            completion,
        );

        // Debit the budget bucket against actual observed tokens.
        if let Some(policy) = self.policies.get(&handle.policy_id) {
            self.record_budget(policy, &scope_values, prompt + completion);
        }

        let _ = budget_decision::ALLOW; // keep the symbol re-exported in tests
    }

    async fn send_chat_completions(
        &self,
        provider: &Provider,
        timeout: &Duration,
        body: Bytes,
    ) -> Result<SendResult, reqwest::Error> {
        let url = format!("{}/v1/chat/completions", provider.base_url);
        let mut req = self
            .client
            .post(&url)
            .timeout(*timeout)
            .header(http::header::CONTENT_TYPE, "application/json")
            .body(body);
        if let Some(key) = &provider.api_key {
            req = req.bearer_auth(key);
        }
        let resp = req.send().await?;
        let status = resp.status().as_u16();
        if status >= 500 {
            return Ok(SendResult::UpstreamStatus(status));
        }
        let content_type = resp
            .headers()
            .get(http::header::CONTENT_TYPE)
            .and_then(|v| v.to_str().ok())
            .map(|s| s.to_string());
        let body = resp.bytes().await?;
        Ok(SendResult::Success {
            status,
            content_type,
            body,
        })
    }

    /// Streaming twin of `send_chat_completions`: returns the open
    /// `reqwest::Response` so the caller can consume `bytes_stream()`.
    async fn send_chat_completions_headers(
        &self,
        provider: &Provider,
        timeout: &Duration,
        body: Bytes,
    ) -> Result<HeaderResult, reqwest::Error> {
        let url = format!("{}/v1/chat/completions", provider.base_url);
        let mut req = self
            .client
            .post(&url)
            .timeout(*timeout)
            .header(http::header::CONTENT_TYPE, "application/json")
            .header(http::header::ACCEPT, "text/event-stream")
            .body(body);
        if let Some(key) = &provider.api_key {
            req = req.bearer_auth(key);
        }
        let resp = req.send().await?;
        let status = resp.status().as_u16();
        if status >= 500 {
            return Ok(HeaderResult::UpstreamStatus(status));
        }
        let content_type = resp
            .headers()
            .get(http::header::CONTENT_TYPE)
            .and_then(|v| v.to_str().ok())
            .map(|s| s.to_string());
        Ok(HeaderResult::Success {
            status,
            content_type,
            response: resp,
        })
    }
}

enum SendResult {
    Success {
        status: u16,
        content_type: Option<String>,
        body: Bytes,
    },
    UpstreamStatus(u16),
}

enum HeaderResult {
    Success {
        status: u16,
        content_type: Option<String>,
        response: reqwest::Response,
    },
    UpstreamStatus(u16),
}

fn classify_reqwest_error(err: &reqwest::Error) -> &'static str {
    if err.is_timeout() {
        llm_outcome::TIMEOUT
    } else if err.is_connect() {
        llm_outcome::CONNECT_ERROR
    } else {
        llm_outcome::UPSTREAM_ERROR
    }
}

fn model_selected_event(
    request_id: Option<Uuid>,
    route_id: &str,
    provider: &Provider,
    policy: &Policy,
) -> GatewayEvent {
    GatewayEvent::new(
        GatewayEventType::ModelSelected,
        request_id,
        Some(route_id.to_string()),
        json!({
            "provider": provider.id,
            "policy": policy.name,
            "default_model": provider.default_model,
        }),
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use ferrum_gateway_core::{InMemoryEventSink, LlmConfig, LlmPolicy, LlmProvider};
    use std::collections::HashMap;
    use std::net::SocketAddr;
    use std::sync::atomic::{AtomicU32, Ordering};
    use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
    use tokio::net::TcpListener;

    /// Small HTTP/1.1 mock server that responds based on a profile.
    /// Keeps each connection simple: read the request, read the body
    /// (Content-Length only), respond, close.
    enum Profile {
        Ok200,
        Always503,
        AlwaysHang, // accepts the connection but never replies → triggers timeout
    }

    async fn spawn_mock(profile: Profile) -> SocketAddr {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            loop {
                let (mut sock, _) = match listener.accept().await {
                    Ok(p) => p,
                    Err(_) => return,
                };
                match profile {
                    Profile::Ok200 => {
                        // Read headers up to \r\n\r\n then read content-length bytes.
                        let mut headers = Vec::new();
                        let mut buf = [0u8; 1024];
                        let mut content_length = 0usize;
                        loop {
                            let n = sock.read(&mut buf).await.unwrap_or(0);
                            if n == 0 {
                                break;
                            }
                            headers.extend_from_slice(&buf[..n]);
                            if let Some(end) = find_header_end(&headers) {
                                let head = &headers[..end];
                                if let Some(cl) = parse_content_length(head) {
                                    content_length = cl;
                                }
                                let already = headers.len() - end;
                                let need = content_length.saturating_sub(already);
                                let mut body_buf = vec![0u8; need];
                                if need > 0 {
                                    let _ = sock.read_exact(&mut body_buf).await;
                                }
                                break;
                            }
                        }
                        let resp_body = br#"{"id":"cmpl-mock","model":"axon-sim","choices":[{"message":{"role":"assistant","content":"hello"}}],"usage":{"prompt_tokens":7,"completion_tokens":13,"total_tokens":20}}"#;
                        let resp = format!(
                            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                            resp_body.len()
                        );
                        let _ = sock.write_all(resp.as_bytes()).await;
                        let _ = sock.write_all(resp_body).await;
                        let _ = sock.shutdown().await;
                    }
                    Profile::Always503 => {
                        // Drain request quickly.
                        let mut sink = BufReader::new(&mut sock);
                        let mut line = String::new();
                        while let Ok(n) = sink.read_line(&mut line).await {
                            if n == 0 || line == "\r\n" || line == "\n" {
                                break;
                            }
                            line.clear();
                        }
                        let body = b"{\"error\":\"upstream busy\"}";
                        let resp = format!(
                            "HTTP/1.1 503 Service Unavailable\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                            body.len()
                        );
                        let _ = sock.write_all(resp.as_bytes()).await;
                        let _ = sock.write_all(body).await;
                        let _ = sock.shutdown().await;
                    }
                    Profile::AlwaysHang => {
                        // Hold the connection open forever.
                        let mut buf = [0u8; 1];
                        let _ = sock.read(&mut buf).await;
                        std::future::pending::<()>().await;
                    }
                }
            }
        });
        addr
    }

    fn find_header_end(buf: &[u8]) -> Option<usize> {
        // Look for \r\n\r\n
        for i in 0..buf.len().saturating_sub(3) {
            if &buf[i..i + 4] == b"\r\n\r\n" {
                return Some(i + 4);
            }
        }
        None
    }

    fn parse_content_length(head: &[u8]) -> Option<usize> {
        let s = std::str::from_utf8(head).ok()?;
        for line in s.split("\r\n") {
            let mut parts = line.splitn(2, ':');
            let name = parts.next()?.trim();
            let value = parts.next()?.trim();
            if name.eq_ignore_ascii_case("content-length") {
                return value.parse().ok();
            }
        }
        None
    }

    fn make_executor(
        providers: Vec<LlmProvider>,
        primary: &str,
        fallbacks: &[&str],
    ) -> (Arc<LlmExecutor>, Arc<InMemoryEventSink>, Arc<Metrics>) {
        let mut policies = HashMap::new();
        policies.insert(
            "default-chat".into(),
            LlmPolicy {
                primary: primary.into(),
                fallbacks: fallbacks.iter().map(|s| s.to_string()).collect(),
                max_input_tokens: None,
                max_output_tokens: None,
                budget_usd_per_run: None,
                timeout_ms: Some(500),
                budget: None,
            },
        );
        let llm = LlmConfig {
            providers,
            policies,
            budgets: HashMap::new(),
        };
        let provider_reg = Arc::new(ProviderRegistry::from_config(&llm).unwrap());
        let policy_reg = Arc::new(PolicyRegistry::from_config(&llm, &provider_reg).unwrap());
        let events = Arc::new(InMemoryEventSink::new(64));
        let metrics = Metrics::shared();
        let exec = Arc::new(LlmExecutor::with_defaults(
            provider_reg,
            policy_reg,
            events.clone(),
            metrics.clone(),
        ));
        (exec, events, metrics)
    }

    fn provider(id: &str, addr: SocketAddr) -> LlmProvider {
        LlmProvider {
            id: id.into(),
            kind: "openai-compatible".into(),
            base_url: format!("http://{addr}"),
            api_key_env: None,
            default_model: Some("axon-sim".into()),
        }
    }

    #[tokio::test]
    async fn primary_success_short_circuits_chain() {
        let primary = spawn_mock(Profile::Ok200).await;
        let fallback_addr = spawn_mock(Profile::Always503).await; // would fail if hit
        let (exec, events, metrics) = make_executor(
            vec![provider("p1", primary), provider("p2", fallback_addr)],
            "p1",
            &["p2"],
        );
        let body = Bytes::from_static(br#"{"model":"axon-sim","messages":[]}"#);
        let resp = exec
            .execute_nonstreaming(
                "chat",
                "default-chat",
                body,
                None,
                &BudgetScopeValues::default(),
            )
            .await
            .expect("should succeed");
        assert_eq!(resp.provider_id, "p1");
        assert_eq!(resp.status, 200);
        assert!(std::str::from_utf8(&resp.body).unwrap().contains("hello"));
        // Usage event recorded.
        let evts = events.snapshot();
        assert!(evts
            .iter()
            .any(|e| e.event_type == GatewayEventType::ModelSelected));
        assert!(evts
            .iter()
            .any(|e| e.event_type == GatewayEventType::ModelUsageRecorded));
        // Metric: success on p1 only.
        let txt = metrics.render_text();
        assert!(txt.contains(
            "gateway_llm_provider_attempts_total{outcome=\"success\",provider=\"p1\",route=\"chat\"} 1"
        ));
        assert!(!txt.contains("provider=\"p2\""));
        assert!(txt.contains("kind=\"prompt\""));
        assert!(txt.contains("kind=\"completion\""));
    }

    #[tokio::test]
    async fn fallback_used_on_5xx_primary() {
        let primary = spawn_mock(Profile::Always503).await;
        let secondary = spawn_mock(Profile::Ok200).await;
        let (exec, events, metrics) = make_executor(
            vec![provider("p1", primary), provider("p2", secondary)],
            "p1",
            &["p2"],
        );
        let body = Bytes::from_static(br#"{"model":"axon-sim","messages":[]}"#);
        let resp = exec
            .execute_nonstreaming(
                "chat",
                "default-chat",
                body,
                None,
                &BudgetScopeValues::default(),
            )
            .await
            .expect("fallback should succeed");
        assert_eq!(resp.provider_id, "p2");
        assert_eq!(resp.status, 200);
        let txt = metrics.render_text();
        assert!(txt.contains(
            "gateway_llm_provider_attempts_total{outcome=\"upstream_error\",provider=\"p1\",route=\"chat\"} 1"
        ));
        assert!(txt.contains(
            "gateway_llm_provider_attempts_total{outcome=\"success\",provider=\"p2\",route=\"chat\"} 1"
        ));
        // ModelSelected emitted for both.
        let selected: Vec<_> = events
            .snapshot()
            .into_iter()
            .filter(|e| e.event_type == GatewayEventType::ModelSelected)
            .collect();
        assert_eq!(
            selected.len(),
            2,
            "ModelSelected fires for primary + fallback"
        );
    }

    #[tokio::test]
    async fn timeout_triggers_fallback() {
        let primary = spawn_mock(Profile::AlwaysHang).await;
        let secondary = spawn_mock(Profile::Ok200).await;
        let (exec, _events, metrics) = make_executor(
            vec![provider("p1", primary), provider("p2", secondary)],
            "p1",
            &["p2"],
        );
        let body = Bytes::from_static(br#"{"model":"axon-sim","messages":[]}"#);
        let resp = tokio::time::timeout(
            Duration::from_secs(5),
            exec.execute_nonstreaming(
                "chat",
                "default-chat",
                body,
                None,
                &BudgetScopeValues::default(),
            ),
        )
        .await
        .expect("test wallclock")
        .expect("fallback must succeed");
        assert_eq!(resp.provider_id, "p2");
        let txt = metrics.render_text();
        assert!(
            txt.contains("outcome=\"timeout\""),
            "expected timeout outcome in metrics:\n{txt}"
        );
    }

    #[tokio::test]
    async fn all_providers_failed_returns_error() {
        let a = spawn_mock(Profile::Always503).await;
        let b = spawn_mock(Profile::Always503).await;
        let (exec, _events, _m) =
            make_executor(vec![provider("p1", a), provider("p2", b)], "p1", &["p2"]);
        let body = Bytes::from_static(br#"{"model":"axon-sim","messages":[]}"#);
        let err = exec
            .execute_nonstreaming(
                "chat",
                "default-chat",
                body,
                None,
                &BudgetScopeValues::default(),
            )
            .await
            .expect_err("should fail");
        match err {
            ExecError::AllProvidersFailed { attempts, .. } => {
                assert_eq!(attempts.len(), 2);
                assert_eq!(attempts[0].provider_id, "p1");
                assert_eq!(attempts[1].provider_id, "p2");
                assert_eq!(attempts[0].outcome, llm_outcome::UPSTREAM_ERROR);
                assert_eq!(attempts[0].status, Some(503));
            }
            other => panic!("expected AllProvidersFailed, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn unknown_policy_errors_immediately() {
        let a = spawn_mock(Profile::Ok200).await;
        let (exec, _ev, _m) = make_executor(vec![provider("p1", a)], "p1", &[]);
        let body = Bytes::from_static(b"{}");
        let err = exec
            .execute_nonstreaming("chat", "ghost", body, None, &BudgetScopeValues::default())
            .await
            .expect_err("must fail");
        assert!(matches!(err, ExecError::UnknownPolicy(_)));
    }

    #[tokio::test]
    async fn anthropic_kind_is_rejected_in_phase_6() {
        // Build a registry containing an anthropic-compatible provider
        // and a policy referencing it, then dispatch — must error.
        let mut policies = HashMap::new();
        policies.insert(
            "default-chat".into(),
            LlmPolicy {
                primary: "anth".into(),
                fallbacks: vec![],
                max_input_tokens: None,
                max_output_tokens: None,
                budget_usd_per_run: None,
                timeout_ms: Some(500),
                budget: None,
            },
        );
        let llm = LlmConfig {
            providers: vec![LlmProvider {
                id: "anth".into(),
                kind: "anthropic-compatible".into(),
                base_url: "http://127.0.0.1:1".into(),
                api_key_env: None,
                default_model: None,
            }],
            policies,
            budgets: HashMap::new(),
        };
        let provider_reg = Arc::new(ProviderRegistry::from_config(&llm).unwrap());
        let policy_reg = Arc::new(PolicyRegistry::from_config(&llm, &provider_reg).unwrap());
        let events = Arc::new(InMemoryEventSink::new(8));
        let metrics = Metrics::shared();
        let exec = LlmExecutor::with_defaults(provider_reg, policy_reg, events, metrics);
        let err = exec
            .execute_nonstreaming(
                "chat",
                "default-chat",
                Bytes::from_static(b"{}"),
                None,
                &BudgetScopeValues::default(),
            )
            .await
            .expect_err("must reject anthropic kind in Phase 6");
        assert!(matches!(err, ExecError::UnsupportedProviderKind(_)));
    }

    #[tokio::test]
    async fn classify_event_publishes_request_id() {
        let primary = spawn_mock(Profile::Ok200).await;
        let (exec, events, _m) = make_executor(vec![provider("p1", primary)], "p1", &[]);
        let rid = Uuid::new_v4();
        let _ = exec
            .execute_nonstreaming(
                "chat",
                "default-chat",
                Bytes::from_static(b"{}"),
                Some(rid),
                &BudgetScopeValues::default(),
            )
            .await
            .unwrap();
        let evts = events.snapshot();
        assert!(evts.iter().any(|e| e.request_id == Some(rid)));
    }

    // Convenience to satisfy unused-import warnings if any.
    #[allow(dead_code)]
    fn _unused(_: &AtomicU32) {
        let _ = Ordering::SeqCst;
    }

    // -----------------------------------------------------------------
    // Phase 7 — budget + usage-sink wiring tests.
    // -----------------------------------------------------------------

    use ferrum_gateway_core::{
        BudgetConfig, BudgetScope, InMemoryUsageSink, NoopUsageSink, UsageEvent, UsageSink,
    };

    fn make_executor_with_budget(
        addrs: Vec<SocketAddr>,
        primary: &str,
        fallbacks: &[&str],
        budget_scope: BudgetScope,
        max_tokens: u64,
        max_input_per_call: u32,
        max_output_per_call: u32,
    ) -> (
        Arc<LlmExecutor>,
        Arc<InMemoryUsageSink>,
        Arc<BudgetTracker>,
        Arc<Metrics>,
    ) {
        let providers: Vec<LlmProvider> = addrs
            .into_iter()
            .enumerate()
            .map(|(i, addr)| LlmProvider {
                id: format!("p{}", i + 1),
                kind: "openai-compatible".into(),
                base_url: format!("http://{addr}"),
                api_key_env: None,
                default_model: Some("axon-sim".into()),
            })
            .collect();
        let mut policies = HashMap::new();
        policies.insert(
            "default-chat".into(),
            LlmPolicy {
                primary: primary.into(),
                fallbacks: fallbacks.iter().map(|s| s.to_string()).collect(),
                max_input_tokens: Some(max_input_per_call),
                max_output_tokens: Some(max_output_per_call),
                budget_usd_per_run: None,
                timeout_ms: Some(500),
                budget: Some("cap".into()),
            },
        );
        let mut budgets_cfg: HashMap<String, BudgetConfig> = HashMap::new();
        budgets_cfg.insert(
            "cap".into(),
            BudgetConfig {
                scope: budget_scope,
                max_total_tokens: max_tokens,
            },
        );
        let llm = LlmConfig {
            providers,
            policies,
            budgets: budgets_cfg,
        };
        let provider_reg = Arc::new(ProviderRegistry::from_config(&llm).unwrap());
        let policy_reg = Arc::new(PolicyRegistry::from_config(&llm, &provider_reg).unwrap());
        let events = Arc::new(InMemoryEventSink::new(64));
        let usage_sink = Arc::new(InMemoryUsageSink::new(64));
        let tracker = BudgetTracker::shared();
        let metrics = Metrics::shared();
        let exec = Arc::new(LlmExecutor::new(
            provider_reg,
            policy_reg,
            events,
            usage_sink.clone() as Arc<dyn UsageSink>,
            tracker.clone(),
            metrics.clone(),
        ));
        (exec, usage_sink, tracker, metrics)
    }

    #[tokio::test]
    async fn pre_call_gate_blocks_when_estimate_exceeds_budget() {
        // Budget cap = 10 tokens, but each call estimates 100 tokens
        // worst-case → first call denied.
        let primary = spawn_mock(Profile::Ok200).await;
        let (exec, usage_sink, _tracker, metrics) =
            make_executor_with_budget(vec![primary], "p1", &[], BudgetScope::Run, 10, 60, 40);
        let body = Bytes::from_static(br#"{"model":"axon-sim","messages":[]}"#);
        let scope = BudgetScopeValues {
            run_id: Some("run-1".into()),
            ..Default::default()
        };
        let err = exec
            .execute_nonstreaming("chat", "default-chat", body, None, &scope)
            .await
            .expect_err("should be denied");
        match err {
            ExecError::BudgetExceeded {
                policy,
                scope,
                limit,
                ..
            } => {
                assert_eq!(policy, "default-chat");
                assert_eq!(scope, BudgetScope::Run);
                assert_eq!(limit, 10);
            }
            other => panic!("expected BudgetExceeded, got {other:?}"),
        }
        // No usage event was published (call never went out).
        assert!(usage_sink.is_empty());
        let txt = metrics.render_text();
        assert!(
            txt.contains("decision=\"deny\""),
            "expected deny in metrics:\n{txt}"
        );
    }

    #[tokio::test]
    async fn post_call_records_actual_usage_and_publishes_event() {
        let primary = spawn_mock(Profile::Ok200).await;
        // Generous budget — single call admitted.
        let (exec, usage_sink, tracker, _metrics) =
            make_executor_with_budget(vec![primary], "p1", &[], BudgetScope::Run, 10_000, 10, 10);
        let body = Bytes::from_static(br#"{"model":"axon-sim","messages":[]}"#);
        let scope = BudgetScopeValues {
            api_key_id: Some("k1".into()),
            run_id: Some("run-1".into()),
            ..Default::default()
        };
        let resp = exec
            .execute_nonstreaming("chat", "default-chat", body, None, &scope)
            .await
            .expect("should succeed");
        assert_eq!(resp.status, 200);
        // Mock returns 7 prompt + 13 completion = 20 tokens.
        let snap = usage_sink.snapshot();
        assert_eq!(snap.len(), 1);
        let evt = &snap[0];
        assert_eq!(evt.api_key_id, "k1");
        assert_eq!(evt.run_id.as_deref(), Some("run-1"));
        assert_eq!(evt.input_tokens, 7);
        assert_eq!(evt.output_tokens, 13);
        // Tracker reflects the actual debit on the run-scope bucket.
        let policy = exec.policies.get("default-chat").unwrap();
        let spec = policy.budget.as_ref().unwrap();
        assert_eq!(tracker.committed(spec, "run-1"), 20);
    }

    #[tokio::test]
    async fn post_call_then_pre_call_blocks_subsequent_request() {
        let primary = spawn_mock(Profile::Ok200).await;
        // Budget = 25; each call estimates 20; second call would push to
        // committed(20)+estimate(20) = 40 > 25 → deny on second.
        let (exec, _usage_sink, _tracker, _metrics) =
            make_executor_with_budget(vec![primary], "p1", &[], BudgetScope::Run, 25, 10, 10);
        let body = Bytes::from_static(br#"{"model":"axon-sim","messages":[]}"#);
        let scope = BudgetScopeValues {
            run_id: Some("run-1".into()),
            ..Default::default()
        };
        let r1 = exec
            .execute_nonstreaming("chat", "default-chat", body.clone(), None, &scope)
            .await
            .expect("first call ok");
        assert_eq!(r1.status, 200);
        // Second call: committed=20 from the first; +20 estimate → 40 > 25.
        let err = exec
            .execute_nonstreaming("chat", "default-chat", body, None, &scope)
            .await
            .expect_err("second call should be denied");
        assert!(matches!(err, ExecError::BudgetExceeded { .. }));
    }

    #[tokio::test]
    async fn no_budget_means_no_pre_call_gate() {
        // Reuse the Phase 6 helper: no budget on the policy.
        let primary = spawn_mock(Profile::Ok200).await;
        let (exec, _events, _m) = make_executor(vec![provider("p1", primary)], "p1", &[]);
        let body = Bytes::from_static(br#"{"model":"axon-sim","messages":[]}"#);
        // Should succeed regardless of any scope_value.
        let resp = exec
            .execute_nonstreaming(
                "chat",
                "default-chat",
                body,
                None,
                &BudgetScopeValues::default(),
            )
            .await
            .expect("no-budget policy should not gate");
        assert_eq!(resp.status, 200);
    }

    #[tokio::test]
    async fn noop_usage_sink_still_works_for_unsetup_executor() {
        // Phase 6 default helper: NoopUsageSink, no budget. Smoke-test
        // that the post-call publish path is a no-op and the request
        // succeeds.
        let primary = spawn_mock(Profile::Ok200).await;
        let (exec, _events, _m) = make_executor(vec![provider("p1", primary)], "p1", &[]);
        let body = Bytes::from_static(br#"{"model":"axon-sim","messages":[]}"#);
        let _ = exec
            .execute_nonstreaming(
                "chat",
                "default-chat",
                body,
                None,
                &BudgetScopeValues::default(),
            )
            .await
            .unwrap();
        // The NoopUsageSink does not buffer; we just verify the
        // executor runs through publish_usage_event without panicking.
        let _: Arc<dyn UsageSink> = Arc::new(NoopUsageSink);
        let _ = UsageEvent::new("k", "m", 1, 1, "r");
    }
}
