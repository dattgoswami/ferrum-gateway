//! Process-wide gateway state: compiled router, per-route upstream
//! pools, auth index, rate limiter, metrics, resilience handles, and
//! (Phase 6) the optional LLM executor + event sink.
//!
//! Constructed once at startup from a validated [`Config`], then shared
//! by reference between the Pingora data plane and the axum admin plane.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

use ferrum_gateway_core::{
    AuthIndex, CircuitBreakerSet, Config, ConfigError, EventSink, InMemoryEventSink, Metrics,
    NoopUsageSink, RateLimitScope, RateLimiter, RetryPolicy, RouteKind, Router, UpstreamPool,
    UsageSink,
};
use ferrum_gateway_ferrum::{SpawnedTokengate, TokengateSink};
use ferrum_gateway_llm::{BudgetTracker, LlmExecutor, PolicyRegistry, ProviderRegistry};
use ferrum_gateway_mcp::{McpExecutor, McpPolicyEngine, McpRoute};
use tokio::task::JoinHandle;

/// Per-route, server-side runtime config built from `RouteConfig`. All
/// the small per-request decisions read from here so the Pingora glue
/// stays HashMap-light.
#[derive(Debug, Clone)]
pub struct RouteRuntime {
    pub kind: RouteKind,
    pub auth_required: bool,
    pub rate_limit: Option<RateLimitBinding>,
    pub body_limit_bytes: Option<u64>,
    /// When true, the route serves incremental responses (SSE / chunked /
    /// MCP streamable HTTP). Pingora forwards each chunk as it arrives;
    /// the gateway must not buffer the body or retry the request.
    pub streaming: bool,
    /// Wall-clock per-attempt timeout. Maps to Pingora's
    /// `connection_timeout`, `total_connection_timeout`, and
    /// `read_timeout`. `None` means "no override" (Pingora defaults).
    pub timeout: Option<Duration>,
    /// Compiled retry policy (idempotent set + max attempts). Always
    /// present; `RetryPolicy::default()` disables retries.
    pub retry: RetryPolicy,
    /// Per-(route, upstream) circuit breaker. `None` for routes that
    /// don't reference one in config.
    pub circuit_breaker: Option<Arc<CircuitBreakerSet>>,
    /// Phase 6 — `Some(policy_id)` for `kind = "llm"` routes.
    pub llm_policy: Option<String>,
    /// Phase 8 — `Some(upstream_url)` for `kind = "mcp"` routes.
    pub mcp_upstream: Option<String>,
}

#[derive(Debug, Clone)]
pub struct RateLimitBinding {
    pub policy_name: String,
    pub scope: RateLimitScope,
}

pub struct GatewayState {
    pub service_name: String,
    pub started_at: Instant,
    pub router: Router,
    /// One upstream pool per route id. Empty for `kind = "llm"` routes.
    pub pools: HashMap<String, UpstreamPool>,
    /// Per-route runtime config, keyed by route id.
    pub route_runtime: HashMap<String, RouteRuntime>,
    pub auth: Arc<AuthIndex>,
    pub rate_limiter: Arc<RateLimiter>,
    pub metrics: Arc<Metrics>,
    /// Phase 6 — generic event sink (in-memory ring buffer by default).
    pub events: Arc<dyn EventSink>,
    /// Phase 6 — typed handle to the in-memory ring buffer. Same
    /// underlying object as `events` (Arc-cloned), but kept typed so
    /// admin endpoints + tests can read snapshots without downcasting.
    pub events_buffer: Arc<InMemoryEventSink>,
    /// Phase 6 — `Some` when at least one LLM provider is configured.
    pub llm: Option<Arc<LlmExecutor>>,
    /// Phase 7 — typed usage sink. `NoopUsageSink` unless `[metering.tokengate]`
    /// is configured.
    pub usage_sink: Arc<dyn UsageSink>,
    /// Phase 7 — when the tokengate sink is wired we keep a typed
    /// handle so the proxy can consult `is_healthy()` in strict mode.
    pub tokengate: Option<Arc<TokengateSink>>,
    /// Phase 7 — strict-metering flag, mirrored from the tokengate
    /// config so the data plane doesn't have to look it up.
    pub metering_strict: bool,
    /// Phase 7 — in-process token budget tracker.
    pub budgets: Arc<BudgetTracker>,
    /// Phase 7 — JoinHandle for the tokengate worker. Held to keep the
    /// task alive across the gateway lifetime.
    pub _tokengate_worker: Option<JoinHandle<()>>,
    /// Phase 8 — `Some` when at least one `kind = "mcp"` route is
    /// configured. Owns the policy engine, path guard, and per-route
    /// upstream map.
    pub mcp: Option<Arc<McpExecutor>>,
}

impl GatewayState {
    /// Convenience: build a `GatewayState` without wiring any optional
    /// tokio-runtime-bound sinks. Tokengate stays disabled even if
    /// configured. Useful for tests that only exercise the synchronous
    /// path.
    pub fn from_config(cfg: &Config) -> Result<Self, ConfigError> {
        Self::from_config_with_runtime(cfg, None)
    }

    /// Build the gateway state, optionally spawning runtime-bound
    /// sinks (currently: the tokengate metering worker) onto the
    /// provided handle. The composition root passes the metering
    /// runtime's handle here; tests that don't care about metering can
    /// pass `None`.
    pub fn from_config_with_runtime(
        cfg: &Config,
        metering_handle: Option<&tokio::runtime::Handle>,
    ) -> Result<Self, ConfigError> {
        // Build a shared circuit breaker per named config entry. Routes
        // that reference the same name share state — this is fine
        // because a breaker is keyed internally by `(route_id,
        // upstream)`, not by config name.
        let mut shared_breakers: HashMap<String, Arc<CircuitBreakerSet>> = HashMap::new();
        for (name, c) in &cfg.circuit_breakers {
            shared_breakers.insert(
                name.clone(),
                Arc::new(CircuitBreakerSet::with_system_clock(c.clone())),
            );
        }

        let mut pools = HashMap::with_capacity(cfg.routes.len());
        let mut route_runtime = HashMap::with_capacity(cfg.routes.len());
        for r in &cfg.routes {
            let field = format!("routes[{}].upstreams", r.id);
            let pool = UpstreamPool::from_urls(&r.upstreams, &field)?;
            pools.insert(r.id.clone(), pool);

            let auth_required = matches!(r.auth.as_deref(), Some("api-key"));
            let rate_limit = r
                .rate_limit
                .as_ref()
                .and_then(|name| cfg.rate_limits.get(name).map(|c| (name, c)))
                .map(|(name, c)| RateLimitBinding {
                    policy_name: name.clone(),
                    scope: c.scope.clone(),
                });

            let timeout = r.timeout_ms.map(Duration::from_millis);
            let retry = RetryPolicy::from_config(&r.retries);
            let circuit_breaker = r
                .circuit_breaker
                .as_ref()
                .and_then(|name| shared_breakers.get(name).cloned());

            let mcp_upstream = if matches!(r.kind, RouteKind::Mcp) {
                r.upstreams.first().cloned()
            } else {
                None
            };

            route_runtime.insert(
                r.id.clone(),
                RouteRuntime {
                    kind: r.kind.clone(),
                    auth_required,
                    rate_limit,
                    body_limit_bytes: r.body_limit_bytes,
                    streaming: r.streaming,
                    timeout,
                    retry,
                    circuit_breaker,
                    llm_policy: r.llm_policy.clone(),
                    mcp_upstream,
                },
            );
        }
        let router = Router::from_config(&cfg.routes);
        let auth = Arc::new(AuthIndex::from_config(&cfg.auth));
        let rate_limiter = Arc::new(RateLimiter::with_system_clock(
            cfg.rate_limits.iter().map(|(k, v)| (k.clone(), v.clone())),
        ));
        let metrics = Metrics::shared();

        // Event sink — bounded in-memory ring buffer. Future phases
        // wrap additional transport sinks (tokengate HTTP, ferrum-memory)
        // around this default.
        let events_buffer: Arc<InMemoryEventSink> = Arc::new(InMemoryEventSink::new(
            cfg.events.in_memory_capacity as usize,
        ));
        let events: Arc<dyn EventSink> = events_buffer.clone();

        // Phase 7 — usage sink + budget tracker.
        let budgets = BudgetTracker::shared();
        let (usage_sink, tokengate, tokengate_worker, metering_strict): (
            Arc<dyn UsageSink>,
            Option<Arc<TokengateSink>>,
            Option<JoinHandle<()>>,
            bool,
        ) = match (cfg.metering.tokengate.as_ref(), metering_handle) {
            (Some(tg_cfg), Some(handle)) => {
                let api_key = tg_cfg
                    .api_key_env
                    .as_ref()
                    .and_then(|k| std::env::var(k).ok());
                let SpawnedTokengate { sink, worker } =
                    TokengateSink::spawn_on(handle, tg_cfg.clone(), api_key, metrics.clone());
                (
                    sink.clone() as Arc<dyn UsageSink>,
                    Some(sink),
                    Some(worker),
                    tg_cfg.required,
                )
            }
            _ => (
                Arc::new(NoopUsageSink) as Arc<dyn UsageSink>,
                None,
                None,
                false,
            ),
        };

        // Phase 8 — MCP executor. Built when at least one route is
        // `kind = "mcp"`. The global `[mcp.policy]` block compiles
        // into the engine + path guard; per-route upstream URLs come
        // from each route's `upstreams[0]`.
        let mcp = build_mcp_executor(cfg, &route_runtime, events.clone(), metrics.clone());

        // LLM executor — only built when at least one provider is
        // configured. A route with `kind = "llm"` and zero providers
        // would already have been rejected by `validate_llm_routes`,
        // but we still gate executor construction so the generic-only
        // path stays untouched when LLM is unused.
        let llm = if cfg.llm.providers.is_empty() {
            None
        } else {
            let provider_reg = Arc::new(ProviderRegistry::from_config(&cfg.llm)?);
            let policy_reg = Arc::new(PolicyRegistry::from_config(&cfg.llm, &provider_reg)?);
            Some(Arc::new(LlmExecutor::new(
                provider_reg,
                policy_reg,
                events.clone(),
                usage_sink.clone(),
                budgets.clone(),
                metrics.clone(),
            )))
        };

        Ok(Self {
            service_name: cfg.server.service_name.clone(),
            started_at: Instant::now(),
            router,
            pools,
            route_runtime,
            auth,
            rate_limiter,
            metrics,
            events,
            events_buffer,
            llm,
            usage_sink,
            tokengate,
            metering_strict,
            budgets,
            _tokengate_worker: tokengate_worker,
            mcp,
        })
    }

    pub fn pool(&self, route_id: &str) -> Option<&UpstreamPool> {
        self.pools.get(route_id)
    }

    pub fn runtime(&self, route_id: &str) -> Option<&RouteRuntime> {
        self.route_runtime.get(route_id)
    }
}

/// Default per-tool-call timeout when the route does not declare one.
/// Aligns with the LLM module's `DEFAULT_POLICY_TIMEOUT` so operators
/// see consistent defaults across both agent-native paths.
const DEFAULT_MCP_TIMEOUT: Duration = Duration::from_secs(30);

fn build_mcp_executor(
    cfg: &Config,
    route_runtime: &HashMap<String, RouteRuntime>,
    events: Arc<dyn EventSink>,
    metrics: Arc<Metrics>,
) -> Option<Arc<McpExecutor>> {
    let mut routes: HashMap<String, McpRoute> = HashMap::new();
    for (rid, rt) in route_runtime {
        if !matches!(rt.kind, RouteKind::Mcp) {
            continue;
        }
        let Some(upstream) = rt.mcp_upstream.clone() else {
            // Validator already requires `upstreams` on Mcp routes; if
            // we got here without one, it's a programmer error. Skip
            // the route so the executor doesn't half-initialize.
            continue;
        };
        let timeout = rt.timeout.unwrap_or(DEFAULT_MCP_TIMEOUT);
        routes.insert(
            rid.clone(),
            McpRoute {
                route_id: rid.clone(),
                upstream,
                timeout,
            },
        );
    }
    if routes.is_empty() {
        return None;
    }
    let engine = Arc::new(McpPolicyEngine::from_config(&cfg.mcp.policy));
    Some(Arc::new(McpExecutor::new(engine, routes, events, metrics)))
}
