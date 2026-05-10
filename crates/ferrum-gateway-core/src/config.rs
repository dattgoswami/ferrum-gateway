use std::collections::{HashMap, HashSet};
use std::fs;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};

use serde::Deserialize;

use crate::error::ConfigError;
use crate::resilience::CircuitBreakerConfig;
use crate::usage::BudgetConfig;

/// Top-level gateway configuration.
///
/// Phase 1 parses the entire shape — including LLM and MCP placeholders — but
/// only the generic-core fields are *enforced* at validation time. Provider/
/// policy references for `kind = "llm"` routes are validated so misconfigured
/// agent routes fail fast at boot rather than at first request.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    pub server: ServerConfig,

    #[serde(default)]
    pub routes: Vec<RouteConfig>,

    #[serde(default)]
    pub auth: AuthConfig,

    /// Named rate-limit policies, referenced by `route.rate_limit`.
    #[serde(default)]
    pub rate_limits: HashMap<String, RateLimitConfig>,

    /// Named circuit-breaker policies, referenced by
    /// `route.circuit_breaker`.
    #[serde(default)]
    pub circuit_breakers: HashMap<String, CircuitBreakerConfig>,

    #[serde(default)]
    pub llm: LlmConfig,

    #[serde(default)]
    pub mcp: McpConfig,

    #[serde(default)]
    pub events: EventsConfig,

    /// Phase 7 — optional metering transport configuration.
    #[serde(default)]
    pub metering: MeteringConfig,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ServerConfig {
    pub bind: String,
    pub admin_bind: String,

    #[serde(default = "default_service_name")]
    pub service_name: String,

    #[serde(default)]
    pub log_format: LogFormat,
}

fn default_service_name() -> String {
    "ferrum-gateway".to_string()
}

#[derive(Debug, Clone, Default, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum LogFormat {
    Json,
    #[default]
    Pretty,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RouteConfig {
    pub id: String,

    #[serde(rename = "match")]
    pub match_: RouteMatch,

    #[serde(default)]
    pub upstreams: Vec<String>,

    #[serde(default)]
    pub strip_prefix: Option<String>,

    #[serde(default)]
    pub timeout_ms: Option<u64>,

    #[serde(default)]
    pub body_limit_bytes: Option<u64>,

    /// Phase 1 vocabulary: `"none"` or `"api-key"`. Later phases introduce
    /// named auth groups.
    #[serde(default)]
    pub auth: Option<String>,

    /// Name of an entry under `[rate_limits.<name>]`.
    #[serde(default)]
    pub rate_limit: Option<String>,

    #[serde(default)]
    pub retries: RetryConfig,

    #[serde(default)]
    pub kind: RouteKind,

    /// Required when `kind = "llm"`. Refers to `[llm.policies.<name>]`.
    #[serde(default)]
    pub llm_policy: Option<String>,

    /// Optional reference to a per-route MCP policy block. Phase 8
    /// only consumes the global `[mcp.policy]` block, but the field is
    /// reserved here for forward compatibility so a future per-route
    /// override can land without a config schema break.
    #[serde(default)]
    pub mcp_policy: Option<String>,

    #[serde(default)]
    pub streaming: bool,

    /// Optional reference to `[circuit_breakers.<name>]`. When unset,
    /// the route has no per-(route, upstream) circuit breaker —
    /// failing peers are only paced by retry/timeout policy.
    #[serde(default)]
    pub circuit_breaker: Option<String>,
}

#[derive(Debug, Clone, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RouteMatch {
    #[serde(default)]
    pub host: Option<String>,
    #[serde(default)]
    pub path_prefix: Option<String>,
    #[serde(default)]
    pub methods: Vec<String>,
    #[serde(default)]
    pub headers: HashMap<String, String>,
}

#[derive(Debug, Clone, Default, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum RouteKind {
    #[default]
    Http,
    Llm,
    Mcp,
}

#[derive(Debug, Clone, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RetryConfig {
    #[serde(default)]
    pub max_attempts: u32,
    #[serde(default)]
    pub retry_on_status: Vec<u16>,
    #[serde(default)]
    pub retry_on_methods: Vec<String>,
}

#[derive(Debug, Clone, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AuthConfig {
    /// Map of human key id (e.g. `"demo"`) to literal API key value.
    /// Phase 1 stores raw values; Phase 3 will move to env-resolved secrets.
    #[serde(default)]
    pub api_keys: HashMap<String, String>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RateLimitConfig {
    pub requests_per_second: u32,
    #[serde(default)]
    pub burst: u32,
    #[serde(default)]
    pub scope: RateLimitScope,
}

#[derive(Debug, Clone, Default, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum RateLimitScope {
    #[default]
    ApiKey,
    Route,
    Tenant,
    Global,
}

#[derive(Debug, Clone, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LlmConfig {
    #[serde(default)]
    pub providers: Vec<LlmProvider>,
    #[serde(default)]
    pub policies: HashMap<String, LlmPolicy>,
    /// Phase 7 — named budget blocks. Policies opt in by name.
    #[serde(default)]
    pub budgets: HashMap<String, BudgetConfig>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LlmProvider {
    pub id: String,
    pub kind: String,
    pub base_url: String,
    #[serde(default)]
    pub api_key_env: Option<String>,
    #[serde(default)]
    pub default_model: Option<String>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LlmPolicy {
    pub primary: String,
    #[serde(default)]
    pub fallbacks: Vec<String>,
    #[serde(default)]
    pub max_input_tokens: Option<u32>,
    #[serde(default)]
    pub max_output_tokens: Option<u32>,
    #[serde(default)]
    pub budget_usd_per_run: Option<String>,
    #[serde(default)]
    pub timeout_ms: Option<u64>,
    /// Phase 7 — name of an entry in `[llm.budgets]`. When set, the
    /// gateway pre-checks `would_exceed` before each provider call and
    /// records actual usage afterwards.
    #[serde(default)]
    pub budget: Option<String>,
}

/// Phase 6 — generic event-sink configuration. The in-memory ring
/// buffer is the only sink wired in this phase; later phases extend
/// this block with optional transport sinks (tokengate, ferrum-memory).
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EventsConfig {
    #[serde(default = "default_in_memory_capacity")]
    pub in_memory_capacity: u32,
}

impl Default for EventsConfig {
    fn default() -> Self {
        Self {
            in_memory_capacity: default_in_memory_capacity(),
        }
    }
}

fn default_in_memory_capacity() -> u32 {
    1024
}

/// Phase 7 — metering transport configuration. Optional. When
/// `tokengate` is set, the server crate wires up a [`UsageSink`] backed
/// by `ferrum-gateway-ferrum::tokengate::TokengateSink`. With no
/// metering block configured the sink defaults to `NoopUsageSink` and
/// usage events stay in the in-memory ring buffer + structured logs.
///
/// [`UsageSink`]: crate::usage::UsageSink
#[derive(Debug, Clone, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MeteringConfig {
    #[serde(default)]
    pub tokengate: Option<TokengateMeteringConfig>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TokengateMeteringConfig {
    /// Base URL of the tokengate service. The sink POSTs to
    /// `{endpoint}/v1/events`.
    pub endpoint: String,
    /// Environment variable holding the bearer token. Resolved at
    /// startup; never inlined in config.
    #[serde(default)]
    pub api_key_env: Option<String>,
    /// In-process channel capacity. Bounded so a stuck downstream
    /// can't grow memory unbounded.
    #[serde(default = "default_tokengate_queue_capacity")]
    pub queue_capacity: u32,
    /// Maximum events per HTTP POST.
    #[serde(default = "default_tokengate_batch_size")]
    pub batch_size: u32,
    /// Worker flush interval in milliseconds. Smaller values trade
    /// latency for upstream load.
    #[serde(default = "default_tokengate_flush_interval_ms")]
    pub flush_interval_ms: u64,
    /// HTTP request timeout in milliseconds.
    #[serde(default = "default_tokengate_request_timeout_ms")]
    pub request_timeout_ms: u64,
    /// Strict mode. When `true`, an unavailable tokengate causes the
    /// LLM dispatch path to fail with `503 metering_required`. The
    /// default (false) is **lenient** — drop on backpressure, log on
    /// transport failure, and let the underlying request succeed.
    #[serde(default)]
    pub required: bool,
}

fn default_tokengate_queue_capacity() -> u32 {
    1024
}
fn default_tokengate_batch_size() -> u32 {
    32
}
fn default_tokengate_flush_interval_ms() -> u64 {
    1000
}
fn default_tokengate_request_timeout_ms() -> u64 {
    5_000
}

#[derive(Debug, Clone, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct McpConfig {
    #[serde(default)]
    pub policy: McpPolicy,
}

#[derive(Debug, Clone, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct McpPolicy {
    #[serde(default)]
    pub default_action: McpAction,
    #[serde(default)]
    pub allow_tools: Vec<String>,
    #[serde(default)]
    pub approval_required: Vec<String>,
    #[serde(default)]
    pub deny_tools: Vec<String>,
    #[serde(default)]
    pub protected_paths: Vec<String>,
}

#[derive(Debug, Clone, Default, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum McpAction {
    Allow,
    #[default]
    Deny,
    ApprovalRequired,
}

// --- Loading & validation ---------------------------------------------------

impl Config {
    /// Read a TOML file from `path`, deserialize, and run [`Self::validate`].
    pub fn load_from_path<P: AsRef<Path>>(path: P) -> Result<Self, ConfigError> {
        let path: PathBuf = path.as_ref().to_path_buf();
        let raw = fs::read_to_string(&path).map_err(|source| ConfigError::Io {
            path: path.clone(),
            source,
        })?;
        Self::from_toml_str(&raw)
    }

    /// Parse + validate a TOML string. Used by tests and `load_from_path`.
    pub fn from_toml_str(raw: &str) -> Result<Self, ConfigError> {
        let cfg: Config = toml::from_str(raw)?;
        cfg.validate()?;
        Ok(cfg)
    }

    /// Run all Phase 1 validation rules. Returns the first error encountered.
    /// Validation is intentionally fail-fast: better one clear error than a
    /// pile of secondary noise from a malformed file.
    pub fn validate(&self) -> Result<(), ConfigError> {
        validate_server(&self.server)?;
        validate_rate_limits(&self.rate_limits)?;
        validate_circuit_breakers(&self.circuit_breakers)?;
        validate_auth(&self.auth)?;
        validate_llm(&self.llm)?;
        validate_events(&self.events)?;
        validate_metering(&self.metering)?;
        validate_routes(self)?;
        Ok(())
    }
}

fn validate_metering(m: &MeteringConfig) -> Result<(), ConfigError> {
    let Some(t) = &m.tokengate else { return Ok(()) };
    validate_http_url("metering.tokengate.endpoint", &t.endpoint)?;
    if t.queue_capacity == 0 {
        return Err(ConfigError::InvalidValue {
            field: "metering.tokengate.queue_capacity".into(),
            value: "0".into(),
            reason: "must be > 0".into(),
        });
    }
    if t.queue_capacity > 65_536 {
        return Err(ConfigError::InvalidValue {
            field: "metering.tokengate.queue_capacity".into(),
            value: t.queue_capacity.to_string(),
            reason: "must be <= 65536".into(),
        });
    }
    if t.batch_size == 0 {
        return Err(ConfigError::InvalidValue {
            field: "metering.tokengate.batch_size".into(),
            value: "0".into(),
            reason: "must be > 0".into(),
        });
    }
    check_timeout(
        "metering.tokengate.request_timeout_ms",
        t.request_timeout_ms,
    )?;
    if t.flush_interval_ms == 0 {
        return Err(ConfigError::InvalidValue {
            field: "metering.tokengate.flush_interval_ms".into(),
            value: "0".into(),
            reason: "must be > 0".into(),
        });
    }
    Ok(())
}

fn validate_events(e: &EventsConfig) -> Result<(), ConfigError> {
    if e.in_memory_capacity == 0 {
        return Err(ConfigError::InvalidValue {
            field: "events.in_memory_capacity".into(),
            value: "0".into(),
            reason: "must be > 0".into(),
        });
    }
    if e.in_memory_capacity > 65_536 {
        return Err(ConfigError::InvalidValue {
            field: "events.in_memory_capacity".into(),
            value: e.in_memory_capacity.to_string(),
            reason: "must be <= 65536".into(),
        });
    }
    Ok(())
}

fn validate_circuit_breakers(
    map: &HashMap<String, CircuitBreakerConfig>,
) -> Result<(), ConfigError> {
    for (name, c) in map {
        c.validate(&format!("circuit_breakers.{name}"))?;
    }
    Ok(())
}

fn validate_server(s: &ServerConfig) -> Result<(), ConfigError> {
    parse_socket_addr("server.bind", &s.bind)?;
    parse_socket_addr("server.admin_bind", &s.admin_bind)?;
    if s.service_name.trim().is_empty() {
        return Err(ConfigError::InvalidValue {
            field: "server.service_name".into(),
            value: s.service_name.clone(),
            reason: "must not be empty".into(),
        });
    }
    Ok(())
}

fn parse_socket_addr(field: &str, value: &str) -> Result<SocketAddr, ConfigError> {
    value
        .parse::<SocketAddr>()
        .map_err(|source| ConfigError::InvalidSocketAddr {
            field: field.into(),
            value: value.into(),
            source,
        })
}

fn validate_rate_limits(map: &HashMap<String, RateLimitConfig>) -> Result<(), ConfigError> {
    for (name, rl) in map {
        let field = |suffix: &str| format!("rate_limits.{name}.{suffix}");
        if rl.requests_per_second == 0 {
            return Err(ConfigError::InvalidValue {
                field: field("requests_per_second"),
                value: rl.requests_per_second.to_string(),
                reason: "must be > 0".into(),
            });
        }
        if rl.burst != 0 && rl.burst < rl.requests_per_second {
            return Err(ConfigError::InvalidValue {
                field: field("burst"),
                value: rl.burst.to_string(),
                reason: "must be 0 or >= requests_per_second".into(),
            });
        }
    }
    Ok(())
}

fn validate_auth(a: &AuthConfig) -> Result<(), ConfigError> {
    for (id, key) in &a.api_keys {
        if id.trim().is_empty() {
            return Err(ConfigError::InvalidValue {
                field: "auth.api_keys".into(),
                value: id.clone(),
                reason: "api key id must not be empty".into(),
            });
        }
        if key.trim().is_empty() {
            return Err(ConfigError::InvalidValue {
                field: format!("auth.api_keys.{id}"),
                value: "<redacted>".into(),
                reason: "api key value must not be empty".into(),
            });
        }
    }
    Ok(())
}

fn validate_llm(llm: &LlmConfig) -> Result<(), ConfigError> {
    let mut seen_provider: HashSet<&str> = HashSet::new();
    for (idx, p) in llm.providers.iter().enumerate() {
        let prefix = format!("llm.providers[{idx}]");
        if p.id.trim().is_empty() {
            return Err(ConfigError::InvalidValue {
                field: format!("{prefix}.id"),
                value: p.id.clone(),
                reason: "must not be empty".into(),
            });
        }
        if !seen_provider.insert(p.id.as_str()) {
            return Err(ConfigError::DuplicateId {
                kind: "llm provider",
                id: p.id.clone(),
            });
        }
        validate_http_url(&format!("{prefix}.base_url"), &p.base_url)?;
        if p.kind.trim().is_empty() {
            return Err(ConfigError::InvalidValue {
                field: format!("{prefix}.kind"),
                value: p.kind.clone(),
                reason: "must not be empty".into(),
            });
        }
    }

    for (name, b) in &llm.budgets {
        b.validate(&format!("llm.budgets.{name}"))?;
    }

    for (name, pol) in &llm.policies {
        let prefix = format!("llm.policies.{name}");
        if !seen_provider.contains(pol.primary.as_str()) {
            return Err(ConfigError::UnknownReference {
                from: format!("{prefix}.primary"),
                target_kind: "llm provider",
                target: pol.primary.clone(),
            });
        }
        for (i, fb) in pol.fallbacks.iter().enumerate() {
            if !seen_provider.contains(fb.as_str()) {
                return Err(ConfigError::UnknownReference {
                    from: format!("{prefix}.fallbacks[{i}]"),
                    target_kind: "llm provider",
                    target: fb.clone(),
                });
            }
        }
        if let Some(ms) = pol.timeout_ms {
            check_timeout(&format!("{prefix}.timeout_ms"), ms)?;
        }
        if let Some(b) = &pol.budget {
            if !llm.budgets.contains_key(b) {
                return Err(ConfigError::UnknownReference {
                    from: format!("{prefix}.budget"),
                    target_kind: "llm budget",
                    target: b.clone(),
                });
            }
        }
    }
    Ok(())
}

fn validate_routes(cfg: &Config) -> Result<(), ConfigError> {
    let mut seen_id: HashSet<&str> = HashSet::new();

    for (idx, route) in cfg.routes.iter().enumerate() {
        let prefix = format!("routes[{idx}]");

        if route.id.trim().is_empty() {
            return Err(ConfigError::InvalidValue {
                field: format!("{prefix}.id"),
                value: route.id.clone(),
                reason: "must not be empty".into(),
            });
        }
        if !seen_id.insert(route.id.as_str()) {
            return Err(ConfigError::DuplicateId {
                kind: "route",
                id: route.id.clone(),
            });
        }

        validate_route_match(&format!("{prefix}.match"), &route.match_)?;

        match route.kind {
            RouteKind::Http => {
                if route.upstreams.is_empty() {
                    return Err(ConfigError::MissingField {
                        field: format!("{prefix}.upstreams"),
                    });
                }
            }
            RouteKind::Llm => {
                let policy =
                    route
                        .llm_policy
                        .as_deref()
                        .ok_or_else(|| ConfigError::MissingField {
                            field: format!("{prefix}.llm_policy"),
                        })?;
                if !cfg.llm.policies.contains_key(policy) {
                    return Err(ConfigError::UnknownReference {
                        from: format!("{prefix}.llm_policy"),
                        target_kind: "llm policy",
                        target: policy.to_string(),
                    });
                }
            }
            RouteKind::Mcp => {
                if route.upstreams.is_empty() {
                    return Err(ConfigError::MissingField {
                        field: format!("{prefix}.upstreams"),
                    });
                }
                if route.upstreams.len() > 1 {
                    return Err(ConfigError::InvalidValue {
                        field: format!("{prefix}.upstreams"),
                        value: route.upstreams.len().to_string(),
                        reason: "MCP routes accept exactly one upstream base URL".into(),
                    });
                }
            }
        }

        for (i, u) in route.upstreams.iter().enumerate() {
            validate_http_url(&format!("{prefix}.upstreams[{i}]"), u)?;
        }

        if let Some(rl) = &route.rate_limit {
            if !cfg.rate_limits.contains_key(rl) {
                return Err(ConfigError::UnknownReference {
                    from: format!("{prefix}.rate_limit"),
                    target_kind: "rate limit",
                    target: rl.clone(),
                });
            }
        }

        if let Some(cb) = &route.circuit_breaker {
            if !cfg.circuit_breakers.contains_key(cb) {
                return Err(ConfigError::UnknownReference {
                    from: format!("{prefix}.circuit_breaker"),
                    target_kind: "circuit breaker",
                    target: cb.clone(),
                });
            }
        }

        if let Some(auth) = &route.auth {
            if auth != "none" && auth != "api-key" {
                return Err(ConfigError::InvalidValue {
                    field: format!("{prefix}.auth"),
                    value: auth.clone(),
                    reason: "expected \"none\" or \"api-key\" (Phase 1 vocabulary)".into(),
                });
            }
            if auth == "api-key" && cfg.auth.api_keys.is_empty() {
                return Err(ConfigError::InvalidValue {
                    field: format!("{prefix}.auth"),
                    value: "api-key".into(),
                    reason: "route requires api-key auth but [auth.api_keys] is empty".into(),
                });
            }
        }

        if route.retries.max_attempts > 8 {
            return Err(ConfigError::InvalidValue {
                field: format!("{prefix}.retries.max_attempts"),
                value: route.retries.max_attempts.to_string(),
                reason: "must be <= 8".into(),
            });
        }
        for (i, status) in route.retries.retry_on_status.iter().enumerate() {
            if !(100..=599).contains(status) {
                return Err(ConfigError::InvalidValue {
                    field: format!("{prefix}.retries.retry_on_status[{i}]"),
                    value: status.to_string(),
                    reason: "must be a valid HTTP status (100..=599)".into(),
                });
            }
        }
        for (i, m) in route.retries.retry_on_methods.iter().enumerate() {
            validate_method(&format!("{prefix}.retries.retry_on_methods[{i}]"), m)?;
        }

        if let Some(b) = route.body_limit_bytes {
            if b == 0 {
                return Err(ConfigError::InvalidValue {
                    field: format!("{prefix}.body_limit_bytes"),
                    value: "0".into(),
                    reason: "must be > 0".into(),
                });
            }
        }
        if let Some(t) = route.timeout_ms {
            check_timeout(&format!("{prefix}.timeout_ms"), t)?;
        }
    }

    Ok(())
}

fn validate_route_match(prefix: &str, m: &RouteMatch) -> Result<(), ConfigError> {
    let any = m.host.is_some()
        || m.path_prefix.is_some()
        || !m.methods.is_empty()
        || !m.headers.is_empty();
    if !any {
        return Err(ConfigError::InvalidValue {
            field: prefix.to_string(),
            value: "{}".into(),
            reason: "at least one of host, path_prefix, methods, headers must be set".into(),
        });
    }
    if let Some(p) = &m.path_prefix {
        if !p.starts_with('/') {
            return Err(ConfigError::InvalidValue {
                field: format!("{prefix}.path_prefix"),
                value: p.clone(),
                reason: "must start with '/'".into(),
            });
        }
    }
    for (i, method) in m.methods.iter().enumerate() {
        validate_method(&format!("{prefix}.methods[{i}]"), method)?;
    }
    Ok(())
}

fn validate_method(field: &str, method: &str) -> Result<(), ConfigError> {
    if method.is_empty() || !method.chars().all(|c| c.is_ascii_uppercase()) {
        return Err(ConfigError::InvalidValue {
            field: field.into(),
            value: method.into(),
            reason: "expected uppercase ASCII HTTP method (e.g. GET, POST)".into(),
        });
    }
    Ok(())
}

fn validate_http_url(field: &str, value: &str) -> Result<(), ConfigError> {
    let url = url::Url::parse(value).map_err(|source| ConfigError::InvalidUrl {
        field: field.into(),
        value: value.into(),
        source,
    })?;
    let scheme = url.scheme();
    if scheme != "http" && scheme != "https" {
        return Err(ConfigError::InvalidValue {
            field: field.into(),
            value: value.into(),
            reason: format!("scheme must be http or https, got {scheme:?}"),
        });
    }
    Ok(())
}

fn check_timeout(field: &str, ms: u64) -> Result<(), ConfigError> {
    if ms == 0 {
        return Err(ConfigError::InvalidValue {
            field: field.into(),
            value: "0".into(),
            reason: "must be > 0".into(),
        });
    }
    if ms > 600_000 {
        return Err(ConfigError::InvalidValue {
            field: field.into(),
            value: ms.to_string(),
            reason: "must be <= 600000 (10 minutes)".into(),
        });
    }
    Ok(())
}

// --- Tests ------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;

    const MINIMAL: &str = r#"
[server]
bind = "0.0.0.0:8080"
admin_bind = "127.0.0.1:8081"

[[routes]]
id = "api-users"
match.path_prefix = "/api/users"
upstreams = ["http://127.0.0.1:9101"]
"#;

    #[test]
    fn parse_minimal_config_ok() {
        let cfg = Config::from_toml_str(MINIMAL).expect("minimal config should parse");
        assert_eq!(cfg.server.bind, "0.0.0.0:8080");
        assert_eq!(cfg.routes.len(), 1);
        assert_eq!(cfg.routes[0].id, "api-users");
        assert_eq!(cfg.routes[0].kind, RouteKind::Http);
        assert_eq!(cfg.server.service_name, "ferrum-gateway");
    }

    #[test]
    fn parse_full_example_ok() {
        let raw = include_str!("../../../config/gateway.example.toml");
        let cfg = Config::from_toml_str(raw).expect("example config must remain valid");
        assert!(cfg.routes.iter().any(|r| r.id == "api-users"));
    }

    #[test]
    fn reject_duplicate_route_id() {
        let raw = r#"
[server]
bind = "0.0.0.0:8080"
admin_bind = "127.0.0.1:8081"

[[routes]]
id = "dup"
match.path_prefix = "/a"
upstreams = ["http://127.0.0.1:9001"]

[[routes]]
id = "dup"
match.path_prefix = "/b"
upstreams = ["http://127.0.0.1:9002"]
"#;
        let err = Config::from_toml_str(raw).unwrap_err();
        assert!(matches!(
            err,
            ConfigError::DuplicateId { kind: "route", .. }
        ));
        assert!(err.to_string().contains("dup"));
    }

    #[test]
    fn reject_invalid_bind_addr() {
        let raw = r#"
[server]
bind = "not-an-addr"
admin_bind = "127.0.0.1:8081"
"#;
        let err = Config::from_toml_str(raw).unwrap_err();
        assert!(
            matches!(err, ConfigError::InvalidSocketAddr { ref field, .. } if field == "server.bind")
        );
    }

    #[test]
    fn reject_unknown_rate_limit_reference() {
        let raw = r#"
[server]
bind = "0.0.0.0:8080"
admin_bind = "127.0.0.1:8081"

[[routes]]
id = "r"
match.path_prefix = "/x"
upstreams = ["http://127.0.0.1:9001"]
rate_limit = "missing"
"#;
        let err = Config::from_toml_str(raw).unwrap_err();
        match err {
            ConfigError::UnknownReference {
                target_kind,
                target,
                ..
            } => {
                assert_eq!(target_kind, "rate limit");
                assert_eq!(target, "missing");
            }
            other => panic!("expected UnknownReference, got {other:?}"),
        }
    }

    #[test]
    fn reject_llm_route_missing_policy() {
        let raw = r#"
[server]
bind = "0.0.0.0:8080"
admin_bind = "127.0.0.1:8081"

[[routes]]
id = "chat"
kind = "llm"
match.path_prefix = "/v1/chat/completions"
"#;
        let err = Config::from_toml_str(raw).unwrap_err();
        assert!(
            matches!(err, ConfigError::MissingField { ref field } if field.ends_with(".llm_policy"))
        );
    }

    #[test]
    fn reject_llm_policy_unknown_provider() {
        let raw = r#"
[server]
bind = "0.0.0.0:8080"
admin_bind = "127.0.0.1:8081"

[llm.policies.default-chat]
primary = "ghost-provider"
"#;
        let err = Config::from_toml_str(raw).unwrap_err();
        match err {
            ConfigError::UnknownReference {
                target_kind,
                target,
                ..
            } => {
                assert_eq!(target_kind, "llm provider");
                assert_eq!(target, "ghost-provider");
            }
            other => panic!("expected UnknownReference, got {other:?}"),
        }
    }

    #[test]
    fn reject_invalid_upstream_url() {
        let raw = r#"
[server]
bind = "0.0.0.0:8080"
admin_bind = "127.0.0.1:8081"

[[routes]]
id = "r"
match.path_prefix = "/x"
upstreams = ["ftp://example.invalid"]
"#;
        let err = Config::from_toml_str(raw).unwrap_err();
        // url::Url::parse accepts ftp, but our validator rejects non-http(s).
        assert!(
            matches!(err, ConfigError::InvalidValue { ref field, .. } if field.contains("upstreams[0]"))
        );
    }

    #[test]
    fn reject_route_match_empty() {
        let raw = r#"
[server]
bind = "0.0.0.0:8080"
admin_bind = "127.0.0.1:8081"

[[routes]]
id = "r"
match = {}
upstreams = ["http://127.0.0.1:9001"]
"#;
        let err = Config::from_toml_str(raw).unwrap_err();
        assert!(
            matches!(err, ConfigError::InvalidValue { ref field, .. } if field.ends_with(".match"))
        );
    }

    #[test]
    fn reject_unknown_top_level_field() {
        let raw = r#"
oops = true

[server]
bind = "0.0.0.0:8080"
admin_bind = "127.0.0.1:8081"
"#;
        let err = Config::from_toml_str(raw).unwrap_err();
        assert!(matches!(err, ConfigError::TomlParse(_)));
        assert!(err.to_string().contains("oops"));
    }

    #[test]
    fn reject_path_prefix_without_leading_slash() {
        let raw = r#"
[server]
bind = "0.0.0.0:8080"
admin_bind = "127.0.0.1:8081"

[[routes]]
id = "r"
match.path_prefix = "api/users"
upstreams = ["http://127.0.0.1:9001"]
"#;
        let err = Config::from_toml_str(raw).unwrap_err();
        assert!(
            matches!(err, ConfigError::InvalidValue { ref field, .. } if field.ends_with(".path_prefix"))
        );
    }

    #[test]
    fn reject_api_key_route_without_keys() {
        let raw = r#"
[server]
bind = "0.0.0.0:8080"
admin_bind = "127.0.0.1:8081"

[[routes]]
id = "r"
match.path_prefix = "/x"
upstreams = ["http://127.0.0.1:9001"]
auth = "api-key"
"#;
        let err = Config::from_toml_str(raw).unwrap_err();
        match err {
            ConfigError::InvalidValue { field, reason, .. } => {
                assert!(field.ends_with(".auth"), "field={field}");
                assert!(reason.contains("[auth.api_keys] is empty"));
            }
            other => panic!("expected InvalidValue, got {other:?}"),
        }
    }

    #[test]
    fn parse_circuit_breaker_config_ok() {
        let raw = r#"
[server]
bind = "0.0.0.0:8080"
admin_bind = "127.0.0.1:8081"

[circuit_breakers.default]
failure_threshold = 5
success_threshold = 1
open_window_ms = 30000

[[routes]]
id = "r"
match.path_prefix = "/x"
upstreams = ["http://127.0.0.1:9001"]
circuit_breaker = "default"
"#;
        let cfg = Config::from_toml_str(raw).expect("config should parse");
        assert!(cfg.circuit_breakers.contains_key("default"));
        assert_eq!(cfg.routes[0].circuit_breaker.as_deref(), Some("default"));
    }

    #[test]
    fn reject_unknown_circuit_breaker_reference() {
        let raw = r#"
[server]
bind = "0.0.0.0:8080"
admin_bind = "127.0.0.1:8081"

[[routes]]
id = "r"
match.path_prefix = "/x"
upstreams = ["http://127.0.0.1:9001"]
circuit_breaker = "ghost"
"#;
        let err = Config::from_toml_str(raw).unwrap_err();
        match err {
            ConfigError::UnknownReference {
                target_kind,
                target,
                ..
            } => {
                assert_eq!(target_kind, "circuit breaker");
                assert_eq!(target, "ghost");
            }
            other => panic!("expected UnknownReference, got {other:?}"),
        }
    }

    #[test]
    fn reject_zero_circuit_breaker_threshold() {
        let raw = r#"
[server]
bind = "0.0.0.0:8080"
admin_bind = "127.0.0.1:8081"

[circuit_breakers.broken]
failure_threshold = 0
open_window_ms = 1000
"#;
        let err = Config::from_toml_str(raw).unwrap_err();
        assert!(matches!(
            err,
            ConfigError::InvalidValue { ref field, .. }
                if field.ends_with("failure_threshold")
        ));
    }

    #[test]
    fn parse_events_config_default() {
        let cfg = Config::from_toml_str(MINIMAL).expect("default events block must parse");
        assert_eq!(cfg.events.in_memory_capacity, 1024);
    }

    #[test]
    fn parse_events_config_explicit() {
        let raw = r#"
[server]
bind = "0.0.0.0:8080"
admin_bind = "127.0.0.1:8081"

[events]
in_memory_capacity = 64

[[routes]]
id = "r"
match.path_prefix = "/x"
upstreams = ["http://127.0.0.1:9001"]
"#;
        let cfg = Config::from_toml_str(raw).expect("explicit events config must parse");
        assert_eq!(cfg.events.in_memory_capacity, 64);
    }

    #[test]
    fn reject_events_zero_capacity() {
        let raw = r#"
[server]
bind = "0.0.0.0:8080"
admin_bind = "127.0.0.1:8081"

[events]
in_memory_capacity = 0
"#;
        let err = Config::from_toml_str(raw).unwrap_err();
        assert!(matches!(err, ConfigError::InvalidValue { ref field, .. }
                if field == "events.in_memory_capacity"));
    }

    #[test]
    fn reject_events_capacity_over_limit() {
        let raw = r#"
[server]
bind = "0.0.0.0:8080"
admin_bind = "127.0.0.1:8081"

[events]
in_memory_capacity = 100000
"#;
        let err = Config::from_toml_str(raw).unwrap_err();
        assert!(
            matches!(err, ConfigError::InvalidValue { ref field, reason, .. }
                if field == "events.in_memory_capacity" && reason.contains("65536"))
        );
    }

    #[test]
    fn parse_llm_budget_block_ok() {
        let raw = r#"
[server]
bind = "0.0.0.0:8080"
admin_bind = "127.0.0.1:8081"

[[llm.providers]]
id = "p1"
kind = "openai-compatible"
base_url = "http://127.0.0.1:9201"

[llm.budgets.run-cap]
scope = "run"
max_total_tokens = 100000

[llm.policies.default-chat]
primary = "p1"
budget = "run-cap"
"#;
        let cfg = Config::from_toml_str(raw).expect("budgets must parse");
        assert!(cfg.llm.budgets.contains_key("run-cap"));
        assert_eq!(
            cfg.llm.policies["default-chat"].budget.as_deref(),
            Some("run-cap")
        );
    }

    #[test]
    fn reject_unknown_budget_reference() {
        let raw = r#"
[server]
bind = "0.0.0.0:8080"
admin_bind = "127.0.0.1:8081"

[[llm.providers]]
id = "p1"
kind = "openai-compatible"
base_url = "http://127.0.0.1:9201"

[llm.policies.default-chat]
primary = "p1"
budget = "ghost"
"#;
        let err = Config::from_toml_str(raw).unwrap_err();
        match err {
            ConfigError::UnknownReference {
                target_kind,
                target,
                ..
            } => {
                assert_eq!(target_kind, "llm budget");
                assert_eq!(target, "ghost");
            }
            other => panic!("expected UnknownReference, got {other:?}"),
        }
    }

    #[test]
    fn reject_zero_budget_total() {
        let raw = r#"
[server]
bind = "0.0.0.0:8080"
admin_bind = "127.0.0.1:8081"

[llm.budgets.broken]
scope = "run"
max_total_tokens = 0
"#;
        let err = Config::from_toml_str(raw).unwrap_err();
        match err {
            ConfigError::InvalidValue { field, .. } => {
                assert!(field.ends_with("max_total_tokens"))
            }
            other => panic!("expected InvalidValue, got {other:?}"),
        }
    }

    #[test]
    fn parse_metering_tokengate_ok() {
        let raw = r#"
[server]
bind = "0.0.0.0:8080"
admin_bind = "127.0.0.1:8081"

[metering.tokengate]
endpoint = "http://127.0.0.1:9300"
api_key_env = "TOKENGATE_API_KEY"
queue_capacity = 64
batch_size = 8
flush_interval_ms = 250
request_timeout_ms = 2000
required = false
"#;
        let cfg = Config::from_toml_str(raw).expect("metering must parse");
        let tg = cfg.metering.tokengate.unwrap();
        assert_eq!(tg.endpoint, "http://127.0.0.1:9300");
        assert_eq!(tg.queue_capacity, 64);
        assert_eq!(tg.batch_size, 8);
        assert!(!tg.required);
    }

    #[test]
    fn reject_metering_invalid_endpoint() {
        let raw = r#"
[server]
bind = "0.0.0.0:8080"
admin_bind = "127.0.0.1:8081"

[metering.tokengate]
endpoint = "ftp://nope"
"#;
        let err = Config::from_toml_str(raw).unwrap_err();
        assert!(
            matches!(err, ConfigError::InvalidValue { ref field, .. } if field.contains("metering.tokengate.endpoint"))
        );
    }

    #[test]
    fn reject_metering_zero_queue_capacity() {
        let raw = r#"
[server]
bind = "0.0.0.0:8080"
admin_bind = "127.0.0.1:8081"

[metering.tokengate]
endpoint = "http://127.0.0.1:9300"
queue_capacity = 0
"#;
        let err = Config::from_toml_str(raw).unwrap_err();
        assert!(
            matches!(err, ConfigError::InvalidValue { ref field, .. } if field.ends_with("queue_capacity"))
        );
    }

    #[test]
    fn mcp_route_requires_upstream() {
        let raw = r#"
[server]
bind = "0.0.0.0:8080"
admin_bind = "127.0.0.1:8081"

[[routes]]
id = "mcp-tools"
kind = "mcp"
match.path_prefix = "/mcp"
"#;
        let err = Config::from_toml_str(raw).unwrap_err();
        assert!(
            matches!(err, ConfigError::MissingField { ref field } if field.ends_with(".upstreams")),
            "expected MissingField for upstreams, got {err:?}"
        );
    }

    #[test]
    fn mcp_route_with_upstream_ok() {
        let raw = r#"
[server]
bind = "0.0.0.0:8080"
admin_bind = "127.0.0.1:8081"

[[routes]]
id = "mcp-tools"
kind = "mcp"
match.path_prefix = "/mcp"
match.methods = ["POST"]
upstreams = ["http://127.0.0.1:9400"]
body_limit_bytes = 1048576

[mcp.policy]
default_action = "deny"
allow_tools = ["coding/read_file"]
"#;
        let cfg = Config::from_toml_str(raw).expect("MCP route with upstream must validate");
        assert_eq!(cfg.routes.len(), 1);
        assert_eq!(cfg.routes[0].kind, RouteKind::Mcp);
        assert_eq!(
            cfg.routes[0].upstreams,
            vec!["http://127.0.0.1:9400".to_string()]
        );
    }

    #[test]
    fn mcp_route_rejects_multiple_upstreams() {
        let raw = r#"
[server]
bind = "0.0.0.0:8080"
admin_bind = "127.0.0.1:8081"

[[routes]]
id = "mcp-tools"
kind = "mcp"
match.path_prefix = "/mcp"
upstreams = ["http://127.0.0.1:9400", "http://127.0.0.1:9401"]
"#;
        let err = Config::from_toml_str(raw).unwrap_err();
        assert!(
            matches!(err, ConfigError::InvalidValue { ref field, .. } if field.ends_with(".upstreams")),
            "expected InvalidValue on too-many upstreams, got {err:?}"
        );
    }

    #[test]
    fn reject_rate_limit_zero_rps() {
        let raw = r#"
[server]
bind = "0.0.0.0:8080"
admin_bind = "127.0.0.1:8081"

[rate_limits.standard]
requests_per_second = 0
"#;
        let err = Config::from_toml_str(raw).unwrap_err();
        assert!(
            matches!(err, ConfigError::InvalidValue { ref field, .. } if field.contains("requests_per_second"))
        );
    }
}
