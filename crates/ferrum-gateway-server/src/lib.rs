//! Ferrum Gateway server. Wires the validated [`Config`] into the
//! Pingora data plane and the axum admin plane.

pub mod admin;
pub mod proxy;
pub mod state;

use std::net::SocketAddr;
use std::sync::Arc;

use ferrum_gateway_core::{Config, ConfigError, LogFormat};
use thiserror::Error;
use tracing::info;
use tracing_subscriber::EnvFilter;

pub use crate::proxy::GatewayProxy;
pub use crate::state::GatewayState;

#[derive(Debug, Error)]
pub enum BootError {
    #[error(transparent)]
    Config(#[from] ConfigError),
    #[error("invalid bind address {field} = {value:?}: {source}")]
    Bind {
        field: &'static str,
        value: String,
        #[source]
        source: std::net::AddrParseError,
    },
    #[error("admin thread spawn failed: {0}")]
    Spawn(#[source] std::io::Error),
}

/// Initialize tracing once. Idempotent: subsequent calls are no-ops because
/// the global subscriber can only be set once per process.
pub fn init_tracing(format: &LogFormat) {
    let filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info"));
    let res = match format {
        LogFormat::Json => tracing_subscriber::fmt()
            .with_env_filter(filter)
            .with_target(false)
            .json()
            .flatten_event(true)
            .try_init(),
        LogFormat::Pretty => tracing_subscriber::fmt()
            .with_env_filter(filter)
            .with_target(false)
            .try_init(),
    };
    let _ = res;
}

/// Resolve and parse `server.bind` and `server.admin_bind` from a validated
/// config. Validation already proved these parse, so this only re-parses
/// for the actual SocketAddr values.
pub fn bind_addrs(cfg: &Config) -> Result<(SocketAddr, SocketAddr), BootError> {
    let bind: SocketAddr = cfg.server.bind.parse().map_err(|source| BootError::Bind {
        field: "server.bind",
        value: cfg.server.bind.clone(),
        source,
    })?;
    let admin: SocketAddr = cfg
        .server
        .admin_bind
        .parse()
        .map_err(|source| BootError::Bind {
            field: "server.admin_bind",
            value: cfg.server.admin_bind.clone(),
            source,
        })?;
    Ok((bind, admin))
}

/// Boot the full gateway: admin axum on `admin_bind`, Pingora proxy on
/// `bind`. This call blocks the calling thread inside Pingora's
/// `run_forever` and only returns if Pingora shuts down.
pub fn run(cfg: Config) -> Result<(), BootError> {
    let (bind, admin_bind) = bind_addrs(&cfg)?;

    // Phase 7 — spin up a small dedicated multi-thread tokio runtime
    // for runtime-bound sinks (currently the tokengate metering
    // worker). Lives for the gateway lifetime; the runtime is held by
    // a leaked Box to keep the spawned tasks alive without forcing
    // GatewayState to own it. Runs in its own OS thread, separate
    // from Pingora's runtime and the admin axum runtime.
    let metering_handle = match cfg.metering.tokengate.as_ref() {
        Some(_) => Some(spawn_metering_runtime()?),
        None => None,
    };

    let state = Arc::new(GatewayState::from_config_with_runtime(
        &cfg,
        metering_handle.as_ref(),
    )?);
    log_startup_summary(&cfg);

    let _admin = admin::spawn_admin(state.clone(), admin_bind).map_err(BootError::Spawn)?;

    let mut server = pingora_core::server::Server::new(None).expect("pingora server");
    server.bootstrap();
    let mut proxy =
        pingora_proxy::http_proxy_service(&server.configuration, GatewayProxy::new(state));
    proxy.add_tcp(&bind.to_string());
    server.add_service(proxy);

    info!(
        target: "ferrum_gateway::boot",
        bind = %bind,
        admin_bind = %admin_bind,
        "ferrum-gateway: starting data plane"
    );
    server.run_forever()
}

/// Build a multi-thread tokio runtime on a dedicated OS thread and
/// return its `Handle`. The runtime is intentionally leaked into a
/// `Box::leak` so spawned tasks survive the duration of the process.
fn spawn_metering_runtime() -> Result<tokio::runtime::Handle, BootError> {
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .thread_name("ferrum-metering")
        .enable_all()
        .build()
        .map_err(BootError::Spawn)?;
    let handle = rt.handle().clone();
    // Keep the runtime alive by leaking it; the gateway runs forever
    // and we want the tokengate worker tasks to outlive any explicit
    // drop point.
    let _ = Box::leak(Box::new(rt));
    Ok(handle)
}

fn log_startup_summary(cfg: &Config) {
    let route_kinds = cfg
        .routes
        .iter()
        .map(|r| format!("{}={:?}", r.id, r.kind))
        .collect::<Vec<_>>()
        .join(", ");
    let rate_limits: Vec<&String> = cfg.rate_limits.keys().collect();
    let llm_policies: Vec<&String> = cfg.llm.policies.keys().collect();

    info!(
        target: "ferrum_gateway::boot",
        service = cfg.server.service_name.as_str(),
        bind = cfg.server.bind.as_str(),
        admin_bind = cfg.server.admin_bind.as_str(),
        routes = cfg.routes.len(),
        rate_limits = ?rate_limits,
        llm_providers = cfg.llm.providers.len(),
        llm_policies = ?llm_policies,
        mcp_default_action = ?cfg.mcp.policy.default_action,
        "ferrum-gateway: configuration loaded"
    );

    if !route_kinds.is_empty() {
        info!(target: "ferrum_gateway::boot", routes = %route_kinds, "ferrum-gateway: routes");
    }
}
