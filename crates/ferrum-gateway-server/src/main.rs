//! `ferrum-gateway` binary. Thin wrapper around the library entry point.

use std::path::PathBuf;
use std::process::ExitCode;

use clap::Parser;
use ferrum_gateway_core::{Config, ConfigError, LogFormat};
use ferrum_gateway_server::{init_tracing, run};
use tracing::{error, info};

#[derive(Debug, Parser)]
#[command(
    name = "ferrum-gateway",
    version,
    about = "Rust control plane for HTTP, model, tool, and agent traffic."
)]
struct Cli {
    /// Path to the TOML configuration file.
    #[arg(short, long, value_name = "PATH")]
    config: PathBuf,

    /// Validate the config and exit without starting any listener.
    #[arg(long)]
    validate_only: bool,

    /// Override the log format from config (`pretty` or `json`).
    #[arg(long, value_name = "FORMAT")]
    log_format: Option<String>,
}

fn main() -> ExitCode {
    let cli = Cli::parse();

    let cfg = match Config::load_from_path(&cli.config) {
        Ok(c) => c,
        Err(e) => {
            print_config_error(&cli.config, &e);
            return ExitCode::from(1);
        }
    };

    let chosen_format = match cli
        .log_format
        .as_deref()
        .map(parse_log_format_arg)
        .transpose()
    {
        Ok(opt) => opt.unwrap_or_else(|| cfg.server.log_format.clone()),
        Err(err) => {
            eprintln!("--log-format: {err}");
            return ExitCode::from(2);
        }
    };
    init_tracing(&chosen_format);

    if cli.validate_only {
        info!(
            service = cfg.server.service_name.as_str(),
            "--validate-only set; exiting after successful validation"
        );
        return ExitCode::SUCCESS;
    }

    if let Err(e) = run(cfg) {
        error!(error = %e, "ferrum-gateway: boot failed");
        return ExitCode::from(1);
    }
    ExitCode::SUCCESS
}

fn parse_log_format_arg(s: &str) -> Result<LogFormat, String> {
    match s {
        "json" => Ok(LogFormat::Json),
        "pretty" => Ok(LogFormat::Pretty),
        other => Err(format!("expected \"json\" or \"pretty\", got {other:?}")),
    }
}

fn print_config_error(path: &std::path::Path, err: &ConfigError) {
    eprintln!(
        "ferrum-gateway: failed to load config {}: {err}",
        path.display()
    );
}
