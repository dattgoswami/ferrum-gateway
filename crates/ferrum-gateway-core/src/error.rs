use std::io;
use std::path::PathBuf;

use thiserror::Error;

/// Errors produced while loading or validating a [`crate::Config`].
///
/// Each variant carries enough information to point a human at the offending
/// field. The `Display` impls are the user-facing surface; the CLI prints them
/// to stderr verbatim.
#[derive(Debug, Error)]
pub enum ConfigError {
    #[error("failed to read config file {path:?}: {source}")]
    Io {
        path: PathBuf,
        #[source]
        source: io::Error,
    },

    #[error("failed to parse TOML: {0}")]
    TomlParse(#[from] toml::de::Error),

    #[error("{field}: required field is missing")]
    MissingField { field: String },

    #[error("{field}: invalid value {value:?} ({reason})")]
    InvalidValue {
        field: String,
        value: String,
        reason: String,
    },

    #[error("{kind} id {id:?} appears more than once")]
    DuplicateId { kind: &'static str, id: String },

    #[error("{from} references unknown {target_kind} {target:?}")]
    UnknownReference {
        from: String,
        target_kind: &'static str,
        target: String,
    },

    #[error("{field}: invalid socket address {value:?}: {source}")]
    InvalidSocketAddr {
        field: String,
        value: String,
        #[source]
        source: std::net::AddrParseError,
    },

    #[error("{field}: invalid URL {value:?}: {source}")]
    InvalidUrl {
        field: String,
        value: String,
        #[source]
        source: url::ParseError,
    },
}
