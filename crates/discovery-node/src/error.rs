//! Error types of the public API.

use thiserror::Error;

use crate::maker::validate::ValidationError;

#[derive(Debug, Error)]
pub enum ConfigError {
    #[error("cannot read configuration: {0}")]
    Parse(String),
    #[error("configuration section [{0}] is required for this network_mode")]
    MissingSection(&'static str),
    #[error("invalid `{field}`: {reason}")]
    Invalid { field: String, reason: String },
    #[error("optional feature not built in this version: {0}")]
    NotBuilt(&'static str),
}

#[derive(Debug, Error)]
pub enum NodeError {
    #[error(transparent)]
    Config(#[from] ConfigError),
    #[error("SOCKS5 proxy {addr} is not reachable: {reason}")]
    SocksUnreachable { addr: String, reason: String },
    #[error("cannot use data directory: {0}")]
    DataDir(String),
    #[error("cannot load or store the node key: {0}")]
    NodeKey(String),
    #[error("transport setup failed: {0}")]
    Transport(String),
    #[error("cannot listen on {addr}: {reason}")]
    Listen { addr: String, reason: String },
    #[error("announcement rejected by local validation: {0}")]
    Validation(#[from] ValidationError),
    #[error(
        "no peers on the makers topic: the message is stored locally but was not propagated; publish the same envelope again to retry"
    )]
    InsufficientPeers,
    #[error("a bootstrap node joins no topic and cannot publish")]
    BootstrapNode,
    #[error("publish failed: {0}")]
    Publish(String),
    #[error("signing failed: {0}")]
    Signing(String),
    #[error("the node has shut down")]
    Shutdown,
}
