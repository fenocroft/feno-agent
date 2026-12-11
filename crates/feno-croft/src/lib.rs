pub mod cli;
pub mod endpoint;
pub mod server;
pub mod tools;
pub mod truncate;

pub use cli::{CliArgs, init_tracing, run_with_cli};
pub use endpoint::{BoundListener, Endpoint, ProxyBridgeHandle, spawn_proxy_bridge};
pub use server::{CroftConfig, CroftServer};

use thiserror::Error;

#[derive(Debug, Error)]
pub enum CroftError {
    #[error("invalid endpoint '{0}'")]
    InvalidEndpoint(String),

    #[error("path escape rejected: {0}")]
    PathEscape(String),

    #[error("invalid arguments: {0}")]
    InvalidArguments(String),

    #[error("tool execution error: {0}")]
    ToolFailed(String),

    #[error("request cancelled")]
    Cancelled,

    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),
}

pub type CroftResult<T> = Result<T, CroftError>;
