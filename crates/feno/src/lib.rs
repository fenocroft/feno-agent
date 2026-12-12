pub mod cli;
pub mod client;
mod commands;
pub mod format;
mod knowledge;
pub mod onboarding;
pub mod service;
pub mod sse;
pub mod tui;

pub use cli::{Cli, Commands, execute_cli, execute_with_client};
pub use client::{
    ControlClient, ControlEndpoint, default_control_socket_path, resolve_endpoint,
};
pub use onboarding::{DoctorCheck, DoctorReport, InitReport};

use anyhow::Result;
use clap::Parser;
use std::{ffi::OsString, io::Write};

/// Parses CLI arguments and executes the command, writing formatted output to `out`.
pub async fn run_from_args<I, T, W>(args: I, out: &mut W) -> Result<()>
where
    I: IntoIterator<Item = T>,
    T: Into<OsString> + Clone,
    W: Write + Send + ?Sized,
{
    let cli = Cli::try_parse_from(args)?;
    execute_cli(&cli, out).await
}

/// Entry point invoked by the `feno` binary using `std::env::args_os()` and `stdout`.
pub async fn run_from_env() -> Result<()> {
    let cli = Cli::parse();
    let mut stdout = std::io::stdout();
    execute_cli(&cli, &mut stdout).await
}
