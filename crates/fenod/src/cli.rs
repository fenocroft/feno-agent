use clap::{CommandFactory, Parser};
use std::path::PathBuf;

#[derive(Debug, Parser)]
#[command(
    version,
    about = "Self-hosted always-on background agent orchestrator daemon"
)]
pub struct Cli {
    /// Path to fenod.toml (defaults to the platform configuration directory).
    #[arg(short, long, env = "FENOD_CONFIG")]
    pub config: Option<PathBuf>,
}

pub fn command() -> clap::Command {
    Cli::command().name("fenod")
}
