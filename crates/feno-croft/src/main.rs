use clap::Parser;
use feno_croft::{CliArgs, init_tracing, run_with_cli};

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    init_tracing();
    let args = CliArgs::parse();
    run_with_cli(args).await
}
