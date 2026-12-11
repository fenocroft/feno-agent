use clap::Parser;
use hob_hearth::{CliArgs, init_tracing, run_with_cli};

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    init_tracing();
    let args = CliArgs::parse();
    run_with_cli(args).await
}
