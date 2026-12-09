//! `kscribe`: record Kafka traffic to JSON Lines files and replay it.

mod cli;

use std::process::ExitCode;

use clap::Parser;
use tracing_subscriber::EnvFilter;

fn main() -> ExitCode {
    let cli = cli::Cli::parse();

    // Logs go to standard error: standard output may be carrying a capture.
    let filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| cli.log_filter().into());
    tracing_subscriber::fmt()
        .with_env_filter(filter)
        .with_writer(std::io::stderr)
        .without_time()
        .with_target(false)
        .init();

    let runtime = match tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
    {
        Ok(runtime) => runtime,
        Err(error) => {
            eprintln!("error: starting the async runtime: {error}");
            return ExitCode::FAILURE;
        }
    };
    let code = runtime.block_on(cli.run());
    // A read of standard input sits on a thread of its own until data or the
    // end of the input arrives, and cannot be cancelled. Waiting for it here
    // would keep an interrupted `replay -` alive until its input closes.
    runtime.shutdown_background();
    code
}
