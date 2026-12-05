//! GossipSub relay and finite diagnostic commands.

mod cli;
mod client;
mod identity;
mod limits;
mod metrics;
mod network;

use super::{CliError, CliResult};
use anyhow::Context;
use std::time::Duration;

pub(super) use cli::Command;

pub(super) fn run(command: Command, log_level: &str) -> CliResult {
    let filter = tracing_subscriber::EnvFilter::try_new(log_level)
        .map_err(|error| CliError::usage(error.to_string()))?;
    tracing_subscriber::fmt()
        .with_ansi(false)
        .with_target(false)
        .with_writer(std::io::stderr)
        .with_env_filter(filter)
        .init();
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .map_err(|error| CliError::runtime(error.to_string()))?;
    runtime
        .block_on(async {
            match command {
                Command::Relay(args) => network::run(args).await,
                Command::Id { identity } => {
                    println!("{}", identity::load(&identity)?.public().to_peer_id());
                    Ok(())
                }
                Command::Keygen { out, force } => {
                    println!("{}", identity::generate(&out, force)?.public().to_peer_id());
                    Ok(())
                }
                Command::Watch(args) => {
                    tokio::time::timeout(Duration::from_secs(args.timeout), client::watch(args))
                        .await
                        .context("watch timed out")?
                }
                Command::Publish(args) => {
                    tokio::time::timeout(Duration::from_secs(args.timeout), client::publish(args))
                        .await
                        .context("publish timed out")?
                }
                Command::Peers(args) => {
                    tokio::time::timeout(Duration::from_secs(args.timeout), client::peers(args))
                        .await
                        .context("peers timed out")?
                }
            }
        })
        .map_err(|error| CliError::runtime(format!("{error:#}")))
}
