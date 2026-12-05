///////////////////////////////////////////////////////////////////////////////
//
//  Copyright 2018-2026 Robonomics Network <research@robonomics.network>
//
//  Licensed under the Apache License, Version 2.0 (the "License");
//  you may not use this file except in compliance with the License.
//  You may obtain a copy of the License at
//
//      http://www.apache.org/licenses/LICENSE-2.0
//
//  Unless required by applicable law or agreed to in writing, software
//  distributed under the License is distributed on an "AS IS" BASIS,
//  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
//  See the License for the specific language governing permissions and
//  limitations under the License.
//
///////////////////////////////////////////////////////////////////////////////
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
