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
//! Gossipsub relay and diagnostic client.

mod cli;
mod client;
mod limits;
mod metrics;
mod network;

use anyhow::{Context, Result};
use clap::Parser;
use cli::{Cli, Command};
use std::time::Duration;

#[tokio::main]
async fn main() {
    if let Err(error) = execute().await {
        eprintln!("{error:#}");
        std::process::exit(1);
    }
}

async fn execute() -> Result<()> {
    match Cli::parse().command {
        Command::Run(args) => {
            tracing_subscriber::fmt()
                .with_ansi(false)
                .with_env_filter(tracing_subscriber::EnvFilter::try_new(&args.log_level)?)
                .init();
            network::run(args).await
        }
        Command::Id { identity } => {
            println!(
                "{}",
                pubsubd::identity::load(&identity)?.public().to_peer_id()
            );
            Ok(())
        }
        Command::Keygen { out, force } => {
            println!(
                "{}",
                pubsubd::identity::generate(&out, force)?
                    .public()
                    .to_peer_id()
            );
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
}
