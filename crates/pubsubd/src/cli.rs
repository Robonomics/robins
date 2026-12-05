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
//! Command-line argument definitions.

use clap::{Args, Parser, Subcommand};
use libp2p::Multiaddr;
use std::{net::SocketAddr, path::PathBuf};

const DEFAULT_IDENTITY: &str = "/var/lib/pubsubd/key";

#[derive(Parser)]
#[command(name = "pubsubd", version, before_help = concat!("pubsubd ", env!("CARGO_PKG_VERSION")), about = "Gossipsub relay and diagnostic client", after_help = "Run `pubsubd COMMAND --help` for command options and examples.\nNetwork commands require a remote --peer; errors and timeouts exit non-zero.")]
pub(crate) struct Cli {
    #[command(subcommand)]
    pub command: Command,
}

#[derive(Subcommand)]
pub(crate) enum Command {
    /// Run a relay until interrupted.
    Run(Run),
    /// Print the Peer ID associated with an existing identity file.
    #[command(after_help = "Example: pubsubd id --identity /var/lib/pubsubd/key")]
    Id {
        /// Existing Ed25519 identity file.
        #[arg(long, default_value = DEFAULT_IDENTITY)]
        identity: PathBuf,
    },
    /// Generate an Ed25519 identity file.
    #[command(after_help = "Example: pubsubd keygen --out /var/lib/pubsubd/key")]
    Keygen {
        /// Destination path; its parent directory must already exist.
        #[arg(long)]
        out: PathBuf,
        /// Replace an existing identity (changes the Peer ID).
        #[arg(long)]
        force: bool,
    },
    /// Receive a bounded number of messages from a remote peer.
    Watch(Watch),
    /// Publish bytes from a file or stdin to a remote peer.
    Publish(Publish),
    /// List directly connected peers known to subscribe to a topic.
    Peers(Peers),
}

#[derive(Args)]
#[command(
    after_help = "Example:\n  pubsubd run --listen /ip4/0.0.0.0/tcp/4001 --listen /ip4/127.0.0.1/tcp/4002/ws --topic airalab.lighthouse.5.robonomics.eth --topic another.topic --identity /var/lib/pubsubd/key --bootstrap /dns4/peer.example/tcp/4001/p2p/PEER_ID\n\nExit non-zero on startup or listener failure."
)]
pub(crate) struct Run {
    /// Listen multiaddr; repeat to listen on multiple transports.
    #[arg(long, required = true)]
    pub listen: Vec<Multiaddr>,
    /// Topic to relay; repeat for each subscribed topic.
    #[arg(long, required = true)]
    pub topic: Vec<String>,
    /// Remote bootstrap multiaddr; repeat for additional nodes.
    #[arg(long)]
    pub bootstrap: Vec<Multiaddr>,
    /// Ed25519 identity file, created if absent.
    #[arg(long, default_value = DEFAULT_IDENTITY)]
    pub identity: PathBuf,
    /// Maximum established connections.
    #[arg(long, default_value_t = 500)]
    pub max_connections: u32,
    /// Maximum established inbound connections.
    #[arg(long, default_value_t = 400)]
    pub max_inbound: u32,
    /// Maximum pending and established inbound connections per non-loopback transport IP.
    #[arg(long, default_value_t = 20)]
    pub max_inbound_per_ip: usize,
    /// Maximum pending and established inbound connections per loopback transport IP.
    #[arg(long, default_value_t = 400)]
    pub max_inbound_per_loopback_ip: usize,
    /// Reject new connections when process RSS exceeds this many bytes.
    #[arg(long, default_value_t = 134_217_728)]
    pub max_memory: usize,
    /// Prometheus HTTP listener address.
    #[arg(long, default_value = "127.0.0.1:9102")]
    pub metrics: SocketAddr,
    /// Minimum log level.
    #[arg(long, default_value = "info")]
    pub log_level: String,
}

#[derive(Args)]
#[command(
    after_help = "Examples:\n  pubsubd watch --topic example --peer /dns4/1.pubsub.sensors.social/tcp/443/wss/p2p/PEER_ID --count 1 --timeout 10\n  pubsubd watch --topic example --peer /ip4/127.0.0.1/tcp/4001/p2p/PEER_ID --json\n\nJSON Lines contain topic, from, seqno, received_at and base64 data. Non-JSON output writes payload bytes followed by a newline. Errors or timeouts exit non-zero."
)]
pub(crate) struct Watch {
    /// Exact topic name.
    #[arg(long)]
    pub topic: String,
    /// Remote TCP, WS or WSS libp2p multiaddr.
    #[arg(long)]
    pub peer: Multiaddr,
    /// Emit JSON Lines with base64 payloads instead of raw payload lines.
    #[arg(long)]
    pub json: bool,
    /// Exit successfully after this many messages.
    #[arg(long, default_value_t = 1, value_parser = clap::value_parser!(u64).range(1..))]
    pub count: u64,
    /// Maximum operation time in seconds.
    #[arg(long, default_value_t = 10)]
    pub timeout: u64,
}

#[derive(Args)]
#[command(
    after_help = "Examples:\n  printf hello | pubsubd publish --topic example --peer /ip4/127.0.0.1/tcp/4001/p2p/PEER_ID\n  pubsubd publish --topic example --peer /ip4/127.0.0.1/tcp/4001/p2p/PEER_ID --file ./message.json\n\nReads bytes unchanged; a successful publish queues the message and does not guarantee delivery. Errors or timeouts exit non-zero."
)]
pub(crate) struct Publish {
    /// Exact topic name.
    #[arg(long)]
    pub topic: String,
    /// Remote TCP, WS or WSS libp2p multiaddr.
    #[arg(long)]
    pub peer: Multiaddr,
    /// Input path; '-' or omission reads stdin.
    #[arg(long, default_value = "-")]
    pub file: PathBuf,
    /// Maximum operation time in seconds.
    #[arg(long, default_value_t = 10)]
    pub timeout: u64,
}

#[derive(Args)]
#[command(
    after_help = "Example: pubsubd peers --topic example --peer /ip4/127.0.0.1/tcp/4001/p2p/PEER_ID --json\n\nLists the directly connected peer's subscription, not the remote node's other peers. Errors or timeouts exit non-zero."
)]
pub(crate) struct Peers {
    /// Exact topic name.
    #[arg(long)]
    pub topic: String,
    /// Remote TCP, WS or WSS libp2p multiaddr.
    #[arg(long)]
    pub peer: Multiaddr,
    /// Emit a JSON array of Peer IDs.
    #[arg(long)]
    pub json: bool,
    /// Maximum operation time in seconds.
    #[arg(long, default_value_t = 10)]
    pub timeout: u64,
}
