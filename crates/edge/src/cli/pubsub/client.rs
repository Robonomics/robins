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
//! Finite remote gossipsub client operations.

use super::{
    cli::{Peers, Publish, Watch},
    network::{self, Behaviour, BehaviourEvent, MAX_MESSAGE_SIZE},
};
use anyhow::{bail, Result};
use base64::{engine::general_purpose::STANDARD, Engine};
use futures::StreamExt;
use libp2p::{gossipsub, swarm::SwarmEvent, Multiaddr, Swarm};
use serde::Serialize;
use std::{
    io::{Read, Write},
    path::{Path, PathBuf},
    time::Duration,
};

#[derive(Serialize)]
struct JsonMessage {
    topic: String,
    from: Option<String>,
    seqno: Option<u64>,
    received_at: String,
    data: String,
}

async fn client(topic: &str, peer: Multiaddr) -> Result<Swarm<Behaviour>> {
    let mut swarm = network::swarm(
        libp2p::identity::Keypair::generate_ed25519(),
        16,
        8,
        usize::MAX,
        (8, 8),
        None,
        &[topic.to_owned()],
    )
    .await?;
    swarm
        .behaviour_mut()
        .gossip
        .subscribe(&gossipsub::IdentTopic::new(topic))?;
    swarm.dial(peer)?;
    Ok(swarm)
}

pub(crate) async fn watch(args: Watch) -> Result<()> {
    let mut swarm = client(&args.topic, args.peer).await?;
    let mut received = 0;
    loop {
        match swarm.select_next_some().await {
            SwarmEvent::Behaviour(BehaviourEvent::Gossip(gossipsub::Event::Message {
                message,
                ..
            })) => {
                let mut output = Vec::new();
                if args.json {
                    let line = JsonMessage {
                        topic: message.topic.to_string(),
                        from: message.source.map(|id| id.to_string()),
                        seqno: message.sequence_number,
                        received_at: chrono::Utc::now().to_rfc3339(),
                        data: STANDARD.encode(&message.data),
                    };
                    serde_json::to_writer(&mut output, &line)?;
                    writeln!(output)?;
                } else {
                    output.write_all(&message.data)?;
                    if args.newline {
                        writeln!(output)?;
                    }
                }
                write_output(output).await?;
                received += 1;
                if received == args.count {
                    return Ok(());
                }
            }
            SwarmEvent::OutgoingConnectionError { error, .. } => {
                bail!("connection failed: {error}")
            }
            _ => {}
        }
    }
}

async fn write_output(output: Vec<u8>) -> Result<()> {
    let (sender, receiver) = tokio::sync::oneshot::channel();
    std::thread::Builder::new()
        .name("edge-pubsub-output".into())
        .spawn(move || {
            let result = (|| -> std::io::Result<()> {
                let mut out = std::io::stdout().lock();
                out.write_all(&output)?;
                out.flush()
            })();
            drop(sender.send(result));
        })?;
    receiver.await??;
    Ok(())
}

pub(crate) async fn publish(args: Publish) -> Result<()> {
    let data = read_input(args.file).await?;
    let mut swarm = client(&args.topic, args.peer).await?;
    let hash = gossipsub::IdentTopic::new(args.topic).hash();
    loop {
        match swarm.select_next_some().await {
            SwarmEvent::Behaviour(BehaviourEvent::Gossip(gossipsub::Event::Subscribed {
                topic,
                ..
            })) if topic == hash => {
                swarm.behaviour_mut().gossip.publish(hash, data)?;
                // Publishing queues the message; keep polling the swarm so the
                // queued RPC can reach the connection before the client exits.
                let drain = tokio::time::sleep(Duration::from_millis(500));
                tokio::pin!(drain);
                loop {
                    tokio::select! {
                        _ = &mut drain => return Ok(()),
                        event = swarm.select_next_some() => {
                            if let SwarmEvent::ConnectionClosed { cause, .. } = event {
                                bail!("connection closed while sending: {cause:?}");
                            }
                        }
                    }
                }
            }
            SwarmEvent::OutgoingConnectionError { error, .. } => {
                bail!("connection failed: {error}")
            }
            _ => {}
        }
    }
}

async fn read_input(path: PathBuf) -> Result<Vec<u8>> {
    // A standalone thread allows the deadline to expire even if stdin remains
    // open indefinitely; Tokio's blocking pool waits for such reads on shutdown.
    let (sender, receiver) = tokio::sync::oneshot::channel();
    std::thread::Builder::new()
        .name("edge-pubsub-input".into())
        .spawn(move || {
            let result = read_input_sync(&path);
            drop(sender.send(result));
        })?;
    receiver.await?
}

fn read_input_sync(path: &Path) -> Result<Vec<u8>> {
    let mut data = Vec::new();
    if path == Path::new("-") {
        std::io::stdin()
            .take((MAX_MESSAGE_SIZE + 1) as u64)
            .read_to_end(&mut data)?;
    } else {
        std::fs::File::open(path)?
            .take((MAX_MESSAGE_SIZE + 1) as u64)
            .read_to_end(&mut data)?;
    }
    if data.len() > MAX_MESSAGE_SIZE {
        bail!("payload exceeds {MAX_MESSAGE_SIZE} bytes");
    }
    Ok(data)
}

pub(crate) async fn peers(args: Peers) -> Result<()> {
    let mut swarm = client(&args.topic, args.peer).await?;
    let hash = gossipsub::IdentTopic::new(args.topic).hash();
    // Allow time for the connected peer's initial subscription RPC to arrive.
    let mut discovery = None;
    loop {
        tokio::select! {
            _ = async { discovery.as_mut().unwrap().await }, if discovery.is_some() => {
                let peers: Vec<String> = swarm
                    .behaviour()
                    .gossip
                    .all_peers()
                    .filter(|(_, topics)| topics.contains(&&hash))
                    .map(|(peer, _)| peer.to_string())
                    .collect();
                let mut output = Vec::new();
                for peer in peers {
                    if args.json {
                        serde_json::to_writer(&mut output, &serde_json::json!({ "peer": peer }))?;
                        writeln!(output)?;
                    } else {
                        writeln!(output, "{peer}")?;
                    }
                }
                write_output(output).await?;
                return Ok(());
            }
            event = swarm.select_next_some() => match event {
                SwarmEvent::ConnectionEstablished { .. } if discovery.is_none() => {
                    discovery = Some(Box::pin(tokio::time::sleep(Duration::from_secs(1))));
                }
                SwarmEvent::OutgoingConnectionError { error, .. } => bail!("connection failed: {error}"),
                SwarmEvent::ConnectionClosed { cause, .. } => bail!("connection closed: {cause:?}"),
                _ => {}
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn json_message_preserves_binary_data() {
        let value = JsonMessage {
            topic: "test".into(),
            from: Some("peer".into()),
            seqno: Some(42),
            received_at: "2026-01-01T00:00:00Z".into(),
            data: STANDARD.encode([0, 255, 10]),
        };
        let json = serde_json::to_value(value).unwrap();
        assert_eq!(json["topic"], "test");
        assert_eq!(json["from"], "peer");
        assert_eq!(json["seqno"], 42);
        assert_eq!(json["received_at"], "2026-01-01T00:00:00Z");
        assert_eq!(
            STANDARD.decode(json["data"].as_str().unwrap()).unwrap(),
            [0, 255, 10]
        );
    }

    #[test]
    fn input_larger_than_message_limit_is_rejected() {
        let file = tempfile::NamedTempFile::new().unwrap();
        std::fs::write(file.path(), vec![0; MAX_MESSAGE_SIZE + 1]).unwrap();
        assert!(read_input_sync(file.path()).is_err());
    }
}
