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
//! Swarm construction, listener policy, and the long-running relay.

use crate::{cli::Run, limits::InboundIpLimit, metrics};
use anyhow::{bail, Context, Result};
use futures::StreamExt;
use libp2p::multiaddr::Protocol;
use libp2p::swarm::{dial_opts::DialOpts, NetworkBehaviour, SwarmEvent};
use libp2p::{
    connection_limits, gossipsub, identify, memory_connection_limits, noise, ping, tcp, yamux,
    Multiaddr, Swarm,
};
use prometheus_client::registry::Registry;
use std::time::Duration;

pub(crate) const MAX_MESSAGE_SIZE: usize = 256 * 1024;

#[derive(NetworkBehaviour)]
pub(crate) struct Behaviour {
    pub gossip: gossipsub::Behaviour,
    identify: identify::Behaviour,
    ping: ping::Behaviour,
    limits: connection_limits::Behaviour,
    ip_limits: InboundIpLimit,
    memory: memory_connection_limits::Behaviour,
}

pub(crate) async fn swarm(
    key: libp2p::identity::Keypair,
    max: u32,
    inbound: u32,
    max_memory: usize,
    max_inbound_per_ip: usize,
    registry: Option<&mut Registry>,
    topic_count: usize,
) -> Result<Swarm<Behaviour>> {
    let swarm = libp2p::SwarmBuilder::with_existing_identity(key)
        .with_tokio()
        .with_tcp(
            tcp::Config::default().nodelay(true),
            noise::Config::new,
            yamux::Config::default,
        )?
        .with_dns()?
        .with_websocket(noise::Config::new, yamux::Config::default)
        .await?
        .with_behaviour(|key| {
            let config = gossipsub::ConfigBuilder::default()
                .max_transmit_size(MAX_MESSAGE_SIZE)
                .validation_mode(gossipsub::ValidationMode::Strict)
                .build()?;
            let mut gossip = gossipsub::Behaviour::new(
                gossipsub::MessageAuthenticity::Signed(key.clone()),
                config,
            )?;
            let mut score = gossipsub::PeerScoreParams::default();
            // Proxied browsers all appear to originate at nginx's loopback IP.
            score
                .ip_colocation_factor_whitelist
                .insert(std::net::Ipv4Addr::LOCALHOST.into());
            score
                .ip_colocation_factor_whitelist
                .insert(std::net::Ipv6Addr::LOCALHOST.into());
            gossip.with_peer_score(score, gossipsub::PeerScoreThresholds::default())?;
            if let Some(registry) = registry {
                gossip = gossip.with_metrics(
                    registry.sub_registry_with_prefix("pubsubd_gossipsub"),
                    gossipsub::MetricsConfig {
                        max_topics: topic_count,
                        max_never_subscribed_topics: 0,
                        ..Default::default()
                    },
                );
            }
            Ok::<_, Box<dyn std::error::Error + Send + Sync>>(Behaviour {
                gossip,
                identify: identify::Behaviour::new(identify::Config::new(
                    "/pubsubd/1.0.0".into(),
                    key.public(),
                )),
                ping: ping::Behaviour::default(),
                limits: connection_limits::Behaviour::new(
                    connection_limits::ConnectionLimits::default()
                        .with_max_pending_incoming(Some(inbound))
                        .with_max_pending_outgoing(Some(max))
                        .with_max_established_incoming(Some(inbound))
                        .with_max_established(Some(max))
                        .with_max_established_per_peer(Some(2)),
                ),
                memory: memory_connection_limits::Behaviour::with_max_bytes(max_memory),
                ip_limits: InboundIpLimit::new(max_inbound_per_ip),
            })
        })
        .map_err(|e| anyhow::anyhow!("{e}"))?
        .with_swarm_config(|config| config.with_idle_connection_timeout(Duration::from_secs(60)))
        .build();
    Ok(swarm)
}

fn validate_listen(address: &Multiaddr) -> Result<()> {
    let parts: Vec<_> = address.iter().collect();
    match parts.as_slice() {
        [Protocol::Ip4(_), Protocol::Tcp(_)] | [Protocol::Ip6(_), Protocol::Tcp(_)] => Ok(()),
        [Protocol::Ip4(ip), Protocol::Tcp(_), Protocol::Ws(_)] if ip.is_loopback() => Ok(()),
        [Protocol::Ip6(ip), Protocol::Tcp(_), Protocol::Ws(_)] if ip.is_loopback() => Ok(()),
        _ => bail!("unsupported or unsafe listen address {address}: WS must bind to loopback"),
    }
}

pub(crate) async fn run(args: Run) -> Result<()> {
    for address in &args.listen {
        validate_listen(address)?;
    }
    let mut bootstrap = Vec::new();
    for address in &args.bootstrap {
        match address.iter().last() {
            Some(Protocol::P2p(peer)) => bootstrap.push((peer, address.clone())),
            _ => bail!("bootstrap address must end in /p2p/<peer-id>: {address}"),
        }
    }
    let key = match pubsubd::identity::load(&args.identity) {
        Ok(key) => key,
        Err(err) if !args.identity.exists() => {
            pubsubd::identity::generate(&args.identity, false)
                .with_context(|| format!("creating identity after {err}"))?
        }
        Err(err) => return Err(err),
    };
    let mut registry = Registry::default();
    let connection_metrics = metrics::Connections::register(&mut registry);
    let rss = metrics::register_rss(&mut registry);
    let listener = tokio::net::TcpListener::bind(args.metrics)
        .await
        .context("binding metrics listener")?;
    let mut swarm = swarm(
        key,
        args.max_connections,
        args.max_inbound,
        args.max_memory,
        args.max_inbound_per_ip,
        Some(&mut registry),
        args.topic.len(),
    )
    .await?;
    for topic in args.topic {
        let topic = gossipsub::IdentTopic::new(topic);
        let params = gossipsub::TopicScoreParams {
            mesh_message_deliveries_weight: 0.0,
            mesh_failure_penalty_weight: 0.0,
            invalid_message_deliveries_weight: -10.0,
            ..Default::default()
        };
        swarm
            .behaviour_mut()
            .gossip
            .set_topic_params(topic.clone(), params)
            .map_err(|error| anyhow::anyhow!("{error}"))?;
        swarm.behaviour_mut().gossip.subscribe(&topic)?;
    }
    for address in args.listen {
        swarm.listen_on(address)?;
    }
    eprintln!("Peer ID: {}", swarm.local_peer_id());
    let server = metrics::serve(listener, registry, rss);
    tokio::pin!(server);
    let shutdown = tokio::signal::ctrl_c();
    tokio::pin!(shutdown);
    let mut retry = tokio::time::interval(Duration::from_secs(15));
    loop {
        tokio::select! {
            result = &mut shutdown => { result.context("installing signal handler")?; return Ok(()); },
            result = &mut server => return result.context("metrics server stopped"),
            _ = retry.tick() => {
                for (peer, address) in &bootstrap {
                    if let Err(error) = swarm.dial(DialOpts::peer_id(*peer).addresses(vec![address.clone()]).build()) {
                        tracing::debug!("bootstrap dial {address}: {error}");
                    }
                }
            }
            event = swarm.select_next_some() => match event {
                SwarmEvent::NewListenAddr { address, .. } => tracing::info!("Listening on {address}"),
                SwarmEvent::ConnectionEstablished { endpoint, .. } => connection_metrics.change(&endpoint, true),
                SwarmEvent::ConnectionClosed { endpoint, .. } => connection_metrics.change(&endpoint, false),
                SwarmEvent::ListenerError { error, .. } => tracing::error!("Listener error: {error}"),
                SwarmEvent::ListenerClosed { reason, .. } => bail!("Listener closed: {reason:?}"),
                SwarmEvent::OutgoingConnectionError { error, .. } => tracing::warn!("Bootstrap connection failed: {error}"),
                SwarmEvent::IncomingConnectionError { error, .. } => tracing::warn!("Incoming connection failed: {error}"),
                _ => {}
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn websocket_listener_must_be_loopback() {
        assert!(validate_listen(&"/ip4/127.0.0.1/tcp/4002/ws".parse().unwrap()).is_ok());
        assert!(validate_listen(&"/ip6/::1/tcp/4002/ws".parse().unwrap()).is_ok());
        assert!(validate_listen(&"/ip4/0.0.0.0/tcp/4002/ws".parse().unwrap()).is_err());
        assert!(validate_listen(&"/ip4/127.0.0.1/tcp/4002/wss".parse().unwrap()).is_err());
        assert!(validate_listen(&"/ip4/0.0.0.0/tcp/4001".parse().unwrap()).is_ok());
    }
}
