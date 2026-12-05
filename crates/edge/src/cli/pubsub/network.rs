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

use super::{cli::Run, identity, limits::InboundIpLimit, metrics};
use crate::p2p::message_id;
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
type SubscriptionFilter =
    gossipsub::MaxCountSubscriptionFilter<gossipsub::WhitelistSubscriptionFilter>;

fn subscription_filter(topics: &[String]) -> SubscriptionFilter {
    SubscriptionFilter {
        filter: gossipsub::WhitelistSubscriptionFilter(
            topics
                .iter()
                .map(|topic| gossipsub::IdentTopic::new(topic).hash())
                .collect(),
        ),
        ..Default::default()
    }
}

#[derive(NetworkBehaviour)]
pub(crate) struct Behaviour {
    pub gossip: gossipsub::Behaviour<gossipsub::IdentityTransform, SubscriptionFilter>,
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
    inbound_ip_limits: (usize, usize),
    registry: Option<&mut Registry>,
    topics: &[String],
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
                .message_id_fn(message_id)
                .build()?;
            let mut gossip = gossipsub::Behaviour::new_with_subscription_filter(
                gossipsub::MessageAuthenticity::Signed(key.clone()),
                config,
                subscription_filter(topics),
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
                    registry.sub_registry_with_prefix("edge_pubsub_gossipsub"),
                    gossipsub::MetricsConfig {
                        max_topics: topics.len(),
                        max_never_subscribed_topics: 0,
                        ..Default::default()
                    },
                );
            }
            Ok::<_, Box<dyn std::error::Error + Send + Sync>>(Behaviour {
                gossip,
                identify: identify::Behaviour::new(identify::Config::new(
                    "/edge/pubsub/1.0.0".into(),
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
                ip_limits: InboundIpLimit::new(inbound_ip_limits.0, inbound_ip_limits.1),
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
    let mut topics = std::collections::HashSet::new();
    for topic in &args.topic {
        if topic.is_empty() || !topics.insert(topic) {
            bail!("topics must be nonempty and unique: {topic:?}");
        }
    }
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
    let key = match identity::load(&args.identity) {
        Ok(key) => key,
        Err(err) if !args.identity.exists() => identity::generate(&args.identity, false)
            .with_context(|| format!("creating identity after {err}"))?,
        Err(err) => return Err(err),
    };
    let mut registry = Registry::default();
    let connection_metrics = metrics::Connections::register(&mut registry);
    let rejected_connections = metrics::register_rejected_connections(&mut registry);
    let rss = metrics::register_rss(&mut registry);
    let listener = tokio::net::TcpListener::bind(args.metrics)
        .await
        .context("binding metrics listener")?;
    let mut swarm = swarm(
        key,
        args.max_connections,
        args.max_inbound,
        args.max_memory,
        (args.max_inbound_per_ip, args.max_inbound_per_loopback_ip),
        Some(&mut registry),
        &args.topic,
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
                SwarmEvent::IncomingConnectionError { error, .. } => {
                    rejected_connections.inc();
                    tracing::warn!("Incoming connection failed: {error}");
                },
                _ => {}
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use gossipsub::TopicSubscriptionFilter;

    #[test]
    fn websocket_listener_must_be_loopback() {
        assert!(validate_listen(&"/ip4/127.0.0.1/tcp/4002/ws".parse().unwrap()).is_ok());
        assert!(validate_listen(&"/ip6/::1/tcp/4002/ws".parse().unwrap()).is_ok());
        assert!(validate_listen(&"/ip4/0.0.0.0/tcp/4002/ws".parse().unwrap()).is_err());
        assert!(validate_listen(&"/ip4/127.0.0.1/tcp/4002/wss".parse().unwrap()).is_err());
        assert!(validate_listen(&"/ip4/0.0.0.0/tcp/4001".parse().unwrap()).is_ok());
    }

    #[test]
    fn subscriptions_are_limited_to_configured_topics() {
        let mut filter = subscription_filter(&["test".to_owned(), "other".to_owned()]);
        assert!(filter.can_subscribe(&gossipsub::IdentTopic::new("test").hash()));
        assert!(filter.can_subscribe(&gossipsub::IdentTopic::new("other").hash()));
        assert!(!filter.can_subscribe(&gossipsub::IdentTopic::new("unrelated").hash()));
        assert!(!filter.can_subscribe(&gossipsub::IdentTopic::new("x".repeat(100_000)).hash()));
    }

    #[test]
    fn message_ids_match_edge_payload_sha256() {
        let message = gossipsub::Message {
            source: None,
            data: b"abc".to_vec(),
            sequence_number: None,
            topic: gossipsub::IdentTopic::new("test").hash(),
        };
        assert_eq!(
            message_id(&message),
            gossipsub::MessageId::from(vec![
                0xba, 0x78, 0x16, 0xbf, 0x8f, 0x01, 0xcf, 0xea, 0x41, 0x41, 0x40, 0xde, 0x5d, 0xae,
                0x22, 0x23, 0xb0, 0x03, 0x61, 0xa3, 0x96, 0x17, 0x7a, 0x9c, 0xb4, 0x10, 0xff, 0x61,
                0xf2, 0x00, 0x15, 0xad,
            ])
        );
    }

    #[tokio::test]
    async fn ignores_unconfigured_remote_subscriptions() {
        let allowed = vec!["allowed".to_owned()];
        let remote_topics = vec!["allowed".to_owned(), "x".repeat(10_000)];
        let mut local = swarm(
            libp2p::identity::Keypair::generate_ed25519(),
            16,
            8,
            usize::MAX,
            (8, 8),
            None,
            &allowed,
        )
        .await
        .unwrap();
        let mut remote = swarm(
            libp2p::identity::Keypair::generate_ed25519(),
            16,
            8,
            usize::MAX,
            (8, 8),
            None,
            &remote_topics,
        )
        .await
        .unwrap();
        for topic in &remote_topics {
            remote
                .behaviour_mut()
                .gossip
                .subscribe(&gossipsub::IdentTopic::new(topic))
                .unwrap();
        }
        local
            .listen_on("/ip4/127.0.0.1/tcp/0".parse().unwrap())
            .unwrap();
        let address = loop {
            if let SwarmEvent::NewListenAddr { address, .. } = local.select_next_some().await {
                break address;
            }
        };
        remote.dial(address).unwrap();
        let deadline = tokio::time::sleep(Duration::from_secs(3));
        tokio::pin!(deadline);
        let mut saw_allowed = false;
        loop {
            tokio::select! {
                _ = &mut deadline => break,
                event = local.select_next_some() => {
                    if let SwarmEvent::Behaviour(BehaviourEvent::Gossip(gossipsub::Event::Subscribed { topic, .. })) = event {
                        assert_eq!(topic, gossipsub::IdentTopic::new("allowed").hash());
                        saw_allowed = true;
                    }
                },
                _ = remote.select_next_some() => {}
            }
        }
        assert!(saw_allowed);
        for (_, topics) in local.behaviour().gossip.all_peers() {
            assert!(topics
                .iter()
                .all(|topic| **topic == gossipsub::IdentTopic::new("allowed").hash()));
        }
    }
}
