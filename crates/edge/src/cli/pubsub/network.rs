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

/// Default gossipsub subscription-count limit, kept as a floor for small topic sets.
const MIN_SUBSCRIPTION_LIMIT: usize = 100;

/// Builds the subscription filter for the configured topic set.
///
/// The count limits scale with the number of configured topics so that an identically
/// configured relay can always send its full initial subscription RPC.
fn subscription_filter(topics: &[String]) -> SubscriptionFilter {
    let limit = topics.len().max(MIN_SUBSCRIPTION_LIMIT);
    SubscriptionFilter {
        filter: gossipsub::WhitelistSubscriptionFilter(
            topics
                .iter()
                .map(|topic| gossipsub::IdentTopic::new(topic).hash())
                .collect(),
        ),
        max_subscribed_topics: limit,
        max_subscriptions_per_request: limit,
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
    let shutdown = crate::shutdown::termination_signal();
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
    fn message_ids_match_shared_vectors() {
        let fixture: serde_json::Value =
            serde_json::from_str(include_str!("../../../tests/fixtures/msgid-vectors.json"))
                .unwrap();
        let vectors = fixture["vectors"].as_array().unwrap();
        assert!(!vectors.is_empty());
        for vector in vectors {
            let message = gossipsub::Message {
                source: None,
                data: hex::decode(vector["payload_hex"].as_str().unwrap()).unwrap(),
                sequence_number: None,
                topic: gossipsub::IdentTopic::new(vector["topic"].as_str().unwrap()).hash(),
            };
            assert_eq!(
                hex::encode(message_id(&message).0),
                vector["message_id_hex"].as_str().unwrap(),
                "{}",
                vector["name"]
            );
        }
    }

    #[test]
    fn message_ids_are_topic_aware() {
        let id = |topic: &str| {
            message_id(&gossipsub::Message {
                source: None,
                data: b"abc".to_vec(),
                sequence_number: None,
                topic: gossipsub::IdentTopic::new(topic).hash(),
            })
        };
        assert_ne!(id("a"), id("b"));
        assert_eq!(id("a"), id("a"));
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

    const TEST_TIMEOUT: Duration = Duration::from_secs(10);
    type Event = SwarmEvent<BehaviourEvent>;

    async fn test_swarm(
        inbound: u32,
        ip_limits: (usize, usize),
        topics: &[String],
    ) -> Swarm<Behaviour> {
        swarm(
            libp2p::identity::Keypair::generate_ed25519(),
            64,
            inbound,
            usize::MAX,
            ip_limits,
            None,
            topics,
        )
        .await
        .unwrap()
    }

    async fn listen(swarm: &mut Swarm<Behaviour>) -> Multiaddr {
        swarm
            .listen_on("/ip4/127.0.0.1/tcp/0".parse().unwrap())
            .unwrap();
        loop {
            if let SwarmEvent::NewListenAddr { address, .. } = swarm.select_next_some().await {
                return address;
            }
        }
    }

    /// Drives `swarm` until `count` events satisfy `matches`, failing the test on timeout.
    async fn wait_for(
        swarm: &mut Swarm<Behaviour>,
        count: usize,
        what: &str,
        mut matches: impl FnMut(&Event) -> bool,
    ) {
        let mut seen = 0;
        tokio::time::timeout(TEST_TIMEOUT, async {
            while seen < count {
                if matches(&swarm.select_next_some().await) {
                    seen += 1;
                }
            }
        })
        .await
        .unwrap_or_else(|_| panic!("timed out waiting for {count} x {what}, saw {seen}"));
    }

    fn is_incoming(event: &Event) -> bool {
        matches!(event, SwarmEvent::IncomingConnection { .. })
    }

    fn is_denied(event: &Event) -> bool {
        matches!(
            event,
            SwarmEvent::IncomingConnectionError {
                error: libp2p::swarm::ListenError::Denied { .. },
                ..
            }
        )
    }

    fn is_failed_handshake(event: &Event) -> bool {
        matches!(event, SwarmEvent::IncomingConnectionError { .. }) && !is_denied(event)
    }

    fn is_established(event: &Event) -> bool {
        matches!(event, SwarmEvent::ConnectionEstablished { .. })
    }

    fn is_closed(event: &Event) -> bool {
        matches!(event, SwarmEvent::ConnectionClosed { .. })
    }

    /// Opens a plain TCP connection that never starts the libp2p handshake.
    async fn raw_connect(address: &Multiaddr) -> tokio::net::TcpStream {
        let mut parts = address.iter();
        let (Some(Protocol::Ip4(ip)), Some(Protocol::Tcp(port))) = (parts.next(), parts.next())
        else {
            panic!("unexpected listen address {address}");
        };
        tokio::net::TcpStream::connect((ip, port)).await.unwrap()
    }

    /// A background remote relay that dials `address`; dropping it closes its connections.
    struct Remote(tokio::task::JoinHandle<()>);

    impl Remote {
        async fn dial(address: &Multiaddr) -> Self {
            let mut swarm = test_swarm(8, (8, 8), &["test".to_owned()]).await;
            swarm.dial(address.clone()).unwrap();
            Self(tokio::spawn(async move {
                loop {
                    swarm.select_next_some().await;
                }
            }))
        }
    }

    impl Drop for Remote {
        fn drop(&mut self) {
            self.0.abort();
        }
    }

    #[test]
    fn subscription_limits_grow_with_configured_topics() {
        let few = subscription_filter(&["test".to_owned()]);
        assert_eq!(few.max_subscribed_topics, MIN_SUBSCRIPTION_LIMIT);
        assert_eq!(few.max_subscriptions_per_request, MIN_SUBSCRIPTION_LIMIT);
        let topics: Vec<String> = (0..150).map(|i| format!("topic-{i}")).collect();
        let many = subscription_filter(&topics);
        assert_eq!(many.max_subscribed_topics, 150);
        assert_eq!(many.max_subscriptions_per_request, 150);
    }

    #[tokio::test]
    async fn relays_with_more_topics_than_default_limit_exchange_subscriptions() {
        let topics: Vec<String> = (0..150).map(|i| format!("topic-{i}")).collect();
        let mut local = test_swarm(8, (8, 8), &topics).await;
        let mut remote = test_swarm(8, (8, 8), &topics).await;
        for topic in &topics {
            remote
                .behaviour_mut()
                .gossip
                .subscribe(&gossipsub::IdentTopic::new(topic))
                .unwrap();
        }
        let address = listen(&mut local).await;
        remote.dial(address).unwrap();
        let remote = tokio::spawn(async move {
            loop {
                remote.select_next_some().await;
            }
        });
        wait_for(&mut local, topics.len(), "Subscribed", |event| {
            matches!(
                event,
                SwarmEvent::Behaviour(BehaviourEvent::Gossip(gossipsub::Event::Subscribed { .. }))
            )
        })
        .await;
        remote.abort();
    }

    #[tokio::test]
    async fn established_inbound_ceiling_recovers_after_disconnect() {
        let mut local = test_swarm(1, (8, 8), &["test".to_owned()]).await;
        let address = listen(&mut local).await;
        let first = Remote::dial(&address).await;
        wait_for(&mut local, 1, "ConnectionEstablished", is_established).await;
        let _second = Remote::dial(&address).await;
        wait_for(&mut local, 1, "denied connection", is_denied).await;
        assert_eq!(local.behaviour().ip_limits.tracked(), 1);

        drop(first);
        wait_for(&mut local, 1, "ConnectionClosed", is_closed).await;
        assert_eq!(local.behaviour().ip_limits.tracked(), 0);
        let _replacement = Remote::dial(&address).await;
        wait_for(
            &mut local,
            1,
            "replacement ConnectionEstablished",
            is_established,
        )
        .await;
    }

    #[tokio::test]
    async fn pending_inbound_ceiling_recovers_after_failed_handshakes() {
        let mut local = test_swarm(2, (8, 8), &["test".to_owned()]).await;
        let address = listen(&mut local).await;
        let stalled = vec![raw_connect(&address).await, raw_connect(&address).await];
        wait_for(&mut local, 2, "pending connection", is_incoming).await;
        assert_eq!(local.behaviour().ip_limits.tracked(), 2);

        let _rejected = raw_connect(&address).await;
        wait_for(&mut local, 1, "denied connection", is_denied).await;
        assert_eq!(local.behaviour().ip_limits.tracked(), 2);

        drop(stalled);
        wait_for(&mut local, 2, "failed handshake", is_failed_handshake).await;
        assert_eq!(local.behaviour().ip_limits.tracked(), 0);
        let _replacement = Remote::dial(&address).await;
        wait_for(
            &mut local,
            1,
            "replacement ConnectionEstablished",
            is_established,
        )
        .await;
    }

    #[tokio::test]
    async fn loopback_ip_allowance_recovers_after_handshake_failure_and_disconnect() {
        let mut local = test_swarm(8, (1, 2), &["test".to_owned()]).await;
        let address = listen(&mut local).await;
        let first = raw_connect(&address).await;
        let second = raw_connect(&address).await;
        wait_for(&mut local, 2, "pending connection", is_incoming).await;

        let _rejected = raw_connect(&address).await;
        wait_for(&mut local, 1, "per-IP denial", is_denied).await;

        drop(first);
        wait_for(&mut local, 1, "failed handshake", is_failed_handshake).await;
        let remote = Remote::dial(&address).await;
        wait_for(&mut local, 1, "ConnectionEstablished", is_established).await;
        assert_eq!(local.behaviour().ip_limits.tracked(), 2);

        let _rejected = raw_connect(&address).await;
        wait_for(&mut local, 1, "per-IP denial", is_denied).await;

        drop(remote);
        wait_for(&mut local, 1, "ConnectionClosed", is_closed).await;
        let _admitted = raw_connect(&address).await;
        wait_for(&mut local, 1, "admitted connection", is_incoming).await;
        drop(second);
    }
}
