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
//! Limit inbound connections by their transport-level source address.

use libp2p::{
    core::{transport::PortUse, Endpoint},
    multiaddr::Protocol,
    swarm::{
        dummy, ConnectionDenied, ConnectionId, FromSwarm, NetworkBehaviour, THandler,
        THandlerInEvent, THandlerOutEvent, ToSwarm,
    },
    Multiaddr, PeerId,
};
use std::{
    collections::HashMap,
    convert::Infallible,
    net::IpAddr,
    task::{Context, Poll},
};

pub(crate) struct InboundIpLimit {
    max: usize,
    connections: HashMap<ConnectionId, IpAddr>,
}

impl InboundIpLimit {
    pub fn new(max: usize) -> Self {
        Self {
            max,
            connections: HashMap::new(),
        }
    }

    fn reserve(&mut self, id: ConnectionId, addr: &Multiaddr) -> Result<(), ConnectionDenied> {
        let ip = addr
            .iter()
            .find_map(|part| match part {
                Protocol::Ip4(ip) => Some(IpAddr::V4(ip)),
                Protocol::Ip6(ip) => Some(
                    ip.to_ipv4_mapped()
                        .map(IpAddr::V4)
                        .unwrap_or(IpAddr::V6(ip)),
                ),
                _ => None,
            })
            .ok_or_else(|| {
                ConnectionDenied::new(std::io::Error::other(
                    "incoming connection has no IP address",
                ))
            })?;
        if self
            .connections
            .values()
            .filter(|existing| **existing == ip)
            .count()
            >= self.max
        {
            return Err(ConnectionDenied::new(std::io::Error::other(
                "inbound per-IP connection limit exceeded",
            )));
        }
        self.connections.insert(id, ip);
        Ok(())
    }
}

impl NetworkBehaviour for InboundIpLimit {
    type ConnectionHandler = dummy::ConnectionHandler;
    type ToSwarm = Infallible;

    fn handle_pending_inbound_connection(
        &mut self,
        id: ConnectionId,
        _: &Multiaddr,
        remote: &Multiaddr,
    ) -> Result<(), ConnectionDenied> {
        self.reserve(id, remote)
    }

    fn handle_established_inbound_connection(
        &mut self,
        _: ConnectionId,
        _: PeerId,
        _: &Multiaddr,
        _: &Multiaddr,
    ) -> Result<THandler<Self>, ConnectionDenied> {
        Ok(dummy::ConnectionHandler)
    }

    fn handle_established_outbound_connection(
        &mut self,
        _: ConnectionId,
        _: PeerId,
        _: &Multiaddr,
        _: Endpoint,
        _: PortUse,
    ) -> Result<THandler<Self>, ConnectionDenied> {
        Ok(dummy::ConnectionHandler)
    }

    fn on_swarm_event(&mut self, event: FromSwarm) {
        match event {
            FromSwarm::ConnectionClosed(event) => {
                self.connections.remove(&event.connection_id);
            }
            FromSwarm::ListenFailure(event) => {
                self.connections.remove(&event.connection_id);
            }
            _ => {}
        }
    }

    fn on_connection_handler_event(
        &mut self,
        _: PeerId,
        _: ConnectionId,
        event: THandlerOutEvent<Self>,
    ) {
        match event {}
    }

    fn poll(&mut self, _: &mut Context<'_>) -> Poll<ToSwarm<Self::ToSwarm, THandlerInEvent<Self>>> {
        Poll::Pending
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn counts_pending_connections_and_normalizes_mapped_addresses() {
        let mut limit = InboundIpLimit::new(1);
        let first = ConnectionId::new_unchecked(1);
        let second = ConnectionId::new_unchecked(2);
        limit
            .reserve(first, &"/ip4/192.0.2.1/tcp/42".parse().unwrap())
            .unwrap();
        assert!(limit
            .reserve(second, &"/ip6/::ffff:192.0.2.1/tcp/43".parse().unwrap())
            .is_err());
        limit.connections.remove(&first);
        assert!(limit
            .reserve(second, &"/ip4/192.0.2.1/tcp/43".parse().unwrap())
            .is_ok());
    }
}
