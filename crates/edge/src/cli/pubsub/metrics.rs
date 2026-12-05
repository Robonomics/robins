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
//! Prometheus endpoint and process and transport metrics.

use axum::{
    http::{header, StatusCode},
    routing::get,
    Router,
};
use libp2p::{core::ConnectedPoint, multiaddr::Protocol};
use prometheus_client::{
    metrics::{counter::Counter, family::Family, gauge::Gauge},
    registry::Registry,
};
use std::sync::Arc;

#[derive(Clone, Debug, Hash, PartialEq, Eq, prometheus_client::encoding::EncodeLabelSet)]
struct TransportLabel {
    transport: &'static str,
}

pub(crate) struct Connections(Family<TransportLabel, Gauge>);

pub(crate) fn register_rejected_connections(registry: &mut Registry) -> Counter {
    let counter = Counter::default();
    registry.register(
        "edge_pubsub_rejected_connections",
        "Inbound connections rejected or failed during setup",
        counter.clone(),
    );
    counter
}

impl Connections {
    pub fn register(registry: &mut Registry) -> Self {
        let family = Family::default();
        registry.register(
            "edge_pubsub_connections",
            "Active connections by transport",
            family.clone(),
        );
        Self(family)
    }

    pub fn change(&self, endpoint: &ConnectedPoint, added: bool) {
        let address = match endpoint {
            ConnectedPoint::Dialer { address, .. } => address,
            ConnectedPoint::Listener { local_addr, .. } => local_addr,
        };
        let transport = if address
            .iter()
            .any(|part| matches!(part, Protocol::Ws(_) | Protocol::Wss(_)))
        {
            "websocket"
        } else {
            "tcp"
        };
        let gauge = self.0.get_or_create(&TransportLabel { transport });
        if added {
            gauge.inc();
        } else {
            gauge.dec();
        }
    }
}

pub(crate) fn register_rss(registry: &mut Registry) -> Gauge {
    let rss = Gauge::default();
    registry.register(
        "edge_pubsub_process_resident_memory_bytes",
        "Process resident memory in bytes",
        rss.clone(),
    );
    rss
}

pub(crate) async fn serve(
    listener: tokio::net::TcpListener,
    registry: Registry,
    rss: Gauge,
) -> std::io::Result<()> {
    let registry = Arc::new(registry);
    let app = Router::new().route(
        "/metrics",
        get(move || {
            let registry = Arc::clone(&registry);
            let rss = rss.clone();
            async move {
                let stats = memory_stats::memory_stats().ok_or((
                    StatusCode::INTERNAL_SERVER_ERROR,
                    "process memory statistics unavailable".to_string(),
                ))?;
                rss.set(i64::try_from(stats.physical_mem).map_err(internal_error)?);
                let mut output = String::new();
                prometheus_client::encoding::text::encode(&mut output, &registry)
                    .map_err(internal_error)?;
                Ok::<_, (StatusCode, String)>((
                    [(
                        header::CONTENT_TYPE,
                        "application/openmetrics-text; version=1.0.0; charset=utf-8",
                    )],
                    output,
                ))
            }
        }),
    );
    axum::serve(listener, app).await
}

fn internal_error(error: impl std::fmt::Display) -> (StatusCode, String) {
    (StatusCode::INTERNAL_SERVER_ERROR, error.to_string())
}
