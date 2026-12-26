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
//! MeshCore companion radio ingress transport.
//!
//! Receives Connectivity Protocol frames carried in MeshCore group channel
//! datagrams (`src/protobufs/transport/meshcore/v1.md`) from a companion radio
//! on USB serial. [`companion`] and [`reassembly`] are pure; this module owns
//! the serial session, the reconnect loop and the hand-off to the pipeline.
//! Like the other adapters it verifies nothing about the envelope.

pub mod companion;
pub mod reassembly;

use super::frame::{Frame, FrameLimits};
use super::{Ingress, IngressMessage, IngressSender, Transport, TransportMetadata};
use crate::config::MeshCoreConfig;
use crate::observability::metrics::{
    INGRESS_RECEIVED_TOTAL, MESHCORE_CONNECTION_UP, MESHCORE_FRAMES_INVALID_TOTAL,
    MESHCORE_PACKETS_IGNORED_TOTAL, MESHCORE_PACKETS_RECEIVED_TOTAL,
    MESHCORE_REASSEMBLY_ALTERNATIVES_DROPPED_TOTAL, MESHCORE_REASSEMBLY_COMPLETED_TOTAL,
    MESHCORE_REASSEMBLY_CONFLICTS_KEPT_TOTAL, MESHCORE_REASSEMBLY_EVICTED_TOTAL,
    MESHCORE_REASSEMBLY_EXPIRED_TOTAL, MESHCORE_REASSEMBLY_PENDING,
    MESHCORE_REASSEMBLY_STARTED_TOTAL, MESHCORE_RECONNECTS_TOTAL, VALIDATION_REJECTED_TOTAL,
};
use crate::protocol::{decode_envelope, SensorId};
use crate::shutdown::ShutdownSignal;
use anyhow::Context;
use async_trait::async_trait;
use bytes::Bytes;
use companion::{ChannelData, ChannelName, ChannelSecret, Command, FrameDecoder, RadioFrame};
use reassembly::{Completion, Outcome, Placement, Reassembler, ReassemblerConfig};
use std::io;
use std::time::{Duration, Instant, SystemTime};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

/// MeshCore v1 frame limits: a group datagram carries at most 165 bytes (§5).
pub const FRAME_LIMITS: FrameLimits = FrameLimits::from_mtu(165);

/// `examples/companion_radio/main.cpp:140`.
const SERIAL_BAUD: u32 = 115_200;
/// `docs/companion_protocol.md:123`: commands are answered within 5 seconds.
const REPLY_TIMEOUT: Duration = Duration::from_secs(5);
const TICK: Duration = Duration::from_secs(5);

struct ChannelProvision {
    name: ChannelName,
    secret: ChannelSecret,
}

/// MeshCore companion radio serial ingress adapter.
pub struct MeshCoreIngress {
    config: MeshCoreConfig,
    device: String,
    provision: Option<ChannelProvision>,
}

impl MeshCoreIngress {
    /// Build the adapter from a validated `[meshcore]` section, reading the
    /// channel secret file when channel provisioning is configured.
    pub fn new(config: MeshCoreConfig) -> anyhow::Result<Self> {
        let device = config
            .device
            .clone()
            .context("meshcore.enabled = true requires meshcore.device")?;
        let provision = match (&config.channel_name, &config.channel_secret_file) {
            (Some(name), Some(path)) => {
                let name = ChannelName::new(name).context("meshcore.channel_name")?;
                let text = std::fs::read_to_string(path).with_context(|| {
                    format!("failed to read meshcore channel secret {}", path.display())
                })?;
                let secret = ChannelSecret::from_hex(&text)
                    .with_context(|| format!("meshcore channel secret {}", path.display()))?;
                Some(ChannelProvision { name, secret })
            }
            _ => None,
        };
        Ok(Self {
            config,
            device,
            provision,
        })
    }
}

#[async_trait]
impl Ingress for MeshCoreIngress {
    fn transport(&self) -> Transport {
        Transport::MeshCore
    }

    async fn run(self: Box<Self>, tx: IngressSender, shutdown: ShutdownSignal) -> io::Result<()> {
        run_reconnect_loop(&self, tx, shutdown).await;
        Ok(())
    }
}

impl From<&MeshCoreConfig> for ReassemblerConfig {
    fn from(config: &MeshCoreConfig) -> Self {
        Self {
            max_pending: config.max_pending,
            idle_timeout: Duration::from_secs(config.reassembly_timeout_secs),
            absolute_timeout: Duration::from_secs(config.reassembly_absolute_timeout_secs),
        }
    }
}

#[derive(Debug, PartialEq, Eq)]
enum SessionEnd {
    Shutdown,
    Disconnected,
}

async fn run_reconnect_loop(
    ingress: &MeshCoreIngress,
    tx: IngressSender,
    mut shutdown: ShutdownSignal,
) {
    let device = ingress.device.as_str();
    let min_backoff = Duration::from_secs(ingress.config.reconnect_min_secs.max(1));
    let max_backoff = Duration::from_secs(ingress.config.reconnect_max_secs).max(min_backoff);
    let mut backoff = min_backoff;

    while !shutdown.is_triggered() {
        let (ended, connected) = match meshtastic::utils::stream::build_serial_stream(
            device.to_string(),
            Some(SERIAL_BAUD),
            None,
            None,
        ) {
            Ok(port) => serve_session(port.stream, ingress, &tx, &mut shutdown).await,
            Err(err) => {
                tracing::warn!(%err, device, "failed to open meshcore serial device");
                (SessionEnd::Disconnected, false)
            }
        };
        if connected {
            backoff = min_backoff;
        }
        if ended == SessionEnd::Shutdown {
            return;
        }
        metrics::counter!(MESHCORE_RECONNECTS_TOTAL).increment(1);
        tracing::warn!(
            device,
            backoff_secs = backoff.as_secs(),
            "meshcore serial session ended; reconnecting"
        );
        tokio::select! {
            _ = tokio::time::sleep(backoff) => {}
            _ = shutdown.recv() => return,
        }
        backoff = (backoff * 2).min(max_backoff);
    }
}

struct Link<S> {
    stream: S,
    decoder: FrameDecoder,
    buf: [u8; 512],
}

impl<S: AsyncRead + AsyncWrite + Unpin> Link<S> {
    async fn send(&mut self, command: Command<'_>) -> io::Result<()> {
        tokio::time::timeout(REPLY_TIMEOUT, async {
            self.stream.write_all(&command.encode()).await?;
            self.stream.flush().await
        })
        .await
        .map_err(|_| {
            io::Error::new(io::ErrorKind::TimedOut, "companion radio write timed out")
        })?
    }

    async fn recv(&mut self) -> io::Result<RadioFrame> {
        loop {
            while let Some(frame) = self.decoder.next_frame() {
                match companion::parse_radio_frame(frame) {
                    Ok(frame) => return Ok(frame),
                    Err(err) => tracing::warn!(%err, "malformed meshcore companion frame"),
                }
            }
            let n = self.stream.read(&mut self.buf).await?;
            if n == 0 {
                return Err(io::ErrorKind::UnexpectedEof.into());
            }
            self.decoder.push(&self.buf[..n]);
        }
    }

    async fn request<T>(
        &mut self,
        command: Command<'_>,
        reply: impl Fn(RadioFrame) -> Option<T>,
    ) -> io::Result<T> {
        self.send(command).await?;
        tokio::time::timeout(REPLY_TIMEOUT, async {
            loop {
                if let Some(value) = reply(self.recv().await?) {
                    return Ok(value);
                }
            }
        })
        .await
        .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "companion radio did not reply"))?
    }
}

async fn handshake<S: AsyncRead + AsyncWrite + Unpin>(
    link: &mut Link<S>,
    ingress: &MeshCoreIngress,
) -> io::Result<companion::SelfInfo> {
    let info = link
        .request(Command::AppStart, |frame| match frame {
            RadioFrame::SelfInfo(info) => Some(info),
            _ => None,
        })
        .await?;
    if let Some(channel) = &ingress.provision {
        let channel_idx = ingress.config.channel_idx;
        let command = Command::SetChannel {
            channel_idx,
            name: &channel.name,
            secret: &channel.secret,
        };
        link.request(command, |frame| match frame {
            RadioFrame::Ok => Some(Ok(())),
            RadioFrame::Err { code } => Some(Err(code)),
            _ => None,
        })
        .await?
        .map_err(|code| {
            io::Error::other(format!(
                "radio refused channel slot {channel_idx} with error code {code}"
            ))
        })?;
    }
    Ok(info)
}

async fn serve_session<S: AsyncRead + AsyncWrite + Unpin>(
    stream: S,
    ingress: &MeshCoreIngress,
    tx: &IngressSender,
    shutdown: &mut ShutdownSignal,
) -> (SessionEnd, bool) {
    let device = ingress.device.as_str();
    let mut link = Link {
        stream,
        decoder: FrameDecoder::default(),
        buf: [0; 512],
    };
    let info = tokio::select! {
        _ = shutdown.recv() => return (SessionEnd::Shutdown, false),
        result = handshake(&mut link, ingress) => match result {
            Ok(info) => info,
            Err(err) => {
                tracing::warn!(%err, device, "meshcore companion handshake failed");
                return (SessionEnd::Disconnected, false);
            }
        },
    };
    metrics::gauge!(MESHCORE_CONNECTION_UP).set(1.0);
    tracing::info!(
        device,
        node = info.name,
        freq_khz = info.freq_khz,
        bw_hz = info.bw_hz,
        sf = info.sf,
        cr = info.cr,
        channel_idx = ingress.config.channel_idx,
        channel_provisioned = ingress.provision.is_some(),
        "meshcore companion session established"
    );

    let ended = receive(&mut link, &ingress.config, tx, shutdown).await;

    metrics::gauge!(MESHCORE_REASSEMBLY_PENDING).set(0.0);
    metrics::gauge!(MESHCORE_CONNECTION_UP).set(0.0);
    tracing::info!(device, "meshcore companion session closed");
    (ended, true)
}

async fn receive<S: AsyncRead + AsyncWrite + Unpin>(
    link: &mut Link<S>,
    config: &MeshCoreConfig,
    tx: &IngressSender,
    shutdown: &mut ShutdownSignal,
) -> SessionEnd {
    let mut reassembler = Reassembler::new(ReassemblerConfig::from(config));
    let mut tick = tokio::time::interval_at(tokio::time::Instant::now() + TICK, TICK);
    let mut sync_sent: Option<Instant> = None;
    let mut sync_due = true;

    loop {
        if sync_due {
            if let Err(err) = link.send(Command::SyncNextMessage).await {
                tracing::warn!(%err, "meshcore serial write failed");
                return SessionEnd::Disconnected;
            }
            sync_sent = Some(Instant::now());
        }

        let mut message = None;
        sync_due = tokio::select! {
            _ = shutdown.recv() => return SessionEnd::Shutdown,
            _ = tick.tick() => {
                let now = Instant::now();
                let expired = reassembler.sweep_expired(now);
                metrics::counter!(MESHCORE_REASSEMBLY_EXPIRED_TOTAL).increment(expired as u64);
                metrics::gauge!(MESHCORE_REASSEMBLY_PENDING).set(reassembler.pending_len() as f64);
                // docs/companion_protocol.md:433 asks hosts to poll as well as
                // react to the push, which also recovers a lost reply.
                sync_sent.is_none_or(|at| now.duration_since(at) >= REPLY_TIMEOUT)
            }
            frame = link.recv() => match frame {
                Err(err) => {
                    tracing::warn!(%err, "meshcore serial read failed");
                    return SessionEnd::Disconnected;
                }
                Ok(RadioFrame::MessagesWaiting) => sync_sent.is_none(),
                Ok(RadioFrame::NoMoreMessages) => {
                    sync_sent = None;
                    false
                }
                Ok(RadioFrame::QueuedText) => true,
                Ok(RadioFrame::ChannelData(data)) => {
                    let now = Instant::now();
                    let expired = reassembler.sweep_expired(now);
                    metrics::counter!(MESHCORE_REASSEMBLY_EXPIRED_TOTAL).increment(expired as u64);
                    message = handle_datagram(config, &mut reassembler, now, data);
                    metrics::gauge!(MESHCORE_REASSEMBLY_PENDING).set(reassembler.pending_len() as f64);
                    true
                }
                Ok(_) => false,
            },
        };

        if let Some(message) = message {
            tokio::select! {
                _ = shutdown.recv() => return SessionEnd::Shutdown,
                sent = tx.send(message) => if sent.is_err() {
                    return SessionEnd::Shutdown;
                },
            }
        }
    }
}

fn handle_datagram(
    config: &MeshCoreConfig,
    reassembler: &mut Reassembler,
    now: Instant,
    data: ChannelData,
) -> Option<IngressMessage> {
    let channel_idx = data.channel_idx;
    if channel_idx != config.channel_idx || data.data_type != config.data_type {
        metrics::counter!(MESHCORE_PACKETS_IGNORED_TOTAL).increment(1);
        return None;
    }
    metrics::counter!(MESHCORE_PACKETS_RECEIVED_TOTAL).increment(1);

    let raw_envelope = match FRAME_LIMITS.parse(data.data) {
        Ok(Frame::Single(bytes)) => bytes,
        Ok(Frame::Fragment(fragment)) => reassemble(reassembler, now, channel_idx, fragment)?,
        Err(err) => {
            metrics::counter!(MESHCORE_FRAMES_INVALID_TOTAL).increment(1);
            tracing::warn!(channel_idx, %err, "invalid meshcore transport frame");
            return None;
        }
    };

    let envelope = match decode_envelope(&raw_envelope) {
        Ok(envelope) => envelope,
        Err(err) => {
            metrics::counter!(
                VALIDATION_REJECTED_TOTAL,
                "transport" => Transport::MeshCore.as_str(),
                "stage" => "decode",
            )
            .increment(1);
            tracing::warn!(channel_idx, %err, "meshcore envelope failed structural decode");
            return None;
        }
    };

    metrics::counter!(
        INGRESS_RECEIVED_TOTAL,
        "transport" => Transport::MeshCore.as_str(),
    )
    .increment(1);
    let (snr_db, path_len) = (data.snr_db, data.path_len);
    match SensorId::from_slice(&envelope.sensor_id) {
        Ok(sensor_id) => tracing::info!(
            %sensor_id,
            channel_idx,
            snr_db,
            path_len,
            "accepted telemetry envelope over meshcore"
        ),
        Err(_) => tracing::info!(
            channel_idx,
            snr_db,
            path_len,
            "accepted telemetry envelope over meshcore (unparsable sensor id)"
        ),
    }

    Some(IngressMessage {
        envelope,
        raw_envelope,
        transport: TransportMetadata::meshcore(channel_idx, snr_db, path_len),
        received_at: SystemTime::now(),
    })
}

fn reassemble(
    reassembler: &mut Reassembler,
    now: Instant,
    channel_idx: u8,
    fragment: super::frame::FragmentFrame,
) -> Option<Bytes> {
    let message_id = hex::encode(fragment.message_id);
    match reassembler.accept(now, channel_idx, fragment) {
        Outcome::Stored {
            placement,
            completion,
        } => {
            match placement {
                Placement::NewAssembly { evicted } => {
                    metrics::counter!(MESHCORE_REASSEMBLY_STARTED_TOTAL).increment(1);
                    if evicted {
                        metrics::counter!(MESHCORE_REASSEMBLY_EVICTED_TOTAL).increment(1);
                        tracing::warn!(
                            channel_idx,
                            "meshcore reassembly table full; evicted the oldest assembly"
                        );
                    }
                }
                Placement::Alternative => {
                    metrics::counter!(MESHCORE_REASSEMBLY_CONFLICTS_KEPT_TOTAL).increment(1);
                    tracing::warn!(
                        channel_idx,
                        message_id,
                        "conflicting meshcore fragment kept as an alternative"
                    );
                }
                Placement::Replaced => {
                    metrics::counter!(MESHCORE_REASSEMBLY_ALTERNATIVES_DROPPED_TOTAL).increment(1);
                    tracing::warn!(
                        channel_idx,
                        message_id,
                        "alternative limits reached; conflicting meshcore fragment displaced the oldest body"
                    );
                }
                Placement::EmptyIndex | Placement::Resolved => {}
            }
            match completion {
                Completion::Incomplete => None,
                Completion::Unmatched => {
                    tracing::warn!(
                        channel_idx,
                        message_id,
                        "meshcore fragments do not reassemble to their message_id"
                    );
                    None
                }
                Completion::Complete(payload) => {
                    metrics::counter!(MESHCORE_REASSEMBLY_COMPLETED_TOTAL).increment(1);
                    Some(payload)
                }
            }
        }
        Outcome::TooManyFragments => {
            metrics::counter!(MESHCORE_FRAMES_INVALID_TOTAL).increment(1);
            tracing::debug!(
                channel_idx,
                message_id,
                "meshcore fragment count above 4 rejected"
            );
            None
        }
        Outcome::Duplicate | Outcome::Suppressed => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ingress::frame::FrameError;
    use crate::ingress::MeshCoreLink;
    use crate::protocol::{encode_envelope, sign_message, SensorIdentity, SignOptions};
    use crate::shutdown::ShutdownController;
    use tokio::io::DuplexStream;
    use tokio::sync::mpsc;

    const CHANNEL: u8 = 2;
    const DATA_TYPE: u16 = 0xff52;

    fn config() -> MeshCoreConfig {
        MeshCoreConfig {
            enabled: true,
            device: Some("/dev/null".to_string()),
            channel_idx: CHANNEL,
            ..MeshCoreConfig::default()
        }
    }

    fn ingress(provision: Option<ChannelProvision>) -> MeshCoreIngress {
        MeshCoreIngress {
            config: config(),
            device: "/dev/null".to_string(),
            provision,
        }
    }

    fn envelope(message_len: usize) -> Vec<u8> {
        let identity = SensorIdentity::from_secret_bytes(&[3u8; 32]);
        let envelope = sign_message(&identity, &vec![0x42; message_len], SignOptions::default());
        encode_envelope(&envelope)
    }

    fn datagram(channel_idx: u8, data_type: u16, path_len: u8, data: &[u8]) -> ChannelData {
        ChannelData {
            snr_db: 5.25,
            channel_idx,
            path_len,
            data_type,
            data: Bytes::copy_from_slice(data),
        }
    }

    fn reassembler() -> Reassembler {
        Reassembler::new(ReassemblerConfig::from(&config()))
    }

    #[test]
    fn frame_limits_follow_the_165_byte_group_datagram() {
        assert_eq!(FRAME_LIMITS.max_single_body(), 164);
        assert_eq!(FRAME_LIMITS.max_fragment_body(), 157);
        assert_eq!(FRAME_LIMITS.max_reassembled_bytes(), 2512);
        assert_eq!(FRAME_LIMITS.encode(&[7; 164]).unwrap().len(), 1);
        let frames = FRAME_LIMITS.encode(&[7; 165]).unwrap();
        assert_eq!(frames.iter().map(Vec::len).collect::<Vec<_>>(), [165, 16]);

        let mut single = vec![0x01];
        single.extend_from_slice(&[7; 165]);
        assert_eq!(
            FRAME_LIMITS.parse(Bytes::from(single)),
            Err(FrameError::SingleBodyTooLarge(165))
        );
        let mut fragment = vec![0x41, 1, 2, 3, 4, 5, 6, 0x11];
        fragment.extend_from_slice(&[7; 158]);
        assert_eq!(
            FRAME_LIMITS.parse(Bytes::from(fragment)),
            Err(FrameError::FragmentBodyOutOfBounds(158))
        );
    }

    #[test]
    fn single_frame_envelope_is_accepted_with_link_metadata() {
        let raw = envelope(16);
        let frames = FRAME_LIMITS.encode(&raw).unwrap();
        assert_eq!(frames.len(), 1);

        let message = handle_datagram(
            &config(),
            &mut reassembler(),
            Instant::now(),
            datagram(CHANNEL, DATA_TYPE, 0xff, &frames[0]),
        )
        .expect("accepted");
        assert_eq!(message.raw_envelope.as_ref(), raw.as_slice());
        assert_eq!(message.transport.transport, Transport::MeshCore);
        assert_eq!(message.transport.peer, None);
        assert_eq!(
            message.transport.link,
            Some(MeshCoreLink {
                channel_idx: CHANNEL,
                snr_db: 5.25,
                path_len: 0xff,
            })
        );
    }

    #[test]
    fn other_channels_and_data_types_are_ignored() {
        let frames = FRAME_LIMITS.encode(&envelope(16)).unwrap();
        let mut r = reassembler();
        let now = Instant::now();
        for data in [
            datagram(0, DATA_TYPE, 0, &frames[0]),
            datagram(CHANNEL, 0xffff, 0, &frames[0]),
        ] {
            assert!(handle_datagram(&config(), &mut r, now, data).is_none());
        }
    }

    #[test]
    fn malformed_envelope_never_reaches_the_pipeline() {
        let data = datagram(CHANNEL, DATA_TYPE, 0, &[0x01, 0xff, 0xff, 0xff]);
        assert!(handle_datagram(&config(), &mut reassembler(), Instant::now(), data).is_none());
    }

    #[test]
    fn urban_sized_envelope_arrives_in_two_fragments() {
        let raw = envelope(94);
        assert_eq!(raw.len(), 214);
        let frames = FRAME_LIMITS.encode(&raw).unwrap();
        assert_eq!(frames.len(), 2);
        let mut r = reassembler();
        let now = Instant::now();

        assert!(handle_datagram(
            &config(),
            &mut r,
            now,
            datagram(CHANNEL, DATA_TYPE, 1, &frames[1])
        )
        .is_none());
        let message = handle_datagram(
            &config(),
            &mut r,
            now,
            datagram(CHANNEL, DATA_TYPE, 2, &frames[0]),
        )
        .expect("reassembled");
        assert_eq!(message.raw_envelope.as_ref(), raw.as_slice());
    }

    fn radio_frame(body: &[u8]) -> Vec<u8> {
        let mut out = vec![b'>'];
        out.extend_from_slice(&(body.len() as u16).to_le_bytes());
        out.extend_from_slice(body);
        out
    }

    fn self_info() -> Vec<u8> {
        let mut body = vec![0x05, 1, 10, 22];
        body.extend_from_slice(&[0u8; 44]);
        body.extend_from_slice(&869_618u32.to_le_bytes());
        body.extend_from_slice(&62_500u32.to_le_bytes());
        body.extend_from_slice(&[8, 8]);
        body.extend_from_slice(b"BD0B3643");
        radio_frame(&body)
    }

    fn channel_data_recv(path_len: u8, data: &[u8]) -> Vec<u8> {
        let mut body = vec![0x1b, 21, 0, 0, CHANNEL, path_len];
        body.extend_from_slice(&DATA_TYPE.to_le_bytes());
        body.push(data.len() as u8);
        body.extend_from_slice(data);
        radio_frame(&body)
    }

    /// A companion radio on the other end of a pipe: answers APP_START,
    /// SET_CHANNEL and SYNC_NEXT_MESSAGE from its queue, pushes MSG_WAITING
    /// for every delivery, and reports each host command it reads.
    async fn fake_radio(
        stream: DuplexStream,
        set_channel_reply: Vec<u8>,
        mut deliveries: mpsc::UnboundedReceiver<Vec<u8>>,
        commands: mpsc::UnboundedSender<Vec<u8>>,
    ) {
        let (mut reader, mut writer) = tokio::io::split(stream);
        let (host_tx, mut host_rx) = mpsc::unbounded_channel::<Vec<u8>>();
        tokio::spawn(async move {
            loop {
                let mut header = [0u8; 3];
                if reader.read_exact(&mut header).await.is_err() {
                    return;
                }
                assert_eq!(header[0], b'<');
                let mut body = vec![0u8; usize::from(u16::from_le_bytes([header[1], header[2]]))];
                if reader.read_exact(&mut body).await.is_err() || host_tx.send(body).is_err() {
                    return;
                }
            }
        });

        let mut queue = std::collections::VecDeque::new();
        loop {
            tokio::select! {
                command = host_rx.recv() => {
                    let Some(command) = command else { return };
                    let reply = match command[0] {
                        0x01 => self_info(),
                        0x20 => set_channel_reply.clone(),
                        0x0a => queue.pop_front().unwrap_or_else(|| radio_frame(&[0x0a])),
                        other => panic!("unexpected command 0x{other:02x}"),
                    };
                    let _ = commands.send(command);
                    if writer.write_all(&reply).await.is_err() {
                        return;
                    }
                }
                delivery = deliveries.recv() => {
                    let Some(frame) = delivery else { return };
                    queue.push_back(frame);
                    if writer.write_all(&radio_frame(&[0x83])).await.is_err() {
                        return;
                    }
                }
            }
        }
    }

    async fn next<T>(rx: &mut mpsc::UnboundedReceiver<T>) -> Option<T> {
        tokio::time::timeout(Duration::from_secs(2), rx.recv())
            .await
            .expect("fake radio stalled")
    }

    async fn ended(session: tokio::task::JoinHandle<(SessionEnd, bool)>) -> (SessionEnd, bool) {
        tokio::time::timeout(Duration::from_secs(2), session)
            .await
            .expect("session did not end")
            .unwrap()
    }

    struct Harness {
        deliveries: mpsc::UnboundedSender<Vec<u8>>,
        commands: mpsc::UnboundedReceiver<Vec<u8>>,
        messages: mpsc::Receiver<IngressMessage>,
        controller: ShutdownController,
        session: tokio::task::JoinHandle<(SessionEnd, bool)>,
    }

    fn start(provision: Option<ChannelProvision>, set_channel_reply: &[u8]) -> Harness {
        let (host, radio) = tokio::io::duplex(4096);
        let (deliveries, deliveries_rx) = mpsc::unbounded_channel();
        let (commands_tx, commands) = mpsc::unbounded_channel();
        tokio::spawn(fake_radio(
            radio,
            radio_frame(set_channel_reply),
            deliveries_rx,
            commands_tx,
        ));
        let (tx, messages) = crate::ingress::channel(8);
        let controller = ShutdownController::new();
        let mut shutdown = controller.subscribe();
        let ingress = ingress(provision);
        let session =
            tokio::spawn(async move { serve_session(host, &ingress, &tx, &mut shutdown).await });
        Harness {
            deliveries,
            commands,
            messages,
            controller,
            session,
        }
    }

    fn provision() -> ChannelProvision {
        ChannelProvision {
            name: ChannelName::new("urban").unwrap(),
            secret: ChannelSecret::from_hex("000102030405060708090a0b0c0d0e0f").unwrap(),
        }
    }

    #[tokio::test]
    async fn session_provisions_the_channel_drains_and_reassembles_a_flooded_envelope() {
        let mut h = start(Some(provision()), &[0x00]);
        assert_eq!(next(&mut h.commands).await.unwrap()[0], 0x01);
        let set_channel = next(&mut h.commands).await.unwrap();
        assert_eq!(set_channel.len(), 50);
        assert_eq!(&set_channel[..2], &[0x20, CHANNEL]);
        assert_eq!(next(&mut h.commands).await.unwrap(), [0x0a]);

        let raw = envelope(94);
        let frames = FRAME_LIMITS.encode(&raw).unwrap();
        for (path_len, frame) in [(1, &frames[1]), (3, &frames[1]), (2, &frames[0])] {
            h.deliveries
                .send(channel_data_recv(path_len, frame))
                .unwrap();
        }

        let message = tokio::time::timeout(Duration::from_secs(2), h.messages.recv())
            .await
            .unwrap()
            .expect("reassembled envelope");
        assert_eq!(message.raw_envelope.as_ref(), raw.as_slice());
        assert_eq!(message.transport.transport, Transport::MeshCore);
        assert_eq!(message.transport.link.map(|l| l.path_len), Some(2));

        h.deliveries.send(channel_data_recv(4, &frames[0])).unwrap();
        h.deliveries.send(channel_data_recv(5, &frames[1])).unwrap();
        let single = envelope(16);
        h.deliveries
            .send(channel_data_recv(
                0xff,
                &FRAME_LIMITS.encode(&single).unwrap()[0],
            ))
            .unwrap();
        let next = tokio::time::timeout(Duration::from_secs(2), h.messages.recv())
            .await
            .unwrap()
            .expect("single-frame envelope");
        assert_eq!(next.raw_envelope.as_ref(), single.as_slice());

        h.controller.trigger();
        assert_eq!(ended(h.session).await, (SessionEnd::Shutdown, true));
    }

    #[tokio::test]
    async fn refused_channel_slot_ends_the_session_before_receiving() {
        let mut h = start(Some(provision()), &[0x01, 0x02]);
        assert_eq!(ended(h.session).await, (SessionEnd::Disconnected, false));
        assert_eq!(next(&mut h.commands).await.unwrap()[0], 0x01);
        assert_eq!(next(&mut h.commands).await.unwrap()[0], 0x20);
        assert!(next(&mut h.commands).await.is_none());
        assert!(h.messages.recv().await.is_none());
    }

    #[tokio::test]
    async fn session_without_provisioning_skips_set_channel() {
        let mut h = start(None, &[]);
        assert_eq!(next(&mut h.commands).await.unwrap()[0], 0x01);
        assert_eq!(next(&mut h.commands).await.unwrap(), [0x0a]);
        h.controller.trigger();
        assert_eq!(ended(h.session).await, (SessionEnd::Shutdown, true));
    }

    #[test]
    fn new_reads_and_validates_the_channel_secret_file() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("meshcore.key");
        let with_secret = |text: &str| {
            std::fs::write(&path, text).unwrap();
            MeshCoreIngress::new(MeshCoreConfig {
                channel_name: Some("urban".to_string()),
                channel_secret_file: Some(path.clone()),
                ..config()
            })
        };

        let ingress = with_secret("000102030405060708090a0b0c0d0e0f\n").expect("valid secret");
        assert!(ingress.provision.is_some());
        let err = with_secret("8b3387e9c5cdea6ac9e5edbaa115cd72")
            .err()
            .expect("public key");
        assert!(!format!("{err:#}").contains("8b3387e9"));
        assert!(with_secret("not hex").is_err());
        assert!(MeshCoreIngress::new(config()).unwrap().provision.is_none());
    }
}
