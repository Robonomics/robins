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
//! Connectivity Protocol transport frames v1, shared by the radio transports.
//!
//! Meshtastic v1 (`src/protobufs/transport/meshtastic/v1.md` §7-9, §14) and
//! MeshCore v1 (`src/protobufs/transport/meshcore/v1.md` §6-8) use one control
//! byte, one `SINGLE` and `FRAGMENT` layout, one `message_id` and one fragment
//! descriptor. They differ only in the transport MTU, which [`FrameLimits`]
//! carries; every body limit is derived from it.

use bytes::Bytes;
use sha2::{Digest, Sha256};

/// Transport version this format implements.
pub const TRANSPORT_VERSION: u8 = 1;
/// `SINGLE` control byte (`type = 00`, `version = 1`).
pub const SINGLE_CONTROL: u8 = 0x01;
/// `FRAGMENT` control byte (`type = 01`, `version = 1`).
pub const FRAGMENT_CONTROL: u8 = 0x41;
/// Length of the `SINGLE` header: the control byte.
pub const SINGLE_HEADER_LEN: usize = 1;
/// Length of the `FRAGMENT` header: control byte, message id and descriptor.
pub const FRAGMENT_HEADER_LEN: usize = 8;
/// Length of the `message_id` field, in bytes.
pub const MESSAGE_ID_LEN: usize = 6;
/// Minimum valid `fragment_count`.
pub const MIN_FRAGMENT_COUNT: u8 = 2;
/// Maximum valid `fragment_count`.
pub const MAX_FRAGMENT_COUNT: usize = 16;

/// `SHA256(raw_payload)[0:6]`, a transport-local reassembly tag.
pub type MessageId = [u8; MESSAGE_ID_LEN];

/// One validated `FRAGMENT` frame.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FragmentFrame {
    /// Reassembly tag shared by every fragment of one upper-layer payload.
    pub message_id: MessageId,
    /// Zero-based fragment position.
    pub index: u8,
    /// Total number of fragments for this payload (`2..=16`).
    pub count: u8,
    /// This fragment's exact body bytes.
    pub body: Bytes,
}

/// A structurally validated transport frame.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Frame {
    /// A complete upper-layer payload carried in one frame.
    Single(Bytes),
    /// One fragment of a multi-frame upper-layer payload.
    Fragment(FragmentFrame),
}

/// Reasons a datagram payload is not a valid transport frame.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
pub enum FrameError {
    /// The payload was empty; there is no control byte to parse.
    #[error("empty payload")]
    EmptyPayload,
    /// The control byte's version field is not `1`.
    #[error("unsupported transport version {0}")]
    UnsupportedVersion(u8),
    /// The control byte's type field is one of the two reserved values.
    #[error("reserved frame type")]
    ReservedFrameType,
    /// A `SINGLE` frame carried zero body bytes.
    #[error("empty SINGLE body")]
    EmptySingleBody,
    /// A `SINGLE` frame's body exceeded the transport limit.
    #[error("SINGLE body too large: {0} bytes")]
    SingleBodyTooLarge(usize),
    /// A `FRAGMENT` frame was shorter than [`FRAGMENT_HEADER_LEN`].
    #[error("truncated FRAGMENT header: {0} bytes (min {FRAGMENT_HEADER_LEN})")]
    TruncatedFragmentHeader(usize),
    /// The descriptor decoded to a `fragment_count` outside `2..=16`.
    #[error("invalid fragment_count {0}")]
    InvalidFragmentCount(u8),
    /// The descriptor's `fragment_index` was `>= fragment_count`.
    #[error("fragment_index {index} out of bounds for fragment_count {count}")]
    FragmentIndexOutOfBounds {
        /// Decoded zero-based fragment index.
        index: u8,
        /// Decoded fragment count.
        count: u8,
    },
    /// A `FRAGMENT` body was empty or exceeded the transport limit.
    #[error("fragment body length {0} out of bounds")]
    FragmentBodyOutOfBounds(usize),
    /// A non-final fragment's body was shorter than the transport limit.
    #[error(
        "non-final fragment_index {index} of fragment_count {count} has short body length {len}"
    )]
    NonFinalFragmentShort {
        /// Decoded zero-based fragment index.
        index: u8,
        /// Decoded fragment count.
        count: u8,
        /// Actual body length.
        len: usize,
    },
}

/// Reasons a payload cannot be encoded as transport frames.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
pub enum EncodeError {
    /// There is nothing to send.
    #[error("empty payload")]
    EmptyPayload,
    /// The payload needs more fragments than the descriptor can express.
    #[error("payload requires {0} fragments, exceeding the maximum of {MAX_FRAGMENT_COUNT}")]
    TooManyFragments(usize),
}

/// The transport-level `message_id` of `raw_payload`.
pub fn message_id(raw_payload: &[u8]) -> MessageId {
    let digest = Sha256::digest(raw_payload);
    let mut id: MessageId = [0u8; MESSAGE_ID_LEN];
    id.copy_from_slice(&digest[..MESSAGE_ID_LEN]);
    id
}

/// Frame size limits of one transport, derived from its datagram MTU.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct FrameLimits {
    mtu: usize,
}

impl FrameLimits {
    /// Limits for a transport whose datagram payload holds at most `mtu` bytes.
    pub const fn from_mtu(mtu: usize) -> Self {
        assert!(
            mtu > FRAGMENT_HEADER_LEN,
            "mtu must fit a fragment header and body"
        );
        Self { mtu }
    }

    /// Largest upper-layer payload carried by one `SINGLE` frame.
    pub const fn max_single_body(self) -> usize {
        self.mtu - SINGLE_HEADER_LEN
    }

    /// Size of every non-final fragment body, and the limit for the final one.
    pub const fn max_fragment_body(self) -> usize {
        self.mtu - FRAGMENT_HEADER_LEN
    }

    /// Largest payload that fragmentation can carry.
    pub const fn max_reassembled_bytes(self) -> usize {
        MAX_FRAGMENT_COUNT * self.max_fragment_body()
    }

    /// Parse and validate one datagram payload as a transport frame.
    pub fn parse(self, payload: Bytes) -> Result<Frame, FrameError> {
        let control = *payload.first().ok_or(FrameError::EmptyPayload)?;
        let version = control & 0x3f;
        if version != TRANSPORT_VERSION {
            return Err(FrameError::UnsupportedVersion(version));
        }
        match control >> 6 {
            0b00 => self.parse_single(payload),
            0b01 => self.parse_fragment(payload),
            _ => Err(FrameError::ReservedFrameType),
        }
    }

    fn parse_single(self, payload: Bytes) -> Result<Frame, FrameError> {
        let body = payload.slice(SINGLE_HEADER_LEN..);
        if body.is_empty() {
            return Err(FrameError::EmptySingleBody);
        }
        if body.len() > self.max_single_body() {
            return Err(FrameError::SingleBodyTooLarge(body.len()));
        }
        Ok(Frame::Single(body))
    }

    fn parse_fragment(self, payload: Bytes) -> Result<Frame, FrameError> {
        if payload.len() < FRAGMENT_HEADER_LEN {
            return Err(FrameError::TruncatedFragmentHeader(payload.len()));
        }

        let mut message_id: MessageId = [0u8; MESSAGE_ID_LEN];
        message_id.copy_from_slice(&payload[1..1 + MESSAGE_ID_LEN]);

        let descriptor = payload[1 + MESSAGE_ID_LEN];
        let count = (descriptor >> 4) + 1;
        let index = descriptor & 0x0f;

        if !(MIN_FRAGMENT_COUNT..=MAX_FRAGMENT_COUNT as u8).contains(&count) {
            return Err(FrameError::InvalidFragmentCount(count));
        }
        if index >= count {
            return Err(FrameError::FragmentIndexOutOfBounds { index, count });
        }

        let body = payload.slice(FRAGMENT_HEADER_LEN..);
        if body.is_empty() || body.len() > self.max_fragment_body() {
            return Err(FrameError::FragmentBodyOutOfBounds(body.len()));
        }
        if index < count - 1 && body.len() != self.max_fragment_body() {
            return Err(FrameError::NonFinalFragmentShort {
                index,
                count,
                len: body.len(),
            });
        }

        Ok(Frame::Fragment(FragmentFrame {
            message_id,
            index,
            count,
            body,
        }))
    }

    /// Encode `raw_payload` into the datagram payloads that carry it, one per
    /// datagram. Never truncates.
    pub fn encode(self, raw_payload: &[u8]) -> Result<Vec<Vec<u8>>, EncodeError> {
        if raw_payload.is_empty() {
            return Err(EncodeError::EmptyPayload);
        }

        if raw_payload.len() <= self.max_single_body() {
            let mut frame = Vec::with_capacity(SINGLE_HEADER_LEN + raw_payload.len());
            frame.push(SINGLE_CONTROL);
            frame.extend_from_slice(raw_payload);
            return Ok(vec![frame]);
        }

        let chunks: Vec<&[u8]> = raw_payload.chunks(self.max_fragment_body()).collect();
        if chunks.len() > MAX_FRAGMENT_COUNT {
            return Err(EncodeError::TooManyFragments(chunks.len()));
        }
        let count = chunks.len() as u8;
        let id = message_id(raw_payload);

        Ok(chunks
            .into_iter()
            .enumerate()
            .map(|(index, body)| {
                let descriptor = ((count - 1) << 4) | index as u8;
                let mut frame = Vec::with_capacity(FRAGMENT_HEADER_LEN + body.len());
                frame.push(FRAGMENT_CONTROL);
                frame.extend_from_slice(&id);
                frame.push(descriptor);
                frame.extend_from_slice(body);
                frame
            })
            .collect())
    }
}
