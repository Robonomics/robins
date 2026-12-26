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
//! The part of the MeshCore companion radio serial protocol that edge speaks.
//!
//! Byte layouts follow MeshCore at commit `a292187` (companion firmware
//! v1.19.0): serial framing in `src/helpers/ArduinoSerialInterface.cpp`, frame
//! codes and payloads in `examples/companion_radio/MyMesh.cpp`. Pure and
//! synchronous; the async shell lives in [`super`].

use bytes::{Buf, Bytes, BytesMut};

/// Largest frame either side writes (`src/helpers/BaseSerialInterface.h:5`).
pub const MAX_FRAME_SIZE: usize = 176;
/// Length of a channel secret: the firmware supports 128-bit keys only.
pub const CHANNEL_SECRET_LEN: usize = 16;
/// The firmware copies channel names into a 32-byte buffer that keeps a NUL.
pub const MAX_CHANNEL_NAME_LEN: usize = CHANNEL_NAME_FIELD_LEN - 1;

const CHANNEL_NAME_FIELD_LEN: usize = 32;
const FRAME_HEADER_LEN: usize = 3;
const HOST_TO_RADIO: u8 = b'<';
const RADIO_TO_HOST: u8 = b'>';
const APP_NAME: &[u8] = b"edge";

const CMD_APP_START: u8 = 1;
const CMD_SYNC_NEXT_MESSAGE: u8 = 10;
const CMD_SET_CHANNEL: u8 = 32;

const RESP_CODE_OK: u8 = 0;
const RESP_CODE_ERR: u8 = 1;
const RESP_CODE_SELF_INFO: u8 = 5;
const RESP_CODE_CONTACT_MSG_RECV: u8 = 7;
const RESP_CODE_CHANNEL_MSG_RECV: u8 = 8;
const RESP_CODE_NO_MORE_MESSAGES: u8 = 10;
const RESP_CODE_CONTACT_MSG_RECV_V3: u8 = 16;
const RESP_CODE_CHANNEL_MSG_RECV_V3: u8 = 17;
const RESP_CODE_CHANNEL_DATA_RECV: u8 = 27;
const PUSH_CODE_MSG_WAITING: u8 = 0x83;

const SELF_INFO_RADIO_OFFSET: usize = 48;
const SELF_INFO_NAME_OFFSET: usize = 58;
const CHANNEL_DATA_HEADER_LEN: usize = 9;

/// `docs/companion_protocol.md:258-260`: the built-in Public channel key.
const PUBLIC_CHANNEL_SECRET: [u8; CHANNEL_SECRET_LEN] = [
    0x8b, 0x33, 0x87, 0xe9, 0xc5, 0xcd, 0xea, 0x6a, 0xc9, 0xe5, 0xed, 0xba, 0xa1, 0x15, 0xcd, 0x72,
];

/// A channel name the firmware stores without truncation.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ChannelName(String);

impl ChannelName {
    /// Validate `name`: 1 to [`MAX_CHANNEL_NAME_LEN`] bytes of UTF-8, no NUL.
    pub fn new(name: &str) -> Result<Self, ChannelError> {
        if name.is_empty() || name.len() > MAX_CHANNEL_NAME_LEN || name.contains('\0') {
            return Err(ChannelError::Name);
        }
        Ok(Self(name.to_string()))
    }

    /// The validated name.
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

/// A private 16-byte channel secret. `Debug` never prints the bytes.
#[derive(Clone, PartialEq, Eq)]
pub struct ChannelSecret([u8; CHANNEL_SECRET_LEN]);

impl ChannelSecret {
    /// Parse a secret written as hex (surrounding whitespace ignored). Rejects
    /// the all-zero key and the Public channel key, which every node knows.
    pub fn from_hex(text: &str) -> Result<Self, ChannelError> {
        let bytes = hex::decode(text.trim()).map_err(|_| ChannelError::SecretEncoding)?;
        let secret: [u8; CHANNEL_SECRET_LEN] = bytes
            .as_slice()
            .try_into()
            .map_err(|_| ChannelError::SecretEncoding)?;
        if secret == [0u8; CHANNEL_SECRET_LEN] || secret == PUBLIC_CHANNEL_SECRET {
            return Err(ChannelError::SecretWellKnown);
        }
        Ok(Self(secret))
    }
}

impl std::fmt::Debug for ChannelSecret {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("ChannelSecret(..)")
    }
}

/// Why a channel name or secret was refused.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
pub enum ChannelError {
    /// The name is empty, too long, or contains NUL.
    #[error("channel name must be 1..={MAX_CHANNEL_NAME_LEN} bytes without NUL")]
    Name,
    /// The secret is not 32 hex digits.
    #[error("channel secret must be {CHANNEL_SECRET_LEN} bytes written as 32 hex digits")]
    SecretEncoding,
    /// The secret is all zero or the Public channel key.
    #[error("channel secret is a well-known key; generate a random one")]
    SecretWellKnown,
}

/// A host-to-radio command.
#[derive(Clone, Copy, Debug)]
pub enum Command<'a> {
    /// `CMD_APP_START`: begin a session; the radio answers with `SELF_INFO`.
    AppStart,
    /// `CMD_SYNC_NEXT_MESSAGE`: fetch the oldest queued message.
    SyncNextMessage,
    /// `CMD_SET_CHANNEL`: store a channel slot; the radio answers `OK` or `ERR`.
    SetChannel {
        /// Slot to write.
        channel_idx: u8,
        /// Channel name.
        name: &'a ChannelName,
        /// Channel secret.
        secret: &'a ChannelSecret,
    },
}

impl Command<'_> {
    /// The command as framed serial bytes.
    pub fn encode(&self) -> Vec<u8> {
        let mut out = vec![HOST_TO_RADIO, 0, 0];
        match self {
            Command::AppStart => {
                out.push(CMD_APP_START);
                out.extend_from_slice(&[0u8; 7]);
                out.extend_from_slice(APP_NAME);
            }
            Command::SyncNextMessage => out.push(CMD_SYNC_NEXT_MESSAGE),
            Command::SetChannel {
                channel_idx,
                name,
                secret,
            } => {
                out.push(CMD_SET_CHANNEL);
                out.push(*channel_idx);
                let mut field = [0u8; CHANNEL_NAME_FIELD_LEN];
                field[..name.0.len()].copy_from_slice(name.0.as_bytes());
                out.extend_from_slice(&field);
                out.extend_from_slice(&secret.0);
            }
        }
        let len = (out.len() - FRAME_HEADER_LEN) as u16;
        out[1..FRAME_HEADER_LEN].copy_from_slice(&len.to_le_bytes());
        out
    }
}

/// Splits the radio's serial byte stream into frames.
///
/// A radio frame is `'>'`, a little-endian `u16` length in `1..=176`, then that
/// many bytes. Bytes outside a frame are skipped, and a header with an
/// impossible length is treated as noise one byte at a time, so the decoder
/// finds the next frame after garbage. It buffers at most one partial frame
/// beyond the bytes last pushed.
#[derive(Debug, Default)]
pub struct FrameDecoder {
    buf: BytesMut,
}

impl FrameDecoder {
    /// Append bytes read from the serial port.
    pub fn push(&mut self, bytes: &[u8]) {
        self.buf.extend_from_slice(bytes);
    }

    /// The next complete frame, if one has been pushed.
    pub fn next_frame(&mut self) -> Option<Bytes> {
        loop {
            let Some(start) = self.buf.iter().position(|&b| b == RADIO_TO_HOST) else {
                self.buf.clear();
                return None;
            };
            self.buf.advance(start);
            if self.buf.len() < FRAME_HEADER_LEN {
                return None;
            }
            let len = usize::from(u16::from_le_bytes([self.buf[1], self.buf[2]]));
            if len == 0 || len > MAX_FRAME_SIZE {
                self.buf.advance(1);
                continue;
            }
            if self.buf.len() < FRAME_HEADER_LEN + len {
                return None;
            }
            let mut frame = self.buf.split_to(FRAME_HEADER_LEN + len);
            frame.advance(FRAME_HEADER_LEN);
            return Some(frame.freeze());
        }
    }
}

/// A radio-to-host frame, as far as edge distinguishes them.
#[derive(Clone, Debug, PartialEq)]
pub enum RadioFrame {
    /// `RESP_CODE_OK`.
    Ok,
    /// `RESP_CODE_ERR` with the firmware's `ERR_CODE_*`.
    Err {
        /// Error code.
        code: u8,
    },
    /// `RESP_CODE_SELF_INFO`, the answer to `CMD_APP_START`.
    SelfInfo(SelfInfo),
    /// `RESP_CODE_NO_MORE_MESSAGES`: the radio's queue is empty.
    NoMoreMessages,
    /// `RESP_CODE_CHANNEL_DATA_RECV`: a group datagram from the queue.
    ChannelData(ChannelData),
    /// A queued text message, which edge skips.
    QueuedText,
    /// `PUSH_CODE_MSG_WAITING`: the radio queued something.
    MessagesWaiting,
    /// Any other frame code.
    Other(u8),
}

/// Radio settings reported by `RESP_CODE_SELF_INFO`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SelfInfo {
    /// Frequency in kHz.
    pub freq_khz: u32,
    /// Bandwidth in Hz.
    pub bw_hz: u32,
    /// LoRa spreading factor.
    pub sf: u8,
    /// LoRa coding rate denominator.
    pub cr: u8,
    /// Node name.
    pub name: String,
}

/// One received group datagram (`RESP_CODE_CHANNEL_DATA_RECV`).
#[derive(Clone, Debug, PartialEq)]
pub struct ChannelData {
    /// Signal-to-noise ratio of the last hop, in dB.
    pub snr_db: f32,
    /// Channel slot that decrypted the datagram.
    pub channel_idx: u8,
    /// Encoded flood path length, or `0xFF` when the datagram came direct.
    pub path_len: u8,
    /// Application `data_type`.
    pub data_type: u16,
    /// Datagram payload.
    pub data: Bytes,
}

/// A radio frame too short for its code.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
pub enum RadioFrameError {
    /// The frame has no code byte.
    #[error("empty companion frame")]
    Empty,
    /// The frame is shorter than its code requires.
    #[error("companion frame 0x{code:02x} truncated at {len} bytes")]
    Truncated {
        /// Frame code.
        code: u8,
        /// Frame length.
        len: usize,
    },
}

/// Parse one frame produced by [`FrameDecoder`].
pub fn parse_radio_frame(frame: Bytes) -> Result<RadioFrame, RadioFrameError> {
    let code = *frame.first().ok_or(RadioFrameError::Empty)?;
    let truncated = RadioFrameError::Truncated {
        code,
        len: frame.len(),
    };
    Ok(match code {
        RESP_CODE_OK => RadioFrame::Ok,
        RESP_CODE_ERR => RadioFrame::Err {
            code: *frame.get(1).ok_or(truncated)?,
        },
        RESP_CODE_SELF_INFO => {
            if frame.len() < SELF_INFO_NAME_OFFSET {
                return Err(truncated);
            }
            let radio = &frame[SELF_INFO_RADIO_OFFSET..SELF_INFO_NAME_OFFSET];
            RadioFrame::SelfInfo(SelfInfo {
                freq_khz: u32::from_le_bytes([radio[0], radio[1], radio[2], radio[3]]),
                bw_hz: u32::from_le_bytes([radio[4], radio[5], radio[6], radio[7]]),
                sf: radio[8],
                cr: radio[9],
                name: String::from_utf8_lossy(&frame[SELF_INFO_NAME_OFFSET..]).into_owned(),
            })
        }
        RESP_CODE_NO_MORE_MESSAGES => RadioFrame::NoMoreMessages,
        RESP_CODE_CHANNEL_DATA_RECV => {
            if frame.len() < CHANNEL_DATA_HEADER_LEN {
                return Err(truncated);
            }
            let data_len = usize::from(frame[8]);
            if frame.len() < CHANNEL_DATA_HEADER_LEN + data_len {
                return Err(truncated);
            }
            RadioFrame::ChannelData(ChannelData {
                snr_db: f32::from(frame[1] as i8) / 4.0,
                channel_idx: frame[4],
                path_len: frame[5],
                data_type: u16::from_le_bytes([frame[6], frame[7]]),
                data: frame.slice(CHANNEL_DATA_HEADER_LEN..CHANNEL_DATA_HEADER_LEN + data_len),
            })
        }
        RESP_CODE_CONTACT_MSG_RECV
        | RESP_CODE_CHANNEL_MSG_RECV
        | RESP_CODE_CONTACT_MSG_RECV_V3
        | RESP_CODE_CHANNEL_MSG_RECV_V3 => RadioFrame::QueuedText,
        PUSH_CODE_MSG_WAITING => RadioFrame::MessagesWaiting,
        other => RadioFrame::Other(other),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn radio(body: &[u8]) -> Vec<u8> {
        let mut out = vec![b'>'];
        out.extend_from_slice(&(body.len() as u16).to_le_bytes());
        out.extend_from_slice(body);
        out
    }

    fn decode_all(decoder: &mut FrameDecoder) -> Vec<Bytes> {
        std::iter::from_fn(|| decoder.next_frame()).collect()
    }

    fn secret() -> ChannelSecret {
        ChannelSecret::from_hex("000102030405060708090a0b0c0d0e0f").unwrap()
    }

    #[test]
    fn app_start_matches_my_mesh_cpp_1065_framed_per_arduino_serial_interface_cpp_46() {
        assert_eq!(
            Command::AppStart.encode(),
            [b'<', 12, 0, 0x01, 0, 0, 0, 0, 0, 0, 0, b'e', b'd', b'g', b'e']
        );
    }

    #[test]
    fn sync_next_message_is_one_byte() {
        assert_eq!(Command::SyncNextMessage.encode(), [b'<', 1, 0, 0x0a]);
    }

    #[test]
    fn set_channel_matches_my_mesh_cpp_1760_to_1765() {
        let name = ChannelName::new("urban").unwrap();
        let secret = secret();
        let encoded = Command::SetChannel {
            channel_idx: 3,
            name: &name,
            secret: &secret,
        }
        .encode();

        let mut expected = vec![b'<', 50, 0, 0x20, 3];
        let mut field = [0u8; 32];
        field[..5].copy_from_slice(b"urban");
        expected.extend_from_slice(&field);
        expected.extend_from_slice(&(0u8..16).collect::<Vec<u8>>());
        assert_eq!(encoded, expected);
    }

    #[test]
    fn channel_name_must_survive_the_firmware_copy() {
        assert!(ChannelName::new(&"a".repeat(MAX_CHANNEL_NAME_LEN)).is_ok());
        assert_eq!(
            ChannelName::new(&"a".repeat(MAX_CHANNEL_NAME_LEN + 1)),
            Err(ChannelError::Name)
        );
        assert_eq!(ChannelName::new(""), Err(ChannelError::Name));
        assert_eq!(ChannelName::new("a\0b"), Err(ChannelError::Name));
    }

    #[test]
    fn channel_secret_parses_trimmed_hex_and_refuses_well_known_keys() {
        assert_eq!(
            ChannelSecret::from_hex(" 000102030405060708090a0b0c0d0e0f\n"),
            Ok(secret())
        );
        assert_eq!(
            ChannelSecret::from_hex("0001"),
            Err(ChannelError::SecretEncoding)
        );
        assert_eq!(
            ChannelSecret::from_hex("zz0102030405060708090a0b0c0d0e0f"),
            Err(ChannelError::SecretEncoding)
        );
        assert_eq!(
            ChannelSecret::from_hex(&"00".repeat(16)),
            Err(ChannelError::SecretWellKnown)
        );
        assert_eq!(
            ChannelSecret::from_hex("8b3387e9c5cdea6ac9e5edbaa115cd72"),
            Err(ChannelError::SecretWellKnown)
        );
    }

    #[test]
    fn channel_secret_debug_hides_the_bytes() {
        assert_eq!(format!("{:?}", secret()), "ChannelSecret(..)");
    }

    #[test]
    fn decoder_yields_frames_split_across_reads() {
        let mut stream = radio(&[0x83]);
        stream.extend(radio(&[0x0a]));
        let mut decoder = FrameDecoder::default();
        let mut frames = Vec::new();
        for byte in stream {
            decoder.push(&[byte]);
            frames.extend(decode_all(&mut decoder));
        }
        assert_eq!(
            frames,
            [Bytes::from_static(&[0x83]), Bytes::from_static(&[0x0a])]
        );
    }

    #[test]
    fn decoder_skips_garbage_and_host_frames() {
        let mut stream = b"ESP-ROM:esp32s3\r\n".to_vec();
        stream.extend([b'<', 1, 0, 0x0a]);
        stream.extend(radio(&[0x00]));
        let mut decoder = FrameDecoder::default();
        decoder.push(&stream);
        assert_eq!(decode_all(&mut decoder), [Bytes::from_static(&[0x00])]);
    }

    #[test]
    fn decoder_resyncs_after_a_marker_with_an_impossible_length() {
        let mut stream = vec![b'>', 0xff, 0x7f];
        stream.extend([b'>', 0, 0]);
        stream.push(b'>');
        stream.extend(radio(&[0x0a]));
        let mut decoder = FrameDecoder::default();
        decoder.push(&stream);
        assert_eq!(decode_all(&mut decoder), [Bytes::from_static(&[0x0a])]);
    }

    #[test]
    fn decoder_accepts_the_largest_frame_and_rejects_one_more() {
        let largest = vec![0x1bu8; MAX_FRAME_SIZE];
        let mut decoder = FrameDecoder::default();
        decoder.push(&radio(&largest));
        assert_eq!(decode_all(&mut decoder), [Bytes::from(largest)]);

        let mut stream = radio(&[0x1bu8; MAX_FRAME_SIZE + 1]);
        stream.extend(radio(&[0x0a]));
        decoder.push(&stream);
        assert_eq!(decode_all(&mut decoder), [Bytes::from_static(&[0x0a])]);
    }

    #[test]
    fn channel_data_recv_matches_my_mesh_cpp_597_to_612() {
        let frame = Bytes::from_static(&[
            0x1b, 0xe6, 0x00, 0x00, 0x02, 0x03, 0x52, 0xff, 0x03, 0x01, 0x41, 0x42,
        ]);
        assert_eq!(
            parse_radio_frame(frame),
            Ok(RadioFrame::ChannelData(ChannelData {
                snr_db: -6.5,
                channel_idx: 2,
                path_len: 3,
                data_type: 0xff52,
                data: Bytes::from_static(&[0x01, 0x41, 0x42]),
            }))
        );
    }

    #[test]
    fn channel_data_shorter_than_its_length_byte_is_truncated() {
        let frame = Bytes::from_static(&[0x1b, 0, 0, 0, 1, 0xff, 0x52, 0xff, 4, 1, 2, 3]);
        assert_eq!(
            parse_radio_frame(frame),
            Err(RadioFrameError::Truncated {
                code: 0x1b,
                len: 12
            })
        );
    }

    #[test]
    fn self_info_matches_my_mesh_cpp_1074_to_1105() {
        let mut frame = vec![0x05, 1, 10, 22];
        frame.extend_from_slice(&[0xaa; 32]);
        frame.extend_from_slice(&[0; 8]);
        frame.extend_from_slice(&[0, 0, 0, 0]);
        frame.extend_from_slice(&869_618u32.to_le_bytes());
        frame.extend_from_slice(&62_500u32.to_le_bytes());
        frame.extend_from_slice(&[8, 8]);
        frame.extend_from_slice(b"BD0B3643");
        assert_eq!(
            parse_radio_frame(Bytes::from(frame)),
            Ok(RadioFrame::SelfInfo(SelfInfo {
                freq_khz: 869_618,
                bw_hz: 62_500,
                sf: 8,
                cr: 8,
                name: "BD0B3643".to_string(),
            }))
        );
    }

    #[test]
    fn short_codes_parse_to_their_variants() {
        let parse = |bytes: &'static [u8]| parse_radio_frame(Bytes::from_static(bytes));
        assert_eq!(parse(&[0x00]), Ok(RadioFrame::Ok));
        assert_eq!(parse(&[0x01, 0x02]), Ok(RadioFrame::Err { code: 2 }));
        assert_eq!(
            parse(&[0x01]),
            Err(RadioFrameError::Truncated { code: 1, len: 1 })
        );
        assert_eq!(parse(&[0x0a]), Ok(RadioFrame::NoMoreMessages));
        assert_eq!(parse(&[0x83]), Ok(RadioFrame::MessagesWaiting));
        for code in [0x07u8, 0x08, 0x10, 0x11] {
            assert_eq!(
                parse_radio_frame(Bytes::from(vec![code, 0])),
                Ok(RadioFrame::QueuedText)
            );
        }
        assert_eq!(parse(&[0x88, 0]), Ok(RadioFrame::Other(0x88)));
        assert_eq!(parse_radio_frame(Bytes::new()), Err(RadioFrameError::Empty));
    }
}
