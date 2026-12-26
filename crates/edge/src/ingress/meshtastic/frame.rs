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
//! Meshtastic Transport v1 frames: the shared [`crate::ingress::frame`] format
//! at the Meshtastic MTU (`src/protobufs/transport/meshtastic/v1.md` §6).

use crate::ingress::frame::FrameLimits;
use bytes::Bytes;
#[cfg(test)]
use sha2::{Digest, Sha256};

pub use crate::ingress::frame::{
    message_id, EncodeError, FragmentFrame, Frame, FrameError, MessageId, FRAGMENT_CONTROL,
    MAX_FRAGMENT_COUNT, MESSAGE_ID_LEN, SINGLE_CONTROL,
};

/// Meshtastic Transport v1 limits: `TRANSPORT_MTU = 219` bytes.
pub const LIMITS: FrameLimits = FrameLimits::from_mtu(219);
/// Maximum upper-layer payload carried by one `SINGLE` frame.
pub const MAX_SINGLE_BODY: usize = LIMITS.max_single_body();
/// Maximum fragment body size.
pub const MAX_FRAGMENT_BODY: usize = LIMITS.max_fragment_body();
/// Maximum reassembled payload size.
pub const MAX_REASSEMBLED_BYTES: usize = LIMITS.max_reassembled_bytes();

/// Parse one `Data.payload` as a Meshtastic Transport v1 frame.
pub fn parse_frame(payload: Bytes) -> Result<Frame, FrameError> {
    LIMITS.parse(payload)
}

/// Encode `raw_payload` into Meshtastic Transport v1 `Data.payload` frames.
pub fn encode_frames(raw_payload: &[u8]) -> Result<Vec<Vec<u8>>, EncodeError> {
    LIMITS.encode(raw_payload)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn single(body: &[u8]) -> Bytes {
        let mut payload = vec![SINGLE_CONTROL];
        payload.extend_from_slice(body);
        Bytes::from(payload)
    }

    fn fragment(message_id: [u8; 6], index: u8, count: u8, body: &[u8]) -> Bytes {
        let descriptor = ((count - 1) << 4) | index;
        let mut payload = vec![FRAGMENT_CONTROL];
        payload.extend_from_slice(&message_id);
        payload.push(descriptor);
        payload.extend_from_slice(body);
        Bytes::from(payload)
    }

    #[test]
    fn valid_single_frame_is_accepted() {
        let frame = parse_frame(single(b"hello")).expect("valid frame");
        assert_eq!(frame, Frame::Single(Bytes::from_static(b"hello")));
    }

    #[test]
    fn maximum_size_single_body_is_accepted() {
        let body = vec![0xabu8; MAX_SINGLE_BODY];
        let frame = parse_frame(single(&body)).expect("valid frame");
        assert_eq!(frame, Frame::Single(Bytes::from(body)));
    }

    #[test]
    fn oversized_single_body_is_rejected() {
        let body = vec![0xabu8; MAX_SINGLE_BODY + 1];
        let err = parse_frame(single(&body)).unwrap_err();
        assert_eq!(err, FrameError::SingleBodyTooLarge(MAX_SINGLE_BODY + 1));
    }

    #[test]
    fn zero_length_single_body_is_rejected() {
        let err = parse_frame(Bytes::from_static(&[SINGLE_CONTROL])).unwrap_err();
        assert_eq!(err, FrameError::EmptySingleBody);
    }

    #[test]
    fn empty_payload_is_rejected() {
        let err = parse_frame(Bytes::new()).unwrap_err();
        assert_eq!(err, FrameError::EmptyPayload);
    }

    #[test]
    fn unsupported_version_is_rejected() {
        // Version field = 2, type bits = SINGLE.
        let err = parse_frame(Bytes::from_static(&[0x02, 0xaa])).unwrap_err();
        assert_eq!(err, FrameError::UnsupportedVersion(2));
    }

    #[test]
    fn reserved_frame_types_are_rejected() {
        for control in [0x81u8, 0xc1u8] {
            let err = parse_frame(Bytes::from(vec![control, 0xaa])).unwrap_err();
            assert_eq!(err, FrameError::ReservedFrameType);
        }
    }

    #[test]
    fn valid_fragment_frame_is_accepted() {
        let id = [0x2c, 0xf2, 0x4d, 0xba, 0x5f, 0xb0];
        let body = vec![0x11u8; MAX_FRAGMENT_BODY];
        let frame = parse_frame(fragment(id, 1, 3, &body)).expect("valid frame");
        match frame {
            Frame::Fragment(f) => {
                assert_eq!(f.message_id, id);
                assert_eq!(f.index, 1);
                assert_eq!(f.count, 3);
                assert_eq!(f.body, Bytes::from(body));
            }
            other => panic!("expected fragment, got {other:?}"),
        }
    }

    #[test]
    fn final_fragment_may_be_shorter() {
        let id = [1, 2, 3, 4, 5, 6];
        let body = vec![0x22u8; 1];
        let frame = parse_frame(fragment(id, 2, 3, &body)).expect("valid frame");
        assert_eq!(
            frame,
            Frame::Fragment(FragmentFrame {
                message_id: id,
                index: 2,
                count: 3,
                body: Bytes::from(body),
            })
        );
    }

    #[test]
    fn maximum_fragment_body_is_accepted() {
        let id = [0u8; 6];
        let body = vec![0x33u8; MAX_FRAGMENT_BODY];
        parse_frame(fragment(id, 0, 2, &body)).expect("valid frame");
    }

    #[test]
    fn payload_shorter_than_fragment_header_is_rejected() {
        // Control byte + 5 bytes: too short for a full 8-byte header.
        let payload = Bytes::from(vec![FRAGMENT_CONTROL, 1, 2, 3, 4, 5]);
        let err = parse_frame(payload).unwrap_err();
        assert_eq!(err, FrameError::TruncatedFragmentHeader(6));
    }

    #[test]
    fn zero_fragment_count_is_rejected() {
        // descriptor = 0x00 -> count = 1, which is malformed per spec §9.2.
        let id = [0u8; 6];
        let err = parse_frame(fragment(id, 0, 1, &[0x01])).unwrap_err();
        assert_eq!(err, FrameError::InvalidFragmentCount(1));
    }

    #[test]
    fn fragment_index_out_of_bounds_is_rejected() {
        // Manually craft descriptor with index >= count (not reachable via
        // the `fragment` helper, which always emits a valid index).
        let id = [0u8; 6];
        let descriptor = ((2u8 - 1) << 4) | 2; // count=2, index=2
        let mut payload = vec![FRAGMENT_CONTROL];
        payload.extend_from_slice(&id);
        payload.push(descriptor);
        payload.push(0x01);
        let err = parse_frame(Bytes::from(payload)).unwrap_err();
        assert_eq!(
            err,
            FrameError::FragmentIndexOutOfBounds { index: 2, count: 2 }
        );
    }

    #[test]
    fn oversized_fragment_body_is_rejected() {
        let id = [0u8; 6];
        let body = vec![0x44u8; MAX_FRAGMENT_BODY + 1];
        let err = parse_frame(fragment(id, 1, 2, &body)).unwrap_err();
        assert_eq!(
            err,
            FrameError::FragmentBodyOutOfBounds(MAX_FRAGMENT_BODY + 1)
        );
    }

    #[test]
    fn short_non_final_fragment_body_is_rejected() {
        let id = [0u8; 6];
        let err = parse_frame(fragment(id, 0, 2, &[0x01, 0x02])).unwrap_err();
        assert_eq!(
            err,
            FrameError::NonFinalFragmentShort {
                index: 0,
                count: 2,
                len: 2,
            }
        );
    }

    #[test]
    fn message_id_bytes_are_preserved_in_digest_order() {
        // message_id is copied byte-for-byte, never byte-swapped.
        let id = [0xffu8, 0x00, 0x11, 0x22, 0x33, 0x44];
        let frame = parse_frame(fragment(id, 0, 2, &[0u8; MAX_FRAGMENT_BODY])).unwrap();
        match frame {
            Frame::Fragment(f) => assert_eq!(f.message_id, id),
            other => panic!("expected fragment, got {other:?}"),
        }
    }

    // -----------------------------------------------------------------
    // Encoding (sender side)
    // -----------------------------------------------------------------

    #[test]
    fn empty_payload_is_rejected_for_encoding() {
        assert_eq!(encode_frames(&[]).unwrap_err(), EncodeError::EmptyPayload);
    }

    #[test]
    fn small_payload_encodes_as_single_frame() {
        let payload = b"telemetry envelope bytes";
        let frames = encode_frames(payload).expect("encodes");
        assert_eq!(frames.len(), 1);
        assert_eq!(
            parse_frame(Bytes::from(frames[0].clone())).unwrap(),
            Frame::Single(Bytes::from_static(payload))
        );
    }

    #[test]
    fn maximum_size_payload_still_encodes_as_single_frame() {
        let payload = vec![0xab; MAX_SINGLE_BODY];
        let frames = encode_frames(&payload).expect("encodes");
        assert_eq!(frames.len(), 1);
        assert_eq!(
            parse_frame(Bytes::from(frames[0].clone())).unwrap(),
            Frame::Single(Bytes::from(payload))
        );
    }

    #[test]
    fn one_byte_over_single_body_requires_two_fragments() {
        let payload = vec![0xcd; MAX_SINGLE_BODY + 1];
        let frames = encode_frames(&payload).expect("encodes");
        assert_eq!(frames.len(), 2);
        for frame in &frames {
            match parse_frame(Bytes::from(frame.clone())).unwrap() {
                Frame::Fragment(f) => assert_eq!(f.count, 2),
                other => panic!("expected fragment, got {other:?}"),
            }
        }
    }

    #[test]
    fn multi_fragment_envelope_round_trips_exactly() {
        // Large enough to require several `MAX_FRAGMENT_BODY`-sized chunks
        // plus a shorter final one.
        let payload: Vec<u8> = (0..1000u32).map(|i| (i % 251) as u8).collect();
        let frames = encode_frames(&payload).expect("encodes");
        assert!(frames.len() > 2, "expected a genuinely multi-fragment case");

        let mut reassembled = Vec::new();
        let mut expected_id = None;
        for (expected_index, frame) in frames.iter().enumerate() {
            match parse_frame(Bytes::from(frame.clone())).unwrap() {
                Frame::Fragment(f) => {
                    assert_eq!(f.index as usize, expected_index);
                    assert_eq!(f.count as usize, frames.len());
                    let id = *expected_id.get_or_insert(f.message_id);
                    assert_eq!(f.message_id, id, "message_id must be shared");
                    reassembled.extend_from_slice(&f.body);
                }
                other => panic!("expected fragment, got {other:?}"),
            }
        }
        assert_eq!(reassembled, payload);
        assert_eq!(expected_id.unwrap(), message_id(&payload));
    }

    #[test]
    fn message_id_is_first_six_sha256_bytes() {
        let payload = b"hello meshtastic";
        let digest = Sha256::digest(payload);
        assert_eq!(message_id(payload), digest[..MESSAGE_ID_LEN]);
    }

    #[test]
    fn oversized_envelope_is_rejected_rather_than_truncated() {
        // One byte more than fits in `MAX_FRAGMENT_COUNT * MAX_FRAGMENT_BODY`.
        let payload = vec![0u8; MAX_REASSEMBLED_BYTES + 1];
        let err = encode_frames(&payload).unwrap_err();
        assert_eq!(err, EncodeError::TooManyFragments(MAX_FRAGMENT_COUNT + 1));
    }
}
