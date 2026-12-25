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
//! Bounded fragment reassembly for MeshCore v1
//! (`src/protobufs/transport/meshcore/v1.md` §9-11).
//!
//! A group datagram has no sender, so an assembly is keyed by
//! `(channel_idx, message_id, fragment_count)`, and a differing body for a
//! filled index is kept as an alternative instead of discarding the assembly:
//! any channel member can send one. The payload is the first combination of
//! stored bodies whose digest matches `message_id`. `now` is a parameter so
//! timeouts are reproducible in tests.

use bytes::Bytes;
use std::collections::hash_map::Entry;
use std::collections::HashMap;
use std::time::{Duration, Instant};

use crate::ingress::frame::{message_id, FragmentFrame, MessageId};

/// Bodies kept for one fragment index, counting the first.
pub const MAX_ALTERNATIVES_PER_INDEX: usize = 2;
/// Fragments of one MeshCore payload. With two bodies per index this caps
/// the digest search at 16 combinations without a separate fork limit.
pub const MAX_FRAGMENTS: u8 = 4;

/// Reassembler limits, from `[meshcore]`.
#[derive(Clone, Copy, Debug)]
pub struct ReassemblerConfig {
    /// Incomplete assemblies kept; the oldest is evicted to admit a new one.
    /// Also bounds the completed keys remembered for suppression.
    pub max_pending: usize,
    /// An assembly with no newly stored body for this long is discarded.
    pub idle_timeout: Duration,
    /// An assembly older than this is discarded; a completed key is
    /// suppressed for this long.
    pub absolute_timeout: Duration,
}

/// What one fragment did.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Outcome {
    /// The body was stored.
    Stored {
        /// Where it went.
        placement: Placement,
        /// The assembly after storing it.
        completion: Completion,
    },
    /// A byte-identical body is already stored for this index.
    Duplicate,
    /// The fragment declares more than [`MAX_FRAGMENTS`] fragments.
    TooManyFragments,
    /// The key completed less than `absolute_timeout` ago.
    Suppressed,
}

/// Where a stored body went.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Placement {
    /// It opened a new assembly, evicting the oldest one if `evicted`.
    NewAssembly {
        /// Whether the pending limit forced an eviction.
        evicted: bool,
    },
    /// It filled an index that had no body.
    EmptyIndex,
    /// It differs from the body already stored for its index.
    Alternative,
    /// Its index was full, so it took the rotating slot. The first body of
    /// an index is never displaced.
    Replaced,
    /// It completed the payload with the stored bodies of the other indexes
    /// without being stored.
    Resolved,
}

/// The state of an assembly after a body was stored.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Completion {
    /// Some index has no body yet.
    Incomplete,
    /// Every index has a body, but no combination matches `message_id`.
    Unmatched,
    /// The reassembled payload; the assembly is gone and its key suppressed.
    Complete(Bytes),
}

type Key = (u8, MessageId, u8);

struct Assembly {
    bodies: Vec<Vec<Bytes>>,
    created_at: Instant,
    last_progress: Instant,
}

impl Assembly {
    fn completion(&self, id: &MessageId) -> Completion {
        if self.bodies.iter().any(Vec::is_empty) {
            return Completion::Incomplete;
        }
        find_match(&self.bodies, id).map_or(Completion::Unmatched, Completion::Complete)
    }
}

fn find_match(bodies: &[Vec<Bytes>], id: &MessageId) -> Option<Bytes> {
    let combinations: usize = bodies.iter().map(Vec::len).product();
    (0..combinations).find_map(|mut choice| {
        let mut payload = Vec::new();
        for index_bodies in bodies {
            payload.extend_from_slice(&index_bodies[choice % index_bodies.len()]);
            choice /= index_bodies.len();
        }
        (message_id(&payload) == *id).then(|| Bytes::from(payload))
    })
}

/// Bounded, synchronous MeshCore reassembler for one companion radio.
pub struct Reassembler {
    config: ReassemblerConfig,
    assemblies: HashMap<Key, Assembly>,
    completed: HashMap<Key, Instant>,
}

impl Reassembler {
    /// An empty reassembler.
    pub fn new(config: ReassemblerConfig) -> Self {
        Self {
            config,
            assemblies: HashMap::new(),
            completed: HashMap::new(),
        }
    }

    /// Incomplete assemblies currently held.
    pub fn pending_len(&self) -> usize {
        self.assemblies.len()
    }

    /// Feed one parsed fragment received on `channel_idx`.
    pub fn accept(&mut self, now: Instant, channel_idx: u8, frame: FragmentFrame) -> Outcome {
        if frame.count > MAX_FRAGMENTS {
            return Outcome::TooManyFragments;
        }
        let key = (channel_idx, frame.message_id, frame.count);
        if self
            .completed
            .get(&key)
            .is_some_and(|&at| now.saturating_duration_since(at) < self.config.absolute_timeout)
        {
            return Outcome::Suppressed;
        }

        let evicted = !self.assemblies.contains_key(&key) && self.evict_if_full();
        let index = usize::from(frame.index);
        let (placement, assembly) = match self.assemblies.entry(key) {
            Entry::Occupied(mut entry) => {
                let assembly = entry.get_mut();
                if assembly.bodies[index].contains(&frame.body) {
                    return Outcome::Duplicate;
                }
                if assembly.bodies[index].is_empty() {
                    assembly.bodies[index].push(frame.body);
                    assembly.last_progress = now;
                    (Placement::EmptyIndex, entry.into_mut())
                } else {
                    let mut trial = assembly.bodies.clone();
                    trial[index] = vec![frame.body.clone()];
                    let resolved = trial
                        .iter()
                        .all(|bodies| !bodies.is_empty())
                        .then(|| find_match(&trial, &frame.message_id))
                        .flatten();
                    if let Some(payload) = resolved {
                        entry.remove();
                        self.remember_completed(now, key);
                        return Outcome::Stored {
                            placement: Placement::Resolved,
                            completion: Completion::Complete(payload),
                        };
                    }
                    let slot = &mut assembly.bodies[index];
                    let placement = if slot.len() >= MAX_ALTERNATIVES_PER_INDEX {
                        slot[MAX_ALTERNATIVES_PER_INDEX - 1] = frame.body;
                        Placement::Replaced
                    } else {
                        slot.push(frame.body);
                        Placement::Alternative
                    };
                    (placement, entry.into_mut())
                }
            }
            Entry::Vacant(entry) => {
                let mut bodies = vec![Vec::new(); usize::from(frame.count)];
                bodies[index].push(frame.body);
                let assembly = entry.insert(Assembly {
                    bodies,
                    created_at: now,
                    last_progress: now,
                });
                (Placement::NewAssembly { evicted }, assembly)
            }
        };

        let completion = assembly.completion(&frame.message_id);
        if let Completion::Complete(_) = completion {
            self.assemblies.remove(&key);
            self.remember_completed(now, key);
        }
        Outcome::Stored {
            placement,
            completion,
        }
    }

    /// Discard assemblies past their idle or absolute timeout and forget
    /// completed keys older than `absolute_timeout`. Returns how many
    /// assemblies expired.
    pub fn sweep_expired(&mut self, now: Instant) -> usize {
        let config = self.config;
        let before = self.assemblies.len();
        self.assemblies.retain(|_, assembly| {
            now.saturating_duration_since(assembly.last_progress) < config.idle_timeout
                && now.saturating_duration_since(assembly.created_at) < config.absolute_timeout
        });
        self.completed
            .retain(|_, &mut at| now.saturating_duration_since(at) < config.absolute_timeout);
        before - self.assemblies.len()
    }

    fn evict_if_full(&mut self) -> bool {
        if self.assemblies.len() < self.config.max_pending {
            return false;
        }
        let oldest = self
            .assemblies
            .iter()
            .min_by_key(|(_, assembly)| assembly.created_at)
            .map(|(key, _)| *key);
        oldest.is_some_and(|key| self.assemblies.remove(&key).is_some())
    }

    fn remember_completed(&mut self, now: Instant, key: Key) {
        if self.completed.len() >= self.config.max_pending {
            let oldest = self
                .completed
                .iter()
                .min_by_key(|(_, &at)| at)
                .map(|(key, _)| *key);
            if let Some(oldest) = oldest {
                self.completed.remove(&oldest);
            }
        }
        self.completed.insert(key, now);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ingress::frame::Frame;
    use crate::ingress::meshcore::FRAME_LIMITS;

    const BODY: usize = FRAME_LIMITS.max_fragment_body();
    const SINGLE: usize = FRAME_LIMITS.max_single_body();
    const CHANNEL: u8 = 1;

    fn config() -> ReassemblerConfig {
        ReassemblerConfig {
            max_pending: 128,
            idle_timeout: Duration::from_secs(60),
            absolute_timeout: Duration::from_secs(120),
        }
    }

    fn fragments(payload: &[u8]) -> Vec<FragmentFrame> {
        FRAME_LIMITS
            .encode(payload)
            .unwrap()
            .into_iter()
            .map(
                |frame| match FRAME_LIMITS.parse(Bytes::from(frame)).unwrap() {
                    Frame::Fragment(fragment) => fragment,
                    single => panic!("expected a fragment, got {single:?}"),
                },
            )
            .collect()
    }

    fn forged(genuine: &FragmentFrame, byte: u8) -> FragmentFrame {
        FragmentFrame {
            body: Bytes::from(vec![byte; genuine.body.len()]),
            ..genuine.clone()
        }
    }

    fn payload(len: usize, seed: u8) -> Vec<u8> {
        (0..len).map(|i| (i as u8).wrapping_add(seed)).collect()
    }

    fn stored(placement: Placement, completion: Completion) -> Outcome {
        Outcome::Stored {
            placement,
            completion,
        }
    }

    fn first() -> Placement {
        Placement::NewAssembly { evicted: false }
    }

    fn complete(payload: &[u8]) -> Completion {
        Completion::Complete(Bytes::copy_from_slice(payload))
    }

    #[test]
    fn spec_section_14_example_reassembles_from_two_datagrams() {
        let payload: Vec<u8> = (0x00..=0xc7).collect();
        let frames = FRAME_LIMITS.encode(&payload).unwrap();
        assert_eq!(frames.len(), 2);
        assert_eq!(frames[0].len(), 165);
        assert_eq!(frames[1].len(), 51);
        assert_eq!(
            frames[0][..8],
            [0x41, 0x19, 0x01, 0xda, 0x1c, 0x9f, 0x69, 0x10]
        );
        assert_eq!(
            frames[1][..8],
            [0x41, 0x19, 0x01, 0xda, 0x1c, 0x9f, 0x69, 0x11]
        );
        assert_eq!(frames[0][8..], payload[..157]);
        assert_eq!(frames[1][8..], payload[157..]);

        let mut r = Reassembler::new(config());
        let now = Instant::now();
        let [f0, f1] = <[FragmentFrame; 2]>::try_from(fragments(&payload)).unwrap();
        assert_eq!(
            r.accept(now, CHANNEL, f0),
            stored(first(), Completion::Incomplete)
        );
        assert_eq!(
            r.accept(now, CHANNEL, f1),
            stored(Placement::EmptyIndex, complete(&payload))
        );
        assert_eq!(r.pending_len(), 0);
    }

    #[test]
    fn two_fragments_out_of_order_reassemble_exactly() {
        let payload = payload(2 * BODY, 7);
        let [f0, f1] = <[FragmentFrame; 2]>::try_from(fragments(&payload)).unwrap();
        let mut r = Reassembler::new(config());
        let now = Instant::now();

        assert_eq!(
            r.accept(now, CHANNEL, f1),
            stored(first(), Completion::Incomplete)
        );
        assert_eq!(
            r.accept(now, CHANNEL, f0),
            stored(Placement::EmptyIndex, complete(&payload))
        );
    }

    #[test]
    fn flood_duplicate_is_ignored_and_does_not_refresh_the_idle_timer() {
        let payload = payload(BODY + 10, 1);
        let [f0, _] = <[FragmentFrame; 2]>::try_from(fragments(&payload)).unwrap();
        let mut r = Reassembler::new(config());
        let t0 = Instant::now();

        r.accept(t0, CHANNEL, f0.clone());
        assert_eq!(
            r.accept(t0 + Duration::from_secs(50), CHANNEL, f0),
            Outcome::Duplicate
        );
        assert_eq!(r.sweep_expired(t0 + Duration::from_secs(60)), 1);
        assert_eq!(r.pending_len(), 0);
    }

    #[test]
    fn alternative_body_does_not_refresh_the_idle_timer() {
        let payload = payload(BODY + 10, 1);
        let [f0, _] = <[FragmentFrame; 2]>::try_from(fragments(&payload)).unwrap();
        let mut r = Reassembler::new(config());
        let t0 = Instant::now();

        r.accept(t0, CHANNEL, f0.clone());
        r.accept(t0 + Duration::from_secs(50), CHANNEL, forged(&f0, 0xee));
        assert_eq!(r.sweep_expired(t0 + Duration::from_secs(60)), 1);
    }

    #[test]
    fn injected_fragment_does_not_block_the_genuine_payload() {
        let payload = payload(BODY + 40, 3);
        let [f0, f1] = <[FragmentFrame; 2]>::try_from(fragments(&payload)).unwrap();
        let now = Instant::now();

        let mut r = Reassembler::new(config());
        r.accept(now, CHANNEL, f0.clone());
        assert_eq!(
            r.accept(now, CHANNEL, forged(&f1, 0xaa)),
            stored(Placement::EmptyIndex, Completion::Unmatched)
        );
        assert_eq!(
            r.accept(now, CHANNEL, f1.clone()),
            stored(Placement::Resolved, complete(&payload))
        );

        let mut r = Reassembler::new(config());
        r.accept(now, CHANNEL, forged(&f0, 0xbb));
        assert_eq!(
            r.accept(now, CHANNEL, f0),
            stored(Placement::Alternative, Completion::Incomplete)
        );
        assert_eq!(
            r.accept(now, CHANNEL, f1),
            stored(Placement::EmptyIndex, complete(&payload))
        );
    }

    #[test]
    fn forged_bodies_never_displace_the_first_body() {
        let payload = payload(BODY + 40, 5);
        let [f0, f1] = <[FragmentFrame; 2]>::try_from(fragments(&payload)).unwrap();
        let mut r = Reassembler::new(config());
        let now = Instant::now();

        r.accept(now, CHANNEL, f1.clone());
        assert_eq!(
            r.accept(now, CHANNEL, forged(&f1, 0x01)),
            stored(Placement::Alternative, Completion::Incomplete)
        );
        for tag in [0x02, 0x03, 0x04] {
            assert_eq!(
                r.accept(now, CHANNEL, forged(&f1, tag)),
                stored(Placement::Replaced, Completion::Incomplete)
            );
        }
        assert_eq!(
            r.accept(now, CHANNEL, f0),
            stored(Placement::EmptyIndex, complete(&payload))
        );
    }

    #[test]
    fn a_genuine_body_resolves_when_its_index_is_full_of_forgeries() {
        let payload = payload(BODY + 40, 6);
        let [f0, f1] = <[FragmentFrame; 2]>::try_from(fragments(&payload)).unwrap();
        let mut r = Reassembler::new(config());
        let now = Instant::now();

        r.accept(now, CHANNEL, forged(&f1, 0x01));
        r.accept(now, CHANNEL, f0);
        r.accept(now, CHANNEL, forged(&f1, 0x02));
        assert_eq!(
            r.accept(now, CHANNEL, forged(&f1, 0x03)),
            stored(Placement::Replaced, Completion::Unmatched)
        );
        assert_eq!(
            r.accept(now, CHANNEL, f1),
            stored(Placement::Resolved, complete(&payload))
        );
        assert_eq!(r.pending_len(), 0);
    }

    #[test]
    fn more_than_four_fragments_are_rejected() {
        let payload = payload(4 * BODY + 1, 9);
        let frames = fragments(&payload);
        assert_eq!(frames.len(), 5);
        let mut r = Reassembler::new(config());
        assert_eq!(
            r.accept(Instant::now(), CHANNEL, frames[0].clone()),
            Outcome::TooManyFragments
        );
        assert_eq!(r.pending_len(), 0);
    }

    #[test]
    fn a_flood_copy_recovers_a_genuine_body_displaced_by_a_later_forgery() {
        let payload = payload(BODY + 40, 7);
        let [f0, f1] = <[FragmentFrame; 2]>::try_from(fragments(&payload)).unwrap();
        let mut r = Reassembler::new(config());
        let now = Instant::now();

        r.accept(now, CHANNEL, forged(&f1, 0x01));
        r.accept(now, CHANNEL, f1.clone());
        assert_eq!(
            r.accept(now, CHANNEL, forged(&f1, 0x02)),
            stored(Placement::Replaced, Completion::Incomplete)
        );
        assert_eq!(
            r.accept(now, CHANNEL, f0),
            stored(Placement::EmptyIndex, Completion::Unmatched)
        );
        assert_eq!(
            r.accept(now, CHANNEL, f1),
            stored(Placement::Resolved, complete(&payload))
        );
    }

    #[test]
    fn completed_key_is_suppressed_for_the_absolute_timeout() {
        let payload = payload(SINGLE + 1, 2);
        let [f0, f1] = <[FragmentFrame; 2]>::try_from(fragments(&payload)).unwrap();
        let mut r = Reassembler::new(config());
        let t0 = Instant::now();

        r.accept(t0, CHANNEL, f0.clone());
        r.accept(t0, CHANNEL, f1.clone());
        let flood_copy = t0 + Duration::from_secs(119);
        assert_eq!(
            r.accept(flood_copy, CHANNEL, f0.clone()),
            Outcome::Suppressed
        );
        assert_eq!(
            r.accept(flood_copy, CHANNEL, f1.clone()),
            Outcome::Suppressed
        );
        assert_eq!(r.pending_len(), 0);

        let resend = t0 + Duration::from_secs(120);
        r.sweep_expired(resend);
        assert_eq!(
            r.accept(resend, CHANNEL, f0),
            stored(first(), Completion::Incomplete)
        );
        assert_eq!(
            r.accept(resend, CHANNEL, f1),
            stored(Placement::EmptyIndex, complete(&payload))
        );
    }

    #[test]
    fn idle_timeout_expires_an_incomplete_assembly() {
        let payload = payload(SINGLE + 1, 4);
        let [f0, _] = <[FragmentFrame; 2]>::try_from(fragments(&payload)).unwrap();
        let mut r = Reassembler::new(config());
        let t0 = Instant::now();

        r.accept(t0, CHANNEL, f0);
        assert_eq!(r.sweep_expired(t0 + Duration::from_secs(59)), 0);
        assert_eq!(r.sweep_expired(t0 + Duration::from_secs(60)), 1);
        assert_eq!(r.pending_len(), 0);
    }

    #[test]
    fn absolute_timeout_expires_an_assembly_despite_progress() {
        let payload = payload(3 * BODY + 1, 6);
        let frames = fragments(&payload);
        let mut r = Reassembler::new(config());
        let t0 = Instant::now();

        r.accept(t0, CHANNEL, frames[0].clone());
        r.accept(t0 + Duration::from_secs(59), CHANNEL, frames[1].clone());
        r.accept(t0 + Duration::from_secs(118), CHANNEL, frames[2].clone());
        assert_eq!(r.sweep_expired(t0 + Duration::from_secs(119)), 0);
        assert_eq!(r.sweep_expired(t0 + Duration::from_secs(120)), 1);
    }

    #[test]
    fn full_pending_table_evicts_the_oldest_incomplete_assembly() {
        let mut cfg = config();
        cfg.max_pending = 2;
        let mut r = Reassembler::new(cfg);
        let t0 = Instant::now();
        let [a0, a1] = <[FragmentFrame; 2]>::try_from(fragments(&payload(SINGLE + 1, 10))).unwrap();
        let [b0, b1] = <[FragmentFrame; 2]>::try_from(fragments(&payload(SINGLE + 1, 20))).unwrap();
        let c = payload(SINGLE + 1, 30);
        let [c0, c1] = <[FragmentFrame; 2]>::try_from(fragments(&c)).unwrap();

        r.accept(t0, CHANNEL, a0);
        r.accept(t0 + Duration::from_secs(1), CHANNEL, b0);
        assert_eq!(
            r.accept(t0 + Duration::from_secs(2), CHANNEL, c0),
            stored(
                Placement::NewAssembly { evicted: true },
                Completion::Incomplete
            )
        );
        assert_eq!(r.pending_len(), 2);
        assert!(matches!(
            r.accept(t0 + Duration::from_secs(3), CHANNEL, b1),
            Outcome::Stored {
                completion: Completion::Complete(_),
                ..
            }
        ));
        assert_eq!(
            r.accept(t0 + Duration::from_secs(3), CHANNEL, c1),
            stored(Placement::EmptyIndex, complete(&c))
        );
        assert_eq!(
            r.accept(t0 + Duration::from_secs(4), CHANNEL, a1),
            stored(first(), Completion::Incomplete)
        );
    }

    #[test]
    fn channel_and_fragment_count_are_part_of_the_key() {
        let payload = payload(SINGLE + 1, 8);
        let [f0, f1] = <[FragmentFrame; 2]>::try_from(fragments(&payload)).unwrap();
        let mut r = Reassembler::new(config());
        let now = Instant::now();

        r.accept(now, CHANNEL, f0.clone());
        assert_eq!(
            r.accept(now, CHANNEL + 1, forged(&f0, 0x11)),
            stored(first(), Completion::Incomplete)
        );
        let other_count = FragmentFrame {
            count: 3,
            ..forged(&f0, 0x22)
        };
        assert_eq!(
            r.accept(now, CHANNEL, other_count),
            stored(first(), Completion::Incomplete)
        );
        assert_eq!(r.pending_len(), 3);
        assert_eq!(
            r.accept(now, CHANNEL, f1),
            stored(Placement::EmptyIndex, complete(&payload))
        );
    }
}
