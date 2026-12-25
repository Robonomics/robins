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
//! MeshCore companion radio ingress transport.
//!
//! Receives Connectivity Protocol frames carried in MeshCore group channel
//! datagrams (`src/protobufs/transport/meshcore/v1.md`) from a companion radio
//! on USB serial.

pub mod companion;
pub mod reassembly;

use super::frame::FrameLimits;

/// MeshCore v1 frame limits: a group datagram carries at most 165 bytes (§5).
pub const FRAME_LIMITS: FrameLimits = FrameLimits::from_mtu(165);
