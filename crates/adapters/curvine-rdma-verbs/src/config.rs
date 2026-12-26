// Copyright 2025 OPPO.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Platform-independent configuration for [`crate::VerbsBackend`].

use curvine_rdma::{PollMode, DEFAULT_MIN_RNR_TIMER, DEFAULT_SPIN_GRACE_US};
use std::net::IpAddr;

/// Configuration for [`crate::VerbsBackend`].
#[derive(Debug, Clone)]
pub struct VerbsConfig {
    pub exclude_efa: bool,
    pub preferred_local_ip: Option<IpAddr>,
    pub allow_foreign_subnet: bool,
    pub ipv4_prefix_len: u8,
    pub ipv6_prefix_len: u8,
    pub cq_poll_mode: PollMode,
    pub spin_grace_us: u64,
    pub max_cq_entries: usize,
    pub max_send_wr: u32,
    pub max_recv_wr: u32,
    pub min_rnr_timer: u8,
    pub traffic_class: u8,
}

impl Default for VerbsConfig {
    fn default() -> Self {
        Self {
            exclude_efa: true,
            preferred_local_ip: None,
            allow_foreign_subnet: false,
            ipv4_prefix_len: 24,
            ipv6_prefix_len: 64,
            cq_poll_mode: PollMode::Adaptive,
            spin_grace_us: DEFAULT_SPIN_GRACE_US,
            max_cq_entries: 16_384,
            max_send_wr: 256,
            max_recv_wr: 256,
            min_rnr_timer: DEFAULT_MIN_RNR_TIMER,
            traffic_class: 0,
        }
    }
}
