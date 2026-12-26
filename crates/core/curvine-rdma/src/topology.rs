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

//! NUMA-aware and subnet-aware RDMA rail topology selection, multi-rail striping,
//! and degraded-rail failover (`TopologyMatrix`).

use crate::error::{RdmaError, RdmaResult};
use crate::types::RailInfo;
use parking_lot::Mutex;
use std::collections::HashMap;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};

/// Policy knobs for [`TopologyMatrix`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TopologyConfig {
    /// Allow routing across mismatched subnets (default `false`: reject foreign subnets so
    /// negotiation falls back cleanly to TCP).
    pub allow_foreign_subnet: bool,
    /// IPv4 prefix length used for same-subnet matching (`0..=32`, default `24`).
    pub ipv4_prefix_len: u8,
    /// IPv6 prefix length used for same-subnet matching (`0..=128`, default `64`).
    pub ipv6_prefix_len: u8,
}

impl Default for TopologyConfig {
    fn default() -> Self {
        Self {
            allow_foreign_subnet: false,
            ipv4_prefix_len: 24,
            ipv6_prefix_len: 64,
        }
    }
}

impl TopologyConfig {
    pub fn validate(&self) -> RdmaResult<()> {
        if self.ipv4_prefix_len > 32 {
            return Err(RdmaError::InvalidToken(format!(
                "invalid ipv4_prefix_len {}, must be <= 32",
                self.ipv4_prefix_len
            )));
        }
        if self.ipv6_prefix_len > 128 {
            return Err(RdmaError::InvalidToken(format!(
                "invalid ipv6_prefix_len {}, must be <= 128",
                self.ipv6_prefix_len
            )));
        }
        Ok(())
    }
}

/// Query describing local caller NUMA socket, peer address, and optional stickiness hint.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct RailSelectionQuery {
    pub caller_numa: Option<i32>,
    pub peer_ip: Option<IpAddr>,
    pub preferred_rail: Option<u32>,
    /// Optional per-query override for [`TopologyConfig::allow_foreign_subnet`].
    pub allow_foreign_subnet_override: Option<bool>,
}

/// Ordered multi-rail plan returned by [`TopologyMatrix::plan`].
#[derive(Debug, Clone)]
pub struct TopologyPlan {
    /// Primary and ordered failover rails sorted best-first.
    pub ordered_rails: Vec<RailInfo>,
    /// Indices of equal top-tier healthy rails eligible for slice striping.
    pub primary_stripe_count: usize,
}

impl TopologyPlan {
    pub fn primary(&self) -> &RailInfo {
        &self.ordered_rails[0]
    }

    pub fn failovers(&self) -> &[RailInfo] {
        &self.ordered_rails[1..]
    }

    /// Selects a stripe rail for `slice_idx` across the top-tier equivalent rails.
    pub fn assign_slice_rail(&self, slice_idx: usize) -> &RailInfo {
        let width = self
            .primary_stripe_count
            .max(1)
            .min(self.ordered_rails.len());
        &self.ordered_rails[slice_idx % width]
    }
}

struct RailState {
    info: RailInfo,
    healthy: AtomicBool,
    active_load: AtomicUsize,
    failover_events: AtomicU64,
}

/// RAII lease decrementing a rail's active load balance weight when dropped.
pub struct RailLoadGuard<'a> {
    state: &'a RailState,
}

impl Drop for RailLoadGuard<'_> {
    fn drop(&mut self) {
        self.state.active_load.fetch_sub(1, Ordering::AcqRel);
    }
}

/// NUMA + subnet + link-speed + health matrix across local RDMA rails.
pub struct TopologyMatrix {
    config: TopologyConfig,
    rails: Box<[RailState]>,
    by_rail_index: HashMap<u32, usize>,
    rr_cursors: Mutex<HashMap<Vec<u32>, usize>>,
}

impl TopologyMatrix {
    pub fn new(rails: Vec<RailInfo>, config: TopologyConfig) -> RdmaResult<Self> {
        config.validate()?;
        if rails.is_empty() {
            return Err(RdmaError::NoDevice(
                "cannot construct TopologyMatrix without at least one rail".to_string(),
            ));
        }
        let mut by_rail_index = HashMap::with_capacity(rails.len());
        let mut states = Vec::with_capacity(rails.len());
        for (pos, info) in rails.into_iter().enumerate() {
            if by_rail_index.insert(info.rail_index, pos).is_some() {
                return Err(RdmaError::InvalidToken(format!(
                    "duplicate rail_index {} in TopologyMatrix",
                    info.rail_index
                )));
            }
            states.push(RailState {
                info,
                healthy: AtomicBool::new(true),
                active_load: AtomicUsize::new(0),
                failover_events: AtomicU64::new(0),
            });
        }
        Ok(Self {
            config,
            rails: states.into_boxed_slice(),
            by_rail_index,
            rr_cursors: Mutex::new(HashMap::new()),
        })
    }

    pub fn config(&self) -> TopologyConfig {
        self.config
    }

    pub fn rail_count(&self) -> usize {
        self.rails.len()
    }

    pub fn rail(&self, rail_index: u32) -> Option<&RailInfo> {
        self.by_rail_index
            .get(&rail_index)
            .map(|&idx| &self.rails[idx].info)
    }

    pub fn mark_rail_down(&self, rail_index: u32) -> bool {
        if let Some(&idx) = self.by_rail_index.get(&rail_index) {
            let was_up = self.rails[idx].healthy.swap(false, Ordering::AcqRel);
            if was_up {
                self.rails[idx]
                    .failover_events
                    .fetch_add(1, Ordering::Relaxed);
            }
            was_up
        } else {
            false
        }
    }

    pub fn mark_rail_up(&self, rail_index: u32) -> bool {
        if let Some(&idx) = self.by_rail_index.get(&rail_index) {
            self.rails[idx].healthy.swap(true, Ordering::AcqRel);
            true
        } else {
            false
        }
    }

    pub fn is_rail_healthy(&self, rail_index: u32) -> bool {
        self.by_rail_index
            .get(&rail_index)
            .map(|&idx| self.rails[idx].healthy.load(Ordering::Acquire))
            .unwrap_or(false)
    }

    pub fn failover_count(&self, rail_index: u32) -> u64 {
        self.by_rail_index
            .get(&rail_index)
            .map(|&idx| self.rails[idx].failover_events.load(Ordering::Acquire))
            .unwrap_or(0)
    }

    /// Acquires an RAII active-load counter on `rail_index` for least-loaded tie breaking.
    pub fn acquire_load_guard(&self, rail_index: u32) -> Option<RailLoadGuard<'_>> {
        let &idx = self.by_rail_index.get(&rail_index)?;
        self.rails[idx].active_load.fetch_add(1, Ordering::AcqRel);
        Some(RailLoadGuard {
            state: &self.rails[idx],
        })
    }

    /// Selects the single best healthy rail for `query`, round-robining independently within
    /// any equivalent top-tier group without aliasing across distinct NUMA/subnet groups.
    pub fn select_rail(&self, query: &RailSelectionQuery) -> RdmaResult<&RailInfo> {
        let ranked = self.rank_candidates(query)?;
        let allow_foreign = query
            .allow_foreign_subnet_override
            .unwrap_or(self.config.allow_foreign_subnet);
        let top_tier = ranked[0].tier_key;
        let top_len = ranked
            .iter()
            .take_while(|cand| cand.tier_key == top_tier)
            .count();
        let chosen_idx = if ranked[0].tier_key.preferred || top_len == 1 {
            ranked[0].pos
        } else {
            // Key the round-robin cursor by the immutable static topology group (ignoring rail
            // health and active_load fluctuations) so failover combinations cannot create 2^N keys.
            let target_static = (
                top_tier.subnet_tier,
                top_tier.numa_tier,
                top_tier.roce_v2,
                top_tier.speed_gbps,
            );
            let mut static_group: Vec<u32> = self
                .rails
                .iter()
                .filter_map(|state| {
                    let st = static_tier_for_query(
                        &state.info,
                        query,
                        allow_foreign,
                        self.config.ipv4_prefix_len,
                        self.config.ipv6_prefix_len,
                    )?;
                    (st == target_static).then_some(state.info.rail_index)
                })
                .collect();
            static_group.sort_unstable();
            let top_rail_ids: Vec<u32> = ranked[..top_len].iter().map(|c| c.rail_index).collect();
            let mut cursors = self.rr_cursors.lock();
            let group_len = static_group.len();
            let mut chosen_pos = ranked[0].pos;
            let start_cursor = {
                let c = cursors.entry(static_group.clone()).or_insert(0);
                *c
            };
            for offset in 0..group_len {
                let idx = (start_cursor + offset) % group_len;
                let candidate_rail = static_group[idx];
                if top_rail_ids.contains(&candidate_rail) {
                    if let Some(c) = cursors.get_mut(&static_group) {
                        *c = (idx + 1) % group_len;
                    }
                    chosen_pos = ranked
                        .iter()
                        .take(top_len)
                        .find(|c| c.rail_index == candidate_rail)
                        .expect("top_len winner exists")
                        .pos;
                    break;
                }
            }
            chosen_pos
        };
        Ok(&self.rails[chosen_idx].info)
    }

    /// Builds an ordered multi-rail plan (primary, stripe group, and failover backup rails).
    pub fn plan(&self, query: &RailSelectionQuery) -> RdmaResult<TopologyPlan> {
        let ranked = self.rank_candidates(query)?;
        let top_tier = ranked[0].tier_key;
        let primary_stripe_count = ranked
            .iter()
            .take_while(|cand| {
                cand.tier_key.subnet_tier == top_tier.subnet_tier
                    && cand.tier_key.numa_tier == top_tier.numa_tier
                    && cand.tier_key.roce_v2 == top_tier.roce_v2
                    && cand.tier_key.speed_gbps == top_tier.speed_gbps
            })
            .count();
        let ordered_rails = ranked
            .into_iter()
            .map(|cand| self.rails[cand.pos].info.clone())
            .collect();
        Ok(TopologyPlan {
            ordered_rails,
            primary_stripe_count,
        })
    }

    fn rank_candidates(&self, query: &RailSelectionQuery) -> RdmaResult<Vec<RankedRail>> {
        let allow_foreign = query
            .allow_foreign_subnet_override
            .unwrap_or(self.config.allow_foreign_subnet);
        let mut any_healthy = false;
        let mut cands = Vec::with_capacity(self.rails.len());

        for (pos, state) in self.rails.iter().enumerate() {
            if !state.healthy.load(Ordering::Acquire) {
                continue;
            }
            any_healthy = true;
            let Some((subnet_tier, numa_tier, roce_v2, speed_gbps)) = static_tier_for_query(
                &state.info,
                query,
                allow_foreign,
                self.config.ipv4_prefix_len,
                self.config.ipv6_prefix_len,
            ) else {
                // Address-family mismatch or disallowed foreign subnet stays ineligible.
                continue;
            };
            let preferred = query.preferred_rail == Some(state.info.rail_index);
            let active_load = state.active_load.load(Ordering::Acquire);
            cands.push(RankedRail {
                pos,
                tier_key: TierKey {
                    subnet_tier,
                    numa_tier,
                    roce_v2,
                    speed_gbps,
                    preferred,
                    neg_load: usize::MAX - active_load,
                },
                rail_index: state.info.rail_index,
            });
        }

        if !any_healthy {
            return Err(RdmaError::NoDevice(
                "all local RDMA rails are marked down".to_string(),
            ));
        }
        if cands.is_empty() {
            return Err(RdmaError::HandshakeRejected(format!(
                "no local RDMA rail matches peer subnet {:?} with allow_foreign_subnet={}",
                query.peer_ip, allow_foreign
            )));
        }

        cands.sort_unstable_by(|a, b| {
            b.tier_key
                .cmp(&a.tier_key)
                .then_with(|| a.rail_index.cmp(&b.rail_index))
        });
        Ok(cands)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
struct TierKey {
    subnet_tier: u8,
    numa_tier: u8,
    roce_v2: bool,
    speed_gbps: u32,
    preferred: bool,
    neg_load: usize,
}

struct RankedRail {
    pos: usize,
    tier_key: TierKey,
    rail_index: u32,
}

fn static_tier_for_query(
    info: &RailInfo,
    query: &RailSelectionQuery,
    allow_foreign: bool,
    ipv4_prefix_len: u8,
    ipv6_prefix_len: u8,
) -> Option<(u8, u8, bool, u32)> {
    let subnet_tier = classify_subnet(info, query.peer_ip, ipv4_prefix_len, ipv6_prefix_len)?;
    if subnet_tier == 0 && !allow_foreign {
        return None;
    }
    let numa_tier = match (query.caller_numa, info.numa_node) {
        (Some(a), Some(b)) if a == b => 2u8,
        (None, _) | (_, None) => 1u8,
        (Some(_), Some(_)) => 0u8,
    };
    Some((subnet_tier, numa_tier, info.roce_v2, info.active_speed_gbps))
}

fn canonicalize_ip(ip: IpAddr) -> IpAddr {
    match ip {
        IpAddr::V6(v6) => match v6.to_ipv4_mapped() {
            Some(v4) => IpAddr::V4(v4),
            None => IpAddr::V6(v6),
        },
        v4 @ IpAddr::V4(_) => v4,
    }
}

fn classify_subnet(
    rail: &RailInfo,
    peer_ip: Option<IpAddr>,
    ipv4_prefix_len: u8,
    ipv6_prefix_len: u8,
) -> Option<u8> {
    let gid_ip =
        (rail.roce_v2 && rail.gid != [0u8; 16]).then(|| canonicalize_ip(IpAddr::from(rail.gid)));
    let effective_local = match (rail.local_ip, gid_ip) {
        (Some(local), Some(gid)) => {
            let cl = canonicalize_ip(local);
            // Reject dual-stack rails whose local_ip and selected RoCEv2 GID disagree in address family.
            if !matches!(
                (cl, gid),
                (IpAddr::V4(_), IpAddr::V4(_)) | (IpAddr::V6(_), IpAddr::V6(_))
            ) {
                return None;
            }
            Some(gid)
        }
        (Some(local), None) => Some(canonicalize_ip(local)),
        (None, Some(gid)) => Some(gid),
        (None, None) if rail.roce_v2 => return None,
        (None, None) => None,
    };
    let Some(peer) = peer_ip else {
        return Some(1);
    };
    match effective_local {
        Some(local) => {
            let cp = canonicalize_ip(peer);
            match (local, cp) {
                (IpAddr::V4(va), IpAddr::V4(vb)) => {
                    Some(if ipv4_same_subnet(va, vb, ipv4_prefix_len) {
                        2
                    } else {
                        0
                    })
                }
                (IpAddr::V6(va), IpAddr::V6(vb)) => {
                    Some(if ipv6_same_subnet(va, vb, ipv6_prefix_len) {
                        2
                    } else {
                        0
                    })
                }
                _ => None,
            }
        }
        None => Some(1),
    }
}

/// Checks whether two IP addresses belong to the same subnet (normalizing IPv4-mapped IPv6).
pub fn same_subnet(a: IpAddr, b: IpAddr, ipv4_prefix_len: u8, ipv6_prefix_len: u8) -> bool {
    match (canonicalize_ip(a), canonicalize_ip(b)) {
        (IpAddr::V4(va), IpAddr::V4(vb)) => ipv4_same_subnet(va, vb, ipv4_prefix_len),
        (IpAddr::V6(va), IpAddr::V6(vb)) => ipv6_same_subnet(va, vb, ipv6_prefix_len),
        _ => false,
    }
}

fn ipv4_same_subnet(a: Ipv4Addr, b: Ipv4Addr, prefix_len: u8) -> bool {
    if prefix_len == 0 {
        return true;
    }
    let mask = u32::MAX
        .checked_shl(32 - prefix_len.min(32) as u32)
        .unwrap_or(0);
    (u32::from(a) & mask) == (u32::from(b) & mask)
}

fn ipv6_same_subnet(a: Ipv6Addr, b: Ipv6Addr, prefix_len: u8) -> bool {
    if prefix_len == 0 {
        return true;
    }
    let mask = u128::MAX
        .checked_shl(128 - prefix_len.min(128) as u32)
        .unwrap_or(0);
    (u128::from(a) & mask) == (u128::from(b) & mask)
}

/// Parses Linux sysfs CPU range strings such as `"0-15,32-47"` to test membership of `cpu_id`.
pub fn cpulist_contains(cpulist: &str, cpu_id: usize) -> bool {
    for part in cpulist.trim().split(',') {
        let token = part.trim();
        if token.is_empty() {
            continue;
        }
        if let Some((start_s, end_s)) = token.split_once('-') {
            if let (Ok(start), Ok(end)) = (
                start_s.trim().parse::<usize>(),
                end_s.trim().parse::<usize>(),
            ) {
                if start <= cpu_id && cpu_id <= end {
                    return true;
                }
            }
        } else if let Ok(single) = token.parse::<usize>() {
            if single == cpu_id {
                return true;
            }
        }
    }
    false
}

/// Best-effort local NUMA node detection for caller-side affinity matching.
pub fn detect_current_numa_node() -> Option<i32> {
    #[cfg(target_os = "linux")]
    {
        let cpu = unsafe { libc::sched_getcpu() };
        if cpu < 0 {
            return None;
        }
        let cpu_idx = cpu as usize;
        let entries = std::fs::read_dir("/sys/devices/system/node").ok()?;
        for entry in entries.flatten() {
            let name = entry.file_name();
            let Some(name_str) = name.to_str() else {
                continue;
            };
            let Some(node_str) = name_str.strip_prefix("node") else {
                continue;
            };
            let Ok(node_id) = node_str.parse::<i32>() else {
                continue;
            };
            if let Ok(cpulist) = std::fs::read_to_string(entry.path().join("cpulist")) {
                if cpulist_contains(&cpulist, cpu_idx) {
                    return Some(node_id);
                }
            }
        }
        None
    }
    #[cfg(not(target_os = "linux"))]
    {
        None
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn fake_rail(
        rail_index: u32,
        numa_node: Option<i32>,
        ip: Option<&str>,
        speed: u32,
        roce_v2: bool,
    ) -> RailInfo {
        RailInfo {
            rail_index,
            device_name: format!("mlx5_{rail_index}"),
            port_num: 1,
            gid_index: 3,
            gid: [0; 16],
            lid: 0,
            active_mtu_bytes: 4096,
            active_mtu_enum: 5,
            active_speed_gbps: speed,
            max_mr_size: u64::MAX,
            numa_node,
            local_ip: ip.map(|s| s.parse().unwrap()),
            roce_v2,
        }
    }

    #[test]
    fn numa_and_subnet_affinity_selects_optimal_rail_and_rejects_foreign_subnet() {
        let matrix = TopologyMatrix::new(
            vec![
                fake_rail(0, Some(0), Some("192.0.2.11"), 200, true),
                fake_rail(1, Some(1), Some("192.0.2.12"), 200, true),
                fake_rail(2, Some(0), Some("198.51.100.11"), 400, true),
            ],
            TopologyConfig::default(),
        )
        .unwrap();

        // Caller on NUMA 1 targeting 192.0.2.50 must prefer rail 1 (same subnet + NUMA 1).
        let q1 = RailSelectionQuery {
            caller_numa: Some(1),
            peer_ip: Some("192.0.2.50".parse().unwrap()),
            ..Default::default()
        };
        assert_eq!(matrix.select_rail(&q1).unwrap().rail_index, 1);

        // Caller on NUMA 0 targeting 192.0.2.50 prefers rail 0.
        let q0 = RailSelectionQuery {
            caller_numa: Some(0),
            peer_ip: Some("192.0.2.50".parse().unwrap()),
            ..Default::default()
        };
        assert_eq!(matrix.select_rail(&q0).unwrap().rail_index, 0);

        // Peer on unknown subnet 203.0.113.1 rejects when allow_foreign_subnet=false.
        let foreign = RailSelectionQuery {
            caller_numa: Some(0),
            peer_ip: Some("203.0.113.1".parse().unwrap()),
            ..Default::default()
        };
        assert!(matches!(
            matrix.select_rail(&foreign),
            Err(RdmaError::HandshakeRejected(_))
        ));

        // Same peer with allow_foreign_subnet_override=true falls back to fastest same-NUMA rail 2.
        let foreign_ok = RailSelectionQuery {
            caller_numa: Some(0),
            peer_ip: Some("203.0.113.1".parse().unwrap()),
            allow_foreign_subnet_override: Some(true),
            ..Default::default()
        };
        assert_eq!(matrix.select_rail(&foreign_ok).unwrap().rail_index, 2);

        // Even with allow_foreign_subnet=true, incompatible native IPv6 rail must never be picked
        // for an IPv4 peer when a slower foreign-subnet IPv4 rail is available.
        let af_matrix = TopologyMatrix::new(
            vec![
                fake_rail(0, Some(0), Some("2001:db8::1"), 400, true),
                fake_rail(1, Some(0), Some("198.51.100.11"), 200, true),
            ],
            TopologyConfig {
                allow_foreign_subnet: true,
                ..Default::default()
            },
        )
        .unwrap();
        let ipv4_peer = RailSelectionQuery {
            caller_numa: Some(0),
            peer_ip: Some("203.0.113.1".parse().unwrap()),
            ..Default::default()
        };
        assert_eq!(af_matrix.select_rail(&ipv4_peer).unwrap().rail_index, 1);

        // RoCEv2 rail with `local_ip: None` derives address family from its GID, rejecting IPv4
        // peers when GID is native IPv6, and rejects unverifiable all-zero GID/None RoCEv2 rails.
        let mut roce_v6 = fake_rail(0, None, None, 200, true);
        roce_v6.gid = "2001:db8::1".parse::<Ipv6Addr>().unwrap().octets();
        let gid_only = TopologyMatrix::new(vec![roce_v6], TopologyConfig::default()).unwrap();
        assert!(gid_only.select_rail(&ipv4_peer).is_err());

        // Dual-stack mismatch (`local_ip` IPv4 with native IPv6 RoCEv2 GID) must also reject,
        // including when `peer_ip` is unspecified (`RailSelectionQuery::default()`).
        let mut dual_mismatch = fake_rail(0, Some(0), Some("192.0.2.15"), 200, true);
        dual_mismatch.gid = "2001:db8::1".parse::<Ipv6Addr>().unwrap().octets();
        let mismatch_matrix =
            TopologyMatrix::new(vec![dual_mismatch], TopologyConfig::default()).unwrap();
        assert!(mismatch_matrix.select_rail(&ipv4_peer).is_err());
        assert!(mismatch_matrix
            .select_rail(&RailSelectionQuery::default())
            .is_err());

        // Unverifiable RoCEv2 rail (`local_ip: None`, all-zero GID) must also reject even when
        // `peer_ip` is unspecified.
        let mut zero_gid_roce = fake_rail(0, Some(0), None, 200, true);
        zero_gid_roce.gid = [0u8; 16];
        let zero_gid_matrix =
            TopologyMatrix::new(vec![zero_gid_roce], TopologyConfig::default()).unwrap();
        assert!(zero_gid_matrix
            .select_rail(&RailSelectionQuery::default())
            .is_err());

        let mut roce_v4_mapped = fake_rail(0, None, None, 200, true);
        roce_v4_mapped.gid = "::ffff:192.0.2.15".parse::<Ipv6Addr>().unwrap().octets();
        let gid_v4_only =
            TopologyMatrix::new(vec![roce_v4_mapped], TopologyConfig::default()).unwrap();
        assert_eq!(
            gid_v4_only
                .select_rail(&RailSelectionQuery {
                    peer_ip: Some("192.0.2.1".parse().unwrap()),
                    ..Default::default()
                })
                .unwrap()
                .rail_index,
            0
        );
    }

    #[test]
    fn rail_failover_reroutes_when_primary_goes_down_and_supports_striping() {
        let matrix = TopologyMatrix::new(
            vec![
                fake_rail(0, Some(0), Some("192.0.2.11"), 200, true),
                fake_rail(1, Some(0), Some("192.0.2.12"), 200, true),
                fake_rail(2, Some(1), Some("192.0.2.13"), 200, true),
            ],
            TopologyConfig::default(),
        )
        .unwrap();

        let query = RailSelectionQuery {
            caller_numa: Some(0),
            peer_ip: Some("192.0.2.99".parse().unwrap()),
            ..Default::default()
        };
        let plan = matrix.plan(&query).unwrap();
        assert_eq!(plan.primary_stripe_count, 2);
        assert_eq!(plan.assign_slice_rail(0).rail_index, 0);
        assert_eq!(plan.assign_slice_rail(1).rail_index, 1);
        assert_eq!(plan.failovers().last().unwrap().rail_index, 2);

        // Bringing rail 0 down automatically routes plan primary to rail 1 and removes rail 0.
        assert!(matrix.mark_rail_down(0));
        assert_eq!(matrix.failover_count(0), 1);
        let degraded = matrix.plan(&query).unwrap();
        assert_eq!(degraded.primary().rail_index, 1);
        assert_eq!(degraded.ordered_rails.len(), 2);

        // Least-loaded tie break works across remaining rails 1 and 2 when NUMA unspecified.
        let any_numa = RailSelectionQuery {
            peer_ip: Some("192.0.2.99".parse().unwrap()),
            ..Default::default()
        };
        let _load = matrix.acquire_load_guard(1).unwrap();
        assert_eq!(matrix.select_rail(&any_numa).unwrap().rail_index, 2);
        drop(_load);

        matrix.mark_rail_down(1);
        matrix.mark_rail_down(2);
        assert!(matches!(
            matrix.select_rail(&query),
            Err(RdmaError::NoDevice(_))
        ));
        assert!(matrix.mark_rail_up(0));
        assert_eq!(matrix.select_rail(&query).unwrap().rail_index, 0);
        assert!(matrix.mark_rail_up(1));

        // Unavailable preferred_rail hint must not suppress round-robin across remaining equal rails.
        let stale_pref = RailSelectionQuery {
            caller_numa: Some(0),
            peer_ip: Some("192.0.2.99".parse().unwrap()),
            preferred_rail: Some(99),
            ..Default::default()
        };
        let first = matrix.select_rail(&stale_pref).unwrap().rail_index;
        let second = matrix.select_rail(&stale_pref).unwrap().rail_index;
        assert_ne!(first, second);

        // Alternating queries between two independent NUMA groups must round-robin each group
        // cleanly (`[0, 1, 0, 1]` and `[2, 3, 2, 3]`) rather than aliasing.
        let numa_matrix = std::sync::Arc::new(
            TopologyMatrix::new(
                vec![
                    fake_rail(0, Some(0), Some("192.0.2.10"), 200, true),
                    fake_rail(1, Some(0), Some("192.0.2.11"), 200, true),
                    fake_rail(2, Some(1), Some("192.0.2.12"), 200, true),
                    fake_rail(3, Some(1), Some("192.0.2.13"), 200, true),
                ],
                TopologyConfig::default(),
            )
            .unwrap(),
        );
        let qa = RailSelectionQuery {
            caller_numa: Some(0),
            peer_ip: Some("192.0.2.99".parse().unwrap()),
            ..Default::default()
        };
        let qb = RailSelectionQuery {
            caller_numa: Some(1),
            peer_ip: Some("192.0.2.99".parse().unwrap()),
            ..Default::default()
        };
        let seq_a: Vec<u32> = (0..4)
            .map(|_| {
                let r = numa_matrix.select_rail(&qa).unwrap().rail_index;
                let _ = numa_matrix.select_rail(&qb).unwrap().rail_index;
                r
            })
            .collect();
        assert_eq!(seq_a, vec![0, 1, 0, 1]);

        // Overlapping groups (unrestricted `[0, 1, 2, 3]` interleaved with NUMA-0 `[0, 1]`)
        // must preserve independent round-robin cursors without skipping rail 1.
        let q_all = RailSelectionQuery {
            peer_ip: Some("192.0.2.99".parse().unwrap()),
            ..Default::default()
        };
        let overlap_seq: Vec<u32> = (0..8)
            .map(|_| {
                let all_pick = numa_matrix.select_rail(&q_all).unwrap().rail_index;
                let _ = numa_matrix.select_rail(&qa).unwrap().rail_index;
                all_pick
            })
            .collect();
        assert_eq!(overlap_seq, vec![0, 1, 2, 3, 0, 1, 2, 3]);

        // Concurrent threads racing on NUMA 0 must each get balanced selections without colliding.
        let m1 = std::sync::Arc::clone(&numa_matrix);
        let m2 = std::sync::Arc::clone(&numa_matrix);
        let barrier = std::sync::Arc::new(std::sync::Barrier::new(2));
        let b1 = std::sync::Arc::clone(&barrier);
        let b2 = std::sync::Arc::clone(&barrier);
        let h1 = std::thread::spawn(move || {
            b1.wait();
            (0..2000)
                .map(|_| m1.select_rail(&qa).unwrap().rail_index)
                .collect::<Vec<_>>()
        });
        let h2 = std::thread::spawn(move || {
            b2.wait();
            (0..2000)
                .map(|_| m2.select_rail(&qa).unwrap().rail_index)
                .collect::<Vec<_>>()
        });
        let r1 = h1.join().unwrap();
        let r2 = h2.join().unwrap();
        let c0 = r1.iter().chain(r2.iter()).filter(|&&id| id == 0).count();
        let c1 = r1.iter().chain(r2.iter()).filter(|&&id| id == 1).count();
        assert_eq!(c0, 2000);
        assert_eq!(c1, 2000);

        // Transient active load on one rail must not multiply cursor map entries.
        let before_cursors = numa_matrix.rr_cursors.lock().len();
        {
            let _l0 = numa_matrix.acquire_load_guard(0).unwrap();
            let _l2 = numa_matrix.acquire_load_guard(2).unwrap();
            let _ = numa_matrix.select_rail(&q_all).unwrap();
            let _ = numa_matrix.select_rail(&q_all).unwrap();
        }
        let after_cursors = numa_matrix.rr_cursors.lock().len();
        assert_eq!(after_cursors, before_cursors);

        // Rail health subsets across equivalent rails must share a single static cursor entry.
        let health_rails: Vec<RailInfo> = (0..8)
            .map(|idx| RailInfo {
                rail_index: idx,
                device_name: format!("mlx5_{idx}"),
                port_num: 1,
                gid_index: 3,
                gid: [0; 16],
                lid: 0,
                active_mtu_bytes: 4096,
                active_mtu_enum: 5,
                active_speed_gbps: 200,
                max_mr_size: u64::MAX / 2,
                numa_node: Some(0),
                local_ip: Some("192.0.2.10".parse().unwrap()),
                roce_v2: false,
            })
            .collect();
        let health_matrix = TopologyMatrix::new(health_rails, TopologyConfig::default()).unwrap();
        let q_health = RailSelectionQuery::default();
        for mask in 1u32..256 {
            for idx in 0..8 {
                if (mask & (1 << idx)) != 0 {
                    health_matrix.mark_rail_up(idx);
                } else {
                    health_matrix.mark_rail_down(idx);
                }
            }
            let _ = health_matrix.select_rail(&q_health).unwrap();
        }
        assert_eq!(health_matrix.rr_cursors.lock().len(), 1);
    }

    #[test]
    fn subnet_canonicalizes_ipv4_mapped_ipv6_and_parses_cpulist() {
        assert!(same_subnet(
            "::ffff:192.0.2.5".parse().unwrap(),
            "192.0.2.22".parse().unwrap(),
            24,
            64
        ));
        assert!(!same_subnet(
            "::ffff:192.0.2.5".parse().unwrap(),
            "198.51.100.22".parse().unwrap(),
            24,
            64
        ));
        assert!(same_subnet(
            "2001:db8:1::1".parse().unwrap(),
            "2001:db8:1::2".parse().unwrap(),
            24,
            64
        ));
        assert!(cpulist_contains("0-3,8,16-19\n", 17));
        assert!(!cpulist_contains("0-3,8,16-19\n", 7));
    }
}
