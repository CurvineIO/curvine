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

//! RoCEv2 GID auto-selection, EFA device exclusion, and sysfs NUMA/IP attribute helpers.

use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};
use std::path::Path;

/// Selected GID metadata for one active RDMA port.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SelectedGid {
    pub gid_index: u8,
    pub gid: [u8; 16],
    pub local_ip: Option<IpAddr>,
    pub roce_v2: bool,
    pub netdev: Option<String>,
}

/// One queried GID slot entry used by [`select_roce_v2_gid`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GidSlotCandidate {
    pub gid_index: u8,
    pub gid: [u8; 16],
    pub gid_type: String,
    pub netdev: Option<String>,
}

/// Returns `true` for AWS EFA device names that must be skipped when `exclude_efa = true`.
pub fn is_efa_device(dev_name: &str) -> bool {
    dev_name.starts_with("efa")
}

/// Converts a 16-byte GID to either an IPv4 address (if IPv4-mapped `::ffff:a.b.c.d`) or IPv6.
pub fn gid_to_ip(gid: [u8; 16]) -> IpAddr {
    let v6 = Ipv6Addr::from(gid);
    if let Some(v4) = v6.to_ipv4_mapped() {
        IpAddr::V4(v4)
    } else {
        IpAddr::V6(v6)
    }
}

/// Returns `true` when `ip` is a routable non-link-local IPv4 or global unicast IPv6 address.
pub fn is_eligible_gid_ip(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(v4) => {
            !v4.is_unspecified()
                && !v4.is_loopback()
                && !v4.is_link_local()
                && !v4.is_broadcast()
                && !v4.is_multicast()
        }
        IpAddr::V6(v6) => {
            if v6.is_unspecified() || v6.is_loopback() || v6.is_multicast() {
                return false;
            }
            // Exclude fe80::/10 link-local IPv6 addresses per SPEC §3.2.
            let first16 = v6.segments()[0];
            (first16 & 0xffc0) != 0xfe80
        }
    }
}

/// Converts an `active_mtu` Verbs enum (`1..=5`) to MTU byte size.
pub fn mtu_enum_to_bytes(mtu_enum: u8) -> u32 {
    match mtu_enum {
        1 => 256,
        2 => 512,
        3 => 1024,
        4 => 2048,
        5 => 4096,
        _ => 1024,
    }
}

/// Converts Verbs `(active_width, active_speed)` port attributes to link bandwidth in Gbps.
///
/// Matches Linux `/sys/class/infiniband/<dev>/ports/<p>/rate` encoding.
pub fn port_speed_gbps(active_width: u8, active_speed: u8) -> u32 {
    let lanes: u32 = match active_width {
        1 => 1,
        2 => 4,
        4 => 8,
        8 => 12,
        16 => 2,
        _ => 1,
    };
    // Nominal line rate in tenths of Gbps per lane (rough rounding to integer Gbps total).
    let per_lane_mbps: u32 = match active_speed {
        1 => 2_500,      // SDR 2.5 Gbps
        2 => 5_000,      // DDR 5 Gbps
        4 | 8 => 10_000, // QDR / FDR10
        16 => 14_000,    // FDR
        32 => 25_000,    // EDR / 25GbE
        64 => 50_000,    // HDR / 50GbE
        128 => 100_000,  // NDR / 100GbE
        _ => 0,
    };
    (lanes * per_lane_mbps) / 1000
}

/// Selects the best RoCEv2 GID from `candidates` following `SPEC-RDMA-001` §3.2:
/// 1. Keep only `"RoCE v2"` entries with non-zero, non-link-local GIDs (`!fe80::/10`);
/// 2. Prefer an entry matching `preferred_local_ip`;
/// 3. Else prefer an IPv4-mapped GID (`::ffff:a.b.c.d`);
/// 4. Else fall back to a global unicast IPv6 entry.
pub fn select_roce_v2_gid(
    candidates: &[GidSlotCandidate],
    preferred_local_ip: Option<IpAddr>,
) -> Option<SelectedGid> {
    let mut best: Option<(u8, SelectedGid)> = None;
    for cand in candidates {
        if cand.gid_type.trim() != "RoCE v2" || cand.gid == [0u8; 16] {
            continue;
        }
        let ip = gid_to_ip(cand.gid);
        if !is_eligible_gid_ip(ip) {
            continue;
        }
        let score = if preferred_local_ip.is_some_and(|pref| pref == ip) {
            3u8
        } else if matches!(ip, IpAddr::V4(_)) {
            2u8
        } else {
            1u8
        };
        let replace = match &best {
            None => true,
            Some((best_score, best_sel)) => {
                score > *best_score || (score == *best_score && cand.gid_index < best_sel.gid_index)
            }
        };
        if replace {
            best = Some((
                score,
                SelectedGid {
                    gid_index: cand.gid_index,
                    gid: cand.gid,
                    local_ip: Some(ip),
                    roce_v2: true,
                    netdev: cand.netdev.clone(),
                },
            ));
        }
    }
    best.map(|(_, sel)| sel)
}

/// Reads RoCEv2 sysfs attributes (`gid_attrs/types/<idx>` and `gid_attrs/ndevs/<idx>`)
/// under `sysfs_root` (usually `/sys/class/infiniband`).
pub fn read_sysfs_gid_meta(
    sysfs_root: &Path,
    dev_name: &str,
    port_num: u8,
    gid_index: u8,
) -> Option<(String, Option<String>)> {
    let port_dir = sysfs_root
        .join(dev_name)
        .join("ports")
        .join(port_num.to_string())
        .join("gid_attrs");
    let gid_type = std::fs::read_to_string(port_dir.join("types").join(gid_index.to_string()))
        .ok()?
        .trim()
        .to_string();
    let netdev = std::fs::read_to_string(port_dir.join("ndevs").join(gid_index.to_string()))
        .ok()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty());
    Some((gid_type, netdev))
}

/// Reads the HCA NUMA node from `/sys/class/infiniband/<dev>/device/numa_node` (or `-1` mapped to `None`).
pub fn read_sysfs_numa_node(sysfs_root: &Path, dev_name: &str) -> Option<i32> {
    let path = sysfs_root.join(dev_name).join("device").join("numa_node");
    let raw = std::fs::read_to_string(path).ok()?;
    let val: i32 = raw.trim().parse().ok()?;
    (val >= 0).then_some(val)
}

/// Reads system `RLIMIT_MEMLOCK` soft limit on Unix.
#[cfg(unix)]
pub fn query_memlock_limit_bytes() -> Option<u64> {
    let mut rlim = libc::rlimit {
        rlim_cur: 0,
        rlim_max: 0,
    };
    // SAFETY: valid stack `rlimit` struct pointer passed to `getrlimit`.
    let rc = unsafe { libc::getrlimit(libc::RLIMIT_MEMLOCK, &mut rlim) };
    if rc != 0 {
        return None;
    }
    if rlim.rlim_cur == libc::RLIM_INFINITY {
        Some(u64::MAX)
    } else {
        #[allow(clippy::useless_conversion)]
        Some(u64::from(rlim.rlim_cur))
    }
}

#[cfg(not(unix))]
pub fn query_memlock_limit_bytes() -> Option<u64> {
    None
}

/// Reads Linux `/proc/meminfo` static hugepage counts (`HugePages_Total`, `HugePages_Free`).
pub fn query_proc_hugepages(proc_meminfo: &Path) -> (Option<u64>, Option<u64>) {
    let Ok(content) = std::fs::read_to_string(proc_meminfo) else {
        return (None, None);
    };
    let mut total = None;
    let mut free = None;
    for line in content.lines() {
        if let Some(rest) = line.strip_prefix("HugePages_Total:") {
            total = rest.trim().parse::<u64>().ok();
        } else if let Some(rest) = line.strip_prefix("HugePages_Free:") {
            free = rest.trim().parse::<u64>().ok();
        }
    }
    (total, free)
}

/// Formats an IPv4 address as an IPv4-mapped 16-byte RoCEv2 GID (`::ffff:a.b.c.d`).
pub fn ipv4_to_mapped_gid(ip: Ipv4Addr) -> [u8; 16] {
    ip.to_ipv6_mapped().octets()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn select_gid_prefers_ipv4_and_rejects_link_local_and_rocev1() {
        let fe80 = Ipv6Addr::new(0xfe80, 0, 0, 0, 0x0202, 0xc9ff, 0xfe00, 0x0001).octets();
        let v6_global = Ipv6Addr::new(0x2001, 0xdb8, 0, 1, 0, 0, 0, 0x42).octets();
        let v4_a = ipv4_to_mapped_gid(Ipv4Addr::new(192, 0, 2, 57));
        let v4_b = ipv4_to_mapped_gid(Ipv4Addr::new(198, 51, 100, 10));

        let candidates = vec![
            GidSlotCandidate {
                gid_index: 0,
                gid: fe80,
                gid_type: "IB/RoCE v1".to_string(),
                netdev: Some("bond0".into()),
            },
            GidSlotCandidate {
                gid_index: 1,
                gid: fe80,
                gid_type: "RoCE v2".to_string(),
                netdev: Some("bond0".into()),
            },
            GidSlotCandidate {
                gid_index: 2,
                gid: v6_global,
                gid_type: "RoCE v2".to_string(),
                netdev: Some("bond0".into()),
            },
            GidSlotCandidate {
                gid_index: 3,
                gid: v4_a,
                gid_type: "RoCE v2".to_string(),
                netdev: Some("bond1".into()),
            },
            GidSlotCandidate {
                gid_index: 4,
                gid: v4_b,
                gid_type: "RoCE v2".to_string(),
                netdev: Some("bond0".into()),
            },
        ];

        // Without preferred IP: picks IPv4-mapped over global IPv6, skipping IB/RoCE v1 and fe80.
        let sel = select_roce_v2_gid(&candidates, None).unwrap();
        assert_eq!(sel.gid_index, 3);
        assert_eq!(sel.local_ip, Some(IpAddr::V4(Ipv4Addr::new(192, 0, 2, 57))));
        assert!(sel.roce_v2);

        // With preferred local IP matching index 4: promotes index 4 cleanly.
        let sel_pref = select_roce_v2_gid(
            &candidates,
            Some(IpAddr::V4(Ipv4Addr::new(198, 51, 100, 10))),
        )
        .unwrap();
        assert_eq!(sel_pref.gid_index, 4);

        // Without IPv4 entries: falls back to global unicast IPv6, still rejecting fe80.
        let sel_v6 = select_roce_v2_gid(&candidates[..3], None).unwrap();
        assert_eq!(sel_v6.gid_index, 2);

        assert!(is_efa_device("efa_0"));
        assert!(!is_efa_device("mlx5_bond_0"));
        assert!(!is_efa_device("rxe0"));

        // Loopback and limited broadcast IPv4 must be excluded from RoCE GID eligibility.
        assert!(!is_eligible_gid_ip(IpAddr::V4(Ipv4Addr::LOCALHOST)));
        assert!(!is_eligible_gid_ip(IpAddr::V4(Ipv4Addr::BROADCAST)));
        let bad_only = vec![
            GidSlotCandidate {
                gid_index: 0,
                gid: ipv4_to_mapped_gid(Ipv4Addr::LOCALHOST),
                gid_type: "RoCE v2".to_string(),
                netdev: Some("bond0".into()),
            },
            GidSlotCandidate {
                gid_index: 1,
                gid: ipv4_to_mapped_gid(Ipv4Addr::BROADCAST),
                gid_type: "RoCE v2".to_string(),
                netdev: Some("bond0".into()),
            },
        ];
        assert!(select_roce_v2_gid(&bad_only, None).is_none());
    }

    #[test]
    fn sysfs_gid_meta_and_numa_parse_cleanly() {
        let dir = std::env::temp_dir().join(format!("curvine_rdma_sysfs_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let gid_dir = dir.join("mlx5_0/ports/1/gid_attrs");
        std::fs::create_dir_all(gid_dir.join("types")).unwrap();
        std::fs::create_dir_all(gid_dir.join("ndevs")).unwrap();
        std::fs::create_dir_all(dir.join("mlx5_0/device")).unwrap();
        std::fs::write(gid_dir.join("types/3"), "RoCE v2\n").unwrap();
        std::fs::write(gid_dir.join("ndevs/3"), "eth0\n").unwrap();
        std::fs::write(dir.join("mlx5_0/device/numa_node"), "1\n").unwrap();

        assert_eq!(
            read_sysfs_gid_meta(&dir, "mlx5_0", 1, 3),
            Some(("RoCE v2".to_string(), Some("eth0".to_string())))
        );
        assert_eq!(read_sysfs_numa_node(&dir, "mlx5_0"), Some(1));
        let _ = std::fs::remove_dir_all(&dir);
    }
}
