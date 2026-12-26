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

use clap::{Parser, Subcommand, ValueEnum};
use curvine_client_core::block::{BlockReader, BlockWriter};
use curvine_client_core::file::FsContext;
use curvine_config::ClusterConf;
use curvine_core_error::{err_box, CommonResult};
use curvine_io::DataSlice;
use curvine_model::{ExtendedBlock, FileType, LocatedBlock, StorageType, WorkerAddress};
use curvine_net::net::InetAddr;
use curvine_rdma::{BackendProbeReport, RailInfo, RdmaBackend, TcpRmaBackend};
use curvine_rdma_verbs::gid::{query_memlock_limit_bytes, query_proc_hugepages};
use curvine_rdma_verbs::{VerbsBackend, VerbsConfig};
use curvine_runtime::common::{ByteUnit, Utils};
use curvine_runtime::runtime::RpcRuntime;
use serde::Serialize;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};
use std::path::Path;
use std::sync::Arc;
use std::time::Instant;

#[derive(Parser, Debug)]
pub struct RdmaCommand {
    #[command(subcommand)]
    pub action: RdmaSubcommand,
}

#[derive(Subcommand, Debug)]
pub enum RdmaSubcommand {
    /// Inspect local RDMA devices/GIDs/memlock/hugepages and optionally ping a worker
    Probe(RdmaProbeCommand),
}

#[derive(Clone, Copy, Debug, ValueEnum, PartialEq, Eq)]
pub enum ProbeBackendArg {
    Auto,
    Verbs,
    #[value(name = "tcp-rma")]
    TcpRma,
}

impl ProbeBackendArg {
    fn as_str(self) -> &'static str {
        match self {
            Self::Auto => "auto",
            Self::Verbs => "verbs",
            Self::TcpRma => "tcp-rma",
        }
    }
}

#[derive(Parser, Debug)]
pub struct RdmaProbeCommand {
    /// Optional worker RPC address (host:port) for an end-to-end RDMA write/read ping
    #[arg(long, value_name = "HOST:PORT")]
    pub ping: Option<String>,

    /// Payload size used for --ping write/read roundtrip
    #[arg(long, value_name = "SIZE", default_value = "4MB")]
    pub size: String,

    /// RDMA backend to probe (auto, verbs, tcp-rma)
    #[arg(long, value_enum, default_value = "auto")]
    pub backend: ProbeBackendArg,

    /// Allow cross-subnet rails when probing Verbs/worker connectivity
    #[arg(long, default_value = "false")]
    pub allow_foreign_subnet: bool,

    /// Print structured JSON output
    #[arg(long, default_value = "false")]
    pub json: bool,
}

#[derive(Debug, Clone, Serialize)]
pub struct ProbeRailSummary {
    pub rail_index: u32,
    pub device_name: String,
    pub port_num: u8,
    pub gid_index: u8,
    pub gid: String,
    pub link_layer: String,
    pub active_mtu_bytes: u32,
    pub active_speed_gbps: u32,
    pub max_mr_size: u64,
    pub numa_node: Option<i32>,
    pub local_ip: Option<String>,
}

impl From<&RailInfo> for ProbeRailSummary {
    fn from(r: &RailInfo) -> Self {
        Self {
            rail_index: r.rail_index,
            device_name: r.device_name.clone(),
            port_num: r.port_num,
            gid_index: r.gid_index,
            gid: Ipv6Addr::from(r.gid).to_string(),
            link_layer: if r.roce_v2 {
                "RoCEv2".to_string()
            } else {
                "IB".to_string()
            },
            active_mtu_bytes: r.active_mtu_bytes,
            active_speed_gbps: r.active_speed_gbps,
            max_mr_size: r.max_mr_size,
            numa_node: r.numa_node,
            local_ip: r.local_ip.map(|ip| ip.to_string()),
        }
    }
}

#[derive(Debug, Clone, Serialize)]
pub struct ProbePingSummary {
    pub target: String,
    pub size_bytes: usize,
    pub chunk_bytes: usize,
    pub write_ms: f64,
    pub read_ms: f64,
    pub write_mib_per_sec: f64,
    pub read_mib_per_sec: f64,
    pub verified: bool,
}

#[derive(Debug, Clone, Serialize)]
pub struct RdmaProbeReport {
    pub ok: bool,
    pub backend: String,
    pub library_loaded: bool,
    pub memlock_limit_bytes: Option<u64>,
    pub memlock_unlimited: bool,
    pub hugepages_total: Option<u64>,
    pub hugepages_free: Option<u64>,
    pub rails: Vec<ProbeRailSummary>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub ping: Option<ProbePingSummary>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

struct LocalProbeOutcome {
    res: Result<BackendProbeReport, String>,
    memlock: Option<u64>,
    hugepages: (Option<u64>, Option<u64>),
}

impl RdmaCommand {
    pub fn execute(&self, conf: &ClusterConf) -> CommonResult<()> {
        match &self.action {
            RdmaSubcommand::Probe(cmd) => cmd.execute(conf),
        }
    }
}

impl RdmaProbeCommand {
    pub fn execute(&self, base_conf: &ClusterConf) -> CommonResult<()> {
        let report = self.run_probe(base_conf);
        if self.json {
            println!("{}", serde_json::to_string_pretty(&report)?);
        } else {
            print_human_report(&report);
        }
        if report.ok {
            Ok(())
        } else {
            err_box!(
                "{}",
                report
                    .error
                    .unwrap_or_else(|| "RDMA probe failed".to_string())
            )
        }
    }

    pub fn run_probe(&self, base_conf: &ClusterConf) -> RdmaProbeReport {
        let local = self.probe_local();
        let mut report = match local.res {
            Ok(raw) => {
                let rails: Vec<ProbeRailSummary> =
                    raw.rails.iter().map(ProbeRailSummary::from).collect();
                let memlock_unlimited = raw.memlock_limit_bytes == Some(u64::MAX);
                let mut err = None;
                if !raw.library_loaded {
                    err = Some("RDMA library could not be loaded".to_string());
                } else if rails.is_empty() {
                    err = Some("no usable RDMA rails discovered".to_string());
                } else if raw.rails.iter().any(|r| r.active_mtu_bytes < 1024) {
                    err = Some("discovered RDMA rail with active MTU < 1024 bytes".to_string());
                } else if self.backend != ProbeBackendArg::TcpRma {
                    const MIN_MEMLOCK_BYTES: u64 = 2 * 1024 * 1024;
                    if let Some(limit) = raw.memlock_limit_bytes {
                        if limit < MIN_MEMLOCK_BYTES {
                            err = Some(format!(
                                "RLIMIT_MEMLOCK ({limit} bytes) is below minimum 2 MiB MR slab requirement; raise ulimit -l / LimitMEMLOCK=infinity"
                            ));
                        }
                    }
                }
                RdmaProbeReport {
                    ok: err.is_none(),
                    backend: raw.kind.as_str().to_string(),
                    library_loaded: raw.library_loaded,
                    memlock_limit_bytes: raw.memlock_limit_bytes,
                    memlock_unlimited,
                    hugepages_total: raw.hugepages_total,
                    hugepages_free: raw.hugepages_free,
                    rails,
                    ping: None,
                    error: err,
                }
            }
            Err(e) => RdmaProbeReport {
                ok: false,
                backend: self.backend.as_str().to_string(),
                library_loaded: false,
                memlock_limit_bytes: local.memlock,
                memlock_unlimited: local.memlock == Some(u64::MAX),
                hugepages_total: local.hugepages.0,
                hugepages_free: local.hugepages.1,
                rails: Vec::new(),
                ping: None,
                error: Some(e),
            },
        };

        if report.ok {
            if let Some(target) = self.ping.as_deref() {
                match self.run_ping(base_conf, target) {
                    Ok(ping) => report.ping = Some(ping),
                    Err(e) => {
                        report.ok = false;
                        report.error = Some(e);
                    }
                }
            }
        }
        report
    }

    fn probe_local(&self) -> LocalProbeOutcome {
        let memlock = query_memlock_limit_bytes();
        let hugepages = query_proc_hugepages(Path::new("/proc/meminfo"));
        let res = match self.backend {
            ProbeBackendArg::TcpRma => {
                let lo = IpAddr::V4(Ipv4Addr::LOCALHOST);
                let backend = TcpRmaBackend::new("curvine-rdma-probe", lo, lo, 1);
                backend.probe().map_err(|e| e.to_string())
            }
            ProbeBackendArg::Auto | ProbeBackendArg::Verbs => {
                let cfg = VerbsConfig {
                    allow_foreign_subnet: self.allow_foreign_subnet,
                    ..VerbsConfig::default()
                };
                VerbsBackend::probe_environment(&cfg).map_err(|e| e.to_string())
            }
        };
        LocalProbeOutcome {
            res,
            memlock,
            hugepages,
        }
    }

    fn run_ping(&self, base_conf: &ClusterConf, target: &str) -> Result<ProbePingSummary, String> {
        let addr = InetAddr::from_str(target)
            .map_err(|e| format!("invalid --ping address '{target}': {e}"))?;
        let raw_size_u64 = ByteUnit::from_str(&self.size)
            .map_err(|e| format!("invalid --size '{}': {e}", self.size))?
            .as_byte();
        let raw_size = usize::try_from(raw_size_u64)
            .map_err(|_| format!("--size '{}' exceeds platform address space", self.size))?;
        if raw_size < 4096 {
            return Err(
                "--ping --size must be at least 4KB so probe I/O uses RDMA rather than small-IO TCP bypass"
                    .to_string(),
            );
        }

        let mut conf = base_conf.clone();
        conf.client.short_circuit = false;
        conf.client.enable_block_conn_pool = false;
        conf.client.block_size = (raw_size as i64).max(1024 * 1024);

        let chunk_bytes = raw_size.clamp(4096, 1024 * 1024);
        let chunk_aligned = chunk_bytes.div_ceil(4096) * 4096;
        let max_inflight = 4usize;
        let min_pool_bytes = (chunk_aligned * max_inflight * 2).max(2 * 1024 * 1024);
        let pool_bytes = min_pool_bytes.div_ceil(2 * 1024 * 1024) * (2 * 1024 * 1024);

        conf.client.write_chunk_size = chunk_aligned;
        conf.client.read_chunk_size = chunk_aligned;
        conf.client.write_pipeline_depth = max_inflight;
        conf.client.read_pipeline_depth = max_inflight;
        conf.client.rdma.enabled = true;
        conf.client.rdma.backend = self.backend.as_str().to_string();
        conf.client.rdma.chunk_size = format!("{chunk_aligned}");
        conf.client.rdma.mr_pool = format!("{pool_bytes}");
        conf.client.rdma.max_inflight = max_inflight;
        conf.client.rdma.hugepage = false;
        conf.client.rdma.small_io_read = "4KB".to_string();
        conf.client.rdma.small_io_write = "4KB".to_string();
        conf.client.rdma.fallback = "fail".to_string();
        conf.client.rdma.allow_foreign_subnet = self.allow_foreign_subnet;
        conf.client.init().map_err(|e| e.to_string())?;

        let rt = Arc::new(conf.client_rpc_conf().create_runtime());
        let fs_ctx =
            Arc::new(FsContext::with_rt(conf.clone(), rt.clone()).map_err(|e| e.to_string())?);
        let worker_addr = WorkerAddress {
            worker_id: 0,
            hostname: addr.hostname.clone(),
            ip_addr: addr.hostname.clone(),
            rpc_port: u32::from(addr.port),
            web_port: 0,
        };
        let block_id = ((Utils::req_id() as u64) & 0x3fff_ffff_ffff) as i64 | 0x4000_0000_0000;
        let payload: Vec<u8> = (0..raw_size)
            .map(|i| ((i.wrapping_mul(29) ^ 0x5a) % 251) as u8)
            .collect();

        rt.block_on(async move {
            let blk = ExtendedBlock::new(block_id, 0, StorageType::Mem, FileType::File);
            let mut writer = BlockWriter::new(
                fs_ctx.clone(),
                LocatedBlock::new(blk.clone(), vec![worker_addr.clone()]),
                0,
                raw_size as i64,
            )
            .await
            .map_err(|e| format!("RDMA probe write open failed: {e}"))?;

            let body_res: Result<ProbePingSummary, String> = async {
                let write_start = Instant::now();
                for piece in payload.chunks(chunk_aligned) {
                    writer
                        .write(DataSlice::mem_slice(piece))
                        .await
                        .map_err(|e| format!("RDMA probe write failed: {e}"))?;
                }
                writer
                    .flush()
                    .await
                    .map_err(|e| format!("RDMA probe flush failed: {e}"))?;
                let write_elapsed = write_start.elapsed();

                let mut read_blk = blk;
                read_blk.len = raw_size as i64;
                let read_start = Instant::now();
                let mut reader =
                    BlockReader::new(fs_ctx, LocatedBlock::new(read_blk, vec![worker_addr]), 0)
                        .await
                        .map_err(|e| format!("RDMA probe read open failed: {e}"))?;
                let mut read_back = Vec::with_capacity(raw_size);
                while reader.has_remaining() {
                    let s = reader
                        .read()
                        .await
                        .map_err(|e| format!("RDMA probe read failed: {e}"))?;
                    if s.is_empty() {
                        break;
                    }
                    read_back.extend_from_slice(s.as_slice());
                }
                let _ = reader.complete().await;
                let read_elapsed = read_start.elapsed();

                if read_back != payload {
                    return Err(format!(
                        "RDMA probe verification mismatch: expected {} bytes, got {} bytes",
                        payload.len(),
                        read_back.len()
                    ));
                }

                let mib = raw_size as f64 / (1024.0 * 1024.0);
                let write_secs = write_elapsed.as_secs_f64().max(1e-9);
                let read_secs = read_elapsed.as_secs_f64().max(1e-9);
                Ok(ProbePingSummary {
                    target: target.to_string(),
                    size_bytes: raw_size,
                    chunk_bytes: chunk_aligned,
                    write_ms: write_secs * 1000.0,
                    read_ms: read_secs * 1000.0,
                    write_mib_per_sec: mib / write_secs,
                    read_mib_per_sec: mib / read_secs,
                    verified: true,
                })
            }
            .await;

            // Always cancel the ephemeral probe block on the worker so errors never leak
            // uncommitted temporary storage.
            let _ = writer.cancel().await;
            body_res
        })
    }
}

fn print_human_report(report: &RdmaProbeReport) {
    println!("RDMA Probe: {}", if report.ok { "PASS" } else { "FAIL" });
    println!("Backend: {}", report.backend);
    println!("libibverbs loaded: {}", report.library_loaded);
    match report.memlock_limit_bytes {
        Some(u64::MAX) => println!("RLIMIT_MEMLOCK: unlimited"),
        Some(v) => println!(
            "RLIMIT_MEMLOCK: {} ({} bytes)",
            ByteUnit::byte_to_string(v),
            v
        ),
        None => println!("RLIMIT_MEMLOCK: unknown"),
    }
    println!(
        "HugePages: total={:?}, free={:?}",
        report.hugepages_total, report.hugepages_free
    );
    if report.rails.is_empty() {
        println!("Rails: none");
    } else {
        println!("Rails ({}):", report.rails.len());
        for rail in &report.rails {
            println!(
                "  [{}] {}:{} ({}) gid={} (idx={}) mtu={}B speed={}Gbps numa={:?} ip={}",
                rail.rail_index,
                rail.device_name,
                rail.port_num,
                rail.link_layer,
                rail.gid,
                rail.gid_index,
                rail.active_mtu_bytes,
                rail.active_speed_gbps,
                rail.numa_node,
                rail.local_ip.as_deref().unwrap_or("-")
            );
        }
    }
    if let Some(ping) = &report.ping {
        println!(
            "Ping {}: size={}, chunk={}, write={:.2} ms ({:.2} MiB/s), read={:.2} ms ({:.2} MiB/s), verified={}",
            ping.target,
            ByteUnit::byte_to_string(ping.size_bytes as u64),
            ByteUnit::byte_to_string(ping.chunk_bytes as u64),
            ping.write_ms,
            ping.write_mib_per_sec,
            ping.read_ms,
            ping.read_mib_per_sec,
            ping.verified
        );
    }
    if let Some(err) = &report.error {
        println!("Error: {}", err);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rdma_probe_tcp_rma_local_json_succeeds() {
        let cmd = RdmaProbeCommand {
            ping: None,
            size: "4MB".to_string(),
            backend: ProbeBackendArg::TcpRma,
            allow_foreign_subnet: false,
            json: true,
        };
        let report = cmd.run_probe(&ClusterConf::default());
        assert!(report.ok);
        assert_eq!(report.backend, "tcp-rma");
        assert!(report.library_loaded);
        assert_eq!(report.rails.len(), 1);
    }

    #[test]
    fn rdma_probe_optional_hardware_verbs_json_succeeds() {
        if std::env::var("CURVINE_RDMA_TEST").ok().as_deref() != Some("1") {
            return;
        }
        let cmd = RdmaProbeCommand {
            ping: None,
            size: "4MB".to_string(),
            backend: ProbeBackendArg::Verbs,
            allow_foreign_subnet: true,
            json: true,
        };
        let report = cmd.run_probe(&ClusterConf::default());
        assert!(report.ok, "verbs probe failed: {:?}", report.error);
        assert_eq!(report.backend, "verbs");
        assert!(report.library_loaded);
        assert!(!report.rails.is_empty());
    }
}
