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

use crate::validation::ConfValidate;
use crate::{pipeline, validation};
use crate::{
    CliConf, ClientConf, DBConf, DiscoveryConf, FuseConf, JobConf, JournalConf, MasterConf,
    MdsConf, TransferConf, WorkerConf,
};
use curvine_core_error::{err_box, try_err, CommonResult};
use curvine_fault::FaultHttpConfig;
use curvine_net::net::{InetAddr, NodeAddr};
use curvine_net::retry::TimeBondedRetryBuilder;
use curvine_rpc::client::{ClientConf as RpcConf, ClientFactory, SyncClient};
use curvine_rpc::{NetworkBackend, ServerConf};
use curvine_runtime::common::{LogConf, Utils};
use log::info;
use serde::{Deserialize, Serialize};
use std::fmt::{Display, Formatter};
use std::net::IpAddr;
use std::time::Duration;

// Cluster configuration files.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct ClusterConf {
    pub format_master: bool,

    pub format_worker: bool,

    // Whether it is in unit test state.In this state, the data will not flow normally, which facilitates unit tests to obtain data.
    pub testing: bool,

    pub cluster_id: String,

    /// Network interface (e.g. `eth0`) used to resolve the local IPv4 address
    /// that is applied to the master/journal/worker/client hostnames. Empty by
    /// default: when empty, the original hostname configuration is kept as-is.
    pub net_interface: String,

    pub master: MasterConf,

    pub mds: MdsConf,

    // Log synchronization configuration.
    pub journal: JournalConf,

    pub worker: WorkerConf,

    /// Test-only fault HTTP control plane.
    ///
    /// Fault point instrumentation is controlled by Cargo features. This
    /// setting only controls HTTP route exposure; enabling it without the
    /// corresponding Cargo feature fails server startup.
    pub fault_injection: FaultHttpConfig,

    pub log: LogConf,

    pub client: ClientConf,

    pub fuse: FuseConf,

    pub s3_gateway: S3GatewayConf,

    pub job: JobConf,

    pub transfer: TransferConf,

    pub cli: CliConf,

    pub discovery: DiscoveryConf,
}

impl ClusterConf {
    pub const DEFAULT_HOSTNAME: &'static str = "localhost";
    pub const DEFAULT_MASTER_PORT: u16 = 8995;
    pub const DEFAULT_RAFT_PORT: u16 = 8996;
    pub const DEFAULT_WORKER_PORT: u16 = 8997;
    pub const DEFAULT_MASTER_WEB_PORT: u16 = 9001;
    pub const DEFAULT_WORKER_WEB_PORT: u16 = 9002;
    pub const DEFAULT_FUSE_WEB_PORT: u16 = 9003;
    // Not 9003: a single host often runs FUSE and the S3 gateway side by side.
    pub const DEFAULT_S3_GATEWAY_WEB_PORT: u16 = 9005;

    pub const ENV_MASTER_HOSTNAME: &'static str = "CURVINE_MASTER_HOSTNAME";
    pub const ENV_MDS_HOSTNAME: &'static str = "CURVINE_MDS_HOSTNAME";
    pub const ENV_WORKER_HOSTNAME: &'static str = "CURVINE_WORKER_HOSTNAME";
    pub const ENV_CLIENT_HOSTNAME: &'static str = "CURVINE_CLIENT_HOSTNAME";
    pub const ENV_TRANSFER_HOSTNAME: &'static str = "CURVINE_TRANSFER_HOSTNAME";
    pub const ENV_CONF_FILE: &'static str = "CURVINE_CONF_FILE";

    /// Loads through the unified pipeline:
    /// `file(toml) → env(allowlist) → deserialize once → normalize →
    /// validate → discovery.init → resolve_master_addrs`.
    /// See [`crate::pipeline`] for layer semantics.
    pub fn from<T: AsRef<str>>(path: T) -> CommonResult<Self> {
        let text = pipeline::read_file_text(path.as_ref())?;
        validation::warn_unknown_keys(&text);
        let doc = pipeline::build_document(&text, &[])?;
        let mut conf: Self = doc.try_into()?;
        conf.normalize_whitespace();
        conf.validate()?;
        conf.discovery.init(&conf.cluster_id)?;
        conf.resolve_master_addrs();
        Ok(conf)
    }

    /// Load only the configuration needed by the standalone Transfer service.
    /// Same pipeline as [`Self::from`] with a transfer-scoped env layer
    /// (only client/transfer hostnames resolve) and a reduced validation set.
    pub fn from_transfer<T: AsRef<str>>(path: T) -> CommonResult<Self> {
        let text = pipeline::read_file_text(path.as_ref())?;
        validation::warn_unknown_keys(&text);
        let doc = pipeline::build_transfer_document(&text, &[])?;
        let mut conf: Self = doc.try_into()?;
        conf.normalize_whitespace();
        conf.client.validate()?;
        conf.transfer.validate()?;
        conf.discovery.init(&conf.cluster_id)?;
        conf.resolve_master_addrs();
        Ok(conf)
    }

    fn normalize_whitespace(&mut self) {
        self.cluster_id = self.cluster_id.trim().to_string();
        self.net_interface = self.net_interface.trim().to_string();
        self.master.hostname = self.master.hostname.trim().to_string();
        self.mds.hostname = self.mds.hostname.trim().to_string();
        self.journal.hostname = self.journal.hostname.trim().to_string();
        self.worker.hostname = self.worker.hostname.trim().to_string();
        self.client.hostname = self.client.hostname.trim().to_string();
        self.transfer.hostname = self.transfer.hostname.trim().to_string();
        for addr in &mut self.client.master_addrs {
            addr.hostname = addr.hostname.trim().to_string();
        }
        for peer in &mut self.journal.journal_addrs {
            peer.hostname = peer.hostname.trim().to_string();
        }
        self.worker.data_dir = self
            .worker
            .data_dir
            .iter()
            .map(|dir| dir.trim().to_string())
            .filter(|dir| !dir.is_empty())
            .collect();
        // Trim only. Dropping empty tokens here would hide whitespace-only
        // `transfer.endpoints` from TransferConf::init, which must reject them
        // instead of silently defaulting to localhost.
        self.transfer.endpoints = self
            .transfer
            .endpoints
            .iter()
            .map(|endpoint| endpoint.trim().to_string())
            .collect();
    }

    fn resolve_master_addrs(&mut self) {
        if self.client.master_addrs.is_empty() {
            if self.journal.journal_addrs.is_empty() {
                self.client
                    .master_addrs
                    .push(InetAddr::new(&self.master.hostname, self.master.rpc_port));
            } else {
                for peer in &self.journal.journal_addrs {
                    self.client
                        .master_addrs
                        .push(InetAddr::new(&peer.hostname, self.master.rpc_port));
                }
            }
        }
    }

    pub fn check_master_hostname(&mut self) -> CommonResult<()> {
        // With `net_interface`, `master.hostname` is the NIC-resolved IPv4, so
        // validate the property raft actually depends on: the local journal
        // address must resolve to a node id in `journal_addrs`. Checking it here
        // turns the otherwise opaque, deep-in-raft "Not a master role" failure
        // into a clear, actionable startup error.
        //
        // Note: `JournalConfExt::node_id` lives in curvine-raft; to avoid a
        // config→raft dependency cycle we inline the same peer lookup here.
        if !self.net_interface.is_empty() {
            let local = self.journal.local_addr();
            let found = self
                .journal
                .journal_addrs
                .iter()
                .any(|peer| peer.hostname == local.hostname && peer.port == local.port);
            if !found {
                return err_box!(
                    "net_interface '{}' resolved journal address to '{}', which is not found in \
                     journal_addrs [{}]. When using net_interface, each node's entry in \
                     journal_addrs must use the exact IPv4 that the interface resolves to.",
                    self.net_interface,
                    local,
                    self.journal
                        .journal_addrs
                        .iter()
                        .map(|peer| format!("{}:{}", peer.hostname, peer.port))
                        .collect::<Vec<_>>()
                        .join(", ")
                );
            }
            return Ok(());
        }

        let hostname_exists = self
            .journal
            .journal_addrs
            .iter()
            .any(|peer| peer.hostname == self.master.hostname);

        if !hostname_exists {
            return err_box!(
                "hostname '{}' from {} is not found in journal_addrs. Available hostnames: [{}]",
                self.master.hostname,
                Self::ENV_MASTER_HOSTNAME,
                self.journal
                    .journal_addrs
                    .iter()
                    .map(|peer| peer.hostname.as_str())
                    .collect::<Vec<_>>()
                    .join(", ")
            );
        }

        Ok(())
    }

    // Master service starts configuration.
    pub fn master_server_conf(&self) -> ServerConf {
        let mut conf = ServerConf::with_hostname(&self.master.hostname, self.master.rpc_port);
        conf.name = format!("{}-master", self.cluster_id);
        conf.io_threads = self.master.io_threads;
        conf.worker_threads = self.master.worker_threads;
        // master will automatically close the idle connection, and the customer service will automatically maintain a heartbeat.
        conf.close_idle = self.master.io_close_idle;
        conf.timeout_ms = self.master.io_timeout_ms();
        conf
    }

    pub fn master_web_conf(&self) -> ServerConf {
        let mut web_conf = ServerConf::with_hostname(&self.master.hostname, self.master.web_port);
        web_conf.name = format!("{}-master", self.cluster_id);
        web_conf.io_threads = self.master.io_threads;
        web_conf.worker_threads = self.master.worker_threads;
        web_conf
    }

    pub fn worker_addr(&self) -> InetAddr {
        InetAddr::new(self.worker.hostname.clone(), self.worker.rpc_port)
    }

    pub fn master_addr(&self) -> InetAddr {
        InetAddr::new(&self.master.hostname, self.master.rpc_port)
    }

    // Get all master nodes
    pub fn master_nodes(&self) -> Vec<NodeAddr> {
        let mut map = vec![];

        let start = 100;
        if self.client.master_addrs.is_empty() {
            map.push(NodeAddr::from_addr(start, self.master_addr()));
        } else {
            for (index, addr) in self.client.master_addrs.iter().enumerate() {
                let id = start + index as u64;
                map.push(NodeAddr::from_addr(id, addr.clone()));
            }
        }
        map
    }

    pub fn masters_string(&self) -> String {
        let res: Vec<String> = self
            .master_nodes()
            .iter()
            .map(|x| format!("{}", x.addr))
            .collect();
        res.join(",")
    }

    pub fn worker_server_conf(&self) -> ServerConf {
        let mut conf = ServerConf::with_hostname(&self.worker.hostname, self.worker.rpc_port);
        conf.name = format!("{}-worker", self.cluster_id);
        conf.io_threads = self.worker.io_threads;
        conf.worker_threads = self.worker.worker_threads;

        // The raw client used by the worker does not currently implement heartbeat checks, so the default server does not actively close the connection.
        conf.close_idle = self.worker.io_close_idle;
        conf.timeout_ms = self.worker.io_timeout_ms();

        conf.enable_splice = self.worker.enable_splice;
        conf.pipe_buf_size = self.worker.pipe_buf_size;
        conf.pipe_pool_init_cap = self.worker.pipe_pool_init_cap;
        conf.pipe_pool_max_cap = self.worker.pipe_pool_max_cap;
        conf.pipe_pool_idle_time = self.worker.pipe_pool_idle_time;

        conf.enable_send_file = self.worker.enable_send_file;
        conf.io_stage_metrics_enabled = self.worker.io_stage_metrics_enabled;

        conf.network_backend = self.worker.network_backend;
        conf.compio = self.worker.compio.clone();
        conf
    }

    /// Rejects Worker network settings the RPC server cannot run.
    ///
    /// Called at Worker startup rather than at load, so other roles can still
    /// read a cluster file whose `[worker]` section selects a transport that
    /// only the Worker binary needs.
    pub fn validate_worker_network(&self) -> CommonResult<()> {
        if let Err(e) = self.worker_server_conf().validate() {
            return err_box!("invalid [worker] network settings: {}", e);
        }
        if self.worker.network_backend == NetworkBackend::Compio {
            // Reads are served on the shard, from local files. What it cannot
            // read is refused here rather than sent to another path.
            if self.worker.spdk_disk.enabled {
                return err_box!(
                    "invalid [worker] network settings: the compio backend reads local files and cannot serve spdk_disk"
                );
            }
        }
        Ok(())
    }

    pub fn worker_web_conf(&self) -> ServerConf {
        let mut web_conf = ServerConf::with_hostname(&self.worker.hostname, self.worker.web_port);
        web_conf.name = format!("{}-web", self.cluster_id);
        web_conf.io_threads = self.worker.io_threads;
        web_conf.worker_threads = self.worker.worker_threads;
        web_conf
    }

    pub fn transfer_server_conf(&self) -> ServerConf {
        self.transfer.server_conf(&self.cluster_id)
    }

    pub fn transfer_web_conf(&self) -> ServerConf {
        let mut web_conf =
            ServerConf::with_hostname(&self.transfer.hostname, self.transfer.web_port);
        web_conf.name = format!("{}-transfer-web", self.cluster_id);
        web_conf.io_threads = self.transfer.io_threads;
        web_conf.worker_threads = self.transfer.worker_threads;
        web_conf
    }

    pub fn client_rpc_conf(&self) -> RpcConf {
        self.client.client_rpc_conf()
    }

    // Test use
    pub fn worker_sync_client(&self) -> CommonResult<SyncClient> {
        let factory = ClientFactory::new(self.client_rpc_conf());
        Ok(factory.create_sync(&self.worker_addr())?)
    }

    pub fn format() -> Self {
        Self {
            format_master: true,
            ..Default::default()
        }
    }

    // Test and modify the metadata-related path.
    pub fn change_test_meta_dir<T: AsRef<str>>(&mut self, name: T) {
        let pid = std::process::id();
        let rand = Utils::rand_str(6);
        let base = Utils::cur_dir_sub(format!(
            "../target/testing/{}_{}_{}",
            name.as_ref(),
            pid,
            rand
        ));
        self.master.meta_dir = format!("{}/meta", base);
        self.journal.journal_dir = format!("{}/journal", base);
    }

    // Get the rocksdb configuration used to obtain metadata
    pub fn db_conf(&self) -> DBConf {
        self.master.rocksdb.clone().set_dir(&self.master.meta_dir)
    }

    pub fn io_retry_policy_builder(&self) -> TimeBondedRetryBuilder {
        TimeBondedRetryBuilder::new(
            Duration::from_millis(self.client.rpc_retry_max_duration_ms),
            Duration::from_millis(self.client.rpc_retry_min_sleep_ms),
            Duration::from_millis(self.client.rpc_retry_max_sleep_ms),
        )
    }

    pub fn print(&self) {
        let conf = self
            .to_pretty_toml()
            .unwrap_or_else(|_| "<invalid>".to_string());
        // Allocator / git version logging stays in server entrypoints so
        // curvine-config does not depend on curvine-common alloc/version helpers.
        info!("cluster conf start: \n{}\n", conf);
    }

    pub fn to_pretty_toml(&self) -> CommonResult<String> {
        Ok(toml::to_string_pretty(self)?)
    }

    /// Resolve the local IPv4 address bound to the named network interface.
    ///
    /// Returns the first IPv4 address of the named interface (`eth0`-style name on Unix,
    /// adapter friendly name on Windows), or an error if it has none.
    pub fn interface_ipv4<T: AsRef<str>>(interface: T) -> CommonResult<String> {
        let interface = interface.as_ref();
        let addrs = try_err!(if_addrs::get_if_addrs());
        for ifaddr in addrs {
            if ifaddr.name != interface {
                continue;
            }
            if let IpAddr::V4(v4) = ifaddr.ip() {
                return Ok(v4.to_string());
            }
        }
        err_box!("no IPv4 address found on network interface '{}'", interface)
    }
}

impl Default for ClusterConf {
    fn default() -> Self {
        Self {
            format_master: true,
            format_worker: true,
            testing: false,
            cluster_id: "curvine".to_string(),
            net_interface: String::new(),
            master: Default::default(),
            mds: Default::default(),
            journal: Default::default(),
            worker: Default::default(),
            fault_injection: Default::default(),
            log: Default::default(),
            client: Default::default(),
            fuse: FuseConf::default(),
            s3_gateway: Default::default(),
            job: Default::default(),
            transfer: Default::default(),
            cli: Default::default(),
            discovery: Default::default(),
        }
    }
}

impl Display for ClusterConf {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        write!(f, "")
    }
}

/// S3 Object Gateway configuration.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct S3GatewayConf {
    pub listen: String,
    pub region: String,
    pub put_temp_dir: String,
    pub put_memory_buffer_threshold: usize,
    pub put_max_memory_buffer: usize,
    /// Configured gateway access key.
    ///
    /// Never serialized: `ClusterConf` is returned by the master Web API
    /// (`GET /api/config`) and logged at startup through `to_pretty_toml`, so
    /// echoing it would publish an operator's static credential. Reading the
    /// key pair from the configuration file is unaffected.
    #[serde(skip_serializing)]
    pub access_key: Option<String>,
    /// Configured gateway secret key. Never serialized, for the same reason as
    /// [`Self::access_key`].
    #[serde(skip_serializing)]
    pub secret_key: Option<String>,
    pub enable_distributed_auth: bool,
    pub credentials_path: Option<String>,
    pub cache_refresh_interval_secs: u64,
    pub get_chunk_size_mb: f32,
    pub web_port: u16,
    pub signed_chunk_spool_dir: String,
    pub signed_chunk_spool_max_bytes: u64,
    /// Dedicated logging section for the standalone `curvine-s3-gateway`
    /// process.
    ///
    /// `None` (the default) keeps the historical behavior: the gateway reads
    /// `[master.log]`. A Gateway-only configuration file may set
    /// `[s3_gateway.log]` instead, and a Gateway sharing its file with a master
    /// can then give the two processes independent destinations and rotation.
    /// This never changes master or worker logging; see
    /// [`S3GatewayConf::log_conf`] for the resolution rule.
    pub log: Option<LogConf>,
}

impl S3GatewayConf {
    /// Logging configuration used by the standalone gateway process.
    ///
    /// `[s3_gateway.log]` wins when present; otherwise `master_log` (the
    /// `[master.log]` section) is returned, so existing deployment files keep
    /// their current logging without edits.
    pub fn log_conf<'a>(&'a self, master_log: &'a LogConf) -> &'a LogConf {
        self.log.as_ref().unwrap_or(master_log)
    }
}

impl Default for S3GatewayConf {
    fn default() -> Self {
        Self {
            listen: "0.0.0.0:9900".to_string(),
            region: "us-east-1".to_string(),
            put_temp_dir: "/tmp/curvine-temp".to_string(),
            put_memory_buffer_threshold: 1048576,
            put_max_memory_buffer: 16777216,
            access_key: None,
            secret_key: None,
            enable_distributed_auth: false,
            credentials_path: None,
            cache_refresh_interval_secs: 30,
            get_chunk_size_mb: 1.0,
            web_port: ClusterConf::DEFAULT_S3_GATEWAY_WEB_PORT,
            signed_chunk_spool_dir: "/tmp/curvine-signed-spool".to_string(),
            signed_chunk_spool_max_bytes: 10 << 30,
            log: None,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::ClusterConf;
    use crate::validation::{audit_unknown_keys, ConfValidate};
    use crate::{RaftPeer, TransferMode};
    use curvine_rpc::{CompioConf, NetworkBackend};
    use curvine_runtime::common::Utils;

    #[test]
    fn worker_network_settings_round_trip_and_reach_worker_server() {
        let mut conf = ClusterConf::default();
        conf.worker.network_backend = NetworkBackend::Compio;
        conf.worker.compio = CompioConf {
            cpus: vec![2, 4],
            shards: 9,
            command_capacity: 128,
            ring_capacity: 512,
            event_interval: 16,
            max_connections_per_shard: 64,
            max_frame_size: 8 * 1024 * 1024,
            max_read_ops_per_shard: 32,
            max_read_bytes_per_shard: "64MB".to_string(),
            splice_read: true,
            linked_splice_read: true,
            cached_splice_read: true,
        };

        let encoded = toml::to_string(&conf).unwrap();
        assert!(encoded.contains("network_backend = \"compio\""));
        assert!(encoded.contains("[worker.compio]"));
        let decoded: ClusterConf = toml::from_str(&encoded).unwrap();
        let server = decoded.worker_server_conf();
        assert_eq!(server.network_backend, NetworkBackend::Compio);
        assert_eq!(server.compio, conf.worker.compio);
    }

    #[test]
    fn compio_splice_read_is_opt_in_and_independent_from_enable_splice() {
        let conf = |raw: &str| toml::from_str::<ClusterConf>(raw).unwrap().worker;

        let both = conf("[worker]\nenable_splice = true\n[worker.compio]\nsplice_read = true\n");
        assert!(both.enable_splice && both.compio.splice_read);
        assert!(!both.compio.linked_splice_read);
        let legacy_only = conf("[worker]\nenable_splice = true\n");
        assert!(legacy_only.enable_splice && !legacy_only.compio.splice_read);
    }

    #[test]
    fn partial_compio_section_keeps_other_defaults_and_typos_are_reported() {
        let raw = "[worker.compio]\nshards = 4\nshard = 4\n";
        let conf: ClusterConf = toml::from_str(raw).unwrap();
        assert_eq!(
            conf.worker.compio,
            CompioConf {
                shards: 4,
                ..CompioConf::default()
            }
        );
        assert_eq!(
            audit_unknown_keys(raw).unwrap(),
            vec!["worker.compio.shard".to_string()]
        );
    }

    #[test]
    fn worker_network_defaults_to_tokio_and_validates() {
        let conf = ClusterConf::default();
        assert_eq!(conf.worker.network_backend, NetworkBackend::Tokio);
        assert_eq!(
            conf.worker_server_conf().network_backend,
            NetworkBackend::Tokio
        );
        conf.validate_worker_network().unwrap();

        let absent: ClusterConf = toml::from_str("[worker]\nweight = 1\n").unwrap();
        assert_eq!(absent.worker.network_backend, NetworkBackend::Tokio);
    }

    #[test]
    fn the_worker_backend_is_checked_only_by_worker_validation() {
        let mut conf: ClusterConf =
            toml::from_str("[worker]\nnetwork_backend = \"compio\"\n").unwrap();
        assert_eq!(conf.worker.network_backend, NetworkBackend::Compio);
        // Loading stays role-neutral: a client or Master reading this file is unaffected.
        conf.validate().unwrap();

        let result = conf.validate_worker_network();

        if NetworkBackend::Compio.compiled() {
            result.unwrap();
        } else {
            let message = result.unwrap_err().to_string();
            assert!(message.contains("[worker]"), "{message}");
            assert!(message.contains("compio"), "{message}");
        }
    }

    /// The error for a compio Worker with one more setting changed.
    fn compio_worker_error(change: impl FnOnce(&mut ClusterConf)) -> String {
        let mut conf = ClusterConf::default();
        conf.worker.network_backend = NetworkBackend::Compio;
        change(&mut conf);
        conf.validate_worker_network().unwrap_err().to_string()
    }

    #[test]
    fn worker_rejects_compio_with_spdk_storage() {
        let message = compio_worker_error(|conf| conf.worker.spdk_disk.enabled = true);
        assert!(message.contains("compio"), "{message}");
        if NetworkBackend::Compio.compiled() {
            assert!(message.contains("spdk_disk"), "{message}");
        }
    }

    #[test]
    fn unknown_worker_backend_fails_to_parse() {
        assert!(
            toml::from_str::<ClusterConf>("[worker]\nnetwork_backend = \"reactor\"\n").is_err()
        );
    }

    // Components that can share a host must not default to the same web port;
    // the S3 gateway and FUSE both used 9003 before (#2876).
    #[test]
    fn default_web_ports_are_distinct() {
        let conf = ClusterConf::default();
        let ports = [
            ("master", conf.master.web_port),
            ("worker", conf.worker.web_port),
            ("fuse", conf.fuse.web_port),
            ("mds", conf.mds.web_port),
            ("transfer", conf.transfer.web_port),
            ("s3_gateway", conf.s3_gateway.web_port),
        ];
        for (i, (a, pa)) in ports.iter().enumerate() {
            for (b, pb) in &ports[i + 1..] {
                assert_ne!(pa, pb, "{a} and {b} both default to web port {pa}");
            }
        }
        assert_eq!(
            conf.s3_gateway.web_port,
            ClusterConf::DEFAULT_S3_GATEWAY_WEB_PORT
        );
    }

    struct EnvVarsGuard(Vec<(&'static str, Option<std::ffi::OsString>)>);

    impl EnvVarsGuard {
        fn unset(keys: &'static [&'static str]) -> Self {
            let saved = keys
                .iter()
                .map(|key| {
                    let value = std::env::var_os(key);
                    std::env::remove_var(key);
                    (*key, value)
                })
                .collect();
            Self(saved)
        }
    }

    impl Drop for EnvVarsGuard {
        fn drop(&mut self) {
            for (key, value) in self.0.drain(..) {
                match value {
                    Some(value) => std::env::set_var(key, value),
                    None => std::env::remove_var(key),
                }
            }
        }
    }

    #[test]
    fn normalize_whitespace_trims_cluster_id() {
        let mut conf = ClusterConf {
            cluster_id: " curvine ".to_string(),
            ..Default::default()
        };

        conf.normalize_whitespace();

        assert_eq!(conf.cluster_id, "curvine");
    }

    // Discover the loopback interface by its 127.0.0.1 address instead of
    // hard-coding `lo`: on Windows if-addrs reports the adapter friendly name
    // (locale-dependent), so the interface name differs across platforms.
    fn loopback_name() -> String {
        if_addrs::get_if_addrs()
            .expect("failed to enumerate network interfaces")
            .into_iter()
            .find(|ifaddr| ifaddr.ip() == std::net::IpAddr::V4(std::net::Ipv4Addr::LOCALHOST))
            .expect("a loopback interface carrying 127.0.0.1 must exist")
            .name
    }

    #[test]
    fn interface_ipv4_resolves_loopback() {
        let loopback = loopback_name();

        let ip = ClusterConf::interface_ipv4(&loopback)
            .expect("loopback interface must resolve to an IPv4 address");
        assert_eq!(ip, "127.0.0.1");
    }

    // A non-existent interface has no matching IPv4 entry and must error rather
    // than silently returning a bogus address.
    #[test]
    fn interface_ipv4_unknown_interface_errors() {
        let res = ClusterConf::interface_ipv4("curvine_no_such_if0");
        assert!(res.is_err(), "unknown interface must return an error");
    }

    // With net_interface set, check_master_hostname validates that the local
    // journal address (journal.hostname:rpc_port) resolves to a node id in
    // journal_addrs. When journal_addrs contains a matching entry, it passes.
    #[test]
    #[allow(clippy::field_reassign_with_default)]
    fn check_master_hostname_net_interface_matching_journal_addr_ok() {
        let mut conf = ClusterConf::default();
        conf.net_interface = "eth0".to_string();
        conf.journal.hostname = "192.0.2.5".to_string();
        conf.journal.rpc_port = 8996;
        conf.journal.journal_addrs = vec![RaftPeer::new(1, "192.0.2.5", 8996)];

        assert!(
            conf.check_master_hostname().is_ok(),
            "local journal address present in journal_addrs must pass"
        );
    }

    // With net_interface set, if the local journal address is absent from
    // journal_addrs, node_id resolution fails and check_master_hostname must
    // surface a clear error instead of deferring to an opaque raft failure.
    #[test]
    #[allow(clippy::field_reassign_with_default)]
    fn check_master_hostname_net_interface_missing_journal_addr_errors() {
        let mut conf = ClusterConf::default();
        conf.net_interface = "eth0".to_string();
        conf.journal.hostname = "192.0.2.5".to_string();
        conf.journal.rpc_port = 8996;
        // journal_addrs lists a different address, so the local node is not found.
        conf.journal.journal_addrs = vec![RaftPeer::new(1, "192.0.2.9", 8996)];

        assert!(
            conf.check_master_hostname().is_err(),
            "local journal address absent from journal_addrs must error"
        );
    }

    #[test]
    fn trims_whitespace_in_hostname_config() {
        const HOSTNAME_ENV_KEYS: &[&str] = &[
            ClusterConf::ENV_MASTER_HOSTNAME,
            ClusterConf::ENV_WORKER_HOSTNAME,
            ClusterConf::ENV_CLIENT_HOSTNAME,
            ClusterConf::ENV_TRANSFER_HOSTNAME,
        ];
        let _hostname_env = EnvVarsGuard::unset(HOSTNAME_ENV_KEYS);
        let path = std::env::temp_dir().join(format!(
            "curvine-trim-conf-{}-{}.toml",
            std::process::id(),
            Utils::rand_str(6)
        ));
        std::fs::write(
            &path,
            r#"
                net_interface = " "

                [master]
                hostname = " master-01.example "

                [journal]
                hostname = " journal-01.example "
                journal_addrs = [
                    { id = 1, hostname = " journal-01.example ", port = 8996 },
                    { id = 2, hostname = "journal-02.example", port = 8996 },
                ]

                [worker]
                hostname = " worker-01.example "
                data_dir = [" /data/curvine ", "/data/curvine2"]

                [client]
                hostname = " client-01.example "
                master_addrs = [
                    { hostname = " curvine-master-01.example.com", port = 8995 },
                    { hostname = " curvine-master-02.example.com", port = 8995 },
                    { hostname = "curvine-master-03.example.com", port = 8995 },
                ]

                [transfer]
                hostname = " transfer-01.example "
                endpoints = [" transfer-01.example:9010 ", "transfer-02.example:9010"]
            "#,
        )
        .unwrap();

        let conf = ClusterConf::from(path.to_str().unwrap()).unwrap();
        let _ = std::fs::remove_file(&path);

        assert_eq!(conf.net_interface, "");
        assert_eq!(conf.master.hostname, "master-01.example");
        assert_eq!(conf.journal.hostname, "journal-01.example");
        assert_eq!(conf.journal.journal_addrs[0].hostname, "journal-01.example");
        assert_eq!(conf.worker.hostname, "worker-01.example");
        assert_eq!(
            conf.worker.data_dir,
            vec!["/data/curvine", "/data/curvine2"]
        );
        assert_eq!(conf.client.hostname, "client-01.example");
        assert_eq!(
            conf.client.master_addrs[1].hostname,
            "curvine-master-02.example.com"
        );
        assert_eq!(conf.transfer.hostname, "transfer-01.example");
        assert_eq!(
            conf.transfer.endpoints,
            vec!["transfer-01.example:9010", "transfer-02.example:9010"]
        );
    }

    #[test]
    fn rejects_whitespace_only_transfer_endpoints() {
        let path = std::env::temp_dir().join(format!(
            "curvine-trim-endpoints-{}-{}.toml",
            std::process::id(),
            Utils::rand_str(6)
        ));
        std::fs::write(
            &path,
            r#"
                [transfer]
                endpoints = [" "]
            "#,
        )
        .unwrap();

        let err = ClusterConf::from_transfer(path.to_str().unwrap())
            .expect_err("whitespace-only transfer endpoints must fail")
            .to_string();
        let _ = std::fs::remove_file(&path);

        assert!(
            err.contains("transfer.endpoints must contain host:port values"),
            "unexpected error: {err}"
        );
    }

    #[test]
    fn loads_workspace_cluster_config() {
        let path = format!(
            "{}/../../../etc/curvine-cluster.toml",
            env!("CARGO_MANIFEST_DIR")
        );
        let conf = ClusterConf::from(path).unwrap();

        assert_eq!(conf.master.rpc_port, ClusterConf::DEFAULT_MASTER_PORT);
        assert!(!conf.mds.enabled);
        assert!(!conf.client.master_addrs.is_empty());
    }

    #[test]
    fn legacy_config_without_mds_uses_disabled_defaults() {
        let path = std::env::temp_dir().join(format!(
            "curvine-legacy-conf-{}-{}.toml",
            std::process::id(),
            Utils::rand_str(6)
        ));
        std::fs::write(
            &path,
            r#"
                cluster_id = "legacy"

                [master]
            "#,
        )
        .unwrap();
        let conf = ClusterConf::from(path.to_str().unwrap()).unwrap();
        let _ = std::fs::remove_file(&path);

        assert!(!conf.mds.enabled);
        assert_eq!(conf.mds.rpc_port, crate::MdsConf::DEFAULT_RPC_PORT);
        assert_eq!(conf.mds.web_port, crate::MdsConf::DEFAULT_WEB_PORT);
    }

    #[test]
    fn disabled_mds_skips_validation() {
        let path = std::env::temp_dir().join(format!(
            "curvine-disabled-mds-conf-{}-{}.toml",
            std::process::id(),
            Utils::rand_str(6)
        ));
        std::fs::write(
            &path,
            r#"
                [mds]
                enabled = false
                hostname = " "
                rpc_port = 0
            "#,
        )
        .unwrap();
        let conf = ClusterConf::from(path.to_str().unwrap()).unwrap();
        let _ = std::fs::remove_file(&path);

        assert!(!conf.mds.enabled);
    }

    #[test]
    fn enabled_mds_is_validated() {
        let path = std::env::temp_dir().join(format!(
            "curvine-enabled-mds-conf-{}-{}.toml",
            std::process::id(),
            Utils::rand_str(6)
        ));
        std::fs::write(
            &path,
            r#"
                [mds]
                enabled = true
                rpc_port = 0
            "#,
        )
        .unwrap();
        let err = ClusterConf::from(path.to_str().unwrap())
            .expect_err("enabled MDS must validate its configuration")
            .to_string();
        let _ = std::fs::remove_file(&path);

        assert!(err.contains("mds.rpc_port must be greater than zero"));
    }

    // A zero checkpoint retention has no consistent interpretation (the
    // checkpoint cleaner and the log retention window both derive from the
    // same value), so loading must fail instead of silently reinterpreting
    // the zero.
    #[test]
    fn zero_retain_checkpoint_num_is_rejected() {
        let path = std::env::temp_dir().join(format!(
            "curvine-zero-retain-conf-{}-{}.toml",
            std::process::id(),
            Utils::rand_str(6)
        ));
        std::fs::write(
            &path,
            r#"
                [journal]
                retain_checkpoint_num = 0
            "#,
        )
        .unwrap();
        let err = ClusterConf::from(path.to_str().unwrap())
            .expect_err("retain_checkpoint_num = 0 must be rejected")
            .to_string();
        let _ = std::fs::remove_file(&path);

        assert!(
            err.contains("journal.retain_checkpoint_num must be greater than zero"),
            "unexpected error: {err}"
        );
    }

    // One replay cycle issues one raft-log point read and holds one batch per
    // unit of the window, so an oversized value is a load error rather than a
    // master that reads and buffers that many entries per cycle.
    #[test]
    fn oversized_ufs_replay_window_is_rejected() {
        let path = std::env::temp_dir().join(format!(
            "curvine-oversized-replay-window-conf-{}-{}.toml",
            std::process::id(),
            Utils::rand_str(6)
        ));
        std::fs::write(
            &path,
            format!(
                r#"
                [journal]
                ufs_replay_window = {}
            "#,
                super::JournalConf::MAX_UFS_REPLAY_WINDOW + 1
            ),
        )
        .unwrap();
        let err = ClusterConf::from(path.to_str().unwrap())
            .expect_err("an oversized ufs_replay_window must be rejected")
            .to_string();
        let _ = std::fs::remove_file(&path);

        assert!(
            err.contains("journal.ufs_replay_window must be at most"),
            "unexpected error: {err}"
        );
    }

    #[test]
    fn transfer_init_skips_unused_master_validation() {
        let path = std::env::temp_dir().join(format!(
            "curvine-transfer-conf-{}-{}.toml",
            std::process::id(),
            Utils::rand_str(6)
        ));
        std::fs::write(
            &path,
            r#"
                [master]
                conn_limit = 0

                [transfer]
                mode = "standalone"
                endpoints = ["transfer-01.example:9010"]
            "#,
        )
        .unwrap();

        let conf = ClusterConf::from_transfer(path.to_str().unwrap()).unwrap();
        let _ = std::fs::remove_file(&path);

        assert_eq!(conf.transfer.mode, Some(TransferMode::Standalone));
        assert!(!conf.client.master_addrs.is_empty());
    }

    // Full-profile real-path check: ClusterConf::from() itself (not a
    // re-implementation of its stages) must resolve every role hostname
    // (including MDS) from net_interface when set in the file, overriding
    // file-configured hostnames.
    #[test]
    fn from_resolves_all_hostnames_via_net_interface() {
        let loopback = loopback_name();

        let path = std::env::temp_dir().join(format!(
            "curvine-full-nic-{}-{}.toml",
            std::process::id(),
            Utils::rand_str(6)
        ));
        std::fs::write(
            &path,
            format!(
                r#"
                net_interface = "{loopback}"

                [master]
                hostname = "file-master"

                [worker]
                hostname = "file-worker"

                [client]
                hostname = "file-client"

                [transfer]
                hostname = "file-transfer"
            "#
            ),
        )
        .unwrap();

        let conf = ClusterConf::from(path.to_str().unwrap()).unwrap();
        let _ = std::fs::remove_file(&path);

        assert_eq!(conf.net_interface, loopback);
        assert_eq!(conf.master.hostname, "127.0.0.1");
        assert_eq!(conf.mds.hostname, "127.0.0.1");
        assert_eq!(conf.journal.hostname, "127.0.0.1");
        assert_eq!(conf.worker.hostname, "127.0.0.1");
        assert_eq!(conf.client.hostname, "127.0.0.1");
        assert_eq!(conf.transfer.hostname, "127.0.0.1");
    }

    #[test]
    fn transfer_net_interface_keeps_master_address() {
        let loopback = loopback_name();

        // Transfer-scoped env layer resolves only client/transfer hostnames
        // from the NIC; master/journal entries keep their file values, so the
        // derived client.master_addrs still point at the master.
        let path = std::env::temp_dir().join(format!(
            "curvine-transfer-nic-{}-{}.toml",
            std::process::id(),
            Utils::rand_str(6)
        ));
        std::fs::write(
            &path,
            format!(
                r#"
                net_interface = "{loopback}"

                [master]
                hostname = "cv-master"

                [journal]
                journal_addrs = []
            "#
            ),
        )
        .unwrap();

        let conf = ClusterConf::from_transfer(path.to_str().unwrap()).unwrap();
        let _ = std::fs::remove_file(&path);

        assert_eq!(conf.master.hostname, "cv-master");
        assert_eq!(conf.client.hostname, "127.0.0.1");
        assert_eq!(conf.transfer.hostname, "127.0.0.1");
        assert_eq!(conf.client.master_addrs[0].hostname, "cv-master");
    }

    // The transfer service loads through ClusterConf::from_transfer (not a bare
    // TransferConf deserialization) before TransferServer calls
    // Logger::init(conf.transfer.log), so the transfer.log default must survive
    // that whole pipeline. A top-level [log] must not leak into it either.
    #[test]
    fn transfer_load_keeps_transfer_log_file_name() {
        let path = std::env::temp_dir().join(format!(
            "curvine-transfer-log-{}-{}.toml",
            std::process::id(),
            Utils::rand_str(6)
        ));
        std::fs::write(
            &path,
            r#"
                [transfer]
                mode = "embedded"

                [log]
                file_name = "curvine.log"
            "#,
        )
        .unwrap();

        let conf = ClusterConf::from_transfer(path.to_str().unwrap()).unwrap();
        let _ = std::fs::remove_file(&path);

        assert_eq!(conf.transfer.mode, Some(TransferMode::Embedded));
        assert_eq!(conf.transfer.log.file_name, "transfer.log");
        assert_eq!(conf.log.file_name, "curvine.log");
    }

    fn load_toml(text: &str) -> ClusterConf {
        let path = std::env::temp_dir().join(format!(
            "curvine-s3-gateway-log-{}-{}.toml",
            std::process::id(),
            Utils::rand_str(6)
        ));
        std::fs::write(&path, text).unwrap();
        let conf = ClusterConf::from(path.to_str().unwrap()).unwrap();
        let _ = std::fs::remove_file(&path);
        conf
    }

    // Existing Gateway-only files only carry `[master.log]`; an absent
    // `[s3_gateway.log]` must resolve to that section unchanged.
    #[test]
    fn s3_gateway_log_falls_back_to_master_log() {
        let conf = load_toml(
            r#"
                [master.log]
                level = "warn"
                log_dir = "/var/log/curvine"
                file_name = "master.log"
                max_file_size_mb = 250
                time_rotation = "daily"
            "#,
        );

        assert!(conf.s3_gateway.log.is_none());
        assert_eq!(conf.s3_gateway.log_conf(&conf.master.log), &conf.master.log);
        assert_eq!(conf.master.log.file_name, "master.log");
    }

    // A dedicated section lets a gateway sharing its file with a master use
    // its own destination, level and rotation, and leaves master logging alone.
    #[test]
    fn s3_gateway_log_section_overrides_master_log() {
        let conf = load_toml(
            r#"
                [master.log]
                level = "warn"
                log_dir = "/var/log/curvine"
                file_name = "master.log"

                [s3_gateway.log]
                level = "debug"
                log_dir = "/var/log/gateway"
                file_name = "s3-gateway.log"
                max_file_size_mb = 32
                time_rotation = "hourly"
            "#,
        );

        let gateway_log = conf.s3_gateway.log_conf(&conf.master.log);
        assert_eq!(gateway_log.level, "debug");
        assert_eq!(gateway_log.log_dir, "/var/log/gateway");
        assert_eq!(gateway_log.file_name, "s3-gateway.log");
        assert_eq!(gateway_log.max_file_size_mb, 32);
        assert_eq!(gateway_log.time_rotation, "hourly");

        assert_eq!(conf.master.log.level, "warn");
        assert_eq!(conf.master.log.log_dir, "/var/log/curvine");
        assert_eq!(conf.master.log.file_name, "master.log");
        assert_eq!(conf.master.log.max_file_size_mb, 100);
        assert_eq!(conf.master.log.time_rotation, "");
    }

    // Keys omitted from a present `[s3_gateway.log]` take the `LogConf`
    // defaults rather than leaking values from `[master.log]`.
    #[test]
    fn s3_gateway_log_uses_log_conf_defaults_for_omitted_keys() {
        let conf = load_toml(
            r#"
                [master.log]
                level = "warn"
                log_dir = "/var/log/curvine"
                file_name = "master.log"

                [s3_gateway.log]
                log_dir = "stdout"
            "#,
        );

        let gateway_log = conf.s3_gateway.log_conf(&conf.master.log);
        assert_eq!(gateway_log.log_dir, "stdout");
        assert_eq!(gateway_log.level, "INFO");
        assert_eq!(gateway_log.file_name, "");
    }

    // The configured gateway key pair is read from the file but must never be
    // echoed by a serializer: `to_pretty_toml` is logged at startup and the
    // master's `GET /api/config` serializes the same struct. Non-secret
    // neighbours stay visible. Placeholder values carry spaces so the
    // repository's credential scanner does not read this test as a leak.
    #[test]
    fn s3_gateway_credentials_are_not_serialized() {
        let access = "test access key";
        let secret = "test secret key";
        let conf = load_toml(&format!(
            r#"
                [s3_gateway]
                access_key = "{access}"
                secret_key = "{secret}"
                credentials_path = "/etc/curvine/s3-credentials"
            "#
        ));

        // Deserialization still carries the pair the gateway needs.
        assert_eq!(conf.s3_gateway.access_key.as_deref(), Some(access));
        assert_eq!(conf.s3_gateway.secret_key.as_deref(), Some(secret));

        let toml = conf.to_pretty_toml().unwrap();
        assert!(!toml.contains(access), "{toml}");
        assert!(!toml.contains(secret), "{toml}");
        assert!(!toml.contains("access_key"), "{toml}");
        assert!(!toml.contains("secret_key"), "{toml}");
        assert!(toml.contains("credentials_path"), "{toml}");

        let json = serde_json::to_string(&conf).unwrap();
        assert!(!json.contains(access), "{json}");
        assert!(!json.contains(secret), "{json}");
        assert!(!json.contains("access_key"), "{json}");
        assert!(!json.contains("secret_key"), "{json}");
        assert!(json.contains("credentials_path"), "{json}");
    }
}
