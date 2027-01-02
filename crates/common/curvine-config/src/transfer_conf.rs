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

use crate::{FsError, FsResult};
use curvine_model::TransferKind;
use curvine_rpc::server::ServerConf;
use curvine_runtime::common::{ByteUnit, DurationUnit, LogConf};
use serde::{Deserialize, Serialize};
use std::time::Duration;

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum TransferStoreType {
    Auto,
    Memory,
    Sqlite,
    Mysql,
    Postgres,
}

/// Where transfer jobs are executed.
///
/// `Embedded` runs the transfer service in-process inside the master (the
/// default when no `transfer.endpoints` are configured). `Standalone` keeps the
/// dedicated transfer process, selected by configuring `transfer.endpoints`.
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum TransferMode {
    Embedded,
    Standalone,
}

/// The built-in kinds are enabled by default. They dispatch the bincode task
/// payload, so they do not need the spec-capable schema.
pub const DEFAULT_ENABLED_TRANSFER_KINDS: [TransferKind; 3] = [
    TransferKind::Load,
    TransferKind::Export,
    TransferKind::Resync,
];

/// `[transfer.global_adaptive_concurrency]` — one in-flight byte budget for the whole
/// cluster, owned by the transfer service.
///
/// A cluster behind a single egress shares its bandwidth and its connection
/// table, so a budget probed by each worker on its own cannot find the knee:
/// the gain one worker measures is share taken from the others. When this is
/// enabled the transfer service probes one budget against the goodput of all
/// workers, hands each worker a quota, and stops dispatching once the budget
/// (plus what workers drain between two syncs) is taken. Workers then stop
/// probing; `[job.adaptive_concurrency]`'s upper bound stays as a per-worker
/// memory ceiling.
///
/// The limits are best effort: quotas move between workers without a
/// handshake, so the cluster may exceed them for about one `sync_interval`.
///
/// Only one transfer service may run. With several, each would spend the
/// whole budget; startup rejects more than one `transfer.endpoints` entry and
/// a running service stops dispatching when it sees another one.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct TransferConcurrencyConf {
    pub enabled: bool,
    /// Range the cluster-wide budget is probed in.
    #[serde(rename = "inflight_bytes_range")]
    pub inflight_bytes_range_str: String,
    /// Cluster-wide cap on in-flight UFS requests. 0 = unlimited. Small
    /// objects are priced by their length, so the byte budget alone does not
    /// bound how many connections they open.
    pub max_connections: usize,
    /// Cluster-wide goodput cap, e.g. "400MB/s". Empty = probe to the knee.
    /// Enforced by shrinking the budget, not by a data-path rate limiter.
    #[serde(rename = "max_bandwidth")]
    pub max_bandwidth_str: String,
    /// Lowest acceptable goodput per in-flight request, e.g. "1MB/s". Empty =
    /// unconstrained. Keeps large objects from being starved past their read
    /// deadline when many streams share the link.
    #[serde(rename = "min_stream_rate")]
    pub min_stream_rate_str: String,
    #[serde(rename = "probe_window")]
    pub probe_window_str: String,
    #[serde(rename = "sync_interval")]
    pub sync_interval_str: String,
    /// A worker that has not synced for this long leaves the ledger: its quota
    /// returns to the pool and it receives no new work.
    #[serde(rename = "quota_ttl")]
    pub quota_ttl_str: String,

    #[serde(skip)]
    pub min_bytes: i64,
    #[serde(skip)]
    pub max_bytes: i64,
    #[serde(skip)]
    pub max_bandwidth: u64,
    #[serde(skip)]
    pub min_stream_rate: u64,
    #[serde(skip)]
    pub probe_window: Duration,
    #[serde(skip)]
    pub sync_interval: Duration,
    #[serde(skip)]
    pub quota_ttl: Duration,
}

impl TransferConcurrencyConf {
    pub const DEFAULT_RANGE: &'static str = "64MB..64GB";
    pub const DEFAULT_PROBE_WINDOW: &'static str = "10s";
    pub const DEFAULT_SYNC_INTERVAL: &'static str = "1s";
    pub const DEFAULT_QUOTA_TTL: &'static str = "5s";

    /// The two ends of an `inflight_bytes_range` such as "64MB..64GB", in
    /// bytes. Also what `cv transfer concurrency --inflight-bytes-range`
    /// takes, so the option and the configuration file are spelt alike.
    pub fn parse_inflight_bytes_range(range: &str) -> FsResult<(i64, i64)> {
        let range = range.trim();
        let Some((lo, hi)) = range.split_once("..").or_else(|| range.split_once('-')) else {
            return Err(FsError::common(format!(
                "transfer.global_adaptive_concurrency.inflight_bytes_range {range:?} must be \"min..max\""
            )));
        };
        let min_bytes = ByteUnit::from_str(lo.trim())?.as_byte() as i64;
        let max_bytes = ByteUnit::from_str(hi.trim())?.as_byte() as i64;
        if min_bytes <= 0 || max_bytes < min_bytes {
            return Err(FsError::common(format!(
                "transfer.global_adaptive_concurrency.inflight_bytes_range {range:?} must have 0 < min <= max"
            )));
        }
        Ok((min_bytes, max_bytes))
    }

    fn init(&mut self) -> FsResult<()> {
        (self.min_bytes, self.max_bytes) =
            Self::parse_inflight_bytes_range(&self.inflight_bytes_range_str)?;
        self.max_bandwidth = Self::parse_rate("max_bandwidth", &self.max_bandwidth_str)?;
        self.min_stream_rate = Self::parse_rate("min_stream_rate", &self.min_stream_rate_str)?;
        self.probe_window = DurationUnit::from_str(&self.probe_window_str)?.as_duration();
        self.sync_interval = DurationUnit::from_str(&self.sync_interval_str)?.as_duration();
        self.quota_ttl = DurationUnit::from_str(&self.quota_ttl_str)?.as_duration();
        if !self.enabled {
            return Ok(());
        }
        if self.sync_interval < Duration::from_millis(100) {
            return Err(FsError::common(
                "transfer.global_adaptive_concurrency.sync_interval must be at least 100ms",
            ));
        }
        // A window must see every worker report a few times, and a worker must
        // be allowed to miss a sync without losing its quota.
        if self.probe_window < self.sync_interval * 3 {
            return Err(FsError::common(
                "transfer.global_adaptive_concurrency.probe_window must be at least 3 x sync_interval",
            ));
        }
        if self.quota_ttl < self.sync_interval * 3 {
            return Err(FsError::common(
                "transfer.global_adaptive_concurrency.quota_ttl must be at least 3 x sync_interval",
            ));
        }
        Ok(())
    }

    /// "400MB/s", "400MB" or empty (0 = not set).
    fn parse_rate(key: &str, text: &str) -> FsResult<u64> {
        let text = text.trim();
        if text.is_empty() {
            return Ok(0);
        }
        let size = text
            .strip_suffix("/s")
            .or_else(|| text.strip_suffix("/S"))
            .unwrap_or(text);
        let bytes = ByteUnit::from_str(size.trim())
            .map_err(|err| {
                FsError::common(format!(
                    "transfer.global_adaptive_concurrency.{key} {text:?} is not a rate like \"400MB/s\": {err}"
                ))
            })?
            .as_byte();
        if bytes == 0 {
            return Err(FsError::common(format!(
                "transfer.global_adaptive_concurrency.{key} must be greater than 0; leave it empty to disable"
            )));
        }
        Ok(bytes)
    }
}

impl Default for TransferConcurrencyConf {
    fn default() -> Self {
        Self {
            enabled: false,
            inflight_bytes_range_str: Self::DEFAULT_RANGE.to_string(),
            max_connections: 0,
            max_bandwidth_str: String::new(),
            min_stream_rate_str: String::new(),
            probe_window_str: Self::DEFAULT_PROBE_WINDOW.to_string(),
            sync_interval_str: Self::DEFAULT_SYNC_INTERVAL.to_string(),
            quota_ttl_str: Self::DEFAULT_QUOTA_TTL.to_string(),
            min_bytes: 0,
            max_bytes: 0,
            max_bandwidth: 0,
            min_stream_rate: 0,
            probe_window: Duration::default(),
            sync_interval: Duration::default(),
            quota_ttl: Duration::default(),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct TransferConf {
    /// Deployment mode. When unset it is inferred from `endpoints`: empty means
    /// embedded, non-empty means standalone.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub mode: Option<TransferMode>,

    /// Allowlist for new submissions and retries. An empty list disables both.
    pub enabled_kinds: Vec<String>,
    // Deprecated compatibility inputs normalize into store_url during init.
    #[serde(skip_serializing)]
    pub store_type: TransferStoreType,
    #[serde(skip_serializing)]
    pub store_url: String,
    pub hostname: String,
    pub rpc_port: u16,
    pub web_port: u16,
    pub log: LogConf,
    #[serde(skip, default = "TransferConf::default_io_threads")]
    pub io_threads: usize,
    #[serde(skip, default = "TransferConf::default_worker_threads")]
    pub worker_threads: usize,
    pub instance_id: String,
    pub endpoints: Vec<String>,
    #[serde(skip_serializing)]
    pub sqlite_path: String,
    #[serde(skip_serializing)]
    pub mysql_url: String,
    #[serde(skip)]
    pub allow_submit_with_stale_snapshot: bool,
    pub max_running_transfers: usize,
    /// Opt in to alternating Pending admission and maintenance with a Running-check cooldown.
    /// False preserves the original owned -> expired -> Pending scheduling policy.
    pub enable_fair_scheduling: bool,
    /// Cluster-wide in-flight budget; see [`TransferConcurrencyConf`].
    pub global_adaptive_concurrency: TransferConcurrencyConf,
    /// Enable distributed PostgreSQL scheduling for immutable UFS Load inputs.
    pub enable_batch_load: bool,
    /// Maximum number of file references in a durable dispatch batch.
    pub batch_size: usize,
    /// Maximum number of auto-cache hints in one client RPC.
    pub client_batch_size: usize,
    /// Maximum number of distinct auto-cache requests waiting for or performing submission.
    /// This includes requests waiting for a `client_submit_concurrency` permit.
    pub client_pending_queue_size: usize,
    /// Maximum number of client-side auto-cache submissions running concurrently.
    pub client_submit_concurrency: usize,
    pub max_tasks_per_transfer: usize,
    #[serde(
        skip,
        default = "TransferConf::default_ufs_max_concurrency_per_endpoint"
    )]
    pub ufs_max_concurrency_per_endpoint: usize,
    #[serde(default = "TransferConf::default_task_max_retries")]
    pub task_max_retries: usize,
    /// Number of stale windows (`task_stale_timeout`) since the task's last
    /// accepted report or successful probe after which repeated probe failures
    /// confirm the attempt stale instead of deferring it again. The effective
    /// grace is `(task_probe_max_windows - 1) * task_stale_timeout`; `1`
    /// confirms on the first failed probe. Must be greater than 0.
    #[serde(default = "TransferConf::default_task_probe_max_windows")]
    pub task_probe_max_windows: usize,

    #[serde(skip)]
    pub task_report_interval: Duration,
    #[serde(skip, default = "TransferConf::default_task_report_interval_str")]
    pub task_report_interval_str: String,

    #[serde(skip)]
    pub task_stale_timeout: Duration,
    #[serde(skip, default = "TransferConf::default_task_stale_timeout_str")]
    pub task_stale_timeout_str: String,

    #[serde(skip)]
    pub lease_timeout: Duration,
    #[serde(alias = "lease_timeout")]
    pub lease_timeout_str: String,

    #[serde(skip)]
    pub cluster_snapshot_max_staleness: Duration,
    #[serde(
        skip,
        default = "TransferConf::default_cluster_snapshot_max_staleness_str"
    )]
    pub cluster_snapshot_max_staleness_str: String,

    #[serde(skip)]
    pub terminal_retention: Duration,
    /// How long terminal jobs are kept. Empty means "not configured": `init()`
    /// then applies the default of the resolved mode, because the embedded store
    /// lives in the master heap and cannot keep terminal jobs for days.
    #[serde(
        default = "TransferConf::default_terminal_retention_str",
        alias = "terminal_retention"
    )]
    pub terminal_retention_str: String,
}

impl TransferConf {
    pub const DEFAULT_TASK_REPORT_INTERVAL: &'static str = "10s";
    pub const DEFAULT_TASK_STALE_TIMEOUT: &'static str = "60s";
    pub const DEFAULT_LEASE_TIMEOUT: &'static str = "120s";
    pub const DEFAULT_CLUSTER_SNAPSHOT_MAX_STALENESS: &'static str = "60s";
    pub const DEFAULT_TERMINAL_RETENTION: &'static str = "168h";
    /// Embedded transfer keeps its job store in the master heap, so it retains
    /// terminal jobs for the same ten minutes the legacy in-master job store
    /// used instead of the multi-day standalone default.
    pub const DEFAULT_EMBEDDED_TERMINAL_RETENTION: &'static str = "10m";
    pub const DEFAULT_MAX_PLANNING_TRANSFERS: usize = 8;
    pub const DEFAULT_PLANNING_BATCH_SIZE: usize = 1000;
    pub const DEFAULT_WORKER_DISPATCH_CONCURRENCY: usize = 256;
    pub const DEFAULT_TASK_REPORT_QUEUE_SIZE: usize = 10_000;
    pub const DEFAULT_TASK_PROBE_CONCURRENCY: usize = 64;
    pub const DEFAULT_CLIENT_PENDING_QUEUE_SIZE: usize = 1024;
    pub const DEFAULT_CLIENT_SUBMIT_CONCURRENCY: usize = 64;
    pub const DEFAULT_CLEANUP_BATCH_SIZE: usize = 1000;
    pub const DEFAULT_RPC_PORT: u16 = 9010;
    pub const DEFAULT_WEB_PORT: u16 = 9011;
    pub const DEFAULT_IO_THREADS: usize = 4;
    pub const DEFAULT_WORKER_THREADS: usize = 8;
    pub const DEFAULT_MAX_TASKS_PER_TRANSFER: usize = 100_000;
    pub const DEFAULT_UFS_MAX_CONCURRENCY_PER_ENDPOINT: usize = 32;
    pub const DEFAULT_TASK_MAX_RETRIES: usize = 3;
    pub const DEFAULT_TASK_PROBE_MAX_WINDOWS: usize = 3;

    pub fn parsed_enabled_kinds(&self) -> FsResult<Vec<TransferKind>> {
        self.enabled_kinds
            .iter()
            .map(|name| {
                TransferKind::from_name(name).ok_or_else(|| {
                    FsError::common(format!(
                        "Unsupported transfer kind {name:?} in transfer.enabled_kinds"
                    ))
                })
            })
            .collect()
    }

    pub fn init(&mut self) -> FsResult<()> {
        self.parsed_enabled_kinds()?;
        if self.enable_batch_load && (self.batch_size == 0 || self.client_batch_size == 0) {
            return Err(FsError::common(
                "transfer.batch_size and transfer.client_batch_size must be positive when batch Load is enabled",
            ));
        }
        self.hostname = self.hostname.trim().to_string();
        let had_configured_endpoints = !self.endpoints.is_empty();
        self.endpoints = self
            .endpoints
            .iter()
            .map(|endpoint| endpoint.trim().to_string())
            .filter(|endpoint| !endpoint.is_empty())
            .collect();
        if had_configured_endpoints && self.endpoints.is_empty() {
            return Err(FsError::common(
                "transfer.endpoints must contain host:port values; whitespace-only entries are invalid",
            ));
        }
        self.mode = Some(self.resolve_mode()?);
        let had_configured_store = !self.store_url.is_empty();
        if self.is_embedded() {
            // The embedded service always runs the in-process memory store. A
            // persistent store URL here would be silently dropped, so a
            // deployment that believes it is on mysql/postgres is a hard error
            // instead of a downgrade to heap storage.
            if had_configured_store && self.store_url != "memory://" {
                return Err(FsError::common(format!(
                    "embedded transfer cannot use store_url={}; remove store_url or configure transfer.mode=standalone with transfer.endpoints",
                    self.store_url
                )));
            }
            self.store_url = "memory://".to_string();
        } else {
            self.infer_store_url();
        }
        if self.terminal_retention_str.trim().is_empty() {
            self.terminal_retention_str = if self.is_embedded() {
                Self::DEFAULT_EMBEDDED_TERMINAL_RETENTION.to_string()
            } else {
                Self::DEFAULT_TERMINAL_RETENTION.to_string()
            };
        }
        self.lease_timeout = DurationUnit::from_str(&self.lease_timeout_str)?.as_duration();
        self.task_stale_timeout = Self::derive_task_stale_timeout(self.lease_timeout);
        self.task_report_interval = Self::derive_task_report_interval(self.task_stale_timeout);
        self.cluster_snapshot_max_staleness =
            DurationUnit::from_str(&self.cluster_snapshot_max_staleness_str)?.as_duration();
        self.terminal_retention =
            DurationUnit::from_str(&self.terminal_retention_str)?.as_duration();
        if !self.store_url.is_empty() && self.effective_store_type() == TransferStoreType::Auto {
            return Err(FsError::common(
                "transfer.store_url must use memory://, sqlite://, mysql://, postgres://, or postgresql://",
            ));
        }
        match self.effective_store_type() {
            TransferStoreType::Sqlite if self.sqlite_store_path().is_empty() => {
                return Err(FsError::common(
                    "transfer.store_url=sqlite:// requires a database path",
                ));
            }
            TransferStoreType::Mysql if self.mysql_store_url().is_empty() => {
                return Err(FsError::common(
                    "transfer.store_url=mysql:// requires a database URL",
                ));
            }
            TransferStoreType::Postgres if self.postgres_store_url().is_empty() => {
                return Err(FsError::common(
                    "transfer.store_url=postgres:// requires a database URL",
                ));
            }
            _ => {}
        }
        // Embedded transfer never opens the configured store (it is the
        // in-process memory one), so validating a store URL it will not use
        // would only reject configurations for no reason.
        if !self.is_embedded()
            && matches!(
                self.effective_store_type(),
                TransferStoreType::Mysql | TransferStoreType::Postgres
            )
        {
            self.validate_production_store()?;
        }
        if self.max_running_transfers == 0 {
            return Err(FsError::common(
                "transfer.max_running_transfers must be greater than 0",
            ));
        }
        if self.client_pending_queue_size == 0 {
            return Err(FsError::common(
                "transfer.client_pending_queue_size must be greater than 0",
            ));
        }
        if self.client_submit_concurrency == 0 {
            return Err(FsError::common(
                "transfer.client_submit_concurrency must be greater than 0",
            ));
        }
        if self.ufs_max_concurrency_per_endpoint == 0 {
            return Err(FsError::common(
                "transfer.ufs_max_concurrency_per_endpoint must be greater than 0",
            ));
        }
        self.global_adaptive_concurrency.init()?;
        if self.global_adaptive_concurrency.enabled
            && !self.is_embedded()
            && self.endpoints.len() > 1
        {
            // Every transfer service would hand out the whole budget.
            return Err(FsError::common(format!(
                "transfer.global_adaptive_concurrency needs a single transfer service, but transfer.endpoints lists {}; run one replica or disable transfer.global_adaptive_concurrency",
                self.endpoints.len()
            )));
        }
        if self.cluster_snapshot_max_staleness.is_zero() {
            return Err(FsError::common(
                "transfer.cluster_snapshot_max_staleness must be greater than 0",
            ));
        }
        if self.lease_timeout.is_zero() {
            return Err(FsError::common(
                "transfer.lease_timeout must be greater than 0",
            ));
        }
        if self.max_tasks_per_transfer == 0 {
            return Err(FsError::common(
                "transfer.max_tasks_per_transfer must be greater than 0",
            ));
        }
        if self.task_max_retries == 0 {
            return Err(FsError::common(
                "transfer.task_max_retries must be greater than 0",
            ));
        }
        if self.task_probe_max_windows == 0 {
            return Err(FsError::common(
                "transfer.task_probe_max_windows must be greater than 0",
            ));
        }
        Ok(())
    }

    fn resolve_mode(&self) -> FsResult<TransferMode> {
        match self.mode {
            Some(TransferMode::Embedded) => {
                if !self.endpoints.is_empty() {
                    return Err(FsError::common(
                        "transfer.mode=embedded cannot be combined with transfer.endpoints; leave endpoints empty or set transfer.mode=standalone",
                    ));
                }
                Ok(TransferMode::Embedded)
            }
            Some(TransferMode::Standalone) => {
                if self.endpoints.is_empty() {
                    return Err(FsError::common(
                        "transfer.mode=standalone requires at least one transfer.endpoints host:port value",
                    ));
                }
                Ok(TransferMode::Standalone)
            }
            None if self.endpoints.is_empty() => Ok(TransferMode::Embedded),
            None => Ok(TransferMode::Standalone),
        }
    }

    /// Resolved deployment mode. Before `init()` this infers from `endpoints`
    /// exactly like the validator does.
    pub fn effective_mode(&self) -> TransferMode {
        match self.mode {
            Some(mode) => mode,
            None if self.endpoints.is_empty() => TransferMode::Embedded,
            None => TransferMode::Standalone,
        }
    }

    pub fn is_embedded(&self) -> bool {
        self.effective_mode() == TransferMode::Embedded
    }

    pub fn is_standalone(&self) -> bool {
        self.effective_mode() == TransferMode::Standalone
    }

    fn infer_store_url(&mut self) {
        if !self.store_url.is_empty() {
            return;
        }

        self.store_url = match self.effective_store_type() {
            TransferStoreType::Memory => "memory://".to_string(),
            TransferStoreType::Sqlite => format!("sqlite://{}", self.sqlite_path),
            TransferStoreType::Mysql => self.mysql_url.clone(),
            TransferStoreType::Postgres => String::new(),
            TransferStoreType::Auto => String::new(),
        };
    }

    pub fn effective_store_type(&self) -> TransferStoreType {
        if !self.store_url.is_empty() {
            return if self.store_url == "memory://" {
                TransferStoreType::Memory
            } else if self.store_url.starts_with("sqlite://") {
                TransferStoreType::Sqlite
            } else if self.store_url.starts_with("mysql://") {
                TransferStoreType::Mysql
            } else if self.store_url.starts_with("postgres://")
                || self.store_url.starts_with("postgresql://")
            {
                TransferStoreType::Postgres
            } else {
                TransferStoreType::Auto
            };
        }
        match self.store_type {
            TransferStoreType::Auto if self.mysql_url.is_empty() => TransferStoreType::Sqlite,
            TransferStoreType::Auto => TransferStoreType::Mysql,
            store_type => store_type,
        }
    }

    pub fn sqlite_store_path(&self) -> &str {
        self.store_url
            .strip_prefix("sqlite://")
            .unwrap_or(&self.sqlite_path)
    }

    pub fn mysql_store_url(&self) -> &str {
        if self.store_url.starts_with("mysql://") {
            &self.store_url
        } else {
            &self.mysql_url
        }
    }

    pub fn postgres_store_url(&self) -> &str {
        &self.store_url
    }

    fn validate_production_store(&self) -> FsResult<()> {
        if self.allow_submit_with_stale_snapshot {
            return Err(FsError::common(
                "production transfer forbids transfer.allow_submit_with_stale_snapshot=true",
            ));
        }
        Ok(())
    }

    pub fn max_executing_transfers(&self) -> u64 {
        self.max_running_transfers as u64
    }

    fn default_io_threads() -> usize {
        Self::DEFAULT_IO_THREADS
    }

    fn default_worker_threads() -> usize {
        Self::DEFAULT_WORKER_THREADS
    }

    fn default_ufs_max_concurrency_per_endpoint() -> usize {
        Self::DEFAULT_UFS_MAX_CONCURRENCY_PER_ENDPOINT
    }

    fn default_task_max_retries() -> usize {
        Self::DEFAULT_TASK_MAX_RETRIES
    }

    fn default_task_probe_max_windows() -> usize {
        Self::DEFAULT_TASK_PROBE_MAX_WINDOWS
    }

    fn default_task_report_interval_str() -> String {
        Self::DEFAULT_TASK_REPORT_INTERVAL.to_string()
    }

    fn default_task_stale_timeout_str() -> String {
        Self::DEFAULT_TASK_STALE_TIMEOUT.to_string()
    }

    fn default_cluster_snapshot_max_staleness_str() -> String {
        Self::DEFAULT_CLUSTER_SNAPSHOT_MAX_STALENESS.to_string()
    }

    /// Empty means "not configured": `init()` picks the mode's default.
    fn default_terminal_retention_str() -> String {
        String::new()
    }

    pub fn scheduler_workers(&self) -> usize {
        Self::DEFAULT_MAX_PLANNING_TRANSFERS
            .min(self.max_running_transfers.max(1))
            .max(1)
    }

    pub fn planning_batch_size(&self) -> usize {
        Self::DEFAULT_PLANNING_BATCH_SIZE
    }

    pub fn worker_dispatch_concurrency(&self) -> usize {
        Self::DEFAULT_WORKER_DISPATCH_CONCURRENCY
    }

    pub fn task_report_queue_size(&self) -> usize {
        Self::DEFAULT_TASK_REPORT_QUEUE_SIZE
    }

    pub fn task_probe_concurrency(&self) -> usize {
        Self::DEFAULT_TASK_PROBE_CONCURRENCY
    }

    pub fn client_pending_queue_size(&self) -> usize {
        self.client_pending_queue_size
    }

    pub fn client_submit_concurrency(&self) -> usize {
        self.client_submit_concurrency
    }

    pub fn cleanup_batch_size(&self) -> usize {
        Self::DEFAULT_CLEANUP_BATCH_SIZE
    }

    fn derive_task_stale_timeout(lease_timeout: Duration) -> Duration {
        lease_timeout.div_f64(2.0)
    }

    fn derive_task_report_interval(task_stale_timeout: Duration) -> Duration {
        let derived = task_stale_timeout.div_f64(6.0);
        let default = DurationUnit::from_str(Self::DEFAULT_TASK_REPORT_INTERVAL)
            .expect("default transfer task report interval must be valid")
            .as_duration();
        derived.min(default).max(Duration::from_millis(1))
    }

    pub fn server_conf(&self, cluster_id: &str) -> ServerConf {
        let mut conf = ServerConf::with_hostname(&self.hostname, self.rpc_port);
        conf.name = format!("{}-transfer", cluster_id);
        conf.io_threads = self.io_threads;
        conf.worker_threads = self.worker_threads;
        conf
    }
}

impl Default for TransferConf {
    fn default() -> Self {
        Self {
            mode: None,

            enabled_kinds: DEFAULT_ENABLED_TRANSFER_KINDS
                .iter()
                .map(|kind| kind.as_str().to_string())
                .collect(),
            store_type: TransferStoreType::Auto,
            store_url: String::new(),
            hostname: "localhost".to_string(),
            rpc_port: Self::DEFAULT_RPC_PORT,
            web_port: Self::DEFAULT_WEB_PORT,
            log: LogConf {
                file_name: "transfer.log".to_string(),
                ..Default::default()
            },
            io_threads: Self::DEFAULT_IO_THREADS,
            worker_threads: Self::DEFAULT_WORKER_THREADS,
            instance_id: String::new(),
            endpoints: vec![],
            sqlite_path: "data/transfer/transfer.db".to_string(),
            mysql_url: String::new(),
            allow_submit_with_stale_snapshot: false,
            max_running_transfers: 64,
            enable_fair_scheduling: false,
            global_adaptive_concurrency: TransferConcurrencyConf::default(),
            enable_batch_load: false,
            batch_size: 256,
            client_batch_size: 32,
            client_pending_queue_size: Self::DEFAULT_CLIENT_PENDING_QUEUE_SIZE,
            client_submit_concurrency: Self::DEFAULT_CLIENT_SUBMIT_CONCURRENCY,
            max_tasks_per_transfer: Self::DEFAULT_MAX_TASKS_PER_TRANSFER,
            ufs_max_concurrency_per_endpoint: Self::DEFAULT_UFS_MAX_CONCURRENCY_PER_ENDPOINT,
            task_max_retries: Self::DEFAULT_TASK_MAX_RETRIES,
            task_probe_max_windows: Self::DEFAULT_TASK_PROBE_MAX_WINDOWS,
            task_report_interval: Duration::default(),
            task_report_interval_str: Self::DEFAULT_TASK_REPORT_INTERVAL.to_string(),
            task_stale_timeout: Duration::default(),
            task_stale_timeout_str: Self::DEFAULT_TASK_STALE_TIMEOUT.to_string(),
            lease_timeout: Duration::default(),
            lease_timeout_str: Self::DEFAULT_LEASE_TIMEOUT.to_string(),
            cluster_snapshot_max_staleness: Duration::default(),
            cluster_snapshot_max_staleness_str: Self::DEFAULT_CLUSTER_SNAPSHOT_MAX_STALENESS
                .to_string(),
            terminal_retention: Duration::default(),
            terminal_retention_str: Self::default_terminal_retention_str(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{TransferConf, TransferKind, TransferMode, TransferStoreType};
    use curvine_runtime::common::DurationUnit;
    use std::time::Duration;

    #[test]
    fn task_max_retries_defaults_and_is_configurable() {
        assert_eq!(TransferConf::default().task_max_retries, 3);
        let conf: TransferConf = toml::from_str("task_max_retries = 7").unwrap();
        assert_eq!(conf.task_max_retries, 7);
        let defaulted: TransferConf = toml::from_str("").unwrap();
        assert_eq!(defaulted.task_max_retries, 3);
    }

    #[test]
    fn task_max_retries_must_be_positive() {
        let mut conf: TransferConf = toml::from_str("task_max_retries = 0").unwrap();
        let err = conf.init().unwrap_err().to_string();
        assert!(err.contains("task_max_retries"), "unexpected error: {err}");
    }

    #[test]
    fn task_probe_max_windows_defaults_and_is_configurable() {
        assert_eq!(TransferConf::default().task_probe_max_windows, 3);
        let conf: TransferConf = toml::from_str("task_probe_max_windows = 5").unwrap();
        assert_eq!(conf.task_probe_max_windows, 5);
        let defaulted: TransferConf = toml::from_str("").unwrap();
        assert_eq!(defaulted.task_probe_max_windows, 3);
    }

    #[test]
    fn task_probe_max_windows_must_be_positive() {
        let mut conf: TransferConf = toml::from_str("task_probe_max_windows = 0").unwrap();
        let err = conf.init().unwrap_err().to_string();
        assert!(
            err.contains("task_probe_max_windows"),
            "unexpected error: {err}"
        );
    }

    #[test]
    fn default_enables_the_built_in_kinds() {
        let conf: TransferConf = toml::from_str("enabled = true").unwrap();
        assert_eq!(conf.enabled_kinds, ["load", "export", "resync"]);
        assert_eq!(
            conf.parsed_enabled_kinds().unwrap(),
            [
                TransferKind::Load,
                TransferKind::Export,
                TransferKind::Resync
            ]
        );
    }

    #[test]
    fn enabled_kinds_accepts_a_subset_or_empty_and_rejects_unknown_names() {
        let mut conf: TransferConf = toml::from_str(r#"enabled_kinds = ["export"]"#).unwrap();
        conf.init().unwrap();
        assert_eq!(conf.parsed_enabled_kinds().unwrap(), [TransferKind::Export]);

        let mut conf: TransferConf = toml::from_str("enabled_kinds = []").unwrap();
        conf.init().unwrap();
        assert!(conf.parsed_enabled_kinds().unwrap().is_empty());

        let mut conf: TransferConf = toml::from_str(r#"enabled_kinds = ["unknown"]"#).unwrap();
        assert!(conf
            .init()
            .unwrap_err()
            .to_string()
            .contains("transfer.enabled_kinds"));
    }

    #[test]
    fn batch_load_is_opt_in_and_sizes_are_configurable() {
        let conf: TransferConf = toml::from_str("").unwrap();
        assert!(!conf.enable_batch_load);
        assert_eq!((conf.batch_size, conf.client_batch_size), (256, 32));
        for (server, client) in [(1, 1), (17, 5), (0, 2), (7, 0)] {
            let mut conf: TransferConf = toml::from_str(&format!(
                "enable_batch_load=true\nbatch_size={server}\nclient_batch_size={client}"
            ))
            .unwrap();
            assert_eq!((conf.batch_size, conf.client_batch_size), (server, client));
            assert_eq!(conf.init().is_ok(), server > 0 && client > 0);
        }
    }

    #[test]
    fn fair_scheduling_is_default_off_and_round_trips() {
        assert!(!TransferConf::default().enable_fair_scheduling);
        for (text, expected) in [
            ("", false),
            ("enable_fair_scheduling = false", false),
            ("enable_fair_scheduling = true", true),
        ] {
            let mut conf: TransferConf = toml::from_str(text).unwrap();
            conf.init().unwrap();
            assert_eq!(conf.enable_fair_scheduling, expected);
            let decoded: TransferConf = toml::from_str(&toml::to_string(&conf).unwrap()).unwrap();
            assert_eq!(decoded.enable_fair_scheduling, expected);
        }
    }

    #[test]
    fn max_tasks_per_transfer_reads_toml_and_keeps_its_default() {
        let conf: TransferConf = toml::from_str("max_tasks_per_transfer = 12345").unwrap();
        assert_eq!(conf.max_tasks_per_transfer, 12345);
        assert_eq!(
            TransferConf::default().max_tasks_per_transfer,
            TransferConf::DEFAULT_MAX_TASKS_PER_TRANSFER
        );
    }

    #[test]
    fn default_log_file_name_is_transfer() {
        assert_eq!(TransferConf::default().log.file_name, "transfer.log");
    }

    #[test]
    fn transfer_section_without_log_keeps_transfer_file_name() {
        // Deployment templates may omit `[transfer] log`; the default must still
        // name the file instead of falling back to "curvine".
        let conf: TransferConf = toml::from_str("rpc_port = 9010").unwrap();
        assert_eq!(conf.log.file_name, "transfer.log");
    }

    #[test]
    fn defaults_to_embedded_without_a_local_endpoint() {
        let mut conf = TransferConf::default();

        conf.init().unwrap();

        assert_eq!(conf.effective_mode(), TransferMode::Embedded);
        assert_eq!(conf.mode, Some(TransferMode::Embedded));
        // Embedded routing targets the master RPC address, so no transfer
        // endpoint is synthesized.
        assert!(conf.endpoints.is_empty());
        assert_eq!(conf.effective_store_type(), TransferStoreType::Memory);
        assert_eq!(conf.store_url, "memory://");
        assert_eq!(conf.rpc_port, TransferConf::DEFAULT_RPC_PORT);
        assert_eq!(conf.web_port, TransferConf::DEFAULT_WEB_PORT);
        assert_eq!(conf.log.file_name, "transfer.log");
    }

    #[test]
    fn configured_endpoints_infer_standalone_mode() {
        let mut conf = TransferConf {
            endpoints: vec![
                " transfer-01:9010 ".to_string(),
                "transfer-02:9010".to_string(),
            ],
            ..Default::default()
        };

        conf.init().unwrap();

        assert_eq!(conf.effective_mode(), TransferMode::Standalone);
        assert_eq!(conf.endpoints, vec!["transfer-01:9010", "transfer-02:9010"]);
    }

    #[test]
    fn explicit_modes_reject_contradictory_endpoints() {
        let mut embedded = TransferConf {
            mode: Some(TransferMode::Embedded),
            endpoints: vec!["transfer-01:9010".to_string()],
            ..Default::default()
        };
        let err = embedded.init().unwrap_err().to_string();
        assert!(
            err.contains("transfer.mode=embedded cannot be combined with transfer.endpoints"),
            "unexpected error: {err}"
        );

        let mut standalone = TransferConf {
            mode: Some(TransferMode::Standalone),
            ..Default::default()
        };
        let err = standalone.init().unwrap_err().to_string();
        assert!(
            err.contains("transfer.mode=standalone requires at least one transfer.endpoints"),
            "unexpected error: {err}"
        );
    }

    #[test]
    fn explicit_standalone_mode_keeps_configured_endpoints() {
        let mut conf = TransferConf {
            mode: Some(TransferMode::Standalone),
            endpoints: vec!["transfer-01:9010".to_string()],
            ..Default::default()
        };

        conf.init().unwrap();

        assert_eq!(conf.effective_mode(), TransferMode::Standalone);
        assert_eq!(conf.endpoints, vec!["transfer-01:9010"]);
    }

    #[test]
    fn mode_is_omitted_from_printed_configuration_when_unset() {
        let text = toml::to_string(&TransferConf::default()).unwrap();
        assert!(!text.contains("mode"));
    }

    #[test]
    fn rejects_whitespace_only_endpoints() {
        let mut conf = TransferConf {
            endpoints: vec![" ".to_string()],
            ..Default::default()
        };

        let err = conf.init().unwrap_err().to_string();
        assert!(
            err.contains("transfer.endpoints must contain host:port values"),
            "unexpected error: {err}"
        );
    }

    #[test]
    fn parses_dedicated_log_configuration() {
        let conf: TransferConf = toml::from_str(
            r#"
                log = { level = "debug", log_dir = "stdout", file_name = "transfer-test.log" }
            "#,
        )
        .unwrap();

        assert_eq!(conf.log.file_name, "transfer-test.log");
    }

    #[test]
    fn parses_client_pending_queue_size() {
        let mut conf: TransferConf = toml::from_str(
            r#"
                client_pending_queue_size = 2048
                client_submit_concurrency = 128
            "#,
        )
        .unwrap();
        conf.init().unwrap();

        assert_eq!(conf.client_pending_queue_size(), 2048);
        assert_eq!(conf.client_submit_concurrency(), 128);
    }

    #[test]
    fn rejects_zero_client_pending_queue_size() {
        let mut conf = TransferConf {
            client_pending_queue_size: 0,
            ..Default::default()
        };

        let err = conf.init().unwrap_err().to_string();
        assert!(err.contains("transfer.client_pending_queue_size must be greater than 0"));
    }

    #[test]
    fn rejects_zero_client_submit_concurrency() {
        let mut conf = TransferConf {
            client_submit_concurrency: 0,
            ..Default::default()
        };

        let err = conf.init().unwrap_err().to_string();
        assert!(err.contains("transfer.client_submit_concurrency must be greater than 0"));
    }

    #[test]
    fn mysql_url_selects_production_safe_defaults() {
        let mut conf: TransferConf = toml::from_str(
            r#"
                mode = "standalone"
                endpoints = ["transfer-01:9010"]
                store_url = "mysql://root:curvine@127.0.0.1:3306/curvine_transfer"
            "#,
        )
        .unwrap();

        conf.init().unwrap();

        assert_eq!(conf.effective_store_type(), TransferStoreType::Mysql);
        assert_eq!(
            conf.store_url,
            "mysql://root:curvine@127.0.0.1:3306/curvine_transfer"
        );
    }

    #[test]
    fn accepts_memory_store_url_and_rejects_unknown_scheme() {
        let mut memory = TransferConf {
            store_url: "memory://".to_string(),
            ..Default::default()
        };
        memory.init().unwrap();
        assert_eq!(memory.effective_store_type(), TransferStoreType::Memory);

        let mut invalid = TransferConf {
            endpoints: vec!["transfer-01:9010".to_string()],
            store_url: "unsupported://transfer".to_string(),
            ..Default::default()
        };
        let err = invalid.init().unwrap_err().to_string();
        assert!(err.contains("transfer.store_url must use"), "{err}");
    }

    #[test]
    fn embedded_rejects_a_persistent_store_url() {
        // The embedded service always runs the in-process memory store; a
        // mysql/postgres URL here would be a silent downgrade to heap storage.
        for store_url in [
            "mysql://root:curvine@127.0.0.1:3306/curvine_transfer",
            "postgres://transfer:secret@db.example:5432/curvine_transfer",
            "sqlite:///tmp/transfer.db",
        ] {
            let mut conf = TransferConf {
                store_url: store_url.to_string(),
                ..Default::default()
            };

            let err = conf.init().unwrap_err().to_string();
            assert!(
                err.contains("embedded transfer cannot use store_url=")
                    && err.contains("transfer.mode=standalone with transfer.endpoints"),
                "unexpected error for {store_url}: {err}"
            );
        }
    }

    #[test]
    fn embedded_defaults_to_a_short_terminal_retention() {
        // The embedded store shares the master heap, so the standalone
        // multi-day retention would grow it without bound.
        let mut conf = TransferConf::default();
        conf.init().unwrap();

        assert!(conf.is_embedded());
        assert_eq!(
            conf.terminal_retention,
            DurationUnit::from_str(TransferConf::DEFAULT_EMBEDDED_TERMINAL_RETENTION)
                .unwrap()
                .as_duration()
        );
        assert_eq!(conf.terminal_retention, Duration::from_secs(600));
    }

    #[test]
    fn standalone_keeps_the_long_terminal_retention_default() {
        let mut conf = TransferConf {
            endpoints: vec!["transfer-01:9010".to_string()],
            ..Default::default()
        };
        conf.init().unwrap();

        assert!(conf.is_standalone());
        assert_eq!(
            conf.terminal_retention,
            DurationUnit::from_str(TransferConf::DEFAULT_TERMINAL_RETENTION)
                .unwrap()
                .as_duration()
        );
    }

    #[test]
    fn explicit_terminal_retention_wins_in_both_modes() {
        let mut embedded: TransferConf =
            toml::from_str(r#"terminal_retention_str = "2h""#).unwrap();
        embedded.init().unwrap();
        assert_eq!(embedded.terminal_retention, Duration::from_secs(2 * 3600));

        let mut standalone: TransferConf = toml::from_str(
            r#"
                endpoints = ["transfer-01:9010"]
                terminal_retention = "30m"
            "#,
        )
        .unwrap();
        standalone.init().unwrap();
        assert_eq!(standalone.terminal_retention, Duration::from_secs(30 * 60));
    }

    #[test]
    fn store_url_is_not_serialized_into_printed_configuration() {
        let conf = TransferConf {
            store_url: "mysql://transfer:secret@db.example:3306/curvine_transfer".to_string(),
            ..Default::default()
        };

        let text = toml::to_string(&conf).unwrap();

        assert!(!text.contains("secret"));
        assert!(!text.contains("store_url"));
    }

    #[test]
    fn global_adaptive_concurrency_is_off_by_default_and_parses_its_limits() {
        let mut conf = TransferConf::default();
        conf.init().unwrap();
        assert!(!conf.global_adaptive_concurrency.enabled);
        assert_eq!(conf.global_adaptive_concurrency.min_bytes, 64 * 1024 * 1024);
        assert_eq!(conf.global_adaptive_concurrency.max_bandwidth, 0);

        let mut conf: TransferConf = toml::from_str(
            r#"
                [global_adaptive_concurrency]
                enabled = true
                inflight_bytes_range = "128MB..2GB"
                max_connections = 500
                max_bandwidth = "400MB/s"
                min_stream_rate = "1MB"
                probe_window = "20s"
                sync_interval = "2s"
                quota_ttl = "10s"
            "#,
        )
        .unwrap();
        conf.init().unwrap();
        let settings = &conf.global_adaptive_concurrency;
        assert!(settings.enabled);
        assert_eq!(settings.min_bytes, 128 * 1024 * 1024);
        assert_eq!(settings.max_bytes, 2 * 1024 * 1024 * 1024);
        assert_eq!(settings.max_connections, 500);
        assert_eq!(settings.max_bandwidth, 400 * 1024 * 1024);
        assert_eq!(settings.min_stream_rate, 1024 * 1024);
        assert_eq!(settings.probe_window, Duration::from_secs(20));
        assert_eq!(settings.sync_interval, Duration::from_secs(2));
        assert_eq!(settings.quota_ttl, Duration::from_secs(10));
    }

    #[test]
    fn global_adaptive_concurrency_rejects_settings_that_cannot_work() {
        for (text, expected) in [
            (r#"inflight_bytes_range = "2GB..1GB""#, "0 < min <= max"),
            (r#"inflight_bytes_range = "1GB""#, "min..max"),
            (r#"max_bandwidth = "fast""#, "max_bandwidth"),
            (r#"max_bandwidth = "0MB/s""#, "leave it empty"),
            (r#"probe_window = "2s""#, "probe_window"),
            (r#"quota_ttl = "1s""#, "quota_ttl"),
            (r#"sync_interval = "10ms""#, "sync_interval"),
        ] {
            let mut conf: TransferConf = toml::from_str(&format!(
                "[global_adaptive_concurrency]\nenabled = true\n{text}"
            ))
            .unwrap();
            let err = conf.init().unwrap_err().to_string();
            assert!(err.contains(expected), "{text}: {err}");
        }
    }

    #[test]
    fn global_adaptive_concurrency_needs_a_single_transfer_service() {
        let mut conf: TransferConf = toml::from_str(
            r#"
                endpoints = ["transfer-01:9010", "transfer-02:9010"]
                [global_adaptive_concurrency]
                enabled = true
            "#,
        )
        .unwrap();
        let err = conf.init().unwrap_err().to_string();
        assert!(err.contains("single transfer service"), "{err}");

        // One standalone endpoint, or the embedded service, is fine.
        for text in [
            "endpoints = [\"transfer-01:9010\"]\n[global_adaptive_concurrency]\nenabled = true",
            "[global_adaptive_concurrency]\nenabled = true",
        ] {
            let mut conf: TransferConf = toml::from_str(text).unwrap();
            conf.init().unwrap();
        }
        // Several endpoints are still allowed while the budget is off.
        let mut conf: TransferConf =
            toml::from_str("endpoints = [\"transfer-01:9010\", \"transfer-02:9010\"]").unwrap();
        conf.init().unwrap();
    }
}
