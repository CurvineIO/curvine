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

use crate::state::{StorageType, TtlAction};
use curvine_common_macros::ClientCliArgs;
use curvine_core_error::{err_box, CommonResult};
use curvine_net::net::InetAddr;
use curvine_rpc::client::ClientConf as RpcConf;
use curvine_runtime::common::{ByteUnit, DurationUnit, Utils};
use serde::{Deserialize, Serialize};
use std::time::Duration;

#[derive(Debug, Clone, Serialize, Deserialize, ClientCliArgs)]
#[client_cli(prefix = "client", strip_suffix = "_str", opt_in)]
#[serde(default)]
pub struct ClientConf {
    #[client_cli(skip)]
    pub grpc: curvine_rpc::grpc::GrpcConfig,
    // List of master addresses
    #[client_cli(skip)]
    pub master_addrs: Vec<InetAddr>,

    // The hostname of the machine where the customer service is located.
    // In some cases, this value needs to be set to identify that the client and worker are on the same machine.
    #[client_cli]
    pub hostname: String,

    #[client_cli]
    pub io_threads: usize,
    #[client_cli]
    pub worker_threads: usize,

    #[client_cli]
    pub replicas: i32,
    #[serde(skip)]
    pub block_size: i64,
    #[serde(alias = "block_size")]
    #[client_cli]
    pub block_size_str: String,

    #[serde(skip)]
    pub write_chunk_size: usize,
    #[serde(alias = "write_chunk_size")]
    #[client_cli]
    pub write_chunk_size_str: String,
    #[client_cli]
    pub write_chunk_num: usize,
    /// Maximum ready chunks per remote write RPC when short_circuit is disabled (1–4).
    /// A batch must fit one block, one replica writer and at most 4 MiB.
    #[client_cli]
    pub write_batch_chunks: usize,

    #[serde(skip)]
    pub read_chunk_size: usize,
    #[serde(alias = "read_chunk_size")]
    #[client_cli]
    pub read_chunk_size_str: String,
    #[client_cli]
    pub read_chunk_num: usize,
    // Chunk requests kept in flight per remote block read. The worker answers
    // a connection's requests in order, so a depth above 1 overlaps each
    // chunk's transfer with the next request instead of idling a round trip
    // per chunk. Default is 1 (one request at a time).
    #[client_cli]
    pub read_pipeline_depth: usize,

    // These 2 parameters are used to improve the speed of reading a single file.
    // Read the parallelism of a file, default is 1
    #[client_cli]
    pub read_parallel: i64,
    // The file is divided into blocks of different sizes according to this size, and read non-duplicate blocks at parallel task intervals.
    // Assume read_parallel = 2, file blocks 0,1,2,3
    // Parallel task 1 reads 0 and 2; Parallel task 2 reads 1 and 3
    // Default is 0, the value is read_chunk_size * read_chunk_num
    #[serde(skip)]
    pub read_slice_size: i64,
    #[serde(alias = "read_slice_size")]
    #[client_cli]
    pub read_slice_size_str: String,

    // Total bytes the buffered writers of this client may queue before new
    // writes wait. Bounds queued write memory across files; "0" disables the
    // budget, which leaves only the per-file chunk count as a bound. FUSE
    // request queues are not charged here: the kernel's max_background window
    // already bounds them.
    #[serde(skip)]
    pub write_buffer_size: usize,
    #[serde(alias = "write_buffer_size")]
    #[client_cli]
    pub write_buffer_size_str: String,

    // Write bandwidth limit in Mbps, shared by every block writer of this
    // client. Counts the bytes handed to the writers once, not per replica.
    // 0 (the default) disables the limit.
    #[client_cli]
    pub write_limit: u64,

    // Maximum number of open block handles (readers and writers).
    // When the limit is reached, FIFO eviction will close the oldest (first opened) handle.
    // This limits memory usage and connection count in random read/write scenarios.
    #[client_cli]
    pub max_cache_block_handles: usize,

    #[client_cli]
    pub short_circuit: bool,

    /// Opt in to metadata reads on eligible follower masters. This remains
    /// disabled until the client routing layer is enabled independently.
    #[serde(alias = "follower_reads")]
    #[client_cli]
    pub follower_reads_enabled: bool,

    /// Route same-session reads for a recently mutated path through the
    /// leader for this many milliseconds before allowing follower reads.
    #[client_cli]
    pub follower_write_sticky_ms: u64,
    // Ask the master to allocate the first block in CreateFile/OpenFile, so a
    // small file needs one RPC fewer. Masters without support ignore it.
    #[client_cli]
    pub alloc_first_block_on_create: bool,

    // Delete permanently instead of moving the entry into the master's
    // recycle bin. Default false: deletes follow `master.trash_enabled` and any
    // entry moved there stays restorable until `master.trash_retention`
    // elapses. Applied by the unified client used by FUSE and the SDKs;
    // low-level `CurvineFileSystem`/`FsClient` deletes and the CLI `rm`
    // command are flag-driven (`--skip-trash`) and ignore this value.
    // Async and large recursive deletes may still stage internally under
    // /.Trash/.pending or /.Trash/.purging before the purge completes.
    #[client_cli]
    pub skip_trash: bool,

    #[serde(skip)]
    pub storage_type: StorageType,
    #[serde(alias = "storage_type")]
    #[client_cli]
    pub storage_type_str: String,

    #[serde(skip)]
    pub ttl_ms: i64,
    #[serde(alias = "ttl_ms")]
    #[client_cli]
    pub ttl_ms_str: String,

    #[serde(skip)]
    pub ttl_action: TtlAction,
    #[serde(alias = "ttl_action")]
    #[client_cli]
    pub ttl_action_str: String,

    /// Whether to enable automatic caching function
    /// When enabled, when the client reads files from external file systems (such as S3, OSS, etc.),
    /// will automatically submit a load request to the master and cache the file into curvine
    #[client_cli]
    pub auto_cache_enabled: bool,

    /// Default TTL for automatic cache (living time)
    /// Format: Number + units, such as "10d" (10 days), "24h" (24 hours)
    /// Or pure number (seconds), such as "86400" (1 day)
    #[client_cli]
    pub auto_cache_ttl: String,

    /// Default cache TTL
    /// Same as auto_cache_ttl, but as Option<String> type, it is convenient to use in the API
    #[client_cli(skip)]
    pub default_cache_ttl: Option<String>,

    // Set up the customer service retry policy
    #[client_cli]
    pub conn_retry_max_duration_ms: u64,
    #[client_cli]
    pub conn_retry_min_sleep_ms: u64,
    #[client_cli]
    pub conn_retry_max_sleep_ms: u64,

    // rpc requests retry policy.
    #[client_cli]
    pub rpc_retry_max_duration_ms: u64,
    #[client_cli]
    pub rpc_retry_min_sleep_ms: u64,
    #[client_cli]
    pub rpc_retry_max_sleep_ms: u64,

    // Whether to close the idle rpc connection.
    #[client_cli]
    pub rpc_close_idle: bool,

    //Configuration of timeout for a request.
    #[client_cli]
    pub conn_timeout_ms: u64,
    #[client_cli]
    pub rpc_timeout_ms: u64,
    #[client_cli]
    pub data_timeout_ms: u64,
    pub pipeline_timeout_ms: u64,

    // Pool size 3 reaches the highest QPS. Pool size 1 keeps one connection per master
    // and supports the most clients, so the default is 1.
    #[client_cli]
    pub master_conn_pool_size: usize,

    // Whether to enable pre-reading
    #[client_cli]
    pub enable_read_ahead: bool,
    // When read_ahead_len_str is 0 or negative, this is derived as
    // min(read_chunk_size * read_chunk_num, MAX_READ_AHEAD). A positive explicit
    // value is preserved here and rejected above MAX_READ_AHEAD by ReadHandler::open.
    #[serde(skip)]
    pub read_ahead_len: i64,
    #[serde(alias = "read_ahead_len")]
    #[client_cli]
    pub read_ahead_len_str: String,
    #[serde(skip)]
    pub drop_cache_len: i64,
    #[serde(alias = "drop_cache_len")]
    #[client_cli]
    pub drop_cache_len_str: String,

    // How long a worker whose circuit breaker tripped stays excluded from block
    // allocation, in milliseconds. After it elapses the worker is half-open: it
    // can be allocated again as a probe, and any counted failure re-opens it.
    #[serde(alias = "failed_worker_ttl")]
    #[client_cli]
    pub failed_worker_ttl_ms: u64,

    // Consecutive transient worker errors (timeouts, resets, unclassified
    // errors) that trip the worker circuit breaker. Hard errors such as
    // connection refused or disk full trip it immediately. 0 is treated as 1.
    #[client_cli]
    pub failed_worker_transient_threshold: usize,

    // Transient errors further apart than this window, in milliseconds, do not
    // add up toward `failed_worker_transient_threshold`. 0 disables the decay.
    #[client_cli]
    pub failed_worker_failure_window_ms: u64,

    // How many times a writer asks the master for replacement workers when a
    // replica of a freshly allocated, still empty block fails to open. The
    // writer degrades to the surviving replicas once the attempts run out.
    // 0 disables replacement (degrade at once).
    #[client_cli]
    pub write_replace_worker_attempts: u32,

    // Whether to enable the unified file system
    #[client_cli]
    pub enable_unified_fs: bool,
    // If the cache hits, read data from Curvine.
    // If the cache misses, determine whether to allow Curvine to directly read data from the unified file system (UFS).
    #[client_cli]
    pub enable_rust_read_ufs: bool,

    // Whether to enable client-side audit logging for UnifiedFileSystem operations.
    // The log target is "audit" and records: cmd, ok, src, dst, usedUs.
    #[client_cli]
    pub audit_logging_enabled: bool,

    // Mount information update interval, in milliseconds. Defaults to 60s.
    // Mount add/update/remove becomes visible to clients within this interval,
    // and cached UFS instances (including their resolved credentials) are
    // retained for the same duration, so raising it reduces UFS rebuild churn
    // at the cost of slower mount visibility.
    #[serde(alias = "mount_update_ttl")]
    #[client_cli]
    pub mount_update_ttl_ms: u64,

    // File creation umask in octal notation (e.g. 022 or 0o22).
    #[client_cli(octal)]
    pub umask: u32,

    // Cleanup task interval, in milliseconds.
    #[serde(alias = "clean_task_interval")]
    #[client_cli]
    pub clean_task_interval_ms: u64,

    // Client session lease heartbeat interval, in milliseconds.
    //
    // Every client sends a `ClientHeartbeat` on this cadence so the master can
    // tell a live client from a crashed one and reclaim what it owns (file locks,
    // writer markers). Keep `master.client_session_timeout` at about 5x this
    // value; the master enforces its own window and warns on a mismatch.
    //
    // 0 disables the heartbeat: this client then keeps the legacy
    // `lock_expire_time` behaviour for its locks and nothing it owns is reclaimed
    // when it crashes.
    #[serde(alias = "heartbeat_interval")]
    #[client_cli]
    pub heartbeat_interval_ms: u64,

    #[client_cli(skip)]
    pub metadata_operation_buckets: Vec<f64>,

    // Minimum interval for checking if ufs sync task is complete / checking if curvine file data has updates, in milliseconds
    #[serde(alias = "sync_check_interval_min")]
    #[client_cli]
    pub sync_check_interval_min_ms: u64,

    // Maximum interval for checking if ufs sync task is complete / checking if curvine file data has updates, in milliseconds
    #[serde(alias = "sync_check_interval_max")]
    #[client_cli]
    pub sync_check_interval_max_ms: u64,

    // Maximum timeout for waiting for sync job to complete, in milliseconds
    #[serde(alias = "max_sync_wait_timeout")]
    #[client_cli]
    pub max_sync_wait_timeout_ms: u64,

    // Number of sync_check_interval cycles before logging
    #[client_cli]
    pub sync_check_log_tick: u32,

    #[client_cli]
    pub enable_block_conn_pool: bool,
    #[client_cli]
    pub block_conn_idle_size: usize,

    // Block connection idle time, in milliseconds.
    #[serde(alias = "block_conn_idle_time")]
    #[client_cli]
    pub block_conn_idle_time_ms: u64,

    #[serde(skip)]
    pub small_file_size: i64,
    #[serde(alias = "small_file_size")]
    #[client_cli]
    pub small_file_size_str: String,

    // Smart prefetch configuration
    // Whether to enable smart prefetch, default is true
    #[client_cli]
    pub enable_smart_prefetch: bool,

    #[serde(skip)]
    pub large_file_size: i64,
    #[serde(alias = "large_file_size")]
    #[client_cli]
    pub large_file_size_str: String,

    #[client_cli]
    pub max_read_parallel: i64,

    // Sequential read check threshold
    #[client_cli]
    pub sequential_read_threshold: u64,

    // Forward-seek absorption window size (bytes). When a forward seek lands within
    // this distance of the prefetch buffer, the read is served from the buffer
    // instead of discarding it. Default is 0 (disabled).
    // Preconditions: absorption requires enable_smart_prefetch = true AND
    // read_chunk_num > 1 (buffered lanes); with either missing the window is
    // silently ignored and no seek is ever absorbed.
    // Side effect: any non-zero window also changes Random-mode seeks to
    // reposition only the base reader (lanes are drained once on the
    // sequential->random flip and left idle until the pattern flips back),
    // instead of repositioning every lane on every seek.
    #[serde(skip)]
    pub seek_absorb_window: i64,
    #[serde(alias = "seek_absorb_window")]
    #[client_cli]
    pub seek_absorb_window_str: String,
}

impl ClientConf {
    pub const LONG_READ_THRESHOLD_LEN: i64 = 256 * 1024;

    /// Upper bound on worker-side OS readahead (`ReadHandler::MAX_READ_AHEAD`).
    pub const MAX_READ_AHEAD: i64 = 16 * 1024 * 1024;

    pub const DEFAULT_FILE_SYSTEM_UMASK: u32 = 0o22;

    pub const DEFAULT_FILE_SYSTEM_MODE: u32 = 0o777;

    pub const DEFAULT_CLEAN_TASK_INTERVAL_MS: u64 = 60 * 1000;

    pub const DEFAULT_FAILED_WORKER_TRANSIENT_THRESHOLD: usize = 3;

    pub const DEFAULT_FAILED_WORKER_FAILURE_WINDOW_MS: u64 = 60 * 1000;

    /// Default client session heartbeat cadence: `master.client_session_timeout`
    /// defaults to 60s, i.e. 5 missed heartbeats before a session expires.
    pub const DEFAULT_HEARTBEAT_INTERVAL_MS: u64 = 12 * 1000;

    /// Lowest accepted heartbeat cadence; 0 means "disabled" rather than "as fast
    /// as possible".
    pub const MIN_HEARTBEAT_INTERVAL_MS: u64 = 100;

    /// 5 minutes: the data path uses one fixed deadline everywhere (worker data
    /// RPC and client buffer handshake), so the value must be large enough for
    /// the slowest legitimate one. A handshake may first have to drain queued
    /// writes, and a read may retry the next replica before it answers; 2
    /// minutes turned those into spurious "not responding" errors.
    pub const DEFAULT_DATA_TIMEOUT_MS: u64 = 300 * 1000;

    pub const DEFAULT_READ_PARALLEL: i64 = 1;

    pub const DEFAULT_MAX_READ_PARALLEL: i64 = 8;

    /// The one fixed deadline of the data path: every worker read/write RPC and
    /// every client buffer handshake uses it, so a timeout always means the same
    /// thing regardless of where it fired. The connection layer keeps its own
    /// fixed receive window (`rpc_timeout_ms`); neither value is derived from a
    /// single round-trip estimate, so a slow commit cannot shorten a read's
    /// budget or vice versa.
    ///
    /// Falls back to the built-in default when the field is 0, so an
    /// uninitialised conf never yields `Duration::ZERO` and makes every
    /// `timeout(..)` fire immediately.
    pub fn data_timeout(&self) -> Duration {
        let millis = if self.data_timeout_ms > 0 {
            self.data_timeout_ms
        } else {
            Self::DEFAULT_DATA_TIMEOUT_MS
        };
        Duration::from_millis(millis)
    }

    /// Configured queued-write budget in bytes, `0` when disabled.
    pub fn write_buffer_bytes(&self) -> usize {
        self.write_buffer_size
    }

    /// Configured write limit in bytes per second, `0` when unlimited.
    pub fn write_limit_bytes_per_sec(&self) -> u64 {
        // `write_limit` is Mbps, so bytes/s = Mbps * 1_000_000 / 8.
        self.write_limit.saturating_mul(1_000_000) / 8
    }

    pub fn init(&mut self) -> CommonResult<()> {
        self.hostname = self.hostname.trim().to_string();
        for addr in &mut self.master_addrs {
            addr.hostname = addr.hostname.trim().to_string();
        }

        if self.follower_reads_enabled && self.follower_write_sticky_ms == 0 {
            return err_box!(
                "client.follower_write_sticky_ms must be greater than zero when follower reads are enabled"
            );
        }

        if self.read_parallel <= 0 {
            self.read_parallel = Self::DEFAULT_READ_PARALLEL;
        }
        if self.max_read_parallel <= 0 {
            self.max_read_parallel = Self::DEFAULT_MAX_READ_PARALLEL;
        }

        self.block_size = ByteUnit::from_str(&self.block_size_str)?.as_byte() as i64;

        self.write_chunk_size = ByteUnit::from_str(&self.write_chunk_size_str)?.as_byte() as usize;
        self.write_buffer_size =
            ByteUnit::from_str(&self.write_buffer_size_str)?.as_byte() as usize;
        self.read_chunk_size = ByteUnit::from_str(&self.read_chunk_size_str)?.as_byte() as usize;

        // Handle read_slice
        let read_slice_size = ByteUnit::from_str(&self.read_slice_size_str)?.as_byte() as i64;
        self.read_slice_size = if read_slice_size <= 0 {
            (self.read_chunk_num * self.read_chunk_size) as i64
        } else {
            read_slice_size
        };

        // Process pre-reading
        self.drop_cache_len = ByteUnit::from_str(&self.drop_cache_len_str)?.as_byte() as i64;
        let read_ahead_len = ByteUnit::from_str(&self.read_ahead_len_str)?.as_byte() as i64;
        self.read_ahead_len = if read_ahead_len <= 0 {
            self.read_chunk_num
                .saturating_mul(self.read_chunk_size)
                .min(Self::MAX_READ_AHEAD as usize) as i64
        } else {
            read_ahead_len
        };
        if self.read_chunk_num <= 1 || self.read_ahead_len < Self::LONG_READ_THRESHOLD_LEN {
            self.enable_read_ahead = false
        }

        self.seek_absorb_window =
            ByteUnit::from_str(&self.seek_absorb_window_str)?.as_byte() as i64;

        self.small_file_size = ByteUnit::from_str(&self.small_file_size_str)?.as_byte() as i64;

        self.ttl_ms = DurationUnit::from_str(&self.ttl_ms_str)?.as_millis() as i64;
        self.ttl_action = TtlAction::try_from(self.ttl_action_str.as_str())?;
        self.storage_type = StorageType::try_from(self.storage_type_str.as_str())?;

        // Process smart prefetch configuration
        self.large_file_size = ByteUnit::from_str(&self.large_file_size_str)?.as_byte() as i64;

        // Keep 0 as the explicit "disabled" value instead of clamping it, but
        // refuse a cadence that can only hammer the master.
        if self.heartbeat_interval_ms > 0
            && self.heartbeat_interval_ms < Self::MIN_HEARTBEAT_INTERVAL_MS
        {
            return err_box!(
                "client.heartbeat_interval_ms must be 0 (disabled) or at least {}, got {}",
                Self::MIN_HEARTBEAT_INTERVAL_MS,
                self.heartbeat_interval_ms
            );
        }

        Ok(())
    }

    pub fn client_rpc_conf(&self) -> RpcConf {
        let conf = self;
        RpcConf {
            grpc: self.grpc.clone(),
            io_threads: conf.io_threads,
            worker_threads: conf.worker_threads,

            conn_retry_max_duration_ms: conf.conn_retry_max_duration_ms,
            conn_retry_min_sleep_ms: conf.conn_retry_min_sleep_ms,
            conn_retry_max_sleep_ms: conf.conn_retry_max_sleep_ms,

            io_retry_max_duration_ms: conf.rpc_retry_max_duration_ms,
            io_retry_min_sleep_ms: conf.rpc_retry_min_sleep_ms,
            io_retry_max_sleep_ms: conf.rpc_retry_max_sleep_ms,

            close_idle: conf.rpc_close_idle,

            conn_timeout_ms: conf.conn_timeout_ms,
            rpc_timeout_ms: conf.rpc_timeout_ms,
            data_timeout_ms: conf.data_timeout_ms,

            conn_size: conf.master_conn_pool_size,

            buffer_size: self.read_chunk_size.max(self.write_chunk_size),
            ..Default::default()
        }
    }

    pub fn get_mode(&self) -> u32 {
        Self::DEFAULT_FILE_SYSTEM_MODE & !self.umask
    }
}

impl Default for ClientConf {
    fn default() -> Self {
        let mut conf = Self {
            grpc: Default::default(),
            master_addrs: vec![],
            hostname: crate::DEFAULT_HOSTNAME.to_string(),
            io_threads: 16,
            worker_threads: Utils::worker_threads(16),

            replicas: 1,
            block_size: 0,
            block_size_str: "128MB".to_owned(),

            write_chunk_size: 0,
            write_chunk_size_str: "128KB".to_owned(),
            write_chunk_num: 8,
            write_batch_chunks: 1,

            read_chunk_size: 0,
            read_chunk_size_str: "128KB".to_owned(),
            read_chunk_num: 8,
            read_pipeline_depth: 1,
            read_parallel: Self::DEFAULT_READ_PARALLEL,
            read_slice_size: 0,
            read_slice_size_str: "0".to_owned(),
            write_buffer_size: 0,
            write_buffer_size_str: "256MB".to_owned(),
            write_limit: 0,
            max_cache_block_handles: 10,

            short_circuit: true,
            follower_reads_enabled: false,
            follower_write_sticky_ms: 5_000,
            alloc_first_block_on_create: true,
            skip_trash: false,

            storage_type: StorageType::Disk,
            storage_type_str: "disk".to_string(),
            ttl_ms: 0,
            ttl_ms_str: "0".to_string(),
            ttl_action: TtlAction::None,
            ttl_action_str: "none".to_string(),

            auto_cache_enabled: false,
            auto_cache_ttl: "7d".to_string(),
            default_cache_ttl: Some("7d".to_string()),

            conn_retry_max_duration_ms: 60 * 1000,
            conn_retry_min_sleep_ms: 100,
            conn_retry_max_sleep_ms: 2 * 1000,

            // Foreground metadata RPCs (stat, list, create, ...) block a FUSE
            // request, so the retry budget is also their response deadline.
            // 60s is long enough for a raft failover and short enough that a
            // client does not wait two minutes on a dead control plane.
            // `ClusterConnector::rpc` honours this as a hard deadline.
            rpc_retry_max_duration_ms: 60 * 1000,
            rpc_retry_min_sleep_ms: 100,
            rpc_retry_max_sleep_ms: 3 * 1000,

            rpc_close_idle: true,
            conn_timeout_ms: 30 * 1000,
            rpc_timeout_ms: 120 * 1000,
            data_timeout_ms: Self::DEFAULT_DATA_TIMEOUT_MS,
            pipeline_timeout_ms: 120 * 1000,
            master_conn_pool_size: 1,

            enable_read_ahead: true,
            read_ahead_len: 0,
            read_ahead_len_str: "0".to_string(),
            drop_cache_len: 0,
            drop_cache_len_str: "1MB".to_string(),

            failed_worker_ttl_ms: 10 * 60 * 1000,
            failed_worker_transient_threshold: Self::DEFAULT_FAILED_WORKER_TRANSIENT_THRESHOLD,
            failed_worker_failure_window_ms: Self::DEFAULT_FAILED_WORKER_FAILURE_WINDOW_MS,
            write_replace_worker_attempts: 2,

            enable_unified_fs: true,
            enable_rust_read_ufs: true,

            audit_logging_enabled: true,

            mount_update_ttl_ms: 60 * 1000,

            umask: Self::DEFAULT_FILE_SYSTEM_UMASK,

            clean_task_interval_ms: Self::DEFAULT_CLEAN_TASK_INTERVAL_MS,

            heartbeat_interval_ms: Self::DEFAULT_HEARTBEAT_INTERVAL_MS,

            metadata_operation_buckets: vec![
                10.0, 50.0, 100.0, 500.0, 1000.0, 5000.0, 10000.0, 50000.0, 100000.0,
            ],

            sync_check_interval_min_ms: 100,

            sync_check_interval_max_ms: 1000,

            max_sync_wait_timeout_ms: 5 * 60 * 1000,

            sync_check_log_tick: 3,

            enable_block_conn_pool: true,
            block_conn_idle_size: 128,

            small_file_size: 0,
            small_file_size_str: "4MB".to_string(),

            block_conn_idle_time_ms: 60 * 1000,

            enable_smart_prefetch: true,
            large_file_size: 0,
            large_file_size_str: "10GB".to_string(),
            max_read_parallel: Self::DEFAULT_MAX_READ_PARALLEL,
            sequential_read_threshold: 7,
            seek_absorb_window: 0,
            seek_absorb_window_str: "0".to_string(),
        };

        conf.init().unwrap();
        conf
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn heartbeat_interval_defaults_to_five_missed_beats_per_minute() {
        let conf = ClientConf::default();
        assert_eq!(conf.heartbeat_interval_ms, 12_000);
        // Five heartbeats must fit in the default master window (60s), otherwise
        // every default client would flap between alive and expired.
        assert_eq!(conf.heartbeat_interval_ms * 5, 60_000);
    }

    #[test]
    fn heartbeat_interval_zero_disables_the_lease() {
        let conf = ClientConf {
            heartbeat_interval_ms: 0,
            ..Default::default()
        };
        conf.clone().init().unwrap();
        assert_eq!(
            conf.heartbeat_interval_ms, 0,
            "0 must stay 0 (disabled), never be clamped into a live heartbeat"
        );
    }

    #[test]
    fn heartbeat_interval_rejects_a_hot_loop() {
        let mut conf = ClientConf {
            heartbeat_interval_ms: 1,
            ..Default::default()
        };

        let error = conf
            .init()
            .expect_err("a sub-100ms cadence can only hammer the master");
        assert!(error.to_string().contains("heartbeat_interval_ms"));
    }

    #[test]
    fn foreground_rpc_budget_defaults_to_one_minute() {
        // The retry budget is also the response deadline of a foreground
        // metadata RPC (#1815), so keep it at 60s unless a deployment opts out.
        let conf = ClientConf::default();
        assert_eq!(conf.rpc_retry_max_duration_ms, 60 * 1000);
    }

    #[test]
    fn test_seek_absorb_window_default_off() {
        let conf = ClientConf::default();
        assert_eq!(conf.seek_absorb_window, 0);
    }

    #[test]
    fn deletes_honour_the_trash_by_default() {
        assert!(!ClientConf::default().skip_trash);
    }

    #[test]
    fn skip_trash_can_be_enabled_from_config() {
        let conf: ClientConf = toml::from_str("skip_trash = true").unwrap();
        assert!(conf.skip_trash);
    }

    #[test]
    fn follower_reads_are_disabled_by_default() {
        let conf = ClientConf::default();
        assert!(!conf.follower_reads_enabled);
        assert_eq!(conf.follower_write_sticky_ms, 5_000);
    }

    #[test]
    fn follower_reads_toml_alias_and_sticky_window_are_supported() {
        let mut conf: ClientConf =
            toml::from_str("follower_reads = true\nfollower_write_sticky_ms = 1250").unwrap();
        conf.init().unwrap();

        assert!(conf.follower_reads_enabled);
        assert_eq!(conf.follower_write_sticky_ms, 1_250);
    }

    #[test]
    fn follower_reads_require_a_positive_sticky_window() {
        let mut conf = ClientConf {
            follower_reads_enabled: true,
            follower_write_sticky_ms: 0,
            ..Default::default()
        };
        let error = conf.init().unwrap_err().to_string();
        assert!(error.contains("follower_write_sticky_ms must be greater than zero"));

        let mut disabled = ClientConf {
            follower_reads_enabled: false,
            follower_write_sticky_ms: 0,
            ..Default::default()
        };
        disabled.init().unwrap();
    }

    #[test]
    fn test_seek_absorb_window_parse() {
        let mut conf = ClientConf {
            seek_absorb_window_str: "4MB".to_string(),
            ..Default::default()
        };
        conf.init().unwrap();
        assert_eq!(conf.seek_absorb_window, 4 * 1024 * 1024);
    }

    #[test]
    fn data_timeout_accessor_matches_the_configured_budget() {
        let conf = ClientConf::default();
        assert_eq!(
            conf.data_timeout(),
            Duration::from_millis(conf.data_timeout_ms)
        );

        // A struct literal can leave the field at 0 and never reach init();
        // the accessor must then derive instead of yielding Duration::ZERO.
        let conf = ClientConf {
            data_timeout_ms: 0,
            ..Default::default()
        };
        assert_eq!(
            conf.data_timeout(),
            Duration::from_millis(ClientConf::DEFAULT_DATA_TIMEOUT_MS)
        );
    }

    #[test]
    fn derived_read_ahead_len_is_clamped_to_max_read_ahead() {
        let mut conf = ClientConf {
            read_chunk_size_str: "4MB".to_string(),
            read_chunk_num: 8,
            ..Default::default()
        };
        conf.init().unwrap();
        assert_eq!(conf.read_ahead_len, ClientConf::MAX_READ_AHEAD);
        assert!(conf.enable_read_ahead);
    }

    #[test]
    fn derived_read_ahead_len_keeps_smaller_values_and_explicit_overrides() {
        let mut default_conf = ClientConf::default();
        default_conf.init().unwrap();
        assert_eq!(default_conf.read_ahead_len, 1024 * 1024);

        let mut explicit_conf = ClientConf {
            read_ahead_len_str: "32MB".to_string(),
            ..Default::default()
        };
        explicit_conf.init().unwrap();
        assert_eq!(explicit_conf.read_ahead_len, 32 * 1024 * 1024);
    }
}
