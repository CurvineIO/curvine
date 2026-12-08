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

use crate::FsResult;
use curvine_core_error::err_box;
use curvine_runtime::common::{ByteUnit, DurationUnit};
use serde::{Deserialize, Serialize};
use std::time::Duration;

/// Transfer task configuration (`[job]`).
///
/// The legacy master load-job engine is gone; the transfer service owns load
/// and export jobs end to end. What remains here is the worker-side task
/// budget plus the per-object read tuning the transfer planner pushes into the
/// mount properties of every task (see [`LoadTransferDefaults`]).
///
/// Per-class caps below bound one resource class independently of the global
/// `worker_max_concurrent_tasks` / `worker_max_queued_tasks` budget.
///
/// Optional caps for one resource class. Admission includes running and queued tasks.
#[derive(Debug, Clone, Copy, Default, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct WorkerTaskClassLimit {
    pub max_concurrent_tasks: Option<usize>,
    pub max_queued_tasks: Option<usize>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct WorkerTaskClassLimits {
    pub network: WorkerTaskClassLimit,
    pub remote: WorkerTaskClassLimit,
    pub disk_io: WorkerTaskClassLimit,
    pub cpu: WorkerTaskClassLimit,
}

/// `[job.adaptive_concurrency]` — admit transfer tasks by a probed in-flight
/// byte budget.
///
/// Off by default. When enabled the worker starts at the low end of
/// `inflight_bytes_range`, grows while goodput improves, and keeps probing
/// down/up in steady state. The budget is never a fixed number;
/// `worker_max_concurrent_tasks` still caps the task count.
///
/// Each task reserves `min(task_pipeline_bytes, current_target)`, so a task
/// larger than the target is still admitted when the gate is empty; the next
/// admission waits for it to finish. Resident memory can therefore exceed
/// the target by at most one admitted task's pipeline, not by an unbounded
/// amount. `worker_max_concurrent_tasks` remains the hard task-count cap.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct AdaptiveConcurrencyConf {
    pub enabled: bool,
    #[serde(rename = "inflight_bytes_range")]
    pub inflight_bytes_range_str: String,
    #[serde(rename = "probe_window")]
    pub probe_window_str: String,
    #[serde(skip)]
    pub min_bytes: i64,
    #[serde(skip)]
    pub max_bytes: i64,
    #[serde(skip)]
    pub window: Duration,
}

impl AdaptiveConcurrencyConf {
    pub const DEFAULT_RANGE: &'static str = "16MB..8GB";
    pub const DEFAULT_PROBE_WINDOW: &'static str = "2s";

    fn init(&mut self) -> FsResult<()> {
        let (min_bytes, max_bytes) = parse_byte_range(&self.inflight_bytes_range_str)?;
        self.min_bytes = min_bytes;
        self.max_bytes = max_bytes;
        self.window = DurationUnit::from_str(&self.probe_window_str)?.as_duration();
        if self.enabled && self.window.is_zero() {
            return err_box!("job.adaptive_concurrency.probe_window must be > 0");
        }
        Ok(())
    }
}

impl Default for AdaptiveConcurrencyConf {
    fn default() -> Self {
        Self {
            enabled: false,
            inflight_bytes_range_str: Self::DEFAULT_RANGE.to_string(),
            probe_window_str: Self::DEFAULT_PROBE_WINDOW.to_string(),
            min_bytes: 0,
            max_bytes: 0,
            window: Duration::default(),
        }
    }
}

/// Worker task budget, load/export tuning, and adaptive in-flight bytes (`[job]`).
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct JobConf {
    // Maximum execution time allowed for a task.
    #[serde(skip)]
    pub task_timeout: Duration,
    #[serde(alias = "task_timeout")]
    pub task_timeout_str: String,

    // Task progress reporting interval
    #[serde(skip)]
    pub task_report_interval: Duration,
    #[serde(alias = "task_report_interval")]
    pub task_report_interval_str: String,

    // Maximum concurrency allowed by worker
    pub worker_max_concurrent_tasks: usize,

    // Maximum bytes a worker may place directly in a task result report.
    // Larger results must be stored externally and reported by reference.
    pub worker_max_inline_result_bytes: usize,

    // Maximum tasks a worker holds at once: the ones waiting for a concurrency
    // permit plus the ones running. Beyond this the worker rejects new tasks
    // with a retryable "queue full" response, which paces the transfer
    // scheduler's dispatch instead of letting a huge job accumulate millions of
    // queued tasks in the worker's memory. 0 derives the limit from
    // `worker_max_concurrent_tasks` (`2 x`), which keeps one extra wave of work
    // queued.
    pub worker_max_queued_tasks: usize,

    /// Optional per-class caps, enforced in addition to the worker-wide limits.
    pub worker_task_class_limits: WorkerTaskClassLimits,

    // Per-object parallel read streams used by load/export tasks. One stream is
    // a sequential reader; each stream keeps `ufs_read_concurrent` range
    // requests in flight. Mounts may override it with the
    // `load_task.parallel_streams` property.
    pub load_parallel_streams: usize,

    // Minimum source bytes per stream: an object is split into
    // `len / load_min_bytes_per_stream` streams, capped by
    // `load_parallel_streams`. The opendal default of 256 MiB leaves every
    // sub-quarter-GiB object on a single stream, which caps throughput at the
    // per-stream rate (~2 MB/s towards a distant object store). Mounts may
    // override it with the `load_task.min_bytes_per_stream` property.
    #[serde(skip)]
    pub load_min_bytes_per_stream: i64,
    #[serde(alias = "load_min_bytes_per_stream")]
    pub load_min_bytes_per_stream_str: String,

    // Range size (bytes) of one UFS read request, and how many range requests a
    // stream keeps in flight. Mounts may override them with the
    // `opendal.read_chunk_size` / `opendal.read_concurrent` properties.
    //
    // These multiply: one object holds about
    // `load_parallel_streams * ufs_read_concurrent * ufs_read_chunk_size` bytes
    // of in-flight read buffers (16 * 4 * 4 MiB = 256 MiB with the defaults), and a
    // worker holds `worker_max_concurrent_tasks` of them (25.6 GiB at 100). Size
    // `[worker] transfer_blocking_threads` and the worker memory limit for that
    // product before raising them; the failure mode of overshooting is a worker
    // OOM, not a slow load. (The 58 TB VAE run used 4 MiB * 8 * 8 streams.)
    pub ufs_read_chunk_size: usize,
    pub ufs_read_concurrent: usize,

    // Probed in-flight byte budget for transfer task admission. Disabled by
    // default; `worker_max_concurrent_tasks` remains the count ceiling.
    pub adaptive_concurrency: AdaptiveConcurrencyConf,
}

impl JobConf {
    /// One task's execution budget. Object-store reads can stall for hours on
    /// a slow link or a connection reset, and cancelling the task at 1h throws
    /// away the bytes already transferred and re-reads them.
    pub const DEFAULT_TASK_TIMEOUT: &'static str = "7d";
    pub const DEFAULT_TASK_REPORT_INTERVAL: &'static str = "10s";
    pub const DEFAULT_WORKER_MAX_CONCURRENT_TASKS: usize = 100;
    pub const MAX_INLINE_RESULT_BYTES: usize = 64 * 1024;
    pub const DEFAULT_WORKER_MAX_INLINE_RESULT_BYTES: usize = Self::MAX_INLINE_RESULT_BYTES;
    /// `0` means "derive it from `worker_max_concurrent_tasks`".
    pub const DEFAULT_WORKER_MAX_QUEUED_TASKS: usize = 0;
    pub const DEFAULT_LOAD_PARALLEL_STREAMS: usize = 16;
    pub const DEFAULT_LOAD_MIN_BYTES_PER_STREAM: &'static str = "32MB";
    /// Parsed form of [`Self::DEFAULT_LOAD_MIN_BYTES_PER_STREAM`]; the worker
    /// falls back to it when a task arrives without the mount property.
    pub const DEFAULT_LOAD_MIN_BYTES_PER_STREAM_BYTES: i64 = 32 * 1024 * 1024;
    pub const DEFAULT_UFS_READ_CHUNK_SIZE: usize = 4 * 1024 * 1024;
    pub const DEFAULT_UFS_READ_CONCURRENT: usize = 4;

    pub fn init(&mut self) -> FsResult<()> {
        self.task_timeout = DurationUnit::from_str(&self.task_timeout_str)?.as_duration();
        self.task_report_interval =
            DurationUnit::from_str(&self.task_report_interval_str)?.as_duration();
        self.load_min_bytes_per_stream =
            ByteUnit::from_str(&self.load_min_bytes_per_stream_str)?.as_byte() as i64;
        if self.load_min_bytes_per_stream <= 0 {
            return err_box!("job.load_min_bytes_per_stream must be > 0");
        }
        if self.load_parallel_streams == 0 {
            return err_box!("job.load_parallel_streams must be > 0");
        }
        if self.ufs_read_chunk_size == 0 || self.ufs_read_concurrent == 0 {
            return err_box!("job.ufs_read_chunk_size and job.ufs_read_concurrent must be > 0");
        }
        if self.worker_max_concurrent_tasks == 0 {
            // A zero-permit semaphore never runs anything, and it would also
            // derive a zero queue limit (= unlimited admission), so reject it
            // instead of failing silently.
            return err_box!("job.worker_max_concurrent_tasks must be > 0");
        }
        if !(1..=Self::MAX_INLINE_RESULT_BYTES).contains(&self.worker_max_inline_result_bytes) {
            return err_box!(
                "job.worker_max_inline_result_bytes must be between 1 and {}",
                Self::MAX_INLINE_RESULT_BYTES
            );
        }
        self.adaptive_concurrency.init()?;
        if self.worker_max_queued_tasks == 0 {
            self.worker_max_queued_tasks = self.worker_max_concurrent_tasks.saturating_mul(2);
        }

        self.validate_worker_task_class_limits()
    }

    /// Validate class caps against the global startup limits. Both sets of
    /// limits are fixed when the worker starts; changes require a restart.
    pub fn validate_worker_task_class_limits(&self) -> FsResult<()> {
        let global_queue = if self.worker_max_queued_tasks == 0 {
            self.worker_max_concurrent_tasks.saturating_mul(2)
        } else {
            self.worker_max_queued_tasks
        };
        let limits = &self.worker_task_class_limits;
        for (class, limit) in [
            ("network", limits.network),
            ("remote", limits.remote),
            ("disk_io", limits.disk_io),
            ("cpu", limits.cpu),
        ] {
            for (key, value, global) in [
                (
                    "max_concurrent_tasks",
                    limit.max_concurrent_tasks,
                    self.worker_max_concurrent_tasks,
                ),
                ("max_queued_tasks", limit.max_queued_tasks, global_queue),
            ] {
                if value.is_some_and(|value| value == 0 || value > global) {
                    return err_box!(format!(
                        "job.worker_task_class_limits.{class}.{key} must be between 1 and the global limit ({global})"
                    ));
                }
            }
        }
        Ok(())
    }
}
impl Default for JobConf {
    fn default() -> Self {
        Self {
            task_timeout: Default::default(),
            task_timeout_str: Self::DEFAULT_TASK_TIMEOUT.to_string(),

            task_report_interval: Default::default(),
            task_report_interval_str: Self::DEFAULT_TASK_REPORT_INTERVAL.to_string(),

            worker_max_concurrent_tasks: Self::DEFAULT_WORKER_MAX_CONCURRENT_TASKS,
            worker_max_inline_result_bytes: Self::DEFAULT_WORKER_MAX_INLINE_RESULT_BYTES,
            worker_max_queued_tasks: Self::DEFAULT_WORKER_MAX_QUEUED_TASKS,
            worker_task_class_limits: WorkerTaskClassLimits::default(),

            load_parallel_streams: Self::DEFAULT_LOAD_PARALLEL_STREAMS,
            load_min_bytes_per_stream: Self::DEFAULT_LOAD_MIN_BYTES_PER_STREAM_BYTES,
            load_min_bytes_per_stream_str: Self::DEFAULT_LOAD_MIN_BYTES_PER_STREAM.to_string(),
            ufs_read_chunk_size: Self::DEFAULT_UFS_READ_CHUNK_SIZE,
            ufs_read_concurrent: Self::DEFAULT_UFS_READ_CONCURRENT,
            adaptive_concurrency: AdaptiveConcurrencyConf::default(),
        }
    }
}

fn parse_byte_range(text: &str) -> FsResult<(i64, i64)> {
    let text = text.trim();
    let Some((lo_text, hi_text)) = text.split_once("..").or_else(|| text.split_once('-')) else {
        return err_box!(
            "job.adaptive_concurrency.inflight_bytes_range {:?} must be \"min..max\"",
            text
        );
    };
    let lo = ByteUnit::from_str(lo_text.trim())?.as_byte() as i64;
    let hi = ByteUnit::from_str(hi_text.trim())?.as_byte() as i64;
    if lo <= 0 || hi < lo {
        return err_box!(
            "job.adaptive_concurrency.inflight_bytes_range {:?} must have 0 < min <= max",
            text
        );
    }
    Ok((lo, hi))
}

#[cfg(test)]
mod load_transfer_conf_tests {
    use super::JobConf;

    #[test]
    fn load_transfer_defaults_split_small_objects() {
        // The size floor is parsed from its string form in init(), like the
        // other duration fields.
        let mut conf = JobConf::default();
        conf.init().unwrap();
        // 32 MiB per stream: a 128 MiB object gets 4 streams instead of one.
        assert_eq!(conf.load_min_bytes_per_stream, 32 * 1024 * 1024);
        assert_eq!(conf.load_parallel_streams, 16);
        // Small range requests cannot fill a distant link; the job defaults ask
        // for bigger ranges and more of them.
        assert_eq!(conf.ufs_read_chunk_size, 4 * 1024 * 1024);
        assert_eq!(conf.ufs_read_concurrent, 4);
    }

    #[test]
    fn load_transfer_keys_parse_and_split_floor_needs_a_size() {
        let parsed: JobConf = toml::from_str(
            "load_parallel_streams = 4\nload_min_bytes_per_stream = \"8MB\"\nufs_read_concurrent = 2",
        )
        .unwrap();
        assert_eq!(parsed.load_parallel_streams, 4);
        assert_eq!(parsed.ufs_read_concurrent, 2);

        let mut parsed = parsed;
        parsed.init().unwrap();
        assert_eq!(parsed.load_min_bytes_per_stream, 8 * 1024 * 1024);

        let mut bad = JobConf {
            load_parallel_streams: 0,
            ..Default::default()
        };
        assert!(bad.init().is_err());
    }
}

/// Worker-visible transfer tuning derived from `[job]`.
///
/// The worker splits one object into `load_task.parallel_streams` readers and each
/// reader issues `opendal.read_concurrent` range requests; opendal's own defaults
/// (1 MiB ranges, and a 256 MiB split floor enforced by the runner) leave small
/// objects on a single slow stream. The transfer planner pushes these values into
/// the mount properties carried by each task, which is what the worker and the
/// opendal adapter read.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LoadTransferDefaults {
    parallel_streams: usize,
    min_bytes_per_stream: i64,
    read_chunk_size: usize,
    read_concurrent: usize,
}

impl LoadTransferDefaults {
    pub const PARALLEL_STREAMS: &'static str = "load_task.parallel_streams";
    pub const MIN_BYTES_PER_STREAM: &'static str = "load_task.min_bytes_per_stream";
    pub const READ_CHUNK_SIZE: &'static str = "opendal.read_chunk_size";
    pub const READ_CONCURRENT: &'static str = "opendal.read_concurrent";

    pub fn from_job(job: &JobConf) -> Self {
        Self {
            parallel_streams: job.load_parallel_streams,
            min_bytes_per_stream: job.load_min_bytes_per_stream,
            read_chunk_size: job.ufs_read_chunk_size,
            read_concurrent: job.ufs_read_concurrent,
        }
    }

    /// Fill the properties a mount did not set itself.
    pub fn apply(&self, properties: &mut std::collections::HashMap<String, String>) {
        let defaults = [
            (Self::PARALLEL_STREAMS, self.parallel_streams.to_string()),
            (
                Self::MIN_BYTES_PER_STREAM,
                self.min_bytes_per_stream.to_string(),
            ),
            (Self::READ_CHUNK_SIZE, self.read_chunk_size.to_string()),
            (Self::READ_CONCURRENT, self.read_concurrent.to_string()),
        ];
        for (key, value) in defaults {
            properties.entry(key.to_string()).or_insert(value);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::JobConf;

    #[test]
    fn class_limit_cannot_exceed_global() {
        let config = |concurrency, queued| {
            toml::from_str::<JobConf>(&format!(
                "worker_max_concurrent_tasks = 4\n[worker_task_class_limits.disk_io]\nmax_concurrent_tasks = {concurrency}\nmax_queued_tasks = {queued}"
            )).unwrap()
        };
        assert!(config(4, 8).init().is_ok());
        for (concurrency, queued, field) in [
            (5, 8, "max_concurrent_tasks"),
            (4, 9, "max_queued_tasks"),
            (0, 8, "max_concurrent_tasks"),
            (4, 0, "max_queued_tasks"),
        ] {
            let error = config(concurrency, queued).init().unwrap_err();
            assert!(error.to_string().contains(&format!("disk_io.{field}")));
        }
        assert!(toml::from_str::<JobConf>(
            "[worker_task_class_limits.unknown]\nmax_concurrent_tasks = 1"
        )
        .is_err());
    }

    #[test]
    fn inline_result_limit_defaults_to_64_kib_and_rejects_zero() {
        let mut conf = JobConf::default();
        assert_eq!(conf.worker_max_inline_result_bytes, 64 * 1024);
        conf.init().unwrap();
        conf.worker_max_inline_result_bytes = 0;
        let err = conf.init().unwrap_err();
        assert!(err.to_string().contains("worker_max_inline_result_bytes"));
    }

    #[test]
    fn queued_task_limit_derives_from_the_concurrency_when_unset() {
        let mut conf = JobConf {
            worker_max_concurrent_tasks: 128,
            ..Default::default()
        };
        assert_eq!(JobConf::DEFAULT_WORKER_MAX_QUEUED_TASKS, 0);
        conf.init().unwrap();
        assert_eq!(
            conf.worker_max_queued_tasks, 256,
            "an unset queue limit keeps one extra wave of work per worker"
        );
    }

    #[test]
    fn queued_task_limit_keeps_an_explicit_value() {
        let mut conf = JobConf {
            worker_max_concurrent_tasks: 128,
            worker_max_queued_tasks: 4096,
            ..Default::default()
        };
        conf.init().unwrap();
        assert_eq!(conf.worker_max_queued_tasks, 4096);
    }
}

#[cfg(test)]
mod adaptive_concurrency_conf_tests {
    use super::JobConf;

    #[test]
    fn defaults_off_with_16mb_to_8gb() {
        let mut conf = JobConf::default();
        conf.init().unwrap();
        assert!(!conf.adaptive_concurrency.enabled);
        assert_eq!(conf.adaptive_concurrency.min_bytes, 16 * 1024 * 1024);
        assert_eq!(conf.adaptive_concurrency.max_bytes, 8 * 1024 * 1024 * 1024);
        assert_eq!(conf.adaptive_concurrency.window.as_secs(), 2);
    }

    #[test]
    fn parses_the_nested_table() {
        let mut conf: JobConf = toml::from_str(
            "[adaptive_concurrency]\nenabled = true\ninflight_bytes_range = \"32MB..512MB\"\nprobe_window = \"3s\"",
        )
        .unwrap();
        conf.init().unwrap();
        assert!(conf.adaptive_concurrency.enabled);
        assert_eq!(conf.adaptive_concurrency.min_bytes, 32 * 1024 * 1024);
        assert_eq!(conf.adaptive_concurrency.max_bytes, 512 * 1024 * 1024);
        assert_eq!(conf.adaptive_concurrency.window.as_secs(), 3);
    }

    #[test]
    fn validates_range_and_window() {
        for bad in ["", "16MB", "0..8GB", "8GB..16MB"] {
            let mut conf = JobConf::default();
            conf.adaptive_concurrency.enabled = true;
            conf.adaptive_concurrency.inflight_bytes_range_str = bad.to_string();
            assert!(conf.init().is_err(), "{bad:?} must be rejected");
        }
        let mut conf = JobConf::default();
        conf.adaptive_concurrency.enabled = true;
        conf.adaptive_concurrency.probe_window_str = "0s".to_string();
        assert!(conf.init().is_err());
    }
}
