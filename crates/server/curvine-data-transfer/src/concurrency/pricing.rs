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

//! What a transfer task holds while it runs.
//!
//! The worker that admits a task and the scheduler that decides whether to
//! dispatch it must agree on its price, so both call these functions on the
//! same [`TransferTaskInfo`].

use super::TaskPrice;
use curvine_config::{JobConf, LoadTransferDefaults};
use curvine_fs_api::Path;
use curvine_model::TransferTaskInfo;
use curvine_ufs_api::{ufs_crosses_egress, EGRESS_GROUP_PROPERTY};

/// The read pipeline of one task: `streams` readers, each keeping `concurrent`
/// range requests of `chunk` bytes in flight.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TaskPipeline {
    pub chunk: i64,
    pub concurrent: i64,
    pub streams: i64,
}

impl TaskPipeline {
    pub fn bytes(&self) -> i64 {
        self.chunk
            .saturating_mul(self.concurrent)
            .saturating_mul(self.streams)
            .max(1)
    }
}

/// Mirrors the accounting documented on `[job] ufs_read_*`: one reader keeps
/// `read_concurrent * read_chunk_size` bytes buffered, and a load task fans
/// out into `parallel_streams` readers. The number of readers is capped by the
/// source object size and `load_task.min_bytes_per_stream`, just like the
/// runner's `effective_streams` path; otherwise small objects would reserve the
/// full fan-out budget. Export and replay tasks read the single Curvine source
/// path, so they only pay for one reader.
pub fn task_pipeline(task: &TransferTaskInfo) -> TaskPipeline {
    let props = &task.job.mount_info.properties;
    let parse = |key: &str, default: i64| -> i64 {
        props
            .get(key)
            .and_then(|v| v.parse::<i64>().ok())
            .filter(|v| *v > 0)
            .unwrap_or(default)
    };
    let chunk = parse(
        LoadTransferDefaults::READ_CHUNK_SIZE,
        JobConf::DEFAULT_UFS_READ_CHUNK_SIZE as i64,
    );
    let concurrent = parse(
        LoadTransferDefaults::READ_CONCURRENT,
        JobConf::DEFAULT_UFS_READ_CONCURRENT as i64,
    );
    // Only UFS-to-Curvine loads fan out into parallel readers.
    let is_load = Path::from_str(&task.source_path)
        .map(|path| !path.is_cv())
        .unwrap_or(false)
        && Path::from_str(&task.target_path)
            .map(|path| path.is_cv())
            .unwrap_or(false);
    let configured_streams = if is_load {
        parse(
            LoadTransferDefaults::PARALLEL_STREAMS,
            JobConf::DEFAULT_LOAD_PARALLEL_STREAMS as i64,
        )
    } else {
        1
    };
    let streams = if is_load && task.source_meta.len > 0 && !task.source_meta.is_dir {
        let min_bytes = parse(
            LoadTransferDefaults::MIN_BYTES_PER_STREAM,
            JobConf::DEFAULT_LOAD_MIN_BYTES_PER_STREAM_BYTES,
        );
        let by_size = (task.source_meta.len / min_bytes.max(1)).clamp(1, configured_streams);
        // The runner rounds each segment to a block and collapses a file that
        // cannot produce more than one segment onto the single-stream path.
        let block = task.job.block_size.max(1);
        let raw = (task.source_meta.len + by_size - 1) / by_size;
        let segment = ((raw + block - 1) / block * block).max(block);
        ((task.source_meta.len + segment - 1) / segment).clamp(1, by_size)
    } else {
        configured_streams
    };
    TaskPipeline {
        chunk,
        concurrent,
        streams,
    }
}

/// Bytes and UFS requests a task keeps in flight: its pipeline, capped by the
/// source object. A 1 KiB object holds 1 KiB and one request whatever the
/// pipeline could do.
pub fn task_price(task: &TransferTaskInfo) -> TaskPrice {
    let pipeline = task_pipeline(task);
    let requests = pipeline.concurrent.saturating_mul(pipeline.streams).max(1);
    if task.source_meta.len > 0 && !task.source_meta.is_dir {
        let ranges = (task.source_meta.len + pipeline.chunk - 1) / pipeline.chunk.max(1);
        TaskPrice {
            bytes: pipeline.bytes().min(task.source_meta.len),
            streams: requests.min(ranges.max(1)),
        }
    } else {
        TaskPrice {
            bytes: pipeline.bytes(),
            streams: requests,
        }
    }
}

/// Whether the task's UFS traffic crosses the shared egress, and so counts
/// against the cluster-wide budget. Curvine-to-Curvine copies never do; for
/// the rest see [`ufs_crosses_egress`], which the UFS adapters apply to the
/// same mount properties when they count retried requests.
pub fn task_uses_egress(task: &TransferTaskInfo) -> bool {
    let group = task
        .job
        .mount_info
        .properties
        .get(EGRESS_GROUP_PROPERTY)
        .map(String::as_str);
    [&task.source_path, &task.target_path].iter().any(|path| {
        Path::from_str(path.as_str())
            .map(|path| !path.is_cv() && ufs_crosses_egress(path.scheme() == Some("file"), group))
            .unwrap_or(false)
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use curvine_model::{MountInfo, TransferJobInfo, TransferTaskInfo, WorkerAddress};
    use std::collections::HashMap;

    fn task(source: &str, target: &str, len: i64, properties: &[(&str, &str)]) -> TransferTaskInfo {
        let properties: HashMap<String, String> = properties
            .iter()
            .map(|(key, value)| (key.to_string(), value.to_string()))
            .collect();
        let mut task = TransferTaskInfo {
            job: TransferJobInfo {
                job_id: "j".to_string(),
                source_path: source.to_string(),
                target_path: target.to_string(),
                block_size: 0,
                replicas: 1,
                storage_type: Default::default(),
                ttl_ms: 0,
                ttl_action: Default::default(),
                mount_info: MountInfo {
                    properties,
                    ..Default::default()
                },
                create_time: 0,
                overwrite: None,
            },
            task_id: "t".to_string(),
            worker: WorkerAddress::default(),
            source_path: source.to_string(),
            target_path: target.to_string(),
            create_time: 0,
            source_read_plan_json: String::new(),
            source_meta: Default::default(),
            transfer_report: None,
        };
        task.source_meta.len = len;
        task
    }

    const PIPELINE: &[(&str, &str)] = &[
        (LoadTransferDefaults::PARALLEL_STREAMS, "4"),
        (LoadTransferDefaults::READ_CHUNK_SIZE, "1048576"),
        (LoadTransferDefaults::READ_CONCURRENT, "2"),
    ];

    #[test]
    fn price_is_the_pipeline_capped_by_the_object() {
        // 100 MiB / 32 MiB min bytes per stream yields three streams.
        let large = task("s3://b/k", "/cv/k", 100 * 1024 * 1024, PIPELINE);
        assert_eq!(
            task_price(&large),
            TaskPrice {
                bytes: 3 * 2 * 1024 * 1024,
                streams: 6
            }
        );
        // A 1 KiB object is one request of 1 KiB.
        let small = task("s3://b/k", "/cv/k", 1024, PIPELINE);
        assert_eq!(
            task_price(&small),
            TaskPrice {
                bytes: 1024,
                streams: 1
            }
        );
        // 1.5 MiB: one stream, two ranges, both in flight.
        let medium = task("s3://b/k", "/cv/k", 1536 * 1024, PIPELINE);
        assert_eq!(
            task_price(&medium),
            TaskPrice {
                bytes: 1536 * 1024,
                streams: 2
            }
        );
        // Unknown length: the declared pipeline.
        let unknown = task("s3://b/k", "/cv/k", 0, PIPELINE);
        assert_eq!(
            task_price(&unknown),
            TaskPrice {
                bytes: 4 * 2 * 1024 * 1024,
                streams: 8
            }
        );
    }

    #[test]
    fn only_ufs_traffic_through_the_shared_egress_is_controlled() {
        assert!(task_uses_egress(&task("s3://b/k", "/cv/k", 1, &[])));
        assert!(task_uses_egress(&task("/cv/k", "oss://b/k", 1, &[])));
        assert!(!task_uses_egress(&task("/cv/a", "/cv/b", 1, &[])));
        assert!(!task_uses_egress(&task("file:///data/k", "/cv/k", 1, &[])));
        assert!(!task_uses_egress(&task(
            "s3://b/k",
            "/cv/k",
            1,
            &[(EGRESS_GROUP_PROPERTY, "None")]
        )));
        assert!(task_uses_egress(&task(
            "s3://b/k",
            "/cv/k",
            1,
            &[(EGRESS_GROUP_PROPERTY, "default")]
        )));
        assert!(task_uses_egress(&task(
            "file:///nfs/k",
            "/cv/k",
            1,
            &[(EGRESS_GROUP_PROPERTY, "default")]
        )));
        assert!(!task_uses_egress(&task(
            "/cv/a",
            "/cv/b",
            1,
            &[(EGRESS_GROUP_PROPERTY, "default")]
        )));
        assert!(!task_uses_egress(&task(
            "file:///data/k",
            "/cv/k",
            1,
            &[(EGRESS_GROUP_PROPERTY, " ")]
        )));
    }
}
