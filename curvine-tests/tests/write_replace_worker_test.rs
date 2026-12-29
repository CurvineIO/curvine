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

//! A replica of a fresh block that fails to open is replaced through the
//! master before any byte is written (#2966). One worker refuses the first
//! block-write Open; with a spare worker the block still ends with the full
//! replication factor, without one the write degrades as before.

#![cfg(feature = "fault-injection")]

use bytes::BytesMut;
use curvine_client::file::{CurvineFileSystem, FsContext};
use curvine_core_error::CommonResult;
use curvine_fault::{FaultRuleBuilder, FaultRuntime};
use curvine_fs_api::{Path, Reader, RpcCode, Writer};
use curvine_model::CreateFileOptsBuilder;
use curvine_rpc::message::RequestStatus;
use curvine_runtime::runtime::RpcRuntime;
use curvine_tests::Testing;
use std::sync::Arc;

const RULE_ID: &str = "write-replace-worker-refuse-open";

/// Removes the process-wide fault rule even when an assertion fails.
struct RefuseFirstOpen;

impl RefuseFirstOpen {
    fn arm_times(times: u64) -> CommonResult<Self> {
        FaultRuntime::process().configure(
            RULE_ID,
            FaultRuleBuilder::named("worker.rpc.before_dispatch")
                .matches("rpc_code", RpcCode::WriteBlock as i32)?
                .matches("request_status", i8::from(RequestStatus::Open))?
                .times(times)?
                .return_error("worker refuses block open")?,
        )?;
        Ok(Self)
    }
}

impl Drop for RefuseFirstOpen {
    fn drop(&mut self) {
        let _ = FaultRuntime::process().remove(RULE_ID);
    }
}

struct Outcome {
    locs: Vec<u32>,
    /// Workers the client's breaker excludes after the write.
    failed: Vec<u32>,
    /// Increase of `write_replica_replacement` per label during the write.
    replacements: [i64; 3],
}

const REPLACEMENT_LABELS: [&str; 3] = ["replaced", "degraded", "rpc_error"];

/// The process-global client counter, read per label.
fn replacement_counts() -> [i64; 3] {
    let metric = &FsContext::get_metrics().write_replica_replacement;
    REPLACEMENT_LABELS.map(|label| metric.with_label_values(&[label]).get())
}

fn write_with_refused_open(workers: u16, attempts: u32) -> CommonResult<Outcome> {
    // The fault rule refuses the open with a generic error, which the worker circuit
    // breaker (#2967) counts as transient. A threshold of 1 makes that one refusal
    // exclude the worker, so get_failed_workers() names it.
    let outcome = write_with_refused_open_at(workers, attempts, Some(1))?;
    assert_eq!(
        outcome.failed.len(),
        1,
        "exactly one worker refused the open"
    );
    Ok(outcome)
}

/// Writes one block while the first block-write Open is refused, with
/// `client.failed_worker_transient_threshold` set to `transient_threshold`, or
/// left at its default for `None`.
fn write_with_refused_open_at(
    workers: u16,
    attempts: u32,
    transient_threshold: Option<usize>,
) -> CommonResult<Outcome> {
    write_with_refused_opens_at(workers, attempts, transient_threshold, 1)
}

fn write_with_refused_opens_at(
    workers: u16,
    attempts: u32,
    transient_threshold: Option<usize>,
    refuse_opens: u64,
) -> CommonResult<Outcome> {
    let testing = Testing::builder()
        .default()
        .masters(1)
        .workers(workers)
        .mutate_conf(move |conf| {
            conf.client.block_size_str = "64KB".into();
            conf.master.min_block_size = 64 * 1024;
            conf.master.min_replication = 1;
            // The master's upper bound is exclusive.
            conf.master.max_replication = 4;
            conf.client.write_replace_worker_attempts = attempts;
            // The assertions are about the replica set the write itself
            // commits. With repair on, CompleteFile reports a degraded block
            // as under-replicated and the master copies it back to three
            // replicas in the background, racing get_block_locations.
            conf.master.block_replication_enabled = false;
            if let Some(threshold) = transient_threshold {
                conf.client.failed_worker_transient_threshold = threshold;
            }
        })
        .build()?;
    let _cluster = testing.start_cluster()?;
    let conf = testing.get_active_cluster_conf()?;
    let rt = Arc::new(conf.client_rpc_conf().create_runtime());
    let fs = testing.get_fs(Some(rt.clone()), Some(conf))?;

    let path = Path::from_str("/replace-worker.log")?;
    let data: Vec<u8> = (0..4096u32).map(|i| (i % 251) as u8).collect();

    let before = replacement_counts();
    let guard = RefuseFirstOpen::arm_times(refuse_opens)?;
    let blocks = rt.block_on(write_file(&fs, &path, &data))?;
    drop(guard);
    let after = replacement_counts();

    let read = rt.block_on(read_file(&fs, &path))?;
    assert_eq!(read, data, "the file must read back intact");

    assert_eq!(blocks.len(), 1);
    Ok(Outcome {
        locs: blocks.into_iter().next().unwrap(),
        failed: fs.fs_context().get_failed_workers(),
        replacements: [0, 1, 2].map(|i| after[i] - before[i]),
    })
}

async fn write_file(
    fs: &CurvineFileSystem,
    path: &Path,
    data: &[u8],
) -> CommonResult<Vec<Vec<u32>>> {
    let opts = CreateFileOptsBuilder::with_conf(&fs.fs_context().cluster_conf().client)
        .client_name(fs.fs_context().clone_client_name())
        .replicas(3)
        .create_parent(true)
        .build();
    let mut writer = fs.create_with_opts(path, opts, true).await?;
    writer.write(data).await?;
    writer.complete().await?;

    let blocks = fs.get_block_locations(path).await?;
    Ok(blocks
        .block_locs
        .iter()
        .map(|lb| lb.locs.iter().map(|w| w.worker_id).collect())
        .collect())
}

async fn read_file(fs: &CurvineFileSystem, path: &Path) -> CommonResult<Vec<u8>> {
    let len = fs.get_status(path).await?.len as usize;
    let mut reader = fs.open(path).await?;
    let mut buf = BytesMut::zeroed(len);
    let n = reader.read_full(&mut buf).await?;
    reader.complete().await?;
    buf.truncate(n);
    Ok(buf.to_vec())
}

#[test]
fn refused_open_is_replaced_and_the_block_keeps_three_replicas() -> CommonResult<()> {
    let outcome = write_with_refused_open(4, 2)?;
    assert_eq!(
        outcome.locs.len(),
        3,
        "a spare worker must replace the refused replica: {:?}",
        outcome.locs
    );
    assert!(
        !outcome.locs.contains(&outcome.failed[0]),
        "the refused worker {} must not hold the block: {:?}",
        outcome.failed[0],
        outcome.locs
    );
    assert_eq!(outcome.replacements, [1, 0, 0], "{:?}", REPLACEMENT_LABELS);
    Ok(())
}

#[test]
fn all_initial_refused_opens_are_replaced() -> CommonResult<()> {
    let outcome = write_with_refused_opens_at(8, 2, Some(1), 3)?;
    assert_eq!(
        outcome.locs.len(),
        3,
        "all failed initial opens must be replaced: {:?}",
        outcome.locs
    );
    assert_eq!(outcome.replacements, [1, 0, 0], "{:?}", REPLACEMENT_LABELS);
    assert_eq!(outcome.failed.len(), 3, "three initial workers failed");
    assert!(
        outcome
            .failed
            .iter()
            .all(|worker| !outcome.locs.contains(worker)),
        "failed initial workers must not hold the block: {:?} vs {:?}",
        outcome.failed,
        outcome.locs
    );
    Ok(())
}

#[test]
fn refused_open_without_a_spare_worker_degrades_to_two_replicas() -> CommonResult<()> {
    let outcome = write_with_refused_open(3, 2)?;
    assert_eq!(outcome.locs.len(), 2, "{:?}", outcome.locs);
    assert!(!outcome.locs.contains(&outcome.failed[0]));
    // The master's typed NoAvailableWorker crosses the wire as a degrade,
    // not as a failed request.
    assert_eq!(outcome.replacements, [0, 1, 0], "{:?}", REPLACEMENT_LABELS);
    Ok(())
}

#[test]
fn refused_open_with_replacement_disabled_degrades_to_two_replicas() -> CommonResult<()> {
    let outcome = write_with_refused_open(4, 0)?;
    assert_eq!(outcome.locs.len(), 2, "{:?}", outcome.locs);
    assert!(!outcome.locs.contains(&outcome.failed[0]));
    assert_eq!(outcome.replacements, [0, 0, 0], "{:?}", REPLACEMENT_LABELS);
    Ok(())
}

#[test]
fn refused_open_is_replaced_at_the_default_breaker_threshold() -> CommonResult<()> {
    let outcome = write_with_refused_open_at(4, 2, None)?;
    assert_eq!(
        outcome.locs.len(),
        3,
        "a spare worker must replace the refused replica: {:?}",
        outcome.locs
    );
    // One refusal is one transient error, below the default threshold: the
    // replacement request names the refused worker, but its breaker stays
    // closed.
    assert!(
        outcome.failed.is_empty(),
        "one transient refusal must not exclude the worker: {:?}",
        outcome.failed
    );
    assert_eq!(outcome.replacements, [1, 0, 0], "{:?}", REPLACEMENT_LABELS);
    Ok(())
}
