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

use super::{BlockStore, HeartbeatTask};
use crate::worker::storage::Dataset;
use bytes::BytesMut;
use curvine_config::{ClusterConf, WorkerConf};
use curvine_core_error::CommonResult;
use curvine_io::DataSlice;
use curvine_model::{
    BlockReportInfo, BlockReportStatus, DeleteBlockCmd, ExtendedBlock, FileType, StorageType,
    WorkerCommand,
};
use curvine_runtime::runtime::GroupExecutor;
use dashmap::{DashMap, DashSet};
use std::sync::{mpsc, Arc};
use std::thread;
use std::time::{Duration, Instant};

fn create_store() -> CommonResult<BlockStore> {
    let conf = ClusterConf {
        format_worker: true,
        worker: WorkerConf {
            dir_reserved: "0".to_string(),
            data_dir: vec!["[MEM:1KB]../testing/heartbeat-task".to_string()],
            ..WorkerConf::default()
        },
        ..ClusterConf::default()
    };
    BlockStore::new("test", &conf)
}

#[test]
fn report_is_emitted_only_after_delete_completes() -> CommonResult<()> {
    let store = create_store()?;
    let executor = Arc::new(GroupExecutor::new("heartbeat-task-test", 1, 2));
    let reports = Arc::new(DashMap::new());
    let pending = Arc::new(DashSet::new());
    let (started_tx, started_rx) = mpsc::channel();
    let (release_tx, release_rx) = mpsc::channel();

    executor.spawn(move || {
        started_tx.send(()).unwrap();
        release_rx.recv().unwrap();
    })?;
    started_rx.recv_timeout(Duration::from_secs(1)).unwrap();

    HeartbeatTask::delete_block_task(
        executor.clone(),
        store.clone(),
        vec![WorkerCommand::DeleteBlock(DeleteBlockCmd {
            blocks: vec![1],
        })],
        reports.clone(),
        pending.clone(),
    );

    // The master repeats DeleteBlock until it accepts the Deleted report.
    // A repeated command must not queue or count the same deletion twice.
    HeartbeatTask::delete_block_task(
        executor.clone(),
        store.clone(),
        vec![WorkerCommand::DeleteBlock(DeleteBlockCmd {
            blocks: vec![1],
        })],
        reports.clone(),
        pending.clone(),
    );

    assert!(reports.is_empty(), "report must wait for physical deletion");
    assert!(pending.contains(&1));
    assert_eq!(store.read()?.num_blocks_to_delete(), 1);
    release_tx.send(()).unwrap();

    let deadline = Instant::now() + Duration::from_secs(1);
    while !reports.contains_key(&1) && Instant::now() < deadline {
        thread::sleep(Duration::from_millis(10));
    }

    let report = reports.get(&1).expect("missing deleted report");
    assert_eq!(report.status, BlockReportStatus::Deleted);
    assert_eq!(store.read()?.num_blocks_to_delete(), 0);
    assert!(
        pending.contains(&1),
        "pending state is cleared after master ACK"
    );
    // GroupExecutor's Drop waits for its worker threads; leaking this test-only
    // executor lets the process shutdown reclaim the idle thread deterministically.
    std::mem::forget(executor);
    Ok(())
}

/// A finalized, checksummed block whose data was then corrupted on disk.
fn corrupt_checksummed_block(name: &str, id: i64) -> CommonResult<(BlockStore, i64)> {
    let conf = ClusterConf {
        format_worker: true,
        worker: WorkerConf {
            dir_reserved: "0".to_string(),
            data_dir: vec![format!("[MEM:4MB]../testing/{name}")],
            block_checksum: true,
            block_checksum_verify: true,
            ..WorkerConf::default()
        },
        ..ClusterConf::default()
    };
    let store = BlockStore::new("test", &conf)?;
    let data: Vec<u8> = (0..100 * 1024).map(|i| (i % 251) as u8).collect();
    let mut block = ExtendedBlock::with_mem(id, "1MB")?;
    let meta = store.open_block(&block)?;
    let mut writer = store.open_writer(&meta, 0)?;
    writer.write_region(&DataSlice::Buffer(BytesMut::from(&data[..])))?;
    writer.flush()?;
    drop(writer);
    block.len = data.len() as i64;
    let finalized = store.finalize_block(&block)?;

    let path = store.short_circuit(&finalized)?.unwrap();
    let mut corrupted = data;
    corrupted[10] ^= 0xff;
    std::fs::write(&path, &corrupted)?;
    Ok((store, block.len))
}

/// Wait until every job queued on the single-threaded `executor` has run.
fn drain(executor: &GroupExecutor) {
    let (tx, rx) = mpsc::channel();
    executor.spawn(move || tx.send(()).unwrap()).unwrap();
    rx.recv_timeout(Duration::from_secs(5)).unwrap();
}

#[test]
fn corrupt_block_is_removed_and_reported_as_corrupted() -> CommonResult<()> {
    let (store, len) = corrupt_checksummed_block("heartbeat-task-corrupt", 7)?;
    store.report_corrupt(7, "test");

    let executor = Arc::new(GroupExecutor::new("heartbeat-corrupt-test", 1, 2));
    let reports = Arc::new(DashMap::new());
    HeartbeatTask::invalidate_corrupt_task(executor.clone(), store.clone(), reports.clone());
    drain(&executor);

    let (_, report) = reports.remove(&7).expect("missing corrupted report");
    assert_eq!(report.status, BlockReportStatus::Deleted);
    assert!(report.corrupted);
    assert_eq!(report.block_size, len);
    assert!(store.get_block(7).is_err());

    // The id stays fenced until master acknowledges the corrupted deletion.
    let block = ExtendedBlock::with_mem(7, "1MB")?;
    assert!(store.open_block(&block).is_err());
    let pending = DashSet::new();
    HeartbeatTask::acknowledge(&store, &pending, &[report]);
    store.open_block(&block)?;
    std::mem::forget(executor);
    Ok(())
}

#[test]
fn truncated_block_is_removed_and_reported_as_corrupted() -> CommonResult<()> {
    let conf = ClusterConf {
        format_worker: true,
        worker: WorkerConf {
            dir_reserved: "0".to_string(),
            data_dir: vec!["[MEM:4MB]../testing/heartbeat-task-truncated".to_string()],
            ..WorkerConf::default()
        },
        ..ClusterConf::default()
    };
    let store = BlockStore::new("test", &conf)?;
    let mut block = ExtendedBlock::with_mem(9, "1MB")?;
    let meta = store.open_block(&block)?;
    let mut writer = store.open_writer(&meta, 0)?;
    writer.write_region(&DataSlice::Buffer(BytesMut::from(&[9u8; 4096][..])))?;
    writer.flush()?;
    drop(writer);
    block.len = 4096;
    let finalized = store.finalize_block(&block)?;
    let path = store.short_circuit(&finalized)?.unwrap();
    std::fs::OpenOptions::new()
        .write(true)
        .open(&path)?
        .set_len(100)?;

    // A failed read open is all it takes to queue the block.
    assert!(store.open_reader_by_id(9, 0, 4096).is_err());

    let executor = Arc::new(GroupExecutor::new("heartbeat-truncated-test", 1, 2));
    let reports = Arc::new(DashMap::new());
    HeartbeatTask::invalidate_corrupt_task(executor.clone(), store.clone(), reports.clone());
    drain(&executor);

    let (_, report) = reports.remove(&9).expect("missing corrupted report");
    assert_eq!(report.status, BlockReportStatus::Deleted);
    assert!(report.corrupted);
    assert_eq!(report.block_size, 4096);
    assert!(store.get_block(9).is_err());
    assert!(!std::path::Path::new(&path).exists());
    std::mem::forget(executor);
    Ok(())
}

#[test]
fn corrupt_block_held_by_a_writer_is_cleaned_up_once_released() -> CommonResult<()> {
    let (store, _) = corrupt_checksummed_block("heartbeat-task-corrupt-writer", 8)?;
    store.report_corrupt(8, "test");

    let executor = Arc::new(GroupExecutor::new("heartbeat-corrupt-writer-test", 1, 2));
    let reports = Arc::new(DashMap::new());
    let lease = store.ordinary_write_lease(8)?;
    HeartbeatTask::invalidate_corrupt_task(executor.clone(), store.clone(), reports.clone());
    drain(&executor);
    assert!(reports.is_empty(), "a block with a writer must be kept");
    assert!(store.get_block(8).is_ok());

    // The writer goes away without replacing the block. No new read reports
    // it, yet the next heartbeat still removes it.
    drop(lease);
    HeartbeatTask::invalidate_corrupt_task(executor.clone(), store.clone(), reports.clone());
    drain(&executor);
    let report = reports.get(&8).expect("requeued block was not cleaned up");
    assert!(report.corrupted);
    assert!(store.get_block(8).is_err());
    std::mem::forget(executor);
    Ok(())
}

/// A quarantined block cannot be removed until released. Repeated
/// DeleteBlock commands must not reschedule it on every heartbeat.
#[test]
fn quarantined_block_delete_is_parked_not_rescheduled() -> CommonResult<()> {
    let dataset = curvine_storage_local::BlockDataset::new_spdk_test_dataset(1, 1 << 30)?;
    let store = BlockStore::from_dataset_for_test(dataset);
    let block = ExtendedBlock::new(9, 4096, StorageType::SpdkDisk, FileType::File);
    store.open_block(&block)?;
    store.abort_block_uncertain(&block)?;
    assert!(store.get_raw_block_opt(9)?.unwrap().is_quarantined());

    let executor = Arc::new(GroupExecutor::new("heartbeat-task-quarantine", 1, 2));
    let reports = Arc::new(DashMap::new());
    let pending = Arc::new(DashSet::new());
    let cmd = || {
        vec![WorkerCommand::DeleteBlock(DeleteBlockCmd {
            blocks: vec![9],
        })]
    };

    // Heartbeat 1: the remove runs, is refused, and the id is parked.
    HeartbeatTask::delete_block_task(
        executor.clone(),
        store.clone(),
        cmd(),
        reports.clone(),
        pending.clone(),
    );
    drain(&executor);
    assert!(pending.contains(&9), "quarantined id must stay pending");
    assert!(reports.is_empty(), "must not report Deleted");
    assert_eq!(store.read()?.num_blocks_to_delete(), 0);

    // Heartbeat 2: same command; nothing must be scheduled again.
    HeartbeatTask::delete_block_task(
        executor.clone(),
        store.clone(),
        cmd(),
        reports.clone(),
        pending.clone(),
    );
    assert_eq!(
        store.read()?.num_blocks_to_delete(),
        0,
        "a parked quarantined block must not be rescheduled"
    );
    drain(&executor);
    assert!(reports.is_empty());
    assert!(store.get_raw_block_opt(9)?.unwrap().is_quarantined());
    std::mem::forget(executor);
    Ok(())
}

/// A newly quarantined block is reported once; the full report carries the same status.
#[test]
fn quarantined_block_is_reported_once_as_quarantined() -> CommonResult<()> {
    let dataset = curvine_storage_local::BlockDataset::new_spdk_test_dataset(1, 1 << 30)?;
    let store = BlockStore::from_dataset_for_test(dataset);
    let block = ExtendedBlock::new(11, 4096, StorageType::SpdkDisk, FileType::File);
    store.open_block(&block)?;
    store.abort_block_uncertain(&block)?;

    let reports = DashMap::new();
    HeartbeatTask::report_quarantined_task(&store, &reports);
    let info = reports.get(&11).expect("quarantine must be reported");
    assert_eq!(info.status, BlockReportStatus::Quarantined);
    assert_eq!(info.storage_type, StorageType::SpdkDisk);
    assert!(!info.corrupted);
    drop(info);

    // Drained: a second heartbeat reports nothing new.
    reports.clear();
    HeartbeatTask::report_quarantined_task(&store, &reports);
    assert!(reports.is_empty(), "quarantine must be reported once");

    // Re-quarantine (retry path) queues it again.
    store.abort_block_uncertain(&block)?;
    HeartbeatTask::report_quarantined_task(&store, &reports);
    assert_eq!(
        reports.get(&11).unwrap().status,
        BlockReportStatus::Quarantined
    );
    Ok(())
}

/// The heartbeat tick itself must retry remembered quarantines: after a
/// failed lease-drop retry it is the only path left without a client.
/// Drives `HeartbeatTask::run` against an unreachable master; the RPC
/// failure after the retry is tolerated by `run`.
#[test]
fn heartbeat_tick_retries_remembered_uncertain_blocks() -> CommonResult<()> {
    use crate::worker::block::{BlockActor, BlockActorConfig};
    use curvine_model::WorkerAddress;
    use curvine_rpc::server::ServerState;
    use curvine_runtime::runtime::{LoopTask, Runtime};
    use curvine_runtime::sync::StateCtl;

    let dataset = curvine_storage_local::BlockDataset::new_spdk_test_dataset(1, 1 << 30)?;
    let store = BlockStore::from_dataset_for_test(dataset);
    let block = ExtendedBlock::new(11, 4096, StorageType::SpdkDisk, FileType::File);
    store.open_block(&block)?;

    // Eager quarantine fails; the store remembers the block.
    store.set_force_transient_abort_failure_for_test(true);
    assert!(store.abort_block_uncertain(&block).is_err());
    store.note_uncertain_unquarantined(block.id);
    assert_eq!(store.uncertain_unquarantined_for_test(), vec![block.id]);

    let mut conf = ClusterConf::default();
    conf.master.rpc_port = 1; // nothing listens: the heartbeat RPC fails fast
    conf.client.conn_timeout_ms = 200;
    conf.client.conn_retry_max_duration_ms = 1;
    conf.client.rpc_timeout_ms = 200;
    conf.client.rpc_retry_max_duration_ms = 1;
    let rt = Arc::new(Runtime::new("heartbeat-retry-test", 1, 1));
    let report_blocks = Arc::new(DashMap::new());
    let worker_ctl = StateCtl::new(ServerState::Running as i8);
    let actor = BlockActor::new(
        rt,
        &conf,
        store.clone(),
        BlockActorConfig {
            worker_addr: WorkerAddress {
                worker_id: store.worker_id()?,
                hostname: "localhost".into(),
                ip_addr: "127.0.0.1".into(),
                rpc_port: 0,
                web_port: 0,
                control_rpc_port: None,
            },
            worker_session_id: "heartbeat-retry-test".into(),
            worker_ctl: worker_ctl.clone(),
            startup_time_ms: 0,
            transfer_task_types: vec![],
            report_blocks: report_blocks.clone(),
            registered: Default::default(),
            startup_guard: Default::default(),
        },
    )?;
    let task = HeartbeatTask {
        capacity_proof: Default::default(),
        registration: actor.clone(),
        executor: Arc::new(GroupExecutor::new("heartbeat-retry-test", 1, 2)),
        worker_ctl,
        client: actor.client.clone(),
        store: store.clone(),
        report_blocks,
        pending_deletes: Arc::new(DashSet::new()),
        block_report_limit: conf.master.block_report_limit,
    };

    // Tick 1: the store is still failing; the entry must survive.
    store.set_force_transient_abort_failure_for_test(true);
    task.run()?;
    assert_eq!(store.uncertain_unquarantined_for_test(), vec![block.id]);
    assert_eq!(
        store.get_raw_block_opt(block.id)?.map(|m| *m.state()),
        Some(curvine_storage_local::BlockState::Writing)
    );

    // Tick 2: the attempt lands; the block is pinned and the set drained.
    task.run()?;
    assert_eq!(
        store.get_raw_block_opt(block.id)?.map(|m| *m.state()),
        Some(curvine_storage_local::BlockState::Quarantined),
        "a heartbeat tick must retry remembered quarantines"
    );
    assert!(store.uncertain_unquarantined_for_test().is_empty());
    // Queued for the incremental report in the same tick despite the failed RPC.
    assert_eq!(
        task.report_blocks.get(&block.id).map(|r| r.status),
        Some(BlockReportStatus::Quarantined),
        "run() must queue newly quarantined blocks for the report"
    );
    std::mem::forget(task);
    Ok(())
}

fn finalized_report(id: i64) -> BlockReportInfo {
    BlockReportInfo::new(id, BlockReportStatus::Finalized, StorageType::Disk, 10)
}

/// Drain `report_blocks` the way `HeartbeatTask::get_report_blocks` does.
fn drain_report_blocks(report_blocks: &DashMap<i64, BlockReportInfo>) -> Vec<BlockReportInfo> {
    let ids: Vec<i64> = report_blocks.iter().map(|x| *x.key()).collect();
    ids.into_iter()
        .filter_map(|id| report_blocks.remove(&id).map(|(_, v)| v))
        .collect()
}

#[test]
fn failed_report_restores_the_drained_batch() {
    let report_blocks = DashMap::new();
    report_blocks.insert(1, finalized_report(1));
    report_blocks.insert(2, BlockReportInfo::with_deleted(2, 10));

    let batch = drain_report_blocks(&report_blocks);
    assert!(report_blocks.is_empty());
    HeartbeatTask::requeue_report(&report_blocks, batch);

    assert_eq!(report_blocks.len(), 2);
    assert_eq!(
        report_blocks.get(&1).unwrap().status,
        BlockReportStatus::Finalized
    );
    assert_eq!(
        report_blocks.get(&2).unwrap().status,
        BlockReportStatus::Deleted
    );
}

#[test]
fn newer_corrupt_delete_survives_requeue_of_a_stale_finalized() {
    // Issue #2564: replication queues `Finalized(B)`, then the report RPC is in
    // flight while the corrupt re-check removes B and queues a corrupt
    // `Deleted(B)`. The failed RPC must not turn that back into `Finalized`.
    let report_blocks = DashMap::new();
    report_blocks.insert(7, finalized_report(7));
    let batch = drain_report_blocks(&report_blocks);

    report_blocks.insert(7, BlockReportInfo::with_corrupted(7, 10));
    HeartbeatTask::requeue_report(&report_blocks, batch);

    let kept = report_blocks.get(&7).unwrap();
    assert_eq!(kept.status, BlockReportStatus::Deleted);
    assert!(kept.corrupted);
    assert_eq!(report_blocks.len(), 1);
}

#[test]
fn requeue_keeps_the_newer_entry_whatever_its_status() {
    // The rule is recency, not status. A re-created block is not reachable
    // today (block ids are never reused), but the helper must not depend on it.
    let report_blocks = DashMap::new();
    report_blocks.insert(3, BlockReportInfo::with_deleted(3, 10));
    let batch = drain_report_blocks(&report_blocks);

    report_blocks.insert(3, finalized_report(3));
    HeartbeatTask::requeue_report(&report_blocks, batch);

    assert_eq!(
        report_blocks.get(&3).unwrap().status,
        BlockReportStatus::Finalized
    );
}

#[test]
fn requeue_keeps_unrelated_newer_entries_and_restores_the_rest() {
    let report_blocks = DashMap::new();
    report_blocks.insert(1, finalized_report(1));
    report_blocks.insert(2, finalized_report(2));
    let batch = drain_report_blocks(&report_blocks);

    report_blocks.insert(2, BlockReportInfo::with_corrupted(2, 10));
    report_blocks.insert(9, finalized_report(9));
    HeartbeatTask::requeue_report(&report_blocks, batch);

    assert_eq!(report_blocks.len(), 3);
    assert_eq!(
        report_blocks.get(&1).unwrap().status,
        BlockReportStatus::Finalized
    );
    assert_eq!(
        report_blocks.get(&2).unwrap().status,
        BlockReportStatus::Deleted
    );
    assert_eq!(
        report_blocks.get(&9).unwrap().status,
        BlockReportStatus::Finalized
    );
}
