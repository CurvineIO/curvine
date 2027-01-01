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

use curvine_config::{ClusterConf, MasterConf};
use curvine_core_error::CommonResult;
use curvine_error::{FsError, MAX_FILE_BLOCKS, MAX_FILE_SIZE};
use curvine_fs_api::RpcCode;
use curvine_fs_api::{CurvineURI, Path};
use curvine_model::MountOptions;
use curvine_model::ProtoUtils;
use curvine_model::{
    BlockLocation, BlockReportInfo, BlockReportList, BlockReportStatus, ClientAddress, CommitBlock,
    CreateFileOpts, CreateFileOptsBuilder, ExtendedBlock, FileAllocOpts, FileType, HeartbeatStatus,
    LocatedBlock, MkdirOptsBuilder, StorageType, TtlAction, WorkerAddress, WorkerCommand,
    WorkerInfo, WorkerStatus, WriteType,
};
use curvine_model::{OpenFlags, RenameFlags, SetAttrOptsBuilder};
use curvine_proto::{
    BlockReportInfoProto, BlockReportListRequest, ClientAddressProto, ClientHeartbeatRequest,
    ClientHeartbeatResponse, CompleteFileRequest, CompleteFileResponse, CreateFileRequest,
    CreateFileResponse, CreateLeaderSnapshotRequest, CreateLeaderSnapshotResponse, DeleteRequest,
    DeleteResponse, EmptyTrashRequest, EmptyTrashResponse, GetFilesystemInfoRequest,
    ListTrashRequest, ListTrashResponse, MkdirOptsProto, MkdirRequest, MountRequest,
    OpenFileRequest, OpenFileResponse, RenameRequest, RenameResponse, RestoreTrashRequest,
    RestoreTrashResponse, UfsReplaySkipRequest, UfsReplaySkipResponse, UfsReplayStatusRequest,
    UfsReplayStatusResponse, UfsReplayUnskipRequest, UfsReplayUnskipResponse,
    WorkerHeartbeatRequest, WorkerHeartbeatResponse,
};
use curvine_raft::conf::JournalConf;
use curvine_raft::raft::storage::{AppStorage, ApplyMsg};
use curvine_raft::raft::RoleState;
use curvine_rpc::handler::MessageHandler;
#[cfg(feature = "fault-injection")]
use curvine_rpc::message::ResponseStatus;
use curvine_rpc::message::{Builder, Message, MAX_DATE_SIZE};
use curvine_runtime::common::LocalTime;
use curvine_runtime::common::Utils;
use curvine_runtime::runtime::{AsyncRuntime, RpcRuntime};
use curvine_server::master::fs::state::SessionHeartbeat;
use curvine_server::master::fs::{
    CompleteFileOptions, DeleteMode, FsRetryCache, MasterFilesystem, OperationStatus,
};
use curvine_server::master::journal::{JournalBatch, JournalEntry, JournalLoader, JournalSystem};
use curvine_server::master::meta::inode::ttl::InodeTtlExecutor;
use curvine_server::master::meta::trash;
use curvine_server::master::meta::InodeId;
use curvine_server::master::replication::master_replication_manager::MasterReplicationManager;
use curvine_server::master::{Master, MasterHandler, RpcContext};
use prost::Message as ProtoMessage;
use raft::eraftpb::Entry;
use raft::StateRole;
use std::collections::HashSet;
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;

#[cfg(feature = "fault-injection")]
use curvine_fault::{FaultRuleBuilder, FaultRuntime};

// Master metrics gauges are process-wide; master_fs_test cases must not run in parallel or
// inode_file_num / inode_dir_num race with other tests' format/init.
static MASTER_FS_TEST_SERIAL: OnceLock<Mutex<()>> = OnceLock::new();

fn master_fs_test_serial() -> std::sync::MutexGuard<'static, ()> {
    MASTER_FS_TEST_SERIAL
        .get_or_init(|| Mutex::new(()))
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

// Use a lightweight filesystem-only setup for tests that do not need the full
// journal runtime lifecycle.
fn new_fs(format: bool, name: &str) -> MasterFilesystem {
    Master::init_test_metrics();

    let conf = ClusterConf {
        format_master: format,
        testing: true, // Enable testing mode to prevent background thread spawn
        master: MasterConf {
            meta_dir: Utils::test_sub_dir(format!("master-fs-test/meta-{}", name)),
            ..Default::default()
        },
        journal: JournalConf {
            enable: false,
            journal_dir: Utils::test_sub_dir(format!(
                "master-fs-test/journal-{}-{}",
                name,
                Utils::rand_str(6)
            )),
            ..Default::default()
        },
        ..Default::default()
    };

    let fs = JournalSystem::fs_only_for_test(&conf).unwrap();
    fs.add_test_worker(WorkerInfo::default());
    fs
}

fn new_fs_with_journal(
    format: bool,
    name: &str,
) -> CommonResult<(MasterFilesystem, JournalSystem)> {
    Master::init_test_metrics();

    let conf = ClusterConf {
        format_master: format,
        testing: true,
        master: MasterConf {
            meta_dir: Utils::test_sub_dir(format!("master-fs-test/meta-{}", name)),
            ..Default::default()
        },
        journal: JournalConf {
            enable: false,
            // Reuse the same journal_dir across reopen phases so the test hits
            // the real RocksDB reopen path instead of a fresh directory.
            journal_dir: Utils::test_sub_dir(format!("master-fs-test/journal-{}", name)),
            ..Default::default()
        },
        ..Default::default()
    };

    let journal_system = JournalSystem::from_conf(&conf)?;
    let fs = MasterFilesystem::with_js(&conf, &journal_system);
    // Namespace mutations are gated on serving readiness (#2297); stand in for
    // raft leader election like `JournalSystem::fs_only_for_test` does.
    fs.master_monitor.set_role_for_test(RoleState::Leader);
    fs.add_test_worker(WorkerInfo::default());
    Ok((fs, journal_system))
}

fn reopen_fs_with_journal(
    format: bool,
    name: &str,
) -> CommonResult<(MasterFilesystem, JournalSystem)> {
    for _ in 0..50 {
        match std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            new_fs_with_journal(format, name)
        })) {
            Ok(Ok(v)) => return Ok(v),
            Ok(Err(e)) if e.to_string().contains("lock hold by current process") => {
                std::thread::sleep(Duration::from_millis(100));
            }
            Ok(Err(e)) => return Err(e),
            Err(panic) if panic_message(&panic).contains("lock hold by current process") => {
                std::thread::sleep(Duration::from_millis(100));
            }
            Err(panic) => std::panic::resume_unwind(panic),
        }
    }
    new_fs_with_journal(format, name)
}

fn panic_message(payload: &Box<dyn std::any::Any + Send>) -> String {
    if let Some(msg) = payload.downcast_ref::<String>() {
        return msg.clone();
    }
    if let Some(msg) = payload.downcast_ref::<&str>() {
        return (*msg).to_string();
    }
    String::new()
}

fn file_counts(fs: &MasterFilesystem) -> (i64, i64) {
    fs.get_file_counts()
}

fn new_handler() -> MasterHandler {
    new_handler_for_test("retry")
}

fn full_commit(block: &LocatedBlock, len: i64) -> CommitBlock {
    CommitBlock {
        block_id: block.id,
        block_len: len,
        locations: block
            .locs
            .iter()
            .map(|worker| BlockLocation::new(worker.worker_id, block.storage_type))
            .collect(),
    }
}

fn prepare_flush_file(
    fs: &MasterFilesystem,
    path: &str,
    client: &ClientAddress,
    blocks: usize,
) -> CommonResult<(i64, CommitBlock)> {
    let status = fs.create(path, true)?;
    let mut last: Option<LocatedBlock> = None;

    for index in 0..blocks {
        let commits = last
            .as_ref()
            .map(|block| vec![full_commit(block, status.block_size)])
            .unwrap_or_default();
        let last_block = last.as_ref().map(|block| block.block.clone());
        last = Some(fs.add_block(
            path,
            None,
            client.clone(),
            commits,
            vec![],
            index as i64 * status.block_size,
            last_block,
        )?);
    }

    let last = last.expect("benchmark requires at least one block");
    Ok((
        blocks as i64 * status.block_size,
        full_commit(&last, status.block_size),
    ))
}

fn new_handler_for_test(test_name: &str) -> MasterHandler {
    new_handler_with_conf(test_name, |_| {})
}

// Namespace mutations are gated on serving readiness (#2297), so handlers that
// write through the filesystem must be built on the leader.
fn new_handler_with_conf(
    test_name: &str,
    configure: impl FnOnce(&mut ClusterConf),
) -> MasterHandler {
    new_handler_with_role(test_name, configure, true)
}

// A handler that was never elected: MasterHandler::handle refuses to dispatch
// and namespace mutations fail the serving gate.
fn new_standby_handler(test_name: &str) -> MasterHandler {
    new_handler_with_role(test_name, |_| {}, false)
}

// MasterHandler::handle refuses to dispatch on a standby master, so tests that
// exercise the real RPC path stand in for raft leader election.
fn new_handler_with_active_master(
    test_name: &str,
    configure: impl FnOnce(&mut ClusterConf),
) -> MasterHandler {
    new_handler_with_role(test_name, configure, true)
}

fn new_handler_with_role(
    test_name: &str,
    configure: impl FnOnce(&mut ClusterConf),
    active: bool,
) -> MasterHandler {
    new_handler_and_journal(test_name, configure, active).0
}

// Also hands out the journal system, for tests that feed the raft log.
fn new_handler_and_journal(
    test_name: &str,
    configure: impl FnOnce(&mut ClusterConf),
    active: bool,
) -> (MasterHandler, JournalSystem) {
    Master::init_test_metrics();

    let test_id = Utils::rand_str(8);
    let mut conf = ClusterConf::format();
    conf.journal.enable = false;
    configure(&mut conf);

    conf.master.meta_dir =
        Utils::test_sub_dir(format!("master-fs-test/meta-{test_name}-{test_id}"));
    conf.journal.journal_dir =
        Utils::test_sub_dir(format!("master-fs-test/journal-{test_name}-{test_id}"));

    let journal_system = JournalSystem::from_conf(&conf).unwrap();
    let fs = MasterFilesystem::with_js(&conf, &journal_system);
    if active {
        // The role is shared with every handle of this journal system (e.g. the
        // mount manager's filesystem), so the whole master becomes the leader.
        fs.master_monitor.set_role_for_test(RoleState::Leader);
    }
    fs.add_test_worker(WorkerInfo::default());
    let retry_cache = FsRetryCache::with_conf(&conf.master)
        .expect("test master retry cache configuration should be valid");

    let mount_manager = journal_system.mount_manager();
    let rt = Arc::new(AsyncRuntime::single());
    let replication_manager =
        MasterReplicationManager::new(&fs, &conf, &rt, &journal_system.worker_manager())
            .expect("test master replication manager should initialize");
    let handler = MasterHandler::new(
        &conf,
        fs,
        retry_cache,
        None,
        mount_manager,
        replication_manager,
        rt,
        Master::get_metrics().expect("test master metrics should initialize"),
    );
    (handler, journal_system)
}

#[cfg(feature = "fault-injection")]
#[test]
fn test_master_sync_and_async_rpc_points_follow_dispatch_paths() -> CommonResult<()> {
    let _serial = master_fs_test_serial();
    let faults = FaultRuntime::process();
    faults.clear()?;
    for (id, point, code) in [
        (
            "sync-dispatch",
            "master.rpc.before_sync_dispatch",
            RpcCode::Mkdir,
        ),
        (
            "async-dispatch",
            "master.rpc.before_async_dispatch",
            RpcCode::GetFilesystemInfo,
        ),
        (
            "async-list-status-sync-dispatch",
            "master.rpc.before_sync_dispatch",
            RpcCode::ListStatus,
        ),
    ] {
        let rule = FaultRuleBuilder::named(point)
            .matches("rpc_code", code as i32)?
            .times(1)?
            .return_error(id)?;
        faults.configure(id, rule)?;
    }

    let handler = new_handler_for_test("fault-dispatch");
    let sync_request = Builder::new_rpc(RpcCode::Mkdir).build();
    let sync_response = handler.handle(&sync_request)?;

    let async_request = Builder::new_rpc(RpcCode::GetFilesystemInfo).build();
    let rt = AsyncRuntime::single();
    let async_response = rt.block_on(handler.async_handle(async_request))?;

    let list_status_request = Builder::new_rpc(RpcCode::ListStatus).build();
    let list_status_response = rt.block_on(handler.async_handle(list_status_request))?;

    for response in [sync_response, async_response, list_status_response] {
        assert_eq!(response.response_status(), ResponseStatus::Error);
        assert!(matches!(
            response.check_error_ext::<FsError>(),
            Err(FsError::Common(_))
        ));
    }

    let status = faults.status();
    assert!(status.rules.iter().all(|rule| rule.executions == 1));
    faults.clear()?;
    Ok(())
}

#[test]
fn control_plane_requests_use_the_async_handler() {
    let _serial = master_fs_test_serial();
    let handler = new_handler();

    for code in [
        RpcCode::GetBlockLocations,
        RpcCode::ListStatus,
        RpcCode::ListOptions,
        RpcCode::WorkerHeartbeat,
        RpcCode::WorkerBlockReport,
        RpcCode::GetFilesystemInfo,
    ] {
        let msg = Builder::new_rpc(code).build();
        assert!(
            !handler.is_sync(&msg),
            "{code:?} must use the async handler"
        );
    }

    let mkdir = Builder::new_rpc(RpcCode::Mkdir).build();
    assert!(!handler.is_sync(&mkdir));

    // Pin the actor-runtime routing: worker heartbeats, block reports and client
    // session heartbeats must use actor_rt; GetFilesystemInfo (statfs) must run on
    // the main pool so that statfs bursts cannot delay heartbeats.
    let fs_info_msg = Builder::new_rpc(RpcCode::GetFilesystemInfo).build();
    assert!(
        handler.get_rt(&fs_info_msg).is_none(),
        "GetFilesystemInfo must NOT be routed to actor_rt"
    );
    for code in [
        RpcCode::WorkerHeartbeat,
        RpcCode::WorkerBlockReport,
        RpcCode::ClientHeartbeat,
    ] {
        let msg = Builder::new_rpc(code).build();
        assert!(
            handler.get_rt(&msg).is_some(),
            "{code:?} must be routed to actor_rt"
        );
    }
}

#[test]
fn sync_rpc_to_standby_returns_rpc_error_response() -> CommonResult<()> {
    let _serial = master_fs_test_serial();
    let handler = new_standby_handler("rpc-standby");
    let msg = Builder::new_rpc(RpcCode::GetFilesystemInfo)
        .proto_header(GetFilesystemInfoRequest::default())
        .build();

    let response = handler.handle(&msg)?;

    assert!(!response.is_success());
    let err = response.check_error_ext::<FsError>().unwrap_err();
    assert!(matches!(err, FsError::NotLeaderMaster(_)));
    Ok(())
}

fn client_heartbeat_msg(client_name: &str) -> Message {
    Builder::new_rpc(RpcCode::ClientHeartbeat)
        .proto_header(ClientHeartbeatRequest {
            client: ClientAddressProto {
                client_name: client_name.to_string(),
                hostname: "client-host".to_string(),
                ip_addr: "127.0.0.1".to_string(),
                port: 0,
            },
            heartbeat_interval_ms: 12_000,
            pid: Some(1),
            mount_point: None,
            client_version: None,
        })
        .build()
}

#[test]
fn client_heartbeat_rpc_registers_session_on_leader() -> CommonResult<()> {
    let _serial = master_fs_test_serial();
    let handler = new_handler_with_active_master("client-heartbeat", |_| {});
    let msg = client_heartbeat_msg("client-heartbeat-1");
    assert!(
        !handler.is_sync(&msg),
        "ClientHeartbeat must use the async handler"
    );

    let first: ClientHeartbeatResponse = handler.handle(&msg)?.parse_header()?;
    assert!(first.new_session);
    assert!(first.session_timeout_ms > 0);

    let second: ClientHeartbeatResponse = handler.handle(&msg)?.parse_header()?;
    assert!(!second.new_session);

    let fs = handler.clone_fs();
    let sessions = fs.session_map.read();
    assert_eq!(sessions.len(), 1);
    assert!(sessions.get("client-heartbeat-1").is_some());
    Ok(())
}

#[test]
fn with_js_handles_share_one_session_map() -> CommonResult<()> {
    let _serial = master_fs_test_serial();
    let mut conf = ClusterConf::format();
    conf.journal.enable = false;
    conf.change_test_meta_dir(format!("session-map-shared-{}", Utils::rand_str(8)));
    let js = JournalSystem::from_conf(&conf)?;

    // Two independently built handles on the same master, plus the journal
    // system's own handle, must observe one set of client sessions.
    let a = MasterFilesystem::with_js(&conf, &js);
    let b = MasterFilesystem::with_js(&conf, &js);
    let hb = |client: &str| SessionHeartbeat {
        address: ClientAddress {
            client_name: client.to_string(),
            ..Default::default()
        },
        heartbeat_interval_ms: 12_000,
        pid: None,
        mount_point: None,
        client_version: None,
    };
    let term = a.master_monitor.term();
    assert!(a
        .session_map
        .write()
        .heartbeat_in_epoch(hb("via-a"), term, 0));
    assert!(js
        .fs()
        .session_map
        .write()
        .heartbeat_in_epoch(hb("via-js"), term, 0));

    let sessions = b.session_map.read();
    assert!(sessions.get("via-a").is_some(), "b must see a's session");
    assert!(
        sessions.get("via-js").is_some(),
        "b must see js.fs()'s session"
    );
    assert_eq!(sessions.len(), 2);
    Ok(())
}

#[test]
fn client_heartbeat_rpc_to_standby_is_rejected() -> CommonResult<()> {
    let _serial = master_fs_test_serial();
    let handler = new_standby_handler("client-heartbeat-standby");

    let response = handler.handle(&client_heartbeat_msg("client-heartbeat-standby"))?;

    assert!(!response.is_success());
    let err = response.check_error_ext::<FsError>().unwrap_err();
    assert!(matches!(err, FsError::NotLeaderMaster(_)));
    assert!(handler.clone_fs().session_map.read().is_empty());
    Ok(())
}

// rpc_queue_duration is derived from the timestamp RpcFrame::receive stamps on
// decoded requests, and its executor label must mirror the actor_rt split in
// MasterHandler::get_rt. Both facts need a regression guard: without set_time()
// or the record call the metric stays silently empty, and without the label
// actor-routed requests would pollute the main-pool signal.
fn rpc_queue_count(fs: &MasterFilesystem, executor: &str) -> u64 {
    let text = Master::get_metrics()
        .expect("test master metrics should initialize")
        .text_output(fs.clone(), None)
        .expect("metrics text output should render");
    let prefix = format!("rpc_queue_duration_count{{executor=\"{executor}\"}}");
    text.lines()
        .find_map(|line| line.strip_prefix(&prefix)?.trim().parse().ok())
        .unwrap_or(0)
}

#[test]
fn rpc_queue_duration_is_recorded_per_executor_pool() -> CommonResult<()> {
    let _serial = master_fs_test_serial();
    let handler = new_handler_for_test("rpc-queue-duration");
    let fs = new_fs(true, "rpc-queue-duration-metrics");

    let main_before = rpc_queue_count(&fs, "main");
    let actor_before = rpc_queue_count(&fs, "actor");

    // A stamped request must record its queue wait into the main pool series.
    let mut main_req = Builder::new_rpc(RpcCode::Mkdir).build();
    main_req.set_time();
    handler.handle(&main_req)?;
    assert_eq!(
        rpc_queue_count(&fs, "main"),
        main_before + 1,
        "a stamped main-pool request must add exactly one rpc_queue_duration sample"
    );

    // WorkerBlockReport runs on actor_rt (get_rt), so it must land in the
    // actor series instead of polluting the main-pool signal.
    let mut report_req = Builder::new_rpc(RpcCode::WorkerBlockReport).build();
    report_req.set_time();
    handler.handle(&report_req)?;
    assert_eq!(
        rpc_queue_count(&fs, "actor"),
        actor_before + 1,
        "a stamped WorkerBlockReport must be recorded under executor=actor"
    );
    assert_eq!(
        rpc_queue_count(&fs, "main"),
        main_before + 1,
        "actor-routed requests must not increment the main series"
    );

    // Messages without a receipt timestamp (not decoded by RpcFrame) record
    // nothing.
    let unstamped = Builder::new_rpc(RpcCode::Mkdir).build();
    assert!(
        unstamped.time.is_none(),
        "builder must default to no receipt time"
    );
    handler.handle(&unstamped)?;
    assert_eq!(
        rpc_queue_count(&fs, "main"),
        main_before + 1,
        "a request without receipt time must not add a sample"
    );

    Ok(())
}

#[test]
fn test_master_filesystem_core_operations() -> CommonResult<()> {
    let _serial = master_fs_test_serial();
    let fs = new_fs(true, "fs_test");

    mkdir(&fs)?;
    delete(&fs)?;
    rename(&fs)?;
    create_file(&fs)?;
    get_file_info(&fs)?;
    list_status(&fs)?;
    state(&fs)?;

    Ok(())
}

#[test]
fn block_report_for_non_file_inode_schedules_worker_delete() -> CommonResult<()> {
    let _serial = master_fs_test_serial();
    let fs = new_fs(true, "block-report-non-file");
    fs.mkdir("/dir-block", true)?;
    let dir_status = fs.file_status("/dir-block")?;
    let block_id = InodeId::create_block_id(dir_status.id, 0)?;

    let result = fs.block_report(
        BlockReportList {
            report_id: 0,
            batch_index: None,
            cluster_id: "curvine".into(),
            worker_id: 0,
            full_report: false,
            total_len: 1,
            blocks: vec![BlockReportInfo::new(
                block_id,
                BlockReportStatus::Finalized,
                StorageType::Disk,
                1,
            )],
        },
        None,
    )?;

    assert_eq!(result.delete_blocks, vec![block_id]);
    Ok(())
}

#[test]
fn block_report_for_writing_non_file_inode_defers_worker_delete() -> CommonResult<()> {
    let _serial = master_fs_test_serial();
    let fs = new_fs(true, "block-report-writing-non-file");
    fs.mkdir("/dir-block", true)?;
    let dir_status = fs.file_status("/dir-block")?;
    let block_id = InodeId::create_block_id(dir_status.id, 0)?;

    let result = fs.block_report(
        BlockReportList {
            report_id: 0,
            batch_index: None,
            cluster_id: "curvine".into(),
            worker_id: 0,
            full_report: false,
            total_len: 1,
            blocks: vec![BlockReportInfo::new(
                block_id,
                BlockReportStatus::Writing,
                StorageType::Disk,
                1,
            )],
        },
        None,
    )?;

    assert!(result.delete_blocks.is_empty());
    Ok(())
}

#[test]
fn block_report_for_writing_missing_inode_defers_worker_delete() -> CommonResult<()> {
    let _serial = master_fs_test_serial();
    let fs = new_fs(true, "block-report-writing-missing");
    let file = fs.create("/missing", false)?;
    fs.delete("/missing", false)?;
    let block_id = InodeId::create_block_id(file.id, 0)?;

    let result = fs.block_report(
        BlockReportList {
            report_id: 0,
            batch_index: None,
            cluster_id: "curvine".into(),
            worker_id: 0,
            full_report: false,
            total_len: 1,
            blocks: vec![BlockReportInfo::new(
                block_id,
                BlockReportStatus::Writing,
                StorageType::Disk,
                1,
            )],
        },
        None,
    )?;

    assert!(result.delete_blocks.is_empty());
    Ok(())
}

#[test]
fn full_block_report_for_writing_missing_inode_schedules_worker_delete() -> CommonResult<()> {
    let _serial = master_fs_test_serial();
    let fs = new_fs(true, "full-block-report-writing-missing");
    let file = fs.create("/missing", false)?;
    fs.delete("/missing", false)?;
    let block_id = InodeId::create_block_id(file.id, 0)?;

    let result = fs.block_report(
        BlockReportList {
            report_id: 0,
            batch_index: None,
            cluster_id: "curvine".into(),
            worker_id: 0,
            full_report: true,
            total_len: 1,
            blocks: vec![BlockReportInfo::new(
                block_id,
                BlockReportStatus::Writing,
                StorageType::Disk,
                1,
            )],
        },
        None,
    )?;

    assert_eq!(result.delete_blocks, vec![block_id]);
    Ok(())
}

#[test]
fn full_block_report_default_limit_to_master() -> CommonResult<()> {
    let _serial = master_fs_test_serial();
    let count = MasterConf::DEFAULT_BLOCK_REPORT_LIMIT;
    assert_eq!(MasterConf::default().block_report_limit, count);

    let fs = new_fs(true, "full-block-report-100k");
    let file = fs.create("/full-block-report-100k.log", false)?;
    let worker_id = WorkerInfo::default().worker_id();

    let blocks: Vec<_> = (0..count as i64)
        .map(|seq| {
            BlockReportInfo::new(
                InodeId::create_block_id(file.id, seq).expect("block id"),
                BlockReportStatus::Finalized,
                StorageType::Disk,
                1,
            )
        })
        .collect();

    let req = BlockReportListRequest {
        worker_session_id: None,
        report_id: None,
        batch_index: None,
        cluster_id: "curvine".into(),
        worker_id,
        full_report: true,
        total_len: count as u64,
        blocks: blocks
            .iter()
            .map(|block| BlockReportInfoProto {
                id: block.id,
                status: block.status.into(),
                block_size: block.block_size,
                storage_type: block.storage_type.into(),
                corrupted: None,
            })
            .collect(),
    };
    let encoded = req.encode_to_vec();
    assert!(
        encoded.len() < MAX_DATE_SIZE as usize,
        "100k-block report encoded to {} bytes, exceeds MAX_DATE_SIZE {}",
        encoded.len(),
        MAX_DATE_SIZE
    );

    let result = fs.block_report(
        BlockReportList {
            report_id: 0,
            batch_index: None,
            cluster_id: "curvine".into(),
            worker_id,
            full_report: true,
            total_len: count as u64,
            blocks,
        },
        None,
    )?;
    assert!(result.delete_blocks.is_empty());

    let reported = {
        let fs_dir = fs.fs_dir.read();
        fs_dir.get_worker_block_ids(worker_id)?
    };
    assert_eq!(reported.len(), count);
    Ok(())
}

#[test]
fn full_block_report_reconcile_removes_stale_location_async() -> CommonResult<()> {
    let _serial = master_fs_test_serial();
    let fs = new_fs(true, "full-block-reconcile-async");
    let path = "/full-block-reconcile.log";
    let addr = ClientAddress::default();
    let status = fs.create(path, false)?;

    let first = fs.add_block(path, None, addr.clone(), vec![], vec![], 0, None)?;
    let first_commit = CommitBlock {
        block_id: first.block.id,
        block_len: status.block_size,
        locations: vec![BlockLocation::with_id(100)],
    };
    let second = fs.add_block(
        path,
        None,
        addr,
        vec![first_commit],
        vec![],
        status.block_size,
        Some(first.block.clone()),
    )?;

    fs.block_report(
        BlockReportList {
            report_id: 0,
            batch_index: None,
            cluster_id: "curvine".into(),
            worker_id: 100,
            full_report: false,
            total_len: 0,
            blocks: vec![
                BlockReportInfo::new(
                    first.block.id,
                    BlockReportStatus::Finalized,
                    StorageType::Disk,
                    first.block.len,
                ),
                BlockReportInfo::new(
                    second.block.id,
                    BlockReportStatus::Finalized,
                    StorageType::Disk,
                    second.block.len,
                ),
            ],
        },
        None,
    )?;

    let before = fs.get_block_locations(path)?;
    assert_eq!(before.block_locs.len(), 2);
    assert!(!before.block_locs[1].locs.is_empty());

    fs.block_report(
        BlockReportList {
            report_id: 0,
            batch_index: None,
            cluster_id: "curvine".into(),
            worker_id: 100,
            full_report: true,
            total_len: 1,
            blocks: vec![BlockReportInfo::new(
                first.block.id,
                BlockReportStatus::Finalized,
                StorageType::Disk,
                first.block.len,
            )],
        },
        None,
    )?;

    for _ in 0..50 {
        let blocks = fs.get_block_locations(path)?;
        let stale = blocks
            .block_locs
            .iter()
            .find(|block| block.block.id == second.block.id)
            .expect("second block metadata should remain");
        if stale.locs.is_empty() {
            return Ok(());
        }
        std::thread::sleep(Duration::from_millis(20));
    }

    let blocks = fs.get_block_locations(path)?;
    panic!(
        "stale worker location for block {} was not reconciled: {:?}",
        second.block.id, blocks
    );
}

fn create_ufs_backed_cache_file(
    fs: &MasterFilesystem,
    path: &str,
    ttl_action: TtlAction,
) -> CommonResult<(curvine_model::FileStatus, LocatedBlock)> {
    let client = ClientAddress::default();
    let status = fs.create_with_opts(
        path,
        CreateFileOptsBuilder::new().ttl_action(ttl_action).build(),
        OpenFlags::new_create(),
    )?;
    let block = fs.add_block(path, None, client.clone(), vec![], vec![], 0, None)?;
    fs.complete_file(
        path,
        None,
        status.block_size,
        vec![full_commit(&block, status.block_size)],
        &client.client_name,
        false,
        None,
    )?;
    fs.set_attr(path, SetAttrOptsBuilder::new().ufs_mtime(12_345).build())?;

    Ok((fs.file_status(path)?, block))
}

#[test]
fn lost_worker_invalidates_unreadable_ufs_cache_but_preserves_source_metadata() -> CommonResult<()>
{
    let _serial = master_fs_test_serial();
    let fs = new_fs(true, "lost-worker-cache-invalidation");
    let path = "/cached-file";
    let (before, block) = create_ufs_backed_cache_file(&fs, path, TtlAction::Delete)?;

    assert!(before.cv_valid(None));
    assert!(before.ufs_exists());

    let cleanup = fs.delete_locations(block.locs[0].worker_id)?;

    assert_eq!(cleanup.removed_block_ids, vec![block.block.id]);
    assert!(cleanup.replication_block_ids.is_empty());

    let after = fs.file_status(path)?;
    assert!(!after.cv_exists());
    assert!(after.ufs_exists());
    assert!(!after.cv_valid(None));
    assert_eq!(
        after.storage_policy.ufs_mtime,
        before.storage_policy.ufs_mtime
    );
    assert_eq!(after.len, before.len);

    let blocks = fs.get_block_locations(path)?;
    assert!(blocks.block_locs.is_empty());
    Ok(())
}

#[test]
fn lost_worker_cache_invalidation_replays_on_follower() -> CommonResult<()> {
    let _serial = master_fs_test_serial();
    let (leader, journal_system, loader, _follower_journal_system, follower) =
        setup_pair("lost-worker-cache-invalidation");
    let path = "/cached-file";
    let (_, block) = create_ufs_backed_cache_file(&leader, path, TtlAction::Delete)?;

    let cleanup = leader.delete_locations(block.locs[0].worker_id)?;
    assert!(cleanup.replication_block_ids.is_empty());

    let entries = journal_system.fs().fs_dir.read().take_entries();
    assert!(entries
        .iter()
        .any(|entry| matches!(entry, JournalEntry::CacheInvalidation(_))));
    apply_entries(&loader, &entries, 1)?;

    let leader_status = leader.file_status(path)?;
    let follower_status = follower.file_status(path)?;
    assert_eq!(
        follower_status.storage_policy.state,
        leader_status.storage_policy.state
    );
    assert_eq!(
        follower_status.storage_policy.ufs_mtime,
        leader_status.storage_policy.ufs_mtime
    );
    assert_eq!(follower_status.len, leader_status.len);
    assert!(!follower_status.cv_valid(None));
    assert!(follower_status.ufs_exists());
    assert!(follower.get_block_locations(path)?.block_locs.is_empty());
    Ok(())
}

#[test]
fn lost_worker_keeps_cache_valid_when_a_replica_survives() -> CommonResult<()> {
    let _serial = master_fs_test_serial();
    let fs = new_fs(true, "lost-worker-cache-surviving-replica");
    let path = "/cached-file";
    let (_, block) = create_ufs_backed_cache_file(&fs, path, TtlAction::Delete)?;

    let mut replica_worker = WorkerInfo::default();
    replica_worker.address.worker_id = 101;
    fs.add_test_worker(replica_worker);
    fs.fs_dir
        .read()
        .add_block_location(block.block.id, BlockLocation::with_id(101))?;

    let cleanup = fs.delete_locations(block.locs[0].worker_id)?;

    assert_eq!(cleanup.removed_block_ids, vec![block.block.id]);
    assert_eq!(cleanup.replication_block_ids, vec![block.block.id]);

    let after = fs.file_status(path)?;
    assert!(after.cv_valid(None));
    let blocks = fs.get_block_locations(path)?;
    assert_eq!(blocks.block_locs.len(), 1);
    assert_eq!(blocks.block_locs[0].locs[0].worker_id, 101);
    Ok(())
}

fn corrupted_report(worker_id: u32, block_id: i64, len: i64) -> BlockReportList {
    BlockReportList {
        report_id: 0,
        batch_index: None,
        cluster_id: "curvine".into(),
        worker_id,
        full_report: false,
        total_len: 0,
        blocks: vec![BlockReportInfo::with_corrupted(block_id, len)],
    }
}

#[test]
fn corrupted_report_drops_location_and_keeps_surviving_replica() -> CommonResult<()> {
    let _serial = master_fs_test_serial();
    let fs = new_fs(true, "corrupted-report-surviving-replica");
    let path = "/cached-file";
    let (_, block) = create_ufs_backed_cache_file(&fs, path, TtlAction::Delete)?;

    let mut replica_worker = WorkerInfo::default();
    replica_worker.address.worker_id = 101;
    fs.add_test_worker(replica_worker);
    fs.fs_dir
        .read()
        .add_block_location(block.block.id, BlockLocation::with_id(101))?;

    let result = fs.block_report(
        corrupted_report(block.locs[0].worker_id, block.block.id, block.block.len),
        None,
    )?;
    assert_eq!(result.corrupt_blocks, vec![block.block.id]);

    // Reads now go to the surviving replica only.
    assert!(fs.file_status(path)?.cv_valid(None));
    let blocks = fs.get_block_locations(path)?;
    assert_eq!(blocks.block_locs.len(), 1);
    assert_eq!(blocks.block_locs[0].locs.len(), 1);
    assert_eq!(blocks.block_locs[0].locs[0].worker_id, 101);

    // A plain deletion is not treated as corruption.
    let mut plain = corrupted_report(101, block.block.id, block.block.len);
    plain.blocks[0].corrupted = false;
    assert!(fs.block_report(plain, None)?.corrupt_blocks.is_empty());
    Ok(())
}

#[test]
fn corrupted_last_replica_invalidates_cache_so_reads_fall_back_to_ufs() -> CommonResult<()> {
    let _serial = master_fs_test_serial();
    let fs = new_fs(true, "corrupted-report-last-replica");
    let path = "/cached-file";
    let (before, block) = create_ufs_backed_cache_file(&fs, path, TtlAction::Delete)?;
    assert!(before.cv_valid(None));

    let result = fs.block_report(
        corrupted_report(block.locs[0].worker_id, block.block.id, block.block.len),
        None,
    )?;
    assert_eq!(result.corrupt_blocks, vec![block.block.id]);

    let after = fs.file_status(path)?;
    assert!(!after.cv_valid(None));
    assert!(after.ufs_exists());
    assert!(fs.get_block_locations(path)?.block_locs.is_empty());
    Ok(())
}

#[test]
fn lost_worker_keeps_ufs_backed_fs_mode_file_for_replica_recovery() -> CommonResult<()> {
    let _serial = master_fs_test_serial();
    let fs = new_fs(true, "lost-worker-fs-mode-replica-recovery");
    let path = "/ufs-backed-file";
    let (before, block) = create_ufs_backed_cache_file(&fs, path, TtlAction::Free)?;

    let cleanup = fs.delete_locations(block.locs[0].worker_id)?;

    assert_eq!(cleanup.removed_block_ids, vec![block.block.id]);
    assert_eq!(cleanup.replication_block_ids, vec![block.block.id]);

    let after = fs.file_status(path)?;
    assert_eq!(after.storage_policy.state, before.storage_policy.state);
    assert!(after.cv_valid(None));
    Ok(())
}

#[test]
fn lost_worker_does_not_invalidate_curvine_only_file() -> CommonResult<()> {
    let _serial = master_fs_test_serial();
    let fs = new_fs(true, "lost-worker-curvine-only");
    let path = "/curvine-only";
    let client = ClientAddress::default();
    let status = fs.create(path, false)?;
    let block = fs.add_block(path, None, client.clone(), vec![], vec![], 0, None)?;
    fs.complete_file(
        path,
        None,
        status.block_size,
        vec![full_commit(&block, status.block_size)],
        &client.client_name,
        false,
        None,
    )?;

    let cleanup = fs.delete_locations(block.locs[0].worker_id)?;

    assert_eq!(cleanup.removed_block_ids, vec![block.block.id]);
    assert_eq!(cleanup.replication_block_ids, vec![block.block.id]);

    let after = fs.file_status(path)?;
    assert!(after.cv_exists());
    assert!(!after.ufs_exists());
    Ok(())
}

#[test]
fn incremental_report_invalidates_incomplete_full_report_session() -> CommonResult<()> {
    let _serial = master_fs_test_serial();
    let fs = new_fs(true, "full-block-report-invalidate-session");
    let path = "/full-block-report-invalidate-session.log";
    let addr = ClientAddress::default();
    let status = fs.create(path, false)?;

    let first = fs.add_block(path, None, addr.clone(), vec![], vec![], 0, None)?;
    let first_commit = CommitBlock {
        block_id: first.block.id,
        block_len: status.block_size,
        locations: vec![BlockLocation::with_id(100)],
    };
    let second = fs.add_block(
        path,
        None,
        addr.clone(),
        vec![first_commit],
        vec![],
        status.block_size,
        Some(first.block.clone()),
    )?;
    let second_commit = CommitBlock {
        block_id: second.block.id,
        block_len: status.block_size,
        locations: vec![BlockLocation::with_id(100)],
    };
    let third = fs.add_block(
        path,
        None,
        addr,
        vec![second_commit],
        vec![],
        status.block_size * 2,
        Some(second.block.clone()),
    )?;

    fs.block_report(
        BlockReportList {
            report_id: 0,
            batch_index: None,
            cluster_id: "curvine".into(),
            worker_id: 100,
            full_report: false,
            total_len: 0,
            blocks: vec![
                BlockReportInfo::new(
                    first.block.id,
                    BlockReportStatus::Finalized,
                    StorageType::Disk,
                    first.block.len,
                ),
                BlockReportInfo::new(
                    second.block.id,
                    BlockReportStatus::Finalized,
                    StorageType::Disk,
                    second.block.len,
                ),
                BlockReportInfo::new(
                    third.block.id,
                    BlockReportStatus::Finalized,
                    StorageType::Disk,
                    third.block.len,
                ),
            ],
        },
        None,
    )?;

    fs.block_report(
        BlockReportList {
            report_id: 0,
            batch_index: None,
            cluster_id: "curvine".into(),
            worker_id: 100,
            full_report: true,
            total_len: 2,
            blocks: vec![BlockReportInfo::new(
                first.block.id,
                BlockReportStatus::Finalized,
                StorageType::Disk,
                first.block.len,
            )],
        },
        None,
    )?;

    fs.block_report(
        BlockReportList {
            report_id: 0,
            batch_index: None,
            cluster_id: "curvine".into(),
            worker_id: 100,
            full_report: false,
            total_len: 0,
            blocks: vec![BlockReportInfo::new(
                second.block.id,
                BlockReportStatus::Finalized,
                StorageType::Disk,
                second.block.len,
            )],
        },
        None,
    )?;

    fs.block_report(
        BlockReportList {
            report_id: 0,
            batch_index: None,
            cluster_id: "curvine".into(),
            worker_id: 100,
            full_report: true,
            total_len: 2,
            blocks: vec![BlockReportInfo::new(
                third.block.id,
                BlockReportStatus::Finalized,
                StorageType::Disk,
                third.block.len,
            )],
        },
        None,
    )?;

    for _ in 0..50 {
        let blocks = fs.get_block_locations(path)?;
        let protected = blocks
            .block_locs
            .iter()
            .find(|block| block.block.id == second.block.id)
            .expect("second block metadata should remain");
        assert!(
            !protected.locs.is_empty(),
            "incremental report should protect block {} from stale full-report reconciliation",
            second.block.id
        );
        std::thread::sleep(Duration::from_millis(20));
    }

    Ok(())
}

#[test]
fn ttl_executor_deletes_nested_expired_inode() -> CommonResult<()> {
    let _serial = master_fs_test_serial();
    let fs = new_fs(true, "ttl-executor-nested-delete");
    let opts = CreateFileOptsBuilder::new()
        .create_parent(true)
        .ttl_ms(1)
        .ttl_action(TtlAction::Delete)
        .build();
    let status = fs.create_with_opts(
        "/ttl/a/b/file.log",
        opts,
        OpenFlags::new_create().set_overwrite(true),
    )?;
    fs.complete_file("/ttl/a/b/file.log", None, 0, vec![], "", false, None)?;

    std::thread::sleep(Duration::from_millis(10));
    let executor = InodeTtlExecutor::with_managers(fs.clone());
    let (processed, inode, _) = executor.execute_by_id(status.id)?;

    assert!(
        processed,
        "expired inode should be processed by TTL executor"
    );
    assert_eq!(inode.id(), status.id);
    assert!(
        fs.file_status("/ttl/a/b/file.log").is_err(),
        "TTL delete should remove the nested file path resolved from inode id"
    );

    Ok(())
}

// A missing inode must surface as a typed FileNotFound error; the TTL
// checker relies on this classification to skip benign warnings.
#[test]
fn ttl_executor_missing_inode_returns_file_not_found() -> CommonResult<()> {
    let _serial = master_fs_test_serial();
    let fs = new_fs(true, "ttl-executor-missing-inode");

    let opts = CreateFileOptsBuilder::new()
        .create_parent(true)
        .ttl_ms(1)
        .ttl_action(TtlAction::Delete)
        .build();
    let status = fs.create_with_opts(
        "/ttl/removed.log",
        opts,
        OpenFlags::new_create().set_overwrite(true),
    )?;
    fs.complete_file("/ttl/removed.log", None, 0, vec![], "", false, None)?;

    // Remove the inode before the TTL pass runs.
    fs.delete("/ttl/removed.log", false)?;

    let executor = InodeTtlExecutor::with_managers(fs.clone());
    let err = executor
        .execute_by_id(status.id)
        .expect_err("execute_by_id must fail once the inode is removed");
    assert!(
        matches!(err, FsError::FileNotFound(_)),
        "missing inodes must be classified as FileNotFound, got: {:?}",
        err
    );

    Ok(())
}

// TTL delete must not refresh the parent directory mtime, otherwise a
// directory with its own TTL is renewed after its child file is cleaned.
#[test]
fn ttl_executor_deletes_expired_directory_after_child_file() -> CommonResult<()> {
    let _serial = master_fs_test_serial();
    let fs = new_fs(true, "ttl-executor-dir-after-file");

    let dir_opts = MkdirOptsBuilder::new()
        .create_parent(true)
        .ttl_ms(1)
        .ttl_action(TtlAction::Delete)
        .build();
    let dir = fs.mkdir_with_opts("/ttl/expired-dir", dir_opts)?;

    let file_opts = CreateFileOptsBuilder::new()
        .ttl_ms(1)
        .ttl_action(TtlAction::Delete)
        .build();
    let file = fs.create_with_opts(
        "/ttl/expired-dir/file.log",
        file_opts,
        OpenFlags::new_create().set_overwrite(true),
    )?;
    fs.complete_file(
        "/ttl/expired-dir/file.log",
        None,
        0,
        vec![],
        "",
        false,
        None,
    )?;

    std::thread::sleep(Duration::from_millis(10));
    let dir_mtime_before_child_delete = fs.file_status("/ttl/expired-dir")?.mtime;
    let executor = InodeTtlExecutor::with_managers(fs.clone());

    let (file_processed, _, _) = executor.execute_by_id(file.id)?;
    assert!(
        file_processed,
        "expired child file should be processed by TTL executor"
    );
    assert!(
        fs.file_status("/ttl/expired-dir/file.log").is_err(),
        "TTL delete should remove the child file"
    );
    assert_eq!(
        fs.file_status("/ttl/expired-dir")?.mtime,
        dir_mtime_before_child_delete,
        "TTL child delete must not refresh an already-expired parent directory mtime"
    );

    let (dir_processed, inode, _) = executor.execute_by_id(dir.id)?;
    assert!(
        dir_processed,
        "expired directory should still be processed after its child file is deleted"
    );
    assert_eq!(inode.id(), dir.id);
    assert!(
        fs.file_status("/ttl/expired-dir").is_err(),
        "TTL delete should remove the expired directory, not only its child file"
    );

    Ok(())
}

// An expired directory must not take unexpired children with it. The
// directory stays until those children are gone, then the next TTL pass
// removes the empty directory.
#[test]
fn ttl_executor_skips_non_empty_expired_directory() -> CommonResult<()> {
    let _serial = master_fs_test_serial();
    let fs = new_fs(true, "ttl-executor-non-empty-dir");

    let dir_opts = MkdirOptsBuilder::new()
        .create_parent(true)
        .ttl_ms(1)
        .ttl_action(TtlAction::Delete)
        .build();
    let dir = fs.mkdir_with_opts("/ttl/live-children", dir_opts)?;

    let file_opts = CreateFileOptsBuilder::new()
        .ttl_ms(3_600_000)
        .ttl_action(TtlAction::Delete)
        .build();
    fs.create_with_opts(
        "/ttl/live-children/file.log",
        file_opts,
        OpenFlags::new_create().set_overwrite(true),
    )?;

    std::thread::sleep(Duration::from_millis(10));
    let dir_mtime = fs.file_status("/ttl/live-children")?.mtime;
    let executor = InodeTtlExecutor::with_managers(fs.clone());

    let (dir_processed, inode, _) = executor.execute_by_id(dir.id)?;
    assert!(
        !dir_processed,
        "expired directory with a live child must be deferred"
    );
    assert_eq!(inode.id(), dir.id);
    assert!(
        fs.file_status("/ttl/live-children/file.log").is_ok(),
        "unexpired child must survive the parent directory TTL"
    );
    assert_eq!(
        fs.file_status("/ttl/live-children")?.mtime,
        dir_mtime,
        "deferring a non-empty directory must not refresh its mtime"
    );

    fs.delete("/ttl/live-children/file.log", false)?;
    let (dir_processed, _, _) = executor.execute_by_id(dir.id)?;
    assert!(
        dir_processed,
        "expired directory should be deleted once it is empty"
    );
    assert!(
        fs.file_status("/ttl/live-children").is_err(),
        "empty expired directory should be removed on the following TTL pass"
    );

    Ok(())
}

// Directory TTL Free must still run when children are present. Free drops
// cached blocks and leaves the child file in place.
#[test]
fn ttl_executor_frees_child_blocks_of_expired_directory() -> CommonResult<()> {
    let _serial = master_fs_test_serial();
    let fs = new_fs(true, "ttl-executor-free-dir");

    let dir_opts = MkdirOptsBuilder::new()
        .create_parent(true)
        .ttl_ms(1)
        .ttl_action(TtlAction::Free)
        .build();
    let dir = fs.mkdir_with_opts("/ttl/free-dir", dir_opts)?;

    let client = ClientAddress::default();
    let file_path = "/ttl/free-dir/file.log";
    let status = fs.create_with_opts(
        file_path,
        CreateFileOptsBuilder::new()
            .ttl_ms(3_600_000)
            .ttl_action(TtlAction::Free)
            .build(),
        OpenFlags::new_create(),
    )?;
    let block = fs.add_block(file_path, None, client.clone(), vec![], vec![], 0, None)?;
    fs.complete_file(
        file_path,
        None,
        status.block_size,
        vec![full_commit(&block, status.block_size)],
        &client.client_name,
        false,
        None,
    )?;
    fs.set_attr(file_path, SetAttrOptsBuilder::new().ufs_mtime(1).build())?;
    assert!(
        !fs.get_block_locations(file_path)?.block_locs.is_empty(),
        "child file should have blocks before directory TTL free"
    );

    std::thread::sleep(Duration::from_millis(10));
    let executor = InodeTtlExecutor::with_managers(fs.clone());
    let (processed, inode, _) = executor.execute_by_id(dir.id)?;
    assert!(
        processed,
        "directory TTL Free should run while a child file is still present"
    );
    assert_eq!(inode.id(), dir.id);
    assert!(
        fs.file_status(file_path).is_ok(),
        "child file must remain after directory TTL Free"
    );
    assert!(
        fs.get_block_locations(file_path)?.block_locs.is_empty(),
        "directory TTL Free should drop the child file's cached blocks"
    );

    Ok(())
}

// Regression: TTL path resolution must not re-acquire the fs_dir read lock while
// already holding it. std::sync::RwLock is writer-preferring, so a reentrant read
// deadlocks once a writer is queued. This reproduces the 2026-07-08 freeze shape:
// a deep path resolved under continuous concurrent writers. It must complete
// within the timeout.
#[test]
fn ttl_path_resolution_no_reentrant_deadlock_under_writers() -> CommonResult<()> {
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::mpsc;

    let _serial = master_fs_test_serial();
    let fs = new_fs(true, "ttl-reentrant-deadlock");

    let mut deep_path = String::new();
    for level in 0..12 {
        deep_path.push_str(&format!("/d{}", level));
    }
    deep_path.push_str("/file.log");

    let opts = CreateFileOptsBuilder::new()
        .create_parent(true)
        .ttl_ms(1)
        .ttl_action(TtlAction::Delete)
        .build();
    let status = fs.create_with_opts(
        &deep_path,
        opts,
        OpenFlags::new_create().set_overwrite(true),
    )?;
    std::thread::sleep(Duration::from_millis(10));

    let stop = Arc::new(AtomicBool::new(false));
    let writer_fs = fs.clone();
    let writer_stop = stop.clone();
    let writer = std::thread::spawn(move || {
        let mut i = 0u64;
        while !writer_stop.load(Ordering::Relaxed) {
            let _ = writer_fs.mkdir(format!("/writer/{}", i), true);
            i += 1;
        }
    });

    let (tx, rx) = mpsc::channel();
    let exec_fs = fs.clone();
    let inode_id = status.id;
    let resolver = std::thread::spawn(move || {
        let executor = InodeTtlExecutor::with_managers(exec_fs);
        let _ = tx.send(executor.execute_by_id(inode_id));
    });

    let result = rx.recv_timeout(Duration::from_secs(10));
    stop.store(true, Ordering::Relaxed);
    let _ = writer.join();
    let _ = resolver.join();

    let (processed, inode, _) = result
        .expect("TTL path resolution deadlocked: no result within 10s under concurrent writers")?;
    assert!(processed, "expired inode should be processed");
    assert_eq!(inode.id(), status.id);
    assert!(
        fs.file_status(&deep_path).is_err(),
        "TTL delete should remove the deep path resolved from inode id"
    );

    Ok(())
}

#[test]
fn test_rename_posix_semantics() -> CommonResult<()> {
    let _serial = master_fs_test_serial();
    let fs = new_fs(true, "rename-posix");
    rename_posix_semantics(&fs)?;
    Ok(())
}

#[test]
fn test_rpc_retry_cache_for_idempotent_operations() -> CommonResult<()> {
    let _serial = master_fs_test_serial();
    let mut handler = new_handler();
    let fs = handler.clone_fs();

    create_file_retry(&mut handler).unwrap();
    add_block_retry(&fs).unwrap();
    complete_file_retry(&fs).unwrap();
    delete_file_retry(&mut handler).unwrap();
    rename_retry(&mut handler).unwrap();

    Ok(())
}

#[test]
fn test_filesystem_metadata_persistence_and_restore() -> CommonResult<()> {
    let _serial = master_fs_test_serial();
    // First phase: create metadata and persist to RocksDB
    let hash1 = {
        let fs = new_fs(true, "restore");
        fs.mkdir("/a", false)?;
        fs.mkdir("/x1/x2/x3", true)?;
        let hash = fs.sum_hash()?;
        drop(fs);
        hash
    }; // Scope ensures all resources are dropped before reopening DB

    // Second phase: restore from persisted metadata
    let fs = new_fs(false, "restore");
    fs.restore_from_rocksdb()?;

    assert!(fs.exists("/a")?);
    assert!(fs.exists("/x1/x2/x3")?);
    let hash2 = fs.sum_hash()?;
    assert_eq!(hash1, hash2);

    Ok(())
}

#[test]
fn test_filesystem_metadata_restore_with_full_journal_system_reopen() -> CommonResult<()> {
    let _serial = master_fs_test_serial();
    let test_name = format!("restore-full-{}", Utils::rand_str(6));
    let hash1 = {
        let (fs, js) = new_fs_with_journal(true, &test_name)?;
        fs.mkdir("/a", false)?;
        fs.mkdir("/x1/x2/x3", true)?;
        let hash = fs.sum_hash()?;
        drop(fs);
        js.shutdown();
        hash
    };

    let (fs, js) = reopen_fs_with_journal(false, &test_name)?;
    fs.restore_from_rocksdb()?;

    assert!(fs.exists("/a")?);
    assert!(fs.exists("/x1/x2/x3")?);
    assert_eq!(hash1, fs.sum_hash()?);

    drop(fs);
    js.shutdown();

    Ok(())
}

fn mkdir(fs: &MasterFilesystem) -> CommonResult<()> {
    let res1 = fs.mkdir("/a/b", false);
    assert!(res1.is_err());

    let _ = fs.mkdir("/a1", true)?;
    let _ = fs.mkdir("/a2", true)?;

    let res2 = fs.mkdir("/a3/b/c", true);
    assert!(res2.is_ok());

    // Verify directories exist after creation
    assert!(fs.exists("/a1")?);
    assert!(fs.exists("/a2")?);
    assert!(fs.exists("/a3")?);
    assert!(fs.exists("/a3/b")?);
    assert!(fs.exists("/a3/b/c")?);

    let list = fs.list_status("/")?;
    assert_eq!(list.len(), 3);

    fs.print_tree();

    Ok(())
}

#[test]
fn mkdir_inherits_setgid_parent_group_and_mode() -> CommonResult<()> {
    let _serial = master_fs_test_serial();
    let fs = new_fs(true, "mkdir-setgid-inherit");

    let parent_opts = MkdirOptsBuilder::new()
        .owner("parent-owner".to_string())
        .group("parent-group".to_string())
        .mode(0o2775)
        .build();
    fs.mkdir_with_opts("/parent", parent_opts)?;

    let child_opts = MkdirOptsBuilder::new()
        .owner("child-owner".to_string())
        .group("child-group".to_string())
        .mode(0o775)
        .build();
    fs.mkdir_with_opts("/parent/child", child_opts)?;

    let child = fs.file_status("/parent/child")?;
    assert_eq!("parent-group", child.group);
    assert_eq!(0o2000, child.mode & 0o2000);
    assert_eq!(0o775, child.mode & 0o777);

    Ok(())
}

#[test]
fn create_file_inherits_setgid_parent_group() -> CommonResult<()> {
    let _serial = master_fs_test_serial();
    let fs = new_fs(true, "create-file-setgid-inherit");

    let parent_opts = MkdirOptsBuilder::new()
        .owner("parent-owner".to_string())
        .group("parent-group".to_string())
        .mode(0o2775)
        .build();
    fs.mkdir_with_opts("/parent", parent_opts)?;

    let file_opts = CreateFileOptsBuilder::new()
        .owner("file-owner".to_string())
        .group("file-group".to_string())
        .build();
    fs.create_with_opts("/parent/file", file_opts, OpenFlags::new_create())?;

    let file = fs.file_status("/parent/file")?;
    assert_eq!("parent-group", file.group);
    assert_eq!(0, file.mode & 0o2000);

    Ok(())
}

#[test]
fn mkdir_recursive_parents_persist_owner_group() -> CommonResult<()> {
    let _serial = master_fs_test_serial();
    let fs = new_fs(true, "mkdir-recursive-owner-group");

    let opts = MkdirOptsBuilder::new()
        .create_parent(true)
        .owner("cli-owner".to_string())
        .group("cli-group".to_string())
        .build();
    fs.mkdir_with_opts("/owner/parent/child", opts)?;

    for path in ["/owner", "/owner/parent", "/owner/parent/child"] {
        let status = fs.file_status(path)?;
        assert_eq!("cli-owner", status.owner);
        assert_eq!("cli-group", status.group);
    }

    Ok(())
}

#[test]
fn create_file_recursive_parents_persist_owner_group() -> CommonResult<()> {
    let _serial = master_fs_test_serial();
    let fs = new_fs(true, "create-file-recursive-owner-group");

    let opts = CreateFileOptsBuilder::new()
        .create_parent(true)
        .owner("cli-owner".to_string())
        .group("cli-group".to_string())
        .build();
    fs.create_with_opts(
        "/owner/parent/file",
        opts,
        OpenFlags::new_create().set_overwrite(true),
    )?;

    for path in ["/owner", "/owner/parent"] {
        let status = fs.file_status(path)?;
        assert_eq!("cli-owner", status.owner);
        assert_eq!("cli-group", status.group);
    }
    let file_status = fs.file_status("/owner/parent/file")?;
    assert_eq!("cli-owner", file_status.owner);
    assert_eq!("cli-group", file_status.group);

    Ok(())
}

fn delete(fs: &MasterFilesystem) -> CommonResult<()> {
    let res1 = fs.delete("/a", false);
    assert!(res1.is_err());

    fs.mkdir("/a/b/c/d", true)?;

    // Verify directory structure exists before deletion
    assert!(fs.exists("/a")?);
    assert!(fs.exists("/a/b")?);
    assert!(fs.exists("/a/b/c")?);
    assert!(fs.exists("/a/b/c/d")?);

    fs.delete("/a/b/c", true)?;

    // Verify deletion results
    assert!(!fs.exists("/a/b/c")?);
    assert!(!fs.exists("/a/b/c/d")?);
    // Parent directories should still exist
    assert!(fs.exists("/a")?);
    assert!(fs.exists("/a/b")?);

    fs.print_tree();
    Ok(())
}

fn rename(fs: &MasterFilesystem) -> CommonResult<()> {
    // Test directory rename
    fs.mkdir("/a/b/c", true)?;
    println!("=== Before directory rename ===");
    fs.print_tree();

    // Verify original paths exist
    assert!(fs.exists("/a/b/c")?);
    assert!(fs.exists("/a/b")?);
    assert!(fs.exists("/a")?);

    // Execute rename operation
    fs.rename("/a/b/c", "/a/x", RenameFlags::empty())?;

    println!("=== After directory rename ===");
    fs.print_tree();

    // Verify rename results
    // Original path should not exist
    assert!(!fs.exists("/a/b/c")?);
    // New path should exist
    assert!(fs.exists("/a/x")?);
    // Parent directory should still exist
    assert!(fs.exists("/a")?);
    // Intermediate directory b should still exist (since rename only moved c)
    assert!(fs.exists("/a/b")?);

    // Test file rename
    fs.create("/a.txt", true)?;

    println!("=== Before file rename ===");
    fs.print_tree();

    // Verify original file exists
    assert!(fs.exists("/a.txt")?);

    // Execute file rename operation
    fs.rename("/a.txt", "/aaa.txt", RenameFlags::empty())?;

    println!("=== After file rename ===");
    fs.print_tree();

    // Verify file rename results
    // Original file should not exist
    assert!(!fs.exists("/a.txt")?);
    // New file should exist
    assert!(fs.exists("/aaa.txt")?);

    Ok(())
}

fn rename_posix_semantics(fs: &MasterFilesystem) -> CommonResult<()> {
    fs.mkdir("/a/b", true)?;

    // Test file rename to existing directory: POSIX rename must fail with EISDIR.
    fs.create("/a/1.log", true)?;

    let err = fs
        .rename("/a/1.log", "/a/b", RenameFlags::empty())
        .expect_err("rename file to directory must fail");
    assert!(matches!(err, FsError::IsADirectory(_)));
    assert!(fs.exists("/a/1.log")?);
    assert!(fs.exists("/a/b")?);
    assert!(!fs.exists("/a/b/1.log")?);

    // src file, dst file -> overwrite existing file.
    fs.create("/a/old.log", true)?;
    fs.create("/a/new.log", true)?;
    fs.rename("/a/old.log", "/a/new.log", RenameFlags::empty())?;
    assert!(!fs.exists("/a/old.log")?);
    assert!(fs.exists("/a/new.log")?);

    // src directory, dst empty directory -> overwrite empty directory.
    fs.mkdir("/a/src_dir", true)?;
    fs.create("/a/src_dir/child.txt", true)?;
    fs.mkdir("/a/empty_dir", true)?;
    fs.rename("/a/src_dir", "/a/empty_dir", RenameFlags::empty())?;
    assert!(!fs.exists("/a/src_dir")?);
    assert!(fs.exists("/a/empty_dir")?);
    assert!(fs.exists("/a/empty_dir/child.txt")?);

    // src directory, dst non-empty directory -> ENOTEMPTY.
    fs.mkdir("/a/rename_src", true)?;
    fs.create("/a/rename_src/file.txt", true)?;
    fs.mkdir("/a/rename_dst", true)?;
    fs.create("/a/rename_dst/keep.txt", true)?;

    let err = fs
        .rename("/a/rename_src", "/a/rename_dst", RenameFlags::empty())
        .expect_err("rename to non-empty directory must fail");
    assert!(matches!(err, FsError::DirNotEmpty(_)));
    assert!(fs.exists("/a/rename_src")?);
    assert!(fs.exists("/a/rename_src/file.txt")?);
    assert!(fs.exists("/a/rename_dst/keep.txt")?);
    assert!(!fs.exists("/a/rename_dst/rename_src")?);

    // src directory, dst file -> ENOTDIR.
    fs.mkdir("/a/dir_src", true)?;
    fs.create("/a/file_dst", true)?;
    let err = fs
        .rename("/a/dir_src", "/a/file_dst", RenameFlags::empty())
        .expect_err("rename directory to file must fail");
    assert!(matches!(err, FsError::NotADirectory(_)));
    assert!(fs.exists("/a/dir_src")?);
    assert!(fs.exists("/a/file_dst")?);

    // src directory -> dst under src: POSIX EINVAL.
    fs.mkdir("/a/rename_parent", true)?;
    let err = fs
        .rename(
            "/a/rename_parent",
            "/a/rename_parent/child",
            RenameFlags::empty(),
        )
        .expect_err("rename into subdirectory must fail");
    assert!(matches!(err, FsError::InvalidArgument(_)));
    assert!(fs.exists("/a/rename_parent")?);
    assert!(!fs.exists("/a/rename_parent/child")?);

    // same-path rename is a no-op for files and directories (including non-empty dirs).
    fs.create("/a/same_file.txt", true)?;
    fs.rename("/a/same_file.txt", "/a/same_file.txt", RenameFlags::empty())?;
    assert!(fs.exists("/a/same_file.txt")?);

    fs.mkdir("/a/same_empty_dir", true)?;
    fs.rename(
        "/a/same_empty_dir",
        "/a/same_empty_dir",
        RenameFlags::empty(),
    )?;
    assert!(fs.exists("/a/same_empty_dir")?);

    fs.mkdir("/a/same_full_dir", true)?;
    fs.create("/a/same_full_dir/child.txt", true)?;
    fs.rename("/a/same_full_dir", "/a/same_full_dir", RenameFlags::empty())?;
    assert!(fs.exists("/a/same_full_dir")?);
    assert!(fs.exists("/a/same_full_dir/child.txt")?);

    // RENAME_NOREPLACE: fail when dst exists, succeed when absent.
    fs.create("/a/noreplace_dst", true)?;
    fs.create("/a/noreplace_src", true)?;
    let err = fs
        .rename(
            "/a/noreplace_src",
            "/a/noreplace_dst",
            RenameFlags::NO_REPLACE,
        )
        .expect_err("no_replace must fail when dst exists");
    assert!(matches!(err, FsError::FileAlreadyExists(_)));
    assert!(fs.exists("/a/noreplace_src")?);
    assert!(fs.exists("/a/noreplace_dst")?);

    fs.rename(
        "/a/noreplace_src",
        "/a/noreplace_new",
        RenameFlags::NO_REPLACE,
    )?;
    assert!(!fs.exists("/a/noreplace_src")?);
    assert!(fs.exists("/a/noreplace_new")?);

    fs.create("/a/exchange_a", true)?;
    fs.create("/a/exchange_b", true)?;
    let id_a = fs.file_status("/a/exchange_a")?.id;
    let id_b = fs.file_status("/a/exchange_b")?.id;
    fs.rename("/a/exchange_a", "/a/exchange_b", RenameFlags::EXCHANGE)?;
    assert_eq!(fs.file_status("/a/exchange_a")?.id, id_b);
    assert_eq!(fs.file_status("/a/exchange_b")?.id, id_a);

    // EXCHANGE rejects src under dst (/a/b <-> /a would make /a its own descendant).
    fs.mkdir("/a/ex_parent", true)?;
    fs.mkdir("/a/ex_parent/child", true)?;
    let err = fs
        .rename("/a/ex_parent/child", "/a/ex_parent", RenameFlags::EXCHANGE)
        .expect_err("exchange with src under dst must fail");
    assert!(matches!(err, FsError::InvalidArgument(_)));
    assert!(fs.exists("/a/ex_parent")?);
    assert!(fs.exists("/a/ex_parent/child")?);

    // Cross-parent EXCHANGE between directory and file adjusts parent nlink.
    fs.mkdir("/a/ex_dir_parent", true)?;
    fs.mkdir("/a/ex_file_parent", true)?;
    fs.mkdir("/a/ex_dir_parent/dir_entry", true)?;
    fs.create("/a/ex_file_parent/file_entry", true)?;
    let dir_parent_nlink = fs.file_status("/a/ex_dir_parent")?.nlink;
    let file_parent_nlink = fs.file_status("/a/ex_file_parent")?.nlink;
    fs.rename(
        "/a/ex_dir_parent/dir_entry",
        "/a/ex_file_parent/file_entry",
        RenameFlags::EXCHANGE,
    )?;
    assert_eq!(
        fs.file_status("/a/ex_dir_parent")?.nlink,
        dir_parent_nlink - 1
    );
    assert_eq!(
        fs.file_status("/a/ex_file_parent")?.nlink,
        file_parent_nlink + 1
    );

    // Cross-parent EXCHANGE of non-empty directories keeps each subtree with its directory.
    let left_file = fs.create("/a/ex_left/dir/sub/file", true)?.id;
    let right_file = fs.create("/a/ex_right/dir/file", true)?.id;
    fs.rename("/a/ex_left/dir", "/a/ex_right/dir", RenameFlags::EXCHANGE)?;
    assert_eq!(fs.file_status("/a/ex_right/dir/sub/file")?.id, left_file);
    assert_eq!(fs.file_status("/a/ex_left/dir/file")?.id, right_file);

    // src symlink, dst symlink -> overwrite existing symlink and keep dst deletable.
    fs.symlink("nobody", "/a/symbolic", false, 0o777)?;
    fs.rename("/a/symbolic", "/a/asymbolic", RenameFlags::empty())?;
    assert!(!fs.exists("/a/symbolic")?);
    assert!(fs.exists("/a/asymbolic")?);

    fs.create("/a/object", true)?;
    fs.symlink("object", "/a/symbolic", false, 0o777)?;
    fs.rename("/a/symbolic", "/a/asymbolic", RenameFlags::empty())?;
    assert!(!fs.exists("/a/symbolic")?);
    assert!(fs.exists("/a/asymbolic")?);
    fs.delete("/a/asymbolic", false)?;
    assert!(!fs.exists("/a/asymbolic")?);
    fs.delete("/a/object", false)?;

    Ok(())
}

fn create_file(fs: &MasterFilesystem) -> CommonResult<()> {
    fs.mkdir("/test_dir/subdir", true)?;

    // Verify directory exists before file creation
    assert!(fs.exists("/test_dir/subdir")?);

    fs.create("/test_dir/subdir/file1.log", false)?;
    fs.create("/test_dir/subdir/file2.log", false)?;

    // Verify files exist after creation
    assert!(fs.exists("/test_dir/subdir/file1.log")?);
    assert!(fs.exists("/test_dir/subdir/file2.log")?);
    // Verify directory still exists
    assert!(fs.exists("/test_dir/subdir")?);

    fs.print_tree();

    // overwrite file
    let oldid = fs.file_status("/test_dir/subdir/file1.log")?.id;
    let opts = CreateFileOpts::with_create(false);
    fs.create_with_opts(
        "/test_dir/subdir/file1.log",
        opts.clone(),
        OpenFlags::new_create().set_overwrite(true),
    )?;
    assert_eq!(oldid, fs.file_status("/test_dir/subdir/file1.log")?.id);

    fs.print_tree();
    Ok(())
}

fn get_file_info(fs: &MasterFilesystem) -> CommonResult<()> {
    fs.create("/a/b/xx.log", true)?;
    fs.print_tree();

    let info = fs.file_status("/a/b/xx.log")?;
    println!("info = {:#?}", info);
    Ok(())
}

fn glob_status_with_glob(fs: &MasterFilesystem) -> CommonResult<()> {
    // test 1
    let list_1 = fs
        .glob_status("/*/*.log")
        .expect("list_1 failed to get status");
    assert_eq!(list_1.len(), 2, "Should find exactly 2 log files");

    // Sort for consistent ordering (if order not guaranteed)
    let mut sorted_list_1 = list_1.clone();
    sorted_list_1.sort_by(|a, b| a.name.cmp(&b.name));

    // Verify first file: /a/1.log
    assert_eq!(sorted_list_1[0].path, "/a/b1.log", "file path mismatch");
    assert_eq!(sorted_list_1[0].name, "b1.log", "file name mismatch");

    // Verify second file: /a/2.log
    assert_eq!(sorted_list_1[1].path, "/a/b2.log", "file path mismatch");
    assert_eq!(sorted_list_1[1].name, "b2.log", "file name mismatch");

    // test 2
    let list_2 = fs
        .glob_status("/a/[ac]2.*")
        .expect("list_2 failed to get status");
    assert_eq!(list_2.len(), 1, "Should find exactly 1 log files");

    // Sort for consistent ordering (if order not guaranteed)
    let mut sorted_list_2 = list_2.clone();
    sorted_list_2.sort_by(|a, b| a.name.cmp(&b.name));

    // Verify second file: /a/c2.txt
    assert_eq!(sorted_list_2[0].path, "/a/c2.txt", "file path mismatch");
    assert_eq!(sorted_list_2[0].name, "c2.txt", "file name mismatch");

    // test 3: /a/* matches direct children; glob_status expands matched dirs (e.g. /a/b -> xx.log).
    let list_3 = fs.glob_status("/a/*").expect("list_3 failed to get status");
    assert_eq!(
        list_3.len(),
        5,
        "Should find exactly 5 entries for /a/* glob"
    );
    // Sort for consistent ordering (if order not guaranteed)
    let mut sorted_list_3 = list_3.clone();
    sorted_list_3.sort_by(|a, b| a.name.cmp(&b.name));

    assert_eq!(sorted_list_3[0].path, "/a/b1.log", "file path mismatch");
    assert_eq!(sorted_list_3[0].name, "b1.log", "file name mismatch");

    assert_eq!(sorted_list_3[1].path, "/a/b2.log", "file path mismatch");
    assert_eq!(sorted_list_3[1].name, "b2.log", "file name mismatch");

    assert_eq!(sorted_list_3[2].path, "/a/c1.txt", "file path mismatch");
    assert_eq!(sorted_list_3[2].name, "c1.txt", "file name mismatch");

    assert_eq!(sorted_list_3[3].path, "/a/c2.txt", "file path mismatch");
    assert_eq!(sorted_list_3[3].name, "c2.txt", "file name mismatch");

    assert_eq!(sorted_list_3[4].path, "/a/b/xx.log", "file path mismatch");
    assert_eq!(sorted_list_3[4].name, "xx.log", "file name mismatch");

    // test 4: an unmatched `[` is not a valid pattern and is not a real name
    // either, so the glob endpoint reports it as missing.
    assert!(fs.glob_status("/a/[a").is_err());

    // `list_status` is literal: a pattern is just a (missing) file name.
    assert!(
        fs.list_status("/a/[ac]2.*").is_err(),
        "list_status must not expand patterns"
    );

    let list_5 = fs.glob_status("/*").expect("list_5 failed to get status");
    assert_eq!(list_5.len(), 11, "should find exactly 11 log files");

    Ok(())
}

fn list_status_without_glob(fs: &MasterFilesystem) -> CommonResult<()> {
    // Verify directories exist after creation
    assert!(fs.exists("/a1")?);
    assert!(fs.exists("/a2")?);
    assert!(fs.exists("/a3")?);
    assert!(fs.exists("/a3/b")?);
    assert!(fs.exists("/a3/b/c")?);

    let list = fs.list_status("/")?;
    assert_eq!(list.len(), 6);

    Ok(())
}

fn list_status(fs: &MasterFilesystem) -> CommonResult<()> {
    fs.create("/a/b1.log", true)?;
    fs.create("/a/b2.log", true)?;
    fs.create("/a/c1.txt", true)?;
    fs.create("/a/c2.txt", true)?;

    fs.mkdir("/a/d1", true)?;
    fs.mkdir("/a/d2", true)?;

    assert!(fs.mkdir("/a/b", false).is_err());

    fs.mkdir("/a1", true)?;
    fs.mkdir("/a2", true)?;

    assert!(fs.mkdir("/a3/b/c", true).is_ok());

    fs.print_tree();

    let _ = glob_status_with_glob(fs);
    let _ = list_status_without_glob(fs);
    Ok(())
}

#[test]
fn test_hardlink_to_dangling_symlink_inode() -> CommonResult<()> {
    // LTP link01 case 2: hard-link a symlink whose target does not exist.
    let _serial = master_fs_test_serial();
    let fs = new_fs(true, "link_dangling_symlink");
    fs.mkdir("/a", true)?;
    fs.symlink("object", "/a/symbolic", false, 0o777)?;
    assert!(fs.exists("/a/symbolic")?);
    assert!(!fs.exists("/a/object")?);

    fs.link("/a/symbolic", "/a/nick")?;
    assert!(fs.exists("/a/nick")?);

    let symlink = fs.file_status("/a/symbolic")?;
    let nick = fs.file_status("/a/nick")?;
    assert_eq!(symlink.id, nick.id);
    assert_eq!(symlink.nlink, 2);
    assert_eq!(nick.nlink, 2);
    assert_eq!(symlink.file_type, curvine_model::FileType::Link);
    assert_eq!(nick.file_type, curvine_model::FileType::Link);
    Ok(())
}

#[test]
fn test_hardlink_creation_and_nlink_counting() -> CommonResult<()> {
    let _serial = master_fs_test_serial();
    let fs = new_fs(true, "link_test");
    fs.mkdir("/a/b", true)?;
    fs.create("/a/b/file.log", true)?;
    fs.print_tree();
    fs.link("/a/b/file.log", "/a/b/file2.log")?;
    assert!(fs.exists("/a/b/file2.log")?);
    fs.print_tree();

    fs.link("/a/b/file.log", "/a/d/file.log")?;
    assert!(fs.exists("/a/d/file.log")?);
    fs.print_tree();

    let inode1 = fs.file_status("/a/b/file.log")?.id;
    let inode2 = fs.file_status("/a/b/file2.log")?.id;
    let inode3 = fs.file_status("/a/d/file.log")?.id;
    assert_eq!(inode1, inode2);
    assert_eq!(inode1, inode3);

    //update to check all linked file attr is same
    let time = LocalTime::mills() as i64;
    let opts = SetAttrOptsBuilder::new().mtime(time).build();
    fs.set_attr("/a/b/file2.log", opts)?;
    fs.print_tree();
    let mtime_t = fs.file_status("/a/b/file2.log")?.mtime;
    assert_eq!(mtime_t, fs.file_status("/a/b/file.log")?.mtime);
    assert_eq!(mtime_t, fs.file_status("/a/d/file.log")?.mtime);

    let nlink_t = fs.file_status("/a/b/file.log")?.nlink;
    assert_eq!(nlink_t, 3);
    let nlink_t = fs.file_status("/a/b/file2.log")?.nlink;
    assert_eq!(nlink_t, 3);
    let nlink_t = fs.file_status("/a/d/file.log")?.nlink;
    assert_eq!(nlink_t, 3);

    fs.delete("/a/b/file.log", true)?;
    assert!(!fs.exists("/a/b/file.log")?);
    assert!(fs.exists("/a/b/file2.log")?);
    assert!(fs.exists("/a/d/file.log")?);
    fs.print_tree();

    let nlink_t = fs.file_status("/a/b/file2.log")?.nlink;
    assert_eq!(nlink_t, 2);
    let nlink_t = fs.file_status("/a/d/file.log")?.nlink;
    assert_eq!(nlink_t, 2);

    //rename file2.log
    fs.rename("/a/b/file2.log", "/a/b/file3.log", RenameFlags::empty())?;
    assert!(!fs.exists("/a/b/file2.log")?);
    assert!(fs.exists("/a/b/file3.log")?);
    fs.print_tree();

    Ok(())
}

/// Special inodes (fifo/socket/device) are hard-linkable like regular files.
/// The second link goes through a hard-link name (FileEntry source), and the
/// leader must agree with a journal replay on nlink and file type.
#[test]
fn test_hardlink_special_file_types_and_replay() -> CommonResult<()> {
    let _serial = master_fs_test_serial();
    let (fs, js, loader, _js2, fs2) = setup_pair("link_special");

    for (path, file_type) in [
        ("/fifo", curvine_model::FileType::Fifo),
        ("/socket", curvine_model::FileType::Socket),
    ] {
        let opts = CreateFileOptsBuilder::new().file_type(file_type).build();
        fs.create_with_opts(path, opts, OpenFlags::new_create())?;
    }

    fs.link("/fifo", "/fifo2")?;
    fs.link("/fifo2", "/fifo3")?;
    fs.link("/socket", "/socket2")?;
    replay_all_then_duplicate_last(&js, &loader)?;

    for (f, tag) in [(&fs, "leader"), (&fs2, "replay")] {
        for path in ["/fifo", "/fifo2", "/fifo3"] {
            let st = f.file_status(path)?;
            assert_eq!(st.nlink, 3, "{tag} {path} nlink");
            assert_eq!(
                st.file_type,
                curvine_model::FileType::Fifo,
                "{tag} {path} type"
            );
        }
        let socket = f.file_status("/socket2")?;
        assert_eq!(socket.nlink, 2, "{tag} socket nlink");
        assert_eq!(socket.file_type, curvine_model::FileType::Socket);
    }

    fs.delete("/fifo", false)?;
    assert!(!fs.exists("/fifo")?);
    assert_eq!(fs.file_status("/fifo2")?.nlink, 2);
    Ok(())
}

fn state(fs: &MasterFilesystem) -> CommonResult<()> {
    fs.mkdir("/a/b", true)?;
    fs.mkdir("/a/c", true)?;
    fs.create("/a/file/1.log", true)?;
    fs.create("/a/file/2.log", true)?;

    fs.create("/a/rename/old.log", true)?;
    fs.rename("/a/rename/old.log", "/a/c/new.log", RenameFlags::empty())?;
    fs.delete("/a/file/2.log", true)?;

    fs.print_tree();
    let fs_dir = fs.fs_dir.read();
    let mem_hash = fs_dir.root_dir().sum_hash()?;

    let state_tree = fs_dir.create_tree()?;
    state_tree.print_tree();
    let state_hash = state_tree.sum_hash()?;

    println!("mem_hash = {}, state_hash = {}", mem_hash, state_hash);
    assert_eq!(mem_hash, state_hash);

    Ok(())
}

fn run_async_rpc(handler: &MasterHandler, msg: Message) -> CommonResult<Message> {
    let rt = AsyncRuntime::single();
    Ok(rt.block_on(handler.async_handle(msg))?)
}

fn create_file_retry(handler: &mut MasterHandler) -> CommonResult<()> {
    let req = CreateFileRequest {
        path: "/create_file_retry.log".to_string(),
        flags: OpenFlags::new_create().value(),
        ..Default::default()
    };
    let req_id = Utils::req_id();

    let build_msg = || {
        Builder::new_rpc(RpcCode::CreateFile)
            .req_id(req_id)
            .proto_header(req.clone())
            .build()
    };

    assert!(handler.get_req_cache(req_id).is_none());

    let response = run_async_rpc(handler, build_msg())?;
    assert!(response.is_success(), "{}", response.to_error_msg());
    assert_eq!(
        handler.get_req_cache(req_id).unwrap(),
        OperationStatus::Success
    );
    let is_retry = handler.check_is_retry(req_id)?;
    assert!(is_retry);

    // Retry request is normal
    let response = run_async_rpc(handler, build_msg())?;
    assert!(response.is_success(), "{}", response.to_error_msg());

    Ok(())
}

fn add_block_retry(fs: &MasterFilesystem) -> CommonResult<()> {
    let path = "/add_block_retry.log";
    let addr = ClientAddress::default();
    let status = fs.create(path, false).unwrap();

    let b1 = fs
        .add_block(path, None, addr.clone(), vec![], vec![], 0, None)
        .unwrap();
    let b2 = fs
        .add_block(path, None, addr.clone(), vec![], vec![], 0, None)
        .unwrap();

    assert_eq!(b1.block.id, b2.block.id);

    let locs = fs.get_block_locations(path).unwrap();
    println!("locs = {:?}", locs);
    assert_eq!(locs.block_locs.len(), 1);

    // Get the first block info to use as last_block parameter
    let first_block = b1.block.clone();

    let commit = CommitBlock {
        block_id: first_block.id,
        block_len: status.block_size,
        locations: vec![BlockLocation {
            worker_id: b1.locs[0].worker_id,
            storage_type: Default::default(),
        }],
    };

    // Add second block with first block as last_block parameter
    let b1 = fs
        .add_block(
            path,
            None,
            addr.clone(),
            vec![commit.clone()],
            vec![],
            status.block_size,
            Some(first_block.clone()), // Specify we want block after first_block
        )
        .unwrap();
    let b2 = fs
        .add_block(
            path,
            None,
            addr.clone(),
            vec![commit],
            vec![],
            status.block_size,
            Some(first_block), // Retry with same parameters (should return b1)
        )
        .unwrap();
    assert_eq!(b1.block.id, b2.block.id);

    let locs = fs.get_block_locations(path).unwrap();
    println!("locs = {:?}", locs);
    assert_eq!(locs.block_locs.len(), 2);

    Ok(())
}

fn complete_file_retry(fs: &MasterFilesystem) -> CommonResult<()> {
    let path = "/complete_file_retry.log";
    let addr = ClientAddress::default();
    fs.create(path, false)?;

    let b1 = fs.add_block(path, None, addr.clone(), vec![], vec![], 0, None)?;

    let commit = CommitBlock {
        block_id: b1.block.id,
        block_len: b1.block.len,
        locations: vec![BlockLocation {
            worker_id: b1.locs[0].worker_id,
            storage_type: Default::default(),
        }],
    };

    let f1 = fs.complete_file(
        path,
        None,
        b1.block.len,
        vec![commit.clone()],
        &addr.client_name,
        false,
        None,
    );
    assert!(f1.is_ok());

    let f2 = fs.complete_file(
        path,
        None,
        b1.block.len,
        vec![commit.clone()],
        &addr.client_name,
        false,
        None,
    );
    assert!(f2.is_ok());

    let status = fs.file_status(path)?;
    println!("status = {:?}", status);
    assert!(status.is_complete);

    Ok(())
}

#[test]
fn delete_request_skip_trash_controls_recycle_bin() -> CommonResult<()> {
    let _serial = master_fs_test_serial();
    let handler = new_handler_with_conf("trash-skip", |conf| conf.master.trash_enabled = true);
    let fs = handler.clone_fs();

    fs.create("/skip.log", true)?;
    let res = rpc_delete(&handler, "/skip.log", Some(true))?;
    assert!(!res.trashed.unwrap_or(false));
    assert!(fs.get_block_locations("/skip.log").is_err());
    assert!(fs.list_options("/.Trash", Default::default()).is_err());

    fs.create("/soft.log", true)?;
    let res = rpc_delete(&handler, "/soft.log", Some(false))?;
    assert!(res.trashed.unwrap_or(false));
    assert!(fs.get_block_locations("/soft.log").is_err());
    assert_eq!(fs.list_trash()?.len(), 1);

    Ok(())
}

#[test]
fn trash_rpc_list_restore_empty() -> CommonResult<()> {
    let _serial = master_fs_test_serial();
    let handler =
        new_handler_with_active_master("trash-rpc", |conf| conf.master.trash_enabled = true);
    let fs = handler.clone_fs();

    fs.create("/rpc/a.log", true)?;
    let del_msg = Builder::new_rpc(RpcCode::Delete)
        .proto_header(DeleteRequest {
            path: "/rpc/a.log".to_string(),
            recursive: false,
            skip_trash: Some(false),
            async_delete: None,
        })
        .build();
    let del_rep = run_async_rpc(&handler, del_msg)?;
    assert!(del_rep.is_success(), "{}", del_rep.to_error_msg());

    let list_msg = Builder::new_rpc(RpcCode::ListTrash)
        .proto_header(ListTrashRequest::default())
        .build();
    let mut list_ctx = RpcContext::new(&list_msg);
    let list_rep = handler
        .list_trash(&mut list_ctx)?
        .parse_header::<ListTrashResponse>()?;
    assert_eq!(list_rep.entries.len(), 1);
    let entry = &list_rep.entries[0];
    assert_eq!(entry.origin, "/rpc/a.log");
    assert!(entry.delete_ms > 0);
    assert_eq!(entry.status.path, entry.path);

    let restore_msg = Builder::new_rpc(RpcCode::RestoreTrash)
        .proto_header(RestoreTrashRequest {
            path: entry.path.clone(),
            dst: None,
            overwrite: Some(false),
        })
        .build();
    let restore_rep = run_async_rpc(&handler, restore_msg)?;
    assert!(restore_rep.is_success(), "{}", restore_rep.to_error_msg());
    let restore_rep: RestoreTrashResponse = restore_rep.parse_header()?;
    assert_eq!(restore_rep.dst.as_deref(), Some("/rpc/a.log"));
    assert_eq!(
        restore_rep
            .status
            .as_ref()
            .map(|status| status.path.as_str()),
        Some("/rpc/a.log")
    );
    assert!(fs.get_block_locations("/rpc/a.log").is_ok());
    assert!(fs.list_trash()?.is_empty());

    fs.create("/rpc/b.log", true)?;
    let del_msg = Builder::new_rpc(RpcCode::Delete)
        .proto_header(DeleteRequest {
            path: "/rpc/b.log".to_string(),
            recursive: false,
            skip_trash: Some(false),
            async_delete: None,
        })
        .build();
    let del_rep = run_async_rpc(&handler, del_msg)?;
    assert!(del_rep.is_success(), "{}", del_rep.to_error_msg());

    // A client that predates the `wait` field omits it and must keep the
    // blocking contract with real reclaimed counts.
    let empty_msg = Builder::new_rpc(RpcCode::EmptyTrash)
        .proto_header(EmptyTrashRequest { wait: None })
        .build();
    let empty_rep = run_async_rpc(&handler, empty_msg)?;
    assert!(empty_rep.is_success(), "{}", empty_rep.to_error_msg());
    let empty_rep: EmptyTrashResponse = empty_rep.parse_header()?;
    assert_eq!(empty_rep.res.inodes, 1);
    assert!(fs.list_trash()?.is_empty());

    Ok(())
}

#[test]
fn trash_rpc_empty_async_acknowledges_and_purges_later() -> CommonResult<()> {
    let _serial = master_fs_test_serial();
    let handler = new_handler_with_active_master("trash-empty-async", |conf| {
        conf.master.trash_enabled = true
    });
    let fs = handler.clone_fs();

    fs.create("/async-empty/a.log", true)?;
    fs.create("/async-empty/b.log", true)?;
    fs.delete_with_mode("/async-empty", true, DeleteMode::Default)?;

    let empty_msg = Builder::new_rpc(RpcCode::EmptyTrash)
        .proto_header(EmptyTrashRequest { wait: Some(false) })
        .build();
    let empty_rep = run_async_rpc(&handler, empty_msg)?;
    assert!(empty_rep.is_success(), "{}", empty_rep.to_error_msg());
    let empty_rep: EmptyTrashResponse = empty_rep.parse_header()?;

    // The call only renames the entry into the purger lane.
    assert_eq!(empty_rep.accepted(), 1);
    assert_eq!(empty_rep.res.inodes, 0);
    assert!(fs.list_trash()?.is_empty());
    assert!(
        fs.get_block_locations("/async-empty/a.log").is_err(),
        "the path is gone at once"
    );

    // The background purger reclaims the staged entry on its next cycle.
    let drained = fs
        .drain_pending_trash()?
        .expect("the master must stay active");
    assert_eq!(drained.inodes, 2);
    assert_eq!(fs.get_file_counts().1, 0);

    Ok(())
}

#[test]
fn trash_rpc_list_paginates() -> CommonResult<()> {
    let _serial = master_fs_test_serial();
    let handler = new_handler_with_conf("trash-page", |conf| conf.master.trash_enabled = true);
    let fs = handler.clone_fs();

    for i in 0..250 {
        let path = format!("/page/f{}.log", i);
        fs.create(&path, true)?;
        fs.delete_with_mode(&path, false, DeleteMode::Default)?;
    }
    let expected: Vec<String> = fs.list_trash()?.into_iter().map(|e| e.path).collect();
    assert_eq!(expected.len(), 250);

    let mut seen = Vec::new();
    let mut page_token: Option<String> = None;
    let mut pages = 0;
    loop {
        pages += 1;
        assert!(pages <= 3);

        let msg = Builder::new_rpc(RpcCode::ListTrash)
            .proto_header(ListTrashRequest {
                page_token: page_token.clone(),
                page_size: Some(100),
            })
            .build();
        let mut ctx = RpcContext::new(&msg);
        let rep = handler
            .list_trash(&mut ctx)?
            .parse_header::<ListTrashResponse>()?;
        assert!(!rep.entries.is_empty());
        assert!(rep.entries.len() <= 100);
        seen.extend(rep.entries.into_iter().map(|e| e.path));

        match rep.next_page_token.filter(|token| !token.is_empty()) {
            Some(token) => page_token = Some(token),
            None => break,
        }
    }
    assert_eq!(pages, 3);
    assert_eq!(seen, expected);

    // Page sizes below the minimum are clamped so a listing cannot degenerate
    // into one RPC per entry.
    let msg = Builder::new_rpc(RpcCode::ListTrash)
        .proto_header(ListTrashRequest {
            page_token: None,
            page_size: Some(1),
        })
        .build();
    let mut ctx = RpcContext::new(&msg);
    let rep = handler
        .list_trash(&mut ctx)?
        .parse_header::<ListTrashResponse>()?;
    assert_eq!(rep.entries.len(), 100);
    assert!(rep.next_page_token.is_some());

    let msg = Builder::new_rpc(RpcCode::ListTrash)
        .proto_header(ListTrashRequest {
            page_token: Some("invalid-token".to_string()),
            page_size: Some(100),
        })
        .build();
    let mut ctx = RpcContext::new(&msg);
    assert!(handler.list_trash(&mut ctx).is_err());

    Ok(())
}

#[test]
fn trash_rpc_dispatches_through_async_handler() -> CommonResult<()> {
    let _serial = master_fs_test_serial();
    let handler =
        new_handler_with_active_master("trash-dispatch", |conf| conf.master.trash_enabled = true);
    let fs = handler.clone_fs();

    fs.create("/dispatch/a.log", true)?;
    let delete_msg = Builder::new_rpc(RpcCode::Delete)
        .proto_header(DeleteRequest {
            path: "/dispatch/a.log".to_string(),
            recursive: false,
            skip_trash: Some(false),
            async_delete: None,
        })
        .build();
    let delete_rep = run_async_rpc(&handler, delete_msg)?;
    assert!(delete_rep.is_success(), "{}", delete_rep.to_error_msg());

    // Drive ListTrash through the real dispatch path so the RpcCode branch,
    // header parsing and response encoding are covered, not just the handler
    // method.
    let list_msg = Builder::new_rpc(RpcCode::ListTrash)
        .proto_header(ListTrashRequest::default())
        .build();
    let list_rep = run_async_rpc(&handler, list_msg)?;
    assert!(list_rep.is_success(), "{}", list_rep.to_error_msg());
    let list_rep: ListTrashResponse = list_rep.parse_header()?;
    assert_eq!(list_rep.entries.len(), 1);
    let entry = &list_rep.entries[0];
    assert_eq!(entry.origin, "/dispatch/a.log");

    let restore_msg = Builder::new_rpc(RpcCode::RestoreTrash)
        .proto_header(RestoreTrashRequest {
            path: entry.path.clone(),
            dst: None,
            overwrite: Some(false),
        })
        .build();
    let restore_rep = run_async_rpc(&handler, restore_msg)?;
    assert!(restore_rep.is_success(), "{}", restore_rep.to_error_msg());
    let restore_rep: RestoreTrashResponse = restore_rep.parse_header()?;
    assert_eq!(restore_rep.dst.as_deref(), Some("/dispatch/a.log"));
    assert!(fs.get_block_locations("/dispatch/a.log").is_ok());
    assert!(fs.list_trash()?.is_empty());

    fs.create("/dispatch/b.log", true)?;
    fs.delete_with_mode("/dispatch/b.log", false, DeleteMode::Default)?;
    let empty_msg = Builder::new_rpc(RpcCode::EmptyTrash)
        .proto_header(EmptyTrashRequest { wait: Some(true) })
        .build();
    let empty_rep = run_async_rpc(&handler, empty_msg)?;
    assert!(empty_rep.is_success(), "{}", empty_rep.to_error_msg());
    let empty_rep: EmptyTrashResponse = empty_rep.parse_header()?;
    assert_eq!(empty_rep.res.inodes, 1);
    assert!(fs.list_trash()?.is_empty());

    Ok(())
}

#[test]
fn create_leader_snapshot_rpc_is_dispatched_and_requires_journal() -> CommonResult<()> {
    let _serial = master_fs_test_serial();
    let handler = new_handler_with_active_master("leader-snapshot-no-journal", |_| {});

    let msg = Builder::new_rpc(RpcCode::CreateLeaderSnapshot)
        .proto_header(CreateLeaderSnapshotRequest { force: false })
        .build();
    let rep = handler.handle(&msg)?;

    assert!(!rep.is_success());
    assert!(
        rep.to_error_msg().contains("journal.enable"),
        "unexpected error: {}",
        rep.to_error_msg()
    );

    Ok(())
}

#[test]
fn create_leader_snapshot_rpc_returns_the_checkpoint_metadata() -> CommonResult<()> {
    let _serial = master_fs_test_serial();
    let handler = new_handler_with_active_master("leader-snapshot-journal", |conf| {
        conf.testing = true;
        conf.journal.enable = true;
    });

    let msg = Builder::new_rpc(RpcCode::CreateLeaderSnapshot)
        .proto_header(CreateLeaderSnapshotRequest { force: false })
        .build();
    let rep = handler.handle(&msg)?;
    assert!(rep.is_success(), "{}", rep.to_error_msg());

    let rep: CreateLeaderSnapshotResponse = rep.parse_header()?;
    assert!(
        std::path::Path::new(&rep.dir).exists(),
        "the checkpoint must stay on disk: {}",
        rep.dir
    );

    Ok(())
}

#[test]
fn create_leader_snapshot_rpc_is_rejected_on_a_standby_master() -> CommonResult<()> {
    let _serial = master_fs_test_serial();
    let handler = new_standby_handler("leader-snapshot-standby");

    let msg = Builder::new_rpc(RpcCode::CreateLeaderSnapshot)
        .proto_header(CreateLeaderSnapshotRequest { force: false })
        .build();
    let rep = handler.handle(&msg)?;

    assert!(!rep.is_success());
    assert!(
        rep.to_error_msg().contains("Not a leader master"),
        "unexpected error: {}",
        rep.to_error_msg()
    );

    Ok(())
}

#[test]
fn ufs_replay_status_rpc_is_dispatched() -> CommonResult<()> {
    let _serial = master_fs_test_serial();
    let handler = new_handler_with_active_master("ufs-replay-status", |_| {});

    let msg = Builder::new_rpc(RpcCode::UfsReplayStatus)
        .proto_header(UfsReplayStatusRequest {})
        .build();
    let rep = handler.handle(&msg)?;
    assert!(rep.is_success(), "{}", rep.to_error_msg());

    // Read the way the client does, which also refuses a response that leaves
    // out a field the master must always set.
    let rep: UfsReplayStatusResponse = rep.parse_header()?;
    let status = ProtoUtils::ufs_replay_status_from_pb(rep.status)?;
    assert_eq!(status.applied, 0);
    assert_eq!(status.ufs_applied, 0);
    assert!(status.skip_indexes.is_empty());
    assert!(status.failing.is_none());

    Ok(())
}

#[test]
fn ufs_replay_skip_rpc_is_dispatched_and_validates_the_request() -> CommonResult<()> {
    let _serial = master_fs_test_serial();
    let handler = new_handler_with_active_master("ufs-replay-skip", |_| {});

    // The index list is `repeated`, so it can arrive empty. The replayer
    // refuses that as an invalid argument, which also proves the code reached
    // it instead of the unsupported-operation fallback.
    let skip = Builder::new_rpc(RpcCode::UfsReplaySkip)
        .proto_header(UfsReplaySkipRequest {
            indexes: vec![],
            force: None,
        })
        .build();
    let unskip = Builder::new_rpc(RpcCode::UfsReplayUnskip)
        .proto_header(UfsReplayUnskipRequest { indexes: vec![] })
        .build();
    for msg in [skip, unskip] {
        let rep = handler.handle(&msg)?;

        assert!(!rep.is_success());
        let err = rep.check_error_ext::<FsError>().unwrap_err();
        assert!(
            matches!(err, FsError::InvalidArgument(_)),
            "unexpected error: {:?}",
            err
        );
        assert!(
            err.to_string().contains("no journal index given"),
            "unexpected error: {}",
            err
        );
    }

    Ok(())
}

#[test]
fn ufs_replay_skip_rpc_guards_registers_and_withdraws_an_owed_index() -> CommonResult<()> {
    let _serial = master_fs_test_serial();
    let (handler, js) = new_handler_and_journal("ufs-replay-skip-owed", |_| {}, true);
    let loader = js.journal_loader();

    // One committed entry stays owed, (ufs_applied, applied] = (0, 1]: the
    // background replayer is retired first, or it would consume the entry.
    loader.ufs_loader().stop();
    js.append_committed_entry_for_test(Entry {
        index: 1,
        term: 1,
        ..Default::default()
    })
    .unwrap();
    AsyncRuntime::single()
        .block_on(loader.role_change(StateRole::Leader))
        .unwrap();

    let skip = |force: Option<bool>| {
        let msg = Builder::new_rpc(RpcCode::UfsReplaySkip)
            .proto_header(UfsReplaySkipRequest {
                indexes: vec![1],
                force,
            })
            .build();
        handler.handle(&msg)
    };

    // A client that predates `force` does not send it. It gets the guarded
    // skip: entry 1 is owed, but the replayer is not failing on it.
    for unforced in [None, Some(false)] {
        let rep = skip(unforced)?;
        assert!(!rep.is_success());
        let err = rep.check_error_ext::<FsError>().unwrap_err();
        assert!(
            matches!(err, FsError::InvalidArgument(_)),
            "unexpected error: {:?}",
            err
        );
        assert!(
            err.to_string().contains("not failing on any entry"),
            "unexpected error: {}",
            err
        );
    }

    let rep = skip(Some(true))?;
    assert!(rep.is_success(), "{}", rep.to_error_msg());
    let rep: UfsReplaySkipResponse = rep.parse_header()?;
    let result = ProtoUtils::ufs_replay_skip_result_from_pb(rep)?;
    assert!(result.status.is_leader);
    assert_eq!(result.status.applied, 1);
    assert_eq!(result.status.ufs_applied, 0);
    assert_eq!(result.status.skip_indexes, vec![1]);
    // The named entry is described: this one owes the UFS nothing.
    assert_eq!(result.entries.len(), 1);
    assert_eq!(result.entries[0].index, 1);
    assert!(result.entries[0].ops.is_empty());
    assert_eq!(result.entries[0].error, None);

    let msg = Builder::new_rpc(RpcCode::UfsReplayUnskip)
        .proto_header(UfsReplayUnskipRequest {
            indexes: vec![1, 9],
        })
        .build();
    let rep = handler.handle(&msg)?;
    assert!(rep.is_success(), "{}", rep.to_error_msg());
    let rep: UfsReplayUnskipResponse = rep.parse_header()?;
    let result = ProtoUtils::ufs_replay_unskip_result_from_pb(rep)?;
    assert_eq!(result.withdrawn, vec![1]);
    assert_eq!(result.not_registered, vec![9]);
    assert!(result.status.skip_indexes.is_empty());
    assert_eq!(result.status.ufs_applied, 0);

    Ok(())
}

#[test]
fn ufs_replay_skip_and_unskip_rpcs_are_rejected_on_a_standby_master() -> CommonResult<()> {
    let _serial = master_fs_test_serial();
    let handler = new_standby_handler("ufs-replay-skip-standby");

    let skip = Builder::new_rpc(RpcCode::UfsReplaySkip)
        .proto_header(UfsReplaySkipRequest {
            indexes: vec![1],
            force: Some(true),
        })
        .build();
    let unskip = Builder::new_rpc(RpcCode::UfsReplayUnskip)
        .proto_header(UfsReplayUnskipRequest { indexes: vec![1] })
        .build();
    for msg in [skip, unskip] {
        let rep = handler.handle(&msg)?;

        assert!(!rep.is_success());
        assert!(
            rep.to_error_msg().contains("Not a leader master"),
            "unexpected error: {}",
            rep.to_error_msg()
        );
    }

    Ok(())
}

#[test]
fn restore_trash_overwrite_releases_replaced_blocks() -> CommonResult<()> {
    let _serial = master_fs_test_serial();
    let handler = new_handler_with_conf("trash-restore-overwrite", |conf| {
        conf.master.trash_enabled = true
    });
    let fs = handler.clone_fs();

    fs.create("/overwrite/a.log", true)?;
    fs.delete_with_mode("/overwrite/a.log", false, DeleteMode::Default)?;
    let entry = fs.list_trash()?.remove(0);

    // The destination that gets replaced owns a committed block on the test
    // worker, so an overwrite restore has blocks to reclaim.
    fs.create("/overwrite/a.log", true)?;
    let replaced = fs.add_block(
        "/overwrite/a.log",
        None,
        ClientAddress::default(),
        vec![],
        vec![],
        0,
        None,
    )?;
    let replaced_block = replaced.block.id;
    let worker_address = replaced.locs[0].clone();
    fs.fs_dir.write().add_block_location(
        replaced_block,
        BlockLocation::with_id(worker_address.worker_id),
    )?;
    fs.complete_file(
        "/overwrite/a.log",
        None,
        1,
        vec![CommitBlock {
            block_id: replaced_block,
            block_len: 1,
            locations: vec![BlockLocation::with_id(worker_address.worker_id)],
        }],
        "",
        false,
        None,
    )?;

    let restored = fs.restore_trash(&entry.path, Some("/overwrite/a.log"), true)?;
    assert_eq!(restored.dst, "/overwrite/a.log");
    assert!(
        restored.replaced.is_some(),
        "overwrite restore must report the replaced entry"
    );

    // The replaced entry left the namespace, so remove_blocks is the only
    // place that reclaims its blocks; assert the worker delete was queued.
    let heartbeat = Builder::new_rpc(RpcCode::WorkerHeartbeat)
        .proto_header(WorkerHeartbeatRequest {
            cluster_id: ClusterConf::format().cluster_id,
            worker_id: worker_address.worker_id,
            fs_ctime: 0,
            address: ProtoUtils::worker_address_to_pb(&worker_address),
            failed_dirs: 0,
            status: HeartbeatStatus::Running.into(),
            software_version: String::new(),
            ..Default::default()
        })
        .build();
    let mut heartbeat_ctx = RpcContext::new(&heartbeat);
    let heartbeat_rep: WorkerHeartbeatResponse = handler
        .worker_heartbeat(&mut heartbeat_ctx)?
        .parse_header()?;
    let pending: HashSet<i64> = ProtoUtils::worker_cmd_from_pb(heartbeat_rep.cmds)
        .into_iter()
        .flat_map(|cmd| match cmd {
            WorkerCommand::DeleteBlock(cmd) => cmd.blocks,
        })
        .collect();
    assert!(
        pending.contains(&replaced_block),
        "block {replaced_block} was not queued for removal: {pending:?}"
    );

    Ok(())
}

#[test]
fn restore_trash_checks_the_effective_destination_mount() -> CommonResult<()> {
    let _serial = master_fs_test_serial();
    let handler = new_handler_with_conf("trash-restore-mount", |conf| {
        conf.master.trash_enabled = true
    });
    let fs = handler.clone_fs();

    for (cv_path, write_type) in [
        ("/cache-mode", WriteType::CacheMode),
        ("/fs-mode", WriteType::FsMode),
    ] {
        mount_for_test(&handler, cv_path, write_type)?;
    }

    fs.create("/data/a.log", true)?;
    fs.delete_with_mode("/data/a.log", false, DeleteMode::Default)?;
    let entry = fs.list_trash()?.remove(0);

    let err = handler
        .restore_trash0(
            1,
            RestoreTrashRequest {
                path: entry.path.clone(),
                dst: Some("/cache-mode/a.log".to_string()),
                overwrite: Some(false),
            },
        )
        .unwrap_err();
    assert!(matches!(err, FsError::Unsupported(_)), "got {err:?}");

    let err = handler
        .restore_trash0(
            2,
            RestoreTrashRequest {
                path: entry.path.clone(),
                dst: Some("/fs-mode".to_string()),
                overwrite: Some(false),
            },
        )
        .unwrap_err();
    assert!(err.to_string().contains("mount point root"), "got {err}");

    // fs-mode reads fall back to CV blocks, so restoring below such a mount is
    // safe even when the client names the destination.
    let restored = handler
        .restore_trash0(
            3,
            RestoreTrashRequest {
                path: entry.path.clone(),
                dst: Some("/fs-mode/a.log".to_string()),
                overwrite: Some(false),
            },
        )
        .unwrap();
    assert_eq!(restored.dst.as_deref(), Some("/fs-mode/a.log"));
    assert_eq!(
        restored.status.as_ref().map(|status| status.path.as_str()),
        Some("/fs-mode/a.log")
    );
    assert!(fs.list_trash()?.is_empty());

    // A default restore resolves the recorded origin on the master, so a direct
    // RPC cannot bypass the cache-mode check by omitting dst.
    fs.create("/cache-mode/b.log", true)?;
    fs.delete_with_mode("/cache-mode/b.log", false, DeleteMode::Default)?;
    let cache_entry = fs
        .list_trash()?
        .into_iter()
        .find(|entry| entry.origin == "/cache-mode/b.log")
        .unwrap();
    let err = handler
        .restore_trash0(
            4,
            RestoreTrashRequest {
                path: cache_entry.path,
                dst: None,
                overwrite: Some(false),
            },
        )
        .unwrap_err();
    assert!(matches!(err, FsError::Unsupported(_)), "got {err:?}");
    assert_eq!(fs.list_trash()?.len(), 1);

    Ok(())
}

#[test]
fn restore_trash_replays_as_a_single_atomic_rename() -> CommonResult<()> {
    let _serial = master_fs_test_serial();
    let (fs, js, loader, _js2, fs2) = setup_pair_with_conf("trash-restore-replay", |conf| {
        conf.master.trash_enabled = true;
    });

    fs.create("/data/a.log", true)?;
    fs.delete_with_mode("/data/a.log", false, DeleteMode::Default)?;

    let setup_entries = js.fs().fs_dir.read().take_entries();
    apply_entries(&loader, &setup_entries, 1)?;

    let entry = fs.list_trash()?.remove(0);
    fs.restore_trash(&entry.path, None, false)?;

    // The trash markers must be cleared by the rename mutation itself; a
    // separate SetAttr would leave a window where the entry has no origin.
    let restore_entries = js.fs().fs_dir.read().take_entries();
    assert_eq!(
        restore_entries
            .iter()
            .filter(|entry| matches!(entry, JournalEntry::SetAttr(_)))
            .count(),
        0
    );
    assert_eq!(
        restore_entries
            .iter()
            .filter(|entry| matches!(entry, JournalEntry::Rename(_)))
            .count(),
        1
    );

    apply_entries(&loader, &restore_entries, setup_entries.len() as u64 + 1)?;

    assert!(fs.get_block_locations("/data/a.log").is_ok());
    assert!(fs2.get_block_locations("/data/a.log").is_ok());
    assert!(fs.list_trash()?.is_empty());
    assert!(fs2.list_trash()?.is_empty());
    assert_eq!(fs.sum_hash()?, fs2.sum_hash()?);

    Ok(())
}

fn delete_file_retry(handler: &mut MasterHandler) -> CommonResult<()> {
    let msg = Builder::new_rpc(RpcCode::Mkdir)
        .proto_header(MkdirRequest {
            path: "/delete_file_retry".to_string(),
            opts: MkdirOptsProto {
                create_parent: false,
                ..Default::default()
            },
        })
        .build();

    let mut ctx = RpcContext::new(&msg);
    handler.mkdir(&mut ctx)?;

    let create_req = CreateFileRequest {
        path: "/delete_file_retry/child.log".to_string(),
        flags: OpenFlags::new_create().value(),
        ..Default::default()
    };
    let create_msg = Builder::new_rpc(RpcCode::CreateFile)
        .req_id(Utils::req_id())
        .proto_header(create_req)
        .build();
    let response = run_async_rpc(handler, create_msg)?;
    assert!(response.is_success(), "{}", response.to_error_msg());

    let id = Utils::req_id();
    let req = DeleteRequest {
        path: "/delete_file_retry".to_string(),
        recursive: true,
        ..Default::default()
    };
    let build_msg = || {
        Builder::new_rpc(RpcCode::Delete)
            .req_id(id)
            .proto_header(req.clone())
            .build()
    };

    let response = run_async_rpc(handler, build_msg())?;
    assert!(response.is_success(), "{}", response.to_error_msg());
    let rep: DeleteResponse = response.parse_header()?;
    assert_eq!(rep.res.unwrap().inodes, 1);

    let response = run_async_rpc(handler, build_msg())?;
    assert!(response.is_success(), "{}", response.to_error_msg());
    let rep: DeleteResponse = response.parse_header()?;
    assert_eq!(rep.res.unwrap().inodes, 0);

    Ok(())
}

fn rename_retry(handler: &mut MasterHandler) -> CommonResult<()> {
    let msg = Builder::new_rpc(RpcCode::Mkdir)
        .proto_header(MkdirRequest {
            path: "/rename_retry".to_string(),
            opts: MkdirOptsProto {
                create_parent: false,
                ..Default::default()
            },
        })
        .build();
    println!("msg: {:?}", msg);
    let mut ctx = RpcContext::new(&msg);
    handler.mkdir(&mut ctx)?;

    let id = Utils::req_id();
    let req = RenameRequest {
        src: "/rename_retry".to_string(),
        dst: "/rename_retry1".to_string(),
        flags: RenameFlags::empty().value(),
    };
    let build_msg = || {
        Builder::new_rpc(RpcCode::Rename)
            .req_id(id)
            .proto_header(req.clone())
            .build()
    };

    let response = run_async_rpc(handler, build_msg())?;
    assert!(response.is_success(), "{}", response.to_error_msg());
    let rep: RenameResponse = response.parse_header()?;
    assert!(rep.result);

    let response = run_async_rpc(handler, build_msg())?;
    assert!(response.is_success(), "{}", response.to_error_msg());
    let rep: RenameResponse = response.parse_header()?;
    assert!(rep.result);

    Ok(())
}

// Helper: creates a leader + follower pair, returns (leader_fs, leader_js, loader, follower_js)
fn setup_pair(
    name: &str,
) -> (
    MasterFilesystem,
    JournalSystem,
    JournalLoader,
    JournalSystem,
    MasterFilesystem,
) {
    setup_pair_with_conf(name, |_| {})
}

fn setup_pair_with_conf(
    name: &str,
    configure: impl FnOnce(&mut ClusterConf),
) -> (
    MasterFilesystem,
    JournalSystem,
    JournalLoader,
    JournalSystem,
    MasterFilesystem,
) {
    Master::init_test_metrics();
    let mut conf = ClusterConf {
        testing: true,
        ..Default::default()
    };
    configure(&mut conf);
    let worker = WorkerInfo::default();

    conf.change_test_meta_dir(format!("idem-{}-leader", name));
    let js1 = JournalSystem::from_conf(&conf).unwrap();
    let fs1 = MasterFilesystem::with_js(&conf, &js1);
    // Only the leader side writes; the follower replays through the loader.
    fs1.master_monitor.set_role_for_test(RoleState::Leader);
    fs1.add_test_worker(worker.clone());

    conf.change_test_meta_dir(format!("idem-{}-follower", name));
    let js2 = JournalSystem::from_conf(&conf).unwrap();
    let fs2 = MasterFilesystem::with_js(&conf, &js2);
    fs2.add_test_worker(worker);
    let loader = js2.journal_loader();

    (fs1, js1, loader, js2, fs2)
}

fn apply_entries(
    loader: &JournalLoader,
    entries: &[JournalEntry],
    start_index: u64,
) -> CommonResult<()> {
    let rt = AsyncRuntime::single();
    rt.block_on(async {
        for (offset, entry) in entries.iter().cloned().enumerate() {
            let index = start_index + offset as u64;
            let mut batch = JournalBatch::new(index);
            batch.push(entry);
            let entry = Entry {
                term: 1,
                index,
                data: batch.encode()?,
                ..Default::default()
            };
            loader.apply(true, ApplyMsg::new_entry(entry)).await?;
        }
        Ok(())
    })
}

/// Simulate follower replay through the real AppStorage apply path.
fn replay_all_then_duplicate_last(js: &JournalSystem, loader: &JournalLoader) -> CommonResult<()> {
    let entries = js.fs().fs_dir.read().take_entries();
    assert!(!entries.is_empty());

    apply_entries(loader, &entries, 1)?;

    let dup_start = entries.len() - 1;
    apply_entries(loader, &entries[dup_start..], entries.len() as u64)
}

#[test]
fn test_idempotent_mkdir() -> CommonResult<()> {
    let _serial = master_fs_test_serial();
    let (fs, js, loader, _js2, fs2) = setup_pair("mkdir");
    fs.mkdir("/data", false)?;
    replay_all_then_duplicate_last(&js, &loader)?;
    assert_eq!(fs.sum_hash()?, fs2.sum_hash()?);
    Ok(())
}

#[test]
fn test_idempotent_create_file() -> CommonResult<()> {
    let _serial = master_fs_test_serial();
    let (fs, js, loader, _js2, fs2) = setup_pair("create-file");
    fs.create("/file.log", true)?;
    replay_all_then_duplicate_last(&js, &loader)?;
    assert_eq!(fs.sum_hash()?, fs2.sum_hash()?);
    Ok(())
}

#[test]
fn test_idempotent_delete() -> CommonResult<()> {
    let _serial = master_fs_test_serial();
    let (fs, js, loader, _js2, fs2) = setup_pair("delete");
    fs.mkdir("/data", false)?;
    let after_mkdir = file_counts(&fs);
    eprintln!("delete counts after mkdir = {:?}", after_mkdir);
    fs.delete("/data", true)?;
    let after_delete = file_counts(&fs);
    eprintln!("delete counts after delete = {:?}", after_delete);
    replay_all_then_duplicate_last(&js, &loader)?;
    let leader_counts = file_counts(&fs);
    let follower_counts = file_counts(&fs2);
    eprintln!("delete leader counts after replay = {:?}", leader_counts);
    eprintln!(
        "delete follower counts after replay = {:?}",
        follower_counts
    );
    assert!(
        leader_counts.0 >= 0 && leader_counts.1 >= 0,
        "leader file counts must stay non-negative: {:?}",
        leader_counts
    );
    assert!(
        follower_counts.0 >= 0 && follower_counts.1 >= 0,
        "follower file counts must stay non-negative: {:?}",
        follower_counts
    );
    assert_eq!(fs.sum_hash()?, fs2.sum_hash()?);
    Ok(())
}

#[test]
fn test_idempotent_rename() -> CommonResult<()> {
    let _serial = master_fs_test_serial();
    let (fs, js, loader, _js2, fs2) = setup_pair("rename");
    fs.mkdir("/src", false)?;
    fs.rename("/src", "/dst", RenameFlags::empty())?;
    replay_all_then_duplicate_last(&js, &loader)?;
    assert_eq!(fs.sum_hash()?, fs2.sum_hash()?);
    Ok(())
}

#[test]
fn test_idempotent_exchange_rename() -> CommonResult<()> {
    let _serial = master_fs_test_serial();
    let (fs, js, loader, _js2, fs2) = setup_pair("exchange-rename");
    fs.mkdir("/a", true)?;
    fs.create("/a/ex_a", true)?;
    fs.create("/a/ex_b", true)?;
    fs.rename("/a/ex_a", "/a/ex_b", RenameFlags::EXCHANGE)?;
    replay_all_then_duplicate_last(&js, &loader)?;
    assert_eq!(fs.sum_hash()?, fs2.sum_hash()?);
    Ok(())
}

#[test]
fn test_idempotent_free() -> CommonResult<()> {
    let _serial = master_fs_test_serial();
    let (fs, js, loader, _js2, fs2) = setup_pair("free");
    fs.create("/file.log", true)?;
    // Set ufs_mtime > 0 so the free function passes the ufs_exists() check
    let set_opts = SetAttrOptsBuilder::new().ufs_mtime(1).build();
    fs.set_attr("/file.log", set_opts)?;
    fs.free("/file.log", false)?;
    replay_all_then_duplicate_last(&js, &loader)?;
    assert_eq!(fs.sum_hash()?, fs2.sum_hash()?);
    Ok(())
}

#[test]
fn test_idempotent_set_attr() -> CommonResult<()> {
    let _serial = master_fs_test_serial();
    let (fs, js, loader, _js2, fs2) = setup_pair("set-attr");
    fs.mkdir("/data", false)?;
    let opts = SetAttrOptsBuilder::new().owner("test_owner").build();
    fs.set_attr("/data", opts)?;
    replay_all_then_duplicate_last(&js, &loader)?;
    assert_eq!(fs.sum_hash()?, fs2.sum_hash()?);
    Ok(())
}

#[test]
fn test_idempotent_unmount() -> CommonResult<()> {
    let _serial = master_fs_test_serial();
    let (fs, js, loader, _js2, fs2) = setup_pair("unmount");
    let mnt_mgr = js.mount_manager();
    let mnt_opt = MountOptions::builder().build();
    mnt_mgr.mount(None, "/mnt/test", "oss://bucket/", &mnt_opt)?;
    mnt_mgr.umount("/mnt/test")?;
    replay_all_then_duplicate_last(&js, &loader)?;
    assert_eq!(fs.sum_hash()?, fs2.sum_hash()?);
    Ok(())
}

#[test]
fn test_mount_update_keeps_stored_read_verify_ufs_when_omitted() -> CommonResult<()> {
    let _serial = master_fs_test_serial();
    let (_fs, js, _loader, _js2, _fs2) = setup_pair("mount-update-read-verify-ufs");
    let mnt_mgr = js.mount_manager();
    let mount_path = "/mnt/verify";
    let mount = Path::from_str(mount_path)?;
    let opts = MountOptions::builder().read_verify_ufs(true).build();
    mnt_mgr.mount(None, mount_path, "oss://bucket/verify", &opts)?;

    // `cv mount --update` sends nothing for an omitted flag, so touching another
    // setting must not clear the stored UFS mtime/len verification.
    let update = MountOptions::builder()
        .update(true)
        .update_only_explicit()
        .auto_cache(false)
        .build();
    mnt_mgr.mount(None, mount_path, "oss://bucket/verify", &update)?;

    let stored = mnt_mgr
        .get_mount_info(&mount)?
        .expect("mount must still be stored");
    assert!(stored.read_verify_ufs);
    assert!(!stored.auto_cache);

    // An explicitly provided value still applies.
    let update = MountOptions::builder()
        .update(true)
        .update_only_explicit()
        .read_verify_ufs(false)
        .build();
    mnt_mgr.mount(None, mount_path, "oss://bucket/verify", &update)?;
    let stored = mnt_mgr
        .get_mount_info(&mount)?
        .expect("mount must still be stored");
    assert!(!stored.read_verify_ufs);
    Ok(())
}

#[test]
fn test_reject_s3_mount_without_region_before_persist() -> CommonResult<()> {
    let _serial = master_fs_test_serial();
    let (fs, js, _loader, _js2, _fs2) = setup_pair("reject-s3-mount-without-region");
    let mnt_mgr = js.mount_manager();
    let mount_path = "/mnt/s3";
    let mount = Path::from_str(mount_path)?;
    let opts = MountOptions::builder()
        .add_property("s3.endpoint_url", "http://s3.example.com")
        .add_property("s3.credentials.access", "access-key")
        .add_property("s3.credentials.secret", "secret-key")
        .build();

    let err = mnt_mgr
        .mount(None, mount_path, "s3://bucket/path", &opts)
        .expect_err("S3 mount without s3.region_name must be rejected");

    assert!(err.to_string().contains("s3.region_name"));
    assert!(mnt_mgr.get_mount_info(&mount)?.is_none());
    assert!(!fs.exists(mount_path)?);
    Ok(())
}

#[test]
fn test_legacy_s3_mount_properties_are_canonicalized_before_persist() -> CommonResult<()> {
    let _serial = master_fs_test_serial();
    let (fs, js, _loader, _js2, _fs2) = setup_pair("canonicalize-legacy-s3-mount");
    let mnt_mgr = js.mount_manager();
    let mount_path = "/mnt/s3";
    let mount = Path::from_str(mount_path)?;
    let opts = MountOptions::builder()
        .add_property("s3.endpoint_url", "http://s3.example.com")
        .add_property("s3.access_key", "access-key")
        .add_property("s3.secret_key", "secret-key")
        .add_property("s3.region", "cn-test-1")
        .build();

    mnt_mgr.mount(None, mount_path, "s3://bucket/path", &opts)?;

    let properties = &mnt_mgr
        .get_mount_info(&mount)?
        .expect("mount must be stored")
        .properties;
    assert_eq!(
        properties.get("s3.region_name").map(String::as_str),
        Some("cn-test-1")
    );
    assert_eq!(
        properties.get("s3.credentials.access").map(String::as_str),
        Some("access-key")
    );
    assert_eq!(
        properties.get("s3.credentials.secret").map(String::as_str),
        Some("secret-key")
    );
    assert!(!properties.contains_key("s3.region"));
    assert!(!properties.contains_key("s3.access_key"));
    assert!(!properties.contains_key("s3.secret_key"));
    assert!(fs.exists(mount_path)?);
    Ok(())
}

#[test]
fn test_reject_invalid_s3_mount_config_before_persist() -> CommonResult<()> {
    let _serial = master_fs_test_serial();
    let (fs, js, _loader, _js2, _fs2) = setup_pair("reject-invalid-s3-mount-config");
    let mnt_mgr = js.mount_manager();
    let mount_path = "/mnt/s3";
    let mount = Path::from_str(mount_path)?;
    let opts = MountOptions::builder()
        .add_property("s3.endpoint_url", "http://s3.example.com")
        .add_property("s3.credentials.access", "access-key")
        .add_property("s3.credentials.secret", "secret-key")
        .add_property("s3.region_name", "cn-test-1")
        .add_property("s3.list_objects_version", "v3")
        .build();

    let err = mnt_mgr
        .mount(None, mount_path, "s3://bucket/path", &opts)
        .expect_err("invalid S3 provider configuration must be rejected");

    assert!(err.to_string().contains("s3.list_objects_version"));
    assert!(mnt_mgr.get_mount_info(&mount)?.is_none());
    assert!(!fs.exists(mount_path)?);
    Ok(())
}

#[test]
fn test_reject_invalid_s3_mount_update_before_persist() -> CommonResult<()> {
    let _serial = master_fs_test_serial();
    let (_fs, js, _loader, _js2, _fs2) = setup_pair("reject-invalid-s3-mount-update");
    let mnt_mgr = js.mount_manager();
    let mount_path = "/mnt/s3";
    let mount = Path::from_str(mount_path)?;
    let region = "cn-test-1";
    let opts = MountOptions::builder()
        .add_property("s3.endpoint_url", "http://s3.example.com")
        .add_property("s3.credentials.access", "access-key")
        .add_property("s3.credentials.secret", "secret-key")
        .add_property("s3.region_name", region)
        .build();

    mnt_mgr.unprotected_add_mount(opts.clone().to_info(1, mount_path, "s3://bucket/path"))?;

    let update = MountOptions::builder()
        .update(true)
        .add_property("s3.list_objects_version", "v3")
        .build();
    let err = mnt_mgr
        .mount(None, mount_path, "s3://bucket/path", &update)
        .expect_err("invalid S3 mount update must be rejected");

    assert!(err.to_string().contains("s3.list_objects_version"));
    assert_eq!(
        mnt_mgr
            .get_mount_info(&mount)?
            .expect("valid S3 mount must remain stored")
            .properties
            .get("s3.region_name")
            .map(String::as_str),
        Some(region)
    );
    Ok(())
}

#[test]
fn test_s3_mount_accepts_a_role_credential_without_any_key() -> CommonResult<()> {
    let _serial = master_fs_test_serial();
    let (fs, js, _loader, _js2, _fs2) = setup_pair_with_conf("s3-mount-role-credential", |conf| {
        conf.master.s3_allow_env_credentials = true
    });
    let mnt_mgr = js.mount_manager();
    let mount_path = "/mnt/s3";
    let mount = Path::from_str(mount_path)?;
    let role_arn = "arn:aws:iam::123456789012:role/curvine-ufs";
    let opts = MountOptions::builder()
        .add_property("s3.endpoint_url", "http://s3.example.com")
        .add_property("s3.region_name", "cn-test-1")
        .add_property("s3.credentials.type", "role")
        .add_property("s3.credentials.role_arn", role_arn)
        .build();

    mnt_mgr.mount(None, mount_path, "s3://bucket/path", &opts)?;

    let info = mnt_mgr
        .get_mount_info(&mount)?
        .expect("a role mount must be stored");
    assert_eq!(
        info.properties
            .get("s3.credentials.role_arn")
            .map(String::as_str),
        Some(role_arn)
    );
    assert!(!info.properties.contains_key("s3.credentials.access"));
    assert!(!info.properties.contains_key("s3.credentials.secret"));
    assert!(fs.exists(mount_path)?);
    Ok(())
}

// A `role` mount that carries its own source key pair uses the caller's credential, not the node
// identity, so it must persist on a master with the default `s3_allow_env_credentials = false`.
#[test]
fn test_s3_mount_accepts_a_role_credential_with_a_source_key_without_opt_in() -> CommonResult<()> {
    let _serial = master_fs_test_serial();
    let (fs, js, _loader, _js2, _fs2) = setup_pair("s3-mount-role-source-key");
    let mnt_mgr = js.mount_manager();
    let mount_path = "/mnt/s3";
    let mount = Path::from_str(mount_path)?;
    let role_arn = "arn:aws:iam::123456789012:role/curvine-ufs";
    let opts = MountOptions::builder()
        .add_property("s3.endpoint_url", "http://s3.example.com")
        .add_property("s3.region_name", "cn-test-1")
        .add_property("s3.credentials.type", "role")
        .add_property("s3.credentials.role_arn", role_arn)
        .add_property("s3.credentials.access", "source-access-key")
        .add_property("s3.credentials.secret", "source-secret-key")
        .build();

    mnt_mgr.mount(None, mount_path, "s3://bucket/path", &opts)?;

    let info = mnt_mgr
        .get_mount_info(&mount)?
        .expect("a role mount with a source key pair must be stored");
    assert_eq!(
        info.properties
            .get("s3.credentials.role_arn")
            .map(String::as_str),
        Some(role_arn)
    );
    assert_eq!(
        info.properties
            .get("s3.credentials.access")
            .map(String::as_str),
        Some("source-access-key")
    );
    assert!(fs.exists(mount_path)?);
    Ok(())
}

#[test]
fn test_s3_mount_accepts_an_auto_credential() -> CommonResult<()> {
    let _serial = master_fs_test_serial();
    let (fs, js, _loader, _js2, _fs2) = setup_pair_with_conf("s3-mount-auto-credential", |conf| {
        conf.master.s3_allow_env_credentials = true
    });
    let mnt_mgr = js.mount_manager();
    let mount_path = "/mnt/s3";
    let mount = Path::from_str(mount_path)?;
    let opts = MountOptions::builder()
        .add_property("s3.endpoint_url", "http://s3.example.com")
        .add_property("s3.region_name", "cn-test-1")
        .add_property("s3.credentials.type", "auto")
        .build();

    mnt_mgr.mount(None, mount_path, "s3://bucket/path", &opts)?;

    assert!(mnt_mgr.get_mount_info(&mount)?.is_some());
    assert!(fs.exists(mount_path)?);
    Ok(())
}

// `role` and `auto` resolve the identity from the node environment, so a mount would use the
// cluster's own cloud identity. The mount RPC is not authenticated (#1972), so that capability is
// opt-in per master and both kinds must be rejected before anything is persisted.
#[test]
fn test_reject_s3_mount_environment_credential_before_persist() -> CommonResult<()> {
    let _serial = master_fs_test_serial();
    let (fs, js, _loader, _js2, _fs2) = setup_pair("reject-s3-mount-env-credential");
    let mnt_mgr = js.mount_manager();
    let mount = Path::from_str("/mnt/s3")?;

    for (index, credential_type) in ["auto", "role"].into_iter().enumerate() {
        let mount_path = format!("/mnt/s3-{index}");
        let mut builder = MountOptions::builder()
            .add_property("s3.endpoint_url", "http://s3.example.com")
            .add_property("s3.region_name", "cn-test-1")
            .add_property("s3.credentials.type", credential_type);
        if credential_type == "role" {
            builder = builder.add_property(
                "s3.credentials.role_arn",
                "arn:aws:iam::123456789012:role/curvine-ufs",
            );
        }

        let err = mnt_mgr
            .mount(None, &mount_path, "s3://bucket/path", &builder.build())
            .expect_err("an environment-resolved credential must be gated by the master");

        assert!(
            err.to_string().contains("master.s3_allow_env_credentials"),
            "unexpected error for {}: {}",
            credential_type,
            err
        );
        assert!(mnt_mgr.get_mount_info(&mount)?.is_none());
        assert!(!fs.exists(&mount_path)?);
    }
    Ok(())
}

#[test]
fn test_reject_s3_mount_role_without_role_arn_before_persist() -> CommonResult<()> {
    let _serial = master_fs_test_serial();
    let (fs, js, _loader, _js2, _fs2) = setup_pair("reject-s3-mount-role-without-arn");
    let mnt_mgr = js.mount_manager();
    let mount_path = "/mnt/s3";
    let mount = Path::from_str(mount_path)?;
    let opts = MountOptions::builder()
        .add_property("s3.endpoint_url", "http://s3.example.com")
        .add_property("s3.region_name", "cn-test-1")
        .add_property("s3.credentials.type", "role")
        .build();

    let err = mnt_mgr
        .mount(None, mount_path, "s3://bucket/path", &opts)
        .expect_err("a role mount without role_arn must be rejected");

    assert!(err.to_string().contains("s3.credentials.role_arn"));
    assert!(mnt_mgr.get_mount_info(&mount)?.is_none());
    assert!(!fs.exists(mount_path)?);
    Ok(())
}

#[test]
fn test_reject_s3_mount_auto_with_static_credentials_before_persist() -> CommonResult<()> {
    let _serial = master_fs_test_serial();
    let (fs, js, _loader, _js2, _fs2) = setup_pair("reject-s3-mount-auto-with-key");
    let mnt_mgr = js.mount_manager();
    let mount_path = "/mnt/s3";
    let mount = Path::from_str(mount_path)?;
    let opts = MountOptions::builder()
        .add_property("s3.endpoint_url", "http://s3.example.com")
        .add_property("s3.region_name", "cn-test-1")
        .add_property("s3.credentials.type", "auto")
        .add_property("s3.credentials.access", "access-key")
        .add_property("s3.credentials.secret", "secret-key")
        .build();

    let err = mnt_mgr
        .mount(None, mount_path, "s3://bucket/path", &opts)
        .expect_err("auto must not silently ignore static credentials");

    assert!(err.to_string().contains("s3.credentials.access"));
    assert!(mnt_mgr.get_mount_info(&mount)?.is_none());
    assert!(!fs.exists(mount_path)?);
    Ok(())
}

#[test]
fn test_cosn_mount_auto_is_gated_and_rejected_before_persist() -> CommonResult<()> {
    let _serial = master_fs_test_serial();
    let (fs, js, _loader, _js2, _fs2) = setup_pair("reject-cosn-mount-auto");
    let mnt_mgr = js.mount_manager();
    let mount_path = "/mnt/cosn";
    let mount = Path::from_str(mount_path)?;
    let opts = MountOptions::builder()
        .add_property("cosn.credentials.type", "auto")
        .build();

    let err = mnt_mgr
        .mount(None, mount_path, "cosn://bucket-1250000000/path", &opts)
        .expect_err("a COSN auto mount must be gated by the master");

    assert!(
        err.to_string()
            .contains("master.cosn_allow_env_credentials"),
        "unexpected error: {}",
        err
    );
    assert!(mnt_mgr.get_mount_info(&mount)?.is_none());
    assert!(!fs.exists(mount_path)?);
    Ok(())
}

#[test]
fn test_cosn_mount_auto_is_accepted_with_opt_in() -> CommonResult<()> {
    let _serial = master_fs_test_serial();
    let (fs, js, _loader, _js2, _fs2) = setup_pair_with_conf("cosn-mount-auto", |conf| {
        conf.master.cosn_allow_env_credentials = true
    });
    let mnt_mgr = js.mount_manager();
    let mount_path = "/mnt/cosn";
    let mount = Path::from_str(mount_path)?;
    let opts = MountOptions::builder()
        .add_property("cosn.credentials.type", "auto")
        .build();

    mnt_mgr.mount(None, mount_path, "cosn://bucket-1250000000/path", &opts)?;

    let info = mnt_mgr
        .get_mount_info(&mount)?
        .expect("an opted-in COSN auto mount must be stored");
    assert_eq!(
        info.properties
            .get("cosn.credentials.type")
            .map(String::as_str),
        Some("auto")
    );
    assert_eq!(info.properties.len(), 1);
    assert!(fs.exists(mount_path)?);
    Ok(())
}

#[test]
fn test_reject_cosn_mount_auto_with_cos_properties_before_persist() -> CommonResult<()> {
    let _serial = master_fs_test_serial();
    let (fs, js, _loader, _js2, _fs2) =
        setup_pair_with_conf("reject-cosn-mount-auto-property", |conf| {
            conf.master.cosn_allow_env_credentials = true
        });
    let mnt_mgr = js.mount_manager();
    let mount_path = "/mnt/cosn";
    let mount = Path::from_str(mount_path)?;
    let opts = MountOptions::builder()
        .add_property("cosn.credentials.type", "auto")
        .add_property("cosn.appid", "1250000000")
        .build();

    let err = mnt_mgr
        .mount(None, mount_path, "cosn://bucket-1250000000/path", &opts)
        .expect_err("auto must not silently ignore COS configuration on the mount");

    assert!(
        err.to_string().contains("cosn.appid"),
        "unexpected error: {}",
        err
    );
    assert!(mnt_mgr.get_mount_info(&mount)?.is_none());
    assert!(!fs.exists(mount_path)?);
    Ok(())
}

#[test]
fn test_cosn_static_mount_needs_no_environment_opt_in() -> CommonResult<()> {
    let _serial = master_fs_test_serial();
    let (fs, js, _loader, _js2, _fs2) = setup_pair("cosn-mount-static");
    let mnt_mgr = js.mount_manager();
    let mount_path = "/mnt/cosn";
    let mount = Path::from_str(mount_path)?;
    let opts = MountOptions::builder()
        .add_property("cosn.secretId", "AKIDxxx")
        .add_property("cosn.secretKey", "secret")
        .add_property("cosn.region", "ap-guangzhou")
        .add_property("cosn.appid", "1250000000")
        .build();

    mnt_mgr.mount(None, mount_path, "cosn://bucket-1250000000/path", &opts)?;

    let info = mnt_mgr
        .get_mount_info(&mount)?
        .expect("a static COSN mount must be stored");
    assert_eq!(
        info.properties.get("cosn.secretId").map(String::as_str),
        Some("AKIDxxx")
    );
    assert!(fs.exists(mount_path)?);
    Ok(())
}

#[test]
fn test_s3_mount_update_rotates_session_token_through_legacy_alias() -> CommonResult<()> {
    let _serial = master_fs_test_serial();
    let (_fs, js, _loader, _js2, _fs2) = setup_pair("s3-mount-update-token-alias");
    let mnt_mgr = js.mount_manager();
    let mount_path = "/mnt/s3";
    let mount = Path::from_str(mount_path)?;
    let opts = MountOptions::builder()
        .add_property("s3.endpoint_url", "http://s3.example.com")
        .add_property("s3.region_name", "cn-test-1")
        .add_property("s3.credentials.type", "sts")
        .add_property("s3.credentials.access", "access-key")
        .add_property("s3.credentials.secret", "secret-key")
        .add_property("s3.credentials.token", "old-token")
        .build();
    mnt_mgr.mount(None, mount_path, "s3://bucket/path", &opts)?;

    // Rotating through the legacy spelling must overwrite the stored canonical key instead of
    // colliding with it. The update names the key exactly once.
    let update = MountOptions::builder()
        .update(true)
        .add_property("s3.session_token", "new-token")
        .build();
    mnt_mgr.mount(None, mount_path, "s3://bucket/path", &update)?;

    let properties = mnt_mgr
        .get_mount_info(&mount)?
        .expect("mount must still be stored")
        .properties;
    assert_eq!(
        properties.get("s3.credentials.token").map(String::as_str),
        Some("new-token")
    );
    assert!(!properties.contains_key("s3.session_token"));
    assert_eq!(
        properties.get("s3.credentials.type").map(String::as_str),
        Some("sts")
    );
    Ok(())
}

#[test]
fn test_s3_mount_update_rotates_role_arn_through_legacy_alias() -> CommonResult<()> {
    let _serial = master_fs_test_serial();
    let (_fs, js, _loader, _js2, _fs2) =
        setup_pair_with_conf("s3-mount-update-role-alias", |conf| {
            conf.master.s3_allow_env_credentials = true
        });
    let mnt_mgr = js.mount_manager();
    let mount_path = "/mnt/s3";
    let mount = Path::from_str(mount_path)?;
    let opts = MountOptions::builder()
        .add_property("s3.endpoint_url", "http://s3.example.com")
        .add_property("s3.region_name", "cn-test-1")
        .add_property("s3.credentials.type", "role")
        .add_property("s3.credentials.role_arn", "arn:aws:iam::1:role/old")
        .build();
    mnt_mgr.mount(None, mount_path, "s3://bucket/path", &opts)?;

    let update = MountOptions::builder()
        .update(true)
        .add_property("s3.role_arn", "arn:aws:iam::1:role/new")
        .build();
    mnt_mgr.mount(None, mount_path, "s3://bucket/path", &update)?;

    let properties = mnt_mgr
        .get_mount_info(&mount)?
        .expect("mount must still be stored")
        .properties;
    assert_eq!(
        properties
            .get("s3.credentials.role_arn")
            .map(String::as_str),
        Some("arn:aws:iam::1:role/new")
    );
    assert!(!properties.contains_key("s3.role_arn"));
    Ok(())
}

#[test]
fn test_reject_s3_mount_static_without_credentials_before_persist() -> CommonResult<()> {
    let _serial = master_fs_test_serial();
    let (fs, js, _loader, _js2, _fs2) = setup_pair("reject-s3-mount-static-without-keys");
    let mnt_mgr = js.mount_manager();
    let mount = Path::from_str("/mnt/s3")?;

    for (index, credential_type) in [None, Some("static")].into_iter().enumerate() {
        let mount_path = format!("/mnt/s3-{index}");
        let mut builder = MountOptions::builder()
            .add_property("s3.endpoint_url", "http://s3.example.com")
            .add_property("s3.region_name", "cn-test-1");
        if let Some(credential_type) = credential_type {
            builder = builder.add_property("s3.credentials.type", credential_type);
        }

        let err = mnt_mgr
            .mount(None, &mount_path, "s3://bucket/path", &builder.build())
            .expect_err("a static mount without a key pair must be rejected");

        assert!(err.to_string().contains("s3.credentials.access"));
        assert!(mnt_mgr.get_mount_info(&mount)?.is_none());
        assert!(!fs.exists(&mount_path)?);
    }
    Ok(())
}

#[test]
fn test_inode_file_num_stays_non_negative_for_symlink_create_delete() -> CommonResult<()> {
    let _serial = master_fs_test_serial();
    let fs = new_fs(true, "inode-file-num-symlink");

    let (dir_count, file_count) = file_counts(&fs);
    assert_eq!(dir_count, 0);
    assert_eq!(file_count, 0);

    fs.mkdir("/dir", false)?;
    let (dir_count, file_count) = file_counts(&fs);
    assert_eq!(dir_count, 1);
    assert_eq!(file_count, 0);

    fs.symlink("/target", "/dir/link", false, 0o777)?;
    let (dir_count_after_create, file_count_after_create) = file_counts(&fs);

    fs.delete("/dir/link", false)?;
    let (dir_count_after_delete, file_count_after_delete) = file_counts(&fs);

    assert_eq!(dir_count_after_create, dir_count_after_delete);
    assert_eq!(
        file_count_after_create,
        file_count_after_delete + 1,
        "symlink create/delete should change file count symmetrically"
    );
    assert!(
        file_count_after_delete >= 0,
        "inode_file_num must never be negative, got {}",
        file_count_after_delete
    );
    Ok(())
}

#[test]
fn test_inode_file_num_stable_on_forced_symlink_rewrite() -> CommonResult<()> {
    let _serial = master_fs_test_serial();
    let fs = new_fs(true, "inode-file-num-symlink-force");

    fs.mkdir("/dir", false)?;
    fs.symlink("/target-a", "/dir/link", false, 0o777)?;
    let file_count_after_first = file_counts(&fs).1;

    fs.symlink("/target-b", "/dir/link", true, 0o777)?;
    fs.symlink("/target-c", "/dir/link", true, 0o777)?;
    let file_count_after_rewrites = file_counts(&fs).1;

    assert_eq!(
        file_count_after_first, file_count_after_rewrites,
        "force symlink replace must not inflate inode_file_num (was {}, after rewrites {})",
        file_count_after_first, file_count_after_rewrites
    );
    Ok(())
}

#[test]
fn test_inode_file_num_stays_non_negative_when_renaming_over_symlink() -> CommonResult<()> {
    let _serial = master_fs_test_serial();
    let fs = new_fs(true, "inode-file-num-rename-over-link");

    fs.mkdir("/dir", false)?;
    fs.create("/dir/file.log", true)?;
    fs.symlink("/target", "/dir/link", false, 0o777)?;

    fs.rename("/dir/file.log", "/dir/link", RenameFlags::empty())?;

    let (_dir_count, file_count) = file_counts(&fs);
    assert!(
        file_count >= 0,
        "inode_file_num must never be negative after rename-overwrite, got {}",
        file_count
    );
    Ok(())
}

#[test]
fn test_idempotent_symlink() -> CommonResult<()> {
    let _serial = master_fs_test_serial();
    let (fs, js, loader, _js2, fs2) = setup_pair("symlink");
    fs.mkdir("/dir", false)?;
    let after_mkdir = file_counts(&fs);
    eprintln!("symlink counts after mkdir = {:?}", after_mkdir);
    fs.symlink("/target", "/dir/link", false, 0o777)?;
    let after_create = file_counts(&fs);
    eprintln!("symlink counts after create = {:?}", after_create);
    replay_all_then_duplicate_last(&js, &loader)?;
    let leader_counts = file_counts(&fs);
    let follower_counts = file_counts(&fs2);
    eprintln!("symlink leader counts after replay = {:?}", leader_counts);
    eprintln!(
        "symlink follower counts after replay = {:?}",
        follower_counts
    );
    assert!(
        leader_counts.0 >= 0 && leader_counts.1 >= 0,
        "leader file counts must stay non-negative: {:?}",
        leader_counts
    );
    assert!(
        follower_counts.0 >= 0 && follower_counts.1 >= 0,
        "follower file counts must stay non-negative: {:?}",
        follower_counts
    );
    assert_eq!(fs.sum_hash()?, fs2.sum_hash()?);
    Ok(())
}

#[test]
fn test_idempotent_link() -> CommonResult<()> {
    let _serial = master_fs_test_serial();
    let (fs, js, loader, _js2, fs2) = setup_pair("link");
    fs.create("/original.txt", true)?;
    let after_create = file_counts(&fs);
    eprintln!("link counts after create = {:?}", after_create);
    fs.link("/original.txt", "/hardlink.txt")?;
    let after_hardlink = file_counts(&fs);
    eprintln!("link counts after hardlink = {:?}", after_hardlink);
    replay_all_then_duplicate_last(&js, &loader)?;

    let leader_counts = file_counts(&fs);
    let follower_counts = file_counts(&fs2);
    let file_count_drift = follower_counts.0 - leader_counts.0;
    let dir_count_drift = follower_counts.1 - leader_counts.1;
    eprintln!("link leader counts after replay = {:?}", leader_counts);
    eprintln!("link follower counts after replay = {:?}", follower_counts);
    eprintln!(
        "link count drift after replay: files={}, dirs={}",
        file_count_drift, dir_count_drift
    );
    assert!(
        leader_counts.0 >= 0 && leader_counts.1 >= 0,
        "leader file counts must stay non-negative: {:?}",
        leader_counts
    );
    assert!(
        follower_counts.0 >= 0 && follower_counts.1 >= 0,
        "follower file counts must stay non-negative: {:?}",
        follower_counts
    );
    assert_eq!(
        dir_count_drift, 0,
        "hardlink replay should not change directory counts: leader={:?}, follower={:?}",
        leader_counts, follower_counts
    );
    assert_eq!(
        file_count_drift, 0,
        "hardlink replay should preserve file counts: leader={:?}, follower={:?}",
        leader_counts, follower_counts
    );

    let original = fs.file_status("/original.txt")?;
    let hardlink = fs.file_status("/hardlink.txt")?;
    let replay_original = fs2.file_status("/original.txt")?;
    let replay_hardlink = fs2.file_status("/hardlink.txt")?;

    assert_eq!(original.id, hardlink.id);
    assert_eq!(replay_original.id, replay_hardlink.id);
    assert_eq!(original.id, replay_original.id);

    assert_eq!(original.nlink, 2);
    assert_eq!(hardlink.nlink, 2);
    assert_eq!(replay_original.nlink, 2);
    assert_eq!(replay_hardlink.nlink, 2);
    Ok(())
}

#[test]
fn test_idempotent_mount() -> CommonResult<()> {
    let _serial = master_fs_test_serial();
    let (fs, js, loader, _js2, fs2) = setup_pair("mount");
    let mnt_mgr = js.mount_manager();
    let mount_uri = CurvineURI::new("/mnt/test")?;
    let ufs_uri = CurvineURI::new("oss://bucket1/")?;
    let mnt_opt = MountOptions::builder().build();
    mnt_mgr.mount(
        None,
        mount_uri.path(),
        ufs_uri.encode_uri().as_ref(),
        &mnt_opt,
    )?;
    replay_all_then_duplicate_last(&js, &loader)?;
    assert_eq!(fs.sum_hash()?, fs2.sum_hash()?);
    Ok(())
}

#[test]
fn test_idempotent_set_locks() -> CommonResult<()> {
    let _serial = master_fs_test_serial();
    let (fs, js, loader, _js2, fs2) = setup_pair("set-locks");
    fs.create("/lockfile.log", true)?;
    let lock = curvine_model::FileLock {
        client_id: "client1".to_string(),
        owner_id: 1,
        lock_type: curvine_model::LockType::WriteLock,
        lock_flags: curvine_model::LockFlags::Plock,
        start: 0,
        end: 100,
        ..Default::default()
    };
    fs.set_lock("/lockfile.log", lock)?;
    replay_all_then_duplicate_last(&js, &loader)?;
    assert_eq!(fs.sum_hash()?, fs2.sum_hash()?);
    Ok(())
}

/// A reap must be reproducible on a follower: the reaper only emits `SetLocks` and
/// `ReleaseWriter`, so replaying the journal has to land on the same lock table,
/// the same writer markers and the same ownership hints (#1884).
#[test]
fn replay_after_a_session_reap_keeps_lock_and_writer_state_consistent() -> CommonResult<()> {
    use curvine_server::master::fs::SessionReaper;

    let _serial = master_fs_test_serial();
    let (fs, js, loader, _js2, fs2) = setup_pair("session-reap");
    fs.master_monitor.set_role_for_test(RoleState::Leader);
    fs2.master_monitor.set_role_for_test(RoleState::Leader);

    // Leader: one client owns a file (writer marker) and a session-owned lock.
    let client = "reaped-client".to_string();
    let mut opts = curvine_model::CreateFileOpts::with_create(true);
    opts.client_name = client.clone();
    fs.create_with_opts(
        "/reaped.log",
        opts,
        curvine_model::OpenFlags::new_create().set_overwrite(true),
    )?;
    fs.set_lock(
        "/reaped.log",
        curvine_model::FileLock {
            client_id: client.clone(),
            owner_id: 1,
            lock_type: curvine_model::LockType::WriteLock,
            lock_flags: curvine_model::LockFlags::Plock,
            start: 0,
            end: 100,
            session_owned: true,
            ..Default::default()
        },
    )?;
    assert_eq!(
        fs.get_client_owners(&client)?.len(),
        2,
        "the client owns a lock and a writer marker"
    );

    // Register the session, then reap it once its lease and the grace window are
    // behind us.
    let term = fs.master_monitor.term();
    fs.session_map.write().heartbeat_in_epoch(
        SessionHeartbeat {
            address: ClientAddress {
                client_name: client.clone(),
                ..Default::default()
            },
            heartbeat_interval_ms: 12_000,
            pid: Some(1),
            mount_point: None,
            client_version: None,
        },
        term,
        1_000,
    );
    let now = fs.session_map.read().reclaim_after() + 1;
    let report = SessionReaper::new(fs.clone(), fs.master_monitor.clone()).reap_once(now)?;
    assert_eq!(report.writers, 1, "the writer marker must be released");
    assert_eq!(report.locks, 1, "the session-owned lock must be released");
    assert!(fs.get_client_owners(&client)?.is_empty());

    replay_all_then_duplicate_last(&js, &loader)?;

    let leader = fs.file_status("/reaped.log")?;
    let follower = fs2.file_status("/reaped.log")?;
    assert!(
        leader.is_complete,
        "the leader's file must be complete after the writer marker was reaped"
    );
    assert!(
        follower.is_complete,
        "replay must reproduce the reaped state, so the file is complete again"
    );
    assert_eq!(fs.sum_hash()?, fs2.sum_hash()?);

    // A probe from another client must find no conflicting lock on either side.
    let probe = curvine_model::FileLock {
        client_id: "probe".to_string(),
        ..Default::default()
    };
    assert!(
        fs.get_lock("/reaped.log", probe.clone())?.is_none(),
        "the reaped client's lock must be gone on the leader"
    );
    assert!(
        fs2.get_lock("/reaped.log", probe)?.is_none(),
        "replayed lock table must match the leader's"
    );
    assert!(
        fs2.get_client_owners(&client)?.is_empty(),
        "replayed ownership hints must match the leader's"
    );
    assert_eq!(leader.id, follower.id);
    Ok(())
}

#[test]
fn resize_rejects_extreme_file_size() {
    let _serial = master_fs_test_serial();
    let fs = new_fs(true, "resize-extreme");
    fs.create("/extreme.log", true).unwrap();

    let err = fs
        .resize("/extreme.log", FileAllocOpts::with_truncate(1_i64 << 60))
        .unwrap_err();
    assert!(matches!(err, FsError::InvalidFileSize(_)));

    let status = fs.file_status("/extreme.log").unwrap();
    assert_eq!(status.len, 0);
}

#[test]
fn append_past_block_cap_is_rejected() {
    let _serial = master_fs_test_serial();
    let fs = new_fs(true, "block-cap-append");
    let block_size = 1 << 20; // 1 MiB keeps the 262144-block cap at 256 GiB
    let opts = CreateFileOptsBuilder::new().block_size(block_size).build();
    fs.create_with_opts(
        "/cap.log",
        opts,
        OpenFlags::new_create().set_overwrite(true),
    )
    .unwrap();

    let cap_len = MAX_FILE_BLOCKS * block_size;
    let file_id = fs.file_status("/cap.log").unwrap().id;
    fs.resize("/cap.log", FileAllocOpts::with_truncate(cap_len))
        .unwrap();

    // One append would need block 262145; the resize guard must not be the only
    // enforcement point for ordinary writes.
    let last_id = InodeId::create_block_id(file_id, MAX_FILE_BLOCKS - 1).unwrap();
    let last = ExtendedBlock::new(last_id, block_size, StorageType::Disk, FileType::File);
    let err = fs
        .add_block(
            "/cap.log",
            None,
            ClientAddress::default(),
            vec![],
            vec![],
            cap_len,
            Some(last),
        )
        .unwrap_err();
    assert!(matches!(err, FsError::InvalidFileSize(_)));

    // A client length beyond the cap must be rejected before commit mutations.
    let err = fs
        .complete_file(
            "/cap.log",
            None,
            MAX_FILE_SIZE + block_size,
            vec![],
            "",
            false,
            None,
        )
        .unwrap_err();
    assert!(matches!(err, FsError::InvalidFileSize(_)));
}

#[test]
fn only_flush_persists_block_without_returning_file_snapshot() -> CommonResult<()> {
    let _serial = master_fs_test_serial();
    let fs = new_fs(true, "only-flush-no-snapshot");
    let path = "/only-flush-no-snapshot.log";
    let client = ClientAddress::default();
    let status = fs.create(path, false)?;
    let block = fs.add_block(path, None, client.clone(), vec![], vec![], 0, None)?;
    let commit = full_commit(&block, status.block_size);

    fs.flush_file(
        path,
        None,
        status.block_size,
        vec![commit],
        client.client_name.as_str(),
    )?;

    let file_blocks = fs.get_block_locations(path)?;
    assert_eq!(file_blocks.block_locs.len(), 1);
    assert_eq!(file_blocks.block_locs[0].block.len, status.block_size);

    let legacy_response = fs.complete_file(
        path,
        None,
        status.block_size,
        vec![],
        client.client_name.as_str(),
        true,
        None,
    )?;
    assert_eq!(legacy_response.unwrap().block_locs.len(), 1);
    Ok(())
}

#[test]
fn handler_only_flush_without_snapshot_persists_block() -> CommonResult<()> {
    let _serial = master_fs_test_serial();
    let handler = new_handler_for_test("handler-only-flush-no-snapshot");
    let fs = handler.clone_fs();
    let path = "/handler-only-flush-no-snapshot.log";
    let client = ClientAddress::default();
    let status = fs.create(path, false)?;
    let block = fs.add_block(path, None, client.clone(), vec![], vec![], 0, None)?;
    let req = CompleteFileRequest {
        path: path.to_string(),
        len: status.block_size,
        client_name: client.client_name.clone(),
        commit_blocks: vec![ProtoUtils::commit_block_to_pb(full_commit(
            &block,
            status.block_size,
        ))],
        only_flush: true,
        inode_id: None,
        set_attr_opts: None,
        return_file_blocks: Some(false),
        release_block_id: None,
    };
    let msg = Builder::new_rpc(RpcCode::CompleteFile)
        .proto_header(req)
        .build();
    let mut ctx = RpcContext::new(&msg);

    let response = handler.complete_file(&mut ctx)?;
    let header: CompleteFileResponse = response.parse_header()?;
    assert!(header.result);
    assert!(header.file_blocks.is_none());

    let file_blocks = fs.get_block_locations(path)?;
    assert_eq!(file_blocks.block_locs.len(), 1);
    assert_eq!(file_blocks.block_locs[0].block.len, status.block_size);
    Ok(())
}

#[test]
#[ignore = "manual benchmark: run with --ignored --nocapture"]
fn measure_only_flush_file_blocks_snapshot() -> CommonResult<()> {
    const BLOCKS: usize = 4096;

    let _serial = master_fs_test_serial();
    let fs = new_fs(true, "only-flush-snapshot-bench");
    let client = ClientAddress::default();

    let (legacy_len, legacy_commit) =
        prepare_flush_file(&fs, "/flush-bench/legacy", &client, BLOCKS)?;
    let legacy_started = std::time::Instant::now();
    let legacy_response = fs.complete_file(
        "/flush-bench/legacy",
        None,
        legacy_len,
        vec![legacy_commit],
        client.client_name.as_str(),
        true,
        None,
    )?;
    let legacy_elapsed = legacy_started.elapsed();
    let legacy_blocks = legacy_response
        .as_ref()
        .map(|blocks| blocks.block_locs.len())
        .unwrap_or_default();
    let legacy_bytes = legacy_response
        .as_ref()
        .map(|blocks| ProtoUtils::file_blocks_to_pb(blocks.clone()).encoded_len())
        .unwrap_or_default();

    let (opt_in_len, opt_in_commit) =
        prepare_flush_file(&fs, "/flush-bench/opt-in", &client, BLOCKS)?;
    let opt_in_started = std::time::Instant::now();
    let opt_in_result = fs.flush_file(
        "/flush-bench/opt-in",
        None,
        opt_in_len,
        vec![opt_in_commit],
        client.client_name.as_str(),
    );
    let opt_in_elapsed = opt_in_started.elapsed();
    opt_in_result?;
    let opt_in_blocks = 0;
    let opt_in_bytes = 0;

    assert_eq!(legacy_blocks, BLOCKS);
    assert_eq!(opt_in_blocks, 0);
    eprintln!(
        "ONLY_FLUSH_FILE_BLOCKS_BENCH blocks={BLOCKS} legacy_us={} legacy_bytes={legacy_bytes} opt_in_us={} opt_in_bytes={opt_in_bytes}",
        legacy_elapsed.as_micros(),
        opt_in_elapsed.as_micros(),
    );
    Ok(())
}

#[test]
fn located_block_has_spdk_reflects_worker_reported_storage_type() -> CommonResult<()> {
    let _serial = master_fs_test_serial();

    // Scenario A: worker reports SpdkDisk -> has_spdk should be true
    {
        let fs = new_fs(true, "has-spdk-spdk");
        let path = "/has-spdk-spdk.log";
        let addr = ClientAddress::default();
        fs.create(path, false)?;

        let block = fs.add_block(path, None, addr.clone(), vec![], vec![], 0, None)?;

        fs.block_report(
            BlockReportList {
                report_id: 0,
                batch_index: None,
                cluster_id: "curvine".into(),
                worker_id: block.locs[0].worker_id,
                full_report: true,
                total_len: 1,
                blocks: vec![BlockReportInfo::new(
                    block.block.id,
                    BlockReportStatus::Finalized,
                    StorageType::SpdkDisk,
                    block.block.len,
                )],
            },
            None,
        )?;

        let fb = fs.get_block_locations(path)?;
        assert_eq!(fb.block_locs.len(), 1);
        assert!(
            fb.block_locs[0].has_spdk,
            "has_spdk should be true when worker reports SpdkDisk"
        );
    }

    // Scenario B: worker reports Mem -> has_spdk should be false
    {
        let fs = new_fs(true, "has-spdk-mem");
        let path = "/has-spdk-mem.log";
        let addr = ClientAddress::default();
        fs.create(path, false)?;

        let block = fs.add_block(path, None, addr.clone(), vec![], vec![], 0, None)?;

        fs.block_report(
            BlockReportList {
                report_id: 0,
                batch_index: None,
                cluster_id: "curvine".into(),
                worker_id: block.locs[0].worker_id,
                full_report: true,
                total_len: 1,
                blocks: vec![BlockReportInfo::new(
                    block.block.id,
                    BlockReportStatus::Finalized,
                    StorageType::Mem,
                    block.block.len,
                )],
            },
            None,
        )?;

        let fb = fs.get_block_locations(path)?;
        assert_eq!(fb.block_locs.len(), 1);
        assert!(
            !fb.block_locs[0].has_spdk,
            "has_spdk should be false when worker reports Mem"
        );
    }

    // Scenario C: worker reports Disk -> has_spdk should be false
    {
        let fs = new_fs(true, "has-spdk-disk");
        let path = "/has-spdk-disk.log";
        let addr = ClientAddress::default();
        fs.create(path, false)?;

        let block = fs.add_block(path, None, addr.clone(), vec![], vec![], 0, None)?;

        fs.block_report(
            BlockReportList {
                report_id: 0,
                batch_index: None,
                cluster_id: "curvine".into(),
                worker_id: block.locs[0].worker_id,
                full_report: true,
                total_len: 1,
                blocks: vec![BlockReportInfo::new(
                    block.block.id,
                    BlockReportStatus::Finalized,
                    StorageType::Disk,
                    block.block.len,
                )],
            },
            None,
        )?;

        let fb = fs.get_block_locations(path)?;
        assert_eq!(fb.block_locs.len(), 1);
        assert!(
            !fb.block_locs[0].has_spdk,
            "has_spdk should be false when worker reports Disk"
        );
    }

    // Scenario D: mixed replicas across 2 workers — one SpdkDisk, one Disk -> has_spdk should be true
    {
        let fs = new_fs(true, "has-spdk-mixed");
        let path = "/has-spdk-mixed.log";
        let addr = ClientAddress::default();
        fs.create(path, false)?;

        // Add second worker (worker_id=200) so we can have 2 replicas on different workers
        let worker2_addr = WorkerAddress {
            worker_id: 200,
            ip_addr: "127.0.0.2".to_string(),
            rpc_port: 667,
            ..Default::default()
        };
        let worker2 = WorkerInfo::new(worker2_addr, 0);
        fs.add_test_worker(worker2);

        let block = fs.add_block(path, None, addr.clone(), vec![], vec![], 0, None)?;

        // Worker 100 (default) reports block as SpdkDisk
        fs.block_report(
            BlockReportList {
                report_id: 0,
                batch_index: None,
                cluster_id: "curvine".into(),
                worker_id: 100,
                full_report: true,
                total_len: 1,
                blocks: vec![BlockReportInfo::new(
                    block.block.id,
                    BlockReportStatus::Finalized,
                    StorageType::SpdkDisk,
                    block.block.len,
                )],
            },
            None,
        )?;

        // Worker 200 reports same block as Disk
        fs.block_report(
            BlockReportList {
                report_id: 0,
                batch_index: None,
                cluster_id: "curvine".into(),
                worker_id: 200,
                full_report: false,
                total_len: 0,
                blocks: vec![BlockReportInfo::new(
                    block.block.id,
                    BlockReportStatus::Finalized,
                    StorageType::Disk,
                    block.block.len,
                )],
            },
            None,
        )?;

        let fb = fs.get_block_locations(path)?;
        assert_eq!(fb.block_locs.len(), 1);
        assert_eq!(fb.block_locs[0].locs.len(), 2, "should have 2 replicas");
        assert!(
            fb.block_locs[0].has_spdk,
            "has_spdk should be true when any replica reports SpdkDisk"
        );
    }

    Ok(())
}

#[test]
fn file_block_details_preserve_mixed_replica_storage_types() -> CommonResult<()> {
    let _serial = master_fs_test_serial();
    let fs = new_fs(true, "file-block-details-mixed-storage");
    let path = "/mixed-storage.log";
    let client = ClientAddress::default();
    fs.create(path, false)?;

    let second_worker = WorkerInfo::new(
        WorkerAddress {
            worker_id: 200,
            hostname: "worker-200".to_string(),
            ip_addr: "127.0.0.2".to_string(),
            rpc_port: 667,
            ..Default::default()
        },
        0,
    );
    fs.add_test_worker(second_worker);
    let block = fs.add_block(path, None, client, vec![], vec![], 0, None)?;

    for (worker_id, storage_type, full_report) in [
        (block.locs[0].worker_id, StorageType::SpdkDisk, true),
        (200, StorageType::Disk, false),
    ] {
        fs.block_report(
            BlockReportList {
                report_id: 0,
                batch_index: None,
                cluster_id: "curvine".into(),
                worker_id,
                full_report,
                total_len: 1,
                blocks: vec![BlockReportInfo::new(
                    block.block.id,
                    BlockReportStatus::Finalized,
                    storage_type,
                    block.block.len,
                )],
            },
            None,
        )?;
    }

    let details = fs.get_file_block_details(path)?;
    assert_eq!(details.blocks[0].replicas.len(), 2);
    assert_eq!(
        details.blocks[0]
            .replicas
            .iter()
            .map(|replica| (replica.worker_id, replica.storage_type))
            .collect::<Vec<_>>(),
        vec![
            (block.locs[0].worker_id, StorageType::SpdkDisk),
            (200, StorageType::Disk),
        ]
    );
    assert!(details.blocks[0]
        .replicas
        .iter()
        .all(|replica| replica.address.is_some()));
    Ok(())
}

#[test]
fn file_block_details_reject_missing_paths_and_directories() -> CommonResult<()> {
    let _serial = master_fs_test_serial();
    let fs = new_fs(true, "file-block-details-invalid-paths");

    assert!(fs.get_file_block_details("/missing").is_err());
    fs.mkdir("/directory", true)?;
    assert!(fs.get_file_block_details("/directory").is_err());
    Ok(())
}

#[test]
fn file_block_details_compute_cumulative_offsets() -> CommonResult<()> {
    let _serial = master_fs_test_serial();
    let fs = new_fs(true, "file-block-details-offsets");
    let client = ClientAddress::default();
    let path = "/offsets.log";
    let (file_len, last_commit) = prepare_flush_file(&fs, path, &client, 3)?;
    fs.complete_file(
        path,
        None,
        file_len,
        vec![last_commit],
        &client.client_name,
        false,
        None,
    )?;

    let details = fs.get_file_block_details(path)?;
    assert_eq!(details.blocks.len(), 3);
    assert_eq!(details.blocks[0].offset, 0);
    assert_eq!(details.blocks[1].offset, details.blocks[0].len);
    assert_eq!(
        details.blocks[2].offset,
        details.blocks[0].len + details.blocks[1].len
    );
    Ok(())
}

#[test]
fn file_block_details_preserve_unknown_worker_locations() -> CommonResult<()> {
    let _serial = master_fs_test_serial();
    let fs = new_fs(true, "file-block-details-unknown-worker");
    let path = "/unknown-worker.log";
    let client = ClientAddress::default();
    fs.create(path, false)?;
    let block = fs.add_block(path, None, client, vec![], vec![], 0, None)?;
    fs.fs_dir.read().add_block_location(
        block.block.id,
        BlockLocation::new(999_999, StorageType::Ssd),
    )?;

    let details = fs.get_file_block_details(path)?;
    let unknown = details.blocks[0]
        .replicas
        .iter()
        .find(|replica| replica.worker_id == 999_999)
        .expect("unknown worker location should be retained");
    assert_eq!(unknown.storage_type, StorageType::Ssd);
    assert!(unknown.address.is_none());
    assert_eq!(unknown.state, WorkerStatus::Unknown);
    Ok(())
}

#[test]
fn file_block_details_resolves_lost_worker_addresses() -> CommonResult<()> {
    let _serial = master_fs_test_serial();
    let fs = new_fs(true, "file-block-details-lost-worker");
    let path = "/lost-worker.log";
    let client = ClientAddress::default();
    fs.create(path, false)?;
    let block = fs.add_block(path, None, client, vec![], vec![], 0, None)?;
    let worker_id = block.locs[0].worker_id;
    let expected_address = block.locs[0].clone();
    let reported_storage_type = StorageType::Ssd;
    let location = BlockLocation::new(worker_id, reported_storage_type);
    fs.fs_dir
        .read()
        .add_block_location(block.block.id, location.clone())?;

    let live_details = fs.get_file_block_details(path)?;
    let live_replica = live_details.blocks[0]
        .replicas
        .iter()
        .find(|replica| replica.worker_id == worker_id)
        .expect("live worker location should be retained");
    assert!(live_replica.address.is_some());
    assert_eq!(live_replica.state, WorkerStatus::Live);

    fs.worker_manager
        .write()
        .remove_expired_worker(worker_id)
        .expect("worker should move to lost map");

    let details = fs.get_file_block_details(path)?;
    assert_eq!(details.blocks.len(), 1);
    assert_eq!(details.blocks[0].block_id, block.block.id);
    assert_eq!(details.blocks[0].replicas.len(), 1);
    let lost = &details.blocks[0].replicas[0];
    assert_eq!(lost.worker_id, worker_id);
    assert_eq!(lost.storage_type, reported_storage_type);
    let lost_address = lost
        .address
        .as_ref()
        .expect("lost worker address should be resolved from lost worker map");
    assert_eq!(lost_address.worker_id, expected_address.worker_id);
    assert_eq!(lost_address.hostname, expected_address.hostname);
    assert_eq!(lost_address.ip_addr, expected_address.ip_addr);
    assert_eq!(lost_address.rpc_port, expected_address.rpc_port);
    assert_eq!(lost_address.web_port, expected_address.web_port);
    assert_eq!(lost.state, WorkerStatus::Lost);

    // Contrast: create_locate_block must use live-only get_worker; lost replicas must not be returned to readers.
    assert!(
        fs.create_locate_block(path, block.block.clone(), &[location])
            .is_err(),
        "read path must refuse a block whose only replica is on a lost worker"
    );
    Ok(())
}

#[test]
fn file_block_details_preserve_registered_non_live_worker_status() -> CommonResult<()> {
    let _serial = master_fs_test_serial();
    let fs = new_fs(true, "file-block-details-non-live-worker");
    let path = "/registered-non-live-worker.log";
    let client = ClientAddress::default();
    fs.create(path, false)?;
    let block = fs.add_block(path, None, client, vec![], vec![], 0, None)?;
    let worker_id = block.locs[0].worker_id;
    let hostname = block.locs[0].hostname.clone();
    let location = BlockLocation::new(worker_id, StorageType::Disk);
    fs.fs_dir
        .read()
        .add_block_location(block.block.id, location.clone())?;

    fs.worker_manager
        .write()
        .add_blacklist_worker(worker_id)
        .expect("worker should be blacklisted");
    let blacklist_details = fs.get_file_block_details(path)?;
    let blacklist = blacklist_details.blocks[0]
        .replicas
        .iter()
        .find(|replica| replica.worker_id == worker_id)
        .expect("blacklisted worker location should be retained");
    assert_eq!(blacklist.state, WorkerStatus::Blacklist);
    assert!(blacklist.address.is_some());
    // create_locate_block serves reads and keeps only live workers (#1731),
    // so a blacklisted replica must not be returned to readers.
    assert!(fs
        .create_locate_block(path, block.block.clone(), std::slice::from_ref(&location))
        .is_err());

    fs.worker_manager.write().add_dcm(vec![hostname]);
    let dcm_details = fs.get_file_block_details(path)?;
    let decommission = dcm_details.blocks[0]
        .replicas
        .iter()
        .find(|replica| replica.worker_id == worker_id)
        .expect("decommissioned worker location should be retained");
    assert_eq!(decommission.state, WorkerStatus::Decommission);
    assert!(decommission.address.is_some());
    // Same live-only locate contract: a decommissioned replica stays visible
    // in block details but is not used for reads.
    assert!(fs
        .create_locate_block(path, block.block.clone(), &[location])
        .is_err());
    Ok(())
}

#[test]
fn complete_file_with_set_attr_applies_attributes() -> CommonResult<()> {
    let _serial = master_fs_test_serial();
    let fs = new_fs(true, "complete-with-attr");
    let path = "/complete_with_attr.log";
    let addr = ClientAddress::default();

    // Create file and add a block
    let _status = fs.create(path, false)?;
    let block = fs.add_block(path, None, addr.clone(), vec![], vec![], 0, None)?;

    let commit = CommitBlock {
        block_id: block.block.id,
        block_len: block.block.len,
        locations: vec![BlockLocation::with_id(block.locs[0].worker_id)],
    };

    // Complete the file with SetAttrOpts — owner, group, mode, mtime, xattr
    let custom_mtime: i64 = 1_000_000;
    let opts = SetAttrOptsBuilder::new()
        .owner("alice")
        .group("dev")
        .mode(0o644)
        .mtime(custom_mtime)
        .add_x_attr("user.tag".to_string(), b"v1".to_vec())
        .build();

    fs.complete_file(
        path,
        None,
        block.block.len,
        vec![commit],
        &addr.client_name,
        false,
        Some(opts),
    )?;

    // Verify the attributes were applied
    let result = fs.file_status(path)?;
    assert!(result.is_complete, "file should be complete");
    assert_eq!(
        result.owner, "alice",
        "owner should be set by complete_file"
    );
    assert_eq!(result.group, "dev", "group should be set by complete_file");
    assert_eq!(
        result.mode & 0o777,
        0o644,
        "mode should be set by complete_file"
    );
    assert_eq!(
        result.mtime, custom_mtime,
        "mtime should be overridden by set_attr_opts"
    );
    assert_eq!(
        result.x_attr.get("user.tag"),
        Some(&b"v1".to_vec()),
        "xattr should be set by complete_file"
    );

    Ok(())
}

fn full_report_batch(report_id: u64, total_len: u64, block_id: i64) -> BlockReportList {
    positioned_full_report_batch(report_id, None, total_len, block_id)
}

fn positioned_full_report_batch(
    report_id: u64,
    batch_index: Option<u64>,
    total_len: u64,
    block_id: i64,
) -> BlockReportList {
    BlockReportList {
        report_id,
        batch_index,
        cluster_id: "curvine".into(),
        worker_id: 0,
        full_report: true,
        total_len,
        blocks: vec![BlockReportInfo::new(
            block_id,
            BlockReportStatus::Finalized,
            StorageType::Disk,
            1,
        )],
    }
}

#[test]
fn full_report_tail_after_a_leader_change_restarts_the_round() -> CommonResult<()> {
    let _serial = master_fs_test_serial();
    // The old leader accepted the first batch of round 7 ...
    let old_leader = new_fs(true, "full-report-leader-change-old");
    old_leader.mkdir("/dir-full-report-leader-change", true)?;
    let dir_status = old_leader.file_status("/dir-full-report-leader-change")?;
    let first = InodeId::create_block_id(dir_status.id, 0)?;
    let second = InodeId::create_block_id(dir_status.id, 1)?;

    let res = old_leader.block_report(positioned_full_report_batch(7, Some(0), 2, first), None)?;
    assert!(!res.restart_full_report);
    assert_eq!(old_leader.full_report_open_sessions(), 1);

    // ... and the leader changed before the last batch was sent. The new leader
    // can never complete a report holding only the tail of the round, so it must
    // not open an accumulator for it.
    let new_leader = new_fs(true, "full-report-leader-change-new");
    let res = new_leader.block_report(positioned_full_report_batch(7, Some(1), 2, second), None)?;
    assert!(res.restart_full_report, "the tail must not be accepted");
    assert_eq!(new_leader.full_report_open_sessions(), 0);
    assert_eq!(new_leader.full_report_completed_round(0), None);

    // The worker resends the whole round under a new id, so the new leader
    // accumulates every batch and reconciles.
    let res = new_leader.block_report(positioned_full_report_batch(8, Some(0), 2, first), None)?;
    assert!(!res.restart_full_report);
    let res = new_leader.block_report(positioned_full_report_batch(8, Some(1), 2, second), None)?;
    assert!(!res.restart_full_report);
    assert_eq!(new_leader.full_report_completed_round(0), Some(8));
    assert_eq!(new_leader.full_report_open_sessions(), 0);

    // A resent batch of the completed round is still a duplicate, not a restart.
    let res = new_leader.block_report(positioned_full_report_batch(8, Some(1), 2, second), None)?;
    assert!(!res.restart_full_report);
    assert_eq!(new_leader.full_report_completed_round(0), Some(8));
    Ok(())
}

#[test]
fn resent_final_full_report_batch_is_ignored() -> CommonResult<()> {
    let _serial = master_fs_test_serial();
    let fs = new_fs(true, "full-report-resent-final");
    fs.mkdir("/dir-full-report", true)?;
    let dir_status = fs.file_status("/dir-full-report")?;
    let first = InodeId::create_block_id(dir_status.id, 0)?;
    let last = InodeId::create_block_id(dir_status.id, 1)?;

    // Two batches complete the round; each block is rejected because its inode is a dir.
    let res = fs.block_report(full_report_batch(7, 2, first), None)?;
    assert_eq!(res.delete_blocks, vec![first]);
    let res = fs.block_report(full_report_batch(7, 2, last), None)?;
    assert_eq!(res.delete_blocks, vec![last]);

    // The response to the final batch was lost and the worker resends it.
    // The deletes it carried must be delivered again, but no new session opens.
    assert_eq!(fs.full_report_completed_round(0), Some(7));
    let res = fs.block_report(full_report_batch(7, 2, last), None)?;
    assert_eq!(res.delete_blocks, vec![last]);
    assert_eq!(fs.full_report_open_sessions(), 0, "resend opened a session");
    assert_eq!(fs.full_report_completed_round(0), Some(7));

    // A new round from the same worker is processed normally.
    let res = fs.block_report(full_report_batch(8, 2, last), None)?;
    assert_eq!(res.delete_blocks, vec![last]);

    // Reports without an id keep the previous behavior.
    let res = fs.block_report(full_report_batch(0, 2, last), None)?;
    assert_eq!(res.delete_blocks, vec![last]);
    let res = fs.block_report(full_report_batch(0, 2, last), None)?;
    assert_eq!(res.delete_blocks, vec![last]);
    Ok(())
}

#[test]
fn reset_full_block_report_forgets_completed_round() -> CommonResult<()> {
    let _serial = master_fs_test_serial();
    let fs = new_fs(true, "full-report-reset");
    fs.mkdir("/dir-full-report-reset", true)?;
    let dir_status = fs.file_status("/dir-full-report-reset")?;
    let block_id = InodeId::create_block_id(dir_status.id, 0)?;

    let res = fs.block_report(full_report_batch(5, 1, block_id), None)?;
    assert_eq!(res.delete_blocks, vec![block_id]);
    let res = fs.block_report(full_report_batch(5, 1, block_id), None)?;
    assert_eq!(res.delete_blocks, vec![block_id]);
    assert_eq!(fs.full_report_completed_round(0), Some(5));

    // The worker registered again, so its previous round must be forgotten.
    fs.reset_full_block_report(0);
    assert_eq!(fs.full_report_completed_round(0), None);
    let res = fs.block_report(full_report_batch(5, 1, block_id), None)?;
    assert_eq!(res.delete_blocks, vec![block_id]);
    Ok(())
}

fn mount_for_test(
    handler: &MasterHandler,
    cv_path: &str,
    write_type: WriteType,
) -> CommonResult<()> {
    let msg = Builder::new_rpc(RpcCode::Mount)
        .proto_header(MountRequest {
            cv_path: cv_path.to_string(),
            ufs_path: format!("oss://bucket{cv_path}"),
            mount_options: ProtoUtils::mount_options_to_pb(
                MountOptions::builder().write_type(write_type).build(),
            ),
        })
        .build();
    let mut ctx = RpcContext::new(&msg);
    handler.mount(&mut ctx)?;
    Ok(())
}

#[test]
fn mounted_deletes_bypass_recycle_bin() -> CommonResult<()> {
    let _serial = master_fs_test_serial();
    let handler = new_handler_with_conf("trash-mounted", |conf| conf.master.trash_enabled = true);
    let fs = handler.clone_fs();

    for (cv_path, write_type) in [
        ("/cache-mode", WriteType::CacheMode),
        ("/fs-mode", WriteType::FsMode),
    ] {
        mount_for_test(&handler, cv_path, write_type)?;
        let file = format!("{cv_path}/data.log");
        fs.create(&file, true)?;

        let res = rpc_delete(&handler, &file, None)?;

        assert_eq!(res.res.unwrap().inodes, 1, "{file} should be deleted");
        assert!(!fs.exists(&file)?, "{file} should be gone");
        assert!(
            !fs.exists("/.Trash")?,
            "{cv_path} delete must bypass the recycle bin"
        );
    }

    // Unmounted deletes still land in the recycle bin.
    fs.create("/plain.log", true)?;
    rpc_delete(&handler, "/plain.log", None)?;
    assert!(!fs.exists("/plain.log")?);
    assert_eq!(
        fs.list_trash()?.len(),
        1,
        "unmounted deletes must land in the recycle bin"
    );

    Ok(())
}

// A soft delete must cost one journaled rename (plus the Mkdir that opens a
// new checkpoint directory), not SetAttr + Rename, and the markers must exist
// on the follower after replay (they are written by the rename itself, using
// the journaled timestamp).
#[test]
fn trash_move_journals_a_single_rename_and_replays_markers() -> CommonResult<()> {
    let _serial = master_fs_test_serial();
    let (leader, journal_system, loader, _follower_js, follower) =
        setup_pair_with_conf("trash-single-rename", |conf| {
            conf.master.trash_enabled = true
        });

    leader.create("/data/a.log", true)?;
    leader.complete_file("/data/a.log", None, 0, vec![], "", false, None)?;
    leader.delete_with_mode("/data/a.log", false, DeleteMode::Default)?;

    let entries = journal_system.fs().fs_dir.read().take_entries();
    let renames = entries
        .iter()
        .filter(|entry| matches!(entry, JournalEntry::Rename(_)))
        .count();
    let set_attrs = entries
        .iter()
        .filter(|entry| matches!(entry, JournalEntry::SetAttr(_)))
        .count();
    assert_eq!(renames, 1, "a soft delete must journal exactly one rename");
    assert_eq!(
        set_attrs, 0,
        "trash markers must be recorded by the rename, not a separate SetAttr"
    );

    apply_entries(&loader, &entries, 1)?;
    // `sum_hash` is deliberately not asserted here: resolving a path during
    // replay can persist a lazily loaded FileEntry record, so the inode store
    // hash may differ from the leader even when the namespace agrees. The
    // replayed entry is compared field by field below instead.

    let mut follower_entries = follower.list_trash()?;
    assert_eq!(follower_entries.len(), 1, "replay must recreate the entry");
    let entry = follower_entries.remove(0);
    assert_eq!(
        entry.origin, "/data/a.log",
        "replay must restore the recorded origin"
    );
    let delete_ms = i64::from_le_bytes(
        entry
            .status
            .x_attr
            .get(trash::TRASH_XATTR_DELETE_MS)
            .expect("delete_ms marker must be replayed")
            .as_slice()
            .try_into()
            .unwrap(),
    );
    assert_eq!(entry.delete_ms, delete_ms);
    assert!(
        entry.status.name.starts_with(&format!("{}-", delete_ms)),
        "the entry name and the journaled delete_ms must come from the same timestamp"
    );
    let (checkpoint, name) = entry
        .path
        .strip_prefix("/.Trash/")
        .and_then(|rel| rel.split_once('/'))
        .expect("a replayed entry must live in a checkpoint directory");
    assert_eq!(name, entry.status.name);
    assert!(
        checkpoint.bytes().all(|b| b.is_ascii_digit()),
        "the checkpoint directory must be named after its delete-time window, got {checkpoint}"
    );

    Ok(())
}

// complete_file forwards client SetAttrOpts, so it must enforce the same
// internal-xattr guard and ctime normalization as set_attr.
#[test]
fn complete_file_rejects_internal_xattrs() -> CommonResult<()> {
    let _serial = master_fs_test_serial();
    let fs = new_fs(true, "complete-internal-xattr");
    let path = "/complete_internal_xattr.log";
    fs.create(path, true)?;

    for (key, value) in [
        (trash::TRASH_XATTR_ORIGIN, b"/forged.log".to_vec()),
        (
            curvine_model::INTERNAL_CTIME_XATTR,
            1i64.to_le_bytes().to_vec(),
        ),
    ] {
        let opts = SetAttrOptsBuilder::new()
            .add_x_attr(key.to_string(), value)
            .build();
        let err = fs
            .complete_file(path, None, 0, vec![], "", false, Some(opts))
            .expect_err("client-supplied internal xattrs must be rejected");
        assert!(
            matches!(err, FsError::InvalidArgument(_)),
            "expected InvalidArgument for {}, got {:?}",
            key.escape_default(),
            err
        );
    }

    // Removing a marker is just as dangerous as adding one.
    let opts = SetAttrOptsBuilder::new()
        .remove_x_attr(trash::TRASH_XATTR_ORIGIN.to_string())
        .build();
    let err = fs
        .complete_file(path, None, 0, vec![], "", false, Some(opts))
        .expect_err("removing internal xattrs via complete_file must be rejected");
    assert!(matches!(err, FsError::InvalidArgument(_)));

    Ok(())
}

// complete_file must record the master-side ctime like set_attr does, instead
// of leaving the inode without one (or trusting a client value).
#[test]
fn complete_file_records_fresh_ctime() -> CommonResult<()> {
    let _serial = master_fs_test_serial();
    let fs = new_fs(true, "complete-ctime");
    let path = "/complete_ctime.log";
    fs.create(path, true)?;

    let before = LocalTime::mills() as i64;
    let opts = SetAttrOptsBuilder::new()
        .add_x_attr("user.tag".to_string(), b"v1".to_vec())
        .build();
    fs.complete_file(path, None, 0, vec![], "", false, Some(opts))?;

    let status = fs.file_status(path)?;
    let ctime = i64::from_le_bytes(
        status
            .x_attr
            .get(curvine_model::INTERNAL_CTIME_XATTR)
            .expect("complete_file must record an internal ctime")
            .as_slice()
            .try_into()
            .unwrap(),
    );
    assert!(
        ctime >= before,
        "ctime {} must be refreshed by the master, not copied from the client",
        ctime
    );
    assert_eq!(status.x_attr.get("user.tag"), Some(&b"v1".to_vec()));

    Ok(())
}

// An internal TRASH rename rewrites master-owned xattrs, so a client RPC that
// sets the bit must be rejected instead of silently moving the entry.
#[test]
fn rename_rejects_master_internal_flags() -> CommonResult<()> {
    let _serial = master_fs_test_serial();
    let handler = new_handler_with_conf("rename-internal-flags", |_| {});
    let fs = handler.clone_fs();
    fs.create("/internal-flag.log", true)?;

    let msg = Builder::new_rpc(RpcCode::Rename)
        .req_id(Utils::req_id())
        .proto_header(RenameRequest {
            src: "/internal-flag.log".to_string(),
            dst: "/internal-flag-moved.log".to_string(),
            flags: RenameFlags::TRASH.value(),
        })
        .build();
    let rep = run_async_rpc(&handler, msg)?;
    let err = rep
        .check_error_ext::<FsError>()
        .expect_err("client renames must not carry the internal TRASH bit");
    assert!(
        matches!(err, FsError::InvalidArgument(_)),
        "expected InvalidArgument, got {:?}",
        err
    );
    assert!(fs.exists("/internal-flag.log")?);

    let msg = Builder::new_rpc(RpcCode::Rename)
        .req_id(Utils::req_id())
        .proto_header(RenameRequest {
            src: "/internal-flag.log".to_string(),
            dst: "/internal-flag-moved.log".to_string(),
            flags: RenameFlags::empty().value(),
        })
        .build();
    let rep = run_async_rpc(&handler, msg)?;
    assert!(rep.is_success(), "{}", rep.to_error_msg());
    let rep: RenameResponse = rep.parse_header()?;
    assert!(rep.result);
    assert!(fs.exists("/internal-flag-moved.log")?);

    Ok(())
}

fn first_block_client() -> Option<ClientAddressProto> {
    Some(ProtoUtils::client_address_to_pb(ClientAddress::default()))
}

fn rpc_delete(
    handler: &MasterHandler,
    path: &str,
    skip_trash: Option<bool>,
) -> CommonResult<DeleteResponse> {
    let msg = Builder::new_rpc(RpcCode::Delete)
        .req_id(Utils::req_id())
        .proto_header(DeleteRequest {
            path: path.to_string(),
            recursive: false,
            skip_trash,
            async_delete: None,
        })
        .build();
    let rep = run_async_rpc(handler, msg)?;
    rep.check_error_ext::<FsError>()?;
    rep.parse_header()
}

fn rpc_create(
    handler: &MasterHandler,
    path: &str,
    first_block_client: Option<ClientAddressProto>,
) -> CommonResult<CreateFileResponse> {
    let req = CreateFileRequest {
        path: path.to_string(),
        flags: OpenFlags::new_create().value(),
        first_block_client,
        ..Default::default()
    };
    let msg = Builder::new_rpc(RpcCode::CreateFile)
        .req_id(Utils::req_id())
        .proto_header(req)
        .build();
    let rep = run_async_rpc(handler, msg)?;
    rep.check_error_ext::<FsError>()?;
    rep.parse_header()
}

fn rpc_open(
    handler: &MasterHandler,
    path: &str,
    flags: OpenFlags,
    first_block_client: Option<ClientAddressProto>,
) -> CommonResult<OpenFileResponse> {
    let req = OpenFileRequest {
        path: path.to_string(),
        flags: flags.value(),
        first_block_client,
        ..Default::default()
    };
    let msg = Builder::new_rpc(RpcCode::OpenFile)
        .req_id(Utils::req_id())
        .proto_header(req)
        .build();
    let rep = run_async_rpc(handler, msg)?;
    rep.check_error_ext::<FsError>()?;
    rep.parse_header()
}

fn rpc_close(
    handler: &MasterHandler,
    path: &str,
    len: i64,
    commit_blocks: Vec<CommitBlock>,
    release_block_id: Option<i64>,
) -> CommonResult<()> {
    let req = CompleteFileRequest {
        path: path.to_string(),
        len,
        commit_blocks: commit_blocks
            .into_iter()
            .map(ProtoUtils::commit_block_to_pb)
            .collect(),
        release_block_id,
        ..Default::default()
    };
    let msg = Builder::new_rpc(RpcCode::CompleteFile)
        .req_id(Utils::req_id())
        .proto_header(req)
        .build();
    let mut ctx = RpcContext::new(&msg);
    handler.complete_file(&mut ctx)?;
    Ok(())
}

// Issue #433: a small file needs CreateFile + CompleteFile only.
#[test]
fn create_returns_first_block_and_close_commits_it() -> CommonResult<()> {
    let _serial = master_fs_test_serial();
    let handler = new_handler_for_test("first-block-create");
    let fs = handler.clone_fs();
    let path = "/first_block_a.log";

    let rep = rpc_create(&handler, path, first_block_client())?;
    let block = ProtoUtils::located_block_from_pb(rep.first_block.expect("first block"));
    assert_eq!(block.block.len, 0);
    assert!(!block.locs.is_empty());

    // Written: a plain close commits block 0 without any AddBlock.
    rpc_close(&handler, path, 10, vec![full_commit(&block, 10)], None)?;
    let blocks = fs.get_block_locations(path)?;
    assert_eq!(blocks.status.len, 10);
    assert_eq!(blocks.block_locs.len(), 1);
    assert_eq!(blocks.block_locs[0].block.id, block.block.id);
    Ok(())
}

#[test]
fn empty_file_close_releases_the_first_block() -> CommonResult<()> {
    let _serial = master_fs_test_serial();
    let handler = new_handler_for_test("first-block-empty");
    let fs = handler.clone_fs();
    let path = "/first_block_empty.log";

    let rep = rpc_create(&handler, path, first_block_client())?;
    let block = ProtoUtils::located_block_from_pb(rep.first_block.unwrap());
    rpc_close(&handler, path, 0, vec![], Some(block.block.id))?;

    // Without the release, the empty block 0 stays in the block list.
    let blocks = fs.get_block_locations(path)?;
    assert_eq!(blocks.status.len, 0);
    assert!(blocks.block_locs.is_empty());
    Ok(())
}

#[test]
fn requests_without_first_block_client_keep_the_old_contract() -> CommonResult<()> {
    let _serial = master_fs_test_serial();
    let handler = new_handler_for_test("first-block-legacy");
    let fs = handler.clone_fs();

    let rep = rpc_create(&handler, "/first_block_old.log", None)?;
    assert!(rep.first_block.is_none());
    assert!(fs
        .get_block_locations("/first_block_old.log")?
        .block_locs
        .is_empty());

    let rep = rpc_open(
        &handler,
        "/first_block_old2.log",
        OpenFlags::new_create(),
        None,
    )?;
    assert!(rep.first_block.is_none());
    Ok(())
}

#[test]
fn open_allocates_first_block_only_when_the_file_ends_up_empty() -> CommonResult<()> {
    let _serial = master_fs_test_serial();
    // The read-only open at the end is served as a read: a standby master
    // answers it only once follower block locations are ready, so this test
    // needs the active master.
    let handler = new_handler_with_active_master("first-block-open", |_| {});
    let path = "/first_block_open.log";

    // O_CREAT on a missing file.
    let rep = rpc_open(
        &handler,
        path,
        OpenFlags::new_create(),
        first_block_client(),
    )?;
    let block = ProtoUtils::located_block_from_pb(rep.first_block.expect("first block"));
    rpc_close(&handler, path, 10, vec![full_commit(&block, 10)], None)?;

    // Reopen for append: the file has data, so the old AddBlock path stays.
    let append = OpenFlags::new_write_only().set_append(true);
    let rep = rpc_open(&handler, path, append, first_block_client())?;
    assert!(rep.first_block.is_none());
    rpc_close(&handler, path, 10, vec![], None)?;

    // O_TRUNC empties the file, so block 0 comes back again.
    let trunc = OpenFlags::new_write_only().set_truncate(true);
    let rep = rpc_open(&handler, path, trunc, first_block_client())?;
    let block = ProtoUtils::located_block_from_pb(rep.first_block.expect("first block"));
    rpc_close(&handler, path, 4, vec![full_commit(&block, 4)], None)?;
    assert_eq!(handler.clone_fs().get_block_locations(path)?.status.len, 4);

    // Read-only open never allocates.
    let rep = rpc_open(
        &handler,
        path,
        OpenFlags::new_read_only(),
        first_block_client(),
    )?;
    assert!(rep.first_block.is_none());
    Ok(())
}

#[test]
fn released_first_block_replays_to_the_same_tree() -> CommonResult<()> {
    let _serial = master_fs_test_serial();
    let (fs, js, loader, _js2, fs2) = setup_pair("first-block-release");
    let path = "/first_block_replay.log";
    let status = fs.create(path, true)?;
    let block = fs
        .alloc_first_block(path, status.id, ClientAddress::default())
        .expect("first block");
    fs.complete_file_with_opts(
        path,
        Some(status.id),
        0,
        vec![],
        "",
        CompleteFileOptions {
            release_block_id: Some(block.block.id),
            ..Default::default()
        },
        None,
    )?;

    replay_all_then_duplicate_last(&js, &loader)?;
    assert_eq!(fs.sum_hash()?, fs2.sum_hash()?);
    assert!(fs2.get_block_locations(path)?.block_locs.is_empty());
    Ok(())
}

// Two names of one inode (hard links): renaming one onto the other is a POSIX
// no-op. The rename used to unlink the destination and then write back a
// stale clone of the source inode, persisting nlink = 2 for a single edge.
#[derive(Debug, PartialEq, Eq)]
struct HardLinkState {
    a: Option<(i64, u32)>,
    b: Option<(i64, u32)>,
    persisted_nlink: Option<u32>,
    edges_to_inode: usize,
    file_counts: (i64, i64),
    sum_hash: u128,
}

fn hard_link_state(fs: &MasterFilesystem, ino: i64) -> HardLinkState {
    // Resolve paths before taking the namespace read guard: the lock is not
    // reentrant.
    let status = |path: &str| fs.file_status(path).ok().map(|s| (s.id, s.nlink));
    let (a, b) = (status("/a"), status("/b"));
    let file_counts = fs.get_file_counts();
    let sum_hash = fs.sum_hash().unwrap();
    let guard = fs.fs_dir.read();
    let rocks = guard.get_rocks_store();
    let persisted_nlink = rocks.get_inode(ino).unwrap().map(|v| v.nlink().unwrap());
    let mut edges_to_inode = 0;
    for kv in rocks.iter_cf("edges").unwrap() {
        let (_key, value) = kv.unwrap();
        if i64::from_be_bytes(value[..8].try_into().unwrap()) == ino {
            edges_to_inode += 1;
        }
    }
    HardLinkState {
        a,
        b,
        persisted_nlink,
        edges_to_inode,
        file_counts,
        sum_hash,
    }
}

fn create_file_with_block_on_worker(
    fs: &MasterFilesystem,
    path: &str,
) -> CommonResult<(i64, i64, WorkerAddress)> {
    let client = ClientAddress::default();
    let status = fs.create(path, true)?;
    let block = fs.add_block(path, None, client.clone(), vec![], vec![], 0, None)?;
    let worker_address = block.locs[0].clone();
    fs.fs_dir.write().add_block_location(
        block.block.id,
        BlockLocation::with_id(worker_address.worker_id),
    )?;
    fs.complete_file(
        path,
        None,
        status.block_size,
        vec![full_commit(&block, status.block_size)],
        &client.client_name,
        false,
        None,
    )?;
    Ok((status.id, block.block.id, worker_address))
}

// Block deletes the master queued for a worker, as the worker sees them in its
// next heartbeat reply.
fn queued_block_deletes(
    handler: &MasterHandler,
    worker_address: &WorkerAddress,
) -> CommonResult<HashSet<i64>> {
    let heartbeat = Builder::new_rpc(RpcCode::WorkerHeartbeat)
        .proto_header(WorkerHeartbeatRequest {
            cluster_id: ClusterConf::format().cluster_id,
            worker_id: worker_address.worker_id,
            fs_ctime: 0,
            address: ProtoUtils::worker_address_to_pb(worker_address),
            failed_dirs: 0,
            status: HeartbeatStatus::Running.into(),
            software_version: String::new(),
            ..Default::default()
        })
        .build();
    let mut ctx = RpcContext::new(&heartbeat);
    let rep: WorkerHeartbeatResponse = handler.worker_heartbeat(&mut ctx)?.parse_header()?;
    Ok(ProtoUtils::worker_cmd_from_pb(rep.cmds)
        .into_iter()
        .flat_map(|cmd| match cmd {
            WorkerCommand::DeleteBlock(cmd) => cmd.blocks,
        })
        .collect())
}

fn create_file_with_block(fs: &MasterFilesystem, path: &str) -> CommonResult<(i64, i64)> {
    let client = ClientAddress::default();
    let status = fs.create(path, true)?;
    let block = fs.add_block(path, None, client.clone(), vec![], vec![], 0, None)?;
    fs.complete_file(
        path,
        None,
        status.block_size,
        vec![full_commit(&block, status.block_size)],
        &client.client_name,
        false,
        None,
    )?;
    Ok((status.id, block.id))
}

#[test]
fn test_rename_onto_own_hard_link_is_noop() -> CommonResult<()> {
    let _serial = master_fs_test_serial();
    let handler = new_handler_with_conf("rename-own-hard-link", |_| {});
    let fs = handler.clone_fs();
    let (ino, block_id, worker_address) = create_file_with_block_on_worker(&fs, "/a")?;
    fs.link("/a", "/b")?;
    let linked = hard_link_state(&fs, ino);
    assert_eq!(linked.a, Some((ino, 2)));
    assert_eq!(linked.b, Some((ino, 2)));
    assert_eq!(linked.persisted_nlink, Some(2));
    assert_eq!(linked.edges_to_inode, 2);

    // RENAME_NOREPLACE still reports the existing destination.
    let err = fs
        .rename("/a", "/b", RenameFlags::new(1))
        .expect_err("NOREPLACE onto an existing name must fail");
    assert!(err.to_string().contains("already exists"), "got: {err}");
    assert_eq!(hard_link_state(&fs, ino), linked);

    // RENAME_EXCHANGE of two names of one inode stays a no-op.
    fs.rename("/a", "/b", RenameFlags::new(2))?;
    assert_eq!(hard_link_state(&fs, ino), linked);

    // A plain rename keeps both names and the link count.
    fs.rename("/a", "/b", RenameFlags::empty())?;
    let renamed = hard_link_state(&fs, ino);
    assert_eq!(renamed.a, Some((ino, 2)), "/a must survive: {renamed:?}");
    assert_eq!(renamed.b, Some((ino, 2)), "/b must survive: {renamed:?}");
    assert_eq!(renamed.persisted_nlink, Some(2), "{renamed:?}");
    assert_eq!(renamed.edges_to_inode, 2, "{renamed:?}");
    assert_eq!(renamed.file_counts, linked.file_counts);

    // Dropping the first name keeps the file; dropping the last reclaims the
    // inode and its blocks.
    let first = fs.delete("/a", false)?;
    assert_eq!(first.inodes, 0, "inode freed with a name left");
    assert!(
        !queued_block_deletes(&handler, &worker_address)?.contains(&block_id),
        "block queued for removal while a name remains"
    );
    let kept = hard_link_state(&fs, ino);
    assert_eq!(kept.b, Some((ino, 1)), "{kept:?}");
    assert_eq!(kept.persisted_nlink, Some(1), "{kept:?}");
    assert_eq!(kept.edges_to_inode, 1, "{kept:?}");

    let last = fs.delete("/b", false)?;
    assert_eq!(last.inodes, 1, "last unlink must free the inode");
    let queued = queued_block_deletes(&handler, &worker_address)?;
    assert!(
        queued.contains(&block_id),
        "block {block_id} was not queued for removal: {queued:?}"
    );
    let gone = hard_link_state(&fs, ino);
    assert_eq!(gone.persisted_nlink, None, "inode leaked: {gone:?}");
    assert_eq!(gone.edges_to_inode, 0, "{gone:?}");
    Ok(())
}

#[test]
fn test_idempotent_rename_onto_own_hard_link() -> CommonResult<()> {
    let _serial = master_fs_test_serial();
    let (fs, js, loader, _js2, fs2) = setup_pair("rename-own-hard-link");
    let (ino, _block_id) = create_file_with_block(&fs, "/a")?;
    fs.link("/a", "/b")?;
    fs.rename("/a", "/b", RenameFlags::empty())?;

    let entries = js.fs().fs_dir.read().take_entries();
    apply_entries(&loader, &entries, 1)?;

    let live = hard_link_state(&fs, ino);
    let replayed = hard_link_state(&fs2, ino);
    assert_eq!(live, replayed, "replay must match the live namespace");
    assert_eq!(replayed.a, Some((ino, 2)), "{replayed:?}");
    assert_eq!(replayed.b, Some((ino, 2)), "{replayed:?}");
    assert_eq!(replayed.persisted_nlink, Some(2), "{replayed:?}");
    assert_eq!(replayed.edges_to_inode, 2, "{replayed:?}");
    Ok(())
}
