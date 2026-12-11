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

use bytes::BytesMut;
use curvine_client::file::CurvineFileSystem;
use curvine_config::ClusterConf;
use curvine_core_error::{CommonError, CommonResult};
use curvine_fs_api::{Path, Reader, Writer};
use curvine_model::{BlockLocation, CreateFileOptsBuilder, FileBlocks, StorageType, WorkerAddress};
use curvine_runtime::common::Utils;
use curvine_runtime::runtime::RpcRuntime;
use curvine_tests::Testing;
use log::info;
use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tempfile::TempDir;

/// Create a test configuration for replication testing
/// 2 masters, 3 workers, no S3 mounting
#[allow(dead_code)]
fn create_test_config(tmp_dir: &TempDir) -> ClusterConf {
    let root = tmp_dir.path().to_str().unwrap();
    let mut conf = ClusterConf::default();

    // Block configuration
    conf.client.block_size = 64 * 1024; // 64KB
    conf.master.min_block_size = 64 * 1024;
    conf.master.min_replication = 1;
    conf.master.max_replication = 3;
    conf.master.block_replication_enabled = true;

    // Test directories (will be overridden by MiniCluster)
    conf.master.meta_dir = format!("{}/meta", root);
    conf.journal.journal_dir = format!("{}/journal", root);
    conf.worker.data_dir = vec![format!("{}/data", root)];

    // Network configuration (will be overridden by MiniCluster)
    conf.master.hostname = "127.0.0.1".to_string();
    conf.worker.hostname = "127.0.0.1".to_string();
    conf.journal.hostname = "127.0.0.1".to_string();

    // Timeouts and intervals
    // conf.master.heartbeat_interval_ms = 1000;
    // conf.worker.heartbeat_interval_ms = 1000;

    conf
}

/// Test end-to-end replication functionality
/// This test verifies that when blocks become under-replicated,
/// the replication manager automatically replicates them to ensure data availability
#[test]
fn test_block_replication_e2e() -> CommonResult<()> {
    // Build base config via Testing builder (loads default conf), then tweak replication params
    let testing = Testing::builder()
        .default()
        .masters(2)
        .workers(3)
        .mutate_conf(|conf| {
            conf.client.block_size_str = "64KB".to_string();
            conf.master.min_block_size = 64 * 1024;
            conf.master.min_replication = 1;
            conf.master.max_replication = 3;
            conf.master.block_replication_enabled = true;
        })
        .build()?;
    let cluster = testing.start_cluster()?;
    let conf = testing.get_active_cluster_conf()?;
    let rt = Arc::new(conf.client_rpc_conf().create_runtime());
    let fs = testing.get_fs(Some(rt.clone()), Some(conf))?;

    let path = Path::from_str("/replication_test.dat")?;
    let test_data = generate_test_data(200 * 1024); // 200KB data (will create ~3-4 blocks)

    info!("Writing test file: {} bytes", test_data.len());
    let file_blocks = rt.block_on(async { write_test_file(&fs, &path, &test_data).await })?;

    info!("File written with {} blocks", file_blocks.block_locs.len());

    // Step 2: Get initial block locations
    let initial_locations = rt.block_on(async { get_block_locations(&fs, &path).await })?;

    info!(
        "Initial block locations: {} total locations",
        initial_locations.len()
    );
    for (block_id, locations) in &initial_locations {
        info!("Block {} has {} replicas", block_id, locations.len());
    }

    // Step 3: Remove one real metadata location so the block is genuinely
    // under-replicated. Merely submitting an already healthy block would ask the
    // scheduler to exceed the file's configured replica count.
    let master_replication_manager = cluster.get_active_master_replication_manager();
    let master_filesystem = cluster.get_active_master_fs();
    let first_block = file_blocks.block_locs.first().unwrap();
    let block_id = first_block.block.id;
    let target_replica_count = file_blocks.status.replicas as usize;
    let removed_location = first_block
        .locs
        .last()
        .expect("replication test file must have at least one location")
        .clone();

    info!("Simulating under-replication for block {}", block_id);
    let fs_dir = master_filesystem.fs_dir();
    fs_dir.write().block_report(vec![(
        false,
        block_id,
        BlockLocation {
            worker_id: removed_location.worker_id,
            storage_type: Default::default(),
        },
    )])?;
    let under_replicated_locations =
        rt.block_on(async { get_block_locations(&fs, &path).await })?;
    assert_eq!(
        target_replica_count - 1,
        replica_count(&under_replicated_locations, block_id)
    );

    master_replication_manager
        .report_under_replicated_blocks(removed_location.worker_id, vec![block_id])?;

    // Step 4: Wait until replication restores the configured replica count.
    info!("Waiting for replication to complete...");
    let deadline = Instant::now() + Duration::from_secs(8);
    let final_locations = loop {
        let current_locations = rt.block_on(async { get_block_locations(&fs, &path).await })?;
        let current_replica_count = replica_count(&current_locations, block_id);
        if current_replica_count == target_replica_count {
            break current_locations;
        }
        if Instant::now() >= deadline {
            return Err(CommonError::from(format!(
                "block {} did not recover its configured replica count before timeout (expected={}, actual={})",
                block_id, target_replica_count, current_replica_count
            )));
        }
        std::thread::sleep(Duration::from_millis(100));
    };

    info!("Final block locations after replication:");
    for (block_id, locations) in &final_locations {
        info!("Block {} has {} replicas", block_id, locations.len());
    }

    let target_block_locations = final_locations
        .get(&block_id)
        .ok_or_else(|| CommonError::from("Target block not found in final locations"))?;
    let replicated_location = target_block_locations
        .iter()
        .find(|candidate| {
            !under_replicated_locations
                .get(&block_id)
                .is_some_and(|locations| {
                    locations
                        .iter()
                        .any(|location| location.worker_id == candidate.worker_id)
                })
        })
        .ok_or_else(|| CommonError::from("No new replication target was recorded"))?;

    // Step 5: Keep only the location produced by replication and verify it can
    // serve the complete file.
    let reports = target_block_locations
        .iter()
        .filter(|location| location.worker_id != replicated_location.worker_id)
        .map(|location| {
            (
                false,
                block_id,
                BlockLocation {
                    worker_id: location.worker_id,
                    storage_type: Default::default(),
                },
            )
        })
        .collect();
    fs_dir.write().block_report(reports)?;
    let latest_locations = rt.block_on(async { get_block_locations(&fs, &path).await })?;
    let first_block_locations = latest_locations.get(&block_id).unwrap();
    assert_eq!(1, first_block_locations.len());
    assert_eq!(
        replicated_location.worker_id,
        first_block_locations[0].worker_id
    );

    // Step 7: Verify data integrity
    info!("Verifying data integrity after replication");
    let read_data = rt.block_on(async { read_test_file(&fs, &path).await })?;
    info!("Expected: {}. Real: {}", test_data.len(), read_data.len());

    if read_data == test_data {
        info!("✓ Data integrity verified - all data matches original");
    } else {
        return Err(CommonError::from("Data integrity check failed"));
    }

    info!("✅ End-to-end replication test completed successfully");
    Ok(())
}

#[test]
fn test_replication_replaces_a_decommissioned_only_source() -> CommonResult<()> {
    decommission_replication(false, false)
}

#[test]
fn test_replication_releases_decommissioned_source_when_enabled() -> CommonResult<()> {
    decommission_replication(true, false)
}

#[cfg(feature = "fault-injection")]
#[test]
fn test_replication_does_not_release_source_before_metadata_commit() -> CommonResult<()> {
    decommission_replication(true, true)
}

fn decommission_replication(drain_enabled: bool, fail_commit: bool) -> CommonResult<()> {
    let testing = Testing::builder()
        .default()
        .masters(1)
        .workers(2)
        .mutate_conf(move |conf| {
            conf.master.min_replication = 1;
            conf.master.block_replication_enabled = true;
            if drain_enabled {
                conf.master.decommission_drain_enabled = true;
                conf.master.heartbeat_interval = "200ms".into();
                conf.master.block_replication_retry_interval = "100ms".into();
            }
        })
        .mutate_worker_conf(|index, conf| {
            conf.worker.hostname = if index == 0 { "127.0.0.1" } else { "localhost" }.into();
        })
        .build()?;
    let cluster = testing.start_cluster()?;
    let conf = testing.get_active_cluster_conf()?;
    let rt = Arc::new(conf.client_rpc_conf().create_runtime());
    let fs = testing.get_fs(Some(rt.clone()), Some(conf))?;
    // Keep this fault's block ID distinct from the other in-process clusters.
    if fail_commit {
        for index in 0..24 {
            let path = Path::from_str(format!("/drain-padding-{index}"))?;
            rt.block_on(write_test_file_with_replicas(&fs, &path, b"padding", 1))?;
        }
    }
    let path = Path::from_str(if drain_enabled {
        "/replication-drain-source.data"
    } else {
        "/replication-decommissioned-source.data"
    })?;
    let data = generate_test_data(16 * 1024);
    let blocks = rt.block_on(write_test_file_with_replicas(&fs, &path, &data, 1))?;
    let block = &blocks.block_locs[0];
    assert_eq!(block.locs.len(), 1);
    let source = &block.locs[0];
    let block_id = block.block.id;
    let master_fs = cluster.get_active_master_fs();
    assert_eq!(
        master_fs
            .worker_manager
            .write()
            .add_dcm(vec![source.hostname.clone()])
            .len(),
        1
    );
    assert_eq!(
        master_fs.fs_dir.read().get_block_locations(block_id)?.len(),
        1
    );

    #[cfg(feature = "fault-injection")]
    let commit_fault = if fail_commit {
        use curvine_fault::{FaultRuleBuilder, FaultRuntime};
        struct Rule(String);
        impl Drop for Rule {
            fn drop(&mut self) {
                let _ = FaultRuntime::process().remove(&self.0);
            }
        }
        let rule = Rule(format!("drain-commit-{block_id}"));
        FaultRuntime::process().configure(
            &rule.0,
            FaultRuleBuilder::named("master.replication.before_metadata_commit")
                .matches("block_id", block_id)?
                .return_error("defer the replacement location commit")?,
        )?;
        Some(rule)
    } else {
        None
    };
    // Marking alone does not trigger a copy. Submit the demand while the old
    // location is still present: raw count == desired count.
    cluster
        .get_active_master_replication_manager()
        .report_under_replicated_blocks(source.worker_id, vec![block_id])?;
    #[cfg(feature = "fault-injection")]
    if let Some(rule) = commit_fault {
        let source_store = cluster.worker_stores.get(&source.worker_id).unwrap();
        let deadline = Instant::now() + Duration::from_secs(8);
        // Observe several failed commits, leaving time for source heartbeats
        // to dispatch a command if it was incorrectly queued on copy success.
        while curvine_fault::FaultRuntime::process()
            .rule(&rule.0)?
            .unwrap()
            .executions
            < 4
        {
            assert!(
                Instant::now() < deadline,
                "expected repeated metadata commit failures"
            );
            assert!(source_store.get_block(block_id).is_ok());
            std::thread::sleep(Duration::from_millis(20));
        }
        assert!(source_store.get_block(block_id).is_ok());
        let locations = master_fs.fs_dir.read().get_block_locations(block_id)?;
        assert_eq!(locations.len(), 1);
        assert_eq!(locations[0].worker_id, source.worker_id);
        drop(rule);
    }
    let deadline = Instant::now() + Duration::from_secs(8);
    loop {
        let locations = master_fs.fs_dir.read().get_block_locations(block_id)?;
        let source_present = locations
            .iter()
            .any(|loc| loc.worker_id == source.worker_id);
        let has_replacement = locations
            .iter()
            .any(|loc| loc.worker_id != source.worker_id);
        if has_replacement && source_present != drain_enabled {
            // Only the fault-injection builds retain live worker stores.
            #[cfg(feature = "fault-injection")]
            {
                let source_store = cluster.worker_stores.get(&source.worker_id).unwrap();
                assert_eq!(source_store.get_block(block_id).is_ok(), !drain_enabled);
            }
            break;
        }
        if Instant::now() >= deadline {
            return Err(CommonError::from(format!(
                "block {block_id} was not replicated from {source}"
            )));
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    // Normal reads only return the Live replacement; verify what it copied.
    assert_eq!(rt.block_on(read_test_file(&fs, &path))?, data);
    Ok(())
}

#[cfg(feature = "fault-injection")]
#[test]
fn fenced_move_releases_only_named_source() -> CommonResult<()> {
    fenced_move(None)
}

#[cfg(feature = "fault-injection")]
#[test]
fn fenced_move_preserves_source_on_commit_failure() -> CommonResult<()> {
    fenced_move(Some(false))
}

#[cfg(feature = "fault-injection")]
#[test]
fn fenced_move_preserves_source_on_term_change() -> CommonResult<()> {
    fenced_move(Some(true))
}

#[cfg(feature = "fault-injection")]
fn fenced_move(interrupt: Option<bool>) -> CommonResult<()> {
    use curvine_fault::{FaultRuleBuilder, FaultRuntime};
    use curvine_server::master::replication::master_replication_manager::MoveRequest;

    let testing = Testing::builder()
        .default()
        .masters(1)
        .workers(3)
        .mutate_conf(|conf| {
            conf.master.io_threads = 2;
            conf.master.worker_threads = 2;
            conf.master.actor_threads = 2;
            conf.journal.io_threads = 2;
            conf.journal.worker_threads = 2;
            conf.client.io_threads = 2;
            conf.client.worker_threads = 2;
            conf.master.block_replication_enabled = false;
            conf.master.decommission_drain_enabled = true;
            conf.master.block_replication_retry_interval = "100ms".into();
            conf.master.heartbeat_interval = "200ms".into();
        })
        .mutate_worker_conf(|_, conf| {
            conf.worker.io_threads = 2;
            conf.worker.worker_threads = 2;
            conf.worker.transfer_blocking_threads = 4;
        })
        .build()?;
    let cluster = testing.start_cluster()?;
    let conf = testing.get_active_cluster_conf()?;
    let rt = Arc::new(conf.client_rpc_conf().create_runtime());
    let fs = testing.get_fs(Some(rt.clone()), Some(conf))?;
    let path = Path::from_str("/fenced-move.data")?;
    let data = generate_test_data(16 * 1024);
    let blocks = rt.block_on(write_test_file_with_replicas(&fs, &path, &data, 2))?;
    let block = &blocks.block_locs[0];
    let block_id = block.block.id;
    let source = block.locs[1].worker_id;
    let survivor = block.locs[0].worker_id;
    let target = cluster
        .worker_stores
        .iter()
        .map(|entry| *entry.key())
        .find(|&id| id != source && id != survivor)
        .unwrap();
    let master = cluster.get_active_master_fs();
    let manager = cluster.get_active_master_replication_manager();
    let request = {
        let wm = master.worker_manager.read();
        MoveRequest {
            source,
            source_session: wm.get_worker(source).unwrap().worker_session_id.clone(),
            target,
            target_session: wm.get_worker(target).unwrap().worker_session_id.clone(),
        }
    };
    let store = |id| cluster.worker_stores.get(&id).unwrap();
    let runtime = FaultRuntime::process();
    let rule_id = format!("move-{block_id}");
    struct ResetRule<'a>(&'a str);
    impl Drop for ResetRule<'_> {
        fn drop(&mut self) {
            let _ = FaultRuntime::process().remove(self.0);
        }
    }
    let _reset = ResetRule(&rule_id);
    if let Some(change_term) = interrupt {
        let point = if change_term {
            "worker.replication.before_copy"
        } else {
            "master.replication.before_metadata_commit"
        };
        let builder = FaultRuleBuilder::named(point)
            .matches("block_id", block_id)?
            .times(1)?;
        let rule = if change_term {
            builder.delay(1_000)?
        } else {
            builder.return_error("Move metadata commit rejected")?
        };
        runtime.configure(&rule_id, rule)?;
    }
    assert!(manager.try_queue_move(block_id, request));
    let deadline = Instant::now() + Duration::from_secs(15);
    let wait = |condition: &mut dyn FnMut() -> bool| {
        while !condition() {
            assert!(
                Instant::now() < deadline,
                "Move did not reach expected state"
            );
            std::thread::sleep(Duration::from_millis(20));
        }
    };
    if let Some(change_term) = interrupt {
        wait(&mut || {
            runtime
                .rule(&rule_id)
                .unwrap()
                .is_some_and(|rule| rule.executions == 1)
        });
        if change_term {
            let term = master.master_monitor.term() + 1;
            master.master_monitor.set_term_for_test(term);
            master.master_monitor.set_applied_term_for_test(term);
        }
        // Wait for reconciliation to release the token and ordinary inventory
        // to publish the extra copy. That path must not release the source.
        wait(&mut || {
            master
                .fs_dir
                .read()
                .get_block_locations(block_id)
                .unwrap()
                .len()
                == 3
        });
        assert!(store(source).get_block(block_id).is_ok());
    } else {
        wait(&mut || {
            let mut ids: Vec<_> = master
                .fs_dir
                .read()
                .get_block_locations(block_id)
                .unwrap()
                .iter()
                .map(|location| location.worker_id)
                .collect();
            ids.sort_unstable();
            let mut expected = [survivor, target];
            expected.sort_unstable();
            ids == expected
        });
        assert!(store(source).get_block(block_id).is_err());
    }
    assert!(store(survivor).get_block(block_id).is_ok());
    assert!(store(target).get_block(block_id).is_ok());
    assert_eq!(rt.block_on(read_test_file(&fs, &path))?, data);
    Ok(())
}

#[cfg(feature = "fault-injection")]
#[test]
fn test_background_decommission_drain_without_repair() -> CommonResult<()> {
    background_decommission_drain(DrainTestMode::Normal)
}

#[cfg(feature = "fault-injection")]
#[test]
fn test_background_decommission_drain_resumes_after_term_change() -> CommonResult<()> {
    background_decommission_drain(DrainTestMode::ChangeTerm)
}

#[cfg(feature = "fault-injection")]
#[test]
fn test_background_decommission_drain_pauses_new_work_via_cli() -> CommonResult<()> {
    background_decommission_drain(DrainTestMode::Pause)
}

#[cfg(feature = "fault-injection")]
#[derive(Clone, Copy, PartialEq, Eq)]
enum DrainTestMode {
    Normal,
    ChangeTerm,
    Pause,
}

#[cfg(feature = "fault-injection")]
fn background_decommission_drain(mode: DrainTestMode) -> CommonResult<()> {
    use clap::Parser;
    use curvine_cli::cmds::NodeCommand;
    use curvine_fault::{FaultRuleBuilder, FaultRuntime};
    use curvine_server::master::fs::DrainState;

    let testing = Testing::builder()
        .default()
        .masters(1)
        .workers(3)
        .mutate_conf(|conf| {
            conf.master.min_replication = 1;
            conf.master.io_threads = 2;
            conf.master.worker_threads = 2;
            conf.master.actor_threads = 2;
            conf.journal.io_threads = 2;
            conf.journal.worker_threads = 2;
            conf.client.io_threads = 2;
            conf.client.worker_threads = 2;
            conf.master.block_replication_enabled = false;
            conf.master.decommission_drain_enabled = true;
            conf.master.decommission_scan_interval_ms = 50;
            conf.master.decommission_blocks_per_scan = 1;
            conf.master.decommission_max_inflight_per_worker = 1;
            conf.journal.decommission_intent_enabled = true;
            conf.master.block_replication_retry_interval = "100ms".into();
            conf.master.heartbeat_interval = "200ms".into();
        })
        .mutate_worker_conf(|index, conf| {
            // Distinct intent keys, but all resolve to the same loopback IP.
            conf.worker.hostname = ["127.0.0.1", "localhost", "127.1"][index].into();
            conf.worker.io_threads = 2;
            conf.worker.worker_threads = 2;
            conf.worker.transfer_blocking_threads = 4;
        })
        .build()?;
    let cluster = testing.start_cluster()?;
    let conf = testing.get_active_cluster_conf()?;
    let rt = Arc::new(conf.client_rpc_conf().create_runtime());
    let fs = testing.get_fs(Some(rt.clone()), Some(conf.clone()))?;
    let data = generate_test_data(16 * 1024);
    let mut by_source: HashMap<_, Vec<_>> = HashMap::new();
    let mut selected = None;
    for index in 0..4 {
        let path = Path::from_str(format!("/background-drain-{index}.data"))?;
        let blocks = rt.block_on(write_test_file_with_replicas(&fs, &path, &data, 1))?;
        let block = &blocks.block_locs[0];
        let source = block.locs[0].clone();
        let files = by_source.entry(source.worker_id).or_default();
        files.push((path, block.block.id));
        if mode != DrainTestMode::Pause || files.len() == 2 {
            selected = Some((source, std::mem::take(files)));
            break;
        }
    }
    let (source, mut files) =
        selected.expect("four one-replica files on three Workers must share a Worker");
    files.sort_unstable_by_key(|(_, id)| *id as u64);
    let block_id = files[0].1;
    let master = cluster.get_active_master_fs();
    let runtime = FaultRuntime::process();
    let rule = format!("background-drain-{block_id}");
    struct ResetRule<'a>(&'a str);
    impl Drop for ResetRule<'_> {
        fn drop(&mut self) {
            let _ = FaultRuntime::process().remove(self.0);
        }
    }
    let _reset = ResetRule(&rule);
    if mode != DrainTestMode::Normal {
        runtime.configure(
            &rule,
            FaultRuleBuilder::named("worker.replication.before_copy")
                .matches("block_id", block_id)?
                .times(1)?
                .delay(1_500)?,
        )?;
    }
    let node = |args: &[&str]| {
        let cmd = NodeCommand::try_parse_from(args).unwrap();
        rt.block_on(cmd.execute(fs.fs_client(), conf.clone()))
    };
    if mode == DrainTestMode::Pause {
        node(&[
            "node",
            "--add-decommission",
            "--",
            &format!("{}:{}", source.hostname, source.rpc_port),
        ])?;
    } else {
        master
            .worker_manager
            .write()
            .add_dcm(vec![source.hostname.clone()]);
    }
    let deadline = Instant::now() + Duration::from_secs(15);
    if mode != DrainTestMode::Normal {
        while runtime
            .rule(&rule)?
            .is_none_or(|entry| entry.executions == 0)
        {
            assert!(Instant::now() < deadline, "drain never started copying");
            std::thread::sleep(Duration::from_millis(20));
        }
    }
    if mode == DrainTestMode::ChangeTerm {
        // Simulate the serving epoch changing after Prepare and before the copy
        // reports completion. A former term cannot publish a drain result.
        let term = master.master_monitor.term() + 1;
        master.master_monitor.set_term_for_test(term);
        master.master_monitor.set_applied_term_for_test(term);
        assert!(master
            .decommission_progress()
            .iter()
            .all(|row| row.state != DrainState::Drained));
    }
    if mode == DrainTestMode::Pause {
        node(&["node", "--pause-decommission", &source.hostname])?;
        node(&[
            "node",
            &format!("--decommission-status={}", source.hostname),
        ])?;
        let locations = |id| master.fs_dir.read().get_block_locations(id);
        let second_id = files[1].1;
        // The first copy may finish, but the paused monitor must neither start
        // the next copy nor dispatch a new source deletion.
        while locations(block_id)?.len() != 2 {
            assert!(Instant::now() < deadline, "in-flight copy did not finish");
            std::thread::sleep(Duration::from_millis(50));
        }
        for _ in 0..8 {
            assert_eq!(locations(second_id)?.len(), 1);
            assert_eq!(locations(block_id)?.len(), 2);
            std::thread::sleep(Duration::from_millis(50));
        }
        node(&["node", "--resume-decommission", &source.hostname])?;
    }
    loop {
        // These are native Curvine files: there is no UFS to fall back to.
        for (path, _) in &files {
            assert_eq!(rt.block_on(read_test_file(&fs, path))?, data);
        }
        if master
            .decommission_progress()
            .iter()
            .any(|row| row.worker_id == Some(source.worker_id) && row.state == DrainState::Drained)
        {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "drain did not finish: {:?}",
            master.decommission_progress()
        );
        std::thread::sleep(Duration::from_millis(50));
    }
    assert_eq!(
        cluster
            .worker_stores
            .get(&source.worker_id)
            .unwrap()
            .block_count()?,
        0
    );
    for (_, id) in files {
        assert_eq!(master.fs_dir.read().get_block_locations(id)?.len(), 1);
    }
    Ok(())
}

/// Replication reports the destination writer's actual storage tier after fallback.
#[test]
fn test_replication_persists_destination_actual_storage_type() -> CommonResult<()> {
    const REPLICATION_TIMEOUT: Duration = Duration::from_secs(8);
    const REPLICATION_POLL_INTERVAL: Duration = Duration::from_millis(100);

    let testing = Testing::builder()
        .default()
        .masters(1)
        .workers(3)
        .mutate_conf(|conf| {
            conf.master.worker_policy = "robin".to_string();
            conf.master.min_replication = 1;
            conf.master.max_replication = 3;
            conf.master.block_replication_enabled = true;
        })
        .mutate_worker_conf(|index, conf| {
            let storage_type = if index < 2 { "MEM" } else { "DISK" };
            conf.worker.data_dir = conf
                .worker
                .data_dir
                .iter()
                .map(|path| format!("[{storage_type}:512MB]{path}"))
                .collect();
        })
        .build()?;
    let cluster = testing.start_cluster()?;
    let mem_worker_ports = [
        cluster.worker_conf[0].worker.rpc_port as u32,
        cluster.worker_conf[1].worker.rpc_port as u32,
    ];
    let disk_worker_port = cluster.worker_conf[2].worker.rpc_port as u32;
    let mut conf = testing.get_active_cluster_conf()?;
    conf.client.replicas = 2;
    conf.client.short_circuit = false;
    conf.client.storage_type = StorageType::Mem;
    conf.client.storage_type_str = "mem".to_string();
    let rt = Arc::new(conf.client_rpc_conf().create_runtime());
    let fs = testing.get_fs(Some(rt.clone()), Some(conf))?;

    let path = Path::from_str("/replication_actual_storage_type.data")?;
    let test_data = generate_test_data(16 * 1024);
    let file_blocks =
        rt.block_on(async { write_test_file_with_replicas(&fs, &path, &test_data, 2).await })?;
    let block = file_blocks
        .block_locs
        .first()
        .ok_or_else(|| CommonError::from("replication fallback test created no blocks"))?;
    assert_eq!(block.locs.len(), 2);
    assert!(block
        .locs
        .iter()
        .all(|location| mem_worker_ports.contains(&location.rpc_port)));
    let block_id = block.block.id;
    let retained_source = block.locs[0].clone();
    let removed_source = block.locs[1].clone();

    let master_fs = cluster.get_active_master_fs();
    master_fs.fs_dir.write().block_report(vec![(
        false,
        block_id,
        BlockLocation::new(removed_source.worker_id, StorageType::Mem),
    )])?;
    cluster
        .get_active_master_replication_manager()
        .report_under_replicated_blocks(removed_source.worker_id, vec![block_id])?;

    let deadline = Instant::now() + REPLICATION_TIMEOUT;
    let replicated_location = loop {
        let blocks = rt.block_on(async { fs.get_block_locations(&path).await })?;
        let locations = &blocks.block_locs[0].locs;
        if let Some(location) = locations
            .iter()
            .find(|location| location.worker_id != retained_source.worker_id)
        {
            break location.clone();
        }
        if Instant::now() >= deadline {
            return Err(CommonError::from(format!(
                "block {block_id} did not replicate to the Disk-only worker before timeout"
            )));
        }
        std::thread::sleep(REPLICATION_POLL_INTERVAL);
    };

    assert_eq!(replicated_location.rpc_port, disk_worker_port);
    let locations = master_fs.fs_dir.read().get_block_locations(block_id)?;
    let target_location = locations
        .iter()
        .find(|location| location.worker_id == replicated_location.worker_id)
        .ok_or_else(|| CommonError::from("replicated target missing from Master metadata"))?;
    assert_eq!(target_location.storage_type, StorageType::Disk);

    let read_data = rt.block_on(async { read_test_file(&fs, &path).await })?;
    assert_eq!(read_data, test_data);
    Ok(())
}

/// Test replication with worker failure simulation  
#[test]
fn test_replication_with_simulated_worker_failure() -> CommonResult<()> {
    let testing = Testing::builder()
        .default()
        .masters(2)
        .workers(4)
        .mutate_conf(|conf| {
            conf.client.block_size_str = "32KB".to_string();
            conf.master.min_block_size = 32 * 1024;
            conf.master.min_replication = 1;
            conf.master.max_replication = 3;
            conf.master.block_replication_enabled = true;
        })
        .build()?;
    let cluster = testing.start_cluster()?;
    let conf = testing.get_active_cluster_conf()?;
    let rt = Arc::new(conf.client_rpc_conf().create_runtime());
    let fs = testing.get_fs(Some(rt.clone()), Some(conf))?;

    // Write multiple files to distribute blocks across workers
    let files = vec![
        ("/repl_test_1.dat", 80 * 1024),  // ~2-3 blocks
        ("/repl_test_2.dat", 120 * 1024), // ~3-4 blocks
        ("/repl_test_3.dat", 60 * 1024),  // ~2 blocks
    ];

    let mut all_blocks = Vec::new();
    let mut test_data_map = std::collections::HashMap::new();

    for (file_path, size) in files {
        let path = Path::from_str(file_path)?;
        let test_data = generate_test_data(size);

        info!("Writing file {}: {} bytes", file_path, size);
        let file_blocks = rt.block_on(async { write_test_file(&fs, &path, &test_data).await })?;

        all_blocks.extend(file_blocks.block_locs.iter().map(|b| b.block.id));
        test_data_map.insert(file_path.to_string(), test_data);
    }

    info!(
        "Created {} blocks across {} files",
        all_blocks.len(),
        test_data_map.len()
    );

    // Wait for initial replication to complete
    Utils::sleep(2000);

    // Get master filesystem and replication manager
    let replication_manager = cluster.get_active_master_replication_manager();

    // Simulate multiple blocks becoming under-replicated
    let blocks_to_replicate = all_blocks[0..std::cmp::min(3, all_blocks.len())].to_vec();

    info!(
        "Simulating under-replication for {} blocks",
        blocks_to_replicate.len()
    );
    replication_manager.report_under_replicated_blocks(1, blocks_to_replicate)?;

    // Wait for replication
    Utils::sleep(8000);

    // Verify all files can still be read correctly
    for (file_path, expected_data) in test_data_map {
        let path = Path::from_str(&file_path)?;
        info!("Verifying file: {}", file_path);

        let read_data = rt.block_on(async { read_test_file(&fs, &path).await })?;

        if read_data != expected_data {
            return Err(CommonError::from(format!(
                "Data integrity failed for {}",
                file_path
            )));
        }
    }

    info!("✅ Replication with simulated worker failure test completed successfully");
    Ok(())
}

/// Replication must size the target from source block metadata rather than the
/// worker client's unrelated default block size.
#[test]
fn test_replication_honors_source_block_capacity() -> CommonResult<()> {
    const CLIENT_DEFAULT_BLOCK_SIZE: i64 = 32 * 1024;
    const FILE_BLOCK_SIZE: i64 = 64 * 1024;
    const FILE_SIZE: usize = 96 * 1024;
    const REPLICATION_TIMEOUT: Duration = Duration::from_secs(8);
    const REPLICATION_POLL_INTERVAL: Duration = Duration::from_millis(100);

    let testing = Testing::builder()
        .default()
        .masters(2)
        .workers(3)
        .mutate_conf(|conf| {
            conf.client.block_size_str = format!("{CLIENT_DEFAULT_BLOCK_SIZE}B");
            conf.master.min_block_size = CLIENT_DEFAULT_BLOCK_SIZE;
            conf.master.min_replication = 1;
            conf.master.max_replication = 3;
            conf.master.block_replication_enabled = true;
        })
        .build()?;
    let cluster = testing.start_cluster()?;
    let mut conf = testing.get_active_cluster_conf()?;
    conf.client.block_size_str = format!("{FILE_BLOCK_SIZE}B");
    conf.client.init()?;
    let rt = Arc::new(conf.client_rpc_conf().create_runtime());
    let fs = testing.get_fs(Some(rt.clone()), Some(conf))?;

    let path = Path::from_str("/replication_large_block.dat")?;
    let test_data = generate_test_data(FILE_SIZE);
    let file_blocks = rt.block_on(async { write_test_file(&fs, &path, &test_data).await })?;
    let oversized_block = file_blocks
        .block_locs
        .iter()
        .find(|block| block.block.len > CLIENT_DEFAULT_BLOCK_SIZE)
        .expect("missing block larger than the worker client default");
    let block_id = oversized_block.block.id;
    let target_replica_count = file_blocks.status.replicas as usize;
    let removed_location = oversized_block
        .locs
        .last()
        .expect("replication test file must have at least one location")
        .clone();

    let fs_dir = cluster.get_active_master_fs().fs_dir();
    fs_dir.write().block_report(vec![(
        false,
        block_id,
        BlockLocation {
            worker_id: removed_location.worker_id,
            storage_type: Default::default(),
        },
    )])?;
    let under_replicated_locations =
        rt.block_on(async { get_block_locations(&fs, &path).await })?;
    assert_eq!(
        target_replica_count - 1,
        replica_count(&under_replicated_locations, block_id)
    );

    cluster
        .get_active_master_replication_manager()
        .report_under_replicated_blocks(removed_location.worker_id, vec![block_id])?;

    let deadline = Instant::now() + REPLICATION_TIMEOUT;
    let final_locations = loop {
        let current_locations = rt.block_on(async { get_block_locations(&fs, &path).await })?;
        let current_replica_count = replica_count(&current_locations, block_id);
        if current_replica_count == target_replica_count {
            break current_locations;
        }
        if Instant::now() >= deadline {
            return Err(CommonError::from(format!(
                "oversized block {} did not recover its configured replica count before timeout (expected={}, actual={})",
                block_id, target_replica_count, current_replica_count
            )));
        }
        std::thread::sleep(REPLICATION_POLL_INTERVAL);
    };

    let final_block_locations = final_locations
        .get(&block_id)
        .ok_or_else(|| CommonError::from("oversized block missing after replication"))?;
    let replicated_location = final_block_locations
        .iter()
        .find(|candidate| {
            !under_replicated_locations
                .get(&block_id)
                .is_some_and(|locations| {
                    locations
                        .iter()
                        .any(|location| location.worker_id == candidate.worker_id)
                })
        })
        .ok_or_else(|| CommonError::from("No new oversized-block replication target found"))?;
    let reports = final_block_locations
        .iter()
        .filter(|location| location.worker_id != replicated_location.worker_id)
        .map(|location| {
            (
                false,
                block_id,
                BlockLocation {
                    worker_id: location.worker_id,
                    storage_type: Default::default(),
                },
            )
        })
        .collect();
    fs_dir.write().block_report(reports)?;
    let latest_locations = rt.block_on(async { get_block_locations(&fs, &path).await })?;
    assert_eq!(1, replica_count(&latest_locations, block_id));

    let read_data = rt.block_on(async { read_test_file(&fs, &path).await })?;
    if read_data != test_data {
        return Err(CommonError::from(
            "Data integrity check failed after oversized-block replication",
        ));
    }

    Ok(())
}

async fn write_test_file(
    fs: &CurvineFileSystem,
    path: &Path,
    data: &[u8],
) -> CommonResult<FileBlocks> {
    write_test_file_with_replicas(fs, path, data, 2).await
}

async fn write_test_file_with_replicas(
    fs: &CurvineFileSystem,
    path: &Path,
    data: &[u8],
    replicas: i32,
) -> CommonResult<FileBlocks> {
    let opts = CreateFileOptsBuilder::with_conf(&fs.fs_context().cluster_conf().client)
        .client_name(fs.fs_context().clone_client_name())
        .replicas(replicas)
        .create_parent(true)
        .build();
    let mut writer = fs.create_with_opts(path, opts, true).await?;
    writer.write(data).await?;
    writer.complete().await?;

    let blocks = fs.get_block_locations(path).await?;
    Ok(blocks)
}

async fn read_test_file(fs: &CurvineFileSystem, path: &Path) -> CommonResult<Vec<u8>> {
    let file_status = fs.get_status(path).await?;
    let mut reader = fs.open(path).await?;

    // Create buffer with the exact file size, filled with zeros
    let mut buffer = BytesMut::zeroed(file_status.len as usize);

    // Read the entire file in one call
    let bytes_read = reader.read_full(&mut buffer).await?;
    reader.complete().await?;

    // Truncate buffer to actual bytes read
    buffer.truncate(bytes_read);
    Ok(buffer.to_vec())
}

async fn get_block_locations(
    fs: &CurvineFileSystem,
    path: &Path,
) -> CommonResult<HashMap<i64, Vec<WorkerAddress>>> {
    let block_locations = fs.get_block_locations(path).await?;

    let mut location_map = HashMap::new();
    for block_location in block_locations.block_locs.iter() {
        location_map.insert(block_location.block.id, block_location.locs.clone());
    }

    Ok(location_map)
}

fn replica_count(locations: &HashMap<i64, Vec<WorkerAddress>>, block_id: i64) -> usize {
    locations
        .get(&block_id)
        .map(|locations| locations.len())
        .unwrap_or(0)
}

fn generate_test_data(size: usize) -> Vec<u8> {
    let mut data = Vec::with_capacity(size);
    let pattern = b"REPLICATION_TEST_DATA_";

    for i in 0..size {
        data.push(pattern[i % pattern.len()]);
    }

    // Add some unique markers at specific positions to help with debugging
    if size > 100 {
        data[50] = b'S'; // Start marker
        data[size - 50] = b'E'; // End marker
    }

    data
}

/// Exercise the actual submit/ACK/deadline/reaper/metadata chain, not the tracker in isolation.
#[cfg(feature = "fault-injection")]
#[test]
fn test_lost_replication_result_releases_scheduler_and_repairs_block() -> CommonResult<()> {
    replication_recovery_scenario(false, false)
}

#[cfg(feature = "fault-injection")]
#[test]
fn test_failed_copy_and_lost_result_are_retried_without_heartbeat() -> CommonResult<()> {
    replication_recovery_scenario(true, false)
}

#[cfg(feature = "fault-injection")]
#[test]
fn test_metadata_failure_retries_result_without_recopying() -> CommonResult<()> {
    replication_recovery_scenario(false, true)
}

#[cfg(feature = "fault-injection")]
fn replication_recovery_scenario(fail_copy: bool, fail_metadata: bool) -> CommonResult<()> {
    use curvine_fault::{FaultRuleBuilder, FaultRuntime};
    struct Rules(Vec<String>);
    impl Drop for Rules {
        fn drop(&mut self) {
            for id in &self.0 {
                let _ = FaultRuntime::process().remove(id);
            }
        }
    }
    let testing = Testing::builder()
        .default()
        .masters(1)
        .workers(3)
        .mutate_conf(|conf| {
            conf.client.block_size_str = "64KB".into();
            conf.master.min_block_size = 64 * 1024;
            conf.master.min_replication = 1;
            conf.master.max_replication = 3;
            conf.master.block_replication_enabled = true;
            conf.master.block_replication_concurrency_limit = 1;
            conf.master.block_replication_job_timeout = "2s".into();
            conf.master.block_replication_retry_interval = "100ms".into();
        })
        .build()?;
    let cluster = testing.start_cluster()?;
    let conf = testing.get_active_cluster_conf()?;
    let rt = Arc::new(conf.client_rpc_conf().create_runtime());
    let fs = testing.get_fs(Some(rt.clone()), Some(conf))?;
    // MiniClusters share one process-wide fault runtime. Their inode allocators start
    // at the same ID, so reserve distinct IDs for each recovery scenario.
    for index in 0..(if fail_copy {
        2
    } else if fail_metadata {
        4
    } else {
        0
    }) {
        let path = Path::from_str(format!("/recovery-padding-{index}"))?;
        rt.block_on(write_test_file_with_replicas(&fs, &path, b"padding", 1))?;
    }
    let a = Path::from_str("/lost-result-a")?;
    let b = Path::from_str("/lost-result-b")?;
    let data = generate_test_data(4096);
    let fa = rt.block_on(write_test_file_with_replicas(&fs, &a, &data, 2))?;
    let fb = rt.block_on(write_test_file_with_replicas(&fs, &b, &data, 2))?;
    let aid = fa.block_locs[0].block.id;
    let bid = fb.block_locs[0].block.id;
    let runtime = FaultRuntime::process();
    let drop_id = format!("drop-result-{aid}");
    let ack_id = format!("record-ack-{aid}");
    let copy_id = format!("a-record-copy-{aid}");
    let fail_copy_id = format!("b-fail-copy-{aid}");
    let metadata_id = format!("fail-metadata-{aid}");
    let _rules = Rules(vec![
        drop_id.clone(),
        ack_id.clone(),
        copy_id.clone(),
        fail_copy_id.clone(),
        metadata_id.clone(),
    ]);
    runtime.configure(
        &copy_id,
        FaultRuleBuilder::named("worker.replication.before_copy")
            .matches("block_id", aid)?
            .record()?,
    )?;
    if fail_copy {
        runtime.configure(
            &fail_copy_id,
            FaultRuleBuilder::named("worker.replication.before_copy")
                .matches("block_id", aid)?
                .times(1)?
                .return_error("source lost before copy")?,
        )?;
    }
    if fail_metadata {
        runtime.configure(
            &metadata_id,
            FaultRuleBuilder::named("master.replication.before_metadata_commit")
                .matches("block_id", aid)?
                .times(2)?
                .return_error("metadata unavailable")?,
        )?;
    }
    runtime.configure(
        &drop_id,
        FaultRuleBuilder::named("worker.replication.before_report")
            .matches("block_id", aid)?
            .times(1)?
            .return_error("drop A result")?,
    )?;
    runtime.configure(
        &ack_id,
        FaultRuleBuilder::named("master.replication.submit_acked")
            .matches("block_id", aid)?
            .record()?,
    )?;
    let master_fs = cluster.get_active_master_fs();
    let manager = cluster.get_active_master_replication_manager();
    for blocks in [&fa, &fb] {
        let blk = &blocks.block_locs[0];
        let loc = &blk.locs[1];
        master_fs.fs_dir().write().block_report(vec![(
            false,
            blk.block.id,
            BlockLocation::new(loc.worker_id, StorageType::Disk),
        )])?;
    }
    manager.report_under_replicated_blocks(fa.block_locs[0].locs[1].worker_id, vec![aid])?;
    let start = Instant::now();
    loop {
        let executed = |id: &str| runtime.rule(id).unwrap().is_some_and(|r| r.executions > 0);
        if executed(&drop_id) && executed(&ack_id) {
            break;
        }
        assert!(
            start.elapsed() < Duration::from_secs(10),
            "A must ACK and lose its report"
        );
        std::thread::sleep(Duration::from_millis(10));
    }
    assert_eq!(
        replica_count(&rt.block_on(get_block_locations(&fs, &a))?, aid),
        1,
        "A must still be deficient after its result was dropped"
    );
    manager.report_under_replicated_blocks(fb.block_locs[0].locs[1].worker_id, vec![bid])?;
    let wait = |path: &Path, id| -> CommonResult<()> {
        let start = Instant::now();
        loop {
            if replica_count(&rt.block_on(get_block_locations(&fs, path))?, id) == 2 {
                break;
            }
            assert!(
                start.elapsed() < Duration::from_secs(15),
                "block {id} did not regain its configured replica count"
            );
            std::thread::sleep(Duration::from_millis(20));
        }
        Ok(())
    };
    wait(&b, bid)?;
    wait(&a, aid)?;
    let copies = runtime.rule(&copy_id)?.unwrap().executions;
    assert_eq!(
        copies,
        if fail_copy { 2 } else { 1 },
        "successful copy must not be repeated for metadata failure"
    );
    if fail_metadata {
        assert_eq!(runtime.rule(&metadata_id)?.unwrap().executions, 2);
    }
    // Force reads from the repaired destination rather than accidentally reading the source.
    for blocks in [&fa, &fb] {
        let blk = &blocks.block_locs[0];
        let source = &blk.locs[0];
        master_fs.fs_dir().write().block_report(vec![(
            false,
            blk.block.id,
            BlockLocation::new(source.worker_id, StorageType::Disk),
        )])?;
    }
    assert_eq!(rt.block_on(read_test_file(&fs, &a))?, data);
    assert_eq!(rt.block_on(read_test_file(&fs, &b))?, data);
    for blocks in [&fa, &fb] {
        let blk = &blocks.block_locs[0];
        let source = &blk.locs[0];
        master_fs.fs_dir().write().block_report(vec![(
            true,
            blk.block.id,
            BlockLocation::new(source.worker_id, StorageType::Disk),
        )])?;
    }
    Ok(())
}

#[cfg(feature = "fault-injection")]
mod prepared_target_cleanup {
    use super::*;
    use curvine_fault::{FaultRuleBuilder, FaultRuntime};

    enum Failure {
        LostPrepareResponse,
        PrepareTimeout,
        DeadlineAfterPrepare,
    }

    struct Rules(Vec<String>);

    impl Drop for Rules {
        fn drop(&mut self) {
            for id in &self.0 {
                let _ = FaultRuntime::process().remove(id);
            }
        }
    }

    #[test]
    fn lost_prepare_response_reconciles_before_retry() -> CommonResult<()> {
        scenario(Failure::LostPrepareResponse, 10)
    }

    #[test]
    fn prepare_timeout_reconciles_before_retry() -> CommonResult<()> {
        scenario(Failure::PrepareTimeout, 12)
    }

    #[test]
    fn deadline_after_prepare_reconciles_without_submitting_source() -> CommonResult<()> {
        scenario(Failure::DeadlineAfterPrepare, 14)
    }

    fn wait_for(
        description: &str,
        mut ready: impl FnMut() -> CommonResult<bool>,
    ) -> CommonResult<()> {
        let start = Instant::now();
        while !ready()? {
            assert!(start.elapsed() < Duration::from_secs(10), "{description}");
            std::thread::sleep(Duration::from_millis(20));
        }
        Ok(())
    }

    fn scenario(failure: Failure, padding: usize) -> CommonResult<()> {
        // Two workers leave exactly one possible destination. The 61-second target lease
        // exceeds every assertion deadline, so lease expiry cannot make the test pass.
        let testing = Testing::builder()
            .default()
            .masters(1)
            .workers(2)
            .mutate_conf(|conf| {
                conf.client.block_size_str = "64KB".into();
                conf.master.min_block_size = 64 * 1024;
                conf.master.min_replication = 1;
                conf.master.max_replication = 3;
                conf.master.block_replication_enabled = true;
                conf.master.block_replication_concurrency_limit = 1;
                conf.master.block_replication_submit_timeout = "500ms".into();
                conf.master.block_replication_job_timeout = "30s".into();
                conf.master.block_replication_retry_interval = "100ms".into();
            })
            .build()?;
        let cluster = testing.start_cluster()?;
        let conf = testing.get_active_cluster_conf()?;
        let rt = Arc::new(conf.client_rpc_conf().create_runtime());
        let fs = testing.get_fs(Some(rt.clone()), Some(conf))?;
        // In-process MiniClusters share the fault runtime; keep block IDs disjoint from
        // the other scenarios, including clusters whose background threads are still alive.
        for index in 0..padding {
            let path = Path::from_str(format!("/prepare-padding-{index}"))?;
            rt.block_on(write_test_file_with_replicas(&fs, &path, b"padding", 1))?;
        }
        let a = Path::from_str("/prepared-a")?;
        let b = Path::from_str("/prepared-b")?;
        let data = generate_test_data(4096);
        let fa = rt.block_on(write_test_file_with_replicas(&fs, &a, &data, 2))?;
        let fb = rt.block_on(write_test_file_with_replicas(&fs, &b, &data, 2))?;
        let aid = fa.block_locs[0].block.id;
        let bid = fb.block_locs[0].block.id;
        let runtime = FaultRuntime::process();
        let prepare_id = format!("prepare-failure-{aid}");
        let prepares_id = format!("a-prepare-count-{aid}");
        let cleanup_id = format!("cleanup-response-loss-{aid}");
        let copies_id = format!("prepare-copy-count-{aid}");
        let _rules = Rules(vec![
            prepare_id.clone(),
            prepares_id.clone(),
            cleanup_id.clone(),
            copies_id.clone(),
        ]);
        let fault = match failure {
            Failure::LostPrepareResponse => FaultRuleBuilder::named("worker.replication.prepared")
                .matches("block_id", aid)?
                .times(1)?
                .return_error("prepare applied but token response lost")?,
            Failure::PrepareTimeout => FaultRuleBuilder::named("worker.replication.prepared")
                .matches("block_id", aid)?
                .times(1)?
                .delay(1_000)?,
            Failure::DeadlineAfterPrepare => FaultRuleBuilder::named("master.replication.prepared")
                .matches("block_id", aid)?
                .times(1)?
                .delay(1_000)?,
        };
        runtime.configure(&prepare_id, fault)?;
        runtime.configure(
            &prepares_id,
            FaultRuleBuilder::named("worker.replication.prepared")
                .matches("block_id", aid)?
                .record()?,
        )?;
        // Revoke really runs, but its response is lost until explicitly unblocked below.
        // The Master must retain the SAME attempt instead of forgetting or resubmitting it.
        runtime.configure(
            &cleanup_id,
            FaultRuleBuilder::named("worker.replication.reconciled")
                .matches("block_id", aid)?
                .return_error("cleanup response lost")?,
        )?;
        runtime.configure(
            &copies_id,
            FaultRuleBuilder::named("worker.replication.before_copy")
                .matches("block_id", aid)?
                .record()?,
        )?;
        let master_fs = cluster.get_active_master_fs();
        let reserved = |blocks: &FileBlocks| -> CommonResult<i64> {
            let block = &blocks.block_locs[0];
            let workers = master_fs.filesystem_info()?.live_workers;
            let target = workers
                .iter()
                .find(|w| w.worker_id() == block.locs[1].worker_id)
                .expect("replication target must be live");
            Ok(target
                .replication_reservations
                .get(&block.block.id)
                .map_or(0, |reservation| reservation.1))
        };
        let remove_destination = |blocks: &FileBlocks, path: &Path| -> CommonResult<()> {
            let blk = &blocks.block_locs[0];
            let destination = &blk.locs[1];
            let store = cluster
                .worker_stores
                .get(&destination.worker_id)
                .unwrap()
                .clone();
            // Really delete the target replica as well as its Master location. Merely
            // removing metadata would leave a finalized block that rejects the new writer.
            store.remove_block(blk.block.id)?;
            assert!(store.get_block(blk.block.id).is_err());
            master_fs.fs_dir().write().block_report(vec![(
                false,
                blk.block.id,
                BlockLocation::new(destination.worker_id, StorageType::Disk),
            )])?;
            assert_eq!(
                replica_count(&rt.block_on(get_block_locations(&fs, path))?, blk.block.id),
                1
            );
            Ok(())
        };
        remove_destination(&fa, &a)?;
        let manager = cluster.get_active_master_replication_manager();
        manager.report_under_replicated_blocks(fa.block_locs[0].locs[0].worker_id, vec![aid])?;
        wait_for(
            "prepared A must retry reconciliation after losing its response",
            || Ok(runtime.rule(&cleanup_id)?.unwrap().executions >= 2),
        )?;
        assert_eq!(runtime.rule(&prepare_id)?.unwrap().executions, 1);
        assert_eq!(runtime.rule(&prepares_id)?.unwrap().executions, 1);
        assert_eq!(
            reserved(&fa)?,
            data.len() as i64,
            "uncertain Prepare still owns actual block bytes"
        );
        assert_eq!(runtime.rule(&copies_id)?.unwrap().executions, 0);
        assert_eq!(
            replica_count(&rt.block_on(get_block_locations(&fs, &a))?, aid),
            1
        );
        // B only becomes deficient after A is demonstrably waiting for cleanup.
        remove_destination(&fb, &b)?;
        manager.report_under_replicated_blocks(fb.block_locs[0].locs[0].worker_id, vec![bid])?;
        wait_for(
            "B must repair while A still awaits cleanup with concurrency=1",
            || Ok(replica_count(&rt.block_on(get_block_locations(&fs, &b))?, bid) == 2),
        )?;
        assert_eq!(runtime.rule(&copies_id)?.unwrap().executions, 0);
        assert_eq!(
            replica_count(&rt.block_on(get_block_locations(&fs, &a))?, aid),
            1
        );
        assert_eq!(runtime.rule(&prepares_id)?.unwrap().executions, 1);
        wait_for("successful B must settle its credit", || {
            Ok(reserved(&fb)? == 0)
        })?;
        assert_eq!(
            reserved(&fa)?,
            data.len() as i64,
            "settling B must not release A"
        );
        runtime.remove(&cleanup_id)?;
        wait_for(
            "A must repair before its prepared target lease expires",
            || Ok(replica_count(&rt.block_on(get_block_locations(&fs, &a))?, aid) == 2),
        )?;
        assert_eq!(runtime.rule(&copies_id)?.unwrap().executions, 1);
        assert_eq!(runtime.rule(&prepares_id)?.unwrap().executions, 2);
        wait_for("repaired A must settle its credit", || {
            Ok(reserved(&fa)? == 0)
        })?;
        // Read only from the repaired destinations and compare actual bytes.
        for blocks in [&fa, &fb] {
            let blk = &blocks.block_locs[0];
            master_fs.fs_dir().write().block_report(vec![(
                false,
                blk.block.id,
                BlockLocation::new(blk.locs[0].worker_id, StorageType::Disk),
            )])?;
        }
        assert_eq!(rt.block_on(read_test_file(&fs, &a))?, data);
        assert_eq!(rt.block_on(read_test_file(&fs, &b))?, data);
        for blocks in [&fa, &fb] {
            let blk = &blocks.block_locs[0];
            master_fs.fs_dir().write().block_report(vec![(
                true,
                blk.block.id,
                BlockLocation::new(blk.locs[0].worker_id, StorageType::Disk),
            )])?;
        }
        Ok(())
    }
}
