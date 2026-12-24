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

use super::*;
use crate::master::{space::ScanOutcome, MountManager};
use curvine_model::{
    BlockLocation, ClientAddress, CommitBlock, LocatedBlock, MountOptions, RenameFlags,
    SetAttrOptsBuilder, WorkerInfo, WriteType, TRANSFER_TEMP_XATTR, USER_QUOTA_BYTES_XATTR,
};

#[test]
fn clock_keeps_high_inode_ids_distinct() {
    let clock = crate::master::quota::Clock::new();
    let low = 1;
    let high = (1_i64 << 30) + low;

    clock.touch(low);
    assert!(!clock.take(high));
    assert!(clock.take(low));
}

#[test]
fn client_quota_drives_scans_across_rename_restore_and_clear() {
    use crate::master::space::scheduler::DirSpaceCoordinatorTask;
    use curvine_runtime::runtime::LoopTask;
    let (fs, quota, space, _root) = fixture(10);
    let task = DirSpaceCoordinatorTask::new(space.clone(), fs.master_monitor.clone());
    fs.mkdir("/tree/child", true).unwrap();
    task.run().unwrap();
    assert!(!space.scan_enabled());
    assert!(fs.fs_dir.read().admission.clock.is_none());
    set_limit(&fs, "/tree/child", 8);
    let id = fs.file_status("/tree/child").unwrap().id;
    task.run().unwrap();
    assert_eq!(space.query("/tree/child").unwrap().snapshot.quotas[&id], 8);
    fs.rename("/tree", "/moved", curvine_model::RenameFlags::empty())
        .unwrap();
    assert_eq!(space.effective_tracked_paths(), ["/moved/child"]);
    fs.fs_dir.write().restore_from_rocksdb().unwrap();
    task.run().unwrap();
    assert_eq!(space.query("/moved/child").unwrap().snapshot.quotas[&id], 8);
    assert!(!space.store().points().contains_key("/tree/child"));
    let mut scan = DirectoryScan::default();
    AsyncRuntime::single().block_on(scan.run(&quota, fs.master_monitor.term()));
    assert!(fs.fs_dir.read().admission.clock.is_some());
    clear_limit(&fs, "/moved/child");
    assert!(fs.fs_dir.read().admission.clock.is_none());
    task.run().unwrap();
    assert!(space.store().points().is_empty());
    assert!(!space.scan_enabled());
    set_limit(&fs, "/moved/child", 4);
    fs.delete("/moved", true).unwrap();
    fs.mkdir("/moved/child", true).unwrap();
    assert!(!space.scan_enabled());
}

#[test]
fn trash_suspends_nested_quota_until_restore() {
    let (fs, quota, space, _root) = fixture_with_trash(10, true);
    fs.mkdir("/a/sub", true).unwrap();
    fs.mkdir("/ab", true).unwrap();
    set_limit(&fs, "/a/sub", 8);
    set_limit(&fs, "/ab", 16);
    fs.rename("/a", "/ab", curvine_model::RenameFlags::EXCHANGE)
        .unwrap();
    assert_eq!(space.effective_tracked_paths(), ["/a", "/ab/sub"]);
    fs.delete_with_mode("/a", true, DeleteMode::SkipTrash)
        .unwrap();
    assert_eq!(space.effective_tracked_paths(), ["/ab/sub"]);
    let mut scan = DirectoryScan::default();
    AsyncRuntime::single().block_on(scan.run(&quota, fs.master_monitor.term()));
    assert!(fs.fs_dir.read().admission.clock.is_some());
    fs.delete_with_mode("/ab", true, DeleteMode::Default)
        .unwrap();
    assert!(!space.scan_enabled());
    assert!(fs.fs_dir.read().admission.clock.is_none());
    fs.fs_dir.write().restore_from_rocksdb().unwrap();
    assert!(!space.scan_enabled());
    let entry = fs.list_trash().unwrap().remove(0);
    fs.restore_trash(&entry.path, Some("/back"), false).unwrap();
    assert_eq!(space.effective_tracked_paths(), ["/back/sub"]);
    assert!(space.scan_enabled());
}

#[test]
fn quota_scans_wait_for_replay_and_ignore_disabled_global_tracking() {
    let (fs, quota, _, _root) = fixture(10);
    let mut conf = ClusterConf::format().master;
    conf.dir_space.tracked_paths = vec!["/".into()];
    conf.init().unwrap();
    let space = Arc::new(DirSpaceManager::new(
        fs.clone(),
        Arc::new(MountManager::new(fs.clone())),
        Arc::new(conf),
    ));
    quota.set_dir_space_manager(&space);
    fs.mkdir("/a/b", true).unwrap();
    set_limit(&fs, "/a/b", 8);
    set_limit(&fs, "/a", 16);
    assert_eq!(space.effective_tracked_paths(), ["/a"]);
    publish(&space);
    let term = fs.master_monitor.term() + 1;
    fs.master_monitor.set_term_for_test(term);
    assert_eq!(space.try_scan_tracked_points(0).0, ScanOutcome::RoleLost);
    assert_eq!(space.try_scan_global(), ScanOutcome::RoleLost);
    fs.master_monitor.set_applied_term_for_test(term);
    assert!(space.query("/a").is_err());
    publish(&space);
    assert_eq!(space.query("/a").unwrap().snapshot.term, term);
}

#[test]
fn root_quota_switches_to_global_scan_without_losing_nested_limit() {
    use crate::master::space::scheduler::DirSpaceCoordinatorTask;
    use curvine_runtime::runtime::LoopTask;
    let (fs, _quota, space, _root) = fixture(10);
    let task = DirSpaceCoordinatorTask::new(space.clone(), fs.master_monitor.clone());
    fs.mkdir("/a/b", true).unwrap();
    set_limit(&fs, "/a/b", 8);
    let id = fs.file_status("/a/b").unwrap().id;
    task.run().unwrap();
    assert_eq!(space.effective_tracked_paths(), ["/a/b"]);
    set_limit(&fs, "/", 16);
    task.run().unwrap();
    assert!(space.effective_tracked_paths().is_empty());
    assert_eq!(space.store().global().unwrap().quotas.len(), 2);
    clear_limit(&fs, "/");
    task.run().unwrap();
    assert!(space.store().global().is_none());
    assert_eq!(space.query("/a/b").unwrap().snapshot.quotas[&id], 8);
}

#[test]
fn quarantined_delete_settles_quota_once() {
    let mut map = crate::master::fs::state::BlockMap::new();
    map.remove_block(7, 11);
    map.charge_quota_delete(7, 11, crate::master::quota::ReleaseCharge::test(4));
    map.charge_quota_delete(7, 11, crate::master::quota::ReleaseCharge::test(8));
    assert_eq!(map.pending_quota_bytes, 4);

    assert!(map.quarantine_block(7, 11));
    assert!(map.handle_heartbeat(7).is_empty());
    assert!(map.deleted_block(7, 11));
    assert_eq!(map.pending_quota_bytes, 0);
    assert!(!map.deleted_block(7, 11));
}

#[test]
fn released_quarantine_still_settles_charge_on_deleted_ack() {
    let mut map = crate::master::fs::state::BlockMap::new();
    map.remove_block(7, 11);
    map.charge_quota_delete(7, 11, crate::master::quota::ReleaseCharge::test(4));
    assert!(map.quarantine_block(7, 11));
    map.release_quarantine(7, 11);
    assert_eq!(map.pending_quota_bytes, 4);
    assert!(map.deleted_block(7, 11));
    assert_eq!(map.pending_quota_bytes, 0);
}

#[test]
fn lost_worker_releases_only_after_report_reconciliation() {
    let mut map = crate::master::fs::state::BlockMap::new();
    map.remove_block(200, 7);
    map.charge_quota_delete(200, 7, crate::master::quota::ReleaseCharge::test(4));
    assert_eq!(map.pending_quota_bytes, 4);

    map.clear_worker_quarantine(200);
    assert_eq!(map.pending_quota_bytes, 4);
    map.reconcile_quota(200, &Default::default());
    assert_eq!(map.pending_quota_bytes, 0);
}

#[test]
fn lost_quarantined_worker_releases_after_empty_report() {
    let mut map = crate::master::fs::state::BlockMap::new();
    map.remove_block(200, 7);
    map.charge_quota_delete(200, 7, crate::master::quota::ReleaseCharge::test(4));
    map.quarantine_block(200, 7);
    map.clear_worker_quarantine(200);

    map.reconcile_quota(200, &Default::default());
    assert_eq!(map.pending_quota_bytes, 0);
    assert!(!map.deleted_block(200, 7));
}

fn clear_limit(fs: &MasterFilesystem, path: &str) {
    let opts = SetAttrOptsBuilder::new().remove_x_attr(USER_QUOTA_BYTES_XATTR);
    fs.set_attr(path, opts.build()).unwrap();
}

fn set_limit(fs: &MasterFilesystem, path: &str, bytes: u64) {
    fs.set_attr(
        path,
        SetAttrOptsBuilder::new()
            .add_x_attr(USER_QUOTA_BYTES_XATTR, bytes.to_string().into_bytes())
            .build(),
    )
    .unwrap();
}

fn publish(space: &DirSpaceManager) {
    assert_eq!(space.try_scan_tracked_points(0).0, ScanOutcome::Success);
}

fn state(fs: &MasterFilesystem, path: &str) -> StorageState {
    fs.file_status(format!("/mnt/{path}"))
        .unwrap()
        .storage_policy
        .state
}

fn fill_opts(bytes: i64, replicas: i32) -> curvine_model::CreateFileOpts {
    let mut opts = CreateFileOptsBuilder::new().replicas(replicas).build();
    opts.ufs_len = bytes;
    opts
}

fn cached(fs: &MasterFilesystem, path: &str, mtime: i64) -> i64 {
    let mut opts = fill_opts(4, 2);
    opts.create_parent = true;
    let id = fs
        .create_with_opts(path, opts, OpenFlags::new_create())
        .unwrap()
        .id;
    let block = fs
        .add_block(
            path,
            None,
            ClientAddress::default(),
            vec![],
            vec![],
            0,
            None,
        )
        .unwrap();
    let mut commit = CommitBlock::from(&LocatedBlock::default());
    commit.block_id = block.block.id;
    commit.block_len = 4;
    commit.locations = vec![BlockLocation::with_id(100), BlockLocation::with_id(200)];
    fs.complete_file(
        path,
        None,
        4,
        vec![commit],
        "",
        false,
        Some(SetAttrOptsBuilder::new().ufs_mtime(mtime).build()),
    )
    .unwrap();
    id
}

type Fixture = (
    MasterFilesystem,
    Arc<QuotaManager>,
    Arc<DirSpaceManager>,
    tempfile::TempDir,
);

fn fixture(max_scan: usize) -> Fixture {
    fixture_with_trash(max_scan, false)
}

fn fixture_with_trash(max_scan: usize, trash: bool) -> Fixture {
    let fs = test_fs("directory", trash);
    for id in [100, 200] {
        let mut w = WorkerInfo::default();
        w.address.worker_id = id;
        fs.add_test_worker(w);
    }
    let root = tempfile::tempdir().unwrap();
    let mounts = Arc::new(MountManager::new(fs.clone()));
    mounts
        .mount(
            None,
            "/mnt",
            &format!("file://{}/", root.path().display()),
            &MountOptions::builder()
                .write_type(WriteType::FsMode)
                .build(),
        )
        .unwrap();
    let mut config = ClusterConf::format();
    config.master.init().unwrap();
    let space = Arc::new(DirSpaceManager::new(
        fs.clone(),
        mounts,
        Arc::new(config.master),
    ));
    let mut conf = eviction_conf(max_scan);
    conf.enable_quota_eviction = false;
    conf.dry_run = true;
    let quota = manager(&fs, conf, &[]);
    quota.set_dir_space_manager(&space);
    (fs, quota, space, root)
}

fn seed(fs: &MasterFilesystem, quota: &QuotaManager, root: &tempfile::TempDir, name: &str) -> i64 {
    let dest = root.path().join(name);
    std::fs::create_dir_all(dest.parent().unwrap()).unwrap();
    std::fs::write(dest, b"test").unwrap();
    let path = Path::from_str(format!("/mnt/{name}")).unwrap();
    let mount = fs.mount_table.covering_mount(&path).unwrap().unwrap();
    let value = quota.ufs.get_mnt(&mount).unwrap();
    let mtime = AsyncRuntime::single().block_on(async {
        value
            .ufs()
            .unwrap()
            .get_status(&value.toggle_path(&path).unwrap())
            .await
            .unwrap()
            .mtime
    });
    cached(fs, &format!("/mnt/{name}"), mtime)
}

#[test]
fn releases_only_verified_replicas_without_cluster_pressure() {
    let (fs, quota, space, root) = fixture(10);
    let rt = AsyncRuntime::single();
    let path = Path::from_str("/mnt/b").unwrap();
    let mount = fs.mount_table.covering_mount(&path).unwrap().unwrap();
    std::fs::write(root.path().join("a"), b"test").unwrap();
    cached(&fs, "/mnt/a", 1);
    let id = seed(&fs, &quota, &root, "b");
    seed(&fs, &quota, &root, "c");
    let dir = fs.file_status("/mnt").unwrap().id;
    let mut scan = DirectoryScan::default();
    let term = fs.master_monitor.term();
    set_limit(&fs, "/mnt", 24);
    publish(&space);
    assert_eq!(
        space.store().quota_snapshots()[&dir].entries[&dir].cache_bytes,
        24
    );
    assert_eq!(rt.block_on(scan.run(&quota, term)), 0);
    set_limit(&fs, "/mnt", 20);
    publish(&space);
    let old = fs.quota_file_snapshot(id).unwrap().unwrap();
    let block = fs
        .fs_dir
        .read()
        .store
        .get_inode(id, None)
        .unwrap()
        .unwrap()
        .as_file_ref()
        .unwrap()
        .blocks[0]
        .id;
    assert_eq!(
        fs.release_quota_cache(&old, &mount, term + 1, |_| true)
            .unwrap(),
        0
    );
    assert_eq!(
        fs.release_quota_cache(&old, &mount, term, |_| false)
            .unwrap(),
        0
    );
    assert_eq!(rt.block_on(scan.run(&quota, term)), 8);
    assert_eq!(rt.block_on(scan.run(&quota, term)), 0);
    {
        let mut wm = fs.worker_manager.write();
        assert_eq!(wm.block_map.pending_quota_bytes, 8);
        assert!(fs
            .create_with_opts("/mnt/pending", fill_opts(4, 2), OpenFlags::new_create())
            .is_err());
        wm.deleted_block(3, block);
        wm.deleted_block(100, block + 1);
        assert_eq!(wm.block_map.pending_quota_bytes, 8);
        wm.deleted_block(100, block);
        wm.deleted_block(100, block);
        assert_eq!(wm.block_map.pending_quota_bytes, 4);
        wm.retain_worker_quarantine(200, &[block].into_iter().collect());
        assert_eq!(wm.block_map.pending_quota_bytes, 4);
        wm.retain_worker_quarantine(200, &Default::default());
        assert_eq!(wm.block_map.pending_quota_bytes, 0);
        wm.deleted_block(200, block);
        assert_eq!(wm.block_map.pending_quota_bytes, 0);
    }
    for (p, expected) in [
        ("a", StorageState::Both),
        ("b", StorageState::Ufs),
        ("c", StorageState::Both),
    ] {
        assert_eq!(state(&fs, p), expected);
        assert_eq!(std::fs::read(root.path().join(p)).unwrap(), b"test");
    }
    publish(&space);
    assert_eq!(
        space.store().quota_snapshots()[&dir].entries[&dir].cache_bytes,
        16
    );
}

#[test]
fn rechecks_rename_replacement_links_and_revocation() {
    let (fs, quota, space, root) = fixture(10);
    let id = seed(&fs, &quota, &root, "a");
    let old = fs.quota_file_snapshot(id).unwrap().unwrap();
    let term = fs.master_monitor.term();
    let mount = fs
        .mount_table
        .covering_mount(&Path::from_str("/mnt/a").unwrap())
        .unwrap()
        .unwrap();
    fs.rename("/mnt/a", "/mnt/new", curvine_model::RenameFlags::empty())
        .unwrap();
    assert_eq!(
        fs.release_quota_cache(&old, &mount, term, |_| true)
            .unwrap(),
        0
    );
    let new = seed(&fs, &quota, &root, "a");
    assert_eq!(
        fs.release_quota_cache(&old, &mount, term, |_| true)
            .unwrap(),
        0
    );
    fs.link("/mnt/a", "/mnt/link").unwrap();
    let linked = fs.quota_file_snapshot(new).unwrap().unwrap();
    assert_eq!(
        fs.release_quota_cache(&linked, &mount, term, |_| true)
            .unwrap(),
        0
    );
    seed(&fs, &quota, &root, "b");
    set_limit(&fs, "/mnt", 1);
    publish(&space);
    let dir = fs.file_status("/mnt").unwrap().id;
    assert_eq!(
        space.store().quota_snapshots()[&dir].entries[&dir].cache_bytes,
        16
    );
    clear_limit(&fs, "/mnt");
    assert_eq!(
        AsyncRuntime::single().block_on(DirectoryScan::default().run(&quota, term)),
        0
    );
    assert_eq!(state(&fs, "b"), StorageState::Both);
}

#[test]
fn directory_release_also_satisfies_cluster_pressure() {
    let (fs, quota, space, root) = fixture(10);
    seed(&fs, &quota, &root, "a");
    let b = seed(&fs, &quota, &root, "b");
    set_limit(&fs, "/mnt", 12);
    publish(&space);
    let mut conf = eviction_conf(10);
    conf.eviction_mode = EvictionMode::FreeFile;
    let manager = manager(&fs, conf, &[b]);
    manager.set_dir_space_manager(&space);
    let mut info = fs.filesystem_info().unwrap();
    info.fs_used = 16;
    info.available = 4;
    AsyncRuntime::single()
        .block_on(manager.handle_trigger(&mut DirectoryScan::default(), Some(info)));
    assert_eq!(state(&fs, "a"), StorageState::Ufs);
    assert_eq!(state(&fs, "b"), StorageState::Both);
}

#[test]
fn promotion_discards_previous_clock_and_scan_progress() {
    let (fs, quota, space, root) = fixture(1);
    let id = seed(&fs, &quota, &root, "a");
    set_limit(&fs, "/mnt", 8);
    let mut scan = DirectoryScan::default();
    let term = fs.master_monitor.term();
    let rt = AsyncRuntime::single();
    publish(&space);
    assert_eq!(rt.block_on(scan.run(&quota, term)), 0);
    fs.fs_dir.read().admission.clock.as_ref().unwrap().touch(id);
    fs.master_monitor.set_term_for_test(term + 1);
    assert_eq!(rt.block_on(scan.run(&quota, term + 1)), 0);
    assert!(!fs.fs_dir.read().admission.clock.as_ref().unwrap().take(id));
}

#[test]
fn nested_limits_share_progress_and_resume_past_hot_prefix() {
    let (fs, quota, space, root) = fixture(1);
    let hot = seed(&fs, &quota, &root, "child/a");
    seed(&fs, &quota, &root, "child/b");
    seed(&fs, &quota, &root, "a");
    let mut scan = DirectoryScan::default();
    let rt = AsyncRuntime::single();
    let term = fs.master_monitor.term();
    set_limit(&fs, "/mnt", 24);
    set_limit(&fs, "/mnt/child", 16);
    publish(&space);
    assert_eq!(rt.block_on(scan.run(&quota, term)), 0);
    let block = crate::master::meta::InodeId::create_block_id(hot, 3).unwrap();
    fs.fs_dir
        .read()
        .admission
        .clock
        .as_ref()
        .unwrap()
        .observe_blocks(&[block as u64]);
    set_limit(&fs, "/mnt", 20);
    set_limit(&fs, "/mnt/child", 12);
    publish(&space);
    assert_eq!(rt.block_on(scan.run(&quota, term)), 0);
    assert_eq!(rt.block_on(scan.run(&quota, term)), 8);
    assert_eq!(rt.block_on(scan.run(&quota, term)), 0);
    for name in ["a", "child/a"] {
        assert_eq!(state(&fs, name), StorageState::Both);
    }
    assert_eq!(state(&fs, "child/b"), StorageState::Ufs);
}

#[test]
fn directory_pages_resume_across_siblings_and_skip_a_missing_source() {
    let (fs, quota, space, root) = fixture(2);
    for name in ["a/f", "b/f", "c/f"] {
        seed(&fs, &quota, &root, name);
    }
    std::fs::remove_file(root.path().join("a/f")).unwrap();
    set_limit(&fs, "/mnt", 12);
    assert_eq!(space.effective_tracked_paths(), ["/mnt"]);
    publish(&space);
    assert!(space.store().global().is_none());
    let rt = AsyncRuntime::single();
    let mut scan = DirectoryScan::default();
    // No cluster detector or cluster LRU. Check the actual pending replica bytes.
    let mut tick = || {
        rt.block_on(quota.handle_trigger(&mut scan, None));
        fs.worker_manager.read().block_map.pending_quota_bytes
    };
    assert_eq!(tick(), 0); // Two child directories, no remaining budget.
    assert_eq!(tick(), 8); // Missing source a/f must not starve b/f.
    assert_eq!(tick(), 16); // Resume at c, beyond the first page.
    assert_eq!(tick(), 16);
    assert_eq!(state(&fs, "a/f"), StorageState::Both);
}

#[test]
fn full_directory_reclaims_once_for_a_fill_that_can_fit() {
    let (fs, quota, space, root) = fixture(10);
    seed(&fs, &quota, &root, "a");
    seed(&fs, &quota, &root, "b");
    set_limit(&fs, "/mnt", 16);
    publish(&space);
    let mut scan = DirectoryScan::default();
    let rt = AsyncRuntime::single();
    let mut tick = || rt.block_on(scan.run(&quota, fs.master_monitor.term()));
    let fill = |bytes| fs.create_with_opts("/mnt/c", fill_opts(bytes, 1), OpenFlags::new_create());
    assert!(fill(17).is_err());
    assert_eq!(tick(), 0);
    assert!(fill(4).is_err());
    assert_eq!(tick(), 8);
    assert!(fill(4).is_err());
    assert_eq!(tick(), 0);
    let id = fs.file_status("/mnt").unwrap().id;
    assert_eq!(fs.fs_dir.read().admission.counters(id), (0, 8));
    publish(&space);
    assert!(fill(4).is_err());
    assert_eq!(tick(), 0);
}

#[test]
fn larger_fill_in_same_generation_only_reclaims_the_difference() {
    let (fs, quota, space, root) = fixture(10);
    for name in ["a", "b", "c"] {
        seed(&fs, &quota, &root, name);
    }
    set_limit(&fs, "/mnt", 24);
    publish(&space);
    let mut scan = DirectoryScan::default();
    let rt = AsyncRuntime::single();
    for (bytes, expected) in [(4, 8), (12, 8), (12, 0)] {
        assert!(fs
            .create_with_opts("/mnt/d", fill_opts(bytes, 1), OpenFlags::new_create())
            .is_err());
        assert_eq!(
            rt.block_on(scan.run(&quota, fs.master_monitor.term())),
            expected
        );
    }
}

#[test]
fn child_release_counts_toward_a_later_parent_shortfall() {
    let (fs, quota, space, root) = fixture(10);
    for name in ["child/a", "child/b", "c"] {
        seed(&fs, &quota, &root, name);
    }
    set_limit(&fs, "/mnt", 32);
    set_limit(&fs, "/mnt/child", 16);
    publish(&space);
    let mut scan = DirectoryScan::default();
    let rt = AsyncRuntime::single();
    let mut tick = || rt.block_on(scan.run(&quota, fs.master_monitor.term()));
    let child_fill =
        fs.create_with_opts("/mnt/child/new", fill_opts(4, 1), OpenFlags::new_create());
    assert!(child_fill.is_err());
    assert_eq!(tick(), 8); // Child reclaims one file; parent has no cursor yet.
    assert!(fs
        .create_with_opts("/mnt/new", fill_opts(12, 1), OpenFlags::new_create())
        .is_err());
    assert_eq!(tick(), 0); // The child release already covers the parent shortfall.
    assert_eq!(state(&fs, "c"), StorageState::Both);
}

#[test]
fn transfer_completion_commits_pending_usage_before_both_exists() {
    let (fs, _quota, space, _root) = fixture(10);
    set_limit(&fs, "/mnt", 8);
    publish(&space);
    let dir = fs.file_status("/mnt").unwrap().id;
    let id = fs
        .create_with_opts("/mnt/tmp", fill_opts(4, 2), OpenFlags::new_create())
        .unwrap()
        .id;
    let block = fs
        .add_block(
            "/mnt/tmp",
            Some(id),
            ClientAddress::default(),
            vec![],
            vec![],
            0,
            None,
        )
        .unwrap();
    let mut commit = CommitBlock::from(&LocatedBlock::default());
    commit.block_id = block.block.id;
    commit.block_len = 4;
    commit.locations = vec![BlockLocation::with_id(100), BlockLocation::with_id(200)];
    fs.complete_file("/mnt/tmp", Some(id), 4, vec![commit], "", false, None)
        .unwrap();
    assert_eq!(state(&fs, "tmp"), StorageState::Cv);
    assert_eq!(fs.fs_dir.read().admission.counters(dir), (8, 0));
    fs.rename("/mnt/tmp", "/mnt/final", RenameFlags::empty())
        .unwrap();
    fs.set_attr("/mnt/final", SetAttrOptsBuilder::new().ufs_mtime(1).build())
        .unwrap();
    assert_eq!(state(&fs, "final"), StorageState::Both);
    assert_eq!(fs.fs_dir.read().admission.counters(dir), (8, 0));
}

#[test]
fn published_transfer_temp_is_not_reaped_by_quota_staging() {
    let (fs, _quota, _space, _root) = fixture(10);
    let opts = CreateFileOptsBuilder::new()
        .create_parent(true)
        .ttl_ms(1)
        .ttl_action(TtlAction::Delete)
        .x_attr(TRANSFER_TEMP_XATTR.into(), b"1".to_vec())
        .build();
    let id = fs
        .create_with_opts("/mnt/final", opts, OpenFlags::new_create())
        .unwrap()
        .id;
    fs.complete_file("/mnt/final", Some(id), 0, vec![], "", false, None)
        .unwrap();
    std::thread::sleep(Duration::from_millis(10));
    assert_eq!(
        fs.stage_expired_quota_file(id, fs.master_monitor.term())
            .unwrap(),
        None
    );
    assert!(fs.exists("/mnt/final").unwrap());
}

#[test]
fn nested_fill_reclaims_the_uncovered_parent_deficit_once() {
    let (fs, quota, space, root) = fixture(10);
    for name in ["child/a", "b", "c"] {
        seed(&fs, &quota, &root, name);
    }
    set_limit(&fs, "/mnt", 24);
    set_limit(&fs, "/mnt/child", 16);
    publish(&space);
    let mut scan = DirectoryScan::default();
    let rt = AsyncRuntime::single();
    let mut tick = || rt.block_on(scan.run(&quota, fs.master_monitor.term()));
    let fill = |bytes| {
        fs.create_with_opts(
            "/mnt/child/new",
            fill_opts(bytes, 1),
            OpenFlags::new_create(),
        )
    };
    assert!(fill(17).is_err()); // Cannot fit even in the empty child.
    assert_eq!(tick(), 0);
    assert!(fill(12).is_err()); // Child needs 4 bytes, parent needs 12 in total.
    assert_eq!(tick(), 16);
    assert_eq!(state(&fs, "child/a"), StorageState::Ufs);
    assert!(fill(12).is_err());
    assert_eq!(tick(), 0);
}

#[test]
fn concurrent_fills_reserve_all_ancestors_and_return_cancelled_bytes() {
    let (fs, _quota, space, _root) = fixture(10);
    fs.mkdir("/mnt/child", true).unwrap();
    set_limit(&fs, "/mnt", 8);
    set_limit(&fs, "/mnt/child", 16);
    let fill = |name: &str| fs.create_with_opts(name, fill_opts(4, 2), OpenFlags::new_create());
    assert!(fill("/mnt/child/no_snapshot").is_err());
    publish(&space);
    let winners = std::thread::scope(|s| {
        let first = s.spawn(|| fill("/mnt/child/a"));
        let second = s.spawn(|| fill("/mnt/child/b"));
        [first.join().unwrap(), second.join().unwrap()]
    });
    assert_eq!(winners.iter().filter(|r| r.is_ok()).count(), 1);
    let winner = winners.into_iter().find_map(Result::ok).unwrap();
    assert!(fill("/mnt/other").is_err());
    assert!(fs.create("/mnt/ordinary", true).is_ok());
    fs.delete_with_mode(
        format!("/mnt/child/{}", winner.name),
        false,
        DeleteMode::SkipTrash,
    )
    .unwrap();
    fill("/mnt/other").unwrap();
    fs.delete_with_mode("/mnt/other", false, DeleteMode::SkipTrash)
        .unwrap();
    set_limit(&fs, "/mnt/child", 7);
    assert!(fill("/mnt/child/c").is_err());
    assert!(fs.file_status("/mnt/child/c").is_err());
}

#[test]
fn a_fresh_scan_retires_published_fills_without_another_request() {
    let (fs, quota, space, root) = fixture(10);
    fs.mkdir("/mnt", true).unwrap();
    set_limit(&fs, "/mnt", 8);
    let dir = fs.file_status("/mnt").unwrap().id;
    publish(&space);
    seed(&fs, &quota, &root, "a");
    assert_eq!(fs.fs_dir.read().admission.counters(dir), (8, 0));
    publish(&space);
    let mut scan = DirectoryScan::default();
    assert_eq!(
        AsyncRuntime::single().block_on(scan.run(&quota, fs.master_monitor.term())),
        0
    );
    assert_eq!(fs.fs_dir.read().admission.counters(dir), (0, 0));
    assert_eq!(
        space.store().quota_snapshot(dir, "/mnt").unwrap().entries[&dir].cache_bytes,
        8
    );
}

#[test]
fn aborted_fills_return_budget_only_once() {
    let (fs, _quota, space, _root) = fixture(10);
    fs.mkdir("/mnt/sub", true).unwrap();
    set_limit(&fs, "/mnt", 4);
    let dir = fs.file_status("/mnt").unwrap().id;
    publish(&space);
    let fill = |path| {
        let mut opts = CreateFileOptsBuilder::new()
            .replicas(1)
            .client_name("loader".into())
            .build();
        opts.ufs_len = 4;
        fs.create_with_opts(path, opts, OpenFlags::new_create())
    };
    let reserved = || fs.fs_dir.read().admission.counters(dir).0;
    let a = fill("/mnt/a").unwrap();
    assert!(matches!(
        fill("/mnt/a"),
        Err(curvine_error::FsError::FileAlreadyExists(_))
    ));
    assert!(!fs.release_writer(a.id, "other").unwrap());
    assert_eq!(reserved(), 4);
    assert!(fs.release_writer(a.id, "loader").unwrap());
    assert!(!fs.release_writer(a.id, "loader").unwrap());
    let b = fill("/mnt/b").unwrap();
    assert!(fs.release_writer(b.id, "loader").unwrap());
    fill("/mnt/c").unwrap();
    fs.create("/mnt/c", true).unwrap();
    fill("/mnt/sub/d").unwrap();
    fs.delete_with_mode("/mnt/sub", true, DeleteMode::SkipTrash)
        .unwrap();
    fill("/mnt/e").unwrap();
    fs.fs_dir
        .write()
        .purge_paths(&["/mnt/e".into()], 123)
        .unwrap();
    assert_eq!(reserved(), 0);
}

#[test]
fn quota_only_accepts_positive_bytes_on_existing_directories() {
    let fs = test_fs("quota_input", false);
    let mut dir = curvine_model::MkdirOpts::with_create(true);
    dir.x_attr
        .insert(USER_QUOTA_BYTES_XATTR.into(), b"123".to_vec());
    assert!(fs.mkdir_with_opts("/bad", dir).is_err());
    let opts = CreateFileOptsBuilder::new()
        .x_attr(USER_QUOTA_BYTES_XATTR.into(), b"123".to_vec())
        .build();
    assert!(fs
        .create_with_opts("/bad", opts, OpenFlags::new_create())
        .is_err());
    fs.mkdir("/dir", true).unwrap();
    fs.create("/file", true).unwrap();
    for (path, value) in [
        ("/dir", "0"),
        ("/dir", "-1"),
        ("/dir", "18446744073709551616"),
        ("/file", "1"),
    ] {
        assert!(fs
            .set_attr(
                path,
                SetAttrOptsBuilder::new()
                    .add_x_attr(USER_QUOTA_BYTES_XATTR, value.as_bytes().to_vec())
                    .build()
            )
            .is_err());
    }
}

#[test]
fn free_mode_never_deletes_an_expired_local_file() {
    let fs = test_fs("free-expired", false);
    let id = create_expired_file(&fs, "/local");
    let mut conf = eviction_conf(1);
    conf.eviction_mode = EvictionMode::FreeFile;
    let quota = manager(&fs, conf, &[id]);
    std::thread::sleep(Duration::from_millis(10));
    assert_eq!(run(&quota, 1), (1, 0, 1));
    assert_eq!(fs.file_status("/local").unwrap().id, id);
}
