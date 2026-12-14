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

//! End-to-end TTL cleanup behaviour against a real master filesystem.

use crate::master::fs::MasterFilesystem;
use crate::master::journal::JournalSystem;
use crate::master::meta::inode::ttl::{
    InodeTtlManager, TtlBucketList, TtlHeartbeatChecker, TtlHeartbeatConfig,
};
use crate::master::Master;
use curvine_config::{ClusterConf, JournalConf, MasterConf};
use curvine_model::{CreateFileOptsBuilder, OpenFlags, SetAttrOpts, TtlAction, WorkerInfo};
use curvine_raft::raft::RoleState;
use curvine_runtime::common::{DurationUnit, LocalTime, Utils};
use curvine_runtime::runtime::LoopTask;
use std::sync::Arc;
use std::time::Duration;

// Short bucket interval so expiration buckets become due within the test.
const TTL_BUCKET_INTERVAL_MS: u64 = 10;

fn ttl_test_conf(name: &str) -> ClusterConf {
    ClusterConf {
        format_master: true,
        testing: true,
        master: MasterConf {
            meta_dir: Utils::test_sub_dir(format!("ttl-scheduler-test/meta-{}", name)),
            ttl_bucket_interval: format!("{}ms", TTL_BUCKET_INTERVAL_MS),
            ttl_bucket_interval_unit: DurationUnit::new(TTL_BUCKET_INTERVAL_MS),
            ..Default::default()
        },
        journal: JournalConf {
            enable: false,
            journal_dir: Utils::test_sub_dir(format!("ttl-scheduler-test/journal-{}", name)),
            ..Default::default()
        },
        ..Default::default()
    }
}

fn ttl_test_fs(name: &str) -> MasterFilesystem {
    ttl_test_fs_with(ttl_test_conf(name))
}

fn ttl_test_fs_with(conf: ClusterConf) -> MasterFilesystem {
    Master::init_test_metrics();
    let fs = JournalSystem::fs_only_for_test(&conf).unwrap();
    fs.add_test_worker(WorkerInfo::default());
    fs
}

fn build_ttl_manager(fs: &MasterFilesystem) -> (Arc<InodeTtlManager>, Arc<TtlBucketList>) {
    let bucket_list = {
        let fs_dir_lock = fs.fs_dir();
        let fs_dir = fs_dir_lock.read();
        fs_dir.get_ttl_bucket_list()
    };
    let manager = InodeTtlManager::new(fs.clone(), bucket_list.clone()).unwrap();
    (Arc::new(manager), bucket_list)
}

// Auto-created parents inherit a Delete TTL from the file (#2293), so these
// tests create `/ttl` up front to keep only the file under test indexed.
fn create_parent_dir(fs: &MasterFilesystem) {
    fs.mkdir("/ttl", true).unwrap();
}

fn create_expired_file(fs: &MasterFilesystem, path: &str) {
    create_parent_dir(fs);
    create_expired_file_with_implicit_parent(fs, path);
}

// Creates an expired file whose parent is auto-created by `create_parent`,
// so the parent inherits the file's Delete TTL (#2293). `/ttl` is not
// pre-created here on purpose.
fn create_expired_file_with_implicit_parent(fs: &MasterFilesystem, path: &str) {
    let opts = CreateFileOptsBuilder::new()
        .create_parent(true)
        .ttl_ms(1)
        .ttl_action(TtlAction::Delete)
        .build();
    fs.create_with_opts(path, opts, OpenFlags::new_create().set_overwrite(true))
        .unwrap();
    fs.complete_file(path, None, 0, vec![], "", false, None)
        .unwrap();
}

// A pass may visit an expired directory before its only child is unlinked,
// so cascading the deletion up the tree takes another pass.
fn drain_ttl_until<F>(manager: &InodeTtlManager, done: F)
where
    F: Fn() -> bool,
{
    for _ in 0..5 {
        std::thread::sleep(Duration::from_millis(TTL_BUCKET_INTERVAL_MS * 2));
        manager.cleanup().unwrap();
        if done() {
            return;
        }
    }
}

// A standby must not execute a scheduled TTL pass; after promotion the next
// pass executes the cleanup that was skipped (CurvineIO/curvine#1753).
#[test]
fn standby_skips_scheduled_ttl_cleanup_and_resumes_after_promotion() {
    let fs = ttl_test_fs("standby-skip");
    let (manager, bucket_list) = build_ttl_manager(&fs);
    let checker = TtlHeartbeatChecker::new(manager, TtlHeartbeatConfig::default());

    create_expired_file(&fs, "/ttl/standby.log");
    std::thread::sleep(Duration::from_millis(100));

    // A follower counts as a standby until it is explicitly promoted.
    fs.master_monitor.journal_ctl.set_state(RoleState::Follower);
    assert!(!checker.is_serving());
    checker.run().unwrap();
    assert_eq!(
        checker.executions(),
        0,
        "a standby pass must not count as a TTL execution"
    );
    assert!(
        fs.file_status("/ttl/standby.log").is_ok(),
        "a non-active node must not delete the expired file"
    );
    assert_eq!(
        bucket_list.total_inodes(),
        1,
        "a skipped pass must not drain the bucket list"
    );

    // After promotion the next scheduled pass executes the cleanup.
    fs.master_monitor.journal_ctl.set_state(RoleState::Leader);
    assert!(checker.is_serving());
    checker.run().unwrap();
    assert_eq!(
        checker.executions(),
        1,
        "the promoted pass must count as one TTL execution"
    );
    assert!(
        fs.file_status("/ttl/standby.log").is_err(),
        "the active master must delete the expired file"
    );
    assert_eq!(bucket_list.total_inodes(), 0);
}

// `complete_file` advances mtime and re-indexes the file, so the same inode
// reaches the bucket list twice with two expirations. It must move, not be
// counted twice: a stale entry made `total_inodes()` read 2 for one file and
// made one cleanup pass report 2 (#2290).
#[test]
fn complete_file_re_indexes_the_file_instead_of_duplicating_it() {
    let fs = ttl_test_fs("reindex-on-complete");
    let (manager, bucket_list) = build_ttl_manager(&fs);
    create_parent_dir(&fs);
    let opts = CreateFileOptsBuilder::new()
        .create_parent(true)
        .ttl_ms(1)
        .ttl_action(TtlAction::Delete)
        .build();
    fs.create_with_opts(
        "/ttl/reindex.log",
        opts,
        OpenFlags::new_create().set_overwrite(true),
    )
    .unwrap();
    // Longer than the bucket interval, so create and complete cannot land in
    // the same bucket: the second add has to replace the first one.
    std::thread::sleep(Duration::from_millis(30));
    fs.complete_file("/ttl/reindex.log", None, 0, vec![], "", false, None)
        .unwrap();

    assert_eq!(bucket_list.buckets_len(), 1, "one file must own one bucket");
    assert_eq!(
        bucket_list.total_inodes(),
        1,
        "complete_file must move the TTL entry instead of adding a second one"
    );

    std::thread::sleep(Duration::from_millis(100));
    assert_eq!(
        manager.cleanup().unwrap(),
        1,
        "one cleanup pass must see the file once"
    );
}

// A direct cleanup call on a non-active node must not delete anything and
// keeps the drained inodes indexed for a later pass (CurvineIO/curvine#1753).
#[test]
fn non_active_cleanup_requeues_inodes_until_promotion() {
    let fs = ttl_test_fs("requeue-skip");
    let (manager, bucket_list) = build_ttl_manager(&fs);

    create_expired_file(&fs, "/ttl/requeue.log");
    std::thread::sleep(Duration::from_millis(100));

    fs.master_monitor.journal_ctl.set_state(RoleState::Follower);
    assert!(!manager.is_serving());
    assert_eq!(manager.cleanup().unwrap(), 1);
    assert!(
        fs.file_status("/ttl/requeue.log").is_ok(),
        "standby cleanup must not delete the file"
    );
    assert_eq!(
        bucket_list.total_inodes(),
        1,
        "skipped inodes must be requeued for a later pass"
    );

    // Once promoted, the requeued inode is cleaned by the next cleanup call.
    fs.master_monitor.journal_ctl.set_state(RoleState::Leader);
    assert!(manager.is_serving());
    assert_eq!(manager.cleanup().unwrap(), 1);
    assert!(
        fs.file_status("/ttl/requeue.log").is_err(),
        "the active master must delete the expired file"
    );
    assert_eq!(bucket_list.total_inodes(), 0);
}

// Regression test for #2293: a load job creates the missing parent dirs, and
// they inherit the file's Delete TTL. Once the file expires the TTL pass must
// remove the now-empty directory instead of leaving it in the namespace
// forever. The scheduler tests pre-create `/ttl`, so this is the only case
// exercising the directory branch end to end.
#[test]
fn cleanup_removes_expired_file_and_its_implicit_parent() {
    let fs = ttl_test_fs("implicit-parent-cleanup");
    let (manager, bucket_list) = build_ttl_manager(&fs);

    create_expired_file_with_implicit_parent(&fs, "/implicit/file.log");
    assert!(
        fs.exists("/implicit").unwrap(),
        "create_parent must auto-create the parent directory"
    );
    assert_eq!(
        bucket_list.total_inodes(),
        2,
        "the file and its inherited-TTL parent must both be indexed"
    );

    std::thread::sleep(Duration::from_millis(100));
    drain_ttl_until(&manager, || !fs.exists("/implicit").unwrap());

    assert!(
        !fs.exists("/implicit/file.log").unwrap(),
        "the expired file must be deleted"
    );
    assert!(
        !fs.exists("/implicit").unwrap(),
        "the empty inherited-TTL directory must be deleted once its file is gone"
    );
    assert_eq!(bucket_list.total_inodes(), 0);
}

// The directory branch defers an expired directory that still has children,
// so a file added between expiry and the TTL pass must survive: the
// directory stays and remains queued for a later pass (#2293).
#[test]
fn expired_implicit_parent_with_a_live_child_is_deferred() {
    let fs = ttl_test_fs("implicit-parent-defer");
    let (manager, bucket_list) = build_ttl_manager(&fs);

    create_expired_file_with_implicit_parent(&fs, "/implicit/file.log");
    std::thread::sleep(Duration::from_millis(100));

    // A child without a TTL arrives after the parent expired but before the
    // cleanup pass.
    fs.create("/implicit/keep.log", false).unwrap();

    manager.cleanup().unwrap();

    assert!(
        !fs.exists("/implicit/file.log").unwrap(),
        "the expired file is still removed"
    );
    assert!(
        fs.exists("/implicit").unwrap(),
        "the parent must survive while it still has a live child"
    );
    assert!(fs.exists("/implicit/keep.log").unwrap());
    assert!(
        bucket_list.total_inodes() >= 1,
        "the surviving directory must stay queued for a later pass"
    );
}

// The leak regression: deferred non-empty directories used to be re-added to
// their own historical buckets, so every pass revived buckets from days earlier
// and the bucket count never converged.
#[test]
fn deferred_non_empty_dirs_coalesce_into_one_bucket_instead_of_leaking_history() {
    let fs = ttl_test_fs("coalesce-non-empty-dirs");
    let (manager, bucket_list) = build_ttl_manager(&fs);

    // 5 non-empty directories whose expirations fall into 5 distinct buckets
    // (100ms apart with a 10ms bucket interval).
    for i in 0..5 {
        let dir = format!("/stale-{i}");
        fs.mkdir(&dir, true).unwrap();
        fs.create(format!("{dir}/keep.log"), false).unwrap();
        fs.set_attr(
            &dir,
            SetAttrOpts {
                mtime: Some(1_000 + i * 100),
                ttl_ms: Some(1),
                ttl_action: Some(TtlAction::Delete),
                ..Default::default()
            },
        )
        .unwrap();
    }
    assert_eq!(bucket_list.total_inodes(), 5);
    assert_eq!(bucket_list.buckets_len(), 5);

    manager.cleanup().unwrap();
    assert_eq!(bucket_list.total_inodes(), 5);
    assert_eq!(
        bucket_list.buckets_len(),
        1,
        "deferred non-empty dirs must coalesce into one current bucket"
    );
    for i in 0..5 {
        assert!(fs.exists(format!("/stale-{i}/keep.log")).unwrap());
    }

    // Once one directory really becomes empty, the next due pass removes it.
    fs.delete("/stale-0/keep.log", false).unwrap();
    std::thread::sleep(Duration::from_millis(TTL_BUCKET_INTERVAL_MS * 2));
    manager.cleanup().unwrap();
    assert!(!fs.exists("/stale-0").unwrap());
    assert_eq!(bucket_list.total_inodes(), 4);
    assert_eq!(bucket_list.buckets_len(), 1);
}

// Descending inode order inside a bucket removes a leaf and its parent chain in
// one pass; the old unordered walk needed one pass per directory level.
#[test]
fn nested_expired_tree_is_removed_in_a_single_pass() {
    let fs = ttl_test_fs("nested-single-pass");
    let (manager, bucket_list) = build_ttl_manager(&fs);

    // 4 implicit parent directories + 1 leaf file, same expiration bucket.
    create_expired_file_with_implicit_parent(&fs, "/deep/a/b/c/file.log");
    assert_eq!(bucket_list.total_inodes(), 5);

    std::thread::sleep(Duration::from_millis(TTL_BUCKET_INTERVAL_MS * 2));
    manager.cleanup().unwrap();

    assert!(!fs.exists("/deep/a/b/c/file.log").unwrap());
    assert!(!fs.exists("/deep").unwrap());
    assert_eq!(
        bucket_list.total_inodes(),
        0,
        "descending cleanup must remove children and the empty parent chain at once"
    );
    assert_eq!(bucket_list.buckets_len(), 0);
}

// A trashed entry keeps its TTL attribute but must leave the index: nobody will
// delete it through the TTL path, and the restore path re-indexes it.
#[test]
fn trashed_entry_leaves_ttl_index_and_reenters_on_restore() {
    use crate::master::fs::DeleteMode;

    let mut conf = ttl_test_conf("trash-ttl");
    conf.master.trash_enabled = true;
    let fs = ttl_test_fs_with(conf);
    let (manager, bucket_list) = build_ttl_manager(&fs);

    // A real TTL whose window has already elapsed when the restore happens:
    // the restore must re-anchor it, not resurrect the past deadline.
    create_parent_dir(&fs);
    let opts = CreateFileOptsBuilder::new()
        .create_parent(true)
        .ttl_ms(60_000)
        .ttl_action(TtlAction::Delete)
        .build();
    fs.create_with_opts(
        "/ttl/trashed.log",
        opts,
        OpenFlags::new_create().set_overwrite(true),
    )
    .unwrap();
    fs.complete_file("/ttl/trashed.log", None, 0, vec![], "", false, None)
        .unwrap();
    fs.set_attr(
        "/ttl/trashed.log",
        SetAttrOpts {
            mtime: Some(LocalTime::mills() as i64 - 120_000),
            ..Default::default()
        },
    )
    .unwrap();
    assert_eq!(bucket_list.total_inodes(), 1);
    assert_eq!(bucket_list.buckets_len(), 1);

    fs.delete_with_mode("/ttl/trashed.log", false, DeleteMode::Default)
        .unwrap();
    assert_eq!(bucket_list.total_inodes(), 0);
    assert_eq!(bucket_list.buckets_len(), 0);

    let entries = fs.list_trash().unwrap();
    assert_eq!(entries.len(), 1);
    fs.restore_trash(&entries[0].path, None, false).unwrap();
    assert_eq!(bucket_list.total_inodes(), 1);
    assert_eq!(bucket_list.buckets_len(), 1);

    // Without the mtime update the re-entered deadline is already past due and
    // this pass deletes the just-restored file with SkipTrash.
    std::thread::sleep(Duration::from_millis(TTL_BUCKET_INTERVAL_MS * 2));
    manager.cleanup().unwrap();
    assert!(
        fs.exists("/ttl/trashed.log").unwrap(),
        "a restore restarts the TTL window instead of inheriting a past deadline"
    );
}

// Freeing turns a Both file into a UFS-only file: no local copy is left, so the
// TTL delete must never fire for it.
#[test]
fn freed_ufs_file_leaves_ttl_index() {
    let fs = ttl_test_fs("free-ttl-detach");
    let (_, bucket_list) = build_ttl_manager(&fs);
    create_parent_dir(&fs);

    let opts = CreateFileOptsBuilder::new()
        .create_parent(true)
        .ttl_ms(60_000)
        .ttl_action(TtlAction::Free)
        .build();
    fs.create_with_opts(
        "/ttl/ufs-cached.log",
        opts,
        OpenFlags::new_create().set_overwrite(true),
    )
    .unwrap();
    fs.complete_file(
        "/ttl/ufs-cached.log",
        None,
        0,
        vec![],
        "",
        false,
        Some(SetAttrOpts {
            ufs_mtime: Some(1_000),
            ..Default::default()
        }),
    )
    .unwrap();
    assert_eq!(bucket_list.total_inodes(), 1);
    assert_eq!(bucket_list.buckets_len(), 1);

    fs.free("/ttl/ufs-cached.log", false).unwrap();
    assert_eq!(bucket_list.total_inodes(), 0);
    assert_eq!(bucket_list.buckets_len(), 0);
}

// A standby pass must skip execution but keep every expired bucket, otherwise
// the backlog is lost across a failover.
#[test]
fn non_serving_cleanup_preserves_multiple_expired_buckets() {
    let fs = ttl_test_fs("multi-bucket-standby");
    let (manager, bucket_list) = build_ttl_manager(&fs);
    create_parent_dir(&fs);

    for i in 0..3 {
        let path = format!("/ttl/f{i}.log");
        let opts = CreateFileOptsBuilder::new()
            .create_parent(true)
            .ttl_ms(0)
            .ttl_action(TtlAction::None)
            .build();
        fs.create_with_opts(&path, opts, OpenFlags::new_create().set_overwrite(true))
            .unwrap();
        fs.complete_file(
            path.as_str(),
            None,
            0,
            vec![],
            "",
            false,
            Some(SetAttrOpts {
                mtime: Some(1_000 + i * 100),
                ttl_ms: Some(1),
                ttl_action: Some(TtlAction::Delete),
                ..Default::default()
            }),
        )
        .unwrap();
    }
    assert_eq!(bucket_list.buckets_len(), 3);
    assert_eq!(bucket_list.total_inodes(), 3);

    fs.master_monitor.set_role_for_test(RoleState::Follower);
    assert_eq!(manager.cleanup().unwrap(), 3);
    assert_eq!(
        bucket_list.buckets_len(),
        3,
        "all 3 expired buckets must survive a pass that bails out on standby"
    );
    assert_eq!(bucket_list.total_inodes(), 3);

    fs.master_monitor.journal_ctl.set_state(RoleState::Leader);
    assert_eq!(manager.cleanup().unwrap(), 3);
    assert_eq!(bucket_list.total_inodes(), 0);
    assert_eq!(bucket_list.buckets_len(), 0);
}

// Losing leadership inside a bucket must count the ids that bucket never
// reached plus every older bucket. The older-bucket count used to overwrite the
// popped bucket's count, so a pass reported fewer inodes than it left behind.
#[test]
fn demotion_inside_a_bucket_keeps_the_skipped_count_intact() {
    use std::sync::atomic::{AtomicBool, Ordering};

    let fs = ttl_test_fs("demoted-mid-bucket");
    let (manager, bucket_list) = build_ttl_manager(&fs);

    // Two generations of expired directories that cannot be removed yet: a live
    // child keeps each one non-empty, so a pass defers them instead of deleting
    // them and their buckets outlive the pass. The newest generation is the
    // larger one so the demotion below lands well inside it.
    let mut dirs = Vec::new();
    for (generation, count) in [(0, 4), (1, 16)] {
        for i in 0..count {
            let dir = format!("/gen-{generation}-{i}");
            fs.mkdir(&dir, true).unwrap();
            fs.create(format!("{dir}/hold.log"), false).unwrap();
            fs.set_attr(
                &dir,
                SetAttrOpts {
                    mtime: Some(1_000 + generation * 100),
                    ttl_ms: Some(1),
                    ttl_action: Some(TtlAction::Delete),
                    ..Default::default()
                },
            )
            .unwrap();
            dirs.push(dir);
        }
    }
    let expired_keys = bucket_list.expired_bucket_keys_at(LocalTime::mills() as i64);
    assert_eq!(expired_keys.len(), 2, "one bucket per generation");
    let (older_key, newest_key) = (expired_keys[0], expired_keys[1]);
    let older_count: u64 = 4;
    assert_eq!(bucket_list.total_inodes(), older_count + 16);

    // Flip the role while the newest bucket is popped and the older one still
    // holds all of its inodes: that is the window in which the pass works on the
    // newest bucket and has not reached the older one yet.
    let flipped = AtomicBool::new(false);
    let (armed_tx, armed_rx) = std::sync::mpsc::channel();
    let processed = std::thread::scope(|scope| {
        scope.spawn(|| {
            armed_tx.send(()).unwrap();
            let deadline = std::time::Instant::now() + Duration::from_secs(5);
            while std::time::Instant::now() < deadline {
                let newest_popped = bucket_list.total_inodes() == older_count
                    && !bucket_list
                        .expired_bucket_keys_at(LocalTime::mills() as i64)
                        .contains(&newest_key);
                if newest_popped {
                    fs.master_monitor.set_role_for_test(RoleState::Follower);
                    flipped.store(true, Ordering::SeqCst);
                    return;
                }
            }
        });
        armed_rx.recv().unwrap();
        manager.cleanup().unwrap()
    });

    assert!(
        flipped.load(Ordering::SeqCst),
        "the pass never had the newest bucket in flight, so the demotion was not exercised"
    );
    assert_eq!(
        processed,
        (older_count + 16) as i64,
        "a pass must report every inode it deferred or left unvisited"
    );
    assert_eq!(
        bucket_list.total_inodes(),
        older_count + 16,
        "no deferred inode may be lost or counted twice"
    );
    assert!(
        bucket_list.count_inodes_in_buckets(&[newest_key]) > 0,
        "the interrupted bucket must be restored with its unvisited inodes"
    );
    assert_eq!(
        bucket_list.count_inodes_in_buckets(&[older_key]),
        older_count,
        "the bucket the pass never reached must keep all of its inodes"
    );

    fs.master_monitor.journal_ctl.set_state(RoleState::Leader);
    for dir in &dirs {
        assert!(
            fs.exists(format!("{dir}/hold.log")).unwrap(),
            "{dir} must survive a pass that lost leadership"
        );
    }
}

// Invalidating the cache of a UFS-only Free file runs through the store batch
// path, which must drop it from the index just like the single-inode path.
#[test]
fn cache_invalidation_detaches_ufs_free_file_from_ttl_index() {
    use crate::master::meta::inode::InodeView;

    let fs = ttl_test_fs("cache-invalidation-ttl");
    let (_, bucket_list) = build_ttl_manager(&fs);
    create_parent_dir(&fs);

    // File 1: Free + Both -> invalidating to Ufs must detach it.
    let free_opts = CreateFileOptsBuilder::new()
        .create_parent(true)
        .ttl_ms(60_000)
        .ttl_action(TtlAction::Free)
        .build();
    fs.create_with_opts(
        "/ttl/inv-free.log",
        free_opts,
        OpenFlags::new_create().set_overwrite(true),
    )
    .unwrap();
    // File 2: Delete + Both -> invalidating to Ufs keeps its delete TTL, so the
    // multi-inode batch path is exercised end to end.
    let del_opts = CreateFileOptsBuilder::new()
        .create_parent(true)
        .ttl_ms(60_000)
        .ttl_action(TtlAction::Delete)
        .build();
    fs.create_with_opts(
        "/ttl/inv-del.log",
        del_opts,
        OpenFlags::new_create().set_overwrite(true),
    )
    .unwrap();
    for path in ["/ttl/inv-free.log", "/ttl/inv-del.log"] {
        fs.complete_file(
            path,
            None,
            0,
            vec![],
            "",
            false,
            Some(SetAttrOpts {
                ufs_mtime: Some(1_000),
                ..Default::default()
            }),
        )
        .unwrap();
    }
    assert_eq!(bucket_list.total_inodes(), 2);

    let free_id = fs.file_status("/ttl/inv-free.log").unwrap().id;
    let del_id = fs.file_status("/ttl/inv-del.log").unwrap().id;
    {
        let fs_dir_lock = fs.fs_dir();
        let fs_dir = fs_dir_lock.read();
        let mut free_inode = fs_dir.store.get_inode(free_id, None).unwrap().unwrap();
        let mut del_inode = fs_dir.store.get_inode(del_id, None).unwrap().unwrap();
        let InodeView::File(free_file) = &mut free_inode else {
            panic!("expected file inode");
        };
        assert!(free_file.invalidate_cache());
        let InodeView::File(del_file) = &mut del_inode else {
            panic!("expected file inode");
        };
        assert!(del_file.invalidate_cache());
        fs_dir
            .store
            .apply_cache_invalidations(vec![free_inode, del_inode])
            .unwrap();
    }

    assert_eq!(
        bucket_list.total_inodes(),
        1,
        "a UFS-only Free file must leave the index while the Delete file stays"
    );
}
