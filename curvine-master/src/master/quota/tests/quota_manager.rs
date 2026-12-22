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
#[path = "directory.rs"]
mod directory;
use crate::master::fs::DeleteMode;
use crate::master::journal::JournalSystem;
use curvine_runtime::runtime::AsyncRuntime;

use crate::master::quota::eviction::evictor::LRUEvictor;
use crate::master::quota::eviction::{EvictionConf, EvictionMode, EvictionPolicy};
use crate::master::Master;
use curvine_config::ClusterConf;
use curvine_model::{CreateFileOptsBuilder, ListOptions, OpenFlags, TtlAction};
use curvine_runtime::common::Utils;
use std::time::Duration;

fn test_fs(name: &str, trash_enabled: bool) -> MasterFilesystem {
    Master::init_test_metrics();
    let mut conf = ClusterConf::format();
    conf.testing = true;
    conf.journal.enable = false;
    conf.master.trash_enabled = trash_enabled;
    conf.master.meta_dir = Utils::test_sub_dir(format!(
        "quota-evict-test/meta-{}-{}",
        name,
        Utils::rand_str(6)
    ));
    conf.journal.journal_dir = Utils::test_sub_dir(format!(
        "quota-evict-test/journal-{}-{}",
        name,
        Utils::rand_str(6)
    ));
    let fs = JournalSystem::fs_only_for_test(&conf).unwrap();
    fs.master_monitor
        .set_role_for_test(curvine_raft::raft::RoleState::Leader);
    fs
}

fn eviction_conf(page: usize, max_scan: usize) -> EvictionConf {
    EvictionConf {
        enable_quota_eviction: true,
        eviction_mode: EvictionMode::DeleteFile,
        policy: EvictionPolicy::Lru,
        high_watermark: 0.8,
        low_watermark: 0.6,
        candidate_scan_page: page,
        max_scan,
        dry_run: false,
        capacity: 1_000,
    }
}

fn manager(fs: &MasterFilesystem, conf: EvictionConf, ids: &[i64]) -> Arc<QuotaManager> {
    let cache = Arc::new(LRUEvictor::new(conf.clone()));
    for &id in ids {
        cache.on_access(id);
    }
    let config = ClusterConf {
        testing: true,
        ..Default::default()
    };
    QuotaManager::new(
        conf,
        fs.clone(),
        cache,
        Arc::new(AsyncRuntime::single()),
        &config,
    )
}

fn run(quota: &QuotaManager, target: i64) -> (usize, i64, i64) {
    let mut plan = EvictPlan {
        target_free_bytes: target,
        ..Default::default()
    };
    let (examined, released) = AsyncRuntime::single()
        .block_on(quota.run_eviction_plan(&mut plan, quota.fs.master_monitor.term()));
    (examined, released, plan.target_free_bytes)
}

fn create_expired_file(fs: &MasterFilesystem, path: &str) -> i64 {
    create_expired_sized_file(fs, path, 0)
}

fn create_expired_sized_file(fs: &MasterFilesystem, path: &str, len: i64) -> i64 {
    let opts = CreateFileOptsBuilder::new()
        .create_parent(true)
        .ttl_ms(1)
        .ttl_action(TtlAction::Delete)
        .build();
    let status = fs
        .create_with_opts(path, opts, OpenFlags::new_create().set_overwrite(true))
        .unwrap();
    fs.complete_file(path, None, len, vec![], "", false, None)
        .unwrap();
    status.id
}

// A trigger must not stop at the first page: the default two-entry page
// used to end the scan while the coldest inodes were live files, so an
// expired file deeper in the LRU was never reclaimed.
#[test]
fn eviction_scan_continues_past_live_candidates() {
    let fs = test_fs("past-live", false);
    let live_a = fs.create("/scan/live-a.log", true).unwrap().id;
    let live_b = fs.create("/scan/live-b.log", true).unwrap().id;
    let expired = create_expired_file(&fs, "/scan/expired.log");
    std::thread::sleep(Duration::from_millis(10));

    let quota = manager(&fs, eviction_conf(2, 0), &[live_a, live_b, expired]);

    assert_eq!(run(&quota, 1), (3, 0, 1));

    assert!(
        fs.file_status("/scan/expired.log").is_err(),
        "the expired file behind the live page must still be purged"
    );
    assert!(fs.file_status("/scan/live-a.log").is_ok());
    assert!(fs.file_status("/scan/live-b.log").is_ok());
}

// Trash entries are not eviction candidates: they are consumed (removed
// from the evictor) so they cannot stall the scan, but they must not be
// reported as reclaimed space.
#[test]
fn eviction_consumes_trash_candidates_without_counting_them() {
    let fs = test_fs("trash-consumed", true);
    let victim = fs.create("/trash/victim.log", true).unwrap().id;
    fs.delete_with_mode("/trash/victim.log", false, DeleteMode::Default)
        .unwrap();

    let mut entries = fs
        .list_options("/.Trash", ListOptions::default())
        .unwrap()
        .statuses;
    assert_eq!(entries.len(), 1, "the delete must have been recycled");
    let entry_path = entries.remove(0).path;

    let quota = manager(&fs, eviction_conf(1, 0), &[victim]);

    assert_eq!(run(&quota, 1), (1, 0, 1));
    assert_eq!(quota.evictor.cache_size(), 0);
    assert!(
        fs.exists(entry_path).unwrap(),
        "eviction must not purge trash entries ahead of retention"
    );
}

// Live candidates are skipped, not consumed: they must stay in the evictor
// for a later trigger while the scan advances past them.
#[test]
fn eviction_skips_live_candidates_without_dropping_them() {
    let fs = test_fs("live-skipped", false);
    let live = fs.create("/scan/live.log", true).unwrap().id;

    let quota = manager(&fs, eviction_conf(1, 0), &[live]);

    assert_eq!(run(&quota, 1), (1, 0, 1));
    assert_eq!(
        quota.evictor.cache_size(),
        1,
        "the live file stays a candidate"
    );
}

#[test]
fn bounded_rounds_reach_a_victim_after_live_files() {
    let fs = test_fs("bounded-progress", false);
    let live = fs.create("/scan/live", true).unwrap().id;
    let expired = create_expired_file(&fs, "/scan/expired");
    let quota = manager(&fs, eviction_conf(2, 1), &[live, expired]);
    std::thread::sleep(Duration::from_millis(10));
    for _ in 0..2 {
        assert_eq!(run(&quota, 1), (1, 0, 1));
    }
    assert!(fs.file_status("/scan/expired").is_err());
    assert_eq!(quota.evictor.select_victims(2), vec![live]);
}

#[test]
fn eviction_scan_is_bounded_by_max_scan() {
    let fs = test_fs("scan-cap", false);
    let quota = manager(&fs, eviction_conf(1, 2), &[]);
    for i in 0..5 {
        let status = fs.create(format!("/cap/f{}.log", i), true).unwrap();
        quota.evictor.on_access(status.id);
    }

    assert_eq!(run(&quota, 1_000_000), (2, 0, 1_000_000));
    assert_eq!(
        quota.evictor.cache_size(),
        5,
        "skipped candidates remain for a later trigger"
    );
}

// Eviction must not park victims in the recycle bin for the whole retention
// window, or eviction could never relieve pressure. A victim is staged for
// the async purger instead, and the step still reports no reclaimed bytes
// because nothing has been reclaimed yet.
#[test]
fn eviction_stages_victims_for_the_async_purger() {
    let fs = test_fs("evict-async-purge", true);
    let victim = create_expired_sized_file(&fs, "/evict/victim.log", 17);
    std::thread::sleep(Duration::from_millis(10));

    let quota = manager(&fs, eviction_conf(1, 0), &[victim]);

    assert_eq!(run(&quota, 18), (1, 0, 1));
    assert_eq!(quota.evictor.cache_size(), 0);
    assert!(
        fs.file_status("/evict/victim.log").is_err(),
        "the victim must leave the namespace immediately"
    );
    assert!(
        fs.list_trash().unwrap().is_empty(),
        "an evicted victim must not wait in the recoverable bin"
    );
    // `.pending` is hidden from client-facing listings, so inspect it
    // through the purger's own scan.
    assert_eq!(
        pending_entries(&fs).len(),
        1,
        "the victim must be staged for the purger"
    );

    // One purger cycle reclaims it, so the space comes back within a tick.
    fs.drain_pending_trash().unwrap().unwrap();
    assert!(pending_entries(&fs).is_empty());
}

fn pending_entries(fs: &MasterFilesystem) -> Vec<String> {
    fs.scan_pending_trash(usize::MAX, None).unwrap().paths
}

// The byte target must be reachable from staged victims alone. Counting only
// `reclaimed_bytes` (always zero for an async purge) left `target_free_bytes`
// untouched, so one trigger staged the whole candidate set instead of
// stopping at the low watermark.
#[test]
fn eviction_target_converges_on_staged_bytes() {
    let fs = test_fs("evict-staged-target", true);

    let mut victims = Vec::new();
    for i in 0..4 {
        let id = create_expired_sized_file(&fs, &format!("/evict/f{}.log", i), 100);
        victims.push(id);
    }
    std::thread::sleep(Duration::from_millis(10));

    // Two candidates per page, 100 bytes each: a 150-byte target is met by
    // the first page, so the scan must stop there.
    let quota = manager(&fs, eviction_conf(2, 0), &victims);
    assert_eq!(run(&quota, 150), (2, 0, 0));
    assert_eq!(
        quota.evictor.cache_size(),
        2,
        "the untouched candidates stay for a later trigger"
    );
    assert_eq!(pending_entries(&fs).len(), 2, "only one page is staged");
}
