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

#![recursion_limit = "256"]
//! Cluster test for `master.quota_eviction_unexpired`.
//!
//! One worker with an 8MB tier, eviction from a 50% high watermark down to 0%.
//! Files are cached from a local `cache_mode` UFS with a one-hour `Delete` TTL,
//! so nothing expires during the test.
//!
//! | Step | Usage | Expectation                                                  |
//! |------|-------|--------------------------------------------------------------|
//! | 1    | 3MB   | Below the watermark: the cached copy and its blocks stay     |
//! | 2    | 5MB   | Over it: both cached copies lose metadata and worker blocks  |
//! | 3    | 1MB   | The Curvine-only file stays; both UFS objects stay intact    |

use curvine_client::unified::UnifiedFileSystem;
use curvine_fs_api::{FileSystem, Path, RpcCode, Writer};
use curvine_model::{MountOptionsBuilder, TtlAction, WriteType};
use curvine_runtime::common::DurationUnit;
use curvine_runtime::runtime::{AsyncRuntime, RpcRuntime};
use curvine_tests::Testing;
use std::path::{Path as StdPath, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};

const MB: usize = 1024 * 1024;
const TTL_MS: i64 = 3_600_000;

fn block_files(dir: &StdPath, block_ids: &[i64], found: &mut Vec<PathBuf>) {
    let Ok(entries) = std::fs::read_dir(dir) else {
        return;
    };
    for entry in entries.flatten() {
        let path = entry.path();
        if path.is_dir() {
            block_files(&path, block_ids, found);
        } else if let Some(name) = path.file_name().and_then(|n| n.to_str()) {
            if block_ids
                .iter()
                .any(|id| name.ends_with(&format!("_{}", id)) || name == id.to_string())
            {
                found.push(path);
            }
        }
    }
}

async fn write_ufs_and_cache(fs: &UnifiedFileSystem, cv_path: &Path, len: usize) {
    let (ufs_path, mount) = fs
        .get_mount(cv_path, RpcCode::GetMountInfo)
        .await
        .unwrap()
        .unwrap();
    let mut writer = mount.ufs().unwrap().create(&ufs_path, true).await.unwrap();
    writer.write(&vec![b'x'; len]).await.unwrap();
    writer.complete().await.unwrap();
    fs.async_cache(&ufs_path).unwrap();
    fs.wait_job_complete(cv_path, false).await.unwrap();
}

async fn block_ids(fs: &UnifiedFileSystem, cv_path: &Path) -> Vec<i64> {
    let blocks = fs.cv().get_block_locations(cv_path).await.unwrap();
    assert!(
        blocks.status.storage_policy.both_exists(),
        "{} must be a cached copy of its UFS object",
        cv_path
    );
    blocks.block_locs.iter().map(|b| b.block.id).collect()
}

async fn wait_until<F, Fut>(what: &str, mut check: F)
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = bool>,
{
    let deadline = Instant::now() + Duration::from_secs(60);
    while !check().await {
        assert!(
            Instant::now() < deadline,
            "timed out waiting until {}",
            what
        );
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
}

#[test]
fn unexpired_cache_mode_copies_are_evicted_at_the_watermark() {
    let testing = Testing::builder()
        .workers(1)
        .mutate_conf(|conf| {
            let data_dir = conf.worker.data_dir[0].clone();
            conf.worker.data_dir = vec![format!("[DISK:8MB]{}", data_dir)];
            conf.client.block_size_str = "1MB".to_string();
            conf.client.block_size = MB as i64;
            // Curvine-only files get the same TTL action as the cached copies,
            // so only their storage state keeps them out of early eviction.
            conf.client.ttl_ms_str = "1h".to_string();
            conf.client.ttl_ms = TTL_MS;
            conf.client.ttl_action_str = "delete".to_string();
            conf.client.ttl_action = TtlAction::Delete;
            conf.master.enable_quota_eviction = true;
            conf.master.quota_eviction_unexpired = true;
            conf.master.quota_eviction_high_rate = 0.5;
            conf.master.quota_eviction_low_rate = 0.0;
            conf.master.worker_check_interval = "1s".to_string();
            conf.master.worker_check_interval_unit = DurationUnit::from_str("1s").unwrap();
        })
        .build()
        .unwrap();
    testing.start_cluster().unwrap();
    let data_root = PathBuf::from(testing.active_conf_path())
        .parent()
        .unwrap()
        .join("data");
    let ufs_root = testing.ufs_path.clone();

    let rt = Arc::new(AsyncRuntime::single());
    let fs = testing.get_unified_fs_with_rt(rt.clone()).unwrap();
    rt.block_on(async move {
        let mount_ufs = Path::from_str(format!("{}/evict", ufs_root)).unwrap();
        let mount_cv = Path::from_str("/evict").unwrap();
        let opts = MountOptionsBuilder::new()
            .write_type(WriteType::CacheMode)
            .ttl_ms(TTL_MS)
            .ttl_action(TtlAction::Delete)
            .block_size(MB as i64)
            .build();
        let ufs = curvine_client::unified::UfsFileSystem::new(
            &mount_ufs,
            opts.add_properties.clone(),
            None,
        )
        .unwrap();
        ufs.mkdir(&mount_ufs, true).await.unwrap();
        fs.mount(&mount_ufs, &mount_cv, opts).await.unwrap();

        // Step 1: 1MB Curvine-only file plus a 2MB cached copy, 3MB of 8MB.
        let pinned = Path::from_str("/pinned/keep.bin").unwrap();
        fs.cv().write_string(&pinned, "k".repeat(MB)).await.unwrap();
        let first = Path::from_str("/evict/first.bin").unwrap();
        write_ufs_and_cache(&fs, &first, 2 * MB).await;
        let first_blocks = block_ids(&fs, &first).await;
        let mut on_disk = vec![];
        block_files(&data_root, &first_blocks, &mut on_disk);
        assert_eq!(
            on_disk.len(),
            first_blocks.len(),
            "each cached block must be a file on the worker"
        );

        tokio::time::sleep(Duration::from_secs(4)).await;
        assert!(
            fs.cv().get_status(&first).await.is_ok(),
            "nothing is evicted below the high watermark"
        );

        // Step 2: a second 2MB copy crosses the 50% watermark.
        let second = Path::from_str("/evict/second.bin").unwrap();
        write_ufs_and_cache(&fs, &second, 2 * MB).await;

        wait_until("both cached copies leave the namespace", || async {
            fs.cv().get_status(&first).await.is_err() && fs.cv().get_status(&second).await.is_err()
        })
        .await;
        wait_until("the first copy's block files leave the worker", || async {
            let mut left = vec![];
            block_files(&data_root, &first_blocks, &mut left);
            left.is_empty()
        })
        .await;
        wait_until("the worker reports the space as free", || async {
            let info = fs.cv().get_filesystem_info().await.unwrap();
            info.fs_used <= (MB as i64) + (MB as i64) / 2
        })
        .await;

        // Step 3: the Curvine-only file and both UFS objects are intact.
        assert_eq!(fs.cv().read_string(&pinned).await.unwrap().len(), MB);
        for name in ["first.bin", "second.bin"] {
            let ufs_path = Path::from_str(format!("{}/{}", mount_ufs.full_path(), name)).unwrap();
            let status = ufs.get_status(&ufs_path).await.unwrap();
            assert_eq!(status.len, (2 * MB) as i64, "{} must stay in UFS", name);
        }
        let reread = fs.get_status(&first).await.unwrap();
        assert_eq!(
            reread.len,
            (2 * MB) as i64,
            "the mount still serves the file"
        );
    });
}
