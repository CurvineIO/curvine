// Copyright 2026 OPPO.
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

// The unified filesystem futures nest deeply; the test binary exceeds rustc's
// default query depth without this.
#![recursion_limit = "256"]

//! A mount resync runs as a transfer job: the transfer service embedded in
//! the MiniCluster master plans it, and the worker rewrites the metadata.

use curvine_client::rpc::TransferClient;
use curvine_client::unified::{UfsFileSystem, UnifiedFileSystem};
use curvine_error::FsError;
use curvine_fs_api::{FileSystem, Path, Writer};
use curvine_model::{FileStatus, MountOptionsBuilder, TransferCommand, TransferState, WriteType};
use curvine_runtime::runtime::{AsyncRuntime, RpcRuntime};
use curvine_tests::Testing;
use std::sync::Arc;
use std::time::Duration;

async fn write_ufs(ufs: &UfsFileSystem, path: &Path, data: &str) {
    let mut writer = ufs.create(path, true).await.unwrap();
    writer.write(data.as_bytes()).await.unwrap();
    writer.complete().await.unwrap();
}

/// The terminal state of one resync job.
struct Finished {
    state: TransferState,
    message: String,
    total_files: Option<u64>,
    loaded_files: Option<u64>,
}

async fn resync(
    client: &TransferClient,
    ufs_path: &Path,
    cv_path: &Path,
    dry_run: bool,
) -> Finished {
    let command =
        TransferCommand::resync(ufs_path.clone_uri(), cv_path.clone_uri(), dry_run, "test");
    run_resync(client, command).await
}

async fn run_resync(client: &TransferClient, command: TransferCommand) -> Finished {
    let job_id = client.submit(command).await.unwrap().job_id;
    for _ in 0..600 {
        let status = client.status_summary(&job_id).await.unwrap();
        let state = TransferState::from(status.state);
        if state.is_terminal() {
            return Finished {
                state,
                message: status.progress.message,
                total_files: status.progress.total_files,
                loaded_files: status.progress.loaded_files,
            };
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    panic!("resync job {job_id} did not finish");
}

async fn cv_status(fs: &UnifiedFileSystem, path: &str) -> Option<FileStatus> {
    match fs
        .fs_client()
        .file_status(&Path::from_str(path).unwrap())
        .await
    {
        Ok(status) => Some(status),
        Err(FsError::FileNotFound(_)) => None,
        Err(err) => panic!("stat {path}: {err}"),
    }
}

fn assert_completed(status: &Finished, message: &str) {
    assert_eq!(
        status.state,
        TransferState::Completed,
        "message: {}",
        status.message
    );
    assert!(
        status.message.contains(message),
        "expected {message:?} in {:?}",
        status.message
    );
}

#[test]
fn resync_runs_as_a_transfer_job() {
    // A small task budget so the truncation path runs: a resync that needs
    // more tasks applies the first batch and converges over re-runs.
    let testing = Testing::builder()
        .workers(1)
        .mutate_conf(|conf| conf.transfer.max_tasks_per_transfer = 3)
        .build()
        .unwrap();
    let _cluster = testing.start_cluster().unwrap();
    let rt = Arc::new(AsyncRuntime::single());
    let fs = testing.get_unified_fs_with_rt(rt.clone()).unwrap();
    let client = TransferClient::with_context(fs.fs_context()).unwrap();
    let ufs_base = testing.ufs_path.clone();

    rt.block_on(async move {
        let ufs_root = Path::from_str(format!("{ufs_base}/resync-e2e")).unwrap();
        let cv_root = Path::from_str("/resync-e2e").unwrap();
        let opts = MountOptionsBuilder::new()
            .write_type(WriteType::FsMode)
            .build();
        let ufs = UfsFileSystem::new(&ufs_root, opts.add_properties.clone(), None).unwrap();
        ufs.mkdir(&ufs_root, true).await.unwrap();
        let a = Path::from_str(format!("{ufs_base}/resync-e2e/a.txt")).unwrap();
        let b = Path::from_str(format!("{ufs_base}/resync-e2e/sub/b.txt")).unwrap();
        ufs.mkdir(
            &Path::from_str(format!("{ufs_base}/resync-e2e/sub")).unwrap(),
            true,
        )
        .await
        .unwrap();
        write_ufs(&ufs, &a, "aaaa").await;
        write_ufs(&ufs, &b, "bb").await;
        fs.mount(&ufs_root, &cv_root, opts).await.unwrap();

        // A dry run plans and counts, and changes nothing.
        let status = resync(&client, &ufs_root, &cv_root, true).await;
        assert_completed(&status, "dry run: resync planned: rewrite=0 create=2");
        assert!(cv_status(&fs, "/resync-e2e/a.txt").await.is_none());
        assert!(cv_status(&fs, "/resync-e2e/sub").await.is_none());

        // The real run imports both objects as UFS-only metadata.
        let status = resync(&client, &ufs_root, &cv_root, false).await;
        assert_eq!(
            status.state,
            TransferState::Completed,
            "message: {}",
            status.message
        );
        assert_eq!(status.total_files, Some(2));
        assert_eq!(status.loaded_files, Some(2));
        for (cv, ufs_path, len) in [
            ("/resync-e2e/a.txt", &a, 4),
            ("/resync-e2e/sub/b.txt", &b, 2),
        ] {
            let cv = cv_status(&fs, cv).await.expect("imported");
            let object = ufs.get_status(ufs_path).await.unwrap();
            assert_eq!(cv.len, len);
            assert_eq!(cv.storage_policy.ufs_mtime, object.mtime);
            assert!(cv.is_complete);
        }

        // A second pass finds nothing to do.
        let status = resync(&client, &ufs_root, &cv_root, false).await;
        assert_completed(&status, "unchanged=2");

        // A changed object is re-pointed; the subtree resync leaves the rest.
        write_ufs(&ufs, &a, "aaaaaaa").await;
        let status = resync(&client, &ufs_root, &cv_root, false).await;
        assert_eq!(
            status.state,
            TransferState::Completed,
            "message: {}",
            status.message
        );
        let cv = cv_status(&fs, "/resync-e2e/a.txt").await.unwrap();
        assert_eq!(cv.len, 7);
        assert_eq!(
            cv.storage_policy.ufs_mtime,
            ufs.get_status(&a).await.unwrap().mtime
        );

        // A remount gets a new mount id; the resync right after it must start
        // from the live mount, not a cached one, or it fails as "changed".
        fs.umount(&cv_root).await.unwrap();
        let opts = MountOptionsBuilder::new()
            .write_type(WriteType::FsMode)
            .build();
        fs.mount(&ufs_root, &cv_root, opts).await.unwrap();
        let status = resync(&client, &ufs_root, &cv_root, false).await;
        assert_eq!(
            status.state,
            TransferState::Completed,
            "message: {}",
            status.message
        );

        // More new objects than the task budget: the first run applies a
        // batch and reports it stopped; the next run imports the rest.
        for name in ["n1", "n2", "n3", "n4"] {
            let path = Path::from_str(format!("{ufs_base}/resync-e2e/{name}.txt")).unwrap();
            write_ufs(&ufs, &path, name).await;
        }
        let status = resync(&client, &ufs_root, &cv_root, false).await;
        assert_eq!(
            status.state,
            TransferState::PartialSuccess,
            "message: {}",
            status.message
        );
        assert!(
            status.message.contains("resync stopped after 3 entries"),
            "{}",
            status.message
        );
        let status = resync(&client, &ufs_root, &cv_root, false).await;
        assert_eq!(
            status.state,
            TransferState::Completed,
            "message: {}",
            status.message
        );
        for name in ["n1", "n2", "n3", "n4"] {
            assert!(cv_status(&fs, &format!("/resync-e2e/{name}.txt"))
                .await
                .is_some());
        }

        let sub_ufs = Path::from_str(format!("{ufs_base}/resync-e2e/sub")).unwrap();
        let sub_cv = Path::from_str("/resync-e2e/sub").unwrap();
        let status = resync(&client, &sub_ufs, &sub_cv, true).await;
        assert_completed(&status, "rewrite=0 create=0 refused=0 unchanged=1");

        // With load, a created entry carries its data; a rewrite in the same
        // run still only re-points the inode at the changed object.
        let c = Path::from_str(format!("{ufs_base}/resync-e2e/sub/c.txt")).unwrap();
        write_ufs(&ufs, &c, "cccccc").await;
        write_ufs(&ufs, &b, "bbbbb").await;
        let status = run_resync(
            &client,
            TransferCommand::resync(sub_ufs.clone_uri(), sub_cv.clone_uri(), false, "test")
                .with_load(true),
        )
        .await;
        // The planner's summary is replaced by the completion message, so the
        // entries themselves are the proof.
        assert_completed(&status, "2 entries reconciled");
        let loaded = cv_status(&fs, "/resync-e2e/sub/c.txt").await.unwrap();
        assert_eq!(loaded.len, 6);
        assert!(loaded.is_complete);
        assert!(
            loaded.storage_policy.both_exists(),
            "a loaded entry holds its data: {:?}",
            loaded.storage_policy
        );
        assert_eq!(
            loaded.storage_policy.ufs_mtime,
            ufs.get_status(&c).await.unwrap().mtime
        );
        let rewritten = cv_status(&fs, "/resync-e2e/sub/b.txt").await.unwrap();
        assert_eq!(rewritten.len, 5);
        assert!(
            rewritten.storage_policy.ufs_only(),
            "a rewrite stays metadata only: {:?}",
            rewritten.storage_policy
        );

        // A first resync of an empty mount has nothing to do.
        let empty_ufs = Path::from_str(format!("{ufs_base}/resync-empty")).unwrap();
        let empty_cv = Path::from_str("/resync-empty").unwrap();
        ufs.mkdir(&empty_ufs, true).await.unwrap();
        let empty_opts = MountOptionsBuilder::new()
            .write_type(WriteType::FsMode)
            .build();
        fs.mount(&empty_ufs, &empty_cv, empty_opts).await.unwrap();
        let status = resync(&client, &empty_ufs, &empty_cv, false).await;
        assert_completed(
            &status,
            "resync planned: rewrite=0 create=0 refused=0 unchanged=0",
        );

        // A cache_mode mount is refused at submission.
        let cache_ufs = Path::from_str(format!("{ufs_base}/resync-cache")).unwrap();
        let cache_cv = Path::from_str("/resync-cache").unwrap();
        ufs.mkdir(&cache_ufs, true).await.unwrap();
        let cache_opts = MountOptionsBuilder::new()
            .write_type(WriteType::CacheMode)
            .build();
        fs.mount(&cache_ufs, &cache_cv, cache_opts).await.unwrap();
        let err = client
            .submit(TransferCommand::resync(
                cache_ufs.clone_uri(),
                cache_cv.clone_uri(),
                false,
                "test",
            ))
            .await
            .unwrap_err();
        assert!(err.to_string().contains("fs_mode"), "{err}");

        // A bind view shares its source's UFS path and files: a resync of the
        // view is refused at submission and points at the source, which is
        // still accepted.
        let source = fs
            .fs_client()
            .get_mount_info(&cv_root)
            .await
            .unwrap()
            .unwrap();
        let view = Path::from_str("/resync-e2e-view").unwrap();
        fs.bind_mount(
            &view,
            source.mount_id,
            "",
            MountOptionsBuilder::new().build(),
        )
        .await
        .unwrap();
        let err = client
            .submit(TransferCommand::resync(
                ufs_root.clone_uri(),
                view.clone_uri(),
                false,
                "test",
            ))
            .await
            .unwrap_err();
        let err = err.to_string();
        assert!(err.contains("bind view /resync-e2e-view"), "{err}");
        assert!(err.contains("resync its source /resync-e2e"), "{err}");
        let status = resync(&client, &ufs_root, &cv_root, false).await;
        assert_eq!(status.state, TransferState::Completed, "{}", status.message);
    });
}
