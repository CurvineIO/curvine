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

//! chmod/chown of a mount point: a bind view aliases a source directory, and the mount point
//! takes the mode and owner of that shared inode. A cache-mode view records the directory in the
//! namespace when nothing has yet; an fs_mode view never creates it.

use curvine_error::ErrorKind;
use curvine_fs_api::{FileSystem, Path};
use curvine_model::{AccessMode, MountOptionsBuilder, SetAttrOptsBuilder, WriteType, UFS_INODE_ID};
use curvine_runtime::runtime::{AsyncRuntime, RpcRuntime};
use curvine_tests::Testing;
use std::sync::Arc;
use std::time::Duration;

#[test]
fn a_bind_view_root_takes_chmod_and_chown() {
    let testing = Testing::builder().workers(1).build().unwrap();
    let _cluster = testing.start_cluster().unwrap();
    let rt = Arc::new(AsyncRuntime::single());
    let fs = testing.get_unified_fs_with_rt(rt.clone()).unwrap();
    let ufs_base = testing.ufs_path.clone();

    rt.block_on(async move {
        let ufs_root = format!("{ufs_base}/bind-attrs");
        std::fs::create_dir_all(format!("{ufs_root}/ds")).unwrap();

        let ufs = Path::from_str(format!("file://{ufs_root}")).unwrap();
        let source = Path::from_str("/bind-attrs").unwrap();
        let source_opts = MountOptionsBuilder::new()
            .write_type(WriteType::CacheMode)
            .access_mode(AccessMode::ReadWrite)
            .build();
        fs.mount(&ufs, &source, source_opts).await.unwrap();
        let source_mount = fs
            .fs_client()
            .get_mount_info(&source)
            .await
            .unwrap()
            .unwrap();

        let view = Path::from_str("/bind-attrs-view").unwrap();
        let view_opts = MountOptionsBuilder::new()
            .access_mode(AccessMode::ReadWrite)
            .build();
        fs.bind_mount(&view, source_mount.mount_id, "ds", view_opts)
            .await
            .unwrap();

        // The mounted subdirectory exists only in the UFS so far.
        let source_dir = Path::from_str("/bind-attrs/ds").unwrap();
        assert!(fs.fs_client().file_status(&source_dir).await.is_err());

        // chmod/chown of the mount point, as FUSE sends it.
        let attrs = SetAttrOptsBuilder::new()
            .mode(0o750)
            .owner("120964")
            .group("120964")
            .build();
        let status = fs
            .fuse_set_attr(&view, attrs)
            .await
            .unwrap()
            .expect("a mount point takes setattr");
        assert_eq!(status.mode & 0o7777, 0o750);
        assert_eq!(status.owner, "120964");

        // The mount point and its source are one inode in the master.
        let shared = fs.fs_client().file_status(&source_dir).await.unwrap();
        assert_eq!(
            fs.fs_client().file_status(&view).await.unwrap().id,
            shared.id
        );
        assert_eq!(shared.mode & 0o7777, 0o750);
        assert_eq!(shared.owner, "120964");
        // The client reports the mount point without that id: a consumer that keys nodes by id
        // (the FUSE dcache) must not merge two views of the directory into one node.
        assert_eq!(status.id, UFS_INODE_ID);

        // FUSE's getattr of the mount point reports the master's attributes: the UFS status of
        // an object store carries no mode or owner.
        let got = fs.get_status(&view).await.unwrap();
        assert_eq!(got.id, UFS_INODE_ID);
        assert_eq!(got.mode & 0o7777, 0o750);
        assert_eq!(got.owner, "120964");

        // The CLI's set_attr path reaches the same inode.
        fs.set_attr(&view, SetAttrOptsBuilder::new().mode(0o700).build())
            .await
            .unwrap();
        assert_eq!(fs.get_status(&view).await.unwrap().mode & 0o7777, 0o700);

        // An entry inside the mounted tree is not a mount point: its attributes stay the UFS's.
        let inside = Path::from_str("/bind-attrs-view/a-file").unwrap();
        let ignored = fs
            .fuse_set_attr(&inside, SetAttrOptsBuilder::new().mode(0o600).build())
            .await
            .unwrap();
        assert!(ignored.is_none());

        // A read-only view still refuses the write, as a read-only mount does.
        let read_only = Path::from_str("/bind-attrs-ro").unwrap();
        fs.bind_mount(
            &read_only,
            source_mount.mount_id,
            "ds",
            MountOptionsBuilder::new()
                .access_mode(AccessMode::ReadOnly)
                .build(),
        )
        .await
        .unwrap();
        let err = fs
            .set_attr(&read_only, SetAttrOptsBuilder::new().mode(0o700).build())
            .await
            .unwrap_err();
        assert!(matches!(err.kind(), ErrorKind::ReadOnly), "{err}");
    });
}

/// Under an fs_mode source the namespace is what gets exported, so chmod/chown must not create
/// the directory a view points at: the request fails like `stat` of the view does, and no
/// directory reaches the UFS through the journal replay.
#[test]
fn chmod_does_not_create_an_fs_mode_view_root() {
    let testing = Testing::builder().workers(1).build().unwrap();
    let _cluster = testing.start_cluster().unwrap();
    let rt = Arc::new(AsyncRuntime::single());
    let fs = testing.get_unified_fs_with_rt(rt.clone()).unwrap();
    let ufs_base = testing.ufs_path.clone();

    rt.block_on(async move {
        let ufs_root = format!("{ufs_base}/bind-attrs-fs");
        std::fs::create_dir_all(&ufs_root).unwrap();

        let source = Path::from_str("/bind-attrs-fs").unwrap();
        let source_opts = MountOptionsBuilder::new()
            .write_type(WriteType::FsMode)
            .access_mode(AccessMode::ReadWrite)
            .build();
        fs.mount(
            &Path::from_str(format!("file://{ufs_root}")).unwrap(),
            &source,
            source_opts,
        )
        .await
        .unwrap();
        let source_mount = fs
            .fs_client()
            .get_mount_info(&source)
            .await
            .unwrap()
            .unwrap();

        let view = Path::from_str("/bind-attrs-fs-view").unwrap();
        let view_opts = MountOptionsBuilder::new()
            .access_mode(AccessMode::ReadWrite)
            .build();
        fs.bind_mount(&view, source_mount.mount_id, "ds", view_opts)
            .await
            .unwrap();
        assert!(fs.get_status(&view).await.is_err());

        let attrs = SetAttrOptsBuilder::new()
            .mode(0o750)
            .owner("120964")
            .build();
        let err = fs.fuse_set_attr(&view, attrs.clone()).await.unwrap_err();
        assert!(matches!(err.kind(), ErrorKind::FileNotFound), "{err}");
        let err = fs.set_attr(&view, attrs).await.unwrap_err();
        assert!(matches!(err.kind(), ErrorKind::FileNotFound), "{err}");
        let source_dir = Path::from_str("/bind-attrs-fs/ds").unwrap();
        assert!(fs.fs_client().file_status(&source_dir).await.is_err());

        // The replay onto the UFS is ordered: once a directory created afterwards has arrived
        // there, every earlier entry has been applied too.
        let marker = Path::from_str("/bind-attrs-fs/marker").unwrap();
        fs.mkdir(&marker, false).await.unwrap();
        let mut waiter = awaitility::at_most(Duration::from_secs(60));
        waiter.poll_interval(Duration::from_millis(100));
        waiter
            .until_async(|| async { std::path::Path::new(&format!("{ufs_root}/marker")).is_dir() })
            .await;
        waiter
            .result()
            .expect("timed out waiting for the fs_mode replay to reach the UFS");
        assert!(
            !std::path::Path::new(&format!("{ufs_root}/ds")).exists(),
            "a chmod must not create a directory in the UFS"
        );
    });
}
