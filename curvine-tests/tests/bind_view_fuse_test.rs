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

#![cfg(target_os = "linux")]
// The unified filesystem futures nest deeply; the test binary exceeds rustc's
// default query depth without this.
#![recursion_limit = "256"]

//! Two bind views of one cache-mode directory, seen through the FUSE request handlers. The
//! mount points share the directory's mode and owner, and each keeps a node and a path of its
//! own: the dcache routes a request by the path of the node it names, and the access mode of a
//! view is checked against that path.

use curvine_fs_api::{FileSystem, Path};
use curvine_fuse::fs::operator::{Lookup, MkDir, SetAttr};
use curvine_fuse::fs::{CurvineFileSystem as FuseFs, FileSystem as FuseOps};
use curvine_fuse::raw::fuse_abi::{fuse_entry_out, fuse_in_header, fuse_mkdir_in, fuse_setattr_in};
use curvine_fuse::{FuseError, FATTR_MODE, FUSE_ROOT_ID};
use curvine_model::{AccessMode, MountOptionsBuilder, SetAttrOptsBuilder, WriteType};
use curvine_runtime::runtime::{AsyncRuntime, RpcRuntime};
use curvine_tests::Testing;
use std::ffi::OsStr;
use std::sync::Arc;

const VIEW_RO: &str = "bind-fuse-ro";
const VIEW_RW: &str = "bind-fuse-rw";

fn header(ino: u64) -> fuse_in_header {
    fuse_in_header {
        nodeid: ino,
        ..Default::default()
    }
}

async fn lookup(fuse: &FuseFs, name: &str) -> fuse_entry_out {
    let header = header(FUSE_ROOT_ID);
    fuse.lookup(Lookup {
        header: &header,
        name: OsStr::new(name),
    })
    .await
    .unwrap()
}

async fn mkdir(fuse: &FuseFs, parent: u64, name: &str) -> Result<fuse_entry_out, FuseError> {
    let header = header(parent);
    let arg = fuse_mkdir_in {
        mode: 0o755,
        umask: 0,
    };
    fuse.mkdir(MkDir {
        header: &header,
        arg: &arg,
        name: OsStr::new(name),
    })
    .await
}

async fn chmod(fuse: &FuseFs, ino: u64, mode: u32) -> Result<u32, FuseError> {
    let header = header(ino);
    let arg = fuse_setattr_in {
        valid: FATTR_MODE,
        mode,
        ..Default::default()
    };
    let out = fuse
        .set_attr(SetAttr {
            header: &header,
            arg: &arg,
        })
        .await?;
    Ok(out.attr.mode & 0o7777)
}

/// `FuseError` displays as `errno <n>: <cause>`; EROFS is 30 on Linux.
fn is_read_only(err: &FuseError) -> bool {
    err.to_string().starts_with("errno 30:")
}

fn path_of(fuse: &FuseFs, ino: u64) -> String {
    fuse.state().get_path(ino).unwrap().path().to_string()
}

#[test]
fn views_of_one_directory_keep_their_own_fuse_nodes() {
    let testing = Testing::builder().workers(1).build().unwrap();
    let _cluster = testing.start_cluster().unwrap();
    let rt = Arc::new(AsyncRuntime::single());
    let fs = testing.get_unified_fs_with_rt(rt.clone()).unwrap();
    let ufs_base = testing.ufs_path.clone();

    let fuse_rt = rt.clone();
    rt.block_on(async move {
        let ufs_root = format!("{ufs_base}/bind-fuse");
        let ufs_dir = format!("{ufs_root}/ds");
        std::fs::create_dir_all(&ufs_dir).unwrap();

        let source = Path::from_str("/bind-fuse").unwrap();
        let source_opts = MountOptionsBuilder::new()
            .write_type(WriteType::CacheMode)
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

        let read_only = Path::from_str(format!("/{VIEW_RO}")).unwrap();
        let read_write = Path::from_str(format!("/{VIEW_RW}")).unwrap();
        for (view, mode) in [
            (&read_only, AccessMode::ReadOnly),
            (&read_write, AccessMode::ReadWrite),
        ] {
            let opts = MountOptionsBuilder::new().access_mode(mode).build();
            fs.bind_mount(view, source_mount.mount_id, "ds", opts)
                .await
                .unwrap();
        }

        // chown/chmod of the writable mount point records the shared directory in the master:
        // from here on both mount points resolve to one inode there.
        let attrs = SetAttrOptsBuilder::new()
            .mode(0o750)
            .owner("120964")
            .build();
        fs.set_attr(&read_write, attrs).await.unwrap();
        let client = fs.fs_client();
        assert_eq!(
            client.file_status(&read_only).await.unwrap().id,
            client.file_status(&read_write).await.unwrap().id
        );

        // The dcache keeps the path of the name it saw last for a node, so the order of the
        // lookups decides which view a shared node would follow. Neither order may share one.
        for (round, order) in [[VIEW_RO, VIEW_RW], [VIEW_RW, VIEW_RO]].iter().enumerate() {
            // A daemon of its own, so the dcache starts empty.
            let conf = testing.get_active_cluster_conf().unwrap();
            let fuse = FuseFs::new(conf, fuse_rt.clone()).unwrap();
            for name in order {
                lookup(&fuse, name).await;
            }
            // The kernel repeats the LOOKUP of a name before a path-based request under it.
            let ro = lookup(&fuse, VIEW_RO).await;
            let rw = lookup(&fuse, VIEW_RW).await;

            assert_ne!(ro.nodeid, rw.nodeid, "lookup order {order:?}");
            assert_eq!(path_of(&fuse, ro.nodeid), read_only.path());
            assert_eq!(path_of(&fuse, rw.nodeid), read_write.path());

            // Both names report the mode and owner of the shared directory.
            for entry in [&ro, &rw] {
                assert_eq!(entry.attr.mode & 0o7777, 0o750);
                assert_eq!(entry.attr.uid, 120964);
            }

            // A write through the read-only mount point is refused and creates nothing.
            let refused = format!("made-ro-{round}");
            let err = mkdir(&fuse, ro.nodeid, &refused).await.unwrap_err();
            assert!(is_read_only(&err), "lookup order {order:?}: {err}");
            assert!(!std::path::Path::new(&format!("{ufs_dir}/{refused}")).exists());
            let err = chmod(&fuse, ro.nodeid, 0o700).await.unwrap_err();
            assert!(is_read_only(&err), "lookup order {order:?}: {err}");

            // The same requests through the writable mount point take effect.
            let created = format!("made-rw-{round}");
            mkdir(&fuse, rw.nodeid, &created).await.unwrap();
            assert!(std::path::Path::new(&format!("{ufs_dir}/{created}")).is_dir());
            assert_eq!(chmod(&fuse, rw.nodeid, 0o750).await.unwrap(), 0o750);
        }
    });
}
