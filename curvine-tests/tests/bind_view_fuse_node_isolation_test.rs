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

#![cfg(target_os = "linux")]
#![recursion_limit = "256"]

use curvine_client::unified::UnifiedFileSystem;
use curvine_fs_api::{FileSystem, Path, Writer};
use curvine_fuse::fs::operator::{Lookup, MkDir, OpenDir, ReadDirPlus, SetAttr};
use curvine_fuse::fs::{CurvineFileSystem as FuseFs, FileSystem as FuseOps};
use curvine_fuse::raw::fuse_abi::{
    fuse_in_header, fuse_mkdir_in, fuse_open_in, fuse_read_in, fuse_setattr_in,
};
use curvine_fuse::{FATTR_MODE, FUSE_ROOT_ID};
use curvine_model::{AccessMode, MountOptionsBuilder, WriteType};
use curvine_runtime::runtime::{AsyncRuntime, RpcRuntime};
use curvine_tests::Testing;
use std::ffi::OsStr;
use std::sync::Arc;

fn assert_erofs(err: &curvine_fuse::FuseError, ctx: &str) {
    let msg = err.to_string();
    assert!(
        msg.contains("errno 30"),
        "{ctx}: expected EROFS (errno 30), got {msg}"
    );
}

fn hdr(ino: u64) -> fuse_in_header {
    fuse_in_header {
        nodeid: ino,
        ..Default::default()
    }
}

async fn lookup(fuse: &FuseFs, parent: u64, name: &str) -> Result<u64, curvine_fuse::FuseError> {
    let header = hdr(parent);
    fuse.lookup(Lookup {
        header: &header,
        name: OsStr::new(name),
    })
    .await
    .map(|entry| entry.nodeid)
}

async fn mkdir(fuse: &FuseFs, parent: u64, name: &str) -> Result<u64, curvine_fuse::FuseError> {
    let header = hdr(parent);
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
    .map(|entry| entry.nodeid)
}

async fn chmod(fuse: &FuseFs, ino: u64, mode: u32) -> Result<u32, curvine_fuse::FuseError> {
    let header = hdr(ino);
    let arg = fuse_setattr_in {
        valid: FATTR_MODE,
        mode,
        ..Default::default()
    };
    fuse.set_attr(SetAttr {
        header: &header,
        arg: &arg,
    })
    .await
    .map(|out| out.attr.mode & 0o7777)
}

async fn readdirplus(fuse: &FuseFs, ino: u64) -> Result<(), curvine_fuse::FuseError> {
    let header = hdr(ino);
    let open = fuse_open_in::default();
    let handle = fuse
        .open_dir(OpenDir {
            header: &header,
            arg: &open,
        })
        .await?;
    let arg = fuse_read_in {
        fh: handle.fh,
        offset: 0,
        size: 64 * 1024,
        ..Default::default()
    };
    fuse.read_dir_plus(ReadDirPlus {
        header: &header,
        arg: &arg,
    })
    .await
    .map(|_| ())
}

fn path_of(fuse: &FuseFs, ino: u64) -> String {
    fuse.state()
        .get_path(ino)
        .map(|p| p.path().to_string())
        .unwrap_or_else(|e| format!("<{e}>"))
}

struct Views {
    label: &'static str,
    ro: &'static str,
    rw: &'static str,
    source_dir: String,
    ufs_dir: String,
}

async fn created(fs: &UnifiedFileSystem, v: &Views, name: &str) -> bool {
    let in_master = fs
        .fs_client()
        .file_status(&Path::from_str(format!("{}/{}", v.source_dir, name)).unwrap())
        .await
        .is_ok();
    in_master || std::path::Path::new(&format!("{}/{}", v.ufs_dir, name)).exists()
}

async fn verify_isolation(
    testing: &Testing,
    rt: Arc<AsyncRuntime>,
    fs: &UnifiedFileSystem,
    v: &Views,
) {
    let new_fuse = || FuseFs::new(testing.get_active_cluster_conf().unwrap(), rt.clone()).unwrap();

    // Scenario A: LOOKUP ro, then LOOKUP rw; write-class ops on ro must fail EROFS.
    let fuse = new_fuse();
    let ro = lookup(&fuse, FUSE_ROOT_ID, v.ro).await.unwrap();
    let rw = lookup(&fuse, FUSE_ROOT_ID, v.rw).await.unwrap();
    assert_ne!(
        ro, rw,
        "[{}] A: ro and rw roots must not share a FUSE node",
        v.label
    );
    assert_eq!(path_of(&fuse, ro), format!("/{}", v.ro));
    assert_eq!(path_of(&fuse, rw), format!("/{}", v.rw));

    let ro_again = lookup(&fuse, FUSE_ROOT_ID, v.ro).await.unwrap();
    assert_eq!(ro_again, ro);
    assert_eq!(path_of(&fuse, ro_again), format!("/{}", v.ro));

    let err = mkdir(&fuse, ro_again, "made-a")
        .await
        .expect_err("MKDIR through read-only bind view must fail");
    assert_erofs(&err, &format!("[{}] A mkdir", v.label));
    assert!(
        !created(fs, v, "made-a").await,
        "[{}] A: directory must not be created",
        v.label
    );

    let err = chmod(&fuse, ro_again, 0o700)
        .await
        .expect_err("SETATTR through read-only bind view must fail");
    assert_erofs(&err, &format!("[{}] A setattr", v.label));

    // Scenario B: LOOKUP rw, then LOOKUP ro; ro fails EROFS while rw succeeds.
    let fuse = new_fuse();
    let rw = lookup(&fuse, FUSE_ROOT_ID, v.rw).await.unwrap();
    let ro = lookup(&fuse, FUSE_ROOT_ID, v.ro).await.unwrap();
    assert_ne!(
        ro, rw,
        "[{}] B: ro and rw roots must not share a FUSE node",
        v.label
    );
    assert_eq!(path_of(&fuse, rw), format!("/{}", v.rw));
    assert_eq!(path_of(&fuse, ro), format!("/{}", v.ro));

    let err = mkdir(&fuse, ro, "made-b-ro")
        .await
        .expect_err("MKDIR through read-only bind view must fail");
    assert_erofs(&err, &format!("[{}] B mkdir", v.label));
    assert!(!created(fs, v, "made-b-ro").await);

    mkdir(&fuse, rw, "made-b-rw")
        .await
        .expect("MKDIR through writable bind view must succeed");
    assert!(created(fs, v, "made-b-rw").await);

    // Scenario C: READDIRPLUS on parent of both bind view roots.
    let fuse = new_fuse();
    readdirplus(&fuse, FUSE_ROOT_ID).await.unwrap();
    let ro = lookup(&fuse, FUSE_ROOT_ID, v.ro).await.unwrap();
    let rw = lookup(&fuse, FUSE_ROOT_ID, v.rw).await.unwrap();
    assert_ne!(
        ro, rw,
        "[{}] C: READDIRPLUS must not merge bind view roots",
        v.label
    );
    assert_eq!(path_of(&fuse, ro), format!("/{}", v.ro));
    assert_eq!(path_of(&fuse, rw), format!("/{}", v.rw));

    let err = mkdir(&fuse, ro, "made-c")
        .await
        .expect_err("MKDIR through read-only bind view after READDIRPLUS must fail");
    assert_erofs(&err, &format!("[{}] C mkdir", v.label));
    assert!(!created(fs, v, "made-c").await);

    // Scenario D: subdirectories and files below ro and rw views must stay distinct.
    let fuse = new_fuse();
    let ro = lookup(&fuse, FUSE_ROOT_ID, v.ro).await.unwrap();
    let rw = lookup(&fuse, FUSE_ROOT_ID, v.rw).await.unwrap();

    let ro_sub = lookup(&fuse, ro, "sub").await.unwrap();
    let rw_sub = lookup(&fuse, rw, "sub").await.unwrap();
    assert_ne!(
        ro_sub, rw_sub,
        "[{}] D: subdirectories across views must not share a node",
        v.label
    );
    assert_eq!(path_of(&fuse, ro_sub), format!("/{}/sub", v.ro));
    assert_eq!(path_of(&fuse, rw_sub), format!("/{}/sub", v.rw));
    let err = chmod(&fuse, ro_sub, 0o700)
        .await
        .expect_err("SETATTR on ro subdir must fail");
    assert_erofs(&err, &format!("[{}] D sub", v.label));

    let ro_f = lookup(&fuse, ro, "f").await.unwrap();
    let rw_f = lookup(&fuse, rw, "f").await.unwrap();
    assert_ne!(
        ro_f, rw_f,
        "[{}] D: files across views must not share a node",
        v.label
    );
    assert_eq!(path_of(&fuse, ro_f), format!("/{}/f", v.ro));
    assert_eq!(path_of(&fuse, rw_f), format!("/{}/f", v.rw));
    let err = chmod(&fuse, ro_f, 0o600)
        .await
        .expect_err("SETATTR on ro file must fail");
    assert_erofs(&err, &format!("[{}] D file", v.label));
}

/// Regression test for #2904: two bind views (read-only and read-write) of the
/// same source directory must receive distinct FUSE nodes for both roots and
/// descendants, under both `cache_mode` and `fs_mode`, via LOOKUP and READDIRPLUS.
#[test]
fn bind_views_with_different_access_modes_keep_distinct_fuse_nodes() {
    let testing = Testing::default();
    let conf = testing.get_active_cluster_conf().unwrap();
    let rt = Arc::new(AsyncRuntime::single());
    let fs = UnifiedFileSystem::with_rt(conf, rt.clone()).unwrap();

    rt.block_on(async {
        let tmp = tempfile::tempdir().unwrap();

        let setup = |name: &'static str, write_type: WriteType| {
            let root = tmp.path().join(name);
            let ds = root.join("ds");
            std::fs::create_dir_all(ds.join("sub")).unwrap();
            std::fs::write(ds.join("f"), b"hello").unwrap();
            (root, ds, write_type)
        };

        let (c_root, c_ds, _) = setup("cache", WriteType::CacheMode);
        let (f_root, f_ds, _) = setup("fs", WriteType::FsMode);

        // Mount cache_mode source and bind ro/rw views on sub-path `ds`.
        let c_src_path = Path::from_str("/src-cache").unwrap();
        let c_ufs_uri = Path::from_str(format!("file://{}", c_root.display())).unwrap();
        let c_opts = MountOptionsBuilder::new()
            .write_type(WriteType::CacheMode)
            .access_mode(AccessMode::ReadWrite)
            .build();
        fs.mount(&c_ufs_uri, &c_src_path, c_opts).await.unwrap();
        // Materialize /src-cache/ds in master so merge_mount_roots reports its id.
        fs.mkdir(&Path::from_str("/src-cache/ds/sub").unwrap(), true)
            .await
            .unwrap();
        let c_mnt = fs.get_mount_info(&c_src_path).await.unwrap().unwrap();
        fs.bind_mount(
            &Path::from_str("/exp-c-ro").unwrap(),
            c_mnt.mount_id,
            "ds",
            MountOptionsBuilder::new()
                .access_mode(AccessMode::ReadOnly)
                .build(),
        )
        .await
        .unwrap();
        fs.bind_mount(
            &Path::from_str("/exp-c-rw").unwrap(),
            c_mnt.mount_id,
            "ds",
            MountOptionsBuilder::new()
                .access_mode(AccessMode::ReadWrite)
                .build(),
        )
        .await
        .unwrap();

        // Mount fs_mode source and bind ro/rw views on sub-path `ds`.
        let f_src_path = Path::from_str("/src-fs").unwrap();
        let f_ufs_uri = Path::from_str(format!("file://{}", f_root.display())).unwrap();
        let f_opts = MountOptionsBuilder::new()
            .write_type(WriteType::FsMode)
            .access_mode(AccessMode::ReadWrite)
            .build();
        fs.mount(&f_ufs_uri, &f_src_path, f_opts).await.unwrap();
        fs.mkdir(&Path::from_str("/src-fs/ds/sub").unwrap(), true)
            .await
            .unwrap();
        let mut w = fs
            .create(&Path::from_str("/src-fs/ds/f").unwrap(), true)
            .await
            .unwrap();
        w.write(b"hello").await.unwrap();
        w.complete().await.unwrap();
        let f_mnt = fs.get_mount_info(&f_src_path).await.unwrap().unwrap();
        fs.bind_mount(
            &Path::from_str("/exp-f-ro").unwrap(),
            f_mnt.mount_id,
            "ds",
            MountOptionsBuilder::new()
                .access_mode(AccessMode::ReadOnly)
                .build(),
        )
        .await
        .unwrap();
        fs.bind_mount(
            &Path::from_str("/exp-f-rw").unwrap(),
            f_mnt.mount_id,
            "ds",
            MountOptionsBuilder::new()
                .access_mode(AccessMode::ReadWrite)
                .build(),
        )
        .await
        .unwrap();

        verify_isolation(
            &testing,
            rt.clone(),
            &fs,
            &Views {
                label: "cache_mode",
                ro: "exp-c-ro",
                rw: "exp-c-rw",
                source_dir: "/src-cache/ds".to_string(),
                ufs_dir: c_ds.display().to_string(),
            },
        )
        .await;

        verify_isolation(
            &testing,
            rt.clone(),
            &fs,
            &Views {
                label: "fs_mode",
                ro: "exp-f-ro",
                rw: "exp-f-rw",
                source_dir: "/src-fs/ds".to_string(),
                ufs_dir: f_ds.display().to_string(),
            },
        )
        .await;
    });
}
