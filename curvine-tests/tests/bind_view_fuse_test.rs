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

//! Two bind views of one directory, seen through the FUSE request handlers: by lookup and by
//! listing the parent first. The mount points share the directory's mode and owner, and each
//! keeps a node and a path of its own: the dcache routes a request by the path of the node it
//! names, and the access mode of a view is checked against that path.

use curvine_client::unified::UnifiedFileSystem;
use curvine_fs_api::{FileSystem, Path};
use curvine_fuse::fs::operator::{Lookup, MkDir, OpenDir, ReadDirPlus, SetAttr};
use curvine_fuse::fs::{CurvineFileSystem as FuseFs, FileSystem as FuseOps};
use curvine_fuse::raw::fuse_abi::{
    fuse_dirent, fuse_direntplus, fuse_entry_out, fuse_in_header, fuse_mkdir_in, fuse_open_in,
    fuse_read_in, fuse_setattr_in,
};
use curvine_fuse::{FuseError, FATTR_MODE, FUSE_ROOT_ID};
use curvine_model::{AccessMode, MountOptionsBuilder, SetAttrOptsBuilder, WriteType, UFS_INODE_ID};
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

/// A READDIRPLUS of the parent fills the dcache from the listing statuses, before any lookup.
async fn readdirplus(fuse: &FuseFs, ino: u64) -> Result<Vec<u8>, FuseError> {
    let header = header(ino);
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
    .map(|list| list.take().to_vec())
}

/// Decode the `(name, ino)` pairs of a READDIRPLUS reply: `fuse_direntplus` entries, each
/// followed by the name and padded to eight bytes. It is the same encoding the kernel parses.
fn listed_entries(buf: &[u8]) -> Vec<(String, u64)> {
    const PLUS: usize = std::mem::size_of::<fuse_direntplus>();
    const ENTRY: usize = std::mem::size_of::<fuse_entry_out>();
    const DIRENT: usize = std::mem::size_of::<fuse_dirent>();
    let mut entries = Vec::new();
    let mut off = 0;
    while off + PLUS <= buf.len() {
        let dirent = off + ENTRY;
        let ino = u64::from_ne_bytes(buf[dirent..dirent + 8].try_into().unwrap());
        let namelen =
            u32::from_ne_bytes(buf[dirent + 16..dirent + 20].try_into().unwrap()) as usize;
        let name_at = dirent + DIRENT;
        if name_at + namelen > buf.len() {
            break;
        }
        let name = String::from_utf8_lossy(&buf[name_at..name_at + namelen]).into_owned();
        entries.push((name, ino));
        off += (name_at + namelen - off).next_multiple_of(8);
    }
    entries
}

/// The inode number a listing gave `name`; panics when the listing omitted it.
fn listed_ino(entries: &[(String, u64)], name: &str) -> u64 {
    entries
        .iter()
        .find(|(entry, _)| entry == name)
        .map(|(_, ino)| *ino)
        .unwrap_or_else(|| panic!("{name} is missing from the listing: {entries:?}"))
}

/// Mount a source at `/{name}` and bind a read-only and a read-write view of its `ds`
/// subdirectory. Returns the view names and the local UFS directory behind them.
async fn two_views(
    fs: &UnifiedFileSystem,
    ufs_base: &str,
    name: &str,
    write_type: WriteType,
) -> (String, String, Path, Path, String) {
    let ufs_root = format!("{ufs_base}/{name}");
    std::fs::create_dir_all(&ufs_root).unwrap();

    let source = Path::from_str(format!("/{name}")).unwrap();
    let source_opts = MountOptionsBuilder::new()
        .write_type(write_type)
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
    // The mounted subdirectory: an entry of the UFS for a cache-mode source, of the namespace
    // for an fs_mode one.
    fs.mkdir(&Path::from_str(format!("/{name}/ds")).unwrap(), true)
        .await
        .unwrap();

    let ro_name = format!("{name}-ro");
    let rw_name = format!("{name}-rw");
    let ro = Path::from_str(format!("/{ro_name}")).unwrap();
    let rw = Path::from_str(format!("/{rw_name}")).unwrap();
    for (view, mode) in [(&ro, AccessMode::ReadOnly), (&rw, AccessMode::ReadWrite)] {
        fs.bind_mount(
            view,
            source_mount.mount_id,
            "ds",
            MountOptionsBuilder::new().access_mode(mode).build(),
        )
        .await
        .unwrap();
    }
    if matches!(write_type, WriteType::CacheMode) {
        // Nothing has recorded the source directory in the namespace yet. A chmod of the
        // writable view does, and from here both views resolve to one inode there.
        fs.set_attr(
            &rw,
            SetAttrOptsBuilder::new()
                .mode(0o750)
                .owner("120964")
                .build(),
        )
        .await
        .unwrap();
    }
    (ro_name, rw_name, ro, rw, format!("{ufs_root}/ds"))
}

/// `ls` of the parent of two cache-mode bind views must not merge them into one dcache node:
/// the listing gives each mount point its own entry, and a write through the read-only view is
/// still refused after the writable view was listed last.
#[test]
fn listing_the_parent_does_not_merge_two_cache_mode_views() {
    let testing = Testing::builder().workers(1).build().unwrap();
    let _cluster = testing.start_cluster().unwrap();
    let rt = Arc::new(AsyncRuntime::single());
    let fs = testing.get_unified_fs_with_rt(rt.clone()).unwrap();
    let ufs_base = testing.ufs_path.clone();

    let fuse_rt = rt.clone();
    rt.block_on(async move {
        let (ro_name, rw_name, ro_path, rw_path, ufs_dir) =
            two_views(&fs, &ufs_base, "bind-listing", WriteType::CacheMode).await;

        let conf = testing.get_active_cluster_conf().unwrap();
        let fuse = FuseFs::new(conf, fuse_rt).unwrap();
        let listed = listed_entries(&readdirplus(&fuse, FUSE_ROOT_ID).await.unwrap());
        let ro_listed = listed_ino(&listed, &ro_name);
        let rw_listed = listed_ino(&listed, &rw_name);
        assert_ne!(
            ro_listed, rw_listed,
            "a listing must not merge the two views"
        );

        // The lookups a path walk issues after the listing resolve the listed entries.
        let ro = lookup(&fuse, &ro_name).await;
        let rw = lookup(&fuse, &rw_name).await;
        assert_eq!(ro.nodeid, ro_listed);
        assert_eq!(rw.nodeid, rw_listed);
        assert_eq!(path_of(&fuse, ro.nodeid), ro_path.path());
        assert_eq!(path_of(&fuse, rw.nodeid), rw_path.path());

        // The writable view was looked up last; a write through the read-only entry is still
        // checked against the read-only path.
        let err = mkdir(&fuse, ro.nodeid, "made-ro").await.unwrap_err();
        assert!(is_read_only(&err), "{err}");
        assert!(!std::path::Path::new(&format!("{ufs_dir}/made-ro")).exists());
        let err = chmod(&fuse, ro.nodeid, 0o700).await.unwrap_err();
        assert!(is_read_only(&err), "{err}");

        mkdir(&fuse, rw.nodeid, "made-rw").await.unwrap();
        assert!(std::path::Path::new(&format!("{ufs_dir}/made-rw")).is_dir());
    });
}

/// The same for an fs_mode source, whose mount roots are master inodes: `ls` of the parent and
/// the lookups after it give each view root a node of its own, so a write through the read-only
/// view is refused.
#[test]
fn listing_the_parent_does_not_merge_two_fs_mode_views() {
    let testing = Testing::builder().workers(1).build().unwrap();
    let _cluster = testing.start_cluster().unwrap();
    let rt = Arc::new(AsyncRuntime::single());
    let fs = testing.get_unified_fs_with_rt(rt.clone()).unwrap();
    let ufs_base = testing.ufs_path.clone();

    let fuse_rt = rt.clone();
    rt.block_on(async move {
        let (ro_name, rw_name, ro_path, rw_path, _ufs_dir) =
            two_views(&fs, &ufs_base, "bind-listing-fs", WriteType::FsMode).await;

        let conf = testing.get_active_cluster_conf().unwrap();
        let fuse = FuseFs::new(conf, fuse_rt).unwrap();
        let listed = listed_entries(&readdirplus(&fuse, FUSE_ROOT_ID).await.unwrap());
        let ro_listed = listed_ino(&listed, &ro_name);
        let rw_listed = listed_ino(&listed, &rw_name);
        assert_ne!(
            ro_listed, rw_listed,
            "a listing must not merge the two views"
        );

        let ro = lookup(&fuse, &ro_name).await;
        let rw = lookup(&fuse, &rw_name).await;
        assert_eq!(ro.nodeid, ro_listed);
        assert_eq!(rw.nodeid, rw_listed);
        assert_eq!(path_of(&fuse, ro.nodeid), ro_path.path());
        assert_eq!(path_of(&fuse, rw.nodeid), rw_path.path());

        let err = mkdir(&fuse, ro.nodeid, "made-ro").await.unwrap_err();
        assert!(is_read_only(&err), "{err}");
        let err = chmod(&fuse, ro.nodeid, 0o700).await.unwrap_err();
        assert!(is_read_only(&err), "{err}");

        // The writable view writes to the fs_mode namespace.
        mkdir(&fuse, rw.nodeid, "made-rw").await.unwrap();
        let created = Path::from_str(format!("/{rw_name}/made-rw")).unwrap();
        assert!(fs.get_status(&created).await.unwrap().is_dir);
    });
}

/// `chmod` of an fs_mode view root, as FUSE sends it, reports the shared mode and owner without
/// the shared inode id: the same identity rule `getattr` follows, so a consumer keying by id
/// cannot merge the root with another view.
#[test]
fn fs_mode_view_root_setattr_keeps_no_shared_id() {
    let testing = Testing::builder().workers(1).build().unwrap();
    let _cluster = testing.start_cluster().unwrap();
    let rt = Arc::new(AsyncRuntime::single());
    let fs = testing.get_unified_fs_with_rt(rt.clone()).unwrap();
    let ufs_base = testing.ufs_path.clone();

    rt.block_on(async move {
        let (_, _, _, rw, _) =
            two_views(&fs, &ufs_base, "bind-setattr-fs", WriteType::FsMode).await;

        let attrs = SetAttrOptsBuilder::new()
            .mode(0o750)
            .owner("120964")
            .build();
        let status = fs
            .fuse_set_attr(&rw, attrs)
            .await
            .unwrap()
            .expect("an fs_mode mount root takes setattr");
        assert_eq!(status.id, UFS_INODE_ID);
        assert_eq!(status.mode & 0o7777, 0o750);
        assert_eq!(status.owner, "120964");

        // Both views report the same attributes, and neither reports the id.
        let got = fs.get_status(&rw).await.unwrap();
        assert_eq!(got.id, UFS_INODE_ID);
        assert_eq!(got.mode & 0o7777, 0o750);
        assert_eq!(got.owner, "120964");
    });
}
