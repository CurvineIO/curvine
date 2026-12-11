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

use bytes::Bytes;
use curvine_client::unified::UnifiedFileSystem;
use curvine_config::ClusterConf;
use curvine_fs_api::{FileSystem as ApiFileSystem, Reader};
use curvine_fuse::fs::operator::{Create, GetAttr, Lookup, MkDir, Open, Rename, Rename2, Unlink};
use curvine_fuse::fs::{CurvineFileSystem, FileSystem as FuseFileSystem};
use curvine_fuse::raw::fuse_abi::{
    fuse_attr_out, fuse_create_in, fuse_create_out, fuse_entry_out, fuse_getattr_in,
    fuse_in_header, fuse_mkdir_in, fuse_open_in, fuse_rename2_in, fuse_rename_in,
};
use curvine_fuse::{FuseResult, FUSE_ROOT_ID};
use curvine_model::OpenFlags;
use curvine_runtime::common::DurationUnit;
use curvine_runtime::runtime::{RpcRuntime, Runtime};
use curvine_sys as sys;
use curvine_tests::Testing;
use std::ffi::OsStr;
use std::sync::{Arc, OnceLock};
use std::time::Duration;

const RENAME_NOREPLACE: u32 = 1;

fn hdr(nodeid: u64) -> fuse_in_header {
    fuse_in_header {
        len: 0,
        opcode: 0,
        unique: 1,
        nodeid,
        uid: sys::get_uid(),
        gid: sys::get_gid(),
        pid: std::process::id(),
        padding: 0,
    }
}

struct MountClient {
    fuse: CurvineFileSystem,
    ufs: UnifiedFileSystem,
}

impl MountClient {
    fn new(mut conf: ClusterConf, rt: Arc<Runtime>, strict: bool) -> Self {
        conf.client.short_circuit = false;
        conf.client.replicas = 1;
        conf.client.follower_reads_enabled = false;
        if strict {
            conf.fuse.entry_timeout = DurationUnit::new(0);
            conf.fuse.negative_timeout = DurationUnit::new(0);
            conf.fuse.attr_timeout = DurationUnit::new(0);
            conf.fuse.enable_meta_cache = Some(false);
            conf.fuse.cache_readdir = false;
        }
        conf.fuse.init().unwrap();

        let fuse = CurvineFileSystem::new(conf.clone(), rt.clone()).unwrap();
        let ufs = UnifiedFileSystem::with_rt(conf, rt).unwrap();
        Self { fuse, ufs }
    }

    async fn mkdir(&self, parent: u64, name: &str) -> FuseResult<fuse_entry_out> {
        let header = hdr(parent);
        let arg = fuse_mkdir_in {
            mode: 0o755,
            umask: 0,
        };
        self.fuse
            .mkdir(MkDir {
                header: &header,
                arg: &arg,
                name: OsStr::new(name),
            })
            .await
    }

    async fn lookup(&self, parent: u64, name: &str) -> FuseResult<fuse_entry_out> {
        let header = hdr(parent);
        self.fuse
            .lookup(Lookup {
                header: &header,
                name: OsStr::new(name),
            })
            .await
    }

    async fn get_attr(&self, ino: u64) -> FuseResult<fuse_attr_out> {
        let header = hdr(ino);
        let arg = fuse_getattr_in::default();
        self.fuse
            .get_attr(GetAttr {
                header: &header,
                arg: &arg,
            })
            .await
    }

    async fn create_empty_or_write(
        &self,
        parent: u64,
        name: &str,
        data: &[u8],
    ) -> FuseResult<fuse_create_out> {
        let header = hdr(parent);
        let arg = fuse_create_in {
            flags: (OpenFlags::CREAT | OpenFlags::RDWR).bits(),
            mode: 0o100644,
            umask: 0,
            padding: 0,
        };
        let created = self
            .fuse
            .create(Create {
                header: &header,
                arg: &arg,
                name: OsStr::new(name),
            })
            .await?;
        let ino = created.0.nodeid;
        let fh = created.1.fh;
        if !data.is_empty() {
            let writer = self
                .fuse
                .state()
                .find_writer(ino)
                .await
                .expect("writer for created handle");
            writer.write(0, Bytes::copy_from_slice(data), None).await?;
        }
        let (_, close_res) = self.fuse.state().release_handle(ino, fh).await?;
        close_res?;
        Ok(created)
    }

    async fn open_and_read(&self, ino: u64) -> FuseResult<Vec<u8>> {
        let header = hdr(ino);
        let arg = fuse_open_in {
            flags: OpenFlags::RDONLY.bits(),
            unused: 0,
        };
        let opened = self
            .fuse
            .open(Open {
                header: &header,
                arg: &arg,
            })
            .await?;
        let path = self.fuse.state().get_path(ino)?;
        let mut reader = self.ufs.open(&path).await?;
        let mut out = Vec::new();
        let mut buf = [0u8; 4096];
        loop {
            let n = reader.read(&mut buf).await?;
            if n == 0 {
                break;
            }
            out.extend_from_slice(&buf[..n]);
        }
        reader.complete().await?;
        let (_, close_res) = self.fuse.state().release_handle(ino, opened.fh).await?;
        close_res?;
        Ok(out)
    }

    async fn rename(
        &self,
        old_dir: u64,
        old_name: &str,
        new_dir: u64,
        new_name: &str,
    ) -> FuseResult<()> {
        let header = hdr(old_dir);
        let arg = fuse_rename_in { newdir: new_dir };
        self.fuse
            .rename(Rename {
                header: &header,
                arg: &arg,
                old_name: OsStr::new(old_name),
                new_name: OsStr::new(new_name),
            })
            .await
    }

    async fn rename_noreplace(
        &self,
        old_dir: u64,
        old_name: &str,
        new_dir: u64,
        new_name: &str,
    ) -> FuseResult<()> {
        let header = hdr(old_dir);
        let arg = fuse_rename2_in {
            newdir: new_dir,
            flags: RENAME_NOREPLACE,
            padding: 0,
        };
        self.fuse
            .rename2(Rename2 {
                header: &header,
                arg: &arg,
                old_name: OsStr::new(old_name),
                new_name: OsStr::new(new_name),
            })
            .await
    }

    async fn unlink(&self, parent: u64, name: &str) -> FuseResult<()> {
        let header = hdr(parent);
        self.fuse
            .unlink(Unlink {
                header: &header,
                name: OsStr::new(name),
            })
            .await
    }
}

fn setup_pair(strict: bool) -> (Arc<Runtime>, MountClient, MountClient) {
    setup_pair_with(strict, |_| {})
}

/// Like `setup_pair`, but `configure` adjusts the shared client config first, so a
/// test can pin its own cache windows instead of racing the defaults.
fn setup_pair_with(
    strict: bool,
    configure: impl FnOnce(&mut ClusterConf),
) -> (Arc<Runtime>, MountClient, MountClient) {
    // Keep the cluster handle and initial ClusterConf alive for the whole test binary:
    // cloning Testing and dropping per-test clones unlinks active_cluster_conf_path.
    static CLUSTER: OnceLock<(Testing, ClusterConf)> = OnceLock::new();
    let (_, base) = CLUSTER.get_or_init(|| {
        let testing = Testing::builder().workers(1).build().unwrap();
        testing.start_cluster().unwrap();
        let conf = testing.get_active_cluster_conf().unwrap();
        (testing, conf)
    });
    let mut conf = base.clone();
    configure(&mut conf);
    let rt = Arc::new(conf.client_rpc_conf().create_runtime());
    let m1 = MountClient::new(conf.clone(), rt.clone(), strict);
    let m2 = MountClient::new(conf.clone(), rt.clone(), strict);
    (rt, m1, m2)
}

#[test]
fn default_cache_config_exposes_bounded_staleness() {
    // The defaults are what this test documents, so assert them from the config
    // itself. The runtime half below then pins an explicit window: against the 1s
    // default, any stall between the cache-filling lookup and the positive
    // assertion would expire the entry and fail a correct implementation.
    let defaults = ClusterConf::default();
    assert_eq!(defaults.fuse.entry_timeout.as_millis(), 1000);
    assert_eq!(defaults.fuse.negative_timeout.as_millis(), 0);
    assert_eq!(defaults.fuse.attr_timeout.as_millis(), 1000);
    assert_eq!(
        defaults.fuse.effective_meta_cache_ttl(),
        Duration::from_millis(1000)
    );

    let window = Duration::from_secs(2);
    let window_ms = DurationUnit::duration_to_ms(window);
    let (rt, m1, m2) = setup_pair_with(false, |conf| {
        conf.fuse.attr_timeout = DurationUnit::new(window_ms);
        conf.fuse.meta_cache_timeout = Some(DurationUnit::new(window_ms));
    });

    rt.block_on(async {
        let root = m1
            .mkdir(FUSE_ROOT_ID, "cross_mount_default")
            .await
            .unwrap()
            .nodeid;
        let m1_a = m1.mkdir(root, "A").await.unwrap().nodeid;
        let m1_b = m1.mkdir(root, "B").await.unwrap().nodeid;
        m1.create_empty_or_write(m1_a, "f", b"bounded\n")
            .await
            .unwrap();

        let m2_root = m2
            .lookup(FUSE_ROOT_ID, "cross_mount_default")
            .await
            .unwrap()
            .nodeid;
        let m2_a = m2.lookup(m2_root, "A").await.unwrap().nodeid;
        // Mount 2 caches A/f positively inside the pinned metadata cache window.
        m2.lookup(m2_a, "f").await.unwrap();

        // Mount 1 renames A/f -> B/f.
        m1.rename(m1_a, "f", m1_b, "f").await.unwrap();

        // Within the cache window, Mount 2 still sees A/f from its local metadata cache.
        assert!(
            m2.lookup(m2_a, "f").await.is_ok(),
            "cached metadata window keeps A/f cached immediately after remote rename"
        );

        // Once the cache TTL expires, Mount 2 falls through to master and observes ENOENT.
        tokio::time::sleep(window + Duration::from_millis(200)).await;
        let err = m2.lookup(m2_a, "f").await.unwrap_err();
        assert!(err.is_enoent(), "expected ENOENT, got {err}");
    });
}

#[test]
fn strict_config_cross_mount_rename_sequence() {
    let (rt, m1, m2) = setup_pair(true);

    rt.block_on(async {
        let root1 = m1
            .mkdir(FUSE_ROOT_ID, "cross_mount_strict")
            .await
            .unwrap()
            .nodeid;
        let m1_a = m1.mkdir(root1, "A").await.unwrap().nodeid;
        let m1_b = m1.mkdir(root1, "B").await.unwrap().nodeid;
        let payload = b"cross-mount rename\n";
        let created = m1.create_empty_or_write(m1_a, "f", payload).await.unwrap();
        let m1_f = created.0.nodeid;

        // 1. Mount 1 renames A/f -> B/f (now m1 caches B/f -> m1_f).
        m1.rename(m1_a, "f", m1_b, "f").await.unwrap();

        // 2. Mount 2 lookups B/f and verifies attrs + contents, then renames B/f -> A/f.
        let root2 = m2
            .lookup(FUSE_ROOT_ID, "cross_mount_strict")
            .await
            .unwrap()
            .nodeid;
        let m2_a = m2.lookup(root2, "A").await.unwrap().nodeid;
        let m2_b = m2.lookup(root2, "B").await.unwrap().nodeid;
        let m2_f = m2.lookup(m2_b, "f").await.unwrap().nodeid;
        assert_eq!(m2.open_and_read(m2_f).await.unwrap(), payload);

        m2.rename(m2_b, "f", m2_a, "f").await.unwrap();
        assert_eq!(
            m2.get_attr(m2_f).await.unwrap().attr.size,
            payload.len() as u64
        );
        assert_eq!(m2.open_and_read(m2_f).await.unwrap(), payload);
        assert!(m2.lookup(m2_b, "f").await.unwrap_err().is_enoent());

        // 3. Mount 1 lookups A/f (moving cached m1_f from stale B/f to A/f), checks
        //    contents, and executes RENAME_NOREPLACE A/f -> B/f without an intervening
        //    lookup of the old B/f name that could clear the stale entry.
        let looked_up = m1.lookup(m1_a, "f").await.unwrap();
        assert_eq!(looked_up.nodeid, m1_f);
        assert_eq!(m1.open_and_read(m1_f).await.unwrap(), payload);

        m1.rename_noreplace(m1_a, "f", m1_b, "f").await.unwrap();

        // 4. Both Mount 1 and Mount 2 must observe B/f intact and A/f gone.
        let attr1 = m1.get_attr(m1_f).await.unwrap().attr;
        assert_eq!(attr1.size, payload.len() as u64);
        assert_eq!(m1.open_and_read(m1_f).await.unwrap(), payload);
        assert!(m1.lookup(m1_a, "f").await.unwrap_err().is_enoent());
        assert_eq!(m1.lookup(m1_b, "f").await.unwrap().nodeid, m1_f);

        let m2_f_after = m2.lookup(m2_b, "f").await.unwrap().nodeid;
        assert_eq!(m2.open_and_read(m2_f_after).await.unwrap(), payload);
        assert!(m2.lookup(m2_a, "f").await.unwrap_err().is_enoent());
    });
}

#[test]
fn strict_config_cross_mount_dir_rename_and_open() {
    let (rt, m1, m2) = setup_pair(true);

    rt.block_on(async {
        let root1 = m1
            .mkdir(FUSE_ROOT_ID, "cross_mount_dir")
            .await
            .unwrap()
            .nodeid;
        let m1_a = m1.mkdir(root1, "A").await.unwrap().nodeid;
        let m1_b = m1.mkdir(root1, "B").await.unwrap().nodeid;
        let m1_sub = m1.mkdir(m1_a, "sub").await.unwrap().nodeid;
        let payload = b"nested-child\n";
        let m1_child = m1
            .create_empty_or_write(m1_sub, "child", payload)
            .await
            .unwrap()
            .0
            .nodeid;

        m1.rename(m1_a, "sub", m1_b, "sub").await.unwrap();

        let root2 = m2
            .lookup(FUSE_ROOT_ID, "cross_mount_dir")
            .await
            .unwrap()
            .nodeid;
        let m2_a = m2.lookup(root2, "A").await.unwrap().nodeid;
        let m2_b = m2.lookup(root2, "B").await.unwrap().nodeid;
        let m2_sub = m2.lookup(m2_b, "sub").await.unwrap().nodeid;
        let m2_child = m2.lookup(m2_sub, "child").await.unwrap().nodeid;
        assert_eq!(m2.open_and_read(m2_child).await.unwrap(), payload);

        m2.rename(m2_b, "sub", m2_a, "sub").await.unwrap();

        assert_eq!(m1.lookup(m1_a, "sub").await.unwrap().nodeid, m1_sub);
        assert_eq!(m1.open_and_read(m1_child).await.unwrap(), payload);
        assert!(m1.lookup(m1_b, "sub").await.unwrap_err().is_enoent());

        m1.rename_noreplace(m1_a, "sub", m1_b, "sub").await.unwrap();
        assert_eq!(m1.get_attr(m1_sub).await.unwrap().attr.ino, m1_sub);
        assert_eq!(m1.open_and_read(m1_child).await.unwrap(), payload);
        assert!(m1.lookup(m1_a, "sub").await.unwrap_err().is_enoent());
    });
}

#[test]
fn strict_config_cross_mount_replace_and_recreate() {
    let (rt, m1, m2) = setup_pair(true);

    rt.block_on(async {
        let root1 = m1
            .mkdir(FUSE_ROOT_ID, "cross_mount_replace")
            .await
            .unwrap()
            .nodeid;
        let m1_dir = m1.mkdir(root1, "D").await.unwrap().nodeid;
        let old_target = m1
            .create_empty_or_write(m1_dir, "target", b"v1")
            .await
            .unwrap()
            .0
            .nodeid;
        m1.create_empty_or_write(m1_dir, "recreate", b"v1")
            .await
            .unwrap();

        let root2 = m2
            .lookup(FUSE_ROOT_ID, "cross_mount_replace")
            .await
            .unwrap()
            .nodeid;
        let m2_dir = m2.lookup(root2, "D").await.unwrap().nodeid;

        // Replace D/target via unlink + new file (distinct master inode id).
        m2.unlink(m2_dir, "target").await.unwrap();
        m2.create_empty_or_write(m2_dir, "target", b"version-2")
            .await
            .unwrap();

        // Mount 1's lookup must pick up the new backend inode & data instead of reusing the stale dentry.
        let new_target = m1.lookup(m1_dir, "target").await.unwrap().nodeid;
        assert_ne!(
            new_target, old_target,
            "external replacement must not reuse the old FUSE nodeid"
        );
        assert_eq!(m1.open_and_read(new_target).await.unwrap(), b"version-2");

        // Unlink D/recreate on Mount 2, lookup ENOENT on Mount 1, then create on Mount 1.
        // Without stale dentry cleanup + master_id mismatch eviction, create fails with EIO.
        m2.unlink(m2_dir, "recreate").await.unwrap();
        assert!(m1.lookup(m1_dir, "recreate").await.unwrap_err().is_enoent());
        let recreated = m1
            .create_empty_or_write(m1_dir, "recreate", b"recreated-by-m1")
            .await
            .unwrap();
        assert_eq!(
            m1.open_and_read(recreated.0.nodeid).await.unwrap(),
            b"recreated-by-m1"
        );
    });
}
