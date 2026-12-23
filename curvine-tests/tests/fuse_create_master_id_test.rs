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
use curvine_fuse::fs::operator::Lookup;
use curvine_fuse::fs::{CurvineFileSystem as FuseFs, FileSystem as FuseOps};
use curvine_fuse::raw::fuse_abi::fuse_in_header;
use curvine_fuse::{FuseUtils, FUSE_ROOT_ID};
use curvine_model::{FileStatus, OpenFlags};
use curvine_runtime::runtime::{AsyncRuntime, RpcRuntime};
use curvine_tests::Testing;
use std::ffi::OsStr;
use std::sync::Arc;

const SYNTHETIC_INO_START: u64 = (i64::MAX / 2) as u64;

/// Covers both `fs_create` branches (read-only and writer) when creating
/// through an uncached hard-link name whose backend file id is already held by
/// another cached dentry (#2737).
///
/// In that shape `next_ino` allocates a synthetic FUSE ino and re-stamps the
/// handle status before dcache materialization; `fs_create` must still record
/// the true backend `master_id` so restore identity verification works.
#[test]
fn fs_create_records_true_master_id_on_synthetic_ino_for_both_branches() {
    let testing = Testing::default();
    let conf = testing.get_active_cluster_conf().unwrap();
    let rt = Arc::new(AsyncRuntime::single());
    let fs = UnifiedFileSystem::with_rt(conf.clone(), rt.clone()).unwrap();
    let fuse = FuseFs::new(conf, rt.clone()).unwrap();

    rt.block_on(async {
        // Direct regression guard: materializing a dentry from a synthetic-ino
        // handle snapshot must never poison `master_id` (#2737).
        let synth_probe = FileStatus::with_name(
            (SYNTHETIC_INO_START + 1) as i64,
            "synth_guard_probe".to_string(),
            false,
        );
        let probe_attr = fuse
            .state()
            .lookup_status(FUSE_ROOT_ID, "synth_guard_probe", &synth_probe)
            .unwrap();
        assert_eq!(
            fuse.state().master_id(probe_attr.ino),
            None,
            "lookup_status with synthetic FUSE ino must leave master_id unset"
        );

        let cases: [(&str, &str, u32); 2] = [
            (
                "rd_l1",
                "rd_l2",
                (OpenFlags::RDONLY | OpenFlags::CREAT).bits(),
            ),
            (
                "wr_l1",
                "wr_l2",
                (OpenFlags::WRONLY | OpenFlags::CREAT).bits(),
            ),
        ];

        for (first_name, second_name, flags) in cases {
            let p1 = Path::from_str(format!("/{first_name}")).unwrap();
            let p2 = Path::from_str(format!("/{second_name}")).unwrap();

            let mut writer = fs.create(&p1, true).await.unwrap();
            writer.write(b"payload").await.unwrap();
            writer.complete().await.unwrap();
            fs.link(&p1, &p2).await.unwrap();

            let backend_status = fs.get_status(&p1).await.unwrap();
            let real_master_id = backend_status.id;
            assert!(
                real_master_id > 0 && (real_master_id as u64) < SYNTHETIC_INO_START,
                "expected real master id, got {real_master_id}"
            );

            // Cache the first name so FUSE ino == real_master_id is occupied.
            let header = fuse_in_header {
                nodeid: FUSE_ROOT_ID,
                ..Default::default()
            };
            let first_entry = fuse
                .lookup(Lookup {
                    header: &header,
                    name: OsStr::new(first_name),
                })
                .await
                .unwrap();
            assert_eq!(first_entry.nodeid, real_master_id as u64);

            // Exercise the real `NodeState::fs_create` on the uncached second
            // name, forcing synthetic ino allocation.
            let opts = FuseUtils::open_opts(&fs);
            let handle = fuse
                .state()
                .fs_create(FUSE_ROOT_ID, second_name, flags, opts)
                .await
                .unwrap();
            let child_ino = handle.ino();
            assert!(
                child_ino >= SYNTHETIC_INO_START,
                "expected synthetic ino for {second_name}, got {child_ino}"
            );
            assert_eq!(
                fuse.state().master_id(child_ino),
                Some(real_master_id),
                "fs_create (flags={flags:#x}) must record the true backend master_id"
            );

            let mut snapshot =
                FileStatus::with_name(real_master_id, second_name.to_string(), false);
            snapshot.path = p2.path().to_string();
            let mut reopened_same = snapshot.clone();
            reopened_same.id = real_master_id;
            fuse.state()
                .verify_restore_file_identity(child_ino, &p2, &snapshot, &reopened_same)
                .expect("true master_id must verify against the same backend file");

            let mut reopened_other = snapshot.clone();
            reopened_other.id = real_master_id + 999;
            assert!(
                fuse.state()
                    .verify_restore_file_identity(child_ino, &p2, &snapshot, &reopened_other)
                    .is_err(),
                "recorded master_id must reject a mismatched backend file"
            );

            let _ = handle.complete(None).await;
            let _ = fuse.state().remove_handle(child_ino, handle.fh());
        }
    });
}
