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

//! Issue #433: CreateFile/OpenFile return block 0, so a small file skips
//! the AddBlock RPC. These tests drive the real client writer against a
//! mini cluster.

use curvine_client::file::CurvineFileSystem;
use curvine_core_error::CommonResult;
use curvine_fs_api::{Path, Reader, Writer};
use curvine_model::OpenFlags;
use curvine_runtime::runtime::RpcRuntime;
use curvine_server::master::fs::MasterFilesystem;
use curvine_tests::Testing;
use std::sync::Arc;

const BLOCK_SIZE: i64 = 64 * 1024;

fn master_block_ids(master: &MasterFilesystem, path: &str) -> CommonResult<Vec<i64>> {
    Ok(master
        .get_block_locations(path)?
        .block_locs
        .iter()
        .map(|v| v.block.id)
        .collect())
}

async fn read_all(fs: &CurvineFileSystem, path: &Path) -> CommonResult<Vec<u8>> {
    let mut reader = fs.open(path).await?;
    let mut buf = vec![0u8; reader.len() as usize];
    reader.read_full(&mut buf).await?;
    reader.complete().await?;
    Ok(buf)
}

#[test]
fn small_files_use_the_block_returned_by_create() -> CommonResult<()> {
    let testing = Testing::builder().default().build()?;
    let cluster = testing.start_cluster()?;
    let mut conf = testing.get_active_cluster_conf()?;
    conf.client.short_circuit = false;
    conf.client.block_size = BLOCK_SIZE;
    conf.client.alloc_first_block_on_create = true;
    let rt = Arc::new(conf.client_rpc_conf().create_runtime());
    let fs = testing.get_fs(Some(rt.clone()), Some(conf))?;
    let master = cluster.get_active_master_fs();

    rt.block_on(async move {
        // The master holds block 0 as soon as CreateFile returns.
        let path = Path::from_str("/first_block/small.data")?;
        let mut writer = fs.create(&path, true).await?;
        let ids = master_block_ids(&master, path.path())?;
        assert_eq!(ids.len(), 1, "create should pre-allocate block 0");
        writer.write(b"hello first block").await?;
        writer.complete().await?;
        assert_eq!(master_block_ids(&master, path.path())?, ids);
        assert_eq!(read_all(&fs, &path).await?, b"hello first block");

        // Empty file: block 0 is released at close and the file stays readable.
        let path = Path::from_str("/first_block/empty.data")?;
        let mut writer = fs.create(&path, true).await?;
        writer.complete().await?;
        assert!(master_block_ids(&master, path.path())?.is_empty());
        assert!(read_all(&fs, &path).await?.is_empty());

        // Cancel without writing: no block is left behind.
        let path = Path::from_str("/first_block/cancel.data")?;
        let mut writer = fs.create(&path, true).await?;
        writer.cancel().await?;
        assert!(master_block_ids(&master, path.path())?.is_empty());

        // Multi-block file: block 0 from create, the rest from AddBlock.
        let path = Path::from_str("/first_block/multi.data")?;
        let data: Vec<u8> = (0..(BLOCK_SIZE * 2 + 100))
            .map(|v| (v % 251) as u8)
            .collect();
        let mut writer = fs.create(&path, true).await?;
        let first = master_block_ids(&master, path.path())?;
        writer.write(&data).await?;
        writer.complete().await?;
        let ids = master_block_ids(&master, path.path())?;
        assert_eq!(ids.len(), 3);
        assert_eq!(ids[0], first[0]);
        assert_eq!(read_all(&fs, &path).await?, data);

        // O_TRUNC on a file with data gets a fresh block 0.
        let opts = fs.create_opts_builder().build();
        let flags = OpenFlags::new_write_only().set_truncate(true);
        let mut writer = fs.open_with_opts(&path, opts, flags).await?;
        assert_eq!(master_block_ids(&master, path.path())?.len(), 1);
        writer.write(b"truncated").await?;
        writer.complete().await?;
        assert_eq!(read_all(&fs, &path).await?, b"truncated");

        // Append to a file with data keeps the AddBlock path and the old blocks.
        let before = master_block_ids(&master, path.path())?;
        let mut writer = fs.append(&path).await?;
        assert_eq!(master_block_ids(&master, path.path())?, before);
        writer.write(b"+more").await?;
        writer.complete().await?;
        assert_eq!(read_all(&fs, &path).await?, b"truncated+more");

        // ftruncate right after create: the pending block is released first.
        let path = Path::from_str("/first_block/resize.data")?;
        let mut writer = fs.create(&path, true).await?;
        writer.seek(10).await?;
        writer.write(b"x").await?;
        writer.complete().await?;
        let mut expect = vec![0u8; 10];
        expect.push(b'x');
        assert_eq!(read_all(&fs, &path).await?, expect);

        // Two writers: A pre-allocates and closes empty, B writes block 0
        // through the AddBlock reuse path. A's close must keep B's block.
        let path = Path::from_str("/first_block/two_writers.data")?;
        let mut a = fs.create(&path, true).await?;
        let first = master_block_ids(&master, path.path())?;
        let opts = fs.create_opts_builder().build();
        let mut b = fs
            .open_with_opts(&path, opts, OpenFlags::new_write_only())
            .await?;
        b.write(b"from b").await?;
        a.complete().await?;
        b.complete().await?;
        assert_eq!(master_block_ids(&master, path.path())?, first);
        assert_eq!(read_all(&fs, &path).await?, b"from b");

        // A writer opened without pre-allocation leaves block 0 to AddBlock.
        let path = Path::from_str("/first_block/no_prealloc.data")?;
        let opts = fs.create_opts_builder().build();
        let flags = OpenFlags::new_write_only().set_create(true);
        let mut writer = fs.open_without_first_block(&path, opts, flags).await?;
        assert!(master_block_ids(&master, path.path())?.is_empty());
        writer.write(b"late block").await?;
        writer.complete().await?;
        assert_eq!(read_all(&fs, &path).await?, b"late block");
        Ok(())
    })
}

#[test]
fn disabled_flag_keeps_the_add_block_path() -> CommonResult<()> {
    let testing = Testing::builder().default().build()?;
    let cluster = testing.start_cluster()?;
    let mut conf = testing.get_active_cluster_conf()?;
    conf.client.short_circuit = false;
    conf.client.alloc_first_block_on_create = false;
    let rt = Arc::new(conf.client_rpc_conf().create_runtime());
    let fs = testing.get_fs(Some(rt.clone()), Some(conf))?;
    let master = cluster.get_active_master_fs();

    rt.block_on(async move {
        let path = Path::from_str("/first_block_off/small.data")?;
        let mut writer = fs.create(&path, true).await?;
        assert!(master_block_ids(&master, path.path())?.is_empty());
        writer.write(b"old path").await?;
        writer.complete().await?;
        assert_eq!(master_block_ids(&master, path.path())?.len(), 1);
        assert_eq!(read_all(&fs, &path).await?, b"old path");
        Ok(())
    })
}

/// A sparse extend that jumps past the pre-allocated block must leave no
/// unreadable hole behind: the resize has to release the untouched block
/// before the master allocates the new ones.
#[test]
fn sparse_extend_past_the_preallocated_block_reads_zeros() -> CommonResult<()> {
    let testing = Testing::builder().default().build()?;
    let cluster = testing.start_cluster()?;
    let mut conf = testing.get_active_cluster_conf()?;
    conf.client.short_circuit = false;
    conf.client.block_size = BLOCK_SIZE;
    conf.client.alloc_first_block_on_create = true;
    let rt = Arc::new(conf.client_rpc_conf().create_runtime());
    let fs = testing.get_fs(Some(rt.clone()), Some(conf))?;
    let master = cluster.get_active_master_fs();

    rt.block_on(async move {
        let path = Path::from_str("/first_block/sparse.data")?;
        let mut writer = fs.create(&path, true).await?;
        let pre_allocated = master_block_ids(&master, path.path())?;
        assert_eq!(pre_allocated.len(), 1, "create should pre-allocate block 0");

        writer.seek(BLOCK_SIZE * 2).await?;
        writer.write(b"z").await?;

        // The resize itself carries the release only when the master
        // advertises it; otherwise the writer keeps the separate flush.
        assert!(
            fs.master_handshake()
                .capabilities()
                .iter()
                .any(|cap| cap == curvine_model::CAP_RESIZE_RELEASE_BLOCK),
            "the master must advertise the resize release"
        );
        writer.complete().await?;

        // The resize released the untouched block instead of extending it into
        // a hole that no worker ever wrote.
        assert!(
            !master_block_ids(&master, path.path())?.contains(&pre_allocated[0]),
            "the unwritten pre-allocated block must be released by the resize"
        );

        let mut expect = vec![0u8; (BLOCK_SIZE * 2) as usize];
        expect.push(b'z');
        assert_eq!(read_all(&fs, &path).await?, expect);
        Ok(())
    })
}

/// A resize must not release a block another writer already uses: only the
/// create-time owner keeps that right, and a reopen hands it away.
#[test]
fn resize_keeps_a_preallocated_block_another_writer_uses() -> CommonResult<()> {
    let testing = Testing::builder().default().build()?;
    let cluster = testing.start_cluster()?;
    let mut conf = testing.get_active_cluster_conf()?;
    conf.client.short_circuit = false;
    conf.client.block_size = BLOCK_SIZE;
    conf.client.alloc_first_block_on_create = true;
    let rt = Arc::new(conf.client_rpc_conf().create_runtime());
    let fs = testing.get_fs(Some(rt.clone()), Some(conf))?;
    let master = cluster.get_active_master_fs();

    rt.block_on(async move {
        let path = Path::from_str("/first_block/resize_two_writers.data")?;
        let mut owner = fs.create(&path, true).await?;
        let pre_allocated = master_block_ids(&master, path.path())?;
        assert_eq!(pre_allocated.len(), 1, "create should pre-allocate block 0");

        let opts = fs.create_opts_builder().build();
        let mut user = fs
            .open_with_opts(&path, opts, OpenFlags::new_write_only())
            .await?;
        user.write(b"from user").await?;
        user.complete().await?;

        // The owner never wrote its block and now extends past it: releasing
        // it would drop the block that already holds `user`'s data.
        owner.seek(BLOCK_SIZE * 2).await?;
        owner.write(b"!").await?;
        owner.complete().await?;

        assert!(
            master_block_ids(&master, path.path())?.contains(&pre_allocated[0]),
            "a block another writer committed must survive the resize"
        );

        let data = read_all(&fs, &path).await?;
        assert_eq!(&data[..9], b"from user");
        assert!(
            data[9..BLOCK_SIZE as usize].iter().all(|&b| b == 0),
            "the committed tail must read as zeros up to the block size"
        );
        assert_eq!(data[BLOCK_SIZE as usize * 2], b'!');
        Ok(())
    })
}
