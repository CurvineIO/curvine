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

//! Issue #2930 finding 5: a sparse extend must not pay a separate CompleteFile
//! only to release the block CreateFile pre-allocated.
//!
//! These tests drive the real `FsWriterBase::resize` against a mini cluster and
//! count the master requests the client issued (`Flush` / `Complete` share the
//! `CompleteFile` RPC), so the capable path and the legacy fallback are told
//! apart by what actually reached the master, not by final file state — both
//! paths end with the same block list.

use curvine_client::file::{CurvineFileSystem, FsContext, MasterContract, MasterHandshake};
use curvine_core_error::CommonResult;
use curvine_fs_api::{Path, Reader, Writer};
use curvine_model::FileAllocOpts;
use curvine_model::{CAP_RESIZE_RELEASE_BLOCK, MAX_FILE_BLOCKS};
use curvine_runtime::runtime::RpcRuntime;
use curvine_server::master::fs::MasterFilesystem;
use curvine_tests::Testing;
use std::sync::{Arc, Mutex, MutexGuard};

/// `FsContext::metadata_operation_count` is process-wide, so tests that assert
/// on request deltas must not overlap: another test's `Flush` / `Complete` calls
/// would otherwise land inside the measured window and fail the assertion while
/// the writer behaved correctly.
static RPC_COUNT_LOCK: Mutex<()> = Mutex::new(());

fn rpc_count_guard() -> MutexGuard<'static, ()> {
    // A panicking test must not wedge the others: the counter window it
    // protected is over either way.
    RPC_COUNT_LOCK.lock().unwrap_or_else(|e| e.into_inner())
}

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

/// Extends `path` past its pre-allocated block 0 and returns how many
/// `CompleteFile` requests the client issued: one for the explicit flush, and a
/// second whenever the resize also had to flush to release the untouched block.
async fn sparse_extend_flush_count(
    fs: &CurvineFileSystem,
    master: &MasterFilesystem,
    path: &Path,
) -> CommonResult<u64> {
    let mut writer = fs.create(path, true).await?;
    let pre_allocated = master_block_ids(master, path.path())?;
    assert_eq!(pre_allocated.len(), 1, "create should pre-allocate block 0");

    let flushes = FsContext::metadata_operation_count("Flush");
    let completes = FsContext::metadata_operation_count("Complete");

    writer.seek(BLOCK_SIZE * 2).await?;
    writer.write(b"z").await?;
    writer.flush().await?;

    let flush_delta = FsContext::metadata_operation_count("Flush") - flushes;
    let complete_delta = FsContext::metadata_operation_count("Complete") - completes;
    assert_eq!(
        complete_delta, 0,
        "a sparse extend must not send a full CompleteFile"
    );

    // Whichever path ran, the untouched pre-allocated block must be gone before
    // the resize extends the file, and the data must read back as zeros.
    assert!(
        !master_block_ids(master, path.path())?.contains(&pre_allocated[0]),
        "the unwritten pre-allocated block must be released"
    );

    writer.complete().await?;
    let mut expect = vec![0u8; (BLOCK_SIZE * 2) as usize];
    expect.push(b'z');
    assert_eq!(read_all(fs, path).await?, expect);
    Ok(flush_delta)
}

#[test]
fn sparse_extend_releases_the_first_block_on_the_resize() -> CommonResult<()> {
    let _counts = rpc_count_guard();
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
        // The handshake is lazy; run it now so the contract is cached before the
        // first write.
        fs.handshake().await?;
        assert!(
            fs.master_handshake()
                .capabilities()
                .iter()
                .any(|cap| cap == CAP_RESIZE_RELEASE_BLOCK),
            "the master must advertise the resize release"
        );

        // Capable leader: the release rides on the resize, so the only
        // CompleteFile is the explicit flush the caller asked for.
        let path = Path::from_str("/resize_release/capable.data")?;
        let flushes = sparse_extend_flush_count(&fs, &master, &path).await?;
        assert_eq!(
            flushes, 1,
            "the resize must not add a release flush of its own"
        );

        // Legacy leader (a master that predates the capability never confirms
        // it): the resize keeps its own flush to release the block, which every
        // master version understands. The contract is recorded against the
        // leader that answered, exactly as a real legacy handshake would be, so
        // the client treats the confirmed leader as lacking the capability
        // instead of re-asking on every resize.
        let context = fs.fs_client().context().clone();
        let leader = context.leader_id();
        context.set_master_contract(MasterContract::new(leader, MasterHandshake::legacy()));
        let path = Path::from_str("/resize_release/legacy.data")?;
        let flushes = sparse_extend_flush_count(&fs, &master, &path).await?;
        assert_eq!(
            flushes, 2,
            "without the capability the resize releases through its flush"
        );

        Ok(())
    })
}

/// A writer that takes the release of the pre-allocated block and is dropped
/// before its request reaches the master (a data timeout aborts the buffer
/// task) must not turn that block into a hole: the session keeps the id, and
/// the next write-open has to spend it *before* the master hands the block to
/// the opener, after which a release is no longer allowed.
#[test]
fn a_write_open_settles_the_release_a_cancelled_writer_left() -> CommonResult<()> {
    let _counts = rpc_count_guard();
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
        fs.handshake().await?;

        let path = Path::from_str("/resize_release/cancelled.data")?;
        let writer = fs.create(&path, true).await?;
        let pre_allocated = master_block_ids(&master, path.path())?;
        assert_eq!(pre_allocated.len(), 1, "create pre-allocates block 0");

        // Stand in for the aborted buffer task: the writer is gone, its release
        // survives only as the session's record.
        let inode = master.file_status(path.path())?.id;
        let context = fs.fs_client().context().clone();
        assert!(
            context.record_orphan_release(inode, pre_allocated[0]),
            "the session accepts the obligation"
        );
        drop(writer);

        // A create-capable write-open of an unrelated path must not be blocked
        // by a record that belongs to another file. This has to be the open
        // that settles (`create_file0` skips it), and the path does not exist
        // yet, so the settlement's `FileStatus` lookup is what reports it
        // missing.
        let other = Path::from_str("/resize_release/unrelated.data")?;
        let mut other_writer = fs.open_for_write(&other, false).await?;
        other_writer.complete().await?;

        let mut writer = fs.open_for_write(&path, false).await?;
        assert!(
            !master_block_ids(&master, path.path())?.contains(&pre_allocated[0]),
            "the write-open must release the block before taking it over"
        );

        writer.seek(BLOCK_SIZE * 2).await?;
        writer.write(b"z").await?;
        writer.complete().await?;

        let released = pre_allocated[0];
        assert!(
            !master_block_ids(&master, path.path())?.contains(&released),
            "the untouched block must not be extended into the file"
        );
        let mut expect = vec![0u8; (BLOCK_SIZE * 2) as usize];
        expect.push(b'z');
        assert_eq!(read_all(&fs, &path).await?, expect);
        Ok(())
    })
}

/// The same obligation has to be settled by the resize entry point, which opens
/// the file for write on its own instead of going through `open_for_write`.
#[test]
fn a_resize_settles_the_release_a_cancelled_writer_left() -> CommonResult<()> {
    let _counts = rpc_count_guard();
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
        fs.handshake().await?;

        let path = Path::from_str("/resize_release/cancelled-resize.data")?;
        let writer = fs.create(&path, true).await?;
        let pre_allocated = master_block_ids(&master, path.path())?;
        assert_eq!(pre_allocated.len(), 1, "create pre-allocates block 0");

        let inode = master.file_status(path.path())?.id;
        let context = fs.fs_client().context().clone();
        assert!(context.record_orphan_release(inode, pre_allocated[0]));
        drop(writer);

        fs.resize(&path, FileAllocOpts::with_truncate(0)).await?;
        assert!(
            !master_block_ids(&master, path.path())?.contains(&pre_allocated[0]),
            "the resize must release the block it opens over"
        );
        assert!(
            context.orphan_release_for(inode).is_none(),
            "the settled record is gone"
        );
        Ok(())
    })
}

/// The obligation belongs to the file, not to the path the cancelled writer
/// opened: reopening through a hard link must settle it just the same, or the
/// alias would transfer the untouched block before its id is adopted.
#[test]
fn a_hard_link_alias_settles_the_release_a_cancelled_writer_left() -> CommonResult<()> {
    let _counts = rpc_count_guard();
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
        fs.handshake().await?;

        let path = Path::from_str("/resize_release/alias.data")?;
        let alias = Path::from_str("/resize_release/alias.link")?;
        let writer = fs.create(&path, true).await?;
        let pre_allocated = master_block_ids(&master, path.path())?;
        assert_eq!(pre_allocated.len(), 1, "create pre-allocates block 0");

        let inode = master.file_status(path.path())?.id;
        let context = fs.fs_client().context().clone();
        assert!(context.record_orphan_release(inode, pre_allocated[0]));
        drop(writer);

        fs.link(&path, &alias).await?;
        assert_eq!(master.file_status(alias.path())?.id, inode, "same file");

        let mut writer = fs.open_for_write(&alias, false).await?;
        assert!(
            !master_block_ids(&master, alias.path())?.contains(&pre_allocated[0]),
            "the alias open must release the block before taking it over"
        );
        writer.seek(BLOCK_SIZE * 2).await?;
        writer.write(b"z").await?;
        writer.complete().await?;

        let mut expect = vec![0u8; (BLOCK_SIZE * 2) as usize];
        expect.push(b'z');
        assert_eq!(read_all(&fs, &path).await?, expect);
        Ok(())
    })
}

/// A resize the master rejects must not leave the untouched pre-allocated block
/// behind: the writer that took its id is dropped on the error, so a later
/// writer of the same file would extend that block into a hole no worker wrote.
#[test]
fn a_rejected_resize_releases_the_untouched_block() -> CommonResult<()> {
    let _counts = rpc_count_guard();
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
        fs.handshake().await?;

        let path = Path::from_str("/resize_release/rejected.data")?;
        let mut writer = fs.create(&path, true).await?;
        let pre_allocated = master_block_ids(&master, path.path())?;
        assert_eq!(pre_allocated.len(), 1, "create pre-allocates block 0");

        // Inside MAX_FILE_SIZE but one block over the live block cap, so the
        // request passes validation and the master refuses it at the inode
        // layer with the pre-allocation still in place.
        let too_many_blocks = (MAX_FILE_BLOCKS + 1) * BLOCK_SIZE;
        writer
            .resize(FileAllocOpts::with_truncate(too_many_blocks))
            .await
            .expect_err("the master cannot store that many blocks");

        assert!(
            master_block_ids(&master, path.path())?.is_empty(),
            "a failed resize must release the block it took for the request"
        );

        // The file is now writable again without a hole: a later sparse extend
        // allocates fresh blocks instead of extending an untouched one.
        drop(writer);
        let mut writer = fs.open_for_write(&path, false).await?;
        writer.seek(BLOCK_SIZE * 2).await?;
        writer.write(b"z").await?;
        writer.complete().await?;

        let released = pre_allocated[0];
        assert!(
            !master_block_ids(&master, path.path())?.contains(&released),
            "the untouched block must not reappear in the file"
        );
        let mut expect = vec![0u8; (BLOCK_SIZE * 2) as usize];
        expect.push(b'z');
        assert_eq!(read_all(&fs, &path).await?, expect);
        Ok(())
    })
}
