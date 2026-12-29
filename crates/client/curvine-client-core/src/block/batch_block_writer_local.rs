use crate::block::batch_block_writer::validate_batch_contexts;
use crate::block::BlockClient;
use crate::file::FsContext;
use curvine_error::FsError;
use curvine_error::FsResult;
use curvine_fs_api::Path;
use curvine_io::LocalFile;
use curvine_model::{ExtendedBlock, StorageType, WorkerAddress};
use curvine_runtime::common::Utils;
use curvine_runtime::runtime::{RpcRuntime, Runtime};
use std::sync::Arc;

pub struct BatchBlockWriterLocal {
    rt: Arc<Runtime>,
    blocks: Vec<ExtendedBlock>,
    worker_address: WorkerAddress,
    client: BlockClient,
    files: Vec<Option<LocalFile>>,
    block_size: i64,
    pos: i64,
    req_id: i64,
    actual_storage_types: Vec<StorageType>,
}

impl BatchBlockWriterLocal {
    pub async fn new(
        fs_context: Arc<FsContext>,
        blocks: Vec<ExtendedBlock>,
        worker_address: WorkerAddress,
        pos: i64,
    ) -> FsResult<Self> {
        let req_id = Utils::req_id();
        let block_size = fs_context.block_size();
        let client = fs_context.block_client(&worker_address).await?;

        // SINGLE RPC call to setup multiple blocks
        let write_context = client
            .write_blocks_batch(
                &blocks,
                0,
                block_size,
                req_id,
                0_i32,
                fs_context.write_chunk_size() as i32,
                true,
            )
            .await?;
        // A successful open creates the whole group on the worker. Abort it if
        // the response violates the client-side ordering contract.
        if let Err(error) = validate_batch_contexts(&blocks, &write_context.contexts) {
            let _ = client
                .write_commit_batch(&blocks, pos, block_size, req_id, 0, true)
                .await;
            return Err(error);
        }
        let actual_storage_types = write_context
            .contexts
            .iter()
            .map(|context| context.storage_type)
            .collect();

        // Create multiple files, one for each block context
        let mut files = Vec::new();
        for context in &write_context.contexts {
            match &context.path {
                Some(path) => {
                    let file = match LocalFile::with_write_offset(path, false, pos) {
                        Ok(file) => file,
                        Err(error) => {
                            let _ = client
                                .write_commit_batch(&blocks, pos, block_size, req_id, 0, true)
                                .await;
                            return Err(error.into());
                        }
                    };
                    files.push(Some(file));
                }
                None => {
                    // No local path available (e.g. SPDK bdev without filesystem path).
                    // Abort all blocks on the server before returning so state is clean.
                    let _ = client
                        .write_commit_batch(&blocks, pos, block_size, req_id, 0, true)
                        .await;
                    return Err(FsError::no_local_path(format!(
                        "no local path for batch block {} (storage type {:?})",
                        blocks[files.len()].id,
                        context.storage_type
                    )));
                }
            }
        }

        Ok(Self {
            rt: fs_context.clone_runtime(),
            blocks,
            worker_address,
            client,
            files,
            block_size,
            pos: 0,
            req_id,
            actual_storage_types,
        })
    }

    // SINGLE RPC call to complete all blocks
    pub async fn complete(&mut self) -> FsResult<()> {
        // flush before commit
        self.flush().await?;
        self.client
            .write_commit_batch(
                &self.blocks,
                self.pos,
                self.block_size,
                self.req_id,
                0,
                false,
            )
            .await
    }

    pub async fn cancel(&mut self) -> FsResult<()> {
        self.client
            .write_commit_batch(
                &self.blocks,
                self.pos,
                self.block_size,
                self.req_id,
                0,
                true,
            )
            .await
    }

    pub async fn flush(&mut self) -> FsResult<()> {
        for slot in &mut self.files {
            let mut local_file = slot.take().ok_or_else(|| {
                FsError::common(
                    "Batch local writer is unavailable after a cancelled or failed operation",
                )
            })?;
            let (local_file, result) = self
                .rt
                .spawn_blocking(move || {
                    let result = local_file.flush();
                    (local_file, result)
                })
                .await?;
            // On cancellation or JoinError the blocking task owns and drops the
            // file; on I/O error drop it here. Neither path permits reuse.
            result?;
            *slot = Some(local_file);
        }
        Ok(())
    }

    pub fn worker_address(&self) -> &WorkerAddress {
        &self.worker_address
    }

    pub(crate) fn actual_storage_type(&self, block_index: usize) -> StorageType {
        self.actual_storage_types[block_index]
    }

    pub async fn write(&mut self, files: &[(&Path, &str)]) -> FsResult<()> {
        for (index, file) in files.iter().enumerate() {
            let mut local_file = self.files[index].take().ok_or_else(|| {
                FsError::common(
                    "Batch local writer is unavailable after a cancelled or failed operation",
                )
            })?;
            let current_pos = file.1.len() as i64;
            let content_owned = file.1.to_string();
            let (local_file, result) = self
                .rt
                .spawn_blocking(move || {
                    let result = local_file.write_all(content_owned.as_bytes());
                    (local_file, result)
                })
                .await?;
            result?;
            self.files[index] = Some(local_file);

            // update length of block
            if current_pos > self.blocks[index].len {
                self.blocks[index].len = current_pos;
            }
        }

        Ok(())
    }
}
