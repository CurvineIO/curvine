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

use crate::block::block_client::BlockClient;
use crate::block::block_writer::rollback_on_failure;
use crate::file::FsContext;
use curvine_core_error::err_box;
use curvine_error::FsResult;
use curvine_io::DataSlice;
use curvine_model::{ExtendedBlock, StorageType, WorkerAddress};
use curvine_proto::DataHeaderProto;
use curvine_runtime::common::Utils;

pub struct BlockWriterRemote {
    block: ExtendedBlock,
    worker_address: WorkerAddress,
    client: BlockClient,
    pos: i64,
    seq_id: i32,
    req_id: i64,
    pending_header: Option<DataHeaderProto>,
    block_size: i64,
    actual_storage_type: StorageType,
    finished: bool,
}

impl BlockWriterRemote {
    pub fn new(
        fs_context: &FsContext,
        block: ExtendedBlock,
        worker_address: WorkerAddress,
        pos: i64,
        block_size: i64,
    ) -> impl std::future::Future<Output = FsResult<Self>> + '_ {
        Self::new_replication(fs_context, block, worker_address, pos, block_size, None)
    }

    pub async fn new_replication(
        fs_context: &FsContext,
        block: ExtendedBlock,
        worker_address: WorkerAddress,
        pos: i64,
        block_size: i64,
        token: Option<String>,
    ) -> FsResult<Self> {
        let req_id = Utils::req_id();
        let seq_id = 0;

        let mut client = fs_context.acquire_write(&worker_address).await?;
        if let Some(token) = token {
            client = client.with_replication_token(block.id, token);
        }
        // Own the nonterminal session before crossing any await after acquire.
        // A cancelled Open, malformed reply, or dropped partial-open batch must
        // close this connection instead of returning a live write lease to pool.
        let mut writer = Self {
            block,
            client,
            pos,
            seq_id,
            req_id,
            worker_address,
            pending_header: None,
            block_size,
            actual_storage_type: StorageType::Disk,
            finished: false,
        };
        let write_context = writer
            .client
            .write_block(
                &writer.block,
                pos,
                block_size,
                req_id,
                seq_id,
                fs_context.write_chunk_size() as i32,
                false,
                Vec::new(),
            )
            .await?;
        if block_size != write_context.block_size {
            if rollback_on_failure(&writer.block, pos) {
                let _ = writer.cancel().await;
            }
            return err_box!(
                "Abnormal block size, expected length {}, actual length {}",
                block_size,
                write_context.block_size
            );
        }
        writer.actual_storage_type = write_context.storage_type;

        Ok(writer)
    }

    fn next_seq_id(&mut self) -> i32 {
        self.seq_id += 1;
        self.seq_id
    }

    // Write data.
    pub async fn write(&mut self, chunk: DataSlice) -> FsResult<()> {
        let len = chunk.len() as i64;
        let next_seq_id = self.next_seq_id();

        let header = self.pending_header.take();

        self.client
            .write_data(chunk, self.req_id, next_seq_id, header)
            .await?;

        self.pos += len;
        if self.pos > self.block.len {
            self.block.len = self.pos;
        }
        Ok(())
    }

    pub(super) async fn write_group(&mut self, chunks: Vec<DataSlice>, bytes: i64) -> FsResult<()> {
        let next = self
            .seq_id
            .checked_add(1)
            .ok_or_else(|| curvine_error::FsError::common("write sequence exhausted"))?;
        self.client
            .write_group(chunks, self.req_id, next, self.pending_header.take())
            .await?;
        self.seq_id = next;
        self.pos += bytes;
        self.block.len = self.block.len.max(self.pos);
        Ok(())
    }

    // refresh.
    pub async fn flush(&mut self) -> FsResult<()> {
        let next_seq_id = self.next_seq_id();
        self.client
            .write_flush(self.pos, self.req_id, next_seq_id)
            .await?;

        Ok(())
    }

    // Write complete
    pub async fn complete(&mut self) -> FsResult<()> {
        let next_seq_id = self.next_seq_id();
        self.client
            .write_commit(
                &self.block,
                self.pos,
                self.block_size,
                self.req_id,
                next_seq_id,
                false,
            )
            .await?;
        self.finished = true;
        Ok(())
    }

    pub async fn cancel(&mut self) -> FsResult<()> {
        let next_seq_id = self.next_seq_id();
        self.client
            .write_commit(
                &self.block,
                self.pos,
                self.block_size,
                self.req_id,
                next_seq_id,
                true,
            )
            .await?;
        self.finished = true;
        Ok(())
    }

    // Get the number of bytes left to writable in the current block.
    pub fn remaining(&self) -> i64 {
        self.block_size - self.pos
    }

    pub fn pos(&self) -> i64 {
        self.pos
    }

    pub fn worker_address(&self) -> &WorkerAddress {
        &self.worker_address
    }

    pub fn actual_storage_type(&self) -> StorageType {
        self.actual_storage_type
    }

    pub fn len(&self) -> i64 {
        self.block.len
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub async fn seek(&mut self, pos: i64) -> FsResult<()> {
        if pos < 0 {
            return err_box!("Cannot seek to negative position: {}", pos);
        } else if pos > self.block_size {
            return err_box!(
                "Seek position {} exceeds block capacity {}",
                pos,
                self.block_size
            );
        }

        // Set new position and pending header
        self.pos = pos;
        self.pending_header = Some(DataHeaderProto {
            offset: pos,
            flush: false,
            is_last: false,
        });

        Ok(())
    }
}

impl Drop for BlockWriterRemote {
    fn drop(&mut self) {
        if !self.finished {
            self.client.clear_pool();
        }
    }
}
