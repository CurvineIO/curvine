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

use crate::block::{BlockClient, BlockReaderRemote};
use crate::file::FsContext;
use bytes::BytesMut;
use curvine_core_error::err_box;
use curvine_error::FsError;
use curvine_error::FsResult;
use curvine_io::LocalFile;
use curvine_io::{CacheManager, DataSlice, ReadAheadTask};
use curvine_model::{ExtendedBlock, WorkerAddress};
use curvine_runtime::common::Utils;
use curvine_runtime::runtime::{RpcRuntime, Runtime};
use std::sync::Arc;

// Keep the local file descriptor and RPC read lease together so a detached
// blocking read owns both until it exits, rather than lending a raw pointer.
struct LocalReadSession {
    // Drop the local descriptor before closing or releasing the RPC connection.
    file: LocalFile,
    client: BlockClient,
}

pub struct BlockReaderLocal {
    rt: Arc<Runtime>,
    session: Option<LocalReadSession>,
    os_cache: CacheManager,
    last_task: Option<ReadAheadTask>,
    block: ExtendedBlock,
    worker_address: WorkerAddress,
    // Last acknowledged position: never read file state from a live task.
    pos: i64,
    len: i64,
    req_id: i64,
    seq_id: i32,
    chunk: BytesMut,
    chunk_size: usize,
}

pub(crate) enum LocalReaderOpen {
    Local(BlockReaderLocal),
    Remote(BlockReaderRemote),
}

enum AdoptedRead<C, L, R> {
    Local { client: C, file: L },
    Remote(R),
}

trait ReadSessionCleanup {
    async fn finish_read(
        &mut self,
        block: &ExtendedBlock,
        req_id: i64,
        seq_id: i32,
    ) -> FsResult<()>;
}

impl ReadSessionCleanup for BlockClient {
    async fn finish_read(
        &mut self,
        block: &ExtendedBlock,
        req_id: i64,
        seq_id: i32,
    ) -> FsResult<()> {
        self.read_commit(block, req_id, seq_id).await
    }
}

async fn adopt_opened_session<C, L, R, E>(
    mut client: C,
    path: Option<String>,
    block: &ExtendedBlock,
    req_id: i64,
    seq_id: i32,
    open_local: impl FnOnce(&str) -> Result<L, E>,
    open_remote: impl FnOnce(C) -> R,
) -> Result<AdoptedRead<C, L, R>, E>
where
    C: ReadSessionCleanup,
{
    let Some(path) = path else {
        return Ok(AdoptedRead::Remote(open_remote(client)));
    };

    match open_local(&path) {
        Ok(file) => Ok(AdoptedRead::Local { client, file }),
        Err(e) => {
            // Release the Worker read context promptly; dropping `client`
            // closes the connection without returning it to the pool.
            let _ = client.finish_read(block, req_id, seq_id + 1).await;
            Err(e)
        }
    }
}

impl BlockReaderLocal {
    pub(crate) async fn open(
        fs_context: Arc<FsContext>,
        block: ExtendedBlock,
        addr: WorkerAddress,
        off: i64,
        len: i64,
    ) -> FsResult<LocalReaderOpen> {
        let req_id = Utils::req_id();
        let seq_id = 0;

        let chunk_size = fs_context.read_chunk_size();
        let client = fs_context.acquire_read(&addr).await?;
        let read_context = client
            .open_block(
                &fs_context.conf.client,
                &block,
                off,
                len,
                req_id,
                seq_id,
                true,
            )
            .await?;

        let opened = adopt_opened_session(
            client,
            read_context.path,
            &block,
            req_id,
            seq_id,
            |path| LocalFile::with_read(path, off as u64),
            |client| {
                BlockReaderRemote::from_opened(
                    &fs_context.conf.client,
                    client,
                    block.clone(),
                    addr.clone(),
                    off,
                    len,
                    req_id,
                    seq_id,
                )
            },
        )
        .await?;

        let (client, file) = match opened {
            AdoptedRead::Local { client, file } => (client, file),
            // The worker can reject short-circuit mode when it must synthesize a
            // sparse logical tail. Reuse the already-open remote read session.
            AdoptedRead::Remote(reader) => return Ok(LocalReaderOpen::Remote(reader)),
        };

        let pos = file.pos();
        let reader = Self {
            rt: fs_context.clone_runtime(),
            session: Some(LocalReadSession { file, client }),
            os_cache: fs_context.clone_os_cache(),
            last_task: None,
            block,
            worker_address: addr.clone(),
            pos,
            len,
            req_id,
            seq_id,
            chunk: BytesMut::with_capacity(chunk_size),
            chunk_size,
        };

        Ok(LocalReaderOpen::Local(reader))
    }

    fn next_seq_id(&mut self) -> i32 {
        self.seq_id += 1;
        self.seq_id
    }

    fn take_session(&mut self) -> FsResult<LocalReadSession> {
        self.session.take().ok_or_else(|| {
            FsError::common("Local reader is unavailable after a cancelled or failed operation")
        })
    }

    pub fn pos(&self) -> i64 {
        self.pos
    }

    pub fn len(&self) -> i64 {
        self.len
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub fn remaining(&self) -> i64 {
        self.len - self.pos
    }

    pub fn seek(&mut self, pos: i64) -> FsResult<i64> {
        let mut session = self.take_session()?;
        let new_pos = session.file.seek(pos)?;
        self.pos = session.file.pos();
        self.session = Some(session);
        Ok(new_pos)
    }

    fn get_chunk(&mut self) -> FsResult<BytesMut> {
        let read_size = self.chunk_size.min(self.remaining() as usize);
        if read_size == 0 {
            return err_box!("No readable data");
        }

        self.chunk.reserve(read_size);
        unsafe {
            self.chunk.set_len(read_size);
        }
        Ok(self.chunk.split())
    }

    pub async fn read(&mut self) -> FsResult<DataSlice> {
        let mut chunk = self.get_chunk()?;
        let mut session = self.take_session()?;

        // Perform read-out.
        self.last_task = session
            .file
            .read_ahead(&self.os_cache, self.last_task.take());

        let (session, result) = self
            .rt
            .spawn_blocking(move || {
                let result = session.file.read_all(&mut chunk).map(|()| chunk);
                (session, result)
            })
            .await?;
        // On cancellation or JoinError the task owns (and ultimately drops)
        // the session; on I/O error drop it here. Neither path permits reuse.
        let chunk = result?;
        self.pos = session.file.pos();
        self.session = Some(session);
        Ok(DataSlice::buffer(chunk))
    }

    pub fn blocking_read(&mut self) -> FsResult<DataSlice> {
        let mut chunk = self.get_chunk()?;
        let mut session = self.take_session()?;
        self.last_task = session
            .file
            .read_ahead(&self.os_cache, self.last_task.take());
        session.file.read_all(&mut chunk)?;
        self.pos = session.file.pos();
        self.session = Some(session);
        Ok(DataSlice::buffer(chunk))
    }

    // Reading is completed and the server needs to be notified.
    pub async fn complete(&mut self) -> FsResult<()> {
        let session = self.take_session()?;
        let next_seq_id = self.next_seq_id();
        session
            .client
            .read_commit(&self.block, self.req_id, next_seq_id)
            .await?;
        drop(session.file);
        session.client.release();
        Ok(())
    }

    pub fn block_id(&self) -> i64 {
        self.block.id
    }

    pub fn worker_address(&self) -> &WorkerAddress {
        &self.worker_address
    }
}

#[cfg(test)]
mod tests {
    use super::{adopt_opened_session, AdoptedRead, ReadSessionCleanup};
    use curvine_error::{FsError, FsResult};
    use curvine_model::{ExtendedBlock, FileType, StorageType};

    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::Arc;

    #[derive(Debug)]
    struct FakeClient {
        id: u64,
        finish_called: Arc<AtomicBool>,
        fail_finish: bool,
    }

    impl FakeClient {
        fn new(id: u64) -> Self {
            Self {
                id,
                finish_called: Arc::new(AtomicBool::new(false)),
                fail_finish: false,
            }
        }
    }

    impl ReadSessionCleanup for FakeClient {
        async fn finish_read(
            &mut self,
            _block: &ExtendedBlock,
            _req_id: i64,
            _seq_id: i32,
        ) -> FsResult<()> {
            self.finish_called.store(true, Ordering::SeqCst);
            if self.fail_finish {
                Err(FsError::common("injected read_commit failure"))
            } else {
                Ok(())
            }
        }
    }

    fn test_block() -> ExtendedBlock {
        ExtendedBlock::new(1, 4096, StorageType::Disk, FileType::File)
    }

    #[tokio::test]
    async fn missing_short_circuit_path_adopts_the_opened_session() {
        let opened = adopt_opened_session(
            FakeClient::new(42),
            None,
            &test_block(),
            100,
            0,
            |_| -> Result<(), &'static str> { panic!("local open must not be attempted") },
            |client| client,
        )
        .await
        .unwrap();

        match opened {
            AdoptedRead::Remote(client) => {
                assert_eq!(client.id, 42);
                assert!(!client.finish_called.load(Ordering::SeqCst));
            }
            AdoptedRead::Local { .. } => panic!("missing path must adopt remote mode"),
        }
    }

    #[tokio::test]
    async fn local_open_failure_finishes_session_and_drops_client() {
        let mut client = FakeClient::new(42);
        client.fail_finish = true;
        let finish_called = client.finish_called.clone();
        let result = adopt_opened_session(
            client,
            Some("/missing/block".to_string()),
            &test_block(),
            100,
            0,
            |_| -> Result<(), &'static str> { Err("injected local open failure") },
            |client| client,
        )
        .await;

        assert!(matches!(result, Err("injected local open failure")));
        assert!(finish_called.load(Ordering::SeqCst));
    }
}
