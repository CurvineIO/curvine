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

use super::{FileHandle, NodeState};
use crate::fs::operator::Read;
use crate::fs::FuseReader;
use crate::raw::fuse_abi::{fuse_in_header, fuse_read_in};
use crate::session::{FuseResponse, FuseTask};
use curvine_client::unified::{UnifiedFileSystem, UnifiedReader};
use curvine_client_core::file::{FsContext, FsReader};
use curvine_config::ClusterConf;
use curvine_fs_api::Path;
use curvine_io::DataSlice;
use curvine_model::{ExtendedBlock, FileBlocks, FileStatus, LocatedBlock, WorkerAddress};
use curvine_proto::{BlockReadRequest, BlockReadResponse};
use curvine_rpc::handler::{Frame, RpcFrame};
use curvine_rpc::message::{Builder, RequestStatus};
use curvine_runtime::runtime::{AsyncRuntime, RpcRuntime};
use curvine_runtime::sync::channel::AsyncChannel;
use std::sync::Arc;
use std::time::Duration;
use tokio::net::TcpListener;

const CHUNK: usize = 4096;
const LEN: i64 = 2 * CHUNK as i64;

// Stand in for a single Worker. Accept exactly once per group and check each
// block's open, pipelined chunks and commit on that same TCP stream.
async fn serve(listener: &TcpListener, ids: &[u8], fail_last_commit: bool) {
    let (socket, _) = listener.accept().await.unwrap();
    let mut frame = RpcFrame::with_client(socket, CHUNK);
    for &id in ids {
        assert_eq!(
            serve_block(&mut frame, fail_last_commit && Some(&id) == ids.last()).await,
            id
        );
    }
}

async fn serve_block(frame: &mut RpcFrame, fail_commit: bool) -> u8 {
    let open = frame.receive().await.unwrap();
    assert_eq!(open.request_status(), RequestStatus::Open);
    let id = u8::try_from(open.parse_header::<BlockReadRequest>().unwrap().id).unwrap();
    frame
        .send(
            Builder::success(&open)
                .proto_header(BlockReadResponse {
                    id: i64::from(id),
                    len: LEN,
                    ..Default::default()
                })
                .build(),
        )
        .await
        .unwrap();
    for seq in 1..=2 {
        let read = frame.receive().await.unwrap();
        assert_eq!((read.req_id(), read.seq_id()), (open.req_id(), seq));
        assert_eq!(read.request_status(), RequestStatus::Running);
        frame
            .send(
                Builder::success(&read)
                    .data(DataSlice::Bytes(vec![id; CHUNK].into()))
                    .build(),
            )
            .await
            .unwrap();
    }
    let end = frame.receive().await.unwrap();
    assert_eq!(end.request_status(), RequestStatus::Complete);
    assert_eq!((end.req_id(), end.seq_id()), (open.req_id(), 3));
    if !fail_commit {
        frame.send(Builder::success(&end).build()).await.unwrap();
    }
    id
}

async fn read_test_file(
    id: u8,
    state: &NodeState,
    ctx: &Arc<FsContext>,
    worker: &WorkerAddress,
) -> Arc<FileHandle> {
    let path = Path::from_str(format!("/file-{id}")).unwrap();
    let block = ExtendedBlock {
        id: id.into(),
        len: LEN,
        ..Default::default()
    };
    let status = FileStatus {
        len: LEN,
        block_size: LEN,
        ..Default::default()
    };
    let blocks = FileBlocks::new(
        status.clone(),
        vec![LocatedBlock::new(block, vec![worker.clone()])],
    );
    let reader = FsReader::new(path, ctx.clone(), blocks).unwrap();
    let reader = FuseReader::new(
        &state.cluster_conf().fuse,
        ctx.clone_runtime(),
        UnifiedReader::Cv(reader),
    );
    let handle = state
        .insert_handle_with_writer(id.into(), Some(Arc::new(reader)), None, status)
        .await;
    let size = if id == 1 { LEN as u32 } else { 17 };
    let arg = fuse_read_in {
        fh: handle.fh(),
        offset: 0,
        size,
        read_flags: 0,
        lock_owner: 0,
        flags: 0,
        padding: 0,
    };
    let (tx, mut rx) = AsyncChannel::new(1).split();
    handle
        .read(
            state,
            Read {
                header: &fuse_in_header::default(),
                arg: &arg,
            },
            FuseResponse::new_reply(1, tx, false, None),
        )
        .await
        .unwrap();
    let Some(FuseTask::Reply(data)) = rx.recv().await else {
        panic!("missing read reply")
    };
    assert_eq!(data.header().error, 0);
    let (_, parts) = data.as_iovec().unwrap();
    let bytes: Vec<_> = parts[1..].iter().flat_map(|p| p.iter().copied()).collect();
    assert_eq!(bytes, vec![id; size as usize]);
    handle
}

async fn release(state: &NodeState, handle: Arc<FileHandle>) {
    state
        .release_handle(handle.ino(), handle.fh())
        .await
        .unwrap()
        .1
        .unwrap();
    assert!(state.find_handle(handle.ino(), handle.fh()).is_err());
}

#[test]
fn release_reuses_completed_read_connection_and_discards_failed_session() {
    let rt = Arc::new(AsyncRuntime::single());
    rt.block_on(async {
        tokio::time::timeout(Duration::from_secs(15), async {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let worker = WorkerAddress {
                worker_id: 1,
                hostname: "127.0.0.1".into(),
                ip_addr: "127.0.0.1".into(),
                rpc_port: listener.local_addr().unwrap().port().into(),
                ..Default::default()
            };
            let peer = tokio::spawn(async move {
                serve(&listener, &[1, 2, 3], true).await;
                // Keep the replacement connection alive for the concurrent wave.
                let (socket, _) = listener.accept().await.unwrap();
                let mut frame = RpcFrame::with_client(socket, CHUNK);
                assert_eq!(serve_block(&mut frame, false).await, 4);
                let mut peers = vec![tokio::spawn(
                    async move { serve_block(&mut frame, false).await },
                )];
                for _ in 1..8 {
                    let (socket, _) = listener.accept().await.unwrap();
                    peers.push(tokio::spawn(async move {
                        serve_block(&mut RpcFrame::with_client(socket, CHUNK), false).await
                    }));
                }
                for task in peers {
                    task.await.unwrap();
                }
            });

            let mut conf = ClusterConf::default();
            conf.client.short_circuit = false;
            conf.client.enable_block_conn_pool = true;
            conf.client.read_chunk_size = CHUNK;
            conf.client.read_pipeline_depth = 2;
            conf.client.read_chunk_num = 1;
            conf.client.read_parallel = 1;
            conf.fuse.metrics_enabled = false;
            let ctx = Arc::new(FsContext::with_rt(conf.clone(), rt.clone()).unwrap());
            let state =
                NodeState::new(UnifiedFileSystem::with_rt(conf.clone(), rt.clone()).unwrap())
                    .unwrap();
            let read_file = |id| read_test_file(id, &state, &ctx, &worker);
            for id in 1u8..=4 {
                let handle = read_file(id).await;
                // BlockReader treats commit failure as best-effort. The dead
                // session must be discarded before reading the next file.
                release(&state, handle).await;
            }
            let handles = futures::future::join_all((5..13).map(read_file)).await;
            futures::future::join_all(handles.into_iter().map(|h| release(&state, h))).await;
            peer.await.unwrap();
        })
        .await
        .expect("reader release did not finish");
    });
}
