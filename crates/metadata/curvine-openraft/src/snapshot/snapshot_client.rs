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

use std::time::Duration;

use curvine_net::net::InetAddr;
use curvine_rpc::client::RpcClient;
use curvine_rpc::message::{Builder, Message, RequestStatus};

use crate::codec::{SnapshotDownloadRequestProto, SnapshotDownloadResponseProto};
use crate::rpc::RaftCode;
use crate::types::SnapshotFileInfo;
use crate::{LabError, LabResult, ProtoUtils};

pub struct SnapshotClient {
    dir: String,
    file: SnapshotFileInfo,
    chunk_size: usize,
    timeout: Duration,
    client: RpcClient,
}

impl SnapshotClient {
    pub fn new(
        dir: impl Into<String>,
        file: SnapshotFileInfo,
        client: RpcClient,
        chunk_size: usize,
        timeout: Duration,
    ) -> Self {
        Self {
            dir: dir.into(),
            file,
            chunk_size,
            timeout,
            client,
        }
    }

    fn message(&self, status: RequestStatus, seq_id: i32) -> Builder {
        Builder::new()
            .code(RaftCode::SnapshotDownload)
            .request(status)
            .seq_id(seq_id)
    }

    pub async fn open_file(&self, seq_id: i32) -> LabResult<SnapshotDownloadResponseProto> {
        let header = SnapshotDownloadRequestProto {
            dir: self.dir.clone(),
            snapshot_file: Some(ProtoUtils::snapshot_file_info_to_proto(&self.file)),
            offset: 0,
            chunk_size: self.chunk_size as u32,
        };
        let msg = self
            .message(RequestStatus::Open, seq_id)
            .proto_header(header)
            .build();

        let rep = self.client.timeout_rpc(self.timeout, msg).await?;
        rep.check_error_ext::<LabError>()?;
        Ok(rep.parse_header()?)
    }

    pub async fn read_data(&self, seq_id: i32) -> LabResult<Message> {
        let msg = self.message(RequestStatus::Running, seq_id).build();

        let rep = self.client.timeout_rpc(self.timeout, msg).await?;
        rep.check_error_ext::<LabError>()?;
        Ok(rep)
    }

    pub fn file_len(&self) -> u64 {
        self.file.len
    }

    pub fn file_mtime(&self) -> u64 {
        self.file.mtime
    }

    pub fn file_path(&self) -> &str {
        &self.file.path
    }

    pub fn remote_addr(&self) -> &InetAddr {
        self.client.remote_addr()
    }
}
