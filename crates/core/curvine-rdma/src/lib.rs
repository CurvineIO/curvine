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

//! `curvine-rdma`: transport-agnostic RDMA traits, completion primitives, TCP RMA
//! backend, and shared backend contract test suite.

pub mod backend;
pub mod completion;
pub mod contract;
pub mod error;
pub mod handshake;
pub mod mr_pool;
pub mod tcp_rma;
pub mod types;

pub use backend::{
    AsDynEndpoint, ControlFuture, DrainFuture, EndpointSide, RdmaBackend, RdmaEndpoint,
    RdmaPendingEndpoint, RecvImmFuture,
};
pub use completion::{pack_wr_id, unpack_wr_id, CompletionFuture, DrainTrigger, WaiterTable};
pub use error::{RdmaError, RdmaResult};
pub use handshake::{
    TcpRmaHandshake, VerbsHandshakeBlob, DEFAULT_MIN_RNR_TIMER, IBV_MTU_4096, VERBS_BLOB_VERSION,
    VERBS_HANDSHAKE_LEN,
};
pub use mr_pool::{
    MrLease, MrPool, MrPoolConfig, MrPoolStats, MrRemoteHandle, MrRemoteLease, MrRemoteOp,
    MrSliceOwner, DEFAULT_SLAB_BYTES, MAX_SLICE_BYTES, MR_SLAB_ALIGN,
};
pub use tcp_rma::{TcpRmaBackend, TcpRmaFaultHook};
pub use types::{
    BackendKind, BackendProbeReport, ImmEvent, MemKind, RailInfo, RailRkey, RdmaReadReq,
    RdmaWriteReq, RegisteredMr, RemoteToken, REMOTE_TOKEN_ADDR_ALIGN,
};
