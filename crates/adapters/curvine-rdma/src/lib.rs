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

//! RDMA transport abstraction for Curvine.
//!
//! This crate defines a provider-agnostic surface so that concrete RDMA
//! implementations live in separate crates without touching the callers:
//!
//! * [`RdmaEndpoint`] — the data path: message send/recv plus one-sided
//!   WRITE/READ and inject-WRITE.
//! * [`AlignedBuffer`] / [`BufferPool`] / [`MemoryRegion`] — registered memory.
//! * [`Completion`] — completion reports.
//!
//! Nothing here depends on a specific fabric library; the in-process
//! [`MockDomain`] loopback is included for tests and local runs.

mod completion;
mod conf;
mod memory;
mod mock;
mod rdma_endpoint;
mod rdma_error;

pub use completion::Completion;
pub use conf::Access;
pub use conf::EndpointAddr;
pub use memory::AlignedBuffer;
pub use memory::BufferPool;
pub use memory::HeapBufferPool;
pub use memory::MemoryRegion;
pub use memory::RegisteredSlice;
pub use memory::RemoteRegion;
pub use mock::MockDomain;
pub use rdma_endpoint::BoxFuture;
pub use rdma_endpoint::RdmaEndpoint;
pub use rdma_error::RdmaError;
pub use rdma_error::RdmaResult;
