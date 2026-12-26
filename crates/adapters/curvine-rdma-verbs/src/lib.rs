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

//! Dynamic `libibverbs.so.1` backend implementing `curvine_rdma::RdmaBackend` and
//! `curvine_rdma::RdmaEndpoint` without compile-time C library linkage.

#[cfg(all(target_os = "linux", target_pointer_width = "64"))]
mod backend;
mod config;
#[cfg(all(target_os = "linux", target_pointer_width = "64"))]
mod ffi;
pub mod gid;
#[cfg(not(all(target_os = "linux", target_pointer_width = "64")))]
mod stub;

#[cfg(all(target_os = "linux", target_pointer_width = "64"))]
pub use backend::VerbsBackend;
pub use config::VerbsConfig;
#[cfg(not(all(target_os = "linux", target_pointer_width = "64")))]
pub use stub::VerbsBackend;
