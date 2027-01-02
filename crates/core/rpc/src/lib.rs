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

#[macro_use]
mod macros;

pub mod client;
pub mod grpc;
#[cfg(feature = "transport")]
pub mod grpc_reactor;
pub mod handler;
pub mod message;
pub mod server;
pub mod test;

mod rpc_utils;
pub use self::rpc_utils::RpcUtils;

pub use server::ServerConf;

mod io_utils;
pub use self::io_utils::IOUtils;
