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

mod compio_conf;
pub use self::compio_conf::CompioConf;

mod network_backend;
pub use self::network_backend::NetworkBackend;

#[cfg(all(feature = "compio-net", target_os = "linux"))]
mod compio_admission;

#[cfg(all(feature = "compio-net", target_os = "linux"))]
mod compio_dispatch;
#[cfg(all(feature = "compio-net", target_os = "linux"))]
pub use self::compio_dispatch::{CompioConnectionIo, CompioDispatch};

#[cfg(all(feature = "compio-net", target_os = "linux"))]
mod compio_file;
#[cfg(all(feature = "compio-net", target_os = "linux"))]
pub use self::compio_file::compio_cached_splice_usable;

#[cfg(all(feature = "compio-net", target_os = "linux"))]
mod compio_frame;

#[cfg(all(feature = "compio-net", target_os = "linux"))]
mod compio_route;

#[cfg(all(feature = "compio-net", target_os = "linux"))]
mod compio_server;

#[cfg(all(feature = "compio-net", target_os = "linux"))]
mod compio_shard;

#[cfg(all(feature = "compio-net", target_os = "linux"))]
mod compio_splice;
#[cfg(all(feature = "compio-net", target_os = "linux"))]
pub use self::compio_splice::{CompioFileRead, CompioFileReport, CompioSpliceResponse};

#[cfg(all(test, feature = "compio-net", target_os = "linux"))]
mod compio_test_util;

pub(crate) mod io_metrics;

mod server_conf;
pub use self::server_conf::ServerConf;

mod rpc_server;
pub use self::rpc_server::RpcServer;

mod server_monitor;
pub use self::server_monitor::*;
