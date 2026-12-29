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

use crate::server::{CompioConf, NetworkBackend};
use curvine_io::IOResult;
use curvine_net::net::{InetAddr, NetUtils};
use curvine_runtime::runtime::Runtime;
use curvine_sys::pipe::PipePool;
use std::sync::Arc;
use std::thread;

#[derive(Debug, Clone)]
pub struct ServerConf {
    pub name: String,

    pub io_threads: usize,
    pub worker_threads: usize,

    pub hostname: String,
    pub port: u16,
    pub buffer_size: usize,

    pub timeout_ms: u64,
    pub keepalive: bool,

    pub close_idle: bool,

    pub enable_read_ahead: bool,
    pub read_ahead_len: u64,

    pub enable_splice: bool,
    // Pipe size
    pub pipe_buf_size: usize,
    // Initial number of pipeline resource pools
    pub pipe_pool_init_cap: usize,
    // Maximum number of pipeline resource pools
    pub pipe_pool_max_cap: usize,
    // In the pipeline resource pool, the pipeline idle recycling time.
    pub pipe_pool_idle_time: usize,

    pub enable_send_file: bool,

    /// Record how long requests spend in each stage, for connections served one
    /// request at a time.
    pub io_stage_metrics_enabled: bool,

    /// Network transport that serves this server's connections.
    pub network_backend: NetworkBackend,
    /// Settings of the Compio transport.
    pub compio: CompioConf,
}

impl ServerConf {
    pub fn with_hostname(hostname: impl Into<String>, port: u16) -> Self {
        let cpus = thread::available_parallelism().unwrap().get();
        ServerConf {
            name: "rpc-server".to_string(),
            io_threads: 32,
            worker_threads: cpus * 2,
            hostname: hostname.into(),
            port,
            buffer_size: 128 * 1024,
            timeout_ms: 120_000,
            keepalive: true,
            close_idle: true,

            enable_read_ahead: true,
            read_ahead_len: 4 * 1024 * 1024,

            enable_splice: false,
            pipe_buf_size: 64 * 1024,
            pipe_pool_init_cap: 0,
            pipe_pool_max_cap: 2000,
            pipe_pool_idle_time: 0,

            enable_send_file: true,

            io_stage_metrics_enabled: false,

            network_backend: NetworkBackend::Tokio,
            compio: CompioConf::default(),
        }
    }

    /// Rejects a configuration the server cannot run, before any socket is opened.
    pub fn validate(&self) -> IOResult<()> {
        self.network_backend.validate()?;
        match self.network_backend {
            NetworkBackend::Tokio
                if self.compio.splice_read
                    || self.compio.linked_splice_read
                    || self.compio.cached_splice_read =>
            {
                err_box!(
                    "compio.splice_read, compio.linked_splice_read and compio.cached_splice_read \
                     need network_backend = \"compio\""
                )
            }
            NetworkBackend::Tokio => Ok(()),
            NetworkBackend::Compio => self.validate_compio(),
        }
    }

    fn validate_compio(&self) -> IOResult<()> {
        // Compio bounds every receive with this timeout; zero would disable the bound.
        if self.timeout_ms == 0 {
            return err_box!(
                "timeout_ms (worker.io_timeout) must be greater than zero for the compio backend"
            );
        }
        self.compio.validate()
    }

    pub fn with_port(port: u16) -> Self {
        let hostname = NetUtils::get_hostname().unwrap_or("0.0.0.0".to_string());
        ServerConf::with_hostname(hostname, port)
    }

    pub fn create_runtime(&self) -> Runtime {
        Runtime::new(&self.name, self.io_threads, self.worker_threads)
    }

    pub fn bind_addr(&self) -> InetAddr {
        InetAddr::new(&self.hostname, self.port)
    }

    pub fn create_pipe_pool(&self) -> Option<Arc<PipePool>> {
        if self.enable_splice {
            let pool = PipePool::new(
                self.pipe_pool_init_cap,
                self.pipe_pool_max_cap,
                self.pipe_buf_size,
            );
            Some(Arc::new(pool))
        } else {
            None
        }
    }
}

impl Default for ServerConf {
    fn default() -> Self {
        let hostname = NetUtils::local_hostname();
        let port = NetUtils::get_available_port();
        Self::with_hostname(hostname, port)
    }
}

#[cfg(test)]
mod tests {
    use super::ServerConf;
    use crate::server::{CompioConf, NetworkBackend};

    fn conf() -> ServerConf {
        ServerConf::with_hostname("localhost", 0)
    }

    #[test]
    fn default_backend_is_tokio_and_valid() {
        let conf = conf();
        assert_eq!(conf.network_backend, NetworkBackend::Tokio);
        assert_eq!(conf.compio, CompioConf::default());
        conf.validate().unwrap();
        conf.validate_compio().unwrap();
    }

    #[test]
    fn tokio_ignores_compio_settings() {
        let mut conf = conf();
        conf.compio.shards = 0;
        conf.compio.ring_capacity = 0;
        conf.validate().unwrap();
    }

    #[test]
    fn compio_splice_read_requires_the_compio_backend() {
        let mut conf = conf();
        assert!(!conf.compio.splice_read);
        conf.compio.splice_read = true;
        let error = conf.validate().unwrap_err().to_string();
        assert!(error.contains("compio.splice_read"), "{error}");

        conf.compio.splice_read = false;
        conf.compio.linked_splice_read = true;
        let error = conf.validate().unwrap_err().to_string();
        assert!(error.contains("compio.linked_splice_read"), "{error}");
        conf.compio.linked_splice_read = false;
        conf.compio.cached_splice_read = true;
        let error = conf.validate().unwrap_err().to_string();
        assert!(error.contains("compio.cached_splice_read"), "{error}");
        conf.compio.splice_read = true;

        // Independent of the splice of the Tokio path.
        conf.network_backend = NetworkBackend::Compio;
        assert!(!conf.enable_splice);
        conf.validate_compio().unwrap();
    }

    #[test]
    fn backend_availability_is_checked() {
        let mut conf = conf();
        conf.network_backend = NetworkBackend::Compio;
        assert_eq!(conf.validate().is_ok(), NetworkBackend::Compio.compiled());
    }

    #[test]
    fn compio_requires_a_receive_timeout() {
        let mut conf = conf();
        conf.timeout_ms = 0;
        let error = conf.validate_compio().unwrap_err().to_string();
        assert!(error.contains("worker.io_timeout"), "{error}");
    }

    #[test]
    fn compio_validation_includes_its_settings() {
        let mut conf = conf();
        conf.compio.ring_capacity = 0;
        let error = conf.validate_compio().unwrap_err().to_string();
        assert!(error.contains("compio.ring_capacity"), "{error}");
    }
}
