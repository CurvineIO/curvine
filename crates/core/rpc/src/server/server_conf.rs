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

use crate::message::{MAX_FRAME_SIZE, PROTOCOL_USIZE};
use crate::server::NetworkBackend;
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

    /// Network transport that serves this server's connections.
    pub network_backend: NetworkBackend,
    /// CPUs that own one Compio shard each. When empty, `compio_shards` CPUs
    /// are taken from the process affinity mask.
    pub compio_cpus: Vec<usize>,
    /// Number of Compio shards when `compio_cpus` is empty.
    pub compio_shards: usize,
    /// Capacity of each shard's command queue.
    pub compio_command_capacity: usize,
    /// Submission queue entries of each shard's ring.
    pub compio_ring_capacity: u32,
    /// Tasks a shard runs between two ring polls.
    pub compio_event_interval: usize,
    pub compio_max_connections_per_shard: usize,
    /// Largest RPC frame a shard accepts, in bytes.
    pub compio_max_frame_size: usize,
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

            network_backend: NetworkBackend::Tokio,
            compio_cpus: Vec::new(),
            compio_shards: 1,
            compio_command_capacity: 1024,
            compio_ring_capacity: 4096,
            compio_event_interval: 128,
            compio_max_connections_per_shard: 1024,
            compio_max_frame_size: MAX_FRAME_SIZE as usize,
        }
    }

    /// Rejects a configuration the server cannot run, before any socket is opened.
    pub fn validate(&self) -> IOResult<()> {
        self.network_backend.validate()?;
        match self.network_backend {
            NetworkBackend::Tokio => Ok(()),
            NetworkBackend::Compio => self.validate_compio(),
        }
    }

    /// Number of Compio shards this configuration asks for.
    pub fn compio_shard_count(&self) -> usize {
        if self.compio_cpus.is_empty() {
            self.compio_shards
        } else {
            self.compio_cpus.len()
        }
    }

    fn validate_compio(&self) -> IOResult<()> {
        // Compio bounds every receive with this timeout; zero would disable the bound.
        if self.timeout_ms == 0 {
            return err_box!("timeout_ms must be greater than zero for the compio backend");
        }
        if self.compio_shard_count() == 0 {
            return err_box!("compio_shards must be greater than zero when compio_cpus is empty");
        }
        for (name, value) in [
            ("compio_command_capacity", self.compio_command_capacity),
            ("compio_ring_capacity", self.compio_ring_capacity as usize),
            ("compio_event_interval", self.compio_event_interval),
            (
                "compio_max_connections_per_shard",
                self.compio_max_connections_per_shard,
            ),
        ] {
            if value == 0 {
                return err_box!("{} must be greater than zero", name);
            }
        }
        if !(PROTOCOL_USIZE..=MAX_FRAME_SIZE as usize).contains(&self.compio_max_frame_size) {
            return err_box!(
                "compio_max_frame_size must be between {} and {}",
                PROTOCOL_USIZE,
                MAX_FRAME_SIZE
            );
        }
        Ok(())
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
    use crate::message::{MAX_FRAME_SIZE, PROTOCOL_USIZE};
    use crate::server::NetworkBackend;

    fn conf() -> ServerConf {
        ServerConf::with_hostname("localhost", 0)
    }

    fn compio_error(conf: &ServerConf) -> String {
        conf.validate_compio().unwrap_err().to_string()
    }

    #[test]
    fn default_backend_is_tokio_and_valid() {
        let conf = conf();
        assert_eq!(conf.network_backend, NetworkBackend::Tokio);
        conf.validate().unwrap();
        conf.validate_compio().unwrap();
    }

    #[test]
    fn tokio_ignores_compio_settings() {
        let mut conf = conf();
        conf.compio_shards = 0;
        conf.compio_ring_capacity = 0;
        conf.validate().unwrap();
    }

    #[test]
    fn unavailable_backend_is_rejected() {
        let mut conf = conf();
        conf.network_backend = NetworkBackend::Compio;
        assert_eq!(conf.validate().is_ok(), NetworkBackend::Compio.compiled());
    }

    #[test]
    fn explicit_cpus_determine_the_shard_count() {
        let mut conf = conf();
        conf.compio_shards = 0;
        assert_eq!(conf.compio_shard_count(), 0);
        assert!(compio_error(&conf).contains("compio_shards"));

        conf.compio_cpus = vec![2, 4];
        assert_eq!(conf.compio_shard_count(), 2);
        conf.validate_compio().unwrap();
    }

    #[test]
    fn compio_requires_a_receive_timeout() {
        let mut conf = conf();
        conf.timeout_ms = 0;
        assert!(compio_error(&conf).contains("timeout_ms"));
    }

    #[test]
    fn compio_limits_must_be_positive() {
        type SetZero = fn(&mut ServerConf);
        let cases: [(&str, SetZero); 4] = [
            ("compio_command_capacity", |c| c.compio_command_capacity = 0),
            ("compio_ring_capacity", |c| c.compio_ring_capacity = 0),
            ("compio_event_interval", |c| c.compio_event_interval = 0),
            ("compio_max_connections_per_shard", |c| {
                c.compio_max_connections_per_shard = 0
            }),
        ];
        for (name, zero) in cases {
            let mut conf = conf();
            zero(&mut conf);
            assert!(compio_error(&conf).contains(name), "{name}");
        }
    }

    #[test]
    fn compio_frame_size_stays_within_protocol_bounds() {
        let mut conf = conf();
        for valid in [PROTOCOL_USIZE, MAX_FRAME_SIZE as usize] {
            conf.compio_max_frame_size = valid;
            conf.validate_compio().unwrap();
        }
        for invalid in [PROTOCOL_USIZE - 1, MAX_FRAME_SIZE as usize + 1] {
            conf.compio_max_frame_size = invalid;
            assert!(compio_error(&conf).contains("compio_max_frame_size"));
        }
    }
}
