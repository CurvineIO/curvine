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

use crate::master::fs::MasterFilesystem;
use crate::master::replication::master_replication_manager::MasterReplicationManager;
use crate::master::{Master, MasterShutdown};
#[cfg(feature = "fault-injection")]
use crate::worker::block::BlockStore;
use crate::worker::{Worker, WorkerShutdown};
use curvine_client_core::file::CurvineFileSystem;
use curvine_config::ClusterConf;
use curvine_core_error::{err_box, CommonResult};
use curvine_data_transfer::transfer::EmbeddedTransfer;
use curvine_error::FsResult;
use curvine_net::net::{InetAddr, NetUtils};
use curvine_raft::raft::{NodeId, RaftPeer};
use curvine_rpc::client::RpcClient;
#[cfg(feature = "fault-injection")]
use curvine_rpc::handler::HandlerService;
use curvine_runtime::common::LocalTime;
use curvine_runtime::runtime::{RpcRuntime, Runtime};
use dashmap::DashMap;
use log::{info, warn};
use std::collections::HashSet;
use std::sync::mpsc::{self, Receiver, RecvTimeoutError};
use std::sync::{Arc, Mutex, OnceLock};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

pub struct MasterEntry(
    MasterFilesystem,
    Arc<MasterReplicationManager>,
    Option<Arc<EmbeddedTransfer>>,
);

/// A started master or worker: how to stop it and how to know it stopped.
struct RunningServer<S> {
    label: String,
    shutdown: S,
    done: Receiver<()>,
    thread: JoinHandle<()>,
}

#[derive(Default)]
struct RunningServers {
    masters: Vec<RunningServer<MasterShutdown>>,
    workers: Vec<RunningServer<WorkerShutdown>>,
    stopped: bool,
}

// A cluster of unit tests.
pub struct MiniCluster {
    // Cluster default configuration file
    pub cluster_conf: ClusterConf,
    pub master_conf: Vec<ClusterConf>,
    pub worker_conf: Vec<ClusterConf>,

    pub master_entries: DashMap<usize, MasterEntry>,
    // Retain the live stores so fault tests can remove a real replica, not just metadata.
    #[cfg(feature = "fault-injection")]
    pub worker_stores: DashMap<u32, BlockStore>,
    pub client_rt: Arc<Runtime>,
    // Every started server, so `stop` can shut them down and `Drop` can leave a
    // finished test with no cluster of its own still running.
    servers: Mutex<RunningServers>,
}

static RESERVED_TEST_PORTS: OnceLock<Mutex<HashSet<u16>>> = OnceLock::new();

impl MiniCluster {
    fn reserve_test_port() -> u16 {
        let ports = RESERVED_TEST_PORTS.get_or_init(|| Mutex::new(HashSet::new()));
        loop {
            // hold_available_port keeps the socket bound until RpcServer::run() calls
            // take_held_listener, preventing TOCTOU races across parallel nextest processes.
            let port = NetUtils::hold_available_port();
            let mut guard = ports.lock().unwrap();
            if guard.insert(port) {
                return port;
            }
            // Duplicate within this process: release the held listener and retry.
            NetUtils::take_held_listener(port);
        }
    }

    pub fn new(master_conf: Vec<ClusterConf>, worker_conf: Vec<ClusterConf>) -> Self {
        let client_rt = Arc::new(master_conf[0].client_rpc_conf().create_runtime());
        Self {
            cluster_conf: master_conf[0].clone(),
            master_conf,
            worker_conf,
            master_entries: Default::default(),
            #[cfg(feature = "fault-injection")]
            worker_stores: Default::default(),
            client_rt,
            servers: Mutex::new(RunningServers::default()),
        }
    }

    pub fn with_num(conf: &ClusterConf, master_num: u16, worker_num: u16) -> Self {
        let master_conf = Self::default_master_conf(conf, master_num);
        let worker_conf = Self::default_worker_conf(&master_conf[0], worker_num);
        let mut seen_ports = HashSet::new();
        let mut duplicates = vec![];
        for (index, item) in master_conf.iter().enumerate() {
            for (label, port) in [
                ("master-rpc", item.master.rpc_port),
                ("journal-rpc", item.journal.rpc_port),
                ("master-web", item.master.web_port),
            ] {
                if !seen_ports.insert(port) {
                    duplicates.push(format!("master[{index}]-{label}:{port}"));
                }
            }
        }
        for (index, item) in worker_conf.iter().enumerate() {
            for (label, port) in [
                ("worker-rpc", item.worker.rpc_port),
                ("worker-web", item.worker.web_port),
            ] {
                if !seen_ports.insert(port) {
                    duplicates.push(format!("worker[{index}]-{label}:{port}"));
                }
            }
        }
        Self::new(master_conf, worker_conf)
    }

    pub fn start_master(&self) {
        for (index, conf) in self.master_conf.iter().enumerate() {
            let master = Master::with_conf(conf.clone()).unwrap();
            // Take the stop handle before `block_on_start` consumes the master.
            let shutdown = master.shutdown_handle();
            self.master_entries.insert(
                index,
                MasterEntry(
                    master.get_fs(),
                    master.get_replication_manager(),
                    // The embedded transfer is built with the master but only
                    // starts once the RPC server listens, so the handle is valid
                    // from here on.
                    master.embedded_transfer(),
                ),
            );
            let (done_tx, done) = mpsc::channel();
            let thread = thread::spawn(move || {
                if let Err(e) = master.block_on_start() {
                    log::error!("mini cluster master failed to start: {}", e);
                    std::process::abort();
                }
                let _ = done_tx.send(());
            });
            self.servers.lock().unwrap().masters.push(RunningServer {
                label: format!("master[{index}]"),
                shutdown,
                done,
                thread,
            });
        }
    }

    pub fn start_worker(&self) {
        for conf in &self.worker_conf {
            let worker = Worker::with_conf(conf.clone()).unwrap();
            let shutdown = worker.shutdown_handle();
            #[cfg(feature = "fault-injection")]
            self.worker_stores.insert(
                worker.worker_id,
                worker.service().get_message_handler(None).store,
            );
            let worker_id = worker.worker_id;
            let (done_tx, done) = mpsc::channel();
            let thread = thread::spawn(move || {
                if let Err(e) = worker.block_on_start() {
                    log::error!("mini cluster worker failed to start: {}", e);
                    std::process::abort();
                }
                let _ = done_tx.send(());
            });
            self.servers.lock().unwrap().workers.push(RunningServer {
                label: format!("worker[{worker_id}]"),
                shutdown,
                done,
                thread,
            });
        }
    }

    /// Stops every server this cluster started and waits for its start thread.
    ///
    /// Workers stop first so they still unregister from a live master. The
    /// handles this cluster retained are dropped before the wait: they keep the
    /// filesystem and block-store graphs alive, and the servers cannot release
    /// their runtimes while those are held elsewhere. Idempotent.
    ///
    /// A server leaves the cluster only once its thread is joined, so a panic
    /// part-way through leaves the remainder for the next call — `Drop` makes
    /// one — instead of dropping handles whose threads still run.
    pub fn stop(&self) {
        if self
            .servers
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .stopped
        {
            return;
        }

        self.master_entries.clear();
        #[cfg(feature = "fault-injection")]
        self.worker_stores.clear();

        // Workers before masters: a worker's rpc shutdown hook unregisters it
        // from the master, and doing that against a stopped master turns a fast
        // goodbye into minutes of retries. Every server gets its own budget, so
        // one that spends all of it unregistering cannot leave the servers
        // behind it — masters included — with no time at all.
        while let Some(worker) = Self::take_next(&self.servers, |servers| &mut servers.workers) {
            worker.shutdown.shutdown();
            Self::await_stop(worker);
        }
        while let Some(master) = Self::take_next(&self.servers, |servers| &mut servers.masters) {
            master.shutdown.shutdown();
            Self::await_stop(master);
        }

        self.servers
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .stopped = true;
    }

    /// Takes the oldest server of one kind out of the cluster, if any is left.
    ///
    /// The lock is released before the server is stopped, and taken again per
    /// server, so a panic while stopping one cannot poison the way to the rest.
    fn take_next<S>(
        servers: &Mutex<RunningServers>,
        pick: impl FnOnce(&mut RunningServers) -> &mut Vec<RunningServer<S>>,
    ) -> Option<RunningServer<S>> {
        let mut guard = servers.lock().unwrap_or_else(|e| e.into_inner());
        let queue = pick(&mut guard);
        if queue.is_empty() {
            None
        } else {
            Some(queue.remove(0))
        }
    }

    /// Longest a `stop` waits for one server to return.
    const STOP_TIMEOUT: Duration = Duration::from_secs(30);

    fn await_stop<S>(server: RunningServer<S>) {
        let started = Instant::now();
        let expected = server.done.recv_timeout(Self::STOP_TIMEOUT);
        match expected {
            // The thread reported it returned, or dropped the sender by
            // unwinding: either way it is not running any more.
            Ok(()) | Err(RecvTimeoutError::Disconnected) => {
                let _ = server.thread.join();
            }
            Err(RecvTimeoutError::Timeout) => warn!(
                "mini cluster {} did not stop within {:?}",
                server.label,
                started.elapsed()
            ),
        }
    }

    pub fn start_cluster(&self) {
        self.start_master();

        // Wait for Master to be fully ready before starting Workers
        self.client_rt.block_on(self.wait_master_ready()).unwrap();

        // Add a small additional delay to ensure Master is fully stable
        std::thread::sleep(Duration::from_millis(500));

        self.start_worker();

        self.client_rt.block_on(self.wait_ready()).unwrap();
    }

    /// Wait for Master service to be fully ready (Raft Leader + RPC service started)
    async fn wait_master_ready(&self) -> FsResult<()> {
        let wait_time = LocalTime::mills() + 60 * 1000; // 60 second timeout
        let mut retry_count = 0;
        let mut rpc_connection_attempted = false;

        info!("Waiting for Master service to be ready");

        while LocalTime::mills() <= wait_time {
            retry_count += 1;

            // First check if any master is active by checking the master_fs
            let mut raft_leader_ready = false;
            for master_fs in self.master_entries.iter().map(|x| x.0.clone()) {
                if master_fs.master_monitor.is_active() {
                    raft_leader_ready = true;
                    break;
                }
            }

            if raft_leader_ready && !rpc_connection_attempted {
                info!("Raft leader elected, now checking RPC service availability...");
                rpc_connection_attempted = true;

                // Give RPC service a moment to fully initialize after Raft leader election
                tokio::time::sleep(Duration::from_millis(1000)).await;
            }

            if raft_leader_ready {
                // Additional check: try to create a simple RPC connection to verify the service is actually listening
                let conf = self.master_conf().client_rpc_conf();
                let addr = self.master_conf().master_addr();

                match RpcClient::with_raw(&addr, &conf).await {
                    Ok(_client) => {
                        info!("Master service is ready (Raft leader elected and RPC service listening), retry count: {}", retry_count);
                        return Ok(());
                    }
                    Err(_e) => {
                        if retry_count % 5 == 0 && rpc_connection_attempted {
                            // Log every 5 retries after first RPC attempt
                            info!("Raft leader ready but RPC service not yet available, continuing to wait... (attempt {})", retry_count);
                        }
                    }
                }
            } else if retry_count % 20 == 0 {
                // Log every 20 retries before Raft leader is ready
                info!(
                    "Waiting for Raft leader election... (attempt {})",
                    retry_count
                );
            }

            tokio::time::sleep(Duration::from_millis(500)).await;
        }

        err_box!("Master service failed to become ready within 60 seconds")
    }

    /// Wait for the entire cluster to be ready (all Workers registered)
    async fn wait_ready(&self) -> FsResult<()> {
        let fs = self.new_fs();
        let wait_time = LocalTime::mills() + 20 * 1000; // 20 second timeout
        let mut retry_count = 0;

        info!(
            "Waiting for all Workers to register, expected Worker count: {}",
            self.worker_conf.len()
        );

        while LocalTime::mills() <= wait_time {
            retry_count += 1;
            let info = match fs.get_filesystem_info().await {
                Ok(info) => info,
                Err(e) => {
                    return Err(e);
                }
            };
            if info.live_workers.len() == self.worker_conf.len() {
                info!(
                    "Cluster is ready, active Worker count: {}",
                    info.live_workers.len()
                );
                return Ok(());
            } else {
                if retry_count % 3 == 0 {
                    // Log every 3 retries
                    info!(
                        "Waiting for Worker registration... current: {}/{}, retry count: {}",
                        info.live_workers.len(),
                        self.worker_conf.len(),
                        retry_count
                    );
                }
                tokio::time::sleep(Duration::from_secs(1)).await;
            }
        }

        err_box!("Cluster failed to become ready within 20 seconds")
    }

    pub async fn master_client(&self) -> CommonResult<RpcClient> {
        let conf = self.master_conf().client_rpc_conf();
        let addr = self.master_conf().master_addr();
        let client = RpcClient::with_raw(&addr, &conf).await?;
        Ok(client)
    }

    pub fn master_conf(&self) -> &ClusterConf {
        &self.cluster_conf
    }

    pub fn new_fs(&self) -> CurvineFileSystem {
        CurvineFileSystem::with_rt(self.cluster_conf.clone(), self.client_rt.clone()).unwrap()
    }

    pub fn clone_client_rt(&self) -> Arc<Runtime> {
        self.client_rt.clone()
    }

    pub fn get_active_master_fs(&self) -> MasterFilesystem {
        self.master_entries
            .iter()
            .find(|x| x.0.master_monitor.is_active())
            .map(|x| x.0.clone())
            .unwrap()
    }

    pub fn get_active_master_replication_manager(&self) -> Arc<MasterReplicationManager> {
        self.master_entries
            .iter()
            .find(|x| x.0.master_monitor.is_active())
            .map(|x| x.1.clone())
            .unwrap()
    }

    /// Live worker count of the embedded transfer instance running in the active
    /// master, or `None` before its first cluster-snapshot refresh.
    ///
    /// Unlike the process-global `transfer_cluster_snapshot_live_workers` gauge
    /// this is scoped to this cluster, so a concurrent cluster cannot satisfy a
    /// wait on this one.
    pub fn embedded_transfer_snapshot_live_workers(&self) -> Option<usize> {
        self.master_entries
            .iter()
            .find(|x| x.0.master_monitor.is_active())
            .and_then(|x| x.2.clone())
            .and_then(|transfer| transfer.snapshot_live_workers())
    }

    // Create the default master node configuration.
    // Multiple masters can be created
    fn default_master_conf(conf: &ClusterConf, num: u16) -> Vec<ClusterConf> {
        let mut list = vec![];
        let mut journal_addrs = vec![];
        let mut master_addrs = vec![];
        for index in 0..num {
            let mut master = conf.clone();
            master.master.rpc_port = Self::reserve_test_port();
            master.journal.rpc_port = Self::reserve_test_port();
            master.master.web_port = Self::reserve_test_port();
            master.master.meta_dir = format!("{}/{}", master.master.meta_dir, index);
            master.journal.journal_dir = format!("{}/{}", master.journal.journal_dir, index);

            journal_addrs.push(RaftPeer::new(
                (index + 1) as NodeId,
                &master.journal.hostname,
                master.journal.rpc_port,
            ));

            master_addrs.push(InetAddr::new(
                &master.master.hostname,
                master.master.rpc_port,
            ));

            list.push(master);
        }

        for item in list.iter_mut() {
            item.journal.journal_addrs = journal_addrs.clone();
            item.client.master_addrs = master_addrs.clone();
            // Re-initialize configuration to ensure consistency
            // This ensures that string-based configs (like block_size_str) are properly parsed
            item.client
                .init()
                .expect("Failed to initialize client config");
            item.master
                .init()
                .expect("Failed to initialize master config");
            item.fuse.init().expect("Failed to initialize fuse config");
            item.job.init().expect("Failed to initialize job config");
            // Embedded transfer runs inside the master. Its duration fields are
            // derived from the `*_str` defaults by `init()`, so a MiniCluster
            // built from `ClusterConf::default()` must initialize it here;
            // otherwise the scheduler leases jobs for zero milliseconds.
            item.transfer
                .init()
                .expect("Failed to initialize transfer config");
        }

        list
    }

    pub fn default_worker_conf(conf: &ClusterConf, num: u16) -> Vec<ClusterConf> {
        let mut worker_conf = vec![];

        for index in 0..num {
            let mut worker = conf.clone();
            worker.worker.rpc_port = Self::reserve_test_port();
            worker.worker.web_port = Self::reserve_test_port();

            let mut dirs = vec![];
            for item in worker.worker.data_dir {
                dirs.push(format!("{}/{}", item, index));
            }
            worker.worker.data_dir = dirs;

            // Re-initialize configuration to ensure consistency
            // This ensures that string-based configs (like block_size_str) are properly parsed
            worker
                .client
                .init()
                .expect("Failed to initialize client config");
            worker
                .master
                .init()
                .expect("Failed to initialize master config");
            worker
                .fuse
                .init()
                .expect("Failed to initialize fuse config");
            worker.job.init().expect("Failed to initialize job config");

            worker_conf.push(worker)
        }

        worker_conf
    }
}

impl Default for MiniCluster {
    fn default() -> Self {
        Self::with_num(&ClusterConf::default(), 1, 1)
    }
}

/// A finished test's cluster is shut down instead of outliving it.
///
/// Without this every test in a binary left a full set of masters and workers
/// running, so file descriptors and threads grew with the number of tests and
/// the last one failed with "Too many open files" (#2689).
impl Drop for MiniCluster {
    fn drop(&mut self) {
        self.stop();
    }
}
