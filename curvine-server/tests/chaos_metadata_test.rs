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

//! Chaos test: 40 concurrent writers/readers while random masters are SIGKILLed.
//!
//! After the run every node is restarted once (so each one rebuilds its derived
//! metadata store from journal + snapshot), then the test checks:
//! - file contents read back from the cluster, unique inode ids, and no ghost
//!   paths that no writer recorded;
//! - replay warnings/errors in the master logs;
//! - each master's offline `sum_hash` after replaying its own journal.
//!
//! Marked ignored because it spawns real processes, kills them, and takes a
//! couple of minutes. Run with:
//!   cargo test -p curvine-server --test chaos_metadata_test -- --ignored --nocapture
//!
//! Set `CURVINE_CHAOS_BACKEND=openraft` to run the openraft journal backend;
//! the default is raft-rs.
//!
//! Set `CURVINE_WRITE_ACKS=leader|quorum` to select the openraft write
//! acknowledgement mode; the default is `leader`. In `quorum` mode the test
//! additionally requires that every acknowledged write survives.

#![cfg(target_os = "linux")]

use curvine_client_core::file::CurvineFileSystem;
use curvine_config::ClusterConf;
use curvine_core_error::CommonResult;
use curvine_fs_api::{Path as FsPath, RpcCode};
use curvine_proto::GetFilesystemInfoRequest;
use curvine_raft::conf::JournalConfExt;
use curvine_raft::raft::storage::{PeerStorage, RocksLogStorage};
use curvine_raft::raft::{RaftClient, RaftNode};
use curvine_rpc::client::RpcClient;
use curvine_rpc::message::{MessageBuilder, INIT_SEQ_ID};
use curvine_runtime::common::FileUtils;
use curvine_runtime::runtime::{RpcRuntime, Runtime};
use curvine_server::master::journal::{JournalLoader, JournalSystem};
use std::collections::{HashMap, HashSet};
use std::fs;
use std::io::{Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

const MASTERS: usize = 3;
const CLIENTS: usize = 40;
const CHAOS_SECS: u64 = 30;
const KILL_INTERVAL: Duration = Duration::from_secs(4);
const ROOT: &str = "/chaos";

struct TestDirectory(PathBuf);

impl Drop for TestDirectory {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

struct PortPool {
    held: Vec<TcpListener>,
    ports: Vec<u16>,
}

impl PortPool {
    fn new(count: usize) -> Self {
        let held = (0..count)
            .map(|_| TcpListener::bind(("127.0.0.1", 0)).unwrap())
            .collect::<Vec<_>>();
        let ports = held
            .iter()
            .map(|listener| listener.local_addr().unwrap().port())
            .collect();
        Self { held, ports }
    }

    fn release(&mut self) {
        self.held.clear();
    }
}

struct Node {
    name: String,
    conf: PathBuf,
    web_port: u16,
    log_path: PathBuf,
    started_at: Instant,
    child: Child,
}

impl Node {
    fn kill_now(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

impl Drop for Node {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

fn toml_path(path: &Path) -> String {
    path.to_string_lossy().replace('\\', "/")
}

fn raft_peers(ports: &[u16]) -> String {
    ports
        .iter()
        .enumerate()
        .map(|(i, port)| {
            format!(
                "{{ id = {}, hostname = \"127.0.0.1\", port = {} }}",
                i + 1,
                port
            )
        })
        .collect::<Vec<_>>()
        .join(", ")
}

fn master_addrs(ports: &[u16]) -> String {
    ports
        .iter()
        .map(|port| format!("{{ hostname = \"127.0.0.1\", port = {} }}", port))
        .collect::<Vec<_>>()
        .join(", ")
}

fn use_openraft() -> bool {
    std::env::var("CURVINE_CHAOS_BACKEND")
        .map(|value| value.eq_ignore_ascii_case("openraft"))
        .unwrap_or(false)
}

fn write_acks() -> &'static str {
    match std::env::var("CURVINE_WRITE_ACKS") {
        Ok(value) if value.eq_ignore_ascii_case("quorum") => "quorum",
        _ => "leader",
    }
}

fn use_quorum() -> bool {
    write_acks() == "quorum"
}

fn master_toml(
    dir: &Path,
    rpc_port: u16,
    web_port: u16,
    raft_port: u16,
    raft_ports: &[u16],
    master_ports: &[u16],
) -> String {
    let meta_dir = toml_path(&dir.join("meta"));
    let journal_dir = toml_path(&dir.join("journal"));
    let log_dir = toml_path(&dir.join("logs"));
    let backend = if use_openraft() {
        "backend = \"openraft\"\nopenraft_election_timeout_min_ms = 1000\nopenraft_election_timeout_max_ms = 2000\nopenraft_heartbeat_interval_ms = 200\nopenraft_heartbeat_min_interval_ms = 400"
    } else {
        "backend = \"raft-rs\""
    };
    let write_acks = write_acks();
    format!(
        r#"# Generated by chaos_metadata_test; three of these form one cluster.
format_master = false
cluster_id = "chaos"

[master]
hostname = "127.0.0.1"
rpc_port = {rpc_port}
web_port = {web_port}
meta_dir = "{meta_dir}"
io_threads = 4
worker_threads = 8
heartbeat_interval = "500ms"
log = {{ level = "info", log_dir = "{log_dir}", file_name = "master.log" }}

[journal]
enable = true
{backend}
write_acks = "{write_acks}"
hostname = "127.0.0.1"
rpc_port = {raft_port}
journal_dir = "{journal_dir}"
group_name = "chaos"
io_threads = 1
worker_threads = 2
raft_tick_interval_ms = 100
raft_heartbeat_tick = 1
raft_election_tick = 10
retry_interval_secs = 1
journal_addrs = [{peers}]

[client]
hostname = "127.0.0.1"
short_circuit = false
conn_retry_max_duration_ms = 0
conn_timeout_ms = 300
rpc_retry_max_duration_ms = 0
rpc_retry_min_sleep_ms = 10
rpc_retry_max_sleep_ms = 50
rpc_timeout_ms = 3000
master_addrs = [{masters}]
"#,
        peers = raft_peers(raft_ports),
        masters = master_addrs(master_ports),
    )
}

fn worker_toml(dir: &Path, rpc_port: u16, web_port: u16, master_ports: &[u16]) -> String {
    let data_dir = toml_path(&dir.join("data"));
    let log_dir = toml_path(&dir.join("logs"));
    format!(
        r#"# Generated by chaos_metadata_test.
format_worker = true
cluster_id = "chaos"

[worker]
hostname = "127.0.0.1"
rpc_port = {rpc_port}
web_port = {web_port}
data_dir = ["[DISK:20GB]{data_dir}"]
log = {{ level = "info", log_dir = "{log_dir}", file_name = "worker.log" }}

[client]
hostname = "127.0.0.1"
short_circuit = false
conn_retry_max_duration_ms = 0
conn_timeout_ms = 300
rpc_retry_max_duration_ms = 0
rpc_retry_min_sleep_ms = 10
rpc_retry_max_sleep_ms = 50
rpc_timeout_ms = 3000
master_addrs = [{masters}]
"#,
        masters = master_addrs(master_ports),
    )
}

fn spawn_node(
    name: String,
    service: &str,
    conf: &Path,
    log_path: &Path,
    web_port: u16,
    append: bool,
) -> Node {
    let log = fs::OpenOptions::new()
        .create(true)
        .write(true)
        .append(append)
        .truncate(!append)
        .open(log_path)
        .unwrap();
    let err = log.try_clone().unwrap();
    let child = Command::new(env!("CARGO_BIN_EXE_curvine-server"))
        .args(["--service", service, "--conf"])
        .arg(conf)
        .env_remove("CURVINE_MASTER_HOSTNAME")
        .env_remove("CURVINE_JOURNAL_HOSTNAME")
        .env_remove("CURVINE_WORKER_HOSTNAME")
        .env_remove("CURVINE_CLIENT_HOSTNAME")
        .env_remove("CURVINE_TRANSFER_HOSTNAME")
        .env_remove("CURVINE_CONF_FILE")
        .stdin(Stdio::null())
        .stdout(Stdio::from(log))
        .stderr(Stdio::from(err))
        .spawn()
        .unwrap();
    Node {
        name,
        conf: conf.to_path_buf(),
        web_port,
        log_path: log_path.to_path_buf(),
        started_at: Instant::now(),
        child,
    }
}

fn can_connect(port: u16) -> bool {
    TcpStream::connect_timeout(
        &SocketAddr::from(([127, 0, 0, 1], port)),
        Duration::from_millis(300),
    )
    .is_ok()
}

fn wait_port(port: u16, what: &str, timeout: Duration) {
    let deadline = Instant::now() + timeout;
    while Instant::now() < deadline {
        if can_connect(port) {
            return;
        }
        thread::sleep(Duration::from_millis(100));
    }
    panic!("{what} never listened on 127.0.0.1:{port} within {timeout:?}");
}

fn http_get(port: u16, path: &str) -> Option<(u16, String)> {
    let mut stream = TcpStream::connect_timeout(
        &SocketAddr::from(([127, 0, 0, 1], port)),
        Duration::from_millis(500),
    )
    .ok()?;
    stream
        .set_read_timeout(Some(Duration::from_secs(20)))
        .ok()?;
    stream
        .set_write_timeout(Some(Duration::from_secs(20)))
        .ok()?;
    stream
        .write_all(
            format!("GET {path} HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: close\r\n\r\n")
                .as_bytes(),
        )
        .ok()?;
    let mut raw = Vec::new();
    stream.read_to_end(&mut raw).ok()?;
    let text = String::from_utf8_lossy(&raw).into_owned();
    let status = text.split_whitespace().nth(1)?.parse::<u16>().ok()?;
    let body = text
        .split_once("\r\n\r\n")
        .map(|(_, body)| body.to_string())
        .unwrap_or_default();
    Some((status, body))
}

fn metric_value(body: &str, name: &str) -> Option<i64> {
    for line in body.lines() {
        let line = line.trim();
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        let Some((head, value)) = line.rsplit_once(' ') else {
            continue;
        };
        let key = head.split('{').next().unwrap_or(head).trim();
        if key == name {
            return value.trim().parse().ok();
        }
    }
    None
}

fn watermarks(port: u16) -> Option<(i64, i64)> {
    let (status, body) = http_get(port, "/metrics")?;
    if status != 200 {
        return None;
    }
    Some((
        metric_value(&body, "journal_applied")?,
        metric_value(&body, "journal_committed")?,
    ))
}

async fn leader_index(confs: &[ClusterConf]) -> Option<usize> {
    for (index, conf) in confs.iter().enumerate() {
        let Ok(rpc) =
            RpcClient::with_raw(&conf.client.master_addrs[index], &conf.client_rpc_conf()).await
        else {
            continue;
        };
        let request = MessageBuilder::new_rpc(RpcCode::GetFilesystemInfo)
            .seq_id(INIT_SEQ_ID)
            .proto_header(GetFilesystemInfoRequest::default())
            .build();
        if let Ok(response) = rpc.timeout_rpc(Duration::from_secs(2), request).await {
            if response.is_success() {
                return Some(index);
            }
        }
    }
    None
}

async fn wait_leader(confs: &[ClusterConf], timeout: Duration) -> usize {
    let deadline = Instant::now() + timeout;
    loop {
        if let Some(index) = leader_index(confs).await {
            return index;
        }
        assert!(Instant::now() < deadline, "no master became leader");
        tokio::time::sleep(Duration::from_millis(150)).await;
    }
}

async fn wait_worker(fs: &CurvineFileSystem, timeout: Duration, log_path: &Path) {
    let deadline = Instant::now() + timeout;
    let mut last_error: String;
    loop {
        last_error = match fs.get_filesystem_info().await {
            Ok(info) if !info.live_workers.is_empty() => return,
            Ok(info) => format!("live_workers={}", info.live_workers.len()),
            Err(error) => error.to_string(),
        };
        if Instant::now() >= deadline {
            panic!(
                "worker never registered: {last_error}\n--- worker log tail ---\n{}",
                tail(log_path, 60)
            );
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
}

fn tail(path: &Path, lines: usize) -> String {
    let text = fs::read_to_string(path).unwrap_or_default();
    let all = text.lines().collect::<Vec<_>>();
    all[all.len().saturating_sub(lines)..].join("\n")
}

/// Require all masters to report the same applied index for several samples.
/// Returns false if the metrics endpoint never gave a stable answer.
async fn wait_converged(web_ports: &[u16], timeout: Duration) -> bool {
    let deadline = Instant::now() + timeout;
    let mut streak = 0;
    let mut last = String::from("<none>");
    while Instant::now() < deadline {
        let samples: Vec<_> = web_ports.iter().map(|port| watermarks(*port)).collect();
        if samples.iter().all(|sample| sample.is_some()) {
            let applied: Vec<i64> = samples.iter().map(|sample| sample.unwrap().0).collect();
            last = format!("{applied:?}");
            if applied.windows(2).all(|window| window[0] == window[1]) {
                streak += 1;
                if streak >= 4 {
                    return true;
                }
            } else {
                streak = 0;
            }
        } else {
            streak = 0;
        }
        tokio::time::sleep(Duration::from_millis(300)).await;
    }
    println!("warning: watermarks did not converge; last applied: {last}");
    false
}

fn cluster_config() -> (
    TestDirectory,
    Vec<ClusterConf>,
    Vec<PathBuf>,
    Vec<u16>,
    Vec<u16>,
) {
    let mut pool = PortPool::new(3 * MASTERS + 2);
    let master_rpc = pool.ports[0..MASTERS].to_vec();
    let master_web = pool.ports[MASTERS..2 * MASTERS].to_vec();
    let raft = pool.ports[2 * MASTERS..3 * MASTERS].to_vec();
    let worker_rpc = pool.ports[3 * MASTERS];
    let worker_web = pool.ports[3 * MASTERS + 1];
    pool.release();

    let root = TestDirectory(std::env::temp_dir().join(format!(
        "curvine-chaos-{}-{}",
        std::process::id(),
        master_rpc[0]
    )));
    fs::create_dir_all(&root.0).unwrap();

    let mut confs = Vec::new();
    let mut conf_paths = Vec::new();
    for index in 0..MASTERS {
        let dir = root.0.join(format!("master-{index}"));
        fs::create_dir_all(dir.join("logs")).unwrap();
        let conf = dir.join("curvine-cluster.toml");
        fs::write(
            &conf,
            master_toml(
                &dir,
                master_rpc[index],
                master_web[index],
                raft[index],
                &raft,
                &master_rpc,
            ),
        )
        .unwrap();
        confs.push(ClusterConf::from(conf.to_str().unwrap()).unwrap());
        conf_paths.push(conf);
    }

    let worker_dir = root.0.join("worker");
    fs::create_dir_all(worker_dir.join("logs")).unwrap();
    let worker_conf = worker_dir.join("curvine-cluster.toml");
    fs::write(
        &worker_conf,
        worker_toml(&worker_dir, worker_rpc, worker_web, &master_rpc),
    )
    .unwrap();

    (root, confs, conf_paths, master_web, raft)
}

struct WriterStats {
    expected: HashMap<String, String>,
    verified: HashMap<String, String>,
    attempted: HashSet<String>,
    writes: u64,
    read_back: u64,
    read_errors: u64,
    immediate_truncated: u64,
    corruptions: u64,
}

async fn retry<T, F, Fut>(deadline: Instant, mut op: F) -> Option<T>
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = Result<T, curvine_error::FsError>>,
{
    loop {
        match op().await {
            Ok(value) => return Some(value),
            Err(_) if Instant::now() < deadline => {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
            Err(_) => return None,
        }
    }
}

async fn run_writer(fs: CurvineFileSystem, task: usize, deadline: Instant) -> WriterStats {
    let mut stats = WriterStats {
        expected: HashMap::new(),
        verified: HashMap::new(),
        attempted: HashSet::new(),
        writes: 0,
        read_back: 0,
        read_errors: 0,
        immediate_truncated: 0,
        corruptions: 0,
    };
    let dir = format!("{ROOT}/t{task:02}");
    let dir_path = FsPath::from_str(&dir).unwrap();
    if retry(Instant::now() + Duration::from_secs(10), || {
        fs.mkdir(&dir_path, true)
    })
    .await
    .is_none()
    {
        return stats;
    }

    let mut seq = 0u64;
    while Instant::now() < deadline {
        seq += 1;
        let path = format!("{dir}/f{seq:06}");
        let content = format!("task-{task:02}-seq-{seq:06}-{}", "x".repeat(48));
        let path_obj = FsPath::from_str(&path).unwrap();
        stats.attempted.insert(path.clone());
        if retry(Instant::now() + Duration::from_secs(5), || {
            fs.write_string(&path_obj, &content)
        })
        .await
        .is_none()
        {
            tokio::time::sleep(Duration::from_millis(10)).await;
            continue;
        }
        stats.writes += 1;
        stats.expected.insert(path.clone(), content.clone());

        match retry(Instant::now() + Duration::from_secs(5), || {
            fs.read_string(&path_obj)
        })
        .await
        {
            Some(read) if read == content => {
                stats.read_back += 1;
                stats.verified.insert(path.clone(), content.clone());
            }
            Some(read) => {
                if content.starts_with(&read) || read.starts_with(&content) {
                    stats.immediate_truncated += 1;
                } else {
                    stats.corruptions += 1;
                    if stats.corruptions <= 5 {
                        println!(
                            "immediate content mismatch {path}: expected {} bytes / {:?}, read {} bytes / {:?}",
                            content.len(),
                            &content[..content.len().min(32)],
                            read.len(),
                            &read[..read.len().min(32)]
                        );
                    }
                }
            }
            None => stats.read_errors += 1,
        }

        if seq.is_multiple_of(20) {
            tokio::task::yield_now().await;
        }
    }
    stats
}

struct Rng(u64);

impl Rng {
    fn new(seed: u64) -> Self {
        Self(seed.max(1))
    }

    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }
}

fn start_killer(nodes: Arc<Mutex<Vec<Node>>>, stop: Arc<AtomicBool>) -> thread::JoinHandle<()> {
    thread::spawn(move || {
        let seed = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos() as u64
            ^ std::process::id() as u64;
        let mut rng = Rng::new(seed);
        let mut last = usize::MAX;
        while !stop.load(Ordering::Relaxed) {
            let mut waited = Duration::ZERO;
            while waited < KILL_INTERVAL {
                if stop.load(Ordering::Relaxed) {
                    return;
                }
                thread::sleep(Duration::from_millis(100));
                waited += Duration::from_millis(100);
            }

            let mut guard = nodes.lock().unwrap();
            let candidates: Vec<usize> = (0..guard.len())
                .filter(|index| {
                    *index != last && guard[*index].started_at.elapsed() >= Duration::from_secs(3)
                })
                .collect();
            if candidates.is_empty() {
                continue;
            }
            let index = candidates[(rng.next() as usize) % candidates.len()];
            let name = guard[index].name.clone();
            let conf = guard[index].conf.clone();
            let log_path = guard[index].log_path.clone();
            let web_port = guard[index].web_port;
            println!("chaos: SIGKILL {name}");
            guard[index].kill_now();
            guard[index] = spawn_node(name, "master", &conf, &log_path, web_port, true);
            last = index;
        }
    })
}

fn restart_all(nodes: &Arc<Mutex<Vec<Node>>>) {
    let mut guard = nodes.lock().unwrap();
    let specs: Vec<(String, PathBuf, PathBuf, u16)> = guard
        .iter()
        .map(|node| {
            (
                node.name.clone(),
                node.conf.clone(),
                node.log_path.clone(),
                node.web_port,
            )
        })
        .collect();
    for node in guard.iter_mut() {
        node.kill_now();
    }
    let restarted = specs
        .into_iter()
        .map(|(name, conf, log_path, web_port)| {
            spawn_node(name, "master", &conf, &log_path, web_port, true)
        })
        .collect();
    *guard = restarted;
}

fn install_snapshot(conf: &ClusterConf, js: &JournalSystem, voters: Vec<u64>) -> CommonResult<u64> {
    let rt = conf.journal.create_runtime();
    let id = conf.journal.node_id()?;
    let client = RaftClient::from_conf(rt.clone(), &conf.journal);
    let storage = PeerStorage::new(
        rt.clone(),
        id,
        js.log_store(),
        js.journal_loader(),
        client,
        &conf.journal,
    );
    let applied = rt
        .block_on(RaftNode::<RocksLogStorage, JournalLoader>::install_snapshot(&storage, voters))?;
    Ok(applied)
}

struct NodeState {
    applied: u64,
    hash: u128,
    dirs: i64,
    files: i64,
    last_inode_id: i64,
}

fn offline_state(conf: &ClusterConf) -> CommonResult<NodeState> {
    let js = match JournalSystem::from_conf(conf) {
        Ok(js) => js,
        Err(error) if error.to_string().contains("invalid master data") => {
            println!(
                "note: discarding an invalid metadata dir before replay: {}",
                conf.db_conf().data_dir
            );
            FileUtils::delete_path(&conf.db_conf().data_dir, true)?;
            JournalSystem::from_conf(conf)?
        }
        Err(error) => return Err(error.into()),
    };
    // openraft restores its snapshot and committed tail while building the
    // state machine inside `JournalSystem::from_conf`; raft-rs needs the
    // explicit install/replay driver.
    let applied = if use_openraft() {
        0
    } else {
        install_snapshot(conf, &js, (1..=MASTERS as u64).collect())?
    };
    let fs = js.fs();
    let hash = fs.sum_hash()?;
    let (dirs, files) = fs.get_file_counts();
    let last_inode_id = fs.last_inode_id();
    js.shutdown();
    Ok(NodeState {
        applied,
        hash,
        dirs,
        files,
        last_inode_id,
    })
}

fn scan_log(path: &Path) -> (usize, usize, Vec<String>) {
    let text = fs::read_to_string(path).unwrap_or_default();
    let mut hits = 0;
    let mut fatal = 0;
    let mut samples = Vec::new();
    for line in text.lines() {
        let line = line.trim();
        if !(line.contains("WARN") || line.contains("ERROR") || line.contains("panicked")) {
            continue;
        }
        let relevant = [
            "replay",
            "journal",
            "apply",
            "metadata invariant",
            "gap",
            "inconsistent",
            "snapshot",
            "fatal",
            "abort",
            "panicked",
        ]
        .iter()
        .any(|key| line.contains(key));
        if !relevant {
            continue;
        }
        let expected_noise = [
            "send message error",
            "Connection refused",
            "leader_not_ready",
            "not leader",
            "election",
            "heartbeat",
        ];
        if expected_noise.iter().any(|key| line.contains(key)) {
            continue;
        }
        hits += 1;
        if fatal_log_line(line) {
            fatal += 1;
        }
        if samples.len() < 10 {
            samples.push(line.to_string());
        }
    }
    (hits, fatal, samples)
}

fn fatal_log_line(line: &str) -> bool {
    [
        "fatal journal apply",
        "journal replay gap",
        "metadata invariant broken",
        "panicked",
    ]
    .iter()
    .any(|key| line.contains(key))
}

#[test]
#[ignore = "chaos: 3 masters, 40 clients, random SIGKILLs; run explicitly"]
fn chaos_40_clients_random_master_kills_preserve_metadata() {
    let (root, confs, conf_paths, web_ports, _raft_ports) = cluster_config();
    let rt = Arc::new(Runtime::new("chaos-metadata", 4, 8));

    let nodes = Arc::new(Mutex::new(Vec::new()));
    for (index, conf_path) in conf_paths.iter().enumerate() {
        let log_path = root.0.join(format!("master-{index}/logs/master.log"));
        let node = spawn_node(
            format!("master-{index}"),
            "master",
            conf_path,
            &log_path,
            web_ports[index],
            false,
        );
        nodes.lock().unwrap().push(node);
    }

    let worker_conf = root.0.join("worker/curvine-cluster.toml");
    let worker_log = root.0.join("worker/logs/worker.log");
    for port in &web_ports {
        wait_port(*port, "master web", Duration::from_secs(120));
    }

    let summary = rt.block_on(async {
        let leader = wait_leader(&confs, Duration::from_secs(120)).await;
        println!("initial leader: master-{leader}");

        let fs = CurvineFileSystem::with_rt(confs[0].clone(), rt.clone()).unwrap();
        // The worker exits when no master answers its registration, so start it
        // only after a leader can serve RPCs.
        let _worker = spawn_node(
            "worker-0".to_string(),
            "worker",
            &worker_conf,
            &worker_log,
            0,
            false,
        );
        wait_worker(&fs, Duration::from_secs(60), &worker_log).await;
        println!("worker registered");

        let stop = Arc::new(AtomicBool::new(false));
        let killer = start_killer(nodes.clone(), stop.clone());

        let deadline = Instant::now() + Duration::from_secs(CHAOS_SECS);
        let mut writers = tokio::task::JoinSet::new();
        for task in 0..CLIENTS {
            let fs = fs.clone();
            writers.spawn(async move { run_writer(fs, task, deadline).await });
        }

        let mut stats = Vec::new();
        while let Some(result) = writers.join_next().await {
            stats.push(result.unwrap());
        }
        stop.store(true, Ordering::Relaxed);
        killer.join().unwrap();

        // Restart every master once: each one now rebuilds its derived store
        // from journal + snapshot before serving the final verification.
        println!("chaos: restarting every master");
        restart_all(&nodes);
        for port in &web_ports {
            wait_port(*port, "restarted master web", Duration::from_secs(120));
        }
        wait_leader(&confs, Duration::from_secs(120)).await;
        wait_worker(&fs, Duration::from_secs(60), &worker_log).await;
        tokio::time::sleep(Duration::from_secs(3)).await;
        wait_converged(&web_ports, Duration::from_secs(90)).await;

        // ---- client-side metadata checks ---------------------------------
        let verifier = CurvineFileSystem::with_rt(confs[0].clone(), rt.clone()).unwrap();
        let mut expected: HashMap<String, String> = HashMap::new();
        let mut verified: HashMap<String, String> = HashMap::new();
        let mut attempted: HashSet<String> = HashSet::new();
        let (mut writes, mut read_back, mut read_errors, mut corruptions, mut immediate_truncated) =
            (0, 0, 0, 0, 0);
        for stat in stats {
            writes += stat.writes;
            read_back += stat.read_back;
            read_errors += stat.read_errors;
            corruptions += stat.corruptions;
            immediate_truncated += stat.immediate_truncated;
            expected.extend(stat.expected);
            verified.extend(stat.verified);
            attempted.extend(stat.attempted);
        }

        let mut missing = 0u64;
        let mut status_errors = 0u64;
        let mut ids = HashSet::new();
        let mut duplicate_ids = 0u64;
        let mut content_mismatch = 0u64;
        let mut truncated_content = 0u64;
        let mut partial_content = 0u64;
        let mut final_read_errors = 0u64;
        for (path, content) in &expected {
            let path_obj = FsPath::from_str(path).unwrap();
            let mut status = None;
            let mut last_error = None;
            let status_deadline = Instant::now() + Duration::from_secs(5);
            loop {
                match verifier.get_status(&path_obj).await {
                    Ok(value) => {
                        status = Some(value);
                        break;
                    }
                    Err(error) => {
                        let not_found = error.to_string().contains("not found");
                        last_error = Some(error);
                        if not_found || Instant::now() >= status_deadline {
                            break;
                        }
                        tokio::time::sleep(Duration::from_millis(50)).await;
                    }
                }
            }

            match status {
                Some(status) => {
                    if !ids.insert(status.id) {
                        duplicate_ids += 1;
                        println!("duplicate inode id {} at {path}", status.id);
                    }
                    match retry(Instant::now() + Duration::from_secs(5), || {
                        verifier.read_string(&path_obj)
                    })
                    .await
                    {
                        Some(read) if read == *content => {}
                        Some(read) => {
                            let prefix = content.starts_with(&read) || read.starts_with(content);
                            if prefix {
                                if verified.contains_key(path) {
                                    truncated_content += 1;
                                    if truncated_content <= 5 {
                                        println!(
                                            "truncated {path}: expected {} bytes, read {} bytes",
                                            content.len(),
                                            read.len()
                                        );
                                    }
                                } else {
                                    partial_content += 1;
                                }
                            } else {
                                content_mismatch += 1;
                                if content_mismatch <= 10 {
                                    let expected_prefix = &content[..content.len().min(32)];
                                    let actual_prefix = &read[..read.len().min(32)];
                                    println!(
                                        "content mismatch {path}: expected {} bytes / {expected_prefix:?}, read {} bytes / {actual_prefix:?}",
                                        content.len(),
                                        read.len()
                                    );
                                }
                            }
                        }
                        None => final_read_errors += 1,
                    }
                }
                None => {
                    if last_error
                        .as_ref()
                        .is_some_and(|error| error.to_string().contains("not found"))
                    {
                        missing += 1;
                    } else {
                        status_errors += 1;
                        if status_errors <= 5 {
                            println!(
                                "status error at {path}: {}",
                                last_error
                                    .as_ref()
                                    .map(ToString::to_string)
                                    .unwrap_or_default()
                            );
                        }
                    }
                }
            }
        }

        let mut unconfirmed = 0u64;
        let mut ghost = 0u64;
        for task in 0..CLIENTS {
            let dir = format!("{ROOT}/t{task:02}");
            let dir_path = FsPath::from_str(&dir).unwrap();
            let Ok(list) = verifier.list_status(&dir_path).await else {
                continue;
            };
            for status in list {
                if status.is_dir {
                    continue;
                }
                let path = format!("{dir}/{}", status.name);
                if expected.contains_key(&path) {
                    continue;
                }
                if attempted.contains(&path) {
                    // The request reached the master but its reply was lost
                    // with the leader; the outcome is genuinely unknown.
                    unconfirmed += 1;
                    if unconfirmed <= 5 {
                        println!("unconfirmed write (reply lost): {path}");
                    }
                } else {
                    ghost += 1;
                    if ghost <= 10 {
                        println!("ghost path no writer attempted: {path}");
                    }
                }
            }
        }

        let present = expected.len() as u64 - missing;
        println!(
            "writers: {} files recorded, {} read back, {} present, {} missing (allowed loss), {} transient read errors, {} final read errors, {} corruptions, {} immediate truncated (allowed loss), {} truncated (allowed loss), {} partial (allowed loss)",
            expected.len(),
            read_back,
            present,
            missing,
            read_errors,
            final_read_errors,
            corruptions + content_mismatch,
            immediate_truncated,
            truncated_content,
            partial_content
        );

        // ---- replay log scan ---------------------------------------------
        let mut fatal = 0usize;
        let mut warn_hits = 0usize;
        for index in 0..MASTERS {
            let path = root.0.join(format!("master-{index}/logs/master.log"));
            let (hits, fatal_node, samples) = scan_log(&path);
            warn_hits += hits;
            println!("master-{index}: {hits} replay-related WARN/ERROR lines");
            for sample in &samples {
                println!("  {sample}");
            }
            fatal += fatal_node;
        }
        println!(
            "metadata checks: duplicate_ids={duplicate_ids}, status_errors={status_errors}, unconfirmed_writes={unconfirmed}, ghost_paths={ghost}, fatal_logs={fatal}"
        );

        // ---- offline replay of each node ---------------------------------
        // Every master must be stopped before its RocksDB is opened offline.
        {
            let mut guard = nodes.lock().unwrap();
            for node in guard.iter_mut() {
                node.kill_now();
            }
        }
        let mut states = Vec::new();
        {
            // `offline_state` creates its own runtime and calls block_on; that
            // cannot run inside this async context, so replay on a plain thread.
            let confs = confs.clone();
            let states_result = thread::spawn(move || {
                confs
                    .iter()
                    .map(|conf| offline_state(conf).map_err(|error| error.to_string()))
                    .collect::<Vec<Result<NodeState, String>>>()
            })
            .join()
            .expect("offline replay thread panicked");
            for (index, state) in states_result.into_iter().enumerate() {
                let state = state.unwrap_or_else(|error| panic!("offline replay failed: {error}"));
                println!(
                    "master-{index}: applied={} dirs={} files={} last_inode_id={} sum_hash={:032x}",
                    state.applied, state.dirs, state.files, state.last_inode_id, state.hash
                );
                states.push(state);
            }
        }
        let hashes: HashSet<u128> = states.iter().map(|state| state.hash).collect();
        let counts: HashSet<(i64, i64)> =
            states.iter().map(|state| (state.dirs, state.files)).collect();

        assert_eq!(corruptions + content_mismatch, 0, "file content diverged");
        assert_eq!(duplicate_ids, 0, "duplicate inode ids");
        assert_eq!(status_errors, 0, "status lookups failed");
        assert_eq!(ghost, 0, "cluster contains paths no writer attempted");
        assert_eq!(fatal, 0, "fatal replay/apply log lines found");
        assert_eq!(
            warn_hits, 0,
            "unexpected replay/apply WARN/ERROR lines in master logs"
        );
        assert_eq!(hashes.len(), 1, "masters disagree on metadata after replay");
        assert_eq!(counts.len(), 1, "masters disagree on file/dir counts");
        assert!(present > 0, "the cluster served no writes at all");
        if use_quorum() {
            assert_eq!(missing, 0, "quorum-acknowledged writes were lost");
            assert_eq!(
                final_read_errors, 0,
                "quorum-acknowledged writes failed the final read"
            );
            assert_eq!(
                truncated_content + partial_content,
                0,
                "quorum-acknowledged writes were truncated after recovery"
            );
        }

        (writes, present, missing, read_errors + final_read_errors)
    });

    println!(
        "chaos summary: writes={}, present={}, missing={}, read_errors={}",
        summary.0, summary.1, summary.2, summary.3
    );

    drop(nodes);
    drop(root);
}
