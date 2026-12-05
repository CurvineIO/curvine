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

//! Drive [`ConcurrencyController`] and several simulated workers against one
//! shared HTTP byte source.
//!
//! `inflight_probe` shows what one worker's gate does. This harness asks the
//! cluster question: K workers behind one egress, a central dispatcher, and
//! either
//!
//! * `--mode local`: every worker probes its own budget and the dispatcher
//!   fills worker queues round-robin (the behaviour without a controller), or
//! * `--mode global`: one controller owns the budget, hands out quotas and
//!   gates the dispatcher.
//!
//! The byte source is the dummy S3 server kept with the experiment notes; its
//! slots, overflow behaviour and global rate can be changed at runtime, so a
//! scenario is a command line:
//!
//!   cargo run --release -p curvine-data-transfer --example global_probe -- \
//!     --url 'http://dummy-s3:19000/64M:100000,ttfb=20ms' --file-size-mb 64 \
//!     --mode global --workers 8 --duration-secs 180 --out results/s1-global
//!
//! Every run writes `timeline.csv` (one row per second) and `summary.json`.

use curvine_data_transfer::concurrency::{
    ConcurrencyController, ControllerConf, Dispatch, TaskPrice, WorkerUsage, UNLIMITED_STREAMS,
};
use curvine_data_transfer::worker::task::{InflightBytesGate, ProbePolicy};
use futures::stream::{self, StreamExt};
use std::collections::{HashSet, VecDeque};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, RwLock};
use std::time::{Duration, Instant};
use tokio::sync::{Notify, Semaphore};

const MIB: f64 = 1024.0 * 1024.0;
/// The transfer scheduler's tick.
const DISPATCH_TICK: Duration = Duration::from_millis(200);
const NO_STREAM_LIMIT: i64 = i64::MAX / 4;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Mode {
    Local,
    Global,
}

#[derive(Debug, Clone)]
struct Event {
    at: Duration,
    kind: String,
    arg: String,
}

#[derive(Debug, Clone)]
struct Args {
    url: String,
    mode: Mode,
    workers: usize,
    files: usize,
    start_index: usize,
    file_size: i64,
    chunk: i64,
    concurrent: usize,
    task_limit: usize,
    queue_limit: usize,
    duration: Duration,
    out: PathBuf,
    label: String,
    // global mode
    min_bytes: i64,
    max_bytes: i64,
    max_connections: i64,
    max_bandwidth: u64,
    min_stream_rate: u64,
    probe_window: Duration,
    sync_interval: Duration,
    // local mode
    local_min: i64,
    local_max: i64,
    local_window: Duration,
    server_set: Vec<String>,
    events: Vec<Event>,
    /// Submit a one-file job this often and measure how long it waits.
    probe_job_every: Option<Duration>,
    probe_job_size: i64,
}

impl Args {
    fn parse() -> Self {
        let mut args = Args {
            url: "http://127.0.0.1:19000/64M:100000".to_string(),
            mode: Mode::Global,
            workers: 8,
            files: 100_000,
            start_index: 0,
            file_size: 0,
            chunk: 4 * 1024 * 1024,
            concurrent: 4,
            task_limit: 1024,
            queue_limit: 64,
            duration: Duration::from_secs(120),
            out: PathBuf::from("global-probe-results"),
            label: String::new(),
            min_bytes: 64 * 1024 * 1024,
            max_bytes: 64 * 1024 * 1024 * 1024,
            max_connections: 0,
            max_bandwidth: 0,
            min_stream_rate: 0,
            probe_window: Duration::from_secs(10),
            sync_interval: Duration::from_secs(1),
            local_min: 16 * 1024 * 1024,
            local_max: 8 * 1024 * 1024 * 1024,
            local_window: Duration::from_secs(2),
            server_set: Vec::new(),
            events: Vec::new(),
            probe_job_every: None,
            probe_job_size: 1024 * 1024,
        };
        let mib = |v: String| (v.parse::<f64>().unwrap() * MIB) as i64;
        let mut it = std::env::args().skip(1);
        while let Some(arg) = it.next() {
            let mut value = || {
                it.next()
                    .unwrap_or_else(|| panic!("missing value for {arg}"))
            };
            match arg.as_str() {
                "--url" => args.url = value(),
                "--mode" => {
                    args.mode = match value().as_str() {
                        "local" => Mode::Local,
                        "global" => Mode::Global,
                        other => panic!("unknown mode {other}"),
                    }
                }
                "--workers" => args.workers = value().parse().unwrap(),
                "--files" => args.files = value().parse().unwrap(),
                "--start-index" => args.start_index = value().parse().unwrap(),
                "--file-size-mb" => args.file_size = mib(value()),
                "--chunk-mb" => args.chunk = mib(value()),
                "--concurrent" => args.concurrent = value().parse().unwrap(),
                "--task-limit" => args.task_limit = value().parse().unwrap(),
                "--queue-limit" => args.queue_limit = value().parse().unwrap(),
                "--duration-secs" => args.duration = Duration::from_secs(value().parse().unwrap()),
                "--out" => args.out = PathBuf::from(value()),
                "--label" => args.label = value(),
                "--min-mb" => args.min_bytes = mib(value()),
                "--max-mb" => args.max_bytes = mib(value()),
                "--max-connections" => args.max_connections = value().parse().unwrap(),
                "--max-bandwidth-mb" => args.max_bandwidth = mib(value()) as u64,
                "--min-stream-rate-mb" => args.min_stream_rate = mib(value()) as u64,
                "--probe-window-secs" => {
                    args.probe_window = Duration::from_secs_f64(value().parse().unwrap())
                }
                "--sync-ms" => args.sync_interval = Duration::from_millis(value().parse().unwrap()),
                "--local-min-mb" => args.local_min = mib(value()),
                "--local-max-mb" => args.local_max = mib(value()),
                "--local-window-secs" => {
                    args.local_window = Duration::from_secs_f64(value().parse().unwrap())
                }
                "--server-set" => args.server_set.push(value()),
                "--event" => {
                    // <seconds>:<kind>[:<arg>], e.g. 60:set:global_rate/20MB/s,
                    // 60:restart-controller, 60:silence:3, 90:unsilence:3
                    let raw = value();
                    let mut parts = raw.splitn(3, ':');
                    let at = parts.next().unwrap().parse::<f64>().unwrap();
                    args.events.push(Event {
                        at: Duration::from_secs_f64(at),
                        kind: parts.next().expect("event kind").to_string(),
                        arg: parts.next().unwrap_or_default().to_string(),
                    });
                }
                "--probe-job-every-secs" => {
                    args.probe_job_every = Some(Duration::from_secs_f64(value().parse().unwrap()))
                }
                "--probe-job-size-mb" => args.probe_job_size = mib(value()),
                other => panic!("unknown argument {other}"),
            }
        }
        if args.label.is_empty() {
            args.label = args
                .out
                .file_name()
                .map(|name| name.to_string_lossy().to_string())
                .unwrap_or_default();
        }
        args
    }
}

#[derive(Debug, Clone)]
struct Task {
    index: usize,
    size: i64,
    price: TaskPrice,
    /// A one-file job submitted next to the bulk job.
    probe_job: bool,
    submitted: Instant,
}

#[derive(Default)]
struct Shared {
    completed_bytes: AtomicU64,
    completed_files: AtomicU64,
    dispatched: AtomicU64,
    blocked: AtomicU64,
    inflight_requests: AtomicI64,
    peak_inflight_requests: AtomicI64,
    errors: AtomicU64,
    failed_tasks: AtomicU64,
    task_rates: Mutex<Vec<f64>>,
    probe_job_wait_ms: Mutex<Vec<f64>>,
    pending: AtomicUsize,
}

struct SimWorker {
    id: u32,
    session: String,
    bytes: InflightBytesGate,
    streams: InflightBytesGate,
    slots: Arc<Semaphore>,
    admitted: AtomicUsize,
    running: AtomicUsize,
    queue_limit: usize,
    queued_bytes: AtomicI64,
    queued_streams: AtomicI64,
    released_bytes: AtomicI64,
    released_tasks: AtomicU64,
    errors: AtomicU64,
    silent: AtomicBool,
    kick: Notify,
}

impl SimWorker {
    fn try_admit(&self) -> bool {
        let mut current = self.admitted.load(Ordering::Acquire);
        loop {
            if current >= self.queue_limit {
                return false;
            }
            match self.admitted.compare_exchange_weak(
                current,
                current + 1,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => return true,
                Err(actual) => current = actual,
            }
        }
    }
}

fn price_of(args: &Args, size: i64) -> TaskPrice {
    let pipeline = args.chunk * args.concurrent as i64;
    let ranges = ((size + args.chunk - 1) / args.chunk).max(1);
    TaskPrice {
        bytes: pipeline.min(size).max(1),
        streams: ranges.min(args.concurrent as i64),
    }
}

/// `scheme://host:port` part of the dataset URL (the path carries the dataset
/// spec, which may itself contain `/`, e.g. `rate=25MB/s`).
fn server_root(url: &str) -> String {
    match url.find("://") {
        Some(scheme) => {
            let rest = &url[scheme + 3..];
            match rest.find('/') {
                Some(slash) => url[..scheme + 3 + slash].to_string(),
                None => url.to_string(),
            }
        }
        None => url.to_string(),
    }
}

#[derive(serde::Deserialize, Default, Debug)]
struct ServerStats {
    active: i64,
    peak_active: i64,
    rejected_total: Option<u64>,
    queue_ms_p95: Option<f64>,
    bytes_total: i64,
}

async fn server_stats(client: &reqwest::Client, base: &str) -> ServerStats {
    let url = format!("{}/__stats", server_root(base));
    match client.get(url).send().await {
        Ok(resp) => resp.json().await.unwrap_or_default(),
        Err(_) => ServerStats::default(),
    }
}

async fn server_set(client: &reqwest::Client, base: &str, setting: &str) {
    let url = format!("{}/__set/{}", server_root(base), setting);
    match client.get(&url).send().await {
        Ok(resp) if resp.status().is_success() => {}
        other => panic!("server setting {setting} failed: {other:?}"),
    }
}

async fn fetch_range(
    client: &reqwest::Client,
    url: &str,
    start: i64,
    end: i64,
    worker: &SimWorker,
    shared: &Shared,
) -> Result<u64, String> {
    // The UFS layer retries a failed range; every retry is a congestion signal.
    let mut backoff = Duration::from_millis(100);
    let mut attempt = 0;
    loop {
        attempt += 1;
        let now = shared.inflight_requests.fetch_add(1, Ordering::AcqRel) + 1;
        shared
            .peak_inflight_requests
            .fetch_max(now, Ordering::Relaxed);
        // Like the UFS retry layer, only failures worth retrying count: a
        // refused or reset connection, a timeout, 429 and 5xx. A 404 is the
        // caller's mistake and says nothing about the egress.
        let result: Result<u64, (bool, String)> = async {
            let mut resp = client
                .get(url)
                .header("Range", format!("bytes={}-{}", start, end))
                .send()
                .await
                .map_err(|e| (true, e.to_string()))?;
            let status = resp.status();
            if !status.is_success() {
                let temporary = status.is_server_error() || status.as_u16() == 429;
                return Err((temporary, format!("HTTP {status}")));
            }
            let mut total = 0u64;
            while let Some(chunk) = resp.chunk().await.map_err(|e| (true, e.to_string()))? {
                total += chunk.len() as u64;
            }
            Ok(total)
        }
        .await;
        shared.inflight_requests.fetch_sub(1, Ordering::AcqRel);
        match result {
            Ok(total) => {
                shared.completed_bytes.fetch_add(total, Ordering::Relaxed);
                worker.bytes.record_completed(total as i64);
                return Ok(total);
            }
            Err((temporary, err)) => {
                shared.errors.fetch_add(1, Ordering::Relaxed);
                if !temporary {
                    return Err(err);
                }
                worker.errors.fetch_add(1, Ordering::Relaxed);
                if attempt >= 8 {
                    return Err(err);
                }
                tokio::time::sleep(backoff).await;
                backoff = (backoff * 2).min(Duration::from_secs(2));
            }
        }
    }
}

async fn run_task(
    client: reqwest::Client,
    args: Arc<Args>,
    worker: Arc<SimWorker>,
    shared: Arc<Shared>,
    task: Task,
) {
    let price = task.price;
    worker.queued_bytes.fetch_add(price.bytes, Ordering::AcqRel);
    worker
        .queued_streams
        .fetch_add(price.streams, Ordering::AcqRel);
    // A task this worker has no quota for should not wait for the periodic sync.
    worker.kick.notify_one();
    // Same order as the worker. Under the cluster-wide budget a task takes
    // its quota (connections and bytes) and the count slot together and
    // holds nothing while it waits for any of them. With the local gate: the
    // count slot, then bytes.
    let (slot, stream_permit, byte_permit) = if matches!(args.mode, Mode::Global) {
        loop {
            if !worker.streams.fits(price.streams) {
                worker.streams.changed().await;
                continue;
            }
            if !worker.bytes.fits(price.bytes) {
                worker.bytes.changed().await;
                continue;
            }
            let slot = worker.slots.clone().acquire_owned().await.unwrap();
            let Some(stream_permit) = worker.streams.try_acquire(price.streams) else {
                continue;
            };
            let Some(byte_permit) = worker.bytes.try_acquire(price.bytes) else {
                continue;
            };
            break (slot, stream_permit, byte_permit);
        }
    } else {
        let slot = worker.slots.clone().acquire_owned().await.unwrap();
        let stream_permit = worker.streams.acquire(price.streams).await;
        let byte_permit = worker.bytes.acquire(price.bytes).await;
        (slot, stream_permit, byte_permit)
    };
    worker.queued_bytes.fetch_sub(price.bytes, Ordering::AcqRel);
    worker
        .queued_streams
        .fetch_sub(price.streams, Ordering::AcqRel);
    worker.running.fetch_add(1, Ordering::AcqRel);
    if task.probe_job {
        shared
            .probe_job_wait_ms
            .lock()
            .unwrap()
            .push(task.submitted.elapsed().as_secs_f64() * 1000.0);
    }

    let url = format!("{}/file-{:07}", args.url, task.index);
    let started = Instant::now();
    let mut ranges = Vec::new();
    let mut offset = 0;
    while offset < task.size {
        let end = (offset + args.chunk).min(task.size) - 1;
        ranges.push((offset, end));
        offset = end + 1;
    }
    let results: Vec<Result<u64, String>> = stream::iter(ranges)
        .map(|(start, end)| {
            let client = &client;
            let url = &url;
            let worker = &worker;
            let shared = &shared;
            async move { fetch_range(client, url, start, end, worker, shared).await }
        })
        .buffer_unordered(args.concurrent.max(1))
        .collect()
        .await;
    let ok = results.iter().all(|r| r.is_ok());

    drop(byte_permit);
    drop(stream_permit);
    drop(slot);
    worker
        .released_bytes
        .fetch_add(price.bytes, Ordering::AcqRel);
    worker.released_tasks.fetch_add(1, Ordering::AcqRel);
    worker.running.fetch_sub(1, Ordering::AcqRel);
    worker.admitted.fetch_sub(1, Ordering::AcqRel);
    worker.kick.notify_one();
    if ok {
        shared.completed_files.fetch_add(1, Ordering::Relaxed);
        if task.size >= 1024 * 1024 {
            let secs = started.elapsed().as_secs_f64().max(0.001);
            shared
                .task_rates
                .lock()
                .unwrap()
                .push(task.size as f64 / MIB / secs);
        }
    } else {
        shared.failed_tasks.fetch_add(1, Ordering::Relaxed);
    }
}

type ControllerSlot = Arc<RwLock<Arc<ConcurrencyController>>>;

fn new_controller(args: &Args, generation: u32) -> Arc<ConcurrencyController> {
    Arc::new(ConcurrencyController::new(
        ControllerConf {
            min_bytes: args.min_bytes,
            max_bytes: args.max_bytes,
            max_connections: args.max_connections,
            max_bandwidth: args.max_bandwidth,
            min_stream_rate: args.min_stream_rate,
            probe_window: args.probe_window,
            sync_interval: args.sync_interval,
            quota_ttl: args.sync_interval * 5,
            read_chunk_bytes: args.chunk,
        },
        format!("controller-{generation}"),
        Instant::now(),
    ))
}

/// The worker side of the quota sync: report usage, apply the grant.
async fn sync_loop(args: Arc<Args>, worker: Arc<SimWorker>, controller: ControllerSlot) {
    let mut seq = 0u64;
    let mut controller_id = String::new();
    let mut quota_bytes = 0i64;
    let mut last = Instant::now() - args.sync_interval;
    loop {
        // Periodic, plus early when a task arrived or finished: a freed slot
        // should not wait a whole interval for the scheduler to hear about
        // it. A worker with tasks waiting on quota polls faster.
        let interval = if worker.bytes.waiters() > 0 || worker.streams.waiters() > 0 {
            args.sync_interval.min(Duration::from_millis(250))
        } else {
            args.sync_interval
        };
        tokio::select! {
            _ = tokio::time::sleep(interval) => {}
            _ = worker.kick.notified() => {}
        }
        let min_gap = Duration::from_millis(100);
        if last.elapsed() < min_gap {
            tokio::time::sleep(min_gap - last.elapsed()).await;
        }
        last = Instant::now();
        if worker.silent.load(Ordering::Relaxed) {
            continue;
        }
        seq += 1;
        let usage = WorkerUsage {
            worker_id: worker.id,
            session: worker.session.clone(),
            seq,
            controller_id: controller_id.clone(),
            quota_bytes,
            used_bytes: worker.bytes.used_bytes(),
            queued_bytes: worker.queued_bytes.load(Ordering::Acquire),
            peak_bytes: worker.bytes.take_sync_peak(),
            max_task_bytes: worker.bytes.max_permit(),
            completed_bytes_total: worker.bytes.snapshot().completed_bytes,
            released_bytes_total: worker.released_bytes.load(Ordering::Acquire),
            released_tasks_total: worker.released_tasks.load(Ordering::Acquire),
            used_streams: worker.streams.used_bytes(),
            queued_streams: worker.queued_streams.load(Ordering::Acquire),
            max_task_streams: worker.streams.max_permit(),
            congestion_errors_total: worker.errors.load(Ordering::Acquire),
        };
        let current = controller.read().unwrap().clone();
        let grant = current.sync(usage, Instant::now());
        controller_id = grant.controller_id;
        quota_bytes = grant.quota_bytes;
        worker.bytes.set_target(grant.quota_bytes);
        worker
            .streams
            .set_target(if grant.quota_streams == UNLIMITED_STREAMS {
                NO_STREAM_LIMIT
            } else {
                grant.quota_streams
            });
    }
}

struct Queues {
    bulk: VecDeque<Task>,
    probe_jobs: VecDeque<Task>,
}

fn submit(
    rt: &tokio::runtime::Handle,
    client: &reqwest::Client,
    args: &Arc<Args>,
    worker: &Arc<SimWorker>,
    shared: &Arc<Shared>,
    task: Task,
) {
    shared.dispatched.fetch_add(1, Ordering::Relaxed);
    rt.spawn(run_task(
        client.clone(),
        args.clone(),
        worker.clone(),
        shared.clone(),
        task,
    ));
}

/// The transfer scheduler in global mode: price, ask the controller, submit.
async fn dispatch_global(
    args: Arc<Args>,
    client: reqwest::Client,
    workers: Vec<Arc<SimWorker>>,
    shared: Arc<Shared>,
    controller: ControllerSlot,
    queues: Arc<Mutex<Queues>>,
) {
    let rt = tokio::runtime::Handle::current();
    let ids: Vec<u32> = workers.iter().map(|w| w.id).collect();
    loop {
        let current = controller.read().unwrap().clone();
        let mut started = 0usize;
        // Each job with pending tasks takes at most an equal share of the
        // headroom per pass, and at least one task when the gate allows it.
        for probe in [true, false] {
            let active_jobs = {
                let queues = queues.lock().unwrap();
                (!queues.bulk.is_empty()) as i64 + (!queues.probe_jobs.is_empty()) as i64
            };
            let share = current.headroom_bytes(Instant::now()) / active_jobs.max(1);
            let mut spent = 0i64;
            let mut full: HashSet<u32> = HashSet::new();
            loop {
                let task = {
                    let queues = queues.lock().unwrap();
                    let queue = if probe {
                        &queues.probe_jobs
                    } else {
                        &queues.bulk
                    };
                    queue.front().cloned()
                };
                let Some(task) = task else { break };
                if spent > 0 && spent + task.price.bytes > share {
                    break;
                }
                let candidates: Vec<u32> = ids
                    .iter()
                    .copied()
                    .filter(|id| !full.contains(id))
                    .collect();
                if candidates.is_empty() {
                    break;
                }
                match current.try_dispatch(&candidates, task.price, Instant::now()) {
                    Dispatch::Worker(id) => {
                        let worker = workers.iter().find(|w| w.id == id).unwrap();
                        if worker.try_admit() {
                            {
                                let mut queues = queues.lock().unwrap();
                                if probe {
                                    queues.probe_jobs.pop_front();
                                } else {
                                    queues.bulk.pop_front();
                                }
                            }
                            shared.pending.fetch_sub(1, Ordering::Relaxed);
                            spent += task.price.bytes;
                            started += 1;
                            current.confirm_dispatch(id, task.price);
                            submit(&rt, &client, &args, worker, &shared, task);
                        } else {
                            // Queue full: the worker's own backpressure.
                            current.undo_dispatch(id, task.price);
                            full.insert(id);
                        }
                    }
                    Dispatch::Blocked(_) => {
                        shared.blocked.fetch_add(1, Ordering::Relaxed);
                        break;
                    }
                }
            }
        }
        if started == 0 {
            tokio::time::sleep(DISPATCH_TICK).await;
        } else {
            tokio::task::yield_now().await;
        }
    }
}

/// The transfer scheduler without a controller: round-robin until every
/// worker answers "queue full".
async fn dispatch_local(
    args: Arc<Args>,
    client: reqwest::Client,
    workers: Vec<Arc<SimWorker>>,
    shared: Arc<Shared>,
    queues: Arc<Mutex<Queues>>,
) {
    let rt = tokio::runtime::Handle::current();
    let mut cursor = 0usize;
    loop {
        let mut started = 0usize;
        loop {
            let (task, probe) = {
                let queues = queues.lock().unwrap();
                match queues.probe_jobs.front() {
                    Some(task) => (Some(task.clone()), true),
                    None => (queues.bulk.front().cloned(), false),
                }
            };
            let Some(task) = task else { break };
            let mut placed = false;
            for step in 0..workers.len() {
                let worker = &workers[(cursor + step) % workers.len()];
                if worker.try_admit() {
                    cursor = (cursor + step + 1) % workers.len();
                    {
                        let mut queues = queues.lock().unwrap();
                        if probe {
                            queues.probe_jobs.pop_front();
                        } else {
                            queues.bulk.pop_front();
                        }
                    }
                    shared.pending.fetch_sub(1, Ordering::Relaxed);
                    submit(&rt, &client, &args, worker, &shared, task.clone());
                    placed = true;
                    started += 1;
                    break;
                }
            }
            if !placed {
                break;
            }
        }
        if started == 0 {
            tokio::time::sleep(DISPATCH_TICK).await;
        } else {
            tokio::task::yield_now().await;
        }
    }
}

async fn head_size(client: &reqwest::Client, url: &str) -> i64 {
    let resp = client.head(url).send().await.expect("HEAD failed");
    resp.headers()
        .get(reqwest::header::CONTENT_LENGTH)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.parse::<i64>().ok())
        .expect("HEAD returned no Content-Length")
}

fn percentile(values: &mut [f64], p: f64) -> f64 {
    if values.is_empty() {
        return 0.0;
    }
    values.sort_by(|a, b| a.partial_cmp(b).unwrap());
    let idx = (((p / 100.0) * (values.len() - 1) as f64).round() as usize).min(values.len() - 1);
    values[idx]
}

fn mean(values: &[f64]) -> f64 {
    if values.is_empty() {
        0.0
    } else {
        values.iter().sum::<f64>() / values.len() as f64
    }
}

#[derive(Default, Clone, Copy)]
struct Sample {
    target: f64,
    used: f64,
    queued_tasks: f64,
    inflight: f64,
    goodput: f64,
}

async fn run(args: Arc<Args>) {
    let client = reqwest::Client::builder()
        .pool_max_idle_per_host(16_384)
        .tcp_nodelay(true)
        .build()
        .unwrap();
    std::fs::create_dir_all(&args.out).unwrap();
    for setting in &args.server_set {
        server_set(&client, &args.url, setting).await;
    }
    let _ = client
        .post(format!("{}/__reset", server_root(&args.url)))
        .send()
        .await;

    // Plan: the sizes the transfer planner records for each task.
    let indices: Vec<usize> = (args.start_index..args.start_index + args.files).collect();
    let sizes: Vec<i64> = if args.file_size > 0 {
        vec![args.file_size; indices.len()]
    } else {
        stream::iter(indices.clone())
            .map(|index| {
                let client = client.clone();
                let url = format!("{}/file-{:07}", args.url, index);
                async move { head_size(&client, &url).await }
            })
            .buffered(128)
            .collect()
            .await
    };
    let now = Instant::now();
    let bulk: VecDeque<Task> = indices
        .iter()
        .zip(&sizes)
        .map(|(index, size)| Task {
            index: *index,
            size: *size,
            price: price_of(&args, *size),
            probe_job: false,
            submitted: now,
        })
        .collect();
    let shared = Arc::new(Shared::default());
    shared.pending.store(bulk.len(), Ordering::Relaxed);
    let queues = Arc::new(Mutex::new(Queues {
        bulk,
        probe_jobs: VecDeque::new(),
    }));

    let workers: Vec<Arc<SimWorker>> = (0..args.workers)
        .map(|index| {
            let bytes = match args.mode {
                Mode::Local => InflightBytesGate::with_probe(ProbePolicy::new(
                    args.local_min,
                    args.local_max,
                    args.local_window,
                )),
                Mode::Global => InflightBytesGate::new(1),
            };
            Arc::new(SimWorker {
                id: index as u32 + 1,
                session: format!("session-{index}"),
                bytes,
                streams: InflightBytesGate::unmetered(NO_STREAM_LIMIT),
                slots: Arc::new(Semaphore::new(args.task_limit)),
                admitted: AtomicUsize::new(0),
                running: AtomicUsize::new(0),
                queue_limit: args.queue_limit,
                queued_bytes: AtomicI64::new(0),
                queued_streams: AtomicI64::new(0),
                released_bytes: AtomicI64::new(0),
                released_tasks: AtomicU64::new(0),
                errors: AtomicU64::new(0),
                silent: AtomicBool::new(false),
                kick: Notify::new(),
            })
        })
        .collect();

    let controller: ControllerSlot = Arc::new(RwLock::new(new_controller(&args, 1)));
    match args.mode {
        Mode::Global => {
            for worker in &workers {
                tokio::spawn(sync_loop(args.clone(), worker.clone(), controller.clone()));
            }
            // Let every worker register before the first dispatch.
            tokio::time::sleep(Duration::from_millis(300)).await;
            tokio::spawn(dispatch_global(
                args.clone(),
                client.clone(),
                workers.clone(),
                shared.clone(),
                controller.clone(),
                queues.clone(),
            ));
        }
        Mode::Local => {
            for worker in &workers {
                let gate = worker.bytes.clone();
                let window = args.local_window;
                tokio::spawn(async move {
                    loop {
                        tokio::time::sleep(window).await;
                        gate.probe_tick(window);
                    }
                });
            }
            tokio::spawn(dispatch_local(
                args.clone(),
                client.clone(),
                workers.clone(),
                shared.clone(),
                queues.clone(),
            ));
        }
    }

    if let Some(every) = args.probe_job_every {
        let args = args.clone();
        let queues = queues.clone();
        let shared = shared.clone();
        tokio::spawn(async move {
            // The last objects of the dataset, which the bulk job never reaches.
            let mut index = args.start_index + args.files;
            loop {
                tokio::time::sleep(every).await;
                index -= 1;
                let size = args.probe_job_size;
                queues.lock().unwrap().probe_jobs.push_back(Task {
                    index,
                    size,
                    price: price_of(&args, size),
                    probe_job: true,
                    submitted: Instant::now(),
                });
                shared.pending.fetch_add(1, Ordering::Relaxed);
            }
        });
    }

    let started = Instant::now();
    let mut events = args.events.clone();
    events.sort_by_key(|event| event.at);
    let mut events: VecDeque<Event> = events.into();
    let mut generation = 1u32;
    let mut timeline = String::from(
        "t_s,target_mib,granted_mib,used_mib,queued_tasks,running_tasks,inflight_requests,goodput_mibps,errors_total,srv_active,srv_rejected_total,phase,conn_cap,workers_known,dispatched,completed_files,blocked_total\n",
    );
    let mut samples: Vec<Sample> = Vec::new();
    let mut last_bytes = 0u64;
    let mut last_tick = Instant::now();
    while started.elapsed() < args.duration {
        tokio::time::sleep(Duration::from_secs(1)).await;
        while events
            .front()
            .is_some_and(|event| event.at <= started.elapsed())
        {
            let event = events.pop_front().unwrap();
            println!(
                "[{:>5.1}s] event {} {}",
                started.elapsed().as_secs_f64(),
                event.kind,
                event.arg
            );
            match event.kind.as_str() {
                "set" => server_set(&client, &args.url, &event.arg).await,
                "restart-controller" => {
                    generation += 1;
                    *controller.write().unwrap() = new_controller(&args, generation);
                }
                "silence" | "unsilence" => {
                    let index: usize = event.arg.parse().unwrap();
                    workers[index]
                        .silent
                        .store(event.kind == "silence", Ordering::Relaxed);
                }
                other => panic!("unknown event {other}"),
            }
        }

        let bytes = shared.completed_bytes.load(Ordering::Relaxed);
        let dt = last_tick.elapsed().as_secs_f64().max(0.001);
        last_tick = Instant::now();
        let goodput = (bytes - last_bytes) as f64 / MIB / dt;
        last_bytes = bytes;
        let used: i64 = workers.iter().map(|w| w.bytes.used_bytes()).sum();
        let running: usize = workers
            .iter()
            .map(|w| w.running.load(Ordering::Relaxed))
            .sum();
        let admitted: usize = workers
            .iter()
            .map(|w| w.admitted.load(Ordering::Relaxed))
            .sum();
        let queued = admitted.saturating_sub(running);
        let (target, granted, phase, conn_cap, known) = match args.mode {
            Mode::Global => {
                let snapshot = controller.read().unwrap().snapshot(Instant::now());
                (
                    snapshot.target_bytes,
                    snapshot.granted_bytes,
                    snapshot.phase,
                    snapshot.connection_cap,
                    snapshot.workers,
                )
            }
            Mode::Local => {
                let target: i64 = workers.iter().map(|w| w.bytes.target_bytes()).sum();
                (target, target, "local", UNLIMITED_STREAMS, workers.len())
            }
        };
        let server = server_stats(&client, &args.url).await;
        let inflight = shared.inflight_requests.load(Ordering::Relaxed);
        timeline.push_str(&format!(
            "{:.1},{:.1},{:.1},{:.1},{},{},{},{:.2},{},{},{},{},{},{},{},{},{}\n",
            started.elapsed().as_secs_f64(),
            target as f64 / MIB,
            granted as f64 / MIB,
            used as f64 / MIB,
            queued,
            running,
            inflight,
            goodput,
            shared.errors.load(Ordering::Relaxed),
            server.active,
            server.rejected_total.unwrap_or(0),
            phase,
            conn_cap,
            known,
            shared.dispatched.load(Ordering::Relaxed),
            shared.completed_files.load(Ordering::Relaxed),
            shared.blocked.load(Ordering::Relaxed),
        ));
        samples.push(Sample {
            target: target as f64 / MIB,
            used: used as f64 / MIB,
            queued_tasks: queued as f64,
            inflight: inflight as f64,
            goodput,
        });
        if samples.len().is_multiple_of(10) {
            println!(
                "[{:>5.1}s] target {:>8.1} MiB used {:>8.1} MiB queued {:>5} running {:>5} requests {:>5} goodput {:>7.2} MiB/s errors {} phase {}",
                started.elapsed().as_secs_f64(),
                target as f64 / MIB,
                used as f64 / MIB,
                queued,
                running,
                inflight,
                goodput,
                shared.errors.load(Ordering::Relaxed),
                phase,
            );
        }
        if shared.pending.load(Ordering::Relaxed) == 0 && admitted == 0 {
            println!("all tasks finished");
            break;
        }
    }

    let elapsed = started.elapsed().as_secs_f64();
    let server = server_stats(&client, &args.url).await;
    // "Steady" numbers use the second half of the run, after the ramp.
    let half = &samples[samples.len() / 2..];
    let col = |f: fn(&Sample) -> f64| -> Vec<f64> { half.iter().map(f).collect() };
    let target = col(|s| s.target);
    let used = col(|s| s.used);
    let mut rates = shared.task_rates.lock().unwrap().clone();
    let mut waits = shared.probe_job_wait_ms.lock().unwrap().clone();
    let total = shared.completed_bytes.load(Ordering::Relaxed) as f64 / MIB;
    // How the work spread over the workers: a budget that piles onto a few of
    // them is limited by what those few can do.
    let released: Vec<i64> = workers
        .iter()
        .map(|w| w.released_bytes.load(Ordering::Relaxed))
        .collect();
    let released_total: i64 = released.iter().sum();
    let busiest_share =
        released.iter().copied().max().unwrap_or(0) as f64 / released_total.max(1) as f64;
    let summary = serde_json::json!({
        "label": args.label,
        "mode": format!("{:?}", args.mode).to_lowercase(),
        "workers": args.workers,
        "workers_used": released.iter().filter(|bytes| **bytes > 0).count(),
        "busiest_worker_share": (busiest_share * 1000.0).round() / 1000.0,
        "elapsed_s": (elapsed * 10.0).round() / 10.0,
        "total_mib": total.round(),
        "avg_mibps": (total / elapsed * 100.0).round() / 100.0,
        "steady_mibps": (mean(&col(|s| s.goodput)) * 100.0).round() / 100.0,
        "steady_target_mib": mean(&target).round(),
        "final_target_mib": samples.last().map(|s| s.target.round()).unwrap_or(0.0),
        "steady_used_mib": mean(&used).round(),
        "steady_idle_fraction": if mean(&target) > 0.0 {
            ((1.0 - mean(&used) / mean(&target)).max(0.0) * 1000.0).round() / 1000.0
        } else { 0.0 },
        "steady_inflight_requests": mean(&col(|s| s.inflight)).round(),
        "peak_inflight_requests": shared.peak_inflight_requests.load(Ordering::Relaxed),
        "steady_queued_tasks": (mean(&col(|s| s.queued_tasks)) * 10.0).round() / 10.0,
        "server_peak_active": server.peak_active,
        "server_rejected": server.rejected_total.unwrap_or(0),
        "server_queue_ms_p95": server.queue_ms_p95,
        "server_mib": (server.bytes_total as f64 / MIB).round(),
        "client_errors": shared.errors.load(Ordering::Relaxed),
        "failed_tasks": shared.failed_tasks.load(Ordering::Relaxed),
        "completed_files": shared.completed_files.load(Ordering::Relaxed),
        "dispatched": shared.dispatched.load(Ordering::Relaxed),
        "dispatch_blocked": shared.blocked.load(Ordering::Relaxed),
        "task_rate_p5_mibps": (percentile(&mut rates, 5.0) * 100.0).round() / 100.0,
        "task_rate_p50_mibps": (percentile(&mut rates, 50.0) * 100.0).round() / 100.0,
        "probe_jobs": waits.len(),
        "probe_job_wait_ms_p50": percentile(&mut waits, 50.0).round(),
        "probe_job_wait_ms_p95": percentile(&mut waits, 95.0).round(),
        "probe_job_wait_ms_max": percentile(&mut waits, 100.0).round(),
    });
    std::fs::write(args.out.join("timeline.csv"), timeline).unwrap();
    std::fs::write(
        args.out.join("summary.json"),
        serde_json::to_string_pretty(&summary).unwrap(),
    )
    .unwrap();
    std::fs::write(args.out.join("args.txt"), format!("{args:#?}\n")).unwrap();
    println!("{}", serde_json::to_string(&summary).unwrap());
}

fn main() {
    let args = Arc::new(Args::parse());
    let rt = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(run(args));
    // In-flight tasks are abandoned: the run is over.
    rt.shutdown_background();
}
