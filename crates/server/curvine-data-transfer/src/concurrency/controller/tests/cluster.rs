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

//! A cluster in small: workers that admit whole tasks on their quota, a
//! scheduler that dispatches while the controller lets it, and a network
//! with a rate per task, per worker and for the shared egress. Driven in
//! steps of 100 ms against the real controller. The workers' syncs are
//! spread over the step, as they are over time on a cluster.

use super::*;

const STEP: Duration = Duration::from_millis(100);
const STEPS_PER_SECOND: i64 = 10;

/// What the simulated cluster is made of. Rates are bytes per second.
#[derive(Clone, Copy)]
pub(super) struct Shape {
    pub(super) workers: u32,
    /// What a task holds in flight, and how many bytes it copies.
    pub(super) task_price: TaskPrice,
    pub(super) task_len: i64,
    /// What one task copies when nothing else holds it back.
    pub(super) task_rate: i64,
    /// What one worker's network carries, shared by its tasks.
    pub(super) worker_rate: i64,
    /// What the shared egress carries, shared by all tasks.
    pub(super) link_rate: i64,
    /// Every rate varies by up to this many percent, either way, from one
    /// probe window to the next: what a window copies is that much off what
    /// the budget is worth.
    pub(super) noise_percent: i64,
    /// The store throttles: one request a second is retried for every task
    /// the cluster runs beyond this many.
    pub(super) retries_above: Option<usize>,
}

struct Worker {
    id: u32,
    seq: u64,
    quota: i64,
    /// Bytes each running task still has to copy.
    running: Vec<i64>,
    queued: usize,
    peak: i64,
    completed: i64,
    released_bytes: i64,
    released_tasks: u64,
    retried: u64,
    /// Thousandths of a retried request not yet reported.
    retried_parts: u64,
    /// Something happened that makes the worker sync before its interval.
    changed: bool,
    synced_at: Instant,
}

/// One probe window as the cluster saw it.
#[derive(Debug, Clone, Copy)]
pub(super) struct Window {
    pub(super) target: i64,
    pub(super) running: usize,
    /// Workers with a task running.
    pub(super) busy_workers: usize,
    pub(super) goodput: i64,
    pub(super) phase: &'static str,
    /// Congestion cuts so far.
    pub(super) cuts: u64,
}

pub(super) struct Cluster {
    pub(super) controller: ConcurrencyController,
    pub(super) now: Instant,
    shape: Shape,
    sync_interval: Duration,
    workers: Vec<Worker>,
    ids: Vec<u32>,
    random: u64,
    /// Percent of every rate in the current window.
    scale: i64,
}

impl Cluster {
    pub(super) fn new(conf: ControllerConf, shape: Shape) -> Self {
        let now = Instant::now();
        let sync_interval = conf.sync_interval;
        let controller = ConcurrencyController::new(conf, "c1", now);
        let workers = (1..=shape.workers)
            .map(|id| Worker {
                id,
                seq: 0,
                quota: 0,
                running: Vec::new(),
                queued: 0,
                peak: 0,
                completed: 0,
                released_bytes: 0,
                released_tasks: 0,
                retried: 0,
                retried_parts: 0,
                changed: true,
                synced_at: now,
            })
            .collect();
        Self {
            controller,
            now,
            shape,
            sync_interval,
            workers,
            ids: (1..=shape.workers).collect(),
            random: 0x9E37_79B9_7F4A_7C15,
            scale: 100,
        }
    }

    /// Up to `percent` either way of 100: the same sequence on every run.
    fn vary(&mut self, percent: i64) -> i64 {
        if percent == 0 {
            return 100;
        }
        // xorshift
        self.random ^= self.random << 13;
        self.random ^= self.random >> 7;
        self.random ^= self.random << 17;
        100 - percent + (self.random % (2 * percent as u64 + 1)) as i64
    }

    fn step(&mut self) {
        self.now += STEP;
        let now = self.now;
        let shape = self.shape;
        let price = shape.task_price.bytes;
        let scale = self.scale;
        let (task_rate, worker_rate, link_rate) = (
            shape.task_rate * scale / 100,
            shape.worker_rate * scale / 100,
            shape.link_rate * scale / 100,
        );

        // The network: every task asks for its own rate, a worker's tasks
        // share the worker's, and all of them share the egress.
        let alone = |worker: &Worker| match worker.running.len() as i64 {
            0 => 0,
            count => task_rate.min(worker_rate / count),
        };
        let total: i64 = self
            .workers
            .iter()
            .map(|worker| alone(worker) * worker.running.len() as i64)
            .sum();
        let tasks: usize = self.workers.iter().map(|w| w.running.len()).sum();
        for worker in &mut self.workers {
            let rate = match alone(worker) {
                rate if total > link_rate => {
                    (rate as i128 * link_rate as i128 / total as i128) as i64
                }
                rate => rate,
            };
            let mut finished = 0usize;
            for left in &mut worker.running {
                let copied = (rate / STEPS_PER_SECOND).min(*left);
                *left -= copied;
                worker.completed += copied;
                finished += usize::from(*left == 0);
            }
            if finished > 0 {
                worker.running.retain(|left| *left > 0);
                worker.released_bytes += finished as i64 * price;
                worker.released_tasks += finished as u64;
                worker.changed = true;
            }
            if let Some(limit) = shape.retries_above {
                // The worker's share of the retried requests of this step.
                let excess = tasks.saturating_sub(limit);
                worker.retried_parts += (excess * worker.running.len() * 100 / tasks.max(1)) as u64;
                worker.retried += worker.retried_parts / 1000;
                worker.retried_parts %= 1000;
            }
        }

        // The scheduler: as many tasks as the controller lets out.
        while let Dispatch::Worker(id) =
            dispatch(&self.controller, &self.ids, shape.task_price, now)
        {
            let worker = &mut self.workers[id as usize - 1];
            worker.queued += 1;
            worker.changed = true;
        }

        // The workers: start what the quota admits, report, apply the answer.
        let count = self.workers.len() as u32;
        let sync_interval = self.sync_interval;
        for (index, worker) in self.workers.iter_mut().enumerate() {
            let now = now + STEP * index as u32 / (count + 1);
            worker.admit(shape);
            let due = now.saturating_duration_since(worker.synced_at) >= sync_interval;
            if !(worker.changed || due) {
                continue;
            }
            worker.seq += 1;
            let used = worker.running.len() as i64 * price;
            let waiting = worker.queued as i64;
            let has_task = used > 0 || waiting > 0;
            let grant = self.controller.sync(
                WorkerUsage {
                    worker_id: worker.id,
                    session: format!("s{}", worker.id),
                    seq: worker.seq,
                    controller_id: "c1".to_string(),
                    quota_bytes: worker.quota,
                    used_bytes: used,
                    queued_bytes: waiting * price,
                    peak_bytes: worker.peak.max(used),
                    max_task_bytes: if has_task { price } else { 0 },
                    completed_bytes_total: worker.completed,
                    released_bytes_total: worker.released_bytes,
                    released_tasks_total: worker.released_tasks,
                    used_streams: worker.running.len() as i64 * shape.task_price.streams,
                    queued_streams: waiting * shape.task_price.streams,
                    max_task_streams: if has_task {
                        shape.task_price.streams
                    } else {
                        0
                    },
                    congestion_errors_total: worker.retried,
                },
                now,
            );
            worker.quota = grant.quota_bytes;
            worker.peak = used;
            worker.changed = false;
            worker.synced_at = now;
            worker.admit(shape);
        }
    }

    /// The store fails `count` requests of one worker at once, as a burst
    /// of connection resets would.
    pub(super) fn retry_requests(&mut self, count: u64) {
        self.workers[0].retried += count;
        self.workers[0].changed = true;
    }

    /// Run `windows` probe windows of ten seconds and say what each saw.
    pub(super) fn run(&mut self, windows: usize) -> Vec<Window> {
        (0..windows)
            .map(|_| {
                self.scale = self.vary(self.shape.noise_percent);
                let before: i64 = self.workers.iter().map(|worker| worker.completed).sum();
                for _ in 0..10 * STEPS_PER_SECOND {
                    self.step();
                }
                let after: i64 = self.workers.iter().map(|worker| worker.completed).sum();
                let snapshot = self.controller.snapshot(self.now);
                Window {
                    target: snapshot.target_bytes,
                    running: self.workers.iter().map(|w| w.running.len()).sum(),
                    busy_workers: self
                        .workers
                        .iter()
                        .filter(|w| !w.running.is_empty())
                        .count(),
                    goodput: (after - before) / 10,
                    phase: snapshot.phase,
                    cuts: snapshot.congestion_cuts,
                }
            })
            .collect()
    }
}

impl Worker {
    /// The worker's gate: a task starts when the quota has room for it, or
    /// on any quota at all when nothing is running.
    fn admit(&mut self, shape: Shape) {
        let price = shape.task_price.bytes;
        while self.queued > 0 && self.quota > 0 {
            let used = self.running.len() as i64 * price;
            if used + price.min(self.quota) > self.quota {
                break;
            }
            self.queued -= 1;
            self.running.push(shape.task_len);
            self.peak = self.peak.max(used + price);
            self.changed = true;
        }
    }
}
