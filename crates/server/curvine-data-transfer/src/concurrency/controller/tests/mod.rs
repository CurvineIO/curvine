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

use super::*;
use std::time::Duration;

mod allowance;
mod climb;
mod cluster;
mod congestion;
mod dispatch;
mod lifecycle;
mod lowend;
mod measure;
mod operator;
mod probe;
mod scale;
mod spread;

const MIB: i64 = 1024 * 1024;

fn conf() -> ControllerConf {
    ControllerConf {
        min_bytes: 64 * MIB,
        max_bytes: 4096 * MIB,
        probe_window: Duration::from_secs(10),
        sync_interval: Duration::from_secs(1),
        quota_ttl: Duration::from_secs(5),
        read_chunk_bytes: 4 * MIB,
        ..ControllerConf::default()
    }
}

fn usage(worker_id: u32, seq: u64) -> WorkerUsage {
    WorkerUsage {
        worker_id,
        session: format!("s{worker_id}"),
        seq,
        controller_id: "c1".to_string(),
        max_task_bytes: 16 * MIB,
        ..WorkerUsage::default()
    }
}

fn price(mib: i64) -> TaskPrice {
    TaskPrice {
        bytes: mib * MIB,
        streams: 4,
    }
}

/// Dispatch as the scheduler does when the worker takes the task at once.
fn dispatch(
    controller: &ConcurrencyController,
    candidates: &[u32],
    price: TaskPrice,
    now: Instant,
) -> Dispatch {
    let outcome = controller.try_dispatch(candidates, price, now);
    if let Dispatch::Worker(worker_id) = outcome {
        controller.confirm_dispatch(worker_id, price);
    }
    outcome
}
