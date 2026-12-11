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

//! Where the tasks run once the budget is full: on as many workers as there
//! are tasks for, and not on fewer as time goes by.

use super::climb::trace;
use super::cluster::{Shape, Window};
use super::lowend::{large_cluster, restarted_idle, wide_open};
use super::*;

/// The large cluster of `lowend`, whose tasks take six seconds, behind an
/// egress that carries 110 of them, with workers that carry three each. On
/// 78 workers that is a task or two for each. Gathered on a third of them
/// the tasks would get what those workers carry, half of the egress.
pub(super) fn narrow_workers() -> Shape {
    Shape {
        worker_rate: 144 * MIB,
        link_rate: 5280 * MIB,
        ..large_cluster()
    }
}

/// No connection cap: the quotas of a second dimension would double what
/// the simulation costs, and say nothing about this.
pub(super) fn bytes_only() -> ControllerConf {
    ControllerConf {
        max_connections: 0,
        ..wide_open()
    }
}

/// On the real cluster 206 tasks ran on 64 of 78 workers when the budget
/// was full, on 49 twenty seconds later and on 25 after a minute, which is
/// when the job ended. A task that goes out while the budget is taken is
/// queued behind a worker that finishes a task within two sync intervals:
/// one that already runs several. It then asked for quota of its own, and
/// got it from whichever worker finished a task next.
///
/// Forty-five windows with the budget full: every worker has work in every
/// one of them, as many at the end as at the start, and the egress is full.
/// (Before the change the tasks were on a third of the workers ten windows
/// after the budget was full.)
#[test]
fn short_tasks_stay_on_as_many_workers_as_there_are() {
    let shape = narrow_workers();
    let windows = restarted_idle(bytes_only(), shape).run(60);
    // The budget is full from the twelfth window on.
    let full = &windows[15..];
    // A worker for every task, up to the workers there are. A tenth short
    // of that is tasks that end and start at this moment.
    let gathered = full.iter().find(|window| {
        let workers = window.running.min(shape.workers as usize);
        window.busy_workers * 10 < workers * 9
    });
    assert!(
        gathered.is_none(),
        "{gathered:?}: fewer workers than nine for ten tasks\n{}",
        trace(&windows)
    );
    let busiest = full.iter().map(|window| window.busiest).max().unwrap();
    assert!(
        busiest <= 5,
        "one worker ran {busiest} tasks, where there are two for each\n{}",
        trace(&windows)
    );
    // Nor do the tasks gather slowly.
    let busy =
        |windows: &[Window]| windows.iter().map(|w| w.busy_workers).sum::<usize>() / windows.len();
    let (early, late) = (busy(&full[..22]), busy(&full[22..]));
    assert!(late + 1 >= early, "{early} workers busy, then {late}");
    // What the probe's own tests cost is in this: two windows in fourteen
    // with a quarter less budget.
    let goodput = full.iter().map(|w| w.goodput).sum::<i64>() / full.len() as i64;
    assert!(
        goodput >= 4900 * MIB,
        "{} MiB/s through an egress of 5280\n{}",
        goodput / MIB,
        trace(&windows)
    );
}
