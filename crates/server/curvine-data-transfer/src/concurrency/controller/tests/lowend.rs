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

//! The first run of the probe on a real cluster: a service that had just
//! restarted, a budget of three tasks on 78 workers, and a job of large
//! objects of which the egress carries 165 at a time. The budget stayed at
//! the low end for five minutes and took seven more to get to the egress.

use super::climb::trace;
use super::cluster::{Cluster, Shape, Window};
use super::*;

/// What the egress carries, and nine tenths of it.
const EGRESS: i64 = 7900 * MIB;
const NEARLY: i64 = EGRESS / 10 * 9;

/// 78 workers and objects of 288 MiB. A task holds 80 MiB and 20 requests,
/// and copies 48 MiB/s, give or take 40% from one task to the next: with
/// the three or four tasks of the low end a window copies a fifth more or
/// less than the one before. A worker carries what eight tasks copy, and
/// the egress what 165 do.
pub(super) fn large_cluster() -> Shape {
    Shape {
        workers: 78,
        task_price: TaskPrice {
            bytes: 80 * MIB,
            streams: 20,
        },
        task_len: 288 * MIB,
        task_rate: 48 * MIB,
        worker_rate: 384 * MIB,
        link_rate: EGRESS,
        noise_percent: 0,
        retries_above: None,
        task_noise_percent: 40,
    }
}

/// A range of 256 MiB to 256 GiB, a bandwidth cap above what the egress
/// carries, and a connection cap nothing comes near.
pub(super) fn wide_open() -> ControllerConf {
    ControllerConf {
        min_bytes: 256 * MIB,
        max_bytes: 256 * 1024 * MIB,
        max_bandwidth: 9537 * MIB as u64,
        max_connections: 30_000,
        ..conf()
    }
}

/// The service has restarted on an idle cluster: the workers hold what the
/// controller before it had shared out of a budget at the low end.
pub(super) fn restarted_idle(conf: ControllerConf, shape: Shape) -> Cluster {
    let quota = conf.min_bytes / shape.workers as i64;
    Cluster::restarted(conf, shape, quota)
}

/// The window in which `found` first holds, counted from one.
fn first(windows: &[Window], found: impl Fn(&Window) -> bool) -> Option<usize> {
    windows.iter().position(found).map(|index| index + 1)
}

/// The run on the real cluster: the service has just restarted, and while
/// the cluster still makes a hundred requests between two congestion
/// checks, four of them are retried at once, twice. The budget leaves the
/// low end with the ramp, at once, and the egress is full in twenty
/// windows.
#[test]
fn a_restart_on_an_idle_cluster_gets_to_the_egress_in_twenty_windows() {
    let mut cluster = restarted_idle(wide_open(), large_cluster());
    let mut windows = cluster.run(1);
    for _ in 0..2 {
        cluster.retry_requests(4);
        windows.extend(cluster.run(1));
    }
    windows.extend(cluster.run(17));
    assert_eq!(windows.last().unwrap().cuts, 0, "{}", trace(&windows));
    let leaves = first(&windows, |window| window.target > 256 * MIB);
    assert!(
        leaves.is_some_and(|window| window <= 3),
        "the budget left the low end in window {leaves:?}\n{}",
        trace(&windows)
    );
    let arrives = first(&windows, |window| window.goodput >= NEARLY);
    assert!(
        arrives.is_some_and(|window| window <= 20),
        "the egress was full in window {arrives:?}\n{}",
        trace(&windows)
    );
}

/// The same cluster behind an egress that carries more than `max_bandwidth`
/// allows: the climb ends at the cap, and no window on the way is more
/// than a tenth above it.
#[test]
fn a_restart_on_an_idle_cluster_gets_to_the_bandwidth_cap_and_not_past_it() {
    let cap = wide_open().max_bandwidth as i64;
    let shape = Shape {
        link_rate: 2 * cap,
        ..large_cluster()
    };
    let windows = restarted_idle(wide_open(), shape).run(24);
    let arrives = first(&windows, |window| window.goodput >= cap / 10 * 9);
    assert!(
        arrives.is_some_and(|window| window <= 20),
        "the cap was reached in window {arrives:?}\n{}",
        trace(&windows)
    );
    let highest = windows.iter().map(|window| window.goodput).max().unwrap();
    assert!(
        highest <= cap / 10 * 11,
        "{} MiB/s on the way to a cap of {}\n{}",
        highest / MIB,
        cap / MIB,
        trace(&windows)
    );
}

/// Most requests of the three tasks at the low end fail at once, in the
/// second window after a start: a congestion cut. The budget cannot go
/// below the low end and the connection cap stays at what its tasks hold.
/// Nothing was taken away, so the ramp goes on, the cap goes where the
/// ramp takes the budget, and the egress is full as soon as without.
#[test]
fn a_congestion_cut_at_the_low_end_does_not_stop_the_climb() {
    let mut cluster = Cluster::new(wide_open(), large_cluster());
    let mut windows = cluster.run(1);
    cluster.retry_requests(40);
    windows.extend(cluster.run(15));
    assert_eq!(windows.last().unwrap().cuts, 1, "{}", trace(&windows));
    let arrives = first(&windows, |window| window.goodput >= NEARLY);
    assert!(
        arrives.is_some_and(|window| window <= 14),
        "the egress was full in window {arrives:?}\n{}",
        trace(&windows)
    );
}

/// Objects of 1 MiB, a connection and a second each, behind a store that
/// retries requests beyond 300 connections, under a low end of 2 GiB. In
/// bytes the budget is never what limits the cluster. The connection cap
/// is, once the first cuts have brought it under what the store takes, and
/// it stays there: no window holds many more connections than the store
/// takes, and requests are retried when the cap comes back up to it, not
/// all the time.
#[test]
fn a_raised_low_end_leaves_the_connections_of_small_objects_to_cut() {
    let conf = ControllerConf {
        min_bytes: 2048 * MIB,
        ..conf()
    };
    let shape = Shape {
        workers: 8,
        task_price: TaskPrice {
            bytes: MIB,
            streams: 1,
        },
        task_len: MIB,
        task_rate: MIB,
        worker_rate: 400 * MIB,
        link_rate: 1000 * MIB,
        noise_percent: 0,
        retries_above: Some(300),
        task_noise_percent: 0,
    };
    let windows = Cluster::new(conf, shape).run(16);
    let settled = &windows[4..];
    let most = settled.iter().map(|window| window.running).max().unwrap();
    assert!(
        most <= 400,
        "{most} connections for a store that takes 300\n{}",
        trace(&windows)
    );
    let retried = windows[15].retried - windows[4].retried;
    assert!(
        retried <= 1500,
        "{retried} requests were retried in 110 seconds\n{}",
        trace(&windows)
    );
}
