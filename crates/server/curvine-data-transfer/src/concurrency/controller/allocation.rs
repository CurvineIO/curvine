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

//! Quota allocation policy: how a budget is split between workers. Pure
//! functions of the claims; the controller builds the claims from its ledger.

/// Max-min share of `total` by `demand`.
fn water_fill(demand: &[i64], total: i64) -> Vec<i64> {
    let mut order: Vec<usize> = (0..demand.len()).collect();
    order.sort_by_key(|index| demand[*index]);
    let mut shares = vec![0i64; demand.len()];
    let mut remaining = total.max(0);
    let mut left = demand.len() as i64;
    for index in order {
        let share = demand[index].max(0).min(remaining / left.max(1));
        shares[index] = share;
        remaining -= share;
        left -= 1;
    }
    shares
}

/// Raise the lowest of `levels` with `budget`: what each gets when the budget
/// is poured onto whoever has least until they are level.
fn raise_lowest(levels: &[i64], budget: i64) -> Vec<i64> {
    if levels.is_empty() {
        return Vec::new();
    }
    let mut order: Vec<usize> = (0..levels.len()).collect();
    order.sort_by_key(|index| levels[*index]);
    let mut left = budget.max(0);
    let mut level = levels[order[0]];
    let mut raised = 1usize;
    while raised < order.len() {
        let next = levels[order[raised]];
        let cost = (next - level).saturating_mul(raised as i64);
        if cost > left {
            break;
        }
        left -= cost;
        level = next;
        raised += 1;
    }
    level = level.saturating_add(left / raised as i64);
    levels.iter().map(|have| (level - have).max(0)).collect()
}

/// One worker's claim on a budget.
pub(super) struct Claim {
    /// Held by running tasks. Running work is never preempted: a quota below
    /// it only stops the worker from starting more until enough has finished.
    pub(super) used: i64,
    /// Price of the tasks waiting behind it.
    pub(super) queued: i64,
    /// What the running tasks release before the worker's next sync. Tasks
    /// queued within it start on quota the worker already has.
    pub(super) horizon: i64,
    /// Price of the worker's largest task: the smallest grant that lets one
    /// more task start.
    pub(super) unit: i64,
    /// Quota from the previous round; ties go to whoever already holds quota.
    pub(super) held: i64,
    /// Tasks have waited here with nothing running for too long.
    pub(super) starved: bool,
}

impl Claim {
    pub(super) fn need(&self) -> i64 {
        need(self.used, self.queued, self.horizon, self.unit)
    }
}

/// What a worker needs granted to run what it has: its running tasks, and
/// the part of its queue they will not make room for by themselves. That
/// part counts in whole tasks: quota for a fraction of one starts nothing.
pub(super) fn need(used: i64, queued: i64, horizon: i64, unit: i64) -> i64 {
    let used = used.max(0);
    let queued = queued.max(0);
    if used == 0 {
        return queued;
    }
    let unit = unit.max(1);
    let uncovered = (queued - horizon.max(0)).max(0);
    let whole = uncovered.saturating_add(unit - 1) / unit * unit;
    used.saturating_add(whole.min(queued))
}

/// Rounds of handing out what rounding to whole tasks left over.
const LEFTOVER_ROUNDS: usize = 4;

/// Split `total` into quotas of whole tasks.
///
/// A worker's gate lets a task start when the quota is at least what is in
/// flight plus that task (or when nothing is in flight: one task always
/// runs). A quota of half a task is therefore either useless or, on an idle
/// worker, a whole task: handing fractions to many workers would run many
/// tasks on a budget meant for one. So everything comes in units of a task,
/// and a worker that cannot get a whole one gets nothing.
///
/// The budget goes, in this order:
/// 1. one task to every starved worker, so no task waits forever behind
///    workers that keep their quota;
/// 2. a max-min fair share of what each worker needs for its own tasks. A
///    worker over its share is cut below what it has running, and the rest of
///    the cluster is over budget until those tasks finish;
/// 3. headroom, to whoever holds least. This is where the next dispatched
///    tasks start, so a growing budget spreads over the workers instead of
///    deepening the queues of those that already have work.
///
/// Ties go to whoever held quota before, then to the lower index, so a
/// budget smaller than the number of workers does not wander between them.
pub(super) fn split_in_units(claims: &[Claim], total: i64, idle_unit: i64) -> Vec<i64> {
    let count = claims.len();
    let idle_unit = idle_unit.max(1);
    let unit = |index: usize| claims[index].unit.max(1);
    let need: Vec<i64> = claims.iter().map(Claim::need).collect();
    let mut order: Vec<usize> = (0..count).collect();
    order.sort_by_key(|index| {
        let claim = &claims[*index];
        (
            !claim.starved,
            need[*index] == 0,
            std::cmp::Reverse(claim.held),
            *index,
        )
    });
    let mut quota = vec![0i64; count];
    let mut remaining = total.max(0);

    for &index in &order {
        if claims[index].starved && need[index] > 0 {
            // Even a fraction lets an idle worker run one task.
            let grant = unit(index).min(need[index]).min(remaining);
            quota[index] = grant;
            remaining -= grant;
        }
    }

    let unmet: Vec<i64> = (0..count).map(|index| need[index] - quota[index]).collect();
    let shares = water_fill(&unmet, remaining);
    for index in 0..count {
        let grant = if shares[index] >= unmet[index] {
            unmet[index]
        } else {
            shares[index] / unit(index) * unit(index)
        };
        quota[index] += grant;
        remaining -= grant;
    }
    for _ in 0..LEFTOVER_ROUNDS {
        let mut granted = false;
        for &index in &order {
            let step = (need[index] - quota[index]).min(unit(index));
            if step > 0 && step <= remaining {
                quota[index] += step;
                remaining -= step;
                granted = true;
            }
        }
        if !granted {
            break;
        }
    }
    // A task larger than the budget must still run when nothing else does.
    let running: i64 = claims.iter().map(|claim| claim.used.max(0)).sum();
    if running == 0 && quota.iter().all(|granted| *granted == 0) {
        if let Some(&index) = order.iter().find(|index| need[**index] > 0) {
            quota[index] = need[index].min(unit(index));
            remaining = 0;
        }
    }

    if remaining >= idle_unit {
        let raise = raise_lowest(&quota, remaining);
        for index in 0..count {
            let grant = raise[index] / idle_unit * idle_unit;
            quota[index] += grant;
            remaining -= grant;
        }
        let mut lowest: Vec<usize> = (0..count).collect();
        lowest.sort_by_key(|index| {
            (
                quota[*index],
                std::cmp::Reverse(claims[*index].held),
                *index,
            )
        });
        for index in lowest {
            if remaining < idle_unit {
                break;
            }
            quota[index] += idle_unit;
            remaining -= idle_unit;
        }
    }
    // Less than a task is left. On a worker without quota it would be a
    // whole task's licence: the gate lets one task run on whatever it has.
    // On a worker that keeps what it is running and has more queued, it is
    // room that the next finished task turns into an earlier start.
    if remaining > 0 {
        let busy = (0..count)
            .filter(|index| {
                let claim = &claims[*index];
                claim.used > 0 && claim.queued > 0 && quota[*index] >= claim.used
            })
            .min_by_key(|index| (quota[*index], *index));
        if let Some(index) = busy {
            quota[index] += remaining;
        }
    }
    quota
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn water_fill_is_max_min_fair() {
        assert_eq!(water_fill(&[10, 100, 100], 120), vec![10, 55, 55]);
        assert_eq!(water_fill(&[10, 20, 30], 100), vec![10, 20, 30]);
        assert_eq!(water_fill(&[0, 0], 100), vec![0, 0]);
    }

    fn claim(used: i64, queued: i64, unit: i64) -> Claim {
        Claim {
            used,
            queued,
            horizon: 0,
            unit,
            held: 0,
            starved: false,
        }
    }

    #[test]
    fn raise_lowest_levels_from_the_bottom() {
        assert_eq!(raise_lowest(&[16, 0, 0], 20), vec![0, 10, 10]);
        assert_eq!(raise_lowest(&[16, 0], 64), vec![24, 40]);
        assert_eq!(raise_lowest(&[5], 7), vec![7]);
        assert!(raise_lowest(&[], 7).is_empty());
    }

    #[test]
    fn quotas_come_in_whole_tasks() {
        // A budget of one task over eight idle workers is one task of
        // headroom, not an eighth of a task each: every idle worker would run
        // a task on its fraction.
        let idle: Vec<Claim> = (0..8).map(|_| claim(0, 0, 16)).collect();
        assert_eq!(split_in_units(&idle, 16, 16), vec![16, 0, 0, 0, 0, 0, 0, 0]);
        // Four workers queue one task each and the budget holds two.
        let queued: Vec<Claim> = (0..4).map(|_| claim(0, 16, 16)).collect();
        assert_eq!(split_in_units(&queued, 32, 16), vec![16, 16, 0, 0]);
        // Whoever already holds quota keeps it when the budget is short.
        let mut sticky: Vec<Claim> = (0..4).map(|_| claim(0, 16, 16)).collect();
        sticky[3].held = 16;
        assert_eq!(split_in_units(&sticky, 16, 16), vec![0, 0, 0, 16]);
        // A task larger than the whole budget runs when nothing else does.
        assert_eq!(
            split_in_units(&[claim(0, 0, 16), claim(0, 64, 64)], 16, 64),
            vec![0, 64]
        );
        // Spare budget is headroom, again in whole tasks, and it levels the
        // workers: the idle one gets more of it.
        assert_eq!(
            split_in_units(&[claim(16, 0, 16), claim(0, 0, 16)], 80, 16),
            vec![48, 32]
        );
    }

    #[test]
    fn a_short_budget_is_shared_by_need_not_by_who_runs_most() {
        // One worker runs three tasks, another has one waiting, and the
        // budget holds two: one each. The first starts nothing more until
        // two of its tasks have finished.
        assert_eq!(
            split_in_units(&[claim(48, 0, 16), claim(0, 16, 16)], 32, 16),
            vec![16, 16]
        );
        // Shares are whole tasks; what rounding leaves over is not enough
        // for another one here.
        assert_eq!(
            split_in_units(&[claim(60, 0, 16), claim(20, 0, 16)], 64, 16),
            vec![32, 20]
        );
    }

    #[test]
    fn a_growing_budget_goes_to_idle_workers_before_deeper_queues() {
        // Three workers run one task each with two more queued, which their
        // running tasks make room for before the next sync. A fourth task's
        // worth of budget goes to an idle worker, where the next dispatch
        // starts at once, not to one of the queues.
        let busy = || Claim {
            horizon: 48,
            held: 16,
            ..claim(16, 32, 16)
        };
        let mut claims = vec![busy(), busy(), busy()];
        claims.extend((0..5).map(|_| claim(0, 0, 16)));
        assert_eq!(
            split_in_units(&claims, 64, 16),
            vec![16, 16, 16, 16, 0, 0, 0, 0]
        );
        // A queue the running tasks will not get through is a need like any
        // other, and comes before headroom for the idle.
        claims[0].queued = 64;
        assert_eq!(
            split_in_units(&claims, 64, 16),
            vec![32, 16, 16, 0, 0, 0, 0, 0]
        );
    }

    #[test]
    fn an_uncovered_queue_is_needed_in_whole_tasks() {
        // Nothing running: all of the queue.
        assert_eq!(need(0, 48, 100, 16), 48);
        // Covered by what the running tasks release before the next sync.
        assert_eq!(need(16, 32, 48, 16), 16);
        // A third of a task uncovered is a whole task to grant: quota for a
        // fraction would start nothing while the rest sits idle elsewhere.
        assert_eq!(need(16, 16, 10, 16), 32);
        // Never more than is queued.
        assert_eq!(need(16, 4, 0, 16), 20);
    }

    #[test]
    fn what_is_left_of_a_task_goes_to_a_busy_worker_with_a_queue() {
        // 40 over two workers running 16 each: 8 is left, less than a task.
        // The one with a queue gets it; an idle worker would run a whole
        // task on it.
        let queued = Claim {
            horizon: 16,
            ..claim(16, 16, 16)
        };
        assert_eq!(
            split_in_units(&[claim(16, 0, 16), queued, claim(0, 0, 16)], 40, 16),
            vec![16, 24, 0]
        );
        // Not to a worker whose share was rounded to nothing: it would run
        // its next task on the fraction, and the one after that. The worker
        // that keeps its task gets it, and still runs one task at a time.
        let holder = Claim {
            held: 64,
            ..claim(64, 64, 64)
        };
        assert_eq!(
            split_in_units(&[holder, claim(64, 64, 64)], 96, 64),
            vec![96, 0]
        );
    }

    #[test]
    fn a_starved_worker_goes_before_those_that_hold_quota() {
        let holder = || Claim {
            held: 16,
            ..claim(16, 0, 16)
        };
        let waiting = claim(0, 16, 16);
        assert_eq!(
            split_in_units(&[holder(), holder(), waiting], 32, 16),
            vec![16, 16, 0]
        );
        let starved = Claim {
            starved: true,
            ..claim(0, 16, 16)
        };
        assert_eq!(
            split_in_units(&[holder(), holder(), starved], 32, 16),
            vec![16, 0, 16]
        );
    }
}
