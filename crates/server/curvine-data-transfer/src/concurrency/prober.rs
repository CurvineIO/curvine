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

//! The budget probe state machine, independent of what enforces the budget.
//!
//! A worker gate feeds it its own windows; the transfer service feeds it the
//! windows of the whole cluster. Either way it sees one budget, the goodput
//! that budget produced, and whether the budget was what limited the window.

use std::collections::VecDeque;
use std::time::Duration;

/// Policy for probing the in-flight byte budget.
///
/// Every `window` the controller measures goodput (completed bytes per second)
/// and only accepts the sample when the budget was actually the binding
/// constraint. A caller that is app-limited must not read as "the budget is
/// too large".
///
/// Startup: while goodput improves by at least `min_gain_percent`, grow by
/// `growth_percent` (floored at one task's footprint); after `settle_windows`
/// flat windows return to the last budget that produced a gain.
///
/// Steady state: every `probe_interval_rounds` windows (or immediately when
/// goodput falls `drop_percent` below the recent baseline, rate limited by
/// `min_probe_interval_rounds`) probe down 25%, then up 25%, and keep the
/// direction that wins by `probe_gain_percent`. Down-probing is what pulls a
/// budget that is too large back during a plateau.
///
/// With `ramp_after_gain`, an up test that buys at least half of what its
/// step is worth where the budget alone limits goodput resumes the startup
/// ramp from the budget it won at: such a budget is below the knee, and one
/// step per probe cycle may take hours to reach it. The gain is counted
/// from the best window of the recent baseline, not from the one window the
/// test started at: goodput moves by itself from window to window, and a
/// test that follows a poor window would win by that alone. The best of
/// ten windows is in turn more than one window at the larger budget often
/// shows when a few tasks are all that runs, so a test that won has
/// [`UP_TEST_WINDOWS`] windows to show that gain in.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ProbePolicy {
    pub min_bytes: i64,
    pub max_bytes: i64,
    pub window: Duration,
    pub growth_percent: u32,
    pub min_gain_percent: u32,
    pub settle_windows: u32,
    pub warmup_windows: u32,
    pub probe_interval_rounds: u32,
    pub min_probe_interval_rounds: u32,
    pub baseline_rounds: u32,
    pub drop_percent: u32,
    pub probe_gain_percent: u32,
    /// Budget step for the up test. Kept separate from `probe_gain_percent`
    /// (the acceptance bar): a 5% budget step on a budget that holds 64 tasks
    /// can only buy a 4.7% gain even under perfect scaling, so it could never
    /// pass its own acceptance bar.
    pub probe_step_percent: u32,
    /// Whether an up test that wins clearly resumes the startup ramp.
    pub ramp_after_gain: bool,
}

impl ProbePolicy {
    /// Grow by 50%, but never by less than the largest permit a task has
    /// reserved. A pure 50% step can land inside the same task slot (16 MiB ->
    /// 24 MiB still admits one 16 MiB task) and look flat; growing by a whole
    /// task slot always changes the admitted task count.
    pub const DEFAULT_GROWTH_PERCENT: u32 = 50;
    /// Require a real gain before growing again. 32 -> 64 MiB at the knee of the
    /// dummy-server sweep bought +11% for 2x the memory; 15% rejects that.
    pub const DEFAULT_MIN_GAIN_PERCENT: u32 = 15;
    pub const DEFAULT_SETTLE_WINDOWS: u32 = 2;
    pub const DEFAULT_WARMUP_WINDOWS: u32 = 1;
    pub const DEFAULT_PROBE_INTERVAL_ROUNDS: u32 = 10;
    pub const DEFAULT_MIN_PROBE_INTERVAL_ROUNDS: u32 = 5;
    pub const DEFAULT_BASELINE_ROUNDS: u32 = 10;
    pub const DEFAULT_DROP_PERCENT: u32 = 20;
    pub const DEFAULT_PROBE_GAIN_PERCENT: u32 = 5;
    pub const DEFAULT_PROBE_STEP_PERCENT: u32 = 25;

    pub fn new(min_bytes: i64, max_bytes: i64, window: Duration) -> Self {
        let min_bytes = min_bytes.max(1);
        Self {
            min_bytes,
            max_bytes: max_bytes.max(min_bytes),
            window,
            growth_percent: Self::DEFAULT_GROWTH_PERCENT,
            min_gain_percent: Self::DEFAULT_MIN_GAIN_PERCENT,
            settle_windows: Self::DEFAULT_SETTLE_WINDOWS,
            warmup_windows: Self::DEFAULT_WARMUP_WINDOWS,
            probe_interval_rounds: Self::DEFAULT_PROBE_INTERVAL_ROUNDS,
            min_probe_interval_rounds: Self::DEFAULT_MIN_PROBE_INTERVAL_ROUNDS,
            baseline_rounds: Self::DEFAULT_BASELINE_ROUNDS,
            drop_percent: Self::DEFAULT_DROP_PERCENT,
            probe_gain_percent: Self::DEFAULT_PROBE_GAIN_PERCENT,
            probe_step_percent: Self::DEFAULT_PROBE_STEP_PERCENT,
            ramp_after_gain: false,
        }
    }
}

impl Default for ProbePolicy {
    fn default() -> Self {
        Self::new(
            256 * 1024 * 1024,
            8 * 1024 * 1024 * 1024,
            Duration::from_secs(3),
        )
    }
}

/// A budget of fewer tasks than this holds a few tasks: a window copies
/// what those tasks happened to copy, a fifth more or less than the window
/// before with three or four of them, and the best of the last ten windows
/// is that much above their mean. The tasks are counted in the largest
/// permit of the window, which for the cluster-wide budget is the largest
/// task that any worker reports, running or queued.
const FEW_TASKS: i64 = 8;

/// Windows an up test that won at a budget of a few tasks ([`FEW_TASKS`])
/// may take to show that the budget is below the knee. With three tasks
/// and one more, one window clears the best of the last ten less than half
/// of the time, and one of three does four times in five. From four tasks
/// to seven the step is smaller against the same noise and three windows
/// help less: the ramp is resumed after two or three probe cycles more
/// often than after one. The budget stays where the test won meanwhile,
/// which is where it would be held anyway. With more tasks one window says
/// it, and more would be three chances for a window that is lucky near the
/// knee.
const UP_TEST_WINDOWS: u32 = 3;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ProbePhase {
    Startup,
    Steady,
    ProbeDown,
    ProbeUp,
}

impl ProbePhase {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Startup => "startup",
            Self::Steady => "steady",
            Self::ProbeDown => "probe_down",
            Self::ProbeUp => "probe_up",
        }
    }
}

/// One measurement window.
#[derive(Debug, Clone, Copy)]
pub struct WindowSample {
    /// Budget that was in force during the window.
    pub target: i64,
    /// Bytes completed in the window.
    pub delta: i64,
    pub elapsed: Duration,
    /// Whether the budget was the binding constraint. A window that was not
    /// carries no information about the right budget and is dropped.
    pub binding: bool,
    /// Largest single reservation seen: the smallest step that changes how
    /// many tasks fit.
    pub max_permit: i64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DropReason {
    Warmup,
    Idle,
    AppLimited,
}

impl DropReason {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Warmup => "warmup",
            Self::Idle => "idle",
            Self::AppLimited => "app_limited",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ProbeOutcome {
    Dropped(DropReason),
    /// The window was evaluated. `target` is the budget to apply, when the
    /// probe decided on one (it may equal the current budget).
    Evaluated {
        goodput: u64,
        target: Option<i64>,
    },
}

#[derive(Debug, Clone)]
pub struct BudgetProber {
    policy: ProbePolicy,
    /// Upper bound the caller may lower below `policy.max_bytes` to forbid
    /// growth for a while (a bandwidth cap, a congestion hold).
    ceiling: i64,
    warmup_left: u32,
    phase: ProbePhase,
    /// Startup: goodput of the previous accepted window, and the budget that
    /// produced the last gain (the fallback when the ramp flattens).
    prev_goodput: u64,
    last_good_target: i64,
    flat_rounds: u32,
    /// Steady state: rounds since the last probe cycle, and the goodput of the
    /// last `baseline_rounds` valid windows.
    rounds_since_probe: u32,
    baseline: VecDeque<u64>,
    /// Probe cycle: the budget and goodput the current down/up test is judged
    /// against.
    probe_base_w: i64,
    probe_base_g: u64,
    /// Up test: the windows it has had, and the goodput it has to beat to
    /// resume the ramp (the best window before it began).
    up_windows: u32,
    up_reference: u64,
    /// Upper bound of the ramp alone; up tests may go past it.
    ramp_ceiling: i64,
}

impl BudgetProber {
    pub fn new(policy: ProbePolicy) -> Self {
        Self {
            policy,
            ceiling: policy.max_bytes,
            warmup_left: policy.warmup_windows,
            phase: ProbePhase::Startup,
            prev_goodput: 0,
            last_good_target: policy.min_bytes,
            flat_rounds: 0,
            rounds_since_probe: 0,
            baseline: VecDeque::with_capacity(policy.baseline_rounds.max(1) as usize),
            probe_base_w: policy.min_bytes,
            probe_base_g: 0,
            up_windows: 0,
            up_reference: 0,
            ramp_ceiling: i64::MAX,
        }
    }

    pub fn phase(&self) -> ProbePhase {
        self.phase
    }

    /// Largest budget the probe may currently choose.
    fn max_bytes(&self) -> i64 {
        self.ceiling
            .min(self.policy.max_bytes)
            .max(self.policy.min_bytes)
    }

    /// Bound growth below `policy.max_bytes`. `i64::MAX` removes the bound.
    pub fn set_ceiling(&mut self, bytes: i64) {
        self.ceiling = bytes;
    }

    /// Bound the ramp, and only the ramp: past `bytes` the budget grows by
    /// up tests, one step per probe cycle. `i64::MAX` removes the bound.
    pub fn set_ramp_ceiling(&mut self, bytes: i64) {
        self.ramp_ceiling = bytes;
    }

    /// The caller could not measure the down test (it gave up waiting for
    /// the work in flight to drain to the smaller budget). The cycle goes on
    /// as after a down test that lost: with the up test, from the budget it
    /// began with. Returns the budget to apply; `None` when no down test is
    /// running.
    pub fn abandon_down(&mut self, max_permit: i64) -> Option<i64> {
        if self.phase != ProbePhase::ProbeDown {
            return None;
        }
        self.start_up_test(self.probe_base_g, max_permit.max(1))
    }

    /// Replace the probe range, keeping the current phase.
    pub fn set_range(&mut self, min_bytes: i64, max_bytes: i64) {
        self.policy.min_bytes = min_bytes.max(1);
        self.policy.max_bytes = max_bytes.max(self.policy.min_bytes);
    }

    /// Start over at the low end of the range, as a new probe does: the
    /// caller knows of no budget that goodput was measured at, and of no
    /// bound on one.
    pub fn restart(&mut self) {
        *self = Self::new(self.policy);
    }

    /// The caller changed the budget on its own (a guard cut it, or it was
    /// restored from a previous controller). Continue from steady state at
    /// `target` and forget goodput measured under the old budget.
    pub fn rebase(&mut self, target: i64) {
        self.phase = ProbePhase::Steady;
        self.rounds_since_probe = 0;
        self.flat_rounds = 0;
        self.prev_goodput = 0;
        self.last_good_target = target;
        self.probe_base_w = target;
        self.probe_base_g = 0;
        self.baseline.clear();
        self.warmup_left = self.policy.warmup_windows;
    }

    /// Advance the probe by one window.
    pub fn on_window(&mut self, sample: WindowSample) -> ProbeOutcome {
        if self.warmup_left > 0 {
            self.warmup_left -= 1;
            return ProbeOutcome::Dropped(DropReason::Warmup);
        }
        if sample.delta <= 0 {
            return ProbeOutcome::Dropped(DropReason::Idle);
        }
        if !sample.binding {
            return ProbeOutcome::Dropped(DropReason::AppLimited);
        }
        let goodput = (sample.delta as f64 / sample.elapsed.as_secs_f64().max(0.001)) as u64;
        let baseline_rounds = self.policy.baseline_rounds.max(1) as usize;
        // The best of the windows before this one.
        let best = self.baseline.iter().copied().max().unwrap_or(0);
        if self.baseline.len() >= baseline_rounds {
            self.baseline.pop_front();
        }
        self.baseline.push_back(goodput);

        let target = sample.target;
        let max_permit = sample.max_permit.max(1);
        let decided = match self.phase {
            ProbePhase::Startup => self.probe_startup(target, goodput, max_permit),
            ProbePhase::Steady => self.probe_steady(target, goodput, max_permit),
            ProbePhase::ProbeDown => self.probe_down(target, goodput, max_permit),
            ProbePhase::ProbeUp => self.probe_up(target, goodput, max_permit, best),
        };
        ProbeOutcome::Evaluated {
            goodput,
            target: decided,
        }
    }

    fn grow_target(&self, target: i64, max_permit: i64) -> i64 {
        let ratio_step = target as i128 * self.policy.growth_percent as i128 / 100;
        let step = ratio_step.max(max_permit as i128).max(1);
        let ceiling = self.max_bytes().min(self.ramp_ceiling);
        (target as i128 + step).min(ceiling as i128) as i64
    }

    fn probe_startup(&mut self, target: i64, goodput: u64, max_permit: i64) -> Option<i64> {
        let improved = self.prev_goodput == 0
            || goodput * 100 >= self.prev_goodput * (100 + self.policy.min_gain_percent as u64);
        if improved {
            self.flat_rounds = 0;
            self.prev_goodput = goodput;
            self.last_good_target = target;
            let grown = self.grow_target(target, max_permit);
            if grown <= target {
                self.phase = ProbePhase::Steady;
                self.rounds_since_probe = 0;
                return Some(target);
            }
            log::info!(
                "inflight byte probe: startup {} -> {} bytes ({} B/s)",
                target,
                grown,
                goodput
            );
            return Some(grown);
        }

        // A step that still fits the same number of tasks cannot change
        // throughput (a 64-byte task in a 16 -> 80 byte budget is still one
        // task). Grow again instead of calling this window flat.
        let last_count = (self.last_good_target / max_permit).max(1);
        let now_count = (target / max_permit).max(1);
        if now_count <= last_count {
            let grown = self.grow_target(target, max_permit);
            if grown > target {
                return Some(grown);
            }
        }
        self.flat_rounds += 1;
        if self.flat_rounds < self.policy.settle_windows.max(1) {
            return None;
        }
        self.phase = ProbePhase::Steady;
        self.rounds_since_probe = 0;
        let settled = self
            .last_good_target
            .clamp(self.policy.min_bytes, self.max_bytes());
        let few_tasks = settled / max_permit < FEW_TASKS;
        if self.policy.ramp_after_gain && settled < target && few_tasks {
            // With a few tasks the ramp may have stopped for two windows
            // that happened to copy little. What they copied at the larger
            // budget is then no measure for an up test from this one: with
            // one task less it cannot copy as much, and the test that
            // would resume the ramp could not be won. A policy without
            // that test keeps them: they say how far goodput has dropped.
            self.baseline.clear();
        }
        log::info!(
            "inflight byte probe: startup settled at {} bytes ({} B/s)",
            settled,
            goodput
        );
        Some(settled)
    }

    fn probe_steady(&mut self, target: i64, goodput: u64, max_permit: i64) -> Option<i64> {
        self.rounds_since_probe += 1;
        let baseline = *self.baseline.iter().max().unwrap_or(&goodput);
        let dropped =
            baseline > 0 && goodput * 100 < baseline * (100 - self.policy.drop_percent as u64);
        let due = self.rounds_since_probe >= self.policy.probe_interval_rounds.max(1);
        let allowed = self.rounds_since_probe >= self.policy.min_probe_interval_rounds.max(1);
        if !(due || (dropped && allowed)) {
            return None;
        }
        // Never probe below one task's real footprint: a smaller budget is
        // clamped on admission and cannot be compared.
        let floor = self.policy.min_bytes.max(max_permit);
        let down = (target as i128 * 3 / 4).max(floor as i128) as i64;
        if down >= target {
            // At the floor (or below one task) there is nothing to compare a
            // down test against; probe up instead so a bandwidth increase can
            // still be discovered.
            let ratio = target as i128 * self.policy.probe_step_percent as i128 / 100;
            let step = ratio.max(max_permit as i128).max(1);
            let up = (target as i128 + step).min(self.max_bytes() as i128) as i64;
            if up <= target {
                return None;
            }
            self.probe_base_w = target;
            self.probe_base_g = goodput;
            self.phase = ProbePhase::ProbeUp;
            self.up_windows = 0;
            log::info!(
                "inflight byte probe: up-only test {} -> {} bytes ({} B/s)",
                target,
                up,
                goodput
            );
            return Some(up);
        }
        self.probe_base_w = target;
        self.probe_base_g = goodput;
        self.phase = ProbePhase::ProbeDown;
        log::info!(
            "inflight byte probe: down test {} -> {} bytes ({} B/s, baseline {} B/s)",
            target,
            down,
            goodput,
            baseline
        );
        Some(down)
    }

    fn probe_down(&mut self, target: i64, goodput: u64, max_permit: i64) -> Option<i64> {
        // Keep the smaller budget unless it lost more than the dead band;
        // otherwise the up test starts from the budget the cycle began with.
        let dead_band = 100u64.saturating_sub(self.policy.probe_gain_percent as u64);
        if goodput * 100 >= self.probe_base_g * dead_band {
            self.probe_base_w = target;
            self.probe_base_g = goodput;
        }
        self.start_up_test(goodput, max_permit)
    }

    fn start_up_test(&mut self, goodput: u64, max_permit: i64) -> Option<i64> {
        // The up step is `probe_step_percent` but never less than one task, so
        // a budget that fits only one task can still discover a second one.
        let ratio = self.probe_base_w as i128 * self.policy.probe_step_percent as i128 / 100;
        let step = ratio.max(max_permit as i128).max(1);
        let up = (self.probe_base_w as i128 + step).min(self.max_bytes() as i128) as i64;
        if up <= self.probe_base_w {
            self.phase = ProbePhase::Steady;
            self.rounds_since_probe = 0;
            return Some(self.probe_base_w);
        }
        self.phase = ProbePhase::ProbeUp;
        self.up_windows = 0;
        log::info!(
            "inflight byte probe: up test {} -> {} bytes ({} B/s)",
            self.probe_base_w,
            up,
            goodput
        );
        Some(up)
    }

    fn probe_up(&mut self, target: i64, goodput: u64, max_permit: i64, best: u64) -> Option<i64> {
        let first = self.up_windows == 0;
        self.up_windows += 1;
        if first {
            // Not the windows of the test itself.
            self.up_reference = best.max(self.probe_base_g);
        }
        let gains =
            goodput * 100 >= self.probe_base_g * (100 + self.policy.probe_gain_percent as u64);
        // Where the budget is all that limits goodput, a larger budget buys
        // goodput in proportion. Half of that, over the best the baseline
        // has seen, says the knee is above. The acceptance bar alone is
        // within what goodput moves by itself from one window to the next.
        let base = self.probe_base_w.max(1) as u128;
        let step = (target - self.probe_base_w).max(0) as u128;
        let scales = goodput as u128 * 2 * base >= self.up_reference as u128 * (2 * base + step);
        // The first window says whether the larger budget is kept.
        let kept = !first || gains;
        let grown = self.grow_target(target, max_permit);
        if kept && self.policy.ramp_after_gain && grown > target {
            if gains && scales {
                // Go on as the ramp does after a window that gained: grow,
                // and settle back here if that buys nothing.
                self.phase = ProbePhase::Startup;
                self.flat_rounds = 0;
                self.prev_goodput = goodput;
                self.last_good_target = target;
                log::info!(
                    "inflight byte probe: up test won at {} bytes ({} B/s), ramping to {}",
                    target,
                    goodput,
                    grown
                );
                return Some(grown);
            }
            let few_tasks = target / max_permit.max(1) < FEW_TASKS;
            if few_tasks && self.up_windows < UP_TEST_WINDOWS {
                // Kept, and one of the next windows may still show that
                // the knee is above; see [`UP_TEST_WINDOWS`].
                return None;
            }
        }
        let final_target = if kept { target } else { self.probe_base_w };
        self.phase = ProbePhase::Steady;
        self.rounds_since_probe = 0;
        log::info!(
            "inflight byte probe: steady at {} bytes after up test ({} B/s)",
            final_target,
            goodput
        );
        Some(final_target)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn policy() -> ProbePolicy {
        ProbePolicy {
            growth_percent: 100,
            min_gain_percent: 25,
            settle_windows: 1,
            warmup_windows: 0,
            probe_interval_rounds: 1,
            min_probe_interval_rounds: 1,
            ..ProbePolicy::new(100, 10_000, Duration::from_secs(1))
        }
    }

    fn sample(target: i64, delta: i64) -> WindowSample {
        WindowSample {
            target,
            delta,
            elapsed: Duration::from_secs(1),
            binding: true,
            max_permit: 90,
        }
    }

    fn target_of(outcome: ProbeOutcome) -> Option<i64> {
        match outcome {
            ProbeOutcome::Evaluated { target, .. } => target,
            ProbeOutcome::Dropped(_) => None,
        }
    }

    #[test]
    fn unbinding_windows_are_dropped_with_a_reason() {
        let mut prober = BudgetProber::new(policy());
        assert_eq!(
            prober.on_window(sample(100, 0)),
            ProbeOutcome::Dropped(DropReason::Idle)
        );
        assert_eq!(
            prober.on_window(WindowSample {
                binding: false,
                ..sample(100, 1000)
            }),
            ProbeOutcome::Dropped(DropReason::AppLimited)
        );
        assert_eq!(prober.phase(), ProbePhase::Startup);
    }

    #[test]
    fn a_lowered_ceiling_stops_growth_and_up_tests() {
        let mut prober = BudgetProber::new(policy());
        assert_eq!(target_of(prober.on_window(sample(100, 100))), Some(200));
        prober.set_ceiling(200);
        // Improving, but 200 is the ceiling: stay and go steady.
        assert_eq!(target_of(prober.on_window(sample(200, 300))), Some(200));
        assert_eq!(prober.phase(), ProbePhase::Steady);
        // Steady probes down, and the up test cannot go past the ceiling.
        assert_eq!(target_of(prober.on_window(sample(200, 300))), Some(150));
        // The up step is one task (90) because 25% of 150 is smaller.
        assert_eq!(target_of(prober.on_window(sample(150, 300))), Some(200));
        assert_eq!(target_of(prober.on_window(sample(200, 300))), Some(150));
    }

    #[test]
    fn rebase_continues_in_steady_state_from_the_given_budget() {
        let mut prober = BudgetProber::new(policy());
        prober.rebase(400);
        assert_eq!(prober.phase(), ProbePhase::Steady);
        // The first steady round probes down from the rebased budget, not from
        // the range minimum.
        assert_eq!(target_of(prober.on_window(sample(400, 500))), Some(300));
    }

    #[test]
    fn an_up_test_that_scales_resumes_the_ramp_when_the_policy_says_so() {
        // The budget is 400 and the down test loses a quarter of the
        // goodput, so the up test starts from 400 and tries 500. Returns
        // the probe after an up test that copied `delta`.
        let up_test = |ramp_after_gain: bool, delta: i64| {
            let mut prober = BudgetProber::new(ProbePolicy {
                ramp_after_gain,
                ..policy()
            });
            prober.rebase(400);
            assert_eq!(target_of(prober.on_window(sample(400, 400))), Some(300));
            assert_eq!(target_of(prober.on_window(sample(300, 300))), Some(500));
            let decided = target_of(prober.on_window(sample(500, delta)));
            (prober, decided)
        };

        // A quarter more budget bought a quarter more goodput: the knee is
        // above. Grow as the ramp does while it gains, and return to the
        // last budget that gained when it stops.
        let (mut prober, decided) = up_test(true, 500);
        assert_eq!(decided, Some(1000));
        assert_eq!(prober.phase(), ProbePhase::Startup);
        assert_eq!(target_of(prober.on_window(sample(1000, 1000))), Some(2000));
        assert_eq!(target_of(prober.on_window(sample(2000, 1000))), Some(1000));
        assert_eq!(prober.phase(), ProbePhase::Steady);

        // 7.5% more goodput passes the acceptance bar, and is less than
        // half of what the step is worth: kept, and no ramp, in none of
        // the windows the test has to show more.
        let (mut prober, decided) = up_test(true, 430);
        assert_eq!(decided, None);
        assert_eq!(prober.phase(), ProbePhase::ProbeUp);
        assert_eq!(target_of(prober.on_window(sample(500, 430))), None);
        assert_eq!(target_of(prober.on_window(sample(500, 430))), Some(500));
        assert_eq!(prober.phase(), ProbePhase::Steady);

        // A policy without it keeps the budget that won and holds.
        let (prober, decided) = up_test(false, 500);
        assert_eq!(decided, Some(500));
        assert_eq!(prober.phase(), ProbePhase::Steady);
    }

    /// The up test of the test above, after a first window that copied
    /// `delta`.
    fn after_one_window_of_an_up_test(delta: i64) -> (BudgetProber, Option<i64>) {
        let mut prober = BudgetProber::new(ProbePolicy {
            ramp_after_gain: true,
            ..policy()
        });
        prober.rebase(400);
        assert_eq!(target_of(prober.on_window(sample(400, 400))), Some(300));
        assert_eq!(target_of(prober.on_window(sample(300, 300))), Some(500));
        let decided = target_of(prober.on_window(sample(500, delta)));
        (prober, decided)
    }

    #[test]
    fn an_up_test_that_won_has_three_windows_to_show_that_it_scales() {
        // The first window gains 7.5%: the budget is kept, and whether the
        // knee is above is still open. The second shows the quarter.
        let (mut prober, decided) = after_one_window_of_an_up_test(430);
        assert_eq!(decided, None);
        assert_eq!(target_of(prober.on_window(sample(500, 500))), Some(1000));
        assert_eq!(prober.phase(), ProbePhase::Startup);

        // So does the third.
        let (mut prober, _) = after_one_window_of_an_up_test(430);
        assert_eq!(target_of(prober.on_window(sample(500, 430))), None);
        assert_eq!(target_of(prober.on_window(sample(500, 500))), Some(1000));

        // A fourth is a window of steady state: the next probe cycle
        // starts from it.
        let (mut prober, _) = after_one_window_of_an_up_test(430);
        assert_eq!(target_of(prober.on_window(sample(500, 430))), None);
        assert_eq!(target_of(prober.on_window(sample(500, 430))), Some(500));
        assert_eq!(target_of(prober.on_window(sample(500, 500))), Some(375));
        assert_eq!(prober.phase(), ProbePhase::ProbeDown);

        // The gain is counted from the best window before the test, not
        // from the windows of the test: 450 is an eighth more than 400,
        // and not an eighth more than the 440 before it.
        let (mut prober, _) = after_one_window_of_an_up_test(440);
        assert_eq!(target_of(prober.on_window(sample(500, 450))), Some(1000));

        // A test that lost is over: the budget is back where it was.
        let (prober, decided) = after_one_window_of_an_up_test(410);
        assert_eq!(decided, Some(400));
        assert_eq!(prober.phase(), ProbePhase::Steady);
    }

    /// The up test of the tests above with tasks of which the larger
    /// budget holds eight: one window says what there is to say. With
    /// tasks a little larger it holds seven, which is a few.
    #[test]
    fn an_up_test_at_eight_tasks_has_one_window() {
        let after_one_window = |permit: i64| {
            let mut prober = BudgetProber::new(ProbePolicy {
                ramp_after_gain: true,
                ..policy()
            });
            let small = |target: i64, delta: i64| WindowSample {
                max_permit: permit,
                ..sample(target, delta)
            };
            prober.rebase(400);
            assert_eq!(target_of(prober.on_window(small(400, 400))), Some(300));
            assert_eq!(target_of(prober.on_window(small(300, 300))), Some(500));
            let decided = target_of(prober.on_window(small(500, 430)));
            (decided, prober.phase())
        };
        assert_eq!(after_one_window(62), (Some(500), ProbePhase::Steady));
        assert_eq!(after_one_window(63), (None, ProbePhase::ProbeUp));
    }

    /// The ramp goes from one task to two, which copy a tenth more, and
    /// settles back at one. `permit` is the size of a task.
    fn settled_back_at_the_low_end(permit: i64) -> BudgetProber {
        let mut prober = BudgetProber::new(ProbePolicy {
            ramp_after_gain: true,
            ..policy()
        });
        let window = |target: i64, delta: i64| WindowSample {
            max_permit: permit,
            ..sample(target, delta)
        };
        assert_eq!(target_of(prober.on_window(window(100, 100))), Some(200));
        assert_eq!(target_of(prober.on_window(window(200, 110))), Some(100));
        assert_eq!(prober.phase(), ProbePhase::Steady);
        prober
    }

    #[test]
    fn a_ramp_that_settles_back_at_a_few_tasks_forgets_the_larger_budget() {
        // One task of 90. The next test tries a second one, 190, and
        // copies 150: half of what 90 more are worth over the 100 that
        // one task copied, and not over the 110 that two had copied.
        let mut prober = settled_back_at_the_low_end(90);
        assert_eq!(target_of(prober.on_window(sample(100, 100))), Some(190));
        assert_eq!(target_of(prober.on_window(sample(190, 150))), Some(380));
        assert_eq!(prober.phase(), ProbePhase::Startup);

        // Ten tasks of 10: what the larger budget copied is still the
        // measure. 120 with a quarter more budget is an eighth more than
        // 100, and not than 110.
        let mut prober = settled_back_at_the_low_end(10);
        let window = |target: i64, delta: i64| WindowSample {
            max_permit: 10,
            ..sample(target, delta)
        };
        assert_eq!(target_of(prober.on_window(window(100, 100))), Some(125));
        assert_eq!(target_of(prober.on_window(window(125, 120))), Some(125));
        assert_eq!(prober.phase(), ProbePhase::Steady);
    }

    #[test]
    fn restart_goes_back_to_the_ramp_at_the_low_end() {
        let mut prober = BudgetProber::new(policy());
        prober.rebase(400);
        prober.set_ceiling(800);
        prober.restart();
        assert_eq!(prober.phase(), ProbePhase::Startup);
        // The ramp of a new probe. The ceiling was a bound on the budget
        // that the probe had then.
        assert_eq!(target_of(prober.on_window(sample(100, 100))), Some(200));
        assert_eq!(target_of(prober.on_window(sample(200, 200))), Some(400));
        assert_eq!(target_of(prober.on_window(sample(400, 400))), Some(800));
        assert_eq!(target_of(prober.on_window(sample(800, 800))), Some(1600));
    }

    #[test]
    fn an_up_test_is_measured_against_the_best_of_the_baseline() {
        let mut prober = BudgetProber::new(ProbePolicy {
            ramp_after_gain: true,
            probe_interval_rounds: 2,
            ..policy()
        });
        prober.rebase(400);
        // Goodput at 400 moves by itself: 400 in one window, 320 in the
        // next, which is the one the probe cycle starts from.
        assert_eq!(target_of(prober.on_window(sample(400, 400))), None);
        assert_eq!(target_of(prober.on_window(sample(400, 320))), Some(300));
        assert_eq!(target_of(prober.on_window(sample(300, 240))), Some(500));
        // 400 again is a quarter more than that window had, and nothing
        // that 400 had not had before: kept by the acceptance bar, no ramp.
        assert_eq!(target_of(prober.on_window(sample(500, 400))), None);
        assert_eq!(target_of(prober.on_window(sample(500, 400))), None);
        assert_eq!(target_of(prober.on_window(sample(500, 400))), Some(500));
        assert_eq!(prober.phase(), ProbePhase::Steady);
    }

    #[test]
    fn a_ramp_ceiling_bounds_the_ramp_and_not_the_up_test() {
        // As above: an up test from 400 to 500 that buys a quarter more.
        let up_test = |ramp_ceiling: i64| {
            let mut prober = BudgetProber::new(ProbePolicy {
                ramp_after_gain: true,
                ..policy()
            });
            prober.rebase(400);
            prober.set_ramp_ceiling(ramp_ceiling);
            assert_eq!(target_of(prober.on_window(sample(400, 400))), Some(300));
            assert_eq!(target_of(prober.on_window(sample(300, 300))), Some(500));
            let decided = target_of(prober.on_window(sample(500, 500)));
            (prober.phase(), decided)
        };
        // The up test went past the ceiling, and the ramp does not go on.
        assert_eq!(up_test(400), (ProbePhase::Steady, Some(500)));
        // The ramp goes up to the ceiling.
        assert_eq!(up_test(800), (ProbePhase::Startup, Some(800)));
    }

    #[test]
    fn an_abandoned_down_test_goes_on_with_the_up_test() {
        let mut prober = BudgetProber::new(policy());
        prober.rebase(400);
        // Nothing to abandon outside a down test.
        assert_eq!(prober.abandon_down(90), None);
        assert_eq!(target_of(prober.on_window(sample(400, 400))), Some(300));
        // From the budget the cycle began with, not from the smaller one.
        assert_eq!(prober.abandon_down(90), Some(500));
        assert_eq!(prober.phase(), ProbePhase::ProbeUp);
        // And judged against the goodput that budget had.
        assert_eq!(target_of(prober.on_window(sample(500, 410))), Some(400));
        assert_eq!(prober.phase(), ProbePhase::Steady);
    }
}
