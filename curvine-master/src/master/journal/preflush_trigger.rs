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

use crate::master::meta::store::RocksInodeStore;
use curvine_config::JournalConf;
use curvine_runtime::common::TimeSpent;
use curvine_runtime::runtime::{RpcRuntime, Runtime};
use curvine_runtime::sync::AtomicBool;
use log::{info, warn};
use std::sync::Arc;

/// Pre-flush trigger for periodic snapshots.
///
/// Once entries since the last snapshot reach `preflush_threshold` percent of
/// `snapshot_entries`, it schedules an asynchronous RocksDB flush so the
/// upcoming checkpoint starts with a smaller memtable. Skipped when WAL is
/// enabled, since checkpoint carries the WAL files instead. Firing is limited
/// to the entry that crosses the threshold; the guard is reset once the async
/// flush finishes, so the next cycle cannot overlap it.
pub(crate) struct PreflushTrigger {
    threshold_entries: u64,
    triggered: Arc<AtomicBool>,
    rt: Arc<Runtime>,
}

impl PreflushTrigger {
    pub(crate) fn new(conf: &JournalConf, rt: Arc<Runtime>) -> Self {
        let percent = conf.preflush_threshold.min(100);
        let threshold_entries = if conf.snapshot_entries <= 1 || percent == 0 {
            0
        } else {
            let threshold = (conf.snapshot_entries as u128 * percent as u128).div_ceil(100) as u64;
            if percent == 100 {
                threshold
            } else {
                threshold.min(conf.snapshot_entries - 1)
            }
        };
        Self {
            threshold_entries,
            triggered: Arc::new(AtomicBool::new(false)),
            rt,
        }
    }

    pub(crate) fn maybe_flush(&self, entries: u64, store: &Arc<RocksInodeStore>) {
        if !store.db.conf().disable_wal {
            return;
        }

        if !self.should_flush(entries) {
            return;
        }
        let gate = store.flush_gate();
        let store = Arc::downgrade(store);
        let triggered = self.triggered.clone();
        let threshold_entries = self.threshold_entries;
        self.rt.spawn_blocking(move || {
            let _gate = gate.lock().unwrap_or_else(|e| e.into_inner());
            let Some(store) = store.upgrade() else {
                triggered.set(false);
                return;
            };

            let spend = TimeSpent::new();
            let result = store.db.flush(true);
            drop(store);
            triggered.set(false);

            match result {
                Ok(()) => info!(
                    "journal preflush done, entries {}, threshold_entries {}, cost {} ms",
                    entries,
                    threshold_entries,
                    spend.used_ms()
                ),
                Err(e) => warn!(
                    "journal preflush failed, entries {}, threshold_entries {}, cost {} ms: {}",
                    entries,
                    threshold_entries,
                    spend.used_ms(),
                    e
                ),
            }
        });
    }

    fn should_flush(&self, entries: u64) -> bool {
        // Entries increment by one per send, so equality fires once per snapshot
        // cycle; the guard is reset after the async flush finishes.
        if self.threshold_entries == 0 || entries != self.threshold_entries {
            return false;
        }
        self.triggered.compare_and_set(false, true)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use curvine_rocksdb::DBConf;
    use curvine_runtime::common::Utils;
    use std::sync::OnceLock;

    fn trigger(snapshot_entries: u64, preflush_threshold: u64) -> PreflushTrigger {
        static RT: OnceLock<Arc<Runtime>> = OnceLock::new();
        let conf = JournalConf {
            snapshot_entries,
            preflush_threshold,
            ..Default::default()
        };
        PreflushTrigger::new(
            &conf,
            RT.get_or_init(|| Arc::new(Runtime::single())).clone(),
        )
    }

    #[test]
    fn flushes_once_when_entries_reach_the_threshold_percent() {
        let t = trigger(1000, 90);
        assert!(!t.should_flush(899));
        assert!(t.should_flush(900));
        assert!(!t.should_flush(901));
        assert!(!t.should_flush(1000));
    }

    #[test]
    fn reset_rearms_the_next_snapshot_cycle() {
        let t = trigger(1000, 90);
        assert!(t.should_flush(900));
        t.triggered.set(false);
        assert!(!t.should_flush(899));
        assert!(t.should_flush(900));
    }

    #[test]
    fn later_entries_in_same_cycle_do_not_retrigger() {
        let t = trigger(1000, 90);
        assert!(t.should_flush(900));
        t.triggered.set(false);
        assert!(!t.should_flush(901));
        assert!(!t.should_flush(1000));
    }

    #[test]
    fn zero_threshold_or_zero_snapshot_entries_disables_preflush() {
        let t = trigger(1000, 0);
        assert!(!t.should_flush(u64::MAX));
        let t = trigger(0, 90);
        assert!(!t.should_flush(u64::MAX));
    }

    #[test]
    fn partial_percent_rounds_up_to_whole_entries() {
        let t = trigger(3, 50);
        assert!(!t.should_flush(1));
        assert!(t.should_flush(2));
    }

    #[test]
    fn small_snapshot_entries_clamp_threshold_below_due() {
        let t = trigger(9, 90);
        assert!(!t.should_flush(7));
        assert!(t.should_flush(8));
        assert!(!t.should_flush(9));

        let t = trigger(1, 90);
        assert!(!t.should_flush(1));
        let t = trigger(1, 100);
        assert!(!t.should_flush(1));
    }

    #[test]
    fn threshold_100_triggers_at_snapshot_entries() {
        let t = trigger(1000, 100);
        assert!(!t.should_flush(999));
        assert!(t.should_flush(1000));
    }

    #[test]
    fn wal_enabled_skips_preflush() {
        let rt = Arc::new(Runtime::single());
        let (busy_tx, busy_rx) = std::sync::mpsc::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel();
        let handle = rt.spawn_blocking(move || {
            busy_tx.send(()).unwrap();
            release_rx.recv().unwrap();
        });
        busy_rx.recv().unwrap();

        let conf = JournalConf {
            snapshot_entries: 1000,
            preflush_threshold: 90,
            ..Default::default()
        };
        let trigger = PreflushTrigger::new(&conf, rt.clone());
        let db_conf = DBConf::new(Utils::test_sub_dir(format!(
            "preflush-wal-{}",
            Utils::rand_str(8)
        )))
        .set_disable_wal(false);
        let store = Arc::new(RocksInodeStore::new(db_conf, true).unwrap());

        trigger.maybe_flush(900, &store);
        assert!(!trigger.triggered.get());

        release_tx.send(()).unwrap();
        rt.block_on(async { handle.await.unwrap() });
    }

    #[test]
    fn maybe_flush_rearms_after_flush_completes() {
        let conf = JournalConf {
            snapshot_entries: 1000,
            preflush_threshold: 90,
            ..Default::default()
        };
        let trigger = PreflushTrigger::new(&conf, Arc::new(Runtime::single()));
        let db_conf = DBConf::new(Utils::test_sub_dir(format!(
            "preflush-rearm-{}",
            Utils::rand_str(8)
        )))
        .set_disable_wal(true);
        let store = Arc::new(RocksInodeStore::new(db_conf, true).unwrap());

        trigger.maybe_flush(900, &store);
        for _ in 0..100 {
            if !trigger.triggered.get() {
                break;
            }
            std::thread::sleep(std::time::Duration::from_millis(10));
        }
        assert!(!trigger.triggered.get());
        assert!(trigger.should_flush(900));
    }
}
