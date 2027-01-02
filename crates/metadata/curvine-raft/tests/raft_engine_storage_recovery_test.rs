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

//! Recovery and consistency tests for the raft-engine log backend
//! (`RaftEngineCore` / `RaftEngineLogStorage`). These mirror
//! `rocks_storage_recovery_test.rs` so both backends are held to the same
//! contract, and add the cases that are specific to raft-engine's per-group
//! consecutive-index rule: the segment map, the snapshot-beyond-tail gap, and
//! suffix overwrite.

use curvine_config::LogBackend;
use curvine_core_error::CommonResult;
use curvine_raft::conf::{JournalConf, JournalConfExt};
use curvine_raft::proto::raft::SnapshotData;
use curvine_raft::raft::storage::{LogStorage, LogStore, RaftEngineCore, RaftEngineLogStorage};
use curvine_raft::raft::RaftError;
use curvine_runtime::common::{FileUtils, Utils};
use prost::Message;
use raft::eraftpb::{ConfState, Entry, HardState, Snapshot};
use raft::{GetEntriesContext, Storage};
use raft_engine::{Config, Engine, LogBatch};

fn test_conf(name: &str) -> JournalConf {
    let conf = JournalConf {
        journal_dir: Utils::test_sub_dir(format!(
            "raft-engine-storage-{}-{}",
            name,
            Utils::rand_str(6)
        )),
        log_backend: LogBackend::RaftEngine,
        ..Default::default()
    };
    FileUtils::delete_path(&conf.journal_dir, true).unwrap();
    conf
}

fn indexed_entries(low: u64, high: u64) -> Vec<Entry> {
    (low..=high)
        .map(|index| Entry {
            index,
            term: 1,
            ..Default::default()
        })
        .collect()
}

fn snapshot_at(index: u64, term: u64) -> Snapshot {
    let mut snap = Snapshot::default();
    snap.mut_metadata().index = index;
    snap.mut_metadata().term = term;
    snap.mut_metadata().mut_conf_state().voters = vec![1, 2, 3];
    snap
}

// Write raw metadata into the engine's meta group, like the RocksDB tests use
// DBEngine directly. The store under test must be dropped first: raft-engine
// locks its directory.
fn put_meta(conf: &JournalConf, key: &'static [u8], value: Vec<u8>) {
    let engine = Engine::open(Config {
        dir: conf.journal_dir.clone(),
        ..Default::default()
    })
    .unwrap();
    let mut batch = LogBatch::default();
    batch
        .put(RaftEngineCore::META_GROUP, key.to_vec(), value)
        .unwrap();
    engine.write(&mut batch, true).unwrap();
}

fn persist_snapshot(conf: &JournalConf, index: u64) {
    put_meta(
        conf,
        RaftEngineCore::SNAP_KEY,
        snapshot_at(index, 7).encode_to_vec(),
    );
}

fn assert_reseed_required(error: impl ToString, commit: u64, lower: u64, upper: u64) {
    let message = error.to_string();
    assert!(
        message.contains(&format!("hard_state.commit={commit}")),
        "missing commit in error: {message}"
    );
    assert!(
        message.contains(&format!("[{lower}, {upper}]")),
        "missing durable range in error: {message}"
    );
    assert!(
        message.contains("Restore a consistent master meta+journal pair from a healthy voter"),
        "missing operator hint in error: {message}"
    );
}

// Run RaftEngineCore::new and return its panic message.
fn open_panic_message(conf: &JournalConf) -> String {
    let payload = std::panic::catch_unwind(|| RaftEngineCore::new(conf, false))
        .err()
        .expect("RaftEngineCore::new must panic");
    payload
        .downcast_ref::<String>()
        .cloned()
        .or_else(|| payload.downcast_ref::<&str>().map(|s| s.to_string()))
        .unwrap_or_default()
}

// Like DBEngine::new, the backend creates the whole journal_dir path, so a
// journal_dir whose parents do not exist yet opens on both the format and the
// normal path.
#[test]
fn journal_dir_with_missing_parents_is_created() -> CommonResult<()> {
    let base = test_conf("missing-parents");
    let root = base.journal_dir.clone();
    for format in [true, false] {
        FileUtils::delete_path(&root, true)?;
        let mut conf = base.clone();
        conf.journal_dir = format!("{root}/a/b/journal");
        {
            let mut storage = RaftEngineCore::new(&conf, format);
            storage.append(&indexed_entries(1, 3))?;
        }

        let mut storage = RaftEngineCore::new(&conf, false);
        storage.init_state()?;
        assert_eq!(storage.scan_entries(1, 4)?, indexed_entries(1, 3));
    }
    FileUtils::delete_path(&root, true)?;
    Ok(())
}

// A journal_dir that cannot be created or opened fails at construction with
// the directory and an operator hint, not a bare engine error.
#[test]
fn unopenable_journal_dir_panics_with_an_operator_hint() -> CommonResult<()> {
    let mut conf = test_conf("unopenable");
    let root = conf.journal_dir.clone();
    FileUtils::create_dir(&root, true)?;
    let file = format!("{root}/not-a-dir");
    std::fs::write(&file, b"x")?;

    // journal_dir is a regular file: Engine::open fails.
    conf.journal_dir = file.clone();
    let message = open_panic_message(&conf);
    assert!(
        message.contains(&format!("failed to open raft-engine journal dir {file}")),
        "{message}"
    );
    assert!(
        message.contains("Check that journal.journal_dir"),
        "{message}"
    );
    assert!(
        message.contains("restore a consistent master meta+journal pair from a healthy voter"),
        "{message}"
    );

    // A parent of journal_dir is a regular file: creating the path fails.
    conf.journal_dir = format!("{file}/journal");
    let message = open_panic_message(&conf);
    assert!(
        message.contains(&format!(
            "failed to create raft-engine journal dir {}",
            conf.journal_dir
        )),
        "{message}"
    );
    assert!(
        message.contains("Check that journal.journal_dir"),
        "{message}"
    );
    assert!(!message.contains("healthy voter"), "{message}");

    FileUtils::delete_path(&root, true)?;
    Ok(())
}

#[test]
fn snapshot_covered_entries_survive_reopen_until_compacted() -> CommonResult<()> {
    let conf = test_conf("snapshot-replay-reopen");
    let entries = indexed_entries(1, 10);
    {
        let mut storage = RaftEngineCore::new(&conf, true);
        storage.append(&entries)?;
        storage.set_hard_state(HardState {
            term: 1,
            commit: 10,
            ..Default::default()
        })?;
        storage.apply_snapshot(snapshot_at(6, 1))?;
    }

    let mut storage = RaftEngineCore::new(&conf, false);
    storage.init_state()?;
    assert_eq!(storage.first_index(), 7);
    assert_eq!(storage.scan_entries(4, 8)?, entries[3..7]);
    storage.compact(5)?;

    drop(storage);
    let mut storage = RaftEngineCore::new(&conf, false);
    storage.init_state()?;
    assert_eq!(storage.first_index(), 7);
    assert!(storage.scan_entries(1, 5)?.is_empty());
    assert_eq!(storage.scan_entries(5, 8)?, entries[4..7]);
    Ok(())
}

#[test]
fn hard_state_can_precede_entries_within_one_ready() -> CommonResult<()> {
    let conf = test_conf("commit-before-append");
    {
        let mut storage = RaftEngineCore::new(&conf, true);
        storage.set_hard_state(HardState {
            term: 7,
            vote: 1,
            commit: 1,
        })?;
        storage.append(&[Entry {
            term: 7,
            index: 1,
            ..Default::default()
        }])?;
    }

    let mut reopened = RaftEngineCore::new(&conf, false);
    assert_eq!(reopened.init_state()?.hard_state.commit, 1);
    Ok(())
}

#[test]
fn startup_rejects_a_hard_state_beyond_the_durable_log_tail() {
    let conf = test_conf("startup");
    put_meta(
        &conf,
        RaftEngineCore::STATE_KEY,
        HardState {
            term: 7,
            vote: 1,
            commit: 42,
        }
        .encode_to_vec(),
    );

    let error = RaftEngineCore::new(&conf, false).init_state().unwrap_err();
    assert_reseed_required(error, 42, 0, 0);
}

#[test]
fn startup_rejects_a_hard_state_below_the_compacted_prefix() {
    let conf = test_conf("startup-lower-bound");
    let mut batch_value = Vec::new();
    batch_value.extend_from_slice(&101u64.to_be_bytes());
    batch_value.extend_from_slice(&110u64.to_be_bytes());
    put_meta(&conf, RaftEngineCore::INDEX_KEY, batch_value);
    put_meta(
        &conf,
        RaftEngineCore::STATE_KEY,
        HardState {
            term: 7,
            vote: 1,
            commit: 99,
        }
        .encode_to_vec(),
    );

    let error = RaftEngineCore::new(&conf, false).init_state().unwrap_err();
    assert_reseed_required(error, 99, 100, 110);
}

#[test]
fn snapshot_only_storage_restarts_at_the_snapshot_index() {
    let conf = test_conf("snapshot-only");
    {
        let mut storage = RaftEngineCore::new(&conf, true);
        storage.apply_snapshot(snapshot_at(100, 7)).unwrap();
    }

    let mut storage = RaftEngineCore::new(&conf, false);
    let state = storage.init_state().unwrap();
    assert_eq!(state.hard_state.commit, 100);
    assert_eq!(state.conf_state.voters, vec![1, 2, 3]);
    assert_eq!(storage.first_index(), 101);
    assert_eq!(storage.last_index(), 100);
}

#[test]
fn snapshot_install_compacts_the_durable_log_range() {
    let conf = test_conf("snapshot-compacts-range");
    {
        let mut storage = RaftEngineCore::new(&conf, true);
        let entries: Vec<_> = (1..=3u64)
            .map(|index| Entry {
                term: 7,
                index,
                ..Default::default()
            })
            .collect();
        storage.append(&entries).unwrap();
        storage.apply_snapshot(snapshot_at(3, 7)).unwrap();
    }

    let mut storage = RaftEngineCore::new(&conf, false);
    assert_eq!(storage.init_state().unwrap().hard_state.commit, 3);
    assert_eq!(storage.first_index(), 4);
    assert_eq!(storage.last_index(), 3);
}

#[test]
fn restart_accepts_snapshot_adjacent_to_first_retained_log() {
    let conf = test_conf("snapshot-adjacent");
    {
        let mut storage = RaftEngineCore::new(&conf, true);
        storage.append(&indexed_entries(1, 3)).unwrap();
        storage.compact(3).unwrap();
    }

    persist_snapshot(&conf, 2);

    let mut storage = RaftEngineCore::new(&conf, false);
    let persisted_snapshot = storage.last_snapshot().unwrap();
    storage.apply_snapshot(persisted_snapshot).unwrap();
    assert_eq!(storage.first_index(), 3);
    assert_eq!(storage.last_index(), 3);
}

#[test]
fn snapshot_with_gap_before_first_retained_log_is_rejected() {
    let conf = test_conf("snapshot-gap");
    {
        let mut storage = RaftEngineCore::new(&conf, true);
        storage.append(&indexed_entries(1, 4)).unwrap();
        storage.compact(4).unwrap();
    }

    persist_snapshot(&conf, 2);

    let mut storage = RaftEngineCore::new(&conf, false);
    let error: RaftError = storage
        .apply_snapshot(storage.last_snapshot().unwrap())
        .unwrap_err();
    assert!(error.is_snapshot_out_of_date(), "unexpected error: {error}");
}

#[test]
fn startup_rejects_corrupt_persisted_raft_metadata() {
    let cases = [
        (
            "index-range",
            RaftEngineCore::INDEX_KEY,
            "failed to decode raft index range",
        ),
        (
            "hard-state",
            RaftEngineCore::STATE_KEY,
            "failed to decode raft hard state",
        ),
        (
            "snapshot",
            RaftEngineCore::SNAP_KEY,
            "failed to decode raft snapshot",
        ),
        (
            "conf-state",
            RaftEngineCore::CONF_STATE_KEY,
            "failed to decode raft conf state",
        ),
        (
            "recovery-state",
            RaftEngineCore::RECOVERY_KEY,
            "corrupt recovery state in storage",
        ),
        (
            "segment-map",
            RaftEngineCore::SEGMENTS_KEY,
            "failed to decode raft segment map",
        ),
    ];

    for (name, key, expected) in cases {
        let conf = test_conf(name);
        put_meta(&conf, key, vec![0xff]);

        let error = RaftEngineCore::new(&conf, false)
            .init_state()
            .unwrap_err()
            .to_string();
        assert!(error.contains(expected), "{name}: {error}");
        assert!(
            error.contains("corrupted local directory"),
            "{name}: {error}"
        );
    }
}

#[test]
fn startup_rejects_a_segment_map_pointing_at_a_missing_group() {
    let conf = test_conf("segment-missing");
    {
        let mut storage = RaftEngineCore::new(&conf, true);
        storage.append(&indexed_entries(1, 3)).unwrap();
    }
    // Map a segment group the engine has no entries for.
    let mut segments = Vec::new();
    segments.extend_from_slice(&1u32.to_be_bytes());
    segments.extend_from_slice(&99u64.to_be_bytes());
    put_meta(&conf, RaftEngineCore::SEGMENTS_KEY, segments);

    let error = RaftEngineCore::new(&conf, false)
        .init_state()
        .unwrap_err()
        .to_string();
    assert!(
        error.contains("segment group 99 is mapped but holds no entries"),
        "{error}"
    );
}

#[test]
fn recovery_state_round_trip_and_cleanup() {
    let conf = test_conf("recovery-state");
    {
        let mut storage = RaftEngineCore::new(&conf, true);
        assert_eq!(storage.recovery_state(), None);
        storage.set_recovery_state(Some(42)).unwrap();
        assert_eq!(storage.recovery_state(), Some(42));
    }

    {
        let mut storage = RaftEngineCore::new(&conf, false);
        assert_eq!(storage.recovery_state(), Some(42));
        storage.set_recovery_state(None).unwrap();
        assert_eq!(storage.recovery_state(), None);
    }

    {
        let storage = RaftEngineCore::new(&conf, false);
        assert_eq!(storage.recovery_state(), None);
    }
}

// raft-engine requires consecutive indexes per group, so an overlapping append
// must replace the suffix inside the active segment, and that must survive a
// reopen.
#[test]
fn overwritten_suffix_survives_reopen() -> CommonResult<()> {
    let conf = test_conf("overwrite");
    {
        let mut storage = RaftEngineCore::new(&conf, true);
        storage.append(&indexed_entries(1, 5))?;
        storage.append(&[Entry {
            index: 3,
            term: 2,
            ..Default::default()
        }])?;
    }

    let mut storage = RaftEngineCore::new(&conf, false);
    storage.init_state()?;
    assert_eq!(storage.first_index(), 1);
    assert_eq!(storage.last_index(), 3);
    assert_eq!(storage.get_check(3)?.term, 2);
    assert!(storage.get(4)?.is_none());
    assert_eq!(
        storage.scan_entries(1, 4)?,
        vec![
            Entry {
                index: 1,
                term: 1,
                ..Default::default()
            },
            Entry {
                index: 2,
                term: 1,
                ..Default::default()
            },
            Entry {
                index: 3,
                term: 2,
                ..Default::default()
            },
        ]
    );
    Ok(())
}

// The case a single raft-engine group cannot represent: a snapshot installed
// beyond the log tail advances the logical floor past the physical tail, while
// the older entries must stay replayable for UFS. The next append lands in a
// new segment; the old segment keeps the retained entries until compaction.
#[test]
fn snapshot_beyond_tail_opens_a_new_segment_and_keeps_replay_entries() -> CommonResult<()> {
    let conf = test_conf("snapshot-gap-segments");
    let old = indexed_entries(1, 5);
    {
        let mut storage = RaftEngineCore::new(&conf, true);
        storage.append(&old)?;
        storage.set_hard_state(HardState {
            term: 1,
            commit: 5,
            ..Default::default()
        })?;
        // Snapshot at 10, beyond the physical tail 5.
        storage.apply_snapshot(snapshot_at(10, 2))?;
        assert_eq!(storage.first_index(), 11);
        assert_eq!(storage.last_index(), 10);
        // UFS replay still owes 1..=5.
        assert_eq!(storage.scan_entries(1, 6)?, old);

        // The raft tail continues at 11: a hole inside the old group, so the
        // append must open a new segment instead of failing.
        storage.append(&indexed_entries(11, 12))?;
        assert_eq!(storage.last_index(), 12);
        assert_eq!(
            storage.scan_entries(1, 13)?,
            [&old[..], &indexed_entries(11, 12)[..]].concat()
        );
    }

    let mut storage = RaftEngineCore::new(&conf, false);
    storage.init_state()?;
    assert_eq!(storage.first_index(), 11);
    assert_eq!(storage.last_index(), 12);
    // Retained pre-snapshot entries survive the reopen for UFS replay.
    assert_eq!(storage.scan_entries(1, 6)?, old);
    assert_eq!(storage.scan_entries(11, 13)?, indexed_entries(11, 12));
    drop(storage);

    // Storage-level reads through the wrapper (raft-engine locks its dir, so
    // only one store may be open at a time).
    {
        let store = RaftEngineLogStorage::from_conf(&conf, false);
        // term() at the snapshot index reports the snapshot term.
        assert_eq!(Storage::term(&store, 10).unwrap(), 2);
        assert_eq!(Storage::term(&store, 11).unwrap(), 1);
        // Below the logical floor term() is Compacted even though the entry is
        // physically retained, same as the RocksDB backend.
        assert!(matches!(
            Storage::term(&store, 5),
            Err(raft::Error::Store(raft::StorageError::Compacted))
        ));
        // Bounded raft reads work across the segment gap.
        assert_eq!(
            Storage::entries(&store, 11, 13, None, GetEntriesContext::empty(false)).unwrap(),
            indexed_entries(11, 12)
        );
    }

    // Compaction reclaims the retained prefix once replay passed it, without
    // moving the advertised floor.
    let mut storage = RaftEngineCore::new(&conf, false);
    storage.init_state()?;
    storage.compact(6)?;
    assert_eq!(storage.first_index(), 11);
    assert!(storage.scan_entries(1, 6)?.is_empty());
    assert_eq!(storage.scan_entries(11, 13)?, indexed_entries(11, 12));

    drop(storage);
    let mut storage = RaftEngineCore::new(&conf, false);
    storage.init_state()?;
    assert_eq!(storage.first_index(), 11);
    assert!(storage.scan_entries(1, 6)?.is_empty());
    assert_eq!(storage.scan_entries(11, 13)?, indexed_entries(11, 12));
    Ok(())
}

// Compaction below the floor removes the snapshot-covered prefix but must not
// move the advertised first_index; once replay passes the floor, the floor
// moves. Mirrors the RocksDB unit tests of the same names.
#[test]
fn compact_reclaims_the_keys_a_snapshot_installed_over() -> CommonResult<()> {
    let conf = test_conf("snapshot-reclaim");
    let mut storage = RaftEngineCore::new(&conf, true);
    storage.append(&indexed_entries(1, 10))?;
    storage.apply_snapshot(snapshot_at(6, 2))?;
    assert_eq!(storage.first_index(), 7);

    storage.compact(5)?;
    assert_eq!(storage.first_index(), 7);
    assert!(storage.scan_entries(1, 5)?.is_empty());
    assert_eq!(
        storage
            .scan_entries(4, 8)?
            .iter()
            .map(|e| e.index)
            .collect::<Vec<_>>(),
        vec![5, 6, 7]
    );

    storage.compact(9)?;
    assert_eq!(storage.first_index(), 9);
    assert!(storage.scan_entries(5, 9)?.is_empty());
    Ok(())
}

// A snapshot from a newer term clears the stale vote; one at the same term
// keeps it. Mirrors the RocksDB backend's election-safety guards.
#[test]
fn apply_snapshot_newer_term_clears_prior_vote_but_same_term_keeps_it() -> CommonResult<()> {
    let conf = test_conf("vote");
    let mut storage = RaftEngineCore::new(&conf, true);
    storage.append(&indexed_entries(1, 5))?;
    storage.set_hard_state(HardState {
        term: 5,
        vote: 3,
        commit: 5,
    })?;
    storage.apply_snapshot(snapshot_at(4, 9))?;
    assert_eq!(storage.hard_state().term, 9);
    assert_eq!(storage.hard_state().vote, 0);
    assert_eq!(storage.hard_state().commit, 5);

    let conf2 = test_conf("vote-same-term");
    let mut storage = RaftEngineCore::new(&conf2, true);
    storage.append(&indexed_entries(1, 5))?;
    storage.set_hard_state(HardState {
        term: 9,
        vote: 3,
        commit: 5,
    })?;
    storage.apply_snapshot(snapshot_at(4, 9))?;
    assert_eq!(storage.hard_state().term, 9);
    assert_eq!(storage.hard_state().vote, 3);
    Ok(())
}

// A request past the persisted snapshot index is temporarily unavailable, not
// relabelled. Mirrors the RocksDB backend.
#[test]
fn snapshot_past_the_persisted_index_is_temporarily_unavailable() -> CommonResult<()> {
    let conf = test_conf("relabel");
    let store = RaftEngineLogStorage::from_conf(&conf, true);
    store.append(&indexed_entries(1, 10))?;
    store.set_hard_state(&HardState {
        term: 10,
        commit: 10,
        ..Default::default()
    })?;
    store.apply_snapshot(snapshot_at(3, 3))?;

    assert_eq!(
        Storage::snapshot(&store, 3, 0)
            .unwrap()
            .get_metadata()
            .index,
        3
    );
    assert_eq!(
        Storage::snapshot(&store, 0, 0)
            .unwrap()
            .get_metadata()
            .index,
        3
    );
    for request_index in [7, 20] {
        let err = Storage::snapshot(&store, request_index, 0).unwrap_err();
        assert!(
            matches!(
                err,
                raft::Error::Store(raft::StorageError::SnapshotTemporarilyUnavailable)
            ),
            "request {request_index}: {err:?}"
        );
    }
    Ok(())
}

// The bounded read must hand raft exactly what `limit_size` would keep from
// the full range, including the "at least one entry" rule.
#[test]
fn entries_stop_where_limit_size_would_trim() -> CommonResult<()> {
    use raft::util::limit_size;

    let conf = test_conf("bounded-read");
    let store = RaftEngineLogStorage::from_conf(&conf, true);
    let entries: Vec<_> = (1..=50u64)
        .map(|index| Entry {
            index,
            term: 1,
            data: vec![7u8; 100],
            ..Default::default()
        })
        .collect();
    store.append(&entries)?;
    let one = entries[0].encoded_len() as u64;

    for max in [0, one - 1, one, 3 * one + 1, 1_000_000, u64::MAX] {
        let mut expected = store.scan_entries(1, 51)?;
        limit_size(&mut expected, Some(max));
        let got = Storage::entries(&store, 1, 51, max, GetEntriesContext::empty(false))?;
        assert_eq!(got, expected, "max_size {max}");
    }
    let all = Storage::entries(&store, 1, 51, None, GetEntriesContext::empty(false))?;
    assert_eq!(all.len(), 50);
    Ok(())
}

// The retention window from the journal conf applies exactly like the RocksDB
// backend: compact(index) trims to index - retain_checkpoint_num *
// snapshot_entries.
#[test]
fn compact_keeps_the_retention_window() -> CommonResult<()> {
    let mut conf = test_conf("window");
    conf.snapshot_entries = 10;
    conf.retain_checkpoint_num = 3;
    let store = RaftEngineLogStorage::from_conf(&conf, true);
    store.append(&indexed_entries(1, 100))?;

    store.compact(70)?;
    assert_eq!(Storage::first_index(&store)?, 40);
    assert_eq!(Storage::last_index(&store)?, 100);

    store.compact(70)?;
    assert_eq!(Storage::first_index(&store)?, 40);
    Ok(())
}

// set_entries (test reseed) replaces the whole log, including across a
// segment boundary.
#[test]
fn set_entries_replaces_the_whole_log() -> CommonResult<()> {
    let conf = test_conf("set-entries");
    let mut storage = RaftEngineCore::new(&conf, true);
    storage.append(&indexed_entries(1, 5))?;
    storage.apply_snapshot(snapshot_at(10, 2))?;
    storage.append(&indexed_entries(11, 12))?;

    storage.set_entries(&indexed_entries(20, 25))?;
    // A reseed rewrites the hard state too; the old commit (10, from the
    // snapshot) would be below the new durable range and fail closed on
    // restart, same as the RocksDB backend.
    storage.set_hard_state(HardState {
        term: 2,
        commit: 25,
        ..Default::default()
    })?;
    assert_eq!(storage.first_index(), 20);
    assert_eq!(storage.last_index(), 25);
    assert!(storage.scan_entries(1, 13)?.is_empty());
    assert_eq!(storage.scan_entries(20, 26)?, indexed_entries(20, 25));

    drop(storage);
    let mut storage = RaftEngineCore::new(&conf, false);
    storage.init_state()?;
    assert_eq!(storage.first_index(), 20);
    assert_eq!(storage.last_index(), 25);
    assert!(storage.scan_entries(1, 13)?.is_empty());
    Ok(())
}

// The backend switch selects the store and parses from TOML; the default
// stays rocksdb so existing deployments are unchanged.
#[test]
fn log_backend_config_selects_the_store() {
    let raw = r#"
        log_backend = "raft-engine"
    "#;
    let conf: JournalConf = toml::from_str(raw).unwrap();
    assert_eq!(conf.log_backend, LogBackend::RaftEngine);

    let default_conf: JournalConf = toml::from_str("").unwrap();
    assert_eq!(default_conf.log_backend, LogBackend::Rocksdb);

    let conf = test_conf("factory");
    let store = LogStore::from_conf(&conf, true);
    assert_eq!(store.backend(), LogBackend::RaftEngine);

    let mut rocks_conf = test_conf("factory-rocks");
    rocks_conf.log_backend = LogBackend::Rocksdb;
    let store = LogStore::from_conf(&rocks_conf, true);
    assert_eq!(store.backend(), LogBackend::Rocksdb);
}

// A member that downloaded a snapshot never had the entries the snapshot
// covers, so the payload restores them below first_index: UFS replay can read
// them, raft must not. Mirrors the RocksDB backend's test of the same name.
#[test]
fn put_covered_entries_restores_the_ufs_backlog_of_a_remote_snapshot() -> CommonResult<()> {
    let conf = test_conf("covered-entries");
    let mut storage = RaftEngineCore::new(&conf, true);
    storage.apply_snapshot(snapshot_at(10, 2))?;
    assert_eq!(storage.first_index(), 11);

    storage.put_covered_entries(
        &(4..=10)
            .map(|index| Entry {
                index,
                term: 2,
                ..Default::default()
            })
            .collect::<Vec<_>>(),
    )?;

    assert_eq!(
        storage.scan_entries(4, 11)?,
        (4..=10)
            .map(|index| Entry {
                index,
                term: 2,
                ..Default::default()
            })
            .collect::<Vec<_>>(),
        "the owed (ufs_applied, snapshot] range must be replayable"
    );
    assert_eq!(
        storage.first_index(),
        11,
        "covered entries must not move the raft floor"
    );
    assert_eq!(storage.last_index(), 10);
    drop(storage);

    let store = RaftEngineLogStorage::new(RaftEngineCore::new(&conf, false));
    assert!(
        Storage::entries(&store, 4, 11, None, GetEntriesContext::empty(false)).is_err(),
        "raft must not serve entries a snapshot covers"
    );
    drop(store);

    // The restored range survives a reopen and is still invisible to raft.
    let mut storage = RaftEngineCore::new(&conf, false);
    storage.init_state()?;
    assert_eq!(storage.scan_entries(4, 11)?.len(), 7);
    assert_eq!(storage.first_index(), 11);
    Ok(())
}

// Covered entries can overlap a stale tail the member still holds. The page
// replaces that range inside its segment and the entries above it survive, so
// scan_entries returns every index exactly once.
#[test]
fn put_covered_entries_replaces_a_stale_tail_without_duplicates() -> CommonResult<()> {
    let conf = test_conf("covered-stale-tail");
    let mut storage = RaftEngineCore::new(&conf, true);
    storage.append(&indexed_entries(1, 12))?;
    storage.compact(4)?;
    storage.apply_snapshot(snapshot_at(10, 2))?;
    assert_eq!(storage.first_index(), 11);
    assert_eq!(storage.last_index(), 12);

    let page: Vec<Entry> = (4..=10)
        .map(|index| Entry {
            index,
            term: 5,
            ..Default::default()
        })
        .collect();
    storage.put_covered_entries(&page)?;

    let stored = storage.scan_entries(4, 13)?;
    assert_eq!(
        stored.iter().map(|e| e.index).collect::<Vec<_>>(),
        (4..=12).collect::<Vec<_>>(),
        "each index must be stored once"
    );
    assert_eq!(stored[0].term, 5, "the payload replaces index 4");
    assert_eq!(stored[6].term, 5, "the payload replaces index 10");
    assert_eq!(stored[7].term, 1, "retained raft entries above survive");
    assert_eq!(stored[8].term, 1);
    assert_eq!(storage.first_index(), 11);
    assert_eq!(storage.last_index(), 12);

    drop(storage);
    let mut storage = RaftEngineCore::new(&conf, false);
    storage.init_state()?;
    assert_eq!(
        storage
            .scan_entries(4, 13)?
            .iter()
            .map(|e| e.index)
            .collect::<Vec<_>>(),
        (4..=12).collect::<Vec<_>>()
    );
    Ok(())
}

// replace_snapshot_data keeps the registration's raft metadata, swaps the
// payload, and reports the previous payload; an older payload changes nothing.
#[test]
fn replace_snapshot_data_keeps_metadata_and_returns_the_previous_payload() -> CommonResult<()> {
    let conf = test_conf("replace-snapshot");
    let mut storage = RaftEngineCore::new(&conf, true);
    storage.append(&indexed_entries(1, 5))?;
    storage.set_hard_state(HardState {
        term: 2,
        commit: 5,
        ..Default::default()
    })?;

    let mut first = SnapshotData::default();
    first.fsm_state.applied.index = 3;
    first.fsm_state.ufs_applied.index = 2;
    first.snapshot_id = 3;
    storage.create_snapshot(first)?;
    assert_eq!(storage.last_snapshot()?.get_metadata().index, 3);

    let mut second = SnapshotData::default();
    second.fsm_state.applied.index = 5;
    second.fsm_state.ufs_applied.index = 4;
    second.snapshot_id = 5;
    let previous = storage
        .replace_snapshot_data(second)?
        .expect("the newer payload is registered");
    assert_eq!(previous.snapshot_id, 3);

    let snapshot = storage.last_snapshot()?;
    assert_eq!(snapshot.get_metadata().index, 5);
    assert_eq!(
        snapshot.get_metadata().term,
        1,
        "the term still comes from the log"
    );
    let payload = SnapshotData::decode(snapshot.get_data())?;
    assert_eq!(payload.snapshot_id, 5);

    let mut older = SnapshotData::default();
    older.fsm_state.applied.index = 4;
    assert!(
        storage.replace_snapshot_data(older)?.is_none(),
        "an older payload must not replace the registration"
    );

    drop(storage);
    let mut storage = RaftEngineCore::new(&conf, false);
    storage.init_state()?;
    assert_eq!(storage.last_snapshot()?.get_metadata().index, 5);
    Ok(())
}

// The master runs on `LogStore`, so both backends must forward the snapshot
// hooks main added; before this fix they resolved to the erroring defaults and
// every snapshot install failed.
#[test]
fn log_store_forwards_the_snapshot_covered_entry_and_payload_hooks() -> CommonResult<()> {
    for backend in [LogBackend::Rocksdb, LogBackend::RaftEngine] {
        let mut conf = test_conf(&format!("log-store-hooks-{:?}", backend));
        conf.log_backend = backend;
        let store = LogStore::from_conf(&conf, true);
        store.append(&indexed_entries(1, 10))?;
        store.set_hard_state(&HardState {
            term: 1,
            commit: 10,
            ..Default::default()
        })?;

        let mut registered = SnapshotData::default();
        registered.fsm_state.applied.index = 3;
        registered.snapshot_id = 3;
        store.create_snapshot(registered)?;

        let mut replacement = SnapshotData::default();
        replacement.fsm_state.applied.index = 5;
        replacement.snapshot_id = 5;
        let previous = store
            .replace_snapshot_data(replacement)?
            .expect("replace_snapshot_data must work through LogStore");
        assert_eq!(
            previous.snapshot_id, 3,
            "{backend:?}: the previous payload is returned"
        );

        store.apply_snapshot(snapshot_at(10, 2))?;
        assert_eq!(store.first_index()?, 11);
        store.put_covered_entries(&indexed_entries(4, 10))?;
        assert_eq!(
            store.scan_entries(4, 11)?.len(),
            7,
            "{backend:?}: owed entries must be replayable through LogStore"
        );
        assert_eq!(store.first_index()?, 11);
        assert_eq!(store.last_index()?, 10);
        assert!(
            Storage::entries(&store, 4, 11, None, GetEntriesContext::empty(false)).is_err(),
            "{backend:?}: raft must not serve covered entries"
        );
    }
    Ok(())
}

// Drive a real raft-rs leader over the engine backend: entries replicate to a
// lagging follower within the message size cap, exercising Storage::entries
// through raft's catch-up path.
#[test]
fn raft_leader_catch_up_over_engine_backend() -> CommonResult<()> {
    use raft::eraftpb::{Message, MessageType};

    let mut conf = test_conf("rawnode");
    conf.raft_max_size_per_msg = 64 * 1024;
    let entries: Vec<_> = (1..=200u64)
        .map(|index| Entry {
            index,
            term: 1,
            data: vec![9u8; 512],
            ..Default::default()
        })
        .collect();
    let last = entries.last().unwrap().index;
    let store = RaftEngineLogStorage::from_conf(&conf, true);
    store.set_conf_state(&ConfState {
        voters: vec![1, 2, 3],
        ..Default::default()
    })?;
    store.append(&entries)?;
    store.set_hard_state(&HardState {
        term: 1,
        vote: 0,
        commit: last,
    })?;

    let config = conf.new_raft_conf(1, last);
    let logger = slog::Logger::root(slog::Discard, slog::o!());
    let mut node = raft::RawNode::new(&config, store.clone(), &logger).unwrap();
    node.campaign().unwrap();
    for msg_type in [
        MessageType::MsgRequestPreVoteResponse,
        MessageType::MsgRequestVoteResponse,
    ] {
        let term = node.raft.term;
        node.step(Message {
            msg_type: msg_type.into(),
            from: 2,
            to: 1,
            term,
            ..Default::default()
        })
        .unwrap();
    }
    assert_eq!(node.raft.state, raft::StateRole::Leader);
    node.raft.msgs.clear();

    // Follower reports an empty log; the leader probes and then sends appends.
    let probe = node.raft.prs().get(2).unwrap().next_idx - 1;
    node.step(Message {
        msg_type: MessageType::MsgAppendResponse.into(),
        from: 2,
        to: 1,
        term: node.raft.term,
        index: probe,
        reject: true,
        reject_hint: 0,
        ..Default::default()
    })
    .unwrap();
    let appends: Vec<_> = node
        .raft
        .msgs
        .drain(..)
        .filter(|m| m.to == 2 && m.get_msg_type() == MessageType::MsgAppend)
        .collect();
    assert!(!appends.is_empty());
    for m in &appends {
        let bytes: u64 = m.entries.iter().map(|e| e.encoded_len() as u64).sum();
        assert!(
            m.entries.len() == 1 || bytes <= conf.raft_max_size_per_msg,
            "append of {} entries carries {} bytes, cap {}",
            m.entries.len(),
            bytes,
            conf.raft_max_size_per_msg
        );
    }

    // Every entry the leader sends must be readable back from the engine store.
    let first = appends.first().unwrap().entries.first().unwrap().index;
    let last_sent = appends.last().unwrap().entries.last().unwrap().index;
    let read = Storage::entries(
        &store,
        first,
        last_sent + 1,
        None,
        GetEntriesContext::empty(false),
    )?;
    assert_eq!(read.len() as u64, last_sent - first + 1);
    Ok(())
}
