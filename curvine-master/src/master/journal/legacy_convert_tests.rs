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

use super::*;
use crate::journal::{JournalBatch, JournalEntry, JournalSystem, MkdirEntry};
use crate::master::meta::inode::{InodeDir, InodeView, ROOT_INODE_ID};
use crate::master::meta::store::RocksInodeStore;
use crate::master::meta::FsDir;
use curvine_config::{JournalBackend, JournalConf, MasterConf, RaftPeer};
use curvine_openraft::openraft_core::storage::{RaftLogReader, RaftLogStorage};
use curvine_raft::proto::raft::{
    AppliedIndex, SnapshotFileInfo as LegacySnapshotFileInfo,
    SnapshotFileList as LegacySnapshotFileList,
};
use curvine_raft::raft::RaftUtils;
use curvine_runtime::common::Utils;
use prost::Message;
use raft::eraftpb::{Entry as LegacyEntry, EntryType, HardState, Snapshot, SnapshotMetadata};
use std::path::PathBuf;

fn test_conf(name: &str) -> (Arc<Runtime>, ClusterConf, PathBuf) {
    let root = std::env::temp_dir().join(format!(
        "curvine-legacy-convert-{}-{}",
        name,
        Utils::rand_id()
    ));
    let mut conf = ClusterConf {
        format_master: false,
        testing: true,
        master: MasterConf {
            meta_dir: root.join("meta").to_string_lossy().into_owned(),
            ..Default::default()
        },
        journal: JournalConf {
            backend: JournalBackend::OpenRaft,
            journal_dir: root.join("journal").to_string_lossy().into_owned(),
            journal_addrs: vec![RaftPeer::new(1, "127.0.0.1", 8996)],
            hostname: "127.0.0.1".to_string(),
            rpc_port: 8996,
            io_threads: 1,
            worker_threads: 1,
            ..Default::default()
        },
        ..Default::default()
    };
    conf.journal.rocksdb = conf.journal.rocksdb.set_dir(&conf.journal.journal_dir);
    let rt = conf.journal.create_runtime();
    (rt, conf, root)
}

fn legacy_dir(conf: &ClusterConf) -> String {
    conf.journal.journal_dir.clone()
}

fn target_dir(conf: &ClusterConf) -> String {
    format!("{}_openraft", legacy_dir(conf))
}

fn backup_dir(conf: &ClusterConf) -> String {
    format!("{}-raftrs", legacy_dir(conf))
}

fn staging_dir(conf: &ClusterConf) -> String {
    format!("{}_openraft.converting", legacy_dir(conf))
}

fn open_legacy_db(conf: &ClusterConf) -> DBEngine {
    let db_conf = conf
        .journal
        .rocksdb
        .clone()
        .set_dir(legacy_dir(conf))
        .add_cf(CF_META);
    DBEngine::new(db_conf, true).unwrap()
}

fn legacy_entry(term: u64, index: u64, data: &[u8]) -> LegacyEntry {
    LegacyEntry {
        entry_type: EntryType::EntryNormal.into(),
        term,
        index,
        data: data.to_vec(),
        ..Default::default()
    }
}

fn put_legacy_entry(db: &DBEngine, entry: &LegacyEntry) {
    db.put_cf(
        CF_DEFAULT,
        RocksUtils::u64_to_bytes(entry.index),
        entry.encode_to_vec(),
    )
    .unwrap();
}

fn put_legacy_index(db: &DBEngine, first: u64, last: u64) {
    db.put_cf(
        CF_META,
        LEGACY_INDEX_KEY,
        RocksUtils::u64_u64_to_bytes(first, last),
    )
    .unwrap();
}

fn put_legacy_hard_state(db: &DBEngine, term: u64, vote: u64, commit: u64) {
    let state = HardState {
        term,
        vote,
        commit,
        ..Default::default()
    };
    db.put_cf(CF_META, LEGACY_STATE_KEY, state.encode_to_vec())
        .unwrap();
}

fn assert_membership_entry(entry: &Entry, voters: &[u64]) {
    match &entry.payload {
        EntryPayload::Membership(membership) => {
            let ids: Vec<u64> = membership
                .voter_ids()
                .collect::<BTreeSet<_>>()
                .into_iter()
                .collect();
            assert_eq!(ids, voters);
        }
        other => panic!("expected membership entry, got {:?}", other),
    }
}

#[test]
fn converts_snapshotless_logs_and_renames_legacy() {
    let (rt, conf, root) = test_conf("snapshotless");
    let legacy = legacy_dir(&conf);
    {
        let db = open_legacy_db(&conf);
        put_legacy_index(&db, 1, 4);
        put_legacy_hard_state(&db, 2, 1, 3);
        put_legacy_entry(&db, &legacy_entry(1, 1, b"one"));
        put_legacy_entry(&db, &legacy_entry(2, 2, b"two"));
        put_legacy_entry(&db, &legacy_entry(2, 3, b"three"));
        put_legacy_entry(&db, &legacy_entry(2, 4, b"four"));
    }

    LegacyJournalConverter::new(&conf, &rt).run().unwrap();

    assert!(!Path::new(&legacy).exists());
    assert!(Path::new(&backup_dir(&conf)).is_dir());
    assert!(!Path::new(&staging_dir(&conf)).exists());

    let mut store = RocksLogStorage::new(
        conf.journal.rocksdb.clone().set_dir(target_dir(&conf)),
        false,
    )
    .unwrap();
    rt.block_on(async {
        assert!(store.read_snapshot().await.unwrap().is_none());
        let state = store.get_log_state().await.unwrap();
        assert!(state.last_purged_log_id.is_none());
        assert_eq!(state.last_log_id.unwrap().index, 4);
        assert_eq!(store.read_vote().await.unwrap(), Some(Vote::new(2, 1)));
        let committed = store.read_committed().await.unwrap().unwrap();
        assert_eq!(committed.index, 3);
        assert_eq!(committed.leader_id.term, 2);

        let membership_entry = store.entry_at_retained(0).await.unwrap().unwrap();
        assert_membership_entry(&membership_entry, &[1]);
        let one = store.entry_at_retained(1).await.unwrap().unwrap();
        match &one.payload {
            EntryPayload::Normal(command) => assert_eq!(command.as_bytes(), b"one"),
            other => panic!("unexpected payload {:?}", other),
        }
        let visible = store.try_get_log_entries(0..=4).await.unwrap();
        assert_eq!(visible.len(), 5);
        assert_eq!(visible.last().unwrap().log_id().index, 4);
    });
    drop(store);

    // A restart with the converted journal already installed is a no-op.
    LegacyJournalConverter::new(&conf, &rt).run().unwrap();
    assert!(Path::new(&backup_dir(&conf)).is_dir());
    let _ = FileUtils::delete_path(&root, true);
}

#[test]
fn configured_voters_override_persisted_ones() {
    let (rt, conf, root) = test_conf("voters-override");
    {
        let db = open_legacy_db(&conf);
        put_legacy_index(&db, 1, 1);
        put_legacy_hard_state(&db, 1, 1, 1);
        put_legacy_entry(&db, &legacy_entry(1, 1, b"one"));
        put_legacy_conf_state(
            &db,
            ConfState {
                voters: vec![1, 2, 3],
                ..Default::default()
            },
        );
    }
    LegacyJournalConverter::new(&conf, &rt).run().unwrap();
    let store = RocksLogStorage::new(
        conf.journal.rocksdb.clone().set_dir(target_dir(&conf)),
        false,
    )
    .unwrap();
    rt.block_on(async {
        let entry = store.entry_at_retained(0).await.unwrap().unwrap();
        assert_membership_entry(&entry, &[1]);
    });
    drop(store);
    let _ = FileUtils::delete_path(&root, true);
}

fn checked_snapshot_fixture(
    db: &DBEngine,
    root: &Path,
    snapshot_index: u64,
    ufs_index: u64,
) -> StoredSnapshot {
    let checkpoint = root.join("meta/checkpoint/ck-snapshot");
    fs::create_dir_all(checkpoint.join("sub")).unwrap();
    fs::write(checkpoint.join("CURRENT"), b"CURRENT-file").unwrap();
    fs::write(checkpoint.join("sub/data.sst"), b"sst-payload").unwrap();
    let current_len = fs::metadata(checkpoint.join("CURRENT")).unwrap().len();
    let data_len = fs::metadata(checkpoint.join("sub/data.sst")).unwrap().len();

    let legacy_files = LegacySnapshotFileList {
        dir: checkpoint.to_string_lossy().into_owned(),
        files: vec![
            LegacySnapshotFileInfo {
                path: "CURRENT".into(),
                mtime: 1,
                ctime: 1,
                len: current_len,
            },
            LegacySnapshotFileInfo {
                path: "sub/data.sst".into(),
                mtime: 1,
                ctime: 1,
                len: data_len,
            },
        ],
    };
    let legacy_data = LegacySnapshotData {
        snapshot_id: snapshot_index,
        node_id: 1,
        create_time: 123,
        bytes_data: None,
        files_data: Some(legacy_files),
        fsm_state: FsmState {
            applied: AppliedIndex {
                term: 5,
                index: snapshot_index,
                op_id: 99,
                rpc_id: 0,
            },
            ufs_applied: AppliedIndex {
                term: 4,
                index: ufs_index,
                op_id: 88,
                rpc_id: 0,
            },
        },
    };
    let snapshot = Snapshot {
        data: legacy_data.encode_to_vec(),
        metadata: Some(SnapshotMetadata {
            conf_state: Some(ConfState {
                voters: vec![1],
                ..Default::default()
            }),
            index: snapshot_index,
            term: 5,
        }),
    };
    db.put_cf(CF_META, LEGACY_SNAP_KEY, snapshot.encode_to_vec())
        .unwrap();

    StoredSnapshot {
        meta: SnapshotMetaOf::<Config> {
            last_log_id: Some(LegacyJournalConverter::synthetic_log_id(5, snapshot_index)),
            last_membership: StoredMembershipOf::<Config>::new(
                Some(LegacyJournalConverter::synthetic_log_id(5, snapshot_index)),
                LegacyJournalConverter::build_membership(
                    &ConfState {
                        voters: vec![1],
                        ..Default::default()
                    },
                    &BTreeMap::from([(1, LabNode::new("127.0.0.1", 8996))]),
                )
                .unwrap(),
            ),
        },
        data: SnapshotData {
            node_id: 1,
            files_data: SnapshotFileList {
                dir: checkpoint.to_string_lossy().into_owned(),
                files: vec![],
            },
            ufs_applied: Some(LegacyJournalConverter::synthetic_log_id(4, ufs_index)),
            op_id: 99,
        },
    }
}

#[test]
fn converts_real_snapshot_and_retains_ufs_entries() {
    let (rt, conf, root) = test_conf("snapshot");
    let legacy = legacy_dir(&conf);
    let expected = {
        let db = open_legacy_db(&conf);
        let expected = checked_snapshot_fixture(&db, &root, 10, 7);
        put_legacy_index(&db, 8, 12);
        put_legacy_hard_state(&db, 5, 2, 11);
        put_legacy_entry(&db, &legacy_entry(5, 8, b"eight"));
        put_legacy_entry(&db, &legacy_entry(5, 9, b"nine"));
        put_legacy_entry(&db, &legacy_entry(5, 10, b"ten"));
        put_legacy_entry(&db, &legacy_entry(5, 11, b"eleven"));
        put_legacy_entry(&db, &legacy_entry(5, 12, b"twelve"));
        expected
    };

    LegacyJournalConverter::new(&conf, &rt).run().unwrap();

    let mut store = RocksLogStorage::new(
        conf.journal.rocksdb.clone().set_dir(target_dir(&conf)),
        false,
    )
    .unwrap();
    rt.block_on(async {
        let snapshot = store.read_snapshot().await.unwrap().unwrap();
        assert_eq!(snapshot.meta.last_log_id, expected.meta.last_log_id);
        assert_eq!(snapshot.meta.last_membership, expected.meta.last_membership);
        assert_eq!(snapshot.data.node_id, 1);
        assert_eq!(snapshot.data.op_id, 99);
        assert_eq!(snapshot.data.ufs_applied, expected.data.ufs_applied);
        assert_eq!(snapshot.data.files_data.dir, expected.data.files_data.dir);
        assert_eq!(snapshot.data.files_data.files.len(), 2);
        assert!(snapshot.data.files_data.files.iter().all(|f| f.mtime != 1));
        snapshot.data.files_data.check_ready().unwrap();

        let state = store.get_log_state().await.unwrap();
        assert_eq!(state.last_purged_log_id.unwrap().index, 10);
        assert_eq!(state.last_log_id.unwrap().index, 12);
        assert_eq!(store.read_vote().await.unwrap(), Some(Vote::new(5, 2)));
        let committed = store.read_committed().await.unwrap().unwrap();
        assert_eq!(committed.index, 11);
        assert_eq!(committed.leader_id.term, 5);

        for index in 8..=12 {
            assert!(store.entry_at_retained(index).await.unwrap().is_some());
        }
        let visible = store.try_get_log_entries(8..=12).await.unwrap();
        assert_eq!(
            visible.iter().map(|e| e.log_id().index).collect::<Vec<_>>(),
            vec![11, 12]
        );
    });
    drop(store);
    assert!(!Path::new(&legacy).exists());
    assert!(Path::new(&backup_dir(&conf)).is_dir());
    let _ = FileUtils::delete_path(&root, true);
}

#[test]
fn converts_empty_and_placeholder_legacy_journals() {
    let (rt, conf, root) = test_conf("empty");
    {
        let _db = open_legacy_db(&conf);
    }
    LegacyJournalConverter::new(&conf, &rt).run().unwrap();
    {
        let mut store = RocksLogStorage::new(
            conf.journal.rocksdb.clone().set_dir(target_dir(&conf)),
            false,
        )
        .unwrap();
        rt.block_on(async {
            assert!(store.read_snapshot().await.unwrap().is_none());
            let state = store.get_log_state().await.unwrap();
            assert!(state.last_log_id.is_none());
            assert!(store.try_get_log_entries(0..=1).await.unwrap().is_empty());
        });
    }
    let _ = FileUtils::delete_path(&root, true);

    let (rt, conf, root) = test_conf("placeholder");
    {
        let db = open_legacy_db(&conf);
        let snapshot = Snapshot {
            data: Vec::new(),
            metadata: Some(SnapshotMetadata::default()),
        };
        db.put_cf(CF_META, LEGACY_SNAP_KEY, snapshot.encode_to_vec())
            .unwrap();
    }
    LegacyJournalConverter::new(&conf, &rt).run().unwrap();
    {
        let mut store = RocksLogStorage::new(
            conf.journal.rocksdb.clone().set_dir(target_dir(&conf)),
            false,
        )
        .unwrap();
        rt.block_on(async {
            assert!(store.read_snapshot().await.unwrap().is_none());
            let state = store.get_log_state().await.unwrap();
            assert_eq!(state.last_log_id.unwrap().index, 0);
            let entry = store.entry_at_retained(0).await.unwrap().unwrap();
            assert_membership_entry(&entry, &[1]);
        });
    }
    let _ = FileUtils::delete_path(&root, true);
}

#[test]
fn failures_preserve_legacy_journal_and_clean_staging() {
    let (rt, conf, root) = test_conf("failures");
    let legacy = legacy_dir(&conf);
    {
        let db = open_legacy_db(&conf);
        put_legacy_index(&db, 1, 3);
        put_legacy_hard_state(&db, 1, 1, 1);
        put_legacy_entry(&db, &legacy_entry(1, 1, b"one"));
        put_legacy_entry(&db, &legacy_entry(1, 3, b"three"));
    }
    assert!(LegacyJournalConverter::new(&conf, &rt).run().is_err());
    assert!(Path::new(&legacy).is_dir());
    assert!(!Path::new(&target_dir(&conf)).exists());
    assert!(!Path::new(&staging_dir(&conf)).exists());
    assert!(!Path::new(&backup_dir(&conf)).exists());
    let _ = FileUtils::delete_path(&root, true);

    let (rt, conf, root) = test_conf("v2");
    let legacy = legacy_dir(&conf);
    {
        let db = open_legacy_db(&conf);
        put_legacy_index(&db, 1, 1);
        put_legacy_hard_state(&db, 1, 1, 1);
        let mut entry = legacy_entry(1, 1, b"");
        entry.entry_type = EntryType::EntryConfChangeV2.into();
        put_legacy_entry(&db, &entry);
    }
    assert!(LegacyJournalConverter::new(&conf, &rt).run().is_err());
    assert!(Path::new(&legacy).is_dir());
    assert!(!Path::new(&target_dir(&conf)).exists());
    assert!(!Path::new(&staging_dir(&conf)).exists());
    let _ = FileUtils::delete_path(&root, true);

    let (rt, conf, root) = test_conf("marker");
    let legacy = legacy_dir(&conf);
    {
        let _db = open_legacy_db(&conf);
    }
    fs::write(Path::new(&legacy).join(RECOVERY_MARKER), b"1").unwrap();
    assert!(LegacyJournalConverter::new(&conf, &rt).run().is_err());
    assert!(Path::new(&legacy).is_dir());
    assert!(!Path::new(&target_dir(&conf)).exists());
    let _ = FileUtils::delete_path(&root, true);
}

#[test]
fn rejects_unsafe_snapshot_and_finishes_interrupted_install() {
    let (rt, conf, root) = test_conf("unsafe-snapshot");
    let legacy = legacy_dir(&conf);
    let checkpoint = root.join("meta/checkpoint/ck-snapshot");
    {
        let db = open_legacy_db(&conf);
        let _expected = checked_snapshot_fixture(&db, &root, 10, 10);
        put_legacy_index(&db, 11, 10);
        put_legacy_hard_state(&db, 5, 1, 10);
        let snapshot_bytes = db.get_cf(CF_META, LEGACY_SNAP_KEY).unwrap().unwrap();
        let mut snapshot: Snapshot = Snapshot::decode(snapshot_bytes.as_slice()).unwrap();
        let mut legacy_data: LegacySnapshotData =
            LegacySnapshotData::decode(snapshot.get_data()).unwrap();
        legacy_data.files_data.as_mut().unwrap().files[1].path = "../escape".into();
        snapshot.data = legacy_data.encode_to_vec();
        db.put_cf(CF_META, LEGACY_SNAP_KEY, snapshot.encode_to_vec())
            .unwrap();
    }
    assert!(LegacyJournalConverter::new(&conf, &rt).run().is_err());
    assert!(Path::new(&legacy).is_dir());
    assert!(!Path::new(&target_dir(&conf)).exists());
    assert!(!Path::new(&staging_dir(&conf)).exists());
    assert!(checkpoint.is_dir());
    let _ = FileUtils::delete_path(&root, true);

    let (rt, conf, root) = test_conf("finish-rename");
    let legacy = legacy_dir(&conf);
    {
        let db = open_legacy_db(&conf);
        put_legacy_index(&db, 1, 1);
        put_legacy_hard_state(&db, 1, 1, 1);
        put_legacy_entry(&db, &legacy_entry(1, 1, b"one"));
    }
    let target_store = RocksLogStorage::new(
        conf.journal.rocksdb.clone().set_dir(target_dir(&conf)),
        true,
    )
    .unwrap();
    drop(target_store);
    LegacyJournalConverter::new(&conf, &rt).run().unwrap();
    assert!(!Path::new(&legacy).exists());
    assert!(Path::new(&backup_dir(&conf)).is_dir());
    assert!(Path::new(&target_dir(&conf)).is_dir());

    // With backup already present, conversion refuses to overwrite it.
    let legacy_db = open_legacy_db(&conf);
    drop(legacy_db);
    fs::remove_dir_all(target_dir(&conf)).unwrap();
    fs::write(Path::new(&backup_dir(&conf)).join("keep"), b"x").unwrap();
    assert!(LegacyJournalConverter::new(&conf, &rt).run().is_err());
    assert!(Path::new(&legacy).is_dir());
    assert!(Path::new(&backup_dir(&conf)).join("keep").exists());
    let _ = FileUtils::delete_path(&root, true);
}

fn mutate_legacy_snapshot(db: &DBEngine, mutate: impl FnOnce(&mut LegacySnapshotData)) {
    let raw = db.get_cf(CF_META, LEGACY_SNAP_KEY).unwrap().unwrap();
    let mut snapshot: Snapshot = Snapshot::decode(raw.as_slice()).unwrap();
    let mut data: LegacySnapshotData = LegacySnapshotData::decode(snapshot.get_data()).unwrap();
    mutate(&mut data);
    snapshot.data = data.encode_to_vec();
    db.put_cf(CF_META, LEGACY_SNAP_KEY, snapshot.encode_to_vec())
        .unwrap();
}

fn put_legacy_conf_state(db: &DBEngine, cs: ConfState) {
    db.put_cf(CF_META, LEGACY_CONF_STATE_KEY, cs.encode_to_vec())
        .unwrap();
}

fn assert_conversion_refused(name: &str, setup: impl FnOnce(&DBEngine, &Path)) {
    let (rt, conf, root) = test_conf(name);
    let legacy = legacy_dir(&conf);
    {
        let db = open_legacy_db(&conf);
        setup(&db, &root);
    }
    assert!(LegacyJournalConverter::new(&conf, &rt).run().is_err());
    assert!(Path::new(&legacy).is_dir());
    assert!(!Path::new(&target_dir(&conf)).exists());
    assert!(!Path::new(&staging_dir(&conf)).exists());
    let _ = FileUtils::delete_path(&root, true);
}

#[test]
fn rejects_snapshot_payloads_openraft_cannot_represent() {
    assert_conversion_refused("applied-term", |db, root| {
        checked_snapshot_fixture(db, root, 10, 10);
        put_legacy_index(db, 11, 10);
        put_legacy_hard_state(db, 5, 1, 10);
        mutate_legacy_snapshot(db, |data| data.fsm_state.applied.term = 4);
    });
    assert_conversion_refused("ufs-term", |db, root| {
        checked_snapshot_fixture(db, root, 10, 7);
        put_legacy_index(db, 8, 12);
        put_legacy_hard_state(db, 5, 1, 11);
        mutate_legacy_snapshot(db, |data| data.fsm_state.ufs_applied.term = 6);
    });
    assert_conversion_refused("bytes-data", |db, root| {
        checked_snapshot_fixture(db, root, 10, 10);
        put_legacy_index(db, 11, 10);
        put_legacy_hard_state(db, 5, 1, 10);
        mutate_legacy_snapshot(db, |data| data.bytes_data = Some(b"inline".to_vec()));
    });
}

#[test]
fn rejects_membership_shapes_openraft_cannot_represent() {
    for (name, cs) in [
        (
            "learners",
            ConfState {
                voters: vec![1],
                learners: vec![2],
                ..Default::default()
            },
        ),
        (
            "learners-next",
            ConfState {
                voters: vec![1],
                learners_next: vec![2],
                ..Default::default()
            },
        ),
        (
            "outgoing",
            ConfState {
                voters: vec![1],
                voters_outgoing: vec![1],
                ..Default::default()
            },
        ),
        (
            "auto-leave",
            ConfState {
                voters: vec![1],
                auto_leave: true,
                ..Default::default()
            },
        ),
    ] {
        assert_conversion_refused(name, move |db, _root| {
            put_legacy_index(db, 1, 1);
            put_legacy_hard_state(db, 1, 1, 1);
            put_legacy_entry(db, &legacy_entry(1, 1, b"one"));
            put_legacy_conf_state(db, cs);
        });
    }
}

#[test]
fn rejects_pending_config_changes_and_blanks_committed_ones() {
    for (name, kind) in [
        ("pending-conf-change", EntryType::EntryConfChange),
        ("pending-v2", EntryType::EntryConfChangeV2),
    ] {
        assert_conversion_refused(name, move |db, _root| {
            put_legacy_index(db, 1, 2);
            put_legacy_hard_state(db, 1, 1, 1);
            put_legacy_entry(db, &legacy_entry(1, 1, b"one"));
            let mut pending = legacy_entry(1, 2, b"");
            pending.entry_type = kind.into();
            put_legacy_entry(db, &pending);
        });
    }

    // A committed config change is already reflected in the persisted group.
    let (rt, conf, root) = test_conf("committed-conf-change");
    {
        let db = open_legacy_db(&conf);
        put_legacy_index(&db, 1, 2);
        put_legacy_hard_state(&db, 1, 1, 2);
        put_legacy_entry(&db, &legacy_entry(1, 1, b"one"));
        let mut change = legacy_entry(1, 2, b"");
        change.entry_type = EntryType::EntryConfChange.into();
        put_legacy_entry(&db, &change);
    }
    LegacyJournalConverter::new(&conf, &rt).run().unwrap();
    let store = RocksLogStorage::new(
        conf.journal.rocksdb.clone().set_dir(target_dir(&conf)),
        false,
    )
    .unwrap();
    rt.block_on(async {
        let entry = store.entry_at_retained(2).await.unwrap().unwrap();
        assert!(matches!(entry.payload, EntryPayload::Blank));
    });
    drop(store);
    let _ = FileUtils::delete_path(&root, true);
}

#[test]
fn materializes_a_foreign_owned_snapshot_copy() {
    let (rt, conf, root) = test_conf("foreign-snapshot");
    let source = root.join("meta/checkpoint/ck-snapshot");
    {
        let db = open_legacy_db(&conf);
        checked_snapshot_fixture(&db, &root, 10, 10);
        put_legacy_index(&db, 11, 10);
        put_legacy_hard_state(&db, 5, 1, 10);
        mutate_legacy_snapshot(&db, |data| data.node_id = 7);
    }

    LegacyJournalConverter::new(&conf, &rt).run().unwrap();

    let store = RocksLogStorage::new(
        conf.journal.rocksdb.clone().set_dir(target_dir(&conf)),
        false,
    )
    .unwrap();
    rt.block_on(async {
        let snapshot = store.read_snapshot().await.unwrap().unwrap();
        assert_eq!(snapshot.data.node_id, 1);
        let dir = &snapshot.data.files_data.dir;
        assert_ne!(dir.as_str(), source.to_string_lossy().as_ref());
        let owned = fs::canonicalize(dir).unwrap();
        let checkpoint_root = fs::canonicalize(root.join("meta/checkpoint")).unwrap();
        assert_eq!(owned.parent().unwrap(), checkpoint_root.as_path());
        snapshot.data.files_data.check_ready().unwrap();
        assert_eq!(
            fs::read(Path::new(dir).join("CURRENT")).unwrap(),
            b"CURRENT-file"
        );
        assert_eq!(
            fs::read(Path::new(dir).join("sub/data.sst")).unwrap(),
            b"sst-payload"
        );
    });
    drop(store);
    assert!(source.join("CURRENT").is_file());
    assert!(source.join("sub/data.sst").is_file());
    let _ = FileUtils::delete_path(&root, true);
}

#[test]
fn converts_when_compaction_outran_the_snapshot_ufs_watermark() {
    let (rt, conf, root) = test_conf("stale-ufs");
    {
        let db = open_legacy_db(&conf);
        checked_snapshot_fixture(&db, &root, 10, 4);
        put_legacy_index(&db, 8, 12);
        put_legacy_hard_state(&db, 5, 1, 11);
        for index in 8..=12 {
            put_legacy_entry(&db, &legacy_entry(5, index, b"payload"));
        }
    }
    LegacyJournalConverter::new(&conf, &rt).run().unwrap();
    let mut store = RocksLogStorage::new(
        conf.journal.rocksdb.clone().set_dir(target_dir(&conf)),
        false,
    )
    .unwrap();
    rt.block_on(async {
        let snapshot = store.read_snapshot().await.unwrap().unwrap();
        assert_eq!(snapshot.data.ufs_applied.unwrap().index, 4);
        let state = store.get_log_state().await.unwrap();
        assert_eq!(state.last_purged_log_id.unwrap().index, 10);
        assert_eq!(state.last_log_id.unwrap().index, 12);
        assert!(store.entry_at_retained(7).await.unwrap().is_none());
        for index in 8..=12 {
            assert!(store.entry_at_retained(index).await.unwrap().is_some());
        }
        let visible = store.try_get_log_entries(8..=12).await.unwrap();
        assert_eq!(
            visible.iter().map(|e| e.log_id().index).collect::<Vec<_>>(),
            vec![11, 12]
        );
    });
    drop(store);
    let _ = FileUtils::delete_path(&root, true);

    // The same journal with every entry compacted away still converts.
    let (rt, conf, root) = test_conf("stale-ufs-empty");
    {
        let db = open_legacy_db(&conf);
        checked_snapshot_fixture(&db, &root, 10, 4);
        put_legacy_index(&db, 11, 10);
        put_legacy_hard_state(&db, 5, 1, 10);
    }
    LegacyJournalConverter::new(&conf, &rt).run().unwrap();
    let mut store = RocksLogStorage::new(
        conf.journal.rocksdb.clone().set_dir(target_dir(&conf)),
        false,
    )
    .unwrap();
    rt.block_on(async {
        let state = store.get_log_state().await.unwrap();
        assert_eq!(state.last_purged_log_id.unwrap().index, 10);
        assert_eq!(state.last_log_id.unwrap().index, 10);
        assert!(store.try_get_log_entries(0..=12).await.unwrap().is_empty());
    });
    drop(store);
    let _ = FileUtils::delete_path(&root, true);
}

#[test]
fn converts_retained_entries_older_than_the_snapshot_term() {
    let (rt, conf, root) = test_conf("older-terms");
    {
        let db = open_legacy_db(&conf);
        checked_snapshot_fixture(&db, &root, 10, 4);
        put_legacy_index(&db, 5, 12);
        put_legacy_hard_state(&db, 5, 1, 11);
        for index in 5..=9 {
            put_legacy_entry(&db, &legacy_entry(4, index, b"old"));
        }
        for index in 10..=12 {
            put_legacy_entry(&db, &legacy_entry(5, index, b"new"));
        }
    }
    LegacyJournalConverter::new(&conf, &rt).run().unwrap();
    let mut store = RocksLogStorage::new(
        conf.journal.rocksdb.clone().set_dir(target_dir(&conf)),
        false,
    )
    .unwrap();
    rt.block_on(async {
        let state = store.get_log_state().await.unwrap();
        assert_eq!(state.last_purged_log_id.unwrap().index, 10);
        assert_eq!(state.last_log_id.unwrap().index, 12);
        for index in 5..=12 {
            assert!(store.entry_at_retained(index).await.unwrap().is_some());
        }
        let visible = store.try_get_log_entries(5..=12).await.unwrap();
        assert_eq!(
            visible.iter().map(|e| e.log_id().index).collect::<Vec<_>>(),
            vec![11, 12]
        );
    });
    drop(store);
    let _ = FileUtils::delete_path(&root, true);
}

#[test]
fn rejects_regressing_terms_and_a_claimed_tail_without_entries() {
    // Compaction is pinned at the snapshot UFS watermark, so a claimed tail above
    // the snapshot with no physical entries means lost logs, not an empty journal.
    assert_conversion_refused("claimed-tail", |db, root| {
        checked_snapshot_fixture(db, root, 10, 10);
        put_legacy_index(db, 11, 12);
        put_legacy_hard_state(db, 5, 1, 10);
    });
    assert_conversion_refused("term-regression", |db, _root| {
        put_legacy_index(db, 1, 3);
        put_legacy_hard_state(db, 5, 1, 3);
        put_legacy_entry(db, &legacy_entry(5, 1, b"one"));
        put_legacy_entry(db, &legacy_entry(4, 2, b"two"));
        put_legacy_entry(db, &legacy_entry(5, 3, b"three"));
    });
    assert_conversion_refused("hard-state-term", |db, _root| {
        put_legacy_index(db, 1, 2);
        put_legacy_hard_state(db, 1, 1, 2);
        put_legacy_entry(db, &legacy_entry(1, 1, b"one"));
        put_legacy_entry(db, &legacy_entry(2, 2, b"two"));
    });
    assert_conversion_refused("snapshot-term", |db, root| {
        checked_snapshot_fixture(db, root, 10, 10);
        put_legacy_index(db, 11, 12);
        put_legacy_hard_state(db, 4, 1, 10);
        put_legacy_entry(db, &legacy_entry(5, 11, b"eleven"));
        put_legacy_entry(db, &legacy_entry(5, 12, b"twelve"));
    });
}

#[test]
fn converted_journal_starts_openraft_and_replays() {
    let (_rt, conf, root) = test_conf("startup");
    {
        let meta = RocksInodeStore::new(conf.db_conf(), true).unwrap();
        drop(meta);
        let db = open_legacy_db(&conf);
        put_legacy_index(&db, 1, 3);
        put_legacy_hard_state(&db, 3, 1, 3);
        for index in 1..=3u64 {
            let mut batch = JournalBatch::new(1);
            batch.push(JournalEntry::Mkdir(MkdirEntry {
                op_id: 500 + index,
                rpc_id: 0,
                path: format!("/dir-{index}"),
                dir: InodeDir::new(9_000_000 + index as i64, 0),
            }));
            put_legacy_entry(&db, &legacy_entry(3, index, &batch.encode().unwrap()));
        }
    }

    let js = JournalSystem::from_conf(&conf).unwrap();
    let fs = js.fs();
    for index in 1..=3u64 {
        assert!(fs.exists(&format!("/dir-{index}")).unwrap());
    }
    drop(fs);
    js.shutdown();
    let _ = FileUtils::delete_path(&root, true);
}

#[test]
fn converted_snapshot_starts_openraft_and_replays() {
    let (_rt, conf, root) = test_conf("snapshot-startup");
    let checkpoint = {
        let store = RocksInodeStore::new(conf.db_conf(), true).unwrap();
        let snap_dir = InodeView::new_dir("snap-dir".to_string(), InodeDir::new(7_000_001, 0));
        {
            let mut batch = store.new_batch();
            batch.write_inode(&FsDir::create_root()).unwrap();
            batch.write_inode(&snap_dir).unwrap();
            batch
                .add_child(ROOT_INODE_ID, "snap-dir", snap_dir.id())
                .unwrap();
            batch.commit().unwrap();
        }
        let checkpoint = store.db.create_checkpoint(10).unwrap();
        // Written after the checkpoint: only a real snapshot restore drops it.
        let stale = InodeView::new_dir("stale-dir".to_string(), InodeDir::new(7_000_002, 0));
        {
            let mut batch = store.new_batch();
            batch.write_inode(&stale).unwrap();
            batch
                .add_child(ROOT_INODE_ID, "stale-dir", stale.id())
                .unwrap();
            batch.commit().unwrap();
        }
        checkpoint
    };

    {
        let db = open_legacy_db(&conf);
        let fsm_state = FsmState {
            applied: AppliedIndex {
                term: 5,
                index: 10,
                op_id: 99,
                rpc_id: 0,
            },
            ufs_applied: AppliedIndex {
                term: 4,
                index: 7,
                op_id: 88,
                rpc_id: 0,
            },
        };
        let data = RaftUtils::create_file_snapshot(&checkpoint, 1, fsm_state).unwrap();
        let snapshot = Snapshot {
            data: data.encode_to_vec(),
            metadata: Some(SnapshotMetadata {
                conf_state: Some(ConfState {
                    voters: vec![1],
                    ..Default::default()
                }),
                index: 10,
                term: 5,
            }),
        };
        db.put_cf(CF_META, LEGACY_SNAP_KEY, snapshot.encode_to_vec())
            .unwrap();
        put_legacy_index(&db, 8, 12);
        put_legacy_hard_state(&db, 5, 1, 12);
        for index in 8..=10u64 {
            let batch = JournalBatch::new(1);
            put_legacy_entry(&db, &legacy_entry(5, index, &batch.encode().unwrap()));
        }
        for index in 11..=12u64 {
            let mut batch = JournalBatch::new(1);
            batch.push(JournalEntry::Mkdir(MkdirEntry {
                op_id: 500 + index,
                rpc_id: 0,
                path: format!("/tail-{}", index - 10),
                dir: InodeDir::new(9_000_000 + index as i64, 0),
            }));
            put_legacy_entry(&db, &legacy_entry(5, index, &batch.encode().unwrap()));
        }
    }

    let js = JournalSystem::from_conf(&conf).unwrap();
    let fs = js.fs();
    assert!(fs.exists("/snap-dir").unwrap(), "snapshot must be restored");
    assert!(
        !fs.exists("/stale-dir").unwrap(),
        "a write made after the checkpoint must not survive the restore"
    );
    assert!(fs.exists("/tail-1").unwrap());
    assert!(fs.exists("/tail-2").unwrap());
    drop(fs);
    js.shutdown();
    let _ = FileUtils::delete_path(&root, true);
}
