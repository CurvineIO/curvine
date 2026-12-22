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

use std::io;
use std::sync::{Arc, Mutex};

use crate::log::{LogStorage, RocksLogStorage};
use crate::state_machine::{self, KvCommand};
use crate::types::{LabResponse, SnapshotData, SnapshotFileList, StoredSnapshot};
use crate::{Config, Entry, IoResult, LabError, LabResult, LogId};
use curvine_core_error::err_ext;
use curvine_rocksdb::{DBEngine, WriteBatch};
use curvine_runtime::common::{ByteUnit, FileUtils, TimeSpent};
use futures::StreamExt;
use log::{info, warn};
use openraft_core::entry::{EntryPayload, RaftEntry};
use openraft_core::storage::{ApplyResponder, EntryResponder, RaftStateMachine};
use openraft_core::type_config::alias::{SnapshotMetaOf, SnapshotOf, StoredMembershipOf};
use openraft_core::OptionalSend;
use tokio::task::spawn_blocking;

pub struct KVStateMachine {
    db: Arc<Mutex<DBEngine>>,
    log_storage: RocksLogStorage,
    node_id: u64,
    applied: Option<LogId>,
    membership: StoredMembershipOf<Config>,
}

impl KVStateMachine {
    pub const KV_CF: &str = "default";

    pub fn new(db: DBEngine, log_storage: RocksLogStorage, node_id: u64) -> Self {
        Self {
            db: Arc::new(Mutex::new(db)),
            log_storage: log_storage.with_node_id(node_id),
            node_id,
            applied: None,
            membership: StoredMembershipOf::<Config>::default(),
        }
    }

    fn db(&self) -> std::sync::MutexGuard<'_, DBEngine> {
        self.db.lock().unwrap_or_else(|e| e.into_inner())
    }

    pub fn get(&self, key: impl AsRef<[u8]>) -> LabResult<Option<Vec<u8>>> {
        Ok(self.db().get_cf(Self::KV_CF, key)?)
    }

    fn apply_entries(
        db: &DBEngine,
        entries: Vec<(Entry, Option<ApplyResponder<Config>>)>,
        mut applied: Option<LogId>,
    ) -> LabResult<(Option<LogId>, Option<StoredMembershipOf<Config>>)> {
        let mut batch = WriteBatch::new(db);
        let mut responses = Vec::with_capacity(entries.len());
        let mut membership = None;

        for item in entries {
            let (entry, responder) = item;
            let log_id = entry.log_id();
            if let Some(prev) = &applied {
                if log_id.index <= prev.index {
                    if log_id == *prev {
                        responses.push((responder, LabResponse::Applied));
                        continue;
                    }
                    return err_ext!(LabError::invalid(format!(
                        "apply index {} does not advance past the applied index {}",
                        log_id.index, prev.index
                    )));
                }
            }

            let response = match &entry.payload {
                EntryPayload::Blank => LabResponse::Applied,

                EntryPayload::Membership(next) => {
                    membership.replace(StoredMembershipOf::<Config>::new(
                        Some(log_id),
                        next.clone(),
                    ));
                    LabResponse::Applied
                }

                EntryPayload::Normal(command) => match KvCommand::decode(command) {
                    Ok(KvCommand::Set { key, value }) => {
                        batch.put_cf(Self::KV_CF, &key, &value)?;
                        LabResponse::Applied
                    }
                    Ok(KvCommand::Delete { key }) => {
                        batch.delete_cf(Self::KV_CF, &key)?;
                        LabResponse::Applied
                    }

                    Err(error) => LabResponse::Rejected(error.to_string()),
                },
            };

            applied.replace(log_id);
            responses.push((responder, response))
        }

        batch.commit()?;

        for (responder, response) in responses {
            if let Some(responder) = responder {
                responder.send(response);
            }
        }
        Ok((applied, membership))
    }

    fn create_snapshot0(
        db: &DBEngine,
        node_id: u64,
        applied: Option<LogId>,
        membership: StoredMembershipOf<Config>,
    ) -> LabResult<StoredSnapshot> {
        let spend = TimeSpent::new();
        let snapshot_id = applied.as_ref().map(|log_id| log_id.index).unwrap_or(0);
        let dir = db.create_checkpoint(snapshot_id)?;
        let files_data = SnapshotFileList::scan(&dir)?;

        info!(
            "snapshot checkpoint created: node {}, index {}, dir {}, files {}, size {}, cost {} ms",
            node_id,
            snapshot_id,
            dir,
            files_data.file_count(),
            ByteUnit::new(files_data.file_bytes()),
            spend.used_ms()
        );

        Ok(StoredSnapshot {
            meta: SnapshotMetaOf::<Config> {
                last_log_id: applied,
                last_membership: membership,
            },
            data: SnapshotData {
                node_id,
                files_data,
                ufs_applied: None,
                op_id: 0,
            },
        })
    }

    async fn prepare_snapshot(&self) -> LabResult<StoredSnapshot> {
        let db = self.db.clone();
        let node_id = self.node_id;
        let applied = self.applied;
        let membership = self.membership.clone();

        spawn_blocking(move || {
            let snapshot_id = applied.map(|id| id.index).unwrap_or(0);
            let _ = snapshot_id;
            crate::fault_point! {
                sync,
                name: "openraft.snapshot.create.before",
                description: "Before the state machine creates a snapshot",
                context: {
                    "node" => node_id as i64,
                    "snapshot_id" => snapshot_id as i64,
                },
            }

            let db = db.lock().unwrap_or_else(|e| e.into_inner());
            let snapshot = Self::create_snapshot0(&db, node_id, applied, membership)?;

            crate::fault_point! {
                sync,
                name: "openraft.snapshot.create.after_app_snapshot",
                description: "After the state machine created a snapshot",
                context: {
                    "node" => node_id as i64,
                    "snapshot_id" => snapshot_id as i64,
                },
            }
            Ok(snapshot)
        })
        .await
        .map_err(LabError::other)?
    }

    async fn persist_snapshot(&mut self, snapshot: StoredSnapshot) -> LabResult<()> {
        let node_id = snapshot.data.node_id;
        let snapshot_id = snapshot.index();
        let _ = (node_id, snapshot_id);
        crate::fault_point! {
            async,
            name: "openraft.snapshot.create.before_log_snapshot",
            description: "Before the snapshot is stored in the log store",
            context: {
                "node" => node_id as i64,
                "snapshot_id" => snapshot_id as i64,
            },
            return_error: |fault| async move { Err(LabError::other(fault.message)) },
        }
        self.save_snapshot(snapshot).await?;
        crate::fault_point! {
            async,
            name: "openraft.snapshot.create.after_log_snapshot",
            description: "After the snapshot was stored in the log store",
            context: {
                "node" => node_id as i64,
                "snapshot_id" => snapshot_id as i64,
            },
        }
        Ok(())
    }

    async fn save_snapshot(&mut self, snapshot: StoredSnapshot) -> LabResult<()> {
        let new_dir = snapshot.data_dir().to_string();
        let previous = self.log_storage.save_snapshot(snapshot).await?;
        let Some(previous) = previous else {
            return Ok(());
        };
        if previous.data.node_id != self.node_id {
            return Ok(());
        }
        let old_dir = previous.data_dir().to_string();
        if old_dir.is_empty() || old_dir == new_dir {
            return Ok(());
        }
        let _ = spawn_blocking(move || {
            if let Err(e) = FileUtils::delete_path(&old_dir, true) {
                warn!("failed to remove retired snapshot checkpoint {}: {}", old_dir, e);
            }
        })
        .await;
        Ok(())
    }

    async fn install_snapshot0(
        &mut self,
        meta: &SnapshotMetaOf<Config>,
        data: SnapshotData,
    ) -> LabResult<()> {
        let id = meta.last_log_id.map(|x| x.index).unwrap_or(0);
        data.files_data.check_ready()?;

        let spend = TimeSpent::new();
        info!(
            "install snapshot start: index {}, node {}, bytes {}, dir {}",
            id,
            self.node_id,
            ByteUnit::byte_to_string(data.files_data.file_bytes()),
            data.files_data.dir
        );

        let applied = meta.last_log_id;
        let dir = data.files_data.dir.clone();
        let node_id = self.node_id;
        let snapshot_id = id as i64;
        let _ = (node_id, snapshot_id);
        crate::fault_point! {
            async,
            name: "openraft.snapshot.install.before_log_apply",
            description: "Before the log store installs a snapshot",
            context: {
                "node" => node_id as i64,
                "snapshot_id" => snapshot_id,
            },
            return_error: |fault| async move { Err(LabError::other(fault.message)) },
        }
        self.save_snapshot(StoredSnapshot {
            meta: meta.clone(),
            data,
        })
        .await?;
        crate::fault_point! {
            async,
            name: "openraft.snapshot.install.after_log_apply",
            description: "After the log store installed a snapshot",
            context: {
                "node" => node_id as i64,
                "snapshot_id" => snapshot_id,
            },
        }

        crate::fault_point! {
            async,
            name: "openraft.snapshot.install.before_app_apply",
            description: "Before the state machine applies a snapshot",
            context: {
                "node" => node_id as i64,
                "snapshot_id" => snapshot_id,
            },
            return_error: |fault| async move { Err(LabError::other(fault.message)) },
        }
        let db = Arc::get_mut(&mut self.db).ok_or_else(|| {
            LabError::invalid("state machine db is shared; cannot restore in place")
        })?;
        db.get_mut()
            .unwrap_or_else(|e| e.into_inner())
            .restore(&dir)?;

        self.applied = applied;
        self.membership = meta.last_membership.clone();

        crate::fault_point! {
            async,
            name: "openraft.snapshot.install.after_app_apply",
            description: "After the state machine applied a snapshot",
            context: {
                "node" => node_id as i64,
                "snapshot_id" => snapshot_id,
            },
        }

        info!(
            "install snapshot end: index {}, cost {} ms",
            id,
            spend.used_ms()
        );
        Ok(())
    }
}

impl crate::snapshot::SnapshotReportHandler for KVStateMachine {
    async fn handle_report_snapshot(&mut self, snapshot: StoredSnapshot) -> LabResult<bool> {
        self.save_snapshot(snapshot).await?;
        Ok(true)
    }
}

impl RaftStateMachine<Config> for KVStateMachine {
    type SnapshotData = SnapshotData;
    type SnapshotBuilder = state_machine::SnapshotBuilder;

    async fn applied_state(
        &mut self,
    ) -> Result<(Option<LogId>, StoredMembershipOf<Config>), io::Error> {
        Ok((self.applied, self.membership.clone()))
    }

    async fn apply<Strm>(&mut self, mut entries: Strm) -> Result<(), io::Error>
    where
        Strm: futures::Stream<Item = Result<EntryResponder<Config>, io::Error>>
            + Unpin
            + OptionalSend,
    {
        let mut batch = vec![];
        while let Some(item) = entries.next().await {
            batch.push(item?);
        }
        if batch.is_empty() {
            return Ok(());
        }

        let db = self.db.clone();
        let applied = self.applied;
        let (applied, membership) = spawn_blocking(move || {
            let db = db.lock().unwrap_or_else(|e| e.into_inner());
            Self::apply_entries(&db, batch, applied)
        })
        .await?
        .map_err(LabError::other)?;

        self.applied = applied;
        if let Some(membership) = membership {
            self.membership = membership;
        }

        Ok(())
    }

    async fn try_create_snapshot_builder(
        &mut self,
        force: bool,
    ) -> Option<state_machine::SnapshotBuilder> {
        if !force {
            let applied = self.applied?;
            let covered = self
                .log_storage
                .last_snapshot_index()
                .await
                .unwrap_or_else(|e| {
                    warn!("cannot inspect the stored snapshot: {}", e);
                    0
                });
            if applied.index <= covered {
                return None;
            }
        }
        Some(self.get_snapshot_builder().await)
    }

    async fn get_snapshot_builder(&mut self) -> state_machine::SnapshotBuilder {
        let prepared = match self.prepare_snapshot().await {
            Ok(stored) => match self.persist_snapshot(stored.clone()).await {
                Ok(()) => Ok(stored),
                Err(e) => Err(e),
            },
            Err(e) => Err(e),
        };
        state_machine::SnapshotBuilder::new(prepared)
    }

    async fn install_snapshot(
        &mut self,
        meta: &SnapshotMetaOf<Config>,
        snapshot: SnapshotData,
    ) -> IoResult<()> {
        self.install_snapshot0(meta, snapshot)
            .await
            .map_err(io::Error::other)?;
        Ok(())
    }

    async fn get_current_snapshot(&mut self) -> IoResult<Option<SnapshotOf<Config, SnapshotData>>> {
        let Some(stored) = self
            .log_storage
            .read_snapshot()
            .await
            .map_err(io::Error::from)?
        else {
            return Ok(None);
        };

        Ok(Some(stored.into()))
    }
}

#[cfg(test)]
mod tests {
    use std::collections::{BTreeMap, BTreeSet};

    use curvine_rocksdb::DBConf;
    use curvine_runtime::common::{FileUtils, Utils};
    use futures::stream;
    use openraft_core::storage::RaftSnapshotBuilder;
    use openraft_core::type_config::alias::{LeaderIdOf, MembershipOf};
    use openraft_core::vote::RaftLeaderId;
    use tempfile::TempDir;

    use super::*;
    use crate::{LabCommand, LabNode};

    // The returned guards delete the directories on drop, so they must be declared
    // before the state machine: locals drop in reverse declaration order, and on
    // Windows the directories cannot be removed while RocksDB still holds them.
    fn dirs(name: &str) -> (TempDir, TempDir) {
        let base = Utils::cur_dir_sub("../testing");
        FileUtils::create_dir(&base, true).unwrap();
        let new = |prefix: &str| {
            tempfile::Builder::new()
                .prefix(&format!("{prefix}-{name}-"))
                .tempdir_in(&base)
                .unwrap()
        };
        (new("openraft-sm"), new("openraft-sm-log"))
    }

    fn path(dir: &TempDir) -> &str {
        dir.path().to_str().unwrap()
    }

    fn open(name: &str) -> (TempDir, TempDir, KVStateMachine) {
        let (dir, log_dir) = dirs(name);
        let sm = open_at(path(&dir), path(&log_dir), true);
        (dir, log_dir, sm)
    }

    fn open_at(dir: &str, log_dir: &str, format: bool) -> KVStateMachine {
        let log_storage = RocksLogStorage::new(DBConf::new(log_dir), format).unwrap();
        let db = DBEngine::new(DBConf::new(dir), format).unwrap();
        KVStateMachine::new(db, log_storage, 1)
    }

    fn log_id_term(index: u64, term: u64) -> LogId {
        LogId::new(<LeaderIdOf<Config> as RaftLeaderId>::new(term, 1), index)
    }

    fn log_id(index: u64) -> LogId {
        log_id_term(index, 1)
    }

    fn blank(index: u64) -> Entry {
        <Entry as RaftEntry>::new(log_id(index), EntryPayload::Blank)
    }

    fn set_at(index: u64, term: u64, key: &str, value: &str) -> Entry {
        let command = KvCommand::set(key, value).encode();
        <Entry as RaftEntry>::new(log_id_term(index, term), EntryPayload::Normal(command))
    }

    fn set(index: u64, key: &str, value: &str) -> Entry {
        set_at(index, 1, key, value)
    }

    fn delete(index: u64, key: &str) -> Entry {
        let command = KvCommand::delete(key).encode();
        <Entry as RaftEntry>::new(log_id(index), EntryPayload::Normal(command))
    }

    fn membership_config() -> MembershipOf<Config> {
        MembershipOf::<Config>::new(
            vec![BTreeSet::from([1, 2])],
            BTreeMap::from([(1, LabNode::new("a", 1)), (2, LabNode::new("b", 2))]),
        )
        .unwrap()
    }

    fn membership(index: u64) -> Entry {
        <Entry as RaftEntry>::new(log_id(index), EntryPayload::Membership(membership_config()))
    }

    // `ApplyResponder` cannot be constructed outside openraft, so every entry is
    // applied without a waiting client.
    fn batch(entries: Vec<Entry>) -> Vec<Result<EntryResponder<Config>, io::Error>> {
        entries.into_iter().map(|entry| Ok((entry, None))).collect()
    }

    #[tokio::test]
    async fn apply_writes_sets_and_deletes() {
        let (_dir, _log_dir, mut sm) = open("apply-kv");
        sm.apply(stream::iter(batch(vec![
            set(1, "k1", "v1"),
            set(2, "k2", "v2"),
            delete(3, "k1"),
        ])))
        .await
        .unwrap();

        assert_eq!(sm.get("k1").unwrap(), None);
        assert_eq!(sm.get("k2").unwrap(), Some(b"v2".to_vec()));
        assert_eq!(sm.applied_state().await.unwrap().0, Some(log_id(3)));
    }

    #[tokio::test]
    async fn blank_entry_only_advances_applied() {
        let (_dir, _log_dir, mut sm) = open("blank");
        sm.apply(stream::iter(batch(vec![blank(1), blank(2)])))
            .await
            .unwrap();

        let (applied, membership) = sm.applied_state().await.unwrap();
        assert_eq!(applied, Some(log_id(2)));
        assert_eq!(membership, StoredMembershipOf::<Config>::default());
    }

    #[tokio::test]
    async fn membership_entry_is_reported_by_applied_state() {
        let (_dir, _log_dir, mut sm) = open("membership");
        sm.apply(stream::iter(batch(vec![membership(1), blank(2)])))
            .await
            .unwrap();

        let (applied, stored) = sm.applied_state().await.unwrap();
        assert_eq!(applied, Some(log_id(2)));
        assert_eq!(
            stored,
            StoredMembershipOf::<Config>::new(Some(log_id(1)), membership_config())
        );
    }

    #[tokio::test]
    async fn undecodable_payload_advances_without_writing() {
        let (_dir, _log_dir, mut sm) = open("corrupt");
        let corrupt =
            <Entry as RaftEntry>::new(log_id(2), EntryPayload::Normal(LabCommand::new(vec![0xff])));

        sm.apply(stream::iter(batch(vec![set(1, "k", "v"), corrupt])))
            .await
            .unwrap();

        assert_eq!(sm.get("k").unwrap(), Some(b"v".to_vec()));
        assert_eq!(sm.applied_state().await.unwrap().0, Some(log_id(2)));
    }

    #[tokio::test]
    async fn replaying_the_applied_entry_writes_nothing() {
        let (_dir, _log_dir, mut sm) = open("replay");
        sm.apply(stream::iter(batch(vec![set(1, "k", "v1")])))
            .await
            .unwrap();

        sm.apply(stream::iter(batch(vec![set(1, "k", "v2")])))
            .await
            .unwrap();

        assert_eq!(sm.get("k").unwrap(), Some(b"v1".to_vec()));
        assert_eq!(sm.applied_state().await.unwrap().0, Some(log_id(1)));
    }

    #[tokio::test]
    async fn conflicting_entry_at_an_applied_index_is_rejected() {
        let (_dir, _log_dir, mut sm) = open("conflict");
        sm.apply(stream::iter(batch(vec![set(1, "k", "v1")])))
            .await
            .unwrap();

        let err = sm
            .apply(stream::iter(batch(vec![set_at(1, 2, "k", "v2")])))
            .await
            .unwrap_err();

        assert!(
            err.to_string()
                .contains("does not advance past the applied index"),
            "unexpected error: {err}"
        );
        assert_eq!(sm.get("k").unwrap(), Some(b"v1".to_vec()));
        assert_eq!(sm.applied_state().await.unwrap().0, Some(log_id(1)));
    }

    #[tokio::test]
    async fn empty_batch_leaves_the_state_untouched() {
        let (_dir, _log_dir, mut sm) = open("empty");
        sm.apply(stream::iter(batch(vec![]))).await.unwrap();

        let (applied, membership) = sm.applied_state().await.unwrap();
        assert_eq!(applied, None);
        assert_eq!(membership, StoredMembershipOf::<Config>::default());
    }

    #[tokio::test]
    async fn startup_installs_the_snapshot_and_recovers_progress() {
        let (dir, log_dir) = dirs("restart");
        {
            let mut sm = open_at(path(&dir), path(&log_dir), true);
            sm.apply(stream::iter(batch(vec![set(1, "k", "v"), membership(2)])))
                .await
                .unwrap();
            let mut builder = sm.get_snapshot_builder().await;
            builder.build_snapshot().await.unwrap();
        }

        let mut sm = open_at(path(&dir), path(&log_dir), false);
        // A restarted state machine reports no progress; openraft drives the
        // restore from the persisted snapshot.
        assert_eq!(sm.applied_state().await.unwrap().0, None);

        let current = sm.get_current_snapshot().await.unwrap().unwrap();
        RaftStateMachine::install_snapshot(&mut sm, &current.meta, current.snapshot)
            .await
            .unwrap();

        let (applied, stored) = sm.applied_state().await.unwrap();
        assert_eq!(applied, Some(log_id(2)));
        assert_eq!(
            stored,
            StoredMembershipOf::<Config>::new(Some(log_id(2)), membership_config())
        );
        assert_eq!(sm.get("k").unwrap(), Some(b"v".to_vec()));
    }

    #[tokio::test]
    async fn raft_state_is_kept_out_of_the_key_value_database() {
        let (dir, log_dir) = dirs("kv-only");
        {
            let mut sm = open_at(path(&dir), path(&log_dir), true);
            sm.apply(stream::iter(batch(vec![set(1, "k", "v"), membership(2)])))
                .await
                .unwrap();
        }

        // A fresh log store knows nothing, so the progress must come from it.
        let (_unused_dir, other_log_dir) = dirs("kv-only-log");
        let mut sm = open_at(path(&dir), path(&other_log_dir), false);
        let (applied, stored) = sm.applied_state().await.unwrap();
        assert_eq!(applied, None);
        assert_eq!(stored, StoredMembershipOf::<Config>::default());
        assert_eq!(sm.get("k").unwrap(), Some(b"v".to_vec()));
    }

    #[tokio::test]
    async fn installed_state_survives_a_restart() {
        let (dir, log_dir) = dirs("install-restart");
        let snapshot = {
            let mut sm = open_at(path(&dir), path(&log_dir), true);
            sm.apply(stream::iter(batch(vec![set(1, "k", "v1"), membership(2)])))
                .await
                .unwrap();

            let mut builder = sm.get_snapshot_builder().await;
            let snapshot = builder.build_snapshot().await.unwrap();
            drop(builder);

            sm.apply(stream::iter(batch(vec![set(3, "k", "v2")])))
                .await
                .unwrap();
            RaftStateMachine::install_snapshot(&mut sm, &snapshot.meta, snapshot.snapshot.clone())
                .await
                .unwrap();
            snapshot
        };

        let mut sm = open_at(path(&dir), path(&log_dir), false);
        let current = sm.get_current_snapshot().await.unwrap().unwrap();
        assert_eq!(current.meta, snapshot.meta);
        RaftStateMachine::install_snapshot(&mut sm, &current.meta, current.snapshot)
            .await
            .unwrap();

        let (applied, stored) = sm.applied_state().await.unwrap();
        assert_eq!(applied, Some(log_id(2)));
        assert_eq!(
            stored,
            StoredMembershipOf::<Config>::new(Some(log_id(2)), membership_config())
        );
        assert_eq!(sm.get("k").unwrap(), Some(b"v1".to_vec()));
    }

    #[tokio::test]
    async fn snapshot_is_checkpointed_and_recorded_in_the_log_storage() {
        let (_dir, _log_dir, mut sm) = open("snapshot");
        sm.apply(stream::iter(batch(vec![set(1, "k", "v"), membership(2)])))
            .await
            .unwrap();
        assert!(sm.get_current_snapshot().await.unwrap().is_none());

        let mut builder = sm.get_snapshot_builder().await;
        let snapshot = builder.build_snapshot().await.unwrap();

        assert_eq!(snapshot.meta.last_log_id, Some(log_id(2)));
        assert_eq!(
            snapshot.meta.last_membership,
            StoredMembershipOf::<Config>::new(Some(log_id(2)), membership_config())
        );
        assert!(snapshot
            .snapshot
            .files_data
            .dir
            .starts_with(&sm.db().conf().checkpoint_dir));
        assert!(FileUtils::exists(&snapshot.snapshot.files_data.dir));
        assert!(snapshot
            .snapshot
            .files_data
            .files
            .iter()
            .any(|file| file.path == "CURRENT"));
        for file in &snapshot.snapshot.files_data.files {
            let path = std::path::Path::new(&snapshot.snapshot.files_data.dir).join(&file.path);
            assert_eq!(FileUtils::metadata(&path).unwrap().len(), file.len);
        }

        let current = sm.get_current_snapshot().await.unwrap().unwrap();
        assert_eq!(current.meta, snapshot.meta);
        assert_eq!(current.snapshot, snapshot.snapshot);
    }

    #[tokio::test]
    async fn snapshot_builder_is_single_use() {
        let (_dir, _log_dir, mut sm) = open("builder-once");
        let mut builder = sm.get_snapshot_builder().await;

        builder.build_snapshot().await.unwrap();
        assert!(builder.build_snapshot().await.is_err());
    }

    #[tokio::test]
    async fn snapshot_is_deferred_until_applied_advances() {
        let (_dir, _log_dir, mut sm) = open("defer");
        sm.apply(stream::iter(batch(vec![set(1, "k", "v")])))
            .await
            .unwrap();

        let mut builder = sm.try_create_snapshot_builder(true).await.unwrap();
        builder.build_snapshot().await.unwrap();

        assert!(sm.try_create_snapshot_builder(false).await.is_none());
        assert!(sm.try_create_snapshot_builder(true).await.is_some());

        sm.apply(stream::iter(batch(vec![set(2, "k", "v2")])))
            .await
            .unwrap();
        assert!(sm.try_create_snapshot_builder(false).await.is_some());
    }

    #[tokio::test]
    async fn install_snapshot_rolls_the_state_back_to_the_checkpoint() {
        let (_dir, _log_dir, mut sm) = open("install");
        sm.apply(stream::iter(batch(vec![
            set(1, "k", "v1"),
            set(2, "keep", "yes"),
        ])))
        .await
        .unwrap();

        let mut builder = sm.get_snapshot_builder().await;
        let snapshot = builder.build_snapshot().await.unwrap();
        drop(builder);

        sm.apply(stream::iter(batch(vec![
            set(3, "k", "v2"),
            delete(4, "keep"),
        ])))
        .await
        .unwrap();
        assert_eq!(sm.get("keep").unwrap(), None);

        RaftStateMachine::install_snapshot(&mut sm, &snapshot.meta, snapshot.snapshot)
            .await
            .unwrap();

        assert_eq!(sm.get("k").unwrap(), Some(b"v1".to_vec()));
        assert_eq!(sm.get("keep").unwrap(), Some(b"yes".to_vec()));
        assert_eq!(sm.applied_state().await.unwrap().0, Some(log_id(2)));

        // The pointer readers follow now describes the installed snapshot.
        let current = sm.get_current_snapshot().await.unwrap().unwrap();
        assert_eq!(current.meta.last_log_id, Some(log_id(2)));
    }

    #[tokio::test]
    async fn building_a_snapshot_replaces_the_previous_one() {
        let (dir, log_dir) = dirs("replace");
        let mut sm = open_at(path(&dir), path(&log_dir), true);

        sm.apply(stream::iter(batch(vec![set(1, "k", "v1")])))
            .await
            .unwrap();
        let first = {
            let mut builder = sm.get_snapshot_builder().await;
            builder.build_snapshot().await.unwrap()
        };

        sm.apply(stream::iter(batch(vec![set(2, "k", "v2")])))
            .await
            .unwrap();
        {
            let mut builder = sm.get_snapshot_builder().await;
            builder.build_snapshot().await.unwrap();
        }

        let stored = sm.log_storage.read_snapshot().await.unwrap().unwrap();
        assert_eq!(stored.index(), 2);
        assert!(
            !FileUtils::exists(&first.snapshot.files_data.dir),
            "the replaced generation's checkpoint must be deleted"
        );
    }
}
