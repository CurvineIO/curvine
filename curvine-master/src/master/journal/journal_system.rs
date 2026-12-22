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

use crate::master::fs::{MasterFilesystem, WorkerManager};
use crate::master::journal::openraft::{OpenRaftJournal, OpenRaftShutdown};
use crate::master::journal::{JournalLoader, JournalStore, JournalWriter, SenderTask};
use crate::master::meta::inode::ttl::TtlBucketList;
use crate::master::meta::store::InodeStore;
use crate::master::meta::FsDir;
use crate::master::quota::eviction::evictor::{Evictor, LFUEvictor, LRUEvictor};
use crate::master::quota::eviction::types::EvictionPolicy;
use crate::master::quota::eviction::EvictionConf;
use crate::master::{
    MasterMonitor, MetaRaftJournal, MountManager, QuotaManager, SyncFsDir, SyncWorkerManager,
};
use curvine_config::{ClusterConf, JournalBackend};
use curvine_core_error::err_box;
use curvine_error::FsResult;
use curvine_raft::conf::JournalConfExt;
use curvine_raft::proto::raft::SnapshotData;
use curvine_raft::raft::storage::{AppStorage, LogStorage, RocksLogStorage};
use curvine_raft::raft::{
    FollowerReadinessMonitor, RaftClient, RaftResult, RoleMonitor, RoleState, RoleStateListener,
};
use curvine_runtime::common::FileUtils;
use curvine_runtime::runtime::{RpcRuntime, Runtime};
use curvine_runtime::sync::{AtomicCounter, StateCtl};
use log::warn;
use prost::Message;
use raft::eraftpb::Entry;
use raft::Storage;
use std::fs;
use std::path::Path;
use std::sync::atomic::AtomicU64;
use std::sync::Arc;
use crate::journal::legacy_convert::LegacyJournalConverter;

// Send and replay metadata operation logs based on raft.
pub struct JournalSystem {
    rt: Arc<Runtime>,
    fs: MasterFilesystem,
    worker_manager: SyncWorkerManager,
    backend: Backend,
    master_monitor: MasterMonitor,
    mount_manager: Arc<MountManager>,
    quota_manager: Arc<QuotaManager>,
}

/// The consensus stack that owns the journal. Both write the same journal
/// entries; a group may not mix them.
enum Backend {
    RaftRs(Box<MetaRaftJournal>),
    OpenRaft(OpenRaftJournal),
}

#[derive(Clone)]
pub struct JournalShutdown {
    openraft: Option<OpenRaftShutdown>,
}

impl JournalShutdown {
    pub fn shutdown(&self) {
        if let Some(journal) = &self.openraft {
            journal.shutdown();
        }
    }
}

struct FsInitParts {
    worker_manager: SyncWorkerManager,
    journal_writer: Arc<JournalWriter>,
    fs_dir: SyncFsDir,
    fs: MasterFilesystem,
    mount_manager: Arc<MountManager>,
    quota_manager: Arc<QuotaManager>,
}

#[derive(Debug, Eq, PartialEq)]
enum MasterDataDirState {
    RocksDb,
    CleanEmpty,
    Invalid,
}

impl JournalSystem {
    fn new(
        rt: Arc<Runtime>,
        parts: FsInitParts,
        backend: Backend,
        master_monitor: MasterMonitor,
    ) -> Self {
        Self {
            rt,
            fs: parts.fs,
            worker_manager: parts.worker_manager,
            backend,
            master_monitor,
            mount_manager: parts.mount_manager,
            quota_manager: parts.quota_manager,
        }
    }

    /// Creates the shared journal writer and, unless `testing`, starts the
    /// raft-rs sender that ships its records to the leader.
    fn create_raft_rs_journal_writer(
        conf: &ClusterConf,
        rt: Arc<Runtime>,
    ) -> FsResult<JournalWriter> {
        let writer = JournalWriter::new(&conf.journal)?;
        if conf.testing {
            return Ok(writer);
        }

        let node_id = conf.journal.node_id()?;
        let receiver = writer
            .take_receiver()
            .expect("a non-testing journal writer yields a receiver");

        let client = RaftClient::from_conf(rt, &conf.journal);
        let task = SenderTask::new(client, &conf.journal, 0, node_id)?;
        task.spawn(receiver)?;
        Ok(writer)
    }

    fn build_fs_parts(
        conf: &ClusterConf,
        rt: Arc<Runtime>,
        master_monitor: MasterMonitor,
        journal_writer: Arc<JournalWriter>,
    ) -> FsResult<FsInitParts> {
        let worker_manager = SyncWorkerManager::new(WorkerManager::new(conf)?);

        let ttl_bucket_list = Arc::new(TtlBucketList::new(
            conf.master.ttl_bucket_interval_ms() as i64
        )?);
        let eviction_conf = EvictionConf::from_conf(conf);
        let evictor: Arc<dyn Evictor> = match eviction_conf.policy {
            EvictionPolicy::Lru => Arc::new(LRUEvictor::new(eviction_conf.clone())),
            EvictionPolicy::Lfu => Arc::new(LFUEvictor::new(eviction_conf.clone())),
            //to-do: EvictionPolicy::Arc
        };

        let fs_dir = SyncFsDir::new(FsDir::new(
            conf,
            journal_writer.clone(),
            ttl_bucket_list,
            evictor.clone(),
        )?);

        let fs = MasterFilesystem::new(
            conf,
            fs_dir.clone(),
            worker_manager.clone(),
            master_monitor.clone(),
        );
        let mount_manager = Arc::new(MountManager::new(fs.clone()));
        let quota_manager = QuotaManager::new(
            eviction_conf,
            fs.clone(),
            evictor.clone(),
            rt.clone(),
            conf.testing,
        );

        Ok(FsInitParts {
            worker_manager,
            journal_writer,
            fs_dir,
            fs,
            mount_manager,
            quota_manager,
        })
    }

    fn new_monitors() -> (
        RoleMonitor,
        FollowerReadinessMonitor,
        Arc<AtomicU64>,
        Arc<AtomicCounter>,
        MasterMonitor,
    ) {
        let role_monitor = RoleMonitor::new();
        let follower_readiness = role_monitor.follower_readiness();
        let term = Arc::new(AtomicU64::new(0));
        let applied_term = Arc::new(AtomicCounter::new(0));
        let master_monitor = MasterMonitor::with_journal_monitor(
            role_monitor.state_monitor(),
            StateCtl::new(0),
            term.clone(),
            follower_readiness.clone(),
        )
        .with_applied_term(applied_term.clone());
        (
            role_monitor,
            follower_readiness,
            term,
            applied_term,
            master_monitor,
        )
    }

    /// Guards a non-formatting start: meta and journal must both be valid
    /// RocksDB stores, or both be missing/clean empty. Anything else is refused
    /// instead of silently starting from a partial or foreign directory.
    fn require_existing_master_data(conf: &ClusterConf) -> FsResult<()> {
        if conf.format_master {
            return Ok(());
        }

        let meta_db_conf = conf.db_conf();
        let journal_db_conf = conf.journal.db_conf();
        let meta_state =
            Self::classify_master_data_dir(&meta_db_conf.base_dir, &meta_db_conf.data_dir, &[]);
        let recovery_marker = conf.journal.recovery_marker();
        let journal_state = Self::classify_master_data_dir(
            &journal_db_conf.base_dir,
            &journal_db_conf.data_dir,
            &[recovery_marker.as_path()],
        );

        if meta_state == MasterDataDirState::RocksDb && journal_state == MasterDataDirState::RocksDb
        {
            return Ok(());
        }

        // An interrupted rebuild already validated the journal and discarded
        // the derived meta store; the journal loader resets and replays it
        // again on this start, so the half-built meta dir is not authoritative.
        if journal_state == MasterDataDirState::RocksDb
            && InodeStore::rebuild_marker_path(&meta_db_conf).try_exists()?
            && meta_state != MasterDataDirState::RocksDb
        {
            return Ok(());
        }

        if meta_state == MasterDataDirState::CleanEmpty
            && journal_state == MasterDataDirState::CleanEmpty
        {
            FileUtils::create_dir(&meta_db_conf.base_dir, true)?;
            FileUtils::create_dir(&journal_db_conf.base_dir, true)?;
            return Ok(());
        }

        let mut invalid_dirs = Vec::new();

        if meta_state != MasterDataDirState::RocksDb {
            invalid_dirs.push(format!("meta={}", meta_db_conf.data_dir));
        }
        if journal_state != MasterDataDirState::RocksDb {
            invalid_dirs.push(format!("journal={}", journal_db_conf.data_dir));
        }

        err_box!(
            "format_master=false found inconsistent or invalid master data directories: {}. Meta and journal must either both be valid RocksDB stores or both be missing/clean empty; non-empty non-RocksDB directories are refused. For replacing an HA master, preseed a consistent meta and journal copy before starting the pod",
            invalid_dirs.join(", ")
        )
    }

    fn classify_master_data_dir(
        base_dir: &str,
        data_dir: &str,
        allowed_entries: &[&Path],
    ) -> MasterDataDirState {
        if Self::looks_like_rocksdb_data_dir(data_dir) {
            return MasterDataDirState::RocksDb;
        }

        let base_path = Path::new(base_dir);
        if !base_path.exists() {
            return MasterDataDirState::CleanEmpty;
        }
        if !base_path.is_dir() {
            return MasterDataDirState::Invalid;
        }

        let data_path = Path::new(data_dir);
        if Self::is_clean_empty_master_base(base_path, data_path, allowed_entries) {
            MasterDataDirState::CleanEmpty
        } else {
            MasterDataDirState::Invalid
        }
    }

    fn is_clean_empty_master_base(
        base_path: &Path,
        data_path: &Path,
        allowed_entries: &[&Path],
    ) -> bool {
        let Ok(entries) = fs::read_dir(base_path) else {
            return false;
        };

        for entry in entries {
            let Ok(entry) = entry else {
                return false;
            };

            let path = entry.path();
            if allowed_entries.iter().any(|allowed| path == *allowed) {
                continue;
            }
            if path != data_path || !Self::is_empty_dir(&path) {
                return false;
            }
        }

        true
    }

    fn is_empty_dir(path: &Path) -> bool {
        path.is_dir()
            && fs::read_dir(path)
                .map(|mut entries| entries.next().is_none())
                .unwrap_or(false)
    }

    fn looks_like_rocksdb_data_dir(path: &str) -> bool {
        let path = Path::new(path);
        if !path.is_dir() || !path.join("CURRENT").is_file() {
            return false;
        }

        fs::read_dir(path)
            .map(|entries| {
                entries.filter_map(Result::ok).any(|entry| {
                    entry
                        .file_name()
                        .to_str()
                        .is_some_and(|name| name.starts_with("MANIFEST-"))
                })
            })
            .unwrap_or(false)
    }

    /// Drops a stale meta store before a fresh start when `format_master` is set.
    pub fn format_master(conf: &ClusterConf) -> FsResult<()> {
        let db_conf = conf.db_conf();
        if conf.format_master && FileUtils::exists(&db_conf.data_dir) {
            FileUtils::delete_path(&db_conf.data_dir, true)?;
        }
        Ok(())
    }

    /// Rejects configurations the selected backend cannot serve, before any
    /// directory is inspected or formatted.
    fn check_start_conf(conf: &ClusterConf) -> FsResult<()> {
        // Check the persistent marker before any directory formatting, even if
        // the configuration flag was removed during an interrupted recovery.
        let local_id = conf.journal.node_id()?;
        let recovering_member = conf.journal.recover_from_peers == Some(local_id);
        let recovery_marker = conf.journal.recovery_marker().try_exists()?;
        if (recovering_member || recovery_marker) && (conf.format_master || !conf.journal.enable) {
            return err_box!(
                "member recovery requires format_master=false and journal.enable=true"
            );
        }

        if conf.journal.backend == JournalBackend::OpenRaft {
            if !conf.journal.enable {
                return err_box!("the openraft journal backend requires journal.enable=true");
            }
            // Replacing a member means rewriting the group membership, which
            // this backend does not implement yet.
            if conf.journal.recover_from_peers.is_some() || recovery_marker {
                return err_box!(
                    "member recovery is not implemented on the openraft journal backend"
                );
            }
            if conf.master.follower_reads_enabled || conf.master.follower_worker_state_enabled {
                warn!(
                    "journal.backend=openraft does not publish follower readiness; follower reads and follower worker state stay inactive"
                );
            }
        }

        Ok(())
    }

    pub fn from_conf(conf: &ClusterConf) -> FsResult<Self> {
        Self::check_start_conf(conf)?;
        let rt = conf.journal.create_runtime();
        if conf.journal.backend == JournalBackend::OpenRaft {
            LegacyJournalConverter::new(conf, &rt).run()?;
        }
        Self::require_existing_master_data(conf)?;
        Self::format_master(conf)?;

        let (backend, parts, master_monitor) = match conf.journal.backend {
            JournalBackend::RaftRs => Self::build_raft_rs(conf, &rt)?,
            JournalBackend::OpenRaft => Self::build_openraft(conf, &rt)?,
        };

        Ok(Self::new(rt, parts, backend, master_monitor))
    }

    fn build_raft_rs(
        conf: &ClusterConf,
        rt: &Arc<Runtime>,
    ) -> FsResult<(Backend, FsInitParts, MasterMonitor)> {
        let log_store = RocksLogStorage::from_conf(&conf.journal, conf.format_master);

        let (role_monitor, follower_readiness, term, applied_term, master_monitor) =
            Self::new_monitors();
        let writer = Self::create_raft_rs_journal_writer(conf, rt.clone())?;
        let parts =
            Self::build_fs_parts(conf, rt.clone(), master_monitor.clone(), Arc::new(writer))?;

        let journal = MetaRaftJournal::new(
            rt.clone(),
            log_store.clone(),
            JournalLoader::new(
                rt.clone(),
                parts.fs_dir.clone(),
                parts.mount_manager.clone(),
                &conf.journal,
                conf,
                log_store,
                parts.journal_writer.clone(),
                follower_readiness,
                term,
                applied_term,
            )?,
            conf.journal.clone(),
            role_monitor,
        );
        Ok((Backend::RaftRs(Box::new(journal)), parts, master_monitor))
    }

    fn build_openraft(
        conf: &ClusterConf,
        rt: &Arc<Runtime>,
    ) -> FsResult<(Backend, FsInitParts, MasterMonitor)> {
        let master_monitor = MasterMonitor::default();

        let writer = JournalWriter::new(&conf.journal)?;
        let parts =
            Self::build_fs_parts(conf, rt.clone(), master_monitor.clone(), Arc::new(writer))?;

        let journal = OpenRaftJournal::build(
            conf,
            rt,
            parts.fs_dir.clone(),
            parts.mount_manager.clone(),
            parts.journal_writer.clone(),
            master_monitor.clone(),
        )?;
        Ok((Backend::OpenRaft(journal), parts, master_monitor))
    }

    #[doc(hidden)]
    pub fn fs_only_for_test(conf: &ClusterConf) -> FsResult<MasterFilesystem> {
        let rt = conf.journal.create_runtime();
        let master_monitor = MasterMonitor::new(StateCtl::new(0), StateCtl::new(0));
        // Namespace mutations are gated on serving readiness (#2297), so a
        // monitor that was never elected cannot create anything. Tests that need
        // a follower, or a leader still replaying its inherited tail, set the
        // role and term explicitly.
        master_monitor.set_role_for_test(RoleState::Leader);
        let writer_rt = rt.clone();
        Ok(Self::build_fs_parts(
            conf,
            rt,
            master_monitor,
            Arc::new(Self::create_raft_rs_journal_writer(conf, writer_rt)?),
        )?
        .fs)
    }

    pub async fn start(self) -> FsResult<RoleStateListener> {
        match self.backend {
            Backend::RaftRs(journal) => Ok(journal.run().await?),
            Backend::OpenRaft(journal) => journal.start().await,
        }
    }

    pub fn start_blocking(self) -> FsResult<RoleStateListener> {
        let rt = self.rt.clone();
        rt.block_on(async move { self.start().await })
    }

    pub fn shutdown_handle(&self) -> JournalShutdown {
        match &self.backend {
            Backend::RaftRs(_) => JournalShutdown { openraft: None },
            Backend::OpenRaft(journal) => JournalShutdown {
                openraft: Some(journal.shutdown_handle()),
            },
        }
    }

    pub fn shutdown(self) {
        let Self {
            rt,
            fs,
            worker_manager,
            backend,
            master_monitor,
            mount_manager,
            quota_manager,
        } = self;

        match &backend {
            Backend::RaftRs(journal) => {
                let _ = rt.block_on(journal.app_store().shutdown());
            }
            Backend::OpenRaft(journal) => journal.shutdown(),
        }
        drop(fs);
        drop(worker_manager);
        drop(backend);
        drop(master_monitor);
        drop(mount_manager);
        drop(quota_manager);
        match Arc::try_unwrap(rt) {
            Ok(rt) => rt.shutdown_background(),
            Err(rt) => drop(rt),
        }
    }

    pub fn fs(&self) -> MasterFilesystem {
        self.fs.clone()
    }

    pub fn worker_manager(&self) -> SyncWorkerManager {
        self.worker_manager.clone()
    }

    /// The journal RocksDB, whichever stack owns it.
    pub fn journal_store(&self) -> JournalStore {
        match &self.backend {
            Backend::RaftRs(journal) => JournalStore::RaftRs(journal.log_store().clone()),
            Backend::OpenRaft(journal) => JournalStore::OpenRaft(journal.log_storage()),
        }
    }

    // The raft-rs journal, for the tests that drive it directly. The openraft
    // backend keeps its own log format in `<journal_dir>_openraft`, so it has none.
    fn raft_rs(&self) -> &MetaRaftJournal {
        match &self.backend {
            Backend::RaftRs(journal) => journal,
            Backend::OpenRaft(_) => panic!("only the raft-rs journal backend exposes this"),
        }
    }

    // The raft log store, i.e. the journal RocksDB.
    #[doc(hidden)]
    pub fn log_store(&self) -> RocksLogStorage {
        self.raft_rs().log_store().clone()
    }

    #[doc(hidden)]
    pub fn journal_loader(&self) -> JournalLoader {
        self.raft_rs().app_store().clone()
    }

    #[doc(hidden)]
    pub fn append_committed_entry_for_test(&self, entry: Entry) -> RaftResult<()> {
        let index = entry.index;
        let journal = self.raft_rs();
        journal.log_store().append(&[entry])?;
        journal.log_store().set_hard_state_commit(index).map(|_| ())
    }

    pub fn state_listener(&self) -> RoleStateListener {
        match &self.backend {
            Backend::RaftRs(journal) => journal.new_state_listener(),
            Backend::OpenRaft(journal) => journal.state_listener(),
        }
    }

    pub fn master_monitor(&self) -> MasterMonitor {
        self.master_monitor.clone()
    }

    pub fn mount_manager(&self) -> Arc<MountManager> {
        self.mount_manager.clone()
    }

    pub fn quota_manager(&self) -> Arc<QuotaManager> {
        self.quota_manager.clone()
    }

    // Create a snapshot manually, dedicated for testing.
    #[doc(hidden)]
    pub fn create_snapshot(&self) -> RaftResult<()> {
        let journal = self.raft_rs();
        let data = self.rt.block_on(journal.app_store().create_snapshot())?;

        // The test will not generate a raft log. Please modify the status here.
        let entry = Entry {
            index: 1,
            ..Default::default()
        };

        journal.log_store().append(&[entry])?;
        journal.log_store().set_hard_state_commit(1)?;

        journal.log_store().create_snapshot(data)
    }

    // Manually apply a snapshot, dedicated for testing.
    #[doc(hidden)]
    pub fn apply_snapshot(&self) -> RaftResult<()> {
        let journal = self.raft_rs();
        let snapshot = journal.log_store().snapshot(0, 0)?;
        let data = SnapshotData::decode(snapshot.get_data())?;
        self.rt.block_on(journal.app_store().apply_snapshot(data))
    }
}

#[cfg(test)]
#[path = "tests/journal_system_tests.rs"]
mod journal_system_tests;
