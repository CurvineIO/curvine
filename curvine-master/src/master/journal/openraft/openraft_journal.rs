use super::journal_recorder::JournalRecorder;
use crate::common::UfsFactory;
use crate::master::journal::openraft::{
    JournalStateMachine, SenderTask as OpenRaftSenderTask,
};
use crate::master::journal::ufs_loader::master_transfer_client;
use crate::master::journal::{
    JournalApplier, JournalBatch, JournalConfirm, JournalEntry, JournalStore, JournalWriter,
    UfsLoader,
};
use crate::master::{Master, MountManager, SyncFsDir};
use crate::MasterMonitor;
use curvine_config::{ClusterConf, JournalConf};
use curvine_error::FsResult;
use curvine_openraft::log::{LogStorage, RocksLogStorage};
use curvine_openraft::openraft_core::entry::EntryPayload;
use curvine_openraft::openraft_core::storage::{RaftLogReader, RaftLogStorage};
use curvine_openraft::rpc::{RaftClientFactory, RaftServer};
use curvine_openraft::snapshot::{SnapshotDirManager, SnapshotFetcher};
use curvine_openraft::{JournalConfExt, RaftNode, StoredSnapshot};
use curvine_raft::proto::raft::FsmState;
use curvine_raft::raft::RoleStateListener;
use curvine_rpc::handler::LimitConf;
use curvine_runtime::common::Utils;
use curvine_runtime::runtime::{RpcRuntime, Runtime};
use curvine_runtime::sync::AtomicBool;
use log::warn;
use std::sync::{Arc, Mutex};

#[derive(Clone)]
pub struct OpenRaftShutdown {
    confirm: Option<JournalConfirm>,
    ufs_stopped: Arc<AtomicBool>,
    sender_stopped: Arc<AtomicBool>,
}

impl OpenRaftShutdown {
    pub fn shutdown(&self) {
        if let Some(confirm) = &self.confirm {
            confirm.close();
        }
        self.ufs_stopped.set(true);
        self.sender_stopped.set(true);
    }
}

/// The openraft stack of one master (log store, state machine and network)
/// and the tasks that observe it.
#[derive(Clone)]
pub struct OpenRaftJournal {
    conf: Arc<JournalConf>,
    node: Arc<RaftNode<RocksLogStorage, JournalStateMachine>>,
    factory: RaftClientFactory,
    snapshot_dirs: SnapshotDirManager,
    monitor: MasterMonitor,
    limit: LimitConf,
    shutdown: OpenRaftShutdown,
}

impl OpenRaftJournal {
    fn load_local_snapshot(
        rt: &Arc<Runtime>,
        node_id: u64,
        journal_conf: &JournalConf,
        factory: &RaftClientFactory,
        log_storage: &mut RocksLogStorage,
    ) -> FsResult<bool> {
        let Some(snapshot) = rt.block_on(log_storage.read_snapshot())? else {
            return Ok(false);
        };
        if snapshot.data.node_id == node_id {
            return Ok(true);
        }

        let mut data = rt.block_on(async {
            SnapshotFetcher::new(
                node_id,
                journal_conf,
                factory.clone(),
                snapshot.data.clone(),
            )?
            .fetch()
            .await
        })?;
        data.node_id = node_id;
        let _ = rt.block_on(log_storage.save_snapshot(StoredSnapshot {
            meta: snapshot.meta,
            data,
        }))?;
        Ok(true)
    }

    /// Directories that startup cleanup must keep: the current snapshot and
    /// checkpoints referenced by log entries above it. A committed snapshot
    /// barrier entry may not be applied yet, and replay needs its checkpoint.
    fn referenced_snapshot_dirs(
        rt: &Arc<Runtime>,
        node_id: u64,
        log_storage: &mut RocksLogStorage,
    ) -> FsResult<Vec<String>> {
        let snapshot = rt.block_on(log_storage.read_snapshot())?;
        let mut dirs = Vec::new();
        let mut applied_index = 0;
        if let Some(snapshot) = snapshot {
            applied_index = snapshot.meta.last_log_id.map_or(0, |id| id.index);
            dirs.push(snapshot.data_dir().to_string());
        }

        let pending = rt.block_on(async {
            let state = log_storage
                .get_log_state()
                .await
                .map_err(curvine_openraft::LabError::other)?;
            let Some(last) = state.last_log_id else {
                return Ok::<_, curvine_openraft::LabError>(Vec::new());
            };
            let floor = state.last_purged_log_id.map_or(0, |id| id.index);
            let mut from = floor.max(applied_index).saturating_add(1);
            let mut dirs = Vec::new();
            while from <= last.index {
                let to = from.saturating_add(1023).min(last.index);
                let entries = log_storage
                    .try_get_log_entries(from..=to)
                    .await
                    .map_err(curvine_openraft::LabError::other)?;
                for entry in entries {
                    let EntryPayload::Normal(command) = &entry.payload else {
                        continue;
                    };
                    if command.as_bytes().is_empty() {
                        continue;
                    }
                    let Ok(batch) = JournalBatch::decode(command.as_bytes()) else {
                        continue;
                    };
                    for op in batch.batch.iter() {
                        if let JournalEntry::Snapshot(snapshot) = op {
                            if snapshot.node_id == node_id {
                                dirs.push(snapshot.dir.clone());
                            }
                        }
                    }
                }
                if to == last.index {
                    break;
                }
                from = to.saturating_add(1);
            }
            Ok(dirs)
        })?;
        dirs.extend(pending);
        Ok(dirs)
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn build(
        conf: &ClusterConf,
        rt: &Arc<Runtime>,
        fs_dir: SyncFsDir,
        mount_manager: Arc<MountManager>,
        journal_writer: Arc<JournalWriter>,
        monitor: MasterMonitor,
    ) -> FsResult<Self> {
        let fsm_state = Arc::new(Mutex::new(FsmState::default()));
        let applier =
            JournalApplier::new(fs_dir.clone(), mount_manager.clone(), fsm_state.clone())?;

        let session = Utils::unique_id().max(1);
        let journal_conf = Arc::new(conf.journal.clone());
        let node_id = journal_conf.node_id()?;

        if journal_conf.snapshot_entries == 0 {
            warn!(
                "journal.snapshot_entries is zero: automatic snapshots are off, so a lagging \
                 openraft member cannot be caught up from a snapshot"
            );
        }

        crate::fault_point! {
            sync,
            name: "openraft.recovery.before_install",
            description: "Before openraft restores the state machine from stored state",
            context: {"node" => node_id as i64},
        }

        let group = journal_conf.get_group();
        let factory = RaftClientFactory::new(rt.clone(), journal_conf.new_client_conf(), group)?
            .with_source_node_id(node_id);
        let mut log_storage =
            RocksLogStorage::new(journal_conf.db_conf(), conf.format_master)?.with_node_id(node_id);

        // No registered snapshot means there is no trusted base for the metadata
        // store: it is a derived cache that can hold leader-first writes which
        // never committed, and openraft only replays log entries on top of it.
        // Discard it before `RaftNode::build` triggers that replay, matching the
        // raft-rs startup path (`latest_snapshot() == None` => reset + full replay).
        let has_snapshot =
            Self::load_local_snapshot(rt, node_id, &journal_conf, &factory, &mut log_storage)?;
        let snapshot_id = if has_snapshot {
            rt.block_on(log_storage.read_snapshot())?
                .map(|stored| stored.index())
                .unwrap_or(0)
        } else {
            0
        };
        let _ = snapshot_id;
        if !has_snapshot {
            crate::fault_point! {
                sync,
                name: "openraft.recovery.no_snapshot.before_reset",
                description: "Before the metadata store is reset because no snapshot is registered",
                context: {"node" => node_id as i64},
            }
            applier.reset_storage()?;
            crate::fault_point! {
                sync,
                name: "openraft.recovery.no_snapshot.after_reset",
                description: "After the metadata store was reset because no snapshot is registered",
                context: {"node" => node_id as i64},
            }
        }
        let keep = Self::referenced_snapshot_dirs(rt, node_id, &mut log_storage)?;
        SnapshotDirManager::cleanup_orphans(
            &[
                conf.db_conf().checkpoint_dir,
                journal_conf.db_conf().checkpoint_dir,
            ],
            &keep,
        );

        let sm = JournalStateMachine::new(
            applier.clone(),
            log_storage.clone(),
            node_id,
            session,
            monitor.clone(),
            &journal_conf,
            factory.clone(),
        )?;
        let raft_slot = sm.raft_slot();
        let snapshot_dirs = sm.snapshot_dirs();

        crate::fault_point! {
            sync,
            name: "openraft.recovery.before_scan",
            description: "Before openraft rebuilds the state machine from its snapshot and log",
            context: {"node" => node_id as i64},
        }
        if has_snapshot {
            crate::fault_point! {
                sync,
                name: "openraft.recovery.snapshot.before_apply",
                description: "Before a stored snapshot is applied during startup recovery",
                context: {"node" => node_id as i64, "snapshot_id" => snapshot_id as i64},
            }
        }

        let node = rt.block_on(RaftNode::build(
            journal_conf.clone(),
            log_storage,
            sm,
            factory.clone(),
        ))?;
        let node = Arc::new(node);

        if has_snapshot {
            crate::fault_point! {
                sync,
                name: "openraft.recovery.snapshot.after_apply",
                description: "After a stored snapshot was applied during startup recovery",
                context: {"node" => node_id as i64, "snapshot_id" => snapshot_id as i64},
            }
        }
        crate::fault_point! {
            sync,
            name: "openraft.recovery.after_scan",
            description: "After openraft rebuilt the state machine from its snapshot and log",
            context: {"node" => node_id as i64},
        }
        let _ = raft_slot.set(Arc::downgrade(&node));

        let receiver = journal_writer
            .take_receiver()
            .expect("journal writer must have a receiver");

        let confirm = journal_writer.clone_confirm();
        let ufs_loader = UfsLoader::new(
            mount_manager,
            Arc::new(UfsFactory::with_rt(&conf.client, rt.clone())),
            master_transfer_client(conf, rt.clone())?,
            fs_dir.clone(),
            &journal_conf,
            JournalStore::OpenRaft(node.log_storage().clone()),
            journal_writer,
            applier,
        )?;

        let recorder =
            JournalRecorder::new(monitor.clone(), ufs_loader.clone(), Master::get_metrics()?);
        rt.block_on(node.set_metrics_recorder(Arc::new(recorder)))?;

        let sender_task = OpenRaftSenderTask::new(
            node.raft().clone(),
            rt.clone(),
            &journal_conf,
            confirm.clone(),
            session,
        )?;
        let sender_stopped = sender_task.stop_flag();
        sender_task.spawn(receiver)?;

        let run_loader = ufs_loader.clone();
        rt.spawn(async move { run_loader.run().await });

        Ok(Self {
            conf: journal_conf,
            node,
            factory,
            snapshot_dirs,
            monitor,
            limit: LimitConf::new(conf.master.conn_limit, conf.master.global_limit),
            shutdown: OpenRaftShutdown {
                confirm,
                ufs_stopped: ufs_loader.stop_flag(),
                sender_stopped,
            },
        })
    }

    pub(crate) fn log_storage(&self) -> RocksLogStorage {
        self.node.log_storage().clone()
    }

    pub(crate) fn state_listener(&self) -> RoleStateListener {
        self.monitor.new_listener().into()
    }

    pub(crate) async fn start(&self) -> FsResult<RoleStateListener> {
        let (mut server, _stop) = RaftServer::new(
            self.node.id(),
            self.node.raft().clone(),
            self.factory.clone(),
            self.snapshot_dirs.clone(),
            self.conf.clone(),
            self.limit.clone(),
        )
        .start_with_stop();

        server.wait_running().await?;

        self.node.run();
        self.node.initialize().await?;

        Ok(self.state_listener())
    }

    pub(crate) fn shutdown_handle(&self) -> OpenRaftShutdown {
        self.shutdown.clone()
    }

    pub(crate) fn shutdown(&self) {
        self.shutdown.shutdown();
    }
}
