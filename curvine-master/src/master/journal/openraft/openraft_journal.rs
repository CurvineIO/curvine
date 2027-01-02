#![allow(dead_code)]

use super::journal_recorder::JournalRecorder;
use crate::common::UfsFactory;
use crate::master::journal::openraft::{JournalStateMachine, SenderTask as OpenRaftSenderTask};
use crate::master::journal::ufs_loader::master_transfer_client;
use crate::master::journal::{
    JournalApplier, JournalConfirm, JournalStore, JournalWriter, UfsLoader,
};
use crate::master::{Master, MountManager, SyncFsDir};
use crate::MasterMonitor;
use curvine_config::{ClusterConf, JournalConf};
use curvine_error::FsResult;
use curvine_openraft::log::{LogStorage, RocksLogStorage};
use curvine_openraft::rpc::{RaftClientFactory, RaftServer};
use curvine_openraft::snapshot::SnapshotFetcher;
use curvine_openraft::{JournalConfExt, RaftNode, RaftUtils, StoredSnapshot};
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
    checkpoint_root: String,
    monitor: MasterMonitor,
    limit: LimitConf,
    shutdown: OpenRaftShutdown,
}

impl OpenRaftJournal {
    fn load_local_snapshot(
        rt: &Arc<Runtime>,
        node_id: u64,
        conf: &ClusterConf,
        factory: &RaftClientFactory,
        log_storage: &mut RocksLogStorage,
    ) -> FsResult<bool> {
        let Some(snapshot) = rt.block_on(log_storage.read_snapshot())? else {
            return Ok(false);
        };
        if snapshot.data.node_id == node_id {
            return Ok(true);
        }

        let dir = snapshot.data_dir().to_string();
        let source = snapshot.data.node_id;
        // Files copied into this node's own data directory need no download.
        // Another master on the same host is readable too, so the path must
        // resolve under this node's checkpoints.
        let local =
            Self::owns_snapshot_dir(conf, &dir) && snapshot.data.files_data.check_ready().is_ok();
        let mut data = if local {
            snapshot.data
        } else {
            match rt.block_on(async {
                SnapshotFetcher::new(
                    node_id,
                    &conf.journal,
                    factory.clone(),
                    snapshot.data.clone(),
                    &conf.db_conf().checkpoint_dir,
                )?
                .fetch()
                .await
            }) {
                Ok(data) => data,
                Err(e) => {
                    warn!(
                        "stored snapshot {} from node {} is unavailable: {}; clearing local journal state so raft can recover from the current leader snapshot",
                        dir, source, e
                    );
                    rt.block_on(log_storage.reset_for_snapshot_recovery())?;
                    return Ok(false);
                }
            }
        };
        data.node_id = node_id;
        let _ = rt.block_on(log_storage.save_snapshot(StoredSnapshot {
            meta: snapshot.meta,
            data,
        }))?;
        Ok(true)
    }

    fn owns_snapshot_dir(conf: &ClusterConf, dir: &str) -> bool {
        RaftUtils::confined_dir(&conf.db_conf().checkpoint_dir, dir).is_ok()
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

        let group = journal_conf.get_group()?;
        let factory =
            RaftClientFactory::new(rt.clone(), &journal_conf, group)?.with_source_node_id(node_id);
        let mut log_storage =
            RocksLogStorage::new(journal_conf.db_conf(), conf.format_master)?.with_node_id(node_id);

        // No registered snapshot means there is no trusted base for the metadata
        // store: it is a derived cache that can hold leader-first writes which
        // never committed, and openraft only replays log entries on top of it.
        // Discard it before `RaftNode::build` triggers that replay, matching the
        // raft-rs startup path (`latest_snapshot() == None` => reset + full replay).
        let has_snapshot =
            Self::load_local_snapshot(rt, node_id, conf, &factory, &mut log_storage)?;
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

        let checkpoint_root = conf.db_conf().checkpoint_dir.clone();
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
            checkpoint_root,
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
            self.conf.clone(),
            self.limit.clone(),
            self.checkpoint_root.clone(),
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

#[cfg(test)]
mod tests {
    use std::collections::{BTreeMap, BTreeSet};
    use std::path::{Path, PathBuf};

    use curvine_config::MasterConf;
    use curvine_openraft::openraft_core::type_config::alias::{
        LeaderIdOf, MembershipOf, SnapshotMetaOf, StoredMembershipOf,
    };
    use curvine_openraft::openraft_core::vote::RaftLeaderId;
    use curvine_openraft::{Config, LabNode, LogId, SnapshotData, SnapshotFileList};

    use super::*;

    fn test_conf(name: &str) -> (ClusterConf, PathBuf) {
        let root = std::env::temp_dir().join(format!(
            "curvine-openraft-journal-{}-{}",
            name,
            Utils::rand_id()
        ));
        let conf = ClusterConf {
            testing: true,
            format_master: true,
            master: MasterConf {
                meta_dir: root.join("meta").to_str().unwrap().into(),
                ..Default::default()
            },
            journal: JournalConf {
                journal_dir: root.join("journal").to_str().unwrap().into(),
                io_threads: 1,
                worker_threads: 2,
                conn_retry_max_duration_ms: 0,
                rpc_retry_max_duration_ms: 0,
                ..JournalConf::with_test()
            },
            ..Default::default()
        };
        (conf, root)
    }

    fn open_storage(conf: &ClusterConf, node_id: u64) -> RocksLogStorage {
        RocksLogStorage::new(conf.journal.db_conf(), true)
            .unwrap()
            .with_node_id(node_id)
    }

    fn test_factory(conf: &ClusterConf) -> RaftClientFactory {
        let group = JournalConfExt::get_group(&conf.journal).unwrap();
        RaftClientFactory::new(conf.journal.create_runtime(), &conf.journal, group).unwrap()
    }

    fn stored_snapshot(owner: u64, dir: &str, scan: bool) -> StoredSnapshot {
        let files_data = if scan {
            SnapshotFileList::scan(dir).unwrap()
        } else {
            SnapshotFileList {
                dir: dir.to_string(),
                files: Vec::new(),
            }
        };
        let log_id = LogId::new(<LeaderIdOf<Config> as RaftLeaderId>::new(1, 1), 5);
        let membership = MembershipOf::<Config>::new(
            vec![BTreeSet::from([1, 2])],
            BTreeMap::from([
                (1, LabNode::new("127.0.0.1", 1)),
                (2, LabNode::new("127.0.0.1", 2)),
            ]),
        )
        .unwrap();
        StoredSnapshot {
            meta: SnapshotMetaOf::<Config> {
                last_log_id: Some(log_id),
                last_membership: StoredMembershipOf::<Config>::new(Some(log_id), membership),
            },
            data: SnapshotData {
                node_id: owner,
                files_data,
                ufs_applied: None,
                op_id: 5,
            },
        }
    }

    fn write_snapshot_file(dir: &Path) {
        std::fs::create_dir_all(dir).unwrap();
        std::fs::write(dir.join("CURRENT"), b"snapshot").unwrap();
    }

    fn claim(
        conf: &ClusterConf,
        rt: &Arc<Runtime>,
        node_id: u64,
        storage: &mut RocksLogStorage,
    ) -> bool {
        OpenRaftJournal::load_local_snapshot(rt, node_id, conf, &test_factory(conf), storage)
            .unwrap()
    }

    #[test]
    fn owns_snapshot_dir_matches_only_own_checkpoint_roots() {
        let (conf, root) = test_conf("roots");
        let meta_ck = format!("{}/ck-1", conf.db_conf().checkpoint_dir);
        let journal_ck = format!("{}/ck-2", conf.journal.db_conf().checkpoint_dir);
        write_snapshot_file(Path::new(&meta_ck));
        write_snapshot_file(Path::new(&journal_ck));

        let lookalike = root.join("meta/checkpoint2/ck-1");
        write_snapshot_file(&lookalike);
        let other_master = root.join("other-master/checkpoint/ck-1");
        write_snapshot_file(&other_master);

        assert!(OpenRaftJournal::owns_snapshot_dir(&conf, &meta_ck));
        assert!(!OpenRaftJournal::owns_snapshot_dir(&conf, &journal_ck));
        assert!(!OpenRaftJournal::owns_snapshot_dir(
            &conf,
            lookalike.to_str().unwrap()
        ));
        assert!(!OpenRaftJournal::owns_snapshot_dir(
            &conf,
            other_master.to_str().unwrap()
        ));

        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    fn foreign_snapshot_in_own_data_dir_is_claimed_in_place() {
        let (conf, root) = test_conf("claim");
        let dir = format!("{}/ck-1", conf.db_conf().checkpoint_dir);
        write_snapshot_file(Path::new(&dir));

        let rt = conf.journal.create_runtime();
        let mut storage = open_storage(&conf, 1);
        rt.block_on(storage.save_snapshot(stored_snapshot(2, &dir, true)))
            .unwrap();

        // No server is listening, so any download would fail; the snapshot
        // under this node's own checkpoint dir is reused without one.
        assert!(claim(&conf, &rt, 1, &mut storage));

        let stored = rt.block_on(storage.read_snapshot()).unwrap().unwrap();
        assert_eq!(stored.data.node_id, 1);
        assert_eq!(stored.data_dir(), dir);
        stored.data.files_data.check_ready().unwrap();

        drop(storage);
        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    fn foreign_snapshot_in_own_data_dir_must_be_ready() {
        let (conf, root) = test_conf("stale");
        let dir = format!("{}/ck-1", conf.db_conf().checkpoint_dir);
        write_snapshot_file(Path::new(&dir));

        let rt = conf.journal.create_runtime();
        let mut storage = open_storage(&conf, 1);
        rt.block_on(storage.save_snapshot(stored_snapshot(2, &dir, true)))
            .unwrap();
        std::fs::write(Path::new(&dir).join("CURRENT"), b"tampered").unwrap();

        assert!(!claim(&conf, &rt, 1, &mut storage));
        assert!(rt.block_on(storage.read_snapshot()).unwrap().is_none());

        drop(storage);
        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    fn foreign_snapshot_outside_own_data_dir_is_downloaded() {
        let (conf, root) = test_conf("other-master");
        // Readable on this host, but it belongs to another master.
        let dir = root.join("other-master/checkpoint/ck-1");
        write_snapshot_file(&dir);
        for own in [
            conf.db_conf().checkpoint_dir,
            conf.journal.db_conf().checkpoint_dir,
        ] {
            std::fs::create_dir_all(own).unwrap();
        }
        let dir = dir.to_str().unwrap().to_string();

        let rt = conf.journal.create_runtime();
        let mut storage = open_storage(&conf, 1);
        rt.block_on(storage.save_snapshot(stored_snapshot(2, &dir, true)))
            .unwrap();

        assert!(!claim(&conf, &rt, 1, &mut storage));
        assert!(rt.block_on(storage.read_snapshot()).unwrap().is_none());
        assert!(Path::new(&dir).join("CURRENT").exists());

        drop(storage);
        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    fn own_snapshot_is_trusted_without_local_check() {
        let (conf, root) = test_conf("own");
        let dir = format!("{}/ck-missing", conf.db_conf().checkpoint_dir);

        let rt = conf.journal.create_runtime();
        let mut storage = open_storage(&conf, 1);
        rt.block_on(storage.save_snapshot(stored_snapshot(1, &dir, false)))
            .unwrap();

        assert!(claim(&conf, &rt, 1, &mut storage));
        let stored = rt.block_on(storage.read_snapshot()).unwrap().unwrap();
        assert_eq!(stored.data.node_id, 1);

        drop(storage);
        let _ = std::fs::remove_dir_all(&root);
    }
}
