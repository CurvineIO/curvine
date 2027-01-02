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

#![allow(clippy::result_large_err)]

use crate::master::journal::confirm::{JournalConfirm, JournalTicket, JournalWaitScope};
use crate::master::journal::*;
use crate::master::meta::inode::{InodeFile, InodePath};
use crate::master::meta::FsDir;
use crate::master::{Master, MasterMetrics};
use curvine_config::{JournalBackend, JournalConf};
use curvine_core_error::err_box;
use curvine_error::{FsError, FsResult};
use curvine_model::{
    CommitBlock, FileLock, LeaderSnapshotInfo, MountInfo, RenameFlags, SetAttrOpts,
};
use curvine_raft::conf::JournalConfExt;
use curvine_runtime::common::{FileUtils, LocalTime, TimeSpent};
use curvine_runtime::runtime::Runtime;
use curvine_runtime::sync::channel::{BlockingChannel, BlockingReceiver, BlockingSender};
use curvine_runtime::sync::{AtomicBool, AtomicCounter};
use log::{debug, info, warn};
use std::sync::{Arc, Mutex};

/// A journal entry plus the metadata-restore epoch its handler observed while
/// mutating the tree, and the queue sequence the commit watermark waits on.
/// `epoch == None` means the entry was not pre-applied locally and must always
/// be replayed (the openraft sender ignores it and stamps its batch-level
/// session instead).
pub struct JournalRecord {
    pub entry: JournalEntry,
    pub epoch: Option<u64>,
    /// Commit-watermark sequence assigned by `JournalWriter::send_inner`.
    pub seq: u64,
}

// Write metadata operation logs.
pub struct JournalWriter {
    enable: bool,
    node_id: u64,
    sender: BlockingSender<JournalRecord>,
    metrics: &'static MasterMetrics,
    receiver: Mutex<Option<BlockingReceiver<JournalRecord>>>,
    confirm: Option<JournalConfirm>,
    commit_tracker: Arc<CommitTracker>,
    commit_timeout_ms: u64,
    /// Serialises sequence assignment with the channel enqueue in
    /// `send_inner`, so assign order == channel order and a published commit
    /// watermark provably covers every lower sequence (#1814 review).
    enqueue_lock: Mutex<()>,

    snapshot_in_flight: AtomicBool,

    leader_create_snapshot: bool,
    snapshot_entries: u64,
    snapshot_min_interval_ms: u64,
    last_snapshot_ms: AtomicCounter,
    entries_since_snapshot: AtomicCounter,
    preflush: PreflushTrigger,
}

impl JournalWriter {
    pub fn new(conf: &JournalConf, rt: Arc<Runtime>) -> FsResult<Self> {
        let node_id = conf.node_id()?;
        let metrics = Master::get_metrics()?;
        let (sender, receiver) = BlockingChannel::new(conf.writer_channel_size).split();

        let confirm = if conf.enable && conf.is_quorum() && conf.backend == JournalBackend::OpenRaft
        {
            Some(JournalConfirm::new())
        } else {
            None
        };

        // The commit watermark is enabled by the raft-rs journal system once it
        // has a SenderTask to publish commits. A testing writer keeps its
        // receiver in-process and has no SenderTask, so waits stay disabled
        // unless a test explicitly enables tracking.
        let commit_tracker = Arc::new(CommitTracker::new(false));

        let writer = Self {
            enable: conf.enable,
            node_id,
            sender,
            metrics,
            receiver: Mutex::new(Some(receiver)),
            confirm,
            commit_tracker,
            commit_timeout_ms: conf.writer_commit_timeout_ms,
            enqueue_lock: Mutex::new(()),
            snapshot_in_flight: AtomicBool::new(false),
            leader_create_snapshot: conf.leader_creates_snapshot(),
            snapshot_entries: conf.snapshot_entries,
            snapshot_min_interval_ms: conf.snapshot_min_interval.as_millis(),
            last_snapshot_ms: AtomicCounter::new(0),
            entries_since_snapshot: AtomicCounter::new(0),
            preflush: PreflushTrigger::new(conf, rt),
        };
        Ok(writer)
    }

    fn maybe_preflush(&self, entries: u64, fs_dir: &FsDir) {
        self.preflush.maybe_flush(entries, &fs_dir.store.store);
    }

    pub fn take_receiver(&self) -> Option<BlockingReceiver<JournalRecord>> {
        self.receiver
            .lock()
            .expect("journal receiver lock should not be poisoned")
            .take()
    }

    #[cfg(test)]
    pub(crate) fn clone_confirm(&self) -> Option<JournalConfirm> {
        self.confirm.clone()
    }

    #[cfg(test)]
    pub fn confirmation_enabled(&self) -> bool {
        self.confirm.is_some()
    }

    pub fn track_request<R>(&self, f: impl FnOnce() -> R) -> (R, Option<JournalTicket>) {
        if self.confirm.is_none() {
            return (f(), None);
        }
        let scope = JournalWaitScope::enter();
        let result = f();
        (result, scope.ticket())
    }

    pub async fn wait_confirmed(&self, ticket: JournalTicket) -> FsResult<()> {
        match &self.confirm {
            Some(confirm) => confirm.wait(ticket.op_id()).await,
            None => Ok(()),
        }
    }

    fn send_inner(&self, entry: JournalEntry, epoch: Option<u64>) -> FsResult<()> {
        debug!("send_entry {:?}", entry);
        let op_id = entry.op_id();
        let _ = op_id; // read only by fault-injection contexts
        crate::fault_point! {
            sync,
            name: "master.journal.before_enqueue",
            description: "After the handler mutated metadata, before the entry enters the journal queue",
            context: {"node" => self.node_id as i64, "op_id" => op_id as i64},
        }
        // Assignment and enqueue must be atomic: handler threads run
        // concurrently, and a record whose sequence was assigned earlier but
        // enqueued later would let a published watermark skip over it. The
        // lock is held only across the counter and the channel push (lock
        // order: fs_dir -> enqueue_lock; nobody takes fs_dir while holding it).
        let enqueue_guard = match self.enqueue_lock.lock() {
            Ok(guard) => guard,
            Err(poisoned) => poisoned.into_inner(),
        };
        let seq = self.commit_tracker.next_seq();
        if let Err(e) = self.sender.send(JournalRecord { entry, epoch, seq }) {
            // The record never reached the queue, so no commit can ever
            // confirm it: fail the sequence instead of stalling waiters.
            self.commit_tracker.publish_failed(seq);
            return Err(e.into());
        }
        drop(enqueue_guard);
        self.metrics.journal_queue_len.inc();
        crate::fault_point! {
            sync,
            name: "master.journal.after_enqueue",
            description: "After the entry entered the journal queue",
            context: {"node" => self.node_id as i64, "op_id" => op_id as i64},
        }
        Ok(())
    }

    /// Wait until every journal record enqueued so far is committed by the raft
    /// majority (#1814). Called by a mutating RPC handler after its entries
    /// are enqueued, so its success response implies the write is durable
    /// across failover. Instant when the wait is disabled, the journal is
    /// disabled (nothing is ever enqueued) or the commit is already confirmed.
    pub fn wait_pending_committed(&self) -> FsResult<()> {
        self.commit_tracker
            .wait_committed(self.commit_tracker.enqueued_seq(), self.commit_timeout_ms)
    }

    /// Enable commit-watermark tracking once a raft-rs `SenderTask` owns this
    /// writer's receiver and will publish commits.
    pub(crate) fn enable_commit_tracking(&self) {
        self.commit_tracker.enable();
    }

    /// Shared with the raft-rs `SenderTask` that publishes this writer's
    /// batch commit watermark.
    pub(crate) fn commit_tracker(&self) -> Arc<CommitTracker> {
        self.commit_tracker.clone()
    }

    /// Test-only override of the commit-watermark tracking that the testing
    /// writer disables, mirroring `MasterMonitor::set_role_for_test`.
    #[doc(hidden)]
    pub fn set_commit_tracking_for_test(&self, tracking: bool) {
        if tracking {
            self.commit_tracker.enable_for_test();
        }
    }

    /// Test-only access to the watermark, mirroring
    /// `MasterMonitor::set_role_for_test`.
    #[doc(hidden)]
    pub fn publish_committed_for_test(&self, seq: u64) {
        self.commit_tracker.publish_committed(seq)
    }

    /// `fs_dir` is passed by every mutating caller while it still holds the
    /// tree lock, so sampling the restore epoch here is atomic with the
    /// mutation it accompanies: a restore cannot slip in between the two.
    fn send(&self, fs_dir: &FsDir, entry: JournalEntry) -> FsResult<()> {
        if self.enable {
            let op_id = entry.op_id();
            self.send_inner(entry, Some(fs_dir.preapply_epoch()))?;
            JournalWaitScope::record_op(op_id);
            self.maybe_emit_snapshot(fs_dir)?;
        }
        Ok(())
    }

    fn maybe_emit_snapshot(&self, fs_dir: &FsDir) -> FsResult<()> {
        if !self.leader_create_snapshot {
            return Ok(());
        }
        if self.snapshot_entries == 0 {
            return Ok(());
        }

        let entries = self.entries_since_snapshot.add_and_get(1);
        if entries < self.snapshot_entries {
            self.maybe_preflush(entries, fs_dir);
            return Ok(());
        }

        let now = LocalTime::mills();
        let last = self.last_snapshot_ms.get();
        if last > 0 && now.saturating_sub(last) < self.snapshot_min_interval_ms {
            self.maybe_preflush(entries, fs_dir);
            return Ok(());
        }

        self.emit_snapshot(fs_dir, "periodic", entries)?;

        Ok(())
    }

    fn emit_snapshot(
        &self,
        fs_dir: &FsDir,
        source: &str,
        entries: u64,
    ) -> FsResult<LeaderSnapshotInfo> {
        let now = LocalTime::mills();
        let checkpoint_id = self.next_checkpoint_id(fs_dir);
        let spend = TimeSpent::new();

        crate::fault_point! {
            sync,
            name: "master.snapshot.before_checkpoint",
            description: "Before the leader copies the metadata store into a checkpoint",
            context: {"node" => self.node_id as i64, "checkpoint_id" => checkpoint_id as i64},
        }
        let dir = fs_dir.create_checkpoint(checkpoint_id).map_err(|e| {
            FsError::common(format!(
                "leaderSnapshot[{}]: create_checkpoint failed: {}",
                source, e
            ))
        })?;
        crate::fault_point! {
            sync,
            name: "master.snapshot.after_checkpoint",
            description: "After the leader copied the metadata store into a checkpoint",
            context: {"node" => self.node_id as i64, "checkpoint_id" => checkpoint_id as i64},
        }

        let cost_ms = spend.used_ms();

        info!(
            "create leader snapshot, source {}, dir {}, entries {}, cost {} ms",
            source, dir, entries, cost_ms
        );

        let snapshot_entry = JournalEntry::Snapshot(SnapshotEntry {
            op_id: fs_dir.next_op_id(),
            rpc_id: 0,
            node_id: self.node_id,
            dir: dir.clone(),
        });

        if let Err(send_error) = self.send_inner(snapshot_entry, Some(fs_dir.preapply_epoch())) {
            if let Err(cleanup_error) = FileUtils::delete_path(&dir, true) {
                warn!(
                    "failed to remove checkpoint {} after snapshot entry send failure: {}",
                    dir, cleanup_error
                );
            }
            return Err(send_error);
        }

        self.entries_since_snapshot.set(0);
        self.last_snapshot_ms.set(now);

        Ok(LeaderSnapshotInfo { dir, cost_ms })
    }

    fn next_checkpoint_id(&self, fs_dir: &FsDir) -> u64 {
        let mut id = LocalTime::mills();
        while FileUtils::exists(fs_dir.get_checkpoint_path(id)) {
            id += 1;
        }
        id
    }

    pub fn create_snapshot(&self, fs_dir: &FsDir, force: bool) -> FsResult<LeaderSnapshotInfo> {
        if !self.enable {
            return err_box!("leader snapshot requires journal.enable = true");
        }

        if !force && self.inside_snapshot_interval() {
            return err_box!(
                "the last leader snapshot was {} ms ago, snapshot_min_interval is {} ms; retry later or pass --force",
                self.last_snapshot_age_ms(),
                self.snapshot_min_interval_ms
            );
        }

        if !self.snapshot_in_flight.compare_and_set(false, true) {
            return err_box!("a leader snapshot is already in progress");
        }

        let info = self.emit_snapshot(fs_dir, "operator", self.entries_since_snapshot.get());
        self.snapshot_in_flight.set(false);
        info
    }

    fn inside_snapshot_interval(&self) -> bool {
        let last = self.last_snapshot_ms.get();
        last > 0 && self.last_snapshot_age_ms() < self.snapshot_min_interval_ms
    }

    fn last_snapshot_age_ms(&self) -> u64 {
        LocalTime::mills().saturating_sub(self.last_snapshot_ms.get())
    }

    pub fn log_mkdir(&self, fs_dir: &FsDir, inp: &InodePath) -> FsResult<()> {
        let entry = MkdirEntry {
            op_id: fs_dir.next_op_id(),
            rpc_id: 0,
            // Recursive mkdir may have only resolved an intermediate directory.
            // Journal that directory after attachment, including its parent ID.
            path: inp.get_valid_parent_path(),
            dir: inp.clone_last_dir()?,
        };
        self.send(fs_dir, JournalEntry::Mkdir(entry))
    }

    pub fn log_create_file(&self, fs_dir: &FsDir, inp: &InodePath) -> FsResult<()> {
        let entry = CreateFileEntry {
            op_id: fs_dir.next_op_id(),
            rpc_id: 0,
            path: inp.canonical_path().to_string(),
            file: inp.clone_last_file()?,
        };
        self.send(fs_dir, JournalEntry::CreateFile(entry))
    }

    pub fn log_reopen_file<P: AsRef<str>>(
        &self,
        fs_dir: &FsDir,
        path: P,
        file: &InodeFile,
    ) -> FsResult<()> {
        let entry = ReopenFileEntry {
            op_id: fs_dir.next_op_id(),
            rpc_id: 0,
            path: path.as_ref().to_string(),
            file: file.clone(),
        };
        self.send(fs_dir, JournalEntry::ReopenFile(entry))
    }

    pub fn log_add_block<P: AsRef<str>>(
        &self,
        fs_dir: &FsDir,
        path: P,
        file: &InodeFile,
        commit_block: Vec<CommitBlock>,
    ) -> FsResult<()> {
        let entry = AddBlockEntry {
            op_id: fs_dir.next_op_id(),
            rpc_id: 0,
            path: path.as_ref().to_string(),
            blocks: file.blocks.clone(),
            commit_block,
        };
        self.send(fs_dir, JournalEntry::AddBlock(entry))
    }

    pub fn log_complete_file<P: AsRef<str>>(
        &self,
        fs_dir: &FsDir,
        path: P,
        file: &InodeFile,
        commit_blocks: Vec<CommitBlock>,
    ) -> FsResult<()> {
        let entry = CompleteFileEntry {
            op_id: fs_dir.next_op_id(),
            rpc_id: 0,
            path: path.as_ref().to_string(),
            file: file.clone(),
            commit_blocks,
        };
        self.send(fs_dir, JournalEntry::CompleteFile(entry))
    }

    pub fn log_overwrite_file(&self, fs_dir: &FsDir, inp: &InodePath) -> FsResult<()> {
        let entry = OverWriteFileEntry {
            op_id: fs_dir.next_op_id(),
            rpc_id: 0,
            path: inp.canonical_path().to_string(),
            file: inp.clone_last_file()?,
        };
        self.send(fs_dir, JournalEntry::OverWriteFile(entry))
    }

    pub fn log_rename<P: AsRef<str>>(
        &self,
        fs_dir: &FsDir,
        src: P,
        dst: P,
        mtime: i64,
        flags: RenameFlags,
        exchange_pre_swap_ids: Option<(i64, i64)>,
    ) -> FsResult<()> {
        let (src_inode_id, dst_inode_id) = exchange_pre_swap_ids.unwrap_or((0, 0));
        let entry = RenameEntry {
            op_id: fs_dir.next_op_id(),
            rpc_id: 0,
            src: src.as_ref().to_string(),
            dst: dst.as_ref().to_string(),
            mtime,
            flags: flags.value(),
            src_inode_id,
            dst_inode_id,
        };
        self.send(fs_dir, JournalEntry::Rename(entry))
    }

    pub fn log_delete<P: AsRef<str>>(&self, fs_dir: &FsDir, path: P, mtime: i64) -> FsResult<()> {
        let entry = DeleteEntry {
            op_id: fs_dir.next_op_id(),
            rpc_id: 0,
            path: path.as_ref().to_string(),
            mtime,
        };
        self.send(fs_dir, JournalEntry::Delete(entry))
    }

    /// Journals one bounded purge batch of `entry`. The batch names the paths it
    /// removed, so replay applies exactly the same slice the leader applied.
    pub fn log_trash_purge<P: AsRef<str>>(
        &self,
        fs_dir: &FsDir,
        entry: P,
        mtime: i64,
        paths: Vec<String>,
    ) -> FsResult<()> {
        if paths.is_empty() {
            return Ok(());
        }

        let entry = TrashPurgeEntry {
            op_id: fs_dir.next_op_id(),
            rpc_id: 0,
            entry: entry.as_ref().to_string(),
            mtime,
            paths,
        };
        self.send(fs_dir, JournalEntry::TrashPurge(entry))
    }

    pub fn log_free<P: AsRef<str>>(
        &self,
        fs_dir: &FsDir,
        path: P,
        mtime: i64,
        recursive: bool,
    ) -> FsResult<()> {
        let entry = FreeEntry {
            op_id: fs_dir.next_op_id(),
            rpc_id: 0,
            path: path.as_ref().to_string(),
            mtime,
            recursive,
        };
        self.send(fs_dir, JournalEntry::Free(entry))
    }

    pub fn log_cache_invalidations(
        &self,
        fs_dir: &FsDir,
        inodes: Vec<crate::master::meta::inode::InodeView>,
    ) -> FsResult<()> {
        if inodes.is_empty() {
            return Ok(());
        }

        let entry = CacheInvalidationEntry {
            op_id: fs_dir.next_op_id(),
            rpc_id: 0,
            inodes,
        };
        self.send(fs_dir, JournalEntry::CacheInvalidation(entry))
    }

    pub fn log_mount(&self, fs_dir: &FsDir, info: MountInfo) -> FsResult<()> {
        let entry = MountEntry {
            op_id: fs_dir.next_op_id(),
            rpc_id: 0,
            info,
        };
        self.send(fs_dir, JournalEntry::Mount(entry))
    }

    pub fn log_bind_mount(&self, fs_dir: &FsDir, info: MountInfo) -> FsResult<()> {
        let entry = MountEntry {
            op_id: fs_dir.next_op_id(),
            rpc_id: 0,
            info,
        };
        self.send(fs_dir, JournalEntry::BindMount(entry))
    }

    pub fn log_unmount(&self, fs_dir: &FsDir, id: u32) -> FsResult<()> {
        let entry = UnMountEntry {
            op_id: fs_dir.next_op_id(),
            rpc_id: 0,
            id,
        };
        self.send(fs_dir, JournalEntry::UnMount(entry))
    }

    pub fn log_set_attr(&self, fs_dir: &FsDir, inp: &InodePath, opts: SetAttrOpts) -> FsResult<()> {
        let entry = SetAttrEntry {
            op_id: fs_dir.next_op_id(),
            rpc_id: 0,
            path: inp.canonical_path().to_string(),
            opts,
        };
        self.send(fs_dir, JournalEntry::SetAttr(entry))
    }

    pub fn log_symlink<P: AsRef<str>>(
        &self,
        fs_dir: &FsDir,
        link: P,
        new_inode: InodeFile,
        force: bool,
    ) -> FsResult<()> {
        let entry = SymlinkEntry {
            op_id: fs_dir.next_op_id(),
            rpc_id: 0,
            link: link.as_ref().to_string(),
            new_inode,
            force,
        };
        self.send(fs_dir, JournalEntry::Symlink(entry))
    }

    pub fn log_link<P: AsRef<str>>(
        &self,
        fs_dir: &FsDir,
        src_path: P,
        dst_path: P,
        mtime: i64,
    ) -> FsResult<()> {
        let entry = LinkEntry {
            op_id: fs_dir.next_op_id(),
            rpc_id: 0,
            mtime,
            src_path: src_path.as_ref().to_string(),
            dst_path: dst_path.as_ref().to_string(),
        };
        self.send(fs_dir, JournalEntry::Link(entry))
    }

    pub fn log_ufs_applied(&self, op_id: u64, term: u64, index: u64) -> FsResult<()> {
        if !self.enable {
            return Ok(());
        }

        let entry = UfsAppliedEntry {
            op_id,
            rpc_id: 0,
            term,
            index,
        };
        // The UFS watermark is advanced by the replayer, never by a handler
        // mutation, so it must always be replayed and carries no epoch.
        self.send_inner(JournalEntry::UfsApplied(entry), None)?;

        Ok(())
    }

    /// Journal the removal of one client's writer marker (#1880).
    pub fn log_release_writer(
        &self,
        fs_dir: &FsDir,
        ino: i64,
        client: impl Into<String>,
    ) -> FsResult<()> {
        let entry = ReleaseWriterEntry {
            op_id: fs_dir.next_op_id(),
            rpc_id: 0,
            ino,
            client: client.into(),
        };
        self.send(fs_dir, JournalEntry::ReleaseWriter(entry))
    }

    pub fn log_set_locks(&self, fs_dir: &FsDir, ino: i64, locks: Vec<FileLock>) -> FsResult<()> {
        let entry = SetLocksEntry {
            op_id: fs_dir.next_op_id(),
            rpc_id: 0,
            ino,
            locks,
        };
        self.send(fs_dir, JournalEntry::SetLocks(entry))
    }

    // for testing
    pub fn take_entries(&self) -> Vec<JournalEntry> {
        let mut entries = Vec::new();
        let receiver = self
            .receiver
            .lock()
            .expect("journal receiver lock should not be poisoned");
        let Some(receiver) = receiver.as_ref() else {
            return entries;
        };
        while let Ok(record) = receiver.try_recv() {
            entries.push(record.entry);
        }
        entries
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::master::meta::inode::ttl::TtlBucketList;
    use crate::master::quota::eviction::evictor::{Evictor, LRUEvictor};
    use crate::master::quota::eviction::EvictionConf;
    use curvine_config::{ClusterConf, RaftPeer};
    use curvine_runtime::common::DurationUnit;
    use std::fs;
    use std::path::{Path, PathBuf};
    use std::sync::{Arc, OnceLock};
    use std::time::Duration;

    fn test_conf(name: &str) -> ClusterConf {
        let mut conf = ClusterConf {
            testing: true,
            format_master: true,
            journal: JournalConf {
                enable: true,
                snapshot_entries: 1,
                writer_channel_size: 1,
                ..Default::default()
            },
            ..Default::default()
        };
        conf.change_test_meta_dir(name);
        conf
    }

    fn build_writer(conf: &ClusterConf) -> FsResult<JournalWriter> {
        Master::init_test_metrics();
        JournalWriter::new(&conf.journal, test_runtime())
    }

    fn test_runtime() -> Arc<Runtime> {
        static RT: OnceLock<Arc<Runtime>> = OnceLock::new();
        RT.get_or_init(|| Arc::new(Runtime::single())).clone()
    }

    fn build_fs_dir(conf: &ClusterConf, writer: Arc<JournalWriter>) -> FsResult<FsDir> {
        let ttl_bucket_list = Arc::new(TtlBucketList::new(
            conf.master.ttl_bucket_interval_ms() as i64
        )?);

        let eviction_conf = EvictionConf::from_conf(conf);
        let evictor: Arc<dyn Evictor> = Arc::new(LRUEvictor::new(eviction_conf));

        FsDir::new(conf, writer, ttl_bucket_list, evictor)
    }

    fn checkpoint_dirs(conf: &ClusterConf) -> Vec<PathBuf> {
        let db_conf = conf.db_conf();
        let checkpoint_dir = Path::new(&db_conf.checkpoint_dir);

        if !checkpoint_dir.exists() {
            return Vec::new();
        }

        fs::read_dir(checkpoint_dir)
            .expect("failed to read checkpoint directory")
            .filter_map(Result::ok)
            .map(|entry| entry.path())
            .collect()
    }

    #[test]
    fn mkdir_journal_records_attached_parent_for_each_created_directory() -> FsResult<()> {
        let mut conf = test_conf("mkdir_journal_parent");
        conf.journal.snapshot_entries = 0;
        conf.journal.writer_channel_size = 16;
        let writer = Arc::new(build_writer(&conf)?);
        let mut fs_dir = build_fs_dir(&conf, writer.clone())?;

        for (path, recursive, expected_paths) in [
            ("/cache", false, vec!["/cache"]),
            ("/cache/p", false, vec!["/cache/p"]),
            (
                "/cache/p/a/b/c",
                true,
                vec!["/cache/p/a", "/cache/p/a/b", "/cache/p/a/b/c"],
            ),
        ] {
            let inp = InodePath::resolve(fs_dir.root_ptr(), path, &fs_dir.store)?;
            fs_dir.mkdir(inp, curvine_model::MkdirOpts::with_create(recursive))?;
            let batch = JournalBatch {
                seq_id: 1,
                session_id: 0,
                batch: writer.take_entries(),
            };
            let decoded = JournalBatch::decode(&batch.encode()?)?;
            assert_eq!(decoded.batch.len(), expected_paths.len());
            for (entry, expected_path) in decoded.batch.iter().zip(expected_paths) {
                let JournalEntry::Mkdir(entry) = entry else {
                    panic!("expected mkdir, got {entry:?}");
                };
                assert_eq!(entry.path, expected_path);
                let inp = InodePath::resolve(fs_dir.root_ptr(), expected_path, &fs_dir.store)?;
                let child = inp.get_last_inode().unwrap();
                let parent = inp.get_inode(-2).unwrap();
                assert_eq!(entry.dir.id, child.id());
                assert_eq!(entry.dir.parent_id, parent.id(), "{expected_path}");
                assert_eq!(entry.dir.parent_id, child.as_dir_ref()?.parent_id);
            }
        }
        Ok(())
    }

    #[test]
    fn removes_checkpoint_when_snapshot_enqueue_fails() -> FsResult<()> {
        let conf = test_conf("snapshot_enqueue_failure");
        let writer = build_writer(&conf)?;

        // Dropping the only receiver makes the channel sender fail before
        // handoff.
        let receiver = writer
            .take_receiver()
            .expect("a live writer should keep its receiver");
        drop(receiver);

        let writer = Arc::new(writer);
        let fs_dir = build_fs_dir(&conf, writer.clone())?;

        let result = writer.maybe_emit_snapshot(&fs_dir);
        assert!(result.is_err(), "snapshot enqueue should fail");

        let checkpoints = checkpoint_dirs(&conf);
        assert!(
            checkpoints.is_empty(),
            "checkpoint should be removed after enqueue failure: {:?}",
            checkpoints
        );
        assert_eq!(
            writer.last_snapshot_ms.get(),
            0,
            "failed snapshot must not start the interval"
        );
        assert_eq!(
            writer.entries_since_snapshot.get(),
            1,
            "failed snapshot must not consume the entry count"
        );

        Ok(())
    }

    #[test]
    fn keeps_checkpoint_when_snapshot_enqueue_succeeds() -> FsResult<()> {
        let conf = test_conf("snapshot_enqueue_success");
        let writer = build_writer(&conf)?;
        let receiver = writer
            .take_receiver()
            .expect("a live writer should keep its receiver");
        let writer = Arc::new(writer);
        let fs_dir = build_fs_dir(&conf, writer.clone())?;

        writer.maybe_emit_snapshot(&fs_dir)?;

        let record = receiver
            .recv_timeout(Duration::from_secs(1))
            .expect("snapshot entry should be enqueued");

        assert_eq!(
            record.epoch,
            Some(fs_dir.preapply_epoch()),
            "a snapshot entry must carry the restore epoch it captures"
        );
        match record.entry {
            JournalEntry::Snapshot(entry) => {
                assert!(
                    Path::new(&entry.dir).exists(),
                    "checkpoint should remain after successful handoff: {}",
                    entry.dir
                );
            }
            other => panic!("expected snapshot entry, got {:?}", other),
        }

        Ok(())
    }

    #[test]
    fn retries_snapshot_after_failure_without_waiting_for_entries() -> FsResult<()> {
        let mut conf = test_conf("snapshot_failure_retry");
        conf.journal.snapshot_entries = 2;
        let writer = build_writer(&conf)?;

        let receiver = writer
            .take_receiver()
            .expect("a live writer should keep its receiver");
        drop(receiver);

        let writer = Arc::new(writer);
        let fs_dir = build_fs_dir(&conf, writer.clone())?;

        // The first check only reaches one of the two required entries.
        writer.maybe_emit_snapshot(&fs_dir)?;
        assert_eq!(writer.entries_since_snapshot.get(), 1);

        // The second check creates a checkpoint, but handing the entry off
        // fails; the consumed entry count must be restored.
        assert!(writer.maybe_emit_snapshot(&fs_dir).is_err());
        assert_eq!(
            writer.entries_since_snapshot.get(),
            2,
            "failed snapshot must restore the consumed entry count"
        );

        // With the count restored, the next check retries immediately instead
        // of waiting for another full snapshot_entries batch.
        assert!(
            writer.maybe_emit_snapshot(&fs_dir).is_err(),
            "a restored entry count must allow an immediate retry"
        );

        Ok(())
    }

    fn raft_group(conf: &ClusterConf, nodes: u64) -> Vec<RaftPeer> {
        (1..=nodes)
            .map(|id| {
                let hostname = if id == 1 {
                    conf.journal.hostname.clone()
                } else {
                    format!("10.0.0.{id}")
                };
                RaftPeer::new(id, hostname, conf.journal.rpc_port)
            })
            .collect()
    }

    #[test]
    fn skips_checkpoint_when_raft_group_has_multiple_nodes() -> FsResult<()> {
        let mut conf = test_conf("snapshot_multi_node");
        conf.journal.journal_addrs = raft_group(&conf, 3);
        // Default is None, so a multi-node raft group must fall back to
        // single-node-only creation and skip the leader checkpoint.
        let writer = Arc::new(build_writer(&conf)?);
        let fs_dir = build_fs_dir(&conf, writer.clone())?;

        writer.maybe_emit_snapshot(&fs_dir)?;

        assert!(
            checkpoint_dirs(&conf).is_empty(),
            "leader checkpoint is disabled when the raft group has more than one node"
        );
        Ok(())
    }

    #[test]
    fn creates_checkpoint_when_leader_override_is_enabled() -> FsResult<()> {
        let mut conf = test_conf("snapshot_leader_override");
        conf.journal.journal_addrs = raft_group(&conf, 3);
        conf.journal.leader_create_snapshot = Some(true);
        let writer = Arc::new(build_writer(&conf)?);
        let fs_dir = build_fs_dir(&conf, writer.clone())?;

        writer.maybe_emit_snapshot(&fs_dir)?;

        assert_eq!(checkpoint_dirs(&conf).len(), 1);
        Ok(())
    }

    #[test]
    fn skips_checkpoint_when_leader_override_is_disabled() -> FsResult<()> {
        let mut conf = test_conf("snapshot_leader_disabled");
        conf.journal.leader_create_snapshot = Some(false);
        let writer = Arc::new(build_writer(&conf)?);
        let fs_dir = build_fs_dir(&conf, writer.clone())?;

        writer.maybe_emit_snapshot(&fs_dir)?;

        assert!(checkpoint_dirs(&conf).is_empty());
        Ok(())
    }

    #[test]
    fn creates_at_most_one_checkpoint_per_interval() -> FsResult<()> {
        let mut conf = test_conf("snapshot_min_interval");
        conf.journal.writer_channel_size = 8;
        conf.journal.snapshot_min_interval = DurationUnit::new(10 * DurationUnit::MINUTE);
        let writer = Arc::new(build_writer(&conf)?);
        let fs_dir = build_fs_dir(&conf, writer.clone())?;

        writer.maybe_emit_snapshot(&fs_dir)?;
        assert_eq!(checkpoint_dirs(&conf).len(), 1);

        writer.maybe_emit_snapshot(&fs_dir)?;
        assert_eq!(
            checkpoint_dirs(&conf).len(),
            1,
            "a second checkpoint inside the interval must be skipped"
        );

        writer
            .last_snapshot_ms
            .set(LocalTime::mills().saturating_sub(writer.snapshot_min_interval_ms + 1));
        std::thread::sleep(Duration::from_millis(2));
        writer.maybe_emit_snapshot(&fs_dir)?;
        assert_eq!(checkpoint_dirs(&conf).len(), 2);

        Ok(())
    }

    #[test]
    fn create_snapshot_creates_checkpoint_and_enqueues_snapshot_entry() -> FsResult<()> {
        let conf = test_conf("snapshot_operator_create");
        let writer = Arc::new(build_writer(&conf)?);
        let fs_dir = build_fs_dir(&conf, writer.clone())?;

        let info = writer.create_snapshot(&fs_dir, false)?;

        assert!(Path::new(&info.dir).exists(), "checkpoint should be kept");
        let entries = writer.take_entries();
        assert_eq!(
            entries.len(),
            1,
            "only the snapshot entry should be enqueued"
        );

        match &entries[0] {
            JournalEntry::Snapshot(entry) => {
                assert_eq!(entry.dir, info.dir);
                assert_eq!(entry.node_id, conf.journal.node_id()?);
            }
            other => panic!("expected snapshot entry, got {:?}", other),
        }

        assert_eq!(writer.entries_since_snapshot.get(), 0);
        assert!(writer.last_snapshot_ms.get() > 0);
        Ok(())
    }

    #[test]
    fn create_snapshot_rejects_concurrent_requests() -> FsResult<()> {
        let conf = test_conf("snapshot_operator_busy");
        let writer = Arc::new(build_writer(&conf)?);
        let fs_dir = build_fs_dir(&conf, writer.clone())?;

        writer.snapshot_in_flight.set(true);

        let err = writer
            .create_snapshot(&fs_dir, false)
            .expect_err("a concurrent snapshot must be rejected");
        assert!(err.to_string().contains("already in progress"));
        Ok(())
    }

    #[test]
    fn create_snapshot_respects_the_min_interval_unless_forced() -> FsResult<()> {
        let mut conf = test_conf("snapshot_operator_min_interval");
        conf.journal.writer_channel_size = 8;
        conf.journal.snapshot_min_interval = DurationUnit::new(10 * DurationUnit::MINUTE);
        let writer = Arc::new(build_writer(&conf)?);
        let fs_dir = build_fs_dir(&conf, writer.clone())?;

        writer.create_snapshot(&fs_dir, false)?;

        let err = writer
            .create_snapshot(&fs_dir, false)
            .expect_err("a second call inside the interval must be rejected");
        assert!(
            err.to_string().contains("snapshot_min_interval"),
            "unexpected error: {}",
            err
        );
        assert_eq!(checkpoint_dirs(&conf).len(), 1);

        writer.create_snapshot(&fs_dir, true)?;
        assert_eq!(checkpoint_dirs(&conf).len(), 2);
        Ok(())
    }

    #[test]
    fn create_snapshot_never_reuses_a_checkpoint_id() -> FsResult<()> {
        let mut conf = test_conf("snapshot_operator_unique_id");
        conf.journal.writer_channel_size = 8;
        let writer = Arc::new(build_writer(&conf)?);
        let fs_dir = build_fs_dir(&conf, writer.clone())?;

        let first = writer.create_snapshot(&fs_dir, true)?;
        let second = writer.create_snapshot(&fs_dir, true)?;

        assert_ne!(first.dir, second.dir);
        assert!(
            Path::new(&first.dir).exists(),
            "a second snapshot must not delete the registered checkpoint"
        );
        Ok(())
    }

    #[test]
    fn create_snapshot_requires_journal() -> FsResult<()> {
        let mut conf = test_conf("snapshot_operator_no_journal");
        conf.journal.enable = false;
        let writer = Arc::new(build_writer(&conf)?);
        let fs_dir = build_fs_dir(&conf, writer.clone())?;

        let err = writer
            .create_snapshot(&fs_dir, false)
            .expect_err("journal disabled must reject operator snapshots");
        assert!(err.to_string().contains("journal.enable"));
        Ok(())
    }

    #[test]
    fn next_checkpoint_id_steps_over_existing_directories() -> FsResult<()> {
        let conf = test_conf("snapshot_operator_existing_id");
        let writer = Arc::new(build_writer(&conf)?);
        let fs_dir = build_fs_dir(&conf, writer.clone())?;

        let first = writer.next_checkpoint_id(&fs_dir);
        fs::create_dir_all(fs_dir.get_checkpoint_path(first))?;

        let second = writer.next_checkpoint_id(&fs_dir);

        assert!(second > first, "an existing checkpoint id must be skipped");
        assert!(
            !Path::new(&fs_dir.get_checkpoint_path(second)).exists(),
            "the picked id must be free on disk"
        );
        Ok(())
    }

    #[test]
    fn create_snapshot_keeps_the_throttle_clock_in_real_time() -> FsResult<()> {
        let conf = test_conf("snapshot_operator_throttle_clock");
        let writer = Arc::new(build_writer(&conf)?);
        let fs_dir = build_fs_dir(&conf, writer.clone())?;

        let before = LocalTime::mills();
        writer.create_snapshot(&fs_dir, false)?;

        assert!(writer.last_snapshot_ms.get() >= before);
        assert!(
            writer.last_snapshot_ms.get() <= LocalTime::mills(),
            "a snapshot must never push the throttle clock into the future"
        );
        Ok(())
    }

    fn confirmation_conf(name: &str) -> ClusterConf {
        let mut conf = test_conf(name);
        conf.journal.backend = JournalBackend::OpenRaft;
        conf.journal.snapshot_entries = 0;
        conf.journal.writer_channel_size = 16;
        conf
    }

    #[test]
    fn confirmation_writer_tracks_the_highest_op_id_recorded_in_the_scope() -> FsResult<()> {
        let conf = confirmation_conf("confirm_tracks_highest_op");
        let writer = Arc::new(build_writer(&conf)?);
        assert!(writer.confirmation_enabled());
        let receiver = writer
            .take_receiver()
            .expect("a live writer should keep its receiver");
        let mut fs_dir = build_fs_dir(&conf, writer.clone())?;

        let (result, ticket) = writer.track_request(|| -> FsResult<()> {
            for path in ["/confirm-a", "/confirm-b"] {
                let inp = InodePath::resolve(fs_dir.root_ptr(), path, &fs_dir.store)?;
                fs_dir.mkdir(inp, curvine_model::MkdirOpts::with_create(false))?;
            }
            Ok(())
        });
        result?;
        let ticket = ticket.expect("recorded journal ops must produce a ticket");
        let max_op = [
            receiver.recv_timeout(Duration::from_secs(1)).unwrap(),
            receiver.recv_timeout(Duration::from_secs(1)).unwrap(),
        ]
        .iter()
        .map(|record| record.entry.op_id())
        .max()
        .unwrap();
        assert_eq!(ticket.op_id(), max_op);
        Ok(())
    }

    #[tokio::test]
    async fn wait_confirmed_waits_for_the_watermark_and_fails_after_close() -> FsResult<()> {
        let conf = confirmation_conf("confirm_wait_and_close");
        let writer = build_writer(&conf)?;
        let confirm = writer
            .clone_confirm()
            .expect("confirmation must be enabled for openraft quorum writes");

        let waiter = writer.wait_confirmed(JournalTicket::new(7));
        tokio::pin!(waiter);
        assert!(tokio::time::timeout(Duration::from_millis(50), &mut waiter)
            .await
            .is_err());

        confirm.confirm(7);
        tokio::time::timeout(Duration::from_secs(1), waiter)
            .await
            .unwrap()
            .unwrap();

        confirm.close();
        let err = writer
            .wait_confirmed(JournalTicket::new(8))
            .await
            .unwrap_err();
        assert!(
            err.to_string()
                .contains("journal closed before write was confirmed"),
            "unexpected error: {err}"
        );
        Ok(())
    }

    #[test]
    fn confirmation_disabled_skips_wait_scope_tracking() -> FsResult<()> {
        let conf = test_conf("confirm_disabled");
        let writer = build_writer(&conf)?;
        assert!(!writer.confirmation_enabled());

        let mut ran = false;
        let (value, ticket) = writer.track_request(|| {
            ran = true;
            42
        });
        assert!(ran);
        assert_eq!(value, 42);
        assert_eq!(ticket, None);
        Ok(())
    }

    #[test]
    fn confirmation_writer_returns_no_ticket_when_enqueue_fails() -> FsResult<()> {
        let conf = confirmation_conf("confirm_enqueue_failure");
        let writer = Arc::new(build_writer(&conf)?);
        let receiver = writer
            .take_receiver()
            .expect("a live writer should keep its receiver");
        drop(receiver);
        let mut fs_dir = build_fs_dir(&conf, writer.clone())?;

        let (result, ticket) = writer.track_request(|| -> FsResult<()> {
            let inp = InodePath::resolve(fs_dir.root_ptr(), "/confirm-fail", &fs_dir.store)?;
            fs_dir.mkdir(inp, curvine_model::MkdirOpts::with_create(false))?;
            Ok(())
        });
        assert!(result.is_err(), "enqueue to a dropped receiver must fail");
        assert_eq!(ticket, None);
        Ok(())
    }
}
