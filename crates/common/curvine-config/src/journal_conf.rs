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

use crate::{deserialize_journal_rocksdb, ClusterConf, DBConf, RaftPeer};
use curvine_core_error::{err_box, CommonResult};
use curvine_net::net::{InetAddr, NetUtils};
use curvine_rpc::client::ClientConf;
use curvine_rpc::ServerConf;
use curvine_runtime::common::{ByteUnit, DurationUnit, Utils};
use curvine_runtime::runtime::Runtime;
use serde::{Deserialize, Serialize};
use std::sync::Arc;
use std::vec;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
pub enum JournalBackend {
    #[default]
    #[serde(rename = "raft-rs", alias = "raft_rs")]
    RaftRs,
    #[serde(rename = "openraft", alias = "open_raft")]
    OpenRaft,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
pub enum WriteAcks {
    #[serde(rename = "leader")]
    Leader,
    #[default]
    #[serde(rename = "quorum")]
    Quorum,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct JournalConf {
    pub grpc: curvine_rpc::grpc::GrpcConfig,
    // If you enable raft log synchronization, logs will not be synchronized,
    // which is equivalent to a stand-alone system.
    pub enable: bool,

    // Consensus stack owning the journal. Both stacks replicate the same
    // journal entries, but their wire and log formats differ, so every member
    // of a group must use the same backend. raft-rs (the default) stores its
    // data under `journal_dir`; openraft uses the sibling
    // `<journal_dir>_openraft`. There is no automatic migration between the two
    // formats; openraft stays rejected at journal startup until its backend is
    // wired.
    pub backend: JournalBackend,

    pub group_name: String,
    pub hostname: String,
    pub rpc_port: u16,
    /// Dedicated ORPC listener for snapshot files. Raft control uses rpc_port.
    pub snapshot_rpc_port: u16,

    pub io_threads: usize,
    pub worker_threads: usize,
    pub message_size: usize,

    // Master candidate node
    pub journal_addrs: Vec<RaftPeer>,

    // raft log storage configuration
    pub journal_dir: String,

    // The buffer queue size when journal is written, default is 200_000
    // The queue size is high in concurrency, which has a great impact on metadata performance. It can be set to 0 and use an unbounded queue.
    pub writer_channel_size: usize,
    pub writer_flush_batch_size: u64,
    pub writer_flush_batch_ms: u64,

    // Byte ceiling for one Propose frame. The op-count limit
    // (`writer_flush_batch_size`) does not bound bytes: a single `AddBlock`
    // carries the file's whole `blocks` vector, so 1000 ops of a big file can
    // encode to 200+ MB and blow past the 64 MiB frame limit on the receiving
    // end. When the accumulated encoded size reaches this ceiling the sender
    // flushes early. 0 disables the byte budget on raft-rs; the openraft
    // sender will require a non-zero ceiling once its backend is wired.
    pub writer_flush_batch_bytes: u64,

    // Fold consecutive same-inode `AddBlock` ops into one journal record in
    // the sender. Pure sender-side, no format or replay change; `false` turns
    // it off for A/B comparison or rollback without a rebuild.
    pub coalesce_add_block: bool,

    // Time trigger for creating a snapshot, used only by the raft-rs stack (a
    // follower checks it while replaying committed entries). The openraft
    // stack has no wall-clock trigger: followers follow applied ops by op-id
    // and report the resulting snapshot to the leader. Entry count can also
    // request one when leader snapshots are enabled, but `snapshot_min_interval`
    // still allows only one snapshot inside that window. The timer never fires
    // while `snapshot_entries` is zero.
    pub snapshot_interval: String,

    // Minimum gap between snapshots on the leader and on followers.
    // At most one snapshot is created during this interval; on the leader a
    // failed attempt also opens the window, so retries wait for the next
    // cycle. Zero disables the limit.
    pub snapshot_min_interval: DurationUnit,

    /// Whether the leader creates periodic metadata snapshots.
    ///
    /// The default is `None`, which is also what an omitted TOML key falls
    /// back to: on openraft the leader creates them for every group size; on
    /// raft-rs only a single-node group does, while a multi-node group does
    /// not. Set `true` or `false` to override that.
    /// An openraft leader publishes its snapshot as a replicated SnapshotEntry
    /// barrier rather than a local checkpoint; otherwise it registers a newer
    /// snapshot reported by a follower and truncates its raft log from that
    /// metadata.
    ///
    /// This switch only gates the periodic trigger. `curvine snapshot create`
    /// still checkpoints the active master and enqueues a snapshot entry, so an
    /// operator can compact the leader raft log while the periodic path stays
    /// off. A running master logs an error every few minutes while it is
    /// disabled.
    ///
    /// A checkpoint flushes RocksDB and copies the metadata store while the
    /// metadata read lock is held, so metadata writes stall for its duration.
    /// That write stall is the cost this switch opts out of, and the operator
    /// path pays it on every call.
    pub leader_create_snapshot: Option<bool>,

    // How many entries are created after creating snapshots. On both stacks
    // the leader's JournalWriter emits a snapshot entry after this many
    // entries when leader snapshots are enabled. On openraft a follower builds
    // a local snapshot once applied ops (op-id delta) exceed this many since
    // its last snapshot or attempt, subject to `snapshot_min_interval`, and
    // reports it to the leader. Zero disables snapshot creation: no entry
    // counting, no automatic snapshots on either stack, and the
    // `snapshot_interval` timer stays idle.
    pub snapshot_entries: u64,

    // Percentage of `snapshot_entries` that triggers one asynchronous metadata
    // flush ahead of the leader snapshot. Zero disables pre-flushing;
    // `snapshot_entries <= 1` cannot pre-flush ahead. Below 100 the threshold
    // is clamped below `snapshot_entries`. At 100 the normal due path
    // checkpoints directly (flushing memtables itself); pre-flush only runs
    // there while snapshot emission is throttled by `snapshot_min_interval`.
    pub preflush_threshold: u64,

    pub snapshot_read_chunk_size: usize,

    // How many snapshot files are transferred at the same time when this node
    // downloads a snapshot from its owner. Each file uses its own connection,
    // so the value also bounds the number of download connections. 1 keeps the
    // transfer serial; raising it speeds up large snapshots at the cost of more
    // concurrent reads on the owner.
    pub snapshot_download_parallel: usize,

    // Network configuration between raft node communications.
    // Set the client service connection timeout and retry policy.
    pub conn_retry_max_duration_ms: u64,
    pub conn_retry_min_sleep_ms: u64,
    pub conn_retry_max_sleep_ms: u64,

    // Set the read and write data timeout and retry policies.
    pub rpc_close_idle: bool,

    pub rpc_retry_max_duration_ms: u64,
    pub rpc_retry_min_sleep_ms: u64,
    pub rpc_retry_max_sleep_ms: u64,

    // The connection timeout time is 30s by default.
    // socket data read and write timeout time, default is 60s.
    // It is the timeout time of a connection or request, which has a certain relationship with the time of retrying the policy.
    pub conn_timeout_ms: u64,
    pub io_timeout_ms: u64,

    // How many connections can be used when connecting to share.
    pub conn_size: usize,

    // raft related configuration
    pub raft_tick_interval_ms: u64,
    pub raft_election_tick: usize,
    pub raft_heartbeat_tick: usize,
    pub raft_min_election_ticks: usize,
    pub raft_max_election_ticks: usize,
    pub raft_check_quorum: bool,
    pub raft_max_size_per_msg: u64,
    pub raft_max_inflight_msgs: usize,
    pub raft_max_committed_size_per_ready: u64,
    pub raft_batch_size: usize,

    // Lets raft fold several append messages to one follower into a single
    // message. The fold ignores `raft_max_size_per_msg`: a lagging follower can
    // receive up to `raft_max_inflight_msgs` messages' worth of entries in one
    // frame, past the 64 MiB RPC frame limit, and the send then fails on every
    // retry. Off keeps every append within `raft_max_size_per_msg`.
    pub raft_batch_append: bool,

    // Raft requests to retry the cache configuration to prevent duplicate requests.
    pub raft_retry_cache_size: u64,
    pub raft_retry_cache_ttl: String,

    // openraft (curvine-openraft) configuration. The openraft stack reads
    // these `openraft_*` fields plus the shared storage and snapshot settings
    // (`<journal_dir>_openraft`, `rocksdb`, `snapshot_read_chunk_size`,
    // `snapshot_download_parallel`, `snapshot_entries`, `snapshot_min_interval`);
    // the raft-rs stack never reads the `openraft_*` fields, so each deployment
    // tunes one stack only.
    //
    // Defaults use 10-30s election timeouts and a 3s heartbeat; the remaining
    // defaults follow openraft's guidance where raft-rs has no counterpart.
    // openraft's `snapshot_max_chunk_size` is not exposed: transfers use
    // `full_snapshot` and chunking is driven by `snapshot_read_chunk_size`.

    // Randomized election timeout range. The openraft stack will require the
    // minimum to stay strictly above the heartbeat interval.
    //
    // The maximum is also the leader lease: a leader serves linearizable reads
    // while a quorum is within this window, and a local follower lease read
    // would be up to the same window stale. Follower reads must therefore go
    // through ReadIndex instead of trusting the lease.
    pub openraft_election_timeout_min_ms: u64,
    pub openraft_election_timeout_max_ms: u64,

    // Leader heartbeat interval, about one third of the minimum election
    // timeout. It is also the hard deadline of one replication RPC (openraft
    // will enforce 3/4 of it), so one append payload must transfer and fsync
    // well within 3/4 of this interval.
    pub openraft_heartbeat_interval_ms: u64,

    // Run a Pre-Vote round before a real election. Matches the raft-rs
    // `pre_vote = true`.
    pub openraft_enable_pre_vote: bool,

    // Whether a restarted former leader campaigns immediately in a higher term.
    // That campaign ignores `enable_elect`, so this must stay false while
    // `recover_from_peers` quarantine is holding the member back.
    pub openraft_enable_leader_restore: bool,

    // Maximum log entries per replication payload. openraft has no byte cap on
    // an append, so the payload is this count times the entry size; the
    // application must keep one journal record small (the sender-side
    // `openraft_writer_flush_batch_bytes` flush) for 8 records to stay near
    // the 64 MiB RPC frame and inside the replication RPC deadline.
    pub openraft_max_payload_entries: u64,

    // Serialized byte ceiling for one journal batch, which is one raft log
    // entry on the openraft stack. openraft caps an append by entry count and
    // not by bytes, so one replication frame is this ceiling times
    // `openraft_max_payload_entries`. 128 KiB holds roughly 1000 metadata ops:
    // small enough that a frame stays far below the 64 MiB RPC limit and
    // inside the replication RPC deadline, large enough that the leader still
    // amortizes one WAL fsync over many ops. The openraft stack will require a
    // non-zero value once its backend is wired.
    pub openraft_writer_flush_batch_bytes: u64,

    // Maximum log entries that merging may put into one storage write. It is
    // counted in entries, not bytes: one large record makes the merged write
    // large, so this stays below openraft's default instead of copying it.
    pub openraft_max_append_entries: u64,

    // Openraft log entries kept below the latest snapshot. Counted in entries,
    // not journal ops: one entry is one journal batch (up to
    // `openraft_writer_flush_batch_bytes`, roughly 1000 ops), so the default of
    // 1000 entries spans about one `snapshot_entries` interval. A follower
    // lagging beyond this window gets a snapshot transfer instead of log
    // replication.
    pub openraft_max_in_snapshot_log_to_keep: u64,

    // Minimal number of applied logs to purge in one batch.
    pub openraft_purge_batch_size: u64,

    // Timeout for sending and installing one full snapshot, end to end.
    // openraft's 200ms default covers a lab, not a metadata checkpoint copy.
    pub openraft_install_snapshot_timeout_ms: u64,

    // Replication retry backoff policy, in openraft's backoff syntax. It only
    // governs replication restarts; RPC client retries stay on `rpc_retry_*`.
    pub openraft_backoff: String,

    // Suppress a leader's periodic heartbeat to a follower that already
    // acknowledged replication within this interval. 0 disables suppression.
    // When non-zero, the openraft stack will require
    // `openraft_heartbeat_interval_ms + openraft_heartbeat_min_interval_ms` to
    // stay strictly below `openraft_election_timeout_min_ms`, or suppression
    // could delay a heartbeat past the follower's election deadline.
    pub openraft_heartbeat_min_interval_ms: u64,

    // Quorum-loss quiet period, alternating with an equal send phase. While
    // quiet the leader holds back heartbeats, log replication and snapshots,
    // so a partitioned leader stops retrying to an unreachable minority. 0
    // disables it. When non-zero the openraft stack will require at least
    // `2 * openraft_election_timeout_max_ms`: the leader lease plus one more
    // maximum election timeout.
    pub openraft_quorum_loss_probe_interval_ms: u64,

    // Capacity of the API channel that client writes, votes and trigger
    // requests enter. A full channel blocks submitters instead of growing
    // memory.
    pub openraft_api_channel_size: u64,

    // Capacity of the channel that publishes metrics and state changes to
    // watchers.
    pub openraft_notification_channel_size: u64,

    // Capacity of the channel that hands apply batches to the state machine
    // worker. A full channel backpressures RaftCore instead of growing memory.
    pub openraft_state_machine_channel_size: u64,

    // Let the state machine worker buffer without bound when it falls behind.
    // Off keeps metadata memory bounded by
    // `openraft_state_machine_channel_size` batches (the raft-rs stack sized
    // this with `writer_channel_size`, where 0 meant unbounded).
    pub openraft_enable_unbounded_state_machine_buffer: bool,

    // Allow the leader to reset replication progress when a follower's log is
    // found reverted. Off in production: the reset adds no quorum-safety
    // check.
    pub openraft_allow_log_reversion: bool,

    // Journal write acknowledgement mode on openraft. `leader` returns
    // once the leader applies and enqueues the write; `quorum` (the default)
    // waits for quorum confirmation before replying.
    pub write_acks: WriteAcks,

    // The number of checkpoints retained by the journal stack. For raft-rs it
    // also derives its compaction window: retain_checkpoint_num *
    // snapshot_entries log entries stay replayable from the retained
    // checkpoints (an extra recovery path that avoids snapshot transfers).
    // Openraft uses it to delete expired snapshot directories after saving a
    // new snapshot; its log window is `openraft_max_in_snapshot_log_to_keep`.
    // 0 is rejected by validation; raising this value also grows the retained
    // raft log, so size the journal disk accordingly.
    pub retain_checkpoint_num: usize,

    /// How strictly journal replay treats batches it cannot apply.
    ///
    /// Default `false`: a batch that cannot be deserialized, or an op that
    /// fails to replay, is fatal (after retries on the leader) instead of
    /// being skipped, so the master never silently diverges from the rest of
    /// the raft group.
    ///
    /// `true`: such failures are logged and skipped, and the apply
    /// high-water mark advances past the failed batch so replay continues.
    /// This also drops whole batches that cannot be decoded at all, typically
    /// written by a newer-schema leader during a rolling upgrade. Skipping is
    /// permanent: the dropped ops are never replayed again and this master may
    /// diverge from its peers.
    ///
    /// For recovery, preserve the checkpoint and journal first. Validate a
    /// consistent checkpoint and retained committed log on an isolated copy,
    /// comparing Raft indexes and terms (journal op IDs are not Raft indexes).
    /// Enabling `journal.ignore_reply_error` does not repair missing namespace
    /// history and must not substitute for validating the recovery input.
    pub ignore_reply_error: bool,
    pub max_retry_num: u64,
    pub skip_failed_ufs_replay_after_retry: bool,
    pub scan_batch_size: u64,
    pub retry_interval_secs: u64,

    /// How many independent UFS replay entries may be applied concurrently.
    /// 1 keeps the historical one-entry-per-cycle behaviour; entries that
    /// rename or delete (and entries sharing a UFS key) always run alone,
    /// because they order the object writes behind them. `0` is replayed as
    /// `1`.
    ///
    /// Rejected at load above [`JournalConf::MAX_UFS_REPLAY_WINDOW`]: every
    /// entry of the window is one raft-log point read whose decoded batch is
    /// held until the window finishes, and an entry that owes an export holds
    /// a transfer submission until that export completes. A window past the
    /// transfer engine's running-transfer budget cannot run more of them, it
    /// only multiplies the log reads and the batches one cycle holds.
    #[serde(default = "default_ufs_replay_window")]
    pub ufs_replay_window: usize,

    // Max timeout for copying data to UFS, expressed as a duration string (e.g. "20m").
    // Default: 20 minutes.
    pub ufs_copy_timeout: String,

    /// Partial-table semantics (#1966): keys present in the TOML table
    /// override `JournalConf::rocksdb_default()`; keys left out keep the
    /// component default (not `DBConf::default()`). The field-level
    /// `default` still covers the fully-absent-table case.
    #[serde(
        default = "JournalConf::rocksdb_default",
        deserialize_with = "deserialize_journal_rocksdb"
    )]
    pub rocksdb: DBConf,

    /// Raft ID of one lost HA member to explicitly rebuild from healthy peers.
    ///
    /// When configured, only the matching member activates recovery quarantine,
    /// disabling elections, campaigning, and voting until durable Raft logs,
    /// HardState, and application state have caught up with the leader.
    ///
    /// # Automatic Quarantine Trigger
    /// For completely wiped members (empty local log, `last_index == 0`) or members
    /// whose local log tail lags behind the leader's commit (`past_tail`), explicit
    /// configuration is often unnecessary. When such a member rejoins with a new
    /// session, receiving a leader heartbeat carrying an obsolete receiver session
    /// automatically triggers recovery quarantine—even if the heartbeat's commit index
    /// is 0 (provided the handshake request contains the `leader_commit` field). This
    /// requires a healthy cluster with at least three voters and a leader supporting
    /// the recovery handshake.
    ///
    /// # Recovery Marker Lifecycle
    /// - **Detection & Activation**: When recovery quarantine is activated (either
    ///   automatically or via `recover_from_peers`), a durable marker file
    ///   (`member-recovery-in-progress`) recording the local Raft ID is atomically created
    ///   and fsynced in `journal_dir`, and a durable recovery indicator (`RECOVERY_KEY`)
    ///   is committed and WAL-flushed in local Raft metadata storage.
    /// - **Restart Persistence & Storage Validation**: If the recovering member crashes or restarts before
    ///   catch-up finishes, the presence of the marker file forces recovery quarantine
    ///   to remain active, even if `recover_from_peers` has been omitted or removed from
    ///   the configuration. If the marker was deleted or lost while recovery was incomplete,
    ///   startup validation inspects durable storage for the persisted recovery indicator
    ///   and fails closed on startup, preventing the node from silently participating in elections
    ///   or voting. Ordinary nodes without recovery history (including candidates in uncommitted
    ///   clusters) have no recovery indicator and start normally.
    /// - **Quarantine Kept Alive at Finish**: During `finish()`, the configured marker file is
    ///   strictly required to exist on disk (unless already unlinked in a prior attempt).
    ///   If the marker is missing or if filesystem operations fail (`remove_file` or parent directory
    ///   `sync_all`), the Raft node remains alive in quarantine (Policy A), logging a warning while
    ///   keeping voting and campaigning disabled, allowing subsequent recovery ticks to retry.
    ///   Only upon verified catch-up, successful marker unlinking, parent directory `sync_all`,
    ///   and clearing the storage recovery indicator is recovery deactivated.
    ///
    /// # Safe Operator Recovery Procedure
    /// If marker removal or synchronization fails repeatedly at runtime, or if startup fails closed
    /// due to missing recovery metadata on an incomplete node, operators should investigate filesystem
    /// permissions/health and either configure `recover_from_peers = <raft_id>` in the configuration
    /// or recreate the marker file `member-recovery-in-progress` containing the local Raft ID,
    /// allowing the node to safely re-enter quarantine and finish catch-up.
    ///
    /// # When Explicit Configuration Remains Necessary
    /// Explicit `journal.recover_from_peers` remains required in scenarios where automatic
    /// quarantine cannot safely trigger:
    /// - When the local log is non-empty (`last_index > 0`) but stale, corrupt, or diverged
    ///   (such as after restoring an older backup or encountering partial disk corruption),
    ///   and the incoming heartbeat's commit index does not exceed the local tail.
    /// - For ordinary non-obsolete sessions where persistent state was lost, which fail closed
    ///   with an explicit error instructing the operator to configure `recover_from_peers`.
    /// - For operator-directed, proactive member rebuilds where quarantine must be enforced
    ///   immediately at process startup before any network RPCs are processed.
    /// - When restarting an incomplete recovery whose marker was accidentally deleted or lost.
    #[serde(default)]
    pub recover_from_peers: Option<u64>,
}

impl JournalConf {
    pub const DEFAULT_SNAPSHOT_RPC_PORT: u16 = 8999;

    /// Validate the dedicated snapshot transport and per-peer addresses.
    pub fn validate_snapshot_transport(&self) -> CommonResult<()> {
        if self.snapshot_rpc_port == 0 || self.rpc_port == 0 {
            return err_box!("journal rpc and snapshot ports must be greater than zero");
        }
        if self.rpc_port == self.snapshot_rpc_port {
            return err_box!("journal.snapshot_rpc_port must differ from journal.rpc_port");
        }
        self.grpc.validate_legacy(true)?;
        if self.grpc.dual_port_offset.is_some()
            && self.grpc.control_port(self.rpc_port)? == self.snapshot_rpc_port
        {
            return err_box!("journal gRPC and snapshot listeners must have different ports");
        }
        if self.snapshot_read_chunk_size == 0 {
            return err_box!("journal.snapshot_read_chunk_size must be greater than zero");
        }
        let n = self.snapshot_read_chunk_size;
        let compressed_bound = n
            .saturating_add(n >> 12)
            .saturating_add(n >> 14)
            .saturating_add(n >> 25)
            .saturating_add(13);
        if compressed_bound > curvine_rpc::message::MAX_DATE_SIZE as usize {
            return err_box!("journal.snapshot_read_chunk_size exceeds the ORPC data frame limit after compression");
        }
        let mut endpoints = std::collections::HashSet::new();
        for peer in &self.journal_addrs {
            let port = peer.snapshot_port.unwrap_or(self.snapshot_rpc_port);
            if port == 0 || port == peer.port || port == self.grpc.control_port(peer.port)? {
                return err_box!(
                    "journal peer {} snapshot_port must be nonzero and differ from its Raft port",
                    peer.id
                );
            }
            if self
                .journal_addrs
                .iter()
                .any(|control| control.hostname == peer.hostname && control.port == port)
            {
                return err_box!(
                    "journal peer {} snapshot port collides with a Raft control port",
                    peer.id
                );
            }
            if !endpoints.insert((peer.hostname.as_str(), port)) {
                return err_box!(
                    "journal peers share snapshot address {}:{}",
                    peer.hostname,
                    port
                );
            }
            if peer.hostname == self.hostname
                && peer.port == self.rpc_port
                && port != self.snapshot_rpc_port
            {
                return err_box!(
                    "journal local peer snapshot_port must match journal.snapshot_rpc_port"
                );
            }
        }
        Ok(())
    }

    pub const DEFAULT_NODE_ID: u64 = 0;

    /// Ceiling for [`Self::ufs_replay_window`], enforced when a configuration
    /// is loaded and again by the replayer that builds the window.
    ///
    /// An entry of the window is one raft-log point read whose decoded batch
    /// stays in memory until that window's effects finish, and an entry that
    /// owes an export submits a transfer and waits for it to complete. The
    /// transfer engine runs at most `transfer.max_running_transfers` transfers
    /// at once (default 64), so a larger window cannot overlap more exports
    /// than that: the extra entries only queue behind the running ones while
    /// the replayer holds up to `window` batches, each up to
    /// `writer_flush_batch_bytes` (4 MiB by default). 64 bounds the concurrent
    /// exports the replayer creates and its worst-case held log payload at the
    /// transfer engine's default capacity.
    pub const MAX_UFS_REPLAY_WINDOW: usize = 64;

    /// Derives a conservative follower-read/passive-state contact deadline as
    /// two Raft heartbeat periods. Configuration validation also requires it
    /// to remain strictly below the minimum election timeout.
    pub fn follower_read_contact_timeout_ms(&self) -> CommonResult<u64> {
        let Ok(heartbeat_ticks) = u64::try_from(self.raft_heartbeat_tick) else {
            return err_box!("journal.raft_heartbeat_tick exceeds u64");
        };
        if self.raft_tick_interval_ms == 0 || heartbeat_ticks == 0 {
            return err_box!(
                "journal Raft tick interval and heartbeat ticks must be greater than zero"
            );
        }
        match self
            .raft_tick_interval_ms
            .checked_mul(heartbeat_ticks)
            .and_then(|heartbeat_ms| heartbeat_ms.checked_mul(2))
        {
            Some(timeout_ms) => Ok(timeout_ms),
            None => err_box!("journal follower readiness contact timeout overflows u64"),
        }
    }

    pub fn is_quorum(&self) -> bool {
        self.write_acks == WriteAcks::Quorum
    }

    /// Returns the shortest effective election timeout, including raft-rs's
    /// `min_election_tick == 0` fallback to `election_tick`. Arithmetic is
    /// checked rather than allowing extreme values to wrap into a deadline.
    pub fn minimum_election_timeout_ms(&self) -> CommonResult<u64> {
        let configured_minimum = if self.raft_min_election_ticks == 0 {
            self.raft_election_tick
        } else {
            self.raft_min_election_ticks
        };
        let Ok(min_election_ticks) = u64::try_from(configured_minimum) else {
            return err_box!("journal effective minimum election ticks exceeds u64");
        };
        if self.raft_tick_interval_ms == 0 || min_election_ticks == 0 {
            return err_box!(
                "journal Raft tick interval and effective minimum election ticks must be greater than zero"
            );
        }
        match self.raft_tick_interval_ms.checked_mul(min_election_ticks) {
            Some(timeout_ms) => Ok(timeout_ms),
            None => err_box!("journal minimum election timeout overflows u64"),
        }
    }

    // Create a test configuration, which will also randomly select a server port.
    pub fn with_test() -> Self {
        let mut conf = Self::default();
        let port = NetUtils::get_available_port();
        let snapshot_port = loop {
            let candidate = NetUtils::get_available_port();
            if candidate != port {
                break candidate;
            }
        };
        conf.rpc_port = port;
        conf.snapshot_rpc_port = snapshot_port;
        conf.journal_addrs =
            vec![RaftPeer::from_addr(&conf.hostname, port).with_snapshot_port(snapshot_port)];
        conf
    }

    pub fn rocksdb_default() -> DBConf {
        DBConf {
            disable_wal: false,
            block_size: ByteUnit::kb(16),
            use_bloom_filter: true,
            ..Default::default()
        }
    }

    pub fn create_runtime(&self) -> Arc<Runtime> {
        let rt = Runtime::new("raft-rpc", self.io_threads, self.worker_threads);
        Arc::new(rt)
    }

    /// Durable marker retained until a lost member has safely rejoined Raft.
    pub fn recovery_marker(&self) -> std::path::PathBuf {
        std::path::Path::new(&self.backend_dir()).join("member-recovery-in-progress")
    }

    pub fn local_addr(&self) -> InetAddr {
        InetAddr::new(self.hostname.clone(), self.rpc_port)
    }

    /// Directory owned by the configured backend: `journal_dir` for raft-rs,
    /// the sibling `<journal_dir>_openraft` for openraft.
    pub fn backend_dir(&self) -> String {
        match self.backend {
            JournalBackend::RaftRs => self.journal_dir.clone(),
            JournalBackend::OpenRaft => {
                let base = self.journal_dir.trim_end_matches(['/', '\\']);
                let prefix = if base.is_empty() {
                    self.journal_dir.as_str()
                } else {
                    base
                };
                format!("{}_openraft", prefix)
            }
        }
    }

    pub fn db_conf(&self) -> DBConf {
        self.rocksdb.clone().set_dir(self.backend_dir())
    }

    /// Leader snapshots follow `leader_create_snapshot` when it is set.
    /// Otherwise openraft creates them for every group size, while raft-rs
    /// only does so for a single-node group.
    pub fn leader_creates_snapshot(&self) -> bool {
        self.leader_create_snapshot
            .unwrap_or(self.backend == JournalBackend::OpenRaft || self.journal_addrs.len() == 1)
    }

    pub fn get_checkpoint_path(&self, id: u64) -> String {
        format!("{}/ck-{}", self.db_conf().checkpoint_dir, id)
    }

    pub fn new_client_conf(&self) -> ClientConf {
        ClientConf {
            grpc: self.grpc.clone(),
            io_threads: self.io_threads,
            worker_threads: self.worker_threads,
            message_size: self.message_size,

            conn_retry_max_duration_ms: self.conn_retry_max_duration_ms,
            conn_retry_min_sleep_ms: self.conn_retry_min_sleep_ms,
            conn_retry_max_sleep_ms: self.conn_retry_max_sleep_ms,

            io_retry_max_duration_ms: self.rpc_retry_max_duration_ms,
            io_retry_min_sleep_ms: self.rpc_retry_min_sleep_ms,
            io_retry_max_sleep_ms: self.rpc_retry_max_sleep_ms,

            close_idle: self.rpc_close_idle,

            conn_timeout_ms: self.conn_timeout_ms,
            rpc_timeout_ms: self.io_timeout_ms,
            data_timeout_ms: self.io_timeout_ms,

            conn_size: self.conn_size,

            use_libc: false,
            ..Default::default()
        }
    }

    pub fn new_server_conf(&self) -> ServerConf {
        let mut server_conf = ServerConf::with_hostname(self.hostname.to_string(), self.rpc_port);
        server_conf.name = "curvine-journal".to_string();
        server_conf.enable_splice = false;
        server_conf.enable_send_file = false;
        server_conf.pipe_pool_init_cap = 0;
        server_conf.pipe_pool_max_cap = 0;
        server_conf
    }
}

fn default_ufs_replay_window() -> usize {
    1
}

impl Default for JournalConf {
    fn default() -> Self {
        let journal_dir = format!("testing/journal-{}", Utils::rand_id());
        let journal_addrs = vec![RaftPeer::new(
            1,
            ClusterConf::DEFAULT_HOSTNAME,
            ClusterConf::DEFAULT_RAFT_PORT,
        )];

        let rocksdb = Self::rocksdb_default().set_dir(journal_dir.as_str());
        Self {
            grpc: Default::default(),
            enable: true,
            backend: JournalBackend::RaftRs,
            group_name: "raft-group".to_string(),
            hostname: ClusterConf::DEFAULT_HOSTNAME.to_string(),
            rpc_port: ClusterConf::DEFAULT_RAFT_PORT,
            snapshot_rpc_port: Self::DEFAULT_SNAPSHOT_RPC_PORT,
            io_threads: 8,
            worker_threads: 8,
            message_size: 200,
            journal_addrs,
            journal_dir,
            writer_channel_size: 0,
            writer_flush_batch_size: 1000,
            writer_flush_batch_ms: 10,
            writer_flush_batch_bytes: 4 * 1024 * 1024,
            coalesce_add_block: true,
            snapshot_interval: "6h".to_string(),
            snapshot_min_interval: DurationUnit::new(10 * DurationUnit::MINUTE),
            leader_create_snapshot: None,
            snapshot_entries: 1_000_000,
            preflush_threshold: 90,
            snapshot_read_chunk_size: 1024 * 1024,
            snapshot_download_parallel: 8,

            conn_retry_max_duration_ms: 0,
            conn_retry_min_sleep_ms: 10 * 1000,
            conn_retry_max_sleep_ms: 10 * 1000,

            rpc_close_idle: false,
            rpc_retry_max_duration_ms: 60 * 1000,
            rpc_retry_min_sleep_ms: 100,
            rpc_retry_max_sleep_ms: 3 * 1000,

            conn_timeout_ms: 30 * 1000,
            io_timeout_ms: 60 * 1000,

            conn_size: 1,

            // Elections after 3-9 s, heartbeats every 0.9 s. Shorter ticks let a
            // leader stall of ~1-2 s (fsync jitter, CPU throttling) trigger an
            // election, and a Curvine election is expensive: the old leader
            // reinstalls its snapshot and in-memory job state moves.
            raft_tick_interval_ms: 300,
            raft_election_tick: 10,
            raft_heartbeat_tick: 3,
            raft_min_election_ticks: 10,
            raft_max_election_ticks: 30,
            raft_check_quorum: true,
            raft_max_size_per_msg: 1024 * 1024,
            raft_max_inflight_msgs: 256,
            raft_max_committed_size_per_ready: 16 * 1024 * 1024,
            raft_batch_size: 8,
            raft_batch_append: false,

            raft_retry_cache_size: 100_000,
            raft_retry_cache_ttl: "10m".to_string(),

            openraft_election_timeout_min_ms: 10_000,
            openraft_election_timeout_max_ms: 30_000,
            openraft_heartbeat_interval_ms: 3_000,
            openraft_enable_pre_vote: true,
            openraft_enable_leader_restore: false,
            openraft_max_payload_entries: 8,
            openraft_writer_flush_batch_bytes: 128 * 1024,
            openraft_max_append_entries: 1024,
            openraft_max_in_snapshot_log_to_keep: 1000,
            openraft_purge_batch_size: 1,
            openraft_install_snapshot_timeout_ms: 600_000,
            openraft_backoff: "200ms".to_string(),
            openraft_heartbeat_min_interval_ms: 3_000,
            openraft_quorum_loss_probe_interval_ms: 0,
            openraft_api_channel_size: 65_536,
            openraft_notification_channel_size: 65_536,
            openraft_state_machine_channel_size: 1024,
            openraft_enable_unbounded_state_machine_buffer: false,
            openraft_allow_log_reversion: false,
            write_acks: WriteAcks::Quorum,

            retain_checkpoint_num: 3,

            ignore_reply_error: false,
            max_retry_num: 1000,
            skip_failed_ufs_replay_after_retry: true,
            scan_batch_size: 1000,
            retry_interval_secs: 10,
            ufs_replay_window: default_ufs_replay_window(),
            ufs_copy_timeout: "20m".to_owned(), // 20 minutes

            rocksdb,
            recover_from_peers: None,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{JournalBackend, JournalConf, RaftPeer, WriteAcks};
    use curvine_runtime::common::ByteUnit;

    #[test]
    fn partial_rocksdb_table_keeps_component_defaults() {
        // #1966: a partial [journal.rocksdb] table must overlay the component
        // baseline, not the generic DBConf::default().
        let raw = r#"
            scan_batch_size = 500
            [rocksdb]
            block_size = "32KB"
        "#;
        let conf: JournalConf = toml::from_str(raw).unwrap();

        assert_eq!(conf.rocksdb.block_size, ByteUnit::kb(32));
        assert!(conf.rocksdb.use_bloom_filter);
        assert!(!conf.rocksdb.disable_wal);
        assert_eq!(conf.scan_batch_size, 500);
    }

    #[test]
    fn snapshot_transport_defaults_and_peer_overrides_are_validated() {
        let conf: JournalConf = toml::from_str("").unwrap();
        assert_eq!(conf.snapshot_rpc_port, 8999);
        assert_eq!(conf.journal_addrs[0].snapshot_port, None);
        conf.validate_snapshot_transport().unwrap();

        let mut conf = JournalConf {
            hostname: "host".into(),
            journal_addrs: vec![
                RaftPeer::new(1, "host", crate::ClusterConf::DEFAULT_RAFT_PORT)
                    .with_snapshot_port(9001),
                RaftPeer::new(2, "host", 9002).with_snapshot_port(9003),
            ],
            ..Default::default()
        };
        assert!(conf.validate_snapshot_transport().is_err()); // local peer mismatch
        conf.snapshot_rpc_port = 9001;
        conf.validate_snapshot_transport().unwrap();
        conf.journal_addrs[1].snapshot_port = Some(9001);
        assert!(conf.validate_snapshot_transport().is_err()); // duplicate listener
        conf.journal_addrs[1].snapshot_port = Some(9002);
        assert!(conf.validate_snapshot_transport().is_err()); // control collision
        conf.journal_addrs[1].snapshot_port = Some(0);
        assert!(conf.validate_snapshot_transport().is_err());
        conf.journal_addrs[1].snapshot_port = Some(9003);
        conf.snapshot_read_chunk_size = curvine_rpc::message::MAX_DATE_SIZE as usize;
        assert!(conf.validate_snapshot_transport().is_err());
        conf.snapshot_read_chunk_size = 0;
        assert!(conf.validate_snapshot_transport().is_err());
        conf.snapshot_read_chunk_size = 1024;
        conf.snapshot_rpc_port = 0;
        assert!(conf.validate_snapshot_transport().is_err());
    }

    #[test]
    fn partial_openraft_table_keeps_the_other_defaults() {
        let raw = r#"
            openraft_election_timeout_min_ms = 5000
            snapshot_entries = 0
        "#;
        let conf: JournalConf = toml::from_str(raw).unwrap();

        assert_eq!(conf.openraft_election_timeout_min_ms, 5_000);
        assert_eq!(conf.snapshot_entries, 0);
        assert_eq!(conf.openraft_election_timeout_max_ms, 30_000);
        assert_eq!(conf.openraft_max_payload_entries, 8);
        assert_eq!(conf.openraft_writer_flush_batch_bytes, 128 * 1024);
        assert_eq!(conf.openraft_heartbeat_min_interval_ms, 3_000);
        assert_eq!(conf.openraft_quorum_loss_probe_interval_ms, 0);
        assert_eq!(conf.openraft_state_machine_channel_size, 1024);
        assert!(!conf.openraft_enable_unbounded_state_machine_buffer);
        assert!(!conf.openraft_allow_log_reversion);
        assert_eq!(conf.write_acks, WriteAcks::Quorum);
        assert_eq!(conf.openraft_max_in_snapshot_log_to_keep, 1000);
    }

    #[test]
    fn preflush_threshold_defaults_to_ninety() {
        assert_eq!(JournalConf::default().preflush_threshold, 90);

        let conf: JournalConf = toml::from_str("preflush_threshold = 75").unwrap();
        assert_eq!(conf.preflush_threshold, 75);
    }

    #[test]
    fn preflush_threshold_above_100_is_rejected() {
        use crate::validation::ConfValidate;

        let mut conf = JournalConf {
            preflush_threshold: 101,
            ..Default::default()
        };
        let err = conf.validate().unwrap_err().to_string();
        assert!(
            err.contains("journal.preflush_threshold must be at most 100"),
            "unexpected error: {err}"
        );
    }

    #[test]
    fn write_acks_parses_quorum_and_defaults_to_quorum() {
        let conf = JournalConf::default();
        assert_eq!(conf.write_acks, WriteAcks::Quorum);

        let conf: JournalConf = toml::from_str("write_acks = \"quorum\"").unwrap();
        assert_eq!(conf.write_acks, WriteAcks::Quorum);

        let conf: JournalConf = toml::from_str("write_acks = \"leader\"").unwrap();
        assert_eq!(conf.write_acks, WriteAcks::Leader);
    }

    #[test]
    fn backend_dir_preserves_raft_rs_path_and_siblings_openraft() {
        let cases = [
            ("/", "/", "/_openraft"),
            ("/data/journal", "/data/journal", "/data/journal_openraft"),
            ("/data/journal/", "/data/journal/", "/data/journal_openraft"),
            (
                "C:\\data\\journal\\",
                "C:\\data\\journal\\",
                "C:\\data\\journal_openraft",
            ),
        ];
        for (dir, raft_rs, openraft) in cases {
            let conf = JournalConf {
                backend: JournalBackend::RaftRs,
                journal_dir: dir.to_string(),
                ..Default::default()
            };
            assert_eq!(conf.backend_dir(), raft_rs, "raft-rs dir {}", dir);

            let conf = JournalConf {
                backend: JournalBackend::OpenRaft,
                journal_dir: dir.to_string(),
                ..Default::default()
            };
            assert_eq!(conf.backend_dir(), openraft, "openraft dir {}", dir);
        }
    }

    #[test]
    fn leader_snapshot_default_follows_backend_and_group_size() {
        let multi = vec![RaftPeer::new(1, "a", 1), RaftPeer::new(2, "b", 2)];
        for backend in [JournalBackend::RaftRs, JournalBackend::OpenRaft] {
            let conf = JournalConf {
                backend,
                journal_addrs: multi.clone(),
                ..Default::default()
            };
            assert_eq!(
                conf.leader_creates_snapshot(),
                backend == JournalBackend::OpenRaft
            );

            let conf = JournalConf {
                backend,
                journal_addrs: vec![RaftPeer::new(1, "a", 1)],
                ..Default::default()
            };
            assert!(conf.leader_creates_snapshot());
        }

        let conf = JournalConf {
            backend: JournalBackend::OpenRaft,
            journal_addrs: multi.clone(),
            leader_create_snapshot: Some(true),
            ..Default::default()
        };
        assert!(conf.leader_creates_snapshot());

        let conf = JournalConf {
            backend: JournalBackend::OpenRaft,
            journal_addrs: vec![RaftPeer::new(1, "a", 1)],
            leader_create_snapshot: Some(false),
            ..Default::default()
        };
        assert!(!conf.leader_creates_snapshot());
    }
}
