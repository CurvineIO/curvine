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

use crate::{LabError, LabGroup, LabNode, LabResult};
use curvine_config::JournalConf;
use curvine_core_error::err_ext;
use curvine_runtime::common::{FastHashMap, FastHashSet};
use openraft_core::{Config as RaftConfig, SnapshotPolicy};

/// Per-entry bound on the protobuf framing that `EntryProto` adds around the
/// batch bytes: the repeated-field tag and length, the `log_id`, the payload
/// kind and the `normal` field tag and length. The writer byte budget counts
/// only the `normal` bytes.
const ENTRY_ENCODING_OVERHEAD: u64 = 64;

/// Bound on the framing added once per replication frame: the RPC protocol
/// block (`HEAD_SIZE`) and the request-level fields (`vote`, `prev_log_id`,
/// `leader_commit`).
const FRAME_ENCODING_OVERHEAD: u64 = curvine_rpc::message::HEAD_SIZE as u64 + 256;

pub trait JournalConfExt {
    fn openraft_config(&self) -> LabResult<RaftConfig>;

    fn node_id(&self) -> LabResult<u64>;

    fn get_group(&self) -> LabResult<LabGroup>;
}

impl JournalConfExt for JournalConf {
    fn openraft_config(&self) -> LabResult<RaftConfig> {
        let flush_bytes = self.openraft_writer_flush_batch_bytes;
        if flush_bytes == 0 {
            return err_ext!(LabError::invalid(
                "journal.openraft_writer_flush_batch_bytes must be greater than zero"
            ));
        }

        // openraft caps an append by entry count alone and truncates nothing on
        // the wire, so the batched part of one replication frame is this
        // product. The frame also carries the protobuf encoding of every entry
        // (`log_id`, tags and length prefixes) and the request fields, none of
        // which the batch byte budget counts. The sender refuses a frame over
        // the RPC limit and retries forever, so reject the combination at
        // startup with that overhead reserved.
        let frame_bytes = self
            .openraft_max_payload_entries
            .saturating_mul(flush_bytes.saturating_add(ENTRY_ENCODING_OVERHEAD))
            .saturating_add(FRAME_ENCODING_OVERHEAD);
        if frame_bytes > curvine_rpc::message::MAX_FRAME_SIZE as u64 {
            return err_ext!(LabError::invalid(format!(
                "journal.openraft_max_payload_entries ({}) * openraft_writer_flush_batch_bytes \
                 ({}) plus encoding overhead = {} bytes exceeds the {} byte RPC frame",
                self.openraft_max_payload_entries,
                flush_bytes,
                frame_bytes,
                curvine_rpc::message::MAX_FRAME_SIZE
            )));
        }

        let config = RaftConfig {
            cluster_name: self.group_name.clone(),

            election_timeout_min: self.openraft_election_timeout_min_ms,
            election_timeout_max: self.openraft_election_timeout_max_ms,
            heartbeat_interval: self.openraft_heartbeat_interval_ms,

            install_snapshot_timeout: self.openraft_install_snapshot_timeout_ms,

            max_payload_entries: self.openraft_max_payload_entries,
            max_append_entries: Some(self.openraft_max_append_entries),

            // Curvine triggers snapshots itself: followers run their own
            // op-id policy, call `Raft::trigger().snapshot()`, and report the
            // result to the leader; an enabled leader publishes a
            // writer-initiated SnapshotEntry. openraft's built-in policy counts
            // raft log entries (batches), not journal ops, so it stays off.
            snapshot_policy: SnapshotPolicy::Never,
            max_in_snapshot_log_to_keep: self.openraft_max_in_snapshot_log_to_keep,
            purge_batch_size: self.openraft_purge_batch_size,

            backoff: Some(self.openraft_backoff.clone()),

            heartbeat_min_interval: Some(self.openraft_heartbeat_min_interval_ms),
            quorum_loss_probe_interval: (self.openraft_quorum_loss_probe_interval_ms > 0)
                .then_some(self.openraft_quorum_loss_probe_interval_ms),

            api_channel_size: Some(self.openraft_api_channel_size),
            notification_channel_size: Some(self.openraft_notification_channel_size),
            state_machine_channel_size: Some(self.openraft_state_machine_channel_size),
            enable_unbounded_state_machine_buffer: Some(
                self.openraft_enable_unbounded_state_machine_buffer,
            ),

            allow_log_reversion: Some(self.openraft_allow_log_reversion),

            enable_pre_vote: Some(self.openraft_enable_pre_vote),
            enable_leader_restore: Some(self.openraft_enable_leader_restore),

            ..Default::default()
        };

        Ok(config.validate()?)
    }

    fn node_id(&self) -> LabResult<u64> {
        let addr = self.local_addr();
        let Some(peer) = self
            .journal_addrs
            .iter()
            .find(|peer| peer.hostname == addr.hostname && peer.port == addr.port)
        else {
            return err_ext!(LabError::invalid(format!(
                "not a journal peer, address {addr}"
            )));
        };
        Ok(peer.id)
    }

    fn get_group(&self) -> LabResult<LabGroup> {
        let mut nodes = FastHashMap::default();
        let mut addrs = FastHashSet::default();
        for peer in &self.journal_addrs {
            if nodes.contains_key(&peer.id) {
                return err_ext!(LabError::invalid(format!(
                    "journal_addrs has duplicate node id {}",
                    peer.id
                )));
            }
            if !addrs.insert((peer.hostname.as_str(), peer.port)) {
                return err_ext!(LabError::invalid(format!(
                    "journal_addrs has duplicate address {}:{}",
                    peer.hostname, peer.port
                )));
            }
            nodes.insert(
                peer.id,
                LabNode::new(peer.hostname.clone(), peer.port as u32),
            );
        }

        Ok(LabGroup::new(nodes))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use curvine_config::RaftPeer;

    #[test]
    fn defaults_map_to_the_openraft_config() {
        let conf = JournalConf::default().openraft_config().unwrap();

        assert_eq!(conf.cluster_name, "raft-group");
        assert_eq!(conf.election_timeout_min, 10_000);
        assert_eq!(conf.election_timeout_max, 30_000);
        assert_eq!(conf.heartbeat_interval, 3_000);
        assert_eq!(conf.install_snapshot_timeout, 600_000);
        assert_eq!(conf.max_payload_entries, 8);
        assert_eq!(conf.max_append_entries, Some(1024));
        assert_eq!(conf.snapshot_policy, SnapshotPolicy::Never);
        assert_eq!(conf.max_in_snapshot_log_to_keep, 1000);
        assert_eq!(conf.purge_batch_size, 1);
        assert_eq!(conf.enable_pre_vote, Some(true));
        assert_eq!(conf.enable_leader_restore, Some(false));
        assert_eq!(conf.backoff.as_deref(), Some("200ms"));
        assert_eq!(conf.heartbeat_min_interval, Some(3_000));
        assert_eq!(conf.quorum_loss_probe_interval, None);
        assert_eq!(conf.api_channel_size, Some(65_536));
        assert_eq!(conf.notification_channel_size, Some(65_536));
        assert_eq!(conf.state_machine_channel_size, Some(1024));
        assert_eq!(conf.enable_unbounded_state_machine_buffer, Some(false));
        assert_eq!(conf.allow_log_reversion, Some(false));
    }

    #[test]
    fn heartbeat_suppression_must_leave_room_before_election_min() {
        // 3000 + 7000 == election_timeout_min, and the rule is strict.
        let conf = JournalConf {
            openraft_heartbeat_min_interval_ms: 7_000,
            ..Default::default()
        };
        assert!(conf.openraft_config().is_err());

        let conf = JournalConf {
            openraft_heartbeat_min_interval_ms: 6_999,
            ..Default::default()
        };
        assert_eq!(
            conf.openraft_config().unwrap().heartbeat_min_interval,
            Some(6_999)
        );
    }

    #[test]
    fn quorum_loss_probe_interval_must_cover_lease_and_one_election_timeout() {
        let conf = JournalConf {
            openraft_quorum_loss_probe_interval_ms: 59_999,
            ..Default::default()
        };
        assert!(conf.openraft_config().is_err());

        let conf = JournalConf {
            openraft_quorum_loss_probe_interval_ms: 60_000,
            ..Default::default()
        };
        assert_eq!(
            conf.openraft_config().unwrap().quorum_loss_probe_interval,
            Some(60_000)
        );
    }

    #[test]
    fn channel_and_reversion_settings_map_through() {
        let conf = JournalConf {
            openraft_api_channel_size: 1,
            openraft_notification_channel_size: 2,
            openraft_state_machine_channel_size: 3,
            openraft_enable_unbounded_state_machine_buffer: true,
            openraft_allow_log_reversion: true,
            ..Default::default()
        };

        let config = conf.openraft_config().unwrap();
        assert_eq!(config.api_channel_size, Some(1));
        assert_eq!(config.notification_channel_size, Some(2));
        assert_eq!(config.state_machine_channel_size, Some(3));
        assert_eq!(config.enable_unbounded_state_machine_buffer, Some(true));
        assert_eq!(config.allow_log_reversion, Some(true));
    }

    #[test]
    fn heartbeat_at_the_minimum_election_timeout_is_rejected() {
        let mut conf = JournalConf::default();
        conf.openraft_heartbeat_interval_ms = conf.openraft_election_timeout_min_ms;

        assert!(conf.openraft_config().is_err());
    }

    #[test]
    fn zero_openraft_writer_flush_batch_bytes_is_rejected() {
        let conf = JournalConf {
            openraft_writer_flush_batch_bytes: 0,
            ..Default::default()
        };
        assert!(conf.openraft_config().is_err());
    }

    #[test]
    fn the_openraft_stack_ignores_the_raft_rs_byte_ceiling() {
        // `writer_flush_batch_bytes` documents 0 as "off" for the raft-rs
        // sender, so it must not gate the openraft stack, which reads its own
        // ceiling.
        let conf = JournalConf {
            writer_flush_batch_bytes: 0,
            ..Default::default()
        };
        assert!(conf.openraft_config().is_ok());
    }

    #[test]
    fn payload_entries_times_batch_bytes_must_fit_one_frame() {
        let conf = JournalConf {
            openraft_writer_flush_batch_bytes: 16 * 1024 * 1024,
            ..Default::default()
        };
        assert!(conf.openraft_config().is_err());
    }

    #[test]
    fn batch_bytes_near_the_frame_limit_are_rejected_with_encoding_overhead() {
        // 8 * 8 MiB == the 64 MiB frame exactly, so the batch-byte product
        // alone passes the guard, but the protobuf and RPC framing pushes the
        // real frame over the limit and the sender would refuse it.
        let conf = JournalConf {
            openraft_writer_flush_batch_bytes: 8 * 1024 * 1024,
            ..Default::default()
        };
        assert!(conf.openraft_config().is_err());
    }

    #[test]
    fn node_id_and_group_come_from_the_journal_peers() {
        let conf = JournalConf {
            hostname: "master1".to_string(),
            rpc_port: 8996,
            journal_addrs: vec![
                RaftPeer::new(1, "master1", 8996),
                RaftPeer::new(2, "master2", 8996),
            ],
            ..Default::default()
        };

        assert_eq!(conf.node_id().unwrap(), 1);

        let group = conf.get_group().unwrap();
        assert_eq!(group.nodes().len(), 2);
        assert_eq!(group.nodes().get(&2).unwrap().hostname, "master2");
        assert_eq!(group.nodes().get(&2).unwrap().port, 8996);

        let stray = JournalConf {
            hostname: "master3".to_string(),
            ..conf.clone()
        };
        assert!(stray.node_id().is_err());
    }

    #[test]
    fn duplicate_journal_peers_are_rejected() {
        // Two peers with the same id collapse to one member; two peers with the
        // same address make that member's route ambiguous.
        let duplicate_id = JournalConf {
            journal_addrs: vec![
                RaftPeer::new(1, "master1", 8996),
                RaftPeer::new(1, "master2", 8996),
            ],
            ..Default::default()
        };
        assert!(duplicate_id.get_group().is_err());

        let duplicate_addr = JournalConf {
            journal_addrs: vec![
                RaftPeer::new(1, "master1", 8996),
                RaftPeer::new(2, "master1", 8996),
            ],
            ..Default::default()
        };
        assert!(duplicate_addr.get_group().is_err());
    }

    #[test]
    fn zero_payload_entries_are_rejected() {
        let conf = JournalConf {
            openraft_max_payload_entries: 0,
            ..Default::default()
        };

        assert!(conf.openraft_config().is_err());
    }

    #[test]
    fn equal_election_timeouts_are_rejected() {
        let mut conf = JournalConf::default();
        conf.openraft_election_timeout_max_ms = conf.openraft_election_timeout_min_ms;

        assert!(conf.openraft_config().is_err());
    }

    #[test]
    fn invalid_backoff_policy_is_rejected() {
        let conf = JournalConf {
            openraft_backoff: "not-a-duration".to_string(),
            ..Default::default()
        };

        assert!(conf.openraft_config().is_err());
    }
}
