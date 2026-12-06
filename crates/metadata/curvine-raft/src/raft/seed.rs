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

//! Seeding an empty member from a peer's snapshot.
//!
//! The leader keeps up to `retain_checkpoint_num * snapshot_entries` log
//! entries, so a member that starts with no log and no snapshot (new, or wiped)
//! would replay that whole history through appends. Before raft starts, such a
//! member asks the other members for their latest snapshot, downloads the
//! newest one from the member that owns its files, stores the entries above
//! the snapshot's UFS replay watermark (the checkpoint does not carry them)
//! and registers the snapshot locally. Startup then installs it like any local
//! snapshot, and the leader replicates only the entries after it.
//!
//! Every snapshot a member registers is at or below its commit index, so the
//! seed is committed state, exactly as when a member restarts from its own
//! snapshot. A failed download or entry read only moves on to the next peer
//! or round; when nothing works the member replicates the log as before.

use crate::proto::raft::SnapshotData;
use crate::raft::storage::{AppStorage, LogStorage, PeerStorage};
use crate::raft::{RaftClient, RaftError, RaftResult};
use log::{debug, info, warn};
use prost::Message;
use raft::eraftpb::{Entry, Snapshot};
use std::cmp::Reverse;
use std::time::Duration;
use tokio::task::JoinSet;

/// Upper bounds on one `ReadEntries` reply, applied by the serving member.
pub(super) const READ_ENTRIES_MAX_COUNT: u64 = 1024;
pub(super) const READ_ENTRIES_MAX_BYTES: u64 = 16 * 1024 * 1024;

/// A member that is down, or still starting, must not hold up startup.
const QUERY_TIMEOUT: Duration = Duration::from_secs(5);
const ROUNDS: u32 = 3;
const ROUND_BACKOFF: Duration = Duration::from_secs(2);

struct Candidate {
    /// Member that registered the snapshot; it also serves the covered entries.
    peer: u64,
    snapshot: Snapshot,
    data: SnapshotData,
}

impl Candidate {
    fn index(&self) -> u64 {
        self.snapshot.get_metadata().index
    }
}

/// True when the log store holds neither a snapshot nor any entry.
pub(super) fn is_empty<A: LogStorage>(log_store: &A) -> RaftResult<bool> {
    Ok(log_store.latest_snapshot()?.is_none()
        && log_store.last_index().map_err(RaftError::raft)? == 0)
}

/// Registers the newest usable peer snapshot in the local log store. Returns
/// `false` when no peer has one (a new cluster, or peers that predate the
/// RPC) or every attempt failed; the member then replicates the log.
/// `activate` runs once, before anything is written, as soon as a peer
/// snapshot exists.
pub(super) async fn seed_from_peers<A, B>(
    ps: &PeerStorage<A, B>,
    peers: &[u64],
    activate: impl FnOnce() -> RaftResult<()>,
) -> RaftResult<bool>
where
    A: LogStorage,
    B: AppStorage,
{
    let mut activate = Some(activate);
    for round in 1..=ROUNDS {
        let candidates = query(&ps.client, ps.id, peers).await;
        if candidates.is_empty() {
            info!("no peer has a snapshot to seed this empty member from; replicating the log");
            return Ok(false);
        }
        if let Some(activate) = activate.take() {
            activate()?;
        }
        for candidate in candidates {
            let (peer, index) = (candidate.peer, candidate.index());
            match install(ps, candidate).await {
                Ok(()) => return Ok(true),
                Err(e) => warn!(
                    "seeding from snapshot {} registered on node {} failed (round {}/{}): {}",
                    index, peer, round, ROUNDS, e
                ),
            }
        }
        if round < ROUNDS {
            tokio::time::sleep(ROUND_BACKOFF * round).await;
        }
    }
    warn!(
        "could not seed from a peer snapshot in {} rounds; replicating the log",
        ROUNDS
    );
    Ok(false)
}

/// Snapshots registered on the other members, newest first. One whose files
/// this member owns is skipped: those files are what was lost.
async fn query(client: &RaftClient, local_id: u64, peers: &[u64]) -> Vec<Candidate> {
    let mut requests = JoinSet::new();
    for &peer in peers.iter().filter(|&&peer| peer != local_id) {
        let client = client.clone();
        requests.spawn(async move {
            let reply = tokio::time::timeout(QUERY_TIMEOUT, client.latest_snapshot(peer)).await;
            (peer, reply)
        });
    }

    let mut candidates = Vec::new();
    while let Some(joined) = requests.join_next().await {
        let Ok((peer, reply)) = joined else {
            continue;
        };
        let snapshot = match reply {
            Ok(Ok(Some(snapshot))) => snapshot,
            Ok(Ok(None)) => continue,
            Ok(Err(e)) => {
                debug!("node {} did not report a snapshot: {}", peer, e);
                continue;
            }
            Err(_) => {
                debug!("node {} did not answer the snapshot query in time", peer);
                continue;
            }
        };
        let Ok(data) = SnapshotData::decode(snapshot.get_data()) else {
            continue;
        };
        if snapshot.get_metadata().index == 0
            || data.files_data.is_none()
            || data.node_id == local_id
        {
            continue;
        }
        candidates.push(Candidate {
            peer,
            snapshot,
            data,
        });
    }
    candidates.sort_by_key(|c| Reverse(c.index()));
    candidates
}

async fn install<A, B>(ps: &PeerStorage<A, B>, candidate: Candidate) -> RaftResult<()>
where
    A: LogStorage,
    B: AppStorage,
{
    let Candidate {
        peer,
        mut snapshot,
        data,
    } = candidate;
    let index = snapshot.get_metadata().index;
    let ufs_applied = data.fsm_state.ufs_applied.index;
    info!(
        "seeding from snapshot {} registered on node {}: index {}, ufs_applied {}, files on node {}",
        data.snapshot_id, peer, index, ufs_applied, data.node_id
    );

    // Entries are written first: if a later step fails they are orphans that
    // the next attempt or the leader's appends overwrite, never a gap.
    if ufs_applied < index {
        fetch_covered_entries(ps, peer, ufs_applied + 1, index + 1).await?;
    }

    let mut data = ps.create_fetcher(data)?.fetch().await?;
    data.node_id = ps.id;
    snapshot.data = data.encode_to_vec();
    // Registering the snapshot is the commit point: a restart from here on
    // installs it from the local copy instead of seeding again.
    ps.log_store.apply_snapshot(snapshot)?;
    info!(
        "seeded from snapshot {} of node {}; replicating from index {}",
        data.snapshot_id,
        peer,
        index + 1
    );
    Ok(())
}

/// True when `entries` is a non-empty run `low, low + 1, ...` inside
/// `[low, high)`: the only reply that may be written to the local store.
fn is_prefix_of(entries: &[Entry], low: u64, high: u64) -> bool {
    !entries.is_empty()
        && entries.len() as u64 <= high.saturating_sub(low)
        && entries
            .iter()
            .zip(low..high)
            .all(|(entry, expected)| entry.index == expected)
}

/// Copies entries `[low, high)` from `peer` into the local log store, in
/// replies bounded by `raft_max_size_per_msg`.
async fn fetch_covered_entries<A, B>(
    ps: &PeerStorage<A, B>,
    peer: u64,
    mut low: u64,
    high: u64,
) -> RaftResult<()>
where
    A: LogStorage,
    B: AppStorage,
{
    let max_size = ps.conf.raft_max_size_per_msg.max(1);
    while low < high {
        let entries = ps.client.read_entries(peer, low, high, max_size).await?;
        if !is_prefix_of(&entries, low, high) {
            return Err(RaftError::other(
                format!(
                    "node {peer} does not hold every entry in [{low}, {high}) that the snapshot owes to UFS replay"
                )
                .into(),
            ));
        }
        ps.log_store.put_covered_entries(&entries)?;
        low += entries.len() as u64;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn entries(indexes: &[u64]) -> Vec<Entry> {
        indexes
            .iter()
            .map(|&index| Entry {
                index,
                ..Default::default()
            })
            .collect()
    }

    // A reply that is empty, starts elsewhere, skips an index or runs past the
    // requested range must fail the attempt instead of being stored.
    #[test]
    fn only_a_contiguous_prefix_of_the_range_is_accepted() {
        assert!(is_prefix_of(&entries(&[5, 6, 7]), 5, 8));
        assert!(is_prefix_of(&entries(&[5]), 5, 8));
        assert!(!is_prefix_of(&entries(&[]), 5, 8));
        assert!(!is_prefix_of(&entries(&[6, 7]), 5, 8));
        assert!(!is_prefix_of(&entries(&[5, 7]), 5, 8));
        assert!(!is_prefix_of(&entries(&[5, 6, 7, 8]), 5, 8));
        assert!(!is_prefix_of(&entries(&[5]), 5, 5));
        assert!(!is_prefix_of(&entries(&[5]), 8, 5));
    }
}
