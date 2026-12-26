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

//! Bounded 4096-entry write progress reconciliation ring (`QueryWriteProgress`).

use curvine_proto::QueryWriteProgressResponse;
use parking_lot::Mutex;
use std::collections::{HashMap, VecDeque};

/// Spec-mandated bounded capacity for `ProgressRing`.
pub const PROGRESS_RING_CAPACITY: usize = 4096;

/// Composite lookup key matching `QueryWriteProgressRequest`:
/// `(block_id, session_nonce, req_id)`.
pub type ProgressKey = (i64, u64, i64);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WriteProgressEntry {
    pub block_id: i64,
    pub session_nonce: u64,
    pub req_id: i64,
    pub durable_pos: i64,
    pub last_seq_id: i32,
    pub aborted: bool,
}

#[derive(Default)]
struct ProgressRingInner {
    entries: HashMap<ProgressKey, WriteProgressEntry>,
    order: VecDeque<ProgressKey>,
}

/// Bounded FIFO/recency ring tracking RDMA write progress for `QueryWriteProgress`.
pub struct ProgressRing {
    capacity: usize,
    inner: Mutex<ProgressRingInner>,
}

impl Default for ProgressRing {
    fn default() -> Self {
        Self::new(PROGRESS_RING_CAPACITY)
    }
}

impl ProgressRing {
    pub fn new(capacity: usize) -> Self {
        let capacity = capacity.max(1);
        Self {
            capacity,
            inner: Mutex::new(ProgressRingInner {
                entries: HashMap::with_capacity(capacity.min(4096)),
                order: VecDeque::with_capacity(capacity.min(4096)),
            }),
        }
    }

    pub fn capacity(&self) -> usize {
        self.capacity
    }

    pub fn len(&self) -> usize {
        self.inner.lock().entries.len()
    }

    pub fn is_empty(&self) -> bool {
        self.inner.lock().entries.is_empty()
    }

    /// Ensures an entry exists for `key`, seeding `durable_pos` cleanly without clearing
    /// prior progress or a latched `aborted` bit.
    pub fn record_open(&self, key: ProgressKey, initial_pos: i64) {
        let mut inner = self.inner.lock();
        if inner.entries.contains_key(&key) {
            return;
        }
        Self::evict_if_full(&mut inner, self.capacity);
        inner.order.push_back(key);
        inner.entries.insert(
            key,
            WriteProgressEntry {
                block_id: key.0,
                session_nonce: key.1,
                req_id: key.2,
                durable_pos: initial_pos.max(0),
                last_seq_id: -1,
                aborted: false,
            },
        );
    }

    /// Records newly landed session progress after in-order execution.
    pub fn advance_durable(&self, key: ProgressKey, durable_pos: i64, seq_id: i32) {
        let mut inner = self.inner.lock();
        if let Some(entry) = inner.entries.get_mut(&key) {
            // Strictly ordered by `RdmaWriteSeqGate`, so post-seek overwrites
            // legitimately move the active cursor to a smaller offset.
            entry.durable_pos = durable_pos.max(0);
            entry.last_seq_id = entry.last_seq_id.max(seq_id);
            return;
        }
        Self::evict_if_full(&mut inner, self.capacity);
        inner.order.push_back(key);
        inner.entries.insert(
            key,
            WriteProgressEntry {
                block_id: key.0,
                session_nonce: key.1,
                req_id: key.2,
                durable_pos: durable_pos.max(0),
                last_seq_id: seq_id,
                aborted: false,
            },
        );
    }

    /// Latches `aborted = true` when uncertain DMA or storage failure quarantines the session.
    pub fn mark_aborted(&self, key: ProgressKey) {
        let mut inner = self.inner.lock();
        if let Some(entry) = inner.entries.get_mut(&key) {
            entry.aborted = true;
            return;
        }
        Self::evict_if_full(&mut inner, self.capacity);
        inner.order.push_back(key);
        inner.entries.insert(
            key,
            WriteProgressEntry {
                block_id: key.0,
                session_nonce: key.1,
                req_id: key.2,
                durable_pos: 0,
                last_seq_id: -1,
                aborted: true,
            },
        );
    }

    pub fn query(
        &self,
        block_id: i64,
        session_nonce: u64,
        req_id: i64,
    ) -> QueryWriteProgressResponse {
        let inner = self.inner.lock();
        match inner.entries.get(&(block_id, session_nonce, req_id)) {
            Some(entry) => QueryWriteProgressResponse {
                found: true,
                durable_pos: entry.durable_pos,
                last_seq_id: entry.last_seq_id,
                aborted: entry.aborted,
            },
            None => QueryWriteProgressResponse {
                found: false,
                durable_pos: 0,
                last_seq_id: -1,
                aborted: false,
            },
        }
    }

    fn evict_if_full(inner: &mut ProgressRingInner, capacity: usize) {
        while inner.entries.len() >= capacity {
            let Some(oldest) = inner.order.pop_front() else {
                break;
            };
            inner.entries.remove(&oldest);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn progress_ring_tracks_updates_abort_and_4096_eviction() {
        let ring = ProgressRing::default();
        assert_eq!(ring.capacity(), 4096);

        let key = (101, 0xdead_beef, 7);
        ring.record_open(key, 0);
        ring.advance_durable(key, 4 * 1024 * 1024, 0);
        ring.advance_durable(key, 8 * 1024 * 1024, 1);

        let r = ring.query(101, 0xdead_beef, 7);
        assert!(r.found);
        assert_eq!(r.durable_pos, 8 * 1024 * 1024);
        assert_eq!(r.last_seq_id, 1);
        assert!(!r.aborted);

        // Wrong nonce or req_id must not match.
        assert!(!ring.query(101, 0xdead_beef + 1, 7).found);
        assert!(!ring.query(101, 0xdead_beef, 8).found);

        ring.mark_aborted(key);
        let aborted = ring.query(101, 0xdead_beef, 7);
        assert!(aborted.found);
        assert!(aborted.aborted);
        assert_eq!(aborted.durable_pos, 8 * 1024 * 1024);

        // Fill past 4096 entries -> oldest entry evicted cleanly.
        for i in 0..4096i64 {
            ring.advance_durable((1000 + i, 1, 1), 4096, 0);
        }
        assert_eq!(ring.len(), 4096);
        assert!(!ring.query(101, 0xdead_beef, 7).found);
        assert!(ring.query(1000 + 4095, 1, 1).found);
    }
}
