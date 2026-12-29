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

use super::OwnerKind;
use curvine_core_error::{err_box, CommonResult};
use curvine_model::FileLock;
use curvine_runtime::common::FastHashMap;
use std::collections::{BTreeSet, HashSet};
use std::ops::Bound;
use std::sync::RwLock;

/// In-memory reverse index of the lock/writer state a client owns.
///
/// This is derived state: the inode writer markers and the persisted lock table
/// stay the source of truth, and the index is rebuilt from them by
/// `InodeStore::create_tree`. Grouping by client keeps the per-client storage
/// compact for workloads with many clients and many open files per client.
pub struct ClientOwnerIndex {
    state: RwLock<ClientOwnerState>,
}

#[derive(Default)]
struct ClientOwnerState {
    clients: FastHashMap<String, ClientOwners>,
    /// Clients with at least one lock hint, kept ordered for the resumable
    /// orphan scan. Writer-only clients are absent so a long writer tail cannot
    /// slow the lock scan down.
    lock_clients: BTreeSet<String>,
}

/// The inode ids one client owns, split by ownership kind.
///
/// Both inode sets are sorted: lookups are logarithmic and the lock set has a
/// stable order for the resumable scan cursor. A client entry is dropped as
/// soon as both sets become empty.
#[derive(Default)]
struct ClientOwners {
    writers: Vec<i64>,
    locks: Vec<i64>,
}

impl ClientOwners {
    fn is_empty(&self) -> bool {
        self.writers.is_empty() && self.locks.is_empty()
    }

    fn insert(&mut self, kind: OwnerKind, ino: i64) -> bool {
        match kind {
            OwnerKind::Writer => insert_sorted(&mut self.writers, ino),
            OwnerKind::Lock => insert_sorted(&mut self.locks, ino),
        }
    }

    fn remove(&mut self, kind: OwnerKind, ino: i64) -> bool {
        match kind {
            OwnerKind::Writer => remove_sorted(&mut self.writers, ino),
            OwnerKind::Lock => remove_sorted(&mut self.locks, ino),
        }
    }
}

fn insert_sorted(values: &mut Vec<i64>, ino: i64) -> bool {
    match values.last() {
        None => {
            values.push(ino);
            true
        }
        Some(&last) if ino > last => {
            values.push(ino);
            true
        }
        Some(&last) if ino == last => false,
        Some(_) => match values.binary_search(&ino) {
            Ok(_) => false,
            Err(pos) => {
                values.insert(pos, ino);
                true
            }
        },
    }
}

fn remove_sorted(values: &mut Vec<i64>, ino: i64) -> bool {
    if values.last() == Some(&ino) {
        values.pop();
        return true;
    }
    match values.binary_search(&ino) {
        Ok(pos) => {
            values.remove(pos);
            true
        }
        Err(_) => false,
    }
}

impl ClientOwnerState {
    fn add_ref(&mut self, client_id: &str, kind: OwnerKind, ino: i64) {
        let new_lock_client = if let Some(owners) = self.clients.get_mut(client_id) {
            let had_locks = !owners.locks.is_empty();
            let added = owners.insert(kind, ino);
            added && kind == OwnerKind::Lock && !had_locks
        } else {
            let mut owners = ClientOwners::default();
            owners.insert(kind, ino);
            self.clients.insert(client_id.to_string(), owners);
            kind == OwnerKind::Lock
        };
        if new_lock_client {
            self.lock_clients.insert(client_id.to_string());
        }
    }

    fn remove_ref(&mut self, client_id: &str, kind: OwnerKind, ino: i64) {
        let (empty, has_locks) = {
            let Some(owners) = self.clients.get_mut(client_id) else {
                return;
            };
            if !owners.remove(kind, ino) {
                return;
            }
            (owners.is_empty(), !owners.locks.is_empty())
        };
        if kind == OwnerKind::Lock && !has_locks {
            self.lock_clients.remove(client_id);
        }
        if empty {
            self.clients.remove(client_id);
        }
    }
}

impl ClientOwnerIndex {
    pub fn new() -> Self {
        Self {
            state: RwLock::new(ClientOwnerState::default()),
        }
    }

    fn read(&self) -> std::sync::RwLockReadGuard<'_, ClientOwnerState> {
        self.state
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    fn write(&self) -> std::sync::RwLockWriteGuard<'_, ClientOwnerState> {
        self.state
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    pub fn add(&self, client_id: &str, kind: OwnerKind, ino: i64) {
        self.write().add_ref(client_id, kind, ino);
    }

    pub fn remove(&self, client_id: &str, kind: OwnerKind, ino: i64) {
        self.write().remove_ref(client_id, kind, ino);
    }

    pub fn clear(&self) {
        *self.write() = ClientOwnerState::default();
    }

    /// Replace the whole index from the source-of-truth inode writer markers
    /// and persisted session-owned lock records.
    pub fn rebuild(
        &self,
        writers: impl IntoIterator<Item = (String, i64)>,
        locks: impl IntoIterator<Item = (String, i64)>,
    ) {
        let mut state = ClientOwnerState::default();
        for (client_id, ino) in writers {
            state.add_ref(&client_id, OwnerKind::Writer, ino);
        }
        for (client_id, ino) in locks {
            state.add_ref(&client_id, OwnerKind::Lock, ino);
        }
        *self.write() = state;
    }

    /// Reconcile one file's writer markers after its inode batch committed.
    pub fn sync_writers(&self, ino: i64, before: &[String], after: &[String]) {
        let mut state = self.write();
        let current: HashSet<&str> = after.iter().map(String::as_str).collect();
        for client_id in after {
            state.add_ref(client_id, OwnerKind::Writer, ino);
        }
        for client_id in before {
            if !current.contains(client_id.as_str()) {
                state.remove_ref(client_id, OwnerKind::Writer, ino);
            }
        }
    }

    /// Remove writer hints for inodes deleted by one committed batch.
    pub fn remove_writers(&self, removals: &[(String, i64)]) {
        if removals.is_empty() {
            return;
        }
        let mut state = self.write();
        for (client_id, ino) in removals {
            state.remove_ref(client_id, OwnerKind::Writer, *ino);
        }
    }

    /// Reconcile one inode's session-owned lock hints after its lock batch
    /// committed.
    pub fn sync_locks(&self, ino: i64, before: &HashSet<String>, locks: &[FileLock]) {
        let mut state = self.write();
        let mut current = HashSet::with_capacity(locks.len());
        for lock in locks.iter().filter(|lock| lock.session_owned) {
            current.insert(lock.client_id.as_str());
            state.add_ref(&lock.client_id, OwnerKind::Lock, ino);
        }
        for client_id in before {
            if !current.contains(client_id.as_str()) {
                state.remove_ref(client_id, OwnerKind::Lock, ino);
            }
        }
    }

    pub fn get_client_owners(&self, client_id: &str) -> Vec<(OwnerKind, i64)> {
        self.get_client_owners_limited(client_id, None, usize::MAX)
    }

    pub fn get_client_owners_limited(
        &self,
        client_id: &str,
        kind: Option<OwnerKind>,
        limit: usize,
    ) -> Vec<(OwnerKind, i64)> {
        if limit == 0 {
            return Vec::new();
        }
        let state = self.read();
        let Some(owners) = state.clients.get(client_id) else {
            return Vec::new();
        };
        let capacity = match kind {
            Some(OwnerKind::Lock) => owners.locks.len(),
            Some(OwnerKind::Writer) => owners.writers.len(),
            None => owners.locks.len() + owners.writers.len(),
        }
        .min(limit);
        let mut result = Vec::with_capacity(capacity);
        if kind != Some(OwnerKind::Writer) {
            for ino in &owners.locks {
                if result.len() >= limit {
                    return result;
                }
                result.push((OwnerKind::Lock, *ino));
            }
        }
        if kind != Some(OwnerKind::Lock) {
            for ino in &owners.writers {
                if result.len() >= limit {
                    break;
                }
                result.push((OwnerKind::Writer, *ino));
            }
        }
        result
    }

    /// Highest inode ids one client owns, ordered for O(1) tail removal by the
    /// session reaper. Kept separate from `get_client_owners_limited`, whose
    /// ascending order backs the resumable lock scan and session summaries.
    pub fn get_client_owners_tail_limited(
        &self,
        client_id: &str,
        kind: Option<OwnerKind>,
        limit: usize,
    ) -> Vec<(OwnerKind, i64)> {
        if limit == 0 {
            return Vec::new();
        }
        let state = self.read();
        let Some(owners) = state.clients.get(client_id) else {
            return Vec::new();
        };
        let capacity = match kind {
            Some(OwnerKind::Lock) => owners.locks.len(),
            Some(OwnerKind::Writer) => owners.writers.len(),
            None => owners.locks.len() + owners.writers.len(),
        }
        .min(limit);
        let mut result = Vec::with_capacity(capacity);
        if kind != Some(OwnerKind::Writer) {
            for &ino in owners.locks.iter().rev() {
                if result.len() >= limit {
                    return result;
                }
                result.push((OwnerKind::Lock, ino));
            }
        }
        if kind != Some(OwnerKind::Lock) {
            for &ino in owners.writers.iter().rev() {
                if result.len() >= limit {
                    break;
                }
                result.push((OwnerKind::Writer, ino));
            }
        }
        result
    }

    /// Lock hints of every client in a stable order, resumable from `cursor`
    /// (inclusive). The cursor is the opaque key returned alongside a hint; it
    /// encodes `(client_id, ino)` so a modified index can still resume at the
    /// first remaining hint at or after that position.
    #[allow(clippy::type_complexity)]
    pub fn scan_lock_owners(
        &self,
        cursor: Option<&[u8]>,
        limit: usize,
    ) -> CommonResult<(Vec<(String, i64, Vec<u8>)>, Option<Vec<u8>>)> {
        if limit == 0 {
            return err_box!("client owner scan limit must be greater than zero");
        }
        let cursor = cursor.map(decode_cursor).transpose()?;
        let state = self.read();
        let start = match &cursor {
            Some((client_id, _)) => Bound::Included(client_id.as_str()),
            None => Bound::Unbounded,
        };

        let mut hints = Vec::new();
        for client_id in state
            .lock_clients
            .range::<str, _>((start, Bound::Unbounded))
        {
            let Some(owners) = state.clients.get(client_id) else {
                continue;
            };
            let start_ino = match &cursor {
                Some((cursor_client, ino)) if cursor_client == client_id => *ino,
                _ => i64::MIN,
            };
            let first = owners.locks.partition_point(|ino| *ino < start_ino);
            for &ino in &owners.locks[first..] {
                let key = encode_cursor(client_id, ino);
                if hints.len() >= limit {
                    return Ok((hints, Some(key)));
                }
                hints.push((client_id.clone(), ino, key));
            }
        }
        Ok((hints, None))
    }
}

impl Default for ClientOwnerIndex {
    fn default() -> Self {
        Self::new()
    }
}

fn encode_cursor(client_id: &str, ino: i64) -> Vec<u8> {
    let id = client_id.as_bytes();
    let mut key = Vec::with_capacity(8 + id.len() + 8);
    key.extend_from_slice(&(id.len() as u64).to_be_bytes());
    key.extend_from_slice(id);
    key.extend_from_slice(&ino.to_be_bytes());
    key
}

fn decode_cursor(bytes: &[u8]) -> CommonResult<(String, i64)> {
    if bytes.len() < 16 {
        return err_box!("invalid client owner scan cursor");
    }
    let id_len = u64::from_be_bytes(bytes[..8].try_into().unwrap());
    let id_len = match usize::try_from(id_len) {
        Ok(len) => len,
        Err(_) => return err_box!("client owner scan cursor overflow"),
    };
    if bytes.len() != 8 + id_len + 8 {
        return err_box!("invalid client owner scan cursor length");
    }
    let client_id = match std::str::from_utf8(&bytes[8..8 + id_len]) {
        Ok(id) => id.to_string(),
        Err(_) => return err_box!("invalid client owner scan cursor client id"),
    };
    let ino = i64::from_be_bytes(bytes[8 + id_len..].try_into().unwrap());
    Ok((client_id, ino))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn groups_by_client_with_sorted_ids_and_drops_empty_clients() {
        let index = ClientOwnerIndex::new();
        index.add("client-a", OwnerKind::Writer, 20);
        index.add("client-a", OwnerKind::Writer, 10);
        index.add("client-a", OwnerKind::Lock, 30);
        index.add("client-b", OwnerKind::Writer, 5);

        assert_eq!(
            index.get_client_owners("client-a"),
            vec![
                (OwnerKind::Lock, 30),
                (OwnerKind::Writer, 10),
                (OwnerKind::Writer, 20)
            ]
        );
        assert_eq!(
            index.get_client_owners_limited("client-a", Some(OwnerKind::Writer), 1),
            vec![(OwnerKind::Writer, 10)]
        );
        assert_eq!(
            index.get_client_owners_limited("client-a", None, 2),
            vec![(OwnerKind::Lock, 30), (OwnerKind::Writer, 10)]
        );

        index.remove("client-a", OwnerKind::Lock, 30);
        index.remove("client-a", OwnerKind::Writer, 10);
        index.remove("client-a", OwnerKind::Writer, 20);
        assert!(index.get_client_owners("client-a").is_empty());
        assert!(!index.read().clients.contains_key("client-a"));
        assert!(!index.read().lock_clients.contains("client-a"));
        assert_eq!(
            index.get_client_owners("client-b"),
            vec![(OwnerKind::Writer, 5)]
        );
    }

    #[test]
    fn sync_helpers_reconcile_without_touching_other_clients() {
        let index = ClientOwnerIndex::new();
        let before = vec!["old".to_string(), "kept".to_string()];
        let after = vec!["kept".to_string(), "new".to_string()];
        index.sync_writers(7, &before, &after);
        assert_eq!(
            index.get_client_owners("old"),
            Vec::<(OwnerKind, i64)>::new()
        );
        assert_eq!(
            index.get_client_owners("kept"),
            vec![(OwnerKind::Writer, 7)]
        );
        assert_eq!(index.get_client_owners("new"), vec![(OwnerKind::Writer, 7)]);

        index.remove_writers(&[("kept".to_string(), 7)]);
        assert!(index.get_client_owners("kept").is_empty());
        assert_eq!(index.get_client_owners("new"), vec![(OwnerKind::Writer, 7)]);
    }

    #[test]
    fn lock_scan_resumes_from_cursor_and_skips_writer_only_clients() {
        let index = ClientOwnerIndex::new();
        index.add("writer-only", OwnerKind::Writer, 1);
        index.add("c-a", OwnerKind::Writer, 2);
        index.add("c-a", OwnerKind::Lock, 11);
        index.add("c-b", OwnerKind::Lock, 22);
        index.add("c-b", OwnerKind::Lock, 21);

        let (first, cursor) = index.scan_lock_owners(None, 1).unwrap();
        assert_eq!(first.len(), 1);
        assert_eq!(first[0].0, "c-a");
        assert_eq!(first[0].1, 11);
        let cursor = cursor.unwrap();

        let (second, cursor) = index.scan_lock_owners(Some(&cursor), 1).unwrap();
        assert_eq!(second.len(), 1);
        assert_eq!(second[0].0, "c-b");
        assert_eq!(second[0].1, 21);
        let cursor = cursor.unwrap();

        let (third, cursor) = index.scan_lock_owners(Some(&cursor), 1).unwrap();
        assert_eq!(third.len(), 1);
        assert_eq!(third[0].0, "c-b");
        assert_eq!(third[0].1, 22);
        assert!(cursor.is_none());
    }

    #[test]
    fn lock_scan_rejects_zero_limit() {
        let index = ClientOwnerIndex::new();
        index.add("client-a", OwnerKind::Lock, 10);

        assert!(index.scan_lock_owners(None, 0).is_err());
    }

    #[test]
    fn removing_one_lock_keeps_client_in_lock_scan() {
        let index = ClientOwnerIndex::new();
        index.add("client-a", OwnerKind::Lock, 10);
        index.add("client-a", OwnerKind::Lock, 20);

        index.remove("client-a", OwnerKind::Lock, 10);

        let (hints, cursor) = index.scan_lock_owners(None, 10).unwrap();
        assert_eq!(hints.len(), 1);
        assert_eq!(hints[0].0, "client-a");
        assert_eq!(hints[0].1, 20);
        assert!(cursor.is_none());
    }

    #[test]
    fn long_shared_prefix_client_ids_remain_distinct() {
        let index = ClientOwnerIndex::new();
        let base = "client-".repeat(50);
        let first = format!("{}-a", base);
        let second = format!("{}-b", base);
        index.add(&first, OwnerKind::Writer, 11);
        index.add(&second, OwnerKind::Writer, 22);

        assert_eq!(
            index.get_client_owners(&first),
            vec![(OwnerKind::Writer, 11)]
        );
        assert_eq!(
            index.get_client_owners(&second),
            vec![(OwnerKind::Writer, 22)]
        );
    }

    #[test]
    fn tail_limited_returns_highest_hints_for_tail_removal() {
        let index = ClientOwnerIndex::new();
        for ino in [5, 15, 25] {
            index.add("client-a", OwnerKind::Lock, ino);
        }
        for ino in [10, 20, 30] {
            index.add("client-a", OwnerKind::Writer, ino);
        }

        assert_eq!(
            index.get_client_owners_tail_limited("client-a", Some(OwnerKind::Writer), 2),
            vec![(OwnerKind::Writer, 30), (OwnerKind::Writer, 20)]
        );
        assert_eq!(
            index.get_client_owners_tail_limited("client-a", None, 4),
            vec![
                (OwnerKind::Lock, 25),
                (OwnerKind::Lock, 15),
                (OwnerKind::Lock, 5),
                (OwnerKind::Writer, 30)
            ]
        );
        assert!(index
            .get_client_owners_tail_limited("client-a", None, 0)
            .is_empty());
        assert!(index
            .get_client_owners_tail_limited("missing", None, 4)
            .is_empty());
    }
}
