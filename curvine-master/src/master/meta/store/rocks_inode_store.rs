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

use crate::master::meta::inode::InodeView;
use crate::master::meta::store::OwnerKind;
use crate::master::meta::LockMeta;
use crate::master::MetadataCodec;
use curvine_core_error::{err_box, CommonResult};
use curvine_model::{BlockLocation, FileLock, MountInfo};
use curvine_rocksdb::{DBConf, DBEngine, ReadOptions, RocksIterator, RocksUtils};
use curvine_rocksdb::{
    DBIteratorWithThreadMode, DBPinnableSlice, Error, WriteBatchWithTransaction, DB,
};
use std::collections::{HashMap, HashSet};
use std::sync::{Arc, RwLock};

#[cfg(test)]
thread_local! {
    static LOCATION_FALLBACKS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    /// Mount-table scans performed by `mount_roots` on this test thread. The
    /// cache-exercising tests assert on the count so a refactor back to
    /// scanning per lookup fails them.
    static MOUNT_ROOT_SCANS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    /// Optional pause between the mount-table scan and the cache store, used
    /// by the race test to interleave a mount mutation with a cold build.
    static MOUNT_ROOT_SCAN_HOOK: std::cell::RefCell<Option<Box<dyn Fn()>>> =
        const { std::cell::RefCell::new(None) };
}

pub struct RocksInodeStore {
    pub(crate) db: DBEngine,
    /// Mount roots by `cv_path`. The mount CF is keyed by random `mount_id`, so
    /// a path lookup would otherwise scan it; the cache is built on first use
    /// and invalidated by `add_mountpoint`/`remove_mountpoint`, the only
    /// mutation points.
    mount_roots: RwLock<Option<Arc<HashSet<String>>>>,
}

impl RocksInodeStore {
    pub const CF_INODES: &'static str = "inodes";
    pub const CF_EDGES: &'static str = "edges";
    pub const CF_BLOCK: &'static str = "block";
    pub const CF_LOCATION: &'static str = "location";
    pub const CF_COMMON: &'static str = "common";

    pub const PREFIX_MOUNT: u8 = 0x01;
    pub const PREFIX_LOCK: u8 = 0x02;
    /// Client ownership index: which inodes a client owns lock/writer state on
    /// (#1880). Key layout:
    /// `[PREFIX_CLIENT_OWNER][client_id len u16 BE][client_id][kind u8][inode id i64]`.
    /// The length prefix keeps the client-id prefix unambiguous for ids that are
    /// not fixed width (uuid, `curvine-lancedb:<pid>`, ...).
    pub const PREFIX_CLIENT_OWNER: u8 = 0x03;

    /// Allocator high-water mark (single key, no payload after the tag). Written
    /// at checkpoint time (#2064) so a restore never rebuilds the allocator below
    /// the historical max inode id, which would reuse already-allocated ids.
    pub const KEY_LAST_INODE_ID: u8 = 0x04;

    pub fn new(conf: DBConf, format: bool) -> CommonResult<Self> {
        let conf = conf
            .set_disable_wal(true)
            .add_cf(Self::CF_INODES)
            .add_cf(Self::CF_EDGES)
            .add_cf(Self::CF_BLOCK)
            .add_cf(Self::CF_LOCATION)
            .add_cf(Self::CF_COMMON);
        let db = DBEngine::new(conf, format)?;
        Ok(Self {
            db,
            mount_roots: RwLock::new(None),
        })
    }

    pub fn get_child_ids(
        &self,
        id: i64,
        prefix: Option<&str>,
    ) -> CommonResult<InodeChildrenIter<'_>> {
        let iter = match prefix {
            None => {
                let key = RocksUtils::i64_to_bytes(id);
                self.db.prefix_scan(Self::CF_EDGES, key)?
            }

            Some(v) => {
                let key = RocksUtils::i64_str_to_bytes(id, v);
                self.db.prefix_scan(Self::CF_EDGES, key)?
            }
        };

        Ok(InodeChildrenIter { inner: iter })
    }

    /// The inode a directory currently names under `name`, without scanning.
    ///
    /// A file handle resolves to a node id, not a name. Recovering the live path
    /// for that id means proving each `(parent, name) -> id` edge is still the
    /// edge the parent directory holds; comparing this value with the child's
    /// own id is that proof, and a point read keeps it O(depth).
    pub fn get_child_id(&self, parent_id: i64, child_name: &str) -> CommonResult<Option<i64>> {
        let key = RocksUtils::i64_str_to_bytes(parent_id, child_name);
        match self.db.get_cf(Self::CF_EDGES, key)? {
            Some(bytes) => Ok(Some(RocksUtils::i64_from_bytes(&bytes)?)),
            None => Ok(None),
        }
    }

    // Get all location information for all block ids.
    pub fn get_locations(&self, block_id: i64) -> CommonResult<Vec<BlockLocation>> {
        let prefix = RocksUtils::i64_to_bytes(block_id);
        let iter = self.db.prefix_scan(Self::CF_BLOCK, prefix)?;

        let mut vec = Vec::with_capacity(8);
        for item in iter {
            let bytes = item?;
            let location = MetadataCodec::decode::<BlockLocation>(&bytes.1)?;
            vec.push(location);
        }

        Ok(vec)
    }

    /// Reuse one iterator only within the caller's namespace guard.
    /// Results are owned; no iterator, pinned value, or cache escapes the call.
    pub fn get_locations_many(
        &self,
        ids: impl IntoIterator<Item = i64>,
    ) -> CommonResult<HashMap<i64, Vec<BlockLocation>>> {
        let ids: Vec<i64> = ids.into_iter().collect();
        // Bound the shared iterator to the requested range so seeking past the
        // last requested prefix cannot walk tombstones of neighbouring blocks.
        // Keys are big-endian, so byte order is the unsigned order of the id.
        let mut opt = ReadOptions::default();
        let bounded = ids.iter().copied().filter(|id| *id != -1);
        if let (Some(min), Some(max)) = (
            bounded.clone().min_by_key(|id| *id as u64),
            bounded.max_by_key(|id| *id as u64),
        ) {
            opt.set_iterate_lower_bound(RocksUtils::i64_to_bytes(min));
            let upper = RocksUtils::calculate_end_bytes(&RocksUtils::i64_to_bytes(max));
            if !upper.is_empty() {
                opt.set_iterate_upper_bound(upper);
            }
        }
        // DBConf currently uses the default ordered memtable and no prefix extractor.
        let mut iter = self
            .db
            .get_db()
            .raw_iterator_cf_opt(self.db.cf(Self::CF_BLOCK)?, opt);
        let mut result = HashMap::with_capacity(ids.len());
        for id in ids {
            // Preserve the existing all-0xff prefix boundary behavior.
            if id == -1 {
                result.insert(id, self.get_locations(id)?);
                continue;
            }
            let prefix = RocksUtils::i64_to_bytes(id);
            iter.seek(prefix);
            let mut locations = Vec::with_capacity(8);
            while let Some((key, value)) = iter.item() {
                if !key.starts_with(&prefix) {
                    break;
                }
                locations.push(MetadataCodec::decode::<BlockLocation>(value)?);
                iter.next();
            }
            if iter.status().is_err() {
                // The shared iterator spans every requested prefix and may touch
                // a corrupt SST outside this one. Retry the per-block query to preserve its
                // error scope; corruption inside the requested prefix still
                // propagates. No partial location list is published.
                #[cfg(test)]
                LOCATION_FALLBACKS.with(|count| count.set(count.get() + 1));
                locations = self.get_locations(id)?;
            }
            result.insert(id, locations);
        }
        Ok(result)
    }

    pub fn new_batch(&self) -> InodeWriteBatch<'_> {
        InodeWriteBatch::new(&self.db)
    }

    pub fn inodes_iter(&self) -> CommonResult<RocksIterator<'_>> {
        self.db.scan(Self::CF_INODES)
    }

    pub fn edges_iter(&self, id: i64) -> CommonResult<RocksIterator<'_>> {
        self.db
            .prefix_scan(Self::CF_EDGES, RocksUtils::i64_to_bytes(id))
    }

    pub fn get_inode(&self, id: i64) -> CommonResult<Option<InodeView>> {
        let bytes = self
            .db
            .get_cf(Self::CF_INODES, RocksUtils::i64_to_bytes(id))?;
        match bytes {
            None => Ok(None),

            Some(v) => {
                let inode: InodeView = MetadataCodec::decode(&v)?;
                Ok(Some(inode))
            }
        }
    }

    pub fn batched_multi_get_inodes<'a, K, I>(
        &'a self,
        keys: I,
        sorted_input: bool,
    ) -> CommonResult<Vec<Result<Option<DBPinnableSlice<'a>>, Error>>>
    where
        K: AsRef<[u8]> + 'a + ?Sized,
        I: IntoIterator<Item = &'a K>,
    {
        self.db
            .batched_multi_get_cf(Self::CF_INODES, keys, sorted_input)
    }

    pub fn iter_cf<'a: 'b, 'b>(
        &'a self,
        cf: &str,
    ) -> CommonResult<DBIteratorWithThreadMode<'b, DB>> {
        self.db.iter_cf_opt(cf)
    }

    /// Bulk-scan the entire `inodes` CF with tuned ReadOptions (total_order_seek +
    /// fill_cache(false) + 64 MiB readahead).  Use for snapshot restore.
    pub fn bulk_scan_inodes<'a: 'b, 'b>(
        &'a self,
    ) -> CommonResult<DBIteratorWithThreadMode<'b, DB>> {
        self.db.bulk_scan(Self::CF_INODES)
    }

    /// [`Self::bulk_scan_inodes`] over inode ids `[start, end)`; `end = None`
    /// runs to the last inode.
    pub fn bulk_scan_inodes_range<'a: 'b, 'b>(
        &'a self,
        start: i64,
        end: Option<i64>,
    ) -> CommonResult<DBIteratorWithThreadMode<'b, DB>> {
        let start = RocksUtils::i64_to_bytes(start);
        let end = end.map(RocksUtils::i64_to_bytes);
        self.db
            .bulk_scan_range(Self::CF_INODES, &start, end.as_ref().map(|e| &e[..]))
    }

    /// Lowest and highest inode id stored, `None` when there is no inode.
    pub fn inode_id_bounds(&self) -> CommonResult<Option<(i64, i64)>> {
        match self.db.key_bounds(Self::CF_INODES)? {
            None => Ok(None),
            Some((first, last)) => Ok(Some((
                RocksUtils::i64_from_bytes(&first)?,
                RocksUtils::i64_from_bytes(&last)?,
            ))),
        }
    }

    /// Bulk-scan the entire `edges` CF with tuned ReadOptions.
    pub fn bulk_scan_edges<'a: 'b, 'b>(&'a self) -> CommonResult<DBIteratorWithThreadMode<'b, DB>> {
        self.db.bulk_scan(Self::CF_EDGES)
    }

    pub fn delete_locations(&self, worker_id: u32) -> CommonResult<Vec<i64>> {
        let block_ids = self.get_block_ids(worker_id)?;

        // delete all worker_id -> block_ids
        let prefix = RocksUtils::u32_to_bytes(worker_id);
        self.db.prefix_delete(Self::CF_LOCATION, prefix)?;

        // delete all block_id -> worker_ids
        for block_id in &block_ids {
            let key = RocksUtils::i64_u32_to_bytes(*block_id, worker_id);
            self.db.delete_cf(Self::CF_BLOCK, key)?;
        }

        Ok(block_ids)
    }

    pub fn get_block_ids(&self, worker_id: u32) -> CommonResult<Vec<i64>> {
        let prefix = RocksUtils::u32_to_bytes(worker_id);
        let iter = self.db.prefix_scan(Self::CF_LOCATION, prefix)?;

        let mut vec = Vec::with_capacity(8);
        for item in iter {
            let bytes = item?;
            let location = MetadataCodec::decode::<i64>(&bytes.1)?;
            vec.push(location);
        }

        Ok(vec)
    }

    pub fn add_mountpoint(&self, id: u32, entry: &MountInfo) -> CommonResult<()> {
        let key = RocksUtils::u8_u32_to_bytes(Self::PREFIX_MOUNT, id);
        let value = MetadataCodec::encode(entry)?;
        self.db.put_cf(Self::CF_COMMON, key, value)?;
        self.invalidate_mount_roots();
        Ok(())
    }

    pub fn remove_mountpoint(&self, id: u32) -> CommonResult<()> {
        let key = RocksUtils::u8_u32_to_bytes(Self::PREFIX_MOUNT, id);
        self.db.delete_cf(Self::CF_COMMON, key)?;
        self.invalidate_mount_roots();
        Ok(())
    }

    pub fn get_mount_info(&self, id: u32) -> CommonResult<Option<MountInfo>> {
        let key = RocksUtils::u8_u32_to_bytes(Self::PREFIX_MOUNT, id);

        let bytes = self.db.get_cf(Self::CF_COMMON, key)?;

        match bytes {
            None => Ok(None),

            Some(v) => {
                let info: MountInfo = MetadataCodec::decode(&v)?;
                Ok(Some(info))
            }
        }
    }

    pub fn get_mount_table(&self) -> CommonResult<Vec<MountInfo>> {
        let iter = self.db.prefix_scan(Self::CF_COMMON, [Self::PREFIX_MOUNT])?;
        let mut vec = Vec::with_capacity(8);
        for item in iter {
            let bytes = item?;
            let mnt: MountInfo = MetadataCodec::decode(&bytes.1)?;
            vec.push(mnt);
        }

        Ok(vec)
    }

    pub fn is_mount_root(&self, path: &str) -> CommonResult<bool> {
        Ok(self.mount_roots()?.contains(path))
    }

    fn mount_roots(&self) -> CommonResult<Arc<HashSet<String>>> {
        let cached = self
            .mount_roots
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clone();
        if let Some(roots) = cached {
            return Ok(roots);
        }

        // Build under the same write lock that invalidation takes, and re-check
        // the cache first: a thread that scanned the table before a mount
        // mutation must not store its stale set after the mutation cleared the
        // cache. `is_mount_root` guards deletes, so a stale-false would let a
        // client delete a mount root. The scan runs once per invalidation, so
        // serialising it costs nothing.
        let mut guard = self
            .mount_roots
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if let Some(roots) = guard.as_ref() {
            return Ok(roots.clone());
        }
        let roots = Arc::new(
            self.get_mount_table()?
                .into_iter()
                .map(|info| info.cv_path)
                .collect::<HashSet<_>>(),
        );
        #[cfg(test)]
        MOUNT_ROOT_SCANS.with(|count| count.set(count.get() + 1));
        // The test hook runs while the write guard is held: a mount mutation
        // cannot invalidate or replace the set between the scan and this store.
        #[cfg(test)]
        MOUNT_ROOT_SCAN_HOOK.with(|hook| {
            if let Some(hook) = hook.borrow().as_ref() {
                hook();
            }
        });
        *guard = Some(roots.clone());
        Ok(roots)
    }

    fn invalidate_mount_roots(&self) {
        *self
            .mount_roots
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner()) = None;
    }

    pub fn get_locks(&self, id: i64) -> CommonResult<LockMeta> {
        let key = RocksUtils::u8_i64_to_bytes(Self::PREFIX_LOCK, id);
        let bytes = self.db.get_cf(Self::CF_COMMON, key)?;

        if let Some(bytes) = bytes {
            Ok(LockMeta::decode_persisted(&bytes)?)
        } else {
            Ok(LockMeta::default())
        }
    }

    fn client_owner_prefix(client_id: &str, kind: Option<OwnerKind>) -> CommonResult<Vec<u8>> {
        let bytes = client_id.as_bytes();
        let Ok(len) = u16::try_from(bytes.len()) else {
            return err_box!("client id length {} exceeds u16::MAX", bytes.len());
        };
        let mut key = Vec::with_capacity(bytes.len() + 5);
        key.push(Self::PREFIX_CLIENT_OWNER);
        key.extend_from_slice(&len.to_be_bytes());
        key.extend_from_slice(bytes);
        if let Some(kind) = kind {
            key.push(kind.as_u8());
        }
        Ok(key)
    }

    /// Persist the inode id allocator high-water mark. Written at checkpoint time
    /// so it survives restarts where the live tree no longer contains the
    /// highest-allocated inode (e.g. TTL deletes).
    pub fn save_last_inode_id(&self, id: i64) -> CommonResult<()> {
        self.db.put_cf(
            Self::CF_COMMON,
            [Self::KEY_LAST_INODE_ID],
            RocksUtils::i64_to_bytes(id),
        )
    }

    pub fn get_last_inode_id(&self) -> CommonResult<Option<i64>> {
        match self.db.get_cf(Self::CF_COMMON, [Self::KEY_LAST_INODE_ID])? {
            None => Ok(None),
            Some(v) => Ok(Some(RocksUtils::i64_from_bytes(&v)?)),
        }
    }

    pub(crate) fn client_owner_key(
        client_id: &str,
        kind: OwnerKind,
        ino: i64,
    ) -> CommonResult<Vec<u8>> {
        let mut key = Self::client_owner_prefix(client_id, Some(kind))?;
        key.extend_from_slice(&ino.to_be_bytes());
        Ok(key)
    }

    /// Record that `client_id` owns `kind` state on `ino`. Idempotent.
    pub fn add_client_owner(&self, client_id: &str, kind: OwnerKind, ino: i64) -> CommonResult<()> {
        let key = Self::client_owner_key(client_id, kind, ino)?;
        self.db.put_cf(Self::CF_COMMON, key, [])
    }

    /// Drop one ownership hint. Idempotent.
    pub fn remove_client_owner(
        &self,
        client_id: &str,
        kind: OwnerKind,
        ino: i64,
    ) -> CommonResult<()> {
        let key = Self::client_owner_key(client_id, kind, ino)?;
        self.db.delete_cf(Self::CF_COMMON, key)
    }

    /// Every ownership hint held by `client_id`, in key order.
    pub fn get_client_owners(&self, client_id: &str) -> CommonResult<Vec<(OwnerKind, i64)>> {
        self.get_client_owners_limited(client_id, None, usize::MAX)
    }

    /// At most `limit` ownership hints held by `client_id`, in key order,
    /// optionally restricted to one `kind`. The session reaper reads only what
    /// one tick can act on, so a client with a large backlog costs O(budget) per
    /// tick instead of a full rescan (#1884).
    pub fn get_client_owners_limited(
        &self,
        client_id: &str,
        kind: Option<OwnerKind>,
        limit: usize,
    ) -> CommonResult<Vec<(OwnerKind, i64)>> {
        // With a kind the prefix already includes the kind byte; without one the
        // kind byte is the first byte after the prefix.
        let client_prefix_len = Self::client_owner_prefix(client_id, None)?.len();
        let prefix = Self::client_owner_prefix(client_id, kind)?;
        let iter = self.db.prefix_scan(Self::CF_COMMON, prefix.as_slice())?;
        let mut owners = Vec::new();
        for item in iter {
            if owners.len() >= limit {
                break;
            }
            let (key, _) = item?;
            if let Some(owner) = Self::decode_owner_suffix(&key, client_prefix_len) {
                owners.push(owner);
            }
        }
        Ok(owners)
    }

    /// Lock-kind ownership hints of *every* client, in key order, starting at
    /// `cursor` (inclusive; `None` = from the first hint). Visits at most `limit`
    /// index keys of any kind, so the cost is bounded even across long runs of
    /// writer hints, and returns the lock hints among them as `(client_id, ino,
    /// key)` plus the key to resume from, or `None` once the index is exhausted.
    ///
    /// Used by the session reaper to find locks whose owner is absent from the
    /// session map after a failover (#1884): such a client never heartbeats the
    /// new leader, so it is never in the map that drives normal reaping.
    #[allow(clippy::type_complexity)]
    pub fn scan_lock_owners(
        &self,
        cursor: Option<&[u8]>,
        limit: usize,
    ) -> CommonResult<(Vec<(String, i64, Vec<u8>)>, Option<Vec<u8>>)> {
        let lower = [Self::PREFIX_CLIENT_OWNER];
        let upper = [Self::PREFIX_CLIENT_OWNER + 1];
        let start: &[u8] = cursor.unwrap_or(&lower);
        let iter = self.db.range_scan(Self::CF_COMMON, start, &upper[..])?;

        let mut hints = Vec::new();
        for (visited, item) in iter.enumerate() {
            let (key, _) = item?;
            if visited >= limit {
                return Ok((hints, Some(key.to_vec())));
            }
            let Some((client_id, prefix_len)) = Self::decode_owner_client(&key) else {
                continue;
            };
            if let Some((OwnerKind::Lock, ino)) = Self::decode_owner_suffix(&key, prefix_len) {
                hints.push((client_id, ino, key.to_vec()));
            }
        }
        Ok((hints, None))
    }

    /// Client id and client-prefix length of an ownership key.
    fn decode_owner_client(key: &[u8]) -> Option<(String, usize)> {
        if key.len() < 3 || key[0] != Self::PREFIX_CLIENT_OWNER {
            return None;
        }
        let len = u16::from_be_bytes([key[1], key[2]]) as usize;
        let id = key.get(3..3 + len)?;
        let id = std::str::from_utf8(id).ok()?.to_string();
        Some((id, 3 + len))
    }

    /// `(kind, ino)` of an ownership key whose client prefix is `prefix_len` bytes.
    fn decode_owner_suffix(key: &[u8], prefix_len: usize) -> Option<(OwnerKind, i64)> {
        if key.len() != prefix_len + 1 + 8 {
            return None;
        }
        let kind = OwnerKind::from_u8(key[prefix_len])?;
        let mut raw = [0u8; 8];
        raw.copy_from_slice(&key[prefix_len + 1..prefix_len + 9]);
        Some((kind, i64::from_be_bytes(raw)))
    }

    pub fn get_rocksdb_metrics(&self) -> CommonResult<HashMap<String, u64>> {
        self.db.get_rocksdb_metrics()
    }
}

pub struct InodeChildrenIter<'a> {
    inner: RocksIterator<'a>,
}

impl Iterator for InodeChildrenIter<'_> {
    type Item = CommonResult<i64>;

    fn next(&mut self) -> Option<Self::Item> {
        if let Some(v) = self.inner.next() {
            match v {
                Err(e) => Some(Err(e.into())),

                Ok(bytes) => {
                    let id = match RocksUtils::i64_from_bytes(&bytes.1) {
                        Ok(id) => id,
                        Err(e) => return Some(Err(e)),
                    };
                    Some(Ok(id))
                }
            }
        } else {
            None
        }
    }
}

pub struct InodeWriteBatch<'a> {
    db: &'a DBEngine,
    batch: WriteBatchWithTransaction<false>,
}

impl<'a> InodeWriteBatch<'a> {
    pub fn new(db: &'a DBEngine) -> Self {
        Self {
            db,
            batch: WriteBatchWithTransaction::<false>::default(),
        }
    }

    fn put_cf<K, V>(&mut self, cf: &str, key: K, value: V) -> CommonResult<()>
    where
        K: AsRef<[u8]>,
        V: AsRef<[u8]>,
    {
        let cf = self.db.cf(cf)?;
        self.batch.put_cf(cf, key, value);
        Ok(())
    }

    fn delete_cf<K>(&mut self, cf: &str, key: K) -> CommonResult<()>
    where
        K: AsRef<[u8]>,
    {
        let cf = self.db.cf(cf)?;
        self.batch.delete_cf(cf, key);
        Ok(())
    }

    pub fn add_location(&mut self, id: i64, loc: &BlockLocation) -> CommonResult<()> {
        // store with the key of  (block_id, worker_id)
        let key = RocksUtils::i64_u32_to_bytes(id, loc.worker_id);
        let value = MetadataCodec::encode(loc)?;
        self.put_cf(RocksInodeStore::CF_BLOCK, key, value)?;

        // store with the key of (worker_id, block_id)
        let key = RocksUtils::u32_i64_to_bytes(loc.worker_id, id);
        let value = MetadataCodec::encode(&id)?;
        self.put_cf(RocksInodeStore::CF_LOCATION, key, value)
    }

    // Add an inode.
    pub fn add_client_owner(
        &mut self,
        client_id: &str,
        kind: OwnerKind,
        ino: i64,
    ) -> CommonResult<()> {
        let key = RocksInodeStore::client_owner_key(client_id, kind, ino)?;
        self.put_cf(RocksInodeStore::CF_COMMON, key, [])
    }

    pub fn remove_client_owner(
        &mut self,
        client_id: &str,
        kind: OwnerKind,
        ino: i64,
    ) -> CommonResult<()> {
        let key = RocksInodeStore::client_owner_key(client_id, kind, ino)?;
        self.delete_cf(RocksInodeStore::CF_COMMON, key)
    }

    pub fn set_locks(&mut self, id: i64, locks: &[FileLock]) -> CommonResult<()> {
        let key = RocksUtils::u8_i64_to_bytes(RocksInodeStore::PREFIX_LOCK, id);
        if locks.is_empty() {
            self.delete_cf(RocksInodeStore::CF_COMMON, key)
        } else {
            let value = MetadataCodec::encode(&locks.to_vec())?;
            self.put_cf(RocksInodeStore::CF_COMMON, key, value)
        }
    }

    pub fn write_inode(&mut self, inode: &InodeView) -> CommonResult<()> {
        let key = RocksUtils::i64_to_bytes(inode.id());
        let value = MetadataCodec::encode(inode)?;
        self.put_cf(RocksInodeStore::CF_INODES, key, value)
    }

    // Add an edge to identify the subordinate relationship between inodes
    pub fn add_child(
        &mut self,
        parent_id: i64,
        child_name: &str,
        child_id: i64,
    ) -> CommonResult<()> {
        let key = RocksUtils::i64_str_to_bytes(parent_id, child_name);
        let value = RocksUtils::i64_to_bytes(child_id);
        self.put_cf(RocksInodeStore::CF_EDGES, key, value)
    }

    pub fn delete_inode(&mut self, id: i64) -> CommonResult<()> {
        let key = RocksUtils::i64_to_bytes(id);
        self.delete_cf(RocksInodeStore::CF_INODES, key)
    }

    // Delete a subordinate relationship between an inode
    pub fn delete_child(&mut self, parent_id: i64, child_name: &str) -> CommonResult<()> {
        let key = RocksUtils::i64_str_to_bytes(parent_id, child_name);
        self.delete_cf(RocksInodeStore::CF_EDGES, key)
    }

    // Delete 1 block to store information
    pub fn delete_location(&mut self, id: i64, worker_id: u32) -> CommonResult<()> {
        let key = RocksUtils::i64_u32_to_bytes(id, worker_id);
        self.delete_cf(RocksInodeStore::CF_BLOCK, key)?;

        let key = RocksUtils::u32_i64_to_bytes(worker_id, id);
        self.delete_cf(RocksInodeStore::CF_LOCATION, key)
    }

    pub fn commit(self) -> CommonResult<()> {
        self.db.write_batch(self.batch)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use curvine_model::StorageType;
    use curvine_rocksdb::perf::{set_perf_stats, PerfContext, PerfMetric, PerfStatsLevel};
    use curvine_runtime::common::Utils;

    fn test_store(name: &str) -> RocksInodeStore {
        let conf = DBConf::new(Utils::test_sub_dir(format!(
            "{}-{}",
            name,
            Utils::rand_str(8)
        )));
        RocksInodeStore::new(conf, true).unwrap()
    }

    #[test]
    fn client_owner_keys_distinguish_long_ids_with_a_shared_prefix() {
        let store = test_store("client-owner-long-id");
        let base = "client-".repeat(50);
        let first = format!("{}-a", base);
        let second = format!("{}-b", base);

        store
            .add_client_owner(&first, OwnerKind::Writer, 11)
            .unwrap();
        store
            .add_client_owner(&second, OwnerKind::Writer, 22)
            .unwrap();

        assert_eq!(
            store.get_client_owners(&first).unwrap(),
            vec![(OwnerKind::Writer, 11)]
        );
        assert_eq!(
            store.get_client_owners(&second).unwrap(),
            vec![(OwnerKind::Writer, 22)]
        );

        let too_long = "x".repeat(u16::MAX as usize + 1);
        assert!(
            store
                .add_client_owner(&too_long, OwnerKind::Writer, 33)
                .is_err(),
            "a client id that cannot be length-prefixed must be rejected, not \
             silently truncated"
        );
    }

    #[test]
    fn reused_location_iterator_does_not_expand_corrupt_sst_scope() {
        use std::io::{Read, Seek, SeekFrom, Write};
        for compact in [false, true] {
            let mut conf = DBConf::new(Utils::test_sub_dir(format!(
                "location-corrupt-neighbor-{}",
                Utils::rand_str(8)
            )));
            conf.disable_block_cache = true;
            let store = RocksInodeStore::new(conf.clone(), true).unwrap();
            for id in [100, 5000, 10000] {
                let mut batch = store.new_batch();
                batch
                    .add_location(id, &BlockLocation::new(100, StorageType::Disk))
                    .unwrap();
                batch.commit().unwrap();
                store.db.flush(true).unwrap();
                if compact {
                    store.db.get_db().compact_range_cf(
                        store.db.cf(RocksInodeStore::CF_BLOCK).unwrap(),
                        Some(RocksUtils::i64_to_bytes(id)),
                        Some(RocksUtils::i64_to_bytes(id + 1)),
                    );
                }
            }
            // Keep the corrupt key in the iterator's range, but in a separate
            // SST from both requested prefixes.
            let bad_key = RocksUtils::i64_u32_to_bytes(5000, 100);
            let live = store.db.get_db().live_files().unwrap();
            let bad = live
                .iter()
                .find(|file| {
                    file.column_family_name == RocksInodeStore::CF_BLOCK
                        && file.start_key.as_deref() == Some(bad_key.as_slice())
                        && file.end_key.as_deref() == Some(bad_key.as_slice())
                })
                .unwrap();
            let bad_level = bad.level;
            if compact {
                assert!(bad_level > 0, "test must exercise a non-L0 SST");
            }
            let bad_path = store
                .db
                .get_db()
                .path()
                .join(bad.name.trim_start_matches('/'));
            drop(store);
            let mut file = std::fs::OpenOptions::new()
                .read(true)
                .write(true)
                .open(&bad_path)
                .unwrap();
            let mut byte = [0u8];
            file.read_exact(&mut byte).unwrap();
            byte[0] ^= 0x80;
            file.seek(SeekFrom::Start(0)).unwrap();
            file.write_all(&byte).unwrap();
            file.sync_all().unwrap();
            drop(file);
            let reopened = RocksInodeStore::new(conf, false).unwrap();
            assert!(
                reopened.get_locations(5000).is_err(),
                "fault must be detected"
            );
            let outside_a = reopened.get_locations(100);
            let outside_b = reopened.get_locations(101);
            let outside = reopened.get_locations_many([100, 101]);
            assert_eq!(
                outside.is_ok(),
                outside_a.is_ok() && outside_b.is_ok(),
                "corruption beyond the upper bound must preserve per-block error scope"
            );
            let a = reopened.get_locations(100);
            let b = reopened.get_locations(10000);
            let baseline_ok = a.is_ok() && b.is_ok();
            assert!(
                reopened.get_locations_many([100, 5000]).is_err(),
                "requested SST corruption must propagate"
            );
            LOCATION_FALLBACKS.with(|count| count.set(0));
            let candidate = reopened.get_locations_many([100, 10000]);
            assert_eq!(
                candidate.is_ok(),
                baseline_ok,
                "corruption between requested blocks must preserve per-block error scope"
            );
            if compact {
                assert!(baseline_ok, "compacted good SSTs must remain readable");
                assert!(
                    LOCATION_FALLBACKS.with(|count| count.get()) > 0,
                    "the in-range corrupt SST must exercise the per-block fallback"
                );
            }
            let workers = |list: &[BlockLocation]| {
                list.iter()
                    .map(|x| (x.worker_id, x.storage_type))
                    .collect::<Vec<_>>()
            };
            if let Ok(outside) = outside {
                assert_eq!(workers(&outside[&100]), workers(&outside_a.unwrap()));
                assert_eq!(workers(&outside[&101]), workers(&outside_b.unwrap()));
            }
            if let Ok(candidate) = candidate {
                assert_eq!(workers(&candidate[&100]), workers(&a.unwrap()));
                assert_eq!(workers(&candidate[&10000]), workers(&b.unwrap()));
            }
        }
    }

    #[test]
    fn reused_location_iterator_matches_prefix_queries() {
        let conf = DBConf::new(Utils::test_sub_dir(format!(
            "location-iterator-{}",
            Utils::rand_str(8)
        )));
        let store = RocksInodeStore::new(conf, true).unwrap();
        let stored = [i64::MIN, -42, -1, 0, 1, 8192, i64::MAX];
        let mut batch = store.new_batch();
        for (i, id) in stored.iter().enumerate() {
            batch
                .add_location(*id, &BlockLocation::new(100, StorageType::Ssd))
                .unwrap();
            if i % 2 == 0 {
                batch
                    .add_location(*id, &BlockLocation::new(101, StorageType::Disk))
                    .unwrap();
            }
        }
        batch.commit().unwrap();
        let requested = [8192, -42, -1, 2, i64::MAX, i64::MIN, 0, 1, 8192];
        for flush in [false, true] {
            if flush {
                store.db.flush(true).unwrap();
            }
            let actual = store.get_locations_many(requested).unwrap();
            for id in requested {
                let expected = store.get_locations(id).unwrap();
                let pairs = |v: &[BlockLocation]| {
                    v.iter()
                        .map(|x| (x.worker_id, x.storage_type))
                        .collect::<Vec<_>>()
                };
                assert_eq!(pairs(&actual[&id]), pairs(&expected));
            }
        }
        assert!(store.get_locations_many([]).unwrap().is_empty());
        store.delete_locations(100).unwrap();
        let actual = store.get_locations_many(requested).unwrap();
        for id in requested {
            let expected = store.get_locations(id).unwrap();
            assert_eq!(
                actual[&id].iter().map(|x| x.worker_id).collect::<Vec<_>>(),
                expected.iter().map(|x| x.worker_id).collect::<Vec<_>>()
            );
        }
        // Corrupt a requested value: the candidate must propagate decode failure.
        store
            .db
            .put_cf(
                RocksInodeStore::CF_BLOCK,
                RocksUtils::i64_u32_to_bytes(2, 101),
                [0xff],
            )
            .unwrap();
        assert!(store.get_locations(2).is_err());
        assert!(store.get_locations_many([2]).is_err());
    }

    #[test]
    fn reused_location_iterator_skips_no_trailing_tombstones() {
        let conf = DBConf::new(Utils::test_sub_dir(format!(
            "location-trailing-tombstones-{}",
            Utils::rand_str(8)
        )));
        let store = RocksInodeStore::new(conf, true).unwrap();
        let block_id = |inode: i64, seq: i64| (inode << 20) | seq;
        let requested = (0..4).map(|seq| block_id(1000, seq)).collect::<Vec<_>>();
        let mut batch = store.new_batch();
        for id in &requested {
            batch
                .add_location(*id, &BlockLocation::new(100, StorageType::Disk))
                .unwrap();
        }
        for seq in 0..1024 {
            batch
                .add_location(
                    block_id(1001, seq),
                    &BlockLocation::new(100, StorageType::Disk),
                )
                .unwrap();
        }
        batch
            .add_location(
                block_id(1002, 0),
                &BlockLocation::new(100, StorageType::Disk),
            )
            .unwrap();
        batch.commit().unwrap();
        let mut batch = store.new_batch();
        for seq in 0..1024 {
            batch.delete_location(block_id(1001, seq), 100).unwrap();
        }
        batch.commit().unwrap();

        set_perf_stats(PerfStatsLevel::EnableCount);
        let mut perf = PerfContext::default();
        perf.reset();
        let actual = store.get_locations_many(requested.iter().copied()).unwrap();
        let skipped = perf.metric(PerfMetric::InternalDeleteSkippedCount);
        set_perf_stats(PerfStatsLevel::Disable);

        assert_eq!(actual.len(), requested.len());
        for id in &requested {
            assert_eq!(actual[id].len(), 1);
        }
        assert_eq!(skipped, 0, "iterator walked past the requested blocks");
    }

    fn mount_info(id: u32, cv_path: &str) -> MountInfo {
        MountInfo {
            mount_id: id,
            cv_path: cv_path.to_string(),
            ufs_path: format!("file:///tmp/mount-{}", id),
            ..Default::default()
        }
    }

    #[test]
    fn is_mount_root_tracks_mountpoint_changes() {
        let store = test_store("mount-roots");

        assert!(!store.is_mount_root("/data/a").unwrap());
        store.add_mountpoint(7, &mount_info(7, "/data/a")).unwrap();
        assert!(store.is_mount_root("/data/a").unwrap());
        assert!(!store.is_mount_root("/data/b").unwrap());

        store.add_mountpoint(8, &mount_info(8, "/data/b")).unwrap();
        assert!(store.is_mount_root("/data/b").unwrap());
        store.remove_mountpoint(8).unwrap();
        assert!(!store.is_mount_root("/data/b").unwrap());
        assert!(store.is_mount_root("/data/a").unwrap());
    }

    fn mount_root_scans() -> usize {
        MOUNT_ROOT_SCANS.with(|count| count.get())
    }

    #[test]
    fn mount_root_cache_scans_once_until_a_mutation() {
        let store = test_store("mount-roots-scans");
        store.add_mountpoint(7, &mount_info(7, "/data/a")).unwrap();

        let scans = mount_root_scans();
        for _ in 0..3 {
            assert!(store.is_mount_root("/data/a").unwrap());
        }
        assert_eq!(
            mount_root_scans() - scans,
            1,
            "three lookups on a warm cache must not rescan the mount table"
        );

        // The invalidation on a mount mutation must force the next lookup to
        // see the new set, and the lookup must rebuild exactly once.
        let scans = mount_root_scans();
        store.add_mountpoint(8, &mount_info(8, "/data/b")).unwrap();
        assert!(store.is_mount_root("/data/b").unwrap());
        assert_eq!(
            mount_root_scans() - scans,
            1,
            "the first lookup after a mutation must rebuild the cache once"
        );
        let scans = mount_root_scans();
        assert!(store.is_mount_root("/data/a").unwrap());
        assert_eq!(
            mount_root_scans() - scans,
            0,
            "later lookups must reuse the rebuilt cache"
        );
    }

    #[test]
    fn concurrent_cold_lookups_build_the_mount_root_cache_once() {
        let store = test_store("mount-roots-cold");
        store.add_mountpoint(7, &mount_info(7, "/data/a")).unwrap();
        // Cold cache for the concurrent calls: the add above already cleared
        // it, so no lookup before the threads start.
        let scans_before = mount_root_scans();

        let total = std::thread::scope(|scope| {
            let handles: Vec<_> = (0..8)
                .map(|_| {
                    let store = &store;
                    scope.spawn(move || {
                        let local = MOUNT_ROOT_SCANS.with(|count| count.get());
                        assert!(store.is_mount_root("/data/a").unwrap());
                        MOUNT_ROOT_SCANS.with(|count| count.get() - local)
                    })
                })
                .collect();
            handles
                .into_iter()
                .map(|h| h.join().unwrap())
                .sum::<usize>()
        });

        assert_eq!(
            total, 1,
            "a cold cache must be built once, not once per concurrent reader"
        );
        assert_eq!(
            mount_root_scans() - scans_before,
            0,
            "the test thread must reuse the cache the workers built"
        );
    }

    #[test]
    fn a_mount_mutation_cannot_be_published_over_a_cold_build() {
        use std::sync::mpsc;
        use std::time::Duration;

        let store = test_store("mount-roots-race");
        store.add_mountpoint(7, &mount_info(7, "/data/a")).unwrap();
        let scans_before = mount_root_scans();

        let (scan_reached_tx, scan_reached_rx) = mpsc::channel();
        let (release_tx, release_rx) = mpsc::channel();

        std::thread::scope(|scope| {
            let store = &store;
            let lookup = scope.spawn(move || {
                MOUNT_ROOT_SCAN_HOOK.with(|hook| {
                    *hook.borrow_mut() = Some(Box::new(move || {
                        scan_reached_tx.send(()).unwrap();
                        release_rx.recv_timeout(Duration::from_secs(10)).unwrap();
                    }));
                });
                let found = store.is_mount_root("/data/a").unwrap();
                MOUNT_ROOT_SCAN_HOOK.with(|hook| *hook.borrow_mut() = None);
                found
            });

            scan_reached_rx
                .recv_timeout(Duration::from_secs(10))
                .expect("the cold lookup must reach the scan hook");

            let (mutation_done_tx, mutation_done_rx) = mpsc::channel();
            let mutation = scope.spawn(move || {
                store.add_mountpoint(8, &mount_info(8, "/data/b")).unwrap();
                mutation_done_tx.send(()).unwrap();
            });

            // The lookup has scanned {"/data/a"} and still holds the cache
            // write lock until it stores that set, so the mutation cannot
            // finish before the release below. With the scan moved outside the
            // lock the mutation would finish here and the lookup would then
            // republish the pre-mutation set over the invalidation.
            assert!(
                mutation_done_rx
                    .recv_timeout(Duration::from_millis(500))
                    .is_err(),
                "a mount mutation finished while a cold lookup was mid-build"
            );
            release_tx.send(()).unwrap();
            mutation_done_rx
                .recv_timeout(Duration::from_secs(10))
                .expect("the mutation must finish once the lookup stores its set");
            assert!(lookup.join().unwrap(), "the lookup must see /data/a");
            mutation.join().unwrap();
        });

        assert!(
            store.is_mount_root("/data/b").unwrap(),
            "a lookup after both operations must reflect the new mount table"
        );
        assert!(store.is_mount_root("/data/a").unwrap());
        assert_eq!(
            mount_root_scans() - scans_before,
            1,
            "the test thread's lookup must rebuild the invalidated cache once"
        );
    }
}
