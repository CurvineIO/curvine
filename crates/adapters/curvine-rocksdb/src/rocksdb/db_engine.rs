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

use crate::rocksdb::{DBConf, DBConfExt, RocksUtils};
use curvine_core_error::{err_box, try_err, CommonResult};
use curvine_runtime::common::{FileUtils, Utils};
use log::{info, warn};
use rocksdb::checkpoint::Checkpoint;
use rocksdb::properties;
use rocksdb::statistics::Ticker;
use rocksdb::*;
use std::collections::HashMap;

pub type KVBytes = (Box<[u8]>, Box<[u8]>);

pub struct DBEngine {
    db: DB,
    write_opt: WriteOptions,
    conf: DBConf,
}

impl DBEngine {
    pub fn new(conf: DBConf, format: bool) -> CommonResult<Self> {
        // Do you need to retry formatting? If format is true, the directory will be deleted.
        Self::format(format, &conf)?;

        let db_opt = conf.create_db_opts();
        let write_opt = conf.create_write_opt();
        let cfs = conf.get_cf_with_opts();
        let db = try_err!(DB::open_cf_with_opts(&db_opt, &conf.data_dir, cfs));
        info!(
            "Create rocksdb success, format: {}, conf: {:?}",
            format, conf
        );
        Ok(Self {
            db,
            write_opt,
            conf,
        })
    }

    pub fn from_dir<T: AsRef<str>>(dir: T, format: bool) -> CommonResult<Self> {
        let conf = DBConf::new(dir);
        Self::new(conf, format)
    }

    /// Open an existing database without write access.
    ///
    /// A read-write open is never side-effect free: it may create column
    /// families, replay the WAL into level-0 files and schedule a compaction,
    /// all of which rewrite the directory. A read-only handle does none of that
    /// (WAL recovery happens in memory), which is what an offline tool needs to
    /// guarantee that its input stays untouched.
    ///
    /// `conf.family_list` must name every family the database contains.
    pub fn open_read_only(conf: DBConf) -> CommonResult<Self> {
        let db_opt = conf.create_db_opts();
        let write_opt = conf.create_write_opt();
        let cfs = conf.family_list.iter().map(|name| name.as_str());
        let db = try_err!(DB::open_cf_for_read_only(
            &db_opt,
            &conf.data_dir,
            cfs,
            false
        ));
        Ok(Self {
            db,
            write_opt,
            conf,
        })
    }

    /// Column families present in the database at `dir`.
    ///
    /// `create_db_opts` opens exactly the families it is given, and RocksDB
    /// refuses to open a database unless every family it contains is listed, so
    /// a caller that has to carry an unlisted family over must ask first.
    pub fn list_cf<T: AsRef<std::path::Path>>(dir: T) -> CommonResult<Vec<String>> {
        let cfs = try_err!(DB::list_cf(&Options::default(), dir));
        Ok(cfs)
    }

    pub fn restore<T: AsRef<str>>(&mut self, checkpoint: T) -> CommonResult<()> {
        self.restore_skipping(checkpoint, &[])
    }

    /// Restore the database from a checkpoint, leaving entries named in `skip`
    /// out of the rebuilt database directory. A snapshot directory can carry
    /// payload files (e.g. the journal entries a snapshot still owes to the UFS
    /// replayer) that are not part of the RocksDB checkpoint.
    pub fn restore_skipping<T: AsRef<str>>(
        &mut self,
        checkpoint: T,
        skip: &[&str],
    ) -> CommonResult<()> {
        let db_path = self.conf.data_dir.clone();
        let db_opt = self.conf.create_db_opts();
        let cfs = self.conf.get_cf_with_opts();
        let checkpoint = checkpoint.as_ref();

        // The database points to a temporary directory while we prepare the restore.
        let tmp_path = Utils::temp_file();
        self.db = try_err!(DB::open(&db_opt, &tmp_path));
        // Remove the original database directory before linking the checkpoint.
        FileUtils::delete_path(&db_path, true)?;

        try_err!(RocksUtils::link_dir_skipping(checkpoint, &db_path, skip));
        self.db = try_err!(DB::open_cf_with_opts(&db_opt, &db_path, cfs));

        // Now that self.db points to the restored DB and the temporary DB handle is dropped,
        // it is safe to delete the temporary directory. Propagate any deletion error.
        FileUtils::delete_path(&tmp_path, true)?;

        Ok(())
    }

    // Get a reference to the column family.
    pub fn cf(&self, name: &str) -> CommonResult<&ColumnFamily> {
        match self.db.cf_handle(name) {
            Some(v) => Ok(v),
            None => err_box!("cf {} not exists", name),
        }
    }

    pub fn put_cf<K, V>(&self, cf: &str, key: K, value: V) -> CommonResult<()>
    where
        K: AsRef<[u8]>,
        V: AsRef<[u8]>,
    {
        let cf = self.cf(cf)?;
        try_err!(self.db.put_cf_opt(cf, key, value, &self.write_opt));
        Ok(())
    }

    pub fn put<K, V>(&self, key: K, value: V) -> CommonResult<()>
    where
        K: AsRef<[u8]>,
        V: AsRef<[u8]>,
    {
        try_err!(self.db.put_opt(key, value, &self.write_opt));
        Ok(())
    }

    pub fn get_cf<K>(&self, cf: &str, key: K) -> CommonResult<Option<Vec<u8>>>
    where
        K: AsRef<[u8]>,
    {
        let cf = self.cf(cf)?;
        let cf_bytes = try_err!(self.db.get_cf(cf, key));
        Ok(cf_bytes)
    }

    pub fn batched_multi_get_cf<'a, K, I>(
        &'a self,
        cf: &str,
        keys: I,
        sorted_input: bool,
    ) -> CommonResult<Vec<Result<Option<DBPinnableSlice<'a>>, Error>>>
    where
        K: AsRef<[u8]> + 'a + ?Sized,
        I: IntoIterator<Item = &'a K>,
    {
        let cf = self.cf(cf)?;
        Ok(self.db.batched_multi_get_cf(cf, keys, sorted_input))
    }

    pub fn get<K>(&self, key: K) -> CommonResult<Option<Vec<u8>>>
    where
        K: AsRef<[u8]>,
    {
        let bytes = try_err!(self.db.get(key));
        Ok(bytes)
    }

    // Delete data.
    pub fn delete_cf<K>(&self, cf: &str, key: K) -> CommonResult<()>
    where
        K: AsRef<[u8]>,
    {
        let cf = self.cf(cf)?;
        try_err!(self.db.delete_cf_opt(cf, key, &self.write_opt));
        Ok(())
    }

    pub fn delete<K>(&self, key: K) -> CommonResult<()>
    where
        K: AsRef<[u8]>,
    {
        try_err!(self.db.delete_opt(key, &self.write_opt));
        Ok(())
    }

    // Scan a column family
    // Note: If the mem table is of hash type, then the method cannot obtain data. It needs to set set_total_order_seek to true
    pub fn scan(&self, cf: &str) -> CommonResult<RocksIterator<'_>> {
        let opt = self.conf.create_read_opt();
        let cf = self.cf(cf)?;

        let mode = IteratorMode::Start;
        let iter = self.db.iterator_cf_opt(cf, opt, mode);
        Ok(RocksIterator { inner: iter })
    }

    // Describe the data in the specified key range of column families.
    // If the mem table is of hash type, then the method may not get the correct data. It needs to set set_total_order_seek to true
    pub fn range_scan<K>(&self, cf: &str, start: K, end: K) -> CommonResult<RocksIterator<'_>>
    where
        K: AsRef<[u8]>,
    {
        let mut opt = self.conf.create_read_opt();
        opt.set_iterate_lower_bound(start.as_ref());
        opt.set_iterate_upper_bound(end.as_ref());

        let cf = self.cf(cf)?;
        let mode = IteratorMode::From(start.as_ref(), Direction::Forward);
        let iter = self.db.iterator_cf_opt(cf, opt, mode);
        Ok(RocksIterator { inner: iter })
    }

    // Prefix matcher.
    // lower_bound: key contains.
    // upper_bound: key + 1, not included.
    pub fn prefix_scan<K>(&self, cf: &str, key: K) -> CommonResult<RocksIterator<'_>>
    where
        K: AsRef<[u8]>,
    {
        let mut opt = self.conf.create_read_opt();
        opt.set_prefix_same_as_start(true);

        let start = key.as_ref();
        let end = RocksUtils::calculate_end_bytes(start);
        opt.set_iterate_lower_bound(start);
        opt.set_iterate_upper_bound(end);

        let cf = self.cf(cf)?;
        let mode = IteratorMode::From(start, Direction::Forward);
        let iter = self.db.iterator_cf_opt(cf, opt, mode);
        Ok(RocksIterator { inner: iter })
    }

    pub fn iter_cf_opt<'a: 'b, 'b>(
        &'a self,
        cf: &str,
    ) -> CommonResult<DBIteratorWithThreadMode<'b, DB>> {
        let cf = self.cf(cf)?;
        let opt = self.conf.create_iterator_opt();
        let iter = self.db.iterator_cf_opt(cf, opt, IteratorMode::Start);
        Ok(iter)
    }

    /// Full-CF scan with bulk-scan ReadOptions (total_order_seek + fill_cache(false)
    /// + 64 MiB readahead).  Use for one-shot bulk loads such as snapshot restore.
    pub fn bulk_scan<'a: 'b, 'b>(
        &'a self,
        cf: &str,
    ) -> CommonResult<DBIteratorWithThreadMode<'b, DB>> {
        let cf = self.cf(cf)?;
        let opt = self.conf.create_bulk_scan_opt();
        let iter = self.db.iterator_cf_opt(cf, opt, IteratorMode::Start);
        Ok(iter)
    }

    /// [`Self::bulk_scan`] over `[start, end)` (`end = None`: to the last key),
    /// so several threads can each read one slice of a column family.
    pub fn bulk_scan_range<'a: 'b, 'b>(
        &'a self,
        cf: &str,
        start: &[u8],
        end: Option<&[u8]>,
    ) -> CommonResult<DBIteratorWithThreadMode<'b, DB>> {
        let cf = self.cf(cf)?;
        let mut opt = self.conf.create_bulk_scan_opt();
        if let Some(end) = end {
            opt.set_iterate_upper_bound(end);
        }
        let mode = IteratorMode::From(start, Direction::Forward);
        Ok(self.db.iterator_cf_opt(cf, opt, mode))
    }

    /// First and last key of a column family (as a key pair), `None` when it
    /// is empty.
    pub fn key_bounds(&self, cf: &str) -> CommonResult<Option<KVBytes>> {
        let cf = self.cf(cf)?;
        let first = self.db.iterator_cf(cf, IteratorMode::Start).next();
        let last = self.db.iterator_cf(cf, IteratorMode::End).next();
        match (first, last) {
            (Some(first), Some(last)) => Ok(Some((try_err!(first).0, try_err!(last).0))),
            _ => Ok(None),
        }
    }

    pub fn get_db(&self) -> &DB {
        &self.db
    }

    /// A consistent point-in-time read view of every column family.
    pub fn read_snapshot(&self) -> DbReadSnapshot<'_> {
        DbReadSnapshot {
            snapshot: self.db.snapshot(),
            db: &self.db,
            conf: &self.conf,
        }
    }

    pub fn get_db_path(&self) -> &str {
        &self.conf.data_dir
    }

    /// Create a checkpoint and return its directory.
    ///
    /// With WAL disabled the database is SST-only, so RocksDB's default
    /// checkpoint API flushes the memtables itself. With WAL enabled the
    /// checkpoint carries the WAL files and `log_size_for_flush = u64::MAX`
    /// skips that flush; the WAL is replayed when the checkpoint is restored.
    pub fn create_checkpoint(&self, id: u64) -> CommonResult<String> {
        let checkpoint_path = self.get_checkpoint_path(id);
        let existed = FileUtils::exists(&checkpoint_path);

        if existed {
            warn!(
                "checkpoint directory already exists, will be deleted and recreated: {}, id: {}",
                checkpoint_path, id
            );
            FileUtils::delete_path(&checkpoint_path, true)?;
        }

        FileUtils::create_parent_dir(&checkpoint_path, true)?;
        let checkpoint = try_err!(Checkpoint::new(&self.db));
        if self.conf.disable_wal {
            try_err!(checkpoint.create_checkpoint(&checkpoint_path));
        } else {
            try_err!(checkpoint.create_checkpoint_with_log_size(&checkpoint_path, u64::MAX));
        }

        info!(
            "created checkpoint successfully, id: {}, path: {}, existed_before: {}",
            id, checkpoint_path, existed
        );

        Ok(checkpoint_path)
    }

    // Whether to recreate a database. Delete the previous directory and create a new directory.
    fn format(format: bool, conf: &DBConf) -> CommonResult<()> {
        let base_dir = &conf.base_dir;
        if format && FileUtils::exists(base_dir) {
            FileUtils::delete_path(base_dir, true)?;
            info!("Delete(format) exists db path {:?}", base_dir)
        }

        FileUtils::create_dir(base_dir, true)?;

        Ok(())
    }

    pub fn db(&self) -> &DB {
        &self.db
    }

    pub fn flush_mem(&self, sync: bool) -> CommonResult<()> {
        let mut opts = FlushOptions::default();
        opts.set_wait(sync);
        let cfs = self
            .conf
            .family_list
            .iter()
            .map(|cf| self.cf(cf))
            .collect::<CommonResult<Vec<_>>>()?;
        self.db.flush_cfs_opt(&cfs, &opts)?;
        Ok(())
    }

    pub fn flush_wal(&self, sync: bool) -> CommonResult<()> {
        self.db.flush_wal(sync)?;
        Ok(())
    }

    pub fn flush(&self, sync: bool) -> CommonResult<()> {
        if !self.conf.disable_wal {
            self.flush_wal(sync)?;
        }
        self.flush_mem(sync)?;
        Ok(())
    }

    pub fn write_batch(&self, batch: WriteBatchWithTransaction<false>) -> CommonResult<()> {
        try_err!(self.db.write_opt(batch, &self.write_opt));
        Ok(())
    }

    // Delete all data with the specified prefix.
    pub fn prefix_delete<K>(&self, cf: &str, prefix: K) -> CommonResult<()>
    where
        K: AsRef<[u8]>,
    {
        let cf = self.cf(cf)?;
        let start = prefix.as_ref();
        let end = RocksUtils::calculate_end_bytes(start);

        self.db.delete_range_cf(cf, start, &end)?;
        Ok(())
    }

    pub fn multi_get_cf<'a, K, I>(&self, cf: &str, keys: I) -> CommonResult<Vec<Vec<u8>>>
    where
        K: AsRef<[u8]> + 'a,
        I: IntoIterator<Item = &'a K>,
    {
        let cf = self.cf(cf)?;
        let mut res = Vec::with_capacity(16);

        let keys_iter = keys.into_iter().map(|x| (cf, x));
        let multi = self.db.multi_get_cf(keys_iter);

        for item in multi {
            let value_bytes = try_err!(item);
            if let Some(v) = value_bytes {
                res.push(v)
            }
        }

        Ok(res)
    }

    pub fn get_checkpoint_path(&self, id: u64) -> String {
        format!("{}/ck-{}", self.conf.checkpoint_dir, id)
    }

    /// RocksDB statistics (memory, compaction/flush pressure, snapshots, versions), as `HashMap<metric key, value>`.
    ///
    /// **Key naming** (`.` in property names becomes `_`)
    /// - **DB scope**: `db_{name.replace('.', '_')}`, e.g. `db_rocksdb_block-cache-usage`.
    /// - **CF scope**: `cf_{cf_name}_{name.replace('.', '_')}`, e.g. `cf_inodes_rocksdb_cur-size-all-mem-tables`.
    ///
    /// **`db_*` vs real “whole DB” semantics**
    ///
    /// Values under `db_*` are read with `DB::property_int_value` (RocksDB C API **without** a column-family
    /// handle). For several int properties—including `rocksdb.size-all-mem-tables` and
    /// `rocksdb.estimate-table-readers-mem`—that path reports metrics for the **default column family only**,
    /// **not** the sum over all column families. Example: `db_rocksdb_size-all-mem-tables` can be tiny while
    /// `cf_inodes_rocksdb_size-all-mem-tables` is large. For **memtable** and **table-reader** totals on a
    /// multi-CF database, **sum the corresponding `cf_*` keys** across your column families (and do **not**
    /// add those `db_*` keys on top).
    ///
    /// **Shared block cache** properties (`block-cache-*`) are typically **DB-wide**; `db_*` is appropriate there.
    ///
    /// **Units** (properties not listed below are usually **bytes**)
    /// - **Counts**: `rocksdb.num-immutable-mem-table`, `rocksdb.num-snapshots`, `rocksdb.num-live-versions`,
    ///   `rocksdb.num-running-flushes`, `rocksdb.num-running-compactions`, `rocksdb.num-files-at-level0`,
    ///   `rocksdb.estimate-num-keys`.
    /// - **0/1 flags**: `rocksdb.compaction-pending`, `rocksdb.mem-table-flush-pending`, `rocksdb.is-write-stopped`.
    /// - **Rate**: `rocksdb.actual-delayed-write-rate` is **bytes per second**.
    /// - **Time**: `rocksdb.oldest-snapshot-time` is **Unix seconds** (may be 0 when no snapshot, depending on RocksDB version).
    ///
    /// **DB-level metrics (via `property_int_value`; mostly shared cache + process-wide counters)**
    ///
    /// | Property suffix | Meaning |
    /// |-----------------|---------|
    /// | `rocksdb.block-cache-capacity` | Block cache **configured capacity** (bytes), not current usage. |
    /// | `rocksdb.block-cache-usage` | Block cache **current usage** (bytes), hot read-path cache. |
    /// | `rocksdb.block-cache-pinned-usage` | Bytes of **pinned** entries in the block cache. |
    /// | `rocksdb.size-all-mem-tables` | **Default CF only** when exposed as `db_*` (see note above); memtable bytes for that CF. |
    /// | `rocksdb.estimate-table-readers-mem` | **Default CF only** when exposed as `db_*`; use `cf_*` sum for all CFs. |
    ///
    /// **DB-level metrics (compaction / flush in flight)**
    ///
    /// | Property suffix | Meaning |
    /// |-----------------|---------|
    /// | `rocksdb.num-running-flushes` | Number of **flushes** currently running. |
    /// | `rocksdb.num-running-compactions` | Number of **compactions** currently running. |
    ///
    /// **DB-level metrics (snapshots, whole DB)**
    ///
    /// | Property suffix | Meaning |
    /// |-----------------|---------|
    /// | `rocksdb.num-snapshots` | Unreleased **Snapshot** count (holding snapshots pins old SSTs). |
    /// | `rocksdb.oldest-snapshot-time` | **Unix timestamp (seconds)** of the oldest snapshot. |
    ///
    /// **DB-level metrics (write stalls)**
    ///
    /// | Property suffix | Meaning |
    /// |-----------------|---------|
    /// | `rocksdb.actual-delayed-write-rate` | Rate (bytes/s) writes are throttled to while delayed; **0** when writes are not delayed. |
    /// | `rocksdb.is-write-stopped` | Whether writes are **stopped** (**0/1**), e.g. after L0 reached `level0_stop_writes_trigger`. |
    ///
    /// **CF-level metrics (per column family)**
    ///
    /// | Property suffix | Meaning |
    /// |-----------------|---------|
    /// | `rocksdb.cur-size-all-mem-tables` | This CF: active + unflushed immutable memtables (bytes). |
    /// | `rocksdb.cur-size-active-mem-table` | This CF: **active** memtable size (bytes). |
    /// | `rocksdb.size-all-mem-tables` | This CF: memtable size including pinned immutable (bytes). |
    /// | `rocksdb.num-immutable-mem-table` | This CF: count of unflushed **immutable** memtables (not bytes). |
    /// | `rocksdb.estimate-table-readers-mem` | This CF: estimated table reader memory (bytes). |
    ///
    /// **CF-level metrics (compaction / flush pressure)**
    ///
    /// | Property suffix | Meaning |
    /// |-----------------|---------|
    /// | `rocksdb.compaction-pending` | Whether compaction is pending (**0/1**). |
    /// | `rocksdb.mem-table-flush-pending` | Whether memtable flush is pending (**0/1**). |
    /// | `rocksdb.estimate-pending-compaction-bytes` | Estimated bytes to rewrite for pending compaction (level-style, **bytes**). |
    /// | `rocksdb.num-files-at-level0` | Number of **L0** SST files; writes slow down at `level0_slowdown_writes_trigger` and stop at `level0_stop_writes_trigger`. |
    ///
    /// **CF-level metrics (on-disk size)**
    ///
    /// | Property suffix | Meaning |
    /// |-----------------|---------|
    /// | `rocksdb.total-sst-files-size` | Size of **all** SST files of this CF, including obsolete files not deleted yet (bytes). |
    /// | `rocksdb.estimate-num-keys` | **Estimated** number of keys in this CF (memtables and SST files; deletes and overwrites make it approximate). |
    ///
    /// **CF-level metrics (versions / long-lived readers)**
    ///
    /// | Property suffix | Meaning |
    /// |-----------------|---------|
    /// | `rocksdb.num-live-versions` | Number of **live Version** structs; high values often correlate with unreleased iterators, snapshots, or unfinished compactions. |
    ///
    /// **Approximate “RocksDB internal accounted memory” (bytes, not process RSS)**
    ///
    /// Use **three parts** (do **not** use `db_rocksdb_size-all-mem-tables` / `db_rocksdb_estimate-table-readers-mem`
    /// for multi-CF totals—they track **default CF only**; see `db_*` note above):
    ///
    /// 1. **Block cache (once, DB-wide):** `db_rocksdb_block-cache-usage`.
    /// 2. **Memtables (sum all CFs):** add every `cf_{cf}_rocksdb_size-all-mem-tables` (same property as
    ///    `rocksdb.size-all-mem-tables` per column family).
    /// 3. **Table readers (sum all CFs):** add every `cf_{cf}_rocksdb_estimate-table-readers-mem`.
    ///
    /// **Do not** add `block-cache-pinned-usage` on top of `block-cache-usage` (pinned is usually part of usage);
    /// **do not** treat `block-cache-capacity` as used bytes. **Do not** add both `db_*` and `cf_*` memtable
    /// or table-reader figures for the same scope.
    ///
    /// This sum is a coarse RocksDB-internal estimate; it **excludes** WAL, OS page cache, etc., and **does not equal** process memory in `top`/`ps`.
    ///
    /// **Additional keys (this method only)**
    ///
    /// - `db_rocksdb_block_cache_hit_count` / `db_rocksdb_block_cache_miss_count` / `db_rocksdb_block_cache_hit_rate_ppm`:
    ///   from `rocksdb.options-statistics` (needs `enable_statistics` in `create_db_opts`). Hit rate is
    ///   `hit / (hit + miss)` scaled to **parts per million** (0–1_000_000); if both are zero, ppm is 0.
    /// - `db_rocksdb_stall_micros`: cumulative time (microseconds) writes were delayed or stopped by write
    ///   stalls, from the `rocksdb.stall.micros` ticker of `rocksdb.options-statistics`. Like the block cache
    ///   keys it needs `enable_statistics`; without it the key is absent.
    pub fn get_rocksdb_metrics(&self) -> CommonResult<HashMap<String, u64>> {
        let mut info = HashMap::new();

        // DB scope: block cache; default-CF memtable/table-reader ints (see doc); flush/compaction; snapshots.
        let db_keys = vec![
            properties::BLOCK_CACHE_CAPACITY,
            properties::BLOCK_CACHE_USAGE,
            properties::BLOCK_CACHE_PINNED_USAGE,
            properties::SIZE_ALL_MEM_TABLES,
            properties::ESTIMATE_TABLE_READERS_MEM,
            properties::NUM_RUNNING_FLUSHES,
            properties::NUM_RUNNING_COMPACTIONS,
            properties::NUM_SNAPSHOTS,
            properties::OLDEST_SNAPSHOT_TIME,
            properties::ACTUAL_DELAYED_WRITE_RATE,
            properties::IS_WRITE_STOPPED,
        ];
        for key in db_keys {
            if let Some(value) = self.db.property_int_value(key)? {
                info.insert(format!("db_{}", key.as_str().replace(".", "_")), value);
            }
        }

        // CF scope: memtables, immutables, table readers; compaction/flush backlog; live versions;
        // L0 backlog, SST size and key count.
        let num_files_at_level0 = properties::num_files_at_level(0);
        let cf_keys = vec![
            properties::CUR_SIZE_ALL_MEM_TABLES,
            properties::CUR_SIZE_ACTIVE_MEM_TABLE,
            properties::SIZE_ALL_MEM_TABLES,
            properties::NUM_IMMUTABLE_MEM_TABLE,
            properties::ESTIMATE_TABLE_READERS_MEM,
            properties::COMPACTION_PENDING,
            properties::MEM_TABLE_FLUSH_PENDING,
            properties::ESTIMATE_PENDING_COMPACTION_BYTES,
            properties::NUM_LIVE_VERSIONS,
            &*num_files_at_level0,
            properties::TOTAL_SST_FILES_SIZE,
            properties::ESTIMATE_NUM_KEYS,
        ];

        for cf_name in &self.conf.family_list {
            if let Some(cf) = self.db.cf_handle(cf_name) {
                for &key in &cf_keys {
                    if let Some(value) = self.db.property_int_value_cf(cf, key)? {
                        info.insert(
                            format!("cf_{}_{}", cf_name, key.as_str().replace(".", "_")),
                            value,
                        );
                    }
                }
            }
        }

        // Requires `Options::enable_statistics()` (set in `DBConf::create_db_opts`).
        if let Some(stats) = try_err!(self.db.property_value(properties::OPTIONS_STATISTICS)) {
            let hit = Self::parse_statistics_ticker_u64(&stats, Ticker::BlockCacheHit.name())
                .unwrap_or(0);
            let miss = Self::parse_statistics_ticker_u64(&stats, Ticker::BlockCacheMiss.name())
                .unwrap_or(0);
            info.insert("db_rocksdb_block_cache_hit_count".to_string(), hit);
            info.insert("db_rocksdb_block_cache_miss_count".to_string(), miss);
            let denom = hit.saturating_add(miss);
            let ppm = hit
                .saturating_mul(1_000_000)
                .checked_div(denom)
                .unwrap_or(0);
            info.insert("db_rocksdb_block_cache_hit_rate_ppm".to_string(), ppm);
            let stall =
                Self::parse_statistics_ticker_u64(&stats, Ticker::StallMicros.name()).unwrap_or(0);
            info.insert("db_rocksdb_stall_micros".to_string(), stall);
        }

        Ok(info)
    }

    fn parse_statistics_ticker_u64(stats: &str, ticker_name: &str) -> Option<u64> {
        const SUFFIX: &str = " COUNT : ";
        for line in stats.lines() {
            if let Some((name, rest)) = line.split_once(SUFFIX) {
                if name == ticker_name {
                    return rest.trim().parse().ok();
                }
            }
        }
        None
    }

    pub fn conf(&self) -> &DBConf {
        &self.conf
    }
}

/// Point-in-time read view over every column family of a `DBEngine`.
pub struct DbReadSnapshot<'a> {
    snapshot: SnapshotWithThreadMode<'a, DB>,
    db: &'a DB,
    conf: &'a DBConf,
}

impl<'a> DbReadSnapshot<'a> {
    /// Full-CF scan within this snapshot using bulk-scan ReadOptions
    /// (`total_order_seek(true)` + `fill_cache(false)` + 64 MiB readahead).
    pub fn bulk_scan(&self, cf: &str) -> CommonResult<RocksIterator<'_>> {
        let cf = self.cf(cf)?;
        let mut opt = self.conf.create_bulk_scan_opt();
        opt.set_snapshot(&self.snapshot);
        let iter = self.snapshot.iterator_cf_opt(cf, opt, IteratorMode::Start);
        Ok(RocksIterator { inner: iter })
    }

    /// Return live SST end keys and entry counts as partitioning hints. Files
    /// can overlap or change while a snapshot is held, so callers must use
    /// unbounded outer ranges and never depend on these hints for correctness.
    pub fn live_file_end_keys(&self, cf: &str) -> CommonResult<Vec<(Vec<u8>, u64)>> {
        self.cf(cf)?;
        let files = try_err!(self.db.live_files());
        Ok(files
            .into_iter()
            .filter(|file| file.column_family_name == cf && file.num_entries > 0)
            .filter_map(|file| file.end_key.map(|key| (key, file.num_entries)))
            .collect())
    }

    /// Bulk scan restricted to a half-open key range within this snapshot.
    /// Ranges from a single snapshot can be scanned concurrently; concatenating
    /// them in range order reproduces the full scan order.
    pub fn bulk_scan_range(
        &self,
        cf: &str,
        start: &[u8],
        end: Option<&[u8]>,
    ) -> CommonResult<RocksIterator<'_>> {
        let cf = self.cf(cf)?;
        let mut opt = self.conf.create_bulk_scan_opt();
        opt.set_snapshot(&self.snapshot);
        opt.set_iterate_lower_bound(start.to_vec());
        if let Some(end) = end {
            opt.set_iterate_upper_bound(end.to_vec());
        }
        let iter = self.snapshot.iterator_cf_opt(cf, opt, IteratorMode::Start);
        Ok(RocksIterator { inner: iter })
    }

    /// Point read within this snapshot.
    pub fn get_cf<K: AsRef<[u8]>>(&self, cf: &str, key: K) -> CommonResult<Option<Vec<u8>>> {
        let cf = self.cf(cf)?;
        let bytes = try_err!(self.snapshot.get_cf(cf, key));
        Ok(bytes)
    }

    /// Read unsorted keys in input order, pinned to this scan's sequence number.
    pub fn batched_multi_get_cf<K: AsRef<[u8]>>(
        &self,
        cf: &str,
        keys: &[K],
    ) -> CommonResult<Vec<Result<Option<DBPinnableSlice<'_>>, Error>>> {
        let mut opt = self.conf.create_read_opt();
        opt.set_snapshot(&self.snapshot);
        Ok(self
            .db
            .batched_multi_get_cf_opt(self.cf(cf)?, keys, false, &opt))
    }

    /// Prefix scan within this snapshot.
    pub fn prefix_scan<K: AsRef<[u8]>>(&self, cf: &str, key: K) -> CommonResult<RocksIterator<'_>> {
        let mut opt = self.conf.create_read_opt();
        opt.set_prefix_same_as_start(true);

        let start = key.as_ref();
        let end = RocksUtils::calculate_end_bytes(start);
        opt.set_iterate_lower_bound(start);
        opt.set_iterate_upper_bound(end);
        opt.set_snapshot(&self.snapshot);

        let cf = self.cf(cf)?;
        let mode = IteratorMode::From(start, Direction::Forward);
        let iter = self.snapshot.iterator_cf_opt(cf, opt, mode);
        Ok(RocksIterator { inner: iter })
    }

    fn cf(&self, name: &str) -> CommonResult<&ColumnFamily> {
        match self.db.cf_handle(name) {
            Some(v) => Ok(v),
            None => err_box!("cf {} not exists", name),
        }
    }
}

pub struct RocksIterator<'a> {
    inner: DBIteratorWithThreadMode<'a, DB>,
}

impl Iterator for RocksIterator<'_> {
    type Item = Result<KVBytes, Error>;

    fn next(&mut self) -> Option<Self::Item> {
        self.inner.next()
    }
}

#[cfg(test)]
mod tests {
    use super::DBEngine;
    use crate::rocksdb::DBConf;
    use curvine_core_error::CommonResult;
    use curvine_runtime::common::Utils;
    use rocksdb::statistics::Ticker;

    #[test]
    fn checkpoint_with_wal_restores_unflushed_writes() -> CommonResult<()> {
        let dir = Utils::test_sub_dir(format!("db-engine-wal-{}", Utils::rand_str(8)));
        let conf = DBConf::new(&dir).set_disable_wal(false);
        let mut db = DBEngine::new(conf, true)?;
        db.put(b"wal-key", b"wal-value")?;

        let checkpoint = db.create_checkpoint(1)?;
        let has_wal = std::fs::read_dir(&checkpoint)?
            .filter_map(|e| e.ok())
            .any(|entry| entry.file_name().to_string_lossy().ends_with(".log"));
        assert!(
            has_wal,
            "WAL-enabled checkpoint must carry a WAL file: {}",
            checkpoint
        );

        db.restore(&checkpoint)?;
        assert_eq!(
            db.get(b"wal-key")?,
            Some(b"wal-value".to_vec()),
            "unflushed writes must survive restore through WAL replay"
        );
        Ok(())
    }

    #[test]
    fn parse_statistics_ticker_reads_stall_micros() {
        let stats = "rocksdb.block.cache.hit COUNT : 7\n\
                     rocksdb.stall.micros COUNT : 1234\n\
                     rocksdb.db.get.micros P50 : 1.000000 P95 : 2.000000 COUNT : 3 SUM : 4\n";

        assert_eq!(
            DBEngine::parse_statistics_ticker_u64(stats, Ticker::StallMicros.name()),
            Some(1234)
        );
        assert_eq!(
            DBEngine::parse_statistics_ticker_u64(stats, Ticker::BlockCacheMiss.name()),
            None
        );
    }
}
