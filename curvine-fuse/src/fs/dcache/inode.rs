//  Copyright 2025 OPPO.
//
//  Licensed under the Apache License, Version 2.0 (the "License");
//  you may not use this file except in compliance with the License.
//  You may obtain a copy of the License at
//
//      http://www.apache.org/licenses/LICENSE-2.0
//
//  Unless required by applicable law or agreed to in writing, software
//  distributed under the License is distributed on an "AS IS" BASIS,
//  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
//  See the License for the specific language governing permissions and
//  limitations under the License.

use crate::fs::dcache::{DirEntry, Lifecycle};
use crate::raw::fuse_abi::fuse_attr;
use crate::{err_fuse, FuseResult, FuseUtils, FUSE_PATH_SEPARATOR, FUSE_ROOT_ID};
use curvine_config::FuseConf;
use curvine_core_error::try_option_mut;
use curvine_model::{
    FileStatus, LocatedBlock, SetAttrOpts, SetAttrOptsBuilder, INTERNAL_CTIME_XATTR,
};
use curvine_runtime::common::LocalTime;
use serde::{Deserialize, Serialize};
use std::ops::{Deref, DerefMut};
use std::sync::atomic::{AtomicU64, Ordering};

/// Kernel lookup count. Atomic so a dcache-hit LOOKUP can bump it under the read lock.
/// Relaxed suffices: read-lock readers (e.g. `DirTree::evict_candidates`) only pre-filter,
/// and the eviction decision is taken under the write lock, where `DirTree::evict` rechecks it.
#[derive(Default, Debug, Deserialize, Serialize)]
#[serde(transparent)]
pub struct LookupCount(AtomicU64);

impl LookupCount {
    fn new(v: u64) -> Self {
        Self(AtomicU64::new(v))
    }

    fn get(&self) -> u64 {
        self.0.load(Ordering::Relaxed)
    }

    fn add(&self, v: u64) -> u64 {
        let prev = self
            .0
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |n| {
                Some(n.saturating_add(v))
            })
            .unwrap_or_else(|n| n);
        prev.saturating_add(v)
    }

    fn sub(&mut self, v: u64) -> u64 {
        let n = self.0.get_mut();
        *n = n.saturating_sub(v);
        *n
    }
}

impl Clone for LookupCount {
    fn clone(&self) -> Self {
        Self::new(self.get())
    }
}

/// Explicit times this mount keeps locally because the backend ignored a setattr.
///
/// An object store has no mtime/atime, so a caller that sets them (utimensat,
/// futimens, rsync/cp -p) only sees them from this mount's dcache. Storing the
/// override apart from `status` lets it survive a backend status refresh (for
/// example the RELEASE invalidation of an unwritten write handle) until the
/// metadata cache TTL expires.
#[derive(Default, Deserialize, Serialize, Clone, Copy, Debug, PartialEq, Eq)]
pub struct TimeOverride {
    pub mtime: Option<i64>,
    pub atime: Option<i64>,
    /// `LocalTime::mills()` after which the override no longer applies.
    pub expires_at: u64,
}

#[derive(Default, Deserialize, Serialize, Clone, Debug)]
pub struct Inode {
    pub ino: u64,
    pub parent: u64,
    pub name: String,

    pub status: FileStatus,
    pub locs: Option<Box<Vec<LocatedBlock>>>,

    pub lifecycle: Lifecycle,

    n_lookup: LookupCount,
    pub ref_ctr: u64,
    pub last_access: u64,

    /// Bumped every time the cached status is replaced by a fresher one.
    ///
    /// A status resolved from the backend is only applied when no fresher update
    /// landed while the query was in flight. Without it a stat that started
    /// before a writer committed its final length would overwrite that length
    /// with the pre-close snapshot (#2881).
    #[serde(default)]
    pub status_seq: u64,

    /// Set when a local writer committed a length but the object may not be
    /// published yet.
    ///
    /// A deferred create publishes at close, so for a moment the path exists in
    /// this mount's cache and not in the backend. Lookups inside that window are
    /// answered from the dcache while this is set; any backend status that lands
    /// afterwards clears it, because backend truth wins.
    #[serde(default)]
    pub published_pending: bool,

    pub dir: Option<Box<DirEntry>>,

    pub mark_delete: bool,

    /// Curvine-namespace path recorded at unlink time for a deferred delete.
    ///
    /// When unlink defers the backend delete to last-close (release), the
    /// dcache ancestors may be evicted by then, so the plain-name path cannot
    /// be reconstructed. Recording the exact path taken at unlink (which is
    /// protected by `lock_path`) gives release a stable, correct deletion
    /// target even after renames or evictions (#1395).
    #[serde(default)]
    pub deferred_delete_path: Option<String>,

    /// Master file id captured at unlink time alongside
    /// `deferred_delete_path`.
    ///
    /// `new_handle` overwrites `status.id` with the FUSE ino, so the master
    /// id must be captured explicitly. Release compares it against a fresh
    /// `stat` of the recorded path before falling back to a delete: a path
    /// can be reused after an ancestor rename, and deleting by path alone
    /// could remove an unrelated file (#1395).
    #[serde(default)]
    pub deferred_delete_master_id: Option<i64>,

    /// Master-side file id captured when this inode first entered the dcache,
    /// before `status.id` is overwritten with the local FUSE ino.
    ///
    /// Persisted with the dcache so the release-time deferred-delete identity
    /// check can compare a fresh `stat` of the recorded path against the
    /// originally unlinked file even after a FUSE restart (#1395).
    #[serde(default)]
    pub master_id: Option<i64>,

    /// Lower bound for `mtime`/`ctime` applied to backend status refreshes.
    ///
    /// A deferred unlink (last name of an open file) only updates the parent
    /// directory's times on the master when the last handle closes. Bumping the
    /// cached parent immediately keeps the POSIX-visible times correct; this
    /// floor keeps a refresh from the not-yet-updated master from moving them
    /// backwards.
    #[serde(default)]
    pub status_time_floor: Option<i64>,

    /// Explicit local mtime/atime override that outlives cache invalidations.
    ///
    /// Path-level and fd-level setattr both record it here; `update_status`,
    /// `fs_stat` and a mode-only SETATTR (chmod/chown) consult it until it
    /// expires, so a backend LastModified refresh cannot clobber it.
    #[serde(default)]
    pub time_override: Option<TimeOverride>,
}

impl Inode {
    pub fn new_root() -> Self {
        // Match master `AclFeature::DEFAULT_MODE` (0o777). A mode-0 placeholder would
        // fail-closed on every non-root path traverse that walks the mount root.
        let root_st = FileStatus {
            is_dir: true,
            name: FUSE_PATH_SEPARATOR.to_owned(),
            path: FUSE_PATH_SEPARATOR.to_owned(),
            nlink: 2,
            mode: 0o777,
            ..Default::default()
        };
        let dir = Some(Box::new(DirEntry::new()));
        Inode {
            ino: FUSE_ROOT_ID,
            parent: 0,
            name: FUSE_PATH_SEPARATOR.to_owned(),
            status: root_st,
            locs: None,
            lifecycle: Lifecycle::Invalid,
            n_lookup: LookupCount::new(0),
            ref_ctr: 0,
            last_access: LocalTime::mills(),
            dir,
            ..Default::default()
        }
    }

    // `n_lookup` is the initial kernel lookup count: 1 for real LOOKUP /
    // READDIRPLUS (kernel caches the child and will FORGET it), 0 for plain
    // READDIR (no kernel ref). `ref_ctr` is always 1 for the local dcache dentry.
    pub fn with_status(
        ino: u64,
        parent: u64,
        name: &str,
        mut status: FileStatus,
        n_lookup: u64,
    ) -> Self {
        let dir = if status.is_dir {
            Some(Box::new(DirEntry::new()))
        } else {
            None
        };

        // Capture the master-side id before overwriting with the FUSE ino.
        let master_id = status.id;
        status.id = ino as i64;
        Inode {
            ino,
            parent,
            name: name.to_owned(),
            status,
            locs: None,
            lifecycle: Lifecycle::Cached,
            n_lookup: LookupCount::new(n_lookup),
            ref_ctr: 1,
            last_access: LocalTime::mills(),
            dir,
            master_id: (master_id > 0).then_some(master_id),
            ..Default::default()
        }
    }

    /// Capture the master-side id before `status.id` is overwritten with the
    /// FUSE ino. Called from `update_status` when a backend status is applied
    /// (#1395).
    fn record_master_id(&mut self, backend_id: i64) {
        if self.master_id.is_none() && backend_id > 0 {
            self.master_id = Some(backend_id);
        }
    }

    pub fn clone_status(&self) -> FileStatus {
        let mut status = self.status.clone();
        status.name = self.name.clone();
        status
    }

    /// Bump the cached ctime (stored as the master-owned `INTERNAL_CTIME_XATTR`).
    ///
    /// Namespace mutations that rename over one of this inode's names update its
    /// ctime on the master; the cached status must agree or a stat served from
    /// the dcache reports the old value. We bump locally instead of invalidating
    /// because the canonical `(parent, name)` may point at the entry that was
    /// just replaced.
    pub fn bump_status_ctime(&mut self, time: i64) {
        self.status.x_attr.insert(
            curvine_model::INTERNAL_CTIME_XATTR.to_string(),
            time.to_le_bytes().to_vec(),
        );
    }

    /// Raise the cached mtime/ctime to at least `time`.
    fn raise_status_time(&mut self, time: i64) {
        if time > self.status.mtime {
            self.status.mtime = time;
        }
        if time > self.status.ctime() {
            self.status.x_attr.insert(
                INTERNAL_CTIME_XATTR.to_string(),
                time.to_le_bytes().to_vec(),
            );
        }
    }

    /// Bump the cached directory times for a namespace change the master will
    /// only apply later (deferred unlink), and keep them monotonic across
    /// subsequent status refreshes.
    pub fn bump_dir_times(&mut self, time: i64) {
        self.status_time_floor = Some(self.status_time_floor.map_or(time, |f| f.max(time)));
        self.raise_status_time(time);
    }

    /// Apply the deferred-namespace time floor to a status that is about to be
    /// returned to the kernel (cache-miss path included).
    pub fn apply_time_floor(&self, status: &mut FileStatus) {
        let Some(floor) = self.status_time_floor else {
            return;
        };
        if status.mtime < floor {
            status.mtime = floor;
        }
        if status.ctime() < floor {
            status.x_attr.insert(
                INTERNAL_CTIME_XATTR.to_string(),
                floor.to_le_bytes().to_vec(),
            );
        }
    }

    /// Drop the floor, e.g. when the caller explicitly sets the mtime.
    pub fn clear_time_floor(&mut self) {
        self.status_time_floor = None;
    }

    /// The still-valid explicit time override at `now`, if any.
    pub fn active_time_override(&self, now: u64) -> Option<TimeOverride> {
        self.time_override.filter(|ov| ov.expires_at >= now)
    }

    /// Record explicit times a backend-ignored setattr requested.
    ///
    /// Only fields present in the request are replaced (UTIME_OMIT leaves the
    /// other time as it was); a stale override is discarded first. The expiry
    /// is anchored to the setattr time so a later status refresh cannot extend
    /// it.
    pub fn set_time_override(
        &mut self,
        mtime: Option<i64>,
        atime: Option<i64>,
        now: u64,
        ttl: u64,
    ) {
        if mtime.is_none() && atime.is_none() {
            return;
        }
        let mut next = self.active_time_override(now).unwrap_or_default();
        if mtime.is_some() {
            next.mtime = mtime;
        }
        if atime.is_some() {
            next.atime = atime;
        }
        next.expires_at = now.saturating_add(ttl);
        self.time_override = Some(next);
    }

    /// Overlay the active explicit time override onto a status.
    pub fn apply_time_override(&self, status: &mut FileStatus, now: u64) {
        let Some(ov) = self.active_time_override(now) else {
            return;
        };
        if let Some(mtime) = ov.mtime {
            status.mtime = mtime;
        }
        if let Some(atime) = ov.atime {
            status.atime = atime;
        }
    }

    /// Record the length and mtime a writer committed at close.
    ///
    /// The writer knows exactly how many bytes it made durable, so the inode can
    /// answer `stat` from the dcache instead of re-reading the backend. On a
    /// cache-mode mount that read is a UFS HEAD round trip, and until it happens
    /// the kernel keeps serving the create-time size of 0 for the whole attr
    /// timeout.
    pub fn commit_written_len(&mut self, len: i64, mtime: i64) {
        // The writer's committed time now owns mtime (a write after futimens
        // advances it; an explicit futimens after the last write is already
        // folded into `mtime`), so a stale override must not outlive it.
        self.time_override = None;
        self.status.len = len;
        self.status.is_complete = true;
        if mtime > self.status.mtime {
            self.status.mtime = mtime;
        }
        self.lifecycle = Lifecycle::Cached;
        self.last_access = LocalTime::mills();
        self.status_seq = self.status_seq.saturating_add(1);
        // The object appears when RELEASE completes; until a backend status says
        // otherwise, answer lookups from this mount's cache.
        self.published_pending = true;
    }

    pub fn update_dirty_len(&mut self, len: i64) -> FuseResult<()> {
        if self.is_dirty() && !self.is_dir {
            self.len = len;
            self.mtime = LocalTime::mills() as i64;
            Ok(())
        } else {
            Ok(())
        }
    }

    pub fn is_deleted(&self) -> bool {
        self.mark_delete && self.nlink <= 1
    }

    pub fn update_status(&mut self, mut status: FileStatus) {
        if self.is_dirty() {
            return;
        }

        let now = LocalTime::mills();
        if self.time_override.is_some_and(|ov| ov.expires_at < now) {
            self.time_override = None;
        }
        self.apply_time_override(&mut status, now);

        if status.is_dir {
            let needs_fresh_dir = self.dir.is_none() || !self.status.is_dir;
            if needs_fresh_dir {
                let _ = self.dir.replace(Box::new(DirEntry::new()));
            }
        } else {
            let _ = self.dir.take();
        }

        // The incoming status still carries the master-side id (callers pass
        // backend statuses; the local FUSE ino is re-stamped below). Capture
        // it once for the release-time deferred-delete identity check (#1395).
        self.record_master_id(status.id);
        status.id = self.ino as i64;
        // Deferred delete: the master entry still reports nlink 1 until the
        // last handle closes, but POSIX requires the unlinked file to report 0.
        // Preserve the local count across status refreshes (e.g. SETATTR on an
        // open fd after unlink) instead of resurrecting the master's value.
        let deferred_nlink = self.mark_delete.then_some(self.status.nlink);
        let backend_mtime = status.mtime;
        let backend_ctime = status.ctime();
        self.status = status;
        if let Some(nlink) = deferred_nlink {
            self.status.nlink = nlink;
        }
        if let Some(floor) = self.status_time_floor {
            if backend_mtime >= floor && backend_ctime >= floor {
                // The master has caught up with the deferred namespace change.
                self.status_time_floor = None;
            } else {
                self.raise_status_time(floor);
            }
        }

        self.lifecycle = Lifecycle::Cached;
        self.last_access = LocalTime::mills();
        self.status_seq = self.status_seq.saturating_add(1);
        self.published_pending = false;
    }

    pub fn invalid_cache(&mut self) {
        if matches!(self.lifecycle, Lifecycle::Cached) {
            self.lifecycle = Lifecycle::Invalid;
            // A resolve that started before this invalidation must not
            // re-publish the pre-invalidation status as a fresh one.
            self.status_seq = self.status_seq.saturating_add(1);
        }
    }

    pub fn is_root(&self) -> bool {
        self.ino == FUSE_ROOT_ID
    }

    pub fn n_lookup(&self) -> u64 {
        self.n_lookup.get()
    }

    pub fn add_lookup(&self, v: u64) -> u64 {
        self.n_lookup.add(v)
    }

    pub fn sub_lookup(&mut self, v: u64) -> u64 {
        self.n_lookup.sub(v)
    }

    pub fn add_ref(&mut self, v: u64) -> u64 {
        self.ref_ctr = self.ref_ctr.saturating_add(v);
        self.ref_ctr
    }

    pub fn sub_ref(&mut self, v: u64) -> u64 {
        self.ref_ctr = self.ref_ctr.saturating_sub(v);
        self.ref_ctr
    }

    pub fn should_unref(&self) -> bool {
        self.n_lookup() == 0 && self.ref_ctr == 0 && !self.is_root()
    }

    pub fn is_unlinked(&self) -> bool {
        // `ref_ctr == 0` means the dcache dropped every dentry. `mark_delete`
        // covers the deferred-delete window: the last name is gone but the
        // kernel still holds the nodeid for open files, and POSIX requires
        // fstat to report nlink 0 there even though the master entry (and its
        // nlink=1) only disappears at last close.
        !self.is_root() && (self.ref_ctr == 0 || self.mark_delete)
    }

    pub fn sub_link(&mut self, v: u32) {
        self.status.nlink = self.status.nlink.saturating_sub(v);
    }

    pub fn add_link(&mut self, v: u32) {
        self.status.nlink = self.status.nlink.saturating_add(v);
    }

    pub fn ensure_dir_empty(&self) -> FuseResult<()> {
        if !self.is_dir {
            return Ok(());
        }
        let Some(dir) = self.dir.as_ref() else {
            return err_fuse!(libc::EIO, "directory inode {} missing DirEntry", self.ino);
        };
        if !dir.children.is_empty() {
            return err_fuse!(
                libc::ENOTEMPTY,
                "directory inode {} still has cached children",
                self.ino
            );
        }
        Ok(())
    }

    pub fn can_evict(&self, ttl: u64) -> bool {
        // The kernel may continue issuing requests by nodeid until it balances
        // every LOOKUP/READDIRPLUS reference with FORGET.
        !self.is_root()
            // A failed deferred delete must remain observable until cleanup
            // succeeds or reports that the backend entry is already absent.
            && !self.mark_delete
            && self.n_lookup() == 0
            && self.last_access + ttl < LocalTime::mills()
            && self.dir.as_ref().is_none_or(|d| d.children.is_empty())
    }

    pub fn remove_child(&mut self, name: &str) {
        if let Some(dir) = &mut self.dir {
            dir.remove_child(name);
        }
    }

    pub fn is_dirty(&self) -> bool {
        matches!(self.lifecycle, Lifecycle::Dirty)
    }

    pub fn cache_valid(&self, ttl: u64) -> bool {
        let now = LocalTime::mills();
        match self.lifecycle {
            Lifecycle::Cached => {
                self.last_access + ttl >= now
                    && self.time_override.is_none_or(|ov| ov.expires_at >= now)
            }
            Lifecycle::Dirty => true,
            Lifecycle::Invalid => false,
        }
    }

    pub fn dir_scan_valid(&self, ttl: u64) -> bool {
        let Some(dir) = &self.dir else { return false };
        dir.scan_complete && self.last_access + ttl >= LocalTime::mills()
    }

    pub fn mark_dirty(&mut self) -> FuseResult<()> {
        if self.is_dir {
            let dir = try_option_mut!(self.dir);
            dir.scan_complete = true;
        } else {
            self.lifecycle = Lifecycle::Dirty;
        }
        Ok(())
    }

    pub fn dirty_set_attr(&mut self, opts: SetAttrOpts) -> FuseResult<FileStatus> {
        if !self.is_dirty() {
            return err_fuse!(libc::EIO, "inode {} is not dirty", self.ino);
        }

        if let Some(mtime) = opts.mtime {
            self.mtime = mtime;
        }

        if let Some(atime) = opts.atime {
            self.atime = atime;
        }

        if let Some(mode) = opts.mode {
            self.mode = mode;
        }

        if let Some(owner) = opts.owner {
            self.owner = owner;
        }

        if let Some(group) = opts.group {
            self.group = group;
        }

        self.x_attr.extend(opts.add_x_attr);
        self.x_attr.retain(|k, _| !opts.remove_x_attr.contains(k));

        Ok(self.status.clone())
    }

    pub fn to_attr(&self, conf: &FuseConf) -> FuseResult<fuse_attr> {
        FuseUtils::status_to_attr(conf, &self.status)
    }

    pub fn to_set_opts(&self) -> SetAttrOpts {
        let mut builder = SetAttrOptsBuilder::new()
            .mode(self.mode)
            .owner(self.owner.to_owned())
            .group(self.group.to_owned())
            .mtime(self.mtime)
            .atime(self.atime);

        for (k, v) in self.x_attr.iter() {
            builder = builder.add_x_attr(k.to_owned(), v.to_owned());
        }

        builder.build()
    }
}

impl Deref for Inode {
    type Target = FileStatus;

    fn deref(&self) -> &Self::Target {
        &self.status
    }
}

impl DerefMut for Inode {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.status
    }
}

#[cfg(test)]
mod tests {
    use super::Inode;
    use curvine_model::FileStatus;
    use curvine_runtime::common::LocalTime;

    #[test]
    fn n_lookup_serializes_as_plain_number() {
        let inode = Inode::with_status(7, 1, "f", FileStatus::default(), 3);
        inode.add_lookup(2);

        let json = serde_json::to_value(&inode).unwrap();
        assert_eq!(json["n_lookup"], serde_json::json!(5));

        let restored: Inode = serde_json::from_value(json).unwrap();
        assert_eq!(restored.n_lookup(), 5);
        assert_eq!(restored.clone().n_lookup(), 5);
    }

    /// The writer has seen every byte, so its length must win over whatever the
    /// backend last reported (on a cache-mode mount that is still the 0 the
    /// CREATE reply carried, and the kernel caches it for `attr_timeout`).
    #[test]
    fn commit_written_len_updates_status_and_caches_it() {
        let mut inode = Inode::with_status(
            7,
            1,
            "f",
            FileStatus {
                len: 0,
                mtime: 100,
                is_complete: false,
                ..Default::default()
            },
            0,
        );
        inode.invalid_cache();

        inode.commit_written_len(50_000, 200);

        assert_eq!(inode.status.len, 50_000);
        assert_eq!(inode.status.mtime, 200);
        assert!(inode.status.is_complete);
        assert!(
            inode.cache_valid(0),
            "the committed status must be servable"
        );
    }

    /// A commit marks the length as locally known but not yet published, so
    /// lookups inside the publish window can be answered from the dcache.
    /// Backend truth clears it.
    #[test]
    fn commit_marks_unpublished_and_backend_status_clears_it() {
        let mut inode = Inode::with_status(7, 1, "f", FileStatus::default(), 0);

        inode.commit_written_len(4096, 10);
        assert!(inode.published_pending);

        inode.update_status(FileStatus {
            len: 4096,
            ..Default::default()
        });
        assert!(!inode.published_pending);
    }

    /// An older mtime from a racy second writer must not roll the timestamp back.
    #[test]
    fn commit_written_len_keeps_a_newer_mtime() {
        let mut inode = Inode::with_status(
            7,
            1,
            "f",
            FileStatus {
                mtime: 500,
                ..Default::default()
            },
            0,
        );

        inode.commit_written_len(10, 400);

        assert_eq!(inode.status.mtime, 500);
        assert_eq!(inode.status.len, 10);
    }

    /// A backend-ignored setattr records mtime and atime independently (one
    /// `UTIME_OMIT` must not clear the other), the override expires at its
    /// deadline, and a committed write drops it so the write time wins.
    #[test]
    fn time_override_merges_fields_expires_and_resets_on_commit() {
        let mut inode = Inode::with_status(7, 1, "f", FileStatus::default(), 0);
        inode.status.mtime = 100;
        inode.status.atime = 200;
        let now = LocalTime::mills();
        let ttl = 60_000;

        inode.set_time_override(Some(1_000), None, now, ttl);
        let mut status = FileStatus {
            mtime: 100,
            atime: 200,
            ..Default::default()
        };
        inode.apply_time_override(&mut status, now);
        assert_eq!((status.mtime, status.atime), (1_000, 200));

        inode.set_time_override(None, Some(2_000), now + 1, ttl);
        let ov = inode.active_time_override(now + 1).unwrap();
        assert_eq!((ov.mtime, ov.atime), (Some(1_000), Some(2_000)));
        assert_eq!(ov.expires_at, now + 1 + ttl);

        let mut status = FileStatus {
            mtime: 100,
            atime: 200,
            ..Default::default()
        };
        inode.apply_time_override(&mut status, now + 1 + ttl + 1);
        assert_eq!(
            (status.mtime, status.atime),
            (100, 200),
            "an expired override must not be applied"
        );

        inode.set_time_override(Some(3_000), Some(4_000), now, ttl);
        inode.commit_written_len(10, 5_000);
        assert!(inode.time_override.is_none());
        assert_eq!(inode.status.mtime, 5_000);
        assert_eq!(inode.status.len, 10);
    }

    fn status_with_nlink(nlink: u32) -> FileStatus {
        FileStatus {
            nlink,
            ..Default::default()
        }
    }

    /// `sub_link`/`add_link` are the only writers of the cached link count.
    #[test]
    fn link_helpers_track_status_nlink() {
        let mut inode = Inode::with_status(7, 1, "f", status_with_nlink(2), 1);

        inode.sub_link(1);
        assert_eq!(inode.clone_status().nlink, 1);

        inode.add_link(1);
        assert_eq!(inode.clone_status().nlink, 2);
    }

    /// A status refresh after a deferred unlink (SETATTR/GETATTR on the open fd
    /// still runs after `unlink`) must not resurrect the master's nlink=1.
    /// `ref_ctr > 0` keeps the inode addressable by nodeid for the open file.
    #[test]
    fn status_refresh_preserves_deferred_unlink_nlink() {
        let mut inode = Inode::with_status(7, 1, "f", status_with_nlink(1), 1);
        inode.add_ref(1);
        inode.mark_delete = true;
        inode.sub_link(1);
        assert_eq!(inode.clone_status().nlink, 0);

        inode.update_status(status_with_nlink(1));

        assert_eq!(inode.clone_status().nlink, 0);
        assert!(inode.is_unlinked());
    }

    fn dir_status(mtime: i64) -> FileStatus {
        FileStatus {
            is_dir: true,
            mtime,
            ..Default::default()
        }
    }

    /// A deferred unlink bumps the parent's cached times before the master does
    /// (last close); a later status refresh must not move them backwards.
    #[test]
    fn deferred_dir_times_survive_status_refresh() {
        let mut inode = Inode::with_status(9, 1, "d", dir_status(1_000), 1);

        inode.bump_dir_times(2_000);

        let bumped = inode.clone_status();
        assert_eq!(bumped.mtime, 2_000);
        assert_eq!(bumped.ctime(), 2_000);

        inode.update_status(dir_status(1_000));

        let after = inode.clone_status();
        assert_eq!(after.mtime, 2_000);
        assert_eq!(after.ctime(), 2_000);
    }

    #[test]
    fn time_floor_applies_to_backend_status_until_cleared() {
        let mut inode = Inode::with_status(9, 1, "d", dir_status(1_000), 1);
        inode.bump_dir_times(2_000);

        let mut backend = dir_status(1_000);
        inode.apply_time_floor(&mut backend);
        assert_eq!(backend.mtime, 2_000);
        assert_eq!(backend.ctime(), 2_000);

        inode.clear_time_floor();
        let mut fresh = dir_status(1_000);
        inode.apply_time_floor(&mut fresh);
        assert_eq!(fresh.mtime, 1_000);
    }

    /// Once the master applies the deferred change, the floor must drop so a
    /// later backend status (or an explicit past utimensat) is not overridden.
    #[test]
    fn time_floor_clears_once_backend_catches_up() {
        let mut inode = Inode::with_status(9, 1, "d", dir_status(1_000), 1);
        inode.bump_dir_times(2_000);

        inode.update_status(dir_status(3_000));

        assert_eq!(inode.clone_status().mtime, 3_000);
        assert_eq!(inode.status_time_floor, None);
    }

    #[test]
    fn bump_status_ctime_updates_cached_ctime() {
        let mut inode = Inode::with_status(7, 1, "f", status_with_nlink(1), 1);
        let before = inode.clone_status().ctime();

        inode.bump_status_ctime(before + 1_000);

        assert_eq!(inode.clone_status().ctime(), before + 1_000);
    }
}
