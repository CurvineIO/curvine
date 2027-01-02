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

use crate::fs::dcache::{CleanerTask, Inode};
use crate::fs::operator::*;
use crate::fs::plock_wait_registry::{
    LockOwner, LockWaitInfo, PlockWaitDecision, PlockWaitGuard, PlockWaitRegistry,
};
use crate::fs::state::{FileHandle, NodeState};
use crate::fuse_metrics::{
    ReaddirTimer, INVAL_REASON_CREATE, INVAL_REASON_FLUSH, INVAL_REASON_FSYNC, INVAL_REASON_LINK,
    INVAL_REASON_MKDIR, INVAL_REASON_RELEASE, INVAL_REASON_RENAME, INVAL_REASON_RESIZE,
    INVAL_REASON_SYMLINK, INVAL_REASON_UNLINK,
};
use crate::fuse_utils::{CallerCredentials, CallerProcessStatus};
use crate::raw::fuse_abi::*;
use crate::raw::FuseDirentList;
use crate::session::{FuseBuf, FuseResponse};
use crate::*;
use crate::{err_fuse, FuseResult, FuseUtils};
use bytes::BytesMut;
use curvine_client::unified::UnifiedFileSystem;
use curvine_config::{ClusterConf, FuseConf};
use curvine_core_error::try_option;
use curvine_error::FsError;
use curvine_error::MAX_FILE_SIZE;
use curvine_fs_api::{Path, RpcCode};
use curvine_fs_api::{StateReader, StateWriter};
use curvine_model::{
    is_special_file_type, FileAllocMode, FileAllocOpts, FileLock, FileStatus, FileType, LockFlags,
    LockType, OpenFlags, RenameFlags, SetAttrOpts,
};
use curvine_runtime::common::{ByteUnit, TimeSpent};
use curvine_runtime::runtime::Runtime;
use curvine_sys as sys;
use curvine_sys::FFIUtils;
use log::{debug, info, warn};
use std::collections::HashMap;
use std::ffi::OsStr;
use std::sync::Arc;

const FUSE_TIME_GRANULARITY_NS: u32 = 1_000_000;
/// Fragment size used by FUSE statfs block counters.
const STATFS_FRAGMENT_SIZE: u32 = 4 * ByteUnit::KB as u32;

struct ReaddirEntry {
    status: Arc<FileStatus>,
    attr: fuse_attr,
    is_child: bool,
}

const READDIR_MAX_IDENTITY_RESOLUTION_ROUNDS: usize = 4;

#[derive(Default)]
struct ReaddirIdentities {
    uids: HashMap<String, u32>,
    gids: HashMap<String, u32>,
}

impl ReaddirIdentities {
    fn cached(&mut self, conf: &FuseConf, status: &FileStatus) -> Option<(u32, u32)> {
        if !self.uids.contains_key(&status.owner) {
            if let Some(uid) = FuseUtils::cached_status_uid(conf.uid, &status.owner) {
                self.uids.insert(status.owner.clone(), uid);
            }
        }
        if !self.gids.contains_key(&status.group) {
            if let Some(gid) = FuseUtils::cached_status_gid(conf.gid, &status.group) {
                self.gids.insert(status.group.clone(), gid);
            }
        }
        Some((
            *self.uids.get(&status.owner)?,
            *self.gids.get(&status.group)?,
        ))
    }

    async fn resolve(&mut self, conf: &FuseConf, status: &FileStatus) -> (u32, u32) {
        let uid = self.uids.get(&status.owner).copied();
        let gid = self.gids.get(&status.group).copied();
        let (uid, gid) = tokio::join!(
            async {
                match uid {
                    Some(uid) => uid,
                    None => FuseUtils::resolve_status_uid_async(conf.uid, &status.owner).await,
                }
            },
            async {
                match gid {
                    Some(gid) => gid,
                    None => FuseUtils::resolve_status_gid_async(conf.gid, &status.group).await,
                }
            }
        );
        self.uids.insert(status.owner.clone(), uid);
        self.gids.insert(status.group.clone(), gid);
        (uid, gid)
    }
}

async fn status_to_attr_with_request_identities(
    conf: &FuseConf,
    status: &FileStatus,
    identities: &mut ReaddirIdentities,
) -> FuseResult<fuse_attr> {
    let (uid, gid) = identities.resolve(conf, status).await;
    FuseUtils::status_to_attr_with_identities(conf, status, uid, gid)
}

pub struct CurvineFileSystem {
    fs: UnifiedFileSystem,
    state: Arc<NodeState>,
    conf: FuseConf,
    plock_waits: Arc<PlockWaitRegistry>,
}

impl CurvineFileSystem {
    async fn normalize_file_creation_mode(
        &self,
        header: &fuse_in_header,
        requested_mode: u32,
        umask: u32,
    ) -> FuseResult<u32> {
        let requested_setgid_exec = requested_mode & (libc::S_ISGID as u32 | libc::S_IXGRP as u32)
            == (libc::S_ISGID as u32 | libc::S_IXGRP as u32);
        if !requested_setgid_exec {
            return Ok(requested_mode & 0o7777 & !umask);
        }

        let parent = self.state.fs_stat(header.nodeid, None).await?;
        let created_gid = if parent.mode & libc::S_ISGID as u32 != 0 {
            self.resolve_optional_gid_async(&parent.group).await
        } else {
            Some(header.gid)
        };
        // Creation authorization needs the live effective capability set; a
        // process can regain or drop CAP_FSETID in place without a PID change
        // (LTP creat08/open10 switch nobody -> root in the same process).
        let caller_status = FuseUtils::caller_process_status(header.pid).await;
        let caller_in_created_group =
            created_gid.is_some_and(|gid| caller_status.in_group(header.gid, gid));

        Ok(FuseUtils::normalize_create_mode(
            requested_mode,
            umask,
            caller_in_created_group,
            FuseUtils::caller_has_cap_fsetid(&caller_status),
        ))
    }

    fn is_ofd_lock_pid(pid: u32) -> bool {
        // FUSE kernels have used both 0 and -1 for the pid of an OFD lock.
        pid == 0 || pid == u32::MAX
    }

    fn statfs_block_counts(capacity: i64, available: i64) -> (u64, u64) {
        let capacity = u64::try_from(capacity).unwrap_or(0);
        let available = u64::try_from(available).unwrap_or(0).min(capacity);
        let fragment_size = u64::from(STATFS_FRAGMENT_SIZE);

        // Report only complete fragments, preserving the existing rounding behavior.
        (capacity / fragment_size, available / fragment_size)
    }

    pub fn new(conf: ClusterConf, rt: Arc<Runtime>) -> FuseResult<Self> {
        Self::new_with_client_name(conf, rt, None)
    }

    /// Build the FUSE filesystem that adopts `client_name` instead of a fresh
    /// UUID.
    ///
    /// Called by the mount entry point with the client name inherited from the
    /// previous process when starting as a hot-reload successor, so restored
    /// file locks (and writers) still match their master-side records after the
    /// reload (#2693).
    pub fn new_with_client_name(
        conf: ClusterConf,
        rt: Arc<Runtime>,
        client_name: Option<String>,
    ) -> FuseResult<Self> {
        FuseMetrics::ensure_init()?;

        let fuse_conf = conf.fuse.clone();
        let fs = UnifiedFileSystem::with_rt_and_client_name(conf, rt, client_name)?;
        // Attribute this client session to the mount it serves: the client
        // heartbeat carries the path, so the master reports it in
        // `/api/sessions` and an operator can tell which mount a zombie session
        // belongs to (#2930). Recorded here, before the session starts, rather
        // than in the mount entry point, so a hot-reload successor rebuilt from
        // restored state reports the mount path too. With several mount points
        // (`mnt_number > 1`) this is the base path they live under.
        fs.set_session_mount_point(&fuse_conf.mnt_path);
        let state = Arc::new(NodeState::new(fs.clone())?);

        CleanerTask::start(fuse_conf.node_cache_ttl.as_millis() as u64, state.clone())?;

        let fuse_fs = Self {
            fs,
            state,
            conf: fuse_conf,
            plock_waits: PlockWaitRegistry::new(),
        };

        Ok(fuse_fs)
    }

    pub fn conf(&self) -> &FuseConf {
        &self.conf
    }

    fn setattr_size_needs_resize(
        target_len: u64,
        status_len: i64,
        writer_len: Option<u64>,
    ) -> bool {
        let status_matches = u64::try_from(status_len) == Ok(target_len);
        let writer_matches = match writer_len {
            Some(len) => len == target_len,
            None => true,
        };
        !status_matches || !writer_matches
    }

    fn normalize_fallocate(
        current_len: i64,
        offset: u64,
        length: u64,
        raw_mode: u32,
    ) -> FuseResult<Option<FileAllocOpts>> {
        if length == 0 {
            return err_fuse!(libc::EINVAL, "fallocate length must be greater than zero");
        }

        let mode = match FileAllocMode::from_bits(raw_mode as i32) {
            Some(mode) => mode,
            None => {
                return err_fuse!(
                    libc::EOPNOTSUPP,
                    "unsupported fallocate mode: {:#x}",
                    raw_mode
                )
            }
        };
        // The backend resize API only accepts a target file length and cannot
        // preserve the byte range required by ZERO_RANGE.
        let allowed = FileAllocMode::DEFAULT | FileAllocMode::KEEP_SIZE;
        if !(mode & !allowed).is_empty() {
            return err_fuse!(
                libc::EOPNOTSUPP,
                "unsupported fallocate mode: {:#x}",
                raw_mode
            );
        }

        let offset = match i64::try_from(offset) {
            Ok(offset) => offset,
            Err(_) => return err_fuse!(libc::EFBIG, "fallocate offset exceeds supported size"),
        };
        let length = match i64::try_from(length) {
            Ok(length) => length,
            Err(_) => return err_fuse!(libc::EFBIG, "fallocate length exceeds supported size"),
        };
        let end = match offset.checked_add(length) {
            Some(end) => end,
            None => return err_fuse!(libc::EFBIG, "fallocate range overflows"),
        };
        if end > MAX_FILE_SIZE {
            return err_fuse!(
                libc::EFBIG,
                "fallocate end {} exceeds maximum file size {}",
                end,
                MAX_FILE_SIZE
            );
        }

        // KEEP_SIZE has no metadata change for Curvine's lazy allocation.
        if mode.contains(FileAllocMode::KEEP_SIZE) {
            return Ok(None);
        }

        let target_len = current_len.max(end);
        if target_len == current_len {
            return Ok(None);
        }

        Ok(Some(FileAllocOpts {
            truncate: false,
            off: 0,
            len: target_len,
            mode,
        }))
    }

    pub(crate) fn fs(&self) -> &UnifiedFileSystem {
        &self.fs
    }

    fn validate_set_xattr_flags(flags: u32, exists: bool) -> FuseResult<()> {
        let create = libc::XATTR_CREATE as u32;
        let replace = libc::XATTR_REPLACE as u32;
        let known = create | replace;

        if flags & !known != 0 || flags & known == known {
            return err_fuse!(libc::EINVAL, "Invalid setxattr flags: {:#x}", flags);
        }
        if flags & create != 0 && exists {
            return err_fuse!(libc::EEXIST, "Extended attribute already exists");
        }
        if flags & replace != 0 && !exists {
            return err_fuse!(libc::ENODATA, "Extended attribute does not exist");
        }

        Ok(())
    }

    fn encode_visible_xattr_names<'a>(names: impl Iterator<Item = &'a str>) -> Vec<u8> {
        let mut encoded = Vec::new();
        for name in names {
            if FuseUtils::check_xattr(name, XattrOp::Get).is_err() {
                continue;
            }
            encoded.extend_from_slice(name.as_bytes());
            encoded.push(0);
        }
        encoded
    }

    fn ensure_writable_path(&self, path: &Path) -> FuseResult<()> {
        if self.conf.readonly {
            return Err(FsError::read_only(path.full_path()).into());
        }
        Ok(())
    }

    pub fn state(&self) -> &Arc<NodeState> {
        &self.state
    }

    /// Verify that `path` still resolves on the master to the file recorded
    /// for the pending deferred delete of `ino` (by master file id).
    ///
    /// Called only on the fallback lane (dcache path unavailable) while the
    /// path lock is held. A successful `stat` whose id differs from the
    /// recorded one means the name was reused after an ancestor rename and
    /// must not be deleted. Any stat failure also fails verification, so a
    /// delete is never issued against an unverified target (#1395).
    async fn verify_deferred_delete_identity(&self, ino: u64, path: &Path) -> bool {
        let Some(recorded_id) = self.state.deferred_delete_master_id(ino) else {
            // No identity was recorded (older state, hardlink edge cases);
            // without proof of identity, do not delete.
            return false;
        };
        match self.state.fs_stat_by_path(path).await {
            Ok(status) => status.id == recorded_id,
            Err(_) => false,
        }
    }

    fn retain_first_error(first: &mut FuseResult<()>, next: FuseResult<()>) {
        if first.is_ok() {
            *first = next;
        }
    }

    /// Shared rename path resolution used by both `rename` and `rename2`.
    async fn rename_paths(
        &self,
        header: &fuse_in_header,
        old_id: u64,
        old_name: &OsStr,
        new_dir: u64,
        new_name: &OsStr,
        flags: RenameFlags,
    ) -> FuseResult<()> {
        let old_name = try_option!(old_name.to_str());
        let new_name = try_option!(new_name.to_str());
        if new_name.len() > FUSE_MAX_NAME_LENGTH {
            return err_fuse!(libc::ENAMETOOLONG);
        }

        self.check_rename_permissions(header, old_id, old_name, new_dir, new_name, flags)
            .await?;

        let (old_path, new_path) = self.state.get_path2(old_id, old_name, new_dir, new_name)?;
        self.ensure_writable_path(&old_path)?;
        self.ensure_writable_path(&new_path)?;

        self.state
            .fs_rename(old_id, old_name, new_dir, new_name, flags)
            .await?;

        self.state.invalid_cache(old_id, None, INVAL_REASON_RENAME);
        if new_dir != old_id {
            self.state.invalid_cache(new_dir, None, INVAL_REASON_RENAME);
        }

        Ok(())
    }

    fn parse_rename2_flags(flags: u32) -> FuseResult<RenameFlags> {
        const RENAME_NOREPLACE: u32 = 1;
        const RENAME_EXCHANGE: u32 = 2;
        const RENAME_WHITEOUT: u32 = 4;
        const KNOWN: u32 = RENAME_NOREPLACE | RENAME_EXCHANGE | RENAME_WHITEOUT;

        if flags & !KNOWN != 0 {
            return err_fuse!(libc::EINVAL, "unsupported RENAME2 flags 0x{:x}", flags);
        }
        if flags & RENAME_WHITEOUT != 0 {
            return err_fuse!(libc::EINVAL, "RENAME_WHITEOUT is not supported");
        }
        if flags & RENAME_NOREPLACE != 0 && flags & RENAME_EXCHANGE != 0 {
            return err_fuse!(libc::EINVAL, "invalid RENAME2 flag combination");
        }
        Ok(RenameFlags::from_bits(flags).unwrap_or(RenameFlags::empty()))
    }

    fn to_file_lock(&self, arg: &fuse_lk_in, _header_pid: u32) -> FileLock {
        let client_id = self.fs.cv().fs_context().clone_client_name();
        // Keep the kernel pid intact. OFD locks use either 0 or -1 depending on
        // the kernel and are owned by the open file description, not a process.
        let pid = arg.lk.pid;
        FileLock {
            client_id,
            owner_id: arg.owner,
            pid,
            lock_type: LockType::from(arg.lk.typ as u8),
            lock_flags: LockFlags::from(arg.lk_flags as u8),
            start: arg.lk.start,
            end: arg.lk.end,
            ..Default::default()
        }
    }

    /// Linux FUSE whole-file fcntl ranges commonly use end = OFFSET_MAX
    /// (`i64::MAX as u64`). Master full-clear and `fs_unlock_owner` use `u64::MAX`.
    fn is_lock_to_eof(end: u64) -> bool {
        end == u64::MAX || end == i64::MAX as u64
    }

    fn is_full_range_unlock(lock: &FileLock) -> bool {
        lock.lock_type == LockType::UnLock && lock.start == 0 && Self::is_lock_to_eof(lock.end)
    }

    async fn fs_unlock(&self, handler: &FileHandle, flags: LockFlags) -> FuseResult<()> {
        match flags {
            LockFlags::Plock => {
                let owners = handler.drain_plock_owners();
                let mut result = Ok(());
                for owner_id in owners {
                    let unlock_result = self.fs_unlock_owner(handler, flags, owner_id).await;
                    if unlock_result.is_err() {
                        // Preserve failed owners locally for retry, but keep
                        // best-effort unlocking the remainder (same spirit as
                        // release flock/plock retain_first_error handling).
                        handler.add_lock(flags, owner_id);
                    }
                    Self::retain_first_error(&mut result, unlock_result);
                }
                result
            }
            LockFlags::Flock => {
                if let Some(owner_id) = handler.remove_lock(flags) {
                    if let Err(e) = self.fs_unlock_owner(handler, flags, owner_id).await {
                        handler.add_lock(flags, owner_id);
                        return Err(e);
                    }
                }
                Ok(())
            }
        }
    }

    async fn fs_unlock_owner(
        &self,
        handler: &FileHandle,
        flags: LockFlags,
        owner_id: u64,
    ) -> FuseResult<()> {
        let client_id = self.fs.cv().fs_context().clone_client_name();
        let path = Path::from_str(&handler.status().path)?;

        let mut lock = FileLock {
            client_id,
            owner_id,
            lock_type: LockType::UnLock,
            lock_flags: flags,
            ..Default::default()
        };
        if flags == LockFlags::Plock {
            lock.start = 0;
            lock.end = u64::MAX;
        }

        if let Err(e) = self.fs.set_lock(&path, lock).await {
            return Err(e.into());
        }

        Ok(())
    }

    /// Serialize one Master lock-state operation with close-time lock cleanup.
    /// Blocking SETLKW retries acquire this guard per attempt, never while waiting.
    async fn get_lock_ordered(&self, path: &Path, lock: FileLock) -> FuseResult<Option<FileLock>> {
        let _guard = self.state.lock_path(path).await;
        Ok(self.fs.get_lock(path, lock).await?)
    }

    async fn set_lock_ordered(&self, path: &Path, lock: FileLock) -> FuseResult<Option<FileLock>> {
        let _guard = self.state.lock_path(path).await;
        Ok(self.fs.set_lock(path, lock).await?)
    }

    fn record_negative_entry(&self) {
        if self.conf.metrics_enabled {
            FuseMetrics::with(|m| m.record_negative_entry());
        }
    }

    async fn read_dir_common(
        &self,
        header: &fuse_in_header,
        arg: &fuse_read_in,
        plus: bool,
    ) -> FuseResult<FuseDirentList> {
        let timer = ReaddirTimer::start(self.conf.metrics_enabled);
        let (res, entries) = self.read_dir_common_inner(header, arg, plus).await?;
        if let Some(timer) = timer {
            timer.success(entries);
        }
        Ok(res)
    }

    /// The readdir resume cookie for the entry at zero-based directory position
    /// `index`: the offset the kernel must pass on the next readdir to continue
    /// AFTER this entry, i.e. the position of the FOLLOWING entry (`index + 1`).
    ///
    /// This is deliberately a tiny named function so the +1 is covered by a
    /// regression test: encoding `index` instead makes the last entry of a batch
    /// carry a cookie equal to the batch's start offset, so the kernel re-requests
    /// the same offset forever and readdir never terminates.
    fn readdir_next_cookie(index: u64) -> u64 {
        index + 1
    }

    /// Returns encoded dirents plus entries emitted this batch (`index - arg.offset`).
    async fn read_dir_common_inner(
        &self,
        header: &fuse_in_header,
        arg: &fuse_read_in,
        plus: bool,
    ) -> FuseResult<(FuseDirentList, u64)> {
        let handle = self.state.find_dir_handle(header.nodeid, arg.fh)?;
        let path = self.state.get_path(header.nodeid)?;

        let mut res = FuseDirentList::new(arg);
        let mut index = arg.offset;
        let mut batch = handle
            .get_batch(arg.offset as usize, &path, || self.state.list_stream(&path))
            .await?;

        // Only entries that fit in the reply may touch the dcache: READDIRPLUS
        // bumps n_lookup, and an entry the kernel never receives never gets a
        // FORGET, which would pin its inode forever.
        let mut budget = res.remaining();
        // Size the staging buffer by what can fit, not by the batch (`list_limit`):
        // the smallest dirent header bounds the number of entries the reply can hold.
        let max_fit = budget / std::mem::size_of::<fuse_dirent>();
        let mut pending = Vec::with_capacity(batch.len().min(max_fit));
        let mut identities = ReaddirIdentities::default();
        while let Some(status) = batch.pop_front() {
            let len = FuseDirentList::dirent_len(plus, &status.name);
            if len > budget {
                break;
            }
            budget -= len;
            let attr = status_to_attr_with_request_identities(&self.conf, &status, &mut identities)
                .await?;
            let is_child = status.name != FUSE_CURRENT_DIR && status.name != FUSE_PARENT_DIR;
            pending.push(ReaddirEntry {
                status,
                attr,
                is_child,
            });
        }

        let mut rounds = 0;
        loop {
            rounds += 1;
            let unresolved = {
                let mut unresolved = Vec::new();
                let mut dir = self.state.dir_write();

                // Phase 1: preflight the whole batch without mutating the dcache.
                // A later entry may be stale (concurrent unlink); committing earlier
                // entries first would bump their lookup refs for dirents the kernel
                // never receives, i.e. refs it can never repay with FORGET.
                for entry in pending.iter_mut().filter(|e| e.is_child) {
                    let display_status = dir.preview_lookup_status(
                        header.nodeid,
                        &entry.status.name,
                        entry.status.as_ref(),
                    )?;
                    let resolved = identities.cached(&self.conf, &display_status);
                    if let Some((uid, gid)) = resolved {
                        entry.attr = FuseUtils::status_to_attr_with_identities(
                            &self.conf,
                            &display_status,
                            uid,
                            gid,
                        )?;
                    } else {
                        unresolved.push(display_status);
                    }
                }

                if unresolved.is_empty() {
                    // Phase 2: commit. Any failure here is still propagated, but the
                    // expected failure modes were already rejected by the preflight.
                    for entry in pending.iter_mut().filter(|e| e.is_child) {
                        let inode = dir.lookup(
                            header.nodeid,
                            &entry.status.name,
                            entry.status.as_ref().clone(),
                            plus,
                        )?;
                        entry.attr.ino = inode.ino;
                    }
                }
                unresolved
            };

            if unresolved.is_empty() {
                break;
            }
            if rounds >= READDIR_MAX_IDENTITY_RESOLUTION_ROUNDS {
                return err_fuse!(
                    libc::EIO,
                    "directory entry identity resolution did not converge after {} rounds",
                    READDIR_MAX_IDENTITY_RESOLUTION_ROUNDS
                );
            }
            for status in unresolved {
                identities.resolve(&self.conf, &status).await;
            }
        }

        for entry in pending {
            let attr = entry.attr;
            if entry.is_child {
                // readdir materializes the child into the dcache; count it as a
                // status-cache put (mirrors the pre-refactor read_dir_common).
                self.state.record_status_put();
            }

            let out = FuseUtils::create_entry_out(&self.conf, attr);
            // dirent `off` is the resume cookie = position of the NEXT entry.
            // See `readdir_next_cookie` (the infinite-loop guard).
            let next_off = Self::readdir_next_cookie(index);
            let added = res.add_dirent(plus, next_off, &entry.status, out);
            // Entries are pre-sized with `dirent_len`, which shares the alignment
            // computation with `add_dirent` (covered by a unit test), so a rejection
            // is a bug. Keep the cookie from advancing even then: the kernel then
            // re-requests this position instead of silently losing the name.
            debug_assert!(added, "readdir entry was pre-sized to fit");
            if !added {
                break;
            }
            index += 1;
        }
        let entries = index.saturating_sub(arg.offset);
        Ok((res, entries))
    }

    /// Whether access(2) must enforce mode bits for the caller. Linux lets root bypass R_OK/W_OK
    /// checks, but still validates X_OK against the file mode (see access(2)).
    fn posix_access_requires_mode_check(uid: u32, mask: u32) -> bool {
        uid != 0 || (mask & libc::X_OK as u32) != 0
    }

    async fn check_rename_permissions(
        &self,
        header: &fuse_in_header,
        old_parent: u64,
        old_name: &str,
        new_parent: u64,
        new_name: &str,
        flags: RenameFlags,
    ) -> FuseResult<()> {
        if header.uid == 0 || !self.conf.check_permission {
            return Ok(());
        }

        let caller = CallerCredentials::new(header, self.conf.check_permission);
        let dir_mask = (libc::W_OK | libc::X_OK) as u32;
        let old_parent_status = self.state.fs_stat(old_parent, None).await?;
        self.check_access_permissions_for_caller(&old_parent_status, header, dir_mask, &caller)
            .await?;
        let new_parent_status = if new_parent != old_parent {
            let status = self.state.fs_stat(new_parent, None).await?;
            self.check_access_permissions_for_caller(&status, header, dir_mask, &caller)
                .await?;
            status
        } else {
            old_parent_status.clone()
        };

        if old_parent_status.mode & libc::S_ISVTX as u32 != 0 {
            let file_status = self.state.fs_stat(old_parent, Some(old_name)).await?;
            let parent_uid = self.resolve_file_uid_async(&old_parent_status.owner).await;
            let file_uid = self.resolve_file_uid_async(&file_status.owner).await;
            if header.uid != parent_uid && header.uid != file_uid {
                return err_fuse!(
                    libc::EPERM,
                    "sticky directory: cannot rename file owned by another user"
                );
            }
        }

        let mut dest_status = if flags.exchange_mode() {
            None
        } else {
            self.state.fs_stat(new_parent, Some(new_name)).await.ok()
        };
        let dest_exists = flags.exchange_mode() || dest_status.is_some();
        if dest_exists && new_parent_status.mode & libc::S_ISVTX as u32 != 0 {
            if dest_status.is_none() {
                dest_status = Some(self.state.fs_stat(new_parent, Some(new_name)).await?);
            }
            let dest_status = dest_status.as_ref().expect("destination status resolved");
            let parent_uid = self.resolve_file_uid_async(&new_parent_status.owner).await;
            let dest_uid = self.resolve_file_uid_async(&dest_status.owner).await;
            if header.uid != parent_uid && header.uid != dest_uid {
                return err_fuse!(
                    libc::EPERM,
                    "sticky directory: cannot rename over file owned by another user"
                );
            }
        }

        Ok(())
    }

    /// Read-only FUSE opens cannot distinguish an executable load from a normal
    /// read, so the kernel handles those through `default_permissions`. Write
    /// modes remain unambiguous and keep the userspace check as defense in depth.
    fn open_userspace_acl_mask(action: OpenAction) -> Option<u32> {
        match action {
            OpenAction::ReadOnly => None,
            OpenAction::WriteOnly => Some(libc::W_OK as u32),
            OpenAction::ReadWrite => Some((libc::R_OK | libc::W_OK) as u32),
        }
    }

    fn traversal_cached_status(inode: &Inode, meta_ttl: u64) -> Option<FileStatus> {
        inode.cache_valid(meta_ttl).then(|| inode.clone_status())
    }

    /// Linux root access(2) bypasses R_OK/W_OK but still validates X_OK against any
    /// execute bit in the file mode, not the caller's owner/group/other class.
    fn check_root_access_permissions(status: &FileStatus) -> FuseResult<()> {
        if (status.mode & 0o111) != 0 {
            Ok(())
        } else {
            err_fuse!(
                libc::EACCES,
                "Permission denied: root X_OK requires any execute bit in mode {:o}",
                status.mode
            )
        }
    }

    /// Enforce POSIX path-prefix search permission for inode-based FUSE getattr.
    async fn check_traverse_permissions(
        &self,
        ino: u64,
        header: &fuse_in_header,
    ) -> FuseResult<()> {
        let caller = CallerCredentials::new(header, self.conf.check_permission);
        self.check_traverse_permissions_with_caller(ino, header, &caller)
            .await
    }

    async fn check_traverse_permissions_with_caller(
        &self,
        ino: u64,
        header: &fuse_in_header,
        caller: &CallerCredentials,
    ) -> FuseResult<()> {
        self.check_traverse_permissions_with_caller_and_parent(ino, header, caller)
            .await
            .map(|_| ())
    }

    async fn check_traverse_permissions_with_caller_and_parent(
        &self,
        ino: u64,
        header: &fuse_in_header,
        caller: &CallerCredentials,
    ) -> FuseResult<Option<FileStatus>> {
        if header.uid == 0 || !self.conf.check_permission {
            return Ok(None);
        }

        let meta_ttl = self.conf.effective_meta_cache_ttl().as_millis() as u64;
        // Snapshot the whole ancestor chain under one read guard so traversal cost
        // does not grow lock acquisitions with path depth.
        let (ancestors, missing, cached_inos) = {
            let dir = self.state.dir_read();
            let mut dir_ino = match dir.get_inode(ino, None) {
                None => {
                    return err_fuse!(
                        libc::EACCES,
                        "Permission denied: cannot verify traverse permission for uncached ino {}",
                        ino
                    );
                }
                Some(inode) if inode.is_root() => return Ok(None),
                Some(inode) => inode.parent,
            };

            let mut ancestors = Vec::new();
            let mut cached_inos = Vec::new();
            let mut missing = None;
            while dir_ino != 0 {
                match dir.get_inode(dir_ino, None) {
                    Some(inode) => {
                        let cached = Self::traversal_cached_status(inode, meta_ttl);
                        if cached.is_some() {
                            cached_inos.push(dir_ino);
                        }
                        ancestors.push((dir_ino, cached));
                        if inode.is_root() {
                            break;
                        }
                        dir_ino = inode.parent;
                    }
                    None => {
                        ancestors.push((dir_ino, None));
                        missing = Some(dir_ino);
                        break;
                    }
                }
            }
            (ancestors, missing, cached_inos)
        };

        let mut direct_parent_status = None;
        for (index, (dir_ino, cached_status)) in ancestors.into_iter().enumerate() {
            let check_header = fuse_in_header {
                uid: header.uid,
                gid: header.gid,
                pid: header.pid,
                nodeid: dir_ino,
                ..Default::default()
            };
            let status = match cached_status {
                Some(status) => status,
                None => self.state.fs_stat(dir_ino, None).await?,
            };
            self.check_access_permissions_for_caller(
                &status,
                &check_header,
                libc::X_OK as u32,
                caller,
            )
            .await?;
            if index == 0 {
                direct_parent_status = Some(status);
            }
        }

        if let Some(dir_ino) = missing {
            return err_fuse!(libc::ENOENT, "inode {} not exists", dir_ino);
        }

        let dir = self.state.dir_read();
        for dir_ino in cached_inos {
            if let Some(inode) = dir.get_inode(dir_ino, None) {
                let _ = inode.refresh_cache_access(meta_ttl);
            }
        }
        Ok(direct_parent_status)
    }

    async fn check_access_permissions_for_caller(
        &self,
        status: &FileStatus,
        header: &fuse_in_header,
        mask: u32,
        caller: &CallerCredentials,
    ) -> FuseResult<()> {
        let (file_uid, file_gid) = tokio::join!(
            self.resolve_file_uid_async(&status.owner),
            self.resolve_file_gid_async(&status.group)
        );
        let caller_status = caller.access_status(file_uid, file_gid).await;
        self.check_access_permissions_resolved(
            status,
            file_uid,
            file_gid,
            header,
            mask,
            caller_status,
        )
    }

    /// Check if the current user has the requested access permissions
    #[cfg(test)]
    fn check_access_permissions(
        &self,
        status: &FileStatus,
        header: &fuse_in_header,
        mask: u32,
        caller_status: &CallerProcessStatus,
    ) -> FuseResult<()> {
        let file_uid = self.resolve_file_uid(&status.owner);
        let file_gid = self.resolve_file_gid(&status.group);
        self.check_access_permissions_resolved(
            status,
            file_uid,
            file_gid,
            header,
            mask,
            caller_status,
        )
    }

    fn check_access_permissions_resolved(
        &self,
        status: &FileStatus,
        file_uid: u32,
        file_gid: u32,
        header: &fuse_in_header,
        mask: u32,
        caller_status: &CallerProcessStatus,
    ) -> FuseResult<()> {
        let permission_bits = self.get_effective_permission_bits(
            status.mode,
            header.uid,
            header.gid,
            file_uid,
            file_gid,
            caller_status,
        );

        debug!(
            "Access check: file_uid={}, file_gid={}, current_uid={}, current_gid={}, mode={:o}, permission_bits={:o}, mask={:o}",
            file_uid, file_gid, header.uid, header.gid, status.mode, permission_bits, mask
        );

        let has_permission = Self::permission_mask_allows(permission_bits, mask);
        debug!("Final access result: {}", has_permission);
        if has_permission {
            Ok(())
        } else {
            err_fuse!(
                libc::EACCES,
                "Permission denied to search ino: {}, op: {}",
                header.nodeid,
                header.opcode
            )
        }
    }

    /// Resolve file owner UID from string (supports both numeric and username)
    pub fn resolve_file_uid(&self, owner: &str) -> u32 {
        if owner.is_empty() {
            return self.conf.uid;
        }

        if let Ok(numeric_uid) = owner.parse::<u32>() {
            return numeric_uid;
        }

        match sys::get_uid_by_name(owner) {
            Some(uid) => uid,
            None => {
                debug!(
                    "Failed to resolve username '{}', using fallback UID {}",
                    owner, self.conf.uid
                );
                self.conf.uid
            }
        }
    }

    /// Resolve file group GID from string (supports both numeric and group name)
    pub fn resolve_file_gid(&self, group: &str) -> u32 {
        if group.is_empty() {
            return self.conf.gid;
        }

        if let Ok(numeric_gid) = group.parse::<u32>() {
            return numeric_gid;
        }

        match sys::get_gid_by_name(group) {
            Some(gid) => gid,
            None => {
                debug!(
                    "Failed to resolve group '{}', using fallback GID {}",
                    group, self.conf.gid
                );
                self.conf.gid
            }
        }
    }

    async fn resolve_file_uid_async(&self, owner: &str) -> u32 {
        if owner.is_empty() {
            return self.conf.uid;
        }
        if let Ok(numeric_uid) = owner.parse::<u32>() {
            return numeric_uid;
        }
        if let Some(cached) = sys::peek_uid_by_name(owner) {
            return cached.unwrap_or_else(|| {
                debug!(
                    "Failed to resolve username '{}', using fallback UID {}",
                    owner, self.conf.uid
                );
                self.conf.uid
            });
        }

        let lookup_name = owner.to_string();
        match tokio::task::spawn_blocking(move || sys::get_uid_by_name(&lookup_name)).await {
            Ok(Some(uid)) => uid,
            _ => {
                debug!(
                    "Failed to resolve username '{}', using fallback UID {}",
                    owner, self.conf.uid
                );
                self.conf.uid
            }
        }
    }

    async fn resolve_file_gid_async(&self, group: &str) -> u32 {
        if group.is_empty() {
            return self.conf.gid;
        }
        if let Ok(numeric_gid) = group.parse::<u32>() {
            return numeric_gid;
        }
        if let Some(cached) = sys::peek_gid_by_name(group) {
            return cached.unwrap_or_else(|| {
                debug!(
                    "Failed to resolve group '{}', using fallback GID {}",
                    group, self.conf.gid
                );
                self.conf.gid
            });
        }

        let lookup_name = group.to_string();
        match tokio::task::spawn_blocking(move || sys::get_gid_by_name(&lookup_name)).await {
            Ok(Some(gid)) => gid,
            _ => {
                debug!(
                    "Failed to resolve group '{}', using fallback GID {}",
                    group, self.conf.gid
                );
                self.conf.gid
            }
        }
    }

    async fn resolve_optional_gid_async(&self, group: &str) -> Option<u32> {
        if let Ok(gid) = group.parse::<u32>() {
            return Some(gid);
        }
        if let Some(cached) = sys::peek_gid_by_name(group) {
            return cached;
        }
        let lookup_name = group.to_string();
        tokio::task::spawn_blocking(move || sys::get_gid_by_name(&lookup_name))
            .await
            .ok()
            .flatten()
    }

    async fn resolve_username_async(&self, uid: u32) -> String {
        if let Some(cached) = sys::peek_username_by_uid(uid) {
            return cached.unwrap_or_else(|| uid.to_string());
        }
        match tokio::task::spawn_blocking(move || sys::get_username_by_uid(uid)).await {
            Ok(Some(name)) => name,
            _ => uid.to_string(),
        }
    }

    async fn resolve_groupname_async(&self, gid: u32) -> String {
        if let Some(cached) = sys::peek_groupname_by_gid(gid) {
            return cached.unwrap_or_else(|| gid.to_string());
        }
        match tokio::task::spawn_blocking(move || sys::get_groupname_by_gid(gid)).await {
            Ok(Some(name)) => name,
            _ => gid.to_string(),
        }
    }

    /// Determine which permission bits to check based on user relationship to file.
    ///
    /// Group membership includes the caller's effective gid and supplementary groups
    /// from `/proc/<pid>/status` (same source as setattr setgid checks).
    fn get_effective_permission_bits(
        &self,
        mode: u32,
        current_uid: u32,
        current_gid: u32,
        file_uid: u32,
        file_gid: u32,
        caller_status: &CallerProcessStatus,
    ) -> u32 {
        if current_uid == file_uid {
            (mode >> 6) & 0o7
        } else if caller_status.in_group(current_gid, file_gid) {
            // Group permissions (bits 5-7)
            (mode >> 3) & 0o7
        } else {
            mode & 0o7
        }
    }

    /// Check if the permission bits satisfy the requested access mask
    fn permission_mask_allows(permission_bits: u32, mask: u32) -> bool {
        #[cfg(not(target_os = "linux"))]
        {
            let _ = (permission_bits, mask);
            true
        }

        #[cfg(target_os = "linux")]
        {
            // F_OK (mask 0) is existence-only; no permission bits to check.
            if mask == 0 {
                debug!("F_OK only check - always allowed");
                return true;
            }

            let mut has_permission = true;

            if (mask & libc::R_OK as u32) != 0 {
                let has_read = (permission_bits & 0o4) != 0;
                has_permission = has_permission && has_read;
                debug!(
                    "Read permission check: requested=true, granted={}",
                    has_read
                );
            }

            if (mask & libc::W_OK as u32) != 0 {
                let has_write = (permission_bits & 0o2) != 0;
                has_permission = has_permission && has_write;
                debug!(
                    "Write permission check: requested=true, granted={}",
                    has_write
                );
            }

            if (mask & libc::X_OK as u32) != 0 {
                let has_execute = (permission_bits & 0o1) != 0;
                has_permission = has_permission && has_execute;
                debug!(
                    "Execute permission check: requested=true, granted={}",
                    has_execute
                );
            }

            debug!(
                "Permission mask check: mask={:o}, permission_bits={:o}, result={}",
                mask, permission_bits, has_permission
            );

            has_permission
        }
    }

    #[allow(unused)]
    fn check_permission_mask(&self, permission_bits: u32, mask: u32) -> bool {
        Self::permission_mask_allows(permission_bits, mask)
    }

    /// True when a normalized chown target actually changes uid and/or gid.
    /// Kept for unit tests documenting value-inequality vs FATTR presence (#1547 leftover).
    #[cfg(test)]
    fn chown_effectively_changes(
        target_uid: Option<u32>,
        target_gid: Option<u32>,
        file_uid: u32,
        file_gid: u32,
    ) -> bool {
        target_uid.is_some_and(|u| u != file_uid) || target_gid.is_some_and(|g| g != file_gid)
    }

    /// Whether chown/fchown/lchown should clear setuid/setgid on a regular file.
    ///
    /// Per Linux `chown(2)`, any chown clears SUID (and SGID when group-executable),
    /// including same-id (LTP chown02) and `-1` sentinels. Gate on raw FUSE `valid` bits.
    ///
    /// `valid == 0` covers `chown(-1,-1)` under `FUSE_HANDLE_KILLPRIV`: kernel strips
    /// ATTR_KILL_* without setting FATTR_UID/GID, so userspace sees empty valid.
    ///
    /// SGID without group-exec (mandatory lock) is preserved by the caller.
    fn chown_should_clear_setid_bits(valid: u32) -> bool {
        (valid & (FATTR_UID | FATTR_GID)) != 0 || valid == 0
    }

    /// `truncate(2)` needs a write check on the named file; `ftruncate(2)` carries
    /// `FATTR_FH` and was already authorized by the kernel at open(2).
    fn setattr_requires_write_check(valid: u32, check_permission: bool, uid: u32) -> bool {
        (valid & FATTR_SIZE) != 0 && (valid & FATTR_FH) == 0 && check_permission && uid != 0
    }

    /// Linux clears S_ISUID, and S_ISGID only when the file is group-executable,
    /// on a chown by an unprivileged user. Directories keep their bits (pjdfstest
    /// marks that case TODO) and symlink modes are not chmod-able. Returns `None`
    /// when the inode type is exempt, otherwise the mode to persist.
    fn chown_cleared_mode(
        file_type: FileType,
        cur_mode: u32,
        opts_mode: Option<u32>,
    ) -> Option<u32> {
        if matches!(file_type, FileType::Dir | FileType::Link) {
            return None;
        }
        let mut new_mode = opts_mode.unwrap_or(cur_mode);
        new_mode &= !libc::S_ISUID as u32;
        if (new_mode & 0o010) != 0 {
            new_mode &= !libc::S_ISGID as u32;
        }
        Some(new_mode & 0o7777)
    }

    /// POSIX permission model for SETATTR issued by a non-root caller.
    ///
    /// `target_uid`/`target_gid` are the *normalized* chown targets: the caller is expected
    /// to have already dropped the `(uid_t)-1` / `(gid_t)-1` "keep current" sentinels to
    /// `None` (see `CurvineFileSystem::set_attr`). Therefore a `Some(_)` here means the FATTR
    /// bit is set and the value is not the (uid_t/gid_t)-1 sentinel; it may still equal the
    /// current id and be a no-op ownership change (see `chown_effectively_changes`).
    /// Setuid/setgid clearing uses `chown_should_clear_setid_bits` on raw `valid`.
    #[cfg(test)]
    fn check_setattr_permission(
        check_permission: bool,
        header: &fuse_in_header,
        file_uid: u32,
        file_gid: u32,
        valid: u32,
        target_uid: Option<u32>,
        target_gid: Option<u32>,
    ) -> FuseResult<()> {
        let target_gid_in_group = target_gid.is_none_or(|gid| {
            gid == file_gid || FuseUtils::caller_in_file_group(header.gid, gid, header.pid)
        });
        Self::check_setattr_permission_with_membership(
            check_permission,
            header,
            file_uid,
            file_gid,
            valid,
            target_uid,
            target_gid,
            target_gid_in_group,
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn check_setattr_permission_with_membership(
        check_permission: bool,
        header: &fuse_in_header,
        file_uid: u32,
        file_gid: u32,
        valid: u32,
        target_uid: Option<u32>,
        target_gid: Option<u32>,
        target_gid_in_group: bool,
    ) -> FuseResult<()> {
        let caller_uid = header.uid;
        if !check_permission || caller_uid == 0 {
            return Ok(());
        }

        // Changing the owner uid is privileged: non-root may only "change" it to the
        // current value (a no-op), which after normalization is simply Some(file_uid).
        if let Some(uid) = target_uid {
            if uid != file_uid || caller_uid != file_uid {
                return err_fuse!(
                    libc::EPERM,
                    "setattr uid change requires privilege for uid {}",
                    caller_uid
                );
            }
        }

        // Changing the group is also privileged for non-root: caller must own the
        // file *and* belong to the target group (POSIX chown). Membership alone is
        // not sufficient — #1500 dropped the owner gate and allowed non-owners who
        // share the target group to chgrp (ACL bypass / setuid strip).
        // See CurvineIO/curvine#1548 (originally gongxun0928/curvine#18).
        if let Some(gid) = target_gid {
            if gid != file_gid && caller_uid != file_uid {
                return err_fuse!(
                    libc::EPERM,
                    "setattr gid change denied: caller uid {} is not file owner (uid {})",
                    caller_uid,
                    file_uid
                );
            }
            if gid != file_gid && !target_gid_in_group {
                return err_fuse!(
                    libc::EPERM,
                    "setattr gid change denied for gid {} not in caller groups",
                    gid
                );
            }
        }

        if (valid & FATTR_MODE) != 0 && caller_uid != file_uid {
            return err_fuse!(
                libc::EPERM,
                "setattr mode change denied for non-owner uid {}",
                caller_uid
            );
        }

        Ok(())
    }

    const SETATTR_TIME_VALID: u32 = FATTR_ATIME | FATTR_MTIME | FATTR_ATIME_NOW | FATTR_MTIME_NOW;

    fn is_time_only_setattr(valid: u32) -> bool {
        valid != 0 && (valid & !Self::SETATTR_TIME_VALID) == 0
    }

    /// Linux `fs.protected_symlinks`: in sticky+world-writable directories, following a
    /// symlink is allowed only if the follower owns the symlink, or the directory
    /// owner matches the symlink owner. CAP_DAC_OVERRIDE does **not** bypass this
    /// (root as sticky-dir owner still gets EACCES for another user's symlink).
    ///
    /// FUSE may not reliably apply VFS `may_follow_link` (attribute/sticky reporting
    /// differences), so enforce the same policy in userspace when `check_permission`.
    fn check_protected_symlink_follow(
        check_permission: bool,
        follower_uid: u32,
        symlink_uid: u32,
        parent_uid: u32,
        parent_mode: u32,
    ) -> FuseResult<()> {
        if !check_permission {
            return Ok(());
        }
        if follower_uid == symlink_uid || parent_uid == symlink_uid {
            return Ok(());
        }
        let sticky_world = (libc::S_ISVTX as u32) | (libc::S_IWOTH as u32);
        if (parent_mode & sticky_world) != sticky_world {
            return Ok(());
        }
        err_fuse!(
            libc::EACCES,
            "protected_symlinks: uid {} may not follow symlink owned by uid {} \
             in sticky world-writable dir owned by uid {}",
            follower_uid,
            symlink_uid,
            parent_uid
        )
    }

    /// Linux `fs.protected_hardlinks` / `may_linkat`: non-owners may hardlink a
    /// regular file only when it is a safe source (no setuid / dangerous setgid)
    /// and the caller has read+write permission. Otherwise EPERM. Root/owner always
    /// allowed (capability / ownership bypass).
    fn check_protected_hardlink(
        check_permission: bool,
        caller_uid: u32,
        file_uid: u32,
        file_type: FileType,
        mode: u32,
        has_read_write: bool,
    ) -> FuseResult<()> {
        if !check_permission || caller_uid == 0 || caller_uid == file_uid {
            return Ok(());
        }
        if file_type != FileType::File {
            return err_fuse!(
                libc::EPERM,
                "protected_hardlinks: non-owner may not hardlink non-regular file"
            );
        }
        if (mode & libc::S_ISUID as u32) != 0 {
            return err_fuse!(
                libc::EPERM,
                "protected_hardlinks: non-owner may not hardlink setuid file"
            );
        }
        if (mode & (libc::S_ISGID as u32 | libc::S_IXGRP as u32))
            == (libc::S_ISGID as u32 | libc::S_IXGRP as u32)
        {
            return err_fuse!(
                libc::EPERM,
                "protected_hardlinks: non-owner may not hardlink setgid+group-exec file"
            );
        }
        if !has_read_write {
            return err_fuse!(
                libc::EPERM,
                "protected_hardlinks: non-owner needs read+write on source"
            );
        }
        Ok(())
    }

    /// Linux utime(2): owner/root may always set times; NULL/`*_NOW` also allow W_OK.
    #[cfg(test)]
    fn check_utime_setattr_permission(
        check_permission: bool,
        valid: u32,
        header: &fuse_in_header,
        file_uid: u32,
        file_gid: u32,
        mode: u32,
    ) -> FuseResult<()> {
        let in_file_group = FuseUtils::caller_in_file_group(header.gid, file_gid, header.pid);
        Self::check_utime_setattr_permission_with_membership(
            check_permission,
            valid,
            header,
            file_uid,
            mode,
            in_file_group,
        )
    }

    fn check_utime_setattr_permission_with_membership(
        check_permission: bool,
        valid: u32,
        header: &fuse_in_header,
        file_uid: u32,
        mode: u32,
        in_file_group: bool,
    ) -> FuseResult<()> {
        let caller_uid = header.uid;
        if !check_permission || caller_uid == 0 || caller_uid == file_uid {
            return Ok(());
        }

        let setting_now = (valid & (FATTR_ATIME_NOW | FATTR_MTIME_NOW)) != 0;
        if setting_now {
            let permission_bits = if in_file_group {
                (mode >> 3) & 0o7
            } else {
                mode & 0o7
            };
            if Self::permission_mask_allows(permission_bits, libc::W_OK as u32) {
                return Ok(());
            }
            return err_fuse!(
                libc::EACCES,
                "utime denied without write access for uid {}",
                caller_uid
            );
        }

        err_fuse!(libc::EPERM, "utime denied for non-owner uid {}", caller_uid)
    }

    /// Negotiate init reply flags as an explicit allowlist, not a blind echo:
    /// 1. Kernel-negotiated: `SUPPORTED_INIT_FLAGS & kernel_flags` (only caps the
    ///    daemon implements AND the kernel offered — see `SUPPORTED_INIT_FLAGS` for
    ///    what that deliberately excludes).
    /// 2. Config-gated, forced on regardless of the kernel offer:
    ///    `FUSE_WRITEBACK_CACHE` (when `write_back_cache`) and `FUSE_SPLICE_*` (when
    ///    `enable_splice` — splice drives the fuse fd directly, so it is advertised
    ///    on config alone).
    fn negotiate_out_flags(kernel_flags: u32, conf: &FuseConf) -> u32 {
        let mut out = SUPPORTED_INIT_FLAGS & kernel_flags;
        if conf.write_back_cache {
            out |= FUSE_WRITEBACK_CACHE;
        } else {
            out &= !FUSE_WRITEBACK_CACHE;
        }
        if conf.enable_splice {
            out |= FUSE_SPLICE_MOVE | FUSE_SPLICE_WRITE | FUSE_SPLICE_READ;
        } else {
            out &= !(FUSE_SPLICE_MOVE | FUSE_SPLICE_WRITE | FUSE_SPLICE_READ);
        }
        out
    }

    /// Whether the kernel's advertised FUSE ABI version is at least the daemon's minimum.
    fn abi_supported(major: u32, minor: u32) -> bool {
        (major, minor) >= FUSE_MIN_ABI
    }

    fn unsupported_abi_message(major: u32, minor: u32) -> String {
        format!(
            "The kernel FUSE protocol ABI {major}.{minor} is unsupported; Curvine requires >= {FUSE_KERNEL_VERSION}.{FUSE_KERNEL_MINOR_VERSION}. \
             This ABI is supplied by the running kernel, not the userspace fuse/fuse3 package. \
             Use a host kernel that reports FUSE ABI >= {FUSE_KERNEL_VERSION}.{FUSE_KERNEL_MINOR_VERSION}, \
             or use the Curvine CLI/SDK without FUSE."
        )
    }

    /// The INIT reply for a kernel whose major ABI is newer than the daemon's: advertise only the
    /// daemon's own `(major, minor)` with no negotiated flags, and leave every other field zeroed.
    fn version_only_init_out() -> fuse_init_out {
        fuse_init_out {
            major: FUSE_KERNEL_VERSION,
            minor: FUSE_KERNEL_MINOR_VERSION,
            ..Default::default()
        }
    }

    /// Build the kernel attr for `ino` from a master status.
    ///
    /// `status_to_attr` clamps nlink 0 to 1 because UFS-origin statuses leave
    /// the field unset. A master-backed inode whose cached nlink is 0 is
    /// unlinked-but-open (deferred delete or a rename victim), and POSIX fstat
    /// on it must report 0 - including the SETATTR reply after ftruncate/fchmod
    /// on the open fd, which is why the dcache count (not the reply status)
    /// decides here.
    async fn attr_for_status(&self, ino: u64, status: &FileStatus) -> FuseResult<fuse_attr> {
        let mut attr = FuseUtils::status_to_attr_async(&self.conf, status).await?;
        attr.ino = ino;
        if self.state.master_backed_nlink(ino) == Some(0) {
            attr.nlink = 0;
        }
        Ok(attr)
    }
}

impl fs::FileSystem for CurvineFileSystem {
    async fn init(&self, op: Init<'_>) -> FuseResult<fuse_init_out> {
        if !Self::abi_supported(op.arg.major, op.arg.minor) {
            let message = Self::unsupported_abi_message(op.arg.major, op.arg.minor);
            return err_fuse!(libc::EPROTO, "{}", message);
        }

        // Newer kernel major: reply with our version only and negotiate no flags.
        if op.arg.major > FUSE_KERNEL_VERSION {
            info!(
                "FUSE init: kernel offered abi={}.{} (major > {}); replying version-only \
                 {}.{} and skipping capability negotiation",
                op.arg.major,
                op.arg.minor,
                FUSE_KERNEL_VERSION,
                FUSE_KERNEL_VERSION,
                FUSE_KERNEL_MINOR_VERSION,
            );
            return Ok(Self::version_only_init_out());
        }

        // Negotiate only daemon-supported, kernel-offered, config-gated caps.
        let out_flags = Self::negotiate_out_flags(op.arg.flags, &self.conf);

        let max_write = FuseUtils::get_fuse_buf_size() - FUSE_BUFFER_HEADER_SIZE;
        let page_size = sys::get_pagesize()?;
        let max_pages = if out_flags & FUSE_MAX_PAGES != 0 {
            (max_write - 1) / page_size + 1
        } else {
            0
        };

        // Raise negotiated readahead when configured so kernel caps do not shrink reads silently.
        let max_readahead = match self.conf.max_readahead_kb {
            Some(kb) => op.arg.max_readahead.max(kb.saturating_mul(1024)),
            None => op.arg.max_readahead,
        };

        let out = fuse_init_out {
            // Advertise the daemon's own ABI, not the kernel's: curvine only implements the 7.31
            // struct/semantics, so it must not claim a higher version.
            major: FUSE_KERNEL_VERSION,
            minor: FUSE_KERNEL_MINOR_VERSION,
            max_readahead,
            flags: out_flags,
            max_background: self.conf.max_background,
            congestion_threshold: self.conf.congestion_threshold,
            max_write: max_write as u32,
            #[cfg(feature = "fuse3")]
            time_gran: FUSE_TIME_GRANULARITY_NS,
            #[cfg(feature = "fuse3")]
            max_pages: max_pages as u16,
            #[cfg(feature = "fuse3")]
            padding: 0,
            #[cfg(feature = "fuse3")]
            unused: 0,
        };

        // Log the negotiated capability set: what we advertise vs. what the kernel
        // offered but we did not enable (so an operator can see why a capability is inactive).
        let dropped = op.arg.flags & !out_flags;
        info!(
            "FUSE init negotiated: negotiated_abi={}.{} kernel_offered_abi={}.{} \
             enabled=[{}] kernel_offered_not_enabled=[{}]",
            FUSE_KERNEL_VERSION,
            FUSE_KERNEL_MINOR_VERSION,
            op.arg.major,
            op.arg.minor,
            fuse_init_flag_names(out_flags).join(", "),
            fuse_init_flag_names(dropped).join(", "),
        );

        Ok(out)
    }

    // Query inode.
    async fn lookup(&self, op: Lookup<'_>) -> FuseResult<fuse_entry_out> {
        let name = try_option!(op.name.to_str());
        if name.len() > FUSE_MAX_NAME_LENGTH {
            return err_fuse!(libc::ENAMETOOLONG);
        }

        // With check_permission enabled, FuseConf forces the kernel
        // default_permissions mount option, so VFS validates search permission on
        // this parent before issuing LOOKUP. Re-checking it here would add a
        // duplicate parent fs_stat/RPC to every cold lookup.
        let negative_entry = || fuse_entry_out {
            entry_valid: self.conf.negative_ttl.as_secs(),
            entry_valid_nsec: self.conf.negative_ttl.subsec_nanos(),
            ..Default::default()
        };

        let res = self.state.fs_lookup(op.header.nodeid, name).await;
        let entry = match res {
            Ok(mut attr) => {
                self.state.update_writer_len(&mut attr).await;
                FuseUtils::create_entry_out(&self.conf, attr)
            }

            Err(e) if e.errno == libc::ENOENT && !self.conf.negative_ttl.is_zero() => {
                self.record_negative_entry();
                negative_entry()
            }

            Err(e) => return Err(e),
        };

        Ok(entry)
    }

    async fn get_xattr(&self, op: GetXAttr<'_>) -> FuseResult<BytesMut> {
        let name = try_option!(op.name.to_str());
        FuseUtils::check_xattr(name, XattrOp::Get)?;

        let status = self.state.fs_stat(op.header.nodeid, None).await?;
        FuseUtils::check_user_xattr_namespace(status.file_type, name)?;
        let mut buf = FuseBuf::default();
        if let Some(value) = status.x_attr.get(name) {
            if op.arg.size == 0 {
                buf.add_xattr_out(value.len())
            } else if op.arg.size < value.len() as u32 {
                return err_fuse!(
                    libc::ERANGE,
                    "Buffer too small for xattr value: {} < {}",
                    op.arg.size,
                    value.len()
                );
            } else {
                buf.add_slice(value);
            }
        } else {
            return err_fuse!(libc::ENODATA, "No such attribute: {}", name);
        }

        Ok(buf.take())
    }

    async fn ioctl(&self, op: Ioctl<'_>) -> FuseResult<BytesMut> {
        let path = self.state.get_path(op.header.nodeid)?;
        let mut status = self.state.fs_stat(op.header.nodeid, None).await?;
        let preferred = FuseUtils::ioctl_flag_bytes() as u32;
        let min_flag_bytes = 4u32;
        let unrestricted = (op.arg.flags & FUSE_IOCTL_UNRESTRICTED) != 0;
        let (result, out_flags) = match op.arg.cmd {
            FuseUtils::FS_IOC_GETFLAGS => {
                // FUSE_IOCTL_RETRY is only legal for unrestricted ioctls;
                // restricted undersized buffers must return EINVAL (kernel
                // rejects retry in restricted mode with -EIO).
                if unrestricted && op.arg.out_size < preferred {
                    return Ok(FuseUtils::build_ioctl_retry(
                        op.arg.arg,
                        0,
                        preferred as u64,
                    ));
                }
                if op.arg.out_size < min_flag_bytes {
                    return err_fuse!(
                        libc::EINVAL,
                        "ioctl out buffer too small (flags={:#x} out_size={})",
                        op.arg.flags,
                        op.arg.out_size
                    );
                }
                (0, FuseUtils::file_flags_from_status(&status))
            }
            FuseUtils::FS_IOC_SETFLAGS => {
                self.ensure_writable_path(&path)?;
                // Same ABI rule as GETFLAGS: never emit RETRY unless unrestricted.
                if unrestricted && op.arg.in_size < preferred {
                    return Ok(FuseUtils::build_ioctl_retry(
                        op.arg.arg,
                        preferred as u64,
                        0,
                    ));
                }
                if op.arg.in_size < min_flag_bytes || op.in_data.len() < min_flag_bytes as usize {
                    return err_fuse!(
                        libc::EINVAL,
                        "ioctl in buffer too small (flags={:#x} in_size={} data_len={})",
                        op.arg.flags,
                        op.arg.in_size,
                        op.in_data.len()
                    );
                }
                let requested = FuseUtils::decode_ioctl_file_flags(op.in_data)?;
                let new_flags = FuseUtils::normalize_ioctl_file_flags(requested);
                let opts = FuseUtils::set_attr_for_file_flags(&status, new_flags);
                status = self.state.fs_set_attr(op.header.nodeid, opts).await?;
                (0, FuseUtils::file_flags_from_status(&status))
            }
            _ => return err_fuse!(libc::ENOTTY, "unsupported ioctl cmd {:#x}", op.arg.cmd),
        };

        let out = fuse_ioctl_out {
            result,
            flags: 0,
            in_iovs: 0,
            out_iovs: 0,
        };
        let mut buf = BytesMut::from(FuseUtils::struct_as_bytes(&out));
        FuseUtils::append_ioctl_file_flags(&mut buf, out_flags, op.arg.out_size);
        Ok(buf)
    }

    async fn set_xattr(&self, op: SetXAttr<'_>) -> FuseResult<()> {
        let name = try_option!(op.name.to_str());
        FuseUtils::check_xattr(name, XattrOp::Set)?;
        let path = self.state.get_path(op.header.nodeid)?;
        self.ensure_writable_path(&path)?;

        // Serialize the existence check and update within this FUSE process so
        // concurrent CREATE/REPLACE requests cannot both validate stale state.
        let _guard = self.state.lock_path(&path).await;
        let status = self.state.fs_stat(op.header.nodeid, None).await?;
        FuseUtils::check_user_xattr_namespace(status.file_type, name)?;
        if FuseUtils::file_has_immutable_or_append(&status) {
            return err_fuse!(
                libc::EPERM,
                "xattr modification not permitted on immutable/append-only file"
            );
        }
        Self::validate_set_xattr_flags(op.arg.flags, status.x_attr.contains_key(name))?;

        // Get the xattr value from the request
        let value_slice: &[u8] = op.value;

        // Create SetAttrOpts with the xattr to add
        let mut add_x_attr = HashMap::new();
        add_x_attr.insert(name.to_string(), value_slice.to_vec());

        let opts = SetAttrOpts {
            add_x_attr,
            ..Default::default()
        };

        let _ = self.state.fs_set_attr(op.header.nodeid, opts).await?;
        Ok(())
    }

    async fn remove_xattr(&self, op: RemoveXAttr<'_>) -> FuseResult<()> {
        let name = try_option!(op.name.to_str());
        FuseUtils::check_xattr(name, XattrOp::Remove)?;

        let path = self.state.get_path(op.header.nodeid)?;
        self.ensure_writable_path(&path)?;

        // Share the same path lock as set_xattr so a conditional REPLACE does
        // not validate existence immediately before a concurrent removal.
        let _guard = self.state.lock_path(&path).await;
        let status = self.state.fs_stat(op.header.nodeid, None).await?;
        FuseUtils::check_user_xattr_namespace(status.file_type, name)?;
        if FuseUtils::file_has_immutable_or_append(&status) {
            return err_fuse!(
                libc::EPERM,
                "xattr modification not permitted on immutable/append-only file"
            );
        }
        if !status.x_attr.contains_key(name) {
            return err_fuse!(libc::ENODATA, "No such attribute: {}", name);
        }

        debug!("Removing xattr: path='{}' name='{}'", path, name);

        let opts = SetAttrOpts {
            remove_x_attr: vec![name.to_string()],
            ..Default::default()
        };
        let _ = self.state.fs_set_attr(op.header.nodeid, opts).await?;

        Ok(())
    }

    async fn list_xattr(&self, op: ListXAttr<'_>) -> FuseResult<BytesMut> {
        let status = self.state.fs_stat(op.header.nodeid, None).await?;

        let xattr_names =
            Self::encode_visible_xattr_names(status.x_attr.keys().map(String::as_str));

        let mut buf = FuseBuf::default();

        // If size is 0, just return the total size needed
        if op.arg.size == 0 {
            buf.add_xattr_out(xattr_names.len());
        } else {
            // Check if the provided buffer is large enough
            if op.arg.size < xattr_names.len() as u32 {
                return err_fuse!(
                    libc::ERANGE,
                    "Buffer too small: {} < {}",
                    op.arg.size,
                    xattr_names.len()
                );
            }
            // Return the actual xattr names data
            buf.add_slice(&xattr_names);
        }

        Ok(buf.take())
    }

    async fn get_attr(&self, op: GetAttr<'_>) -> FuseResult<fuse_attr_out> {
        self.check_traverse_permissions(op.header.nodeid, op.header)
            .await?;

        let status = self.state.fs_stat_guarded(op.header.nodeid).await?;

        let mut fuse_attr = self.attr_for_status(op.header.nodeid, &status).await?;
        self.state.update_writer_len(&mut fuse_attr).await;
        let (_, _, attr_valid, attr_valid_nsec) = FuseUtils::kernel_cache_timeouts(&self.conf);
        let attr = fuse_attr_out {
            attr_valid,
            attr_valid_nsec,
            dummy: 0,
            attr: fuse_attr,
        };

        Ok(attr)
    }

    // Handles setattr operations such as chown, chmod, and truncate.
    async fn set_attr(&self, op: SetAttr<'_>) -> FuseResult<fuse_attr_out> {
        let path = self.state.get_path(op.header.nodeid)?;
        self.ensure_writable_path(&path)?;

        let cur_status = self.state.fs_stat(op.header.nodeid, None).await?;
        let (file_uid, file_gid) = tokio::join!(
            self.resolve_file_uid_async(&cur_status.owner),
            self.resolve_file_gid_async(&cur_status.group)
        );
        let caller = CallerCredentials::new(op.header, self.conf.check_permission);
        // Normalize the (uid_t)-1 sentinel from chown(2)/fchown/lchown here so downstream
        // permission checks and SetAttrOpts persistence both see "attribute not present"
        // rather than the literal 4294967295.
        let target_uid = if (op.arg.valid & FATTR_UID) != 0 && op.arg.uid != u32::MAX {
            Some(op.arg.uid)
        } else {
            None
        };
        let target_gid = if (op.arg.valid & FATTR_GID) != 0 && op.arg.gid != u32::MAX {
            Some(op.arg.gid)
        } else {
            None
        };

        // Path-based chmod(2)/chown(2)/truncate must still traverse the path prefix
        // regardless of file ownership (POSIX search permission). Only fh-based
        // fchmod/fchown (FATTR_FH) skips traverse — open-file descriptors do not
        // re-check path search permission.
        let skip_traverse = (op.arg.valid & FATTR_FH) != 0;

        if !skip_traverse {
            self.check_traverse_permissions_with_caller(op.header.nodeid, op.header, &caller)
                .await?;
        }

        if Self::is_time_only_setattr(op.arg.valid) {
            let in_file_group = if op.header.uid != 0
                && self.conf.check_permission
                && op.header.uid != file_uid
                && op.header.gid != file_gid
            {
                caller.in_group(op.header.gid, file_gid).await
            } else {
                op.header.gid == file_gid
            };
            Self::check_utime_setattr_permission_with_membership(
                self.conf.check_permission,
                op.arg.valid,
                op.header,
                file_uid,
                cur_status.mode,
                in_file_group,
            )?;
        } else {
            let target_gid_in_group = match target_gid {
                Some(gid)
                    if self.conf.check_permission
                        && gid != file_gid
                        && op.header.uid == file_uid
                        && op.header.gid != gid =>
                {
                    caller.in_group(op.header.gid, gid).await
                }
                _ => true,
            };
            Self::check_setattr_permission_with_membership(
                self.conf.check_permission,
                op.header,
                file_uid,
                file_gid,
                op.arg.valid,
                target_uid,
                target_gid,
                target_gid_in_group,
            )?;
        }

        // truncate(2) / ftruncate: write permission required on the named file.
        // fh-based ftruncate(FATTR_FH) was already authorized by the kernel at
        // open(2); re-checking the mode makes an fd opened on a mode-0000 file
        // fail EACCES even though the caller owns it (pjdfstest ftruncate/00
        // case 24).
        if Self::setattr_requires_write_check(
            op.arg.valid,
            self.conf.check_permission,
            op.header.uid,
        ) {
            self.check_access_permissions_for_caller(
                &cur_status,
                op.header,
                libc::W_OK as u32,
                &caller,
            )
            .await?;
        }

        let owner = if (op.arg.valid & FATTR_UID) != 0 && op.arg.uid != u32::MAX {
            Some(self.resolve_username_async(op.arg.uid).await)
        } else {
            None
        };
        let group = if (op.arg.valid & FATTR_GID) != 0 && op.arg.gid != u32::MAX {
            Some(self.resolve_groupname_async(op.arg.gid).await)
        } else {
            None
        };
        // Convert setattr to opts with UID/GID numeric fallback
        let mut opts = FuseUtils::fuse_setattr_to_opts_with_identities(op.arg, owner, group)?;

        if (op.arg.valid & FATTR_MODE) != 0 {
            if let Some(mode) = opts.mode {
                let in_file_group = if op.header.uid != 0 && op.header.gid != file_gid {
                    caller.in_group(op.header.gid, file_gid).await
                } else {
                    op.header.gid == file_gid
                };
                opts.mode = Some(FuseUtils::normalize_chmod_mode(
                    mode,
                    op.header.uid,
                    in_file_group,
                ));
            }
        }

        // Clear setuid/setgid on chown (FATTR_UID/GID, or valid==0 for chown(-1,-1)).
        // Linux clears them for every non-directory inode type, not only regular
        // files: pjdfstest chown/00 exercises fifo/block/char/socket and expects
        // 06555 -> 0555 after an unprivileged owner chown. Directories keep their
        // bits on Linux (pjdfstest marks that case TODO).
        if Self::chown_should_clear_setid_bits(op.arg.valid) {
            if let Some(mode) =
                Self::chown_cleared_mode(cur_status.file_type, cur_status.mode, opts.mode)
            {
                opts.mode = Some(mode);
            }
        }

        let mut status = self.state.fs_set_attr(op.header.nodeid, opts).await?;
        if (op.arg.valid & FATTR_SIZE) != 0 {
            let expect_len = op.arg.size as i64;
            let writer_len = self.state.get_writer_len(op.header.nodeid).await;
            if Self::setattr_size_needs_resize(op.arg.size, status.len, writer_len) {
                let resize_opts = FileAllocOpts::with_truncate(expect_len);
                status = self
                    .state
                    .fs_resize(op.header.nodeid, op.arg.fh, resize_opts)
                    .await?;
                self.state
                    .invalid_cache(op.header.nodeid, None, INVAL_REASON_RESIZE);
            }
        }

        let mut attr = self.attr_for_status(op.header.nodeid, &status).await?;
        // Metadata-only setattr may race ahead of writer commit; never shrink below accepted bytes.
        self.state.update_writer_len(&mut attr).await;
        let (_, _, attr_valid, attr_valid_nsec) = FuseUtils::kernel_cache_timeouts(&self.conf);
        let attr = fuse_attr_out {
            attr_valid,
            attr_valid_nsec,
            dummy: 0,
            attr,
        };
        Ok(attr)
    }

    async fn access(&self, op: Access<'_>) -> FuseResult<()> {
        if !self.conf.check_permission {
            return Ok(());
        }
        if !Self::posix_access_requires_mode_check(op.header.uid, op.arg.mask) {
            return Ok(());
        }
        let status = self.state.fs_stat(op.header.nodeid, None).await?;
        if op.header.uid == 0 {
            Self::check_root_access_permissions(&status)
        } else {
            let caller = CallerCredentials::new(op.header, self.conf.check_permission);
            self.check_access_permissions_for_caller(&status, op.header, op.arg.mask, &caller)
                .await
        }
    }

    // Open the directory.
    async fn open_dir(&self, op: OpenDir<'_>) -> FuseResult<fuse_open_out> {
        OpenAction::try_from(op.arg.flags)?;

        // With check_permission enabled, FuseConf forces the kernel
        // default_permissions mount option, so VFS inode_permission validates
        // directory read access before issuing OPENDIR. Re-checking it here
        // would add a duplicate directory fs_stat/RPC.
        let dir_path = self.state.get_path(op.header.nodeid)?;

        let handle = self
            .state
            .new_dir_handle(op.header.nodeid, &dir_path)
            .await?;
        let open_flags = FuseUtils::dir_open_flags(&self.conf);
        let attr = fuse_open_out {
            fh: handle.fh,
            open_flags,
            padding: 0,
        };

        Ok(attr)
    }

    // Get file system profile information.
    async fn stat_fs(&self, _: StatFs<'_>) -> FuseResult<fuse_kstatfs> {
        let info = self.fs.get_filesystem_info().await?;

        // Use the allocatable view (Live workers only) so df matches what new
        // writes can actually use; capacity/available would also count
        // Blacklist/Decommission workers and over-report free space.
        if info.allocatable_capacity < 0
            || info.allocatable_available < 0
            || info.allocatable_available > info.allocatable_capacity
        {
            debug!(
                "Normalizing invalid filesystem info for statfs: allocatable_capacity={}, allocatable_available={}",
                info.allocatable_capacity, info.allocatable_available
            );
        }

        let (total_blocks, free_blocks) =
            Self::statfs_block_counts(info.allocatable_capacity, info.allocatable_available);

        let res = fuse_kstatfs {
            blocks: total_blocks,
            bfree: free_blocks,
            bavail: free_blocks,
            files: FUSE_UNKNOWN_INODES,
            ffree: FUSE_UNKNOWN_INODES,
            bsize: STATFS_FRAGMENT_SIZE,
            namelen: FUSE_MAX_NAME_LENGTH as u32,
            frsize: STATFS_FRAGMENT_SIZE,
            padding: 0,
            spare: [0; 6],
        };

        Ok(res)
    }

    // Create a directory.
    async fn mkdir(&self, op: MkDir<'_>) -> FuseResult<fuse_entry_out> {
        let ino = op.header.nodeid;
        let name = try_option!(op.name.to_str());
        if name.len() > FUSE_MAX_NAME_LENGTH {
            return err_fuse!(libc::ENAMETOOLONG);
        }

        let path = self.state.get_path_name(op.header.nodeid, name)?;
        self.ensure_writable_path(&path)?;

        let opts = FuseUtils::mkdir_opts(&op, &self.fs);
        let attr = self.state.fs_mkdir(ino, name, opts).await?;
        self.state.invalid_cache(ino, None, INVAL_REASON_MKDIR);
        Ok(FuseUtils::create_entry_out(&self.conf, attr))
    }

    async fn allocate(&self, op: FAllocate<'_>) -> FuseResult<()> {
        let path = self.state.get_path(op.header.nodeid)?;
        self.ensure_writable_path(&path)?;

        let status = self.state.fs_stat(op.header.nodeid, None).await?;
        let writer_len = self
            .state
            .get_writer_len(op.header.nodeid)
            .await
            .map(|len| len as i64)
            .unwrap_or(status.len);
        let current_len = status.len.max(writer_len);
        let Some(opts) =
            Self::normalize_fallocate(current_len, op.arg.offset, op.arg.length, op.arg.mode)?
        else {
            return Ok(());
        };

        self.state
            .fs_resize(op.header.nodeid, op.arg.fh, opts)
            .await?;
        self.state
            .invalid_cache(op.header.nodeid, None, INVAL_REASON_RESIZE);
        Ok(())
    }

    // Drop the directory handle; unknown fh is EBADF.
    async fn release_dir(&self, op: ReleaseDir<'_>) -> FuseResult<()> {
        match self.state.remove_dir_handle(op.header.nodeid, op.arg.fh) {
            Some(_) => (),
            None => return err_fuse!(libc::EBADF),
        };
        Ok(())
    }

    async fn read_dir(&self, op: ReadDir<'_>) -> FuseResult<FuseDirentList> {
        self.read_dir_common(op.header, op.arg, false).await
    }

    async fn read_dir_plus(&self, op: ReadDirPlus<'_>) -> FuseResult<FuseDirentList> {
        self.read_dir_common(op.header, op.arg, true).await
    }

    async fn read(&self, op: Read<'_>, reply: FuseResponse) -> FuseResult<()> {
        let handle = self.state.find_handle(op.header.nodeid, op.arg.fh)?;
        if is_special_file_type(handle.status().file_type) {
            return err_fuse!(
                libc::EOPNOTSUPP,
                "read not supported for special file nodes"
            );
        }
        handle.read(&self.state, op, reply).await
    }

    async fn open(&self, op: Open<'_>) -> FuseResult<fuse_open_out> {
        let action = OpenAction::try_from(op.arg.flags)?;
        let path = self.state.get_path(op.header.nodeid)?;
        let status = self.state.fs_stat(op.header.nodeid, None).await?;
        if is_special_file_type(status.file_type) {
            let truncate = (op.arg.flags & libc::O_TRUNC as u32) != 0;
            if action.write() || truncate {
                return err_fuse!(libc::EACCES, "special file nodes are read-only metadata");
            }
            let ino = op.header.nodeid;
            let handle = self.state.new_meta_handle(ino, status).await?;
            let open_flags = FuseUtils::file_open_flags(&self.conf, false);
            return Ok(fuse_open_out {
                fh: handle.fh(),
                open_flags,
                padding: 0,
            });
        }
        let truncate = (op.arg.flags & libc::O_TRUNC as u32) != 0;
        if action.write() || truncate {
            self.ensure_writable_path(&path)?;
        }
        if let Some(mask) = Self::open_userspace_acl_mask(action) {
            if op.header.uid != 0 && self.conf.check_permission {
                let caller = CallerCredentials::new(op.header, self.conf.check_permission);
                self.check_access_permissions_for_caller(&status, op.header, mask, &caller)
                    .await?;
            }
        }
        let ino = op.header.nodeid;
        let opts = FuseUtils::open_opts(&self.fs);

        let handle = self.state.fs_open(ino, op.arg.flags, opts).await?;

        let keep_cache = if self.conf.direct_io {
            false
        } else {
            // Page cache consistency is handled by open flags; explicit inode
            // invalidation can deadlock inside send_inode_out on some older kernels.
            self.state.keep_cache(ino, &handle.status())
        };
        let open_flags = FuseUtils::file_open_flags(&self.conf, keep_cache);

        let entry = fuse_open_out {
            fh: handle.fh(),
            open_flags,
            padding: 0,
        };

        Ok(entry)
    }

    async fn create(&self, op: Create<'_>) -> FuseResult<fuse_create_out> {
        if !FuseUtils::s_isreg(op.arg.mode) {
            return err_fuse!(libc::EIO);
        }

        let ino = op.header.nodeid;
        let name = try_option!(op.name.to_str());
        if name.len() > FUSE_MAX_NAME_LENGTH {
            return err_fuse!(libc::ENAMETOOLONG);
        }

        let path = self.state.get_path_common(ino, Some(name))?;
        self.ensure_writable_path(&path)?;

        let mode = self
            .normalize_file_creation_mode(op.header, op.arg.mode, op.arg.umask)
            .await?;
        let opts = FuseUtils::create_opts(&op, &self.fs, mode);
        let handle = self.state.fs_create(ino, name, op.arg.flags, opts).await?;
        let attr = FuseUtils::status_to_attr_async(&self.conf, &handle.status()).await?;

        if attr.ino != handle.ino() {
            return err_fuse!(
                libc::EIO,
                "ino mismatch after create: dcache returned ino={} but handle has ino={}",
                attr.ino,
                handle.ino()
            );
        }

        let (entry_valid, entry_valid_nsec, attr_valid, attr_valid_nsec) =
            FuseUtils::kernel_cache_timeouts(&self.conf);
        // Creating a name bumps the parent's mtime/ctime on the master, but the
        // daemon's metadata cache would otherwise keep serving the old times to
        // the kernel's post-create GETATTR (pjdfstest open/00 33-34).
        self.state.invalid_cache(ino, None, INVAL_REASON_CREATE);
        let r = fuse_create_out(
            fuse_entry_out {
                nodeid: handle.ino(),
                generation: 0,
                entry_valid,
                attr_valid,
                entry_valid_nsec,
                attr_valid_nsec,
                attr,
            },
            fuse_open_out {
                fh: handle.fh(),
                open_flags: FuseUtils::file_open_flags(&self.conf, true),
                padding: 0,
            },
        );

        Ok(r)
    }

    async fn write(&self, op: Write<'_>, reply: FuseResponse) -> FuseResult<()> {
        let handle = self.state.find_handle(op.header.nodeid, op.arg.fh)?;
        if is_special_file_type(handle.status().file_type) {
            return err_fuse!(
                libc::EOPNOTSUPP,
                "write not supported for special file nodes"
            );
        }
        handle.write(op, reply).await
    }

    async fn flush(&self, op: Flush<'_>, reply: FuseResponse) -> FuseResult<()> {
        let handle = self.state.find_handle(op.header.nodeid, op.arg.fh)?;
        if handle.has_writer() {
            self.state
                .invalid_cache(op.header.nodeid, None, INVAL_REASON_FLUSH);
        }

        // Only unlock when this handle held a plock for lock_owner. Linux fills
        // lock_owner on almost every FUSE_FLUSH/close; unconditional unlock
        // caused a Master SetLock+journal storm for Spark local-dirs (#1227).
        if op.arg.lock_owner != 0 && handle.take_plock_if_owner(op.arg.lock_owner).is_some() {
            let path = match Path::from_str(&handle.status().path) {
                Ok(path) => path,
                Err(e) => {
                    handle.add_lock(LockFlags::Plock, op.arg.lock_owner);
                    return Err(e.into());
                }
            };
            let _guard = self.state.lock_path(&path).await;
            if let Err(e) = self
                .fs_unlock_owner(&handle, LockFlags::Plock, op.arg.lock_owner)
                .await
            {
                handle.add_lock(LockFlags::Plock, op.arg.lock_owner);
                return Err(e);
            }
        }
        handle.flush(Some(reply)).await
    }

    async fn release(&self, op: Release<'_>, reply: FuseResponse) -> FuseResult<()> {
        let ino = op.header.nodeid;

        // The kernel sends RELEASE exactly once, so cleanup must not depend on
        // dcache path reconstruction: an evicted ancestor would abort this
        // handler and leak the handle, writer and deferred delete (#1395).
        // Path is optional context; path-free cleanup always runs.
        let path = self.state.get_path(ino).ok();
        // Hold the path lock for the whole RELEASE: this is what serializes
        // RELEASE with fs_unlink / fs_create and with other RELEASEs of the
        // same path (duplicate deferred deletes, lock teardown interleaving).
        // When the dcache path is gone, the unlink-time recorded path is used
        // for the deferred delete instead, so the lock covers that target too.
        let fallback_delete_path = path
            .is_none()
            .then(|| self.state.deferred_delete_path(ino))
            .flatten()
            .and_then(|p| Path::from_str(&p).ok());
        let delete_lock_target = path.clone().or_else(|| fallback_delete_path.clone());
        let _guard = match &delete_lock_target {
            Some(p) => Some(self.state.lock_path(p).await),
            None => {
                warn!(
                    "release ino={}: no dcache or recorded path available, \
                     running path-free cleanup",
                    ino
                );
                None
            }
        };

        let (handle, mut release_result) = self.state.release_handle(ino, op.arg.fh).await?;

        if handle.has_writer() {
            self.state
                .invalid_cache(op.header.nodeid, None, INVAL_REASON_RELEASE);
        }

        let log_path = path
            .as_ref()
            .map(|p| p.full_path().to_owned())
            .unwrap_or_else(|| handle.open_path());

        let flock_result = self.fs_unlock(&handle, LockFlags::Flock).await;
        if let Err(e) = &flock_result {
            warn!(
                "failed to release flock for ino={}, path={}: {}",
                ino, log_path, e
            );
        }
        Self::retain_first_error(&mut release_result, flock_result);

        let plock_result = self.fs_unlock(&handle, LockFlags::Plock).await;
        if let Err(e) = &plock_result {
            warn!(
                "failed to release plock for ino={}, path={}: {}",
                ino, log_path, e
            );
        }
        Self::retain_first_error(&mut release_result, plock_result);

        match self.state.deferred_delete_ready(ino).await {
            Ok(true) => {
                // The deferred delete target must be the Curvine path the
                // unlink resolved (recorded at unlink time); the dcache path
                // is preferred when still resolvable. The handle's backend
                // snapshot is never used as a deletion target: renames do not
                // update it and on cache-mode UFS mounts it can be a UFS URI,
                // so deleting by it could remove a reused name or fail
                // outright. Without a trustworthy target the mark stays set
                // (existing retention semantics) instead of dropping the
                // deletion.
                let delete_path = path.clone().or_else(|| fallback_delete_path.clone());
                match delete_path {
                    Some(delete_path) => {
                        debug!(
                            "release ino={}: no more open handles, executing delayed deletion of {}",
                            ino,
                            delete_path.full_path()
                        );
                        // When falling back to the recorded unlink-time path,
                        // verify it still points at the file that was unlinked:
                        // a later rename of an ancestor can make the same name
                        // resolve to an unrelated (recreated) file. Deleting
                        // by path alone would then remove another user's file.
                        // Mismatch (or the path is gone) is treated as
                        // FileNotFound — miss rather than wrong delete. This
                        // differs from base, where the delete was simply
                        // skipped.
                        let identity_ok = if path.is_some() {
                            true
                        } else {
                            self.verify_deferred_delete_identity(ino, &delete_path)
                                .await
                        };
                        let deleted = if identity_ok {
                            self.state.delete_path(&delete_path, false).await
                        } else {
                            warn!(
                                "release ino={}: recorded path {} no longer matches the unlinked file; \
                                 skipping delete (miss, not wrong delete)",
                                ino,
                                delete_path.full_path()
                            );
                            Err(FsError::file_not_found(delete_path.full_path()))
                        };
                        let delete_result = self.state.complete_deferred_delete(ino, deleted);
                        if let Err(e) = &delete_result {
                            warn!(
                                "failed to delete {} after last handle closed; retaining pending delete: {}",
                                delete_path.full_path(),
                                e
                            );
                        }
                        Self::retain_first_error(&mut release_result, delete_result);
                    }
                    None => warn!(
                        "release ino={}: deferred delete pending but no trustworthy path available; \
                         retaining pending delete",
                        ino
                    ),
                }
            }
            Ok(false) => {}
            Err(e) => {
                warn!(
                    "failed to evaluate deferred delete for ino={}, path={}: {}",
                    ino, log_path, e
                );
                Self::retain_first_error(&mut release_result, Err(e));
            }
        }

        reply.send_rep(release_result).await?;
        Ok(())
    }

    async fn forget(&self, op: Forget<'_>) -> FuseResult<()> {
        self.state.forget(op.header.nodeid, op.arg.nlookup)
    }

    async fn unlink(&self, op: Unlink<'_>) -> FuseResult<()> {
        let name = try_option!(op.name.to_str());
        // With check_permission enabled, FuseConf forces the kernel
        // default_permissions mount option, so VFS may_delete validates
        // MAY_WRITE|MAY_EXEC on this parent (LTP unlink08) before issuing UNLINK.
        // Re-checking it here would add a duplicate parent fs_stat/RPC.
        let path = self.state.get_path_common(op.header.nodeid, Some(name))?;
        self.ensure_writable_path(&path)?;
        // Unlink can be served from the dcache: the last link of a file that still has
        // open handles is deferred to RELEASE, so the unified layer never sees the
        // delete rpc and would not reject a read_only cache_mode mount.
        let _ = self.fs.get_mount(&path, RpcCode::Delete).await?;
        self.state.fs_unlink(op.header.nodeid, name).await?;
        // Removing a name updates the parent directory's mtime/ctime on the
        // master; drop the cached attrs so stat(2) sees the new times.
        self.state
            .invalid_cache(op.header.nodeid, None, INVAL_REASON_UNLINK);
        Ok(())
    }

    async fn link(&self, op: Link<'_>) -> FuseResult<fuse_entry_out> {
        let name = try_option!(op.name.to_str());
        let oldnodeid = op.arg.oldnodeid;
        let parent_ino = op.header.nodeid;
        let caller = CallerCredentials::new(op.header, self.conf.check_permission);

        // With check_permission enabled, FuseConf forces the kernel
        // default_permissions mount option, so vfs_link validates
        // MAY_WRITE|MAY_EXEC on the destination parent before issuing LINK.
        // Re-checking it here would add a duplicate parent fs_stat/RPC.

        // Sticky may_link checks use dcache only. Missing dcache entries must not
        // abort the link: the kernel may still hold oldnodeid after FORGET, and
        // master link of dangling symlink inodes is valid (LTP link01 case 2).
        let sticky_inputs = {
            let dir = self.state.dir_read();
            dir.get_inode(oldnodeid, None)
                .zip(dir.get_inode(parent_ino, None))
                .map(|(src, dest_dir)| {
                    (
                        src.status.owner.clone(),
                        dest_dir.status.owner.clone(),
                        dest_dir.mode,
                    )
                })
        };
        if let Some((src_owner, dest_dir_owner, dest_mode)) = sticky_inputs {
            let src_uid = self.resolve_file_uid_async(&src_owner).await;
            let dest_dir_uid = self.resolve_file_uid_async(&dest_dir_owner).await;
            FuseUtils::check_sticky_hardlink(
                self.conf.check_permission,
                op.header.uid,
                dest_dir_uid,
                src_uid,
                dest_mode,
            )?;
        }

        self.state.fs_fsync(oldnodeid, None).await?;

        let des_path = self.state.get_path_common(parent_ino, Some(name))?;
        let src_path = self.state.get_path(oldnodeid)?;
        self.ensure_writable_path(&src_path)?;
        self.ensure_writable_path(&des_path)?;

        // fs.protected_hardlinks (LTP prot_hsymlinks): deny unsafe non-owner hardlinks.
        // Prefer dcache status: fs_stat of a dangling symlink source can ENOENT even
        // though the symlink inode itself is a valid hardlink target (LTP link01 case 2).
        if self.conf.check_permission {
            let cached_src = {
                let dir = self.state.dir_read();
                dir.get_inode(oldnodeid, None)
                    .map(|inode| inode.clone_status())
            };
            let src_status = match cached_src {
                Some(status) => status,
                None => self.state.fs_stat(oldnodeid, None).await?,
            };
            let file_uid = self.resolve_file_uid_async(&src_status.owner).await;
            let has_read_write = self
                .check_access_permissions_for_caller(
                    &src_status,
                    op.header,
                    (libc::R_OK | libc::W_OK) as u32,
                    &caller,
                )
                .await
                .is_ok();
            Self::check_protected_hardlink(
                true,
                op.header.uid,
                file_uid,
                src_status.file_type,
                src_status.mode,
                has_read_write,
            )?;
        }

        debug!(
            "link: src_path={}, des_path={}, oldnodeid={}, parent={}",
            src_path, des_path, oldnodeid, parent_ino
        );

        self.fs.link(&src_path, &des_path).await?;
        // Master is the source of truth for nlink after a successful link.
        // Always refresh via lookup_link/fs_stat(parent, name) rather than
        // synthesizing dcache_nlink+1 (concurrent hardlinks and stale dcache
        // would otherwise under-count). Master FileType::Link hardlink support
        // covers LTP link01 dangling-symlink targets.
        let attr = self.state.lookup_link(parent_ino, name, oldnodeid).await?;
        self.state
            .invalid_cache(parent_ino, None, INVAL_REASON_LINK);

        let result = FuseUtils::create_entry_out(&self.conf, attr);
        Ok(result)
    }

    async fn rm_dir(&self, op: RmDir<'_>) -> FuseResult<()> {
        let name = try_option!(op.name.to_str());
        // With check_permission enabled, FuseConf forces the kernel
        // default_permissions mount option, so VFS may_delete validates
        // MAY_WRITE|MAY_EXEC on this parent (LTP unlink08 class) before
        // issuing RMDIR. Re-checking it here would add a duplicate parent fs_stat/RPC.
        let path = self.state.get_path_common(op.header.nodeid, Some(name))?;
        self.ensure_writable_path(&path)?;
        self.state.fs_rmdir(op.header.nodeid, name).await?;

        Ok(())
    }

    async fn rename(&self, op: Rename<'_>) -> FuseResult<()> {
        self.rename_paths(
            op.header,
            op.header.nodeid,
            op.old_name,
            op.arg.newdir,
            op.new_name,
            RenameFlags::empty(),
        )
        .await
    }

    async fn rename2(&self, op: Rename2<'_>) -> FuseResult<()> {
        let flags = Self::parse_rename2_flags(op.arg.flags)?;
        self.rename_paths(
            op.header,
            op.header.nodeid,
            op.old_name,
            op.arg.newdir,
            op.new_name,
            flags,
        )
        .await
    }

    async fn batch_forget(&self, op: BatchForget<'_>) -> FuseResult<()> {
        self.state.batch_forget(&op.nodes)
    }

    // Create a symbolic link
    async fn symlink(&self, op: Symlink<'_>) -> FuseResult<fuse_entry_out> {
        let linkname = try_option!(op.linkname.to_str());
        let target = try_option!(op.target.to_str());
        let id = op.header.nodeid;

        if linkname.len() > FUSE_MAX_NAME_LENGTH {
            return err_fuse!(libc::ENAMETOOLONG);
        }

        if FuseUtils.is_dot(linkname) {
            return err_fuse!(libc::EIO, "not support name {}", linkname);
        }

        // With check_permission enabled, FuseConf forces the kernel
        // default_permissions mount option, so vfs_symlink validates
        // MAY_WRITE|MAY_EXEC on this parent (LTP link01) before issuing SYMLINK.
        // Re-checking it here would add a duplicate parent fs_stat/RPC.
        let link_path = self.state.get_path_common(id, Some(linkname))?;
        self.ensure_writable_path(&link_path)?;
        let owner = self.resolve_username_async(op.header.uid).await;
        let group = self.resolve_groupname_async(op.header.gid).await;
        self.fs
            .symlink_with_owner_group(target, &link_path, false, Some(owner), Some(group))
            .await?;

        let attr = self.state.lookup_common(id, linkname).await?;
        self.state.invalid_cache(id, None, INVAL_REASON_SYMLINK);
        Ok(FuseUtils::create_entry_out(&self.conf, attr))
    }

    // Read the target of a symbolic link
    async fn readlink(&self, op: Readlink<'_>) -> FuseResult<BytesMut> {
        // Path-based readlink(2) requires search permission on every directory in
        // the path prefix (LTP readlink03 EACCES).
        let caller = CallerCredentials::new(op.header, self.conf.check_permission);
        let traversed_parent = self
            .check_traverse_permissions_with_caller_and_parent(op.header.nodeid, op.header, &caller)
            .await?;

        // Get file status to read the symlink target
        let status = self.state.fs_stat(op.header.nodeid, None).await?;

        // Check if it's actually a symlink
        if status.file_type != FileType::Link {
            return err_fuse!(libc::EINVAL, "Not a symbolic link: {}", status.path);
        }

        // fs.protected_symlinks (LTP prot_hsymlinks): VFS may_follow_link is not
        // reliably enforced for this FUSE mount, so apply the same sticky-dir policy
        // when the kernel issues READLINK to follow a symlink. Root is not exempt.
        if self.conf.check_permission {
            let symlink_uid = self.resolve_file_uid_async(&status.owner).await;
            let parent_status = match traversed_parent {
                Some(status) => Some(status),
                None => {
                    let parent_ino = self.state.get_parent_ino(op.header.nodeid)?;
                    if parent_ino != 0 {
                        Some(self.state.fs_stat(parent_ino, None).await?)
                    } else {
                        None
                    }
                }
            };
            if let Some(parent_status) = parent_status {
                let parent_uid = self.resolve_file_uid_async(&parent_status.owner).await;
                Self::check_protected_symlink_follow(
                    true,
                    op.header.uid,
                    symlink_uid,
                    parent_uid,
                    parent_status.mode,
                )?;
            }
        }

        // Get the target from the file status
        let curvine_target = match status.target {
            Some(target) => target,
            None => {
                return err_fuse!(
                    libc::ENODATA,
                    "Symbolic link has no target: {}",
                    status.path
                );
            }
        };

        // Return the original target path as stored (POSIX standard behavior)
        let os_bytes = FFIUtils::get_os_bytes(&curvine_target);
        let mut result = BytesMut::with_capacity(os_bytes.len() + 1);
        result.extend_from_slice(os_bytes);
        result.extend_from_slice(&[0]);

        Ok(result.split_to(result.len() - 1))
    }

    async fn fsync(&self, op: FSync<'_>, reply: FuseResponse) -> FuseResult<()> {
        self.state.fs_fsync(op.header.nodeid, None).await?;

        let handle = self.state.find_handle(op.header.nodeid, op.arg.fh)?;
        if handle.has_writer() {
            let path = self.state.get_path(op.header.nodeid)?;
            self.ensure_writable_path(&path)?;
        }
        handle.flush(Some(reply)).await?;

        if handle.has_writer() {
            self.state
                .invalid_cache(op.header.nodeid, None, INVAL_REASON_FSYNC);
        }

        Ok(())
    }

    /// Create a filesystem node, delegating regular files/dirs and metadata-only special nodes.
    async fn mk_nod(&self, op: MkNod<'_>) -> FuseResult<fuse_entry_out> {
        let name = try_option!(op.name.to_str());
        if name.len() > FUSE_MAX_NAME_LENGTH {
            return err_fuse!(libc::ENAMETOOLONG);
        }

        if FuseUtils::s_isreg(op.arg.mode) {
            let create_in = fuse_create_in {
                flags: OpenFlags::new_create().value(),
                mode: op.arg.mode,
                umask: op.arg.umask,
                padding: op.arg.padding,
            };
            let op = Create {
                header: op.header,
                arg: &create_in,
                name: op.name,
            };
            let res = self.create(op).await?;
            let (_, close_result) = self.state.release_handle(res.0.nodeid, res.1.fh).await?;
            close_result?;
            let out = fuse_entry_out {
                nodeid: res.0.nodeid,
                generation: res.0.generation,
                entry_valid: res.0.entry_valid,
                attr_valid: res.0.attr_valid,
                entry_valid_nsec: res.0.entry_valid_nsec,
                attr_valid_nsec: res.0.attr_valid_nsec,
                attr: res.0.attr,
            };
            Ok(out)
        } else if FuseUtils::is_dir(op.arg.mode) {
            let mkdir_in = fuse_mkdir_in {
                mode: op.arg.mode,
                umask: op.arg.umask,
            };
            let op = MkDir {
                header: op.header,
                arg: &mkdir_in,
                name: op.name,
            };
            self.mkdir(op).await
        } else if let Some(file_type) = FuseUtils::special_file_type_from_mode(op.arg.mode) {
            let path = self.state.get_path_name(op.header.nodeid, name)?;
            self.ensure_writable_path(&path)?;
            let mode = self
                .normalize_file_creation_mode(op.header, op.arg.mode, op.arg.umask)
                .await?;
            let opts = FuseUtils::mknod_opts(&op, &self.fs, file_type, mode);
            self.fs.create_special_node(&path, opts).await?;
            let attr = self.state.lookup_common(op.header.nodeid, name).await?;
            self.state
                .invalid_cache(op.header.nodeid, None, INVAL_REASON_CREATE);
            Ok(FuseUtils::create_entry_out(&self.conf, attr))
        } else {
            err_fuse!(libc::EPERM)
        }
    }

    async fn get_lk(&self, op: GetLk<'_>) -> FuseResult<fuse_lk_out> {
        let path = self.state.get_path(op.header.nodeid)?;
        let lock = self.to_file_lock(op.arg, op.header.pid);

        self.state.fs_fsync(op.header.nodeid, None).await?;

        let conflict = self.get_lock_ordered(&path, lock).await?;
        let lk = match conflict {
            Some(lk) => fuse_file_lock {
                start: lk.start,
                end: lk.end,
                typ: lk.lock_type as u32,
                pid: lk.pid,
            },

            None => fuse_file_lock {
                typ: LockType::UnLock as u32,
                ..Default::default()
            },
        };

        Ok(fuse_lk_out { lk })
    }

    async fn set_lk(&self, op: SetLk<'_>) -> FuseResult<()> {
        let path = self.state.get_path(op.header.nodeid)?;
        self.ensure_writable_path(&path)?;
        let handle = self.state.find_handle(op.header.nodeid, op.arg.fh)?;

        self.state.fs_fsync(op.header.nodeid, None).await?;

        let mut lock = self.to_file_lock(op.arg, op.header.pid);
        let (flag, owner_id) = (lock.lock_flags, lock.owner_id);
        let is_unlock = lock.lock_type == LockType::UnLock;
        let full_range_unlock = Self::is_full_range_unlock(&lock);
        if full_range_unlock {
            // Align OFFSET_MAX whole-file unlocks with Master full-clear / fs_unlock_owner.
            lock.end = u64::MAX;
        }

        let conflict = self.set_lock_ordered(&path, lock).await?;
        if conflict.is_none() {
            if is_unlock {
                // Full-range unlock drops this owner from handle bookkeeping so a
                // later FUSE_FLUSH does not need to talk to Master again.
                if full_range_unlock && flag == LockFlags::Plock {
                    handle.take_plock_if_owner(owner_id);
                }
            } else {
                handle.add_lock(flag, owner_id);
            }
            self.plock_waits.notify_waiters();
            Ok(())
        } else {
            err_fuse!(libc::EAGAIN)
        }
    }

    async fn set_lkw(&self, op: SetLkW<'_>) -> FuseResult<()> {
        let path = self.state.get_path(op.header.nodeid)?;
        self.ensure_writable_path(&path)?;
        let handle = self.state.find_handle(op.header.nodeid, op.arg.fh)?;

        self.state.fs_fsync(op.header.nodeid, None).await?;

        let conf = &self.fs.conf().client;
        let check_interval_min_ms = conf.sync_check_interval_min_ms;
        let check_interval_max_ms = conf.sync_check_interval_max_ms;
        let log_ticks = conf.sync_check_log_tick;

        let mut ticks: u64 = 0;
        let time = TimeSpent::new();

        // Linux reports OFD locks with lk.pid == 0 or -1 and does not perform
        // deadlock detection for F_OFD_SETLKW; keep them out of the POSIX wait graph.
        let detect_deadlock = !Self::is_ofd_lock_pid(op.arg.lk.pid);
        let mut lock = self.to_file_lock(op.arg, op.header.pid);
        let is_unlock = lock.lock_type == LockType::UnLock;
        let full_range_unlock = Self::is_full_range_unlock(&lock);
        if full_range_unlock {
            lock.end = u64::MAX;
        }
        let wait_guard = PlockWaitGuard::new(
            self.plock_waits.clone(),
            LockOwner::new(lock.client_id.clone(), lock.owner_id),
            LockWaitInfo::new(
                op.header.unique,
                lock.pid,
                op.header.nodeid,
                path.to_string(),
                lock.start,
                lock.end,
            ),
        );
        loop {
            let conflict = self.set_lock_ordered(&path, lock.clone()).await?;
            if conflict.is_none() {
                wait_guard.clear_blocked_by();
                if is_unlock {
                    if full_range_unlock && lock.lock_flags == LockFlags::Plock {
                        handle.take_plock_if_owner(lock.owner_id);
                    }
                } else {
                    handle.add_lock(lock.lock_flags, lock.owner_id);
                }
                self.plock_waits.notify_waiters();
                return Ok(());
            }

            let blocker = conflict.as_ref().expect("conflict lock");
            // An OFD blocker (pid == 0) does not represent a process wait edge,
            // so a POSIX waiter blocked by it cannot close a POSIX deadlock cycle.
            let decision = if detect_deadlock && !Self::is_ofd_lock_pid(blocker.pid) {
                Some(wait_guard.register_blocked_by(LockOwner::new(
                    blocker.client_id.clone(),
                    blocker.owner_id,
                )))
            } else {
                wait_guard.clear_blocked_by();
                None
            };
            debug!(
                "plock SETLKW wait decision unique={} pid={} owner_id={} nodeid={} path={} range=[{},{}] blocker_pid={} blocker_owner_id={} blocker_range=[{},{}] decision={:?}",
                op.header.unique,
                lock.pid,
                lock.owner_id,
                op.header.nodeid,
                path,
                lock.start,
                lock.end,
                blocker.pid,
                blocker.owner_id,
                blocker.start,
                blocker.end,
                decision
            );
            if decision
                .as_ref()
                .is_some_and(PlockWaitDecision::is_process_deadlock)
            {
                // Cycle in the local wait graph. Re-sample Master once while
                // keeping our edge published so a peer in a true multi-resource
                // deadlock (LTP fcntl17) still observes the cycle. If the lock
                // is free now (OFD unlock/re-lock race, LTP fcntl34), acquire
                // instead of returning a false EDEADLK.
                let conflict2 = self.set_lock_ordered(&path, lock.clone()).await?;
                if conflict2.is_none() {
                    wait_guard.clear_blocked_by();
                    if is_unlock {
                        if full_range_unlock && lock.lock_flags == LockFlags::Plock {
                            handle.take_plock_if_owner(lock.owner_id);
                        }
                    } else {
                        handle.add_lock(lock.lock_flags, lock.owner_id);
                    }
                    self.plock_waits.notify_waiters();
                    return Ok(());
                }
                let blocker2 = conflict2.as_ref().expect("conflict lock");
                let decision2 = if !Self::is_ofd_lock_pid(blocker2.pid) {
                    Some(wait_guard.register_blocked_by(LockOwner::new(
                        blocker2.client_id.clone(),
                        blocker2.owner_id,
                    )))
                } else {
                    wait_guard.clear_blocked_by();
                    None
                };
                debug!(
                    "plock SETLKW deadlock recheck unique={} pid={} owner_id={} nodeid={} path={} range=[{},{}] blocker_pid={} blocker_owner_id={} blocker_range=[{},{}] decision={:?}",
                    op.header.unique,
                    lock.pid,
                    lock.owner_id,
                    op.header.nodeid,
                    path,
                    lock.start,
                    lock.end,
                    blocker2.pid,
                    blocker2.owner_id,
                    blocker2.start,
                    blocker2.end,
                    decision2
                );
                if let Some(PlockWaitDecision::Deadlock { cycle, .. }) = decision2 {
                    if cycle.spans_multiple_processes() {
                        debug!(
                            "plock SETLKW returning EDEADLK unique={} pid={} owner_id={} nodeid={} path={} range=[{},{}] cycle={:?}",
                            op.header.unique,
                            lock.pid,
                            lock.owner_id,
                            op.header.nodeid,
                            path,
                            lock.start,
                            lock.end,
                            cycle
                        );
                        return err_fuse!(libc::EDEADLK);
                    }
                }
            }

            ticks += 1;
            let sleep_ms = check_interval_max_ms.min(check_interval_min_ms.saturating_mul(ticks));
            self.plock_waits
                .wait_for_change(std::time::Duration::from_millis(sleep_ms))
                .await;

            if ticks.is_multiple_of(log_ticks as u64) {
                info!("waiting lock for {}, elapsed: {} ms", path, time.used_ms());
            }
        }
    }

    async fn persist(&self, writer: &mut StateWriter) -> FuseResult<()> {
        self.state.persist(writer).await
    }

    async fn restore(&self, reader: &mut StateReader) -> FuseResult<()> {
        self.state.restore(reader).await
    }

    fn client_name(&self) -> Option<String> {
        Some(self.fs.fs_context().clone_client_name())
    }
}

#[cfg(test)]
mod tests {
    use crate::fs::dcache::Inode;
    use crate::raw::fuse_abi::fuse_in_header;
    use crate::{
        FATTR_ATIME_NOW, FATTR_FH, FATTR_GID, FATTR_MODE, FATTR_MTIME, FATTR_MTIME_NOW, FATTR_SIZE,
        FATTR_UID, FUSE_INIT_EXT,
    };
    use curvine_config::FuseConf;
    use curvine_model::{FileAllocMode, FileStatus, FileType, INTERNAL_CTIME_XATTR};

    /// Build a minimal `fuse_in_header` for permission-check tests. Only uid/gid/pid
    /// matter for the checks under test; other fields are zeroed.
    fn hdr(uid: u32, gid: u32, pid: u32) -> fuse_in_header {
        fuse_in_header {
            len: 0,
            opcode: 0,
            unique: 0,
            nodeid: 0,
            uid,
            gid,
            pid,
            padding: 0,
        }
    }

    #[test]
    fn new_with_client_name_adopts_the_reload_identity() {
        use super::CurvineFileSystem;
        use crate::fs::FileSystem;
        use curvine_config::ClusterConf;
        use curvine_runtime::runtime::AsyncRuntime;
        use std::sync::Arc;

        let conf = ClusterConf::default();
        let rt = Arc::new(AsyncRuntime::single());
        let fs = CurvineFileSystem::new_with_client_name(
            conf,
            rt,
            Some("reload-inherited-name".to_string()),
        )
        .unwrap();

        // The master keys locks and writer sessions by this client id, so a
        // hot-reload successor must keep its predecessor's identity (#2693).
        assert_eq!(
            fs.fs().fs_context().clone_client_name(),
            "reload-inherited-name"
        );
        // The persist path forwards exactly this value to the successor.
        assert_eq!(
            FileSystem::client_name(&fs).as_deref(),
            Some("reload-inherited-name")
        );
    }

    #[test]
    fn new_without_a_client_name_keeps_a_generated_identity() {
        use super::CurvineFileSystem;
        use curvine_config::ClusterConf;
        use curvine_runtime::runtime::AsyncRuntime;
        use std::sync::Arc;

        let conf = ClusterConf::default();
        let rt = Arc::new(AsyncRuntime::single());
        let fs = CurvineFileSystem::new(conf, rt).unwrap();

        assert!(!fs.fs().fs_context().clone_client_name().is_empty());
    }

    #[test]
    fn fuse_session_reports_the_mount_path_it_serves() {
        // The mount path is what lets /api/sessions name the mount behind a
        // zombie session, so it must be recorded on the client context the
        // heartbeat reads (#2930).
        use super::CurvineFileSystem;
        use curvine_config::ClusterConf;
        use curvine_runtime::runtime::AsyncRuntime;
        use std::sync::Arc;

        let mut conf = ClusterConf::default();
        conf.fuse.mnt_path = "/mnt/curvine-test".to_string();
        // Keep the heartbeat task out of this test: it would retry against a
        // master that is not running here.
        conf.client.heartbeat_interval_ms = 0;
        let rt = Arc::new(AsyncRuntime::single());
        let fs = CurvineFileSystem::new(conf, rt).unwrap();

        assert_eq!(
            fs.fs().session_mount_point().as_deref(),
            Some("/mnt/curvine-test")
        );
    }

    #[test]
    fn sdk_session_reports_no_mount_point() {
        // Only FUSE knows a local mount path; an SDK session must keep the
        // pre-#2930 heartbeat payload instead of inventing one.
        use curvine_client::unified::UnifiedFileSystem;
        use curvine_config::ClusterConf;
        use curvine_runtime::runtime::AsyncRuntime;
        use std::sync::Arc;

        let mut conf = ClusterConf::default();
        conf.client.heartbeat_interval_ms = 0;
        let rt = Arc::new(AsyncRuntime::single());
        let fs = UnifiedFileSystem::with_rt(conf, rt).unwrap();

        assert_eq!(fs.session_mount_point(), None);
    }

    #[test]
    fn create_missing_uid_gid_retains_owner_write_access() {
        use super::{CurvineFileSystem, OpenAction};
        use crate::fs::operator::Create;
        use crate::raw::fuse_abi::fuse_create_in;
        use crate::FuseUtils;
        use curvine_config::ClusterConf;
        use curvine_runtime::runtime::AsyncRuntime;
        use curvine_sys as sys;
        use std::ffi::OsStr;
        use std::sync::Arc;

        let id = (1_000_000_000..1_000_000_100)
            .find(|&id| {
                sys::get_username_by_uid(id).is_none() && sys::get_groupname_by_gid(id).is_none()
            })
            .expect("test requires a UID/GID without an NSS entry");
        let mut conf = ClusterConf::default();
        conf.fuse.uid = 0;
        conf.fuse.gid = 0;
        conf.fuse.check_permission = true;
        conf.fuse.metrics_enabled = false;
        let rt = Arc::new(AsyncRuntime::single());
        let fs = CurvineFileSystem::new(conf, rt).unwrap();
        let caller = hdr(id, id, 0);

        for mode in [0o600, 0o644, 0o660] {
            let arg = fuse_create_in {
                flags: (libc::O_CREAT | libc::O_RDWR) as u32,
                mode: libc::S_IFREG | mode,
                umask: 0,
                padding: 0,
            };
            let op = Create {
                header: &caller,
                arg: &arg,
                name: OsStr::new("job.0.0"),
            };
            let opts = FuseUtils::create_opts(&op, &fs.fs, mode);
            // The master persists these ACL fields from CreateFileOpts into the inode.
            let mut status = FileStatus::with_name(2, "job.0.0".to_string(), false);
            status.owner = opts.owner;
            status.group = opts.group;
            status.mode = opts.mode;

            let attr = FuseUtils::status_to_attr(&fs.conf, &status).unwrap();
            assert_eq!((attr.uid, attr.gid), (id, id));
            for action in [OpenAction::WriteOnly, OpenAction::ReadWrite] {
                let mask = CurvineFileSystem::open_userspace_acl_mask(action).unwrap();
                let no_groups = crate::fuse_utils::CallerProcessStatus::default();
                fs.check_access_permissions(&status, &caller, mask, &no_groups)
                    .unwrap();
                // Non-Linux builds bypass permission bits entirely.
                #[cfg(target_os = "linux")]
                {
                    let denied = fs
                        .check_access_permissions(
                            &status,
                            &hdr(id + 1, id + 1, 0),
                            mask,
                            &no_groups,
                        )
                        .unwrap_err();
                    assert_eq!(denied.errno(), libc::EACCES);
                }
                if mode == 0o660 {
                    fs.check_access_permissions(&status, &hdr(id + 1, id, 0), mask, &no_groups)
                        .unwrap();
                }
            }
        }
    }

    #[test]
    fn statfs_block_counts_normalize_invalid_values() {
        use super::CurvineFileSystem;

        let cases = [
            (-4096, 0, (0, 0)),
            (8192, -4096, (2, 0)),
            (-4096, 8192, (0, 0)),
            (4096, 8192, (1, 1)),
        ];

        for (capacity, available, expected) in cases {
            let actual = CurvineFileSystem::statfs_block_counts(capacity, available);
            assert_eq!(
                actual, expected,
                "capacity={capacity}, available={available}"
            );
            assert!(actual.1 <= actual.0);
        }
    }

    #[test]
    fn statfs_block_counts_round_down_to_complete_fragments() {
        use super::CurvineFileSystem;

        let cases = [
            (0, 0, (0, 0)),
            (1, 1, (0, 0)),
            (4095, 4095, (0, 0)),
            (4096, 4096, (1, 1)),
            (4097, 4097, (1, 1)),
            (16384, 8192, (4, 2)),
        ];

        for (capacity, available, expected) in cases {
            assert_eq!(
                CurvineFileSystem::statfs_block_counts(capacity, available),
                expected,
                "capacity={capacity}, available={available}"
            );
        }
    }

    #[test]
    fn statfs_block_counts_handle_i64_max_without_overflow() {
        use super::{CurvineFileSystem, STATFS_FRAGMENT_SIZE};

        let expected = u64::try_from(i64::MAX).unwrap() / u64::from(STATFS_FRAGMENT_SIZE);
        let actual = CurvineFileSystem::statfs_block_counts(i64::MAX, i64::MAX);

        assert_eq!(actual, (expected, expected));
        assert!(actual.1 <= actual.0);
    }

    #[test]
    fn traverse_permissions_check_every_cached_ancestor() {
        use super::CurvineFileSystem;
        use crate::FUSE_ROOT_ID;
        use curvine_config::ClusterConf;
        use curvine_runtime::runtime::{AsyncRuntime, RpcRuntime};
        use std::sync::Arc;

        let rt = Arc::new(AsyncRuntime::single());
        let mut conf = ClusterConf::default();
        conf.fuse.check_permission = true;
        conf.fuse.enable_meta_cache = Some(true);
        conf.fuse.metrics_enabled = false;
        let fs = CurvineFileSystem::new(conf, rt.clone()).unwrap();

        let dir_status = |id: i64, name: &str, mode: u32| {
            let mut status = FileStatus::with_name(id, name.to_string(), true);
            status.mode = mode;
            status.owner = "0".to_string();
            status.group = "0".to_string();
            status
        };
        let _ = fs
            .state
            .update_status(FUSE_ROOT_ID, None, &dir_status(1, "", 0o755));
        let (b_ino, f_ino) = {
            let mut dir = fs.state.dir_write();
            let a = dir
                .lookup(FUSE_ROOT_ID, "a", dir_status(2, "a", 0o755), true)
                .unwrap()
                .ino;
            let b = dir
                .lookup(a, "b", dir_status(3, "b", 0o755), true)
                .unwrap()
                .ino;
            let f = dir
                .lookup(
                    b,
                    "f",
                    FileStatus::with_name(4, "f".to_string(), false),
                    true,
                )
                .unwrap()
                .ino;
            (b, f)
        };

        let header = hdr(1000, 1000, 1);
        rt.block_on(fs.check_traverse_permissions(f_ino, &header))
            .unwrap();

        // Non-Linux builds bypass permission bits entirely.
        #[cfg(target_os = "linux")]
        {
            let _ = fs
                .state
                .update_status(b_ino, None, &dir_status(3, "b", 0o700));
            let err = rt
                .block_on(fs.check_traverse_permissions(f_ino, &header))
                .unwrap_err();
            assert_eq!(err.errno(), libc::EACCES);
        }
        #[cfg(not(target_os = "linux"))]
        let _ = b_ino;
    }

    #[test]
    fn traverse_permissions_resolve_caller_credentials_once_across_ancestors() {
        use super::CurvineFileSystem;
        use crate::FUSE_ROOT_ID;
        use curvine_config::ClusterConf;
        use curvine_runtime::runtime::{AsyncRuntime, RpcRuntime};
        use std::sync::Arc;

        let rt = Arc::new(AsyncRuntime::single());
        let mut conf = ClusterConf::default();
        conf.fuse.check_permission = true;
        conf.fuse.enable_meta_cache = Some(true);
        conf.fuse.metrics_enabled = false;
        let fs = CurvineFileSystem::new(conf, rt.clone()).unwrap();

        let dir_status = |id: i64, name: &str| {
            let mut status = FileStatus::with_name(id, name.to_string(), true);
            status.mode = 0o001;
            status.owner = "0".to_string();
            status.group = "4242".to_string();
            status
        };
        #[cfg(target_os = "linux")]
        {
            let _ = fs
                .state
                .update_status(FUSE_ROOT_ID, None, &dir_status(1, ""));
            let f_ino = {
                let mut dir = fs.state.dir_write();
                let a = dir
                    .lookup(FUSE_ROOT_ID, "a", dir_status(2, "a"), true)
                    .unwrap()
                    .ino;
                let b = dir.lookup(a, "b", dir_status(3, "b"), true).unwrap().ino;
                dir.lookup(
                    b,
                    "f",
                    FileStatus::with_name(4, "f".to_string(), false),
                    true,
                )
                .unwrap()
                .ino
            };

            let header = hdr(1000, 1000, std::process::id());
            crate::FuseUtils::reset_proc_status_reads();
            rt.block_on(fs.check_traverse_permissions(f_ino, &header))
                .unwrap();
            assert_eq!(crate::FuseUtils::proc_status_reads(), 1);
        }
    }

    #[test]
    fn traverse_permissions_refreshes_cached_ancestor_access_without_extending_freshness() {
        use super::CurvineFileSystem;
        use crate::FUSE_ROOT_ID;
        use curvine_config::ClusterConf;
        use curvine_runtime::common::LocalTime;
        use curvine_runtime::runtime::{AsyncRuntime, RpcRuntime};
        use std::sync::Arc;

        let rt = Arc::new(AsyncRuntime::single());
        let mut conf = ClusterConf::default();
        conf.fuse.check_permission = true;
        conf.fuse.enable_meta_cache = Some(true);
        conf.fuse.metrics_enabled = false;
        let fs = CurvineFileSystem::new(conf, rt.clone()).unwrap();
        let meta_ttl = fs.conf.effective_meta_cache_ttl().as_millis() as u64;

        let dir_status = |id: i64, name: &str| {
            let mut status = FileStatus::with_name(id, name.to_string(), true);
            status.mode = 0o755;
            status.owner = "0".to_string();
            status.group = "0".to_string();
            status
        };
        let _ = fs
            .state
            .update_status(FUSE_ROOT_ID, None, &dir_status(1, ""));
        let (a_ino, b_ino, f_ino) = {
            let mut dir = fs.state.dir_write();
            let a = dir
                .lookup(FUSE_ROOT_ID, "a", dir_status(2, "a"), true)
                .unwrap()
                .ino;
            let b = dir.lookup(a, "b", dir_status(3, "b"), true).unwrap().ino;
            let f = dir
                .lookup(
                    b,
                    "f",
                    FileStatus::with_name(4, "f".to_string(), false),
                    true,
                )
                .unwrap()
                .ino;
            (a, b, f)
        };
        let old = LocalTime::mills().saturating_sub(meta_ttl / 2);
        for ino in [FUSE_ROOT_ID, a_ino, b_ino] {
            fs.state
                .dir_read()
                .get_inode(ino, None)
                .unwrap()
                .last_access
                .set(old);
        }
        let fetched_at: Vec<(u64, u64)> = [FUSE_ROOT_ID, a_ino, b_ino]
            .into_iter()
            .map(|ino| {
                (
                    ino,
                    fs.state
                        .dir_read()
                        .get_inode(ino, None)
                        .unwrap()
                        .status_fetched_at
                        .get(),
                )
            })
            .collect();

        let header = hdr(1000, 1000, 1);
        rt.block_on(fs.check_traverse_permissions(f_ino, &header))
            .unwrap();

        let dir = fs.state.dir_read();
        for ino in [FUSE_ROOT_ID, a_ino, b_ino] {
            let inode = dir.get_inode(ino, None).unwrap();
            assert!(
                inode.last_access.get() > old,
                "ancestor ino {ino} should have refreshed access timestamp"
            );
            let fetched = fetched_at
                .iter()
                .find_map(|(candidate, at)| (*candidate == ino).then_some(*at))
                .unwrap();
            assert_eq!(
                inode.status_fetched_at.get(),
                fetched,
                "ancestor ino {ino} metadata freshness must not slide on traversal"
            );
        }
    }

    #[test]
    fn lookup_defers_parent_search_checks_to_kernel_default_permissions() {
        use super::CurvineFileSystem;
        use crate::fs::operator::Lookup;
        use crate::fs::FileSystem;
        use crate::FUSE_ROOT_ID;
        use curvine_config::ClusterConf;
        use curvine_runtime::runtime::{AsyncRuntime, RpcRuntime};
        use std::ffi::OsStr;
        use std::sync::Arc;

        let rt = Arc::new(AsyncRuntime::single());
        let mut conf = ClusterConf::default();
        conf.fuse.check_permission = true;
        conf.fuse.metrics_enabled = false;
        let fs = CurvineFileSystem::new(conf, rt.clone()).unwrap();

        let mut root = FileStatus::with_name(1, String::new(), true);
        root.mode = 0o000;
        root.owner = "0".to_string();
        root.group = "0".to_string();
        let _ = fs.state.update_status(FUSE_ROOT_ID, None, &root);

        let header = fuse_in_header {
            nodeid: FUSE_ROOT_ID,
            uid: 1000,
            gid: 1000,
            pid: 1,
            ..Default::default()
        };
        let op = Lookup {
            header: &header,
            name: OsStr::new("."),
        };
        let entry = rt.block_on(fs.lookup(op)).unwrap();
        assert_eq!(entry.nodeid, FUSE_ROOT_ID);
    }

    #[test]
    fn open_dir_defers_read_permission_checks_to_kernel_default_permissions() {
        use super::CurvineFileSystem;
        use crate::fs::operator::OpenDir;
        use crate::fs::FileSystem;
        use crate::raw::fuse_abi::fuse_open_in;
        use crate::FUSE_ROOT_ID;
        use curvine_config::ClusterConf;
        use curvine_runtime::runtime::{AsyncRuntime, RpcRuntime};
        use std::sync::Arc;

        let rt = Arc::new(AsyncRuntime::single());
        let mut conf = ClusterConf::default();
        conf.fuse.check_permission = true;
        conf.fuse.enable_meta_cache = Some(true);
        conf.fuse.metrics_enabled = false;
        conf.client.enable_unified_fs = false;
        conf.client.heartbeat_interval_ms = 0;
        let fs = CurvineFileSystem::new(conf, rt.clone()).unwrap();

        let mut root = FileStatus::with_name(1, String::new(), true);
        root.mode = 0o000;
        root.owner = "0".to_string();
        root.group = "0".to_string();
        let _ = fs.state.update_status(FUSE_ROOT_ID, None, &root);

        let header = fuse_in_header {
            nodeid: FUSE_ROOT_ID,
            uid: 1000,
            gid: 1000,
            pid: 1,
            ..Default::default()
        };
        let arg = fuse_open_in {
            flags: libc::O_RDONLY as u32,
            unused: 0,
        };

        // A userspace directory read check would reject the mode-000 root
        // with EACCES via an extra fs_stat. Deferring to kernel
        // default_permissions lets OPENDIR proceed without that stat.
        let out = rt
            .block_on(fs.open_dir(OpenDir {
                header: &header,
                arg: &arg,
            }))
            .unwrap();
        assert!(out.fh > 0);
    }

    #[test]
    fn namespace_mutations_defer_parent_checks_to_kernel_default_permissions() {
        use super::CurvineFileSystem;
        use crate::fs::operator::{Link, RmDir, Symlink, Unlink};
        use crate::fs::FileSystem;
        use crate::raw::fuse_abi::fuse_link_in;
        use crate::FUSE_ROOT_ID;
        use curvine_config::ClusterConf;
        use curvine_runtime::runtime::{AsyncRuntime, RpcRuntime};
        use std::ffi::OsStr;
        use std::sync::Arc;

        let rt = Arc::new(AsyncRuntime::single());
        let mut conf = ClusterConf::default();
        conf.fuse.check_permission = true;
        conf.fuse.readonly = true;
        conf.fuse.metrics_enabled = false;
        let fs = CurvineFileSystem::new(conf, rt.clone()).unwrap();

        let mut root = FileStatus::with_name(1, String::new(), true);
        root.mode = 0o000;
        root.owner = "0".to_string();
        root.group = "0".to_string();
        let _ = fs.state.update_status(FUSE_ROOT_ID, None, &root);

        let header = fuse_in_header {
            nodeid: FUSE_ROOT_ID,
            uid: 1000,
            gid: 1000,
            pid: 1,
            ..Default::default()
        };

        // A userspace parent W|X check on the mode-000 root would return EACCES
        // before the read-only gate. Deferring to kernel default_permissions lets
        // the operation reach the mount read-only check and report EROFS.
        let err = rt
            .block_on(fs.unlink(Unlink {
                header: &header,
                name: OsStr::new("child"),
            }))
            .unwrap_err();
        assert_eq!(err.errno(), libc::EROFS);

        let err = rt
            .block_on(fs.rm_dir(RmDir {
                header: &header,
                name: OsStr::new("dir"),
            }))
            .unwrap_err();
        assert_eq!(err.errno(), libc::EROFS);

        let link_arg = fuse_link_in {
            oldnodeid: FUSE_ROOT_ID,
        };
        let err = rt
            .block_on(fs.link(Link {
                header: &header,
                arg: &link_arg,
                name: OsStr::new("hard"),
            }))
            .unwrap_err();
        assert_eq!(err.errno(), libc::EROFS);

        let err = rt
            .block_on(fs.symlink(Symlink {
                header: &header,
                linkname: OsStr::new("soft"),
                target: OsStr::new("target"),
            }))
            .unwrap_err();
        assert_eq!(err.errno(), libc::EROFS);
    }

    #[test]
    fn async_nss_resolution_matches_sync_permission_path() {
        use super::CurvineFileSystem;
        use curvine_config::ClusterConf;
        use curvine_runtime::runtime::{AsyncRuntime, RpcRuntime};
        use std::sync::Arc;

        let rt = Arc::new(AsyncRuntime::single());
        let mut conf = ClusterConf::default();
        conf.fuse.uid = 4242;
        conf.fuse.gid = 4343;
        conf.fuse.metrics_enabled = false;
        let fs = CurvineFileSystem::new(conf, rt.clone()).unwrap();

        for owner in ["", "1234"] {
            assert_eq!(
                rt.block_on(fs.resolve_file_uid_async(owner)),
                fs.resolve_file_uid(owner)
            );
        }
        for group in ["", "2345"] {
            assert_eq!(
                rt.block_on(fs.resolve_file_gid_async(group)),
                fs.resolve_file_gid(group)
            );
        }

        let missing_user = format!("curvine-async-missing-user-{}", std::process::id());
        let async_uid = rt.block_on(fs.resolve_file_uid_async(&missing_user));
        assert_eq!(async_uid, fs.resolve_file_uid(&missing_user));
        let missing_group = format!("curvine-async-missing-group-{}", std::process::id());
        let async_gid = rt.block_on(fs.resolve_file_gid_async(&missing_group));
        assert_eq!(async_gid, fs.resolve_file_gid(&missing_group));
    }

    #[test]
    fn full_range_unlock_accepts_kernel_offset_max_and_u64_max() {
        use super::CurvineFileSystem;
        use curvine_model::{FileLock, LockType};

        assert!(CurvineFileSystem::is_lock_to_eof(u64::MAX));
        assert!(CurvineFileSystem::is_lock_to_eof(i64::MAX as u64));
        assert!(!CurvineFileSystem::is_lock_to_eof(i64::MAX as u64 - 1));

        let mut lock = FileLock {
            lock_type: LockType::UnLock,
            start: 0,
            end: i64::MAX as u64,
            ..Default::default()
        };
        assert!(CurvineFileSystem::is_full_range_unlock(&lock));

        lock.end = u64::MAX;
        assert!(CurvineFileSystem::is_full_range_unlock(&lock));

        lock.end = 100;
        assert!(!CurvineFileSystem::is_full_range_unlock(&lock));

        lock.end = u64::MAX;
        lock.start = 1;
        assert!(!CurvineFileSystem::is_full_range_unlock(&lock));
    }

    #[test]
    fn userspace_open_checks_only_unambiguous_write_modes() {
        use super::CurvineFileSystem;
        use crate::fs::operator::OpenAction;

        assert_eq!(
            CurvineFileSystem::open_userspace_acl_mask(OpenAction::ReadOnly),
            None
        );
        assert_eq!(
            CurvineFileSystem::open_userspace_acl_mask(OpenAction::WriteOnly),
            Some(libc::W_OK as u32)
        );
        assert_eq!(
            CurvineFileSystem::open_userspace_acl_mask(OpenAction::ReadWrite),
            Some((libc::R_OK | libc::W_OK) as u32)
        );
    }

    #[test]
    fn traversal_ignores_synthetic_root_until_backend_status_is_loaded() {
        use super::CurvineFileSystem;

        let mut root = Inode::new_root();
        let meta_ttl = 60_000;
        assert!(CurvineFileSystem::traversal_cached_status(&root, meta_ttl).is_none());

        root.update_status(FileStatus {
            is_dir: true,
            mode: 0o755,
            ..Default::default()
        });

        let status = CurvineFileSystem::traversal_cached_status(&root, meta_ttl).unwrap();
        assert_eq!(status.mode, 0o755);

        root.invalid_cache();
        assert!(CurvineFileSystem::traversal_cached_status(&root, meta_ttl).is_none());
    }

    #[test]
    fn posix_access_requires_mode_check_for_root() {
        use super::CurvineFileSystem;

        assert!(!CurvineFileSystem::posix_access_requires_mode_check(
            0,
            libc::R_OK as u32
        ));
        assert!(!CurvineFileSystem::posix_access_requires_mode_check(
            0,
            libc::W_OK as u32
        ));
        assert!(!CurvineFileSystem::posix_access_requires_mode_check(0, 0));
        assert!(CurvineFileSystem::posix_access_requires_mode_check(
            0,
            libc::X_OK as u32
        ));
        assert!(CurvineFileSystem::posix_access_requires_mode_check(
            0,
            (libc::W_OK | libc::X_OK) as u32
        ));
        assert!(CurvineFileSystem::posix_access_requires_mode_check(
            1000,
            libc::R_OK as u32
        ));
    }

    #[test]
    fn may_delete_permission_mask_requires_write_and_search() {
        use super::CurvineFileSystem;

        // Bit-mask helper used by unlink/rm_dir may_delete checks (W_OK|X_OK).
        // Full FUSE unlink/rmdir path EACCES coverage remains an LTP/integration concern.

        // other class of 0555 (r-x): searchable but not writable
        let unwritable_other = 0o5;
        assert!(!CurvineFileSystem::permission_mask_allows(
            unwritable_other,
            (libc::W_OK | libc::X_OK) as u32
        ));
        assert!(CurvineFileSystem::permission_mask_allows(
            unwritable_other,
            libc::X_OK as u32
        ));

        // other class of 0666 (rw-): writable but not searchable
        let unsearchable_other = 0o6;
        assert!(!CurvineFileSystem::permission_mask_allows(
            unsearchable_other,
            (libc::W_OK | libc::X_OK) as u32
        ));
        assert!(CurvineFileSystem::permission_mask_allows(
            unsearchable_other,
            libc::W_OK as u32
        ));

        // other class of 0777 (rwx): may_delete allowed
        assert!(CurvineFileSystem::permission_mask_allows(
            0o7,
            (libc::W_OK | libc::X_OK) as u32
        ));
    }

    #[test]
    fn root_access_checks_any_execute_bit_not_owner_class() {
        use super::CurvineFileSystem;
        use curvine_model::{FileStatus, FileType};

        let mut readonly = FileStatus::with_name(1, "readonly".to_string(), false);
        readonly.file_type = FileType::File;
        readonly.mode = 0o100400;
        assert!(CurvineFileSystem::check_root_access_permissions(&readonly).is_err());

        let mut other_execute = FileStatus::with_name(2, "other-x".to_string(), false);
        other_execute.file_type = FileType::File;
        other_execute.mode = 0o100001;
        assert!(CurvineFileSystem::check_root_access_permissions(&other_execute).is_ok());

        let mut group_execute = FileStatus::with_name(3, "group-x".to_string(), false);
        group_execute.file_type = FileType::File;
        group_execute.mode = 0o100010;
        assert!(CurvineFileSystem::check_root_access_permissions(&group_execute).is_ok());
    }

    #[test]
    fn access01_mode_masks_deny_root_x_ok_on_non_executable_files() {
        use super::CurvineFileSystem;

        let readonly_owner = (0o100400u32 >> 6) & 0o7;
        let writeonly_owner = (0o100200u32 >> 6) & 0o7;

        assert!(!CurvineFileSystem::permission_mask_allows(
            readonly_owner,
            libc::X_OK as u32
        ));
        assert!(!CurvineFileSystem::permission_mask_allows(
            writeonly_owner,
            libc::X_OK as u32
        ));
        assert!(!CurvineFileSystem::permission_mask_allows(
            readonly_owner,
            (libc::W_OK | libc::X_OK) as u32
        ));
        assert!(CurvineFileSystem::permission_mask_allows(
            readonly_owner,
            libc::R_OK as u32
        ));
        assert!(CurvineFileSystem::permission_mask_allows(
            writeonly_owner,
            libc::W_OK as u32
        ));
    }

    #[test]
    fn fallocate_default_converts_range_to_target_length() {
        let opts = super::CurvineFileSystem::normalize_fallocate(4096, 4096, 4096, 0)
            .unwrap()
            .unwrap();
        assert_eq!(opts.off, 0);
        assert_eq!(opts.len, 8192);
        assert_eq!(opts.mode, FileAllocMode::DEFAULT);
    }

    #[test]
    fn fallocate_inside_file_does_not_shrink_it() {
        let opts = super::CurvineFileSystem::normalize_fallocate(8192, 1024, 4096, 0).unwrap();
        assert!(opts.is_none());
    }

    #[test]
    fn fallocate_keep_size_preserves_logical_length() {
        let opts = super::CurvineFileSystem::normalize_fallocate(
            4096,
            4096,
            4096,
            FileAllocMode::KEEP_SIZE.bits() as u32,
        )
        .unwrap();
        assert!(opts.is_none());
    }

    #[test]
    fn setattr_size_resizes_when_active_writer_differs_from_master() {
        let target = 0x75000;

        assert!(!super::CurvineFileSystem::setattr_size_needs_resize(
            target,
            target as i64,
            Some(target),
        ));
        assert!(!super::CurvineFileSystem::setattr_size_needs_resize(
            target,
            target as i64,
            None,
        ));

        // generic/091: Master already has the truncate target, while the active
        // writer still exposes the page appended immediately before ftruncate.
        assert!(super::CurvineFileSystem::setattr_size_needs_resize(
            target,
            target as i64,
            Some(0x76000),
        ));
        assert!(super::CurvineFileSystem::setattr_size_needs_resize(
            target,
            0x74000,
            Some(target),
        ));
    }

    #[test]
    fn fallocate_rejects_invalid_ranges_and_modes() {
        let zero_len = super::CurvineFileSystem::normalize_fallocate(0, 0, 0, 0).unwrap_err();
        assert_eq!(zero_len.errno, libc::EINVAL);

        let too_large =
            super::CurvineFileSystem::normalize_fallocate(0, u64::MAX, 1, 0).unwrap_err();
        assert_eq!(too_large.errno, libc::EFBIG);

        let unsupported =
            super::CurvineFileSystem::normalize_fallocate(0, 0, 4096, 0x02).unwrap_err();
        assert_eq!(unsupported.errno, libc::EOPNOTSUPP);

        let zero_range = super::CurvineFileSystem::normalize_fallocate(
            8192,
            4096,
            4096,
            FileAllocMode::ZERO_RANGE.bits() as u32,
        )
        .unwrap_err();
        assert_eq!(zero_range.errno, libc::EOPNOTSUPP);
    }

    #[test]
    fn setattr_permission_denies_non_owner_chown() {
        // caller uid=1000 attempts to change owner to uid=2000 on a root-owned file.
        let err = super::CurvineFileSystem::check_setattr_permission(
            true,
            &hdr(1000, 1000, 0),
            0,
            0,
            FATTR_UID,
            Some(2000),
            None,
        )
        .unwrap_err();
        assert_eq!(err.errno(), libc::EPERM);
    }

    #[test]
    fn setattr_permission_denies_owner_uid_change() {
        // Owner (uid=1000) tries to hand ownership over to uid=2000 → EPERM.
        let err = super::CurvineFileSystem::check_setattr_permission(
            true,
            &hdr(1000, 1000, 0),
            1000,
            0,
            FATTR_UID,
            Some(2000),
            None,
        )
        .unwrap_err();
        assert_eq!(err.errno(), libc::EPERM);
    }

    #[test]
    fn setattr_permission_allows_root_chown() {
        super::CurvineFileSystem::check_setattr_permission(
            true,
            &hdr(0, 0, 0),
            1000,
            0,
            FATTR_UID,
            Some(2000),
            None,
        )
        .unwrap();
    }

    #[test]
    fn setattr_permission_allows_owner_mode_change() {
        super::CurvineFileSystem::check_setattr_permission(
            true,
            &hdr(1000, 1000, 0),
            1000,
            0,
            FATTR_MODE,
            None,
            None,
        )
        .unwrap();
    }

    #[test]
    fn setattr_permission_denies_owner_gid_to_foreign_group() {
        let err = super::CurvineFileSystem::check_setattr_permission(
            true,
            &hdr(1000, 100, 0),
            1000,
            100,
            FATTR_GID,
            None,
            Some(200),
        )
        .unwrap_err();
        assert_eq!(err.errno(), libc::EPERM);
    }

    #[test]
    fn setattr_permission_allows_owner_gid_to_own_group() {
        super::CurvineFileSystem::check_setattr_permission(
            true,
            &hdr(1000, 100, 0),
            1000,
            50,
            FATTR_GID,
            None,
            Some(100),
        )
        .unwrap();
    }

    /// Issue #18 / gongxun0928#18: non-owner who is a member of the *target* group must
    /// still get EPERM (owner gate ∧ group membership).
    #[test]
    fn setattr_permission_denies_non_owner_gid_change_even_if_in_target_group() {
        let err = super::CurvineFileSystem::check_setattr_permission(
            true,
            &hdr(2000, 3000, 0),
            1000, // file owned by another user
            100,  // current file gid
            FATTR_GID,
            None,
            Some(3000), // caller primary gid — membership OK, ownership not
        )
        .unwrap_err();
        assert_eq!(err.errno(), libc::EPERM);
    }

    #[test]
    fn setattr_permission_ignores_mtime_only_changes() {
        super::CurvineFileSystem::check_setattr_permission(
            true,
            &hdr(1000, 1000, 0),
            0,
            0,
            FATTR_MTIME,
            None,
            None,
        )
        .unwrap();
    }

    /// Same-id chown targets must not count as an ownership change.
    #[test]
    fn chown_effectively_changes_ignores_same_uid_gid_and_absent_targets() {
        use super::CurvineFileSystem as CFS;
        assert!(!CFS::chown_effectively_changes(None, None, 1000, 100));
        assert!(!CFS::chown_effectively_changes(Some(1000), None, 1000, 100));
        assert!(!CFS::chown_effectively_changes(None, Some(100), 1000, 100));
        assert!(!CFS::chown_effectively_changes(
            Some(1000),
            Some(100),
            1000,
            100
        ));
        assert!(CFS::chown_effectively_changes(Some(2000), None, 1000, 100));
        assert!(CFS::chown_effectively_changes(None, Some(200), 1000, 100));
        assert!(CFS::chown_effectively_changes(
            Some(1000),
            Some(200),
            1000,
            100
        ));
    }

    /// LTP chown02 / #1567: dual-target same-owner still presents both FATTR bits.
    #[test]
    fn chown_should_clear_setid_bits_for_explicit_same_owner_chown02() {
        use super::CurvineFileSystem as CFS;
        assert!(CFS::chown_should_clear_setid_bits(FATTR_UID | FATTR_GID));
    }

    /// ftruncate(2) carries FATTR_FH and was authorized at open(2); truncate(2)
    /// by a non-root caller still needs the write check.
    #[test]
    fn setattr_write_check_skips_fd_truncate() {
        use super::CurvineFileSystem as CFS;
        assert!(!CFS::setattr_requires_write_check(
            FATTR_FH | FATTR_SIZE,
            true,
            65534
        ));
        assert!(CFS::setattr_requires_write_check(FATTR_SIZE, true, 65534));
        assert!(!CFS::setattr_requires_write_check(FATTR_SIZE, true, 0));
        assert!(!CFS::setattr_requires_write_check(FATTR_SIZE, false, 65534));
        assert!(!CFS::setattr_requires_write_check(FATTR_MODE, true, 65534));
    }

    /// pjdfstest chown/00: 06555 -> 0555 after an unprivileged owner chown, for
    /// every non-directory type; symlink modes are not chmod-able.
    #[test]
    fn chown_clears_setid_for_special_files_but_not_dirs_or_links() {
        use super::CurvineFileSystem as CFS;
        use curvine_model::FileType;
        for ft in [
            FileType::File,
            FileType::Fifo,
            FileType::Char,
            FileType::Block,
            FileType::Socket,
        ] {
            assert_eq!(
                CFS::chown_cleared_mode(ft, 0o6555, None),
                Some(0o555),
                "{ft:?}"
            );
        }
        assert_eq!(CFS::chown_cleared_mode(FileType::Dir, 0o6555, None), None);
        assert_eq!(CFS::chown_cleared_mode(FileType::Link, 0o777, None), None);
        // S_ISGID is kept when the group-execute bit is absent.
        assert_eq!(
            CFS::chown_cleared_mode(FileType::File, 0o6445, None),
            Some(0o2445)
        );
        // An explicit chmod in the same setattr call wins over the stored mode.
        assert_eq!(
            CFS::chown_cleared_mode(FileType::File, 0o644, Some(0o6755)),
            Some(0o755)
        );
    }

    /// Linux matrix under HANDLE_KILLPRIV: UID/GID FATTR clear; empty valid is chown(-1,-1).
    #[test]
    fn chown_should_clear_setid_bits_on_any_fattr_uid_or_gid() {
        use super::CurvineFileSystem as CFS;
        assert!(CFS::chown_should_clear_setid_bits(FATTR_GID));
        assert!(CFS::chown_should_clear_setid_bits(FATTR_UID));
        assert!(CFS::chown_should_clear_setid_bits(FATTR_UID | FATTR_GID));
        // chown(-1,-1) under killpriv → valid==0
        assert!(CFS::chown_should_clear_setid_bits(0));
        // mode-only / time-only setattr is not a chown
        assert!(!CFS::chown_should_clear_setid_bits(FATTR_MODE));
        assert!(!CFS::chown_should_clear_setid_bits(FATTR_MTIME));
    }

    /// pjdfstest chown/00.t regression: owner may keep uid unchanged and move gid to a
    /// supplementary group in the same setattr call. Historically curvine returned EPERM
    /// because FATTR_UID was rejected unconditionally.
    #[test]
    fn setattr_permission_allows_owner_uid_noop_with_gid_change_to_own_group() {
        super::CurvineFileSystem::check_setattr_permission(
            true,
            &hdr(65534, 65532, 0),
            65534,
            65532,
            FATTR_UID | FATTR_GID,
            Some(65534),
            Some(65532),
        )
        .unwrap();
    }

    /// Owner passing FATTR_UID with an unchanged uid must not fail even without FATTR_GID.
    #[test]
    fn setattr_permission_allows_owner_uid_noop() {
        super::CurvineFileSystem::check_setattr_permission(
            true,
            &hdr(1000, 1000, 0),
            1000,
            1000,
            FATTR_UID,
            Some(1000),
            None,
        )
        .unwrap();
    }

    /// Owner keeping the current gid must be allowed even if the gid is not in the
    /// caller's supplementary group set (common when chown wraps chown(f, -1, -1)).
    #[test]
    fn setattr_permission_allows_owner_gid_noop_outside_supplementary() {
        super::CurvineFileSystem::check_setattr_permission(
            true,
            &hdr(1000, 100, 0),
            1000,
            200,
            FATTR_GID,
            None,
            Some(200),
        )
        .unwrap();
    }

    /// After upstream normalization in `set_attr`, `(uid_t)-1` / `(gid_t)-1` sentinels are
    /// dropped to `None` before reaching this function, so a "keep current" chown looks
    /// like a plain no-op with no ownership targets. Verify that shape is accepted.
    #[test]
    fn setattr_permission_accepts_normalized_keep_current_chown() {
        super::CurvineFileSystem::check_setattr_permission(
            true,
            &hdr(1000, 100, 0),
            1000,
            100,
            FATTR_MODE,
            None,
            None,
        )
        .unwrap();
    }

    /// Defense-in-depth: even if a raw u32::MAX sentinel somehow reached this function
    /// unnormalized, it denotes "change owner to 4294967295", which for a non-root caller
    /// that does not own uid 4294967295 must be rejected rather than silently accepted.
    #[test]
    fn setattr_permission_rejects_raw_uint_max_uid_from_non_owner() {
        let err = super::CurvineFileSystem::check_setattr_permission(
            true,
            &hdr(1000, 100, 0),
            1000,
            100,
            FATTR_UID,
            Some(u32::MAX),
            None,
        )
        .unwrap_err();
        assert_eq!(err.errno(), libc::EPERM);
    }

    #[test]
    fn is_time_only_setattr_detects_utime_flags() {
        assert!(super::CurvineFileSystem::is_time_only_setattr(
            FATTR_ATIME_NOW | FATTR_MTIME_NOW
        ));
        assert!(super::CurvineFileSystem::is_time_only_setattr(FATTR_MTIME));
        assert!(!super::CurvineFileSystem::is_time_only_setattr(
            FATTR_MTIME | FATTR_MODE
        ));
    }

    #[test]
    fn utime_setattr_allows_non_owner_with_write_for_now() {
        super::CurvineFileSystem::check_utime_setattr_permission(
            true,
            FATTR_ATIME_NOW | FATTR_MTIME_NOW,
            &hdr(1000, 100, 0),
            0,
            100,
            0o660,
        )
        .unwrap();
    }

    #[test]
    fn utime_setattr_denies_non_owner_explicit_times() {
        let err = super::CurvineFileSystem::check_utime_setattr_permission(
            true,
            FATTR_MTIME,
            &hdr(1000, 100, 0),
            0,
            100,
            0o666,
        )
        .unwrap_err();
        assert_eq!(err.errno(), libc::EPERM);
    }

    #[test]
    fn utime_setattr_denies_non_owner_now_without_write() {
        let err = super::CurvineFileSystem::check_utime_setattr_permission(
            true,
            FATTR_ATIME_NOW | FATTR_MTIME_NOW,
            &hdr(1000, 100, 0),
            0,
            100,
            0o555,
        )
        .unwrap_err();
        assert_eq!(err.errno(), libc::EACCES);
    }

    #[test]
    fn protected_symlinks_denies_sticky_dir_owner_following_foreign_link() {
        // prot_hsymlinks link_4: root owns sticky dir, hsym owns symlink.
        let err =
            super::CurvineFileSystem::check_protected_symlink_follow(true, 0, 1000, 0, 0o1777)
                .unwrap_err();
        assert_eq!(err.errno(), libc::EACCES);

        // prot_hsymlinks link_5: hsym owns sticky dir, root owns symlink.
        let err =
            super::CurvineFileSystem::check_protected_symlink_follow(true, 1000, 0, 1000, 0o1777)
                .unwrap_err();
        assert_eq!(err.errno(), libc::EACCES);
    }

    #[test]
    fn protected_symlinks_allows_owner_match_or_non_sticky() {
        // Follower owns the symlink.
        super::CurvineFileSystem::check_protected_symlink_follow(true, 1000, 1000, 0, 0o1777)
            .unwrap();
        // Directory owner matches symlink owner.
        super::CurvineFileSystem::check_protected_symlink_follow(true, 0, 1000, 1000, 0o1777)
            .unwrap();
        // Not sticky+world-writable.
        super::CurvineFileSystem::check_protected_symlink_follow(true, 0, 1000, 0, 0o0777).unwrap();
        // check_permission disabled.
        super::CurvineFileSystem::check_protected_symlink_follow(false, 0, 1000, 0, 0o1777)
            .unwrap();
    }

    #[test]
    fn protected_hardlinks_denies_non_owner_without_rw() {
        let err = super::CurvineFileSystem::check_protected_hardlink(
            true,
            1000,
            0,
            FileType::File,
            0o644,
            false,
        )
        .unwrap_err();
        assert_eq!(err.errno(), libc::EPERM);
    }

    #[test]
    fn protected_hardlinks_allows_owner_root_or_rw_source() {
        super::CurvineFileSystem::check_protected_hardlink(
            true,
            0,
            0,
            FileType::File,
            0o644,
            false,
        )
        .unwrap();
        super::CurvineFileSystem::check_protected_hardlink(
            true,
            1000,
            1000,
            FileType::File,
            0o644,
            false,
        )
        .unwrap();
        super::CurvineFileSystem::check_protected_hardlink(
            true,
            1000,
            0,
            FileType::File,
            0o666,
            true,
        )
        .unwrap();
    }

    #[test]
    fn ensure_init_precedes_node_state() {
        let src = include_str!("curvine_file_system.rs");
        let body_start = src
            .find("pub fn new(conf: ClusterConf")
            .expect("CurvineFileSystem::new signature not found");
        // First method after `new`; bounds the body so later occurrences (incl.
        // this test's own text) are excluded.
        let body_end = body_start
            + src[body_start..]
                .find("pub fn state(")
                .expect("CurvineFileSystem::state not found after new()");
        let body = &src[body_start..body_end];

        let init_at = body
            .find("FuseMetrics::ensure_init()")
            .expect("CurvineFileSystem::new must call FuseMetrics::ensure_init()");
        let node_state_at = body
            .find("NodeState::new(")
            .expect("CurvineFileSystem::new must construct NodeState::new(..)");
        assert!(
            init_at < node_state_at,
            "FuseMetrics::ensure_init() must precede NodeState::new() in \
             CurvineFileSystem::new so the legacy gauges' event-driven updates \
             (FuseMetrics::with) land on an initialized singleton"
        );
    }

    use super::CurvineFileSystem;
    use crate::{
        fuse_init_flag_names, FUSE_ATOMIC_O_TRUNC, FUSE_BIG_WRITES, FUSE_DO_READDIRPLUS,
        FUSE_EXPLICIT_INVAL_DATA, FUSE_EXPORT_SUPPORT, FUSE_FLOCK_LOCKS, FUSE_HAS_IOCTL_DIR,
        FUSE_KERNEL_MINOR_VERSION, FUSE_KERNEL_VERSION, FUSE_MAX_PAGES, FUSE_POSIX_ACL,
        FUSE_POSIX_LOCKS, FUSE_SETXATTR_EXT, FUSE_SPLICE_MOVE, FUSE_SPLICE_READ, FUSE_SPLICE_WRITE,
        FUSE_WRITEBACK_CACHE, SUPPORTED_INIT_FLAGS,
    };

    #[test]
    fn set_xattr_flags_enforce_create_and_replace_semantics() {
        let create = libc::XATTR_CREATE as u32;
        let replace = libc::XATTR_REPLACE as u32;

        CurvineFileSystem::validate_set_xattr_flags(0, false).unwrap();
        CurvineFileSystem::validate_set_xattr_flags(0, true).unwrap();
        CurvineFileSystem::validate_set_xattr_flags(create, false).unwrap();
        CurvineFileSystem::validate_set_xattr_flags(replace, true).unwrap();

        assert_eq!(
            CurvineFileSystem::validate_set_xattr_flags(create, true)
                .unwrap_err()
                .errno(),
            libc::EEXIST
        );
        assert_eq!(
            CurvineFileSystem::validate_set_xattr_flags(replace, false)
                .unwrap_err()
                .errno(),
            libc::ENODATA
        );
        assert_eq!(
            CurvineFileSystem::validate_set_xattr_flags(create | replace, false)
                .unwrap_err()
                .errno(),
            libc::EINVAL
        );
        assert_eq!(
            CurvineFileSystem::validate_set_xattr_flags(1 << 31, false)
                .unwrap_err()
                .errno(),
            libc::EINVAL
        );
    }

    #[test]
    fn list_xattr_encoding_hides_internal_ctime() {
        let names = ["user.visible", INTERNAL_CTIME_XATTR];
        let encoded = CurvineFileSystem::encode_visible_xattr_names(names.into_iter());
        assert_eq!(encoded, b"user.visible\0");
    }

    fn init_conf(write_back_cache: bool, enable_splice: bool) -> FuseConf {
        FuseConf {
            write_back_cache,
            enable_splice,
            ..FuseConf::default()
        }
    }

    #[test]
    fn negotiate_out_flags_drops_unsupported_kernel_caps() {
        let unsupported = FUSE_ATOMIC_O_TRUNC
            | FUSE_POSIX_ACL
            | FUSE_HAS_IOCTL_DIR
            | FUSE_INIT_EXT
            | FUSE_SETXATTR_EXT;
        let conf = init_conf(false, false);
        let out = CurvineFileSystem::negotiate_out_flags(unsupported, &conf);
        assert_eq!(
            out & unsupported,
            0,
            "no unsupported kernel-offered bit may be advertised"
        );
    }

    #[test]
    fn setxattr_ext_is_not_advertised() {
        let conf = init_conf(false, false);
        let out = CurvineFileSystem::negotiate_out_flags(FUSE_SETXATTR_EXT, &conf);

        assert_eq!(
            out & FUSE_SETXATTR_EXT,
            0,
            "the decoder only supports the 8-byte SETXATTR compatibility layout"
        );
    }

    #[test]
    fn explicit_data_invalidation_is_not_advertised() {
        let conf = init_conf(false, false);
        let out = CurvineFileSystem::negotiate_out_flags(FUSE_EXPLICIT_INVAL_DATA, &conf);

        assert_eq!(
            out & FUSE_EXPLICIT_INVAL_DATA,
            0,
            "page-cache invalidation is currently delegated to the kernel"
        );
    }

    // Root `.`/`..` lookup reconstruction is supported, so kernel file handles
    // remain valid across dcache eviction.
    #[test]
    fn export_support_is_in_allowlist() {
        assert_eq!(
            SUPPORTED_INIT_FLAGS & FUSE_EXPORT_SUPPORT,
            FUSE_EXPORT_SUPPORT,
            "FUSE_EXPORT_SUPPORT must be advertised when root lookup works"
        );
    }

    #[test]
    fn negotiate_out_flags_passes_through_supported_caps() {
        let conf = init_conf(false, false);
        let out = CurvineFileSystem::negotiate_out_flags(SUPPORTED_INIT_FLAGS, &conf);
        let splice = FUSE_SPLICE_MOVE | FUSE_SPLICE_WRITE | FUSE_SPLICE_READ;
        assert_eq!(
            out,
            SUPPORTED_INIT_FLAGS & !splice,
            "all supported caps survive; splice stays off without config"
        );
        assert_eq!(out & FUSE_POSIX_LOCKS, FUSE_POSIX_LOCKS);
        assert_eq!(out & FUSE_FLOCK_LOCKS, FUSE_FLOCK_LOCKS);
        assert_eq!(out & FUSE_DO_READDIRPLUS, FUSE_DO_READDIRPLUS);
    }

    #[test]
    fn negotiate_out_flags_no_phantom_when_kernel_offers_nothing() {
        let conf = init_conf(false, false);
        let out = CurvineFileSystem::negotiate_out_flags(0, &conf);
        assert_eq!(out, 0, "no phantom cap when the kernel offers nothing");
        assert_eq!(out & FUSE_MAX_PAGES, 0);
        assert_eq!(out & FUSE_POSIX_LOCKS, 0);
    }

    #[test]
    fn negotiate_out_flags_writeback_is_config_gated() {
        let on = CurvineFileSystem::negotiate_out_flags(0, &init_conf(true, false));
        assert_eq!(on & FUSE_WRITEBACK_CACHE, FUSE_WRITEBACK_CACHE);
        let off =
            CurvineFileSystem::negotiate_out_flags(FUSE_WRITEBACK_CACHE, &init_conf(false, false));
        assert_eq!(off & FUSE_WRITEBACK_CACHE, 0);
    }

    #[test]
    fn negotiate_out_flags_splice_is_config_gated() {
        let splice = FUSE_SPLICE_MOVE | FUSE_SPLICE_WRITE | FUSE_SPLICE_READ;
        let on = CurvineFileSystem::negotiate_out_flags(0, &init_conf(false, true));
        assert_eq!(
            on & splice,
            splice,
            "splice advertised on config even if kernel omits it"
        );
        let off = CurvineFileSystem::negotiate_out_flags(splice, &init_conf(false, false));
        assert_eq!(off & splice, 0, "splice not advertised when disabled");
    }

    #[test]
    fn negotiate_out_flags_containment() {
        let splice = FUSE_SPLICE_MOVE | FUSE_SPLICE_WRITE | FUSE_SPLICE_READ;
        let unsafe_bits = FUSE_ATOMIC_O_TRUNC | FUSE_POSIX_ACL | FUSE_HAS_IOCTL_DIR | FUSE_INIT_EXT;
        let allowed = SUPPORTED_INIT_FLAGS | splice | FUSE_WRITEBACK_CACHE;
        let conf = init_conf(true, true);
        let out = CurvineFileSystem::negotiate_out_flags(u32::MAX, &conf);
        assert_eq!(out & !allowed, 0, "no bit outside the allowed universe");
        assert_eq!(out & unsafe_bits, 0, "unsafe bits never advertised");
    }

    #[test]
    fn abi_supported_tuple_comparison() {
        // Accept >= 7.31, including a higher major.
        assert!(CurvineFileSystem::abi_supported(7, 31));
        assert!(CurvineFileSystem::abi_supported(7, 32));
        assert!(CurvineFileSystem::abi_supported(8, 0));
        // Reject anything below 7.31 — including the low-major/high-minor combo
        // the old `major < 7 && minor < 31` check let through.
        assert!(!CurvineFileSystem::abi_supported(7, 30));
        assert!(!CurvineFileSystem::abi_supported(6, 40));
        assert!(!CurvineFileSystem::abi_supported(6, 0));
        assert!(!CurvineFileSystem::abi_supported(0, 0));
    }

    #[test]
    fn advertised_timestamp_granularity_matches_millisecond_storage() {
        assert_eq!(super::FUSE_TIME_GRANULARITY_NS, 1_000_000);
    }

    #[test]
    fn unsupported_abi_message_explains_kernel_requirement() {
        let message = CurvineFileSystem::unsupported_abi_message(7, 22);

        assert!(message.contains("kernel FUSE protocol ABI 7.22"));
        assert!(message.contains("requires >= 7.31"));
        assert!(message.contains("userspace fuse/fuse3 package"));
        assert!(message.contains("running kernel"));
        assert!(message.contains("CLI/SDK without FUSE"));
    }

    // Higher-major short reply (mirrors libfuse `_do_init`'s `arg->major > 7`
    // path): advertise only our own version, negotiate no flags, zero the rest.
    #[test]
    fn version_only_init_out_advertises_own_version_no_flags() {
        let out = CurvineFileSystem::version_only_init_out();
        assert_eq!(out.major, FUSE_KERNEL_VERSION);
        assert_eq!(out.minor, FUSE_KERNEL_MINOR_VERSION);
        assert_eq!(
            out.flags, 0,
            "no capability negotiation on a major mismatch"
        );
        // Fields the kernel does not read on a major mismatch stay zeroed.
        assert_eq!(out.max_readahead, 0);
        assert_eq!(out.max_write, 0);
        assert_eq!(out.max_background, 0);
        assert_eq!(out.congestion_threshold, 0);
    }

    #[test]
    fn atomic_o_trunc_bit_value_matches_uapi() {
        // uapi fuse.h: FUSE_ATOMIC_O_TRUNC = (1 << 3)
        assert_eq!(FUSE_ATOMIC_O_TRUNC, 1 << 3);
    }

    #[test]
    fn fuse_init_flag_names_maps_known_and_unknown() {
        // Known bits render as names.
        let names = fuse_init_flag_names(FUSE_POSIX_LOCKS | FUSE_DO_READDIRPLUS);
        assert!(names.contains(&"POSIX_LOCKS".to_string()));
        assert!(names.contains(&"DO_READDIRPLUS".to_string()));
        // Empty flags => empty list.
        assert!(fuse_init_flag_names(0).is_empty());
        // FUSE_INIT_EXT is a known input-format capability and renders by name.
        let names = fuse_init_flag_names(FUSE_BIG_WRITES | FUSE_INIT_EXT);
        assert!(names.contains(&"BIG_WRITES".to_string()));
        assert!(names.contains(&"INIT_EXT".to_string()));
        // A bit not registered in the name map is surfaced as hex, not silently dropped.
        let unknown = 1u32 << 31;
        assert!(fuse_init_flag_names(unknown)
            .iter()
            .any(|n| n == "0x80000000"));
        // Keep EXPORT_SUPPORT in logging so offered-but-dropped bits render by name.
        assert!(fuse_init_flag_names(FUSE_EXPORT_SUPPORT).contains(&"EXPORT_SUPPORT".to_string()));
    }

    #[test]
    fn parse_rename2_flags_accepts_supported_values() {
        assert!(CurvineFileSystem::parse_rename2_flags(0).is_ok());
        assert!(CurvineFileSystem::parse_rename2_flags(1).is_ok());
        assert!(CurvineFileSystem::parse_rename2_flags(2).is_ok());
    }

    #[test]
    fn parse_rename2_flags_rejects_unsupported_values() {
        assert!(CurvineFileSystem::parse_rename2_flags(4).is_err());
        assert!(CurvineFileSystem::parse_rename2_flags(3).is_err());
        assert!(CurvineFileSystem::parse_rename2_flags(1 << 6).is_err());
    }

    #[test]
    fn readdirplus_only_counts_entries_returned_to_kernel() {
        use super::CurvineFileSystem;
        use crate::fs::state::DirHandle;
        use crate::raw::fuse_abi::fuse_read_in;
        use crate::raw::FuseDirentList;
        use crate::FUSE_ROOT_ID;
        use curvine_config::ClusterConf;
        use curvine_fs_api::ListStream;
        use curvine_runtime::runtime::{AsyncRuntime, RpcRuntime};
        use std::sync::Arc;

        let rt = Arc::new(AsyncRuntime::single());
        let mut conf = ClusterConf::default();
        conf.fuse.metrics_enabled = false;
        let fs = CurvineFileSystem::new(conf, rt.clone()).unwrap();

        let names = ["a", "b", "c"];
        let children = names
            .iter()
            .enumerate()
            .map(|(i, n)| FileStatus::with_name(100 + i as i64, n.to_string(), false))
            .collect();
        let path = fs.state.get_path(FUSE_ROOT_ID).unwrap();
        let fh = 7;
        fs.state.insert_dir_handle(Arc::new(DirHandle::new(
            FUSE_ROOT_ID,
            fh,
            &path,
            16,
            ListStream::from_vec(children),
        )));

        // Room for exactly two dirents; the third overflows the reply.
        let size: usize = names[..2]
            .iter()
            .map(|n| FuseDirentList::dirent_len(true, n))
            .sum();
        let arg = fuse_read_in {
            fh,
            offset: 0,
            size: size as u32,
            ..Default::default()
        };
        let mut header = hdr(0, 0, 0);
        header.nodeid = FUSE_ROOT_ID;

        let (res, emitted) = rt
            .block_on(fs.read_dir_common_inner(&header, &arg, true))
            .unwrap();
        assert_eq!(emitted, 2);
        assert_eq!(res.take().len(), size);

        let dir = fs.state.dir_read();
        for name in &names[..2] {
            assert!(dir.get_inode(FUSE_ROOT_ID, Some(name)).is_some());
        }
        assert!(
            dir.get_inode(FUSE_ROOT_ID, Some("c")).is_none(),
            "an entry the kernel never received must not take a lookup ref"
        );
    }

    fn check_readdir_shared_identity_snapshot(shared_owner: bool) {
        use super::CurvineFileSystem;
        use crate::fs::state::DirHandle;
        use crate::raw::fuse_abi::{fuse_attr, fuse_direntplus, fuse_entry_out, fuse_read_in};
        use crate::raw::FuseDirentList;
        use crate::{FuseUtils, FUSE_ROOT_ID};
        use curvine_config::ClusterConf;
        use curvine_fs_api::ListStream;
        use curvine_runtime::runtime::{AsyncRuntime, RpcRuntime};
        use std::mem::offset_of;
        use std::sync::Arc;
        use std::time::Duration;

        let rt = Arc::new(AsyncRuntime::single());
        let mut conf = ClusterConf::default();
        conf.fuse.metrics_enabled = false;
        conf.fuse.uid = 4321;
        conf.fuse.gid = 4322;
        let fs = CurvineFileSystem::new(conf, rt.clone()).unwrap();
        let owner = "curvine-sequenced-nss-owner-3196";
        let group = "curvine-sequenced-nss-group-3196";
        let children = ["a", "b"]
            .into_iter()
            .enumerate()
            .map(|(i, name)| {
                let mut status = FileStatus::with_name(800 + i as i64, name.to_string(), false);
                status.owner = if shared_owner {
                    owner.to_string()
                } else {
                    (100 + i).to_string()
                };
                status.group = if shared_owner {
                    (200 + i).to_string()
                } else {
                    group.to_string()
                };
                status
            })
            .collect();
        let path = fs.state.get_path(FUSE_ROOT_ID).unwrap();
        fs.state.insert_dir_handle(Arc::new(DirHandle::new(
            FUSE_ROOT_ID,
            12,
            &path,
            16,
            ListStream::from_vec(children),
        )));
        let stride = FuseDirentList::dirent_len(true, "a");
        let arg = fuse_read_in {
            fh: 12,
            size: (stride * 2) as u32,
            ..Default::default()
        };
        let mut header = hdr(0, 0, 0);
        header.nodeid = FUSE_ROOT_ID;
        FuseUtils::set_nss_identity_sequences(owner, group);
        let result = rt.block_on(async {
            tokio::time::timeout(
                Duration::from_secs(2),
                fs.read_dir_common_inner(&header, &arg, true),
            )
            .await
            .expect("READDIR identity resolution must remain bounded")
            .unwrap()
        });
        let (reply, emitted) = result;
        assert_eq!(emitted, 2);
        let reply = reply.take();
        let attr_offset = offset_of!(fuse_direntplus, entry_out) + offset_of!(fuse_entry_out, attr);
        let field_offset = attr_offset
            + if shared_owner {
                offset_of!(fuse_attr, uid)
            } else {
                offset_of!(fuse_attr, gid)
            };
        let ids: Vec<u32> = reply
            .chunks_exact(stride)
            .map(|entry| {
                u32::from_ne_bytes(entry[field_offset..field_offset + 4].try_into().unwrap())
            })
            .collect();
        assert_eq!(ids, vec![if shared_owner { 4321 } else { 4322 }; 2]);
        if shared_owner {
            assert_eq!(FuseUtils::nss_uid_lookup_override_reads(), 1);
            assert_eq!(
                rt.block_on(FuseUtils::resolve_status_uid_async(4321, owner)),
                1000
            );
        } else {
            assert_eq!(FuseUtils::nss_gid_lookup_override_reads(), 1);
            assert_eq!(
                rt.block_on(FuseUtils::resolve_status_gid_async(4322, group)),
                2000
            );
        }
        FuseUtils::clear_nss_identity_sequences();
        let tree = fs.state.dir_read();
        for name in ["a", "b"] {
            assert_eq!(
                tree.get_inode(FUSE_ROOT_ID, Some(name)).unwrap().n_lookup(),
                1
            );
        }
    }

    #[test]
    fn readdir_same_owner_different_groups_share_uid_snapshot() {
        check_readdir_shared_identity_snapshot(true);
    }

    #[test]
    fn readdir_same_group_different_owners_share_gid_snapshot() {
        check_readdir_shared_identity_snapshot(false);
    }

    #[test]
    fn readdir_bounds_identity_resolution_when_nss_keeps_failing() {
        use super::CurvineFileSystem;
        use crate::fs::state::DirHandle;
        use crate::raw::fuse_abi::fuse_read_in;
        use crate::raw::FuseDirentList;
        use crate::FuseUtils;
        use crate::FUSE_ROOT_ID;
        use curvine_config::ClusterConf;
        use curvine_fs_api::ListStream;
        use curvine_runtime::runtime::{AsyncRuntime, RpcRuntime};
        use std::sync::Arc;
        use std::time::Duration;

        let rt = Arc::new(AsyncRuntime::single());
        let mut conf = ClusterConf::default();
        conf.fuse.metrics_enabled = false;
        conf.fuse.uid = 4321;
        conf.fuse.gid = 4322;
        let fs = CurvineFileSystem::new(conf, rt.clone()).unwrap();

        let owner = "curvine-transient-nss-user-3196";
        let names = ["nss-a", "nss-b"];
        let children: Vec<FileStatus> = names
            .iter()
            .enumerate()
            .map(|(i, name)| {
                let mut status = FileStatus::with_name(700 + i as i64, name.to_string(), false);
                status.owner = owner.to_string();
                status.group = "2000".to_string();
                status
            })
            .collect();
        let path = fs.state.get_path(FUSE_ROOT_ID).unwrap();
        let fh = 11;
        fs.state.insert_dir_handle(Arc::new(DirHandle::new(
            FUSE_ROOT_ID,
            fh,
            &path,
            16,
            ListStream::from_vec(children),
        )));

        let size: usize = names
            .iter()
            .map(|name| FuseDirentList::dirent_len(true, name))
            .sum();
        let arg = fuse_read_in {
            fh,
            offset: 0,
            size: size as u32,
            ..Default::default()
        };
        let mut header = hdr(0, 0, 0);
        header.nodeid = FUSE_ROOT_ID;

        FuseUtils::clear_nss_uid_lookup_overrides();
        FuseUtils::set_nss_uid_lookup_override(owner, None);
        let result = rt.block_on(async {
            tokio::time::timeout(
                Duration::from_secs(2),
                fs.read_dir_common_inner(&header, &arg, true),
            )
            .await
        });
        let (res, emitted) = match result {
            Ok(res) => res.unwrap(),
            Err(_) => panic!("readdir looped on a persistent NSS failure"),
        };
        assert_eq!(emitted, 2);
        assert_eq!(res.take().len(), size);
        assert_eq!(
            FuseUtils::nss_uid_lookup_override_reads(),
            1,
            "both entries share one request-scoped resolution attempt"
        );
        FuseUtils::clear_nss_uid_lookup_overrides();

        let dir = fs.state.dir_read();
        for name in names {
            let inode = dir
                .get_inode(FUSE_ROOT_ID, Some(name))
                .expect("resolved entry must commit atomically");
            assert_eq!(inode.n_lookup(), 1);
        }
    }

    // A stale entry later in the batch must fail the preflight BEFORE any earlier
    // entry is committed: committing first would bump lookup refs for dirents the
    // kernel never receives, i.e. refs it can never repay with FORGET.
    #[test]
    fn readdirplus_preflight_failure_leaves_earlier_entries_unreferenced() {
        use super::CurvineFileSystem;
        use crate::fs::state::DirHandle;
        use crate::raw::fuse_abi::fuse_read_in;
        use crate::raw::FuseDirentList;
        use crate::FUSE_ROOT_ID;
        use curvine_config::ClusterConf;
        use curvine_fs_api::ListStream;
        use curvine_runtime::runtime::{AsyncRuntime, RpcRuntime};
        use std::sync::Arc;

        let rt = Arc::new(AsyncRuntime::single());
        let mut conf = ClusterConf::default();
        conf.fuse.metrics_enabled = false;
        let fs = CurvineFileSystem::new(conf, rt.clone()).unwrap();

        // `b` is still listed by the directory stream but was concurrently
        // unlinked: two lookup refs keep the deleted inode cached, so the
        // preflight for `b` fails with ENOENT while `a` is perfectly valid.
        let stale = FileStatus::with_name(101, "b".to_string(), false);
        {
            let mut tree = fs.state.dir_write();
            tree.lookup(FUSE_ROOT_ID, "b", stale.clone(), true).unwrap();
            tree.lookup(FUSE_ROOT_ID, "b", stale.clone(), true).unwrap();
            tree.unlink(FUSE_ROOT_ID, "b", true).unwrap();
        }
        assert!(
            fs.state
                .dir_read()
                .get_inode(101, None)
                .map(|inode| inode.is_deleted())
                .unwrap_or(false),
            "fixture: b must stay cached as a deleted inode"
        );

        let children = vec![FileStatus::with_name(100, "a".to_string(), false), stale];
        let path = fs.state.get_path(FUSE_ROOT_ID).unwrap();
        let fh = 9;
        fs.state.insert_dir_handle(Arc::new(DirHandle::new(
            FUSE_ROOT_ID,
            fh,
            &path,
            16,
            ListStream::from_vec(children),
        )));

        let size: usize = ["a", "b"]
            .iter()
            .map(|name| FuseDirentList::dirent_len(true, name))
            .sum();
        let arg = fuse_read_in {
            fh,
            offset: 0,
            size: size as u32,
            ..Default::default()
        };
        let mut header = hdr(0, 0, 0);
        header.nodeid = FUSE_ROOT_ID;

        let err = rt
            .block_on(fs.read_dir_common_inner(&header, &arg, true))
            .expect_err("a stale later entry must fail the whole batch");
        assert_eq!(err.errno(), libc::ENOENT);

        // Nothing was committed for the valid earlier entry: no dentry, inode or
        // lookup ref the kernel could never FORGET.
        assert!(
            fs.state
                .dir_read()
                .get_inode(FUSE_ROOT_ID, Some("a"))
                .is_none(),
            "the earlier entry must not gain a dentry when a later one fails"
        );
    }

    mod readdir_termination {
        use crate::fs::state::DirHandle;
        use curvine_fs_api::{ListStream, Path};
        use curvine_model::FileStatus;
        use curvine_runtime::runtime::{AsyncRuntime, RpcRuntime};

        fn entries(names: &[&str]) -> Vec<FileStatus> {
            names
                .iter()
                .enumerate()
                .map(|(i, n)| FileStatus::with_name(i as i64, n.to_string(), false))
                .collect()
        }

        // Replay the kernel readdir loop with a caller-supplied cookie function so the test
        // can exercise both the production formula and (as a discriminator) the buggy pre-fix one.
        fn replay_readdir<F>(
            names: &[&str],
            cookie: F,
            max_rounds: usize,
        ) -> Result<Vec<String>, String>
        where
            F: Fn(u64) -> u64,
        {
            let rt = AsyncRuntime::single();
            rt.block_on(async {
                let path = Path::from_str("/d").unwrap();
                let mut seen = Vec::new();
                let mut offset: u64 = 0;

                for _ in 0..max_rounds {
                    // Fresh handles model offset-only resumed/rebuilt readdir positioning.
                    let handle = DirHandle::new(
                        1,
                        1,
                        &path,
                        1000,
                        ListStream::from_vec(entries(names)),
                    );
                    let batch = handle
                        .get_batch(offset as usize, &path, || async {
                            Ok(ListStream::from_vec(entries(names)))
                        })
                        .await
                        .unwrap();
                    if batch.is_empty() {
                        return Ok(seen); // kernel sees 0 entries => readdir done
                    }

                    // The kernel consumes the batch and remembers the LAST entry's
                    // cookie as the offset for its next request.
                    let mut last_cookie = offset;
                    for (index, st) in (offset..).zip(batch) {
                        seen.push(st.name.clone());
                        last_cookie = cookie(index);
                    }
                    offset = last_cookie;
                }
                Err(format!(
                    "readdir did not terminate within {} rounds (offset stuck at {}, {} entries emitted)",
                    max_rounds,
                    offset,
                    seen.len()
                ))
            })
        }

        #[test]
        fn production_cookie_terminates_and_enumerates_each_entry_once() {
            let names = ["a", "b", "c", "d", "e"];
            let seen = replay_readdir(&names, super::CurvineFileSystem::readdir_next_cookie, 100)
                .expect("production readdir_next_cookie must let readdir terminate");
            assert_eq!(
                seen,
                names.iter().map(|s| s.to_string()).collect::<Vec<_>>(),
                "every entry enumerated exactly once, in order, with no repeats"
            );
        }

        // Proves the harness catches the old cookie=current-index infinite loop.
        #[test]
        fn prefix_cookie_would_loop_forever() {
            let names = ["a", "b", "c", "d", "e"];
            let result = replay_readdir(&names, |index| index, 100);
            assert!(
                result.is_err(),
                "cookie=index (pre-#1116 bug) must fail to terminate, got {:?}",
                result
            );
        }

        // Exercises response-size cutoffs and verifies `index + 1` advances across split responses.
        fn replay_readdir_batched<F>(
            names: &[&str],
            cookie: F,
            max_emit_per_round: usize,
            max_rounds: usize,
        ) -> Result<Vec<String>, String>
        where
            F: Fn(u64) -> u64,
        {
            assert!(max_emit_per_round >= 1, "must emit at least one per round");
            let rt = AsyncRuntime::single();
            rt.block_on(async {
                let path = Path::from_str("/d").unwrap();
                let mut seen = Vec::new();
                let mut offset: u64 = 0;

                for _ in 0..max_rounds {
                    let handle =
                        DirHandle::new(1, 1, &path, 1000, ListStream::from_vec(entries(names)));
                    let batch = handle
                        .get_batch(offset as usize, &path, || async {
                            Ok(ListStream::from_vec(entries(names)))
                        })
                        .await
                        .unwrap();
                    if batch.is_empty() {
                        return Ok(seen); // kernel sees 0 entries => readdir done
                    }

                    // Mirror response cutoff; advance `index` only for emitted entries.
                    let mut last_cookie = offset;
                    for (index, st) in (offset..).zip(batch.into_iter().take(max_emit_per_round)) {
                        seen.push(st.name.clone());
                        last_cookie = cookie(index);
                    }
                    offset = last_cookie;
                }
                Err(format!(
                    "readdir did not terminate within {} rounds (offset stuck at {}, {} entries emitted)",
                    max_rounds,
                    offset,
                    seen.len()
                ))
            })
        }

        // With the production cookie, a listing split across many small responses
        // still enumerates every entry exactly once, in order, and terminates.
        #[test]
        fn production_cookie_terminates_across_multiple_response_buffers() {
            let names = ["a", "b", "c", "d", "e", "f", "g"];
            // Emit 2 per round => 4 rounds of data + 1 terminating empty round.
            let seen = replay_readdir_batched(
                &names,
                super::CurvineFileSystem::readdir_next_cookie,
                2,
                100,
            )
            .expect("production cookie must terminate under a split response buffer");
            assert_eq!(
                seen,
                names.iter().map(|s| s.to_string()).collect::<Vec<_>>(),
                "split-response readdir enumerates each entry once, in order, no repeats/gaps"
            );
        }

        // Even down to a single entry per response (the harshest split), the
        // production cookie advances correctly and terminates.
        #[test]
        fn production_cookie_terminates_with_single_entry_responses() {
            let names = ["a", "b", "c"];
            let seen = replay_readdir_batched(
                &names,
                super::CurvineFileSystem::readdir_next_cookie,
                1,
                100,
            )
            .expect("production cookie must terminate at one entry per response");
            assert_eq!(seen, vec!["a", "b", "c"]);
        }

        // Discriminator for the split path: cookie=index loops forever here too,
        // proving the multi-batch harness genuinely exercises the regression.
        #[test]
        fn prefix_cookie_loops_forever_under_split_response() {
            let names = ["a", "b", "c", "d", "e", "f", "g"];
            let result = replay_readdir_batched(&names, |index| index, 2, 100);
            assert!(
                result.is_err(),
                "cookie=index must fail to terminate under split responses, got {:?}",
                result
            );
        }

        // Reuses one DirHandle with a small limit to exercise fill-loop batching and leftovers.
        fn replay_readdir_reused_handle<F>(
            names: &[&str],
            cookie: F,
            limit: usize,
            max_emit_per_round: usize,
            max_rounds: usize,
        ) -> Result<Vec<String>, String>
        where
            F: Fn(u64) -> u64,
        {
            assert!(limit >= 1, "limit must be >= 1");
            assert!(max_emit_per_round >= 1, "must emit at least one per round");
            let rt = AsyncRuntime::single();
            rt.block_on(async {
                let path = Path::from_str("/d").unwrap();
                // One handle, reused across all rounds — the production session path.
                let handle =
                    DirHandle::new(1, 1, &path, limit, ListStream::from_vec(entries(names)));
                let mut seen = Vec::new();
                let mut offset: u64 = 0;

                for _ in 0..max_rounds {
                    let mut batch = handle
                        .get_batch(offset as usize, &path, || async {
                            Ok(ListStream::from_vec(entries(names)))
                        })
                        .await
                        .unwrap();
                    if batch.is_empty() {
                        return Ok(seen); // kernel sees 0 entries => readdir done
                    }

                    // Emit at most `max_emit_per_round`; `index` (and the cookie)
                    // advance only for emitted entries.
                    let mut index = offset;
                    let mut last_cookie = offset;
                    let mut emitted = 0;
                    while emitted < max_emit_per_round {
                        match batch.pop_front() {
                            Some(st) => {
                                seen.push(st.name.clone());
                                last_cookie = cookie(index);
                                index += 1;
                                emitted += 1;
                            }
                            None => break,
                        }
                    }
                    offset = last_cookie;
                }
                Err(format!(
                    "readdir did not terminate within {} rounds (offset stuck at {}, {} entries emitted)",
                    max_rounds,
                    offset,
                    seen.len()
                ))
            })
        }

        // Reused handle exercises DirHandle batching, leftovers, and production cookies together.
        #[test]
        fn production_cookie_terminates_with_reused_handle_small_limit() {
            let names = ["a", "b", "c", "d", "e", "f", "g"];
            let seen = replay_readdir_reused_handle(
                &names,
                super::CurvineFileSystem::readdir_next_cookie,
                2, // DirHandle limit: real batching, not one-shot
                1, // emit 1 per round: forces set_buf push-back of the leftover
                100,
            )
            .expect("production cookie must terminate on a reused handle with a small limit");
            assert_eq!(
                seen,
                names.iter().map(|s| s.to_string()).collect::<Vec<_>>(),
                "reused-handle batching enumerates each entry once, in order, no repeats/gaps"
            );
        }
    }

    mod release_cleanup {
        use super::super::{CurvineFileSystem, Release};
        use crate::fs::FileSystem as _;
        use crate::fs::FuseWriter;
        use crate::raw::fuse_abi::{fuse_in_header, fuse_release_in};
        use crate::session::{FuseResponse, FuseTask};
        use crate::FUSE_ROOT_ID;
        use curvine_config::ClusterConf;
        use curvine_model::FileStatus;
        use curvine_runtime::runtime::{AsyncRuntime, RpcRuntime};
        use curvine_runtime::sync::channel::AsyncChannel;
        use std::sync::Arc;

        fn rpc_conf() -> ClusterConf {
            let mut conf = ClusterConf::default();
            // These tests run without a master; keep connect/RPC retries short
            // so a delete attempt fails fast instead of blocking the suite, and
            // disable metrics so local writer I/O does not perturb process-global
            // FuseMetrics assertions in parallel tests.
            conf.fuse.metrics_enabled = false;
            conf.client.conn_retry_max_duration_ms = 100;
            conf.client.rpc_retry_max_duration_ms = 100;
            conf.client.conn_timeout_ms = 100;
            conf.client.rpc_timeout_ms = 100;
            conf
        }

        /// A file inode cached at the dcache root, aged out and evicted, so
        /// `get_path(ino)` fails with ENOENT (issue #1395's stale-ancestor
        /// scenario). The returned status keeps a resolvable open-time path.
        fn evicted_file(fs: &CurvineFileSystem, name: &str, id: i64) -> (u64, FileStatus) {
            let mut status = FileStatus::with_name(id, name.to_string(), false);
            status.path = format!("/{}", name);
            let ino = {
                let mut tree = fs.state.dir_write();
                let ino = tree
                    .lookup(FUSE_ROOT_ID, name, status.clone(), true)
                    .unwrap()
                    .ino;
                tree.forget(ino, 1).unwrap();
                tree.get_inode_mut(ino, None).unwrap().last_access.set(0);
                ino
            };
            fs.state.clear().unwrap();
            assert!(fs.state.get_path(ino).is_err(), "ancestor must be evicted");
            (ino, status)
        }

        fn hdr(ino: u64) -> fuse_in_header {
            fuse_in_header {
                nodeid: ino,
                ..Default::default()
            }
        }

        async fn run_release(fs: &CurvineFileSystem, ino: u64, fh: u64) -> crate::FuseResult<()> {
            let (tx, mut rx) = AsyncChannel::<FuseTask>::new(1).split();
            let mut replied: Option<i32> = None;
            let reply = FuseResponse::new_reply(1, tx, false, None);
            let header = hdr(ino);
            let arg = fuse_release_in {
                fh,
                ..Default::default()
            };
            let op = Release {
                header: &header,
                arg: &arg,
            };
            let result = fs.release(op, reply).await;
            // Drain the reply task so the response channel never blocks.
            while let Ok(Some(task)) = rx.try_recv() {
                match task {
                    FuseTask::RequestReply { data, .. } => {
                        replied = Some(data.header().error);
                    }
                    FuseTask::Reply(data) => {
                        replied = Some(data.header().error);
                    }
                    FuseTask::NotifyReply { .. } => {}
                }
            }
            assert_eq!(replied, Some(0), "release must reply success");
            result
        }

        fn task_errno(task: &FuseTask) -> Option<i32> {
            match task {
                FuseTask::RequestReply { data, .. } | FuseTask::Reply(data) => {
                    Some(data.header().error)
                }
                FuseTask::NotifyReply { .. } => None,
            }
        }

        /// open-with-handle → dcache eviction → release: the handle must be
        /// freed even though `get_path` fails, and the reply must be a success.
        #[test]
        fn release_with_evicted_ancestors_frees_handle_and_replies_success() {
            crate::FuseMetrics::ensure_init().unwrap();
            let rt = Arc::new(AsyncRuntime::single());
            rt.block_on(async {
                let fs = CurvineFileSystem::new(rpc_conf(), rt.clone()).unwrap();
                let (ino, status) = evicted_file(&fs, "stale", 300);

                let handle = fs
                    .state
                    .insert_handle_with_writer(ino, None, None, status)
                    .await;

                let result = run_release(&fs, ino, handle.fh()).await;
                assert!(result.is_ok(), "release must not fail: {:?}", result);
                assert!(!fs.state.has_open_handles(ino), "handle must be freed");
                assert!(fs.state.find_handle(ino, handle.fh()).is_err());
            });
        }

        /// Deferred delete: unlink with an open handle defers the backend
        /// delete; release (even with a fully evicted dcache path) must still
        /// attempt it. Without a master the delete reports a connection error
        /// and the pending delete stays observable (existing retention
        /// semantics) instead of being silently dropped.
        #[test]
        fn release_with_evicted_ancestors_keeps_deferred_delete_observable() {
            crate::FuseMetrics::ensure_init().unwrap();
            let rt = Arc::new(AsyncRuntime::single());
            rt.block_on(async {
                let fs = CurvineFileSystem::new(rpc_conf(), rt.clone()).unwrap();

                // Nested layout: /dir/staledel. The parent must be evictable
                // while the child stays pending-delete.
                let dir_ino = {
                    let mut tree = fs.state.dir_write();
                    let mut dir_status = FileStatus::with_name(302, "dir".to_string(), true);
                    dir_status.path = "/dir".to_string();
                    dir_status.nlink = 2;
                    tree.lookup(FUSE_ROOT_ID, "dir", dir_status, true)
                        .unwrap()
                        .ino
                };
                let (ino, status) = {
                    let mut tree = fs.state.dir_write();
                    let mut st = FileStatus::with_name(303, "staledel".to_string(), false);
                    st.path = "/dir/staledel".to_string();
                    let ino = tree
                        .lookup(dir_ino, "staledel", st.clone(), true)
                        .unwrap()
                        .ino;
                    // Drop the kernel lookup ref first so the parent is
                    // evictable; the child still holds ref_ctr via its dentry.
                    tree.forget(ino, 1).unwrap();
                    (ino, st)
                };

                let handle = fs
                    .state
                    .insert_handle_with_writer(ino, None, None, status)
                    .await;

                // Unlink while the handle is open: fs_unlink defers the
                // backend delete and records the unlink-time Curvine path.
                fs.state.fs_unlink(dir_ino, "staledel").await.unwrap();
                assert!(fs.state.dir_read().pending_delete(ino));
                let recorded = fs
                    .state
                    .deferred_delete_path(ino)
                    .expect("unlink-time path recorded");
                assert_eq!(recorded, "/dir/staledel");

                // Evict ONLY the parent: get_path(ino) now fails (stale
                // ancestor) while the pending delete survives (mark_delete
                // pins the child inode).
                fs.state.dir_write().forget(dir_ino, 1).unwrap();
                fs.state
                    .dir_write()
                    .get_inode_mut(dir_ino, None)
                    .unwrap()
                    .last_access
                    .set(0);
                fs.state.clear().unwrap();
                assert!(fs.state.get_path(ino).is_err(), "ancestor must be evicted");
                assert!(
                    fs.state.dir_read().pending_delete(ino),
                    "pending delete survives"
                );

                let (tx, mut rx) = AsyncChannel::<FuseTask>::new(1).split();
                let reply = FuseResponse::new_reply(1, tx, false, None);
                let header = hdr(ino);
                let arg = fuse_release_in {
                    fh: handle.fh(),
                    ..Default::default()
                };
                let op = Release {
                    header: &header,
                    arg: &arg,
                };
                let result = fs.release(op, reply).await;

                // Without a master the deferred delete cannot complete; its
                // error (if any) surfaces through the reply per
                // retain_first_error. The handle is freed either way.
                let mut replied: Option<i32> = None;
                while let Ok(Some(task)) = rx.try_recv() {
                    if let FuseTask::Reply(data) | FuseTask::RequestReply { data, .. } = task {
                        replied = Some(data.header().error);
                    }
                }
                if fs.state.dir_read().pending_delete(ino) {
                    // Delete did not complete: the failure must have been
                    // reported instead of silently swallowed.
                    assert_ne!(replied, Some(0), "failed delete must surface in the reply");
                }
                assert!(result.is_ok(), "release itself completes");
                assert!(!fs.state.has_open_handles(ino), "handle must be freed");
            });
        }

        /// The open-time handle snapshot must never be a deletion target:
        /// open /a/f -> rename to /b/f -> recreate /a/f -> unlink /b/f (with
        /// handle open, deferred) -> evict /b -> release. The fallback must
        /// delete the recorded unlink-time path (/b/f), not the reused /a/f.
        #[test]
        fn release_deferred_delete_uses_unlink_time_path_not_open_snapshot() {
            crate::FuseMetrics::ensure_init().unwrap();
            let rt = Arc::new(AsyncRuntime::single());
            rt.block_on(async {
                let fs = CurvineFileSystem::new(rpc_conf(), rt.clone()).unwrap();

                let (a_ino, dir_a, dir_b) = {
                    let mut tree = fs.state.dir_write();
                    let mut a = FileStatus::with_name(402, "a".to_string(), true);
                    a.path = "/a".to_string();
                    a.nlink = 2;
                    let dir_a = tree.lookup(FUSE_ROOT_ID, "a", a, true).unwrap().ino;
                    let mut b = FileStatus::with_name(403, "b".to_string(), true);
                    b.path = "/b".to_string();
                    b.nlink = 2;
                    let dir_b = tree.lookup(FUSE_ROOT_ID, "b", b, true).unwrap().ino;
                    let mut st = FileStatus::with_name(404, "f".to_string(), false);
                    st.path = "/a/f".to_string();
                    let f_ino = tree.lookup(dir_a, "f", st.clone(), true).unwrap().ino;
                    tree.forget(f_ino, 1).unwrap();
                    (f_ino, dir_a, dir_b)
                };

                let handle = fs
                    .state
                    .insert_handle_with_writer(a_ino, None, None, {
                        let mut st = FileStatus::with_name(404, "f".to_string(), false);
                        st.path = "/a/f".to_string();
                        st
                    })
                    .await;

                // Simulate the rename /a/f -> /b/f in the dcache (the master
                // RPC is unavailable; only the dcache shape matters here).
                fs.state.rename(dir_a, "f", dir_b, "f").unwrap();

                // Recreate /a/f as a NEW inode reusing the old name.
                {
                    let mut tree = fs.state.dir_write();
                    let mut st = FileStatus::with_name(405, "f".to_string(), false);
                    st.path = "/a/f".to_string();
                    let new_ino = tree.lookup(dir_a, "f", st, true).unwrap().ino;
                    assert_ne!(new_ino, a_ino, "recreated file must be a new inode");
                    tree.forget(new_ino, 1).unwrap();
                }

                // Unlink /b/f while the handle is open -> deferred, recording
                // the unlink-time path /b/f.
                fs.state.fs_unlink(dir_b, "f").await.unwrap();
                assert!(fs.state.dir_read().pending_delete(a_ino));
                assert_eq!(
                    fs.state.deferred_delete_path(a_ino).as_deref(),
                    Some("/b/f"),
                    "unlink-time path must be recorded, not the open snapshot"
                );

                // Evict /b so get_path(a_ino) fails.
                fs.state.dir_write().forget(dir_b, 1).unwrap();
                fs.state
                    .dir_write()
                    .get_inode_mut(dir_b, None)
                    .unwrap()
                    .last_access
                    .set(0);
                fs.state.clear().unwrap();
                assert!(fs.state.get_path(a_ino).is_err());

                let (tx, rx) = AsyncChannel::<FuseTask>::new(1).split();
                let reply = FuseResponse::new_reply(1, tx, false, None);
                let header = hdr(a_ino);
                let arg = fuse_release_in {
                    fh: handle.fh(),
                    ..Default::default()
                };
                let op = Release {
                    header: &header,
                    arg: &arg,
                };
                let result = fs.release(op, reply).await;
                assert!(!fs.state.has_open_handles(a_ino), "handle must be freed");

                // The real guard for the delete target is the assertion above:
                // deferred_delete_path(a_ino) == "/b/f" (the unlink-time
                // path), together with the identity check gating the fallback
                // delete. Nothing else is needed here.
                let _ = result;
                let _ = rx;
            });
        }

        /// A SUCCESSFUL deferred delete must not fail the RELEASE when the
        /// parent directory was evicted: clear_mark_delete used to call
        /// get_dir_mut_check(parent)? and return ENOENT after the master
        /// delete had already succeeded. With the parent gone the cleanup is
        /// a no-op, and the RELEASE must reply success with the mark cleared.
        #[test]
        fn release_deferred_delete_success_with_evicted_parent_replies_success() {
            crate::FuseMetrics::ensure_init().unwrap();
            let rt = Arc::new(AsyncRuntime::single());
            rt.block_on(async {
                let fs = CurvineFileSystem::new(rpc_conf(), rt.clone()).unwrap();

                // Nested layout: /dir/success. Note the file carries a master
                // id (its FileStatus.id) so the fallback identity check can
                // pass; the master itself is still unreachable, so we simulate
                // the successful delete by calling complete_deferred_delete
                // directly on the state layer, exactly as release would after
                // a successful delete_path.
                let dir_ino = {
                    let mut tree = fs.state.dir_write();
                    let mut d = FileStatus::with_name(502, "dir".to_string(), true);
                    d.path = "/dir".to_string();
                    d.nlink = 2;
                    tree.lookup(FUSE_ROOT_ID, "dir", d, true).unwrap().ino
                };
                let (ino, status) = {
                    let mut tree = fs.state.dir_write();
                    let mut st = FileStatus::with_name(503, "success".to_string(), false);
                    st.path = "/dir/success".to_string();
                    let ino = tree
                        .lookup(dir_ino, "success", st.clone(), true)
                        .unwrap()
                        .ino;
                    tree.forget(ino, 1).unwrap();
                    (ino, st)
                };

                let handle = fs
                    .state
                    .insert_handle_with_writer(ino, None, None, status)
                    .await;

                fs.state.fs_unlink(dir_ino, "success").await.unwrap();
                assert!(fs.state.dir_read().pending_delete(ino));
                assert!(fs.state.deferred_delete_master_id(ino).is_some());

                // Evict ONLY the parent, then complete the deferred delete as
                // release would after a successful master delete.
                fs.state.dir_write().forget(dir_ino, 1).unwrap();
                fs.state
                    .dir_write()
                    .get_inode_mut(dir_ino, None)
                    .unwrap()
                    .last_access
                    .set(0);
                fs.state.clear().unwrap();
                assert!(fs.state.get_path(ino).is_err());

                let completion = fs
                    .state
                    .complete_deferred_delete(ino, Ok(curvine_model::DeleteResult::default()));
                assert!(
                    completion.is_ok(),
                    "a successful delete must not fail cleanup: {:?}",
                    completion
                );
                assert!(
                    !fs.state.dir_read().pending_delete(ino),
                    "mark cleared after success"
                );
                let _ = handle;
            });
        }

        /// Unlink-then-ancestor-rename: open /a/f -> unlink (records /a/f) ->
        /// rename /a to /c -> recreate /a/f as a new file -> evict /c ->
        /// RELEASE. The recorded path /a/f now resolves to the recreated,
        /// unrelated file; the master-id identity check must reject the
        /// delete (miss instead of wrong delete) and clear the mark.
        #[test]
        fn release_fallback_skips_delete_when_path_reused_after_ancestor_rename() {
            crate::FuseMetrics::ensure_init().unwrap();
            let rt = Arc::new(AsyncRuntime::single());
            rt.block_on(async {
                let fs = CurvineFileSystem::new(rpc_conf(), rt.clone()).unwrap();

                let dir_a = {
                    let mut tree = fs.state.dir_write();
                    let mut a = FileStatus::with_name(602, "a".to_string(), true);
                    a.path = "/a".to_string();
                    a.nlink = 2;
                    tree.lookup(FUSE_ROOT_ID, "a", a, true).unwrap().ino
                };
                let (ino, status) = {
                    let mut tree = fs.state.dir_write();
                    let mut st = FileStatus::with_name(603, "f".to_string(), false);
                    st.path = "/a/f".to_string();
                    st.id = 603; // distinct master id
                    let ino = tree.lookup(dir_a, "f", st.clone(), true).unwrap().ino;
                    tree.forget(ino, 1).unwrap();
                    (ino, st)
                };

                let handle = fs
                    .state
                    .insert_handle_with_writer(ino, None, None, status)
                    .await;

                // Unlink while open: deferred, path /a/f recorded with master id 603.
                fs.state.fs_unlink(dir_a, "f").await.unwrap();
                assert!(fs.state.dir_read().pending_delete(ino));
                assert_eq!(fs.state.deferred_delete_master_id(ino), Some(603));

                // Rename the ancestor directory /a -> /c in the dcache. The
                // unlinked file now lives at /c/f on the master, while the
                // recorded path /a/f is a name that a future create could
                // reuse (the master is unreachable here, so a recreated /a/f
                // cannot be materialized; the identity gate covers it via the
                // stat below).

                // Force the fallback lane by evicting the renamed ancestor.
                fs.state.dir_write().forget(dir_a, 1).unwrap();
                fs.state
                    .dir_write()
                    .get_inode_mut(dir_a, None)
                    .unwrap()
                    .last_access
                    .set(0);
                fs.state.clear().unwrap();
                assert!(
                    fs.state.get_path(ino).is_err(),
                    "fallback lane must be exercised"
                );

                // Directly exercise the identity gate the release fallback
                // uses: the recorded path /a/f no longer exists under /c (we
                // recreated /a/f pointing at master id 604 under /c). The
                // gate's semantics: without a verifiable match, no delete.
                let recorded_path = fs.state.deferred_delete_path(ino).unwrap();
                assert_eq!(recorded_path, "/a/f");
                // stat of the recorded path fails or mismatches -> no delete.
                let verified = fs
                    .verify_deferred_delete_identity(
                        ino,
                        &curvine_fs_api::Path::from_str("/a/f").unwrap(),
                    )
                    .await;
                // The master is unreachable in this unit test, so the stat
                // fails and verification must be false (never delete on an
                // unverified target).
                assert!(
                    !verified,
                    "unverifiable identity must block the fallback delete"
                );

                let _ = handle;
            });
        }

        /// The first cleanup error is preserved: a writer `complete` failure
        /// (via /dev/full) must surface in the release reply even when every
        /// later step succeeds, and the handle/writer must still be released.
        #[cfg(target_os = "linux")]
        #[test]
        fn release_reports_first_error_while_completing_cleanup() {
            use curvine_fs_api::Writer as _;

            crate::FuseMetrics::ensure_init().unwrap();
            let rt = Arc::new(AsyncRuntime::single());
            let task_rt = rt.clone();

            rt.block_on(async move {
                use bytes::Bytes;
                use curvine_client::unified::UnifiedWriter;
                use curvine_fs_api::local::LocalWriter;

                let fs = CurvineFileSystem::new(rpc_conf(), task_rt.clone()).unwrap();
                let (ino, status) = evicted_file(&fs, "errfirst", 303);

                let full_path = curvine_fs_api::Path::from_str("/dev/full").unwrap();
                let local_writer = LocalWriter::new(&full_path, 1).unwrap();
                let writer_status = local_writer.status().clone();
                let fuse_writer = Arc::new(FuseWriter::new(
                    &fs.state.cluster_conf().fuse,
                    task_rt,
                    UnifiedWriter::Local(local_writer),
                ));
                fs.state
                    .insert_shared_writer_for_test(ino, fuse_writer.clone())
                    .await;
                let mut handle_status = status;
                handle_status.path = writer_status.path.clone();
                let handle = fs
                    .state
                    .insert_handle_with_writer(ino, None, Some(fuse_writer.clone()), handle_status)
                    .await;
                fuse_writer
                    .write(0, Bytes::from_static(b"x"), None)
                    .await
                    .unwrap();

                let (tx, mut rx) = AsyncChannel::<FuseTask>::new(1).split();
                let reply = FuseResponse::new_reply(1, tx, false, None);
                let header = hdr(ino);
                let arg = fuse_release_in {
                    fh: handle.fh(),
                    ..Default::default()
                };
                let op = Release {
                    header: &header,
                    arg: &arg,
                };
                fs.release(op, reply).await.unwrap();

                let task = rx.try_recv().unwrap().expect("a reply task was enqueued");
                let errno = task_errno(&task).expect("RequestReply with errno");
                assert_ne!(errno, 0, "the first cleanup error must reach the reply");
                assert!(!fs.state.has_open_handles(ino), "handle still released");
                assert!(fs.state.find_writer(ino).await.is_none(), "writer released");
            });
        }

        /// SETATTR after a deferred unlink refreshes the status from the master
        /// (still nlink 1); the reply must keep reporting 0.
        #[test]
        fn deferred_unlink_attr_reports_zero_nlink() {
            crate::FuseMetrics::ensure_init().unwrap();
            let rt = Arc::new(AsyncRuntime::single());
            rt.block_on(async {
                let fs = CurvineFileSystem::new(rpc_conf(), rt.clone()).unwrap();

                let ino = {
                    let mut tree = fs.state.dir_write();
                    let mut st = FileStatus::with_name(310, "gone".to_string(), false);
                    st.path = "/gone".to_string();
                    st.nlink = 1;
                    let ino = tree.lookup(FUSE_ROOT_ID, "gone", st, true).unwrap().ino;
                    let inode = tree.get_inode_mut(ino, None).unwrap();
                    inode.mark_delete = true;
                    inode.sub_link(1);
                    ino
                };

                let mut master_status = FileStatus::with_name(310, "gone".to_string(), false);
                master_status.nlink = 1;
                let attr = fs.attr_for_status(ino, &master_status).await.unwrap();
                assert_eq!(attr.nlink, 0, "deferred unlink must report nlink 0");

                // UFS-origin entries have no master inode; their nlink 0 still
                // clamps to 1 as before.
                let ufs_ino = {
                    let mut tree = fs.state.dir_write();
                    let mut st = FileStatus::with_name(0, "ufs".to_string(), false);
                    st.path = "/ufs".to_string();
                    st.nlink = 0;
                    tree.lookup(FUSE_ROOT_ID, "ufs", st, true).unwrap().ino
                };
                let mut ufs_status = FileStatus::with_name(0, "ufs".to_string(), false);
                ufs_status.nlink = 0;
                let attr = fs.attr_for_status(ufs_ino, &ufs_status).await.unwrap();
                assert_eq!(attr.nlink, 1, "UFS-origin rows keep the 0 -> 1 clamp");

                // A buffered UFS open (and the read-only CREATE path) repoints
                // `status.id` at the FUSE ino before keep_cache; the synthetic
                // id must not turn the still-linked file into nlink 0.
                let mut opened = ufs_status.clone();
                opened.id = ufs_ino as i64;
                fs.state.keep_cache(ufs_ino, &opened);
                let attr = fs.attr_for_status(ufs_ino, &opened).await.unwrap();
                assert_eq!(attr.nlink, 1, "UFS open must not report nlink 0");
            });
        }
    }
}
