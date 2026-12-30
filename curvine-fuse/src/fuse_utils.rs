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

#![allow(unused_variables)]

use crate::fs::operator::{Create, MkDir, MkNod};
use crate::raw::fuse_abi::{
    fuse_attr, fuse_entry_out, fuse_in_header, fuse_ioctl_iovec, fuse_ioctl_out, fuse_setattr_in,
    FUSE_IOCTL_RETRY,
};
use crate::*;
use bytes::BytesMut;
use curvine_client::unified::UnifiedFileSystem;
use curvine_config::FuseConf;
use curvine_fs_api::Path;
use curvine_io::IOResult;
use curvine_model::{
    CreateFileOpts, CreateFileOptsBuilder, FileStatus, FileType, MkdirOpts, MkdirOptsBuilder,
    SetAttrOpts, FS_APPEND_FL, FS_IMMUTABLE_FL, IFLAGS_XATTR, MKNOD_RDEV_XATTR,
};
use curvine_runtime::common::LocalTime;
use curvine_sys as sys;
use curvine_sys::{FFIUtils, RawIO};
use std::collections::HashMap;
use std::process::Command;
use std::slice;
use std::sync::{LazyLock, RwLock};
use std::time::{Duration, Instant};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum XattrOp {
    Get,
    Set,
    Remove,
}

pub struct FuseUtils;

#[cfg(test)]
thread_local! {
    static PROC_STATUS_READS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct CallerProcessStatus {
    supplementary_groups: Vec<u32>,
    effective_capabilities: u64,
}

impl CallerProcessStatus {
    pub(crate) fn in_group(&self, effective_gid: u32, file_gid: u32) -> bool {
        effective_gid == file_gid || self.supplementary_groups.contains(&file_gid)
    }

    pub(crate) fn has_effective_capability(&self, capability: u32) -> bool {
        capability < u64::BITS && self.effective_capabilities & (1_u64 << capability) != 0
    }
}

const CALLER_STATUS_CACHE_TTL: Duration = Duration::from_secs(1);
const CALLER_STATUS_CACHE_MAX_ENTRIES: usize = 4096;

#[derive(Clone)]
struct CachedCallerStatus {
    start_time: u64,
    uid: u32,
    gid: u32,
    status: CallerProcessStatus,
    fetched_at: Instant,
}

struct CallerStatusCache {
    entries: RwLock<HashMap<u32, CachedCallerStatus>>,
    ttl: Duration,
    max_entries: usize,
}

impl CallerStatusCache {
    fn new(ttl: Duration, max_entries: usize) -> Self {
        Self {
            entries: RwLock::new(HashMap::new()),
            ttl,
            max_entries,
        }
    }

    fn get(
        &self,
        pid: u32,
        start_time: u64,
        uid: u32,
        gid: u32,
        now: Instant,
    ) -> Option<CallerProcessStatus> {
        let entries = self.entries.read().unwrap_or_else(|e| e.into_inner());
        entries.get(&pid).and_then(|entry| {
            (entry.start_time == start_time
                && entry.uid == uid
                && entry.gid == gid
                && now.saturating_duration_since(entry.fetched_at) < self.ttl)
                .then(|| entry.status.clone())
        })
    }

    fn insert(
        &self,
        pid: u32,
        start_time: u64,
        uid: u32,
        gid: u32,
        status: CallerProcessStatus,
        now: Instant,
    ) {
        let mut entries = self.entries.write().unwrap_or_else(|e| e.into_inner());
        if entries.len() >= self.max_entries && !entries.contains_key(&pid) {
            entries.retain(|_, e| now.saturating_duration_since(e.fetched_at) < self.ttl);
            if entries.len() >= self.max_entries {
                entries.clear();
            }
        }
        entries.insert(
            pid,
            CachedCallerStatus {
                start_time,
                uid,
                gid,
                status,
                fetched_at: now,
            },
        );
    }

    fn invalidate(&self, pid: u32) {
        self.entries
            .write()
            .unwrap_or_else(|e| e.into_inner())
            .remove(&pid);
    }

    #[cfg(test)]
    fn clear(&self) {
        self.entries
            .write()
            .unwrap_or_else(|e| e.into_inner())
            .clear();
    }
}

static CALLER_STATUS_CACHE: LazyLock<CallerStatusCache> = LazyLock::new(|| {
    CallerStatusCache::new(CALLER_STATUS_CACHE_TTL, CALLER_STATUS_CACHE_MAX_ENTRIES)
});

static EMPTY_CALLER_PROCESS_STATUS: LazyLock<CallerProcessStatus> =
    LazyLock::new(CallerProcessStatus::default);

/// Per-request caller credential snapshot. The `/proc` lookup is delayed until a
/// permission check actually needs supplementary groups, and initialized at most
/// once for the whole request.
pub(crate) struct CallerCredentials {
    effective_uid: u32,
    effective_gid: u32,
    pid: u32,
    enabled: bool,
    process_status: tokio::sync::OnceCell<CallerProcessStatus>,
}

impl CallerCredentials {
    pub(crate) fn new(header: &fuse_in_header, check_permission: bool) -> Self {
        Self {
            effective_uid: header.uid,
            effective_gid: header.gid,
            pid: header.pid,
            enabled: check_permission,
            process_status: tokio::sync::OnceCell::new(),
        }
    }

    fn can_resolve(&self) -> bool {
        self.enabled && self.effective_uid != 0 && self.pid != 0
    }

    async fn process_status(&self) -> &CallerProcessStatus {
        self.process_status
            .get_or_init(|| async {
                FuseUtils::caller_process_status_cached(
                    self.pid,
                    self.effective_uid,
                    self.effective_gid,
                )
                .await
            })
            .await
    }

    pub(crate) async fn access_status(&self, file_uid: u32, file_gid: u32) -> &CallerProcessStatus {
        if !self.can_resolve() || self.effective_uid == file_uid || self.effective_gid == file_gid {
            &EMPTY_CALLER_PROCESS_STATUS
        } else {
            self.process_status().await
        }
    }

    pub(crate) async fn in_group(&self, effective_gid: u32, target_gid: u32) -> bool {
        if effective_gid == target_gid {
            return true;
        }
        if !self.can_resolve() {
            return false;
        }
        self.process_status()
            .await
            .in_group(effective_gid, target_gid)
    }
}

impl FuseUtils {
    const CAP_FSETID: u32 = 4;

    /// Reinterpret a value as its raw bytes for writing to the FUSE device.
    ///
    /// SAFETY / usage contract: `T` MUST be a FUSE C-ABI (`#[repr(C)]`) struct.
    /// `slice::from_raw_parts` reads all `size_of::<T>()` bytes verbatim,
    /// *including padding* — so the caller must ensure `T` has no uninitialized
    /// padding (all current FUSE ABI structs zero their `padding` fields, e.g.
    /// `fuse_attr` in `status_to_attr`). Passing a non-`repr(C)` type, or one
    /// with pointers / uninit fields, risks ABI mismatch and info leakage.
    /// Kept crate-private so only FUSE ABI structs reach it.
    pub(crate) fn struct_as_bytes<T>(dst: &T) -> &[u8] {
        let len = size_of::<T>();
        let ptr = dst as *const T as *const u8;
        unsafe { slice::from_raw_parts(ptr, len) }
    }

    /// Owned-buffer variant of [`Self::struct_as_bytes`]; same C-ABI contract applies.
    pub(crate) fn struct_as_buf<T>(dst: &T) -> BytesMut {
        let bytes = Self::struct_as_bytes(dst);
        BytesMut::from(bytes)
    }

    pub fn get_kernel_version() -> (u32, u32) {
        let Ok(output) = Command::new("uname").arg("-r").output() else {
            return (0, 0);
        };
        if !output.status.success() {
            return (0, 0);
        }

        let kernel_release = String::from_utf8_lossy(&output.stdout);
        Self::parse_kernel_version(kernel_release.trim()).unwrap_or((0, 0))
    }

    fn parse_kernel_version(kernel_release: &str) -> Option<(u32, u32)> {
        let mut parts = kernel_release.split('.');
        let major = parts.next()?.parse().ok()?;
        let minor = parts.next()?.parse().ok()?;
        Some((major, minor))
    }

    // Per-type default permission bits for synthetic entries. File / Stream /
    // Agg / Object all count as regular files.
    fn default_mode(typ: FileType) -> u32 {
        match typ {
            FileType::Dir => FUSE_DEFAULT_DIR_MODE,
            FileType::Link => FUSE_DEFAULT_SYMLINK_MODE,
            _ => FUSE_DEFAULT_FILE_MODE,
        }
    }

    // Decide reported permission bits, including symlink and synthetic `.`/`..` defaults.
    pub fn effective_perm(status: &FileStatus, umask: u32) -> u32 {
        if status.file_type == FileType::Link {
            return FUSE_DEFAULT_SYMLINK_MODE;
        }

        if status.id == FUSE_UNKNOWN_INO as i64 && FuseUtils.is_dot(&status.name) {
            Self::default_mode(status.file_type) & !umask
        } else {
            status.mode & 0o7777
        }
    }

    pub fn get_mode(perm: u32, typ: FileType) -> u32 {
        let perm = perm & 0o7777;
        match typ {
            FileType::Dir => perm | (libc::S_IFDIR as u32),
            #[cfg(target_os = "linux")]
            FileType::Link => perm | (libc::S_IFLNK as u32),
            #[cfg(target_os = "linux")]
            FileType::Fifo => perm | (libc::S_IFIFO as u32),
            #[cfg(target_os = "linux")]
            FileType::Char => perm | (libc::S_IFCHR as u32),
            #[cfg(target_os = "linux")]
            FileType::Block => perm | (libc::S_IFBLK as u32),
            #[cfg(target_os = "linux")]
            FileType::Socket => perm | (libc::S_IFSOCK as u32),
            _ => perm | (libc::S_IFREG as u32),
        }
    }

    #[cfg(target_os = "linux")]
    pub fn special_file_type_from_mode(mode: u32) -> Option<FileType> {
        match mode & libc::S_IFMT as u32 {
            t if t == libc::S_IFIFO as u32 => Some(FileType::Fifo),
            t if t == libc::S_IFCHR as u32 => Some(FileType::Char),
            t if t == libc::S_IFBLK as u32 => Some(FileType::Block),
            t if t == libc::S_IFSOCK as u32 => Some(FileType::Socket),
            _ => None,
        }
    }

    #[cfg(not(target_os = "linux"))]
    pub fn special_file_type_from_mode(_mode: u32) -> Option<FileType> {
        None
    }

    pub fn rdev_from_status(status: &FileStatus) -> u32 {
        status
            .x_attr
            .get(MKNOD_RDEV_XATTR)
            .and_then(|bytes| {
                let arr: [u8; 4] = bytes.get(..4)?.try_into().ok()?;
                Some(u32::from_le_bytes(arr))
            })
            .unwrap_or(0)
    }

    pub fn s_isreg(mode: u32) -> bool {
        #[cfg(target_os = "linux")]
        {
            ((mode) & libc::S_IFMT) == libc::S_IFREG
        }

        #[cfg(not(target_os = "linux"))]
        {
            false
        }
    }

    // The file system supports regular files and directories only.
    pub fn is_allow_file_type(mode: u32) -> bool {
        let file_type = mode & libc::S_IFMT as u32;

        file_type == libc::S_IFREG as u32 || file_type == libc::S_IFDIR as u32
    }

    pub fn has_truncate(flags: u32) -> bool {
        ((flags as i32) & libc::O_TRUNC) != 0
    }

    pub fn has_append(flags: u32) -> bool {
        ((flags as i32) & libc::O_APPEND) != 0
    }

    pub fn has_create(flags: u32) -> bool {
        ((flags as i32) & libc::O_CREAT) != 0
    }

    pub fn is_dir(mode: u32) -> bool {
        let file_type = mode & libc::S_IFMT as u32;
        file_type == libc::S_IFDIR as u32
    }

    // In fuse 2, this default size is 132kb (128 + 4)
    pub fn get_fuse_buf_size() -> usize {
        let page_size = sys::get_pagesize().unwrap_or(FUSE_DEFAULT_PAGE_SIZE);
        FUSE_MAX_MAX_PAGES * page_size + FUSE_BUFFER_HEADER_SIZE
    }

    fn fuse_dev_ioc_clone() -> u64 {
        #[cfg(not(target_os = "linux"))]
        {
            panic!("unsupported operation")
        }

        #[cfg(target_os = "linux")]
        {
            use nix;
            // request_code_read! macro is equivalent to linux _IOR macro
            nix::request_code_read!(229, 0, 4)
        }
    }

    // FUSE_DEV_IOC_CLONE clones a FUSE fd to reduce fd-lock contention.
    pub fn fuse_clone_fd(source_fd: RawIO) -> IOResult<RawIO> {
        let path = FFIUtils::new_cs_string(FUSE_DEVICE_NAME);
        let clone_fd = sys::open(&path, libc::O_RDWR)?;
        Self::clone_fd_ioctl(clone_fd, source_fd)
    }

    // Close `clone_fd` on ioctl failure so fallback dup does not leak it.
    pub(crate) fn clone_fd_ioctl(clone_fd: RawIO, source_fd: RawIO) -> IOResult<RawIO> {
        let request = Self::fuse_dev_ioc_clone();
        let mut master_fd = source_fd;
        if let Err(e) = sys::ioctl(
            clone_fd,
            request,
            &mut master_fd as *mut _ as *mut libc::c_void,
        ) {
            if let Err(ce) = sys::close(clone_fd) {
                log::warn!("fuse_clone_fd: close leaked fd {} failed: {}", clone_fd, ce);
            }
            return Err(e.into());
        }

        Ok(clone_fd)
    }

    pub fn fuse_st_size(status: &FileStatus) -> FuseResult<u64> {
        let size = match status.file_type {
            FileType::Link => status.target.as_ref().map(|x| x.len()).unwrap_or(0) as u64,
            FileType::Dir => FUSE_DEFAULT_PAGE_SIZE as u64,
            FileType::Fifo | FileType::Char | FileType::Block | FileType::Socket => 0,
            // Reject negative backend lengths before converting regular-file size.
            _ => {
                if status.len < 0 {
                    return err_fuse!(
                        libc::EINVAL,
                        "negative file length {} for ino {}",
                        status.len,
                        status.id
                    );
                }
                status.len as u64
            }
        };
        Ok(size)
    }

    pub fn is_dot(&self, name: &str) -> bool {
        name == FUSE_PARENT_DIR || name == FUSE_CURRENT_DIR
    }

    pub fn create_opts(op: &Create<'_>, fs: &UnifiedFileSystem, mode: u32) -> CreateFileOpts {
        CreateFileOptsBuilder::with_conf(&fs.conf().client)
            .acl(op.header.uid, op.header.gid, mode)
            .build()
    }

    /// Sticky-directory hard-link rule: caller must own the source file or the
    /// destination directory (Linux vfs_link / may_link semantics).
    pub fn check_sticky_hardlink(
        check_permission: bool,
        caller_uid: u32,
        dest_dir_uid: u32,
        source_file_uid: u32,
        dest_dir_mode: u32,
    ) -> FuseResult<()> {
        if !check_permission || caller_uid == 0 {
            return Ok(());
        }
        if dest_dir_mode & libc::S_ISVTX as u32 == 0 {
            return Ok(());
        }
        if caller_uid == dest_dir_uid || caller_uid == source_file_uid {
            return Ok(());
        }
        err_fuse!(
            libc::EPERM,
            "sticky directory hard link denied for uid {}",
            caller_uid
        )
    }

    pub fn check_xattr(name: &str, op: XattrOp) -> FuseResult<()> {
        if name.contains('\0') {
            return match op {
                XattrOp::Get => err_fuse!(libc::ENODATA, "get_xattr {}", name),
                XattrOp::Set => err_fuse!(libc::EOPNOTSUPP, "set_xattr {}", name),
                XattrOp::Remove => err_fuse!(libc::EOPNOTSUPP, "remove_xattr {}", name),
            };
        }

        // Handle system xattrs before path resolution; kernels may query them even without POSIX ACL.
        match name {
            MKNOD_RDEV_XATTR
            | IFLAGS_XATTR
            | "security.capability"
            | "security.selinux"
            | "system.posix_acl_access"
            | "system.posix_acl_default" => match op {
                XattrOp::Get => err_fuse!(libc::ENODATA, "get_xattr {}", name),
                XattrOp::Set => err_fuse!(libc::EOPNOTSUPP, "set_xattr {}", name),
                XattrOp::Remove => {
                    err_fuse!(libc::EOPNOTSUPP, "remove_xattr {}", name)
                }
            },
            _ => Ok(()),
        }
    }

    /// Linux `FS_IOC_GETFLAGS` on aarch64/x86_64.
    pub const FS_IOC_GETFLAGS: u32 = 0x8008_6601;

    /// Linux `FS_IOC_SETFLAGS` on aarch64/x86_64.
    pub const FS_IOC_SETFLAGS: u32 = 0x4008_6602;

    const FS_IOCTL_MUTABLE_FLAGS: u32 = FS_IMMUTABLE_FL | FS_APPEND_FL;

    pub fn user_xattr_supported(file_type: FileType) -> bool {
        matches!(file_type, FileType::File | FileType::Dir | FileType::Link)
    }

    pub fn check_user_xattr_namespace(file_type: FileType, name: &str) -> FuseResult<()> {
        if name.starts_with("user.") && !Self::user_xattr_supported(file_type) {
            return err_fuse!(libc::EPERM, "user xattr not permitted on {:?}", file_type);
        }
        Ok(())
    }

    pub fn file_flags_from_status(status: &FileStatus) -> u32 {
        status
            .x_attr
            .get(IFLAGS_XATTR)
            .and_then(|bytes| {
                let arr: [u8; 4] = bytes.get(..4)?.try_into().ok()?;
                Some(u32::from_le_bytes(arr))
            })
            .unwrap_or(0)
    }

    pub fn file_has_immutable_or_append(status: &FileStatus) -> bool {
        let flags = Self::file_flags_from_status(status);
        flags & Self::FS_IOCTL_MUTABLE_FLAGS != 0
    }

    pub fn set_attr_for_file_flags(_status: &FileStatus, new_flags: u32) -> SetAttrOpts {
        let mut add_x_attr = HashMap::new();
        add_x_attr.insert(
            IFLAGS_XATTR.to_string(),
            Self::normalize_ioctl_file_flags(new_flags)
                .to_le_bytes()
                .to_vec(),
        );
        SetAttrOpts {
            add_x_attr,
            ..Default::default()
        }
    }

    pub fn normalize_ioctl_file_flags(flags: u32) -> u32 {
        flags & Self::FS_IOCTL_MUTABLE_FLAGS
    }

    pub fn ioctl_flag_bytes() -> usize {
        std::mem::size_of::<libc::c_long>()
    }

    pub fn decode_ioctl_file_flags(data: &[u8]) -> FuseResult<u32> {
        // Prefer native long width, but accept 4-byte payloads used by
        // FS_IOC32_* and by LTP helpers that store flags in an `int`.
        if data.len() >= 8 {
            Ok(i64::from_ne_bytes(data[..8].try_into().unwrap()) as u32)
        } else if data.len() >= 4 {
            Ok(u32::from_ne_bytes(data[..4].try_into().unwrap()))
        } else {
            err_fuse!(libc::EINVAL, "ioctl in buffer too small")
        }
    }

    pub fn append_ioctl_file_flags(buf: &mut BytesMut, flags: u32, out_size: u32) {
        if out_size == 0 {
            return;
        }
        let nbytes = Self::ioctl_flag_bytes();
        let want = out_size as usize;
        let encoded = (flags as libc::c_long).to_ne_bytes();
        let copy = want.min(nbytes).min(encoded.len());
        buf.extend_from_slice(&encoded[..copy]);
        if want > copy {
            buf.resize(buf.len() + (want - copy), 0);
        }
    }

    /// Build a `FUSE_IOCTL_RETRY` reply that asks the kernel to transfer
    /// `in_len`/`out_len` bytes at the userspace pointer `arg_ptr`.
    pub fn build_ioctl_retry(arg_ptr: u64, in_len: u64, out_len: u64) -> BytesMut {
        let in_iovs = u32::from(in_len > 0);
        let out_iovs = u32::from(out_len > 0);
        let out = fuse_ioctl_out {
            result: 0,
            flags: FUSE_IOCTL_RETRY,
            in_iovs,
            out_iovs,
        };
        let mut buf = BytesMut::from(Self::struct_as_bytes(&out));
        if in_len > 0 {
            let iov = fuse_ioctl_iovec {
                base: arg_ptr,
                len: in_len,
            };
            buf.extend_from_slice(Self::struct_as_bytes(&iov));
        }
        if out_len > 0 {
            let iov = fuse_ioctl_iovec {
                base: arg_ptr,
                len: out_len,
            };
            buf.extend_from_slice(Self::struct_as_bytes(&iov));
        }
        buf
    }

    pub fn file_open_flags(conf: &FuseConf, keep_cache: bool) -> u32 {
        let mut flags = 0;
        if conf.direct_io {
            flags |= FUSE_FOPEN_DIRECT_IO;
        } else if keep_cache {
            flags |= FUSE_FOPEN_KEEP_CACHE;
        } else if conf.open_direct_on_stale {
            flags |= FUSE_FOPEN_DIRECT_IO;
        }
        if conf.non_seekable {
            flags |= FUSE_FOPEN_NONSEEKABLE;
        }

        flags
    }

    pub fn dir_open_flags(conf: &FuseConf) -> u32 {
        let mut flags = Self::file_open_flags(conf, true);
        if conf.cache_readdir {
            flags |= FUSE_FOPEN_CACHE_DIR;
        }

        flags
    }

    pub fn open_opts(fs: &UnifiedFileSystem) -> CreateFileOpts {
        CreateFileOptsBuilder::with_conf(&fs.conf().client).build()
    }

    pub(crate) fn millis_to_fuse_timestamp(millis: i64) -> (u64, u32) {
        // FUSE carries seconds as u64. Negative Unix seconds use their two's
        // complement representation, while nanoseconds must remain non-negative.
        let seconds = millis.div_euclid(1000);
        let nanoseconds = millis.rem_euclid(1000) * 1_000_000;
        (seconds as u64, nanoseconds as u32)
    }

    pub(crate) fn fuse_timestamp_is_later(left: (u64, u32), right: (u64, u32)) -> bool {
        (left.0 as i64, left.1) > (right.0 as i64, right.1)
    }

    fn resolve_status_uid(conf: &FuseConf, owner: &str) -> u32 {
        if owner.is_empty() {
            conf.uid
        } else if let Ok(numeric_uid) = owner.parse::<u32>() {
            numeric_uid
        } else {
            sys::get_uid_by_name(owner).unwrap_or(conf.uid)
        }
    }

    fn resolve_status_gid(conf: &FuseConf, group: &str) -> u32 {
        if group.is_empty() {
            conf.gid
        } else if let Ok(numeric_gid) = group.parse::<u32>() {
            numeric_gid
        } else {
            sys::get_gid_by_name(group).unwrap_or(conf.gid)
        }
    }

    async fn resolve_status_uid_async(conf_uid: u32, owner: &str) -> u32 {
        if owner.is_empty() {
            return conf_uid;
        }
        if let Ok(numeric_uid) = owner.parse::<u32>() {
            return numeric_uid;
        }
        if let Some(cached) = sys::peek_uid_by_name(owner) {
            return cached.unwrap_or(conf_uid);
        }
        let lookup_name = owner.to_string();
        tokio::task::spawn_blocking(move || sys::get_uid_by_name(&lookup_name))
            .await
            .ok()
            .flatten()
            .unwrap_or(conf_uid)
    }

    async fn resolve_status_gid_async(conf_gid: u32, group: &str) -> u32 {
        if group.is_empty() {
            return conf_gid;
        }
        if let Ok(numeric_gid) = group.parse::<u32>() {
            return numeric_gid;
        }
        if let Some(cached) = sys::peek_gid_by_name(group) {
            return cached.unwrap_or(conf_gid);
        }
        let lookup_name = group.to_string();
        tokio::task::spawn_blocking(move || sys::get_gid_by_name(&lookup_name))
            .await
            .ok()
            .flatten()
            .unwrap_or(conf_gid)
    }

    fn cached_status_uid(conf_uid: u32, owner: &str) -> Option<u32> {
        if owner.is_empty() {
            Some(conf_uid)
        } else if let Ok(numeric_uid) = owner.parse::<u32>() {
            Some(numeric_uid)
        } else {
            #[cfg(target_os = "linux")]
            {
                sys::peek_uid_by_name(owner).map(|uid| uid.unwrap_or(conf_uid))
            }
            #[cfg(not(target_os = "linux"))]
            {
                Some(conf_uid)
            }
        }
    }

    fn cached_status_gid(conf_gid: u32, group: &str) -> Option<u32> {
        if group.is_empty() {
            Some(conf_gid)
        } else if let Ok(numeric_gid) = group.parse::<u32>() {
            Some(numeric_gid)
        } else {
            #[cfg(target_os = "linux")]
            {
                sys::peek_gid_by_name(group).map(|gid| gid.unwrap_or(conf_gid))
            }
            #[cfg(not(target_os = "linux"))]
            {
                Some(conf_gid)
            }
        }
    }

    pub(crate) fn cached_status_identities(
        conf: &FuseConf,
        status: &FileStatus,
    ) -> Option<(u32, u32)> {
        Some((
            Self::cached_status_uid(conf.uid, &status.owner)?,
            Self::cached_status_gid(conf.gid, &status.group)?,
        ))
    }

    pub(crate) async fn resolve_status_identities_async(
        conf: &FuseConf,
        status: &FileStatus,
    ) -> (u32, u32) {
        tokio::join!(
            Self::resolve_status_uid_async(conf.uid, &status.owner),
            Self::resolve_status_gid_async(conf.gid, &status.group)
        )
    }

    pub(crate) async fn status_to_attr_async(
        conf: &FuseConf,
        status: &FileStatus,
    ) -> FuseResult<fuse_attr> {
        let (uid, gid) = Self::resolve_status_identities_async(conf, status).await;
        Self::status_to_attr_with_identities(conf, status, uid, gid)
    }

    pub fn status_to_attr(conf: &FuseConf, status: &FileStatus) -> FuseResult<fuse_attr> {
        let uid = Self::resolve_status_uid(conf, &status.owner);
        let gid = Self::resolve_status_gid(conf, &status.group);
        Self::status_to_attr_with_identities(conf, status, uid, gid)
    }

    pub(crate) fn status_to_attr_with_identities(
        conf: &FuseConf,
        status: &FileStatus,
        uid: u32,
        gid: u32,
    ) -> FuseResult<fuse_attr> {
        // Derive blocks from reported size so size and blocks stay consistent.
        let size = FuseUtils::fuse_st_size(status)?;
        let blocks = size.div_ceil(512);

        let (mtime_sec, mtime_nsec) = Self::millis_to_fuse_timestamp(status.mtime);
        let (atime_sec, atime_nsec) = Self::millis_to_fuse_timestamp(status.atime);

        // Legacy/object-store statuses may not provide ctime yet. Falling back to mtime
        // preserves the previous behavior without hiding a real independent ctime.
        let (ctime_sec, ctime_nsec) = Self::millis_to_fuse_timestamp(status.ctime());

        let perm = FuseUtils::effective_perm(status, conf.umask);
        let mode = FuseUtils::get_mode(perm, status.file_type);
        let rdev = FuseUtils::rdev_from_status(status);

        // A regular file/dir has at least one link; some backends (UFS/object
        // store) do not populate nlink, leaving it 0. Report at least 1.
        let nlink = if status.nlink == 0 { 1 } else { status.nlink };

        Ok(fuse_attr {
            ino: status.id as u64,
            size,
            blocks,
            atime: atime_sec,
            mtime: mtime_sec,
            ctime: ctime_sec,
            atimensec: atime_nsec,
            mtimensec: mtime_nsec,
            ctimensec: ctime_nsec,
            mode,
            nlink,
            uid,
            gid,
            rdev,
            blksize: FUSE_BLOCK_SIZE as u32,
            padding: 0,
        })
    }

    pub fn mkdir_opts(op: &MkDir<'_>, fs: &UnifiedFileSystem) -> MkdirOpts {
        MkdirOptsBuilder::with_conf(&fs.conf().client)
            .acl(
                op.header.uid,
                op.header.gid,
                op.arg.mode & 0o7777 & !op.arg.umask,
            )
            .build()
    }

    pub fn mknod_opts(
        op: &MkNod<'_>,
        fs: &UnifiedFileSystem,
        file_type: FileType,
        mode: u32,
    ) -> CreateFileOpts {
        CreateFileOptsBuilder::with_conf(&fs.conf().client)
            .file_type(file_type)
            .acl(op.header.uid, op.header.gid, mode)
            .x_attr(
                MKNOD_RDEV_XATTR.to_string(),
                op.arg.rdev.to_le_bytes().to_vec(),
            )
            .build()
    }

    /// Kernel dentry/attribute cache lifetimes for FUSE replies.
    ///
    /// Returns the configured `entry_ttl`/`attr_ttl` regardless of
    /// `check_permission`, trading cache freshness for performance: inside the
    /// TTL the kernel reuses cached dentries/attrs, so a parent mode change
    /// (e.g. chmod removing search) is invisible until the cache expires, and
    /// path traversal may skip the userspace X_OK check where POSIX requires
    /// EACCES (LTP lstat02/stat03/readlink03).
    ///
    /// For strict/POSIX semantics (full LTP compliance), mount with
    /// `entry_timeout = 0` and `attr_timeout = 0` so every lookup/getattr
    /// revalidates against the metadata service.
    pub fn kernel_cache_timeouts(conf: &FuseConf) -> (u64, u32, u64, u32) {
        (
            conf.entry_ttl.as_secs(),
            conf.entry_ttl.subsec_nanos(),
            conf.attr_ttl.as_secs(),
            conf.attr_ttl.subsec_nanos(),
        )
    }

    pub fn create_entry_out(conf: &FuseConf, attr: fuse_attr) -> fuse_entry_out {
        let (entry_valid, entry_valid_nsec, attr_valid, attr_valid_nsec) =
            Self::kernel_cache_timeouts(conf);
        fuse_entry_out {
            nodeid: attr.ino,
            generation: 0,
            entry_valid,
            attr_valid,
            entry_valid_nsec,
            attr_valid_nsec,
            attr,
        }
    }

    pub fn new_dot_status(name: &str) -> FileStatus {
        FileStatus::with_name(FUSE_UNKNOWN_INO as i64, name.to_string(), true)
    }

    /// Supplementary groups for the FUSE requester, resolved from `/proc/<pid>/status`.
    ///
    /// `fuse_in_header` exposes only the effective gid; chmod(2) setgid handling and
    /// chown gid changes must also consider supplementary groups of the caller pid.
    #[cfg(test)]
    pub(crate) fn reset_proc_status_reads() {
        PROC_STATUS_READS.with(|reads| reads.set(0));
    }

    #[cfg(test)]
    pub(crate) fn proc_status_reads() -> usize {
        PROC_STATUS_READS.with(|reads| reads.get())
    }

    fn record_proc_status_read() {
        #[cfg(test)]
        PROC_STATUS_READS.with(|reads| reads.set(reads.get() + 1));
    }

    pub fn caller_supplementary_groups(pid: u32) -> Vec<u32> {
        if pid == 0 {
            return Vec::new();
        }

        Self::record_proc_status_read();
        let status_path = format!("/proc/{pid}/status");
        let Ok(content) = std::fs::read_to_string(status_path) else {
            return Vec::new();
        };

        content
            .lines()
            .find_map(|line| line.strip_prefix("Groups:"))
            .map(|groups| {
                groups
                    .split_whitespace()
                    .filter_map(|gid| gid.parse::<u32>().ok())
                    .collect()
            })
            .unwrap_or_default()
    }

    /// Whether the caller belongs to `file_gid` via effective or supplementary groups.
    pub fn caller_in_file_group(effective_gid: u32, file_gid: u32, pid: u32) -> bool {
        if effective_gid == file_gid {
            return true;
        }

        Self::caller_supplementary_groups(pid).contains(&file_gid)
    }

    fn parse_caller_process_status(content: &str) -> CallerProcessStatus {
        let mut status = CallerProcessStatus::default();
        for line in content.lines() {
            if let Some(groups) = line.strip_prefix("Groups:") {
                status.supplementary_groups = groups
                    .split_whitespace()
                    .filter_map(|gid| gid.parse::<u32>().ok())
                    .collect();
            } else if let Some(capabilities) = line.strip_prefix("CapEff:") {
                status.effective_capabilities =
                    u64::from_str_radix(capabilities.trim(), 16).unwrap_or_default();
            }
        }
        status
    }

    fn parse_proc_stat_start_time(content: &str) -> Option<u64> {
        let close_paren = content.rfind(')')?;
        content[close_paren + 1..]
            .split_whitespace()
            .nth(19)?
            .parse()
            .ok()
    }

    async fn read_proc_start_time(pid: u32) -> Option<u64> {
        let content = tokio::fs::read_to_string(format!("/proc/{pid}/stat"))
            .await
            .ok()?;
        Self::parse_proc_stat_start_time(&content)
    }

    async fn try_caller_process_status(pid: u32) -> Option<CallerProcessStatus> {
        if pid == 0 {
            return Some(CallerProcessStatus::default());
        }

        Self::record_proc_status_read();
        let status_path = format!("/proc/{pid}/status");
        let content = tokio::fs::read_to_string(status_path).await.ok()?;
        Some(Self::parse_caller_process_status(&content))
    }

    /// Read all process credentials needed by create authorization without blocking
    /// an async FUSE executor thread. Missing or malformed fields fail closed.
    pub(crate) async fn caller_process_status(pid: u32) -> CallerProcessStatus {
        Self::try_caller_process_status(pid)
            .await
            .unwrap_or_default()
    }

    /// Cache caller credentials for a short TTL while verifying the process
    /// start time from `/proc/<pid>/stat` so a reused PID cannot inherit the
    /// previous process's supplementary groups. The request uid/gid are part
    /// of the cache identity because a process can change credentials without
    /// changing its PID or start time.
    pub(crate) async fn caller_process_status_cached(
        pid: u32,
        uid: u32,
        gid: u32,
    ) -> CallerProcessStatus {
        if pid == 0 {
            return CallerProcessStatus::default();
        }

        let Some(start_time) = Self::read_proc_start_time(pid).await else {
            CALLER_STATUS_CACHE.invalidate(pid);
            return Self::caller_process_status(pid).await;
        };
        if let Some(status) = CALLER_STATUS_CACHE.get(pid, start_time, uid, gid, Instant::now()) {
            return status;
        }

        match Self::try_caller_process_status(pid).await {
            Some(status) => {
                CALLER_STATUS_CACHE.insert(
                    pid,
                    start_time,
                    uid,
                    gid,
                    status.clone(),
                    Instant::now(),
                );
                status
            }
            None => {
                CALLER_STATUS_CACHE.invalidate(pid);
                CallerProcessStatus::default()
            }
        }
    }

    #[cfg(test)]
    pub(crate) fn clear_caller_status_cache() {
        CALLER_STATUS_CACHE.clear();
    }

    /// Resolve a stored numeric GID or group name without a configuration fallback.
    pub fn resolve_group_gid(group: &str) -> Option<u32> {
        group
            .parse::<u32>()
            .ok()
            .or_else(|| sys::get_gid_by_name(group))
    }

    /// Apply Linux file-creation ordering: decide whether setgid is authorized from
    /// the requested mode, then apply the request umask to the persisted mode.
    pub fn normalize_create_mode(
        requested_mode: u32,
        umask: u32,
        caller_in_created_group: bool,
        has_cap_fsetid: bool,
    ) -> u32 {
        let requested_mode = requested_mode & 0o7777;
        let mut mode = requested_mode & !umask;
        let requested_setgid_exec = requested_mode & (libc::S_ISGID as u32 | libc::S_IXGRP as u32)
            == (libc::S_ISGID as u32 | libc::S_IXGRP as u32);

        if requested_setgid_exec && !caller_in_created_group && !has_cap_fsetid {
            mode &= !(libc::S_ISGID as u32);
        }
        mode
    }

    pub(crate) fn caller_has_cap_fsetid(status: &CallerProcessStatus) -> bool {
        status.has_effective_capability(Self::CAP_FSETID)
    }

    /// Apply Linux chmod/fchmod security rules for special mode bits. For non-root
    /// callers, setgid is cleared when the caller is not in the inode's group
    /// (see chmod(2) and LTP chmod05/fchmod05).
    pub fn normalize_chmod_mode(mode: u32, caller_uid: u32, in_file_group: bool) -> u32 {
        let mut mode = mode & 0o7777;
        if caller_uid == 0 {
            return mode;
        }

        if !in_file_group {
            mode &= !(libc::S_ISGID as u32);
        }
        mode
    }

    pub fn fuse_setattr_to_opts(setattr: &fuse_setattr_in) -> FuseResult<SetAttrOpts> {
        // FATTR_SIZE is intentionally handled by CurvineFileSystem::set_attr because
        // resizing requires the file handle and cache invalidation managed by the caller.

        // POSIX chown(2) uses (uid_t)-1 as a "keep current" sentinel. libc and the
        // kernel still set FATTR_UID/FATTR_GID in that case, so translate the sentinel
        // back to "attribute not present" here — otherwise the numeric fallback below
        // would persist "4294967295" as the literal owner/group, and
        // CurvineFileSystem::set_attr would trigger the chown suid/sgid clearing side
        // effect on a no-op update.
        let owner = if (setattr.valid & FATTR_UID) != 0 && setattr.uid != u32::MAX {
            match sys::get_username_by_uid(setattr.uid) {
                Some(username) => Some(username),
                None => Some(setattr.uid.to_string()),
            }
        } else {
            None
        };

        let group = if (setattr.valid & FATTR_GID) != 0 && setattr.gid != u32::MAX {
            match sys::get_groupname_by_gid(setattr.gid) {
                Some(groupname) => Some(groupname),
                None => Some(setattr.gid.to_string()),
            }
        } else {
            None
        };

        Self::fuse_setattr_to_opts_with_identities(setattr, owner, group)
    }

    pub fn fuse_setattr_to_opts_with_identities(
        setattr: &fuse_setattr_in,
        owner: Option<String>,
        group: Option<String>,
    ) -> FuseResult<SetAttrOpts> {
        let owner = if (setattr.valid & FATTR_UID) != 0 && setattr.uid != u32::MAX {
            Some(owner.unwrap_or_else(|| setattr.uid.to_string()))
        } else {
            None
        };
        let group = if (setattr.valid & FATTR_GID) != 0 && setattr.gid != u32::MAX {
            Some(group.unwrap_or_else(|| setattr.gid.to_string()))
        } else {
            None
        };

        // Strip file type bits; keep only permission and special bits
        let mode = if (setattr.valid & FATTR_MODE) != 0 {
            Some(setattr.mode & 0o7777)
        } else {
            None
        };

        let mut atime = None;
        let mut mtime = None;

        if (setattr.valid & FATTR_ATIME) != 0 {
            atime = Some(Self::timestamp_to_millis(
                "atime",
                setattr.atime,
                setattr.atimensec,
            )?);
        } else if (setattr.valid & FATTR_ATIME_NOW) != 0 {
            atime = Some(LocalTime::mills() as i64);
        }

        if (setattr.valid & FATTR_MTIME) != 0 {
            mtime = Some(Self::timestamp_to_millis(
                "mtime",
                setattr.mtime,
                setattr.mtimensec,
            )?);
        } else if (setattr.valid & FATTR_MTIME_NOW) != 0 {
            mtime = Some(LocalTime::mills() as i64);
        }

        Ok(SetAttrOpts {
            owner,
            group,
            mode,
            atime,
            mtime,
            ..Default::default()
        })
    }

    fn timestamp_to_millis(field: &str, seconds: u64, nanoseconds: u32) -> FuseResult<i64> {
        if nanoseconds >= 1_000_000_000 {
            return err_fuse!(
                libc::EINVAL,
                "{} nanoseconds out of range: {}",
                field,
                nanoseconds
            );
        }

        // FUSE represents seconds as u64, including negative Unix timestamps encoded in two's
        // complement. Clamp values beyond Curvine's signed millisecond range like a filesystem
        // timestamp limit instead of rejecting dates that the VFS can parse.
        let seconds = i128::from(seconds as i64);
        let millis = seconds * 1000 + i128::from(nanoseconds / 1_000_000);
        Ok(millis.clamp(i128::from(i64::MIN), i128::from(i64::MAX)) as i64)
    }

    pub fn file_opts_to_status(path: &Path, opts: &CreateFileOpts) -> FileStatus {
        let time = LocalTime::mills() as i64;
        FileStatus {
            path: path.clone_uri(),
            name: path.name().to_owned(),
            is_dir: false,
            file_type: FileType::File,
            atime: time,
            mtime: time,
            mode: opts.mode.to_owned(),
            owner: opts.owner.to_owned(),
            group: opts.group.to_owned(),
            nlink: 1,
            ..Default::default()
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::raw::fuse_abi::{
        fuse_ioctl_iovec, fuse_ioctl_out, fuse_setattr_in, FUSE_IOCTL_RETRY,
    };
    use curvine_model::INTERNAL_CTIME_XATTR;

    #[test]
    fn protected_xattr_errors_match_operation() {
        for name in [
            "security.capability",
            "security.selinux",
            "system.posix_acl_access",
            "system.posix_acl_default",
        ] {
            assert_eq!(
                FuseUtils::check_xattr(name, XattrOp::Get)
                    .unwrap_err()
                    .errno(),
                libc::ENODATA
            );
            assert_eq!(
                FuseUtils::check_xattr(name, XattrOp::Set)
                    .unwrap_err()
                    .errno(),
                libc::EOPNOTSUPP
            );
            assert_eq!(
                FuseUtils::check_xattr(name, XattrOp::Remove)
                    .unwrap_err()
                    .errno(),
                libc::EOPNOTSUPP
            );
        }
    }

    #[test]
    fn user_xattr_is_allowed_for_every_operation() {
        for op in [XattrOp::Get, XattrOp::Set, XattrOp::Remove] {
            FuseUtils::check_xattr("user.curvine", op).unwrap();
        }
    }

    #[test]
    fn mknod_rdev_xattr_is_internal_only() {
        assert_eq!(
            FuseUtils::check_xattr(MKNOD_RDEV_XATTR, XattrOp::Get)
                .unwrap_err()
                .errno(),
            libc::ENODATA
        );
        assert_eq!(
            FuseUtils::check_xattr(MKNOD_RDEV_XATTR, XattrOp::Set)
                .unwrap_err()
                .errno(),
            libc::EOPNOTSUPP
        );
        assert_eq!(
            FuseUtils::check_xattr(MKNOD_RDEV_XATTR, XattrOp::Remove)
                .unwrap_err()
                .errno(),
            libc::EOPNOTSUPP
        );
    }

    #[test]
    fn nul_xattr_names_are_internal_only() {
        assert_eq!(
            FuseUtils::check_xattr(INTERNAL_CTIME_XATTR, XattrOp::Get)
                .unwrap_err()
                .errno(),
            libc::ENODATA
        );
        for op in [XattrOp::Set, XattrOp::Remove] {
            assert_eq!(
                FuseUtils::check_xattr(INTERNAL_CTIME_XATTR, op)
                    .unwrap_err()
                    .errno(),
                libc::EOPNOTSUPP
            );
        }
    }

    #[test]
    fn kernel_cache_timeouts_ignore_check_permission() {
        let conf = FuseConf::default();
        assert!(conf.check_permission);

        assert_eq!(
            FuseUtils::kernel_cache_timeouts(&conf),
            (
                conf.entry_ttl.as_secs(),
                conf.entry_ttl.subsec_nanos(),
                conf.attr_ttl.as_secs(),
                conf.attr_ttl.subsec_nanos(),
            )
        );
    }

    #[test]
    fn file_open_flags_are_built_only_from_response_flags() {
        let mut conf = FuseConf::default();

        assert_eq!(
            FuseUtils::file_open_flags(&conf, true),
            FUSE_FOPEN_KEEP_CACHE
        );
        assert_eq!(FuseUtils::file_open_flags(&conf, false), 0);

        conf.open_direct_on_stale = true;
        assert_eq!(
            FuseUtils::file_open_flags(&conf, false),
            FUSE_FOPEN_DIRECT_IO
        );

        conf.non_seekable = true;
        assert_eq!(
            FuseUtils::file_open_flags(&conf, false),
            FUSE_FOPEN_DIRECT_IO | FUSE_FOPEN_NONSEEKABLE
        );

        conf.direct_io = true;
        assert_eq!(
            FuseUtils::file_open_flags(&conf, true),
            FUSE_FOPEN_DIRECT_IO | FUSE_FOPEN_NONSEEKABLE
        );

        let request_only_flags = (libc::O_CREAT | libc::O_TRUNC | libc::O_APPEND) as u32;
        assert_eq!(
            FuseUtils::file_open_flags(&conf, true) & request_only_flags,
            0
        );
    }

    #[test]
    fn cache_dir_flag_is_limited_to_directory_responses() {
        let mut conf = FuseConf {
            cache_readdir: true,
            ..Default::default()
        };

        assert_eq!(
            FuseUtils::file_open_flags(&conf, true),
            FUSE_FOPEN_KEEP_CACHE
        );
        assert_eq!(
            FuseUtils::dir_open_flags(&conf),
            FUSE_FOPEN_KEEP_CACHE | FUSE_FOPEN_CACHE_DIR
        );

        conf.direct_io = true;
        conf.non_seekable = true;
        assert_eq!(
            FuseUtils::dir_open_flags(&conf),
            FUSE_FOPEN_DIRECT_IO | FUSE_FOPEN_NONSEEKABLE | FUSE_FOPEN_CACHE_DIR
        );
    }

    #[test]
    fn caller_in_file_group_matches_effective_gid() {
        assert!(FuseUtils::caller_in_file_group(100, 100, 0));
        assert!(!FuseUtils::caller_in_file_group(100, 200, 0));
    }

    #[test]
    fn caller_in_file_group_considers_supplementary_groups() {
        let pid = std::process::id();
        let groups = FuseUtils::caller_supplementary_groups(pid);
        if let Some(&gid) = groups.first() {
            assert!(FuseUtils::caller_in_file_group(0, gid, pid));
        }
    }

    #[test]
    fn parse_caller_process_status_reads_groups_and_capabilities_once() {
        let status = FuseUtils::parse_caller_process_status(
            "Name:\ttest\nGroups:\t10 20 30\nCapEff:\t0000000000000010\n",
        );

        assert!(status.in_group(1, 20));
        assert!(!status.in_group(1, 40));
        assert!(FuseUtils::caller_has_cap_fsetid(&status));
    }

    #[test]
    fn parse_caller_process_status_fails_closed_for_missing_fields() {
        let status = FuseUtils::parse_caller_process_status("Name:\ttest\n");

        assert!(!status.in_group(1, 20));
        assert!(!FuseUtils::caller_has_cap_fsetid(&status));
    }

    #[test]
    fn parse_proc_stat_start_time_handles_comm_with_spaces_and_parens() {
        let stat = format!(
            "1234 (worker ) (name)) {}",
            (0..20)
                .map(|i| if i == 19 {
                    "987654".to_string()
                } else {
                    i.to_string()
                })
                .collect::<Vec<_>>()
                .join(" ")
        );
        assert_eq!(FuseUtils::parse_proc_stat_start_time(&stat), Some(987654));
        assert_eq!(
            FuseUtils::parse_proc_stat_start_time("no close paren"),
            None
        );
        assert_eq!(
            FuseUtils::parse_proc_stat_start_time("1 (short) S 1 2 3"),
            None
        );
    }

    #[test]
    fn caller_status_cache_expires_and_rejects_reused_pid() {
        let cache = CallerStatusCache::new(Duration::from_secs(1), 4);
        let t0 = Instant::now();
        let status = CallerProcessStatus {
            supplementary_groups: vec![42],
            effective_capabilities: 0,
        };
        cache.insert(123, 100, 65534, 65534, status.clone(), t0);

        assert_eq!(
            cache.get(123, 100, 65534, 65534, t0 + Duration::from_millis(999)),
            Some(status.clone())
        );
        assert_eq!(
            cache.get(123, 100, 65534, 65534, t0 + Duration::from_secs(1)),
            None
        );

        let reused_pid_start = 200;
        assert_eq!(cache.get(123, reused_pid_start, 65534, 65534, t0), None);

        let replacement = CallerProcessStatus {
            supplementary_groups: vec![7],
            effective_capabilities: 0,
        };
        cache.insert(123, reused_pid_start, 0, 0, replacement.clone(), t0);
        assert_eq!(
            cache.get(123, reused_pid_start, 0, 0, t0),
            Some(replacement.clone())
        );
        assert_eq!(cache.get(123, 100, 0, 0, t0), None);
        assert_eq!(cache.get(123, reused_pid_start, 65534, 65534, t0), None);
    }

    #[test]
    fn cached_caller_status_fails_closed_for_pid_zero_and_missing_process() {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            FuseUtils::clear_caller_status_cache();
            assert_eq!(
                FuseUtils::caller_process_status_cached(0, 0, 0).await,
                CallerProcessStatus::default()
            );
            assert_eq!(
                FuseUtils::caller_process_status_cached(u32::MAX, 0, 0).await,
                CallerProcessStatus::default()
            );
        });
    }

    #[test]
    fn caller_credentials_skip_proc_for_owner_and_effective_gid_fast_paths() {
        use crate::raw::fuse_abi::fuse_in_header;

        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let header = fuse_in_header {
            uid: 1000,
            gid: 2000,
            pid: std::process::id(),
            ..Default::default()
        };
        let creds = CallerCredentials::new(&header, true);
        FuseUtils::clear_caller_status_cache();
        FuseUtils::reset_proc_status_reads();
        rt.block_on(async {
            assert_eq!(
                *creds.access_status(1000, 9999).await,
                CallerProcessStatus::default()
            );
            assert_eq!(
                *creds.access_status(9999, 2000).await,
                CallerProcessStatus::default()
            );
            assert!(creds.in_group(2000, 2000).await);
        });
        assert_eq!(FuseUtils::proc_status_reads(), 0);
    }

    #[test]
    fn caller_credentials_resolve_supplementary_groups_once_per_request() {
        use crate::raw::fuse_abi::fuse_in_header;

        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let header = fuse_in_header {
            uid: 1000,
            gid: 1000,
            pid: std::process::id(),
            ..Default::default()
        };
        let creds = CallerCredentials::new(&header, true);
        FuseUtils::clear_caller_status_cache();
        FuseUtils::reset_proc_status_reads();
        rt.block_on(async {
            let _ = creds.access_status(1, 2).await;
            let _ = creds.access_status(1, 3).await;
            let _ = creds.in_group(1000, 424242).await;
        });
        assert_eq!(FuseUtils::proc_status_reads(), 1);
    }

    #[test]
    fn resolve_group_gid_has_no_configuration_fallback() {
        assert_eq!(FuseUtils::resolve_group_gid("12345"), Some(12345));
        assert_eq!(
            FuseUtils::resolve_group_gid("curvine-review-group-that-does-not-exist"),
            None
        );
    }

    #[test]
    fn normalize_chmod_mode_strips_setgid_for_non_group_member() {
        let mode = FuseUtils::normalize_chmod_mode(0o3777, 1000, false);
        assert_eq!(mode, 0o1777);
    }

    #[test]
    fn normalize_chmod_mode_preserves_setgid_for_group_member() {
        let mode = FuseUtils::normalize_chmod_mode(0o3777, 1000, true);
        assert_eq!(mode, 0o3777);
    }

    #[test]
    fn normalize_chmod_mode_preserves_setuid_for_non_root() {
        let mode = FuseUtils::normalize_chmod_mode(0o6777, 1000, true);
        assert_eq!(mode, 0o6777);
    }

    #[test]
    fn normalize_chmod_mode_allows_special_bits_for_root() {
        let mode = FuseUtils::normalize_chmod_mode(0o4777, 0, false);
        assert_eq!(mode, 0o4777);
    }

    #[test]
    fn normalize_create_mode_strips_setgid_for_unprivileged_non_member() {
        assert_eq!(
            FuseUtils::normalize_create_mode(0o2010, 0, false, false),
            0o0010
        );
    }

    #[test]
    fn normalize_create_mode_checks_group_exec_before_applying_umask() {
        assert_eq!(
            FuseUtils::normalize_create_mode(0o2010, 0o0010, false, false),
            0o0000
        );
    }

    #[test]
    fn normalize_create_mode_preserves_setgid_for_group_member_or_capability() {
        assert_eq!(
            FuseUtils::normalize_create_mode(0o2010, 0, true, false),
            0o2010
        );
        assert_eq!(
            FuseUtils::normalize_create_mode(0o2010, 0, false, true),
            0o2010
        );
    }

    #[test]
    fn normalize_create_mode_preserves_non_executable_setgid() {
        assert_eq!(
            FuseUtils::normalize_create_mode(0o2000, 0, false, false),
            0o2000
        );
    }

    #[test]
    fn setattr_preserves_millisecond_from_nsec() {
        let setattr = fuse_setattr_in {
            valid: FATTR_ATIME | FATTR_MTIME,
            atime: 1_700_000_000,
            mtime: 1_800_000_000,
            atimensec: 123_456_789,
            mtimensec: 987_654_321,
            ..Default::default()
        };

        let opts = FuseUtils::fuse_setattr_to_opts(&setattr).unwrap();

        assert_eq!(opts.atime, Some(1_700_000_000_123));
        assert_eq!(opts.mtime, Some(1_800_000_000_987));
    }

    #[test]
    fn setattr_rejects_out_of_range_nsec() {
        for setattr in [
            fuse_setattr_in {
                valid: FATTR_ATIME,
                atimensec: 1_000_000_000,
                ..Default::default()
            },
            fuse_setattr_in {
                valid: FATTR_MTIME,
                mtimensec: 1_000_000_000,
                ..Default::default()
            },
        ] {
            let err = FuseUtils::fuse_setattr_to_opts(&setattr).unwrap_err();

            assert_eq!(err.errno(), libc::EINVAL);
        }
    }

    #[test]
    fn setattr_clamps_seconds_outside_millisecond_range() {
        assert_eq!(
            FuseUtils::timestamp_to_millis("mtime", i64::MAX as u64, 999_999_999).unwrap(),
            i64::MAX
        );
        assert_eq!(
            FuseUtils::timestamp_to_millis("mtime", i64::MIN as u64, 0).unwrap(),
            i64::MIN
        );
    }

    #[test]
    fn kernel_version_6_10_compares_greater_than_6_9() {
        let version = FuseUtils::parse_kernel_version("6.10.3").unwrap();

        assert!(version > (6, 9));
    }

    #[test]
    fn kernel_version_4_10_enables_clone_fd() {
        let version = FuseUtils::parse_kernel_version("4.10.0").unwrap();

        assert!(version >= FUSE_CLONE_FD_MIN_VERSION);
    }

    #[test]
    fn kernel_version_parse_failure_disables_clone_fd() {
        let version = FuseUtils::parse_kernel_version("unexpected").unwrap_or((0, 0));

        assert!(version < FUSE_CLONE_FD_MIN_VERSION);
    }

    // Regression: failed clone ioctl must close the handed-in fd.
    #[cfg(target_os = "linux")]
    #[test]
    fn fuse_clone_fd_closes_fd_on_ioctl_error() {
        // Non-zero pipe size: pipe2 sets F_SETPIPE_SZ, which rejects 0 on some
        // kernels; a page size is rounded up to the kernel minimum and is safe.
        let [r, w] = sys::pipe2(4096).expect("pipe2");

        let res = FuseUtils::clone_fd_ioctl(r, w);
        // The bogus ioctl on a pipe fd must fail (ENOTTY/EINVAL), and the error
        // is propagated unchanged.
        assert!(res.is_err(), "ioctl on a pipe fd should fail");

        // Error path should close `r`; F_GETFD should now fail with EBADF.
        assert!(
            sys::fcntl_get(r).is_err(),
            "clone_fd should have been closed on ioctl error"
        );

        // `r` is already closed inside clone_fd_ioctl; only close the write end.
        let _ = sys::close(w);
    }

    fn file_status(file_type: FileType, len: i64, mode: u32) -> FileStatus {
        FileStatus {
            file_type,
            len,
            mode,
            ..Default::default()
        }
    }

    #[test]
    fn status_to_attr_rejects_negative_len() {
        let conf = FuseConf::default();

        // A regular file with a negative len is rejected (size comes from len).
        let err =
            FuseUtils::status_to_attr(&conf, &file_status(FileType::File, -1, 0o644)).unwrap_err();
        assert_eq!(err.errno(), libc::EINVAL);

        // Dir / Link sizes do not come from len, so a negative len is harmless.
        assert!(FuseUtils::status_to_attr(&conf, &file_status(FileType::Dir, -1, 0o755)).is_ok());
        let mut link = file_status(FileType::Link, -1, 0);
        link.target = Some("x".to_string());
        assert!(FuseUtils::status_to_attr(&conf, &link).is_ok());
    }

    #[test]
    fn status_to_attr_async_resolves_named_identities_with_fallback() {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let conf = FuseConf {
            uid: 4242,
            gid: 4343,
            ..Default::default()
        };

        let mut status = file_status(FileType::File, 12, 0o644);
        status.owner = format!("curvine-missing-owner-{}", std::process::id());
        status.group = format!("curvine-missing-group-{}", std::process::id());

        let async_attr = rt
            .block_on(FuseUtils::status_to_attr_async(&conf, &status))
            .unwrap();
        assert_eq!((async_attr.uid, async_attr.gid), (conf.uid, conf.gid));
        assert_eq!(
            FuseUtils::cached_status_identities(&conf, &status),
            Some((conf.uid, conf.gid))
        );

        let sync_attr = FuseUtils::status_to_attr(&conf, &status).unwrap();
        assert_eq!(
            (async_attr.uid, async_attr.gid),
            (sync_attr.uid, sync_attr.gid)
        );

        status.owner = "1234".to_string();
        status.group = "2345".to_string();
        let attr = rt
            .block_on(FuseUtils::status_to_attr_async(&conf, &status))
            .unwrap();
        assert_eq!((attr.uid, attr.gid), (1234, 2345));
    }

    #[test]
    fn status_to_attr_preserves_independent_ctime() {
        let conf = FuseConf::default();
        let mut status = file_status(FileType::File, 0, 0o644);
        status.mtime = 1_000;
        status.x_attr.insert(
            INTERNAL_CTIME_XATTR.to_string(),
            2_500_i64.to_le_bytes().to_vec(),
        );

        let attr = FuseUtils::status_to_attr(&conf, &status).unwrap();
        assert_eq!((attr.mtime, attr.mtimensec), (1, 0));
        assert_eq!((attr.ctime, attr.ctimensec), (2, 500_000_000));
    }

    #[test]
    fn status_to_attr_preserves_negative_timestamps() {
        let conf = FuseConf::default();
        let mut status = file_status(FileType::File, 0, 0o644);
        status.atime = -315_593_940_000;
        status.mtime = -1;
        status.x_attr.insert(
            INTERNAL_CTIME_XATTR.to_string(),
            (-1_001_i64).to_le_bytes().to_vec(),
        );

        let attr = FuseUtils::status_to_attr(&conf, &status).unwrap();
        assert_eq!((attr.atime as i64, attr.atimensec), (-315_593_940, 0));
        assert_eq!((attr.mtime as i64, attr.mtimensec), (-1, 999_000_000));
        assert_eq!((attr.ctime as i64, attr.ctimensec), (-2, 999_000_000));

        assert_eq!(
            FuseUtils::timestamp_to_millis("mtime", attr.mtime, attr.mtimensec).unwrap(),
            status.mtime
        );
        assert_eq!(
            FuseUtils::timestamp_to_millis("ctime", attr.ctime, attr.ctimensec).unwrap(),
            status.ctime()
        );
        assert!(!FuseUtils::fuse_timestamp_is_later(
            (attr.mtime, attr.mtimensec),
            (1, 0)
        ));
        assert!(FuseUtils::fuse_timestamp_is_later(
            (1, 0),
            (attr.mtime, attr.mtimensec)
        ));
    }

    #[test]
    fn timestamp_conversion_round_trips_i64_boundaries() {
        for millis in [i64::MIN, -1_001, -1, 0, 1, 1_001, i64::MAX] {
            let (seconds, nanoseconds) = FuseUtils::millis_to_fuse_timestamp(millis);
            assert_eq!(
                FuseUtils::timestamp_to_millis("timestamp", seconds, nanoseconds).unwrap(),
                millis
            );
        }
    }

    #[test]
    fn blocks_derived_from_fuse_size() {
        let conf = FuseConf::default();

        // Directory: size = 4096 ⇒ blocks = 8 (old code used raw len 0 ⇒ 0).
        let dir = FuseUtils::status_to_attr(&conf, &file_status(FileType::Dir, 0, 0o755)).unwrap();
        assert_eq!(dir.size, 4096);
        assert_eq!(dir.blocks, 8);

        // Regular file: blocks = ceil(size / 512).
        let f =
            FuseUtils::status_to_attr(&conf, &file_status(FileType::File, 1000, 0o644)).unwrap();
        assert_eq!(f.blocks, 2);
        let empty =
            FuseUtils::status_to_attr(&conf, &file_status(FileType::File, 0, 0o644)).unwrap();
        assert_eq!(empty.blocks, 0);
    }

    #[test]
    fn real_mode_zero_is_preserved() {
        let conf = FuseConf::default(); // umask = 0o22

        // POSIX mode 0000 is valid and must not be confused with a missing mode.
        let f = FuseUtils::status_to_attr(&conf, &file_status(FileType::File, 0, 0)).unwrap();
        assert_eq!(f.mode & 0o7777, 0);
        assert_eq!(f.mode & libc::S_IFMT as u32, libc::S_IFREG as u32);

        // Directories may also legitimately have mode 0000.
        let d = FuseUtils::status_to_attr(&conf, &file_status(FileType::Dir, 0, 0)).unwrap();
        assert_eq!(d.mode & 0o7777, 0);
        assert_eq!(d.mode & libc::S_IFMT as u32, libc::S_IFDIR as u32);
    }

    #[test]
    fn synthetic_dot_uses_default_mode() {
        let conf = FuseConf::default(); // umask = 0o22

        // Synthetic dot entries have no persisted ACL and still need usable
        // directory permissions.
        let mut dot = file_status(FileType::Dir, 0, 0);
        dot.id = FUSE_UNKNOWN_INO as i64;
        dot.name = ".".to_string();
        let dot_attr = FuseUtils::status_to_attr(&conf, &dot).unwrap();
        assert_eq!(dot_attr.mode & 0o7777, 0o755);
    }

    #[test]
    fn get_mode_masks_permission_bits() {
        // A stray file-type bit in `perm` must be stripped before the correct
        // type bit is applied.
        let mode = FuseUtils::get_mode(libc::S_IFDIR as u32 | 0o755, FileType::File);
        assert_eq!(mode & 0o7777, 0o755);
        assert_eq!(mode & libc::S_IFMT as u32, libc::S_IFREG as u32);
    }

    #[test]
    fn default_file_mode_is_not_executable() {
        // The regular-file default must not carry execute bits.
        assert_eq!(FUSE_DEFAULT_FILE_MODE & 0o111, 0);

        // An explicit mode 0000 remains non-executable and is preserved.
        let conf = FuseConf::default();
        let f = FuseUtils::status_to_attr(&conf, &file_status(FileType::File, 0, 0)).unwrap();
        assert_eq!(f.mode & 0o7777, 0);
    }

    #[test]
    fn status_to_attr_nlink_defaults_to_one() {
        let conf = FuseConf::default();

        // nlink == 0 (e.g. UFS/object store that does not set it) becomes 1.
        let mut zero = file_status(FileType::File, 0, 0o644);
        zero.nlink = 0;
        assert_eq!(FuseUtils::status_to_attr(&conf, &zero).unwrap().nlink, 1);

        // A real nlink is preserved.
        let mut three = file_status(FileType::File, 0, 0o644);
        three.nlink = 3;
        assert_eq!(FuseUtils::status_to_attr(&conf, &three).unwrap().nlink, 3);
    }

    #[test]
    fn check_sticky_hardlink_denies_cross_owner_link() {
        let err = FuseUtils::check_sticky_hardlink(true, 1000, 0, 0, 0o1777).unwrap_err();
        assert_eq!(err.errno(), libc::EPERM);

        assert!(FuseUtils::check_sticky_hardlink(true, 0, 0, 1000, 0o1777).is_ok());
        assert!(FuseUtils::check_sticky_hardlink(true, 1000, 1000, 0, 0o1777).is_ok());
        assert!(FuseUtils::check_sticky_hardlink(true, 1000, 0, 1000, 0o1777).is_ok());
        assert!(FuseUtils::check_sticky_hardlink(true, 1000, 0, 0, 0o755).is_ok());
    }

    #[test]
    fn special_file_type_from_mode_maps_chr_blk_fifo_sock() {
        assert_eq!(
            FuseUtils::special_file_type_from_mode(0o20777),
            Some(FileType::Char)
        );
        assert_eq!(
            FuseUtils::special_file_type_from_mode(0o60777),
            Some(FileType::Block)
        );
        assert_eq!(
            FuseUtils::special_file_type_from_mode(0o10777),
            Some(FileType::Fifo)
        );
        assert_eq!(
            FuseUtils::special_file_type_from_mode(0o140777),
            Some(FileType::Socket)
        );
        assert!(FuseUtils::special_file_type_from_mode(0o100644).is_none());
    }

    #[test]
    fn user_xattr_namespace_rejects_special_nodes() {
        let err = FuseUtils::check_user_xattr_namespace(FileType::Fifo, "user.test").unwrap_err();
        assert_eq!(err.errno(), libc::EPERM);
        FuseUtils::check_user_xattr_namespace(FileType::File, "user.test").unwrap();
    }

    #[test]
    fn ioctl_file_flags_round_trip_native_long() {
        use bytes::BytesMut;

        let flags = FS_IMMUTABLE_FL | FS_APPEND_FL;
        let mut buf = BytesMut::new();
        FuseUtils::append_ioctl_file_flags(&mut buf, flags, FuseUtils::ioctl_flag_bytes() as u32);
        assert_eq!(buf.len(), FuseUtils::ioctl_flag_bytes());
        assert_eq!(FuseUtils::decode_ioctl_file_flags(&buf).unwrap(), flags);
    }

    #[test]
    fn ioctl_file_flags_decode_accepts_four_byte_int_payload() {
        let flags = FS_IMMUTABLE_FL | FS_APPEND_FL;
        let bytes = flags.to_ne_bytes();
        assert_eq!(FuseUtils::decode_ioctl_file_flags(&bytes).unwrap(), flags);
    }

    #[test]
    fn ioctl_retry_reply_includes_out_iovec_for_getflags() {
        let arg_ptr = 0xdead_beef_u64;
        let nbytes = FuseUtils::ioctl_flag_bytes() as u64;
        let buf = FuseUtils::build_ioctl_retry(arg_ptr, 0, nbytes);
        let out_size = std::mem::size_of::<fuse_ioctl_out>();
        let iov_size = std::mem::size_of::<fuse_ioctl_iovec>();
        assert_eq!(buf.len(), out_size + iov_size);

        let out: fuse_ioctl_out = unsafe { std::ptr::read(buf.as_ptr() as *const fuse_ioctl_out) };
        assert_eq!(out.result, 0);
        assert_eq!(out.flags, FUSE_IOCTL_RETRY);
        assert_eq!(out.in_iovs, 0);
        assert_eq!(out.out_iovs, 1);

        let iov: fuse_ioctl_iovec =
            unsafe { std::ptr::read(buf[out_size..].as_ptr() as *const fuse_ioctl_iovec) };
        assert_eq!(iov.base, arg_ptr);
        assert_eq!(iov.len, nbytes);
    }

    #[test]
    fn ioctl_retry_reply_includes_in_iovec_for_setflags() {
        let arg_ptr = 0x1234_5678_u64;
        let nbytes = FuseUtils::ioctl_flag_bytes() as u64;
        let buf = FuseUtils::build_ioctl_retry(arg_ptr, nbytes, 0);
        let out_size = std::mem::size_of::<fuse_ioctl_out>();
        let out: fuse_ioctl_out = unsafe { std::ptr::read(buf.as_ptr() as *const fuse_ioctl_out) };
        assert_eq!(out.flags, FUSE_IOCTL_RETRY);
        assert_eq!(out.in_iovs, 1);
        assert_eq!(out.out_iovs, 0);
        let iov: fuse_ioctl_iovec =
            unsafe { std::ptr::read(buf[out_size..].as_ptr() as *const fuse_ioctl_iovec) };
        assert_eq!(iov.base, arg_ptr);
        assert_eq!(iov.len, nbytes);
    }

    #[test]
    fn file_flags_round_trip_through_internal_xattr() {
        let mut status = file_status(FileType::File, 0, 0o644);
        let opts = FuseUtils::set_attr_for_file_flags(&status, FS_IMMUTABLE_FL | FS_APPEND_FL);
        status.x_attr.extend(opts.add_x_attr);
        assert_eq!(
            FuseUtils::file_flags_from_status(&status),
            FS_IMMUTABLE_FL | FS_APPEND_FL
        );
        assert!(FuseUtils::file_has_immutable_or_append(&status));
    }

    #[test]
    fn status_to_attr_reports_special_node_mode_and_rdev() {
        let conf = FuseConf::default();
        let mut chr = file_status(FileType::Char, 0, 0o777);
        chr.x_attr
            .insert(MKNOD_RDEV_XATTR.to_string(), 42u32.to_le_bytes().to_vec());

        let attr = FuseUtils::status_to_attr(&conf, &chr).unwrap();
        assert_eq!(attr.mode & libc::S_IFMT as u32, libc::S_IFCHR as u32);
        assert_eq!(attr.mode & 0o7777, 0o777);
        assert_eq!(attr.rdev, 42);
        assert_eq!(attr.size, 0);
    }

    /// chown(2)'s (uid_t)-1 sentinel must not be persisted as a literal owner. The kernel
    /// still sets FATTR_UID when uid=u32::MAX; the conversion must drop the field so
    /// SetAttrOpts.owner is None (i.e. "do not change") rather than "4294967295".
    #[test]
    fn setattr_uid_minus_one_sentinel_is_dropped() {
        let setattr = fuse_setattr_in {
            valid: FATTR_UID,
            uid: u32::MAX,
            ..Default::default()
        };
        let opts = FuseUtils::fuse_setattr_to_opts(&setattr).unwrap();
        assert!(
            opts.owner.is_none(),
            "uid=-1 sentinel must be dropped, got owner={:?}",
            opts.owner
        );
        assert!(opts.group.is_none());
    }

    /// Same guarantee for chown's second parameter (gid_t)-1.
    #[test]
    fn setattr_gid_minus_one_sentinel_is_dropped() {
        let setattr = fuse_setattr_in {
            valid: FATTR_GID,
            gid: u32::MAX,
            ..Default::default()
        };
        let opts = FuseUtils::fuse_setattr_to_opts(&setattr).unwrap();
        assert!(
            opts.group.is_none(),
            "gid=-1 sentinel must be dropped, got group={:?}",
            opts.group
        );
        assert!(opts.owner.is_none());
    }

    /// Sentinels must be dropped independently: `chown(f, real_uid, -1)` should still
    /// update the owner but leave the group unchanged.
    #[test]
    fn setattr_mixed_uid_change_and_gid_sentinel() {
        let setattr = fuse_setattr_in {
            valid: FATTR_UID | FATTR_GID,
            uid: 1000,
            gid: u32::MAX,
            ..Default::default()
        };
        let opts = FuseUtils::fuse_setattr_to_opts(&setattr).unwrap();
        assert!(
            opts.owner.is_some(),
            "real uid=1000 must map to Some(owner)"
        );
        assert!(
            opts.group.is_none(),
            "gid=-1 must drop group, got {:?}",
            opts.group
        );
    }

    /// uid=0 (root) is a valid owner, not a sentinel. Regression guard against
    /// misreading "no username entry for 0" as "drop the attribute".
    #[test]
    fn setattr_uid_zero_is_valid_owner() {
        let setattr = fuse_setattr_in {
            valid: FATTR_UID,
            uid: 0,
            ..Default::default()
        };
        let opts = FuseUtils::fuse_setattr_to_opts(&setattr).unwrap();
        assert!(
            opts.owner.is_some(),
            "uid=0 must be treated as a real owner"
        );
    }

    /// FATTR_UID/GID bits absent → nothing to persist.
    #[test]
    fn setattr_without_uid_gid_flags_leaves_owner_group_none() {
        let setattr = fuse_setattr_in {
            valid: FATTR_MODE,
            mode: 0o644,
            uid: 12345, // These values must be ignored because the FATTR bits are unset.
            gid: 67890,
            ..Default::default()
        };
        let opts = FuseUtils::fuse_setattr_to_opts(&setattr).unwrap();
        assert!(opts.owner.is_none());
        assert!(opts.group.is_none());
        assert_eq!(opts.mode, Some(0o644));
    }
}
