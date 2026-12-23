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

use crate::raw::fuse_abi::*;
use crate::{err_fuse, FuseResult};
use bytes::Bytes;
use std::ffi::OsStr;
use std::fmt::{Debug, Formatter};

#[derive(Debug)]
pub enum FuseOperator<'a> {
    Notimplemented,
    Init(Init<'a>),
    StatFs(StatFs<'a>),
    ReadDir(ReadDir<'a>),
    Lookup(Lookup<'a>),
    GetAttr(GetAttr<'a>),
    SetAttr(SetAttr<'a>),
    GetXAttr(GetXAttr<'a>),
    SetXAttr(SetXAttr<'a>),
    RemoveXAttr(RemoveXAttr<'a>),
    OpenDir(OpenDir<'a>),
    Mkdir(MkDir<'a>),
    FAllocate(FAllocate<'a>),
    ReleaseDir(ReleaseDir<'a>),
    Access(Access<'a>),
    ReadDirPlus(ReadDirPlus<'a>),
    Forget(Forget<'a>),
    Read(Read<'a>),
    Flush(Flush<'a>),
    Open(Open<'a>),
    Write(Write<'a>),
    MkNod(MkNod<'a>),
    Create(Create<'a>),
    Release(Release<'a>),
    Unlink(Unlink<'a>),
    RmDir(RmDir<'a>),
    Link(Link<'a>),
    BatchForget(BatchForget<'a>),
    Rename(Rename<'a>),
    Rename2(Rename2<'a>),
    Interrupt(Interrupt<'a>),
    ListXAttr(ListXAttr<'a>),
    FSync(FSync<'a>),
    FSyncDir(FSyncDir<'a>),
    Destroy(Destroy<'a>),
    Symlink(Symlink<'a>),
    Readlink(Readlink<'a>),
    GetLk(GetLk<'a>),
    SetLk(SetLk<'a>),
    SetLkW(SetLkW<'a>),
    Ioctl(Ioctl<'a>),
}

#[repr(i8)]
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum OpenAction {
    ReadOnly,
    WriteOnly,
    ReadWrite,
}

impl OpenAction {
    pub fn try_from(flags: u32) -> FuseResult<Self> {
        let mode = {
            #[cfg(target_os = "linux")]
            {
                (flags as i32) & libc::O_ACCMODE
            }
            #[cfg(not(target_os = "linux"))]
            {
                flags as i32
            }
        };

        match mode {
            libc::O_RDONLY => Ok(Self::ReadOnly),
            libc::O_WRONLY => Ok(Self::WriteOnly),
            libc::O_RDWR => Ok(Self::ReadWrite),
            // O_ACCMODE == 3 is not a real access mode: Linux VFS treats it as
            // "requires read+write" and only an implementation that cannot do
            // that returns an error. EINVAL is the right answer here, and
            // callers must not read EOPNOTSUPP as "filesystem cannot do this".
            _ => err_fuse!(
                libc::EINVAL,
                "Failed to open: invalid access mode in flags {}",
                flags
            ),
        }
    }

    pub fn read(&self) -> bool {
        *self == Self::ReadWrite || *self == Self::ReadOnly
    }

    pub fn write(&self) -> bool {
        *self == Self::ReadWrite || *self == Self::WriteOnly
    }

    pub fn acl_mask(&self) -> u32 {
        match self {
            OpenAction::ReadOnly => libc::R_OK as u32,
            OpenAction::WriteOnly => libc::W_OK as u32,
            OpenAction::ReadWrite => (libc::R_OK | libc::W_OK) as u32,
        }
    }
}

#[derive(Debug)]
pub struct StatFs<'a> {
    pub header: &'a fuse_in_header,
}

#[derive(Debug)]
pub struct ReadDir<'a> {
    pub header: &'a fuse_in_header,
    pub arg: &'a fuse_read_in,
}

#[derive(Debug)]
pub struct Init<'a> {
    pub header: &'a fuse_in_header,
    pub arg: &'a fuse_init_in,
}

#[derive(Debug)]
pub struct Lookup<'a> {
    pub header: &'a fuse_in_header,
    pub name: &'a OsStr,
}

#[derive(Debug)]
pub struct GetAttr<'a> {
    pub header: &'a fuse_in_header,
    pub arg: &'a fuse_getattr_in,
}

#[derive(Debug)]
pub struct SetAttr<'a> {
    pub header: &'a fuse_in_header,
    pub arg: &'a fuse_setattr_in,
}

#[derive(Debug)]
pub struct OpenDir<'a> {
    pub header: &'a fuse_in_header,
    pub arg: &'a fuse_open_in,
}

/// Create a directory.
#[derive(Debug)]
pub struct MkDir<'a> {
    pub header: &'a fuse_in_header,
    pub arg: &'a fuse_mkdir_in,
    pub name: &'a OsStr,
}

#[derive(Debug)]
pub struct FAllocate<'a> {
    pub header: &'a fuse_in_header,
    pub arg: &'a fuse_fallocate_in,
}

#[derive(Debug)]
pub struct Destroy<'a> {
    pub header: &'a fuse_in_header,
}

/// Kernel forget request used to drop inode references and release cached resources.
#[derive(Debug)]
pub struct Forget<'a> {
    pub header: &'a fuse_in_header,
    pub arg: &'a fuse_forget_in,
}

#[derive(Debug)]
pub struct Create<'a> {
    pub header: &'a fuse_in_header,
    pub arg: &'a fuse_create_in,
    pub name: &'a OsStr,
}

#[derive(Debug)]
pub struct Open<'a> {
    pub header: &'a fuse_in_header,
    pub arg: &'a fuse_open_in,
}

#[derive(Debug)]
pub struct Read<'a> {
    pub header: &'a fuse_in_header,
    pub arg: &'a fuse_read_in,
}

pub struct Write<'a> {
    pub header: &'a fuse_in_header,
    pub arg: &'a fuse_write_in,
    pub data: Bytes,
}

impl Debug for Write<'_> {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Write")
            .field("header", self.header)
            .field("arg", &self.arg)
            .field("data_len", &self.data.len())
            .finish()
    }
}

#[derive(Debug)]
pub struct ReleaseDir<'a> {
    pub header: &'a fuse_in_header,
    pub arg: &'a fuse_release_in,
}

#[derive(Debug)]
pub struct Access<'a> {
    pub header: &'a fuse_in_header,
    pub arg: &'a fuse_access_in,
}

#[derive(Debug)]
pub struct GetXAttr<'a> {
    pub header: &'a fuse_in_header,
    pub arg: &'a fuse_getxattr_in,
    pub name: &'a OsStr,
}

/// SetXAttr request layout.
/// Header + `fuse_setxattr_in` + name + value.
#[derive(Debug)]
pub struct SetXAttr<'a> {
    pub header: &'a fuse_in_header,
    pub arg: &'a fuse_setxattr_in,
    pub name: &'a OsStr,
    pub value: &'a [u8],
}

#[derive(Debug)]
pub struct RemoveXAttr<'a> {
    pub header: &'a fuse_in_header,
    pub name: &'a OsStr,
}

#[derive(Debug)]
pub struct ReadDirPlus<'a> {
    pub header: &'a fuse_in_header,
    pub arg: &'a fuse_read_in,
}

#[derive(Debug)]
pub struct Flush<'a> {
    pub header: &'a fuse_in_header,
    pub arg: &'a fuse_flush_in,
}

#[derive(Debug)]
pub struct MkNod<'a> {
    pub header: &'a fuse_in_header,
    pub arg: &'a fuse_mknod_in,
    pub name: &'a OsStr,
}

#[derive(Debug)]
pub struct Release<'a> {
    pub header: &'a fuse_in_header,
    pub arg: &'a fuse_release_in,
}

#[derive(Debug)]
pub struct Unlink<'a> {
    pub header: &'a fuse_in_header,
    pub name: &'a OsStr,
}

#[derive(Debug)]
pub struct Link<'a> {
    pub header: &'a fuse_in_header,
    pub arg: &'a fuse_link_in,
    pub name: &'a OsStr,
}

#[derive(Debug)]
pub struct RmDir<'a> {
    pub header: &'a fuse_in_header,
    pub name: &'a OsStr,
}

#[derive(Debug)]
pub struct BatchForget<'a> {
    pub header: &'a fuse_in_header,
    pub arg: &'a fuse_batch_forget_in,
    pub nodes: Vec<&'a fuse_forget_one>,
}

#[derive(Debug)]
pub struct Rename<'a> {
    pub header: &'a fuse_in_header,
    pub arg: &'a fuse_rename_in,
    pub old_name: &'a OsStr,
    pub new_name: &'a OsStr,
}

// Rename a file with flags (RENAME2).
#[derive(Debug)]
pub struct Rename2<'a> {
    pub header: &'a fuse_in_header,
    pub arg: &'a fuse_rename2_in,
    pub old_name: &'a OsStr,
    pub new_name: &'a OsStr,
}

#[derive(Debug)]
pub struct Interrupt<'a> {
    pub header: &'a fuse_in_header,
    pub arg: &'a fuse_interrupt_in,
}

#[derive(Debug)]
pub struct ListXAttr<'a> {
    pub header: &'a fuse_in_header,
    pub arg: &'a fuse_getxattr_in,
}

#[derive(Debug)]
pub struct FSync<'a> {
    pub header: &'a fuse_in_header,
    pub arg: &'a fuse_fsync_in,
}

// Directory fsync: FSYNC is stream-routed, FSYNCDIR is meta-routed.
#[derive(Debug)]
pub struct FSyncDir<'a> {
    pub header: &'a fuse_in_header,
    pub arg: &'a fuse_fsync_in,
}

/// Symlink request layout.
/// `linkname` is the created link and `target` is the destination path.
#[derive(Debug)]
pub struct Symlink<'a> {
    pub header: &'a fuse_in_header,
    // symlink name
    pub linkname: &'a OsStr,
    // symlink target path
    pub target: &'a OsStr,
}

#[derive(Debug)]
pub struct Readlink<'a> {
    pub header: &'a fuse_in_header,
}

#[derive(Debug)]
pub struct GetLk<'a> {
    pub header: &'a fuse_in_header,
    pub arg: &'a fuse_lk_in,
}

#[derive(Debug)]
pub struct SetLk<'a> {
    pub header: &'a fuse_in_header,
    pub arg: &'a fuse_lk_in,
}

#[derive(Debug)]
pub struct SetLkW<'a> {
    pub header: &'a fuse_in_header,
    pub arg: &'a fuse_lk_in,
}

#[derive(Debug)]
pub struct Ioctl<'a> {
    pub header: &'a fuse_in_header,
    pub arg: &'a fuse_ioctl_in,
    pub in_data: &'a [u8],
}

#[cfg(test)]
mod tests {
    use super::OpenAction;

    /// `O_ACCMODE == 3` is an invalid access mode; Linux answers EINVAL, and
    /// callers must not read it as "filesystem does not support this operation".
    #[test]
    fn invalid_access_mode_is_einval() {
        let err = OpenAction::try_from(3 | libc::O_CREAT as u32).unwrap_err();
        assert_eq!(err.errno(), libc::EINVAL);
    }

    #[test]
    fn valid_access_modes_are_accepted() {
        assert_eq!(
            OpenAction::try_from(libc::O_RDONLY as u32).unwrap(),
            OpenAction::ReadOnly
        );
        assert_eq!(
            OpenAction::try_from(libc::O_WRONLY as u32).unwrap(),
            OpenAction::WriteOnly
        );
        assert_eq!(
            OpenAction::try_from(libc::O_RDWR as u32).unwrap(),
            OpenAction::ReadWrite
        );
    }
}
