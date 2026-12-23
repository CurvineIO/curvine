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

use curvine_core_error::CommonError;
use curvine_error::FsError;
use curvine_io::IOError;
use std::fmt;
use std::fmt::Debug;
use tokio::time::error::Elapsed;

#[derive(Debug)]
pub struct FuseError {
    pub(crate) errno: i32,
    pub(crate) error: CommonError,
}

impl FuseError {
    // Keep raw construction crate-private; public construction normalizes errno.
    pub(crate) fn new(errno: i32, error: CommonError) -> Self {
        // FuseError always stores a positive errno; replies encode it as `-error`.
        debug_assert!(
            errno > 0,
            "FuseError errno must be a positive POSIX errno, got {}",
            errno
        );
        Self { errno, error }
    }

    /// Build a `FuseError` from any errno-like value after normalizing it.
    pub fn from_errno_msg<E: TryInto<i32>>(errno: E, error: CommonError) -> Self {
        Self::new(normalize_errno(errno), error)
    }

    /// Preserve an OS errno for daemon startup failures without changing the
    /// established EIO normalization used by runtime request paths.
    pub(crate) fn from_startup_io_error(value: IOError) -> Self {
        let errno = value.raw_error().raw_os_error().unwrap_or(libc::EIO);
        Self::from_errno_msg(errno, value.into())
    }

    pub(crate) fn errno(&self) -> i32 {
        self.errno
    }

    pub fn is_enoent(&self) -> bool {
        self.errno == libc::ENOENT
    }
}

/// Normalize arbitrary errno input into a positive POSIX errno, falling back to `EIO`.
pub(crate) fn normalize_errno<E: TryInto<i32>>(errno: E) -> i32 {
    match errno.try_into() {
        Ok(e) if e > 0 => e,
        _ => {
            debug_assert!(
                false,
                "err_fuse! errno is non-positive or out of i32 range; falling back to EIO"
            );
            libc::EIO
        }
    }
}

impl From<String> for FuseError {
    fn from(value: String) -> Self {
        Self::new(libc::EIO, value.into())
    }
}

impl std::error::Error for FuseError {}

impl fmt::Display for FuseError {
    fn fmt(&self, fmt: &mut fmt::Formatter) -> fmt::Result {
        write!(fmt, "errno {}: {}", self.errno, self.error)
    }
}

impl From<&str> for FuseError {
    fn from(value: &str) -> Self {
        Self::new(libc::EIO, value.into())
    }
}

impl From<CommonError> for FuseError {
    fn from(value: CommonError) -> Self {
        Self::new(libc::EIO, value)
    }
}

impl From<IOError> for FuseError {
    fn from(value: IOError) -> Self {
        Self::new(libc::EIO, value.into())
    }
}

impl From<FsError> for FuseError {
    fn from(value: FsError) -> Self {
        let errno = errno_of(&value);
        Self::new(errno, value.into())
    }
}

/// The POSIX errno an `FsError` maps to, computed without consuming it.
pub(crate) fn errno_of(value: &FsError) -> i32 {
    let mapped = match value {
        FsError::FileAlreadyExists(_) => Some(libc::EEXIST),
        FsError::FileNotFound(_) => Some(libc::ENOENT),
        FsError::DirNotEmpty(_) => Some(libc::ENOTEMPTY),
        FsError::IsADirectory(_) => Some(libc::EISDIR),
        FsError::ParentNotDir(_) => Some(libc::ENOTDIR),
        FsError::NotADirectory(_) => Some(libc::ENOTDIR),
        FsError::InvalidPath(_) => Some(libc::EINVAL),
        FsError::NameTooLong(_) => Some(libc::ENAMETOOLONG),
        FsError::InvalidFileSize(_) => Some(libc::EFBIG),
        FsError::InvalidArgument(_) => Some(libc::EINVAL),
        FsError::DiskOutOfSpace(_) => Some(libc::ENOSPC),
        FsError::Timeout(_) => Some(libc::ETIMEDOUT),
        // A TTL-expired-but-not-yet-cleaned entry is stale server-side state,
        // not an IO fault: map it to ESTALE so applications treat a re-lookup
        // (not a retry) as the recovery path.
        FsError::Expired(_) => Some(libc::ESTALE),
        FsError::Unsupported(_) => Some(libc::ENOSYS),
        FsError::InProgress(_) => Some(libc::EBUSY),
        FsError::UnsupportedUfsRead(_) => Some(libc::EOPNOTSUPP),
        FsError::ReadOnly(_) => Some(libc::EROFS),
        FsError::CrossDevice(_) => Some(libc::EXDEV),
        _ => None,
    };

    if let Some(errno) = mapped {
        return errno;
    }

    // Fallback: infer from message content for UFS/common errors (e.g., opendal PermissionDenied)
    let msg = value.to_string().to_lowercase();
    if msg.contains("permission denied") || msg.contains("os error 13") {
        return libc::EACCES;
    }
    if msg.contains("not implemented") || msg.contains("unsupported") {
        return libc::ENOSYS;
    }

    libc::EIO
}

impl From<Elapsed> for FuseError {
    fn from(value: Elapsed) -> Self {
        // A tokio timeout is a timeout, same as FsError::Timeout -> ETIMEDOUT;
        // keep both conversion paths consistent instead of degrading to EIO.
        Self::new(libc::ETIMEDOUT, value.into())
    }
}

impl From<std::io::Error> for FuseError {
    fn from(value: std::io::Error) -> Self {
        Self::new(libc::EIO, value.into())
    }
}

#[allow(dead_code)]
pub(crate) fn errno_label(errno: i32) -> &'static str {
    match errno {
        libc::ENOENT => "ENOENT",
        libc::EIO => "EIO",
        libc::EINTR => "EINTR",
        libc::ENOSYS => "ENOSYS",
        libc::EAGAIN => "EAGAIN",
        libc::EACCES => "EACCES",
        libc::EBADF => "EBADF",
        libc::EINVAL => "EINVAL",
        libc::EPERM => "EPERM",
        libc::EOPNOTSUPP => "EOPNOTSUPP",
        libc::EEXIST => "EEXIST",
        libc::ENOTDIR => "ENOTDIR",
        libc::EISDIR => "EISDIR",
        libc::ENOTEMPTY => "ENOTEMPTY",
        libc::ETIMEDOUT => "ETIMEDOUT",
        libc::ENOSPC => "ENOSPC",
        libc::ETXTBSY => "ETXTBSY",
        libc::EPROTO => "EPROTO",
        libc::ERANGE => "ERANGE",
        libc::ENODATA => "ENODATA",
        libc::ENOMEM => "ENOMEM",
        libc::EBUSY => "EBUSY",
        libc::ENAMETOOLONG => "ENAMETOOLONG",
        libc::EFBIG => "EFBIG",
        libc::EROFS => "EROFS",
        libc::ESTALE => "ESTALE",
        _ => "OTHER",
    }
}

pub(crate) fn splice_errno_label(errno: i32) -> &'static str {
    match errno {
        libc::ENOENT => "enoent",
        libc::EINTR => "eintr",
        libc::EAGAIN => "eagain",
        libc::ENODEV => "enodev",
        libc::ECONNABORTED => "econnaborted",
        _ => "other",
    }
}

#[cfg(test)]
mod tests {
    use super::{errno_label, splice_errno_label, FuseError};
    use curvine_error::FsError;
    use curvine_io::IOError;

    // Display prints the errno NUMBER first, then the message ("errno 2: ...").
    #[test]
    fn display_prints_errno_before_message() {
        let err = FuseError::new(libc::ENOENT, "no such file".into());
        let s = format!("{}", err);
        assert!(
            s.starts_with(&format!("errno {}: ", libc::ENOENT)),
            "expected errno number first, got: {}",
            s
        );
        assert!(s.contains("no such file"));
    }

    // A tokio timeout maps to ETIMEDOUT, consistent with FsError::Timeout — not EIO.
    #[tokio::test]
    async fn elapsed_maps_to_etimedout() {
        let elapsed = tokio::time::timeout(
            std::time::Duration::from_millis(0),
            std::future::pending::<()>(),
        )
        .await
        .expect_err("zero-duration timeout must elapse");
        let err: FuseError = elapsed.into();
        assert_eq!(err.errno, libc::ETIMEDOUT);
        assert_eq!(errno_label(err.errno), "ETIMEDOUT");
    }

    #[test]
    fn name_too_long_maps_to_enametoolong() {
        use curvine_core_error::ErrorExt;

        let wire = FsError::name_too_long("path exceeds master limits").encode();
        let err = FuseError::from(FsError::decode(wire));
        assert_eq!(err.errno(), libc::ENAMETOOLONG);
    }

    #[test]
    fn invalid_file_size_maps_to_efbig() {
        let err: FuseError = FsError::file_too_large(1 << 60).into();
        assert_eq!(err.errno, libc::EFBIG);
        assert_eq!(errno_label(err.errno), "EFBIG");
    }

    #[test]
    fn disk_out_of_space_maps_to_enospc() {
        let err: FuseError = FsError::disk_out_of_space("strict free_ratio floor").into();
        assert_eq!(err.errno, libc::ENOSPC);
        assert_eq!(errno_label(err.errno), "ENOSPC");
    }

    #[test]
    fn read_only_maps_to_erofs() {
        let err: FuseError = FsError::read_only("/mnt/ro").into();
        assert_eq!(err.errno, libc::EROFS);
        assert_eq!(errno_label(err.errno), "EROFS");
    }

    // A TTL-expired-but-not-yet-cleaned entry is stale server state, not an
    // IO fault: applications get ESTALE and resolve it with a fresh lookup.
    #[test]
    fn expired_maps_to_estale() {
        let err: FuseError = FsError::file_expired("/ttl/pending").into();
        assert_eq!(err.errno, libc::ESTALE);
        assert_eq!(errno_label(err.errno), "ESTALE");
    }

    #[test]
    fn startup_io_error_preserves_os_errno() {
        let error = IOError::from(std::io::Error::from_raw_os_error(libc::EPERM));
        let error = FuseError::from_startup_io_error(error);

        assert_eq!(error.errno, libc::EPERM);
        assert!(error.to_string().contains("Operation not permitted"));
    }

    #[test]
    fn errno_label_maps_the_closed_set() {
        let table = [
            (libc::ENOENT, "ENOENT"),
            (libc::EIO, "EIO"),
            (libc::EINTR, "EINTR"),
            (libc::ENOSYS, "ENOSYS"),
            (libc::EAGAIN, "EAGAIN"),
            (libc::EACCES, "EACCES"),
            (libc::EBADF, "EBADF"),
            (libc::EINVAL, "EINVAL"),
            (libc::EPERM, "EPERM"),
            (libc::EOPNOTSUPP, "EOPNOTSUPP"),
            (libc::EEXIST, "EEXIST"),
            (libc::ENOTDIR, "ENOTDIR"),
            (libc::EISDIR, "EISDIR"),
            (libc::ENOTEMPTY, "ENOTEMPTY"),
            (libc::ETIMEDOUT, "ETIMEDOUT"),
            (libc::ENOSPC, "ENOSPC"),
            (libc::ETXTBSY, "ETXTBSY"),
            (libc::EPROTO, "EPROTO"),
            (libc::ERANGE, "ERANGE"),
            (libc::ENODATA, "ENODATA"),
            (libc::ENOMEM, "ENOMEM"),
            (libc::EBUSY, "EBUSY"),
            (libc::ENAMETOOLONG, "ENAMETOOLONG"),
            (libc::EFBIG, "EFBIG"),
            (libc::EROFS, "EROFS"),
            (libc::ESTALE, "ESTALE"),
        ];
        for (e, expected) in table {
            assert_eq!(errno_label(e), expected, "label mismatch for errno {}", e);
        }
    }

    #[test]
    fn unmapped_errno_falls_back_to_other() {
        // An errno not in the table (e.g. ELOOP) collapses to OTHER.
        assert_eq!(errno_label(libc::ELOOP), "OTHER");
        assert_eq!(errno_label(0), "OTHER");
        assert_eq!(errno_label(99999), "OTHER");
    }

    #[test]
    fn splice_errno_label_maps_the_lowercase_set() {
        // The 5 lowercase values the receiver loop actually matches on.
        assert_eq!(splice_errno_label(libc::ENOENT), "enoent");
        assert_eq!(splice_errno_label(libc::EINTR), "eintr");
        assert_eq!(splice_errno_label(libc::EAGAIN), "eagain");
        assert_eq!(splice_errno_label(libc::ENODEV), "enodev");
        assert_eq!(splice_errno_label(libc::ECONNABORTED), "econnaborted");
        // Anything else (incl. 0 / unknown) collapses to lowercase "other".
        assert_eq!(splice_errno_label(libc::EIO), "other");
        assert_eq!(splice_errno_label(0), "other");
        assert_eq!(splice_errno_label(99999), "other");
    }
}
