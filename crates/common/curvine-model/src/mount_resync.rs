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

//! Decision logic of a mount resync, shared by the transfer planner and the
//! worker that executes each resync task.
//!
//! A resync walks a UFS subtree and reconciles the Curvine metadata with what
//! the UFS actually holds. The planner decides from its listing which entries
//! need a task; the worker decides again from the Curvine status it reads just
//! before writing. Keeping the decision in one place is what stops the two from
//! disagreeing about which files are rewritten.

use crate::{CurvinePath, FileStatus, MountInfo};
use curvine_core_error::{err_box, CommonResult};
use serde::{Deserialize, Serialize};

/// Input of one resync task, carried in the task's source plan.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct ResyncTaskPlan {
    /// The UFS entry as the planner listed it.
    pub ufs: FileStatus,
    /// The Curvine entry the planner decided against; `None` when it did not
    /// exist. The listing can be minutes old by the time a worker runs the
    /// task, so the worker only acts if the entry is still in this state.
    #[serde(default)]
    pub cv: Option<ResyncCvSnapshot>,
    /// Set when the planner already found that the entry needs a human (a
    /// type conflict, a shared inode, an ambiguous object/prefix, an unlistable
    /// directory). The worker fails the task with this reason and changes
    /// nothing, so the job reports it instead of hiding it in a log.
    #[serde(default)]
    pub refuse: Option<String>,
    /// Set on an entry the planner creates when the job asked for its data
    /// (`TransferCommand::LOAD_OPTION`): the worker loads the object instead of
    /// writing UFS-only metadata. Absent in plans from older planners.
    #[serde(default)]
    pub load: bool,
}

/// What identifies a Curvine entry's UFS state: the snapshot it was imported
/// or exported at, and its length. The master's rewrite CAS checks the same
/// pair.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct ResyncCvSnapshot {
    pub ufs_mtime: i64,
    pub len: i64,
}

impl ResyncCvSnapshot {
    pub fn of(status: &FileStatus) -> Self {
        Self {
            ufs_mtime: status.storage_policy.ufs_mtime,
            len: status.len,
        }
    }
}

/// Whether the Curvine entry changed since the planner decided: it appeared,
/// disappeared, or carries another snapshot. A worker must not apply a stale
/// decision: it would re-point an entry a client just exported, or recreate
/// metadata for an object the journal is deleting.
pub fn resync_plan_is_stale(
    planned: Option<ResyncCvSnapshot>,
    current: Option<&FileStatus>,
) -> bool {
    match (planned, current) {
        (None, None) => false,
        (Some(planned), Some(current)) => ResyncCvSnapshot::of(current) != planned,
        _ => true,
    }
}

/// What a resync has to do for one UFS file.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ResyncAction {
    /// The Curvine metadata already describes this exact UFS object.
    SkipUnchanged,
    /// The inode has no UFS snapshot yet: a local write that the journal has
    /// not exported. Leave it to the exporter.
    SkipUnflushed,
    /// A writer still owns the inode; its own write-back will land.
    SkipWriting,
    /// The path exists in Curvine only as a directory (or the other way
    /// around); reconciling it needs a human.
    Conflict,
    /// The inode is shared by another name. Re-pointing it would drop every
    /// alias's blocks and snapshot, so it needs a human.
    Multilink,
    /// Drop the Curvine copy and re-point the inode at the UFS object.
    Rewrite { ufs_mtime: i64, ufs_len: i64 },
    /// The path is not in Curvine yet; create UFS-only metadata.
    Create { ufs_mtime: i64, ufs_len: i64 },
}

/// Decides what to do with one UFS file given its Curvine status, if any.
///
/// `ufs` must describe a file (the caller queues directories separately).
pub fn plan_resync(cv: Option<&FileStatus>, ufs: &FileStatus) -> ResyncAction {
    let Some(cv) = cv else {
        return ResyncAction::Create {
            ufs_mtime: ufs.mtime,
            ufs_len: ufs.len,
        };
    };

    if cv.is_dir || ufs.is_dir {
        return ResyncAction::Conflict;
    }
    if cv.nlink > 1 {
        return ResyncAction::Multilink;
    }
    if !cv.is_complete {
        return ResyncAction::SkipWriting;
    }
    // `ufs_mtime == 0` means the inode is detached from its UFS object (a local
    // write that has not been exported). Re-pointing it would drop that write.
    if cv.storage_policy.ufs_mtime == 0 {
        return ResyncAction::SkipUnflushed;
    }
    // Compare length too: an object can be replaced with the same mtime (a
    // copy that preserves metadata) and the metadata must still follow it.
    if cv.storage_policy.ufs_mtime == ufs.mtime && cv.len == ufs.len {
        return ResyncAction::SkipUnchanged;
    }

    ResyncAction::Rewrite {
        ufs_mtime: ufs.mtime,
        ufs_len: ufs.len,
    }
}

/// The UFS directory a resync requested at `cv_path` has to walk.
///
/// A path above the mount root is still resolved through `MountInfo`, so the
/// caller passes the covering mount; a path below it narrows the walk to that
/// subtree instead of always scanning the whole mount.
pub fn resync_ufs_start<P: CurvinePath>(mount: &MountInfo, cv_path: &P) -> CommonResult<P> {
    let root = P::from_str(&mount.cv_path)?;
    if cv_path.path() == root.path() {
        return P::from_str(&mount.ufs_path);
    }
    if !cv_path
        .path()
        .starts_with(&format!("{}/", mount.cv_path.trim_end_matches('/')))
    {
        return err_box!(
            "resync path {} is not under mount {}",
            cv_path.path(),
            mount.cv_path
        );
    }
    mount.get_ufs_path(cv_path)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fmt;

    /// Thin adapter so the generic helper is exercised without pulling the
    /// concrete `curvine-fs-api` path type into this crate's test graph (its
    /// dev-dependency resolves a second `curvine-model`, which would make the
    /// trait impl ambiguous).
    #[derive(Clone)]
    struct TestPath(curvine_fs_api::Path);

    impl CurvinePath for TestPath {
        fn is_cv(&self) -> bool {
            self.0.is_cv()
        }

        fn path(&self) -> &str {
            self.0.path()
        }

        fn full_path(&self) -> &str {
            self.0.full_path()
        }

        fn from_str(path: impl AsRef<str>) -> curvine_core_error::CommonResult<Self> {
            curvine_fs_api::Path::from_str(path).map(Self)
        }
    }

    impl fmt::Display for TestPath {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            fmt::Display::fmt(&self.0, f)
        }
    }

    fn file(mtime: i64, len: i64) -> FileStatus {
        FileStatus {
            is_complete: true,
            mtime,
            len,
            ..Default::default()
        }
    }

    fn cv_with_ufs(mtime: i64, len: i64) -> FileStatus {
        let mut status = file(mtime, len);
        status.storage_policy.ufs_mtime = mtime;
        status
    }

    #[test]
    fn missing_curvine_inode_creates_metadata() {
        assert_eq!(
            plan_resync(None, &file(10, 5)),
            ResyncAction::Create {
                ufs_mtime: 10,
                ufs_len: 5
            }
        );
    }

    #[test]
    fn same_snapshot_is_skipped() {
        assert_eq!(
            plan_resync(Some(&cv_with_ufs(10, 5)), &file(10, 5)),
            ResyncAction::SkipUnchanged
        );
    }

    #[test]
    fn length_change_with_the_same_mtime_is_rewritten() {
        assert_eq!(
            plan_resync(Some(&cv_with_ufs(10, 5)), &file(10, 6)),
            ResyncAction::Rewrite {
                ufs_mtime: 10,
                ufs_len: 6
            }
        );
    }

    #[test]
    fn unflushed_and_writing_inodes_are_left_to_the_exporter() {
        let mut unflushed = file(10, 5);
        unflushed.storage_policy.ufs_mtime = 0;
        assert_eq!(
            plan_resync(Some(&unflushed), &file(10, 5)),
            ResyncAction::SkipUnflushed
        );

        let mut writing = cv_with_ufs(10, 5);
        writing.is_complete = false;
        assert_eq!(
            plan_resync(Some(&writing), &file(11, 5)),
            ResyncAction::SkipWriting
        );
    }

    #[test]
    fn a_hard_linked_inode_is_not_rewritten() {
        let mut linked = cv_with_ufs(10, 5);
        linked.nlink = 2;
        assert_eq!(
            plan_resync(Some(&linked), &file(10, 6)),
            ResyncAction::Multilink
        );
    }

    #[test]
    fn subpath_maps_to_the_matching_ufs_directory() {
        let mount = MountInfo {
            cv_path: "/mnt".to_string(),
            ufs_path: "s3://bucket/prefix".to_string(),
            ..Default::default()
        };
        let path = TestPath::from_str("/mnt/a/b").unwrap();
        let start = resync_ufs_start(&mount, &path).unwrap();
        assert_eq!(start.full_path(), "s3://bucket/prefix/a/b");

        let root = TestPath::from_str("/mnt").unwrap();
        let start = resync_ufs_start(&mount, &root).unwrap();
        assert_eq!(start.full_path(), "s3://bucket/prefix");
    }

    #[test]
    fn a_path_outside_the_mount_is_rejected() {
        let mount = MountInfo {
            cv_path: "/mnt".to_string(),
            ufs_path: "s3://bucket/prefix".to_string(),
            ..Default::default()
        };
        let path = TestPath::from_str("/other/a").unwrap();
        assert!(resync_ufs_start(&mount, &path).is_err());
        // A string prefix that is not a path prefix must not pass either.
        let path = TestPath::from_str("/mnt-other/a").unwrap();
        assert!(resync_ufs_start(&mount, &path).is_err());
    }

    #[test]
    fn a_plan_is_stale_once_the_curvine_entry_moves() {
        let planned = cv_with_ufs(10, 5);
        let snapshot = Some(ResyncCvSnapshot::of(&planned));
        assert!(!resync_plan_is_stale(snapshot, Some(&planned)));
        assert!(!resync_plan_is_stale(None, None));

        // A client rewrote and exported the file after the listing.
        assert!(resync_plan_is_stale(snapshot, Some(&cv_with_ufs(11, 7))));
        // Planned as absent, created since.
        assert!(resync_plan_is_stale(None, Some(&planned)));
        // Planned as present, deleted since: never recreate it.
        assert!(resync_plan_is_stale(snapshot, None));
    }

    #[test]
    fn directory_where_ufs_has_a_file_is_a_conflict() {
        let mut dir = cv_with_ufs(10, 0);
        dir.is_dir = true;
        assert_eq!(
            plan_resync(Some(&dir), &file(10, 0)),
            ResyncAction::Conflict
        );
    }
}
