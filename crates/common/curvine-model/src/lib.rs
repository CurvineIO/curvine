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

pub use curvine_error::{FsError, FsResult, MAX_FILE_BLOCKS, MAX_FILE_SIZE};

pub const UFS_INODE_ID: i64 = 0;
pub const DEFAULT_FILE_SYSTEM_MODE: u32 = 0o777;

pub trait ClientConfDefaults {
    fn replicas(&self) -> i32;
    fn block_size(&self) -> i64;
    fn storage_type(&self) -> StorageType;
    fn ttl_ms(&self) -> i64;
    fn ttl_action(&self) -> TtlAction;
    fn mode(&self) -> u32;
}

pub trait CurvinePath: Sized + std::fmt::Display {
    fn is_cv(&self) -> bool;
    fn path(&self) -> &str;
    fn full_path(&self) -> &str;
    fn from_str(path: impl AsRef<str>) -> curvine_core_error::CommonResult<Self>;
}

mod storage_info;
pub use self::storage_info::*;

mod worker_address;
pub use self::worker_address::WorkerAddress;

/// Maximum block read hints per Worker heartbeat.
pub const MAX_READ_SAMPLES: usize = 128;

mod heartbeat_status;
pub use self::heartbeat_status::HeartbeatStatus;

mod worker_info;
pub use self::worker_info::{TransferWorkerCapabilities, WorkerInfo};

mod worker_node_tree;
pub use self::worker_node_tree::WorkerNodeTree;

mod file_type;
pub use self::file_type::{
    is_special_file_type, FileType, FS_APPEND_FL, FS_IMMUTABLE_FL, IFLAGS_XATTR, MKNOD_RDEV_XATTR,
};

mod ttl_action;
pub use self::ttl_action::TtlAction;

mod client_address;
pub use self::client_address::ClientAddress;

mod storage_policy;
pub use self::storage_policy::*;

mod block_info;
pub use self::block_info::*;

mod file_status;
pub use self::file_status::{
    parse_cache_quota, FileStatus, INTERNAL_CTIME_XATTR, USER_QUOTA_BYTES_XATTR,
};

mod filesystem_info;
pub use self::filesystem_info::FilesystemInfo;

mod leader_snapshot;
pub use self::leader_snapshot::LeaderSnapshotInfo;

mod worker_command;
pub use self::worker_command::*;

mod last_block_status;
pub use self::last_block_status::LastBlockStatus;

mod worker_status;
pub use self::worker_status::WorkerStatus;

mod mount;
pub use self::mount::*;

mod mount_resync;
pub use self::mount_resync::*;

mod posix_permission;
pub use self::posix_permission::*;

mod opts;
pub use self::opts::*;

mod job;
pub use self::job::*;

mod task_envelope_codec;
pub use self::task_envelope_codec::{
    decode_task_envelope, decode_task_envelope_for_kind, encode_task_envelope,
};

mod transfer;
pub use self::transfer::*;

mod metrics;
pub use self::metrics::*;

mod open_flags;
pub use self::open_flags::*;

mod rename_flags;
pub use self::rename_flags::*;

mod file_alloc;
pub use self::file_alloc::*;

mod file_lock;
pub use self::file_lock::*;

mod content_summary;
pub use self::content_summary::{ContentSummary, ContentSummarySnapshot, ContentSummarySource};

mod result;
pub use self::result::*;

mod trash_entry;
pub use self::trash_entry::*;

mod proto_utils;
pub use self::proto_utils::ProtoUtils;

mod compatibility;
pub use self::compatibility::{
    feature_enabled, CompatibilityMode, CompatibilityPolicy, CompatibilityVerdict,
};

mod display;

pub mod error {
    pub use curvine_error::*;
}

pub mod proto {
    pub use curvine_proto::*;
}

pub mod state {
    pub use super::*;
}

pub mod utils {
    pub use super::ProtoUtils;
}

mod read_cache_reservation;
pub use read_cache_reservation::{
    ReadCacheReservation, ReadCacheReservationEvents, ReadCacheSkipReason, READ_CACHE_ACK_MIN_MS,
    READ_CACHE_BATCH_LIMIT, READ_CACHE_PENDING_LIMIT,
};

/// Wire-compatible marker on typed `InProgress` errors requesting worker registration.
/// Keep this text stable: older workers match the literal prefix.
pub const NOT_REGISTERED_PREFIX: &str = "NotRegistered:";
