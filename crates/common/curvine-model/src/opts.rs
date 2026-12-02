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

use crate::state::*;
use crate::{ClientConfDefaults, DEFAULT_FILE_SYSTEM_MODE};
use curvine_runtime::common::ByteUnit;
use curvine_sys as sys;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::fmt;

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct CreateFileOpts {
    pub create_parent: bool,
    pub replicas: u16,
    pub block_size: i64,
    pub file_type: FileType,
    pub x_attr: HashMap<String, Vec<u8>>,
    pub storage_policy: StoragePolicy,
    pub mode: u32,
    pub client_name: String,
    pub owner: String,
    pub group: String,
    pub sync_ufs_meta: bool,
    pub ufs_len: i64,
    /// Mount resync CAS: refuse the overwrite unless the inode still carries
    /// this UFS mtime. `None` skips the check (normal writes never set it).
    pub expected_ufs_mtime: Option<i64>,
    /// Mount resync CAS on the Curvine length.
    pub expected_len: Option<i64>,
}

impl CreateFileOpts {
    pub fn with_create(create_parent: bool) -> Self {
        Self {
            file_type: FileType::File,
            replicas: 1,
            block_size: ByteUnit::MB as i64 * 64,
            x_attr: Default::default(),
            storage_policy: Default::default(),
            create_parent,
            client_name: "".to_string(),
            mode: DEFAULT_FILE_SYSTEM_MODE,
            owner: "".to_string(),
            group: "".to_string(),
            sync_ufs_meta: false,
            ufs_len: 0,
            expected_ufs_mtime: None,
            expected_len: None,
        }
    }

    pub fn dir_opts(&self) -> MkdirOpts {
        // Auto-created parent directories inherit a Delete-action storage policy
        // so that a TTL stamped on the file (e.g. from a mount via a load job)
        // also applies to the implicitly created directory chain. Without this,
        // expired files are cleaned but their directories stay forever.
        //
        // Only Delete is inherited. A directory with a Free TTL would free the
        // blocks of still-live children recursively on expiry, and freed inodes
        // stay in the namespace, so such directories can never become empty and
        // be cleaned anyway. Other actions keep the default policy.
        let storage_policy = if matches!(self.storage_policy.ttl_action, TtlAction::Delete) {
            self.storage_policy.clone()
        } else {
            StoragePolicy::default()
        };
        MkdirOpts {
            create_parent: self.create_parent,
            x_attr: HashMap::default(),
            storage_policy,
            mode: self.mode,
            owner: self.owner.clone(),
            group: self.group.clone(),
        }
    }
}

#[derive(Debug, Clone)]
pub struct CreateFileOptsBuilder {
    create_parent: bool,
    replicas: i32,
    block_size: i64,
    file_type: FileType,
    x_attr: HashMap<String, Vec<u8>>,
    storage_policy: StoragePolicy,
    mode: u32,
    client_name: Option<String>,
    pub owner: String,
    pub group: String,
    sync_ufs_meta: bool,
    ufs_len: i64,
    expected_ufs_mtime: Option<i64>,
    expected_len: Option<i64>,
}

impl Default for CreateFileOptsBuilder {
    fn default() -> Self {
        Self::new()
    }
}

impl CreateFileOptsBuilder {
    pub fn new() -> Self {
        Self {
            create_parent: false,
            replicas: 1,
            block_size: (64 * ByteUnit::MB) as i64,
            file_type: FileType::File,
            x_attr: HashMap::new(),
            storage_policy: StoragePolicy::default(),
            mode: DEFAULT_FILE_SYSTEM_MODE,
            client_name: None,
            owner: "".to_string(),
            group: "".to_string(),
            sync_ufs_meta: false,
            ufs_len: 0,
            expected_ufs_mtime: None,
            expected_len: None,
        }
    }

    pub fn with_conf(conf: &impl ClientConfDefaults) -> Self {
        Self {
            create_parent: false,
            replicas: conf.replicas(),
            block_size: conf.block_size(),
            file_type: FileType::File,
            x_attr: Default::default(),
            storage_policy: StoragePolicy {
                storage_type: conf.storage_type(),
                ttl_ms: conf.ttl_ms(),
                ttl_action: conf.ttl_action(),
                ..Default::default()
            },
            mode: conf.mode(),
            client_name: None,
            owner: "".to_string(),
            group: "".to_string(),
            sync_ufs_meta: false,
            ufs_len: 0,
            expected_ufs_mtime: None,
            expected_len: None,
        }
    }

    pub fn create_parent(mut self, flag: bool) -> Self {
        self.create_parent = flag;
        self
    }

    pub fn replicas(mut self, replicas: i32) -> Self {
        self.replicas = replicas;
        self
    }

    pub fn block_size(mut self, block_size: i64) -> Self {
        self.block_size = block_size;
        self
    }

    pub fn file_type(mut self, file_type: FileType) -> Self {
        self.file_type = file_type;
        self
    }

    pub fn x_attr(mut self, key: String, value: Vec<u8>) -> Self {
        self.x_attr.insert(key, value);
        self
    }

    pub fn storage_type(mut self, t: StorageType) -> Self {
        self.storage_policy.storage_type = t;
        self
    }

    pub fn ttl_ms(mut self, ms: i64) -> Self {
        self.storage_policy.ttl_ms = ms;
        self
    }

    pub fn ttl_action(mut self, action: TtlAction) -> Self {
        self.storage_policy.ttl_action = action;
        self
    }

    pub fn ufs_mtime_len(mut self, mtime: i64, len: i64) -> Self {
        self.sync_ufs_meta = true;
        self.storage_policy.ufs_mtime = mtime;
        self.ufs_len = len;
        self
    }

    /// Require the inode to still carry this UFS snapshot when the overwrite
    /// runs. Mount resync sets it from the listing it planned against.
    pub fn expect_snapshot(mut self, ufs_mtime: i64, len: i64) -> Self {
        self.expected_ufs_mtime = Some(ufs_mtime);
        self.expected_len = Some(len);
        self
    }

    pub fn mode(mut self, mode: u32) -> Self {
        self.mode = mode;
        self
    }

    pub fn client_name(mut self, name: String) -> Self {
        let _ = self.client_name.insert(name);
        self
    }

    pub fn owner(mut self, owner: String) -> Self {
        self.owner = owner;
        self
    }

    pub fn group(mut self, group: String) -> Self {
        self.group = group;
        self
    }

    pub fn acl(mut self, uid: u32, gid: u32, mode: u32) -> Self {
        // Container users may have no local NSS entry. Preserve their numeric identity.
        self.owner = sys::get_username_by_uid(uid).unwrap_or_else(|| uid.to_string());
        self.group = sys::get_groupname_by_gid(gid).unwrap_or_else(|| gid.to_string());
        self.mode = mode;
        self
    }

    pub fn build(self) -> CreateFileOpts {
        CreateFileOpts {
            create_parent: self.create_parent,
            replicas: self.replicas as u16,
            block_size: self.block_size,
            file_type: self.file_type,
            x_attr: self.x_attr,
            storage_policy: self.storage_policy,
            mode: self.mode,
            client_name: self.client_name.unwrap_or_default(),
            owner: self.owner,
            group: self.group,
            sync_ufs_meta: self.sync_ufs_meta,
            ufs_len: self.ufs_len,
            expected_ufs_mtime: self.expected_ufs_mtime,
            expected_len: self.expected_len,
        }
    }
}

#[derive(Debug, Clone)]
pub struct MkdirOpts {
    pub create_parent: bool,
    pub x_attr: HashMap<String, Vec<u8>>,
    pub storage_policy: StoragePolicy,
    pub mode: u32,
    pub owner: String,
    pub group: String,
}

impl MkdirOpts {
    pub fn with_create(create_parent: bool) -> Self {
        Self {
            create_parent,
            x_attr: HashMap::default(),
            storage_policy: StoragePolicy::default(),
            mode: DEFAULT_FILE_SYSTEM_MODE,
            owner: "".to_string(),
            group: "".to_string(),
        }
    }

    pub fn parent_opts(&self) -> Self {
        Self {
            create_parent: self.create_parent,
            x_attr: HashMap::default(),
            storage_policy: StoragePolicy::default(),
            mode: self.mode,
            owner: self.owner.clone(),
            group: self.group.clone(),
        }
    }
}

pub struct MkdirOptsBuilder {
    create_parent: bool,
    x_attr: HashMap<String, Vec<u8>>,
    storage_policy: StoragePolicy,
    mode: u32,
    pub owner: String,
    pub group: String,
}

impl Default for MkdirOptsBuilder {
    fn default() -> Self {
        Self::new()
    }
}

impl MkdirOptsBuilder {
    pub fn new() -> Self {
        Self {
            create_parent: false,
            x_attr: HashMap::new(),
            storage_policy: StoragePolicy::default(),
            mode: DEFAULT_FILE_SYSTEM_MODE,
            owner: "".to_string(),
            group: "".to_string(),
        }
    }

    pub fn with_conf(conf: &impl ClientConfDefaults) -> Self {
        Self {
            create_parent: false,
            x_attr: HashMap::new(),
            storage_policy: StoragePolicy {
                storage_type: conf.storage_type(),
                ttl_ms: conf.ttl_ms(),
                ttl_action: conf.ttl_action(),
                ..Default::default()
            },
            mode: conf.mode(),
            owner: "".to_string(),
            group: "".to_string(),
        }
    }

    pub fn create_parent(mut self, flag: bool) -> Self {
        self.create_parent = flag;
        self
    }

    pub fn x_attr(mut self, key: String, value: Vec<u8>) -> Self {
        self.x_attr.insert(key, value);
        self
    }

    pub fn storage_type(mut self, t: StorageType) -> Self {
        self.storage_policy.storage_type = t;
        self
    }

    pub fn ttl_ms(mut self, ms: i64) -> Self {
        self.storage_policy.ttl_ms = ms;
        self
    }

    pub fn ttl_action(mut self, action: TtlAction) -> Self {
        self.storage_policy.ttl_action = action;
        self
    }

    pub fn mode(mut self, mode: u32) -> Self {
        self.mode = mode;
        self
    }

    pub fn owner(mut self, owner: String) -> Self {
        self.owner = owner;
        self
    }

    pub fn group(mut self, group: String) -> Self {
        self.group = group;
        self
    }

    pub fn acl(mut self, uid: u32, gid: u32, mode: u32) -> Self {
        self.owner = sys::get_username_by_uid(uid).unwrap_or(uid.to_string());
        self.group = sys::get_groupname_by_gid(gid).unwrap_or(gid.to_string());
        self.mode = mode;
        self
    }

    pub fn build(self) -> MkdirOpts {
        MkdirOpts {
            create_parent: self.create_parent,
            x_attr: self.x_attr,
            storage_policy: self.storage_policy,
            mode: self.mode,
            owner: self.owner,
            group: self.group,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct SetAttrOpts {
    pub recursive: bool,
    pub replicas: Option<i32>,
    pub owner: Option<String>,
    pub group: Option<String>,
    pub mode: Option<u32>,
    #[serde(default)]
    pub atime: Option<i64>, // Access time in milliseconds
    #[serde(default)]
    pub mtime: Option<i64>, // Modification time in milliseconds
    pub ttl_ms: Option<i64>,
    pub ttl_action: Option<TtlAction>,
    pub add_x_attr: HashMap<String, Vec<u8>>,
    pub remove_x_attr: Vec<String>,
    pub ufs_mtime: Option<i64>,
}

impl SetAttrOpts {
    // Recursive setting, only allows setting acl related attributes
    pub fn child_opts(&self) -> Self {
        let mut add_x_attr = HashMap::new();
        if let Some(ctime) = self.add_x_attr.get(INTERNAL_CTIME_XATTR) {
            add_x_attr.insert(INTERNAL_CTIME_XATTR.to_string(), ctime.clone());
        }

        Self {
            recursive: false,
            replicas: self.replicas,
            owner: self.owner.clone(),
            group: self.group.clone(),
            mode: self.mode,
            atime: None,
            mtime: None,
            ttl_ms: None,
            ttl_action: None,
            add_x_attr,
            remove_x_attr: vec![],
            ufs_mtime: None,
        }
    }
}

pub struct SetAttrOptsBuilder {
    recursive: bool,
    replicas: Option<i32>,
    owner: Option<String>,
    group: Option<String>,
    mode: Option<u32>,
    atime: Option<i64>,
    mtime: Option<i64>,
    ttl_ms: Option<i64>,
    ttl_action: Option<TtlAction>,
    add_x_attr: HashMap<String, Vec<u8>>,
    remove_x_attr: Vec<String>,
    ufs_mtime: Option<i64>,
}

impl Default for SetAttrOptsBuilder {
    fn default() -> Self {
        Self::new()
    }
}

impl SetAttrOptsBuilder {
    pub fn new() -> Self {
        Self {
            recursive: false,
            replicas: None,
            owner: None,
            group: None,
            mode: None,
            atime: None,
            mtime: None,
            ttl_ms: None,
            ttl_action: None,
            add_x_attr: HashMap::new(),
            remove_x_attr: vec![],
            ufs_mtime: None,
        }
    }

    pub fn recursive(mut self, recursive: bool) -> Self {
        self.recursive = recursive;
        self
    }

    pub fn replicas(mut self, replicas: i32) -> Self {
        let _ = self.replicas.insert(replicas);
        self
    }

    pub fn owner(mut self, owner: impl Into<String>) -> Self {
        let _ = self.owner.insert(owner.into());
        self
    }

    pub fn group(mut self, group: impl Into<String>) -> Self {
        let _ = self.group.insert(group.into());
        self
    }

    pub fn mode(mut self, mode: u32) -> Self {
        let _ = self.mode.insert(mode);
        self
    }

    pub fn atime(mut self, atime: i64) -> Self {
        let _ = self.atime.insert(atime);
        self
    }

    pub fn mtime(mut self, mtime: i64) -> Self {
        let _ = self.mtime.insert(mtime);
        self
    }

    pub fn ttl_ms(mut self, ms: i64) -> Self {
        let _ = self.ttl_ms.insert(ms);
        self
    }

    pub fn ttl_action(mut self, action: TtlAction) -> Self {
        let _ = self.ttl_action.insert(action);
        self
    }

    pub fn add_x_attr(mut self, key: impl Into<String>, value: Vec<u8>) -> Self {
        self.add_x_attr.insert(key.into(), value);
        self
    }

    pub fn remove_x_attr(mut self, key: impl Into<String>) -> Self {
        self.remove_x_attr.push(key.into());
        self
    }

    pub fn ufs_mtime(mut self, mtime: i64) -> Self {
        let _ = self.ufs_mtime.insert(mtime);
        self
    }

    pub fn build(self) -> SetAttrOpts {
        SetAttrOpts {
            recursive: self.recursive,
            replicas: self.replicas,
            owner: self.owner,
            group: self.group,
            mode: self.mode,
            atime: self.atime,
            mtime: self.mtime,
            ttl_ms: self.ttl_ms,
            ttl_action: self.ttl_action,
            add_x_attr: self.add_x_attr,
            remove_x_attr: self.remove_x_attr,
            ufs_mtime: self.ufs_mtime,
        }
    }
}

#[derive(Debug, Clone, Default)]
pub struct ListOptions {
    pub limit: Option<usize>,
    pub start_after: Option<String>,
}

impl ListOptions {
    pub fn from_status(limit: usize, status: &FileStatus) -> Self {
        Self {
            limit: Some(limit),
            start_after: Some(status.name.to_owned()),
        }
    }

    pub fn with_limit(limit: usize) -> Self {
        Self {
            limit: Some(limit),
            start_after: None,
        }
    }
}

impl fmt::Display for ListOptions {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match (&self.limit, &self.start_after) {
            (Some(l), Some(s)) => write!(f, "{}-{}", l, s),
            (Some(l), None) => write!(f, "{}-none", l),
            (None, Some(s)) => write!(f, "none-{}", s),
            (None, None) => Ok(()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{CreateFileOpts, CreateFileOptsBuilder, MkdirOptsBuilder, TtlAction};
    use curvine_sys as sys;

    fn unmapped_id() -> u32 {
        (1_000_000_000..1_000_000_100)
            .find(|&id| {
                sys::get_username_by_uid(id).is_none() && sys::get_groupname_by_gid(id).is_none()
            })
            .expect("test requires a UID/GID without an NSS entry")
    }

    #[test]
    fn create_acl_missing_uid_gid_preserves_numeric_identity() {
        let id = unmapped_id();
        for mode in [0o600, 0o644] {
            let opts = CreateFileOptsBuilder::new().acl(id, id, mode).build();
            let dir = MkdirOptsBuilder::new().acl(id, id, mode).build();
            assert_eq!(opts.owner, id.to_string());
            assert_eq!(opts.group, id.to_string());
            assert_eq!(
                (opts.owner.as_str(), opts.group.as_str()),
                (dir.owner.as_str(), dir.group.as_str())
            );
            assert_eq!(opts.mode, mode);

            let encoded = serde_json::to_string(&opts).unwrap();
            let decoded: CreateFileOpts = serde_json::from_str(&encoded).unwrap();
            assert_eq!(decoded.owner, opts.owner);
            assert_eq!(decoded.group, opts.group);
            assert_eq!(decoded.mode, mode);
        }
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn create_acl_missing_uid_or_gid_preserves_resolvable_names() {
        let id = unmapped_id();
        let user = sys::get_username_by_uid(0).expect("root user must resolve");
        let group = sys::get_groupname_by_gid(0).expect("root group must resolve");
        for (uid, gid, owner, group) in [
            (id, 0, id.to_string(), group.clone()),
            (0, id, user.clone(), id.to_string()),
            (0, 0, user, group),
        ] {
            let opts = CreateFileOptsBuilder::new().acl(uid, gid, 0o640).build();
            assert_eq!(opts.owner, owner);
            assert_eq!(opts.group, group);
            assert_eq!(opts.mode, 0o640);
        }
    }

    #[test]
    fn dir_opts_inherits_only_delete_storage_policy() {
        // Delete actions are inherited so the TTL executor can clean the
        // auto-created directory chain once the loaded files expire.
        let opts = CreateFileOptsBuilder::new()
            .create_parent(true)
            .ttl_ms(3_600_000)
            .ttl_action(TtlAction::Delete)
            .build();
        let dir = opts.dir_opts();
        assert_eq!(dir.storage_policy.ttl_ms, 3_600_000);
        assert_eq!(dir.storage_policy.ttl_action, TtlAction::Delete);
        assert!(dir.create_parent);

        // Free is not inherited: a Free-TTL directory would recursively free
        // still-live children on expiry, and freed inodes keep the directory
        // non-empty forever, so there is nothing to clean.
        let opts = CreateFileOptsBuilder::new()
            .create_parent(true)
            .ttl_ms(3_600_000)
            .ttl_action(TtlAction::Free)
            .build();
        let dir = opts.dir_opts();
        assert_eq!(dir.storage_policy.ttl_ms, 0);
        assert_eq!(dir.storage_policy.ttl_action, TtlAction::None);

        // No TTL on the file, no inheritance.
        let opts = CreateFileOptsBuilder::new().create_parent(true).build();
        let dir = opts.dir_opts();
        assert_eq!(dir.storage_policy.ttl_ms, 0);
        assert_eq!(dir.storage_policy.ttl_action, TtlAction::None);
    }
}
