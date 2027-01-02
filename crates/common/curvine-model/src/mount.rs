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

use crate::state::{CreateFileOpts, CreateFileOptsBuilder, StoragePolicy, StorageType, TtlAction};
use crate::{ClientConfDefaults, CurvinePath};
use curvine_codec::{CodecError, CodecResult, Decode, Encode, Reader, Writer};
use curvine_core_error::{err_box, CommonError, CommonResult};
use curvine_runtime::common::DurationUnit;
use num_enum::{FromPrimitive, IntoPrimitive};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;

#[repr(i32)]
#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    Hash,
    FromPrimitive,
    IntoPrimitive,
    Default,
    Deserialize,
    Serialize,
)]
pub enum Provider {
    #[default]
    Auto,
    OssHdfs,
    Opendal,
    Cosn,
}

impl TryFrom<&str> for Provider {
    type Error = CommonError;

    fn try_from(value: &str) -> Result<Self, Self::Error> {
        let typ = match value.to_lowercase().as_str() {
            "auto" => Provider::Auto,
            "oss-hdfs" => Provider::OssHdfs,
            "opendal" => Provider::Opendal,
            "cosn" => Provider::Cosn,
            _ => return err_box!("invalid provider: {}", value),
        };

        Ok(typ)
    }
}

impl Encode for Provider {
    #[inline(always)]
    fn encode(&self, writer: &mut Writer) -> CodecResult<()> {
        writer.put_i8(*self as i8)
    }
}

impl Decode for Provider {
    #[inline(always)]
    fn decode(reader: &mut Reader<'_>) -> CodecResult<Self> {
        let raw = reader.get_i8()?;
        let value = Self::from(raw as i32);
        if value as i8 != raw {
            return Err(CodecError::invalid_tag("Provider", raw as i64));
        }
        Ok(value)
    }
}

#[repr(i32)]
#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    Hash,
    FromPrimitive,
    IntoPrimitive,
    Default,
    Deserialize,
    Serialize,
)]
pub enum AccessMode {
    #[default]
    ReadOnly = 0,
    ReadWrite = 1,
}

impl AccessMode {
    pub fn is_read_only(&self) -> bool {
        matches!(self, AccessMode::ReadOnly)
    }

    pub fn is_read_write(&self) -> bool {
        matches!(self, AccessMode::ReadWrite)
    }
}

impl TryFrom<&str> for AccessMode {
    type Error = CommonError;

    fn try_from(value: &str) -> Result<Self, Self::Error> {
        let mode = match value.to_lowercase().as_str() {
            "read_only" => AccessMode::ReadOnly,
            "read_write" => AccessMode::ReadWrite,
            _ => return err_box!("invalid access mode: {}", value),
        };

        Ok(mode)
    }
}

impl Encode for AccessMode {
    #[inline(always)]
    fn encode(&self, writer: &mut Writer) -> CodecResult<()> {
        writer.put_i8(*self as i8)
    }
}

impl Decode for AccessMode {
    #[inline(always)]
    fn decode(reader: &mut Reader<'_>) -> CodecResult<Self> {
        let raw = reader.get_i8()?;
        let value = Self::from(raw as i32);
        if value as i8 != raw {
            return Err(CodecError::invalid_tag("AccessMode", raw as i64));
        }
        Ok(value)
    }
}

/// Mount information structure
#[derive(Debug, Clone, Deserialize, Serialize, Eq, PartialEq, Default)]
pub struct MountInfo {
    pub cv_path: String,
    pub ufs_path: String,
    pub mount_id: u32,
    pub properties: HashMap<String, String>,
    pub ttl_ms: i64,
    pub ttl_action: TtlAction,
    pub read_verify_ufs: bool,
    pub storage_type: Option<StorageType>,
    pub block_size: Option<i64>,
    pub replicas: Option<i32>,
    pub write_type: WriteType,
    pub provider: Option<Provider>,
    pub auto_cache: bool,
    pub access_mode: AccessMode,
    pub write_cache: bool,
    /// `mount_id` of the source mount this view shares, `None` for a normal
    /// mount. A view owns no inode subtree: path resolution rewrites the view
    /// prefix to the source `cv_path` before touching the inode tree.
    /// Not part of serde wire layouts: `TransferJobInfo` is bincode-encoded,
    /// and an optional positional field would shift the payload read by older
    /// workers. The persisted codec and proto carry `bind_of` independently.
    #[serde(skip)]
    pub bind_of: Option<u32>,
    /// Path of the viewed directory relative to the source mount root, with no
    /// leading or trailing slash. `None` for a normal mount and for a view of
    /// the source root. The view's `ufs_path` is already the resolved UFS
    /// subdirectory (`source.ufs_path + bind_sub_path`), so path conversion
    /// still maps a view path onto the source inode tree with one prefix
    /// replacement. Like `bind_of`, this stays out of the serde/bincode layout
    /// and travels in the persisted codec and proto.
    #[serde(skip)]
    pub bind_sub_path: Option<String>,
}

/// Extension tag for the optional `bind_of` tail on a persisted `MountInfo`.
///
/// `MountInfo` is persisted as a standalone `curvine-codec` record. Appending
/// the field only when it is present keeps every non-bind record byte-identical
/// to the pre-bind layout, so a mixed-version master can still read ordinary
/// mount tables. A bind record is rejected loudly by an older binary (trailing
/// bytes), which is the intended fail-closed behavior.
const MOUNT_BIND_EXT: u8 = 0xB1;

/// Extension tag for the optional sub-path tail that follows `MOUNT_BIND_EXT`.
/// A root view keeps the pre-sub-path bytes unchanged; only a view of a
/// directory below the source mount carries this extension.
const MOUNT_BIND_SUB_EXT: u8 = 0xB2;

impl Encode for MountInfo {
    #[inline(always)]
    fn encode(&self, writer: &mut Writer) -> CodecResult<()> {
        self.cv_path.encode(writer)?;
        self.ufs_path.encode(writer)?;
        writer.put_u32(self.mount_id)?;
        self.properties.encode(writer)?;
        writer.put_i64(self.ttl_ms)?;
        self.ttl_action.encode(writer)?;
        writer.put_bool(self.read_verify_ufs)?;
        self.storage_type.encode(writer)?;
        self.block_size.encode(writer)?;
        self.replicas.encode(writer)?;
        self.write_type.encode(writer)?;
        self.provider.encode(writer)?;
        writer.put_bool(self.auto_cache)?;
        self.access_mode.encode(writer)?;
        self.write_cache.encode(writer)?;
        if let Some(bind_of) = self.bind_of {
            writer.put_u8(MOUNT_BIND_EXT)?;
            writer.put_u32(bind_of)?;
            // A root view encodes exactly the pre-sub-path bytes. An empty
            // string is treated as the root so a caller that normalizes late
            // cannot produce a needlessly extended record.
            if let Some(sub_path) = self.bind_sub_path.as_deref().filter(|sub| !sub.is_empty()) {
                writer.put_u8(MOUNT_BIND_SUB_EXT)?;
                sub_path.encode(writer)?;
            }
        }
        Ok(())
    }
}

impl Decode for MountInfo {
    #[inline(always)]
    fn decode(reader: &mut Reader<'_>) -> CodecResult<Self> {
        // Field order mirrors `encode`; append new fields at the end.
        let cv_path = String::decode(reader)?;
        let ufs_path = String::decode(reader)?;
        let mount_id = reader.get_u32()?;
        let properties = HashMap::decode(reader)?;
        let ttl_ms = reader.get_i64()?;
        let ttl_action = TtlAction::decode(reader)?;
        let read_verify_ufs = reader.get_bool()?;
        let storage_type = Option::<StorageType>::decode(reader)?;
        let block_size = Option::<i64>::decode(reader)?;
        let replicas = Option::<i32>::decode(reader)?;
        let write_type = WriteType::decode(reader)?;
        let provider = Option::<Provider>::decode(reader)?;
        let auto_cache = reader.get_bool()?;
        let access_mode = AccessMode::decode(reader)?;
        let write_cache = reader.get_bool()?;

        let (bind_of, bind_sub_path) = if reader.is_empty() {
            (None, None)
        } else {
            let tag = reader.get_u8()?;
            if tag != MOUNT_BIND_EXT {
                return Err(CodecError::invalid_tag("MountInfo.extension", tag as i64));
            }
            let bind_of = reader.get_u32()?;
            let bind_sub_path = if reader.is_empty() {
                None
            } else {
                let tag = reader.get_u8()?;
                if tag != MOUNT_BIND_SUB_EXT {
                    return Err(CodecError::invalid_tag(
                        "MountInfo.bind_sub_path",
                        tag as i64,
                    ));
                }
                Some(String::decode(reader)?)
            };
            (Some(bind_of), bind_sub_path)
        };

        Ok(Self {
            cv_path,
            ufs_path,
            mount_id,
            properties,
            ttl_ms,
            ttl_action,
            read_verify_ufs,
            storage_type,
            block_size,
            replicas,
            write_type,
            provider,
            auto_cache,
            access_mode,
            write_cache,
            bind_of,
            bind_sub_path,
        })
    }
}

/// Strip a component-safe CV prefix. Returns the remainder without a leading
/// slash, or `None` when `path` is not under `prefix`. `/data/s3/dsx` is not
/// under `/data/s3/ds`.
pub fn cv_sub_path<'a>(prefix: &str, path: &'a str) -> Option<&'a str> {
    let prefix = prefix.trim_end_matches('/');
    if prefix.is_empty() {
        return path.strip_prefix('/');
    }
    if path == prefix {
        return Some("");
    }
    path.strip_prefix(prefix)?.strip_prefix('/')
}

/// Join a mount root and a relative sub path without producing `//` when the
/// root already ends with a separator (`s3://bucket/` + `ds`).
pub fn join_mount_sub_path(root: &str, sub: &str) -> String {
    if sub.is_empty() {
        return root.to_string();
    }
    if root.ends_with('/') {
        format!("{root}{sub}")
    } else {
        format!("{root}/{sub}")
    }
}

/// Normalize a mount-relative sub path: no leading or trailing slash, doubled
/// separators collapsed, and no `.`/`..`. An empty input (or `/`) is the mount
/// root.
pub fn normalize_mount_sub_path(raw: &str) -> CommonResult<String> {
    let mut parts = Vec::new();
    for part in raw.trim_matches('/').split('/') {
        match part {
            "" => {}
            "." | ".." => return err_box!("invalid mount sub path '{}'", raw),
            part => parts.push(part),
        }
    }
    Ok(parts.join("/"))
}

/// Normalize a Curvine mount path: absolute, no `.`/`..`, no doubled or
/// trailing separators. Shared by the master HTTP/CLI entry points so a
/// `bind_source` names the same path everywhere.
pub fn normalize_mount_cv_path(raw: &str) -> Result<String, String> {
    if !raw.starts_with('/') && !raw.is_empty() {
        return Err(format!("Curvine path must be absolute: {raw}"));
    }
    let mut parts = Vec::new();
    for part in raw.split('/') {
        match part {
            "" => {}
            "." | ".." => return Err(format!("path must not contain '{part}'")),
            part => parts.push(part),
        }
    }
    if parts.is_empty() {
        Ok("/".to_string())
    } else {
        Ok(format!("/{}", parts.join("/")))
    }
}

/// The most specific mount whose `cv_path` contains `path`, together with the
/// relative path below that mount. Component-boundary aware: `/data/s3/dsx`
/// does not match `/data/s3/ds`.
pub fn covering_mount_for_cv<'a, 'p>(
    mounts: &'a [MountInfo],
    path: &'p str,
) -> Option<(&'a MountInfo, &'p str)> {
    mounts
        .iter()
        .filter_map(|mount| cv_sub_path(&mount.cv_path, path).map(|sub_path| (mount, sub_path)))
        .max_by_key(|(mount, _)| mount.cv_path.trim_end_matches('/').len())
}

impl MountInfo {
    /// Stable across map iteration order. Used to discard a hint observed under
    /// an obsolete mount configuration, including changes which reuse its ID.
    pub fn load_hint_fingerprint(&self) -> Result<String, serde_json::Error> {
        let mut canonical = serde_json::to_value(self)?;
        canonical.sort_all_objects();
        Ok(curvine_runtime::common::Utils::md5(serde_json::to_string(
            &canonical,
        )?))
    }

    /// Whether a cache miss should automatically submit a cache job.
    ///
    /// Controlled only by the `auto_cache` mount option. `ttl_ms` is the
    /// lifetime of cached data and does not affect admission: `ttl_ms == 0`
    /// means cached data never expires.
    pub fn auto_cache(&self) -> bool {
        self.auto_cache
    }

    pub fn get_ufs_path<P: CurvinePath>(&self, path: &P) -> CommonResult<P> {
        if !path.is_cv() {
            return err_box!("path {} is not cv path", path);
        }

        let sub_path = path.path().replacen(&self.cv_path, "", 1);
        P::from_str(format!("{}/{}", self.ufs_path, sub_path))
    }

    pub fn get_cv_path<P: CurvinePath>(&self, path: &P) -> CommonResult<P> {
        if path.is_cv() {
            return err_box!("path {} is not ufs path", path);
        }

        let sub_path = path.full_path().replacen(&self.ufs_path, "", 1);
        P::from_str(format!("{}/{}", self.cv_path, sub_path))
    }

    pub fn toggle_path<P: CurvinePath>(&self, path: &P) -> CommonResult<P> {
        if path.is_cv() {
            self.get_ufs_path(path)
        } else {
            self.get_cv_path(path)
        }
    }

    pub fn get_create_opts(&self, conf: &impl ClientConfDefaults) -> CreateFileOpts {
        let opts = CreateFileOptsBuilder::with_conf(conf).build();
        self.merge_create_opts(opts)
    }

    pub fn get_sync_opts(
        &self,
        conf: &impl ClientConfDefaults,
        ufs_mtime: i64,
        ufs_len: i64,
    ) -> CreateFileOpts {
        let opts = CreateFileOptsBuilder::with_conf(conf)
            .ufs_mtime_len(ufs_mtime, ufs_len)
            .build();
        self.merge_create_opts(opts)
    }

    pub fn merge_create_opts(&self, opts: CreateFileOpts) -> CreateFileOpts {
        CreateFileOpts {
            create_parent: true,
            replicas: self.replicas.unwrap_or(opts.replicas as i32) as u16,
            block_size: self.block_size.unwrap_or(opts.block_size),
            file_type: opts.file_type,
            x_attr: opts.x_attr,
            storage_policy: StoragePolicy {
                ttl_ms: self.ttl_ms,
                ttl_action: self.ttl_action,
                storage_type: self
                    .storage_type
                    .unwrap_or(opts.storage_policy.storage_type),
                ufs_mtime: opts.storage_policy.ufs_mtime,
                ..Default::default()
            },
            mode: opts.mode,
            client_name: opts.client_name,
            owner: opts.owner,
            group: opts.group,
            sync_ufs_meta: opts.sync_ufs_meta,
            ufs_len: opts.ufs_len,
            expected_ufs_mtime: opts.expected_ufs_mtime,
            expected_len: opts.expected_len,
        }
    }

    pub fn is_cache_mode(&self) -> bool {
        self.write_type == WriteType::CacheMode
    }

    pub fn is_fs_mode(&self) -> bool {
        self.write_type == WriteType::FsMode
    }

    pub fn is_read_only_cache_mode(&self) -> bool {
        self.is_cache_mode() && self.access_mode.is_read_only()
    }

    pub fn write_cache_enabled(&self) -> bool {
        self.write_cache && self.is_cache_mode() && self.access_mode.is_read_write()
    }

    pub fn merge_with(self, mnt_opt: MountOptions) -> MountInfo {
        let mut properties = self.properties;

        for (k, v) in mnt_opt.add_properties {
            properties.insert(k, v);
        }

        for k in &mnt_opt.remove_properties {
            properties.remove(k);
        }

        MountInfo {
            cv_path: self.cv_path,
            ufs_path: self.ufs_path,
            mount_id: self.mount_id,
            properties,
            ttl_ms: mnt_opt.ttl_ms.unwrap_or(self.ttl_ms),
            ttl_action: mnt_opt.ttl_action.unwrap_or(self.ttl_action),
            read_verify_ufs: mnt_opt.read_verify_ufs.unwrap_or(self.read_verify_ufs),
            storage_type: mnt_opt.storage_type.or(self.storage_type),
            block_size: mnt_opt.block_size.or(self.block_size),
            replicas: mnt_opt.replicas.or(self.replicas),
            write_type: if mnt_opt.write_type_explicit {
                mnt_opt.write_type
            } else {
                self.write_type
            },
            provider: mnt_opt.provider.or(self.provider),
            auto_cache: mnt_opt.auto_cache.unwrap_or(self.auto_cache),
            access_mode: mnt_opt.access_mode.unwrap_or(self.access_mode),
            write_cache: mnt_opt.write_cache.unwrap_or(self.write_cache),
            bind_of: self.bind_of,
            bind_sub_path: self.bind_sub_path,
        }
    }

    /// Build a view record from a source mount and the view's overrides.
    ///
    /// `opts` must be built with `MountOptions::builder().update_only_explicit()`
    /// (plus only the flags the caller actually passed); the builder otherwise
    /// eagerly fills TTL/access-mode defaults that would override the source.
    pub fn to_bind_info(
        source: &MountInfo,
        mount_id: u32,
        cv_path: &str,
        sub_path: &str,
        opts: &MountOptions,
    ) -> CommonResult<MountInfo> {
        // `sub_path` is relative to the source mount root. The view stores the
        // already-resolved UFS subdirectory so `get_ufs_path` keeps its single
        // prefix replacement, while `bind_sub_path` keeps the Curvine-side
        // relative path for canonicalization and record validation.
        let sub_path = normalize_mount_sub_path(sub_path)?;
        // The view shares the source's inode/cache, so it must share the UFS
        // connection too: property/provider overrides are rejected by the
        // manager and ignored here, keeping cache hits and UFS reads on the
        // same objects.
        let properties = source.properties.clone();

        let write_type = if opts.write_type_explicit {
            opts.write_type
        } else {
            source.write_type
        };
        let access_mode = opts.access_mode.unwrap_or(source.access_mode);
        // A read-only view never writes, so it cannot keep a write-cache
        // mirror; normalizing the inherited cache_mode/read_write setting away
        // also keeps the mount valid.
        let write_cache = if access_mode.is_read_only() {
            false
        } else {
            opts.write_cache.unwrap_or(source.write_cache)
        };
        // A view must keep the source's write type (the manager rejects a
        // mismatch), and its TTL action must never turn an fs_mode export into
        // a delete: freezing the source action for fs_mode keeps the TTL
        // executor from deleting the UFS object.
        let ttl_action = if matches!(source.write_type, WriteType::FsMode) {
            source.ttl_action
        } else {
            match opts.ttl_action {
                Some(ttl_action) => ttl_action,
                None if opts.write_type_explicit => {
                    if matches!(write_type, WriteType::FsMode) {
                        TtlAction::Free
                    } else {
                        TtlAction::Delete
                    }
                }
                None => source.ttl_action,
            }
        };

        Ok(MountInfo {
            cv_path: cv_path.to_string(),
            ufs_path: join_mount_sub_path(&source.ufs_path, &sub_path),
            mount_id,
            properties,
            ttl_ms: opts.ttl_ms.unwrap_or(source.ttl_ms),
            ttl_action,
            read_verify_ufs: opts.read_verify_ufs.unwrap_or(source.read_verify_ufs),
            storage_type: opts.storage_type.or(source.storage_type),
            block_size: opts.block_size.or(source.block_size),
            replicas: opts.replicas.or(source.replicas),
            write_type,
            provider: source.provider,
            auto_cache: opts.auto_cache.unwrap_or(source.auto_cache),
            access_mode,
            write_cache,
            bind_of: Some(source.mount_id),
            bind_sub_path: (!sub_path.is_empty()).then_some(sub_path),
        })
    }
}

/// Whether a mount property key names a secret that read APIs and the CLI must
/// never echo back. Shared by the master Web API masking and `cv mount` display
/// so the browser and the terminal see the same redacted view; keeping one
/// definition means a credential key added for one surface is masked on both.
pub fn is_sensitive_config_key(key: &str) -> bool {
    let key = key.to_ascii_lowercase();

    // Structural fields that live under the credential namespace but carry no secret.
    // Showing them is useful (an operator can confirm which role a mount uses) and
    // safe; anything not listed here still falls through to the patterns below and
    // is masked.
    const NON_SECRET: &[&str] = &[
        "s3.credentials.type",
        "s3.credentials.role_arn",
        "s3.credentials.role_session_name",
        "s3.credentials.external_id",
        "s3.credentials.disable_config_load",
        "s3.credentials.disable_ec2_metadata",
        "cosn.credentials.type",
    ];
    if NON_SECRET.contains(&key.as_str()) {
        return false;
    }

    // Static data endpoint headers and query parameters are whatever authenticates the read
    // (`authorization`, `cookie`, a `token` or `Signature` parameter). Their names are free-form,
    // so no pattern can tell a credential from a label: the two namespaces are masked wholesale.
    if key.starts_with("ufs.data_endpoint.header.") || key.starts_with("ufs.data_endpoint.query.") {
        return true;
    }

    key.contains("credential")
        || key.contains("secret")
        || key.contains("token")
        || key.contains("password")
        || key.contains("access_key")
        || key.ends_with(".access")
        || key.ends_with(".ak")
        || key.ends_with(".sk")
        // Credential values consumed by the OpenDAL adapter that do not match the
        // generic patterns above.
        || key.contains("api_key")
        || key.ends_with(".service_account")
        || key.ends_with(".account_key")
        // A data endpoint signer key (`ufs.data_endpoint.cloudfront.private_key`).
        || key.ends_with(".private_key")
}

#[derive(Debug, Clone)]
pub struct MountOptions {
    pub update: bool,
    pub add_properties: HashMap<String, String>,
    pub ttl_ms: Option<i64>,
    pub ttl_action: Option<TtlAction>,
    pub read_verify_ufs: Option<bool>,
    pub storage_type: Option<StorageType>,
    pub block_size: Option<i64>,
    pub replicas: Option<i32>,
    pub remove_properties: Vec<String>,
    pub write_type: WriteType,
    /// True when the caller explicitly supplied `write_type`. `merge_with` and
    /// `to_bind_info` use it to distinguish "inherit the source" from an
    /// explicit `CacheMode`, which is also the builder default.
    pub write_type_explicit: bool,
    pub provider: Option<Provider>,
    pub auto_cache: Option<bool>,
    pub access_mode: Option<AccessMode>,
    pub write_cache: Option<bool>,
}

impl MountOptions {
    /// Create a new MountOptionsBuilder
    pub fn builder() -> MountOptionsBuilder {
        MountOptionsBuilder::new()
    }

    pub fn to_info(self, mount_id: u32, cv_path: &str, ufs_path: &str) -> MountInfo {
        let ttl_action = match self.write_type {
            WriteType::CacheMode => TtlAction::Delete,
            WriteType::FsMode => TtlAction::Free,
        };

        MountInfo {
            cv_path: cv_path.to_string(),
            ufs_path: ufs_path.to_string(),
            mount_id,
            properties: self.add_properties,
            ttl_ms: self.ttl_ms.unwrap_or(0),
            ttl_action,
            read_verify_ufs: self.read_verify_ufs.unwrap_or(false),
            storage_type: self.storage_type,
            block_size: self.block_size,
            replicas: self.replicas,
            write_type: self.write_type,
            provider: self.provider,
            auto_cache: self.auto_cache.unwrap_or(true),
            access_mode: self.access_mode.unwrap_or_default(),
            write_cache: self.write_cache.unwrap_or(false),
            bind_of: None,
            bind_sub_path: None,
        }
    }
}

#[derive(Default)]
pub struct MountOptionsBuilder {
    update: bool,
    add_properties: HashMap<String, String>,
    ttl_ms: Option<i64>,
    ttl_action: Option<TtlAction>,
    read_verify_ufs: Option<bool>,
    storage_type: Option<StorageType>,
    block_size: Option<i64>,
    replicas: Option<i32>,
    remove_properties: Vec<String>,
    write_type: WriteType,
    write_type_explicit: bool,
    provider: Option<Provider>,
    auto_cache: Option<bool>,
    access_mode: Option<AccessMode>,
    write_cache: Option<bool>,
}

impl MountOptionsBuilder {
    /// Cache lifetime a new mount gets when the caller does not provide one.
    ///
    /// This is the single Rust definition of the 7d default; the CLI relies on
    /// it for new mounts, and `--update` clears it through
    /// [`Self::update_only_explicit`] so the stored lifetime is preserved.
    pub const DEFAULT_TTL_MS: i64 = 7 * DurationUnit::DAY as i64;

    pub fn new() -> Self {
        Self {
            write_type: WriteType::CacheMode,
            ttl_ms: Some(Self::DEFAULT_TTL_MS),
            ttl_action: Some(TtlAction::Delete),
            auto_cache: Some(true),
            access_mode: Some(AccessMode::ReadOnly),
            write_cache: Some(false),
            ..Default::default()
        }
    }

    pub fn with_conf(conf: &impl ClientConfDefaults, update: bool) -> Self {
        let builder = Self::new();
        if update {
            return builder;
        }

        builder.ttl_ms(conf.ttl_ms()).ttl_action(conf.ttl_action())
    }

    pub fn update(mut self, update: bool) -> Self {
        self.update = update;
        self
    }

    pub fn add_property(mut self, key: impl Into<String>, value: impl Into<String>) -> Self {
        self.add_properties.insert(key.into(), value.into());
        self
    }

    pub fn set_properties(mut self, props: HashMap<String, String>) -> Self {
        self.add_properties = props;
        self
    }

    pub fn ttl_ms(mut self, ttl_ms: i64) -> Self {
        self.ttl_ms = Some(ttl_ms);
        self
    }

    pub fn ttl_action(mut self, ttl_action: TtlAction) -> Self {
        self.ttl_action = Some(ttl_action);
        self
    }

    pub fn read_verify_ufs(mut self, read_verify_ufs: bool) -> Self {
        self.read_verify_ufs = Some(read_verify_ufs);
        self
    }

    pub fn storage_type(mut self, storage_type: StorageType) -> Self {
        self.storage_type = Some(storage_type);
        self
    }

    pub fn block_size(mut self, block_size: i64) -> Self {
        self.block_size = Some(block_size);
        self
    }

    pub fn replicas(mut self, replicas: i32) -> Self {
        self.replicas = Some(replicas);
        self
    }

    pub fn remove_property(mut self, property: impl Into<String>) -> Self {
        self.remove_properties.push(property.into());
        self
    }

    pub fn write_type(mut self, write_type: WriteType) -> Self {
        self.write_type = write_type;
        self.write_type_explicit = true;
        self
    }

    pub fn provider(mut self, provider: Provider) -> Self {
        self.provider = Some(provider);
        self
    }

    pub fn auto_cache(mut self, auto_cache: bool) -> Self {
        self.auto_cache = Some(auto_cache);
        self
    }

    pub fn access_mode(mut self, access_mode: AccessMode) -> Self {
        self.access_mode = Some(access_mode);
        self
    }

    pub fn write_cache(mut self, write_cache: bool) -> Self {
        self.write_cache = Some(write_cache);
        self
    }

    /// Reset optional fields to `None` so a mount `--update` preserves existing
    /// values (`merge_with` keeps `None` fields) unless they were explicitly
    /// provided.
    pub fn update_only_explicit(mut self) -> Self {
        self.auto_cache = None;
        self.access_mode = None;
        self.write_cache = None;
        self.ttl_ms = None;
        self.ttl_action = None;
        self.read_verify_ufs = None;
        self
    }

    pub fn build(self) -> MountOptions {
        MountOptions {
            update: self.update,
            add_properties: self.add_properties,
            ttl_ms: self.ttl_ms,
            ttl_action: self.ttl_action,
            read_verify_ufs: self.read_verify_ufs,
            storage_type: self.storage_type,
            block_size: self.block_size,
            replicas: self.replicas,
            remove_properties: self.remove_properties,
            write_type: self.write_type,
            write_type_explicit: self.write_type_explicit,
            provider: self.provider,
            auto_cache: self.auto_cache,
            access_mode: self.access_mode,
            write_cache: self.write_cache,
        }
    }
}

/// Write type for mount operations:
/// - CacheMode: Write data directly to the underlying storage (UFS), bypassing cache.
/// - FsMode: Write data to Curvine filesystem (cache) only.
#[repr(i32)]
#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    Hash,
    FromPrimitive,
    IntoPrimitive,
    Default,
    Deserialize,
    Serialize,
)]
pub enum WriteType {
    #[default]
    CacheMode = 0,
    FsMode = 1,
}

impl TryFrom<&str> for WriteType {
    type Error = CommonError;

    fn try_from(value: &str) -> Result<Self, Self::Error> {
        let typ = match value {
            "cache_mode" => WriteType::CacheMode,
            "fs_mode" => WriteType::FsMode,
            _ => return err_box!("invalid write type: {}", value),
        };

        Ok(typ)
    }
}

impl Encode for WriteType {
    #[inline(always)]
    fn encode(&self, writer: &mut Writer) -> CodecResult<()> {
        writer.put_i8(*self as i8)
    }
}

impl Decode for WriteType {
    #[inline(always)]
    fn decode(reader: &mut Reader<'_>) -> CodecResult<Self> {
        let raw = reader.get_i8()?;
        let value = Self::from(raw as i32);
        if value as i8 != raw {
            return Err(CodecError::invalid_tag("WriteType", raw as i64));
        }
        Ok(value)
    }
}

#[cfg(test)]
mod tests {
    use crate::state::{
        covering_mount_for_cv, cv_sub_path, is_sensitive_config_key, normalize_mount_cv_path,
        normalize_mount_sub_path, AccessMode, MountInfo, MountOptions, Provider, StorageType,
        TtlAction, WriteType,
    };
    use crate::CurvinePath;
    use curvine_codec::{Codec, Decode, Encode, Reader, Writer};
    use curvine_fs_api::Path;
    use std::collections::HashMap;
    use std::fmt;

    /// Thin test adapter over the real `Path` parser so mount tests track
    /// production normalization without duplicating path logic here.
    #[derive(Clone)]
    struct TestPath(Path);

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
            Path::from_str(path).map(Self)
        }
    }

    impl fmt::Display for TestPath {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            fmt::Display::fmt(&self.0, f)
        }
    }

    #[test]
    fn test_access_mode_parse() {
        assert_eq!(
            AccessMode::try_from("read_only").unwrap(),
            AccessMode::ReadOnly
        );
        assert_eq!(
            AccessMode::try_from("read_write").unwrap(),
            AccessMode::ReadWrite
        );
        assert!(AccessMode::try_from("invalid").is_err());
    }

    #[test]
    fn test_provider_parse_includes_cosn() {
        use crate::state::Provider;
        assert_eq!(Provider::try_from("cosn").unwrap(), Provider::Cosn);
        assert_eq!(Provider::try_from("oss-hdfs").unwrap(), Provider::OssHdfs);
        assert!(Provider::try_from("nope").is_err());
    }

    #[test]
    fn sensitive_mount_keys_are_masked() {
        for key in [
            "s3.credentials.access",
            "s3.credentials.secret",
            "s3.credentials.token",
            "s3.session_token",
            "s3.security_token",
            "gcs.service_account",
            "azure.account_key",
            "fs.adapter.api_key",
            "ufs.data_endpoint.cloudfront.private_key",
            "ufs.data_endpoint.header.authorization",
            "ufs.data_endpoint.header.Cookie",
            "ufs.data_endpoint.header.x-cache-tag",
            "ufs.data_endpoint.query.Signature",
            "ufs.data_endpoint.query.key",
        ] {
            assert!(is_sensitive_config_key(key), "{key} must be masked");
        }
    }

    #[test]
    fn non_secret_mount_keys_are_not_masked() {
        for key in [
            "s3.credentials.type",
            "s3.credentials.role_arn",
            "s3.credentials.role_session_name",
            "s3.credentials.external_id",
            "s3.credentials.disable_config_load",
            "s3.credentials.disable_ec2_metadata",
            "s3.endpoint_url",
            "cosn.credentials.type",
            // The rest of the data endpoint group describes where reads go, not how they
            // authenticate.
            "ufs.data_endpoint",
            "ufs.data_endpoint.mode",
            "ufs.data_endpoint.sign",
            "ufs.data_endpoint.cloudfront.key_pair_id",
            "ufs.data_endpoint.cloudfront.expire_seconds",
        ] {
            assert!(!is_sensitive_config_key(key), "{key} must not be masked");
        }
    }

    #[test]
    fn unknown_credential_keys_stay_masked() {
        // Fail safe: a key the allowlist does not know about is treated as a secret.
        for key in ["s3.credentials.foo", "s3.credentials.token_v2"] {
            assert!(is_sensitive_config_key(key), "{key} must stay masked");
        }
    }

    #[test]
    fn test_mount_options_default_auto_cache_and_access_mode() {
        let info = MountOptions::builder().build().to_info(1, "/mnt", "s3://b");
        assert!(info.auto_cache);
        assert_eq!(info.access_mode, AccessMode::ReadOnly);
        assert!(!info.write_cache);
    }

    #[test]
    fn test_mount_info_merge_auto_cache_and_access_mode() {
        let info = MountInfo {
            cv_path: "/mnt".to_string(),
            ufs_path: "s3://b".to_string(),
            auto_cache: true,
            access_mode: AccessMode::ReadOnly,
            write_cache: false,
            ..Default::default()
        };

        let unchanged = info.clone().merge_with(MountOptions::builder().build());
        assert!(unchanged.auto_cache);
        assert_eq!(unchanged.access_mode, AccessMode::ReadOnly);
        assert!(!unchanged.write_cache);

        let updated = info.merge_with(
            MountOptions::builder()
                .auto_cache(false)
                .access_mode(AccessMode::ReadWrite)
                .write_cache(true)
                .build(),
        );
        assert!(!updated.auto_cache);
        assert_eq!(updated.access_mode, AccessMode::ReadWrite);
        assert!(updated.write_cache);
    }

    #[test]
    fn test_update_only_explicit_preserves_existing_toggles() {
        let info = MountInfo {
            cv_path: "/mnt".to_string(),
            ufs_path: "s3://b".to_string(),
            auto_cache: false,
            access_mode: AccessMode::ReadWrite,
            write_cache: true,
            ..Default::default()
        };

        // An update that omits the toggles must keep the existing values.
        let merged = info.clone().merge_with(
            MountOptions::builder()
                .update(true)
                .update_only_explicit()
                .build(),
        );
        assert!(!merged.auto_cache);
        assert_eq!(merged.access_mode, AccessMode::ReadWrite);
        assert!(merged.write_cache);

        // Explicitly provided values still apply.
        let merged = info.merge_with(
            MountOptions::builder()
                .update(true)
                .update_only_explicit()
                .write_cache(false)
                .build(),
        );
        assert!(!merged.write_cache);
    }

    #[test]
    fn test_update_only_explicit_preserves_existing_ttl() {
        let info = MountInfo {
            cv_path: "/mnt".to_string(),
            ufs_path: "s3://b".to_string(),
            ttl_ms: 0,
            ttl_action: TtlAction::Delete,
            ..Default::default()
        };

        // An update that omits the TTL must keep the existing lifetime instead
        // of resetting it to the builder default (7d).
        let merged = info.clone().merge_with(
            MountOptions::builder()
                .update(true)
                .update_only_explicit()
                .build(),
        );
        assert_eq!(merged.ttl_ms, 0);
        assert_eq!(merged.ttl_action, TtlAction::Delete);

        // Explicitly provided values still apply.
        let merged = info.merge_with(
            MountOptions::builder()
                .update(true)
                .update_only_explicit()
                .ttl_ms(3_600_000)
                .ttl_action(TtlAction::Free)
                .build(),
        );
        assert_eq!(merged.ttl_ms, 3_600_000);
        assert_eq!(merged.ttl_action, TtlAction::Free);
    }

    #[test]
    fn test_update_only_explicit_preserves_existing_read_verify_ufs() {
        let info = MountInfo {
            cv_path: "/mnt".to_string(),
            ufs_path: "s3://b".to_string(),
            read_verify_ufs: true,
            ..Default::default()
        };

        // An update that omits the flag must keep the stored verification.
        let merged = info.clone().merge_with(
            MountOptions::builder()
                .update(true)
                .update_only_explicit()
                .build(),
        );
        assert!(merged.read_verify_ufs);

        // Explicitly provided values still apply.
        let merged = info.merge_with(
            MountOptions::builder()
                .update(true)
                .update_only_explicit()
                .read_verify_ufs(false)
                .build(),
        );
        assert!(!merged.read_verify_ufs);
    }

    #[test]
    fn test_auto_cache_is_independent_of_ttl() {
        for (auto_cache, ttl_ms) in [(true, 0), (true, 60_000), (false, 0), (false, 60_000)] {
            let info = MountOptions::builder()
                .auto_cache(auto_cache)
                .ttl_ms(ttl_ms)
                .build()
                .to_info(1, "/mnt", "s3://b");
            assert_eq!(info.ttl_ms, ttl_ms);
            assert_eq!(
                info.auto_cache(),
                auto_cache,
                "auto_cache={auto_cache}, ttl_ms={ttl_ms}"
            );

            // Changing only the TTL of an existing mount keeps its auto-cache setting.
            let new_ttl_ms = if ttl_ms == 0 { 60_000 } else { 0 };
            let updated = info.merge_with(
                MountOptions::builder()
                    .update(true)
                    .update_only_explicit()
                    .ttl_ms(new_ttl_ms)
                    .build(),
            );
            assert_eq!(updated.ttl_ms, new_ttl_ms);
            assert_eq!(
                updated.auto_cache(),
                auto_cache,
                "auto_cache={auto_cache}, updated ttl_ms={new_ttl_ms}"
            );
        }
    }

    #[test]
    fn test_is_fs_mode_resync_guard() {
        // resync is only allowed when mount is fs_mode
        let fs_mode_mount = MountInfo {
            cv_path: "/mnt/fs".to_string(),
            ufs_path: "s3://b/k".to_string(),
            write_type: WriteType::FsMode,
            auto_cache: true,
            ..Default::default()
        };
        assert!(fs_mode_mount.is_fs_mode());
        assert!(!fs_mode_mount.is_cache_mode());

        let cache_mode_mount = MountInfo {
            cv_path: "/mnt/cache".to_string(),
            ufs_path: "s3://b/k".to_string(),
            write_type: WriteType::CacheMode,
            auto_cache: true,
            ..Default::default()
        };
        assert!(!cache_mode_mount.is_fs_mode());
        assert!(cache_mode_mount.is_cache_mode());
    }

    #[test]
    fn test_path_cst() {
        let info = MountInfo {
            ufs_path: "s3://spark/test1".to_string(),
            cv_path: "/spark/test1".to_string(),
            ..Default::default()
        };
        let path = TestPath::from_str("s3://spark/test1/1.csv").unwrap();
        assert_eq!(
            info.get_cv_path(&path).unwrap().full_path(),
            "/spark/test1/1.csv"
        );

        let path = TestPath::from_str("s3://spark/test1/test/dt=2025/1.csv").unwrap();
        assert_eq!(
            info.get_cv_path(&path).unwrap().full_path(),
            "/spark/test1/test/dt=2025/1.csv"
        );

        let path = TestPath::from_str("/spark/test1/1.csv").unwrap();
        assert_eq!(
            info.get_ufs_path(&path).unwrap().full_path(),
            "s3://spark/test1/1.csv"
        );

        let path = TestPath::from_str("/spark/test1/test/dt=2025/1.csv").unwrap();
        assert_eq!(
            info.get_ufs_path(&path).unwrap().full_path(),
            "s3://spark/test1/test/dt=2025/1.csv"
        );

        let path = TestPath::from_str("cv://curvine-pro/spark/test1/test/dt=2025/1.csv").unwrap();
        assert_eq!(
            info.get_ufs_path(&path).unwrap().full_path(),
            "s3://spark/test1/test/dt=2025/1.csv"
        );
    }

    #[test]
    fn test_path_arch() {
        let info = MountInfo {
            ufs_path: "s3://spark/a/b".to_string(),
            cv_path: "/my".to_string(),
            ..Default::default()
        };
        let path = TestPath::from_str("s3://spark/a/b/1.csv").unwrap();
        assert_eq!(info.get_cv_path(&path).unwrap().full_path(), "/my/1.csv");

        let path = TestPath::from_str("s3://spark/a/b/c/dt=2025/1.csv").unwrap();
        assert_eq!(
            info.get_cv_path(&path).unwrap().full_path(),
            "/my/c/dt=2025/1.csv"
        );

        let path = TestPath::from_str("/my/1.csv").unwrap();
        assert_eq!(
            info.get_ufs_path(&path).unwrap().full_path(),
            "s3://spark/a/b/1.csv"
        );

        let path = TestPath::from_str("/my/c/dt=2025/1.csv").unwrap();
        assert_eq!(
            info.get_ufs_path(&path).unwrap().full_path(),
            "s3://spark/a/b/c/dt=2025/1.csv"
        );
    }

    #[test]
    fn test_bidirectional_path_conversion() {
        // Mount config: s3://flink/user → /mnt/s3
        let info = MountInfo {
            ufs_path: "s3://flink/user".to_string(),
            cv_path: "/mnt/s3".to_string(),
            ..Default::default()
        };

        // Test 1: UFS → CV (Import) - root level file
        let ufs_path =
            TestPath::from_str("s3://flink/user/batch_add_path_migrate_task.py").unwrap();
        let cv_result = info.get_cv_path(&ufs_path).unwrap();
        assert_eq!(
            cv_result.full_path(),
            "/mnt/s3/batch_add_path_migrate_task.py"
        );

        // Test 2: CV → UFS (Export) - root level file
        let cv_path = TestPath::from_str("/mnt/s3/batch_add_path_migrate_task.py").unwrap();
        let ufs_result = info.get_ufs_path(&cv_path).unwrap();
        assert_eq!(
            ufs_result.full_path(),
            "s3://flink/user/batch_add_path_migrate_task.py"
        );

        // Test 3: UFS → CV (Import) - nested directory
        let ufs_nested = TestPath::from_str("s3://flink/user/dir1/dir2/file.txt").unwrap();
        let cv_nested = info.get_cv_path(&ufs_nested).unwrap();
        assert_eq!(cv_nested.full_path(), "/mnt/s3/dir1/dir2/file.txt");

        // Test 4: CV → UFS (Export) - nested directory
        let cv_nested = TestPath::from_str("/mnt/s3/dir1/dir2/file.txt").unwrap();
        let ufs_nested = info.get_ufs_path(&cv_nested).unwrap();
        assert_eq!(ufs_nested.full_path(), "s3://flink/user/dir1/dir2/file.txt");

        // Test 5: UFS → CV (Import) - special characters in path
        let ufs_special =
            TestPath::from_str("s3://flink/user/test_data/dt=2025-01-30/part-00000.parquet")
                .unwrap();
        let cv_special = info.get_cv_path(&ufs_special).unwrap();
        assert_eq!(
            cv_special.full_path(),
            "/mnt/s3/test_data/dt=2025-01-30/part-00000.parquet"
        );

        // Test 6: CV → UFS (Export) - special characters in path
        let cv_special =
            TestPath::from_str("/mnt/s3/test_data/dt=2025-01-30/part-00000.parquet").unwrap();
        let ufs_special = info.get_ufs_path(&cv_special).unwrap();
        assert_eq!(
            ufs_special.full_path(),
            "s3://flink/user/test_data/dt=2025-01-30/part-00000.parquet"
        );

        // Test 7: Verify is_cv() detection
        assert!(cv_path.is_cv());
        assert!(!ufs_path.is_cv());

        // Test 8: Round-trip conversion (UFS → CV → UFS)
        let original_ufs = TestPath::from_str("s3://flink/user/data/test.csv").unwrap();
        let to_cv = info.get_cv_path(&original_ufs).unwrap();
        let back_to_ufs = info.get_ufs_path(&to_cv).unwrap();
        assert_eq!(original_ufs.full_path(), back_to_ufs.full_path());

        // Test 9: Round-trip conversion (CV → UFS → CV)
        let original_cv = TestPath::from_str("/mnt/s3/data/test.csv").unwrap();
        let to_ufs = info.get_ufs_path(&original_cv).unwrap();
        let back_to_cv = info.get_cv_path(&to_ufs).unwrap();
        assert_eq!(original_cv.full_path(), back_to_cv.full_path());
    }

    fn full_mount_info() -> MountInfo {
        MountInfo {
            cv_path: "/acc-hdfs".to_string(),
            ufs_path: "oss://bucket/prefix".to_string(),
            mount_id: 7,
            properties: HashMap::from([
                ("k".to_string(), "v".to_string()),
                ("empty".to_string(), String::new()),
            ]),
            ttl_ms: 86_400_000,
            ttl_action: TtlAction::Free,
            read_verify_ufs: true,
            storage_type: Some(StorageType::Ssd),
            block_size: Some(134_217_728),
            replicas: Some(3),
            write_type: WriteType::FsMode,
            provider: Some(Provider::Opendal),
            auto_cache: false,
            access_mode: AccessMode::ReadWrite,
            write_cache: true,
            bind_of: None,
            bind_sub_path: None,
        }
    }

    #[test]
    fn mount_info_round_trips_all_fields() {
        let info = full_mount_info();

        let bytes = Codec::encode_unversioned(&info).unwrap();
        let mut reader = Reader::new(&bytes, 1).unwrap();
        assert_eq!(MountInfo::decode(&mut reader).unwrap(), info);

        let mut writer = Writer::new(1).unwrap();
        info.encode(&mut writer).unwrap();
        let bytes = writer.into_inner();
        let mut reader = Reader::new(&bytes, 1).unwrap();
        assert_eq!(MountInfo::decode(&mut reader).unwrap(), info);
    }

    #[test]
    fn mount_info_bind_of_uses_optional_tail() {
        let mut info = full_mount_info();
        let legacy = Codec::encode_unversioned(&info).unwrap();
        let mut reader = Reader::new(&legacy, 1).unwrap();
        assert_eq!(MountInfo::decode(&mut reader).unwrap().bind_of, None);

        info.bind_of = Some(77);
        let bytes = Codec::encode_unversioned(&info).unwrap();
        assert_eq!(bytes.len(), legacy.len() + 5, "tag + u32 extension");
        let mut reader = Reader::new(&bytes, 1).unwrap();
        assert_eq!(MountInfo::decode(&mut reader).unwrap().bind_of, Some(77));

        let truncated = &bytes[..bytes.len() - 1];
        assert!(MountInfo::decode(&mut Reader::new(truncated, 1).unwrap()).is_err());
    }

    #[test]
    fn mount_info_bind_sub_path_uses_second_tail() {
        let mut info = full_mount_info();
        info.bind_of = Some(77);
        let root_bytes = Codec::encode_unversioned(&info).unwrap();
        let root = MountInfo::decode(&mut Reader::new(&root_bytes, 1).unwrap()).unwrap();
        assert_eq!(root.bind_of, Some(77));
        assert_eq!(root.bind_sub_path, None, "old root bind has no sub path");

        info.bind_sub_path = Some("ds/2025".to_string());
        let bytes = Codec::encode_unversioned(&info).unwrap();
        assert!(
            bytes.len() > root_bytes.len(),
            "sub path appends tag + string after the bind id"
        );
        let decoded = MountInfo::decode(&mut Reader::new(&bytes, 1).unwrap()).unwrap();
        assert_eq!(decoded.bind_of, Some(77));
        assert_eq!(decoded.bind_sub_path.as_deref(), Some("ds/2025"));
        assert_eq!(decoded, info);

        // An unknown tag after the bind id is not silently tolerated.
        let mut bad = root_bytes.clone();
        bad.push(0xBF);
        assert!(MountInfo::decode(&mut Reader::new(&bad, 1).unwrap()).is_err());

        // `/` and an empty string are the root and keep the old layout.
        info.bind_sub_path = Some(String::new());
        let empty = Codec::encode_unversioned(&info).unwrap();
        assert_eq!(empty, root_bytes);
    }

    #[test]
    fn bind_info_on_subdirectory_joins_ufs_and_paths() {
        let mut source = full_mount_info();
        source.cv_path = "/data".to_string();
        source.ufs_path = "s3://bucket/root".to_string();
        let opts = MountOptions::builder()
            .update(true)
            .update_only_explicit()
            .access_mode(AccessMode::ReadOnly)
            .build();

        let view = MountInfo::to_bind_info(&source, 9, "/view", "ds/2025/", &opts).unwrap();
        assert_eq!(view.bind_of, Some(source.mount_id));
        assert_eq!(view.bind_sub_path.as_deref(), Some("ds/2025"));
        assert_eq!(view.ufs_path, "s3://bucket/root/ds/2025");

        let cv = TestPath::from_str("/view/a/b.txt").unwrap();
        let ufs = view.get_ufs_path(&cv).unwrap();
        assert_eq!(ufs.full_path(), "s3://bucket/root/ds/2025/a/b.txt");
        assert_eq!(view.get_cv_path(&ufs).unwrap().full_path(), "/view/a/b.txt");

        // A UFS root that already ends in `/` must not double the separator.
        source.ufs_path = "s3://bucket/root/".to_string();
        let view = MountInfo::to_bind_info(&source, 9, "/view", "ds", &opts).unwrap();
        assert_eq!(view.ufs_path, "s3://bucket/root/ds");
    }

    #[test]
    fn mount_sub_path_normalization_and_lookup() {
        assert!(normalize_mount_sub_path("").unwrap().is_empty());
        assert!(normalize_mount_sub_path("/").unwrap().is_empty());
        assert_eq!(normalize_mount_sub_path("/ds//x/").unwrap(), "ds/x");
        assert!(normalize_mount_sub_path("ds/../x").is_err());
        assert!(normalize_mount_sub_path("ds/./x").is_err());

        assert_eq!(cv_sub_path("/data/s3/ds", "/data/s3/ds"), Some(""));
        assert_eq!(cv_sub_path("/data/s3/ds", "/data/s3/ds/x"), Some("x"));
        assert_eq!(cv_sub_path("/data/s3/ds", "/data/s3/dsx"), None);
        assert_eq!(cv_sub_path("/", "/a/b"), Some("a/b"));

        let mounts = vec![
            MountInfo {
                cv_path: "/data/s3/ds".to_string(),
                mount_id: 1,
                ..Default::default()
            },
            MountInfo {
                cv_path: "/data/s3/ds/team".to_string(),
                mount_id: 2,
                ..Default::default()
            },
        ];
        let (mount, sub) = covering_mount_for_cv(&mounts, "/data/s3/ds/team/run").unwrap();
        assert_eq!(mount.mount_id, 2);
        assert_eq!(sub, "run");
        assert!(covering_mount_for_cv(&mounts, "/data/s3/dsx").is_none());

        assert_eq!(normalize_mount_cv_path("/data//s3/").unwrap(), "/data/s3");
        assert!(normalize_mount_cv_path("/data/../s3").is_err());
    }

    #[test]
    fn bind_info_inherits_source_and_applies_overrides() {
        let source = full_mount_info();
        let opts = MountOptions::builder()
            .update(true)
            .update_only_explicit()
            .access_mode(AccessMode::ReadOnly)
            .build();
        let view = MountInfo::to_bind_info(&source, 9, "/view", "", &opts).unwrap();

        assert_eq!(view.bind_of, Some(source.mount_id));
        assert_eq!(view.bind_sub_path, None);
        assert_eq!(view.ufs_path, source.ufs_path);
        assert_eq!(view.write_type, source.write_type);
        assert_eq!(view.ttl_ms, source.ttl_ms);
        assert_eq!(view.access_mode, AccessMode::ReadOnly);
        assert_eq!(view.mount_id, 9);
    }

    #[test]
    fn mount_info_versioned_record_round_trips() {
        // Persisted records go through the versioned `Codec` path: the payload
        // must be framed by the `[header 1B][payload]` record layout.
        let info = full_mount_info();

        let bytes = Codec::encode(1, &info).unwrap();
        assert_eq!(bytes[0], 0x81, "magic 0b10 packed with schema version 1");
        assert_eq!(Codec::parse_version(&bytes).unwrap(), 1);

        let decoded = Codec::decode::<MountInfo>(&bytes).unwrap();
        assert_eq!(decoded, info);
    }

    #[test]
    fn mount_enums_reject_unknown_tags() {
        for raw in [0u8, 1, 2, 3] {
            assert!(Provider::decode(&mut Reader::new(&[raw], 1).unwrap()).is_ok());
        }
        for raw in [4u8, 100, 255] {
            let err = Provider::decode(&mut Reader::new(&[raw], 1).unwrap()).unwrap_err();
            assert!(err.to_string().contains("invalid Provider tag"), "{err}");
        }

        for raw in [0u8, 1] {
            assert!(AccessMode::decode(&mut Reader::new(&[raw], 1).unwrap()).is_ok());
            assert!(WriteType::decode(&mut Reader::new(&[raw], 1).unwrap()).is_ok());
        }
        for raw in [2u8, 100, 255] {
            assert!(AccessMode::decode(&mut Reader::new(&[raw], 1).unwrap()).is_err());
            assert!(WriteType::decode(&mut Reader::new(&[raw], 1).unwrap()).is_err());
        }
    }
}
