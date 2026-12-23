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

//! Mount-space management exposed by the master web API.
//!
//! `GET /api/mounts` is served by `router_handler` (the full table with secret
//! properties masked). `/api/fs/list` is the unified
//! view of the Curvine mount space: a caller passes a Curvine path, not a UFS
//! URL, and sees both cached Curvine entries and the UFS children that a mount
//! below it would serve. UFS is an implementation detail of the mount; the
//! tree is rooted at Curvine paths.

use std::collections::{BTreeMap, HashMap};

use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::Json;
use futures::{StreamExt, TryStreamExt};
use serde_json::{json, Value};

use curvine_error::FsError;
use curvine_fs_api::{FileSystem, Path as UfsPath};
use curvine_model::{
    covering_mount_for_cv, AccessMode, FileStatus, ListOptions, MountInfo, MountOptions, WriteType,
};
use curvine_unified_fs::UfsFileSystem;

use crate::master::fs::MasterFilesystem;
use crate::master::mount::{normalize_cv_path, MountManager};

/// One listing page. A tree UI does not need a million keys in one response.
const FS_LIST_MAX_ENTRIES: usize = 5000;

fn ensure_serving(fs: &MasterFilesystem) -> Option<Response> {
    match fs.master_monitor.check_serving() {
        Ok(()) => None,
        Err(err) => Some(json_error(StatusCode::SERVICE_UNAVAILABLE, err.to_string())),
    }
}

/// The body of `POST /api/mounts`: a UFS source, its Curvine mount point, and
/// the cache knobs a staging mount sets.
#[derive(Debug, serde::Deserialize)]
pub struct MountBody {
    /// The Curvine path the mount appears at (`/staging/<name>` from the board).
    pub cv_path: String,
    /// The UFS directory behind it, with its scheme. A bind view sends it
    /// empty, or omits it.
    #[serde(default)]
    pub ufs_path: String,
    /// `cache_mode` (default) or `fs_mode`.
    pub write_type: Option<String>,
    /// `read_write` (default) or `read_only`.
    pub access_mode: Option<String>,
    /// Mirror sequential cache-mode writes to Curvine (default true only for
    /// cache_mode + read_write; false otherwise).
    pub write_cache: Option<bool>,
    /// Submit a cache job on a miss (default true).
    pub auto_cache: Option<bool>,
    /// Cache lifetime in milliseconds; 0 means no expiry (service default).
    pub ttl_ms: Option<i64>,
    /// When set, create a bind view on this existing Curvine mount root or a
    /// directory below it instead of mounting a new UFS. `ufs_path` must be
    /// empty.
    #[serde(default)]
    pub bind_source: Option<String>,
}

/// `POST /api/mounts` — mount a UFS directory at a Curvine path.
///
/// The same operation as `cv mount`, with the option names spelled the way the
/// mount table reports them. The UFS reachability probe `cv mount` performs is
/// skipped: an identity that only exists cluster-side (a `role` S3 mount) would
/// otherwise fail here, and the first data access reports it instead. A mount
/// under an existing mount inherits that mount's `properties` and `provider`
/// (the S3 endpoint/region/credential), so a subdirectory needs no credential
/// of its own.
pub async fn mount_add(mount_manager: &MountManager, body: MountBody) -> Response {
    if let Err(err) = mount_manager.check_serving() {
        return json_error(StatusCode::SERVICE_UNAVAILABLE, err.to_string());
    }
    let cv_path = match normalize_cv_path(&body.cv_path) {
        Ok(path) => path,
        Err(message) => return json_error(StatusCode::BAD_REQUEST, message),
    };
    if cv_path == "/" {
        return json_error(StatusCode::BAD_REQUEST, "refusing to mount at /");
    }

    if let Some(source_path) = body.bind_source.as_deref() {
        if !body.ufs_path.trim().is_empty() {
            return json_error(
                StatusCode::BAD_REQUEST,
                "bind_source cannot be combined with ufs_path",
            );
        }
        let source_path = match normalize_cv_path(source_path) {
            Ok(path) => path,
            Err(message) => return json_error(StatusCode::BAD_REQUEST, message),
        };
        let table = match mount_manager.get_mount_table() {
            Ok(table) => table,
            Err(err) => return json_error(StatusCode::INTERNAL_SERVER_ERROR, err.to_string()),
        };
        let (source, source_sub_path) = match bind_source_mount(&table, &source_path) {
            Ok(found) => found,
            Err(message) => return json_error(StatusCode::BAD_REQUEST, message),
        };
        let source_id = source.mount_id;
        // Only fields the caller actually sent override the source; the builder
        // defaults would otherwise pin ttl/access-mode to their defaults.
        let mut options = MountOptions::builder().update(true).update_only_explicit();
        if let Some(write_type) = body.write_type.as_deref() {
            let write_type = match write_type {
                "cache_mode" => WriteType::CacheMode,
                "fs_mode" => WriteType::FsMode,
                other => {
                    return json_error(
                        StatusCode::BAD_REQUEST,
                        format!("invalid write_type '{other}': expected cache_mode or fs_mode"),
                    )
                }
            };
            options = options.write_type(write_type);
        }
        if let Some(access_mode) = body.access_mode.as_deref() {
            let access_mode = match access_mode {
                "read_write" => AccessMode::ReadWrite,
                "read_only" => AccessMode::ReadOnly,
                other => {
                    return json_error(
                        StatusCode::BAD_REQUEST,
                        format!("invalid access_mode '{other}': expected read_write or read_only"),
                    )
                }
            };
            options = options.access_mode(access_mode);
        }
        if let Some(write_cache) = body.write_cache {
            options = options.write_cache(write_cache);
        }
        if let Some(auto_cache) = body.auto_cache {
            options = options.auto_cache(auto_cache);
        }
        if let Some(ttl_ms) = body.ttl_ms {
            options = options.ttl_ms(ttl_ms);
        }
        return match mount_manager.bind_mount(
            &cv_path,
            source_id,
            source_sub_path,
            &options.build(),
        ) {
            Ok(()) => Json(json!({
                "cv_path": cv_path,
                "bind_of": source_id,
                "bind_sub_path": source_sub_path,
                "source_cv_path": source_path,
            }))
            .into_response(),
            Err(err) => json_error(StatusCode::BAD_REQUEST, err.to_string()),
        };
    }

    if body.ufs_path.trim().is_empty() {
        return json_error(
            StatusCode::BAD_REQUEST,
            "ufs_path is required unless bind_source is set",
        );
    }
    let ufs_path = match UfsPath::from_str(body.ufs_path.trim()) {
        Ok(path) if !path.is_cv() => path.encode_uri(),
        Ok(_) => {
            return json_error(
                StatusCode::BAD_REQUEST,
                "ufs_path must be a UFS path, not a Curvine path",
            )
        }
        Err(err) => return json_error(StatusCode::BAD_REQUEST, format!("invalid ufs_path: {err}")),
    };
    let write_type = match body.write_type.as_deref().unwrap_or("cache_mode") {
        "cache_mode" => WriteType::CacheMode,
        "fs_mode" => WriteType::FsMode,
        other => {
            return json_error(
                StatusCode::BAD_REQUEST,
                format!("invalid write_type '{other}': expected cache_mode or fs_mode"),
            )
        }
    };
    let access_mode = match body.access_mode.as_deref().unwrap_or("read_write") {
        "read_write" => AccessMode::ReadWrite,
        "read_only" => AccessMode::ReadOnly,
        other => {
            return json_error(
                StatusCode::BAD_REQUEST,
                format!("invalid access_mode '{other}': expected read_write or read_only"),
            )
        }
    };
    // `write_cache` is only valid for cache_mode + read_write; defaulting it
    // to true unconditionally would make the documented fs_mode form fail
    // validation.
    let write_cache = body
        .write_cache
        .unwrap_or(write_type == WriteType::CacheMode && access_mode == AccessMode::ReadWrite);
    let mut options = MountOptions::builder()
        .write_type(write_type)
        .access_mode(access_mode)
        .write_cache(write_cache)
        .auto_cache(body.auto_cache.unwrap_or(true));

    // A mount of a subdirectory needs the connection settings its parent mount
    // already carries (an S3 endpoint/region/credential lives in `properties`,
    // and the master refuses an S3 mount without an endpoint). Names never
    // leave the master here: this runs server-side.
    let table = match mount_manager.get_mount_table() {
        Ok(table) => table,
        Err(err) => return json_error(StatusCode::INTERNAL_SERVER_ERROR, err.to_string()),
    };
    if let Some(parent) = covering_mount(&table, &ufs_path) {
        options = options.set_properties(parent.properties.clone());
        if let Some(provider) = parent.provider {
            options = options.provider(provider);
        }
    }
    if let Some(ttl_ms) = body.ttl_ms {
        options = options.ttl_ms(ttl_ms);
    }
    match mount_manager.mount(None, &cv_path, &ufs_path, &options.build()) {
        Ok(()) => Json(json!({"cv_path": cv_path, "ufs_path": ufs_path})).into_response(),
        Err(err) => json_error(StatusCode::BAD_REQUEST, err.to_string()),
    }
}

/// The non-view mount a `bind_source` names, and the path below its root.
/// The most specific mount wins, so `/data/s3/ds/team/run` binds `team` on
/// `/data/s3/ds/team` rather than a shorter mount that merely shares a prefix.
/// A path covered by a view is refused: a view may not chain onto another.
fn bind_source_mount<'a, 'p>(
    table: &'a [MountInfo],
    source_path: &'p str,
) -> Result<(&'a MountInfo, &'p str), String> {
    let Some((mount, sub_path)) = covering_mount_for_cv(table, source_path) else {
        return Err(format!("bind source {} is not a mount", source_path));
    };
    if mount.bind_of.is_some() {
        return Err(if sub_path.is_empty() {
            format!("bind source {} is itself a view", source_path)
        } else {
            format!(
                "bind source {} is inside bind view {}",
                source_path, mount.cv_path
            )
        });
    }
    Ok((mount, sub_path))
}

/// The most specific existing mount whose UFS root contains `ufs_path`: what a
/// subdirectory mount inherits its connection settings from.
fn covering_mount<'a>(table: &'a [MountInfo], ufs_path: &str) -> Option<&'a MountInfo> {
    let want = ufs_path.trim_end_matches('/');
    table
        .iter()
        .filter(|mount| {
            let root = mount.ufs_path.trim_end_matches('/');
            mount.bind_of.is_none()
                && !root.is_empty()
                && (want == root || want.starts_with(&format!("{root}/")))
        })
        .max_by_key(|mount| mount.ufs_path.trim_end_matches('/').len())
}

/// `DELETE /api/mounts/:mount_id` — unmount by id, the way the table reports it.
pub async fn mount_remove(mount_manager: &MountManager, mount_id: u32) -> Response {
    if let Err(err) = mount_manager.check_serving() {
        return json_error(StatusCode::SERVICE_UNAVAILABLE, err.to_string());
    }
    match mount_manager.unmount_by_id(mount_id) {
        Ok(()) => Json(json!({"mount_id": mount_id})).into_response(),
        Err(err) => json_error(StatusCode::BAD_REQUEST, err.to_string()),
    }
}

/// The body of `POST /api/fs/free`: which Curvine path to release, and whether
/// its whole subtree goes with it.
#[derive(Debug, serde::Deserialize)]
pub struct FreeBody {
    pub path: String,
    #[serde(default)]
    pub recursive: bool,
}

/// `POST /api/fs/free` — release the cached copies under one Curvine path.
///
/// The data is not deleted: a freed file stays readable from its UFS, it just
/// stops occupying cache capacity (the same operation as `cv fs free`). The
/// path is a Curvine path, like `/api/fs/list`'s. A directory requires
/// `recursive=true`; a non-recursive directory free would be a no-op.
pub async fn fs_free(fs: &MasterFilesystem, body: FreeBody) -> Response {
    if let Some(response) = ensure_serving(fs) {
        return response;
    }
    let path = match normalize_cv_path(&body.path) {
        Ok(path) => path,
        Err(message) => return json_error(StatusCode::BAD_REQUEST, message),
    };
    if path == "/" {
        return json_error(StatusCode::BAD_REQUEST, "refusing to free /");
    }
    let status = match fs.file_status(&path) {
        Ok(status) => status,
        Err(FsError::FileNotFound(_)) => {
            return json_error(
                StatusCode::NOT_FOUND,
                format!("no such Curvine path: {path}"),
            )
        }
        Err(err) => return json_error(StatusCode::INTERNAL_SERVER_ERROR, err.to_string()),
    };
    if status.is_dir && !body.recursive {
        return json_error(
            StatusCode::BAD_REQUEST,
            format!("directory requires recursive=true: {path}"),
        );
    }
    match fs.free(&path, body.recursive) {
        Ok(res) => Json(json!({
            "path": path,
            "recursive": body.recursive,
            "freed_inodes": res.inodes,
            "freed_bytes": res.bytes,
        }))
        .into_response(),
        Err(FsError::FileNotFound(_)) => json_error(
            StatusCode::NOT_FOUND,
            format!("no such Curvine path: {path}"),
        ),
        Err(err @ FsError::InvalidArgument(_)) => {
            json_error(StatusCode::BAD_REQUEST, err.to_string())
        }
        Err(err) => json_error(StatusCode::INTERNAL_SERVER_ERROR, err.to_string()),
    }
}

/// `GET /api/fs/list?path=<Curvine path>` — one directory level of the unified
/// Curvine mount space.
///
/// The response is always rooted at `path` (a Curvine path). Entries merge:
/// * entries that exist in the Curvine namespace (`source: "curvine"`);
/// * direct children of mounted UFS directories (`source: "ufs"`);
/// * mount roots that exist only in the mount table (`source: "mount"`).
///
/// A Curvine entry wins over a synthesized mount entry for the same path.
pub async fn fs_list(
    fs: &MasterFilesystem,
    mount_manager: &MountManager,
    params: &HashMap<String, String>,
) -> Response {
    let raw = params.get("path").map(String::as_str).unwrap_or("/");
    let path = match normalize_cv_path(raw) {
        Ok(path) => path,
        Err(message) => return json_error(StatusCode::BAD_REQUEST, message),
    };

    let table = match mount_manager.get_mount_table() {
        Ok(table) => table,
        Err(err) => return json_error(StatusCode::INTERNAL_SERVER_ERROR, err.to_string()),
    };

    let mut entries = BTreeMap::<String, FsEntry>::new();
    let mut errors = serde_json::Map::new();
    let mut source_truncated = false;
    let list_limit = FS_LIST_MAX_ENTRIES + 1;

    // A regular file is not listable. A mount root may not have been
    // materialized in the metadata tree yet, so FileNotFound is not an API
    // error.
    let exists = match fs.file_status(&path) {
        Ok(status) => {
            if !status.is_dir {
                return json_error(StatusCode::BAD_REQUEST, format!("not a directory: {path}"));
            }
            true
        }
        Err(FsError::FileNotFound(_)) => false,
        Err(err) => {
            errors.insert("curvine".to_string(), Value::String(err.to_string()));
            false
        }
    };

    // Existing Curvine entries. List the literal path: `[` and `*` are legal
    // Curvine file-name characters, not glob syntax.
    match fs.list_options(&path, ListOptions::with_limit(list_limit)) {
        Ok(result) => {
            source_truncated |= result.has_more;
            for status in result.statuses {
                insert_entry(&mut entries, entry_from_status(&path, &status, "curvine"));
            }
        }
        Err(FsError::FileNotFound(_)) => {}
        Err(err) => {
            errors.insert("curvine".to_string(), Value::String(err.to_string()));
        }
    }

    // Directories implied by mounts below `path`, even before anything has
    // been cached there. This is what makes `/`, `/data`, `/data/s3` a tree.
    for mount in &table {
        if let Some(child) = mount_child(mount_cv_path(mount), &path) {
            insert_entry(
                &mut entries,
                FsEntry {
                    path: child,
                    is_dir: true,
                    len: 0,
                    mtime: 0,
                    source: "mount",
                    // This is an ancestor shared by one or more mounts, not a
                    // directory owned by the mount below it. `assign_mount_ids`
                    // fills the id only when a mount actually covers it.
                    mount_id: None,
                    cached: false,
                },
            );
        }
    }

    // The UFS directory behind the most specific mount covering `path`: list
    // it and map every child back to its Curvine path.
    let covering = mount_covering(&table, &path).cloned();
    if let Some(mount) = &covering {
        match ufs_children(mount, &path).await {
            Ok((statuses, truncated)) => {
                source_truncated |= truncated;
                for status in statuses {
                    insert_entry(&mut entries, entry_from_status(&path, &status, "ufs"));
                }
            }
            Err(message) => {
                errors.insert("ufs".to_string(), Value::String(message));
            }
        }
    }

    // Entries inside a mount carry that mount's id, including children that
    // came from the UFS listing rather than from a Curvine inode.
    assign_mount_ids(&table, &mut entries);

    let has_mount_below = table
        .iter()
        .any(|mount| mount_child(mount_cv_path(mount), &path).is_some());
    if path != "/" && !exists && covering.is_none() && !has_mount_below {
        return json_error(
            StatusCode::NOT_FOUND,
            format!("no such Curvine path: {path}"),
        );
    }

    let total = entries.len();
    let truncated = source_truncated || total > FS_LIST_MAX_ENTRIES;
    let mut entries: Vec<&FsEntry> = entries.values().collect();
    entries.sort_by(|a, b| {
        b.is_dir
            .cmp(&a.is_dir)
            .then_with(|| a.name().to_lowercase().cmp(&b.name().to_lowercase()))
    });
    let entries: Vec<Value> = entries
        .into_iter()
        .take(FS_LIST_MAX_ENTRIES)
        .map(FsEntry::json)
        .collect();

    Json(json!({
        "path": path,
        "parent": cv_parent(&path),
        "mount": covering.as_ref().map(mount_json),
        "total": total,
        "truncated": truncated,
        "entries": entries,
        "errors": errors,
    }))
    .into_response()
}

#[derive(Clone, Debug)]
struct FsEntry {
    path: String,
    is_dir: bool,
    len: i64,
    mtime: i64,
    source: &'static str,
    mount_id: Option<u32>,
    cached: bool,
}

impl FsEntry {
    fn name(&self) -> &str {
        self.path.rsplit('/').next().unwrap_or_default()
    }

    fn json(&self) -> Value {
        json!({
            "name": self.name(),
            "path": self.path,
            "is_dir": self.is_dir,
            "len": self.len,
            "mtime": self.mtime,
            "source": self.source,
            "mount_id": self.mount_id,
            "cached": self.cached,
        })
    }
}

fn entry_from_status(parent: &str, status: &FileStatus, source: &'static str) -> FsEntry {
    FsEntry {
        path: cv_join(parent, &status.name),
        is_dir: status.is_dir,
        // Curvine stores a child count in a directory's `len`; the API reports
        // bytes only for files so a directory is always `0`.
        len: if status.is_dir { 0 } else { status.len },
        mtime: status.mtime,
        source,
        mount_id: None,
        cached: source == "curvine",
    }
}

/// Keep the strongest view of one path: a real Curvine inode beats a UFS
/// listing, and both beat a directory synthesized from the mount table.
fn insert_entry(entries: &mut BTreeMap<String, FsEntry>, entry: FsEntry) {
    match entries.get(&entry.path) {
        None => {
            entries.insert(entry.path.clone(), entry);
        }
        Some(existing) => {
            if rank(existing.source) < rank(entry.source) {
                let mount_id = existing.mount_id.or(entry.mount_id);
                let mut entry = entry;
                entry.mount_id = mount_id;
                entries.insert(entry.path.clone(), entry);
            }
        }
    }
}

fn rank(source: &str) -> u8 {
    match source {
        "curvine" => 2,
        "ufs" => 1,
        _ => 0,
    }
}

fn mount_json(mount: &MountInfo) -> Value {
    json!({
        "mount_id": mount.mount_id,
        "cv_path": mount.cv_path,
        "ufs_path": mount.ufs_path,
        "write_type": mount.write_type,
        "access_mode": mount.access_mode,
        "provider": mount.provider,
        "auto_cache": mount.auto_cache,
        "read_verify_ufs": mount.read_verify_ufs,
        "ttl_ms": mount.ttl_ms,
        "bind_of": mount.bind_of,
        "bind_sub_path": mount.bind_sub_path,
    })
}

fn json_error(status: StatusCode, message: impl Into<String>) -> Response {
    (status, Json(json!({"message": message.into()}))).into_response()
}

fn cv_join(parent: &str, name: &str) -> String {
    if parent == "/" {
        format!("/{name}")
    } else {
        format!("{parent}/{name}")
    }
}

fn cv_parent(path: &str) -> Option<String> {
    if path == "/" {
        return None;
    }
    path.rfind('/').map(|idx| {
        if idx == 0 {
            "/".to_string()
        } else {
            path[..idx].to_string()
        }
    })
}

fn path_covers(root: &str, path: &str) -> bool {
    let root = root.trim_end_matches('/');
    root == "/"
        || path == root
        || path
            .strip_prefix(root)
            .is_some_and(|rest| rest.starts_with('/'))
}

fn mount_covering<'a>(table: &'a [MountInfo], path: &str) -> Option<&'a MountInfo> {
    table
        .iter()
        .filter(|mount| path_covers(mount_cv_path(mount), path))
        .max_by_key(|mount| mount_cv_path(mount).len())
}

fn assign_mount_ids(table: &[MountInfo], entries: &mut BTreeMap<String, FsEntry>) {
    for entry in entries.values_mut() {
        if entry.mount_id.is_none() {
            entry.mount_id = mount_covering(table, &entry.path).map(|mount| mount.mount_id);
        }
    }
}

/// A mount's Curvine root, with the single `/` represented as `/` rather than
/// the empty string produced by trimming its trailing separator.
fn mount_cv_path(mount: &MountInfo) -> &str {
    let trimmed = mount.cv_path.trim_end_matches('/');
    if trimmed.is_empty() {
        "/"
    } else {
        trimmed
    }
}

/// The immediate child of `path` that contains a mount, if the mount is below
/// (not at) `path`.
fn mount_child(mount_cv: &str, path: &str) -> Option<String> {
    if mount_cv == path || !path_covers(path, mount_cv) {
        return None;
    }
    let rest = mount_cv.strip_prefix(path)?;
    let rest = rest.trim_start_matches('/');
    let first = rest.split('/').next()?;
    if first.is_empty() {
        None
    } else {
        Some(cv_join(path, first))
    }
}

async fn ufs_children(mount: &MountInfo, cv_path: &str) -> Result<(Vec<FileStatus>, bool), String> {
    let root = UfsPath::new(mount.ufs_path.clone())
        .map_err(|err| format!("invalid mount path {}: {err}", mount.ufs_path))?;
    let ufs = UfsFileSystem::new(&root, mount.properties.clone(), mount.provider)
        .map_err(|err| format!("UFS unavailable for {}: {err}", mount.ufs_path))?;
    let relative = cv_path
        .strip_prefix(mount_cv_path(mount))
        .unwrap_or_default()
        .trim_matches('/');
    let ufs_path = if relative.is_empty() {
        mount.ufs_path.clone()
    } else {
        format!("{}/{}", mount.ufs_path.trim_end_matches('/'), relative)
    };
    let ufs_path = UfsPath::new(ufs_path)
        .map_err(|err| format!("invalid UFS path under {}: {err}", mount.ufs_path))?;
    let limit = FS_LIST_MAX_ENTRIES + 1;
    let statuses = match ufs.list_stream(&ufs_path, ListOptions::default()).await {
        Ok(stream) => stream
            .take(limit)
            .try_collect::<Vec<_>>()
            .await
            .map_err(|err| format!("listing {} failed: {err}", mount.ufs_path))?,
        // OSS-HDFS has no list_stream; it pays the full scan, but the API
        // result stays correct.
        Err(_) => ufs
            .list_status(&ufs_path)
            .await
            .map_err(|err| format!("listing {} failed: {err}", mount.ufs_path))?,
    };
    let truncated = statuses.len() > FS_LIST_MAX_ENTRIES;
    let mut statuses = statuses;
    statuses.truncate(limit);
    Ok((statuses, truncated))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_bind_view_body_may_omit_ufs_path() {
        let body: MountBody =
            serde_json::from_str(r#"{"cv_path":"/staging/x","bind_source":"/data/s3/ds"}"#)
                .expect("a bind view names no UFS path");
        assert_eq!("", body.ufs_path);
        assert_eq!(Some("/data/s3/ds".to_string()), body.bind_source);
    }

    #[test]
    fn covering_mount_prefers_the_longest_ufs_prefix() {
        let table = vec![
            mount("/data/s3/ds", "s3://bucket/"),
            mount("/data/s3/ds/team", "s3://bucket/team/"),
        ];
        let picked = covering_mount(&table, "s3://bucket/team/run/").unwrap();
        assert_eq!("/data/s3/ds/team", picked.cv_path);
        assert!(covering_mount(&table, "s3://other/run/").is_none());
        assert!(covering_mount(&table, "s3://bucketish/run/").is_none());
    }

    #[test]
    fn bind_source_resolves_the_longest_mount_and_its_sub_path() {
        let table = vec![
            mount("/data/s3/ds", "s3://bucket/"),
            mount("/data/s3/ds/team", "s3://bucket/team/"),
        ];

        let (source, sub) = bind_source_mount(&table, "/data/s3/ds/team/run").unwrap();
        assert_eq!(source.cv_path, "/data/s3/ds/team");
        assert_eq!(sub, "run");

        let (source, sub) = bind_source_mount(&table, "/data/s3/ds").unwrap();
        assert_eq!(source.cv_path, "/data/s3/ds");
        assert!(sub.is_empty());

        // A component prefix must not match: `/data/s3/dsx` is not below
        // `/data/s3/ds`.
        let err = bind_source_mount(&table, "/data/s3/dsx").unwrap_err();
        assert!(err.contains("is not a mount"), "{err}");
    }

    #[test]
    fn bind_source_refuses_a_view_as_its_parent() {
        let mut view = mount("/view", "s3://bucket/root");
        view.bind_of = Some(1);
        let table = vec![mount("/data", "s3://bucket/root"), view];

        let err = bind_source_mount(&table, "/view/sub").unwrap_err();
        assert!(err.contains("is inside bind view /view"), "{err}");
        let err = bind_source_mount(&table, "/view").unwrap_err();
        assert!(err.contains("is itself a view"), "{err}");
    }

    #[test]
    fn bind_body_parses_a_subdirectory_source() {
        let body: MountBody = serde_json::from_str(
            r#"{"cv_path":"/view","ufs_path":"","bind_source":"/data/s3/ds/2025/"}"#,
        )
        .unwrap();
        assert_eq!(body.bind_source.as_deref(), Some("/data/s3/ds/2025/"));
        assert_eq!(
            normalize_cv_path(&body.bind_source.unwrap()).unwrap(),
            "/data/s3/ds/2025"
        );
    }

    fn mount(cv_path: &str, ufs_path: &str) -> MountInfo {
        MountInfo {
            cv_path: cv_path.to_string(),
            ufs_path: ufs_path.to_string(),
            ..Default::default()
        }
    }

    #[test]
    fn mounts_hide_credentials() {
        let mut info = mount("/data/s3/datasets", "s3://datasets");
        info.properties
            .insert("s3.secret_key".to_string(), "secret".to_string());

        let value = mount_json(&info);

        assert!(value.get("properties").is_none());
        assert_eq!(value["cv_path"], "/data/s3/datasets");
        assert_eq!(value["ufs_path"], "s3://datasets");
    }

    #[test]
    fn directory_length_is_zero() {
        let dir = FileStatus {
            name: "dir".into(),
            is_dir: true,
            len: 42,
            ..Default::default()
        };
        assert_eq!(entry_from_status("/data", &dir, "curvine").len, 0);

        let file = FileStatus {
            name: "file".into(),
            is_dir: false,
            len: 7,
            ..Default::default()
        };
        assert_eq!(entry_from_status("/data", &file, "curvine").len, 7);
    }

    #[test]
    fn mounts_form_a_unified_tree() {
        let table = vec![
            mount("/data/s3/meshy-datasets", "s3://meshy-datasets"),
            mount("/data/s3/meshy-datasets-v2", "s3://meshy-datasets-v2"),
            mount("/data/oss/meshy-learning", "oss://meshy-learning"),
        ];

        assert_eq!(
            mount_child("/data/s3/meshy-datasets", "/"),
            Some("/data".to_string())
        );
        assert_eq!(
            mount_child("/data/oss/meshy-learning", "/data"),
            Some("/data/oss".to_string())
        );
        assert_eq!(
            mount_child("/data/s3/meshy-datasets-v2", "/data/s3"),
            Some("/data/s3/meshy-datasets-v2".to_string())
        );
        assert_eq!(
            mount_child("/data/s3/meshy-datasets", "/data/s3/meshy-datasets"),
            None
        );
        assert_eq!(
            mount_covering(&table, "/data/s3/meshy-datasets/x")
                .unwrap()
                .cv_path,
            "/data/s3/meshy-datasets"
        );
        assert!(mount_covering(&table, "/data/s3/meshy-datasetsX").is_none());

        let root = vec![mount("/", "s3://bucket")];
        assert_eq!(mount_covering(&root, "/data").unwrap().cv_path, "/");
        assert_eq!(mount_child("/", "/data"), None);
    }

    #[test]
    fn entries_inherit_owning_mount_id() {
        let mut info = mount("/data/s3/datasets", "s3://datasets");
        info.mount_id = 7;
        let table = vec![info];
        let mut entries = BTreeMap::new();
        insert_entry(
            &mut entries,
            FsEntry {
                path: "/data/s3/datasets/file".into(),
                is_dir: false,
                len: 1,
                mtime: 0,
                source: "ufs",
                mount_id: None,
                cached: false,
            },
        );
        insert_entry(
            &mut entries,
            FsEntry {
                path: "/data/s3".into(),
                is_dir: true,
                len: 0,
                mtime: 0,
                source: "curvine",
                mount_id: None,
                cached: true,
            },
        );

        assign_mount_ids(&table, &mut entries);

        assert_eq!(entries["/data/s3/datasets/file"].mount_id, Some(7));
        assert_eq!(entries["/data/s3"].mount_id, None);
    }

    #[test]
    fn real_entries_beat_synthesized_mounts() {
        let mut entries = BTreeMap::new();
        insert_entry(
            &mut entries,
            FsEntry {
                path: "/data".into(),
                is_dir: true,
                len: 0,
                mtime: 0,
                source: "mount",
                mount_id: Some(1),
                cached: false,
            },
        );
        insert_entry(
            &mut entries,
            FsEntry {
                path: "/data".into(),
                is_dir: true,
                len: 7,
                mtime: 9,
                source: "curvine",
                mount_id: None,
                cached: true,
            },
        );

        let entry = entries.get("/data").unwrap();
        assert_eq!(entry.source, "curvine");
        assert_eq!(entry.mount_id, Some(1));
        assert_eq!(entry.len, 7);
    }
}
