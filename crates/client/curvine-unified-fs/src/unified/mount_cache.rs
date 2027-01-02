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

/*!
# Mount Cache System

High-performance caching layer for filesystem mount information with bidirectional path mapping.

## Data Structure Architecture

```text
┌─────────────────────────────────────────────────────────────────┐
│                        MountCache                               │
│                                                                 │
│  ┌─────────────────┐  ┌─────────────────┐  ┌─────────────────┐  │
│  │ update_interval │  │   last_update   │  │     mounts      │  │
│  │     (u64)       │  │(AtomicCounter)  │  │  RwLock<Map>    │  │
│  │ TTL in millis   │  │ lock-free time  │  │ thread-safe     │  │
│  └─────────────────┘  └─────────────────┘  └─────────┬───────┘  │
│                                                       │          │
└───────────────────────────────────────────────────────┼──────────┘
                                                        │
        ┌───────────────────────────────────────────────▼──────────┐
        │                    InnerMap                              │
        │           (Bidirectional Path Index)                    │
        │                                                         │
        │  ┌─────────────────────────┐  ┌─────────────────────────┐│
        │  │        cv_map           │  │       ufs_map           ││
        │  │FastHashMap<String, Arc> │  │FastHashMap<String, Arc> ││
        │  │                         │  │                         ││
        │  │Key: CV Path             │  │Key: UFS Path            ││
        │  │"/data/ml/model.bin"     │  │"s3://bucket/model.bin"  ││
        │  │"/data/ml/"              │  │"s3://bucket/"           ││
        │  │"/data/"                 │  │"hdfs://cluster/data/"   ││
        │  │                         │  │                         ││
        │  │Val: Arc<MountValue> ────┼──┼──▶ Same Instance       ││
        │  └─────────────────────────┘  └─────────────────────────┘│
        └─────────────────────────────────────────────────────────┘
                                    │
                    ┌───────────────▼───────────────┐
                    │          MountValue          │
                    │                              │
                    │  ┌─────────┐ ┌─────────────┐ │
                    │  │  info   │ │     ufs     │ │
                    │  │MountInfo│ │UfsFileSystem│ │
                    │  │metadata │ │ I/O handler │ │
                    │  └─────────┘ └─────────────┘ │
                    │           mount_id           │
                    │          (String)           │
                    └─────────────────────────────┘
```
*/

use crate::{UfsFileSystem, UnifiedFileSystem};
use curvine_core_error::CommonResult;
use curvine_error::FsResult;
use curvine_fs_api::Path;
use curvine_model::{cv_sub_path, join_mount_sub_path, MountInfo};
use curvine_runtime::common::{FastHashMap, LocalTime};
use curvine_runtime::runtime::RpcRuntime;
use curvine_runtime::sync::AtomicCounter;
use log::{debug, warn};
use once_cell::sync::OnceCell;
use std::collections::HashSet;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, RwLock};
use tokio::sync::Mutex;

/// Represents a single mount point with its filesystem handler.
/// Contains mount metadata, UFS handler, and path conversion utilities.
pub struct MountValue {
    pub info: MountInfo,
    ufs: OnceCell<UfsFileSystem>,
    pub mount_id: String,
}

impl MountValue {
    pub fn new(info: MountInfo) -> FsResult<Self> {
        let mount_id = format!("{}", info.mount_id);

        Ok(Self {
            info,
            ufs: OnceCell::new(),
            mount_id,
        })
    }

    pub fn ufs(&self) -> FsResult<UfsFileSystem> {
        self.ufs
            .get_or_try_init(|| {
                let ufs_path = Path::from_str(&self.info.ufs_path)?;
                UfsFileSystem::new(&ufs_path, self.info.properties.clone(), self.info.provider)
            })
            .cloned()
    }

    /// Converts CV path to UFS path
    /// Example: cv://cluster/data/file.txt -> s3://bucket/data/file.txt
    pub fn get_ufs_path(&self, cv_path: &Path) -> CommonResult<Path> {
        self.info.get_ufs_path(cv_path)
    }

    /// Converts UFS path to CV path
    /// Example: s3://bucket/data/file.txt -> cv://cluster/data/file.txt
    pub fn get_cv_path(&self, ufs_path: &Path) -> CommonResult<Path> {
        self.info.get_cv_path(ufs_path)
    }

    pub fn toggle_path(&self, path: &Path) -> CommonResult<Path> {
        self.info.toggle_path(path)
    }

    pub fn mount_id(&self) -> &str {
        &self.mount_id
    }
}

#[derive(Default)]
struct InnerMap {
    ufs_map: FastHashMap<String, Arc<MountValue>>,
    cv_map: FastHashMap<String, Arc<MountValue>>,
    mountid_map: FastHashMap<u32, Arc<MountValue>>,
    bind_view_paths: HashSet<String>,
}

impl InnerMap {
    pub fn insert(&mut self, info: MountInfo) -> CommonResult<()> {
        let is_bind_view = info.bind_of.is_some();
        let value = Arc::new(MountValue::new(info)?);
        self.cv_map
            .insert(value.info.cv_path.clone(), value.clone());
        self.mountid_map.insert(value.info.mount_id, value.clone());
        // A bind view has no UFS index entry of its own (its `ufs_path` is the
        // source root plus its sub path) and must not overwrite the source's.
        if is_bind_view {
            self.bind_view_paths.insert(value.info.cv_path.clone());
        } else {
            self.bind_view_paths.remove(&value.info.cv_path);
            self.ufs_map.insert(value.info.ufs_path.clone(), value);
        }
        Ok(())
    }

    pub fn clear(&mut self) {
        self.cv_map.clear();
        self.ufs_map.clear();
        self.mountid_map.clear();
        self.bind_view_paths.clear();
    }

    pub fn remove(&mut self, path: &Path) {
        if path.is_cv() {
            if let Some(info) = self.cv_map.remove(path.path()) {
                self.mountid_map.remove(&info.info.mount_id);
                self.bind_view_paths.remove(&info.info.cv_path);
                if info.info.bind_of.is_none() {
                    let _ = self.ufs_map.remove(&info.info.ufs_path);
                }
            }
        } else if let Some(info) = self.ufs_map.remove(path.full_path()) {
            let _ = self.cv_map.remove(&info.info.cv_path);
            self.mountid_map.remove(&info.info.mount_id);
            self.bind_view_paths.remove(&info.info.cv_path);
        }
    }

    fn path_is_under_bind_view(&self, path: &str) -> bool {
        if self.bind_view_paths.is_empty() {
            return false;
        }
        has_ancestor_in(path, &self.bind_view_paths)
    }

    pub fn get(&self, is_cv: bool, path: &str) -> Option<Arc<MountValue>> {
        if is_cv {
            self.cv_map.get(path).cloned()
        } else {
            self.ufs_map.get(path).cloned()
        }
    }

    pub fn get_by_id(&self, mount_id: u32) -> Option<Arc<MountValue>> {
        self.mountid_map.get(&mount_id).cloned()
    }

    pub fn len(&self) -> usize {
        self.cv_map.len()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

/// RAII guard that clears the `refreshing` flag on drop. This guarantees the
/// flag is released on *every* exit path of the background task — normal
/// completion, early return, and panic-unwind alike.
struct RefreshingGuard<'a> {
    flag: &'a AtomicBool,
}

impl Drop for RefreshingGuard<'_> {
    fn drop(&mut self) {
        self.flag.store(false, Ordering::Release);
    }
}

fn strip_cv_prefix<'a>(path: &'a str, prefix: &str) -> Option<&'a str> {
    cv_sub_path(prefix, path)
}

/// True when `path` or one of its CV ancestors is in `roots`.
/// `path` must be a plain CV path, as produced by `Path::path()`.
fn has_ancestor_in(path: &str, roots: &HashSet<String>) -> bool {
    let mut current = path;
    loop {
        if roots.contains(current) {
            return true;
        }
        if current == Path::SEPARATOR {
            return false;
        }
        current = match current.rfind(Path::SEPARATOR) {
            Some(0) => Path::SEPARATOR,
            Some(idx) => &current[..idx],
            None => return false,
        };
    }
}

pub struct MountCache {
    mounts: RwLock<InnerMap>,
    update_interval: u64,
    last_update: AtomicCounter,
    /// Single-flight lock: only one task performs full refresh when TTL expires.
    refresh_lock: Mutex<()>,
    /// True while a background refresh has been scheduled but not yet finished.
    /// Used to avoid spawning more than one concurrent background refresh task.
    refreshing: AtomicBool,
}

impl MountCache {
    pub fn new(update_interval: u64) -> Self {
        Self {
            mounts: RwLock::new(InnerMap::default()),
            update_interval,
            last_update: AtomicCounter::new(0),
            refresh_lock: Mutex::new(()),
            refreshing: AtomicBool::new(false),
        }
    }

    /// Test-only: publish a mount without a master round-trip and mark the
    /// cache as populated so `get_mount` uses it.
    #[cfg(test)]
    pub fn insert_mount_for_test(&self, info: MountInfo) -> CommonResult<()> {
        self.mounts.write().unwrap().insert(info)?;
        self.last_update.set(LocalTime::mills());
        Ok(())
    }

    fn need_update(&self) -> bool {
        LocalTime::mills() > self.update_interval + self.last_update.get()
    }

    /// Whether the cache has ever been successfully populated. `last_update` is
    /// 0 until the first successful refresh sets it to a real wall-clock millis.
    fn is_initialized(&self) -> bool {
        self.last_update.get() != 0
    }

    /// Performs the actual full refresh of the mount table from the master.
    /// Guarded by `refresh_lock` so only one refresh runs at a time.
    async fn do_refresh(&self, fs: &UnifiedFileSystem) -> FsResult<()> {
        let mounts = fs.get_mount_table().await?;
        let mut state = self.mounts.write().unwrap();

        state.clear();
        for item in mounts {
            state.insert(item)?;
        }

        debug!("update mounts {:?}", state.len());
        self.last_update.set(LocalTime::mills());
        Ok(())
    }

    /// Synchronous refresh: blocks until the mount table is up to date.
    /// Used when the caller must observe the latest state immediately
    /// (e.g. right after a `mount` call). `force` bypasses the TTL check.
    pub async fn check_update(&self, fs: &UnifiedFileSystem, force: bool) -> FsResult<()> {
        if !self.need_update() && !force {
            return Ok(());
        }

        let _guard = self.refresh_lock.lock().await;
        if !self.need_update() && !force {
            return Ok(());
        }

        self.do_refresh(fs).await
    }

    /// Non-blocking refresh trigger: if the cache is stale, spawn a background
    /// task to refresh it and return immediately, letting the caller keep using
    /// the current (possibly stale) snapshot.
    ///
    /// At most one background refresh runs at a time: the `refreshing` flag is
    /// claimed via compare_exchange, and a duplicate trigger is a no-op until the
    /// in-flight task clears it. The task takes ownership of cloned handles
    /// (`Arc<MountCache>` and `UnifiedFileSystem`), so it can outlive the current
    /// request.
    fn trigger_async_update(self: &Arc<Self>, fs: &UnifiedFileSystem) {
        if !self.need_update() {
            return;
        }

        // Ensure at most one background refresh is in flight. compare_exchange
        // returning Err means another task already set the flag and will publish
        // a fresh snapshot soon, so this call becomes a no-op.
        if self
            .refreshing
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .is_err()
        {
            return;
        }

        let cache = self.clone();
        let fs = fs.clone();
        let rt = fs.clone_runtime();
        rt.spawn(async move {
            // Take ownership of the claimed `refreshing` flag via an RAII guard
            // so it is cleared on every exit path — including a panic in
            // `do_refresh` (e.g. a poisoned RwLock) — not just on the normal
            // tail. Without this, a panic here would leak the flag and wedge all
            // future refreshes. Created before the lock so it covers the whole
            // task body.
            let _refreshing = RefreshingGuard {
                flag: &cache.refreshing,
            };
            // Hold the single-flight lock for the whole refresh so the semantics
            // match the synchronous path and double-refresh is impossible.
            let _guard = cache.refresh_lock.lock().await;
            if cache.need_update() {
                if let Err(e) = cache.do_refresh(&fs).await {
                    warn!("background mount cache refresh failed: {:?}", e);
                }
            }
        });
    }

    /// Finds mount point for a path using hierarchical lookup.
    /// Returns the most specific mount that contains the given path.
    ///
    /// Refresh policy:
    /// - On cold start (cache never populated) the first call refreshes
    ///   synchronously so a freshly-created client observes the correct mount
    ///   table instead of an empty one.
    /// - Once populated, a stale cache triggers a background refresh that is NOT
    ///   awaited: the lookup proceeds against the current snapshot so the caller
    ///   is never blocked on a master round-trip. The refreshed table becomes
    ///   visible to subsequent calls.
    pub async fn get_mount(
        self: &Arc<Self>,
        fs: &UnifiedFileSystem,
        path: &Path,
    ) -> FsResult<Option<Arc<MountValue>>> {
        if self.is_initialized() {
            self.trigger_async_update(fs);
        } else {
            // First access: block once to populate the cache. check_update is
            // single-flight, so concurrent first callers share one refresh.
            self.check_update(fs, false).await?;
        }

        let state = self.mounts.read().unwrap();
        if state.is_empty() {
            return Ok(None);
        }

        // Most specific first: nested UFS mounts are legal and must win over
        // their parent. CV paths cannot nest, so this only changes UFS lookup.
        for mount_path in path.get_possible_mounts().into_iter().rev() {
            if let Some(mount) = state.get(path.is_cv(), &mount_path) {
                return Ok(Some(mount));
            }
        }

        Ok(None)
    }

    fn resolve_mount_id_locked(state: &InnerMap, path: &Path) -> Option<u32> {
        if state.is_empty() {
            return None;
        }

        for mount_path in path.get_possible_mounts().into_iter().rev() {
            if let Some(mount) = state.get(path.is_cv(), &mount_path) {
                return Some(mount.info.mount_id);
            }
        }

        None
    }

    /// Return the cached mount id matching `path` without triggering a network refresh.
    pub fn cached_mount_id(&self, path: &Path) -> Option<u32> {
        let state = self.mounts.read().unwrap();
        Self::resolve_mount_id_locked(&state, path)
    }

    /// Batch version of [`Self::cached_mount_id`] that acquires the mount table
    /// read lock once for all paths.
    pub fn cached_mount_ids(&self, paths: &[Path]) -> Vec<Option<u32>> {
        let state = self.mounts.read().unwrap();
        if state.is_empty() {
            return vec![None; paths.len()];
        }

        paths
            .iter()
            .map(|path| Self::resolve_mount_id_locked(&state, path))
            .collect()
    }

    /// Map a bind-view path to its canonical source path. Returns the input
    /// unchanged when the path is not under a view.
    pub fn canonical_cv_path(&self, path: &Path) -> FsResult<Path> {
        if !path.is_cv() {
            return Ok(path.clone());
        }
        let state = self.mounts.read().unwrap();
        if !state.path_is_under_bind_view(path.path()) {
            return Ok(path.clone());
        }
        for mount_path in path.get_possible_mounts().into_iter().rev() {
            let Some(mount) = state.get(true, &mount_path) else {
                continue;
            };
            let Some(source_id) = mount.info.bind_of else {
                return Ok(path.clone());
            };
            let Some(source) = state.get_by_id(source_id) else {
                return Ok(path.clone());
            };
            let rest = match strip_cv_prefix(path.path(), &mount.info.cv_path) {
                Some(rest) => rest,
                None => return Ok(path.clone()),
            };
            let source_prefix = join_mount_sub_path(
                &source.info.cv_path,
                mount.info.bind_sub_path.as_deref().unwrap_or_default(),
            );
            let canonical = join_mount_sub_path(&source_prefix, rest);
            return Ok(Path::from_str(canonical)?);
        }
        Ok(path.clone())
    }

    pub fn remove(&self, path: &Path) {
        let mut state = self.mounts.write().unwrap();
        state.remove(path);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use curvine_model::{AccessMode, MountInfo, Provider, TtlAction, WriteType};
    use std::collections::HashMap;

    fn opendal_oss_mount() -> MountInfo {
        MountInfo {
            cv_path: "/oss-mount/data".to_string(),
            ufs_path: "oss://example-bucket/data".to_string(),
            mount_id: 1,
            properties: HashMap::new(),
            ttl_ms: 7 * 24 * 60 * 60 * 1000,
            ttl_action: TtlAction::Delete,
            read_verify_ufs: false,
            storage_type: None,
            block_size: None,
            replicas: None,
            write_type: WriteType::CacheMode,
            provider: Some(Provider::Opendal),
            auto_cache: true,
            access_mode: AccessMode::ReadOnly,
            write_cache: false,
            bind_of: None,
            bind_sub_path: None,
        }
    }

    #[test]
    fn cache_insert_is_metadata_only_for_unsupported_provider() {
        let mut mounts = InnerMap::default();

        mounts
            .insert(opendal_oss_mount())
            .expect("mount cache refresh should not initialize UFS providers");

        assert!(mounts.get(true, "/flink/checkpoints").is_none());
        let mount = mounts
            .get(true, "/oss-mount/data")
            .expect("mounted path should be cached");
        assert!(mount.ufs.get().is_none());
    }

    #[test]
    fn unsupported_provider_error_is_lazy_until_mount_use() {
        let mut mounts = InnerMap::default();
        mounts
            .insert(opendal_oss_mount())
            .expect("mount cache refresh should not initialize UFS providers");

        let mount = mounts
            .get(true, "/oss-mount/data")
            .expect("mounted path should be cached");

        assert!(mount.ufs().is_err());
    }

    #[test]
    fn canonical_cv_path_maps_a_subdirectory_view_into_its_source() {
        let mut source = opendal_oss_mount();
        source.cv_path = "/data".to_string();
        source.ufs_path = "oss://example-bucket/root".to_string();
        source.mount_id = 1;

        let mut view = source.clone();
        view.cv_path = "/view".to_string();
        view.ufs_path = "oss://example-bucket/root/ds".to_string();
        view.mount_id = 2;
        view.bind_of = Some(source.mount_id);
        view.bind_sub_path = Some("ds".to_string());

        let cache = MountCache::new(0);
        {
            let mut mounts = cache.mounts.write().unwrap();
            mounts.insert(source).unwrap();
            mounts.insert(view).unwrap();
        }

        let canonical = |path: &str| {
            cache
                .canonical_cv_path(&Path::from_str(path).unwrap())
                .unwrap()
                .path()
                .to_string()
        };
        assert_eq!(canonical("/view"), "/data/ds");
        assert_eq!(canonical("/view/a/b"), "/data/ds/a/b");
        // A source path and a lookalike sibling stay untouched.
        assert_eq!(canonical("/data/ds/a"), "/data/ds/a");
        assert_eq!(canonical("/viewer/a"), "/viewer/a");
    }

    #[test]
    fn inserting_regular_mount_over_a_view_clears_view_fast_path() {
        let mut source = opendal_oss_mount();
        source.cv_path = "/data".to_string();
        source.ufs_path = "oss://example-bucket/root".to_string();
        source.mount_id = 1;

        let mut view = source.clone();
        view.cv_path = "/view".to_string();
        view.ufs_path = "oss://example-bucket/root/ds".to_string();
        view.mount_id = 2;
        view.bind_of = Some(source.mount_id);
        view.bind_sub_path = Some("ds".to_string());

        let mut replacement = source.clone();
        replacement.cv_path = "/view".to_string();
        replacement.ufs_path = "oss://example-bucket/view".to_string();
        replacement.mount_id = 2;

        let mut mounts = InnerMap::default();
        mounts.insert(source).unwrap();
        mounts.insert(view).unwrap();
        assert!(mounts.path_is_under_bind_view("/view"));
        assert!(mounts.path_is_under_bind_view("/view/f"));
        assert!(mounts.path_is_under_bind_view("/view/a/b/c"));
        assert!(!mounts.path_is_under_bind_view("/viewer/f"));
        assert!(!mounts.path_is_under_bind_view("/data/f"));

        mounts.insert(replacement).unwrap();
        assert!(!mounts.path_is_under_bind_view("/view/f"));
        assert!(mounts.get(true, "/view").is_some());
    }

    #[test]
    fn removing_a_bind_view_clears_fast_path() {
        let mut source = opendal_oss_mount();
        source.cv_path = "/data".to_string();
        source.ufs_path = "oss://example-bucket/root".to_string();
        source.mount_id = 1;

        let mut view = source.clone();
        view.cv_path = "/view".to_string();
        view.ufs_path = "oss://example-bucket/root/ds".to_string();
        view.mount_id = 2;
        view.bind_of = Some(source.mount_id);
        view.bind_sub_path = Some("ds".to_string());

        let cache = MountCache::new(0);
        {
            let mut mounts = cache.mounts.write().unwrap();
            mounts.insert(source).unwrap();
            mounts.insert(view).unwrap();
            assert!(mounts.path_is_under_bind_view("/view/a"));
        }
        cache.remove(&Path::from_str("/view").unwrap());
        assert!(!cache
            .mounts
            .read()
            .unwrap()
            .path_is_under_bind_view("/view/a"));
    }

    #[test]
    fn cached_mount_id_distinguishes_source_and_bind_views() {
        let mut source = opendal_oss_mount();
        source.cv_path = "/data".to_string();
        source.ufs_path = "oss://example-bucket/root".to_string();
        source.mount_id = 1;

        let mut ro_view = source.clone();
        ro_view.cv_path = "/ro".to_string();
        ro_view.ufs_path = "oss://example-bucket/root/ds".to_string();
        ro_view.mount_id = 2;
        ro_view.bind_of = Some(source.mount_id);
        ro_view.bind_sub_path = Some("ds".to_string());

        let mut rw_view = ro_view.clone();
        rw_view.cv_path = "/rw".to_string();
        rw_view.mount_id = 3;

        let cache = MountCache::new(0);
        {
            let mut mounts = cache.mounts.write().unwrap();
            mounts.insert(source).unwrap();
            mounts.insert(ro_view).unwrap();
            mounts.insert(rw_view).unwrap();
        }

        assert_eq!(cache.cached_mount_id(&Path::from_str("/").unwrap()), None);
        assert_eq!(
            cache.cached_mount_id(&Path::from_str("/data/ds/f").unwrap()),
            Some(1)
        );
        assert_eq!(
            cache.cached_mount_id(&Path::from_str("/ro").unwrap()),
            Some(2)
        );
        assert_eq!(
            cache.cached_mount_id(&Path::from_str("/ro/f").unwrap()),
            Some(2)
        );
        assert_eq!(
            cache.cached_mount_id(&Path::from_str("/rw/f").unwrap()),
            Some(3)
        );
        let batch_paths = [
            Path::from_str("/").unwrap(),
            Path::from_str("/data/ds/f").unwrap(),
            Path::from_str("/ro").unwrap(),
            Path::from_str("/ro/f").unwrap(),
            Path::from_str("/rw/f").unwrap(),
        ];
        assert_eq!(
            cache.cached_mount_ids(&batch_paths),
            vec![None, Some(1), Some(2), Some(2), Some(3)]
        );
    }
}
