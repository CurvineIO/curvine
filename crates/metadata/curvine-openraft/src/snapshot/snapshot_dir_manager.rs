// Copyright 2026 OPPO.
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

use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use curvine_runtime::common::FileUtils;
use curvine_runtime::sync::StdMutex;
use log::warn;
use tokio::task::spawn_blocking;

#[derive(Clone)]
pub struct SnapshotDirManager {
    state: Arc<StdMutex<State>>,
}

#[derive(Default)]
struct State {
    pins: HashMap<String, usize>,
    retired: HashSet<String>,
    deleting: HashSet<String>,
}

impl Default for SnapshotDirManager {
    fn default() -> Self {
        Self::new()
    }
}

impl SnapshotDirManager {
    pub fn new() -> Self {
        Self {
            state: Arc::new(StdMutex::new(State::default())),
        }
    }

    /// Canonical key for a checkpoint directory so aliases (trailing slash, a
    /// relative spelling) share one registry entry. Falls back to the raw string
    /// when the path no longer resolves, e.g. after removal.
    fn normalize(dir: &str) -> String {
        std::fs::canonicalize(dir)
            .map(|p| p.display().to_string())
            .unwrap_or_else(|_| dir.to_string())
    }

    pub fn pin(&self, dir: impl Into<String>) -> Option<SnapshotDirGuard> {
        let dir = Self::normalize(&dir.into());
        if dir.is_empty() {
            return None;
        }
        let mut state = self.state.lock_or_panic();
        if state.deleting.contains(&dir) || !Path::new(&dir).exists() {
            return None;
        }
        *state.pins.entry(dir.clone()).or_default() += 1;
        drop(state);
        Some(SnapshotDirGuard {
            mgr: self.clone(),
            dir,
        })
    }

    /// Marks `dir` as the active snapshot again. Returns false when the
    /// directory is missing or a sweep already owns it, so the caller must not
    /// serve or restore it.
    pub fn keep(&self, dir: &str) -> bool {
        let dir = Self::normalize(dir);
        if dir.is_empty() {
            return false;
        }
        let mut state = self.state.lock_or_panic();
        if state.deleting.contains(&dir) || !Path::new(&dir).exists() {
            return false;
        }
        state.retired.remove(&dir);
        true
    }

    pub fn retire(&self, dir: impl Into<String>) {
        let dir = Self::normalize(&dir.into());
        if dir.is_empty() {
            return;
        }
        let mut state = self.state.lock_or_panic();
        if !state.deleting.contains(&dir) {
            state.retired.insert(dir);
        }
    }

    pub fn schedule_sweep(&self) {
        let has_ready = {
            let state = self.state.lock_or_panic();
            state
                .retired
                .iter()
                .any(|dir| !state.pins.contains_key(dir))
        };
        if !has_ready {
            return;
        }
        if let Ok(handle) = tokio::runtime::Handle::try_current() {
            let mgr = self.clone();
            handle.spawn(async move { mgr.sweep().await });
        }
    }

    /// Removes checkpoint entries under the given roots that are not listed in
    /// `keep`. Must run at startup after the stored snapshot and retained log
    /// entries have been read.
    pub fn cleanup_orphans(checkpoint_dirs: &[String], keep: &[String]) {
        let keep: HashSet<PathBuf> = keep
            .iter()
            .map(|dir| std::fs::canonicalize(dir).unwrap_or_else(|_| PathBuf::from(dir)))
            .collect();
        for checkpoint_dir in checkpoint_dirs {
            let Ok(entries) = std::fs::read_dir(checkpoint_dir) else {
                continue;
            };
            for entry in entries.flatten() {
                let path = entry.path();
                let resolved = std::fs::canonicalize(&path).unwrap_or_else(|_| path.clone());
                if keep.contains(&resolved) || keep.contains(&path) {
                    continue;
                }
                if let Err(e) = FileUtils::delete_path(&path, true) {
                    warn!(
                        "failed to remove orphan checkpoint {}: {}",
                        path.display(),
                        e
                    );
                }
            }
        }
    }

    pub async fn sweep(&self) {
        let ready: Vec<String> = {
            let mut state = self.state.lock_or_panic();
            let ready: Vec<String> = state
                .retired
                .iter()
                .filter(|dir| !state.pins.contains_key(*dir))
                .cloned()
                .collect();
            for dir in &ready {
                state.retired.remove(dir);
                state.deleting.insert(dir.clone());
            }
            ready
        };
        if ready.is_empty() {
            return;
        }

        // One blocking task deletes the whole batch and reconciles the
        // registry, so it reaches completion even when the awaiting caller is
        // cancelled.
        let mgr = self.clone();
        let _ = spawn_blocking(move || mgr.delete_claimed(ready)).await;
    }

    fn delete_claimed(&self, ready: Vec<String>) {
        for dir in ready {
            let error = FileUtils::delete_path(&dir, true)
                .err()
                .map(|e| e.to_string());
            let mut state = self.state.lock_or_panic();
            state.deleting.remove(&dir);
            if let Some(error) = error {
                warn!("failed to remove retired snapshot dir {}: {}", dir, error);
                // Re-arm: a transient failure must not drop the directory from the retired set.
                state.retired.insert(dir);
            }
        }
    }
}

pub struct SnapshotDirGuard {
    mgr: SnapshotDirManager,
    dir: String,
}

impl Drop for SnapshotDirGuard {
    fn drop(&mut self) {
        let should_sweep = {
            let mut state = self.mgr.state.lock_or_panic();
            let last = match state.pins.get_mut(&self.dir) {
                Some(count) => {
                    *count -= 1;
                    *count == 0
                }
                None => false,
            };
            if last {
                state.pins.remove(&self.dir);
            }
            last && state.retired.contains(&self.dir)
        };
        if should_sweep {
            self.mgr.schedule_sweep();
        }
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::SnapshotDirManager;
    use curvine_runtime::common::{FileUtils, Utils};

    fn temp_dir(name: &str) -> String {
        let dir = Utils::test_sub_dir(format!("openraft-dir-pin-{}-{}", name, Utils::rand_id()));
        FileUtils::create_dir(&dir, true).unwrap();
        dir
    }

    #[tokio::test]
    async fn sweep_removes_an_unpinned_retired_directory() {
        let mgr = SnapshotDirManager::new();
        let dir = temp_dir("unpinned");

        mgr.retire(dir.as_str());
        mgr.sweep().await;

        assert!(!FileUtils::exists(&dir));
    }

    #[tokio::test]
    async fn retire_keeps_a_pinned_directory_until_the_last_guard_drops() {
        let mgr = SnapshotDirManager::new();
        let dir = temp_dir("pinned");
        let first = mgr.pin(dir.as_str()).unwrap();
        let second = mgr.pin(dir.as_str()).unwrap();

        mgr.retire(dir.as_str());
        mgr.sweep().await;
        assert!(FileUtils::exists(&dir));

        drop(first);
        mgr.sweep().await;
        assert!(FileUtils::exists(&dir));

        drop(second);
        tokio::time::timeout(Duration::from_secs(5), async {
            while FileUtils::exists(&dir) {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("the last guard drop should trigger a sweep");
    }

    #[tokio::test]
    async fn keeping_a_retired_directory_prevents_its_sweep() {
        let mgr = SnapshotDirManager::new();
        let dir = temp_dir("kept");
        mgr.retire(dir.as_str());

        assert!(mgr.keep(dir.as_str()));
        mgr.sweep().await;

        assert!(FileUtils::exists(&dir));
    }

    #[test]
    fn pin_is_refused_while_a_directory_is_being_deleted() {
        let mgr = SnapshotDirManager::new();
        let dir = temp_dir("deleting");
        let key = SnapshotDirManager::normalize(&dir);
        mgr.state.lock_or_panic().deleting.insert(key);

        assert!(mgr.pin(dir.as_str()).is_none());
    }

    #[tokio::test]
    async fn an_alias_spelling_shares_the_pinned_directory() {
        let mgr = SnapshotDirManager::new();
        let dir = temp_dir("alias");
        // Pin with a trailing slash, retire with the bare spelling.
        let guard = mgr
            .pin(format!("{dir}{}", std::path::MAIN_SEPARATOR))
            .unwrap();

        mgr.retire(dir.as_str());
        mgr.sweep().await;
        assert!(
            FileUtils::exists(&dir),
            "the alias pin must protect the directory"
        );

        drop(guard);
        tokio::time::timeout(Duration::from_secs(5), async {
            while FileUtils::exists(&dir) {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("dropping the alias guard should trigger a sweep");
    }

    #[tokio::test]
    async fn a_deleted_directory_can_no_longer_be_kept_or_pinned() {
        let mgr = SnapshotDirManager::new();
        let dir = temp_dir("deleted");
        mgr.retire(dir.as_str());
        mgr.sweep().await;

        assert!(!FileUtils::exists(&dir));
        assert!(!mgr.keep(dir.as_str()));
        assert!(mgr.pin(dir.as_str()).is_none());
    }

    #[tokio::test]
    async fn schedule_sweep_removes_the_directory_without_waiting() {
        let mgr = SnapshotDirManager::new();
        let dir = temp_dir("scheduled");
        mgr.retire(dir.as_str());
        mgr.schedule_sweep();

        tokio::time::timeout(Duration::from_secs(5), async {
            while FileUtils::exists(&dir) {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("a scheduled sweep should remove the retired directory");
    }

    #[test]
    fn cleanup_orphans_removes_unreferenced_checkpoints_and_keeps_current() {
        let root = temp_dir("orphan-root");
        let current = format!("{}/ck-current", root);
        let stale = format!("{}/ck-stale", root);
        FileUtils::create_dir(&current, true).unwrap();
        FileUtils::create_dir(&stale, true).unwrap();

        SnapshotDirManager::cleanup_orphans(
            std::slice::from_ref(&root),
            std::slice::from_ref(&current),
        );

        assert!(FileUtils::exists(&current));
        assert!(!FileUtils::exists(&stale));
    }

    #[tokio::test]
    async fn a_cancelled_sweep_still_finishes_its_batch() {
        let mgr = SnapshotDirManager::new();
        let dir = temp_dir("cancel");
        let key = SnapshotDirManager::normalize(&dir);

        // As if `sweep()` had claimed this directory and then ran its batch in a
        // detached blocking task because the awaiting caller was cancelled.
        {
            let mut state = mgr.state.lock_or_panic();
            state.retired.remove(&key);
            state.deleting.insert(key.clone());
        }
        {
            let mgr = mgr.clone();
            let _detached = tokio::task::spawn_blocking(move || mgr.delete_claimed(vec![key]));
        }

        tokio::time::timeout(Duration::from_secs(5), async {
            while FileUtils::exists(&dir) {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("a cancelled sweep must still finish its batch");
        assert!(mgr.pin(dir.as_str()).is_none());
    }
}
