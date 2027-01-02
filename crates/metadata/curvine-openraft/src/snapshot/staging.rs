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

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Condvar, Mutex};

use curvine_runtime::common::FileUtils;
use log::warn;

/// Tracks snapshot staging directories whose removal is still in flight so
/// shutdown can wait for the cleanup to finish.
#[derive(Clone, Debug, Default)]
pub struct StagingCleanup {
    inner: Arc<StagingCleanupInner>,
}

#[derive(Debug, Default)]
struct StagingCleanupInner {
    in_flight: Mutex<usize>,
    idle: Condvar,
    idle_notify: tokio::sync::Notify,
}

struct PendingStaging {
    inner: Arc<StagingCleanupInner>,
}

impl Drop for PendingStaging {
    fn drop(&mut self) {
        let mut in_flight = self
            .inner
            .in_flight
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        *in_flight -= 1;
        if *in_flight == 0 {
            drop(in_flight);
            self.inner.idle.notify_all();
            self.inner.idle_notify.notify_waiters();
        }
    }
}

fn remove_staging_dir(dir: &str) {
    if let Err(err) = FileUtils::delete_path(dir, true) {
        warn!(
            "failed to clean up snapshot staging directory {}: {}",
            dir, err
        );
    }
}

impl StagingCleanup {
    pub fn new() -> Self {
        Self::default()
    }

    fn begin(&self) -> PendingStaging {
        let mut in_flight = self
            .inner
            .in_flight
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        *in_flight += 1;
        drop(in_flight);
        PendingStaging {
            inner: self.inner.clone(),
        }
    }

    /// Removes `dir` on a blocking worker. The directory stays tracked until
    /// the deletion finishes; without a runtime the removal runs inline.
    pub fn remove_in_background(&self, dir: &str) {
        let dir = dir.to_string();
        let pending = self.begin();
        match tokio::runtime::Handle::try_current() {
            Ok(handle) => {
                handle.spawn_blocking(move || {
                    let _pending = pending;
                    remove_staging_dir(&dir);
                });
            }
            Err(_) => {
                let _pending = pending;
                remove_staging_dir(&dir);
            }
        }
    }

    async fn remove_and_wait(&self, dir: &str) {
        let dir = dir.to_string();
        let pending = self.begin();
        let _ = tokio::task::spawn_blocking(move || {
            let _pending = pending;
            remove_staging_dir(&dir);
        })
        .await;
    }

    /// Waits until every scheduled removal has finished.
    pub async fn drain(&self) {
        loop {
            let notified = self.inner.idle_notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if self.is_idle() {
                return;
            }
            notified.await;
        }
    }

    /// Blocking variant of [`StagingCleanup::drain`] for shutdown hooks.
    pub fn drain_blocking(&self) {
        let mut in_flight = self
            .inner
            .in_flight
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        while *in_flight > 0 {
            in_flight = self
                .inner
                .idle
                .wait(in_flight)
                .unwrap_or_else(|e| e.into_inner());
        }
    }

    fn is_idle(&self) -> bool {
        *self
            .inner
            .in_flight
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            == 0
    }
}

/// Owns one snapshot staging directory. Cloning shares ownership: the
/// directory is removed in the background only after the last handle drops
/// without [`StagingDir::keep`], so in-flight file tasks block the deletion
/// until they stop creating and writing files.
#[derive(Clone, Debug)]
pub struct StagingDir {
    inner: Arc<StagingDirInner>,
}

#[derive(Debug)]
struct StagingDirInner {
    dir: String,
    cleanup: StagingCleanup,
    armed: AtomicBool,
}

impl Drop for StagingDirInner {
    fn drop(&mut self) {
        if self.armed.load(Ordering::Acquire) {
            self.cleanup.remove_in_background(&self.dir);
        }
    }
}

impl StagingDir {
    pub fn new(dir: String, cleanup: StagingCleanup) -> Self {
        Self {
            inner: Arc::new(StagingDirInner {
                dir,
                cleanup,
                armed: AtomicBool::new(true),
            }),
        }
    }

    pub fn dir(&self) -> &str {
        &self.inner.dir
    }

    /// Keeps the directory: it was selected or installed as a snapshot.
    pub fn keep(self) {
        self.inner.armed.store(false, Ordering::Release);
    }

    /// Removes the directory and waits for the deletion to finish.
    pub async fn remove(self) {
        if self.inner.armed.swap(false, Ordering::AcqRel) {
            self.inner.cleanup.remove_and_wait(&self.inner.dir).await;
        }
    }
}
