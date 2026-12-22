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

use super::eviction::{evictor::Evictor, EvictPlan, EvictionConf, EvictionMode};
use crate::common::UfsFactory;
use crate::master::fs::MasterFilesystem;
use crate::master::meta::{inode::InodePath, trash};
use crate::master::space::DirSpaceManager;
use crate::master::Master;
use curvine_config::ClusterConf;
use curvine_error::FsResult;
use curvine_fs_api::{FileSystem, Path};
use curvine_model::{FilesystemInfo, StorageState};
use curvine_runtime::runtime::{RpcRuntime, Runtime};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::watch;

#[path = "directory.rs"]
mod directory;
use directory::DirectoryScan;

pub struct QuotaManager {
    eviction_conf: EvictionConf,
    fs: MasterFilesystem,
    evictor: Arc<dyn Evictor>,
    tx: watch::Sender<Option<FilesystemInfo>>,
    ufs: UfsFactory,
}

impl EvictionConf {
    fn scan_limit(&self) -> usize {
        if self.max_scan == 0 {
            usize::MAX
        } else {
            self.max_scan
        }
    }
}

impl QuotaManager {
    pub fn new(
        eviction_conf: EvictionConf,
        fs: MasterFilesystem,
        evictor: Arc<dyn Evictor>,
        rt: Arc<Runtime>,
        conf: &ClusterConf,
    ) -> Arc<Self> {
        // Coalesce heartbeats. A slow UFS must not queue obsolete pressure samples.
        let (tx, mut rx) = watch::channel(None);
        let manager = Arc::new(Self {
            eviction_conf,
            fs,
            evictor,
            tx,
            ufs: UfsFactory::with_rt(&conf.client, rt.clone()),
        });
        if !conf.testing {
            let weak = Arc::downgrade(&manager);
            rt.spawn(async move {
                let mut scan = DirectoryScan::default();
                while rx.changed().await.is_ok() {
                    let Some(manager) = weak.upgrade() else { break };
                    let info = rx.borrow_and_update().clone();
                    manager.handle_trigger(&mut scan, info).await;
                }
            });
        }
        manager
    }

    pub fn detector(&self, info: Option<FilesystemInfo>) {
        self.tx.send_replace(info);
    }

    pub fn set_dir_space_manager(&self, manager: &Arc<DirSpaceManager>) {
        self.fs.fs_dir.write().admission.manager = Arc::downgrade(manager);
    }

    async fn handle_trigger(&self, scan: &mut DirectoryScan, info: Option<FilesystemInfo>) {
        let monitor = &self.fs.master_monitor;
        let term = monitor.term();
        if !monitor.is_serving() {
            return;
        }
        let conf = &self.eviction_conf;
        let mut plan = info
            .filter(|_| conf.enable_quota_eviction)
            .and_then(|info| {
                self.create_evict_plan(info.fs_used, info.available.saturating_add(info.fs_used))
            });
        if let Ok(metrics) = Master::get_metrics() {
            metrics
                .eviction_lru_cache_size
                .set(self.evictor.cache_size() as i64);
            if plan.is_some() {
                metrics.eviction_trigger_count.inc();
            }
        }
        if conf.dry_run {
            if let Some(target) = plan.take() {
                log::info!("cluster quota dry run: {}", target);
            }
        }
        // An ACK during the UFS check does not update this heartbeat's usage.
        let pending = plan.as_ref().map_or(0, |_| {
            self.fs.worker_manager.read().block_map.pending_quota_bytes
        });
        let released = scan.run(self, term).await;
        if let Some(plan) = plan.as_mut() {
            plan.target_free_bytes = plan
                .target_free_bytes
                .saturating_sub(pending)
                .saturating_sub(released);
            if plan.target_free_bytes <= 0 {
                return;
            }
            let (examined, committed) = self.run_eviction_plan(plan, term).await;
            log::info!(
                "cluster quota examined={examined} committed={committed} remaining={}",
                plan.target_free_bytes
            );
        }
    }

    async fn run_eviction_plan(&self, plan: &mut EvictPlan, term: u64) -> (usize, i64) {
        let conf = &self.eviction_conf;
        let limit = conf.scan_limit().min(self.evictor.cache_size());
        // Read the cold prefix once. Repeatedly skipping a growing set is quadratic.
        let deadline = std::time::Instant::now() + Duration::from_secs(5);
        let mut examined = 0;
        let mut committed = 0;
        for id in self.evictor.select_victims(limit) {
            if plan.target_free_bytes <= 0
                || std::time::Instant::now() >= deadline
                || !self.fs.master_monitor.is_serving()
                || self.fs.master_monitor.term() != term
            {
                break;
            }
            examined += 1;
            let result = match conf.eviction_mode {
                EvictionMode::DeleteFile => self.fs.stage_expired_quota_file(id, term),
                EvictionMode::FreeFile => self.release(id, term, |_| true).await,
            };
            match result {
                Ok(Some(bytes)) => {
                    self.evictor.remove_victims(&[id]);
                    plan.target_free_bytes = (plan.target_free_bytes - bytes).max(0);
                    if matches!(conf.eviction_mode, EvictionMode::FreeFile) {
                        committed += bytes;
                    } else if bytes > 0 {
                        if let Ok(metrics) = Master::get_metrics() {
                            metrics.eviction_files_deleted.inc();
                        }
                    }
                }
                skipped => {
                    if skipped.is_err() {
                        log::warn!("cluster quota failed for inode={id}");
                    }
                    // Give a blocked candidate one second chance. Otherwise every
                    // bounded round would retry exactly the same cold prefix.
                    self.evictor.on_access(id);
                }
            }
        }
        (examined, committed)
    }

    /// None retries later. Some(0) drops a stale candidate. Positive bytes
    /// represent committed invalidations, not confirmed Worker free space.
    async fn release(
        &self,
        id: i64,
        term: u64,
        in_scope: impl FnOnce(&InodePath) -> bool,
    ) -> FsResult<Option<i64>> {
        let Some(file) = self.fs.quota_file_snapshot(id)? else {
            return Ok(Some(0));
        };
        if trash::is_trash_path(&file.path) || file.state == StorageState::Ufs {
            return Ok(Some(0));
        }
        if !file.quiescent || file.state != StorageState::Both || file.ufs_mtime <= 0 {
            return Ok(None);
        }
        let path = Path::from_str(&file.path)?;
        let Some(mount) = self.fs.mount_table.covering_mount(&path)? else {
            return Ok(None);
        };
        let value = self.ufs.get_mnt(&mount)?;
        if value.info != mount {
            return Ok(None);
        }
        let ufs = value.ufs()?;
        // Public baselines carry no object generation: skip UFS kinds whose
        // objects can be overwritten in place (fs-mode S3-style writers).
        if mount.is_fs_mode() && !ufs.fs_kind().support_rename() {
            return Ok(None);
        }
        let target = value.toggle_path(&path)?;
        let Ok(status) =
            tokio::time::timeout(Duration::from_secs(5), ufs.get_status(&target)).await
        else {
            log::warn!("quota UFS verification timeout inode={id}");
            return Ok(None);
        };
        let status = status?;
        if status.is_dir || status.len != file.len || status.mtime != file.ufs_mtime {
            return Ok(None);
        }
        let bytes = self.fs.release_quota_cache(&file, &mount, term, in_scope)?;
        Ok((bytes > 0).then_some(bytes))
    }

    fn create_evict_plan(&self, used: i64, quota: i64) -> Option<EvictPlan> {
        if quota <= 0 {
            return None;
        }

        let usage_ratio = used as f64 / quota as f64;
        if usage_ratio < self.eviction_conf.high_watermark {
            return None;
        }

        let target_ratio = self
            .eviction_conf
            .low_watermark
            .min(self.eviction_conf.high_watermark)
            .min(1.0);

        let target_used = (target_ratio * quota as f64) as i64;
        let target_free_bytes = (used - target_used).max(0);

        Some(EvictPlan {
            trigger_used: used,
            quota_size: quota,
            target_free_bytes,
        })
    }
}

#[cfg(test)]
#[path = "tests/quota_manager.rs"]
mod tests;
