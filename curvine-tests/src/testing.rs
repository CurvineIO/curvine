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

use curvine_client::file::CurvineFileSystem;
use curvine_client::unified::UnifiedFileSystem;
use curvine_config::ClusterConf;
use curvine_core_error::CommonResult;
use curvine_fs_api::Path;
use curvine_io::LocalFile;
use curvine_runtime::common::{FileUtils, Logger, Utils};
use curvine_runtime::runtime::Runtime;
use curvine_server::test::MiniCluster;
use once_cell::sync::OnceCell;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

type ConfMutator = Arc<dyn Fn(&mut ClusterConf) + Send + Sync>;
type WorkerConfMutator = Arc<dyn Fn(usize, &mut ClusterConf) + Send + Sync>;

struct ActiveConfGuard(String);

impl Drop for ActiveConfGuard {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.0);
    }
}

#[derive(Clone)]
pub struct Testing {
    pub ufs_path: String,
    pub master_num: u16,
    pub worker_num: u16,
    // Shared cleanup guard so cloned Testing handles (such as Testing::default())
    // keep the active cluster config file alive until the last owner drops.
    active_conf_guard: Arc<ActiveConfGuard>,
    cluster_conf: ClusterConf,
    #[allow(clippy::type_complexity)]
    options: Option<ConfMutator>,
    worker_options: Option<WorkerConfMutator>,
    // Keeps a started cluster alive for as long as any handle to this Testing
    // lives. The cell is shared between clones on purpose: `Testing::default`
    // hands out clones while the static keeps the original, so a temporary
    // clone must not stop the cluster the others are still using.
    cluster: Arc<OnceCell<Arc<MiniCluster>>>,
}

impl Testing {
    /// Create a unique temp config file path (absolute) for this Testing instance.
    fn new_tmp_path() -> String {
        let ts = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_millis();
        let pid = std::process::id();
        let rand = Utils::rand_str(6);
        let base = std::env::current_dir()
            .unwrap_or_else(|_| PathBuf::from("."))
            .parent()
            .map(PathBuf::from)
            .unwrap_or_else(|| PathBuf::from("."));
        let path = base
            .join("testing")
            .join("curvine-tests")
            .join(format!("{}-{}-{}", ts, pid, rand));
        path.display().to_string()
    }

    /// Start the cluster using the prepared configuration, and persist to active_cluster_conf.
    ///
    /// A `Testing` starts one cluster. The recorded one is returned before any
    /// work below runs, because that work targets the recorded cluster's state:
    /// the deletions would remove the directories its master has open and the
    /// config write would replace its ports with the new cluster's.
    pub fn start_cluster(&self) -> CommonResult<Arc<MiniCluster>> {
        if let Some(cluster) = self.cluster.get() {
            log::warn!(
                "Testing::start_cluster called twice; returning the cluster already recorded"
            );
            return Ok(cluster.clone());
        }

        // Ensure parent dir exists
        FileUtils::create_parent_dir(self.active_conf_path(), true)?;

        // Prepare configuration (apply mutation if provided)
        let mut conf = self.cluster_conf.clone();
        if let Some(f) = &self.options {
            (f)(&mut conf);
        }

        // Clean master metadata and journal directories for fresh start
        let meta_dir = conf.master.meta_dir.clone();
        if !meta_dir.is_empty() {
            let _ = FileUtils::delete_path(&meta_dir, true);
        }

        let journal_dir = conf.journal.journal_dir.clone();
        if !journal_dir.is_empty() {
            let _ = FileUtils::delete_path(&journal_dir, true);
        }

        //clean testing/data directory
        let data_dir = "testing/data".to_string();
        if FileUtils::exists(&data_dir) {
            let _ = FileUtils::delete_path(&data_dir, true);
        }

        let mut cluster = MiniCluster::with_num(&conf, self.master_num, self.worker_num);
        if let Some(f) = &self.worker_options {
            for (index, worker_conf) in cluster.worker_conf.iter_mut().enumerate() {
                (f)(index, worker_conf);
            }
        }

        // Save configuration file to active path
        let mut file = LocalFile::with_write(self.active_conf_path(), true)?;
        let str = cluster.cluster_conf.to_pretty_toml()?;
        file.write_all(str.as_bytes())?;
        drop(file);

        cluster.start_cluster();
        let cluster = Arc::new(cluster);
        // Only a caller racing this one can still be recorded first. That loser
        // returns the cluster it started, which stops when its handle drops.
        let _ = self.cluster.set(cluster.clone());
        Ok(cluster)
    }

    /// Read the active cluster configuration from the persisted path.
    pub fn get_active_cluster_conf(&self) -> CommonResult<ClusterConf> {
        ClusterConf::from(self.active_conf_path())
    }

    /// Expose the active config file path.
    pub fn active_conf_path(&self) -> &str {
        &self.active_conf_guard.0
    }

    pub fn get_unified_fs_with_rt(&self, rt: Arc<Runtime>) -> CommonResult<UnifiedFileSystem> {
        Ok(UnifiedFileSystem::with_rt(
            self.get_active_cluster_conf()?,
            rt,
        )?)
    }

    pub fn get_fs(
        &self,
        rt: Option<Arc<Runtime>>,
        conf: Option<ClusterConf>,
    ) -> CommonResult<CurvineFileSystem> {
        let conf = match conf {
            Some(c) => c,
            None => self.get_active_cluster_conf()?,
        };

        let rt = match rt {
            Some(r) => r,
            None => Arc::new(conf.client_rpc_conf().create_runtime()),
        };

        Logger::init(conf.log.clone());
        let fs = CurvineFileSystem::with_rt(conf, rt)?;
        Ok(fs)
    }
}

static DEFAULT: OnceCell<Testing> = OnceCell::new();

impl Default for Testing {
    fn default() -> Self {
        DEFAULT
            .get_or_init(|| {
                let testing = Testing::builder().workers(3).build().unwrap();
                testing.start_cluster().unwrap();
                testing
            })
            .clone()
    }
}

pub struct TestingBuilder {
    master_num: u16,
    worker_num: u16,
    base_conf: Option<ClusterConf>,
    base_conf_path: Option<String>,
    #[allow(clippy::type_complexity)]
    options: Option<ConfMutator>,
    worker_options: Option<WorkerConfMutator>,
}

impl Default for TestingBuilder {
    fn default() -> Self {
        Self::new()
    }
}

impl TestingBuilder {
    pub fn new() -> Self {
        Self {
            master_num: 1,
            worker_num: 1,
            base_conf: None,
            base_conf_path: None,
            options: None,
            worker_options: None,
        }
    }

    /// Set a sensible default base config path for tests if none provided.
    /// After calling this, `build()` will attempt to load "../etc/curvine-cluster.toml".
    pub fn default(mut self) -> Self {
        if self.base_conf.is_none() && self.base_conf_path.is_none() {
            self.base_conf_path = Some("../etc/curvine-cluster.toml".to_string());
        }
        self
    }

    pub fn masters(mut self, n: u16) -> Self {
        self.master_num = n;
        self
    }
    pub fn workers(mut self, n: u16) -> Self {
        self.worker_num = n;
        self
    }
    pub fn with_base_conf_path<S: Into<String>>(mut self, path: S) -> Self {
        self.base_conf_path = Some(path.into());
        self
    }
    pub fn mutate_conf<F>(mut self, f: F) -> Self
    where
        F: Fn(&mut ClusterConf) + Send + Sync + 'static,
    {
        self.options = Some(Arc::new(f));
        self
    }

    pub fn mutate_worker_conf<F>(mut self, f: F) -> Self
    where
        F: Fn(usize, &mut ClusterConf) + Send + Sync + 'static,
    {
        self.worker_options = Some(Arc::new(f));
        self
    }

    pub fn build(self) -> CommonResult<Testing> {
        let mut conf = if let Some(c) = self.base_conf {
            c
        } else if let Some(p) = self.base_conf_path {
            ClusterConf::from(p)?
        } else {
            ClusterConf::default()
        };

        let base_path = Testing::new_tmp_path();
        let active_cluster_conf_path = format!("{}/curvine-cluster.toml", base_path);
        conf.master.meta_dir = format!("{}/meta", base_path);
        conf.journal.journal_dir = format!("{}/journal", base_path);
        conf.worker.data_dir = vec![format!("{}/data", base_path)];
        conf.master.min_block_size = 1;
        conf.journal.raft_tick_interval_ms = 100;

        let ufs_path = Path::from_str(format!("file://{}/{}", base_path, "ufs")).unwrap();
        FileUtils::create_dir(ufs_path.path(), true).unwrap();

        Ok(Testing {
            ufs_path: ufs_path.clone_uri(),
            master_num: self.master_num,
            worker_num: self.worker_num,
            active_conf_guard: Arc::new(ActiveConfGuard(active_cluster_conf_path)),
            cluster_conf: conf,
            options: self.options,
            worker_options: self.worker_options,
            cluster: Arc::new(OnceCell::new()),
        })
    }
}

impl Testing {
    pub fn builder() -> TestingBuilder {
        TestingBuilder::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cloned_testing_keeps_active_conf_until_last_drop() {
        let testing = Testing::builder().build().unwrap();
        let conf_path = PathBuf::from(testing.active_conf_path());
        std::fs::create_dir_all(conf_path.parent().unwrap()).unwrap();
        std::fs::write(&conf_path, b"test = true\n").unwrap();

        let cloned = testing.clone();
        drop(testing);
        assert!(
            conf_path.exists(),
            "dropping one clone must not delete shared active_cluster_conf_path"
        );

        drop(cloned);
        assert!(
            !conf_path.exists(),
            "dropping the last Testing owner must clean up active_cluster_conf_path"
        );
        let _ = std::fs::remove_dir_all(conf_path.parent().unwrap());
    }
}
