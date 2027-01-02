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

use curvine_config::JournalConf;
use curvine_core_error::err_ext;
use curvine_runtime::common::Utils;
use log::info;

use crate::rpc::RaftClientFactory;
use crate::snapshot::{DownloadJob, StagingCleanup, StagingDir};
use crate::types::SnapshotData;
use crate::{LabError, LabResult, RaftUtils};

pub enum SnapshotFetcher {
    Local(u64, SnapshotData),
    Remote(u64, SnapshotData, DownloadJob),
}

/// Snapshot data ready to install, plus ownership of the staging directory a
/// remote source was downloaded into.
#[derive(Debug)]
pub struct FetchedSnapshot {
    pub data: SnapshotData,
    pub staging: Option<StagingDir>,
}

impl SnapshotFetcher {
    pub fn new(
        node_id: u64,
        conf: &JournalConf,
        factory: RaftClientFactory,
        mut data: SnapshotData,
        checkpoint_root: &str,
        cleanup: StagingCleanup,
    ) -> LabResult<Self> {
        if data.node_id == node_id {
            // A peer can claim this node as the owner, so only reuse a local
            // checkpoint under our own checkpoint root.
            let dir = RaftUtils::confined_dir(checkpoint_root, &data.files_data.dir)?;
            if data.files_data.files.is_empty() {
                return err_ext!(LabError::invalid("snapshot manifest contains no files"));
            }
            for file in &data.files_data.files {
                RaftUtils::confined_file(&dir, &file.path)?;
            }
            data.files_data.dir = dir;
            data.files_data.check_ready()?;
            info!(
                "snapshot from node {} is readable at {}, using it in place",
                data.node_id, data.files_data.dir
            );
            return Ok(Self::Local(node_id, data));
        }

        let dir = format!("{checkpoint_root}/ck-{}", Utils::rand_id());
        let chunk_size = conf.snapshot_read_chunk_size;
        let parallel = conf.snapshot_download_parallel;
        let files = data.files_data.clone();
        let job = DownloadJob::new(
            data.node_id,
            dir,
            files,
            chunk_size,
            parallel,
            factory,
            cleanup,
        );
        Ok(Self::Remote(node_id, data, job))
    }

    /// Returns the snapshot data; for a remote source its files now live in a
    /// local staging directory whose ownership is returned with the data.
    pub async fn fetch(self) -> LabResult<FetchedSnapshot> {
        let (node_id, source, mut data, job) = match self {
            Self::Local(node_id, data) => (node_id, data.node_id, data, None),
            Self::Remote(node_id, data, job) => (node_id, data.node_id, data, Some(job)),
        };
        let _ = (node_id, source);
        crate::fault_point! {
            async,
            name: "openraft.snapshot.install.before_fetch",
            description: "Before a follower fetches a snapshot",
            context: {
                "node" => node_id as i64,
                "source" => source as i64,
            },
            return_error: |fault| async move { Err(crate::LabError::other(fault.message)) },
        }

        let result = match job {
            Some(mut job) => match job.run().await {
                Ok(()) => {
                    data.files_data.dir = job.dir().to_string();
                    let staging = job.take_staging();
                    Ok(FetchedSnapshot { data, staging })
                }
                Err(e) => Err(e),
            },
            None => Ok(FetchedSnapshot {
                data,
                staging: None,
            }),
        };

        crate::fault_point! {
            async,
            name: "openraft.snapshot.install.after_fetch",
            description: "After a follower fetched a snapshot",
            context: {
                "node" => node_id as i64,
                "source" => source as i64,
                "ok" => result.is_ok(),
            },
        }
        result
    }
}

#[cfg(test)]
mod tests {
    use std::path::Path;
    use std::sync::Arc;

    use curvine_config::{JournalBackend, JournalConf};
    use curvine_runtime::common::{FastHashMap, FileUtils, Utils};
    use curvine_runtime::runtime::Runtime;

    use crate::rpc::RaftClientFactory;
    use crate::snapshot::{SnapshotFetcher, StagingCleanup};
    use crate::{LabGroup, LabNode, SnapshotData, SnapshotFileList};

    const NODE_ID: u64 = 1;

    fn test_conf(base: &str) -> JournalConf {
        JournalConf {
            backend: JournalBackend::OpenRaft,
            journal_dir: base.to_string(),
            ..Default::default()
        }
    }

    fn factory(conf: &JournalConf) -> RaftClientFactory {
        let mut nodes = FastHashMap::default();
        nodes.insert(NODE_ID, LabNode::new("127.0.0.1", 9000));
        let group = LabGroup::new(nodes);
        let rt = Arc::new(Runtime::new("openraft-fetch-test", 2, 4));
        RaftClientFactory::new(rt, conf, group).unwrap()
    }

    /// A peer can claim this node as the snapshot owner, so the local branch
    /// must refuse a checkpoint directory that cannot be read.
    #[test]
    fn a_local_snapshot_without_a_readable_directory_is_refused() {
        let base = Utils::test_sub_dir(format!("openraft-fetch-{}", Utils::rand_id()));
        let conf = test_conf(&base);
        let root = conf.db_conf().checkpoint_dir;
        FileUtils::create_dir(&root, true).unwrap();

        let ck = format!("{root}/ck-1");
        FileUtils::create_dir(&ck, true).unwrap();
        std::fs::write(Path::new(&ck).join("000005.sst"), b"sst").unwrap();
        let accepted = SnapshotData {
            node_id: NODE_ID,
            files_data: SnapshotFileList::scan(&ck).unwrap(),
            ..Default::default()
        };
        assert!(
            SnapshotFetcher::new(
                NODE_ID,
                &conf,
                factory(&conf),
                accepted,
                &root,
                StagingCleanup::new()
            )
            .is_ok(),
            "a readable checkpoint must be accepted"
        );

        let missing = format!("{base}/missing");
        let forged = SnapshotData {
            node_id: NODE_ID,
            files_data: SnapshotFileList {
                dir: missing,
                files: Vec::new(),
            },
            ..Default::default()
        };
        let Err(err) = SnapshotFetcher::new(
            NODE_ID,
            &conf,
            factory(&conf),
            forged,
            &root,
            StagingCleanup::new(),
        ) else {
            panic!("a missing checkpoint directory must be refused");
        };
        assert!(
            err.to_string().contains("invalid snapshot directory"),
            "unexpected error: {}",
            err
        );

        let _ = FileUtils::delete_path(format!("{base}_openraft"), true);
        let _ = FileUtils::delete_path(&base, true);
    }

    #[test]
    fn a_local_snapshot_outside_the_checkpoint_root_is_refused() {
        let base = Utils::test_sub_dir(format!("openraft-fetch-{}", Utils::rand_id()));
        let conf = test_conf(&base);
        let root = conf.db_conf().checkpoint_dir;
        FileUtils::create_dir(&root, true).unwrap();

        let outside = format!("{base}/outside");
        FileUtils::create_dir(&outside, true).unwrap();
        std::fs::write(Path::new(&outside).join("000005.sst"), b"sst").unwrap();
        let forged = SnapshotData {
            node_id: NODE_ID,
            files_data: SnapshotFileList::scan(&outside).unwrap(),
            ..Default::default()
        };
        let Err(err) = SnapshotFetcher::new(
            NODE_ID,
            &conf,
            factory(&conf),
            forged,
            &root,
            StagingCleanup::new(),
        ) else {
            panic!("a checkpoint outside the root must be refused");
        };
        assert!(
            err.to_string().contains("escapes the checkpoint root"),
            "unexpected error: {}",
            err
        );

        let empty = format!("{root}/empty");
        FileUtils::create_dir(&empty, true).unwrap();
        let forged = SnapshotData {
            node_id: NODE_ID,
            files_data: SnapshotFileList {
                dir: empty,
                files: Vec::new(),
            },
            ..Default::default()
        };
        let Err(err) = SnapshotFetcher::new(
            NODE_ID,
            &conf,
            factory(&conf),
            forged,
            &root,
            StagingCleanup::new(),
        ) else {
            panic!("an empty snapshot manifest must be refused");
        };
        assert!(
            err.to_string().contains("contains no files"),
            "unexpected error: {}",
            err
        );

        let _ = FileUtils::delete_path(format!("{base}_openraft"), true);
        let _ = FileUtils::delete_path(&base, true);
    }
}
