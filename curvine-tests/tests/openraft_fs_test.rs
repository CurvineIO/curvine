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

use curvine_config::JournalBackend;
use curvine_error::FsResult;
use curvine_fs_api::{Path, Writer};
use curvine_runtime::runtime::{AsyncRuntime, RpcRuntime};
use curvine_tests::Testing;
use std::sync::Arc;

#[test]
fn openraft_cluster_fs_basic_operations() -> FsResult<()> {
    let rt = Arc::new(AsyncRuntime::single());
    let testing = Testing::builder()
        .default()
        .masters(3)
        .workers(3)
        .mutate_conf(|conf| {
            conf.master.hostname = "127.0.0.1".to_string();
            conf.journal.hostname = "127.0.0.1".to_string();
            conf.worker.hostname = "127.0.0.1".to_string();
            conf.client.hostname = "127.0.0.1".to_string();
            conf.journal.backend = JournalBackend::OpenRaft;
            conf.journal.openraft_election_timeout_min_ms = 300;
            conf.journal.openraft_election_timeout_max_ms = 600;
            conf.journal.openraft_heartbeat_interval_ms = 100;
            conf.journal.openraft_heartbeat_min_interval_ms = 0;
        })
        .build()?;
    testing.start_cluster()?;

    let conf = testing.get_active_cluster_conf()?;
    let fs = testing.get_fs(Some(rt.clone()), Some(conf))?;
    rt.block_on(async move {
        let dir = Path::from_str("/openraft_fs")?;
        let file = Path::from_str("/openraft_fs/basic.txt")?;
        let renamed = Path::from_str("/openraft_fs/renamed.txt")?;
        let payload = b"openraft basic fs test payload";

        assert!(fs.mkdir(&dir, true).await?);

        let mut writer = fs.create(&file, true).await?;
        writer.write(payload).await?;
        writer.complete().await?;

        let status = fs.get_status(&file).await?;
        assert!(!status.is_dir);
        assert_eq!(status.len, payload.len() as i64);
        assert_eq!(fs.read_string(&file).await?.as_bytes(), payload);
        assert_eq!(fs.list_status(&dir).await?.len(), 1);

        fs.rename(&file, &renamed).await?;
        assert!(!fs.exists(&file).await?);
        assert!(fs.exists(&renamed).await?);
        assert_eq!(fs.read_string(&renamed).await?.as_bytes(), payload);

        fs.delete(&renamed, false).await?;
        assert!(!fs.exists(&renamed).await?);

        fs.delete(&dir, true).await?;
        assert!(!fs.exists(&dir).await?);
        Ok::<(), curvine_error::FsError>(())
    })?;

    Ok(())
}
