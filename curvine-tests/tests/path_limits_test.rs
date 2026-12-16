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

use curvine_error::{FsError, FsResult};
use curvine_fs_api::Path;
use curvine_runtime::runtime::{AsyncRuntime, RpcRuntime};
use curvine_tests::Testing;
use std::sync::Arc;

#[test]
fn master_path_limits_round_trip_over_rpc() -> FsResult<()> {
    let rt = Arc::new(AsyncRuntime::single());
    let testing = Testing::builder()
        .default()
        .mutate_conf(|conf| {
            conf.master.max_path_len = 300;
            conf.master.max_path_depth = 2;
        })
        .build()?;
    testing.start_cluster()?;
    let fs = testing.get_fs(Some(rt.clone()), None)?;

    rt.block_on(async move {
        let long_component = Path::from_str(format!("/{}", "é".repeat(128)))?;
        assert!(fs.mkdir(&long_component, true).await?);
        for path in [
            format!("/{}/{}", "a".repeat(150), "b".repeat(149)),
            "/a/b/c".to_string(),
        ] {
            let path = Path::from_str(path)?;
            let err = fs.mkdir(&path, true).await.unwrap_err();
            assert!(matches!(err, FsError::NameTooLong(_)), "got {err:?}");
        }
        let valid = Path::from_str("/a/b")?;
        assert!(fs.mkdir(&valid, true).await?);
        Ok(())
    })
}
