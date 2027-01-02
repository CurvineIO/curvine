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

// These tests instantiate the complete filesystem async call chain.
#![recursion_limit = "256"]

use curvine_error::{FsError, FsResult};
use curvine_fs_api::{Path, Writer};
use curvine_runtime::runtime::{AsyncRuntime, RpcRuntime};
use curvine_tests::Testing;
use std::sync::Arc;

fn assert_name_too_long<T>(result: FsResult<T>, action: &str) {
    let err = match result {
        Ok(_) => panic!("{action} should be rejected with NameTooLong"),
        Err(err) => err,
    };
    assert!(
        matches!(err, FsError::NameTooLong(_)),
        "{action}: got {err:?}"
    );
}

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

        let overlong = Path::from_str(format!("/{}/{}", "a".repeat(150), "b".repeat(149)))?;
        let overdeep = Path::from_str("/a/b/c")?;
        for path in [&overlong, &overdeep] {
            assert_name_too_long(fs.mkdir(path, true).await, "mkdir");
            assert_name_too_long(fs.get_status(path).await, "stat");
            assert_name_too_long(fs.create(path, false).await, "create");
        }

        let valid = Path::from_str("/a/b")?;
        assert!(fs.mkdir(&valid, true).await?);
        fs.get_status(&valid).await?;

        let file = Path::from_str("/a/f")?;
        let mut writer = fs.create(&file, false).await?;
        writer.write(b"path limits").await?;
        writer.complete().await?;

        assert_name_too_long(fs.link(&file, &overdeep).await, "link");
        assert_name_too_long(fs.symlink("/a/f", &overdeep, false).await, "symlink");
        assert_name_too_long(fs.rename(&file, &overlong).await, "rename");

        assert_eq!(fs.read_string(&file).await?, "path limits");
        Ok(())
    })
}
