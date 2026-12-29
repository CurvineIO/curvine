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

#![recursion_limit = "256"]

use clap::Parser;
use curvine_cli::cmds::FsCommand;
use curvine_client::unified::UnifiedFileSystem;
use curvine_core_error::CommonResult;
use curvine_fs_api::Path;
use curvine_runtime::runtime::{RpcRuntime, Runtime};
use curvine_tests::Testing;
use std::sync::Arc;

async fn mv(fs: &UnifiedFileSystem, src: &str, dst: &str) -> CommonResult<()> {
    FsCommand::try_parse_from(["fs", "mv", src, dst])?
        .execute(fs.clone())
        .await
}

// The debug-build future of this scenario is larger than the default 2 MiB test stack.
#[test]
fn mv_moves_into_an_existing_directory() -> CommonResult<()> {
    std::thread::Builder::new()
        .stack_size(16 << 20)
        .spawn(mv_scenarios)
        .unwrap()
        .join()
        .unwrap()
}

fn mv_scenarios() -> CommonResult<()> {
    let testing = Testing::builder().workers(1).build()?;
    let _cluster = testing.start_cluster()?;
    let rt = Arc::new(Runtime::new("cli-mv-test", 2, 2));
    let fs = testing.get_unified_fs_with_rt(rt.clone())?;

    rt.block_on(async move {
        let p = |s: &str| Path::from_str(s);
        let cv = fs.cv();

        cv.write_string(&p("/cli-mv/a/f.log")?, "f").await?;
        cv.mkdir(&p("/cli-mv/dir")?, true).await?;
        mv(&fs, "/cli-mv/a/f.log", "/cli-mv/dir").await?;
        assert_eq!(cv.read_string(&p("/cli-mv/dir/f.log")?).await?, "f");
        assert!(!cv.exists(&p("/cli-mv/a/f.log")?).await?);

        cv.write_string(&p("/cli-mv/src/c")?, "c").await?;
        mv(&fs, "/cli-mv/src", "/cli-mv/dir").await?;
        assert_eq!(cv.read_string(&p("/cli-mv/dir/src/c")?).await?, "c");

        cv.write_string(&p("/cli-mv/a/f.log")?, "new").await?;
        let msg = mv(&fs, "/cli-mv/a/f.log", "/cli-mv/dir").await;
        assert!(msg.unwrap_err().to_string().contains("already exists"));
        assert_eq!(cv.read_string(&p("/cli-mv/dir/f.log")?).await?, "f");
        assert_eq!(cv.read_string(&p("/cli-mv/a/f.log")?).await?, "new");

        mv(&fs, "/cli-mv/a/f.log", "/cli-mv/new.log").await?;
        assert_eq!(cv.read_string(&p("/cli-mv/new.log")?).await?, "new");

        // Moving a file into its own parent moves nothing and must not look like success.
        let msg = mv(&fs, "/cli-mv/new.log", "/cli-mv").await;
        assert!(msg.unwrap_err().to_string().contains("already exists"));
        assert_eq!(cv.read_string(&p("/cli-mv/new.log")?).await?, "new");

        // Renaming a path onto itself moves nothing and must not look like success.
        cv.write_string(&p("/cli-mv/same.log")?, "same").await?;
        let msg = mv(&fs, "/cli-mv/same.log", "/cli-mv/same.log").await;
        assert!(msg.unwrap_err().to_string().contains("same path"));
        assert_eq!(cv.read_string(&p("/cli-mv/same.log")?).await?, "same");

        // A trailing slash on a file source is an error, as with mv(1); the file stays put.
        cv.write_string(&p("/cli-mv/a/g.log")?, "g").await?;
        cv.mkdir(&p("/cli-mv/dir2")?, true).await?;
        let msg = mv(&fs, "/cli-mv/a/g.log/", "/cli-mv/dir2").await;
        assert!(msg.unwrap_err().to_string().contains("Not a directory"));
        assert_eq!(cv.read_string(&p("/cli-mv/a/g.log")?).await?, "g");
        assert!(!cv.exists(&p("/cli-mv/dir2/g.log")?).await?);

        // A directory source with a trailing slash still moves into the directory.
        cv.write_string(&p("/cli-mv/sub/s")?, "s").await?;
        mv(&fs, "/cli-mv/sub/", "/cli-mv/dir2").await?;
        assert_eq!(cv.read_string(&p("/cli-mv/dir2/sub/s")?).await?, "s");

        // A trailing slash on the destination is unchanged.
        mv(&fs, "/cli-mv/a/g.log", "/cli-mv/dir2/").await?;
        assert_eq!(cv.read_string(&p("/cli-mv/dir2/g.log")?).await?, "g");
        Ok(())
    })
}
