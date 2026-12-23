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

use curvine_client_core::file::{FsContext, FsReader};
use curvine_config::ClusterConf;
use curvine_fs_api::local::{LocalFilesystem, LocalReader};
use curvine_fs_api::{Path, Reader, UfsReadSource};
use curvine_model::{
    ExtendedBlock, FileAllocOpts, FileBlocks, FileStatus, FileType, LocatedBlock, StorageType,
};
use curvine_runtime::runtime::RpcRuntime;
use curvine_unified_fs::{FallbackFsReader, UfsFileSystem, UnifiedReader};
use std::sync::Arc;

fn assert_bytes(foreground: usize, backfill: usize) {
    let output = FsContext::get_metrics().text_output().unwrap();
    for (source, count) in [("foreground", foreground), ("backfill", backfill)] {
        let sample = format!(r#"client_ufs_read_bytes_total{{source="{source}"}} {count}"#);
        assert!(
            output.lines().any(|line| line.ends_with(&sample)),
            "{sample}"
        );
    }
}

#[test]
fn only_fetched_chunks_count_and_only_actual_switches_are_fallbacks() {
    let file = std::env::temp_dir().join(format!("curvine-read-metrics-{}", std::process::id()));
    std::fs::write(&file, b"abcdefgh").unwrap();
    let path = Path::from_str(file.to_str().unwrap()).unwrap();
    let ctx = Arc::new(FsContext::new(ClusterConf::default()).unwrap());
    let fallback = |hole, fs_mode| {
        let mut block = ExtendedBlock::new(1, 8, StorageType::Disk, FileType::File);
        if hole {
            block.alloc_opts = Some(FileAllocOpts::with_truncate(8));
        }
        let blocks = FileBlocks::new(
            FileStatus {
                id: 1,
                len: 8,
                is_complete: true,
                ..Default::default()
            },
            vec![LocatedBlock::new(block, vec![])],
        );
        let cv = FsReader::new(path.clone(), ctx.clone(), blocks).unwrap();
        FallbackFsReader::new(
            cv,
            path.clone(),
            UfsFileSystem::Local(LocalFilesystem::new(4)),
            fs_mode,
        )
    };
    assert_bytes(0, 0);
    ctx.clone_runtime().block_on(async {
        let open = || UnifiedReader::Local(LocalReader::new(&path, 4).unwrap());
        let mut fg = open().with_ufs_source(UfsReadSource::Foreground);
        let mut bg = open().with_ufs_source(UfsReadSource::Backfill);
        bg.seek(4).await.unwrap();
        let mut prefix = [0; 1];
        let mut segment = [0; 4];
        let (a, b) = tokio::join!(fg.read(&mut prefix), bg.read(&mut segment));
        assert_eq!(a.unwrap(), 1);
        assert_eq!(b.unwrap(), 4);
        assert_eq!(fg.read(&mut prefix).await.unwrap(), 1);
        assert_eq!(bg.read(&mut segment).await.unwrap(), 0);
        open().read_chunk(None).await.unwrap();
        assert_bytes(4, 4);

        let switches = FsContext::get_metrics()
            .ufs_fallback
            .with_label_values(&["read_error"]);
        // A sparse block is served inside Curvine. FsMode rejects an unverified UFS copy.
        assert_eq!(
            fallback(true, false).read_chunk(None).await.unwrap().len(),
            8
        );
        assert!(fallback(false, true).read_chunk(None).await.is_err());
        assert_eq!(switches.get(), 0);
        assert_bytes(4, 4);

        for (source, first, second) in [
            (None, (8, 4), (12, 4)),
            (Some(UfsReadSource::Backfill), (12, 8), (12, 12)),
            (Some(UfsReadSource::Untracked), (12, 12), (12, 12)),
        ] {
            let mut reader = UnifiedReader::Fallback(fallback(false, false));
            if let Some(source) = source {
                reader = reader.with_ufs_source(source);
            }
            assert_eq!(reader.read(&mut segment).await.unwrap(), 4);
            assert_eq!(&segment, b"abcd");
            assert_bytes(first.0, first.1);
            assert_eq!(reader.read(&mut segment).await.unwrap(), 4);
            assert_eq!(&segment, b"efgh");
            assert_eq!(reader.read(&mut segment).await.unwrap(), 0);
            assert_bytes(second.0, second.1);
        }
        assert_eq!(switches.get(), 3);
    });
    // Exercise independent readers on OS threads. Each reader
    // must credit its own source even when counters are updated concurrently.
    let barrier = std::sync::Barrier::new(8);
    std::thread::scope(|scope| {
        for i in 0..8 {
            let barrier = &barrier;
            let path = &path;
            let rt = ctx.clone_runtime();
            scope.spawn(move || {
                let source = if i < 5 {
                    UfsReadSource::Foreground
                } else {
                    UfsReadSource::Backfill
                };
                barrier.wait();
                let mut reader = UnifiedReader::Local(LocalReader::new(path, 4).unwrap())
                    .with_ufs_source(source);
                rt.block_on(async {
                    let mut data = [0; 4];
                    for _ in 0..64 {
                        reader.seek(0).await.unwrap();
                        assert_eq!(reader.read(&mut data).await.unwrap(), 4);
                        assert_eq!(&data, b"abcd");
                    }
                });
            });
        }
    });
    assert_bytes(12 + 5 * 64 * 4, 12 + 3 * 64 * 4);

    ctx.clone_runtime().block_on(async {
        let switches = FsContext::get_metrics()
            .ufs_fallback
            .with_label_values(&["read_error"]);
        std::fs::remove_file(&file).unwrap();
        assert!(fallback(false, false).read_chunk(None).await.is_err());
        assert_eq!(switches.get(), 4);
        // An empty replica list caused no connection attempt.
        assert_eq!(
            FsContext::get_metrics()
                .ufs_fallback
                .with_label_values(&["connect_error"])
                .get(),
            0
        );
        assert_bytes(12 + 5 * 64 * 4, 12 + 3 * 64 * 4);
    });
}
