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

//! A Tokio client against a Worker that serves its blocks on Compio shards.
//! Shared by the plain, verified, splice, linked splice and cached splice runs,
//! which need a process each.

use bytes::BytesMut;
use curvine_config::ClusterConf;
use curvine_core_error::CommonResult;
use curvine_fs_api::{Path, Reader, Writer};
use curvine_model::FileAllocOpts;
use curvine_rpc::NetworkBackend;
use curvine_runtime::runtime::RpcRuntime;
use curvine_server::worker::Worker;
use curvine_tests::Testing;

/// Whether this process may create a ring like a shard's. Containers often forbid
/// it and Linux before 5.19 lacks the flags, and the Worker does not start there.
fn io_uring_available() -> bool {
    // `struct io_uring_params` is 120 bytes, and `flags` is its third field.
    let mut params = [0_u32; 30];
    // IORING_SETUP_COOP_TASKRUN and IORING_SETUP_TASKRUN_FLAG.
    params[2] = 1 << 8 | 1 << 9;
    // SAFETY: the kernel reads and writes at most the 120 bytes of `params`.
    let fd = unsafe { libc::syscall(libc::SYS_io_uring_setup, 1, params.as_mut_ptr()) };
    if fd < 0 {
        return false;
    }
    // SAFETY: `fd` is the ring just created and not used elsewhere.
    unsafe { libc::close(fd as i32) };
    true
}

/// The Worker's read counters. They are totals of this process.
#[derive(Clone, Copy, Debug)]
struct Reads {
    all: i64,
    all_bytes: i64,
    on_shard: i64,
    on_shard_bytes: i64,
    shard_sessions: i64,
    /// Requests a shard received and could not serve itself.
    forwarded: i64,
    spliced: i64,
    splice_fallbacks: i64,
    linked: i64,
    linked_failures: i64,
    cached: i64,
}

/// A Worker counter. It is a total of this process.
fn metric(name: &str) -> CommonResult<i64> {
    let text = Worker::get_metrics()?.text_output()?;
    let line = text
        .lines()
        .find(|line| line.split_whitespace().next() == Some(name));
    let value = line.and_then(|line| line.split_whitespace().nth(1));
    let value = value.unwrap_or_else(|| panic!("{name} is not exported"));
    Ok(value.parse::<f64>().unwrap() as i64)
}

impl Reads {
    fn now() -> CommonResult<Self> {
        let value = |name: &str| metric(name).unwrap();
        Ok(Self {
            all: value("read_count"),
            all_bytes: value("read_bytes"),
            on_shard: value("compio_read_count"),
            on_shard_bytes: value("compio_read_bytes"),
            shard_sessions: value("compio_read_sessions"),
            forwarded: value("compio_forwarded_requests"),
            spliced: value("compio_splice_read_count"),
            splice_fallbacks: value("compio_splice_read_fallbacks"),
            linked: value("compio_linked_splice_read_count"),
            linked_failures: value("compio_linked_splice_read_failures"),
            cached: value("compio_cached_splice_read_count"),
        })
    }
}

/// Block files under `data_dir` that this process has open.
fn open_block_files(data_dir: &str) -> Vec<std::path::PathBuf> {
    // A directory may be written with its storage type, as in `[SSD]/path`.
    let data_dir = data_dir.rsplit(']').next().unwrap();
    std::fs::read_dir("/proc/self/fd")
        .unwrap()
        .filter_map(|fd| std::fs::read_link(fd.ok()?.path()).ok())
        .filter(|file| {
            let name = file.file_name().and_then(|name| name.to_str());
            file.starts_with(data_dir) && name.is_some_and(|name| name.starts_with("blk_"))
        })
        .collect()
}

fn compio_shard_threads() -> usize {
    std::fs::read_dir("/proc/self/task")
        .unwrap()
        .filter_map(|task| std::fs::read_to_string(task.ok()?.path().join("comm")).ok())
        .filter(|name| name.starts_with("orpc-compio-"))
        .count()
}

/// A length no other file of the test has.
const CORRUPT_LEN: usize = 1_234_567;

/// A length no other file of the test has.
const TRUNCATED_LEN: usize = 3_456_789;

/// The block file that holds the only file of `len` bytes.
fn block_file(conf: &ClusterConf, len: usize) -> std::path::PathBuf {
    let mut dirs: Vec<std::path::PathBuf> = conf
        .worker
        .data_dir
        .iter()
        .map(|dir| dir.rsplit(']').next().unwrap().into())
        .collect();
    let mut found = Vec::new();
    while let Some(dir) = dirs.pop() {
        for entry in std::fs::read_dir(dir).unwrap().flatten() {
            let path = entry.path();
            if path.is_dir() {
                dirs.push(path);
            } else if entry.metadata().unwrap().len() == len as u64 {
                found.push(path);
            }
        }
    }
    assert_eq!(found.len(), 1, "block file not found");
    found.remove(0)
}

/// Change one byte of the block file that holds the `CORRUPT_LEN` file.
fn corrupt_block_file(conf: &ClusterConf) {
    let path = block_file(conf, CORRUPT_LEN);
    let mut content = std::fs::read(&path).unwrap();
    content[CORRUPT_LEN / 2] ^= 1;
    std::fs::write(&path, content).unwrap();
}

/// Failed reads, over all storage directories.
fn read_errors() -> CommonResult<i64> {
    let text = Worker::get_metrics()?.text_output()?;
    Ok(text
        .lines()
        .filter(|line| line.starts_with("read_error_count{"))
        .map(|line| line.rsplit(' ').next().unwrap().parse::<f64>().unwrap() as i64)
        .sum())
}

async fn read_to_end(reader: &mut impl Reader) -> CommonResult<Vec<u8>> {
    let mut content = Vec::new();
    let mut buffer = BytesMut::zeroed(48 * 1024);
    loop {
        let read = reader.read(&mut buffer).await?;
        if read == 0 {
            return Ok(content);
        }
        content.extend_from_slice(&buffer[..read]);
    }
}

/// Read the whole of `path` with a client that asks for `chunk` bytes at a time,
/// and return what the Worker counted for it.
async fn read_in_chunks(
    testing: &Testing,
    path: &Path,
    expected: &[u8],
    chunk: usize,
) -> CommonResult<Reads> {
    let mut conf = testing.get_active_cluster_conf()?;
    conf.client.read_chunk_size = chunk;
    conf.client.read_chunk_size_str = format!("{}KB", chunk / 1024);
    // Derived again, as it must be a multiple of the chunk size.
    conf.client.read_slice_size = 0;
    conf.client.read_slice_size_str = "0".to_string();
    conf.client.init()?;
    let fs = testing.get_fs(None, Some(conf))?;
    let before = Reads::now()?;

    let mut reader = fs.open(path).await?;
    let mut content = vec![0; expected.len()];
    reader.read_full(&mut content).await?;
    assert!(content == expected, "with chunks of {chunk}");
    reader.complete().await?;

    let after = Reads::now()?;
    Ok(Reads {
        all: after.all - before.all,
        all_bytes: after.all_bytes - before.all_bytes,
        on_shard: after.on_shard - before.on_shard,
        on_shard_bytes: after.on_shard_bytes - before.on_shard_bytes,
        shard_sessions: after.shard_sessions - before.shard_sessions,
        forwarded: after.forwarded - before.forwarded,
        spliced: after.spliced - before.spliced,
        splice_fallbacks: after.splice_fallbacks - before.splice_fallbacks,
        linked: after.linked - before.linked,
        linked_failures: after.linked_failures - before.linked_failures,
        cached: after.cached - before.cached,
    })
}

/// Whether the kernel tells what of a file under `data_dir` is cached: not
/// before Linux 6.5, and not on overlayfs.
fn page_cache_visible(data_dir: &str) -> bool {
    let dir = std::path::Path::new(data_dir.rsplit(']').next().unwrap());
    std::fs::create_dir_all(dir).unwrap();
    let path = dir.join("page_cache_probe");
    std::fs::write(&path, [1; 16]).unwrap();
    let file = std::fs::File::open(&path).unwrap();
    // `struct cachestat_range`, and `struct cachestat` of five counters.
    let range = [0_u64, 16];
    let mut counts = [0_u64; 5];
    // SAFETY: `cachestat` reads `range` and writes `counts`, of these sizes.
    let result = unsafe {
        libc::syscall(
            451,
            std::os::fd::AsRawFd::as_raw_fd(&file),
            range.as_ptr(),
            counts.as_mut_ptr(),
            0,
        )
    };
    std::fs::remove_file(path).unwrap();
    result == 0 && counts[0] == 1
}

/// The read features a run turns on.
#[derive(Clone, Copy, Default)]
pub struct Run {
    /// Check block checksums on read.
    pub verify: bool,
    /// `compio.splice_read`.
    pub splice: bool,
    /// `compio.linked_splice_read`.
    pub linked: bool,
    /// `compio.cached_splice_read`.
    pub cached: bool,
}

pub fn run(features: Run) -> CommonResult<()> {
    let Run {
        verify,
        splice,
        linked,
        cached,
    } = features;
    if !io_uring_available() {
        let required = std::env::var("CURVINE_REQUIRE_IO_URING").as_deref() == Ok("1");
        assert!(!required, "io_uring is required but unavailable");
        eprintln!("skipped: io_uring is unavailable");
        return Ok(());
    }

    let testing = Testing::builder()
        .workers(1)
        .mutate_conf(move |conf: &mut ClusterConf| {
            // Write sidecars, check them, and do not read a block without one.
            conf.worker.block_checksum = verify;
            conf.worker.block_checksum_verify = verify;
            conf.worker.block_checksum_allow_missing = !verify;
            conf.worker.network_backend = NetworkBackend::Compio;
            conf.worker.io_stage_metrics_enabled = verify;
            conf.worker.compio.ring_capacity = 256;
            conf.worker.compio.splice_read = splice;
            conf.worker.compio.linked_splice_read = linked;
            conf.worker.compio.cached_splice_read = cached;
            // Asks for file-backed read payloads on Tokio, which a shard does not use.
            conf.worker.enable_send_file = true;
            conf.client.short_circuit = false;
            conf.client.read_chunk_size = 64 * 1024;
            conf.client.read_chunk_num = 4;
            conf.client.read_pipeline_depth = 4;
        })
        .build()?;
    let cluster = testing.start_cluster()?;
    let rt = cluster.clone_client_rt();
    rt.block_on(async {
        let fs = testing.get_fs(Some(rt.clone()), Some(testing.get_active_cluster_conf()?))?;
        let path = Path::from_str("/compio_shard_read.data")?;
        let expected: Vec<u8> = (0..4 * 1024 * 1024 + 17)
            .map(|index: usize| ((index * 31 + 7) & 0xff) as u8)
            .collect();

        let mut writer = fs.create(&path, true).await?;
        writer.write(&expected).await?;
        writer.complete().await?;
        let before = Reads::now()?;

        let data_dir = &testing.get_active_cluster_conf()?.worker.data_dir[0];
        let mut reader = fs.open(&path).await?;
        assert!(read_to_end(&mut reader).await? == expected);
        assert!(!open_block_files(data_dir).is_empty());
        // Explicit offsets, forwards and backwards, in the same session.
        for offset in [3_000_003, 17, 1024 * 1024 + 3, expected.len() - 1000] {
            reader.seek(offset as i64).await?;
            let mut part = vec![0; 1000];
            reader.read_full(&mut part).await?;
            assert!(part == expected[offset..offset + 1000], "at {offset}");
        }
        reader.complete().await?;
        // The connection stays open in the client's pool; its file must not.
        let open = open_block_files(data_dir);
        assert!(open.is_empty(), "left open after the read: {open:?}");

        // A request with another id ends the session, and its file is closed.
        let conf = testing.get_active_cluster_conf()?.client;
        let blocks = fs.get_block_locations(&path).await?;
        let located = &blocks.block_locs[0];
        for complete in [false, true] {
            let client = fs.fs_context().acquire_read(&located.locs[0]).await?;
            client
                .open_block(&conf, &located.block, 0, located.block.len, 1, 0, false)
                .await?;
            assert!(!open_block_files(data_dir).is_empty());
            let error = if complete {
                client.read_commit(&located.block, 2, 1).await.unwrap_err()
            } else {
                client.send_read(2, 1, None).await?;
                client.receive_read(2, 1).await.unwrap_err()
            };
            assert!(error.to_string().contains("req_id mismatch"), "{error}");
            let open = open_block_files(data_dir);
            assert!(open.is_empty(), "left open after an error: {open:?}");
        }

        // Every read so far is a whole range of the block file.
        let plain = Reads::now()?;
        let spliced = if splice && !verify {
            plain.on_shard - before.on_shard
        } else {
            0
        };
        assert_eq!(plain.spliced - before.spliced, spliced);
        assert_eq!(plain.splice_fallbacks, before.splice_fallbacks);
        // Just written, so the blocks are cached, where the kernel can tell.
        let direct = cached && page_cache_visible(data_dir);
        let direct_reads = if direct { spliced } else { 0 };
        assert_eq!(plain.cached - before.cached, direct_reads);
        let linked_reads = if linked { spliced - direct_reads } else { 0 };
        assert_eq!(plain.linked - before.linked, linked_reads);

        if splice && !verify {
            // Larger than a new pipe, which is grown for them.
            let large = read_in_chunks(&testing, &path, &expected, 256 * 1024).await?;
            assert!(large.spliced > 0);
            assert_eq!(large.spliced, large.on_shard);
            assert_eq!(large.splice_fallbacks, 0);
            assert_eq!(large.cached, if direct { large.spliced } else { 0 });
            let linked_reads = if linked {
                large.spliced - large.cached
            } else {
                0
            };
            assert_eq!(large.linked, linked_reads);
            // Larger than any pipe: read into a buffer. The file's short last
            // chunk still fits one.
            let oversized = read_in_chunks(&testing, &path, &expected, 2048 * 1024).await?;
            assert!(oversized.splice_fallbacks > 0);
            assert_eq!(
                oversized.spliced + oversized.splice_fallbacks,
                oversized.on_shard
            );
            assert_eq!(oversized.on_shard_bytes, expected.len() as i64);
        }

        // Only the logical length grows, so the Worker has no bytes for the tail.
        let sparse_len = expected.len() + 200_000;
        fs.resize(&path, FileAllocOpts::with_truncate(sparse_len as i64))
            .await?;
        let mut reader = fs.open(&path).await?;
        reader.seek(expected.len() as i64 - 100).await?;
        let tail = read_to_end(&mut reader).await?;
        reader.complete().await?;
        assert_eq!(tail.len(), 200_100);
        assert!(tail[..100] == expected[expected.len() - 100..]);
        assert!(tail[100..].iter().all(|byte| *byte == 0));

        let after = Reads::now()?;
        assert!(compio_shard_threads() > 0, "the Worker served on Tokio");
        assert!(after.shard_sessions > before.shard_sessions);
        let total = after.all - before.all;
        assert!(total > 0);
        assert_eq!(
            after.on_shard - before.on_shard,
            total,
            "a read left the shard"
        );
        assert_eq!(
            after.on_shard_bytes - before.on_shard_bytes,
            after.all_bytes - before.all_bytes
        );
        // The writes above were served on Tokio, from socket to disk.
        assert_eq!(after.forwarded, 0, "a shard received a write");
        assert_eq!(after.linked_failures, 0, "a linked read was not sent");

        // Only the run that enables stage metrics exports them.
        let text = Worker::get_metrics()?.text_output()?;
        let handled = r#"rpc_stage_duration_us_count{backend="compio",stage="handler"}"#;
        assert_eq!(text.contains(handled), verify);
        // Writes are served by the Tokio connection handler, not through a shard.
        let on_tokio = r#"rpc_stage_duration_us_count{backend="tokio",stage="handler"}"#;
        assert_eq!(text.contains(on_tokio), verify, "where the writes ran");
        assert_eq!(text.contains("compio_shard_read_bytes"), verify);

        // Not with cached splice: a read that checked the cache just before the
        // truncation would fail on the shard, not in the send.
        if linked && !cached {
            // A block file that loses bytes while it is read is a failing disk.
            let path = Path::from_str("/compio_truncated.data")?;
            let mut writer = fs.create(&path, true).await?;
            writer.write(&vec![3; TRUNCATED_LEN]).await?;
            writer.complete().await?;
            let mut reader = fs.open(&path).await?;
            reader.read_full(&mut vec![0; 1000]).await?;
            let block = block_file(&cluster.worker_conf[0], TRUNCATED_LEN);
            // Taken first: the client reads ahead, so the failure may come at once.
            let errors = read_errors()?;
            let failures = metric("compio_linked_splice_read_failures")?;
            std::fs::OpenOptions::new()
                .write(true)
                .open(block)?
                .set_len(0)?;

            // The client gets the error of the disk, not a lost connection.
            let error = read_to_end(&mut reader).await.unwrap_err().to_string();
            assert!(error.contains("Compio file read"), "{error}");

            assert!(read_errors()? > errors, "the read error was not recorded");
            assert!(metric("compio_linked_splice_read_failures")? > failures);
        }

        if verify {
            let path = Path::from_str("/compio_corrupt.data")?;
            let content = vec![5; CORRUPT_LEN];
            let mut writer = fs.create(&path, true).await?;
            writer.write(&content).await?;
            writer.complete().await?;
            corrupt_block_file(&cluster.worker_conf[0]);
            let removed = metric("checksum_invalidated_count")?;

            let mut reader = fs.open(&path).await?;
            let error = read_to_end(&mut reader).await.unwrap_err().to_string();
            assert!(error.contains("checksum"), "{error}");

            // A reported block is checked again at a heartbeat, then removed.
            let deadline = std::time::Instant::now() + std::time::Duration::from_secs(60);
            while metric("checksum_invalidated_count")? == removed {
                assert!(
                    std::time::Instant::now() < deadline,
                    "the corrupt block was not reported"
                );
                tokio::time::sleep(std::time::Duration::from_millis(100)).await;
            }
        }
        Ok::<(), Box<dyn std::error::Error + Send + Sync>>(())
    })?;
    drop(cluster);
    Ok(())
}
