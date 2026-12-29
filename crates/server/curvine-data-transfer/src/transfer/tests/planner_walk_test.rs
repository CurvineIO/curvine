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

use super::planner::{TreeWalk, WalkSource, PLANNING_PROGRESS_INTERVAL};
use super::store_test::job;
use super::{
    ClusterMetadataCache, PlannedTransfer, PlannerContext, PlanningProgress, PlanningProgressSink,
};
use crate::common::UfsFactory;
use curvine_client_core::file::CurvineFileSystem;
use curvine_config::{ClusterConf, LoadTransferDefaults};
use curvine_error::{FsError, FsResult};
use curvine_fs_api::{ListStream, Path};
use curvine_model::{
    FileStatus, MountInfo, StoragePolicy, StorageState, TransferKind, TransferSourcePlan,
};
use curvine_runtime::runtime::{AsyncRuntime, RpcRuntime};
use futures::StreamExt;
use std::collections::{BTreeSet, HashMap};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::task::Poll;
use std::time::Duration;
use tokio::sync::Semaphore;
use tokio::time::Instant;

const SOURCE: &str = "s3://bucket/data";
const TARGET: &str = "/data";
const LIST_LATENCY: Duration = Duration::from_millis(10);

/// An in-memory source tree, with the Curvine target tree next to it. A
/// source listing takes `LIST_LATENCY` to open and, like a UFS listing of the
/// planner, keeps one endpoint permit until its stream is dropped.
struct FakeTree {
    children: HashMap<String, Vec<FileStatus>>,
    current: HashMap<String, FileStatus>,
    failing_dir: Option<String>,
    endpoint: Arc<Semaphore>,
    listings_started: AtomicUsize,
    open_listings: Arc<AtomicUsize>,
    peak_open_listings: AtomicUsize,
    status_calls: AtomicUsize,
}

struct OpenListing(Arc<AtomicUsize>);

impl Drop for OpenListing {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::SeqCst);
    }
}

impl FakeTree {
    fn new(endpoint_permits: usize) -> Self {
        let mut tree = Self {
            children: HashMap::new(),
            current: HashMap::new(),
            failing_dir: None,
            endpoint: Arc::new(Semaphore::new(endpoint_permits)),
            listings_started: AtomicUsize::new(0),
            open_listings: Arc::new(AtomicUsize::new(0)),
            peak_open_listings: AtomicUsize::new(0),
            status_calls: AtomicUsize::new(0),
        };
        tree.children.insert(SOURCE.to_string(), Vec::new());
        tree
    }

    fn add(&mut self, status: FileStatus) {
        let (parent, _) = status.path.rsplit_once('/').unwrap();
        if status.is_dir {
            self.children.insert(status.path.clone(), Vec::new());
        }
        self.children.get_mut(parent).unwrap().push(status);
    }

    fn mkdir(&mut self, path: &str) {
        self.add(dir(path));
    }

    fn put(&mut self, path: &str, len: i64, mtime: i64) {
        self.add(file(path, len, mtime));
    }

    fn put_cached(&mut self, path: &str, len: i64, mtime: i64) {
        self.add(cached(path, len, mtime));
    }

    fn source_dirs(&self) -> usize {
        self.children
            .keys()
            .filter(|path| path.starts_with(SOURCE))
            .count()
    }

    fn started(&self) -> usize {
        self.listings_started.load(Ordering::SeqCst)
    }

    fn open(&self) -> usize {
        self.open_listings.load(Ordering::SeqCst)
    }
}

impl WalkSource for FakeTree {
    async fn list_stream(&self, path: &Path) -> FsResult<ListStream> {
        let open = if path.is_cv() {
            None
        } else {
            let permit = self.endpoint.clone().acquire_owned().await.unwrap();
            self.listings_started.fetch_add(1, Ordering::SeqCst);
            let open = self.open_listings.fetch_add(1, Ordering::SeqCst) + 1;
            self.peak_open_listings.fetch_max(open, Ordering::SeqCst);
            let open = OpenListing(self.open_listings.clone());
            tokio::time::sleep(LIST_LATENCY).await;
            Some((open, permit))
        };
        if self.failing_dir.as_deref() == Some(path.full_path()) {
            return Err(FsError::common("injected listing failure"));
        }
        let Some(children) = self.children.get(path.full_path()) else {
            return Err(FsError::common(format!(
                "listed an unknown directory {}",
                path.full_path()
            )));
        };
        let entries = futures::stream::iter(children.clone().into_iter().map(Ok));
        Ok(ListStream::new(entries.map(move |entry| {
            let _held = &open;
            entry
        })))
    }

    async fn get_status(&self, path: &Path) -> FsResult<FileStatus> {
        let _permit = self.endpoint.acquire().await.unwrap();
        self.status_calls.fetch_add(1, Ordering::SeqCst);
        self.current
            .get(path.full_path())
            .cloned()
            .ok_or_else(|| FsError::common(format!("no status for {}", path.full_path())))
    }

    async fn source_read_plan_json(&self, _path: &Path, source: &FileStatus) -> FsResult<String> {
        Ok(serde_json::to_string(&TransferSourcePlan {
            source: source.clone(),
            blocks: None,
        })
        .unwrap())
    }
}

fn dir(path: &str) -> FileStatus {
    FileStatus {
        path: path.to_string(),
        name: path.rsplit_once('/').unwrap().1.to_string(),
        is_dir: true,
        ..Default::default()
    }
}

fn file(path: &str, len: i64, mtime: i64) -> FileStatus {
    FileStatus {
        len,
        mtime,
        is_dir: false,
        is_complete: true,
        ..dir(path)
    }
}

/// A Curvine file cached from a source object of `len` bytes and `mtime`.
fn cached(path: &str, len: i64, mtime: i64) -> FileStatus {
    FileStatus {
        storage_policy: StoragePolicy {
            ufs_mtime: mtime,
            state: StorageState::Both,
            ..Default::default()
        },
        ..file(path, len, 0)
    }
}

async fn walk(
    tree: &FakeTree,
    incremental_load: bool,
    max_tasks: usize,
    fan_out: usize,
    progress: Option<&PlanningProgressSink>,
) -> FsResult<PlannedTransfer> {
    let job = job(TransferKind::Load);
    let source = Path::from_str(SOURCE).unwrap();
    let target = Path::from_str(TARGET).unwrap();
    let root_target = tree.children.contains_key(TARGET).then(|| dir(TARGET));
    TreeWalk::new(
        tree,
        &job,
        &source,
        &target,
        incremental_load,
        max_tasks,
        fan_out,
    )
    .run(dir(SOURCE), root_target, progress)
    .await
}

fn planned_pairs(planned: &PlannedTransfer) -> BTreeSet<(String, String)> {
    planned
        .tasks
        .iter()
        .map(|task| (task.source_path.clone(), task.target_path.clone()))
        .collect()
}

/// `<category>/<id>/models/<file>` with one or two files per `models`
/// directory, an empty directory under every third id, and a few files higher
/// up. Returns the tree and every `(source, target, len)` it holds.
fn models_tree(endpoint_permits: usize) -> (FakeTree, Vec<(String, String, i64)>) {
    let mut tree = FakeTree::new(endpoint_permits);
    let mut files = Vec::new();
    let mut put = |tree: &mut FakeTree, relative: String, len: i64| {
        tree.put(&format!("{SOURCE}/{relative}"), len, 1);
        files.push((
            format!("{SOURCE}/{relative}"),
            format!("{TARGET}/{relative}"),
            len,
        ));
    };
    put(&mut tree, "README".to_string(), 7);
    for category in 0..4 {
        tree.mkdir(&format!("{SOURCE}/c{category}"));
        put(&mut tree, format!("c{category}/index.json"), 100 + category);
        for id in 0..60 {
            let id_dir = format!("c{category}/id{id}");
            tree.mkdir(&format!("{SOURCE}/{id_dir}"));
            tree.mkdir(&format!("{SOURCE}/{id_dir}/models"));
            for part in 0..=(id % 2) {
                put(
                    &mut tree,
                    format!("{id_dir}/models/part{part}.bin"),
                    1_000 * (id + 1) + part,
                );
            }
            if id % 3 == 0 {
                tree.mkdir(&format!("{SOURCE}/{id_dir}/empty"));
            }
        }
    }
    (tree, files)
}

#[tokio::test(start_paused = true)]
async fn deep_tree_is_planned_completely_with_bounded_concurrent_listings() {
    const FAN_OUT: usize = 8;
    // More endpoint permits than the fan-out: the bound under test is the
    // walk's own.
    let (tree, files) = models_tree(64);
    let dirs = tree.source_dirs();

    let started = Instant::now();
    let planned = walk(&tree, false, usize::MAX, FAN_OUT, None).await.unwrap();
    let elapsed = started.elapsed();

    let expected: BTreeSet<_> = files
        .iter()
        .map(|(source, target, _)| (source.clone(), target.clone()))
        .collect();
    assert_eq!(planned_pairs(&planned), expected);
    assert_eq!(planned.tasks.len(), files.len());
    let ids: BTreeSet<_> = planned
        .tasks
        .iter()
        .map(|task| task.task_id.clone())
        .collect();
    let expected_ids: BTreeSet<_> = (0..files.len())
        .map(|index| format!("job-1_task_{index}"))
        .collect();
    assert_eq!(ids, expected_ids);
    assert_eq!(
        planned.total_size,
        files.iter().map(|(_, _, len)| len).sum::<i64>()
    );
    assert_eq!((planned.skipped_files, planned.skipped_size), (0, 0));

    assert_eq!(tree.started(), dirs);
    assert_eq!(tree.peak_open_listings.load(Ordering::SeqCst), FAN_OUT);
    assert_eq!(tree.open(), 0);
    // One listing at a time takes `dirs * LIST_LATENCY`.
    assert!(
        elapsed * 4 < LIST_LATENCY * dirs as u32,
        "{dirs} listings took {elapsed:?}"
    );
}

#[tokio::test(start_paused = true)]
async fn progress_is_reported_through_directories_without_files() {
    const EMPTY_DIRS: usize = 500;
    let mut tree = FakeTree::new(1);
    tree.put(&format!("{SOURCE}/a"), 10, 1);
    tree.put(&format!("{SOURCE}/b"), 20, 1);
    tree.put(&format!("{SOURCE}/c"), 30, 1);
    for index in 0..EMPTY_DIRS {
        tree.mkdir(&format!("{SOURCE}/d{index}"));
    }
    // Listed last: the walk is breadth-first and lists one directory at a time.
    tree.mkdir(&format!("{SOURCE}/last"));
    tree.put(&format!("{SOURCE}/last/x"), 40, 1);
    tree.put(&format!("{SOURCE}/last/y"), 50, 1);

    let started = Instant::now();
    let reports = Arc::new(Mutex::new(Vec::new()));
    let sink: PlanningProgressSink = {
        let reports = reports.clone();
        Arc::new(move |progress: PlanningProgress| {
            reports.lock().unwrap().push((started.elapsed(), progress));
        })
    };
    let planned = walk(&tree, false, usize::MAX, 1, Some(&sink))
        .await
        .unwrap();
    let elapsed = started.elapsed();
    let reports = reports.lock().unwrap().clone();

    let root_files = PlanningProgress {
        discovered_files: 3,
        discovered_size: 60,
    };
    let empty_stretch = LIST_LATENCY..LIST_LATENCY * (EMPTY_DIRS as u32 + 1);
    let during_stretch: Vec<_> = reports
        .iter()
        .filter(|(at, _)| empty_stretch.contains(at))
        .collect();
    assert!(!during_stretch.is_empty());
    assert!(during_stretch
        .iter()
        .all(|(_, progress)| *progress == root_files));

    let mut previous = Duration::ZERO;
    for (at, _) in &reports {
        assert!(
            *at - previous <= PLANNING_PROGRESS_INTERVAL,
            "no report between {previous:?} and {at:?}"
        );
        previous = *at;
    }
    assert!(elapsed - previous <= PLANNING_PROGRESS_INTERVAL);
    // One report per interval at most, plus the final one.
    assert!(reports.len() as u64 <= elapsed.as_secs() + 1);

    assert_eq!(planned.tasks.len(), 5);
    assert_eq!(
        reports.last().unwrap().1,
        PlanningProgress {
            discovered_files: 5,
            discovered_size: 150,
        }
    );
}

#[tokio::test(start_paused = true)]
async fn exceeding_max_tasks_fails_the_plan_and_stops_listing() {
    let mut tree = FakeTree::new(64);
    for index in 0..40 {
        let dir = format!("{SOURCE}/d{index}");
        tree.mkdir(&dir);
        for part in 0..5 {
            tree.put(&format!("{dir}/part{part}"), 1, 1);
        }
        for sub in 0..3 {
            tree.mkdir(&format!("{dir}/sub{sub}"));
        }
    }
    let dirs = tree.source_dirs();

    let err = walk(&tree, false, 12, 4, None).await.err().unwrap();
    assert!(err.to_string().contains("files exceeds 12"), "{err}");
    assert_eq!(tree.open(), 0);
    let started = tree.started();
    assert!(started < dirs, "{started} of {dirs} directories listed");
    tokio::time::sleep(LIST_LATENCY * dirs as u32).await;
    assert_eq!(tree.started(), started);
}

#[tokio::test(start_paused = true)]
async fn max_tasks_admits_exactly_that_many_files() {
    let (tree, files) = models_tree(64);

    let planned = walk(&tree, false, files.len(), 8, None).await.unwrap();
    assert_eq!(planned.tasks.len(), files.len());

    let one_short = files.len() - 1;
    let err = walk(&tree, false, one_short, 8, None).await.err().unwrap();
    assert!(
        err.to_string()
            .contains(&format!("files exceeds {one_short}")),
        "{err}"
    );
}

#[tokio::test(start_paused = true)]
async fn listing_error_fails_the_plan_and_stops_listing() {
    let (mut tree, _) = models_tree(64);
    tree.failing_dir = Some(format!("{SOURCE}/c1/id7"));
    let dirs = tree.source_dirs();

    let err = walk(&tree, false, usize::MAX, 8, None).await.err().unwrap();
    assert!(
        err.to_string().contains("injected listing failure"),
        "{err}"
    );
    assert_eq!(tree.open(), 0);
    let started = tree.started();
    assert!(started < dirs, "{started} of {dirs} directories listed");
    tokio::time::sleep(LIST_LATENCY * dirs as u32).await;
    assert_eq!(tree.started(), started);
}

#[tokio::test(start_paused = true)]
async fn dropping_the_walk_stops_listing() {
    let (tree, _) = models_tree(64);
    let dirs = tree.source_dirs();

    let cut_short = tokio::time::timeout(LIST_LATENCY * 5, walk(&tree, false, usize::MAX, 8, None));
    assert!(cut_short.await.is_err());
    assert_eq!(tree.open(), 0);
    let started = tree.started();
    assert!(
        started > 1 && started < dirs,
        "{started} of {dirs} directories listed"
    );
    tokio::time::sleep(LIST_LATENCY * dirs as u32).await;
    assert_eq!(tree.started(), started);
}

const EXPORT: &str = "/export";

/// Poll an export walk of `tree` to completion and count how often it
/// suspended. Curvine listings of the fake are always ready, so every
/// suspension is a yield of the walk itself.
async fn export_walk_suspensions(tree: &FakeTree) -> (usize, PlannedTransfer) {
    let job = job(TransferKind::Export);
    let source = Path::from_str(EXPORT).unwrap();
    let target = Path::from_str(SOURCE).unwrap();
    let walk = TreeWalk::new(tree, &job, &source, &target, false, usize::MAX, 8);
    let mut walk = std::pin::pin!(walk.run(dir(EXPORT), None, None));
    let mut suspensions = 0;
    loop {
        match futures::poll!(walk.as_mut()) {
            Poll::Ready(planned) => return (suspensions, planned.unwrap()),
            Poll::Pending => {
                suspensions += 1;
                tokio::task::yield_now().await;
            }
        }
    }
}

#[tokio::test]
async fn walk_yields_across_small_directories_that_list_without_suspending() {
    let mut tree = FakeTree::new(1);
    tree.children.insert(EXPORT.to_string(), Vec::new());
    for outer in 0..32 {
        tree.mkdir(&format!("{EXPORT}/d{outer}"));
        for inner in 0..32 {
            tree.mkdir(&format!("{EXPORT}/d{outer}/d{inner}"));
        }
    }

    let (suspensions, planned) = export_walk_suspensions(&tree).await;

    assert!(planned.tasks.is_empty());
    // 1056 listed entries and 1057 finished listings, at most 32 entries per
    // directory: no single listing gets near 256 steps, the walk as a whole
    // passes them eight times.
    assert!(suspensions >= 8, "suspended {suspensions} times");
}

#[tokio::test]
async fn walk_yields_inside_a_flat_directory_that_lists_without_suspending() {
    let mut tree = FakeTree::new(1);
    tree.children.insert(EXPORT.to_string(), Vec::new());
    for index in 0..1024 {
        tree.put(&format!("{EXPORT}/f{index}"), 1, 1);
    }

    let (suspensions, planned) = export_walk_suspensions(&tree).await;

    assert_eq!(planned.tasks.len(), 1024);
    assert!(suspensions >= 3, "suspended {suspensions} times");
}

/// A source directory that was loaded before, with one file of every skip
/// decision, a subdirectory that was loaded too, and one that has no target.
fn reloaded_tree(endpoint_permits: usize) -> FakeTree {
    let mut tree = FakeTree::new(endpoint_permits);
    tree.children.insert(TARGET.to_string(), Vec::new());
    for name in ["same", "grown", "touched", "rewritten"] {
        tree.put_cached(&format!("{TARGET}/{name}"), 10, 5);
    }
    tree.put(&format!("{SOURCE}/same"), 10, 5);
    tree.put(&format!("{SOURCE}/grown"), 11, 6);
    tree.put(&format!("{SOURCE}/new"), 12, 6);
    // Equal length, different listed mtime: only a fresh status can tell.
    tree.put(&format!("{SOURCE}/touched"), 10, 7);
    tree.put(&format!("{SOURCE}/rewritten"), 10, 8);
    let touched = format!("{SOURCE}/touched");
    tree.current.insert(touched.clone(), file(&touched, 10, 5));
    let rewritten = format!("{SOURCE}/rewritten");
    tree.current
        .insert(rewritten.clone(), file(&rewritten, 10, 8));
    tree.mkdir(&format!("{SOURCE}/sub"));
    tree.put(&format!("{SOURCE}/sub/x"), 13, 6);
    tree.mkdir(&format!("{TARGET}/sub"));
    tree.put_cached(&format!("{TARGET}/sub/x"), 13, 6);
    tree.mkdir(&format!("{SOURCE}/fresh"));
    tree.put(&format!("{SOURCE}/fresh/y"), 14, 6);
    tree
}

#[tokio::test(start_paused = true)]
async fn incremental_load_skips_unchanged_files_and_refreshes_stale_candidates() {
    let tree = reloaded_tree(64);

    let planned = walk(&tree, true, usize::MAX, 8, None).await.unwrap();

    let expected: BTreeSet<_> = ["grown", "new", "rewritten", "fresh/y"]
        .iter()
        .map(|name| (format!("{SOURCE}/{name}"), format!("{TARGET}/{name}")))
        .collect();
    assert_eq!(planned_pairs(&planned), expected);
    assert_eq!(planned.total_size, 11 + 12 + 10 + 14);
    // `same`, `touched` after its refresh, and `sub/x` through the listing of
    // its existing target directory.
    assert_eq!((planned.skipped_files, planned.skipped_size), (3, 33));
    assert_eq!(tree.status_calls.load(Ordering::SeqCst), 2);
}

#[tokio::test(start_paused = true)]
async fn status_refresh_does_not_wait_for_a_permit_under_its_own_listing() {
    // One permit for the whole endpoint: a refresh issued while the listing
    // that found the file is still open could never get it.
    let tree = reloaded_tree(1);

    let planned = tokio::time::timeout(LIST_LATENCY * 100, walk(&tree, true, usize::MAX, 1, None))
        .await
        .expect("the walk waits for a permit it already holds")
        .unwrap();

    assert_eq!(planned.tasks.len(), 4);
    assert_eq!(tree.status_calls.load(Ordering::SeqCst), 2);
}

#[tokio::test(start_paused = true)]
async fn file_over_a_target_directory_fails_the_plan() {
    let mut tree = FakeTree::new(64);
    tree.children.insert(TARGET.to_string(), Vec::new());
    tree.put(&format!("{SOURCE}/a"), 10, 5);
    tree.mkdir(&format!("{TARGET}/a"));

    let err = walk(&tree, true, usize::MAX, 8, None).await.err().unwrap();

    assert!(
        err.to_string()
            .contains("/data/a is a directory; refusing to overwrite directory with file"),
        "{err}"
    );
}

#[tokio::test(start_paused = true)]
async fn single_file_root_is_planned_or_skipped_without_a_listing() {
    let tree = FakeTree::new(64);
    let job = job(TransferKind::Load);
    let source_path = format!("{SOURCE}/model.bin");
    let target_path = format!("{TARGET}/model.bin");
    let source = Path::from_str(&source_path).unwrap();
    let target = Path::from_str(&target_path).unwrap();
    let walk = || TreeWalk::new(&tree, &job, &source, &target, true, usize::MAX, 8);

    let planned = walk()
        .run(file(&source_path, 42, 5), None, None)
        .await
        .unwrap();
    assert_eq!(
        planned_pairs(&planned),
        BTreeSet::from([(source_path.clone(), target_path.clone())])
    );
    assert_eq!(planned.total_size, 42);

    let loaded = cached(&target_path, 42, 5);
    let planned = walk()
        .run(file(&source_path, 42, 5), Some(loaded), None)
        .await
        .unwrap();
    assert!(planned.tasks.is_empty());
    assert_eq!((planned.skipped_files, planned.skipped_size), (1, 42));
    assert_eq!(tree.started(), 0);

    // Batch planning already fetched this immutable file's status. A stale
    // cache entry must produce one copy without another UFS status request.
    let mut batch_walk = walk();
    batch_walk.refresh_stale_sources = false;
    let planned = batch_walk
        .run(
            file(&source_path, 42, 5),
            Some(cached(&target_path, 42, 4)),
            None,
        )
        .await
        .unwrap();
    assert_eq!(
        planned_pairs(&planned),
        BTreeSet::from([(source_path, target_path)])
    );
    assert_eq!(tree.status_calls.load(Ordering::SeqCst), 0);
}

#[test]
fn ufs_listing_keeps_its_endpoint_permit_until_it_is_dropped() {
    let dir = std::env::temp_dir().join(format!("curvine-planner-walk-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::write(dir.join("a"), b"a").unwrap();
    std::fs::write(dir.join("b"), b"b").unwrap();
    let mount = MountInfo {
        ufs_path: format!("file://{}", dir.display()),
        ..Default::default()
    };
    let path = Path::from_str(&mount.ufs_path).unwrap();

    let conf = ClusterConf::default();
    let rt = Arc::new(AsyncRuntime::single());
    let fs = CurvineFileSystem::with_rt(conf.clone(), rt.clone()).unwrap();
    let context = PlannerContext::new(
        fs.clone(),
        Arc::new(UfsFactory::with_rt(&conf.client, rt.clone())),
        ClusterMetadataCache::new(fs),
        conf.client.clone(),
        10,
        1,
        LoadTransferDefaults::from_job(&conf.job),
    );

    let listed = rt.block_on(async {
        let first = context.list_stream(&path, &mount).await.unwrap();
        let mut second = Box::pin(context.list_stream(&path, &mount));
        assert!(futures::poll!(second.as_mut()).is_pending());
        drop(first);
        second.await.unwrap().collect_vec().await.unwrap()
    });
    std::fs::remove_dir_all(&dir).unwrap();

    assert_eq!(listed.len(), 2);
}
