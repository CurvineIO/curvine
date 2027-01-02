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

//! Cluster-wide adaptive concurrency, end to end on a MiniCluster: three
//! workers sync with the controller in the embedded transfer service, and a
//! load job and a mount resync that loads its entries run under a budget of
//! one file.

#![recursion_limit = "256"]

use curvine_client::unified::{UfsFileSystem, UnifiedFileSystem};
use curvine_fs_api::{FileSystem, Path, Writer};
use curvine_model::{MountOptionsBuilder, TransferCommand, TransferKind, TransferState, WriteType};
use curvine_proto::{SetTransferConcurrencyTargetRequest, TransferConcurrencyRequest};
use curvine_runtime::runtime::{AsyncRuntime, RpcRuntime};
use curvine_tests::Testing;
use curvine_transfer_client::TransferClient;
use std::future::Future;
use std::sync::Arc;
use std::time::{Duration, Instant};

const FILES: usize = 12;
const FILE_LEN: usize = 2 * 1024 * 1024;

async fn wait_for<F, Fut>(what: &str, timeout: Duration, mut check: F)
where
    F: FnMut() -> Fut,
    Fut: Future<Output = bool>,
{
    let deadline = Instant::now() + timeout;
    while !check().await {
        assert!(Instant::now() < deadline, "timed out waiting for {what}");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

async fn mount_with_files(
    fs: &UnifiedFileSystem,
    ufs_base: &str,
    dir: &str,
    write_type: WriteType,
) -> (Path, Path) {
    let ufs_dir = Path::from_str(format!("{ufs_base}/{dir}")).unwrap();
    let cv_dir = Path::from_str(format!("/{dir}")).unwrap();
    // A local directory stands in for the object store. Naming an egress
    // group puts its tasks under the cluster-wide budget all the same.
    let opts = MountOptionsBuilder::new()
        .write_type(write_type)
        .add_property("transfer.egress_group", "default")
        .build();
    let ufs = UfsFileSystem::new(&ufs_dir, opts.add_properties.clone(), None).unwrap();
    ufs.mkdir(&ufs_dir, true).await.unwrap();
    let data = vec![7u8; FILE_LEN];
    for index in 0..FILES {
        let path = Path::from_str(format!("{}/file-{index:02}", ufs_dir.full_path())).unwrap();
        let mut writer = ufs.create(&path, true).await.unwrap();
        writer.write(&data).await.unwrap();
        writer.complete().await.unwrap();
    }
    fs.mount(&ufs_dir, &cv_dir, opts).await.unwrap();
    (ufs_dir, cv_dir)
}

/// Submit `command` to a paused controller, check that nothing of it runs,
/// then resume and check that every file under `cv_dir` is loaded. Returns
/// the most the service reported in flight above the workers' quotas while
/// the job ran.
async fn held_while_paused_then_loaded(
    transfer: &TransferClient,
    fs: &UnifiedFileSystem,
    command: TransferCommand,
    cv_dir: &Path,
) -> i64 {
    let set_paused = |paused| async move {
        transfer
            .concurrency(TransferConcurrencyRequest {
                paused: Some(paused),
                ..Default::default()
            })
            .await
            .unwrap()
    };

    // Paused: the job is planned but nothing is dispatched.
    assert_eq!(set_paused(true).await.paused, Some(true));
    let job = transfer.submit(command).await.unwrap();
    tokio::time::sleep(Duration::from_secs(2)).await;
    let held = transfer.status_summary(&job.job_id).await.unwrap();
    assert!(
        !TransferState::from(held.state).is_terminal(),
        "a paused controller must hold the job, got {:?}",
        TransferState::from(held.state)
    );
    assert_eq!(held.progress.loaded_size, 0);
    let status = transfer
        .concurrency(TransferConcurrencyRequest::default())
        .await
        .unwrap();
    assert_eq!(status.used_bytes, Some(0));

    // Resumed: it completes. That the budget of one file is kept while it
    // runs is what the unit tests of the controller, the scheduler and the
    // worker's gates check; twelve local 2 MiB copies are over too quickly
    // to observe from here. What the service reports over the quotas is
    // observed.
    assert_eq!(set_paused(false).await.paused, Some(false));
    let deadline = Instant::now() + Duration::from_secs(120);
    let mut overshoot = 0;
    loop {
        let status = transfer
            .concurrency(TransferConcurrencyRequest::default())
            .await
            .unwrap();
        overshoot = overshoot.max(
            status
                .overshoot_bytes
                .expect("the service reports the overshoot"),
        );
        let job = transfer.status_summary(&job.job_id).await.unwrap();
        let state = TransferState::from(job.state);
        if state.is_terminal() {
            assert_eq!(state, TransferState::Completed);
            break;
        }
        assert!(Instant::now() < deadline, "the job did not finish");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    for index in 0..FILES {
        let path = Path::from_str(format!("{}/file-{index:02}", cv_dir.full_path())).unwrap();
        let file = fs.cv().get_status(&path).await.unwrap();
        assert_eq!(file.len, FILE_LEN as i64);
        assert!(file.is_complete);
    }
    overshoot
}

fn load_command(source: &Path, target: &Path) -> TransferCommand {
    TransferCommand {
        kind: TransferKind::Load,
        source_path: source.clone_uri(),
        target_path: target.clone_uri(),
        client_request_id: TransferCommand::default_client_request_id(
            TransferKind::Load,
            source.clone_uri(),
            target.clone_uri(),
        ),
        submitter: "transfer-concurrency-test".to_string(),
        tenant: String::new(),
        options: Default::default(),
        files: Vec::new(),
    }
}

#[test]
fn loads_run_under_the_cluster_wide_budget() {
    let testing = Testing::builder()
        .workers(3)
        .mutate_conf(|conf| {
            let adaptive = &mut conf.transfer.global_adaptive_concurrency;
            adaptive.enabled = true;
            // One file's worth of budget: the cluster loads one file at a time.
            adaptive.inflight_bytes_range_str = "2MB..2MB".to_string();
            adaptive.sync_interval_str = "100ms".to_string();
            adaptive.probe_window_str = "1s".to_string();
            adaptive.quota_ttl_str = "2s".to_string();
        })
        .build()
        .unwrap();
    let ufs_base = testing.ufs_path.clone();
    let _cluster = testing.start_cluster().unwrap();
    let rt = Arc::new(AsyncRuntime::single());
    let fs = testing.get_unified_fs_with_rt(rt.clone()).unwrap();
    let conf = testing.get_active_cluster_conf().unwrap();
    let transfer = TransferClient::with_rt(&conf, rt.clone()).unwrap();

    rt.block_on(async move {
        let read = TransferConcurrencyRequest::default;

        // Every worker finds the controller on its own.
        wait_for(
            "3 workers in the ledger",
            Duration::from_secs(30),
            || async {
                transfer
                    .concurrency(read())
                    .await
                    .is_ok_and(|status| status.workers == Some(3))
            },
        )
        .await;
        let status = transfer.concurrency(read()).await.unwrap();
        assert_eq!(status.enabled, Some(true));
        assert_eq!(status.target_bytes, Some(FILE_LEN as i64));
        assert_eq!(status.conflict, Some(false));

        let (ufs_dir, cv_dir) =
            mount_with_files(&fs, &ufs_base, "gac_load", WriteType::CacheMode).await;
        let over_load =
            held_while_paused_then_loaded(&transfer, &fs, load_command(&ufs_dir, &cv_dir), &cv_dir)
                .await;

        // A mount resync that loads the entries it creates copies the same
        // data, so the budget holds it the same way.
        let (ufs_dir, cv_dir) =
            mount_with_files(&fs, &ufs_base, "gac_resync", WriteType::FsMode).await;
        let resync =
            TransferCommand::resync(ufs_dir.clone_uri(), cv_dir.clone_uri(), false, "test")
                .with_load(true);
        let over_resync = held_while_paused_then_loaded(&transfer, &fs, resync, &cv_dir).await;

        // The budget is best effort: a quota moves on to a worker whose
        // tasks have waited, and the file its previous holder was copying
        // is not preempted. But a file only starts under a quota, and no
        // quota is larger than the budget of one file, so none of the three
        // workers is ever more than one file over what it may hold.
        let over = over_load.max(over_resync);
        assert!(
            over <= 3 * FILE_LEN as i64,
            "the workers were {over} bytes over their quotas"
        );
        // Nothing runs any more, and nothing is over.
        wait_for(
            "no overshoot once the jobs are done",
            Duration::from_secs(10),
            || async {
                transfer
                    .concurrency(read())
                    .await
                    .is_ok_and(|status| status.overshoot_bytes == Some(0))
            },
        )
        .await;

        let status = transfer.concurrency(read()).await.unwrap();
        assert_eq!(status.paused, Some(false));
        assert_eq!(status.workers, Some(3));

        // Limits change at runtime.
        let updated = transfer
            .concurrency(TransferConcurrencyRequest {
                max_connections: Some(7),
                ..Default::default()
            })
            .await
            .unwrap();
        assert_eq!(updated.max_connections, Some(7));

        // So do both ends of the budget range, which started as 2MB..2MB.
        let megabyte = 1024 * 1024;
        let widened = transfer
            .concurrency(TransferConcurrencyRequest {
                min_inflight_bytes: Some(megabyte),
                max_inflight_bytes: Some(8 * megabyte),
                ..Default::default()
            })
            .await
            .unwrap();
        assert_eq!(widened.min_inflight_bytes, Some(megabyte));
        assert_eq!(widened.max_inflight_bytes, Some(8 * megabyte));
        assert_eq!(widened.target_bytes, Some(FILE_LEN as i64));
        let impossible = transfer
            .concurrency(TransferConcurrencyRequest {
                min_inflight_bytes: Some(16 * megabyte),
                ..Default::default()
            })
            .await
            .unwrap_err();
        assert!(
            impossible.to_string().contains("0 < min <= max"),
            "{impossible}"
        );

        // The budget itself is set through a request of its own, which
        // answers with the status.
        let set_target = |target_bytes| {
            transfer.set_concurrency_target(SetTransferConcurrencyTargetRequest { target_bytes })
        };
        let status = set_target(Some(4 * megabyte))
            .await
            .unwrap()
            .status
            .unwrap();
        assert_eq!(status.enabled, Some(true));
        assert_eq!(status.target_bytes, Some(4 * megabyte));
        assert_eq!(status.workers, Some(3));
        let outside = set_target(Some(16 * megabyte)).await.unwrap_err();
        assert!(
            outside.to_string().contains("outside the budget range"),
            "{outside}"
        );
        let missing = set_target(None).await.unwrap_err();
        assert!(
            missing.to_string().contains("missing target_bytes"),
            "{missing}"
        );
    });
}
