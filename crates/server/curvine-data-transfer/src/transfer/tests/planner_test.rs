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

use curvine_config::{ClientConf, JobConf, LoadTransferDefaults};
use curvine_model::{
    FileStatus, MountInfo, StoragePolicy, StorageState, TransferCommand, TransferJobRecord,
    TransferKind, TransferProgress, TransferState,
};

use super::planner::{
    append_relative_path, needs_source_status_refresh, resolve_file_list_path, transfer_job_info,
    unchanged_load_target,
};

fn source_status(mtime: i64, len: i64) -> FileStatus {
    FileStatus {
        mtime,
        len,
        is_complete: true,
        ..Default::default()
    }
}

fn target_status(mtime: i64, len: i64) -> FileStatus {
    FileStatus {
        len,
        is_complete: true,
        storage_policy: StoragePolicy {
            ufs_mtime: mtime,
            state: StorageState::Both,
            ..Default::default()
        },
        ..Default::default()
    }
}

#[test]
fn unchanged_load_output_is_skipped_only_when_source_fingerprint_matches() {
    let source = source_status(10, 1024);
    let target = target_status(10, 1024);

    assert!(unchanged_load_target(&source, Some(&target)));
    assert!(!unchanged_load_target(
        &source_status(11, 1024),
        Some(&target)
    ));
    assert!(!unchanged_load_target(
        &source_status(10, 2048),
        Some(&target)
    ));
}

#[test]
fn incomplete_or_cv_missing_target_is_not_skipped() {
    let source = source_status(10, 1024);
    let mut incomplete = target_status(10, 1024);
    incomplete.is_complete = false;
    assert!(!unchanged_load_target(&source, Some(&incomplete)));

    let mut cv_missing = target_status(10, 1024);
    cv_missing.storage_policy.state = StorageState::Ufs;
    assert!(!unchanged_load_target(&source, Some(&cv_missing)));
}

#[test]
fn equal_size_timestamp_mismatch_refreshes_source_status_before_planning() {
    let target = target_status(10, 1024);

    assert!(needs_source_status_refresh(
        &source_status(11, 1024),
        Some(&target)
    ));
    assert!(!needs_source_status_refresh(
        &source_status(11, 2048),
        Some(&target)
    ));
}

#[test]
fn load_replicas_override_mount_and_service_defaults() {
    let mut command = TransferCommand {
        kind: TransferKind::Load,
        source_path: "s3://bucket/source".to_string(),
        target_path: "/target".to_string(),
        ..Default::default()
    };
    command.set_replicas(3);
    let job = TransferJobRecord {
        job_key: command.job_key(),
        job_id: "job-1".to_string(),
        run_id: 1,
        kind: TransferKind::Load,
        source_path: command.source_path.clone(),
        target_path: command.target_path.clone(),
        command_json: serde_json::to_string(&command).unwrap(),
        spec_version: 0,
        spec_blob: Vec::new(),
        mount_snapshot_json: "{}".to_string(),
        secret_ref_json: "{}".to_string(),
        cluster_snapshot_version: 0,
        cv_metadata_epoch: None,
        state: TransferState::Pending,
        owner: String::new(),
        lease_epoch: 0,
        lease_expire_at: 0,
        cancel_requested: false,
        summary: TransferProgress::default(),
        client_request_id: "request-1".to_string(),
        submitter: "test".to_string(),
        tenant: String::new(),
        created_at: 0,
        updated_at: 0,
    };
    let mount = MountInfo {
        replicas: Some(2),
        ..Default::default()
    };
    let client_conf = ClientConf {
        replicas: 1,
        ..Default::default()
    };

    assert_eq!(transfer_job_info(&job, &mount, &client_conf).replicas, 3);
}

#[test]
fn transfer_job_info_prefers_the_command_policy_over_the_mount() {
    // A cache load through a bind view submits the canonical target so it
    // shares the source's job key, but carries the view's policy on the
    // command; the planner must use it for the created inode.
    let mut command = TransferCommand {
        kind: TransferKind::Load,
        source_path: "s3://bucket/source".to_string(),
        target_path: "/target".to_string(),
        ..Default::default()
    };
    command.apply_mount_policy(&MountInfo {
        ttl_ms: 3_600_000,
        ttl_action: curvine_model::TtlAction::Free,
        block_size: Some(8 * 1024 * 1024),
        replicas: Some(3),
        storage_type: Some(curvine_model::StorageType::Ssd),
        ..Default::default()
    });
    let job = TransferJobRecord {
        job_key: command.job_key(),
        job_id: "job-1".to_string(),
        run_id: 1,
        kind: TransferKind::Load,
        source_path: command.source_path.clone(),
        target_path: command.target_path.clone(),
        command_json: serde_json::to_string(&command).unwrap(),
        spec_version: 0,
        spec_blob: Vec::new(),
        mount_snapshot_json: "{}".to_string(),
        secret_ref_json: "{}".to_string(),
        cluster_snapshot_version: 0,
        cv_metadata_epoch: None,
        state: TransferState::Pending,
        owner: String::new(),
        lease_epoch: 0,
        lease_expire_at: 0,
        cancel_requested: false,
        summary: TransferProgress::default(),
        client_request_id: "request-1".to_string(),
        submitter: "test".to_string(),
        tenant: String::new(),
        created_at: 0,
        updated_at: 0,
    };
    // The source mount the service resolved has different policy values.
    let mount = MountInfo {
        ttl_ms: 0,
        ttl_action: curvine_model::TtlAction::Delete,
        block_size: Some(64 * 1024 * 1024),
        replicas: Some(1),
        storage_type: Some(curvine_model::StorageType::Disk),
        ..Default::default()
    };

    let info = transfer_job_info(&job, &mount, &ClientConf::default());
    assert_eq!(info.ttl_ms, 3_600_000);
    assert_eq!(info.ttl_action, curvine_model::TtlAction::Free);
    assert_eq!(info.block_size, 8 * 1024 * 1024);
    assert_eq!(info.replicas, 3);
    assert_eq!(info.storage_type, curvine_model::StorageType::Ssd);
}

#[test]
fn transfer_jobs_carry_the_configured_transfer_tuning() {
    // The transfer service plans its own jobs, so the `[job]` tuning has to be
    // injected here as well; without it these loads keep reading objects with
    // opendal's 1 MiB / 4 range defaults.
    let command = TransferCommand {
        kind: TransferKind::Load,
        source_path: "s3://bucket/source".to_string(),
        target_path: "/target".to_string(),
        ..Default::default()
    };
    let job = TransferJobRecord {
        job_key: command.job_key(),
        job_id: "job-1".to_string(),
        run_id: 1,
        kind: TransferKind::Load,
        source_path: command.source_path.clone(),
        target_path: command.target_path.clone(),
        command_json: serde_json::to_string(&command).unwrap(),
        mount_snapshot_json: "{}".to_string(),
        secret_ref_json: "{}".to_string(),
        cluster_snapshot_version: 0,
        cv_metadata_epoch: None,
        state: TransferState::Pending,
        owner: String::new(),
        lease_epoch: 0,
        lease_expire_at: 0,
        cancel_requested: false,
        summary: TransferProgress::default(),
        client_request_id: "request-1".to_string(),
        submitter: "test".to_string(),
        tenant: String::new(),
        spec_version: 0,
        spec_blob: Vec::new(),
        created_at: 0,
        updated_at: 0,
    };

    let mut mount = MountInfo::default();
    let defaults = LoadTransferDefaults::from_job(&JobConf::default());
    defaults.apply(&mut mount.properties);

    let info = transfer_job_info(&job, &mount, &ClientConf::default());
    for key in [
        LoadTransferDefaults::PARALLEL_STREAMS,
        LoadTransferDefaults::MIN_BYTES_PER_STREAM,
        LoadTransferDefaults::READ_CHUNK_SIZE,
        LoadTransferDefaults::READ_CONCURRENT,
    ] {
        assert!(
            info.mount_info.properties.contains_key(key),
            "task info must carry {}",
            key
        );
    }
}

#[test]
fn file_list_relative_entries_resolve_against_the_source_root() {
    use crate::transfer::service::reject_relative_segments;
    use curvine_fs_api::Path;

    let root = Path::from_str("s3://bucket/dir").unwrap();
    assert_eq!(
        resolve_file_list_path(&root, "a.parquet")
            .unwrap()
            .full_path(),
        "s3://bucket/dir/a.parquet"
    );
    assert_eq!(
        resolve_file_list_path(&root, "/sub/a.parquet")
            .unwrap()
            .full_path(),
        "s3://bucket/dir/sub/a.parquet"
    );
    assert_eq!(
        resolve_file_list_path(&root, "s3://other/a")
            .unwrap()
            .full_path(),
        "s3://other/a"
    );
    assert!(
        reject_relative_segments(&resolve_file_list_path(&root, "../other/a").unwrap()).is_err()
    );
    assert!(reject_relative_segments(&resolve_file_list_path(&root, "./a").unwrap()).is_err());
}

#[test]
fn file_list_paths_must_be_under_the_source_root() {
    use curvine_fs_api::Path;

    let root = Path::from_str("s3://bucket/dir").unwrap();
    let target = Path::from_str("/data/dir").unwrap();
    let file = Path::from_str("s3://bucket/dir/a").unwrap();
    assert_eq!(
        append_relative_path(&root, &target, &file)
            .unwrap()
            .full_path(),
        "/data/dir/a"
    );

    // A sibling with the root as a string prefix is not a child.
    let sibling = Path::from_str("s3://bucket/dir2/a").unwrap();
    assert!(append_relative_path(&root, &target, &sibling).is_err());

    let slash_root = Path::from_str("/").unwrap();
    let absolute = Path::from_str("/a").unwrap();
    assert_eq!(
        append_relative_path(&slash_root, &target, &absolute)
            .unwrap()
            .full_path(),
        "/data/dir/a"
    );
}
