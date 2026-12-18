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

use crate::proto::*;
use crate::state::*;
use crate::worker_info::TransferWorkerCapabilities;
use crate::{FsResult, TransferKind};
use curvine_core_error::{err_box, try_err, CommonResult};
use curvine_sys::version::ComponentVersion;
use prost::bytes::BytesMut;
use prost::Message;
use std::fmt::Debug;

pub struct ProtoUtils;

impl ProtoUtils {
    pub fn storage_info_to_pb(item: StorageInfo) -> StorageInfoProto {
        StorageInfoProto {
            dir_id: item.dir_id,
            storage_id: item.storage_id,
            failed: item.failed,
            capacity: item.capacity,
            fs_used: item.fs_used,
            non_fs_used: item.non_fs_used,
            available: item.available,
            reserved_bytes: item.reserved_bytes,
            storage_type: item.storage_type.into(),
            block_num: item.block_num,
            dir_path: item.dir_path,
        }
    }

    pub fn storage_info_from_pb(item: StorageInfoProto) -> StorageInfo {
        StorageInfo {
            dir_id: item.dir_id,
            storage_id: item.storage_id,
            failed: item.failed,
            capacity: item.capacity,
            fs_used: item.fs_used,
            non_fs_used: item.non_fs_used,
            available: item.available,
            reserved_bytes: item.reserved_bytes,
            storage_type: StorageType::from(item.storage_type),
            block_num: item.block_num,
            dir_path: item.dir_path,
        }
    }

    pub fn worker_address_to_pb(addr: &WorkerAddress) -> WorkerAddressProto {
        WorkerAddressProto {
            worker_id: addr.worker_id.to_owned(),
            hostname: addr.hostname.to_owned(),
            ip_addr: addr.ip_addr.to_owned(),
            rpc_port: addr.rpc_port,
            web_port: addr.web_port,
        }
    }

    pub fn worker_address_from_pb(addr: &WorkerAddressProto) -> WorkerAddress {
        WorkerAddress {
            worker_id: addr.worker_id.to_owned(),
            hostname: addr.hostname.to_owned(),
            ip_addr: addr.ip_addr.to_owned(),
            rpc_port: addr.rpc_port,
            web_port: addr.web_port,
        }
    }

    pub fn storage_info_list_from_pb(list: Vec<StorageInfoProto>) -> Vec<StorageInfo> {
        let mut res = Vec::with_capacity(list.len());
        for item in list {
            let info = Self::storage_info_from_pb(item);
            res.push(info)
        }

        res
    }

    pub fn client_address_from_pb(addr: ClientAddressProto) -> ClientAddress {
        ClientAddress {
            client_name: addr.client_name,
            hostname: addr.hostname,
            ip_addr: addr.ip_addr,
            port: addr.port,
        }
    }

    pub fn client_address_to_pb(addr: ClientAddress) -> ClientAddressProto {
        ClientAddressProto {
            client_name: addr.client_name,
            hostname: addr.hostname,
            ip_addr: addr.ip_addr,
            port: addr.port,
        }
    }

    pub fn extend_block_from_pb(block: ExtendedBlockProto) -> ExtendedBlock {
        ExtendedBlock {
            id: block.id,
            len: block.block_size,
            storage_type: StorageType::from(block.storage_type),
            file_type: FileType::from(block.file_type),
            alloc_opts: block.alloc_opts.map(Self::file_alloc_opts_from_pb),
        }
    }

    pub fn extend_block_to_pb(block: ExtendedBlock) -> ExtendedBlockProto {
        ExtendedBlockProto {
            id: block.id,
            block_size: block.len,
            storage_type: block.storage_type.into(),
            file_type: block.file_type.into(),
            alloc_opts: block.alloc_opts.map(Self::file_alloc_opts_to_pb),
        }
    }

    pub fn block_location_from_pb(locations: BlockLocationProto) -> BlockLocation {
        BlockLocation {
            worker_id: locations.worker_id,
            storage_type: StorageType::from(locations.storage_type),
        }
    }

    pub fn block_location_to_pb(locations: BlockLocation) -> BlockLocationProto {
        BlockLocationProto {
            worker_id: locations.worker_id,
            storage_type: locations.storage_type.into(),
        }
    }

    pub fn commit_block_from_pb(block: CommitBlockProto) -> CommitBlock {
        let mut locations = vec![];
        for item in block.locations {
            locations.push(Self::block_location_from_pb(item))
        }

        CommitBlock {
            block_id: block.block_id,
            block_len: block.block_len,
            locations,
        }
    }

    pub fn commit_block_to_pb(block: CommitBlock) -> CommitBlockProto {
        let mut locations = vec![];
        for item in block.locations {
            locations.push(Self::block_location_to_pb(item))
        }

        CommitBlockProto {
            block_id: block.block_id,
            block_len: block.block_len,
            locations,
        }
    }

    pub fn located_block_to_pb(block: LocatedBlock) -> LocatedBlockProto {
        let b = Self::extend_block_to_pb(block.block);

        let locs: Vec<WorkerAddressProto> =
            block.locs.iter().map(Self::worker_address_to_pb).collect();

        LocatedBlockProto {
            block: b,
            offset: 0,
            locs,
            has_spdk: Some(block.has_spdk),
        }
    }

    pub fn located_block_from_pb(block: LocatedBlockProto) -> LocatedBlock {
        let locs = block
            .locs
            .iter()
            .map(Self::worker_address_from_pb)
            .collect();

        LocatedBlock {
            block: Self::extend_block_from_pb(block.block),
            locs,
            has_spdk: block.has_spdk.unwrap_or(false),
        }
    }

    pub fn encode<T: Message + Debug>(proto: T) -> CommonResult<BytesMut> {
        let mut bytes = BytesMut::with_capacity(proto.encoded_len());
        try_err!(proto.encode(&mut bytes));
        Ok(bytes)
    }

    pub fn storage_policy_to_pb(policy: StoragePolicy) -> StoragePolicyProto {
        StoragePolicyProto {
            storage_type: policy.storage_type.into(),
            ttl_ms: policy.ttl_ms,
            ttl_action: policy.ttl_action.into(),
            ufs_mtime: policy.ufs_mtime,
            state: policy.state as i32,
        }
    }

    pub fn storage_policy_from_pb(policy: StoragePolicyProto) -> StoragePolicy {
        StoragePolicy {
            storage_type: StorageType::from(policy.storage_type),
            ttl_ms: policy.ttl_ms,
            ttl_action: TtlAction::from(policy.ttl_action),
            ufs_mtime: policy.ufs_mtime,
            state: StorageState::from(policy.state as i8),
        }
    }

    pub fn file_status_to_pb(mut status: FileStatus) -> FileStatusProto {
        let has_ctime = status.x_attr.contains_key(INTERNAL_CTIME_XATTR);
        let ctime = status.ctime();
        // NUL cannot appear in a client xattr name, so every such key is
        // master-owned metadata (ctime, trash markers) and must not leak out.
        status.x_attr.retain(|key, _| !key.starts_with('\0'));
        FileStatusProto {
            id: status.id,
            path: status.path,
            name: status.name,
            is_dir: status.is_dir,
            mtime: status.mtime,
            atime: status.atime,
            children_num: status.children_num,
            is_complete: status.is_complete,
            len: status.len,
            replicas: status.replicas,
            block_size: status.block_size,
            file_type: status.file_type.into(),
            x_attr: status.x_attr,
            storage_policy: Self::storage_policy_to_pb(status.storage_policy),

            owner: status.owner,
            group: status.group,
            mode: status.mode,
            target: status.target,
            nlink: status.nlink,
            ctime: has_ctime.then_some(ctime),
        }
    }

    pub fn file_status_from_pb(status: FileStatusProto) -> FileStatus {
        let mut x_attr = status.x_attr;
        if let Some(ctime) = status.ctime {
            x_attr.insert(
                INTERNAL_CTIME_XATTR.to_string(),
                ctime.to_le_bytes().to_vec(),
            );
        }
        FileStatus {
            id: status.id,
            path: status.path,
            name: status.name,
            is_dir: status.is_dir,
            mtime: status.mtime,
            atime: status.atime,
            children_num: status.children_num,
            is_complete: status.is_complete,
            len: status.len,
            replicas: status.replicas,
            block_size: status.block_size,
            file_type: FileType::from(status.file_type),
            x_attr,
            storage_policy: Self::storage_policy_from_pb(status.storage_policy),
            owner: status.owner,
            group: status.group,
            mode: status.mode,
            nlink: status.nlink,
            target: status.target,
        }
    }

    pub fn file_blocks_to_pb(src: FileBlocks) -> FileBlocksProto {
        let block_locs: Vec<LocatedBlockProto> = src
            .block_locs
            .into_iter()
            .map(Self::located_block_to_pb)
            .collect();

        FileBlocksProto {
            status: Self::file_status_to_pb(src.status),
            block_locs,
        }
    }

    pub fn file_blocks_from_pb(src: FileBlocksProto) -> FileBlocks {
        let block_locs: Vec<LocatedBlock> = src
            .block_locs
            .into_iter()
            .map(Self::located_block_from_pb)
            .collect();

        FileBlocks {
            status: Self::file_status_from_pb(src.status),
            block_locs,
        }
    }

    pub fn file_block_details_to_pb(src: FileBlockDetails) -> GetFileBlockDetailsResponse {
        let blocks = src
            .blocks
            .into_iter()
            .map(|block| FileBlockDetailProto {
                block_id: block.block_id,
                block_size: block.len,
                offset: block.offset,
                replicas: block
                    .replicas
                    .into_iter()
                    .map(|replica| BlockReplicaDetailProto {
                        worker_id: replica.worker_id,
                        storage_type: replica.storage_type.into(),
                        address: replica.address.as_ref().map(Self::worker_address_to_pb),
                        state: Some(Self::worker_status_to_pb(replica.state) as i32),
                    })
                    .collect(),
            })
            .collect();

        GetFileBlockDetailsResponse {
            status: Self::file_status_to_pb(src.status),
            blocks,
        }
    }

    pub fn file_block_details_from_pb(src: GetFileBlockDetailsResponse) -> FileBlockDetails {
        let blocks = src
            .blocks
            .into_iter()
            .map(|block| FileBlockDetail {
                block_id: block.block_id,
                len: block.block_size,
                offset: block.offset,
                replicas: block
                    .replicas
                    .into_iter()
                    .map(|replica| BlockReplicaDetail {
                        worker_id: replica.worker_id,
                        storage_type: StorageType::from(replica.storage_type),
                        address: replica.address.as_ref().map(Self::worker_address_from_pb),
                        state: Self::worker_status_from_pb(replica.state),
                    })
                    .collect(),
            })
            .collect();

        FileBlockDetails {
            status: Self::file_status_from_pb(src.status),
            blocks,
        }
    }

    fn worker_status_to_pb(src: WorkerStatus) -> WorkerStatusProto {
        match src {
            WorkerStatus::Unknown => WorkerStatusProto::WorkerStatusUnknown,
            WorkerStatus::Live => WorkerStatusProto::WorkerStatusLive,
            WorkerStatus::Blacklist => WorkerStatusProto::WorkerStatusBlacklist,
            WorkerStatus::Decommission => WorkerStatusProto::WorkerStatusDecommission,
            WorkerStatus::Lost => WorkerStatusProto::WorkerStatusLost,
        }
    }

    fn worker_status_from_pb(src: Option<i32>) -> WorkerStatus {
        match src.unwrap_or(WorkerStatusProto::WorkerStatusUnknown as i32) {
            value if value == WorkerStatusProto::WorkerStatusLive as i32 => WorkerStatus::Live,
            value if value == WorkerStatusProto::WorkerStatusBlacklist as i32 => {
                WorkerStatus::Blacklist
            }
            value if value == WorkerStatusProto::WorkerStatusDecommission as i32 => {
                WorkerStatus::Decommission
            }
            value if value == WorkerStatusProto::WorkerStatusLost as i32 => WorkerStatus::Lost,
            _ => WorkerStatus::Unknown,
        }
    }

    pub fn filesystem_info_to_pb(src: FilesystemInfo) -> GetFilesystemInfoResponse {
        let mut pb = GetFilesystemInfoResponse {
            active_master: src.active_master,
            journal_nodes: src.journal_nodes,
            inode_dir_num: src.inode_dir_num,
            inode_file_num: src.inode_file_num,
            block_num: src.block_num,
            capacity: src.capacity,
            available: src.available,
            fs_used: src.fs_used,
            non_fs_used: src.non_fs_used,
            reserved_bytes: src.reserved_bytes,
            allocatable_capacity: Some(src.allocatable_capacity),
            allocatable_available: Some(src.allocatable_available),
            ..Default::default()
        };

        for item in src.live_workers {
            pb.live_workers.push(Self::worker_info_to_pb(item));
        }

        for item in src.blacklist_workers {
            pb.blacklist_workers.push(Self::worker_info_to_pb(item));
        }

        for item in src.decommission_workers {
            pb.decommission_workers.push(Self::worker_info_to_pb(item));
        }

        for item in src.lost_workers {
            pb.lost_workers.push(Self::worker_info_to_pb(item));
        }

        pb
    }

    /// Decode capabilities for both leader heartbeats and follower mirrors.
    pub fn transfer_capabilities_from_heartbeat(
        heartbeat: &WorkerHeartbeatRequest,
    ) -> TransferWorkerCapabilities {
        let task_submit = heartbeat.transfer_task_submit.unwrap_or(false);
        TransferWorkerCapabilities {
            task_submit,
            report_target: heartbeat.transfer_report_target.unwrap_or(false),
            query_task: heartbeat.transfer_query_task.unwrap_or(false),
            attempt_safe_output: heartbeat.transfer_attempt_safe_output.unwrap_or(false),
            source_read_plan: heartbeat.transfer_source_read_plan.unwrap_or(false),
            task_result: heartbeat.transfer_task_result.unwrap_or(false),
            task_types: Self::transfer_task_types_from_pb(
                task_submit,
                &heartbeat.transfer_task_types,
                heartbeat.transfer_task_types_explicit.unwrap_or(false),
            ),
        }
    }

    fn transfer_task_types_from_pb(
        task_submit: bool,
        codes: &[i32],
        explicit: bool,
    ) -> Vec<TransferKind> {
        if !task_submit {
            return Vec::new();
        }
        if codes.is_empty() && !explicit {
            return vec![TransferKind::Load, TransferKind::Export];
        }

        // The model's primitive conversion defaults unknown codes to Load.
        // Check the wire enum first so that unknown values never grant a capability.
        let mut types: Vec<_> = codes
            .iter()
            .filter_map(|&code| match TransferKindProto::from_i32(code)? {
                TransferKindProto::TransferLoad => Some(TransferKind::Load),
                TransferKindProto::TransferExport => Some(TransferKind::Export),
                TransferKindProto::TransferResync => Some(TransferKind::Resync),
            })
            .collect();
        types.sort_unstable_by_key(|kind| i32::from(*kind));
        types.dedup();
        types
    }

    pub fn worker_info_to_pb(src: WorkerInfo) -> WorkerInfoProto {
        let mut pb = WorkerInfoProto {
            address: ProtoUtils::worker_address_to_pb(&src.address),
            capacity: src.capacity,
            available: src.available,
            fs_used: src.fs_used,
            non_fs_used: src.non_fs_used,
            last_update: src.last_update,
            reserved_bytes: src.reserved_bytes,
            weight: Some(src.weight),
            worker_session_id: Some(src.worker_session_id),
            transfer_task_submit: Some(src.transfer_capabilities.task_submit),
            transfer_report_target: Some(src.transfer_capabilities.report_target),
            transfer_query_task: Some(src.transfer_capabilities.query_task),
            transfer_attempt_safe_output: Some(src.transfer_capabilities.attempt_safe_output),
            transfer_source_read_plan: Some(src.transfer_capabilities.source_read_plan),
            transfer_task_types_explicit: Some(true),
            transfer_task_result: Some(src.transfer_capabilities.task_result),
            transfer_task_types: src
                .transfer_capabilities
                .task_types
                .into_iter()
                .map(i32::from)
                .collect(),
            software_version: Some(src.software_version),
            startup_time_ms: Some(src.startup_time_ms),
            component_info: src.component_info,
            storage_map: Default::default(),
        };

        for item in src.storage_map {
            pb.storage_map
                .insert(item.0, Self::storage_info_to_pb(item.1));
        }

        pb
    }

    pub fn filesystem_info_from_pb(src: GetFilesystemInfoResponse) -> FilesystemInfo {
        FilesystemInfo {
            active_master: src.active_master,
            journal_nodes: src.journal_nodes,
            inode_dir_num: src.inode_dir_num,
            inode_file_num: src.inode_file_num,
            block_num: src.block_num,
            capacity: src.capacity,
            available: src.available,
            fs_used: src.fs_used,
            non_fs_used: src.non_fs_used,
            reserved_bytes: src.reserved_bytes,
            // Legacy masters omit the allocatable fields; fall back to the
            // aggregate capacity/available so statfs never regresses below the
            // pre-fix behavior (which summed all non-lost workers).
            allocatable_capacity: src.allocatable_capacity.unwrap_or(src.capacity),
            allocatable_available: src.allocatable_available.unwrap_or(src.available),
            live_workers: Self::worker_info_from_pb(src.live_workers),
            blacklist_workers: Self::worker_info_from_pb(src.blacklist_workers),
            decommission_workers: Self::worker_info_from_pb(src.decommission_workers),
            lost_workers: Self::worker_info_from_pb(src.lost_workers),
        }
    }

    /// Convert a structured component version into its wire representation for
    /// handshake metadata (component_info / compatibility payloads).
    pub fn component_version_to_pb(src: &ComponentVersion) -> ComponentInfoProto {
        ComponentInfoProto {
            component: Some(src.component.clone()),
            release_version: Some(src.release_version.clone()),
            git_commit: Some(src.git_commit.clone()),
            git_tag: Some(src.git_tag.clone()),
            git_branch: Some(src.git_branch.clone()),
            protocol_version: Some(src.protocol_version),
            min_protocol_version: Some(src.min_protocol_version),
            capabilities: src.capabilities.clone(),
        }
    }

    /// Build the default compatibility contract a master advertises during the
    /// GetFilesystemInfo handshake: the master's own version plus a lenient
    /// diagnose policy. Legacy peers without the field keep working untouched.
    pub fn default_master_compatibility_to_pb(
        src: &ComponentVersion,
    ) -> ServerCompatibilityInfoProto {
        ServerCompatibilityInfoProto {
            server: Self::component_version_to_pb(src),
            compatibility_mode: CompatibilityModeProto::Diagnose as i32,
            ..Default::default()
        }
    }

    /// Build the compatibility contract a server advertises from its own
    /// version and the configured compatibility policy. The advertised mode,
    /// minimum bounds and blocked versions mirror the policy so peers learn
    /// what the server accepts; the protocol version range stays a product
    /// contract carried by the server's own version.
    pub fn compatibility_to_pb(
        src: &ComponentVersion,
        policy: &crate::CompatibilityPolicy,
    ) -> ServerCompatibilityInfoProto {
        let mut pb = Self::default_master_compatibility_to_pb(src);
        pb.compatibility_mode = policy.mode.to_proto() as i32;
        pb.min_worker_version = policy.min_worker_version.as_ref().map(|v| v.to_string());
        pb.min_client_version = policy.min_client_version.as_ref().map(|v| v.to_string());
        pb.blocked_versions = policy
            .blocked_versions
            .iter()
            .map(|v| v.to_string())
            .collect();
        pb
    }

    pub fn worker_info_from_pb(workers: Vec<WorkerInfoProto>) -> Vec<WorkerInfo> {
        let mut vec = vec![];
        for info in workers {
            let mut worker_info = WorkerInfo {
                address: Self::worker_address_from_pb(&info.address),
                capacity: info.capacity,
                available: info.available,
                fs_used: info.fs_used,
                non_fs_used: info.non_fs_used,
                reserved_bytes: info.reserved_bytes,
                weight: info.weight.unwrap_or_else(WorkerInfo::default_weight),
                worker_session_id: info.worker_session_id.unwrap_or_default(),
                transfer_capabilities: TransferWorkerCapabilities {
                    task_submit: info.transfer_task_submit.unwrap_or(false),
                    report_target: info.transfer_report_target.unwrap_or(false),
                    query_task: info.transfer_query_task.unwrap_or(false),
                    attempt_safe_output: info.transfer_attempt_safe_output.unwrap_or(false),
                    source_read_plan: info.transfer_source_read_plan.unwrap_or(false),
                    task_result: info.transfer_task_result.unwrap_or(false),
                    task_types: Self::transfer_task_types_from_pb(
                        info.transfer_task_submit.unwrap_or(false),
                        &info.transfer_task_types,
                        info.transfer_task_types_explicit.unwrap_or(false),
                    ),
                },
                software_version: info.software_version.unwrap_or_default(),
                startup_time_ms: info.startup_time_ms.unwrap_or_default(),
                component_info: info.component_info,
                ..Default::default()
            };
            for (k, v) in info.storage_map {
                worker_info
                    .storage_map
                    .insert(k, Self::storage_info_from_pb(v));
            }
            vec.push(worker_info);
        }

        vec
    }

    pub fn worker_cmd_to_pb(cmds: Vec<WorkerCommand>) -> Vec<WorkerCommandProto> {
        let mut vec = vec![];
        for cmd in cmds {
            match cmd {
                WorkerCommand::DeleteBlock(cmd) => {
                    let pb_cmd = WorkerCommandProto {
                        delete_block: Some(DeleteBlockCmdProto { blocks: cmd.blocks }),
                    };
                    vec.push(pb_cmd)
                }
            }
        }

        vec
    }

    pub fn worker_cmd_from_pb(cmds: Vec<WorkerCommandProto>) -> Vec<WorkerCommand> {
        let mut vec = vec![];
        for cmd in cmds {
            if let Some(c) = cmd.delete_block {
                let my_cmd = WorkerCommand::DeleteBlock(DeleteBlockCmd { blocks: c.blocks });
                vec.push(my_cmd);
            }
        }
        vec
    }

    pub fn block_report_list_from_pb(list: BlockReportListRequest) -> BlockReportList {
        let mut dst = BlockReportList {
            cluster_id: list.cluster_id,
            worker_id: list.worker_id,
            full_report: list.full_report,
            total_len: list.total_len,
            report_id: list.report_id.unwrap_or(0),
            batch_index: list.batch_index,
            blocks: vec![],
        };
        for block in list.blocks {
            let dst_blocks = BlockReportInfo {
                id: block.id,
                status: BlockReportStatus::from(block.status),
                storage_type: StorageType::from(block.storage_type),
                block_size: block.block_size,
                corrupted: block.corrupted.unwrap_or(false),
            };
            dst.blocks.push(dst_blocks);
        }
        dst
    }

    pub fn set_attr_opts_to_pb(opts: SetAttrOpts) -> SetAttrOptsProto {
        SetAttrOptsProto {
            recursive: opts.recursive,
            replicas: opts.replicas,
            owner: opts.owner,
            group: opts.group,
            mode: opts.mode,
            atime: opts.atime,
            mtime: opts.mtime,
            ttl_ms: opts.ttl_ms,
            ttl_action: opts.ttl_action.map(|v| v as i32),
            add_x_attr: opts.add_x_attr,
            remove_x_attr: opts.remove_x_attr,
            ufs_mtime: opts.ufs_mtime,
        }
    }

    pub fn set_attr_opts_from_pb(opts: SetAttrOptsProto) -> SetAttrOpts {
        SetAttrOpts {
            recursive: opts.recursive,
            replicas: opts.replicas,
            owner: opts.owner,
            group: opts.group,
            mode: opts.mode,
            atime: opts.atime,
            mtime: opts.mtime,
            ttl_ms: opts.ttl_ms,
            ttl_action: opts.ttl_action.map(TtlAction::from),
            add_x_attr: opts.add_x_attr,
            remove_x_attr: opts.remove_x_attr,
            ufs_mtime: opts.ufs_mtime,
        }
    }

    pub fn create_opts_to_pb(
        opts: CreateFileOpts,
        client_name: impl Into<String>,
    ) -> CreateFileOptsProto {
        CreateFileOptsProto {
            create_flag: 0,
            create_parent: opts.create_parent,
            file_type: opts.file_type.into(),
            replicas: opts.replicas as i32,
            block_size: opts.block_size,
            x_attr: opts.x_attr,
            storage_policy: ProtoUtils::storage_policy_to_pb(opts.storage_policy),
            client_name: client_name.into(),
            mode: opts.mode,
            owner: opts.owner,
            group: opts.group,
            sync_ufs_meta: opts.sync_ufs_meta,
            ufs_len: opts.ufs_len,
            expected_ufs_mtime: opts.expected_ufs_mtime,
            expected_len: opts.expected_len,
        }
    }

    pub fn create_opts_from_pb(opts: CreateFileOptsProto) -> CreateFileOpts {
        CreateFileOpts {
            create_parent: opts.create_parent,
            file_type: FileType::from(opts.file_type),
            // Saturate instead of wrapping: `as u16` turns 65537 into a valid
            // 1 replica, while a clamped value stays out of range and is rejected.
            replicas: opts.replicas.clamp(0, u16::MAX as i32) as u16,
            block_size: opts.block_size,
            x_attr: opts.x_attr,
            storage_policy: ProtoUtils::storage_policy_from_pb(opts.storage_policy),
            mode: opts.mode,
            client_name: opts.client_name,
            owner: opts.owner,
            group: opts.group,
            sync_ufs_meta: opts.sync_ufs_meta,
            ufs_len: opts.ufs_len,
            expected_ufs_mtime: opts.expected_ufs_mtime,
            expected_len: opts.expected_len,
        }
    }

    pub fn mkdir_opts_to_pb(opts: MkdirOpts) -> MkdirOptsProto {
        MkdirOptsProto {
            create_parent: opts.create_parent,
            x_attr: opts.x_attr,
            storage_policy: ProtoUtils::storage_policy_to_pb(opts.storage_policy),
            mode: opts.mode,
            owner: opts.owner,
            group: opts.group,
        }
    }

    pub fn mkdir_opts_from_pb(opts: MkdirOptsProto) -> MkdirOpts {
        MkdirOpts {
            create_parent: opts.create_parent,
            x_attr: opts.x_attr,
            storage_policy: ProtoUtils::storage_policy_from_pb(opts.storage_policy),
            mode: opts.mode,
            owner: opts.owner,
            group: opts.group,
        }
    }

    pub fn list_options_from_pb(opts: ListOptionsProto) -> ListOptions {
        ListOptions {
            limit: opts.limit.map(|v| v as usize),
            start_after: opts.start_after,
        }
    }

    pub fn list_options_to_pb(opts: ListOptions) -> ListOptionsProto {
        ListOptionsProto {
            limit: opts.limit.map(|v| v as i32),
            start_after: opts.start_after,
        }
    }

    pub fn mount_info_to_pb(info: MountInfo) -> MountInfoProto {
        MountInfoProto {
            cv_path: info.cv_path,
            ufs_path: info.ufs_path,
            mount_id: info.mount_id,
            properties: info.properties,
            ttl_ms: info.ttl_ms,
            ttl_action: info.ttl_action.into(),
            read_verify_ufs: info.read_verify_ufs,
            storage_type: info.storage_type.map(|v| v.into()),
            block_size: info.block_size,
            replicas: info.replicas,
            write_type: info.write_type.into(),
            provider: info.provider.map(|v| v.into()),
            auto_cache: Some(info.auto_cache),
            access_mode: Some(info.access_mode.into()),
            write_cache: Some(info.write_cache),
            bind_of: info.bind_of,
            bind_sub_path: info.bind_sub_path,
        }
    }

    pub fn mount_info_from_pb(info: MountInfoProto) -> MountInfo {
        MountInfo {
            cv_path: info.cv_path,
            ufs_path: info.ufs_path,
            mount_id: info.mount_id,
            properties: info.properties,
            ttl_ms: info.ttl_ms,
            ttl_action: info.ttl_action.into(),
            read_verify_ufs: info.read_verify_ufs,
            storage_type: info.storage_type.map(|x| x.into()),
            block_size: info.block_size,
            replicas: info.replicas,
            write_type: WriteType::from(info.write_type),
            provider: info.provider.map(|x| x.into()),
            auto_cache: info.auto_cache.unwrap_or(true),
            access_mode: info.access_mode.map(AccessMode::from).unwrap_or_default(),
            write_cache: info.write_cache.unwrap_or(false),
            bind_of: info.bind_of,
            bind_sub_path: info.bind_sub_path,
        }
    }

    pub fn mount_options_to_pb(opts: MountOptions) -> MountOptionsProto {
        MountOptionsProto {
            update: opts.update,
            add_properties: opts.add_properties,
            ttl_ms: opts.ttl_ms,
            ttl_action: opts.ttl_action.map(|v| v.into()),
            read_verify_ufs: opts.read_verify_ufs,
            storage_type: opts.storage_type.map(|v| v.into()),
            block_size: opts.block_size,
            replicas: opts.replicas,
            remove_properties: opts.remove_properties,
            write_type: opts.write_type.into(),
            provider: opts.provider.map(|v| v.into()),
            auto_cache: opts.auto_cache,
            access_mode: opts.access_mode.map(|v| v.into()),
            write_cache: opts.write_cache,
            write_type_explicit: Some(opts.write_type_explicit),
        }
    }

    pub fn mount_options_from_pb(opts: MountOptionsProto) -> MountOptions {
        MountOptions {
            update: opts.update,
            add_properties: opts.add_properties,
            ttl_ms: opts.ttl_ms,
            ttl_action: opts.ttl_action.map(TtlAction::from),
            read_verify_ufs: opts.read_verify_ufs,
            storage_type: opts.storage_type.map(StorageType::from),
            block_size: opts.block_size,
            replicas: opts.replicas,
            remove_properties: opts.remove_properties,
            write_type: opts.write_type.into(),
            provider: opts.provider.map(Provider::from),
            auto_cache: opts.auto_cache,
            access_mode: opts.access_mode.map(AccessMode::from),
            write_cache: opts.write_cache,
            write_type_explicit: opts.write_type_explicit.unwrap_or(false),
        }
    }

    pub fn metrics_report_from_pb(report: Vec<MetricValueProto>) -> Vec<MetricValue> {
        report
            .into_iter()
            .map(|metric| MetricValue {
                metric_type: metric.metric_type.into(),
                name: metric.name,
                value: metric.value,
                tags: metric.tags,
            })
            .collect()
    }

    pub fn metrics_report_to_pb(report: Vec<MetricValue>) -> Vec<MetricValueProto> {
        report
            .into_iter()
            .map(|metric| MetricValueProto {
                metric_type: metric.metric_type.into(),
                name: metric.name,
                value: metric.value,
                tags: metric.tags,
            })
            .collect()
    }

    pub fn file_alloc_opts_to_pb(opts: FileAllocOpts) -> FileAllocOptsProto {
        FileAllocOptsProto {
            truncate: opts.truncate,
            off: opts.off,
            len: opts.len,
            mode: opts.mode.bits(),
        }
    }

    pub fn file_alloc_opts_from_pb(opts: FileAllocOptsProto) -> FileAllocOpts {
        FileAllocOpts {
            truncate: opts.truncate,
            off: opts.off,
            len: opts.len,
            mode: FileAllocMode::from_bits_truncate(opts.mode),
        }
    }

    pub fn ufs_replay_status_to_pb(status: UfsReplayStatus) -> UfsReplayStatusProto {
        UfsReplayStatusProto {
            applied: Some(status.applied),
            ufs_applied: Some(status.ufs_applied),
            stalled: Some(status.stalled),
            is_leader: Some(status.is_leader),
            skip_indexes: status.skip_indexes,
            failing: status.failing.map(|failing| UfsReplayFailingProto {
                index: Some(failing.index),
                failures: Some(failing.failures),
                failing_for_ms: Some(failing.failing_for_ms),
                error: Some(failing.error),
                ops: Self::ufs_replay_ops_to_pb(failing.ops),
            }),
        }
    }

    /// Reads the status carried by a UFS replay response.
    ///
    /// The fields are `optional` on the wire and the master sets all of them
    /// but `failing` and an op's `dst`. A status without one is refused rather
    /// than read as `0`, `false` or `""`: an operator acts on these values
    /// (`skip` takes the failing index), so a made-up one must never be shown.
    pub fn ufs_replay_status_from_pb(
        status: Option<UfsReplayStatusProto>,
    ) -> FsResult<UfsReplayStatus> {
        let status = Self::ufs_replay_field(status, "status")?;
        let applied = Self::ufs_replay_field(status.applied, "status.applied")?;
        let ufs_applied = Self::ufs_replay_field(status.ufs_applied, "status.ufs_applied")?;
        let failing = match status.failing {
            None => None,
            Some(failing) => Some(UfsReplayFailing {
                index: Self::ufs_replay_field(failing.index, "status.failing.index")?,
                failures: Self::ufs_replay_field(failing.failures, "status.failing.failures")?,
                failing_for_ms: Self::ufs_replay_field(
                    failing.failing_for_ms,
                    "status.failing.failing_for_ms",
                )?,
                error: Self::ufs_replay_field(failing.error, "status.failing.error")?,
                ops: Self::ufs_replay_ops_from_pb(
                    failing.ops,
                    "status.failing.ops.kind",
                    "status.failing.ops.path",
                )?,
            }),
        };
        Ok(UfsReplayStatus {
            applied,
            ufs_applied,
            pending: applied.saturating_sub(ufs_applied),
            stalled: Self::ufs_replay_field(status.stalled, "status.stalled")?,
            is_leader: Self::ufs_replay_field(status.is_leader, "status.is_leader")?,
            skip_indexes: status.skip_indexes,
            failing,
        })
    }

    fn ufs_replay_ops_to_pb(ops: Vec<UfsReplayOp>) -> Vec<UfsReplayOpProto> {
        ops.into_iter()
            .map(|op| UfsReplayOpProto {
                kind: Some(op.kind),
                path: Some(op.path),
                dst: op.dst,
            })
            .collect()
    }

    fn ufs_replay_ops_from_pb(
        ops: Vec<UfsReplayOpProto>,
        kind_field: &str,
        path_field: &str,
    ) -> FsResult<Vec<UfsReplayOp>> {
        ops.into_iter()
            .map(|op| {
                Ok(UfsReplayOp {
                    kind: Self::ufs_replay_field(op.kind, kind_field)?,
                    path: Self::ufs_replay_field(op.path, path_field)?,
                    dst: op.dst,
                })
            })
            .collect()
    }

    pub fn ufs_replay_skip_result_to_pb(result: UfsReplaySkipResult) -> UfsReplaySkipResponse {
        UfsReplaySkipResponse {
            status: Some(Self::ufs_replay_status_to_pb(result.status)),
            entries: result
                .entries
                .into_iter()
                .map(|entry| UfsReplayEntryProto {
                    index: Some(entry.index),
                    ops: Self::ufs_replay_ops_to_pb(entry.ops),
                    error: entry.error,
                })
                .collect(),
        }
    }

    /// Reads a skip response. `entries` is `repeated`, so a master that
    /// predates the field yields an empty list; an entry that is present has
    /// to carry its index and complete ops, like the status.
    pub fn ufs_replay_skip_result_from_pb(
        rep: UfsReplaySkipResponse,
    ) -> FsResult<UfsReplaySkipResult> {
        let entries = rep
            .entries
            .into_iter()
            .map(|entry| {
                Ok(UfsReplayEntry {
                    index: Self::ufs_replay_field(entry.index, "entries.index")?,
                    ops: Self::ufs_replay_ops_from_pb(
                        entry.ops,
                        "entries.ops.kind",
                        "entries.ops.path",
                    )?,
                    error: entry.error,
                })
            })
            .collect::<FsResult<Vec<_>>>()?;
        Ok(UfsReplaySkipResult {
            status: Self::ufs_replay_status_from_pb(rep.status)?,
            entries,
        })
    }

    pub fn ufs_replay_unskip_result_to_pb(
        result: UfsReplayUnskipResult,
    ) -> UfsReplayUnskipResponse {
        UfsReplayUnskipResponse {
            status: Some(Self::ufs_replay_status_to_pb(result.status)),
            withdrawn: result.withdrawn,
            not_registered: result.not_registered,
        }
    }

    pub fn ufs_replay_unskip_result_from_pb(
        rep: UfsReplayUnskipResponse,
    ) -> FsResult<UfsReplayUnskipResult> {
        Ok(UfsReplayUnskipResult {
            status: Self::ufs_replay_status_from_pb(rep.status)?,
            withdrawn: rep.withdrawn,
            not_registered: rep.not_registered,
        })
    }

    fn ufs_replay_field<T>(value: Option<T>, name: &str) -> FsResult<T> {
        match value {
            Some(value) => Ok(value),
            None => err_box!(
                "malformed UFS replay response from the master: field `{}` is missing",
                name
            ),
        }
    }

    pub fn file_lock_to_pb(lock: FileLock) -> FileLockProto {
        FileLockProto {
            client_id: lock.client_id,
            owner_id: lock.owner_id,
            pid: lock.pid,
            acquire_time: lock.acquire_time,
            lock_type: lock.lock_type as i32,
            lock_flags: lock.lock_flags as i32,
            start: lock.start,
            end: lock.end,
            session_owned: Some(lock.session_owned),
        }
    }

    pub fn file_lock_from_pb(lock: FileLockProto) -> FileLock {
        FileLock {
            client_id: lock.client_id,
            owner_id: lock.owner_id,
            pid: lock.pid,
            acquire_time: lock.acquire_time,
            lock_type: LockType::from(lock.lock_type as u8),
            lock_flags: LockFlags::from(lock.lock_flags as u8),
            start: lock.start,
            end: lock.end,
            session_owned: lock.session_owned.unwrap_or(false),
        }
    }

    pub fn free_res_from_pb(res: FreeResultProto) -> FreeResult {
        FreeResult {
            inodes: res.inodes,
            bytes: res.bytes,
            ..Default::default()
        }
    }

    pub fn free_res_to_pb(res: FreeResult) -> FreeResultProto {
        FreeResultProto {
            inodes: res.inodes,
            bytes: res.bytes,
        }
    }

    pub fn delete_res_from_pb(res: FreeResultProto) -> DeleteResult {
        Self::free_res_from_pb(res).into()
    }

    pub fn delete_res_to_pb(res: DeleteResult) -> FreeResultProto {
        Self::free_res_to_pb(res.into())
    }

    pub fn trash_entry_to_pb(src: TrashEntry) -> TrashEntryProto {
        let mut status = Self::file_status_to_pb(src.status);
        // Trash listings never expose user xattrs, and one entry carrying a
        // large metadata blob would otherwise consume the whole ListTrash
        // response budget (or even exceed the RPC frame limit).
        status.x_attr.clear();
        TrashEntryProto {
            path: src.path,
            origin: src.origin,
            delete_ms: src.delete_ms,
            status,
        }
    }

    pub fn trash_entry_from_pb(src: TrashEntryProto) -> TrashEntry {
        TrashEntry {
            path: src.path,
            origin: src.origin,
            delete_ms: src.delete_ms,
            status: Self::file_status_from_pb(src.status),
        }
    }

    pub fn restore_trash_res_to_pb(src: RestoreTrashResult) -> RestoreTrashResponse {
        RestoreTrashResponse {
            dst: src.dst,
            status: src.status.map(Self::file_status_to_pb),
        }
    }

    pub fn restore_trash_res_from_pb(src: RestoreTrashResponse) -> RestoreTrashResult {
        RestoreTrashResult {
            dst: src.dst,
            status: src.status.map(Self::file_status_from_pb),
        }
    }
}

#[cfg(test)]
mod tests {
    use crate::proto::{CompatibilityModeProto, WorkerHeartbeatRequest, WorkerInfoProto};
    use crate::state::{
        AccessMode, FileStatus, MountInfo, MountOptions, RestoreTrashResult, StorageInfo,
        TrashEntry, INTERNAL_CTIME_XATTR,
    };
    use crate::utils::ProtoUtils;
    use crate::{
        TransferKind, TransferWorkerCapabilities, UfsReplayEntry, UfsReplayFailing, UfsReplayOp,
        UfsReplaySkipResult, UfsReplayStatus, UfsReplayUnskipResult, WorkerInfo,
    };
    use curvine_sys::version::ComponentVersion;
    use prost::Message;
    use std::collections::HashMap;

    #[test]
    fn legacy_heartbeat_maps_to_load_and_export() {
        let heartbeat = WorkerHeartbeatRequest {
            transfer_task_submit: Some(true),
            ..Default::default()
        };
        let capabilities = ProtoUtils::transfer_capabilities_from_heartbeat(&heartbeat);
        assert_eq!(
            capabilities.task_types,
            vec![TransferKind::Load, TransferKind::Export]
        );
    }

    #[test]
    fn heartbeat_with_types_roundtrip() {
        let heartbeat = WorkerHeartbeatRequest {
            transfer_task_submit: Some(true),
            transfer_task_types: vec![TransferKind::Export as i32, TransferKind::Load as i32],
            ..Default::default()
        };
        let encoded = heartbeat.encode_to_vec();
        let decoded = WorkerHeartbeatRequest::decode(encoded.as_slice()).unwrap();
        let capabilities = ProtoUtils::transfer_capabilities_from_heartbeat(&decoded);
        assert_eq!(
            capabilities.task_types,
            vec![TransferKind::Load, TransferKind::Export]
        );
    }

    #[test]
    fn unknown_type_values_are_ignored() {
        let heartbeat = WorkerHeartbeatRequest {
            transfer_task_submit: Some(true),
            transfer_task_types: vec![999, TransferKind::Export as i32, -17],
            ..Default::default()
        };
        let capabilities = ProtoUtils::transfer_capabilities_from_heartbeat(&heartbeat);
        assert_eq!(capabilities.task_types, vec![TransferKind::Export]);
    }

    #[test]
    fn unknown_only_and_explicit_empty_capabilities_survive_snapshot_roundtrip() {
        for (codes, explicit) in [(vec![777], None), (vec![], Some(true))] {
            let heartbeat = WorkerHeartbeatRequest {
                transfer_task_submit: Some(true),
                transfer_task_types: codes,
                transfer_task_types_explicit: explicit,
                ..Default::default()
            };
            let worker = WorkerInfo {
                transfer_capabilities: ProtoUtils::transfer_capabilities_from_heartbeat(&heartbeat),
                ..Default::default()
            };
            assert!(worker.transfer_capabilities.task_types.is_empty());
            let pb = ProtoUtils::worker_info_to_pb(worker);
            let encoded = pb.encode_to_vec();
            let decoded = WorkerInfoProto::decode(encoded.as_slice()).unwrap();
            let workers = ProtoUtils::worker_info_from_pb(vec![decoded]);
            assert!(workers[0].transfer_capabilities.task_types.is_empty());
        }
    }

    #[test]
    fn disabled_task_submission_has_no_task_types() {
        let heartbeat = WorkerHeartbeatRequest {
            transfer_task_submit: Some(false),
            transfer_task_types: vec![TransferKind::Load as i32],
            ..Default::default()
        };
        let capabilities = ProtoUtils::transfer_capabilities_from_heartbeat(&heartbeat);
        assert!(capabilities.task_types.is_empty());
    }

    #[test]
    fn transfer_result_capability_roundtrips_and_defaults_to_false() {
        let mut heartbeat = WorkerHeartbeatRequest {
            transfer_task_submit: Some(true),
            transfer_report_target: Some(true),
            transfer_query_task: Some(true),
            transfer_attempt_safe_output: Some(true),
            transfer_source_read_plan: Some(true),
            ..Default::default()
        };
        for capability in [None, Some(false), Some(true)] {
            heartbeat.transfer_task_result = capability;
            let decoded =
                WorkerHeartbeatRequest::decode(heartbeat.encode_to_vec().as_slice()).unwrap();
            let mut worker = crate::WorkerInfo::new(crate::WorkerAddress::default(), 1);
            worker.transfer_capabilities =
                ProtoUtils::transfer_capabilities_from_heartbeat(&decoded);
            let mut proto = ProtoUtils::worker_info_to_pb(worker);
            assert_eq!(
                proto.transfer_task_result,
                Some(capability.unwrap_or(false))
            );
            // Simulate a pre-T12 master omitting the new field.
            if capability.is_none() {
                proto.transfer_task_result = None;
            }
            let decoded = ProtoUtils::worker_info_from_pb(vec![proto]);
            let capabilities = &decoded[0].transfer_capabilities;
            assert!(capabilities.supports_transfer());
            assert_eq!(capabilities.task_result, capability.unwrap_or(false));
        }
    }

    #[test]
    fn worker_info_task_types_roundtrip() {
        let mut worker = crate::WorkerInfo::new(crate::WorkerAddress::default(), 1);
        worker.transfer_capabilities =
            TransferWorkerCapabilities::with_task_types(vec![TransferKind::Load]);
        let proto = ProtoUtils::worker_info_to_pb(worker);
        let decoded = ProtoUtils::worker_info_from_pb(vec![proto]);
        assert_eq!(
            decoded[0].transfer_capabilities.task_types,
            vec![TransferKind::Load]
        );
    }

    #[test]
    fn storage_info_failed_round_trip() {
        let info = StorageInfo {
            dir_id: 3,
            storage_id: "v1-3".to_string(),
            failed: true,
            capacity: 1024,
            dir_path: "/data/3".to_string(),
            ..Default::default()
        };

        let pb = ProtoUtils::storage_info_to_pb(info.clone());
        assert!(pb.failed);

        let round_trip = ProtoUtils::storage_info_from_pb(pb);
        assert!(round_trip.failed, "failed state must reach the master");
        assert_eq!(round_trip.dir_id, info.dir_id);
    }

    #[test]
    fn test_mount_info_proto_round_trip_auto_cache_and_access_mode() {
        let info = MountInfo {
            cv_path: "/mnt".to_string(),
            ufs_path: "s3://bucket".to_string(),
            mount_id: 7,
            auto_cache: false,
            access_mode: AccessMode::ReadWrite,
            write_cache: true,
            ..Default::default()
        };

        let pb = ProtoUtils::mount_info_to_pb(info);
        let round_trip = ProtoUtils::mount_info_from_pb(pb);

        assert!(!round_trip.auto_cache);
        assert_eq!(round_trip.access_mode, AccessMode::ReadWrite);
        assert!(round_trip.write_cache);
    }

    #[test]
    fn test_mount_info_proto_carries_bind_sub_path() {
        let info = MountInfo {
            cv_path: "/view".to_string(),
            ufs_path: "s3://bucket/root/ds".to_string(),
            mount_id: 9,
            bind_of: Some(7),
            bind_sub_path: Some("ds".to_string()),
            ..Default::default()
        };

        let pb = ProtoUtils::mount_info_to_pb(info);
        assert_eq!(pb.bind_of, Some(7));
        assert_eq!(pb.bind_sub_path.as_deref(), Some("ds"));
        let round_trip = ProtoUtils::mount_info_from_pb(pb);
        assert_eq!(round_trip.bind_of, Some(7));
        assert_eq!(round_trip.bind_sub_path.as_deref(), Some("ds"));
    }

    #[test]
    fn test_mount_options_proto_round_trip_auto_cache_and_access_mode() {
        let opts = MountOptions::builder()
            .auto_cache(false)
            .access_mode(AccessMode::ReadWrite)
            .write_cache(true)
            .build();

        let pb = ProtoUtils::mount_options_to_pb(opts);
        let round_trip = ProtoUtils::mount_options_from_pb(pb);

        assert_eq!(round_trip.auto_cache, Some(false));
        assert_eq!(round_trip.access_mode, Some(AccessMode::ReadWrite));
        assert_eq!(round_trip.write_cache, Some(true));
    }

    #[test]
    fn test_mount_options_proto_round_trip_read_verify_ufs() {
        // An unspecified value must stay absent on the wire so an update keeps
        // the stored mount setting.
        let opts = MountOptions::builder().update(true).build();
        let pb = ProtoUtils::mount_options_to_pb(opts);
        assert_eq!(pb.read_verify_ufs, None);
        assert_eq!(ProtoUtils::mount_options_from_pb(pb).read_verify_ufs, None);

        for value in [true, false] {
            let opts = MountOptions::builder().read_verify_ufs(value).build();
            let pb = ProtoUtils::mount_options_to_pb(opts);
            assert_eq!(pb.read_verify_ufs, Some(value));
            assert_eq!(
                ProtoUtils::mount_options_from_pb(pb).read_verify_ufs,
                Some(value)
            );
        }
    }

    #[test]
    fn trash_entry_proto_round_trip() {
        let entry = TrashEntry {
            path: "/.Trash/123-7".to_string(),
            origin: "/data/a.log".to_string(),
            delete_ms: 123,
            status: FileStatus {
                id: 7,
                path: "/.Trash/123-7".to_string(),
                name: "123-7".to_string(),
                x_attr: HashMap::from([("user.meta".to_string(), vec![b'x'; 32])]),
                ..Default::default()
            },
        };

        let pb = ProtoUtils::trash_entry_to_pb(entry);
        assert_eq!(pb.path, "/.Trash/123-7");
        assert_eq!(pb.origin, "/data/a.log");
        assert_eq!(pb.delete_ms, 123);
        assert!(
            pb.status.x_attr.is_empty(),
            "trash listings must not carry user xattrs"
        );

        let round_trip = ProtoUtils::trash_entry_from_pb(pb);
        assert_eq!(round_trip.path, "/.Trash/123-7");
        assert_eq!(round_trip.origin, "/data/a.log");
        assert_eq!(round_trip.delete_ms, 123);
        assert_eq!(round_trip.status.id, 7);
        assert_eq!(round_trip.status.path, "/.Trash/123-7");
    }

    #[test]
    fn restore_trash_result_proto_round_trip() {
        let restored = RestoreTrashResult {
            dst: Some("/data/a.log".to_string()),
            status: Some(FileStatus {
                id: 7,
                path: "/data/a.log".to_string(),
                ..Default::default()
            }),
        };

        let pb = ProtoUtils::restore_trash_res_to_pb(restored);
        assert_eq!(pb.dst.as_deref(), Some("/data/a.log"));

        let round_trip = ProtoUtils::restore_trash_res_from_pb(pb);
        assert_eq!(round_trip.dst.as_deref(), Some("/data/a.log"));
        assert_eq!(round_trip.status.unwrap().id, 7);

        // Retry-cache hits carry neither field.
        let empty = ProtoUtils::restore_trash_res_from_pb(Default::default());
        assert!(empty.dst.is_none());
        assert!(empty.status.is_none());
    }

    #[test]
    fn file_status_proto_preserves_ctime_and_falls_back_for_legacy_peers() {
        let status = FileStatus {
            mtime: 1_000,
            x_attr: HashMap::from([(
                INTERNAL_CTIME_XATTR.to_string(),
                2_000_i64.to_le_bytes().to_vec(),
            )]),
            ..Default::default()
        };

        let mut pb = ProtoUtils::file_status_to_pb(status);
        assert_eq!(pb.ctime, Some(2_000));
        assert!(!pb.x_attr.contains_key(INTERNAL_CTIME_XATTR));
        assert_eq!(ProtoUtils::file_status_from_pb(pb.clone()).ctime(), 2_000);

        pb.ctime = None;
        assert_eq!(ProtoUtils::file_status_from_pb(pb).ctime(), 1_000);
    }

    #[test]
    fn file_status_proto_filters_all_internal_xattrs() {
        let status = FileStatus {
            x_attr: HashMap::from([
                ("user.visible".to_string(), b"v".to_vec()),
                ("\0curvine.trash.origin".to_string(), b"/a".to_vec()),
                (
                    "\0curvine.trash.delete_ms".to_string(),
                    1_i64.to_le_bytes().to_vec(),
                ),
            ]),
            ..Default::default()
        };

        let pb = ProtoUtils::file_status_to_pb(status);

        assert_eq!(pb.x_attr.len(), 1);
        assert!(pb.x_attr.contains_key("user.visible"));
    }

    #[test]
    fn file_status_proto_keeps_legacy_ctime_optional() {
        let status = FileStatus {
            mtime: 1_000,
            ..Default::default()
        };

        let pb = ProtoUtils::file_status_to_pb(status);
        assert_eq!(pb.ctime, None);

        let round_trip = ProtoUtils::file_status_from_pb(pb);
        assert_eq!(round_trip.ctime(), 1_000);
        assert!(!round_trip.x_attr.contains_key(INTERNAL_CTIME_XATTR));
    }

    #[test]
    fn component_version_to_pb_maps_all_fields() {
        let version = ComponentVersion {
            component: "master".to_string(),
            release_version: "0.4.0-alpha".to_string(),
            git_commit: "359fce7d982a15f09c3b4e0b2e62fee4229609dd".to_string(),
            git_tag: "v0.4.0-alpha".to_string(),
            git_branch: "main".to_string(),
            protocol_version: 1,
            min_protocol_version: 1,
            capabilities: vec!["transfer".to_string(), "batch-write".to_string()],
        };

        let pb = ProtoUtils::component_version_to_pb(&version);

        assert_eq!(pb.component.as_deref(), Some("master"));
        assert_eq!(pb.release_version.as_deref(), Some("0.4.0-alpha"));
        assert_eq!(
            pb.git_commit.as_deref(),
            Some("359fce7d982a15f09c3b4e0b2e62fee4229609dd")
        );
        assert_eq!(pb.git_tag.as_deref(), Some("v0.4.0-alpha"));
        assert_eq!(pb.git_branch.as_deref(), Some("main"));
        assert_eq!(pb.protocol_version, Some(1));
        assert_eq!(pb.min_protocol_version, Some(1));
        assert_eq!(
            pb.capabilities,
            vec!["transfer".to_string(), "batch-write".to_string()]
        );
    }

    #[test]
    fn default_master_compatibility_embeds_server_and_is_diagnose() {
        let version = ComponentVersion {
            component: "master".to_string(),
            release_version: "0.4.0-alpha".to_string(),
            git_commit: "abc".to_string(),
            git_tag: String::new(),
            git_branch: "main".to_string(),
            protocol_version: 1,
            min_protocol_version: 1,
            capabilities: vec![],
        };

        let pb = ProtoUtils::default_master_compatibility_to_pb(&version);

        assert_eq!(pb.server.component.as_deref(), Some("master"));
        assert_eq!(pb.server.release_version.as_deref(), Some("0.4.0-alpha"));
        assert_eq!(
            pb.compatibility_mode,
            CompatibilityModeProto::Diagnose as i32
        );
        assert!(pb.min_worker_version.is_none());
        assert!(pb.min_client_version.is_none());
        assert!(pb.blocked_versions.is_empty());
    }

    /// Quarantined round-trips; unknown values (older masters) decode as Writing.
    #[test]
    fn block_report_quarantined_status_round_trip_and_legacy_default() {
        use crate::proto::{BlockReportInfoProto, BlockReportListRequest, BlockReportStatusProto};
        use crate::{BlockReportStatus, StorageType};

        let info = |status: i32| BlockReportInfoProto {
            id: 7,
            status,
            block_size: 4096,
            storage_type: StorageType::SpdkDisk.into(),
            corrupted: None,
        };
        let list = |status: i32| BlockReportListRequest {
            cluster_id: "c".into(),
            worker_id: 1,
            full_report: false,
            total_len: 0,
            blocks: vec![info(status)],
            report_id: None,
            batch_index: None,
            worker_session_id: None,
        };

        let quarantined =
            ProtoUtils::block_report_list_from_pb(list(BlockReportStatusProto::Quarantined as i32));
        assert_eq!(quarantined.blocks[0].status, BlockReportStatus::Quarantined);
        assert_eq!(
            i32::from(BlockReportStatus::Quarantined),
            BlockReportStatusProto::Quarantined as i32
        );

        // num_enum default: unknown values decode as Writing.
        let legacy = ProtoUtils::block_report_list_from_pb(list(99));
        assert_eq!(legacy.blocks[0].status, BlockReportStatus::Writing);
    }

    fn sample_ufs_replay_status() -> UfsReplayStatus {
        UfsReplayStatus {
            applied: 50,
            ufs_applied: 41,
            pending: 9,
            stalled: true,
            is_leader: false,
            skip_indexes: vec![43, 44],
            failing: Some(UfsReplayFailing {
                index: 42,
                failures: 7,
                failing_for_ms: 61_000,
                error: "bad request".to_string(),
                ops: vec![
                    UfsReplayOp {
                        kind: "mkdir".to_string(),
                        path: "/mnt/a".to_string(),
                        dst: None,
                    },
                    UfsReplayOp {
                        kind: "rename".to_string(),
                        path: "/mnt/a".to_string(),
                        dst: Some("/mnt/b".to_string()),
                    },
                ],
            }),
        }
    }

    #[test]
    fn ufs_replay_status_round_trip_keeps_every_field_apart() {
        let status = sample_ufs_replay_status();

        // Fields of one type would survive a round trip if they were swapped
        // the same way in both directions; pin the wire side too.
        let pb = ProtoUtils::ufs_replay_status_to_pb(status.clone());
        assert_eq!((pb.applied, pb.ufs_applied), (Some(50), Some(41)));
        assert_eq!((pb.stalled, pb.is_leader), (Some(true), Some(false)));
        assert_eq!(pb.skip_indexes, vec![43, 44]);
        let failing = pb.failing.as_ref().expect("failing is carried");
        assert_eq!(
            (failing.index, failing.failures, failing.failing_for_ms),
            (Some(42), Some(7), Some(61_000))
        );
        assert_eq!(failing.error.as_deref(), Some("bad request"));
        let rename = &failing.ops[1];
        assert_eq!(
            (
                rename.kind.as_deref(),
                rename.path.as_deref(),
                rename.dst.as_deref()
            ),
            (Some("rename"), Some("/mnt/a"), Some("/mnt/b"))
        );

        let decoded =
            crate::proto::UfsReplayStatusProto::decode(pb.encode_to_vec().as_slice()).unwrap();
        assert_eq!(
            ProtoUtils::ufs_replay_status_from_pb(Some(decoded)).unwrap(),
            status
        );

        // An idle status is all zeroes and `false`; they are sent, not omitted.
        let idle = UfsReplayStatus::default();
        let pb = ProtoUtils::ufs_replay_status_to_pb(idle.clone());
        let decoded =
            crate::proto::UfsReplayStatusProto::decode(pb.encode_to_vec().as_slice()).unwrap();
        assert_eq!(
            ProtoUtils::ufs_replay_status_from_pb(Some(decoded)).unwrap(),
            idle
        );
    }

    #[test]
    fn ufs_replay_status_rejects_each_missing_always_set_field() {
        use crate::proto::UfsReplayStatusProto;

        type Clear = fn(&mut UfsReplayStatusProto);
        let cases: [(&str, Clear); 10] = [
            ("status.applied", |pb| pb.applied = None),
            ("status.ufs_applied", |pb| pb.ufs_applied = None),
            ("status.stalled", |pb| pb.stalled = None),
            ("status.is_leader", |pb| pb.is_leader = None),
            ("status.failing.index", |pb| {
                pb.failing.as_mut().unwrap().index = None
            }),
            ("status.failing.failures", |pb| {
                pb.failing.as_mut().unwrap().failures = None
            }),
            ("status.failing.failing_for_ms", |pb| {
                pb.failing.as_mut().unwrap().failing_for_ms = None
            }),
            ("status.failing.error", |pb| {
                pb.failing.as_mut().unwrap().error = None
            }),
            // The second op: checking the first one alone must not pass.
            ("status.failing.ops.kind", |pb| {
                pb.failing.as_mut().unwrap().ops[1].kind = None
            }),
            ("status.failing.ops.path", |pb| {
                pb.failing.as_mut().unwrap().ops[1].path = None
            }),
        ];
        for (field, clear) in cases {
            let mut pb = ProtoUtils::ufs_replay_status_to_pb(sample_ufs_replay_status());
            clear(&mut pb);
            // Through the wire, so the field is absent the way a peer sends it.
            let decoded = UfsReplayStatusProto::decode(pb.encode_to_vec().as_slice()).unwrap();
            let err = ProtoUtils::ufs_replay_status_from_pb(Some(decoded))
                .unwrap_err()
                .to_string();
            assert!(
                err.contains(&format!("field `{}` is missing", field)),
                "{}: {}",
                field,
                err
            );
        }

        let err = ProtoUtils::ufs_replay_status_from_pb(None)
            .unwrap_err()
            .to_string();
        assert!(err.contains("field `status` is missing"), "{}", err);
    }

    fn sample_ufs_replay_skip_result() -> UfsReplaySkipResult {
        UfsReplaySkipResult {
            status: sample_ufs_replay_status(),
            entries: vec![
                UfsReplayEntry {
                    index: 42,
                    ops: vec![
                        UfsReplayOp {
                            kind: "delete".to_string(),
                            path: "/mnt/a".to_string(),
                            dst: None,
                        },
                        UfsReplayOp {
                            kind: "rename".to_string(),
                            path: "/mnt/b".to_string(),
                            dst: Some("/mnt/c".to_string()),
                        },
                    ],
                    error: None,
                },
                UfsReplayEntry {
                    index: 43,
                    ops: vec![],
                    error: Some("cannot decode journal entry 43".to_string()),
                },
            ],
        }
    }

    #[test]
    fn ufs_replay_skip_result_round_trip_keeps_the_entries_and_the_status() {
        use crate::proto::UfsReplaySkipResponse;

        let result = sample_ufs_replay_skip_result();
        let pb = ProtoUtils::ufs_replay_skip_result_to_pb(result.clone());
        assert_eq!(pb.entries[0].index, Some(42));
        assert_eq!(pb.entries[0].ops[1].dst.as_deref(), Some("/mnt/c"));
        assert_eq!(pb.entries[1].index, Some(43));
        assert_eq!(
            pb.entries[1].error.as_deref(),
            Some("cannot decode journal entry 43")
        );

        let decoded = UfsReplaySkipResponse::decode(pb.encode_to_vec().as_slice()).unwrap();
        assert_eq!(
            ProtoUtils::ufs_replay_skip_result_from_pb(decoded).unwrap(),
            result
        );

        // A master that predates `entries` sends none: still a valid answer.
        let mut pb = ProtoUtils::ufs_replay_skip_result_to_pb(result.clone());
        pb.entries.clear();
        let old = ProtoUtils::ufs_replay_skip_result_from_pb(pb).unwrap();
        assert_eq!(old.status, result.status);
        assert!(old.entries.is_empty());
    }

    #[test]
    fn ufs_replay_skip_result_rejects_an_entry_with_a_missing_field() {
        use crate::proto::UfsReplaySkipResponse;

        type Clear = fn(&mut UfsReplaySkipResponse);
        let cases: [(&str, Clear); 4] = [
            ("status", |pb| pb.status = None),
            // The second entry: checking the first one alone must not pass.
            ("entries.index", |pb| pb.entries[1].index = None),
            ("entries.ops.kind", |pb| pb.entries[0].ops[1].kind = None),
            ("entries.ops.path", |pb| pb.entries[0].ops[1].path = None),
        ];
        for (field, clear) in cases {
            let mut pb = ProtoUtils::ufs_replay_skip_result_to_pb(sample_ufs_replay_skip_result());
            clear(&mut pb);
            let decoded = UfsReplaySkipResponse::decode(pb.encode_to_vec().as_slice()).unwrap();
            let err = ProtoUtils::ufs_replay_skip_result_from_pb(decoded)
                .unwrap_err()
                .to_string();
            assert!(
                err.contains(&format!("field `{}` is missing", field)),
                "{}: {}",
                field,
                err
            );
        }
    }

    #[test]
    fn ufs_replay_unskip_result_round_trip_keeps_the_two_lists_apart() {
        use crate::proto::UfsReplayUnskipResponse;

        let result = UfsReplayUnskipResult {
            status: sample_ufs_replay_status(),
            withdrawn: vec![44],
            not_registered: vec![41, 60],
        };
        let pb = ProtoUtils::ufs_replay_unskip_result_to_pb(result.clone());
        assert_eq!(pb.withdrawn, vec![44]);
        assert_eq!(pb.not_registered, vec![41, 60]);

        let decoded = UfsReplayUnskipResponse::decode(pb.encode_to_vec().as_slice()).unwrap();
        assert_eq!(
            ProtoUtils::ufs_replay_unskip_result_from_pb(decoded).unwrap(),
            result
        );

        let err = ProtoUtils::ufs_replay_unskip_result_from_pb(UfsReplayUnskipResponse::default())
            .unwrap_err()
            .to_string();
        assert!(err.contains("field `status` is missing"), "{}", err);
    }
}
