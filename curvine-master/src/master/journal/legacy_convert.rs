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

use curvine_config::{ClusterConf, JournalBackend};
use curvine_core_error::err_box;
use curvine_error::{FsError, FsResult};
use curvine_openraft::log::{LogStorage, RocksLogStorage};
use curvine_openraft::openraft_core::entry::{EntryPayload, RaftEntry};
use curvine_openraft::openraft_core::storage::{IOFlushed, RaftLogReader, RaftLogStorage};
use curvine_openraft::openraft_core::type_config::alias::{
    LeaderIdOf, MembershipOf, SnapshotMetaOf, StoredMembershipOf,
};
use curvine_openraft::openraft_core::type_config::TypeConfigExt;
use curvine_openraft::openraft_core::vote::RaftLeaderId;
use curvine_openraft::{
    Config, Entry, LabCommand, LabNode, LogId, SnapshotData, SnapshotFileInfo, SnapshotFileList,
    StoredSnapshot, Vote,
};
use curvine_raft::conf::JournalConfExt;
use curvine_raft::proto::raft::{FsmState, SnapshotData as LegacySnapshotData};
use curvine_rocksdb::{DBEngine, RocksUtils};
use curvine_runtime::common::{FileUtils, Utils};
use curvine_runtime::runtime::{RpcRuntime, Runtime};
use log::{debug, info, warn};
use raft::eraftpb::{ConfState, Entry as LegacyEntry, EntryType, HardState, Snapshot};
use std::cell::RefCell;
use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::fs;
use std::path::{Component, Path, PathBuf};
use std::sync::Arc;

const CF_DEFAULT: &str = "default";
const CF_META: &str = "meta";
const CF_LOGS: &str = "logs";

const LEGACY_SNAP_KEY: &[u8] = &[0x01];
const LEGACY_INDEX_KEY: &[u8] = &[0x02];
const LEGACY_STATE_KEY: &[u8] = &[0x03];
const LEGACY_CONF_STATE_KEY: &[u8] = &[0x04];
const LEGACY_RECOVERY_KEY: &[u8] = &[0x05];

const RECOVERY_MARKER: &str = "member-recovery-in-progress";

enum DirKind {
    Absent,
    CleanEmpty,
    Legacy,
    OpenRaft,
    Invalid(String),
}

struct ConvertedJournal {
    snapshot: Option<StoredSnapshot>,
    entries: Vec<Entry>,
    vote: Option<Vote>,
    committed: Option<LogId>,
    last_purged: Option<LogId>,
}

struct RealSnapshot {
    meta: raft::eraftpb::SnapshotMetadata,
    data: LegacySnapshotData,
}

/// Converts a legacy raft-rs journal before the openraft backend opens it.
///
/// The source database is never modified in place: entries are imported into a
/// staging directory, validated by reopening it, atomically renamed into the
/// openraft journal path, and only then is the legacy directory renamed to
/// `<journal_dir>-raftrs`. Any failure leaves the source untouched.
///
/// State openraft cannot represent is refused instead of reshaped: joint or
/// learner membership, pending config changes, and in-memory snapshot payloads.
pub(crate) struct LegacyJournalConverter<'a> {
    conf: &'a ClusterConf,
    rt: &'a Arc<Runtime>,
    base: String,
    target: String,
    backup: String,
    staging: String,
    owned_snapshot_dir: RefCell<Option<String>>,
}

impl<'a> LegacyJournalConverter<'a> {
    pub(crate) fn new(conf: &'a ClusterConf, rt: &'a Arc<Runtime>) -> Self {
        let base = conf
            .journal
            .journal_dir
            .trim_end_matches(['/', '\\'])
            .to_string();
        let target = format!("{base}_openraft");
        let backup = format!("{base}-raftrs");
        let staging = format!("{base}_openraft.converting");
        Self {
            conf,
            rt,
            base,
            target,
            backup,
            staging,
            owned_snapshot_dir: RefCell::new(None),
        }
    }

    pub(crate) fn run(&self) -> FsResult<()> {
        if self.conf.journal.backend != JournalBackend::OpenRaft || self.conf.format_master {
            return Ok(());
        }
        if self.base.is_empty() {
            return err_box!("journal conversion: journal.journal_dir is empty");
        }

        let base = self.base.as_str();
        let target = self.target.as_str();
        let backup = self.backup.as_str();
        let staging = self.staging.as_str();
        let target_clean_empty = matches!(&self.classify_base(target), DirKind::CleanEmpty);
        let legacy_kind = self.classify_base(base);
        let target_kind = self.classify_base(target);

        match target_kind {
            DirKind::OpenRaft => {
                self.cleanup_staging_best_effort(staging);
                if let DirKind::Legacy = legacy_kind {
                    if Path::new(backup).exists() {
                        return err_box!(format!(
                            "journal conversion: both legacy journal {} and backup {} exist while openraft journal {} is present; refusing to overwrite the backup",
                            base, backup, target
                        ));
                    }
                    self.check_recovery_marker(Path::new(base))?;
                    info!(
                        "journal conversion: openraft journal {} is already installed; finishing interrupted rename of legacy journal {} to {}",
                        target, base, backup
                    );
                    self.rename_path(base, backup, "rename legacy journal to backup")?;
                    info!("journal conversion: legacy journal renamed to {}", backup);
                } else if let DirKind::Invalid(reason) = legacy_kind {
                    warn!(
                        "journal conversion: ignoring unrecognized legacy journal path {} while openraft journal {} is present: {}",
                        base, target, reason
                    );
                }
                Ok(())
            }
            DirKind::Legacy => {
                self.cleanup_staging_best_effort(staging);
                err_box!(format!(
                    "journal conversion: openraft journal target {} already contains a legacy raft-rs journal; refusing to overwrite it",
                    target
                ))
            }
            DirKind::Invalid(reason) => {
                self.cleanup_staging_best_effort(staging);
                err_box!(format!(
                    "journal conversion: openraft journal directory {} is invalid ({}); refusing to overwrite it or convert legacy journal {}",
                    target, reason, base
                ))
            }
            DirKind::Absent | DirKind::CleanEmpty => match legacy_kind {
                DirKind::Absent | DirKind::CleanEmpty => {
                    self.cleanup_staging_best_effort(staging);
                    Ok(())
                }
                DirKind::Invalid(reason) => {
                    self.cleanup_staging_best_effort(staging);
                    err_box!(format!(
                        "journal conversion: legacy journal directory {} is invalid: {}; refusing to start",
                        base, reason
                    ))
                }
                DirKind::Legacy => {
                    if Path::new(backup).exists() {
                        return err_box!(format!(
                            "journal conversion: both legacy journal {} and backup {} exist; move or remove the backup before converting",
                            base, backup
                        ));
                    }
                    self.check_recovery_marker(Path::new(base))?;
                    self.cleanup_stale_staging(&staging)?;

                    info!(
                        "journal conversion: detected legacy raft-rs journal at {}; converting to openraft journal {}",
                        base, target
                    );
                    let converted = match self.read_legacy_and_convert() {
                        Ok(converted) => converted,
                        Err(e) => {
                            self.cleanup_staging_best_effort(staging);
                            return Err(e);
                        }
                    };

                    if let Err(e) = self.write_staging(&converted) {
                        self.cleanup_staging_best_effort(staging);
                        return Err(e);
                    }
                    if let Err(e) = self.validate_staging(&converted) {
                        self.cleanup_staging_best_effort(staging);
                        return Err(e);
                    }

                    if target_clean_empty && Path::new(&target).exists() {
                        if let Err(e) = FileUtils::delete_path(&target, true) {
                            self.cleanup_staging_best_effort(staging);
                            return err_box!(format!(
                                "journal conversion: failed to remove empty openraft target directory {}: {}",
                                target, e
                            ));
                        }
                    }
                    if let Err(e) =
                        self.rename_path(staging, target, "install converted openraft journal")
                    {
                        self.cleanup_staging_best_effort(staging);
                        return Err(e);
                    }
                    info!(
                        "journal conversion: installed converted openraft journal at {} ({} entries)",
                        target,
                        converted.entries.len()
                    );

                    if let Err(e) =
                        self.rename_path(base, backup, "rename legacy journal to backup")
                    {
                        return err_box!(format!(
                            "journal conversion: converted openraft journal was installed at {}, but renaming legacy journal {} to {} failed: {}. The legacy journal is preserved; fix the path and restart to finish the rename",
                            target, base, backup, e
                        ));
                    }
                    info!(
                        "journal conversion: legacy journal renamed to {}; conversion completed successfully",
                        backup
                    );
                    Ok(())
                }
                DirKind::OpenRaft => {
                    self.cleanup_staging_best_effort(staging);
                    err_box!(format!(
                        "journal conversion: legacy journal path {} contains an OpenRaft journal; refusing to convert or overwrite it",
                        base
                    ))
                }
            },
        }
    }

    fn classify_base(&self, base: &str) -> DirKind {
        let base_path = Path::new(base);
        if !base_path.exists() {
            return DirKind::Absent;
        }
        if !base_path.is_dir() {
            return DirKind::Invalid(format!("{} is not a directory", base));
        }

        let data_path = base_path.join("data");
        if Self::looks_like_rocksdb_data_dir(&data_path) {
            let cfs = match DBEngine::list_cf(&data_path) {
                Ok(cfs) => cfs,
                Err(e) => {
                    return DirKind::Invalid(format!(
                        "failed to list column families in {}: {}",
                        data_path.display(),
                        e
                    ))
                }
            };
            let has_default = cfs.iter().any(|cf| cf == CF_DEFAULT);
            let has_meta = cfs.iter().any(|cf| cf == CF_META);
            let has_logs = cfs.iter().any(|cf| cf == CF_LOGS);
            if has_meta && has_logs {
                return DirKind::OpenRaft;
            }
            if has_default && has_meta && !has_logs {
                return DirKind::Legacy;
            }
            return DirKind::Invalid(format!(
                "RocksDB at {} has unsupported column families {:?}",
                data_path.display(),
                cfs
            ));
        }

        if Self::is_clean_empty_base(base_path, &data_path) {
            DirKind::CleanEmpty
        } else {
            DirKind::Invalid(format!(
                "{} is not empty and is not a recognized journal RocksDB",
                base
            ))
        }
    }

    fn looks_like_rocksdb_data_dir(path: &Path) -> bool {
        if !path.is_dir() || !path.join("CURRENT").is_file() {
            return false;
        }
        fs::read_dir(path)
            .map(|entries| {
                entries.filter_map(Result::ok).any(|entry| {
                    entry
                        .file_name()
                        .to_str()
                        .is_some_and(|name| name.starts_with("MANIFEST-"))
                })
            })
            .unwrap_or(false)
    }

    fn is_clean_empty_base(base_path: &Path, data_path: &Path) -> bool {
        let Ok(entries) = fs::read_dir(base_path) else {
            return false;
        };
        for entry in entries {
            let Ok(entry) = entry else {
                return false;
            };
            let path = entry.path();
            if path != data_path || !Self::is_empty_dir(&path) {
                return false;
            }
        }
        true
    }

    fn is_empty_dir(path: &Path) -> bool {
        path.is_dir()
            && fs::read_dir(path)
                .map(|mut entries| entries.next().is_none())
                .unwrap_or(false)
    }

    fn check_recovery_marker(&self, legacy_dir: &Path) -> FsResult<()> {
        let marker = legacy_dir.join(RECOVERY_MARKER);
        if marker.try_exists()? {
            return err_box!(format!(
                "journal conversion: legacy journal {} has an in-progress member recovery marker {}; finish or clear member recovery before converting",
                legacy_dir.display(),
                marker.display()
            ));
        }
        Ok(())
    }

    fn cleanup_stale_staging(&self, staging: &str) -> FsResult<()> {
        if Path::new(staging).exists() {
            info!(
                "journal conversion: removing stale conversion staging directory {}",
                staging
            );
            FileUtils::delete_path(staging, true).map_err(|e| {
                FsError::from(format!(
                    "journal conversion: failed to remove stale staging directory {}: {}",
                    staging, e
                ))
            })?;
        }
        Ok(())
    }

    fn cleanup_staging_best_effort(&self, staging: &str) {
        if Path::new(staging).exists() {
            match FileUtils::delete_path(staging, true) {
                Ok(()) => info!(
                    "journal conversion: removed conversion staging directory {}",
                    staging
                ),
                Err(e) => warn!(
                    "journal conversion: failed to remove conversion staging directory {}: {}",
                    staging, e
                ),
            }
        }
        if let Some(dir) = self.owned_snapshot_dir.borrow_mut().take() {
            if let Err(e) = FileUtils::delete_path(&dir, true) {
                warn!(
                    "journal conversion: failed to remove materialized snapshot directory {}: {}",
                    dir, e
                );
            }
        }
    }

    fn rename_path(&self, src: &str, dst: &str, action: &str) -> FsResult<()> {
        if Path::new(dst).exists() {
            return err_box!(format!(
                "journal conversion: cannot {}: destination {} already exists",
                action, dst
            ));
        }
        fs::rename(src, dst).map_err(|e| {
            FsError::from(format!(
                "journal conversion: failed to {} ({} -> {}): {}",
                action, src, dst, e
            ))
        })
    }

    fn decode_legacy<T: prost::Message + Default>(bytes: &[u8], what: &str) -> FsResult<T> {
        T::decode(bytes).map_err(|e| {
            FsError::from(format!(
                "journal conversion: failed to decode legacy {what}: {e}"
            ))
        })
    }

    fn synthetic_log_id(term: u64, index: u64) -> LogId {
        LogId::new(<LeaderIdOf<Config> as RaftLeaderId>::new(term, 0), index)
    }

    fn read_legacy_and_convert(&self) -> FsResult<ConvertedJournal> {
        let conf = self.conf;
        let legacy_dir = self.base.as_str();
        let data_path = Path::new(legacy_dir).join("data");
        let cfs = DBEngine::list_cf(&data_path)?;
        let mut db_conf = conf.journal.rocksdb.clone().set_dir(legacy_dir);
        db_conf.family_list = cfs;
        let db = DBEngine::open_read_only(db_conf)?;

        if let Some(raw) = db.get_cf(CF_META, LEGACY_RECOVERY_KEY)? {
            if raw.len() != 8 {
                return err_box!(format!(
                    "journal conversion: legacy journal {} has a corrupt member recovery state (expected 8 bytes, got {})",
                    legacy_dir,
                    raw.len()
                ));
            }
            return err_box!(format!(
                "journal conversion: legacy journal {} has persisted member recovery state; finish or clear member recovery before converting",
                legacy_dir
            ));
        }

        let index_range = match db.get_cf(CF_META, LEGACY_INDEX_KEY)? {
            Some(raw) => {
                if raw.len() != 16 {
                    return err_box!(format!(
                        "journal conversion: legacy journal {} has a corrupt index range (expected 16 bytes, got {})",
                        legacy_dir,
                        raw.len()
                    ));
                }
                let (first, last) = RocksUtils::u64_u64_from_bytes(&raw)?;
                Some((first, last))
            }
            None => None,
        };

        let hard_state = match db.get_cf(CF_META, LEGACY_STATE_KEY)? {
            Some(raw) => Self::decode_legacy::<HardState>(&raw, "hard state")?,
            None => HardState::default(),
        };

        let persisted_conf_state_present =
            matches!(db.get_cf(CF_META, LEGACY_CONF_STATE_KEY)?, Some(_));
        let persisted_conf_state = match db.get_cf(CF_META, LEGACY_CONF_STATE_KEY)? {
            Some(raw) => Some(Self::decode_legacy::<ConfState>(&raw, "conf state")?),
            None => None,
        };

        let snapshot_present = matches!(db.get_cf(CF_META, LEGACY_SNAP_KEY)?, Some(_));
        let mut effective_conf_state = ConfState::default();
        let mut real_snapshot: Option<RealSnapshot> = None;
        let mut placeholder_snapshot = false;

        if let Some(raw) = db.get_cf(CF_META, LEGACY_SNAP_KEY)? {
            let snapshot = Self::decode_legacy::<Snapshot>(&raw, "snapshot record")?;
            let meta = snapshot.get_metadata().clone();
            effective_conf_state = meta.get_conf_state().clone();

            if snapshot.get_data().is_empty() {
                if meta.index != 0 {
                    return err_box!(format!(
                        "journal conversion: legacy journal {} snapshot at index {} has empty data",
                        legacy_dir, meta.index
                    ));
                }
                placeholder_snapshot = true;
                warn!(
                    "journal conversion: legacy journal {} has an empty snapshot placeholder at index 0; treating it as no snapshot",
                    legacy_dir
                );
            } else {
                let legacy_data = Self::decode_legacy::<LegacySnapshotData>(
                    snapshot.get_data(),
                    "snapshot payload",
                )?;
                let is_placeholder = legacy_data.snapshot_id == 0
                    && legacy_data.files_data.is_none()
                    && legacy_data.bytes_data.is_none();
                if is_placeholder {
                    if meta.index != 0 {
                        return err_box!(format!(
                            "journal conversion: legacy journal {} snapshot placeholder has meta index {}, expected 0",
                            legacy_dir, meta.index
                        ));
                    }
                    placeholder_snapshot = true;
                    warn!(
                        "journal conversion: legacy journal {} has a placeholder snapshot record; treating it as no snapshot",
                        legacy_dir
                    );
                } else {
                    real_snapshot = Some(RealSnapshot {
                        meta,
                        data: legacy_data,
                    });
                }
            }
        }

        if let Some(cs) = persisted_conf_state.clone() {
            effective_conf_state = cs;
        }

        if hard_state.term == 0 && hard_state.vote != 0 {
            return err_box!(format!(
                "journal conversion: legacy journal {} has invalid hard state: term 0 with vote {}",
                legacy_dir, hard_state.vote
            ));
        }

        let mut configured = BTreeMap::new();
        for peer in &conf.journal.journal_addrs {
            if configured
                .insert(
                    peer.id,
                    LabNode::new(peer.hostname.clone(), peer.port as u32),
                )
                .is_some()
            {
                warn!(
                    "journal conversion: journal.journal_addrs contains duplicate node id {}; using the last address",
                    peer.id
                );
            }
        }
        if configured.is_empty() {
            return err_box!(
                "journal conversion: journal.journal_addrs is empty; cannot build openraft membership"
            );
        }

        let membership = Self::build_membership(&effective_conf_state, &configured)?;

        let (snapshot, snapshot_log_id, physical_purged) =
            if let Some(snapshot) = real_snapshot.take() {
                let log_id = self.validate_real_snapshot(&snapshot.meta, &snapshot.data)?;
                let ufs_index = snapshot.data.fsm_state.ufs_applied.index;
                let data = self.build_openraft_snapshot_data(snapshot.data)?;
                let last_log_id = Some(log_id);
                let stored = StoredSnapshot {
                    meta: SnapshotMetaOf::<Config> {
                        last_log_id,
                        last_membership: StoredMembershipOf::<Config>::new(
                            last_log_id,
                            membership.clone(),
                        ),
                    },
                    data,
                };
                (Some(stored), Some(log_id), ufs_index)
            } else {
                (None, None, 0)
            };

        let snapshot_index = snapshot_log_id.map(|id| id.index).unwrap_or(0);
        let first_index = index_range
            .map(|(first, _)| first)
            .unwrap_or_else(|| snapshot_index.saturating_add(1));
        let last_index = index_range.map(|(_, last)| last).unwrap_or(snapshot_index);

        if let Some((first, last)) = index_range {
            if first > last.saturating_add(1) {
                return err_box!(format!(
                    "journal conversion: legacy journal {} has an invalid index range [{}, {}]",
                    legacy_dir, first, last
                ));
            }
            if snapshot_log_id.is_some() && last < snapshot_index {
                return err_box!(format!(
                    "journal conversion: legacy journal {} log tail {} is below the snapshot index {}",
                    legacy_dir, last, snapshot_index
                ));
            }
        }
        if last_index == u64::MAX {
            return err_box!(format!(
                "journal conversion: legacy journal {} has an unsupported log index {}",
                legacy_dir, last_index
            ));
        }
        if snapshot_log_id.is_none() && first_index > 1 {
            return err_box!(format!(
                "journal conversion: legacy journal {} has no snapshot and starts at index {}; legacy raft-rs cannot replay this journal without a snapshot",
                legacy_dir, first_index
            ));
        }

        let lower = first_index.saturating_sub(1);
        if hard_state.commit < lower || hard_state.commit > last_index {
            return err_box!(format!(
                "journal conversion: legacy journal {} has invalid committed index {} (allowed {}..={})",
                legacy_dir, hard_state.commit, lower, last_index
            ));
        }

        let key_bounds = db.key_bounds(CF_DEFAULT)?;
        if let Some((first_key, last_key)) = &key_bounds {
            let first_physical = self.decode_entry_key(first_key, legacy_dir)?;
            let last_physical = self.decode_entry_key(last_key, legacy_dir)?;
            if first_physical > last_physical {
                return err_box!(format!(
                    "journal conversion: legacy journal {} has an invalid physical log range [{}, {}]",
                    legacy_dir, first_physical, last_physical
                ));
            }
            if last_physical > last_index {
                return err_box!(format!(
                    "journal conversion: legacy journal {} has an entry at index {} beyond its log tail {}",
                    legacy_dir, last_physical, last_index
                ));
            }
            if snapshot_log_id.is_none() && first_physical < 1 {
                return err_box!(format!(
                    "journal conversion: legacy journal {} has a physical entry at index {} without a snapshot; cannot synthesize openraft membership",
                    legacy_dir, first_physical
                ));
            }
        }

        let mut entries = Vec::new();
        let snapshot_only_empty = snapshot.is_none()
            && last_index == 0
            && index_range.is_none()
            && !snapshot_present
            && !placeholder_snapshot
            && key_bounds.is_none()
            && hard_state.term == 0
            && hard_state.vote == 0
            && hard_state.commit == 0
            && !persisted_conf_state_present;

        let snapshotless_membership_entry = if snapshot.is_none() && !snapshot_only_empty {
            Some(<Entry as RaftEntry>::new(
                Self::synthetic_log_id(0, 0),
                EntryPayload::Membership(membership.clone()),
            ))
        } else {
            None
        };
        if let Some(entry) = snapshotless_membership_entry {
            entries.push(entry);
        }

        let (scan_start, scan_end) = if snapshot.is_some() {
            let owed_floor = physical_purged.saturating_add(1);
            // A newer reported snapshot can carry a lower UFS watermark than the
            // entries legacy compaction already removed. Convert what is on disk
            // and keep the watermark: the UFS replayer reports the owed gap the
            // same way it does under raft-rs instead of refusing to start.
            let start = match &key_bounds {
                Some((first, _)) => owed_floor.max(self.decode_entry_key(first, legacy_dir)?),
                None => {
                    // Legacy compaction is pinned at the snapshot UFS watermark, so
                    // entries above the snapshot index are never legitimately removed.
                    if last_index > snapshot_index {
                        return err_box!(format!(
                            "journal conversion: legacy journal {} claims log tail {} above snapshot index {} but stores no log entries",
                            legacy_dir, last_index, snapshot_index
                        ));
                    }
                    last_index.saturating_add(1)
                }
            };
            if start > owed_floor {
                warn!(
                    "journal conversion: legacy journal {} snapshot UFS watermark {} is below the first retained entry {}; the compacted range {}..={} cannot be replayed to UFS",
                    legacy_dir,
                    physical_purged,
                    start,
                    owed_floor,
                    start - 1
                );
            }
            (start, last_index)
        } else {
            (1, last_index)
        };
        let snapshot_term = snapshot_log_id.map_or(0, |id| id.leader_id.term);
        let mut tail_term = 0u64;
        if scan_start <= scan_end {
            let total = scan_end - scan_start + 1;
            let interval = Self::progress_interval(total);
            let mut next_expected = scan_start;
            let start_key = RocksUtils::u64_to_bytes(scan_start);
            let end_key = RocksUtils::u64_to_bytes(scan_end + 1);
            let iter = db.range_scan(CF_DEFAULT, &start_key, &end_key)?;
            let mut done = 0u64;
            for item in iter {
                let (key, value) = item.map_err(|e| {
                    FsError::from(format!(
                        "journal conversion: failed to scan legacy entries in {}: {}",
                        legacy_dir, e
                    ))
                })?;
                let key_index = self.decode_entry_key(&key, legacy_dir)?;
                if key_index != next_expected {
                    return err_box!(format!(
                        "journal conversion: legacy journal {} has a log gap at index {}, expected {}",
                        legacy_dir, key_index, next_expected
                    ));
                }
                let raw_entry = Self::decode_legacy::<LegacyEntry>(&value, "log entry")?;
                if raw_entry.index != key_index {
                    return err_box!(format!(
                        "journal conversion: legacy journal {} entry stored at index {} carries index {}",
                        legacy_dir, key_index, raw_entry.index
                    ));
                }
                if raw_entry.term < tail_term {
                    return err_box!(format!(
                        "journal conversion: legacy journal {} log term regresses at index {}: term {} is below {}",
                        legacy_dir, key_index, raw_entry.term, tail_term
                    ));
                }
                // Entries below the snapshot index may carry older terms; the snapshot
                // slot must match its term and everything above it must not precede it.
                if key_index == snapshot_index && raw_entry.term != snapshot_term {
                    return err_box!(format!(
                        "journal conversion: legacy journal {} entry at snapshot index {} has term {} but the snapshot has term {}",
                        legacy_dir, key_index, raw_entry.term, snapshot_term
                    ));
                }
                if key_index > snapshot_index && raw_entry.term < snapshot_term {
                    return err_box!(format!(
                        "journal conversion: legacy journal {} entry at index {} has term {} below its snapshot term {}",
                        legacy_dir, key_index, raw_entry.term, snapshot_term
                    ));
                }
                tail_term = raw_entry.term;
                entries.push(Self::convert_entry(raw_entry, hard_state.commit)?);
                next_expected = next_expected.saturating_add(1);
                done += 1;
                if done == total || done % interval == 0 {
                    info!(
                        "journal conversion: converted {}/{} log entries from {}",
                        done, total, legacy_dir
                    );
                }
            }
            if next_expected != scan_end + 1 {
                return err_box!(format!(
                    "journal conversion: legacy journal {} is missing log entries {}..={}",
                    legacy_dir, next_expected, scan_end
                ));
            }
        }
        if hard_state.term < tail_term.max(snapshot_term) {
            return err_box!(format!(
                "journal conversion: legacy journal {} hard state term {} is below its log tail term {}",
                legacy_dir,
                hard_state.term,
                tail_term.max(snapshot_term)
            ));
        }

        let vote = self.convert_vote(&hard_state)?;
        let committed =
            self.convert_committed(&hard_state, last_index, snapshot_log_id, &entries)?;

        let last_purged = snapshot_log_id;
        let tail = entries.last().map(|entry| entry.log_id()).or(last_purged);
        info!(
            "journal conversion: legacy journal {} metadata: snapshot={:?}, first_index={}, last_index={}, term={}, vote={}, commit={}, converted_entries={}, tail={:?}",
            legacy_dir,
            snapshot_log_id,
            first_index,
            last_index,
            hard_state.term,
            hard_state.vote,
            hard_state.commit,
            entries.len(),
            tail
        );

        drop(db);

        Ok(ConvertedJournal {
            snapshot,
            entries,
            vote,
            committed,
            last_purged,
        })
    }

    fn validate_real_snapshot(
        &self,
        meta: &raft::eraftpb::SnapshotMetadata,
        data: &LegacySnapshotData,
    ) -> FsResult<LogId> {
        let legacy_dir = self.base.as_str();
        if data.snapshot_id == 0 {
            return err_box!(format!(
                "journal conversion: legacy journal {} has a snapshot with index 0 but a payload",
                legacy_dir
            ));
        }
        if meta.index != data.snapshot_id {
            return err_box!(format!(
                "journal conversion: legacy journal {} snapshot meta index {} differs from payload snapshot_id {}",
                legacy_dir, meta.index, data.snapshot_id
            ));
        }
        if data.fsm_state.applied.index != data.snapshot_id {
            return err_box!(format!(
                "journal conversion: legacy journal {} snapshot payload applied index {} differs from snapshot_id {}",
                legacy_dir, data.fsm_state.applied.index, data.snapshot_id
            ));
        }
        if data.fsm_state.applied.term != meta.term {
            return err_box!(format!(
                "journal conversion: legacy journal {} snapshot {} applied term {} differs from snapshot meta term {}",
                legacy_dir, data.snapshot_id, data.fsm_state.applied.term, meta.term
            ));
        }
        if data.fsm_state.ufs_applied.index > data.snapshot_id {
            return err_box!(format!(
                "journal conversion: legacy journal {} snapshot UFS applied index {} exceeds snapshot index {}",
                legacy_dir, data.fsm_state.ufs_applied.index, data.snapshot_id
            ));
        }
        if data.fsm_state.ufs_applied.term > meta.term {
            return err_box!(format!(
                "journal conversion: legacy journal {} snapshot UFS applied term {} exceeds snapshot meta term {}",
                legacy_dir, data.fsm_state.ufs_applied.term, meta.term
            ));
        }
        if data.files_data.is_none() {
            return err_box!(format!(
                "journal conversion: legacy journal {} snapshot {} has no file payload; only file snapshots can be converted",
                legacy_dir, data.snapshot_id
            ));
        }
        if data.bytes_data.is_some() {
            return err_box!(format!(
                "journal conversion: legacy journal {} snapshot {} carries an in-memory bytes_data payload; only file snapshots can be converted",
                legacy_dir, data.snapshot_id
            ));
        }
        Ok(Self::synthetic_log_id(meta.term, meta.index))
    }

    fn build_openraft_snapshot_data(&self, data: LegacySnapshotData) -> FsResult<SnapshotData> {
        let legacy_dir = self.base.as_str();
        let local_node_id = self.conf.journal.node_id()?;
        let legacy_files = data.files_data.ok_or_else(|| {
            FsError::from(format!(
                "journal conversion: legacy journal {} snapshot {} has no file manifest",
                legacy_dir, data.snapshot_id
            ))
        })?;
        if legacy_files.dir.is_empty() {
            return err_box!(format!(
                "journal conversion: legacy journal {} snapshot {} manifest has an empty directory",
                legacy_dir, data.snapshot_id
            ));
        }
        let dir_path = Path::new(&legacy_files.dir);
        if !dir_path.is_dir() {
            return err_box!(format!(
                "journal conversion: legacy journal {} snapshot {} directory {} does not exist",
                legacy_dir, data.snapshot_id, legacy_files.dir
            ));
        }
        if legacy_files.files.is_empty() {
            return err_box!(format!(
                "journal conversion: legacy journal {} snapshot {} manifest has no files",
                legacy_dir, data.snapshot_id
            ));
        }

        // A snapshot owned by another member must not be adopted in place: that
        // member can compact or delete its directory at any time, and openraft
        // would try to download it over the network on startup. Legacy raft-rs
        // materializes a private copy in this member's own checkpoint area, so
        // do the same and claim ownership.
        let owned_dir = if data.node_id == local_node_id {
            None
        } else {
            let dir = format!(
                "{}/ck-{}",
                self.conf.db_conf().checkpoint_dir,
                Utils::rand_id()
            );
            info!(
                "journal conversion: legacy journal {} snapshot {} belongs to node {}; materializing a local copy under {}",
                legacy_dir, data.snapshot_id, data.node_id, dir
            );
            *self.owned_snapshot_dir.borrow_mut() = Some(dir.clone());
            Some(dir)
        };
        let mut synced_dirs: Vec<PathBuf> = Vec::new();

        let mut seen = HashSet::new();
        let mut files = Vec::with_capacity(legacy_files.files.len());
        for file in legacy_files.files {
            if file.path.is_empty() {
                return err_box!(format!(
                    "journal conversion: legacy journal {} snapshot {} manifest has an empty file path",
                    legacy_dir,
                    data.snapshot_id
                ));
            }
            let rel = Path::new(&file.path);
            if !rel.is_relative()
                || rel
                    .components()
                    .any(|component| !matches!(component, Component::Normal(_)))
            {
                return err_box!(format!(
                    "journal conversion: legacy journal {} snapshot {} manifest path {} is not a safe relative path",
                    legacy_dir, data.snapshot_id, file.path
                ));
            }
            if !seen.insert(file.path.clone()) {
                return err_box!(format!(
                    "journal conversion: legacy journal {} snapshot {} manifest lists {} more than once",
                    legacy_dir, data.snapshot_id, file.path
                ));
            }
            let full_path = dir_path.join(rel);
            let meta = fs::metadata(&full_path).map_err(|e| {
                FsError::from(format!(
                    "journal conversion: legacy journal {} snapshot {} file {} is not readable: {}",
                    legacy_dir,
                    data.snapshot_id,
                    full_path.display(),
                    e
                ))
            })?;
            if !meta.is_file() {
                return err_box!(format!(
                    "journal conversion: legacy journal {} snapshot {} file {} is not a regular file",
                    legacy_dir,
                    data.snapshot_id,
                    full_path.display()
                ));
            }
            if meta.len() != file.len {
                return err_box!(format!(
                    "journal conversion: legacy journal {} snapshot {} file {} length changed: manifest {}, actual {}",
                    legacy_dir,
                    data.snapshot_id,
                    full_path.display(),
                    file.len,
                    meta.len()
                ));
            }
            let meta = match &owned_dir {
                None => meta,
                Some(dir) => {
                    let to = Path::new(dir).join(rel);
                    if let Some(parent) = to.parent() {
                        FileUtils::create_dir(parent, true)?;
                        let stop = Path::new(dir).parent();
                        let mut cur = Some(parent);
                        while let Some(d) = cur {
                            if !synced_dirs.iter().any(|seen| seen == d) {
                                synced_dirs.push(d.to_path_buf());
                            }
                            if Some(d) == stop {
                                break;
                            }
                            cur = d.parent();
                        }
                    }
                    // Checkpoint files are immutable once created, so a hard link
                    // is enough where the filesystem supports it.
                    if let Err(e) = fs::hard_link(&full_path, &to) {
                        debug!(
                            "journal conversion: snapshot file {} cannot be linked ({}), copying it instead",
                            full_path.display(),
                            e
                        );
                        fs::copy(&full_path, &to)?;
                        fs::File::open(&to)?.sync_all()?;
                    }
                    let copied = fs::metadata(&to)?;
                    if copied.len() != file.len {
                        return err_box!(format!(
                            "journal conversion: legacy journal {} snapshot {} materialized file {} length mismatch: manifest {}, actual {}",
                            legacy_dir,
                            data.snapshot_id,
                            to.display(),
                            file.len,
                            copied.len()
                        ));
                    }
                    copied
                }
            };
            let actual_mtime = FileUtils::mtime(&meta)?;
            files.push(SnapshotFileInfo {
                path: file.path,
                mtime: actual_mtime,
                len: file.len,
            });
        }

        // A directory entry is durable only once its own directory is synced;
        // the collected list is deepest first, so sync it in reverse. Windows
        // cannot open a directory for fsync, so this stays best effort.
        for dir in synced_dirs.iter().rev() {
            if let Err(e) = fs::File::open(dir).and_then(|f| f.sync_all()) {
                warn!(
                    "journal conversion: cannot sync snapshot directory {}: {}",
                    dir.display(),
                    e
                );
            }
        }

        let list = SnapshotFileList {
            dir: owned_dir.unwrap_or(legacy_files.dir),
            files,
        };
        list.check_ready()?;

        let ufs_applied = if data.fsm_state.ufs_applied.index == 0 {
            None
        } else {
            Some(Self::synthetic_log_id(
                data.fsm_state.ufs_applied.term,
                data.fsm_state.ufs_applied.index,
            ))
        };
        let fsm_state: FsmState = data.fsm_state;
        Ok(SnapshotData {
            node_id: local_node_id,
            files_data: list,
            ufs_applied,
            op_id: fsm_state.op_id(),
        })
    }

    fn build_membership(
        cs: &ConfState,
        configured: &BTreeMap<u64, LabNode>,
    ) -> FsResult<MembershipOf<Config>> {
        let configured_voters: BTreeSet<u64> = configured.keys().copied().collect();
        let persisted_voters: BTreeSet<u64> = cs.voters.iter().copied().collect();
        if !persisted_voters.is_empty() && persisted_voters != configured_voters {
            // Legacy startup also replaces the snapshot/persisted voters with the
            // configured group, so the configured addresses stay authoritative.
            warn!(
                "journal conversion: persisted voters {:?} differ from configured journal_addrs voters {:?}; using configured voters",
                persisted_voters, configured_voters
            );
        }

        // Joint consensus and learners change quorum semantics; converting them
        // into a single voter group would silently promote or drop members.
        for (kind, ids) in [
            ("outgoing voter", &cs.voters_outgoing),
            ("learner", &cs.learners),
            ("learner_next", &cs.learners_next),
        ] {
            if !ids.is_empty() {
                return err_box!(format!(
                    "journal conversion: persisted {} nodes {:?} cannot be represented as configured voters; finish the membership change on the legacy raft-rs journal before converting",
                    kind, ids
                ));
            }
        }
        if cs.auto_leave {
            return err_box!(
                "journal conversion: persisted auto_leave=true cannot be represented; finish the joint membership change on the legacy raft-rs journal before converting"
            );
        }

        MembershipOf::<Config>::new(vec![configured_voters], configured.clone()).map_err(|e| {
            FsError::from(format!(
                "journal conversion: failed to build openraft membership: {}",
                e
            ))
        })
    }

    fn decode_entry_key(&self, key: &[u8], legacy_dir: &str) -> FsResult<u64> {
        if key.len() != 8 {
            return err_box!(format!(
                "journal conversion: legacy journal {} has an entry key of length {} (expected 8)",
                legacy_dir,
                key.len()
            ));
        }
        Ok(RocksUtils::u64_from_bytes(key)?)
    }

    fn progress_interval(total: u64) -> u64 {
        (total / 20).max(1000).min(total.max(1))
    }

    fn convert_entry(raw: LegacyEntry, committed_index: u64) -> FsResult<Entry> {
        let index = raw.index;
        let term = raw.term;
        let entry_type = raw.get_entry_type();
        let payload = match entry_type {
            EntryType::EntryNormal => {
                if raw.data.is_empty() {
                    EntryPayload::Blank
                } else {
                    EntryPayload::Normal(LabCommand::new(raw.data))
                }
            }
            EntryType::EntryConfChange => {
                if index > committed_index {
                    return err_box!(format!(
                        "journal conversion: legacy journal contains an uncommitted EntryConfChange at index {} (term {}); let the legacy cluster commit or discard it before converting",
                        index, term
                    ));
                }
                // Legacy startup takes the effective membership from the persisted
                // ConfState/configured group; config-change entries only advance
                // the applied watermark.
                EntryPayload::Blank
            }
            EntryType::EntryConfChangeV2 => {
                return err_box!(format!(
                    "journal conversion: legacy journal contains an EntryConfChangeV2 at index {} (term {}), which openraft cannot represent",
                    index, term
                ));
            }
        };
        Ok(<Entry as RaftEntry>::new(
            Self::synthetic_log_id(term, index),
            payload,
        ))
    }

    fn convert_vote(&self, hard_state: &HardState) -> FsResult<Option<Vote>> {
        let conf = self.conf.journal.clone();
        if hard_state.term == 0 {
            return Ok(None);
        }
        let node = if hard_state.vote == 0 {
            // openraft identifies a leader candidate by node id even while a vote is
            // still uncommitted; keep the legacy term and attribute it locally.
            conf.node_id()?
        } else {
            hard_state.vote
        };
        Ok(Some(Vote::new(hard_state.term, node)))
    }

    fn convert_committed(
        &self,
        hard_state: &HardState,
        last_index: u64,
        snapshot_log_id: Option<LogId>,
        entries: &[Entry],
    ) -> FsResult<Option<LogId>> {
        let legacy_dir = self.base.as_str();
        let commit = hard_state.commit;
        if commit == 0 {
            return Ok(None);
        }
        if let Some(snapshot_log_id) = snapshot_log_id {
            if commit < snapshot_log_id.index {
                return err_box!(format!(
                    "journal conversion: legacy journal {} committed index {} is below snapshot index {}",
                    legacy_dir, commit, snapshot_log_id.index
                ));
            }
            if commit == snapshot_log_id.index {
                return Ok(Some(snapshot_log_id));
            }
        }
        let Some(found) = entries
            .iter()
            .find(|entry| entry.log_id_parts().1 == commit)
            .map(|entry| entry.log_id())
        else {
            return err_box!(format!(
                "journal conversion: legacy journal {} committed index {} has no converted log entry (tail {})",
                legacy_dir, commit, last_index
            ));
        };
        Ok(Some(found))
    }

    fn write_staging(&self, converted: &ConvertedJournal) -> FsResult<()> {
        let conf = self.conf;
        let staging = self.staging.as_str();
        info!(
            "journal conversion: writing converted journal to staging directory {}",
            staging
        );
        let staging_conf = conf.journal.rocksdb.clone().set_dir(staging);
        let mut store = RocksLogStorage::new(staging_conf, true)?;
        self.rt.block_on(async {
            if let Some(snapshot) = converted.snapshot.clone() {
                let _ = store.save_snapshot(snapshot).await?;
            }
            if !converted.entries.is_empty() {
                let (tx, rx) = Config::oneshot::<Result<(), std::io::Error>>();
                store
                    .append(converted.entries.clone(), IOFlushed::signal(tx))
                    .await?;
                rx.await
                    .map_err(|e| {
                        FsError::from(format!(
                            "journal conversion: staging append callback dropped: {}",
                            e
                        ))
                    })?
                    .map_err(|e| {
                        FsError::from(format!(
                            "journal conversion: staging append flush failed: {}",
                            e
                        ))
                    })?;
            }
            if let Some(vote) = &converted.vote {
                store.save_vote(vote).await?;
            }
            if let Some(committed) = converted.committed {
                store.save_committed(Some(committed)).await?;
            }
            if let Some(last_purged) = converted.last_purged {
                store.purge(last_purged).await?;
            }
            Ok::<(), FsError>(())
        })?;
        drop(store);
        info!(
            "journal conversion: staging journal written ({} entries)",
            converted.entries.len()
        );
        Ok(())
    }

    fn validate_staging(&self, converted: &ConvertedJournal) -> FsResult<()> {
        let rt = self.rt;
        let conf = self.conf;
        let staging = self.staging.as_str();
        info!(
            "journal conversion: validating converted journal in staging directory {}",
            staging
        );
        let staging_conf = conf.journal.rocksdb.clone().set_dir(staging);
        let mut store = RocksLogStorage::new(staging_conf, false)?;
        rt.block_on(async {
            let snapshot = store.read_snapshot().await?;
            if snapshot != converted.snapshot {
                return err_box!(
                    "journal conversion: staging snapshot does not match converted snapshot"
                        .to_string()
                );
            }

            let state = store.get_log_state().await?;
            let expected_last = converted
                .entries
                .last()
                .map(|entry| entry.log_id())
                .or(converted.last_purged);
            if state.last_purged_log_id != converted.last_purged {
                return err_box!(format!(
                    "journal conversion: staging last_purged mismatch: expected {:?}, got {:?}",
                    converted.last_purged, state.last_purged_log_id
                ));
            }
            if state.last_log_id != expected_last {
                return err_box!(format!(
                    "journal conversion: staging last_log mismatch: expected {:?}, got {:?}",
                    expected_last, state.last_log_id
                ));
            }

            let vote = store.read_vote().await?;
            if vote != converted.vote {
                return err_box!(format!(
                    "journal conversion: staging vote mismatch: expected {:?}, got {:?}",
                    converted.vote, vote
                ));
            }

            let committed = store.read_committed().await?;
            if committed != converted.committed {
                return err_box!(format!(
                    "journal conversion: staging committed mismatch: expected {:?}, got {:?}",
                    converted.committed, committed
                ));
            }

            for expected in &converted.entries {
                let index = expected.log_id_parts().1;
                let retained = store.entry_at_retained(index).await?;
                if retained.as_ref() != Some(expected) {
                    return err_box!(format!(
                        "journal conversion: staging retained entry mismatch at index {}",
                        index
                    ));
                }
            }

            let visible_floor = converted
                .last_purged
                .map_or(0, |purged| purged.index.saturating_add(1));
            let first_visible = converted
                .entries
                .partition_point(|entry| entry.log_id_parts().1 < visible_floor);
            let visible = &converted.entries[first_visible..];
            let mut offset = 0;
            while offset < visible.len() {
                let end = (offset + 1024).min(visible.len());
                let first = visible[offset].log_id_parts().1;
                let last = visible[end - 1].log_id_parts().1;
                let fetched = store.try_get_log_entries(first..=last).await?;
                if fetched.as_slice() != &visible[offset..end] {
                    return err_box!(format!(
                        "journal conversion: staging visible log read mismatch at {}..={}",
                        first, last
                    ));
                }
                offset = end;
            }
            Ok::<(), FsError>(())
        })?;
        drop(store);
        info!(
            "journal conversion: staging journal validation passed for {} entries",
            converted.entries.len()
        );
        Ok(())
    }
}

#[cfg(test)]
#[path = "legacy_convert_tests.rs"]
mod tests;
