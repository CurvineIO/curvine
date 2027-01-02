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

use curvine_core_error::{err_box, CommonResult};
use curvine_openraft::log::RocksLogStorage as OpenRaftLogStorage;
use curvine_openraft::openraft_core::entry::{EntryPayload, RaftEntry};
use curvine_openraft::Entry as OpenRaftEntry;
use curvine_raft::raft::storage::{LogStorage, LogStore};
use raft::eraftpb::{Entry, EntryType};
use std::collections::HashMap;

/// The journal log behind whichever stack owns it. The raft-rs arm is the
/// `LogStore` that `journal.log_backend` selects (RocksDB or raft-engine);
/// the openraft arm is openraft's RocksDB log.
#[derive(Clone)]
pub enum JournalStore {
    RaftRs(LogStore),
    OpenRaft(OpenRaftLogStorage),
}

impl JournalStore {
    /// The raft-rs arm reports raft-engine sizes when `journal.log_backend = raft-engine`.
    pub fn get_rocksdb_metrics(&self) -> CommonResult<HashMap<String, u64>> {
        match self {
            JournalStore::RaftRs(store) => store.get_store_metrics(),
            JournalStore::OpenRaft(store) => store.get_rocksdb_metrics(),
        }
    }

    /// Both backends hand back the entry at one index or nothing: a missing
    /// index is the hole the replayer must not step over, so the reader never
    /// widens the window.
    pub(crate) async fn entry_at(&self, index: u64) -> CommonResult<Option<Entry>> {
        match self {
            JournalStore::RaftRs(store) => match store.scan_entries(index, index + 1) {
                Ok(mut entries) => Ok(entries.pop().filter(|entry| entry.index == index)),
                Err(e) => err_box!("cannot scan journal entry {}: {}", index, e),
            },
            JournalStore::OpenRaft(store) => match store.entry_at_retained(index).await {
                Ok(entry) => Ok(entry.map(to_raft_entry)),
                Err(e) => err_box!("cannot read journal entry {}: {}", index, e),
            },
        }
    }
}

/// An openraft entry as the raft-rs entry the replay path reads.
fn to_raft_entry(entry: OpenRaftEntry) -> Entry {
    let log_id = entry.log_id();
    let data = match entry.payload {
        EntryPayload::Normal(command) => command.as_bytes().to_vec(),
        // A blank or membership entry carries no metadata op, so the replayer
        // only advances its watermark past it.
        _ => Vec::new(),
    };

    Entry {
        entry_type: EntryType::EntryNormal.into(),
        term: log_id.leader_id.term,
        index: log_id.index,
        data,
        ..Default::default()
    }
}

#[cfg(test)]
mod tests {
    use super::JournalStore;
    use curvine_config::{JournalConf, LogBackend};
    use curvine_core_error::CommonResult;
    use curvine_raft::raft::storage::{LogStorage, LogStore};
    use curvine_runtime::common::{FileUtils, Utils};
    use raft::eraftpb::Entry;

    /// A freshly formatted raft-rs journal on `log_backend` holding entries
    /// 1..=3, each with its own payload.
    fn journal_with_entries(
        name: &str,
        log_backend: LogBackend,
    ) -> CommonResult<(JournalConf, LogStore, Vec<Entry>)> {
        let conf = JournalConf {
            journal_dir: Utils::test_sub_dir(format!(
                "journal-store-{}-{}",
                name,
                Utils::rand_str(6)
            )),
            log_backend,
            ..Default::default()
        };
        let log_store = LogStore::from_conf(&conf, true);
        let entries: Vec<Entry> = (1..=3)
            .map(|index| Entry {
                index,
                term: 2,
                data: format!("op-{index}").into_bytes(),
                ..Default::default()
            })
            .collect();
        log_store.append(&entries)?;
        Ok((conf, log_store, entries))
    }

    // With `journal.log_backend = raft-engine` the raft log lives in
    // raft-engine and the RocksDB journal is never written, so UFS replay
    // must read its entries through the LogStore it was given.
    #[tokio::test]
    async fn raft_rs_entry_at_reads_a_raft_engine_journal() -> CommonResult<()> {
        let (conf, log_store, entries) =
            journal_with_entries("raft-engine", LogBackend::RaftEngine)?;
        assert_eq!(log_store.backend(), LogBackend::RaftEngine);
        let store = JournalStore::RaftRs(log_store);

        for entry in &entries {
            assert_eq!(store.entry_at(entry.index).await?, Some(entry.clone()));
        }
        // Past the tail is the hole UFS replay stops at, not an error.
        assert_eq!(store.entry_at(4).await?, None);

        let metrics = store.get_rocksdb_metrics()?;
        assert!(
            metrics.contains_key("raft_engine_used_size_bytes"),
            "{metrics:?}"
        );

        drop(store);
        FileUtils::delete_path(&conf.journal_dir, true)?;
        Ok(())
    }

    #[tokio::test]
    async fn raft_rs_entry_at_reads_a_rocksdb_journal() -> CommonResult<()> {
        let (conf, log_store, entries) = journal_with_entries("rocksdb", LogBackend::Rocksdb)?;
        assert_eq!(log_store.backend(), LogBackend::Rocksdb);
        let store = JournalStore::RaftRs(log_store);

        for entry in &entries {
            assert_eq!(store.entry_at(entry.index).await?, Some(entry.clone()));
        }
        assert_eq!(store.entry_at(4).await?, None);

        let metrics = store.get_rocksdb_metrics()?;
        assert!(!metrics.is_empty());
        assert!(
            metrics.contains_key("db_rocksdb_is-write-stopped"),
            "{metrics:?}"
        );
        assert!(
            metrics.keys().all(|key| !key.starts_with("raft_engine_")),
            "{metrics:?}"
        );

        drop(store);
        FileUtils::delete_path(&conf.journal_dir, true)?;
        Ok(())
    }
}
