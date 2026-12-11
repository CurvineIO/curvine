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

use curvine_runtime::common::Utils;
use prost::Message;
use protobuf::well_known_types::BytesValue;
use raft::eraftpb::Entry;
use raft_engine::{Command, Config, Engine, LogBatch, MessageExt};

// The released engine accepts rust-protobuf messages, while raft-rs uses
// prost. This test explores a wire-preserving envelope; it is not a storage
// implementation and does not establish corruption or crash safety.
struct Envelope;

impl MessageExt for Envelope {
    type Entry = BytesValue;

    fn index(entry: &Self::Entry) -> u64 {
        Entry::decode(entry.get_value()).unwrap().index
    }
}

fn envelope(entry: &Entry) -> BytesValue {
    let mut value = BytesValue::new();
    value.set_value(entry.encode_to_vec());
    value
}

#[test]
fn prost_entries_round_trip_through_released_raft_engine_after_reopen() {
    let dir = Utils::test_sub_dir(format!("raft-engine-codec-{}", Utils::rand_id()));
    let config = Config {
        dir,
        ..Default::default()
    };
    let entries: Vec<_> = (1..=3)
        .map(|index| Entry {
            index,
            term: 2,
            data: vec![index as u8],
            ..Default::default()
        })
        .collect();
    {
        let engine = Engine::open(config.clone()).unwrap();
        let mut batch = LogBatch::default();
        batch
            .add_entries::<Envelope>(1, &entries.iter().map(envelope).collect::<Vec<_>>())
            .unwrap();
        engine.write(&mut batch, true).unwrap();
    }
    let engine = Engine::open(config).unwrap();
    let mut stored = Vec::new();
    engine
        .fetch_entries_to::<Envelope>(1, 1, 4, None, &mut stored)
        .unwrap();
    let decoded: Vec<_> = stored
        .iter()
        .map(|e| Entry::decode(e.get_value()).unwrap())
        .collect();
    assert_eq!(decoded, entries);
}

#[test]
fn overwritten_suffix_and_compaction_survive_reopen() {
    let dir = Utils::test_sub_dir(format!("raft-engine-recovery-{}", Utils::rand_id()));
    let config = Config {
        dir,
        ..Default::default()
    };
    let entries: Vec<_> = (1..=5)
        .map(|index| Entry {
            index,
            term: 1,
            ..Default::default()
        })
        .collect();
    {
        let engine = Engine::open(config.clone()).unwrap();
        let mut batch = LogBatch::default();
        batch
            .add_entries::<Envelope>(1, &entries.iter().map(envelope).collect::<Vec<_>>())
            .unwrap();
        engine.write(&mut batch, true).unwrap();

        // An overlapping append replaces the suffix, even when it is shorter.
        let replacement = Entry {
            index: 3,
            term: 2,
            ..Default::default()
        };
        batch
            .add_entries::<Envelope>(1, &[envelope(&replacement)])
            .unwrap();
        engine.write(&mut batch, true).unwrap();

        // Use a synchronous batch so an error is returned to the caller.
        batch.add_command(1, Command::Compact { index: 2 });
        batch
            .put(1, b"floor".to_vec(), 2u64.to_be_bytes().to_vec())
            .unwrap();
        engine.write(&mut batch, true).unwrap();
    }
    let engine = Engine::open(config).unwrap();
    assert_eq!(engine.first_index(1), Some(2));
    assert_eq!(engine.last_index(1), Some(3));
    assert_eq!(
        engine.get(1, b"floor").unwrap(),
        2u64.to_be_bytes().to_vec()
    );
    let value = engine.get_entry::<Envelope>(1, 3).unwrap().unwrap();
    assert_eq!(Entry::decode(value.get_value()).unwrap().term, 2);
    assert!(engine.get_entry::<Envelope>(1, 4).unwrap().is_none());
}

#[test]
fn separate_groups_can_preserve_entries_across_a_snapshot_gap() {
    let dir = Utils::test_sub_dir(format!("raft-engine-gap-{}", Utils::rand_id()));
    let config = Config {
        dir,
        ..Default::default()
    };
    {
        let engine = Engine::open(config.clone()).unwrap();
        let mut batch = LogBatch::default();
        let old = Entry {
            index: 2,
            term: 1,
            ..Default::default()
        };
        batch.add_entries::<Envelope>(1, &[envelope(&old)]).unwrap();
        engine.write(&mut batch, true).unwrap();

        // A snapshot moves the logical floor to 11 while entry 2 is still
        // needed for UFS replay. The engine cannot append 11 to group 1:
        // its index must immediately follow 2. Keep the old group and append
        // the new tail to a second group in the same durable batch as the map.
        let new = Entry {
            index: 11,
            term: 2,
            ..Default::default()
        };
        batch.add_entries::<Envelope>(2, &[envelope(&new)]).unwrap();
        batch
            .put(0, b"active".to_vec(), 2u64.to_be_bytes().to_vec())
            .unwrap();
        engine.write(&mut batch, true).unwrap();
    }
    let engine = Engine::open(config).unwrap();
    assert_eq!(engine.get(0, b"active").unwrap(), 2u64.to_be_bytes());
    for (group, index) in [(1, 2), (2, 11)] {
        let value = engine.get_entry::<Envelope>(group, index).unwrap().unwrap();
        assert_eq!(Entry::decode(value.get_value()).unwrap().index, index);
    }
}
