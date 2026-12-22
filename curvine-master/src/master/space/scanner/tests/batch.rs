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

use super::*;

#[test]
fn batch_keeps_snapshot_order_and_missing_slots() -> CommonResult<()> {
    let store = new_store("snapshot-batch")?;
    seed_basic(&store)?;
    let lease = store.begin_snapshot_scan()?;
    let reader = lease.snapshot_reader()?;
    write_batch(&store, &[file("late", 3003, 2001, 7)], &[])?;
    let keys = [3002_i64, 3003, 3001, 3002].map(i64::to_be_bytes);
    let mut records = reader.inode_records(&keys)?;
    for expected in [Some(3002), None, Some(3001), Some(3002)] {
        let record = records.next().unwrap()?;
        let view = record
            .as_deref()
            .map(MetadataCodec::decode::<InodeView>)
            .transpose()?;
        assert_eq!(view.map(|i| i.id()), expected);
    }
    assert!(records.next().is_none());
    assert!(lease.snapshot_reader()?.get_inode(3003)?.is_some());
    Ok(())
}

#[test]
fn point_scan_rejects_bad_root_and_oversized_child() -> CommonResult<()> {
    let store = new_store("point-guards")?;
    seed_basic(&store)?;
    let mut ctx = context(&Arc::new(AtomicBool::new(true)));
    assert!(run_point(&store, 3001, &ctx).is_err());
    assert!(run_point(&store, 9999, &ctx).is_err());
    let mut batch = store.new_batch();
    batch.put_cf_raw(
        RocksInodeStore::CF_INODES,
        3001_i64.to_be_bytes(),
        vec![0; 8192],
    )?;
    batch.commit()?;
    ctx.limits.max_inode_record_bytes = 4096;
    for result in [run_point(&store, 2001, &ctx), run_global(&store, &ctx)] {
        assert!(result
            .unwrap_err()
            .to_string()
            .contains("8192 bytes exceeds limit"));
    }
    Ok(())
}

#[test]
fn duplicate_directory_and_root_back_edge_are_not_revisited() -> CommonResult<()> {
    let store = new_store("point-repeat")?;
    seed_basic(&store)?;
    write_batch(
        &store,
        &[],
        &[
            (ROOT_INODE_ID, "duplicate".into(), 2001),
            (2001, "back".into(), ROOT_INODE_ID),
        ],
    )?;
    let ctx = context(&Arc::new(AtomicBool::new(true)));
    for snap in [
        run_point(&store, ROOT_INODE_ID, &ctx)?,
        run_global(&store, &ctx)?,
    ] {
        assert!(snap.stats.degraded);
        assert_eq!(snap.stats.anomaly_count, 2);
        assert_eq!(snap.root.directory_count, 3);
        assert_eq!(snap.root.file_count, 3);
        assert_eq!(snap.root.logical_bytes, 180);
    }
    Ok(())
}
