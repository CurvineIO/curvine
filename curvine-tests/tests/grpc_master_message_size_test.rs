// Copyright 2026 OPPO.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at http://www.apache.org/licenses/LICENSE-2.0

use curvine_core_error::CommonResult;
use curvine_fs_api::Path;
use curvine_model::MkdirOptsBuilder;
use curvine_runtime::runtime::RpcRuntime;
use curvine_tests::Testing;

#[test]
fn master_returns_a_directory_listing_above_twenty_mib() -> CommonResult<()> {
    const MIB: usize = 1024 * 1024;
    const ENTRIES: usize = 21;
    const ATTRIBUTE: &str = "user.payload";

    let cluster = Testing::builder().workers(0).build()?.start_cluster()?;
    let master = cluster.get_active_master_fs();
    let dir = "/large-listing";
    let opts = MkdirOptsBuilder::new()
        .create_parent(true)
        .x_attr(ATTRIBUTE.into(), vec![42; MIB])
        .build();
    for index in 0..ENTRIES {
        master.mkdir_with_opts(format!("{dir}/{index}"), opts.clone())?;
    }

    let fs = cluster.new_fs();
    let entries = cluster
        .clone_client_rt()
        .block_on(fs.list_status(&Path::from_str(dir)?))?;
    assert_eq!(entries.len(), ENTRIES);
    for entry in entries {
        assert_eq!(entry.x_attr[ATTRIBUTE].len(), MIB);
    }
    Ok(())
}
