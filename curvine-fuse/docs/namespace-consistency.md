# FUSE namespace consistency across mounts

Each independent Curvine FUSE daemon maintains its own kernel dentry/page cache
and userspace dcache/metadata cache. A rename, unlink, or replacement performed
through one daemon does not proactively invalidate another daemon's kernel
cache. Under the default cache timeouts (`entry_timeout = 1s`,
`negative_timeout = 0`, `attr_timeout = 1s`), a positive name can remain
visible until `entry_timeout` expires and a negative lookup can remain cached
for `negative_timeout`. Local userspace metadata caching (`enable_meta_cache`)
and follower reads can introduce additional staleness.

When cache timeouts are disabled and each mount queries the master on every
lookup (`entry_timeout = 0`, `negative_timeout = 0`, `attr_timeout = 0`,
`enable_meta_cache = false`, `cache_readdir = false`, and
`follower_reads_enabled = false`), userspace lookup reconciles stale
single-link dentries, external replacements, and backend `ENOENT` removals on
contact with the master before subsequent renames, opens, or creates act on
cached paths.

For workloads requiring fresh namespace lookups across independent mounts,
configure **each** client as follows. This increases metadata RPC traffic and
does not provide cross-client linearizability for overlapping mutations or
kernel page-cache data coherence (enable `direct_io = true` in `[fuse]` as
well if cross-mount data reads must bypass the kernel page cache):

```toml
[fuse]
entry_timeout = 0
negative_timeout = 0
attr_timeout = 0
enable_meta_cache = false
cache_readdir = false

[client]
follower_reads_enabled = false
```

See [follower reads](../../docs/follower-reads.md) for the separate consistency
limits of that feature. The `_ms` timeout names remain supported as aliases.

## xfstests generic/732

`generic/732` assumes two mount paths share a superblock. Two independently
started FUSE daemons do not meet that precondition, even when they export the
same backend path. Classify the test as not applicable for that setup. To test
the shared-superblock case, bind mount the first Linux mount onto the second
path, and verify the two paths refer to the same mount device. A bind mount is
not an independent-client consistency test.

For a separate independent-client regression against live mounts, configure
both daemons as above, mount the same Curvine directory at two paths, and run:

```sh
python3 curvine-tests/regression/tests/fuse_cross_mount_rename.py /mount1 /mount2
```

The test verifies that the mounts have different device numbers, exercises the
rename sequence across both mounts (including content reads and negative
lookups after each step), and checks that `renameat2(RENAME_NOREPLACE)`
succeeds cleanly on the target mount. For in-process coverage against
`MiniCluster`, run `cargo test -p curvine-tests --test fuse_cross_mount_rename_test`.
