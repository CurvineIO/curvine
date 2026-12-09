# FUSE namespace consistency across mounts

Each independent Curvine FUSE daemon has its own kernel dentry cache and
userspace metadata cache. A rename through one daemon does not invalidate the
other daemon's kernel dentries. A positive name can therefore remain visible
until its `entry_timeout` expires (the default is one second); a cached
negative name can similarly remain absent for `negative_timeout`. Local
metadata caching and follower reads can introduce additional staleness. These
timeouts are cache lifetimes, not an end-to-end freshness guarantee.

For example, if one mount caches `B/f`, a second mount renames it to `A/f`,
and the first mount then looks up `A/f`, the first mount can temporarily see
both names referring to the same inode. The second rename has already
succeeded on the master; an application may still fail a subsequent rename
locally because of the stale destination dentry.

For workloads requiring fresh namespace lookups across independent mounts,
configure **each** client with the following settings and disable follower
reads. This increases metadata traffic and does not establish a general
linearizability guarantee for overlapping operations or for file data.

```toml
[fuse]
entry_timeout = 0
negative_timeout = 0
attr_timeout = 0
enable_meta_cache = false

[client]
follower_reads_enabled = false
```

See [follower reads](../../docs/follower-reads.md) for the separate consistency limits of
that feature. The `_ms` timeout names remain supported as aliases.

## xfstests generic/732

`generic/732` assumes two mount paths share a superblock. Two independently
started FUSE daemons do not meet that precondition, even when they export the
same backend path. Classify the test as not applicable for that setup. To test
the shared-superblock case, bind mount the first Linux mount onto the second
path, and verify the two paths refer to the same mount device. A bind mount is
not an independent-client consistency test.

For a separate independent-client regression, configure both daemons as
above, mount the same Curvine directory at two paths, and run:

```sh
python3 curvine-tests/regression/tests/fuse_cross_mount_rename.py /mount1 /mount2
```

The test verifies that the mounts have different device numbers, exercises the
rename sequence, and checks that `renameat2(RENAME_NOREPLACE)` succeeds. It
requires Linux, a running cluster, and two writable mounts of the same backend
directory. It creates and removes a uniquely named test directory.
