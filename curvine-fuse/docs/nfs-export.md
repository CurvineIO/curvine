# NFS export of a Curvine dataset

The FUSE daemon can serve stable file handles, so a Linux `nfsd` can export a
Curvine dataset over NFSv4.1 through the FUSE mount. This document is the
operator runbook: what to configure, how to order restarts, what the client
matrix is, and how to re-run the qualification.

Status: **read-only, opt-in, off by default**. `fuse.export_mode` makes node ids
the backend inode ids, mounts the FUSE filesystem read-only, and refuses writers
before the backend is opened. Read-write export is out of scope until it has its
own durability and recovery contract.

Because `nfsd` decodes a handle on every RPC, a repeat lookup of a hot cold node
is answered from a bounded cache in front of the resolver instead of an RPC. The
master stays the source of truth: an entry lives for 250 ms, at most 256 chains
are kept, and a cached chain is only reused while the names it places still agree
with the daemon's dcache. Any doubt costs one `ResolveInode`. The counters are
`curvine_fuse_export_resolve_total{status=hit|miss|stale}` and
`curvine_fuse_export_resolve_rpc_total`.

## Why the profile exists

A file handle carries `(fsid, nodeid, generation)`. The kernel decodes it on
every RPC, asking the daemon for `LOOKUP(nodeid, ".")` whenever its own inode
cache is cold. With locally invented node ids the daemon cannot answer that
after a restart or an eviction, so `exportfs` reports a stale handle and every
export client breaks. In export mode `nodeid` is the backend inode id, which is
stable, and a cold node is rehydrated from the master's proof of its live
ancestry.

## Configuration

Set on every FUSE daemon that serves an export:

```toml
[fuse]
export_mode = true
# nfsd runs as root and reaches the mount as an unrelated uid.
fuse_opts = ["allow_other"]
attr_timeout = "1s"
entry_timeout = "1s"
negative_timeout = 0
```

The daemon verifies it can honour the invariant:

- the mount root must be a native Curvine directory with a backend id, and the
  dataset id is pinned on first status; a root that later reports another id is
  `ESTALE`, because the dataset behind the export was replaced;
- a create that cannot use a backend id fails instead of inventing one;
- the mount is read-only at the kernel level, and writer creation is rejected
  before the backend is opened;
- a dcache snapshot that was written before export mode is refused, since it
  carries invented ids.

## Export options

Pin the `fsid` to the dataset and never use `subtree_check`:

```
/data/export  10.0.0.0/24(ro,sync,no_subtree_check,all_squash,anonuid=65534,anongid=65534,fsid=782)
```

- `no_subtree_check` is required. With `subtree_check`, `nfsd` must reconnect
  every decoded dentry: `get_parent` plus a parent directory scan for each
  handle decode, then an ancestor permission walk. That is O(directory size) per
  NFS request over FUSE.
- `no_subtree_check` also removes `nfsd`'s own scope validation, so **scope
  enforcement is the daemon's job**: a handle that resolves outside the mount
  root, into `/.Trash/.pending`, or to a replaced dataset fails instead of
  serving bytes.
- `all_squash` plus an explicit anon id keeps clients from writing as root, even
  though the export is read-only anyway.
- Allowlist hosts. There is no `subtree_check` backstop if the daemon is
  bypassed.

## Restart and rollback order

Bring the pieces up in this order:

1. master, then workers (a write needs an allocatable worker, not just an open
   port);
2. `curvine-fuse` with `export_mode = true`;
3. `rpc.nfsd` and `exportfs -ra`;
4. clients (`mount -t nfs -o vers=4.1,proto=tcp`).

Shut down in reverse. Because `nfsd` pins the export path, **unexport before you
unmount**:

```
exportfs -u 127.0.0.1:/data/export
umount /mnt/curvine
# remount, then
exportfs -ra
```

An `umount` of a path `nfsd` still holds is busy and silently keeps the old
superblock, so a "restart" done that way tests nothing.

Handles survive a FUSE daemon restart because the node id is the backend inode
id; the export must be re-registered with `exportfs -ra`, otherwise `nfsd`
still points at the dead superblock and every request is `ESTALE`. After a
master restart a handle is valid only if the resolver can still prove the
inode; otherwise clients get `ESTALE`, which is the documented outcome rather
than silent reuse.

## What a client observes

| Situation | Result |
| --- | --- |
| Cold handle, inode alive | Recovery through `LOOKUP(nodeid, ".")`, then the original bytes |
| Name renamed by another client | The handle follows the inode; the new name serves the same bytes |
| Canonical name unlinked, hard link survives | The handle resolves through the surviving alias (`nlink` unchanged) |
| Name reused by a different inode | The path serves the replacement; the old handle is `ESTALE` |
| Every name of the inode removed | `ESTALE` for the handle, `ENOENT` for the path |
| Inode moved out of the exported root | `ESTALE` — scope is enforced in the daemon |
| FUSE daemon restarted, export re-registered | The same handle still reads the same inode |
| FUSE daemon restarted, export not re-registered | `ESTALE` until `exportfs -ra` |
| Write attempt | `EROFS` |

## Client matrix

| Client | Status |
| --- | --- |
| Linux `nfs-utils`, `vers=4.1,proto=tcp` | Qualified, single and two independent client mounts: mount, read, cold-handle recovery, cross-client rename, replacement, hard-link alias |
| Linux `vers=4.0` | Expected to work (same decode path); not run |
| macOS | Not qualified. Must be qualified or explicitly excluded before the feature is announced |
| Windows built-in NFS client | Out of scope: it requires NFSv3 |

## Qualification

`build/tests/nfs_export_test.sh` runs the matrix end to end: it brings up a
single-node cluster, mounts the export profile read-only, exports it through
`nfsd`, mounts two independent NFSv4.1 clients, and drives `name_to_handle_at` /
`open_by_handle_at` plus a second writable FUSE client for namespace changes. It
needs root and `nfs-kernel-server`/`nfs-common` (or `nfs-utils`). It ends with the
`ResolveInode` RPCs per handle open for the run, which is the number the bounded
cache exists to keep small.

```
sudo cargo build -p curvine-server -p curvine-fuse
sudo build/tests/nfs_export_test.sh
```

The script skips itself when `nfsd` is unavailable. It asserts on cold client
state (dropping caches) because NFS clients cache names and attributes, which
otherwise hides a rename made by another client.

Reference numbers from the qualifying host (kernel 7.0, `nfs-utils` 2.6,
`vers=4.1`, 200 handle opens on a warm cache): p50 0.11 ms with
`no_subtree_check`, p50 0.15 ms with `subtree_check`. The full matrix costs 4
`ResolveInode` RPCs for 5 handle opens, all of them cold-start cases; the ones
that repeat inside the 250 ms window are answered from the cache. The per-decode
cost that `subtree_check` adds shows up when the dentry is cold, which still needs
a per-opcode FUSE counter, so the operator decision rests on the design argument
above rather than on that measurement.

## Not covered

- Read-write export: no durability, lock, or recovery contract yet.
- A measured cold-decode cost for `subtree_check`: the resolver counters exist,
  a per-opcode FUSE counter does not, so the cold reconnect cost is still
  unmeasured.
- macOS qualification. The Linux client matrix covers two mounts on one host; a
  true multi-host run needs a second machine.
