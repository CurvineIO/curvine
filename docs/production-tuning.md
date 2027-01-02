# Production tuning

The shipped defaults are meant to be safe for any workload. This guide lists
the knobs worth changing on a large cluster that caches object-store data and
serves it through FUSE, what each change buys, and what it costs.

Numbers marked *measured* come from one deployment (see
[Where the numbers come from](#where-the-numbers-come-from)); treat them as an
indication, not a guarantee, and repeat the A/B on your own hardware. Numbers
marked *arithmetic* are computed from the configuration and were not measured.

## FUSE client (`[fuse]`, `[client]`)

| Key | Default | Tuned value | Cost of the tuned value |
| --- | --- | --- | --- |
| `fuse.max_background` | 1024 | — | Up to 1024 background (readahead/writeback) requests reach the daemon at once; each can carry up to `max_write` (~1 MiB, 256 pages), so the worst case is ~1 GiB of kernel-side request buffers per mount. |
| `fuse.congestion_threshold` | 768 | — | Keep it at or below `max_background`; 75% is the usual ratio. |
| `client.read_chunk_size` | 128KB | 256KB | Larger read RPCs and larger RPC buffers for every connection of that client. |
| `client.read_chunk_num` | 8 | 12 | The per-open-file read window is `read_chunk_size × read_chunk_num`: 1 MiB by default, 3 MiB tuned. |
| `fuse.entry_timeout`, `fuse.attr_timeout` | 1s | 60s on read-mostly mounts only | Changes made by other clients stay invisible for longer; see below. |
| `fuse.reader_idle_timeout` | 20s | — | An open handle gives back its UFS prefetch window (`opendal.read_chunk_size × opendal.read_concurrent`, 4 MiB at the defaults, plus the buffered chunk; OSS-HDFS and COSN give back their buffered 8 MiB chunk) after this long without a read. Raise it if a long pause in a sequential read should not cost one Range GET of up to `read_chunk_size` from the read position (the stream is rebuilt on the next contiguous chunk); `0` disables the reaper and the window stays until close. A running reaper is visible as `curvine_fuse_reader_reclaim_sweeps_total` and `curvine_fuse_reader_reclaim_released_total`. |

`max_background` and `congestion_threshold` are passed to the kernel when the
mount is initialized. They only matter for many concurrent readers or writers;
*measured* with 128 reader threads, raising 256/192 to 1024/768 took cold reads
from 2.9 to 3.3 GB/s with a 1 MiB × 4 read window and from 4.5 to 6.3 GB/s with
256 KB × 12. The default window (128 KB × 8) was not part of that comparison.

The read window is a `[client]` setting, so changing it in the cluster TOML
changes every client that reads that file. To tune a FUSE mount only, pass
`--client.read-chunk-size 256KB --client.read-chunk-num 12` to `curvine-fuse`.

Give the daemon CPU before raising queue depth. *Measured*: the daemon used
about 8 cores at 6.2 GB/s, and a 2-core limit held the same workload near
1 GB/s.

Settings that *measured* slower or failed in the same benchmark: `--direct-io`
and 4 MB read chunks (reads hung), `--client.read-parallel 4` and
`--client.read-pipeline-depth 2..4` (2.9 → 1.2–1.8 GB/s), `--enable-splice` (no
gain), `--client.short-circuit false` and disabling read-ahead (slower).

### Metadata timeouts and freshness

There is no master-to-client invalidation. A mount invalidates its caches only
for operations issued through that same mount, so `entry_timeout` and
`attr_timeout` are the freshness bound for everything other clients change.

Two layers hold metadata:

* the kernel keeps a looked-up name for `entry_timeout` and its attributes for
  `attr_timeout`;
* `curvine-fuse` keeps the status it fetched for `meta_cache_timeout`. When
  that key is unset it follows `attr_timeout`, and `enable_meta_cache` is then
  on whenever the window is non-zero.

The layers add up: the daemon may answer the kernel from a copy that is about
to expire, and the kernel then trusts the answer for its own timeout. A file
that this mount has already looked up or listed can therefore keep its old size, mtime
and mode, or stay visible after another client removed it, for up to
`meta_cache_timeout + attr_timeout` (and `+ entry_timeout` for the name). That
is about 2 s with the defaults and 120 s for attributes (180 s for a name) with
both timeouts at 60 s.

Names this mount has not seen yet are not cached by the kernel: `negative_timeout`
defaults to 0, so the kernel asks again on every lookup. The daemon still
answers from its own directory scan while that is valid, so a name created by
another client appears within `meta_cache_timeout` (immediately when
`enable_meta_cache` is off). Directory listings are read from the backend on
every `opendir`.

Raise the timeouts only for mounts whose content other clients do not modify
(a read-only dataset cache, for example), and say so explicitly:

```toml
[fuse]
entry_timeout = "60s"
attr_timeout = "60s"
# Optional: keep the daemon-side window short while the kernel caches for 60s.
# meta_cache_timeout = "1s"
```

Why it can be worth it: after the kernel entry of a directory expires, the next
path walk through it asks the daemon again. On a `cache_mode` mount the status
of a directory is taken from the UFS, so each expired ancestor costs one
object-store request. *Measured* against a bucket about 125 ms away: opening a
file whose ancestors had expired took 130–266 ms with 1 s timeouts and about
5 ms with 60 s, and a small-file read benchmark went from 637 to 13,323 files/s.
Mounts whose directories are served by the master (`fs_mode`, or no UFS) do
not pay that request, and have much less to gain.

## Master connections (`[client] master_conn_pool_size`)

The default is 1: each client keeps one connection per master, which lets a
master serve the largest number of clients. With the default
`master.meta_request_concurrent = true`, the master works on at most
`master.conn_limit` (8) requests of one connection at a time, so one client has
at most `master_conn_pool_size × conn_limit` metadata requests in flight.

Raise the pool on the few clients that issue many concurrent metadata requests
(a FUSE daemon serving hundreds of threads, a worker running many load tasks).
Each such client then holds that many sockets on every master. Keep 1 for
fleets of many small clients, such as one client per executor.

The Java binding carries its own copy of the client defaults (`FilesystemConf`:
`master_conn_pool_size = 1`, `read_chunk_size = "128KB"`, `read_chunk_num = 8`)
and always sends them, so the cluster TOML does not change a Java client. Set
`fs.cv.master_conn_pool_size`, `fs.cv.read_chunk_size` and
`fs.cv.read_chunk_num` in its Hadoop configuration instead.

## Load and export (`[job]`)

One load task copies one object through up to `load_parallel_streams` streams;
each stream keeps `ufs_read_concurrent` range requests of `ufs_read_chunk_size`
bytes in flight. Per task that is

```
load_parallel_streams × ufs_read_concurrent × ufs_read_chunk_size
=  8 × 4 × 2 MiB =  64 MiB   (defaults)
= 16 × 4 × 4 MiB = 256 MiB   (tuned for a distant object store)
```

and a worker runs up to `worker_max_concurrent_tasks` (100) tasks, so the
*arithmetic* upper bound is 6.4 GiB of read buffers per worker with the
defaults and 25.6 GiB with the tuned values. Only objects large enough to use
every stream reach it: a stream is added per `load_min_bytes_per_stream`
(32 MiB) of object length.

| Key | Default | Notes |
| --- | --- | --- |
| `load_parallel_streams` | 8 | Cap on streams per object. |
| `ufs_read_chunk_size` | 2 MiB | Size of one UFS range request. |
| `ufs_read_concurrent` | 4 | Range requests in flight per stream. |
| `worker_max_concurrent_tasks` | 100 | Tasks a worker runs at once. |
| `worker_max_queued_tasks` | 0 (= 2 × concurrency) | Running plus waiting tasks; beyond it the worker rejects new tasks with a retryable response. |
| `task_timeout` | 1h | Time budget of one task attempt; see below. |

If you raise streams or chunk size, bound the bytes rather than trusting the
task count: `[job.adaptive_concurrency] enabled = true` admits tasks against an
in-flight byte budget probed inside `inflight_bytes_range` (default
`"16MB..8GB"`), with `worker_max_concurrent_tasks` still the count ceiling.
Size the worker memory limit for the upper end of that range. A mount can
override the stream settings with the `load_task.parallel_streams`,
`load_task.min_bytes_per_stream`, `opendal.read_chunk_size` and
`opendal.read_concurrent` properties.

### `task_timeout`

`task_timeout` is checked between I/O steps of an attempt. When it is exceeded
the attempt fails and a retry starts the object again from the first byte, so
an object that cannot be copied within `task_timeout` never completes: at
100 MiB/s the default of 1h covers objects up to roughly 350 GiB. Raise it
(for example `task_timeout = "7d"`) for larger objects or slower links.

It does not interrupt a step that is stuck. A stuck step is ended by its own
deadline instead:

* a read or write chunk, `stat` and `open` on an OpenDAL-backed UFS:
  `opendal.operation_timeout` (30s, mount property);
* the commit of an uploaded object: `opendal.commit_timeout` (600s);
* data RPCs to Curvine workers: `client.data_timeout_ms` (300 s).

UFS adapters that do not go through OpenDAL rely on the timeouts of their own
client library. Before raising `task_timeout` on such a mount, check that a
stalled read fails there, because a slow attempt keeps its concurrency permit
and its buffers until it finishes or the budget runs out.

## Worker data-plane runtime (`[worker]`)

`transfer_io_threads` defaults to 32: load, export and replication tasks run
on their own async runtime. With `0` they share the RPC runtime, where the
synchronous block writes of a transfer task can stall request handling until
task submissions and reports time out.

The runtime is built at startup by every worker that has a non-zero value,
whether or not it ever runs a transfer, so a worker's thread count grows by 32
plus `transfer_blocking_threads` unconditionally. Deployments that want the
previous footprint set `transfer_io_threads = 0` (still supported).

`transfer_blocking_threads` (default `max(64, 2 × CPUs)`) bounds concurrent
local block I/O of that runtime. A write that finds the pool full waits; it
does not fail.

## COSN mounts: embedded libhdfs JVM

COSN mounts run through libhdfs, which creates a JVM inside the Curvine process
that opens a COSN mount — worker, transfer, a fuse client built with
`--ufs cosn`, or a CLI probe — on the first COSN access. With no explicit heap
flags that JVM's max heap is **1/4 of physical RAM** (30 GiB on a 126 GB host),
and the committed heap stays resident after a load until a Full GC. Count it
when sizing a worker or placing it next to YARN: reserve
`Curvine process memory + 1/4 physical RAM` per Curvine process that holds a
COSN JVM (a worker and a fuse client on the same node hold two), or one of them
becomes the OOM victim.

To size it explicitly, export `LIBHDFS_OPTS` (for example
`LIBHDFS_OPTS="-Xmx4g -XX:MaxMetaspaceSize=512m"`) in `conf/curvine-env.sh`
and restart the Curvine processes that carry the JVM (worker, transfer, fuse
client). Below ~4 GiB, concurrent 8 MiB COSN preads fail with
`java.lang.OutOfMemoryError: Java heap space`; the full tuning notes and
verification commands are in
[curvine-ufs-cosn/README.md](../crates/adapters/curvine-ufs-cosn/README.md#embedded-libhdfs-jvm).

## Block replication (`[master]`)

`block_replication_enabled` defaults to `true`. When a replica is lost — its
worker is removed after `worker_lost_interval` (10m), the worker reports the
replica unusable, or a full block report no longer lists it — the master has a
surviving replica copied to another worker, at most
`block_replication_concurrency_limit` (1000) copies at a time. A block whose
last replica is gone has no source and is not repaired.

The cost is worker-to-worker traffic after a worker loss. A worker that stays
away longer than `worker_lost_interval` has its blocks copied elsewhere, so
keep planned restarts shorter than that or raise the interval for the
maintenance window. Whether the surplus replicas are removed when that worker
comes back with its blocks has not been verified; assume they keep occupying
cache space until the files are freed or expire.

An upgrade turns this on for an existing cluster: on a deployment that already
runs `replicas > 1`, the master starts copying any missing replica as soon as
it notices one, with no other change. To keep the previous behaviour — a lost
replica is never replenished — set `master.block_replication_enabled = false`.

## Transfer jobs (`[transfer]`)

`max_tasks_per_transfer` defaults to 100,000. It counts the files a job has to
copy (files an incremental plan skips do not count); a larger job is rejected
while planning with `Transfer <job> files exceeds 100000`.

The limit bounds memory. The planner builds the whole task list before it is
stored, and in the default embedded mode the transfer service and its store
live in the master's heap for as long as the job is kept (10 minutes after it
ends). *Measured* with synthetic records (71–156 byte source URIs): 1.3–2.2 KB
of heap per task in the planner's list and 1.6–2.5 KB per task in the
in-memory store, allocator overhead not included.

| `max_tasks_per_transfer` | Heap for the task list (*arithmetic* from the per-task figure) |
| --- | --- |
| 100,000 (default) | 0.13–0.25 GB |
| 1,000,000 | 1.3–2.5 GB |
| 7,000,000 | 9–17.5 GB |

To load a dataset with more files, either split it into several jobs by
prefix, or raise the limit and give the process that plans the job that much
headroom. For limits in the millions run the transfer service standalone
(`mode = "standalone"`) with a SQL store, so the task list is in the master's
heap neither during nor after planning.

## Where the numbers come from

* FUSE throughput: one node with 8 NVMe drives and 48 cores; 16 processes × 8
  threads issuing 8 MiB `preadv` calls over a 5 TB columnar dataset that was
  already cached in Curvine. With `max_background = 1024`, a 256 KB × 12 read
  window and 60 s metadata timeouts, four runs reached 5.9–6.4 GB/s; a parallel
  file system mounted on the same node reached 5.7–6.2 GB/s on the same runs.
* Metadata timeouts: a read-only `cache_mode` mount of a bucket in another
  region (about 125 ms per request); 42,216 files, 57 GiB, read by 4 processes
  × 32 threads.
* Task records: 100,000 records built the way the planner builds them, counted
  with a counting allocator.

Not measured: worker memory under the load settings above, any setting on a
cluster other than the one described, and the FUSE queue depth with the default
read window.

## A/B checklist

Change one knob at a time and compare on the same node, data and concurrency:

* `cv report` for capacity, live workers and block counts;
* `GET /api/transfer/jobs` on the transfer web port for job progress;
* `GET /api/overview` on the master web port for the cluster summary;
* the CPU usage of `curvine-fuse`: if it sits at its limit, queue depth and
  read window will not help.
