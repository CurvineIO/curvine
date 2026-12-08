# Production tuning

This guide describes the defaults that ship with Curvine and the knobs that
matter when a cluster is used for large object-store loads or for training
reads through FUSE. The defaults are chosen for a general-purpose cluster;
the notes below say when to move away from them and what each move costs.

## FUSE client

FUSE is the read path for training jobs. A single `curvine-fuse` daemon copies
every read, so both the kernel queue depth and the daemon's CPU budget matter.

| Key | Default | Notes |
| --- | --- | --- |
| `max_background` | 1024 | In-flight kernel FUSE requests. The old 256 serialized concurrent readers; 1024 lets ~128 concurrent readers run. Lower it only on memory-constrained nodes. |
| `congestion_threshold` | 768 | Requests above this mark count as congestion and queue in the kernel. Keep it at 75% of `max_background`. |
| `client.read_chunk-size` | 256KB | Size of one read RPC. Larger chunks lower request rate but waste memory per opened file. |
| `client.read-chunk-num` | 12 | Per-file prefetch chunks; `256KB × 12` keeps a 3 MiB read window. |
| `entry_timeout` / `attr_timeout` | 60s | Kernel dentry and attribute caches. At 1s every cold path lookup re-walks every ancestor directory; with UFS-backed mounts each ancestor is a `HEAD` to the object store (tens to hundreds of ms at a distant endpoint). |

`entry_timeout`/`attr_timeout` are served from the kernel; freshness is
enforced by cache invalidation, not by the timer. A deployment that requires
cross-client metadata freshness tighter than a minute should lower them
(e.g. `--entry-timeout 1s --attr-timeout 1s`) or set them to `0`.

Give the daemon real CPU: it is CPU-bound. A 2-core limit caps a cold read at
roughly 1 GB/s even with the queue and window above; 8–16 cores are enough for
a 100 GbE-class node.

Known bad settings — all measured slower or hung:

* `--direct-io`, or 4 MiB read chunks: the daemon hangs or reads stall.
* `--client.read-parallel 4`, `--client.read-pipeline-depth 2..4`: throughput
  drops (2.9 → 1.2–1.8 GB/s in one benchmark).
* `--enable-splice`: no gain.
* `--client.short-circuit false` or disabling read-ahead: slower, and the p90
  collapses in the read-ahead case.

## Load and export (`[job]`)

One load task reads one object through `load_parallel_streams` sequential
streams; each stream keeps `ufs_read_concurrent` range requests of
`ufs_read_chunk_size` bytes in flight. The in-flight buffer per task is
therefore

```
load_parallel_streams × ufs_read_concurrent × ufs_read_chunk_size
= 16 × 4 × 4 MiB = 256 MiB   (defaults)
```

and a worker holds `worker_max_concurrent_tasks` such tasks. Size the worker
memory limit for that product before raising any of the three; the failure
mode of overshooting is a worker OOM, not a slower load.

| Key | Default | Notes |
| --- | --- | --- |
| `load_parallel_streams` | 16 | An object is split into `len / load_min_bytes_per_stream` streams (32 MiB floor), capped by this value. |
| `ufs_read_chunk_size` | 4MiB | Range size of one UFS request. The object-store default of 1–2 MiB cannot fill a distant link from a single stream. |
| `ufs_read_concurrent` | 4 | Range requests in flight per stream. |
| `worker_max_concurrent_tasks` | 100 | Count ceiling per worker. Raise it with the byte budget, not instead of it. |
| `worker_max_queued_tasks` | `0` (= 2× concurrency) | Tasks waiting for a permit. Beyond this the worker rejects new tasks with a retryable response, which paces dispatch. |
| `task_timeout` | 7d | One task's execution budget. A 1h budget throws away bytes already transferred when a large object crosses a slow link or an S3 connection resets. Lower it if a deployment prefers a tighter retry loop. |
| `task_report_interval` | 10s | Progress reports; also the effective lower bound of the adaptive-concurrency probe window. |

Mounts can override the stream knobs per mount with
`load_task.parallel_streams`, `load_task.min_bytes_per_stream`,
`opendal.read_chunk_size` and `opendal.read_concurrent` properties, which is
the right place for a bucket that needs different behaviour.

### Global adaptive concurrency (`[transfer.global_adaptive_concurrency]`)

When all workers share one egress, per-worker probing cannot find the knee:
the gain one worker measures is bandwidth taken from the others. The transfer
service can instead own one cluster-wide in-flight byte budget, probe it
against aggregate goodput, and hand each worker a quota.

```toml
[transfer.global_adaptive_concurrency]
enabled = true
inflight_bytes_range = "256MB..64GB"  # floor = price of one large task (256 MiB)
max_connections = 30000               # cluster-wide in-flight UFS requests
max_bandwidth = "300MB/s"             # goodput cap; enforced by shrinking the budget
```

Only one transfer service may run with this enabled. The low end of the range
is a hard floor and must cover one large task, otherwise large objects can
never be admitted; keep `[job.adaptive_concurrency]` as the per-worker memory
ceiling (`max_inflight_bytes`) when the global budget is on.

## Worker data-plane runtime

`[worker] transfer_io_threads` defaults to 32 and gives load/export/replication
their own async runtime. With `0` the data plane shares the RPC runtime, and a
task that writes blocks synchronously can starve `SubmitTask` and task reports
until they time out (`dispatch failed: deadline has elapsed`).
`transfer_blocking_threads` (default `max(worker_threads, 64)`) bounds concurrent
local block I/O; size it for `worker_max_concurrent_tasks × load_parallel_streams`
plus replication. Exceeding it queues writes, it does not fail them.

## Master

* `block_replication_enabled` defaults to `true`: the master replenishes
  under-replicated blocks from live workers. This is background read traffic;
  clusters that cannot afford it should disable it explicitly.
* `web_write_enabled` defaults to `false`. The master web port has no
  authentication, so the mutating routes (mount/unmount, `fs free`, UFS replay
  skip) stay off unless an operator enables them on a trusted network.
* `journal.snapshot_interval = "6h"`, `snapshot_entries = 1_000_000`: size the
  journal volume for the entry rate, and lower the interval if a restart's
  replay time matters more than snapshot cost.

## Client defaults

`[client] master_conn_pool_size` defaults to 16. A pool of 1 serializes
concurrent FUSE and load metadata RPCs behind one connection; 16 removes the
head-of-line blocking at the cost of up to 16 sockets per master per client.
Fleets with tens of thousands of clients may prefer a smaller pool.

The block size is a deployment choice: the Helm chart pins 64 MiB, the binary
default is 128 MiB. A file smaller than the block size is a single block, which
also caps how many load streams it can use.

## Transfer service

* Run one replica. With SQLite the chart forces `Recreate`; with a
  cluster-wide adaptive budget a second instance would spend the whole budget
  again, so keep it single-replica there too.
* Use a durable store (PostgreSQL/MySQL) for jobs that must survive a restart;
  the embedded/SQLite modes keep terminal jobs for 10 minutes, PostgreSQL for
  7 days.
* Give the process a `startupProbe`: recovering a job with millions of tasks
  from the store can take minutes, and a liveness probe with a short grace
  period will kill the process before it ever becomes ready.

## A/B checklist

Measure before and after on the same node, same data and same concurrency:

* `cv report` for capacity, live workers, inode and block counts;
* `GET /api/transfer/jobs` and `GET /api/transfer/concurrency` on the transfer
  web port for job progress and the budget/quota state;
* `GET /api/overview` on the master for the cluster summary;
* the FUSE daemon's own CPU usage: if it is pinned at its limit, no queue-depth
  change will help.
