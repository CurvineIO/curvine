# Cluster-wide transfer concurrency

`[transfer.global_adaptive_concurrency]` gives the tasks that copy data to or from a UFS (load, export, and the entries a mount resync loads) one in-flight budget for the whole cluster instead of one per worker. Use it when the cluster reaches its UFS through a shared bottleneck: a single egress gateway or NAT, a link with a fixed bandwidth, an object store that throttles per account.

Without it, every worker sizes its own concurrency (`[job.adaptive_concurrency]`, or the fixed `worker_max_concurrent_tasks`). That works when each worker has its own path to the UFS. Behind a shared bottleneck it does not: the gain one worker measures after growing is share taken from the others, so every worker grows, total goodput stays where it was, and each stream gets slower. The minimum is also per worker, so the cluster's floor is `workers x min` whatever the egress can carry.

## What it does

The transfer service owns one budget, in bytes of in-flight UFS read buffers, and probes it against the goodput of all workers together. Two things follow from the budget:

- **Quotas.** Each worker reports what it holds at least once per `sync_interval`, and sooner when a task arrives or finishes (at most ten times a second). It receives a quota, which becomes the target of its admission gate. Quotas come in whole tasks: a worker either gets room for one more task or nothing. A worker starts its tasks in the order they arrived, so a large object does not wait behind small ones that keep fitting into what is free.
- **Dispatch gate.** The scheduler prices each pending task and dispatches it only while the bytes already dispatched fit the budget plus what workers drain in two sync intervals. When large objects fill the link, tasks finish slowly, that allowance is less than one task, and nothing more is dispatched until a task ends. With short tasks the allowance is a couple of seconds of work, so a worker that finishes tasks quickly has the next one queued when one finishes. A task that goes out on the allowance is queued behind a worker that itself finishes that much before its next syncs, counted in whole tasks, and that frees the connections for it as well when `max_connections` is set. The allowances of many workers are not added up to queue a task behind one of them. The task waits there for room that its own worker frees, and asks for no quota meanwhile: with a claim of its own it would take the slot of whichever worker finishes a task next, and since it is queued behind a worker that already runs several, the budget would gather on a few workers. If the room has not come after six sync intervals, it is a queued task like any other and is given quota when there is some. A small task behind a worker that runs nothing but one larger task does not wait this way: that task makes room when it ends, which for a large object is minutes away, so the small one asks for quota like any queued task.

The budget is shared out by need: a max-min fair share of what each worker needs for the tasks it has. What is left over is headroom, and it goes to the workers that hold least, which is where the next dispatched tasks start. A growing budget therefore spreads over the workers instead of piling onto the ones that already have work, and so does a full one: while the budget covers what is running, the slot that a finished task frees is headroom again, and the tasks stay on as many workers as there are tasks for. After a cut, until the cluster has drained to the smaller budget, a freed slot goes to the workers that were cut below what they run. Least is counted in quota, not in speed: the controller does not know how fast a worker copies. Where some workers are several times slower than the rest, an even share of the tasks runs on them, and the probe makes up for it with a larger budget when the range allows one. A worker that joins a busy cluster takes part as soon as the budget has room that the busy workers' own tasks do not need, which is at the latest when the budget next grows. A worker whose tasks have waited two sync intervals with nothing running goes first.

**How the budget moves.** It starts at the low end of `inflight_bytes_range` and grows by half per probe window for as long as each step raises goodput by 15%. When two windows in a row gain nothing it returns to the last budget that did, and holds. From then on, every ten windows that the budget limited (sooner when goodput drops by a fifth) the probe tries a quarter less, then a quarter more, or one task more if that is larger. A smaller budget that costs nothing is kept. A larger one that gains 5% is kept as well. When it gains at least half as much as it is larger (an eighth for a quarter more) over the best of the last ten windows, the budget is clearly below the knee, and the probe goes on growing from it as it does at the start. The best window is the measure, not the last one, so a window that happens to copy more than the one before does not start a climb. A budget that is what limits the cluster therefore climbs until more of it buys nothing or `max_bandwidth` is reached, from wherever it is: after a restart, after a cut, or from a low end of one task.

A budget of fewer than eight tasks is measured with more patience. With three or four tasks in flight a window copies what those tasks happened to copy, a fifth more or less than the window before, and the best of ten such windows is more than one window with a task more usually shows. So a larger budget that was kept there has three windows to show the gain that resumes the climb: the one that kept it and the two after it. And when the climb from the low end stops at such a budget, what the larger budget copied in its last windows is forgotten, so that it is not what the next test has to beat with a task less. Tasks are counted in the largest task that any worker reports, running or queued: one object of 8 GiB among small ones makes a budget under eight times its price a budget of a few tasks, though it holds hundreds. The patience helps most at three tasks. At four to seven the climb from steady state still begins after two or three probe cycles more often than after one.

Two things bound that climb. Under `max_bandwidth`, no step goes past the budget that is worth the cap at the goodput just measured. And after a congestion cut the climb stops at the budget the cut left: beyond it the budget grows by one test per probe cycle, as it does near the knee. That bound fades more slowly than those tests grow the budget (it is twice as high after 45 windows without a cut), so the rest of a climb after a cut goes at their pace; the faster climb is for a budget that has sunk below the bound. A cut that leaves the budget at the low end sets no bound: requests retried there are not retried for the budget.

Running tasks are never preempted. After the budget goes down, by a test of the probe or by a cut, the cluster keeps in flight what it had until enough tasks have finished. Its windows are not judged meanwhile: what is copied then was earned by the budget before. Judged all the same, every smaller budget would look free. The wait lasts 30 windows at most. When tasks run for longer than that, a smaller budget the probe is trying cannot be measured: the probe gives that test up, returns to the budget it began with and goes on to try a larger one. A cut by `max_bandwidth` stands, and from then on the cap is applied to what is in flight, so it does not cut a second time for tasks that its first cut has yet to end.

Workers stop probing when this is enabled. `worker_max_concurrent_tasks` and `worker_max_queued_tasks` still apply. If `[job.adaptive_concurrency]` is enabled as well, the upper bound of its `inflight_bytes_range` remains each worker's ceiling, for tasks under the cluster-wide budget and for the others.

Three more limits can be set:

| Setting | Effect |
|---|---|
| `max_connections` | Cap on in-flight UFS requests across the cluster, enforced by quotas and by the dispatch gate like the byte budget. Small objects are priced by their length, so a million 1 KiB objects fit in 1 GiB of budget; this is what bounds their connections. |
| `max_bandwidth` | Cap on total goodput. The budget is scaled down when goodput is over the cap, and does not grow past what is worth the cap at the goodput of the last window, rounded up to a whole task. There is no data-path rate limiter, so expect about +-10% where goodput is steady, and up to one of the largest tasks more where task sizes are mixed. Where goodput swings from one window to the next the average stays under the cap by about that swing: one window read above the cap cuts the budget, and it grows back a step per probe cycle. The budget never goes below the low end of `inflight_bytes_range`, and one task always runs: if that much concurrency alone is over the cap, the cap does not hold and the service logs a warning. |
| `min_stream_rate` | Lowest acceptable goodput per in-flight request. When streams fall below it the budget shrinks (by at most a quarter per window), so large objects are not starved past their read deadline. The rate is the cluster's average over a window the budget limited: its goodput divided by the requests in flight. It does not see a single worker: one whose streams starve leaves the budget alone while the others keep the average up, and one slow source lowers the average, and with it the budget, for every worker. |

Congestion does not wait for a probe window. Every two sync intervals the controller compares the retried requests the workers report (refused connections, resets, timeouts, throttling responses) with the requests made. Retried requests come several at a time: one connection that is reset fails every range a task was reading over it. Fewer than ten of them are therefore not read as a rate. The requests of successive checks are judged together until ten of them were retried, until they are a thousand, or for sixty sync intervals (a minute with the default), whichever comes first. A cluster that makes a thousand requests between two checks is judged at every check; one at the low end of the range, which makes a hundred, on up to ten checks' worth. Above 1% the controller cuts the budget and the connection cap by 30%, above 10% by half, then skips two checks so requests that were already failing do not count twice. What this leaves unanswered: up to nine retried requests in a thousand, or in a minute, however few requests they were among.

The connection cap is taken from the requests actually in flight, so it bites at once. It is never cut below 8 connections: requests that still fail there are not failing because of concurrency. Nor is it cut below the connections that the bytes in flight hold in ranged reads (those bytes divided by `ufs_read_chunk_size`), counted up to the low end of `inflight_bytes_range`: 120 for three tasks of 80 MB with the default 2 MB. The budget does not go below its low end, and a cap below the connections of its tasks would decide in its place how many run. Objects smaller than a range hold a connection each, which is more than that for their bytes, and there the cap is what a cut lowers, also under a low end that was raised to skip the climb. A lower `max_connections` still holds. After a cut that lowered the budget, the budget does not grow for three probe windows. A cut while the budget is at the low end lowers nothing, and the probe goes on as it was: a climb that had just begun is not stopped by it. The connection cap recovers 10% per probe window without a cut. When the probe raises the budget, the cap is raised with it to the connections the new budget holds, so a cap that a cut left behind is never what a climbing budget waits for.

Retries are counted by the OpenDAL-based UFS adapters (S3, OSS and the like), and only on mounts that cross the shared egress. Adapters that are not built on OpenDAL (HDFS, OSS-HDFS, COSN) do not report them, so on those the budget follows goodput alone.

All of these are **best effort**. Quotas move between workers without a handshake and running tasks are never preempted, so the cluster can exceed a limit for about one sync interval, or, when a limit drops or the shares change, for as long as the tasks that were already running. How far it is over is reported: `in flight over quota` of `cv transfer concurrency` and `transfer_concurrency_bytes{kind="overshoot"}` are what workers have in flight above their quotas.

## Configuration

```toml
[transfer.global_adaptive_concurrency]
enabled = true
inflight_bytes_range = "64MB..64GB"   # range the cluster-wide budget is probed in
max_connections = 0                   # 0 = unlimited
max_bandwidth = ""                    # e.g. "400MB/s"; empty = probe to the knee
min_stream_rate = ""                  # e.g. "1MB/s"; empty = unconstrained
probe_window = "10s"
sync_interval = "1s"
quota_ttl = "5s"
```

The section must be the same on the transfer service (or the masters, when transfer is embedded) and on every worker: the service needs it to run the budget, the workers need it to report to the service instead of admitting on their own.

`inflight_bytes_range` is cluster-wide. Its low end is where the probe starts and should be at least one task's price (`load_parallel_streams x ufs_read_concurrent x ufs_read_chunk_size`, 64 MiB with the defaults). It does not have to be sized for the cluster (`workers x task price`): the probe climbs from it as long as more budget buys goodput, by half per window. From 256 MB that is 2 GB in six windows and 13 GB, which is 160 tasks of 80 MB, in twelve: two minutes with the default window. A low end of only three or four tasks can cost more than that. Windows of so few tasks differ by a fifth for no reason, and when the climb stops early because of it, or a congestion cut brings the budget down to the low end, the budget waits there for the probe's next test, ten windows away, and for that test to be won. In a simulated cluster of 78 workers one start in twenty took 23 windows instead of 12. A low end of a dozen tasks does not stop a climb early that way, and neither does a job of smaller objects; a budget that has settled below the knee waits for its next test at any size. The upper end is where that climb stops when nothing else does. Where the workers do not share a bottleneck (each has its own path to the UFS) and `max_bandwidth` is not set, more budget buys goodput until every worker is saturated, and the probe takes the budget there: set `max_bandwidth`, or an upper end you are willing to run at. To skip the climb, or to get a cluster out of a state you do not trust, raise the low end on the running service with `cv transfer concurrency --inflight-bytes-range`, or place the budget once with `set-target` (see [Watching and adjusting](#watching-and-adjusting)). A task larger than the budget and the dispatch allowance together still runs, but alone: once it has been refused, nothing smaller is dispatched until the cluster has drained and it has gone out. Every other job waits for the tasks that are running at that moment, so keep the low end above the largest task. The same holds for a task with more requests than `max_connections` (`load_parallel_streams x ufs_read_concurrent` for a large object): it runs alone and over the cap, so set the cap to several tasks' worth.

`probe_window` does not have to cover a task from start to end: goodput is counted as bytes are copied, not as tasks complete. Tasks that run for more than 30 windows (five minutes with the default) outlast the wait for a lowered budget described above. Unless a quarter of what is in flight ends within that wait, the probe then finds no smaller budget, and only `max_bandwidth`, `min_stream_rate` and congestion cuts lower it; raise `probe_window` if such tasks are the rule and the budget should still be probed downwards. It must be at least `3 x sync_interval`, and so must `quota_ttl`.

A mount whose UFS is reached without crossing the shared egress (an object store in the same data centre) can opt out with the mount property `transfer.egress_group=none`. Its tasks are then dispatched as if this feature were off, and its retries are not counted. Curvine-to-Curvine copies are never counted. A `file://` mount is not counted either, unless the property names a group (any value other than `none`, e.g. `default`): that is for a network file system reached through the egress.

## One transfer service only

Two transfer services would each hand out the whole budget. So:

- startup fails when `transfer.endpoints` lists more than one entry while this is enabled;
- a running service that sees another one stops dispatching controlled tasks, logs an error, and reports `conflict`. It notices through a job lease that another owner keeps renewing, or through a worker that keeps returning with another controller's id. Pending tasks stay pending and dispatch resumes on its own once only one service is left.

A rolling restart briefly shows two services; the conflict only takes effect when the evidence persists for more than `2 x quota_ttl`. Prefer the `Recreate` strategy for a standalone transfer Deployment.

Embedded transfer is a single service by construction: only the serving master schedules.

The budget is not persisted. After a restart or a master failover the new controller resumes from the quotas workers still hold instead of ramping from the minimum, whichever worker it hears first. Where the workers run at least half of what they hold, that budget was in force, and the controller goes on from it as from one it had settled at. Where they hold it and run less, the cluster was idle at whatever budget the controller before had come to: the new one takes that budget and goes on with the ramp, as on a first start. It also starts with the ramp when the quotas add up to no more than the low end of the range. A resumed budget is as large as the quotas were. If the egress carries less than it did when they were granted, the budget comes down by the probe's down tests, a quarter per probe cycle, or by congestion cuts, and the tasks it started meanwhile run on. Limits changed at runtime (the budget range among them), a pause and a budget set by hand are not carried over: a restarted service, and a master that starts serving, begin from the configuration file.

## Cluster size

The controller keeps one ledger behind one lock, which every worker sync and every dispatch decision takes. How long they hold it, on one core of an i9-11900K (release build; the `lock_hold_time_by_cluster_size` test of the controller prints this table), without and with `max_connections`:

| Workers | Recompute every quota | One sync, on average, with every worker syncing ten times a second | One dispatch decision |
| --- | --- | --- | --- |
| 100 | 6 us / 13 us | 7 us / 14 us | 5 us / 6 us |
| 200 | 13 us / 28 us | 7 us / 14 us | 10 us / 12 us |
| 500 | 31 us / 67 us | 1.9 us / 3.7 us | 25 us / 30 us |
| 1000 | 65 us / 140 us | 0.9 us / 1.8 us | 49 us / 62 us |
| 5000 | 0.38 ms / 0.75 ms | 0.3 us / 0.5 us | 0.29 ms / 0.37 ms |

Up to 128 workers every sync recomputes every quota, so the quota a worker receives includes what it has just reported. In a larger cluster recomputations are kept apart, by 10 us for every worker beyond 128 and never by more than 50 ms, and a sync in between returns the quota the last recomputation gave that worker, less what that was for tasks the worker has finished since. The spaced recomputations then hold the lock for about 5% of a core at most (near 180 workers) and for 1 to 2% with 1000 to 5000 workers.

What that costs: above 128 workers a quota can trail the worker's latest report by one sync. A worker with a task waiting for quota syncs again within 250 ms, so a task dispatched to a worker that is already running others may start that much later than in a small cluster. A worker that runs nothing, holds no quota and reports a new task is not made to wait: its report is recomputed for at once, which adds one recomputation, at times two, to the cost of dispatching that task. After the transfer service restarts, a worker's first report can be answered before any recomputation has seen it (in a cluster of several hundred workers most are), and such a worker finishes what it runs and starts nothing new for up to 250 ms.

A dispatch decision reads the whole ledger: one core makes 16,000 to 20,000 of them a second for 1000 workers and about 3,000 for 5000. When every task goes to an idle worker without quota and so brings a recomputation with it, that becomes 5,000 to 8,800 tasks a second for 1000 workers and 900 to 1,500 for 5000. This is the ceiling on the task rate of the scheduler once its store is faster than that.

## Enabling it on a running cluster

1. Upgrade the workers. A worker that does not sync is not in the controller's ledger and receives no controlled tasks, so enabling the feature before the workers are upgraded stalls loads. The service logs a warning every 30 seconds while it holds tasks back because none of the workers is in the ledger (`transfer_dispatch_total{result="blocked_no_worker"}`).
2. Upgrade the transfer service (or the masters).
3. Set `[transfer.global_adaptive_concurrency] enabled = true` everywhere and restart workers and the transfer service.

A worker starts with its gates closed and opens them on the first answer from the service. A worker that has the section enabled while a service that knows this feature has it disabled logs a warning and admits tasks without a budget: `worker_max_concurrent_tasks`, and the upper bound of `[job.adaptive_concurrency]` if that is enabled. It does not go back to probing on its own. In every other case the worker fails closed. One that cannot reach the service at all starts no task that crosses the egress, and keeps warning about it. So does one whose service was built before this feature: that service answers the sync request, which it does not know, with an error. Before going back to such a build, set `enabled = false` on the transfer service and then on the workers, and restart them; otherwise loads and exports stall, and the only signs are the worker's warning and `worker_transfer_quota_sync_failures_total`.

When a worker loses contact with the transfer service it keeps its last quota and finishes what it has; after `quota_ttl` the service removes it from the ledger, returns its quota to the pool, and dispatches no controlled task to it until it syncs again. A sync the service answers with an error, or with an answer that does not say whether it runs a budget, is a failed sync as well: the worker keeps its last quota and does not take such an answer as leave to run without a budget.

## Watching and adjusting

`cv transfer concurrency` shows the budget, what is in flight and queued, goodput, the limits and the probe phase. With options it changes limits on the running service, until it restarts or, when transfer is embedded, until another master takes over:

```bash
cv transfer concurrency
cv transfer concurrency --max-bandwidth 200MB/s      # leave room for other traffic
cv transfer concurrency --max-bandwidth 0            # remove the cap
cv transfer concurrency --max-connections 500
cv transfer concurrency --inflight-bytes-range 256MB..16GB   # both ends of the budget range
cv transfer concurrency --max-inflight-bytes 8GB     # the upper end alone
cv transfer concurrency --pause                      # stop dispatching controlled tasks
cv transfer concurrency --resume
```

`--inflight-bytes-range` is written like the configuration key. The range that results must have `0 < min <= max`: a request that would leave it otherwise is refused and changes nothing, which includes an upper end below the low end in force. A budget outside the new range moves to its nearest end, the probe continues from there, and workers receive their new quotas at their next sync. A transfer service that does not know the option yet changes the upper end only, and `cv` reports that as an error.

A standalone transfer service also serves `GET` and `PUT /api/transfer/concurrency` on its web port. The `PUT` body is JSON with any of `max_connections`, `max_bandwidth`, `min_stream_rate` (bytes per second), `min_inflight_bytes`, `max_inflight_bytes` and `paused`; an unknown field is an error.

Metrics on the transfer service:

| Metric | Meaning |
|---|---|
| `transfer_concurrency_bytes{kind}` | `target` (the budget), `granted`, `used` (in flight), `overshoot` (in flight above the quotas the workers apply, summed over the workers from their latest reports: tasks that were running when a quota was lowered), `queued` (on workers), `horizon` (dispatch allowance) |
| `transfer_concurrency_streams{kind}` | `used` requests in flight; `cap` in force, -1 when unlimited |
| `transfer_concurrency_goodput_bytes_per_sec` | goodput of the last probe window |
| `transfer_concurrency_workers` | workers in the ledger |
| `transfer_concurrency_state{state}` | 1 for the current probe phase, `paused`, `conflict` |
| `transfer_concurrency_windows_total{result}` | probe windows `evaluated`, or dropped as `warmup` (the window after the budget was moved, and those in which the cluster drains to a lowered budget), `idle`, `app_limited` |
| `transfer_concurrency_congestion_total{kind}` | `retried_requests` reported by workers, `cuts` they caused |
| `transfer_dispatch_total{result}` | dispatch passes over a job that stopped at `blocked_budget`, `blocked_no_worker` (no worker is syncing), `blocked_workers_busy` (every worker has just refused a task), `blocked_paused` or `blocked_conflict` |

On each worker: `worker_transfer_quota_bytes`, `worker_transfer_quota_streams` (-1 = no limit), `worker_transfer_quota_sync_failures_total`, next to the existing `worker_load_inflight_*`.

A budget that never moves while `app_limited` windows accumulate is not stuck: something other than the budget is limiting the cluster (few pending tasks, a full worker queue, slow disks), and such windows say nothing about the right budget.

### Debugging

`cv transfer concurrency set-target <BYTES>` sets the budget itself, once, to see what the cluster does at a budget without waiting for the probe to arrive there:

```bash
cv transfer concurrency set-target 512MB
```

This is not configuration. Nothing holds the budget at that value and nothing persists it: the probe goes on from it as from a budget it has settled at, so its next down and up test moves it again (after about ten probe windows the budget limited, sooner when goodput drops), and so does a congestion cut, `max_bandwidth` or `min_stream_rate` at any time. To keep the budget at a value, set both ends of `--inflight-bytes-range` to it instead.

The value must be inside the budget range; one outside it is refused, not clamped. Workers receive their new quotas at their next sync and the dispatch gate follows at once. Running tasks are not preempted, so a lower budget takes effect as they finish. While dispatch is paused or blocked by a conflict the budget is set all the same, and dispatch uses it once it resumes. On a service that no worker has reported to yet (it has just restarted), the value is replaced as soon as workers report the quotas they hold, since the budget resumes from those. The command fails when the feature is not enabled. The answer is the status `cv transfer concurrency` prints; `--format json` goes after `set-target`, as no option of the limits command goes with it.

On the web port of a standalone transfer service this is `PUT /api/transfer/concurrency/target` with the body `{"target_bytes": 536870912}`.

## What it does not control

Only tasks that copy data across the egress pass the budget: the tasks of a load or an export, and the entries a mount resync loads (`cv mount resync --load`). An entry a resync loads is copied, and priced, with the built-in read defaults rather than the `[job]` copy tuning a load job gets. A FUSE or SDK client that reads through to the UFS on a cache miss uses the same egress and is not counted. Leave it room with `max_bandwidth`. The listing a job does while it is planned is not counted either.

A resync task that only reconciles metadata holds nothing in flight and is dispatched whatever the budget; `--pause` does not hold it. In a resync with `--load`, a batch the budget stops is still searched for such tasks, but metadata tasks queued behind a full batch of waiting loads wait with them.

`max_connections` counts requests in flight. HTTP connections a worker keeps idle in its pool also occupy a NAT table until they time out, so set the cap with some margin below what the gateway can track.
