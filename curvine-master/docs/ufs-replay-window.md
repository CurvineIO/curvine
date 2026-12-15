# Ordered-parallel UFS replay

Status: implemented behind `[journal] ufs_replay_window` (default `1`, the
existing one-entry-per-cycle behaviour). This document holds the design and the
invariants the implementation keeps.

Implemented: the contiguous-prefix watermark with one marker per contiguous
run, the per-key window cut, rename/delete/`ReleaseWriter` as barriers that run
alone, remembered successes behind a failure, the stall gauge for a pinned
entry, the no-marker rule for runs without UFS effects, and the `ufs_replay_*`
metrics (`ufs_replay_inflight` gauge, `ufs_replay_window_blocked{reason}`
counter, `ufs_replay_marker_writes_total` counter).

Not yet implemented (deliberately, so the first change stays reviewable): the
window is one batch applied with `join_all`, not a sliding pool, so one slow
export holds its batch; and there is no integration test that measures two
exports actually overlapping.

See #960 (replay blocks apply), #2834 and #2841 (a stuck entry pins compaction;
operator skip), #2838 (stale delete/rename), #2938 (owed range across terms).

## What the replayer does today

`UfsLoader` (master, `journal/ufs_loader.rs`) replays the raft journal and applies
each entry's **UFS side effect**: `Mkdir`, `CompleteFile` (submit an export
transfer and wait for it), `Rename`, `Delete`, `ReleaseWriter`. It advances a
single watermark `ufs_applied` once an entry is applied, so the invariant is:

> every entry with `index <= ufs_applied` has its UFS effect applied.

The loop is deliberately one entry per cycle (`scan_entries(next, next + 1)`):
a wider read could skip a missing key and advance the watermark past a side
effect that never ran. That makes replay strictly serial, so throughput is
`1 / one export` — on a cross-region mount (client region -> bucket region, one
round trip ~120 ms) a few hundred small files per minute, and one slow or
poisoned entry stops every entry behind it.

`fs_mode` therefore writes fast locally but converges to the object store at a
rate the replay loop decides, not the transfer engine's capacity.

## Proposal: window with dependency-aware barriers

Run a bounded look-ahead window of entries concurrently. Ordering is enforced
only where it matters:

1. **Per-key ordering.** Two entries that touch the same UFS key never overlap.
   `CompleteFile` and `Mkdir` touch one key; `Rename` touches source and target;
   `Delete` touches a key or a key prefix.
2. **Barrier entries.** `Rename` and `Delete` are barriers: they are submitted
   only when the window is empty (or, for a key-level `Delete`, only when no
   in-flight entry touches that key or a key under its prefix), and nothing is
   submitted after them until they finish. A directory rename or a recursive
   delete is a **prefix barrier**: it waits for every in-flight key under the
   prefix, which is only knowable because the window is bounded.
3. **Watermark = contiguous prefix.** Track `completed: BTreeMap<index, outcome>`
   and advance `ufs_applied` to the largest index whose whole prefix completed.
   A failing index pins the watermark (its later neighbours may still complete),
   so the stall is per index, not global.
4. **Batch the marker.** The watermark marker is journaled once per contiguous
   advance (for example every 200 entries or 200 ms), not per entry. A crash
   between applying a batch and writing its marker only causes a redo, which is
   why the effects below must be idempotent.

Configuration: `[journal] ufs_replay_window` (default `1`). With `1` the
scheduler degenerates to the current one-entry-per-cycle behaviour. The window
is capped at `JournalConf::MAX_UFS_REPLAY_WINDOW` (64) and a larger value is
rejected when the master loads its configuration: every unit of the window is
one raft-log point read plus the decoded batch held until the window finishes,
and an entry that owes an export holds a transfer submission until that export
completes. The transfer engine runs at most `transfer.max_running_transfers`
transfers at once (default 64), so a larger window cannot overlap more exports;
it only queues them behind the running ones and multiplies the log reads and the
batches of one cycle. `0` is replayed as `1`.

Implemented in `journal/ufs_loader.rs`: `cycle_windowed`, `advance_window`,
`apply_entry_ufs`, `EntryPlan`/`window_len`/`window_cut` (pure, unit-tested),
and a drained windowed path for tests. The sequential `cycle()` is untouched,
so `window = 1` runs the historical code.

## Idempotency audit (required before the window is enabled)

A redo after a crash, or a replay by a new leader, must be harmless:

| Op | UFS effect | Replay safety |
| --- | --- | --- |
| `Mkdir` | create prefix / marker object | `if-not-exists`: idempotent |
| `CompleteFile` | submit export job, wait | copy overwrites the same key: idempotent; the job request id derives from `(source, target)`, so a retry lands on the same job |
| `Rename` | native rename when the store has one; otherwise delete src, then export dst from Curvine | re-entrant: a redo whose src is already gone exports dst instead. The data is still in Curvine, so a crash between the two steps loses nothing |
| `Delete` | remove key / prefix | deleting an absent key succeeds: idempotent |
| `ReleaseWriter` | flush/complete pending object work | conservative barrier: it can overlap a `CompleteFile` on the same key |

If an op cannot be made idempotent, it stays a barrier and keeps the watermark
semantics of today.

## Scheduler shape

```
next_submit  read cursor, at most `window` ahead of `ufs_applied`
in_flight     BTreeMap<index, { keys, barrier }>
completed     BTreeMap<index, outcome>
watermark     contiguous prefix of `completed`
```

Each cycle:

1. If not leader: drop in-flight work (do not advance), idle.
2. Fill the window while it has room: read the next entry, decode its ops
   (no side effects), stop before a barrier or a key conflict, spawn the apply
   as a task, remember its keys.
3. Await a completion or the poll tick. On success, remember it and advance the
   watermark over the contiguous prefix, journaling the marker once. On failure,
   record it for the operator status (`failing`/`stalled` semantics stay), retry
   with the existing backoff, and leave later entries running.
4. Operator `skip` still applies to `ufs_applied + 1` only; a skip that could
   jump over an index that has not completed would break the watermark.

Metrics: `ufs_replay_inflight` (gauge, entries applying concurrently in the
current window), `ufs_replay_window_blocked{reason=barrier|key|window}` (counter,
windows cut short by a barrier, a shared UFS key, or a full window while entries
are still owed), `ufs_replay_marker_writes_total` (counter, watermark markers
journaled by `record_watermark`).

## Failure and leadership

- A failing index keeps the watermark pinned and is retried with backoff; its
  neighbours finish, so the backlog drains around it. Every entry that failed in
  the window is counted in `journal_ufs{failed}` and logged once per attempt
  with its own error, not only the lowest index: one window can be poisoned on
  several entries at once. `journal_ufs{stalled}` fires on the lowest failing
  index, the one that gates `ufs_applied`.
- Losing leadership abandons in-flight entries (their jobs may finish on the
  transfer service; the new leader's submit dedups onto the same job).
- The `ufs_applied` watermark, the snapshot gap detection (`report_gap`) and
  `cv ufs-replay status|skip` keep their current meaning.

## Tests

Implemented:

- `window_cuts_at_barriers_and_shared_keys`: a barrier cuts the window (and runs
  alone when it leads), a shared key cuts it, the window caps it.
- `window_cut_reports_why_the_window_stopped`: barrier, shared-key and
  full-window cuts report the right `ufs_replay_window_blocked{reason}`; an
  exhausted range (or a scan stopped by a hole or the completed-ahead cap)
  reports none.
- `drain_prefix_stops_at_holes_and_marks_only_ufs_effects`: a hole never
  advances; the marker is the last entry that owed a UFS effect, so a trailing
  metadata-only entry does not move it; a metadata-only run writes no marker.
- `drain_windowed_for_test_catches_up_with_a_window`: five committed entries at
  `ufs_replay_window = 4` drain to `ufs_applied == applied`.
- The existing `journal_loader` and `journal_test` cases stay green with the
  default `window = 1`.

Still wanted: two `CompleteFile` entries in one batch overlapping (measured), a
`Rename` between them serialising, a failing entry in the middle of a batch
leaving the watermark at `k-1` without redoing `k+1`, and a crash between apply
and marker.

## Alternatives considered

- **Fan out inside the transfer service instead.** It already schedules jobs
  concurrently; the replay loop is what serialises them today. This proposal
  keeps replay ordering (needed for rename/delete) and uses the transfer engine's
  concurrency for the copies.
- **Move export out of replay into a queue.** Loses the "watermark means
  applied" invariant that compaction and snapshot gaps depend on.
- **Batch entries and copy a directory in one job.** Helps only for many files
  in the same prefix; the window is independent of that optimisation.

## Rollout

Default `1` keeps current behaviour. Enable per cluster after the idempotency
audit and the integration tests; a window of 16-64 is expected to be enough to
reach the transfer engine's capacity for small files.
