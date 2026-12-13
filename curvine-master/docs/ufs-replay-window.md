# Ordered-parallel UFS replay

Status: draft for review. No code yet; this document proposes the design and the
invariants an implementation must keep.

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
scheduler degenerates to the current one-entry-per-cycle behaviour.

## Idempotency audit (required before the window is enabled)

A redo after a crash, or a replay by a new leader, must be harmless:

| Op | UFS effect | Replay safety |
| --- | --- | --- |
| `Mkdir` | create prefix / marker object | `if-not-exists`: idempotent |
| `CompleteFile` | submit export job, wait | copy overwrites the same key: idempotent; the job request id derives from `(source, target)`, so a retry lands on the same job |
| `Rename` | copy src->dst, delete src | must be written as "if src exists, copy; after copy succeeds, delete src": re-entrant |
| `Delete` | remove key / prefix | deleting an absent key succeeds: idempotent |
| `ReleaseWriter` | flush/complete pending object work | must be classified at implementation time: barrier if it can overlap a `CompleteFile` on the same key |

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

Metrics: `ufs_replay_inflight`, `ufs_replay_window_blocked{reason=barrier|key|window}`,
`ufs_replay_marker_writes_total`.

## Failure and leadership

- A failing index keeps the watermark pinned and is retried with backoff; its
  neighbours finish, so the backlog drains around it.
- Losing leadership abandons in-flight entries (their jobs may finish on the
  transfer service; the new leader's submit dedups onto the same job).
- The `ufs_applied` watermark, the snapshot gap detection (`report_gap`) and
  `cv ufs-replay status|skip` keep their current meaning.

## Tests

- Planner unit tests: barrier stops look-ahead; same-key stops look-ahead;
  prefix overlap stops a directory delete; contiguous watermark advances in one
  step for a completed run; a hole in `completed` never advances.
- Integration: two `CompleteFile` entries in one journal batch overlap (measure
  the window time), a `Rename` between them serialises, a crash between apply and
  marker replays harmlessly, a failing entry pins only the watermark.
- Existing `journal_test` cases must stay green with `window = 1`.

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
