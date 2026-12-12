# Skipping a stuck UFS replay entry

The active master replays the UFS side effects of journal entries (mkdir,
complete file, rename, delete and release writer on `fs_mode` mounts) in the
background. It walks `(ufs_applied, applied]` strictly in order and retries a
failing entry forever, so one entry the UFS rejects permanently blocks every
later entry. Journal compaction is pinned at `ufs_applied`, so the journal also
grows for as long as the entry is stuck.

Symptoms:

- `journal_ufs{kind="stalled"}` is `1` and `journal_ufs{kind="pending"}` keeps
  growing while `journal_ufs_applied` does not move;
- the master log repeats the `WARN` line
  `ufs replay failed at index N, retrying in ...`; after a minute of failures it
  also logs `ufs replay: entry N has been failing ...` once, as an `ERROR`.

Fix the cause first when you can (credentials, a missing bucket, a path the UFS
refuses). Skipping is the escape hatch for an entry that can never succeed.

## What a skip does

The replayer moves `ufs_applied` past the entry exactly as if it had been
replayed, but **does not perform any of its UFS effects**. The UFS can therefore
diverge from the Curvine namespace for the paths that entry touched. The skip
command prints the operations of every entry it names; keep that list, and
re-export or fix those paths by hand afterwards.

**A consumed skip is permanent as far as its journaled watermark reaches.** A
skip goes through two states:

- *Registered*: the request is in the memory of the active master and the
  replayer has not reached the entry, or has not retried it yet. Nothing is
  given up so far. `unskip` withdraws the registration, and a change of the
  active master drops it: the new leader retries the entry itself, and the skip
  has to be issued again if the entry still fails there.
- *Consumed*: the replayer stepped over the entry and moved `ufs_applied` past
  it. The new watermark is journaled like the watermark of a replayed entry, so
  it reaches every master and survives restarts. Once that marker is in the
  journal, no master, current or future, attempts the entry again, and its UFS
  effects are not performed unless you perform them by hand.

  The exception is the window every watermark has: if appending the marker
  fails, or this master stops leading between stepping over the entry and
  appending it, the marker is lost. A replayed entry is then simply replayed,
  which is harmless because its UFS operations are idempotent; a skipped entry
  is replayed as well, so the effects you gave up do run once after all, on the
  master that takes over. `unskip` cannot help there — the registration is
  already gone. After a leader change, check that `status` shows `ufs_applied`
  at or past the index: if the entry is `failing` again instead, its marker was
  lost and the skip has to be issued again.

What is logged:

- Registering and withdrawing each log one `WARN` line with the indexes and who
  asked: `rpc <client address>` for the CLI, `http <peer address>` for the web
  API, with the `X-Forwarded-For` chain appended when a standby forwarded the
  request.
- Each entry that is stepped over logs a `WARN` line naming the index and the
  skipped operations, increments `journal_ufs{kind="skipped"}`, and writes
  `cmd=UfsReplaySkipped ... index=N ops=[...]` to the `audit` log target. With
  `master.audit_logging_enabled` that target has its own log file, which also
  records each skip and unskip request. Collect these lines to list what was
  skipped: the journal does not mark a skipped entry as different from a
  replayed one.

Rules:

- Only the active master serves a skip. Every index must still be owed, that is
  inside `(ufs_applied, applied]`; one index outside that range rejects the
  whole request. At most 64 indexes per request, duplicates included.
- By default the only index accepted is the entry the replayer is failing on,
  the one `status` shows as `failing`. A mistyped index is refused instead of
  giving up another entry. The master applies this rule to the CLI, the RPC and
  the web API alike.
- With `--any` (CLI) or `"force": true` (web API) any owed index is accepted,
  including an entry the replayer has not reached yet; that entry is then
  stepped over without being attempted. Read the operations the command prints
  for each entry, and `unskip` the ones you did not mean.
- A skip registered for the entry that is currently failing takes effect on its
  next retry, within about a second, so there is next to no time to withdraw
  it. It does not interrupt an attempt that is already running, for example an
  export waiting on `journal.ufs_copy_timeout`.
- `unskip` reports, per index, whether the registration was withdrawn in time.
  An index it could not withdraw was either consumed already (`ufs_applied` is
  at or past it) or was never registered on this master.
- An entry that cannot be decoded can be skipped too. `status` then shows no
  operations for it, and its error says `cannot decode journal entry N`.
- A skip cannot pass an entry that is missing from the journal (`status` shows
  `journal entry N is not on disk`). That is a broken journal, not a UFS
  failure; the registration is accepted but never takes effect.

## CLI

```bash
# What is replay stuck on?
cv ufs-replay status

# Step over the entry replay is failing on, here 1042
cv ufs-replay skip 1042

# Also register entries replay has not reached yet
cv ufs-replay skip --any 1042 1043

# Withdraw a registration that was not consumed yet
cv ufs-replay unskip 1043
```

`skip` without `--any` refuses an index that is not the failing entry. It
prints, for every entry it registered, the UFS operations that will not be
performed:

```text
registered for skipping: 1042, 1043 (UFS effects of these entries will NOT be performed)
entry 1042 gives up:
    mkdir /mnt/data/a
    rename /mnt/data/a -> /mnt/data/b
entry 1043 gives up:
    delete /mnt/data/c
to withdraw before the replay consumes it: cv ufs-replay unskip 1042 1043
```

followed by the status. `unskip` prints `withdrawn: ...` for the registrations
it removed in time and `NOT withdrawn, ...` for the rest.

Example `status` output while an entry is failing:

```text
leader: true
applied: 1050
ufs_applied: 1041
pending: 9
stalled: true
skip registered: none
failing entry: 1042
  failures: 37
  failing for: 371204 ms
  error: ...
  ufs ops:
    mkdir /mnt/data/a
    rename /mnt/data/a -> /mnt/data/b
```

`failures` counts attempts on the current leader. A `release_writer` operation
shows the current path of its inode, or `inode:<id>` when the inode is gone.

## HTTP

All routes are on the master web port. That port has no authentication: it is
an admin interface and must only be reachable from the operations network. The
status below returns the failing entry's error text as the UFS client reported
it, which can include bucket names and endpoint URLs.

```bash
# Status of the master that answers (a standby reports "is_leader": false)
curl http://<master>:<web_port>/api/journal/ufs-replay

# Skip; needs master.web_write_enabled = true, forwarded to the active master.
# Without "force": true only the failing entry is accepted.
curl -X POST -H 'Content-Type: application/json' \
  -d '{"indexes":[1042]}' \
  http://<master>:<web_port>/api/journal/ufs-replay/skip

# Withdraw; same requirements
curl -X POST -H 'Content-Type: application/json' \
  -d '{"indexes":[1042]}' \
  http://<master>:<web_port>/api/journal/ufs-replay/unskip
```

Status response:

```json
{
  "applied": 1050,
  "ufs_applied": 1041,
  "pending": 9,
  "stalled": true,
  "is_leader": true,
  "skip_indexes": [],
  "failing": {
    "index": 1042,
    "failures": 37,
    "failing_for_ms": 371204,
    "error": "...",
    "ops": [
      { "kind": "mkdir", "path": "/mnt/data/a" },
      { "kind": "rename", "path": "/mnt/data/a", "dst": "/mnt/data/b" }
    ]
  }
}
```

`failing` is absent when no entry is failing.

Skip response, with the status taken right after the registration, one element
of `entries` per named index, in ascending order, and `registered` listing the
same indexes once each (the registry is a set):

```json
{
  "registered": [1042],
  "entries": [
    {
      "index": 1042,
      "ops": [
        { "kind": "mkdir", "path": "/mnt/data/a" },
        { "kind": "rename", "path": "/mnt/data/a", "dst": "/mnt/data/b" }
      ]
    }
  ],
  "status": { "...": "..." }
}
```

An entry whose operations could not be read carries `"error": "..."` and an
empty `ops`. The unskip response is
`{"status": { ... }, "withdrawn": [1042], "not_registered": []}`.

The skip and unskip routes answer `403` while `master.web_write_enabled` is
`false`. Other failures, such as an index outside the owed range or one that
is not the failing entry, answer `500` with `{"message": "..."}` like the
other master web APIs.
