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
diverge from the Curvine namespace for the paths that entry touched. Note the
operations printed by `status` before skipping, and re-export or fix those paths
by hand afterwards.

Registering a skip logs one `WARN` line with the indexes. Each entry that is
then stepped over logs another `WARN` line naming the index and the skipped
operations, and increments `journal_ufs{kind="skipped"}`.

Rules:

- Only the active master serves a skip. Every index must still be owed, that is
  inside `(ufs_applied, applied]`; one index outside that range rejects the
  whole request. At most 1024 indexes per request.
- The registration is kept in the memory of the active master only. It is
  dropped when the active master changes: the new leader retries the entry
  itself, and the skip has to be issued again if it still fails there.
- A skip registered for the entry that is currently failing takes effect on its
  next retry, within about a second. It does not interrupt an attempt that is
  already running, for example an export waiting on `journal.ufs_copy_timeout`.
- A skip may also name an owed entry the replayer has not reached yet; it is
  then stepped over without being attempted.
- An entry that cannot be decoded can be skipped too. `status` then shows no
  operations for it, and its error says `cannot decode journal entry N`.
- A skip cannot pass an entry that is missing from the journal (`status` shows
  `journal entry N is not on disk`). That is a broken journal, not a UFS
  failure; the registration is accepted but never takes effect.
- A registration cannot be withdrawn. It stays until the replayer consumes it
  or the active master changes.

## CLI

```bash
# What is replay stuck on?
cv ufs-replay status

# Step over journal entries 1042 and 1043
cv ufs-replay skip 1042 1043
```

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

Both routes are on the master web port.

```bash
# Status of the master that answers (a standby reports "is_leader": false)
curl http://<master>:<web_port>/api/journal/ufs-replay

# Skip; needs master.web_write_enabled = true, forwarded to the active master
curl -X POST -H 'Content-Type: application/json' \
  -d '{"indexes":[1042,1043]}' \
  http://<master>:<web_port>/api/journal/ufs-replay/skip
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

`failing` is absent when no entry is failing. The skip response is
`{"registered": [1042, 1043], "status": { ... }}` with the status taken right after
the registration.

The skip route answers `403` while `master.web_write_enabled` is `false`. Other
failures, such as an index outside the owed range, answer `500` with
`{"message": "..."}` like the other master web APIs.
