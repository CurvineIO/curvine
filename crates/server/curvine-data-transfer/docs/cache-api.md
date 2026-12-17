# Transfer HTTP API

The transfer service owns load, export and resync jobs. The master no longer
exposes a separate load-job or resync API. Transfer paths below are served by
the transfer process (`transfer.web_port`, default `9011`); the master-owned
mount reads are called out separately.

## Endpoint inventory

| Method | Path | Purpose | Success |
| --- | --- | --- | --- |
| POST | `/api/transfer/jobs` | Submit a load, export, or resync job | `202` new, `200` idempotent replay |
| GET | `/api/transfer/jobs` | List jobs | `200` |
| GET | `/api/transfer/jobs/{job_id}` | Job detail and task page | `200` |
| GET | `/api/transfer/jobs/{job_id}/tasks` | Task page | `200` |
| POST | `/api/transfer/jobs/{job_id}/cancel` | Request cancellation | `200` |
| POST | `/api/transfer/jobs/{job_id}/retry` | Retry a terminal job | `200` |
| GET | `/api/transfer/tenants` | Tenant summary | `200` |

## Submit a load

`target_path` is not part of the submit contract. The transfer service derives
it from the matching mount: the source UFS prefix is replaced by the mount's
Curvine path. For example, a load of `s3://bucket/dir/sub/a.parquet` under a
`s3://bucket/dir` -> `/data/dir` mount targets
`/data/dir/sub/a.parquet`.

```json
{
  "kind": "load",
  "source_path": "s3://bucket/dir/sub",
  "files": [],
  "overwrite": true,
  "submitter": "scheduler",
  "tenant": "team-a",
  "force": false
}
```

- `kind`: `load` (default), `export`, or `resync` (see below).
- `source_path`: required UFS file/directory for load.
- `files`: load-only explicit file list. Relative entries are resolved against
  `source_path`; empty entries and `#` comment lines are ignored.
- `overwrite`: default `true`. With `false`, a target that already holds
  Curvine blocks is protected: unless it is this task's own committed output,
  the task fails with `target already exists` and is not retried. A target that
  holds no Curvine blocks (state `Ufs`, for example after `cv fs free` or a lost
  cache replica) caches a UFS object instead, so it is refilled: that restores
  cache and overwrites no one's data.
- `force`: rerun a terminal job with the same identity.

A `text/plain` body is accepted as one file per line; `source_path`,
`overwrite`, `submitter`, `tenant`, and `force` are query parameters. A
`text/plain` body must contain at least one non-comment entry (otherwise `400
file list is empty`); only the JSON form can request a whole-directory load with
`files: []`. Request bodies are limited to 2 MiB by the HTTP server.

The request identity is `(kind, source_path, target_path, files, overwrite,
submitter)`; a replay returns `200` with `created=false` instead of starting a
second job.

```shell
curl -i -X POST "http://transfer:9011/api/transfer/jobs" \
  -H 'Content-Type: application/json' \
  --data '{
    "source_path": "s3://bucket/dir/sub",
    "submitter": "scheduler"
  }'
```

Response:

```json
{
  "job_id": "…",
  "run_id": 1,
  "state": "pending",
  "files": 0,
  "created": true
}
```

## Submit a resync

A resync reconciles the Curvine metadata of an `fs_mode` mount (or one subtree
of it) with what the UFS holds: objects that exist only in the UFS get UFS-only
metadata, and inodes whose UFS object changed are re-pointed at it. By default
no data is copied, and a rewrite never writes back to the UFS.

```json
{
  "kind": "resync",
  "source_path": "/data/s3/team",
  "dry_run": false,
  "load": false,
  "submitter": "clusterboard"
}
```

- `source_path`: a Curvine path at or below an `fs_mode` mount, or the UFS path
  it mirrors; the other end is derived from the mount. A path at the mount point
  walks the whole mount; a path below it walks only that subtree. A bind view
  is refused (400): it shares its source mount's UFS path and files, so resync
  the source instead.
- `dry_run`: plan and count without changing metadata. The job completes with no
  tasks and the counts in `progress.message`.
- `load`: an entry the resync creates also loads its data, with the same copy
  and commit (temp output, rename, `overwrite=false`) a load job uses, so it is
  cached when the job completes instead of read through on first access. The
  entry being created has no Curvine blocks, which is exactly the case
  `overwrite=false` permits: the copy fills it rather than replacing cached
  data. Rewrites stay metadata only. A dry run ignores it.
- `files`, `overwrite` and `force` do not apply. Every submission starts a new
  run; while one is active for the same paths a second one answers `409`.

The planner walks the UFS subtree and compares every object with the Curvine
entry at the same path. Entries already in sync are counted in
`skipped_files`. Each entry to rewrite or create becomes one task, and so does
each entry that needs a human (Curvine and UFS disagree on the type, the inode
is shared by another name, an object and a `name/` prefix both exist, a
directory cannot be listed): its task fails with the reason and is not
retried, so the job ends `partial_success` (`failed` when nothing else needed a
change) and the task list names the path. The worker reads the
Curvine entry again just before it writes, and the master refuses a rewrite if
the inode changed since. The plan summary is the job `message` while the job
plans, e.g. `resync planned: rewrite=3 create=120 refused=1 unchanged=4000
unflushed=0 writing=0`.

The start path must name an existing UFS directory or object; a prefix with no
children fails the job instead of creating an empty directory. Submitting for a
`cache_mode` mount, an unmounted path, or a mismatched source/target pair is
`400`. A resync is limited to `transfer.max_tasks_per_transfer` entries to
change; resync subtrees for larger imports.

```shell
curl -X POST "http://transfer:9011/api/transfer/jobs" \
  -H 'Content-Type: application/json' \
  --data '{"kind": "resync", "source_path": "/data/s3/team", "dry_run": true}'
```

`cv mount resync <cv_path> [--dry-run] [--load] [--watch]` submits the same job over the
transfer RPC; follow or cancel it with `cv transfer status|cancel <job_id>`.

## List jobs

`GET /api/transfer/jobs` accepts `kind`, `state`, `submitter`, `tenant`, `path`
(case-insensitive substring of the target), `limit` and `page_token`.

`exclude_internal_submitter=true` (also accepted as
`exclude-internal-submitter=true`) leaves out the jobs Curvine starts on its own
rather than on behalf of a caller. Today that set is `curvine-master-journal`:
an `fs_mode` write-back exports every completed file under that submitter, so a
busy mount otherwise buries the caller's own work. Submitters a caller chose
(`curvine-cli`, `curvine-sdk`, a board username, …) are never excluded.

The flag defaults to `false` and is ANDed with an explicit `submitter=`; it is
applied inside the store query, so pages come back full and `page_token` keeps
its meaning. The RPC list used by `cv transfer list` does not carry it.

## Progress and files

`GET /api/transfer/jobs/{job_id}` returns the job and a task page. The
`progress` object contains:

| Field | Meaning |
| --- | --- |
| `loaded_size` / `total_size` | Bytes completed / planned for non-skipped tasks |
| `loaded_files` / `total_files` | Files completed / planned |
| `skipped_files` / `skipped_size` | Incremental-load files and bytes skipped |
| `update_time` / `message` | Last update timestamp and scheduler message |

While `state=planning`, `total_files` and `total_size` are the number of source
entries and bytes discovered so far, not the final plan; `message` is
`planning transfer: discovered N files, X bytes`. They are replaced by the final
task totals when planning completes. A newly started plan may still report zero
until its first progress update. A plan that walks a directory tree updates at
most once a second while it discovers directories or files; a file-list or
resync plan updates every 1024 files or one second.

## Errors

Handler errors use `{"message": "…"}`. Invalid bodies/query values return
`400`; an unknown job returns `404`; active-job conflicts return `409`;
transfer-store or upstream failures return `500`/`502`.

A failed task is retried (up to `task_max_retries`) only when another attempt
can plausibly succeed. The target's own state is permanent: `target already
exists`, `target is a directory`, `target is read-only`, and `target parent is
not a directory` fail the task without a retry, because the same copy to the
same target gets the same answer. Transport, UFS, and disk-space failures are
retried. Task rows written before this classification carry an empty or unknown
message and stay retryable.

The API has no authentication of its own; do not expose the transfer port
directly to the public internet.

## Mount-space reads (master)

The master web API exposes the mount table and one unified directory view. Both
are served by the master at its configured `[master] web_port` (default `9001`).

This API has no authentication, like the rest of the master web API. The
mutating mount/free endpoints below are an admin surface: keep the master
`web_port` on the private cluster network (for example behind ClusterBoard),
not reachable from the public internet.

| Method | Path | Purpose | Success |
| --- | --- | --- | --- |
| GET | `/api/mounts` | List UFS mounts without credentials | `200` |
| POST | `/api/mounts` | Mount a UFS directory at a Curvine path | `200` |
| DELETE | `/api/mounts/{mount_id}` | Unmount by id | `200` |
| GET | `/api/fs/list` | List one Curvine mount-space directory | `200` |
| POST | `/api/fs/free` | Release the cached copies under a Curvine path | `200` |

`/api/mounts` returns an array sorted by `cv_path`. Each entry carries
`mount_id`, `cv_path`, `ufs_path`, `write_type`, `access_mode`, `provider`,
`auto_cache`, `read_verify_ufs`, and `ttl_ms`; a mount's `properties`
(UFS credentials) are never returned.

### `POST /api/mounts`

The same operation as `cv mount`, with the option names the mount table
reports. The UFS reachability probe `cv mount` performs is skipped: a mount
identity that only exists cluster-side (a `role` S3 mount) would otherwise fail
here, and the first data access reports it instead.

| Field | Type | Required | Default | Meaning |
| --- | --- | --- | --- | --- |
| `cv_path` | string | Yes | — | Curvine mount point; `/` is refused |
| `ufs_path` | string | Yes | — | UFS directory with its scheme |
| `write_type` | string | No | `cache_mode` | `cache_mode` or `fs_mode` |
| `access_mode` | string | No | `read_write` | `read_write` or `read_only` |
| `write_cache` | boolean | No | `true` for `cache_mode` + `read_write`, otherwise `false` | Mirror sequential cache-mode writes to Curvine |
| `auto_cache` | boolean | No | `true` | Submit a cache job on a miss |
| `ttl_ms` | integer | No | service default | Cache lifetime; `0` = no expiry |

A mount of a subdirectory inherits the connection settings (the whole
`properties` map, and `provider`) from the most specific existing mount whose
UFS root contains it -- an S3 endpoint/region/credential lives there, and the
master refuses an S3 mount without an endpoint. Supplied options win over the
inherited ones only where they are separate fields (`write_type`,
`access_mode`, ...); `properties` are not accepted in the body.

Answers `{"cv_path", "ufs_path"}`; a duplicate UFS mount or an invalid option is
`400` with the master's message.

### `DELETE /api/mounts/{mount_id}`

Unmounts by `mount_id` (the id `/api/mounts` reports), answering
`{"mount_id": N}`; an unknown id is `400`.

### `GET /api/fs/list?path=<Curvine path>`

`path` is a literal Curvine path (default `/`), not a UFS URL or glob. The
response is one directory level of the unified mount space: cached Curvine
entries, UFS children behind the most specific mount, and directories implied by
mounts that have not been materialized yet all appear under the same Curvine
path. UFS is not exposed as a separate tree. A regular-file path returns `400`.

| Field | Type | Meaning |
| --- | --- | --- |
| `path` | string | Listed Curvine path |
| `parent` | string or null | Parent Curvine path |
| `mount` | object or null | The most specific mount covering `path`, as in `/api/mounts` |
| `total` | integer | Entries observed before the cap; a lower bound when `truncated` is true |
| `truncated` | boolean | A source hit the 5001-entry read limit, or the merged result exceeded 5000 entries |
| `errors` | object | Per-source errors (`curvine`, `ufs`); a partial tree still returns `200` |
| `entries[]` | array | Directories first, then names |

One entry:

| Field | Type | Meaning |
| --- | --- | --- |
| `name` | string | Entry name |
| `path` | string | Curvine path |
| `is_dir` | boolean | Directory |
| `len` | integer | Bytes, `0` for directories |
| `mtime` | integer | Modification time, milliseconds since epoch |
| `source` | string | `curvine` (cached inode), `ufs` (UFS listing), or `mount` (mount-table directory) |
| `mount_id` | integer or null | Mount that owns the entry |
| `cached` | boolean | True for a `curvine` inode |

```bash
curl 'http://master:9001/api/fs/list?path=/data/s3'
```

A path with no Curvine inode and no covering/descendant mount returns `404`.
A failure to list one UFS mount adds an `errors.ufs` message but leaves the
Curvine and mount-table entries in the response.

### `POST /api/fs/free`

Releases the cached copies under one Curvine path (the same operation as
`cv fs free`): the data is not deleted, it stays readable from its UFS and
simply stops occupying cache capacity.

| Field | Type | Required | Default | Meaning |
| --- | --- | --- | --- | --- |
| `path` | string | Yes | — | A literal Curvine path; `/` is refused |
| `recursive` | boolean | No | `false` | Release a directory's whole subtree; required for directories |

Response:

| Field | Type | Meaning |
| --- | --- | --- |
| `path` | string | The path that was freed |
| `recursive` | boolean | Whether the subtree was included |
| `freed_inodes` | integer | Inodes released |
| `freed_bytes` | integer | Cached bytes released |

`400` for a relative path, an empty path, `/`, or a directory without
`recursive=true`; `404` for a path that does not exist. A master without this
route also answers `404 not found`.
