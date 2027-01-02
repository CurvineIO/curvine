# Failure story example

Use this shape in the **Issue Describe / Design** section of bug-fix PRs. A reviewer
should be able to replay the scenario without reading the fix first.

## Example

**Setup**

1. Mount a UFS directory at `/src` (read-write) and create `/src/ds`.
2. Bind-mount the same sub-path `ds` twice: `/ro` read-only and `/rw` read-write.
3. Start a fresh FUSE daemon (empty dcache).
4. `LOOKUP ro`, then `LOOKUP rw`, then issue `MKDIR x` using the node id returned for `ro`.

**Expected behavior**

- `ro` and `rw` resolve to distinct FUSE nodes; the `ro` node's path stays `/ro`.
- `MKDIR` through the `ro` node fails with `EROFS` (errno 30) and creates nothing.
- `MKDIR` through the `rw` node succeeds and creates `/rw/x`.

**Actual behavior** (on base `<sha>`)

- Both lookups return the same node id (`1003`), whose canonical path becomes `/rw`
  (last lookup wins).
- `MKDIR` through the `ro` node succeeds and creates the directory via `/rw/x`.

**Variants**

| Scenario | Expected | Actual |
| --- | --- | --- |
| `LOOKUP ro` then `LOOKUP rw`, `MKDIR` via `ro` node | distinct nodes; `EROFS` | one node at `/rw`; directory created through `/rw` |
| `LOOKUP rw` then `LOOKUP ro`, `MKDIR` via `rw` node | succeeds | one node at `/ro`; refused with `EROFS` |
| `READDIRPLUS` on parent before `LOOKUP ro` | distinct nodes | merged at `/rw`; write via `ro` succeeds |

**Reproduction steps**

```bash
# Point at the integration test (or exact commands) that replays the story.
cargo test -p curvine-tests --test <test_name>
```
