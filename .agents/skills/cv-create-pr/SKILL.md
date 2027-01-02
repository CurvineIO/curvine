---
name: cv-create-pr
description: Create or update a Curvine pull request, validate DCO sign-offs, and diagnose or repair failed DCO checks. Use when user asks to create, submit, update, or push a PR or fix its DCO check.
---

# cv-create-pr

Create or update a PR with Curvine title and body conventions.

## When to Use

- User asks to create / submit / open a PR
- User asks to update PR title or body
- User asks to diagnose or repair a PR's DCO check
- After `cv-handle-issue` or task commits are ready to publish

## Pre-flight

```bash
make format
git status
git diff
```

Only stage files changed in the current task/session. Confirm with user before commit.

## Resolve the PR identity

Resolve every variable the blocks below use **before** the first block that
reads one; a later block must never redefine them. Pick exactly one of the
two blocks below - a new PR or an existing PR - so the values always come
from that PR's actual base and head.

New PR:

```bash
# The remote that holds the target branch (origin unless this is a fork)
BASE_REMOTE=origin
# The branch the PR targets; not main for a stacked PR
BASE_BRANCH=main
# Cleared so the shared fetch below always resolves it for this target branch,
# even if a previous invocation exported a value.
BASE_SHA=
# The remote that will hold the head branch
HEAD_REMOTE=origin
HEAD_BRANCH=$(git rev-parse --abbrev-ref HEAD)
# "branch", or "owner:branch" when the head repository differs from the base
PR_HEAD="$HEAD_BRANCH"
```

Existing PR:

```bash
# Every identity value comes from the PR itself; nothing stays at a default.
# The REST payload carries the full base/head repository names, so bootstrap
# checkouts and forks resolve against the right repository rather than a
# same-owner neighbour.
IFS=$'\t' read -r HEAD_BRANCH BASE_BRANCH BASE_SHA BASE_REPO HEAD_REPO < <(
  gh api "repos/{owner}/{repo}/pulls/<number>" \
    --jq '[.head.ref, .base.ref, .base.sha, .base.repo.full_name, .head.repo.full_name] | @tsv'
)
# The host serving this repository; remote URLs must match it as well, so a
# same-path mirror on another host is never mistaken for the PR repository.
# Capture the URL before rewriting it: a pipeline reports the status of its
# last command, so an inline `gh ... | sed ...` would swallow a gh failure
# and continue with an empty host.
HOST=$(gh repo view --json url --jq '.url' 2>/dev/null)
HOST="${HOST#*://}"
HOST="${HOST%%/*}"
[[ -n "$HOST" ]] || { echo "cannot resolve the host of this repository" >&2; exit 1; }
# Normalize a remote URL to host/owner/repository: lowercase it, drop the
# scheme, user, default URI port, .git suffix and any trailing slash;
# scp-style "host:path" colons become slashes. Case and suffix are folded
# here, not in remote_for, so a mixed-case URL with a `.GIT` suffix written
# with or without a trailing slash still matches the repository identity.
# Each scheme strips only its own default port, so a non-default endpoint
# keeps its port in the path and never matches a hosted repository. Only
# transports that reach the hosted repository over the network count:
# file:// and any other scheme are rejected outright, and a filesystem path
# or relative mirror has neither a scheme nor an scp colon, so neither can
# match the hosted identity.
normalize_remote_url() {
  local url="$1" scheme="" host_part authority rest
  case "$url" in
    *://*)
      scheme="${url%%://*}"
      url="${url#*://}"
      case "$scheme" in
        https | http | ssh | git | git+ssh | ssh+git) ;;
        *)
          printf '%s' "__unsupported_scheme__"
          return 0
          ;;
      esac
      # Userinfo lives only in the authority; an '@' in the path is data.
      authority="${url%%/*}"
      if [[ "$authority" == *@* ]]; then
        rest=""
        [[ "$url" == */* ]] && rest="/${url#*/}"
        url="${authority##*@}${rest}"
      fi
      ;;
    *)
      host_part="${url%%:*}"
      # scp-style [user@]host:path keeps its colon before the first slash;
      # anything else is a local path that must not impersonate the host.
      if [[ "$url" == *:* && "$host_part" != */* ]]; then
        # An '@' after the colon belongs to the path, not to the host.
        [[ "$host_part" == *@* ]] && url="${url#*@}"
      else
        printf '%s' "__filesystem_remote__"
        return 0
      fi
      ;;
  esac
  case "$scheme" in
    https) url=$(printf '%s' "$url" | sed -E 's#^([^/:]+):443/#\1/#') ;;
    http) url=$(printf '%s' "$url" | sed -E 's#^([^/:]+):80/#\1/#') ;;
    ssh | git+ssh | ssh+git) url=$(printf '%s' "$url" | sed -E 's#^([^/:]+):22/#\1/#') ;;
    git) url=$(printf '%s' "$url" | sed -E 's#^([^/:]+):9418/#\1/#') ;;
  esac
  printf '%s' "$url" | tr '[:upper:]' '[:lower:]' | sed -E 's#:#/#; s#/+$##; s#\.git$##'
}

# First remote (origin first) whose URL matches the full host/repository
# identity. Base selection matches the fetch URL; head selection requires
# the fetch URL and every push URL to match, because remote.<name>.pushurl
# may publish elsewhere and the head is fetched and pushed through it.
remote_for() {
  local repo="$1" mode="${2:-fetch}" name url want urls fetch_url ok
  want=$(printf '%s/%s' "$HOST" "$repo" | tr '[:upper:]' '[:lower:]')
  for name in origin $(git remote | grep -vx origin); do
    fetch_url=$(git remote get-url "$name" 2>/dev/null) || continue
    if [[ "$mode" == push ]]; then
      # A remote that fetches upstream but pushes to a fork would verify
      # upstream's commits and then publish the checkout to the fork.
      urls=$(printf '%s\n%s' "$fetch_url" \
        "$(git remote get-url --push --all "$name" 2>/dev/null)")
    else
      urls=$fetch_url
    fi
    ok=1
    for url in $urls; do
      if [[ "$(normalize_remote_url "$url")" != "$want" ]]; then ok=0; fi
    done
    if (( ok )); then echo "$name"; return 0; fi
  done
  return 1
}
BASE_REMOTE=$(remote_for "$BASE_REPO") || {
  echo "no remote points at the PR base repository $BASE_REPO" >&2; exit 1
}
HEAD_REMOTE=$(remote_for "$HEAD_REPO" push) || {
  echo "no remote fetches from and only pushes to the PR head repository $HEAD_REPO" >&2; exit 1
}
HEAD_OWNER="${HEAD_REPO%%/*}"
if [[ "$HEAD_REPO" == "$BASE_REPO" ]]; then
  PR_HEAD="$HEAD_BRANCH"
else
  PR_HEAD="$HEAD_OWNER:$HEAD_BRANCH"
fi
# The gates read HEAD, so they must run on the PR's head content: a
# same-named stale branch (or the base repository's `main` for a fork PR
# named `main`) would scan an empty or unrelated range and still pass.
git fetch "$HEAD_REMOTE" "$HEAD_BRANCH" || {
  echo "cannot fetch the PR head $HEAD_BRANCH from $HEAD_REMOTE" >&2; exit 1
}
CURRENT_BRANCH=$(git rev-parse --abbrev-ref HEAD)
if [[ "$CURRENT_BRANCH" != "$HEAD_BRANCH" ]]; then
  echo "worktree is on $CURRENT_BRANCH, not the PR head $HEAD_BRANCH; check it out before running the gates" >&2; exit 1
fi
PR_TIP=$(git rev-parse FETCH_HEAD)
if ! git merge-base --is-ancestor "$PR_TIP" HEAD; then
  # Authorized history rewrites (DCO repair) are the only exception; they
  # state the intent explicitly and use the lease in the recovery guide.
  if [[ "${ALLOW_HEAD_REWRITE:-0}" != 1 ]]; then
    echo "HEAD does not contain the fetched PR head $PR_TIP; update the branch, or set ALLOW_HEAD_REWRITE=1 for an authorized rewrite" >&2; exit 1
  fi
fi
```

Then fetch the resolved base before the gate. The fetch block also fills in
`BASE_SHA` when the selected block above did not set it, and verifies the
commit is actually available before the gates read their range:

```bash
git fetch "$BASE_REMOTE" "$BASE_BRANCH" || {
  echo "cannot fetch $BASE_BRANCH from $BASE_REMOTE" >&2; exit 1
}
# FETCH_HEAD names the branch tip that was just fetched, even when the
# remote's fetch refspec does not map this branch (single-branch clones).
: "${BASE_SHA:=$(git rev-parse FETCH_HEAD)}"
git cat-file -e "$BASE_SHA^{commit}" || {
  echo "base commit $BASE_SHA is not in this clone after fetching $BASE_REMOTE/$BASE_BRANCH" >&2; exit 1
}
```

## Sensitive data gate (mandatory)

Every push and every PR body must pass [cv-sensitive-review](../cv-sensitive-review/SKILL.md).
Run it **before** `git push` and **before** `gh pr create` / `gh pr edit`:

```bash
SCAN=.agents/skills/cv-sensitive-review/scripts/scan.sh
bash "$SCAN" --staged                      # what the commit adds
bash "$SCAN" --range "$BASE_SHA...HEAD"    # what the PR adds against its actual base
bash "$SCAN" /tmp/pr_body.md               # the body you are about to publish
```

Exit `1` (S0/S1) blocks the PR: redact, or get an explicit user decision recorded in the
body. Exit `3` (S2) requires a decision too, but never a silent pass.
Write the body to `/tmp/pr_body.md` first and pass it with `--body-file`; ad-hoc
`--body` heredocs are not gate-able. Record the verdict in the PR body (section 6 below).

## Issue Linking Policy

An issue is **not mandatory**. Look for an existing issue before deciding:

```bash
gh issue list --search "<keywords>" --state open --limit 10
```

| Situation | Action |
| --------- | ------ |
| An issue already exists | Link it (`Closes #<n>` or `Related to #<n>`) |
| No issue, and the PR is small enough to explain the problem on its own (focused fix, test, docs, chore) | **Do not create an issue** — describe the problem directly in the PR body |
| One issue needs **multiple PRs** to cover (staged feature, split refactor, follow-ups) | Create a single tracking issue first (see [cv-create-issue](../cv-create-issue/SKILL.md)) and link every PR to it |
| Large feature or design that needs discussion before code | Create an issue first |

For a multi-PR tracking issue: keep scope and progress in the issue, use `Related to #<n>` in
intermediate PRs, and reserve `Closes #<n>` for the PR that finishes the issue.

## PR Title Format

```
<type>(<module>): <description> (#<issueNumber>)
```

**Example:** `feat(fuse): add new compression algorithm (#123)`

The `(#<issueNumber>)` suffix is required when the PR addresses an issue. When there is no
issue and the change is small and self-explanatory, omit the suffix
(e.g. `fix(fuse): handle empty path in URI resolver`). CI (`pr-title-check.yml`) pipes the
**full title** through commitlint: the type must be one of the supported types, the subject
must be non-empty and must not end with a period, and the header must stay within 120
characters. Only the issue suffix itself is not enforced by CI.

**Supported types:** `feat`, `fix`, `docs`, `style`, `refactor`, `perf`, `test`, `chore`, `ci`, `build`, `revert`

Show title preview and get user approval.

## Commit Before PR (DCO mandatory)

DCO is **mandatory**: every **human-authored, non-merge** commit in the PR must carry a
`Signed-off-by` trailer matching its author, or the `dco` check fails and the PR cannot merge.
The `dco` workflow skips merge commits and bot-authored commits — never add a sign-off on
behalf of another author or a bot (see [DCO checks and recovery](references/dco.md)).
Always commit with `git commit -s` —
never commit without sign-off and rely on fixing it later.

Before pushing, check every commit
introduced by the **actual PR base** (which may be another feature branch):

```bash
SCAN=.agents/skills/cv-sensitive-review/scripts/scan.sh
bash "$SCAN" /tmp/commit-message.md
git add <confirmed-files>
bash "$SCAN" --staged
git commit -s -F /tmp/commit-message.md
python3 .agents/skills/cv-create-pr/scripts/check-dco.py "$BASE_SHA" HEAD
```

Run the PR diff and body scans above before pushing. If the local check or
GitHub's `dco` job fails, follow [DCO checks and recovery](references/dco.md)
before publishing or updating the PR. Do not sign off on behalf of another
author or blindly rebase onto `main`.

## PR Body Template

All PR bodies in **English**. Use this structure:

```markdown
# Summary

<1-3 sentences: what this PR does and why>

# Issue Describe / Design

Closes #<issueNumber> / Related to #<n> / No linked issue (small self-contained change)

For **bug fixes**, include:
- Root cause
- **Failure story** (required): tell one concrete scenario as a short story a reviewer can replay, not an abstract bug description:
  - **Setup**: exact minimal steps, configuration, data, and request order that reach the failing state (e.g. mounts/flags, file layout, operations)
  - **Expected behavior**: what should happen
  - **Actual behavior**: what happens instead on the base commit, including observed output/errno/state; if behavior varies by mode, ordering, or configuration, show the variants in a `Scenario | Expected | Actual` table
  - **Reproduction steps**: commands or test entry point that replay the story
  - See [failure story example](references/pr-story-example.md)
- Fix approach

For **features**, include:
- Design decisions and trade-offs
- Link to parent issue / sub-issues if applicable

# Changes

| Module / File | Change | Impact on existing behavior |
| ------------- | ------ | --------------------------- |
| `path/to/file` | ... | None / behavior change: ... |

# Test verified

| Test case | Result | Notes |
| --------- | ------ | ----- |
| `cargo test -p ...` | PASS | |
| ... | | |

# Dependencies

- Related PRs: #<n> or None
- Related issues: #<n> or None
- Blocks / blocked by: or None

# Sensitive data review

- Scope: <diff range / payload files>
- Scanner: `bash .agents/skills/cv-sensitive-review/scripts/scan.sh --range "$BASE_SHA...HEAD"` -> PASS
- Manual pass: internal endpoints, topology, identifiers, customer data - none found
- Verdict: PASS (no S0/S1/S2 findings)
```

Do **not** include tool watermarks (e.g. "Made with Cursor").

## Create PR

Preview full title + body; wait for user approval. After the DCO and sensitive
data checks pass, push the branch to the chosen head remote and open the PR.

```bash
git push -u "$HEAD_REMOTE" "HEAD:refs/heads/$HEAD_BRANCH"
gh pr create --draft --base "$BASE_BRANCH" --head "$PR_HEAD" \
  --title "<type>(<module>): <description> (#<issueNumber>)" \
  --body-file /tmp/pr_body.md
```

The variables come from **Resolve the PR identity** above. Omit `--draft`
only if the user asks for a ready PR.

Drop `(#<issueNumber>)` from the title when the PR has no issue (small,
self-contained change); commit messages then reference the PR number instead.

## Update Existing PR

After the checks pass, push the approved commits to the PR's head branch.
For a DCO-only history rewrite (the identity gate only allows it with
`ALLOW_HEAD_REWRITE=1`), use the explicit lease in the recovery guide.
To update the PR title or body:

Keep the title format: include `(#<issueNumber>)` when the PR links an issue,
drop it otherwise.

```bash
gh pr edit <number> \
  --title "<type>(<module>): <description> (#<issueNumber>)" \
  --body-file /tmp/pr_body.md
```

Or update current branch PR:

```bash
gh pr view --json number
gh pr edit <number> --title "..." --body "..."
```

## Checklist

- [ ] `make format` passed
- [ ] DCO verified per commit against the actual PR base; after a repair, confirm the GitHub `dco` check on the new head
- [ ] Sensitive data gate run on the diff **and** on `/tmp/pr_body.md` (PASS recorded)
- [ ] Tests run and recorded in **Test verified**
- [ ] Bug fixes include a concrete failure story (setup / expected behavior / actual behavior)
- [ ] Title matches format; issue number included whenever an issue exists
- [ ] Issue decision made per the issue linking policy (linked / no issue needed / multi-PR tracking issue)
- [ ] Changes table covers key modules
- [ ] User approved commit and PR content

## Related

- Review feedback → [cv-address-pr-review](../cv-address-pr-review/SKILL.md)
- Fix issue workflow → [cv-handle-issue](../cv-handle-issue/SKILL.md)
