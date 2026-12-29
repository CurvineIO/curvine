#!/usr/bin/env bash
# Scratch-repo regression checks for scan.sh.
#
# Each case builds a throwaway repository and asserts the gate's verdict, so
# the diff rules (renames, copies, typechanges) can be re-verified after any
# edit instead of being checked by hand. No network, no fixtures in the repo:
# the AWS-key-shaped value is assembled at runtime so this file itself never
# carries the literal.
set -uo pipefail

HERE="$(cd "$(dirname "$0")" && pwd)"
SCAN="$HERE/scan.sh"
FAKE_KEY="AKIA$(printf 'ABCDEFGHIJKLMNOP')"
fail=0

# Every fixture repository lives under one guarded root, removed on exit so a
# run - successful or aborted - never leaves scratch directories behind.
TEST_ROOT=""
cleanup() {
  if [[ -n "$TEST_ROOT" ]]; then
    rm -rf "$TEST_ROOT"
  fi
  return 0
}
trap cleanup EXIT

scratch() {
  [[ -n "$TEST_ROOT" ]] || return 1
  local repo
  repo="$(mktemp -d "$TEST_ROOT/repo-XXXXXX")" || return 1
  git -C "$repo" init -q || return 1
  git -C "$repo" config user.email selftest@example.invalid || return 1
  git -C "$repo" config user.name selftest || return 1
  printf '%s\n' "$repo"
}

# Every fixture is written into a fresh repository, so a failed setup must
# stop the run before any fixture lands - above all before an empty path
# could send `git -C ""` at the checkout under test. The guarded root is
# allocated here, in the caller's shell: `scratch` runs inside a command
# substitution, and an assignment made in that subshell would never reach
# the EXIT trap, leaving every fixture root behind.
new_repo() {
  if [[ -z "$TEST_ROOT" ]]; then
    TEST_ROOT=$(mktemp -d) || {
      echo "FATAL: cannot allocate the scratch root" >&2
      exit 1
    }
    [[ -n "$TEST_ROOT" ]] || {
      echo "FATAL: cannot allocate the scratch root" >&2
      exit 1
    }
  fi
  repo=$(scratch) || {
    echo "FATAL: cannot create a scratch repository" >&2
    exit 1
  }
}

run() {
  local repo="$1"
  shift
  ( cd "$repo" && bash "$SCAN" "$@" >/dev/null 2>&1; echo $? )
}

check() {
  local name="$1" want="$2" got="$3"
  if [[ "$got" == "$want" ]]; then
    echo "ok   $name (exit $got)"
  else
    echo "FAIL $name (want exit $want, got $got)"
    fail=1
  fi
}

# A plain new file carrying the key must block (baseline sanity).
new_repo
printf 'key: %s\nline\n' "$FAKE_KEY" > "$repo/secret.sh"
git -C "$repo" add secret.sh
check "staged new file" 1 "$(run "$repo" --staged)"

# Staging a pure rename must not launder that file. The fixture is committed
# first so git records a real R100; a staged-only move would read as two
# additions and never exercise the rename branch.
new_repo
printf 'key: %s\nline\nline\nline\n' "$FAKE_KEY" > "$repo/secret.sh"
git -C "$repo" add secret.sh && git -C "$repo" commit -qm add
git -C "$repo" mv secret.sh moved.sh
check "staged pure rename" 1 "$(run "$repo" --staged)"

# A rename with edits must block too; the bulk of the file is kept so git
# still records a rename rather than an add plus a delete.
printf 'more\n' >> "$repo/moved.sh"
git -C "$repo" add moved.sh
check "staged rename + edit" 1 "$(run "$repo" --staged)"

# With copy detection enabled, the destination of a copied blob must be
# scanned even when the source's staged edit is clean: dropping the C record
# would pass a key that only the copy still carries.
new_repo
git -C "$repo" config diff.renames copies
printf 'key: %s\nline\n' "$FAKE_KEY" > "$repo/secret.sh"
git -C "$repo" add secret.sh && git -C "$repo" commit -qm add
cp "$repo/secret.sh" "$repo/copied.sh"
printf 'plain\n' > "$repo/secret.sh"
git -C "$repo" add secret.sh copied.sh
check "staged copy" 1 "$(run "$repo" --staged)"

# A committed rename must block the range gate over the moving commit
# (byte-identical blobs: this was the R100 skip).
new_repo
printf 'key: %s\n' "$FAKE_KEY" > "$repo/secret.sh"
git -C "$repo" add secret.sh && git -C "$repo" commit -qm add
git -C "$repo" mv secret.sh moved.sh && git -C "$repo" commit -qm move
check "range pure rename" 1 "$(run "$repo" --range 'HEAD~1...HEAD')"

# A file -> symlink typechange carries its payload only in the link target.
new_repo
printf 'plain\n' > "$repo/link.txt"
git -C "$repo" add link.txt && git -C "$repo" commit -qm base
rm -f "$repo/link.txt"
ln -s "s3://$FAKE_KEY/x" "$repo/link.txt"
git -C "$repo" add link.txt
check "staged typechange" 1 "$(run "$repo" --staged)"

# Ordinary moves of clean content must keep passing.
new_repo
printf 'nothing sensitive\n' > "$repo/plain.txt"
git -C "$repo" add plain.txt && git -C "$repo" commit -qm base
git -C "$repo" mv plain.txt renamed.txt
check "staged clean rename" 0 "$(run "$repo" --staged)"

echo "---"
if [[ "$fail" -ne 0 ]]; then
  echo "selftest FAILED"
  exit 1
fi
echo "selftest PASS"
