#!/usr/bin/env bash

#
# Copyright 2025 OPPO.
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
#

# Release version bump helper.
#
# The release tag (vX.Y.Z[-pre]) is the release anchor. This script moves the
# hand-maintained version declarations to the release version so the tag can be
# created from the bump commit and the release CI consistency gate passes.
#
# Usage:
#   build/bump-release-version.sh <version|vX.Y.Z[-pre]> [options]
#
# Options:
#   --cargo PATH   Cargo.toml to update (default: <repo root>/Cargo.toml)
#   --pom PATH     Java pom.xml to update (default:
#                  <repo root>/curvine-libsdk/java/pom.xml)
#   --skip-pom     do not update the Java pom
#   --skip-lock    do not refresh Cargo.lock
#   --dry-run      print the plan without modifying files
#   --allow-downgrade
#                  accept a version whose numeric triple (major.minor.patch)
#                  is lower than the current one
#
# Release versions are append-only. A lower version would rewrite the
# manifests, pass validation and open a "bump" PR, and the mistake would only
# surface when the tag is pushed, so it is refused unless --allow-downgrade
# says the rollback is intentional. Only the numeric triple is compared, so
# 0.6.0 -> 0.6.0-alpha is not a downgrade.
#
# Exit codes: 0 = updated or already current, 1 = invalid version, refused
# downgrade or verification failure, 2 = usage error or missing input file.

set -euo pipefail

FS_HOME="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
source "$FS_HOME/build/version.sh"

CARGO_TOML="$FS_HOME/Cargo.toml"
POM_PATH="$FS_HOME/curvine-libsdk/java/pom.xml"
SKIP_POM=0
SKIP_LOCK=0
DRY_RUN=0
ALLOW_DOWNGRADE=0
VERSION=""

usage() {
  sed -n 's/^# \{0,1\}//p' "${BASH_SOURCE[0]}" | sed -n '/^Usage:/,/^Exit codes:/p'
}

while [ $# -gt 0 ]; do
  case "$1" in
    --cargo)
      CARGO_TOML="${2:?--cargo requires a path}"
      shift 2
      ;;
    --cargo=*)
      CARGO_TOML="${1#*=}"
      shift
      ;;
    --pom)
      POM_PATH="${2:?--pom requires a path}"
      shift 2
      ;;
    --pom=*)
      POM_PATH="${1#*=}"
      shift
      ;;
    --skip-pom)
      SKIP_POM=1
      shift
      ;;
    --skip-lock)
      SKIP_LOCK=1
      shift
      ;;
    --dry-run)
      DRY_RUN=1
      shift
      ;;
    --allow-downgrade)
      ALLOW_DOWNGRADE=1
      shift
      ;;
    -h|--help)
      usage
      exit 0
      ;;
    -*)
      echo "unknown option: $1" >&2
      usage >&2
      exit 2
      ;;
    *)
      if [ -n "$VERSION" ]; then
        echo "unexpected positional argument: $1" >&2
        usage >&2
        exit 2
      fi
      VERSION="$1"
      shift
      ;;
  esac
done

if [ -z "$VERSION" ]; then
  echo "error: a release version is required (e.g. 0.6.1-alpha)" >&2
  usage >&2
  exit 2
fi

VERSION="$(normalize_release_version "$VERSION")"

if [ ! -f "$CARGO_TOML" ]; then
  echo "error: Cargo.toml not found: $CARGO_TOML" >&2
  exit 2
fi

if [ "$SKIP_POM" -eq 0 ] && [ ! -f "$POM_PATH" ]; then
  echo "error: pom.xml not found: $POM_PATH (pass --skip-pom to skip it)" >&2
  exit 2
fi

LOCK_PATH="$(dirname "$CARGO_TOML")/Cargo.lock"
if [ "$SKIP_LOCK" -eq 0 ] && [ ! -f "$LOCK_PATH" ]; then
  echo "error: Cargo.lock not found: $LOCK_PATH (pass --skip-lock to skip it)" >&2
  exit 2
fi

CURRENT_VERSION="$(get_workspace_version "$CARGO_TOML")"
if [ -z "$CURRENT_VERSION" ]; then
  echo "error: could not read [workspace.package].version from $CARGO_TOML" >&2
  exit 1
fi

# Numeric triple (major.minor.patch) of a release version, ignoring any
# prerelease suffix: the downgrade guard orders releases by the triple alone.
release_version_triple() {
  local version="${1:?version required}"
  local core major rest minor patch

  case "$version" in
    '' | *[!0-9A-Za-z.-]*) return 1 ;;
  esac

  core="${version%%-*}"
  case "$core" in
    *.*.*.*) return 1 ;;
    *.*.*) ;;
    *) return 1 ;;
  esac

  major="${core%%.*}"
  rest="${core#*.}"
  minor="${rest%%.*}"
  patch="${rest#*.}"
  is_semver_numeric "$major" || return 1
  is_semver_numeric "$minor" || return 1
  is_semver_numeric "$patch" || return 1

  printf '%s %s %s\n' "$major" "$minor" "$patch"
}

# Compare two release versions by numeric triple: prints -1 when $1 is lower
# than $2, 0 when the triples are equal and 1 when $1 is higher. Returns 1
# without printing when either version is not X.Y.Z[-pre].
compare_release_triples() {
  local left right

  left="$(release_version_triple "${1:?version required}")" || return 1
  right="$(release_version_triple "${2:?version required}")" || return 1
  if [ "$left" = "$right" ]; then
    printf '0\n'
    return 0
  fi

  # Field-wise numeric compare; dotted triples do not sort as strings, so
  # 0.10.0 must still rank above 0.9.0.
  printf '%s\n%s\n' "$left" "$right" | awk '
    NR == 1 { split($0, a); next }
    {
      split($0, b)
      for (i = 1; i <= 3; i++) {
        if (a[i] + 0 < b[i] + 0) { print -1; exit }
        if (a[i] + 0 > b[i] + 0) { print 1; exit }
      }
      print 0
    }'
}

if [ "$ALLOW_DOWNGRADE" -eq 0 ]; then
  if ! VERSION_ORDER="$(compare_release_triples "$VERSION" "$CURRENT_VERSION")"; then
    echo "error: cannot compare release version $CURRENT_VERSION with $VERSION (expected X.Y.Z[-pre])" >&2
    exit 1
  fi
  if [ "$VERSION_ORDER" -lt 0 ]; then
    echo "error: refusing to move the release version backwards: $CURRENT_VERSION -> $VERSION" >&2
    echo "pass --allow-downgrade to confirm an intentional rollback" >&2
    exit 1
  fi
fi

CURRENT_POM_VERSION=""
if [ "$SKIP_POM" -eq 0 ]; then
  CURRENT_POM_VERSION="$(get_pom_version "$POM_PATH")"
  if [ -z "$CURRENT_POM_VERSION" ]; then
    echo "error: could not read the project version from $POM_PATH" >&2
    exit 1
  fi
fi

if [ "$DRY_RUN" -eq 1 ]; then
  echo "Release version bump plan (dry-run, no files changed):"
  echo "  Cargo.toml: $CURRENT_VERSION -> $VERSION"
  if [ "$SKIP_LOCK" -eq 0 ]; then
    echo "  Cargo.lock: workspace package versions -> $VERSION"
  fi
  if [ "$SKIP_POM" -eq 0 ]; then
    echo "  $POM_PATH: $CURRENT_POM_VERSION -> $VERSION"
  fi
  exit 0
fi

set_workspace_version "$CARGO_TOML" "$VERSION"

if [ "$SKIP_POM" -eq 0 ]; then
  set_pom_version "$POM_PATH" "$VERSION"
fi

if [ "$SKIP_LOCK" -eq 0 ]; then
  set_lockfile_workspace_version "$CARGO_TOML" "$LOCK_PATH" \
    "$CURRENT_VERSION" "$VERSION"
fi

VALIDATE_ARGS=("v$VERSION" "--cargo" "$CARGO_TOML")
if [ "$SKIP_POM" -eq 0 ]; then
  VALIDATE_ARGS+=("--pom" "$POM_PATH")
fi
bash "$FS_HOME/build/validate-release-version.sh" "${VALIDATE_ARGS[@]}"

echo "Release version applied:"
if [ "$CURRENT_VERSION" = "$VERSION" ]; then
  echo "  Cargo.toml: already at $VERSION"
else
  echo "  Cargo.toml: $CURRENT_VERSION -> $VERSION"
fi
if [ "$SKIP_LOCK" -eq 0 ]; then
  echo "  Cargo.lock: workspace package versions -> $VERSION"
fi
if [ "$SKIP_POM" -eq 0 ]; then
  if [ "$CURRENT_POM_VERSION" = "$VERSION" ]; then
    echo "  $POM_PATH: already at $VERSION"
  else
    echo "  $POM_PATH: $CURRENT_POM_VERSION -> $VERSION"
  fi
fi
