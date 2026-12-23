#!/usr/bin/env bash
#
# Dependency boundary checks for the Curvine crate reorganization.
#
# report mode: show current violations without failing; useful during migration.
# final mode: enforce the target architecture; intended for the P7 gate.

set -euo pipefail

MODE="report"

usage() {
  cat <<'EOF'
Usage: scripts/check-deps.sh [--mode report|ci|final]

Modes:
  report  Print dependency boundary violations and exit 0.
  ci      Enforce the current client-side dependency policy used by CI.
  final   Fail if P7 final forbidden dependencies remain.

Examples:
  scripts/check-deps.sh --mode report
  scripts/check-deps.sh --mode ci
  scripts/check-deps.sh --mode final
EOF
}

while [[ $# -gt 0 ]]; do
  case "$1" in
    --mode)
      if [[ $# -lt 2 ]]; then
        echo "--mode requires one of: report, final" >&2
        usage >&2
        exit 2
      fi
      MODE="${2:-}"
      shift 2
      ;;
    -h|--help)
      usage
      exit 0
      ;;
    *)
      echo "Unknown argument: $1" >&2
      usage >&2
      exit 2
      ;;
  esac
done

case "$MODE" in
  report|ci|final) ;;
  *)
    echo "Invalid mode: $MODE" >&2
    usage >&2
    exit 2
    ;;
esac

ROOT="$(git rev-parse --show-toplevel)"
cd "$ROOT"

for bin in cargo jq awk sort grep sed; do
  if ! command -v "$bin" >/dev/null 2>&1; then
    echo "Missing required command: $bin" >&2
    exit 2
  fi
done

failures=0

record_violation() {
  local label="$1"
  local detail="$2"
  local gate="${3:-final}"

  if [[ "$MODE" == "final" || ( "$MODE" == "$gate" && "$gate" != "final" ) ]]; then
    echo "FAIL [$label] $detail"
    failures=$((failures + 1))
  else
    echo "WARN [$label] $detail"
  fi
}

record_ok() {
  local label="$1"
  echo "OK   [$label]"
}

metadata="$(cargo metadata --format-version 1 --no-deps)"

direct_internal_deps="$(
  jq -r '
    .packages[]
    | select(.source == null) as $pkg
    | $pkg.dependencies[]
    | select(.path != null)
    | [$pkg.name, .name]
    | @tsv
  ' <<<"$metadata" | sort
)"

check_facade_direct_deps() {
  local facade_deps
  facade_deps="$(
    awk -F '\t' '
      # curvine-tests is an opt-in integration harness; protect production crates
      # with check_testing_harness_reverse_deps instead.
      ($2 == "curvine-common" || $2 == "orpc") && $1 != $2 && $1 != "curvine-tests" {
        print $1 " -> " $2
      }
    ' <<<"$direct_internal_deps"
  )"

  if [[ -n "$facade_deps" ]]; then
    record_violation "facade-direct-deps" "internal crates still depend on curvine-common/orpc:
$facade_deps" final
  else
    record_ok "facade-direct-deps"
  fi
}

check_facade_packages_absent() {
  local present
  present="$(
    jq -r '.packages[] | select(.source == null) | .name' <<<"$metadata" \
      | grep -E '^(orpc|curvine-common)$' || true
  )"

  if [[ -n "$present" ]]; then
    record_violation "facade-packages-absent" "workspace still contains removed facade packages:
$present" final
  else
    record_ok "facade-packages-absent"
  fi
}

check_testing_harness_reverse_deps() {
  local testing_normal_deps
  testing_normal_deps="$(
    jq -r '
      .packages[]
      | select(.source == null) as $pkg
      | $pkg.dependencies[]
      | select(.path != null)
      | select(.name == "curvine-tests" and (.kind == null))
      | select($pkg.name != "curvine-tests")
      | $pkg.name + " -> curvine-tests"
    ' <<<"$metadata" | sort
  )"

  if [[ -n "$testing_normal_deps" ]]; then
    record_violation "testing-harness-normal-deps" "production crates must not depend on curvine-tests:
$testing_normal_deps" ci
  else
    record_ok "testing-harness-normal-deps"
  fi
}

# Git metadata belongs at the application boundary: only the facades below
# may depend on curvine-build-info directly, everything else inherits the
# identity through curvine-client::version. Unlike the testing harness
# check, normal, dev and build edges are all rejected on purpose: a
# dev/build dependency still compiles curvine-build-info and its build
# script for test targets and keeps a second path into the identity.
check_build_info_reverse_deps() {
  local build_info_facades=(curvine-client curvine-cli curvine-server)
  local facades_csv unexpected_deps
  facades_csv="$(IFS=,; echo "${build_info_facades[*]}")"
  unexpected_deps="$(
    jq -r --arg facades "$facades_csv" '
      ($facades | split(",")) as $allowed
      | .packages[]
      | select(.source == null) as $pkg
      | $pkg.dependencies[]
      | select(.path != null)
      | select(.name == "curvine-build-info")
      | select($pkg.name != "curvine-build-info")
      | select(($allowed | index($pkg.name)) | not)
      | $pkg.name + " -> curvine-build-info"
    ' <<<"$metadata" | sort
  )"

  if [[ -n "$unexpected_deps" ]]; then
    record_violation "git-build-info-reverse-deps" "only ${facades_csv//,/, } may depend on curvine-build-info:
$unexpected_deps" ci
  else
    record_ok "git-build-info-reverse-deps"
  fi
}

tree_packages() {
  cargo tree "$@" -e normal --prefix none -f '{p}' \
    | awk '{print $1}' \
    | sed '/^$/d' \
    | sort -u
}

check_tree_forbidden() {
  local label="$1"
  local forbidden_csv="$2"
  local gate="$3"
  shift 3

  local packages
  packages="$(tree_packages "$@")"

  local found=()
  local name
  IFS=',' read -r -a forbidden <<<"$forbidden_csv"
  for name in "${forbidden[@]}"; do
    if grep -qx "$name" <<<"$packages"; then
      found+=("$name")
    fi
  done

  if ((${#found[@]} > 0)); then
    record_violation "$label" "forbidden packages found: ${found[*]}" "$gate"
  else
    record_ok "$label"
  fi
}

check_mixed_spdk_feature_risk() {
  # After orpc removal, SPDK lives on curvine-storage-spdk / curvine-worker.
  # In a mixed CLI + server feature resolution, server SPDK is legal, but it
  # must not make the minimal CLI reverse-depend on curvine-storage-spdk.
  local reverse_deps
  local err
  err="$(mktemp)"

  if reverse_deps="$(
    cargo tree \
      --no-default-features \
      --features curvine-server/spdk-rdma,curvine-alloc/system \
      -p curvine-cli \
      -p curvine-server \
      -e normal \
      -i curvine-storage-spdk \
      --prefix none \
      -f '{p}' 2>"$err" \
      | awk '{print $1}' \
      | sed '/^$/d' \
      | sort -u
  )"; then
    if grep -qx 'curvine-cli' <<<"$reverse_deps"; then
      record_violation "mixed-spdk-feature-risk" "server spdk-rdma feature makes curvine-cli reverse-depend on curvine-storage-spdk:
$reverse_deps" ci
    else
      record_ok "mixed-spdk-feature-risk"
    fi
  else
    record_violation "mixed-spdk-feature-risk" "cargo tree command failed while checking CLI/server SPDK isolation:
$(sed 's/^/  /' "$err")" ci
  fi

  rm -f "$err"
}

client_heavy_forbidden="curvine-ufs,curvine-ufs-opendal,curvine-ufs-oss-hdfs,curvine-ufs-cosn,curvine-hdfs-jni,curvine-storage-spdk,curvine-rocksdb,curvine-raft,opendal,rocksdb,librocksdb-sys,raft,raft-proto"
common_client_forbidden="curvine-common,orpc,${client_heavy_forbidden}"
libsdk_java_forbidden="curvine-common,orpc,${client_heavy_forbidden},pyo3"
libsdk_python_forbidden="curvine-common,orpc,${client_heavy_forbidden},jni"
fuse_current_forbidden="curvine-storage-spdk,curvine-ufs-oss-hdfs,curvine-ufs-cosn,curvine-hdfs-jni"
# `curvine meta-upgrade` converts master metadata in place, so it reads the
# master's rocksdb and raft stores; the master stack is part of the CLI tree by
# design. Only the storage adapters stay forbidden there.
cli_forbidden="curvine-common,orpc,curvine-ufs,curvine-ufs-oss-hdfs,curvine-hdfs-jni,curvine-storage-spdk"

echo "Dependency boundary check mode: $MODE"
echo

check_facade_direct_deps
check_facade_packages_absent
check_testing_harness_reverse_deps
# Git metadata belongs at the application boundary. Pulling it into any
# shared client/server library makes a commit invalidate its dependents.
check_build_info_reverse_deps
check_tree_forbidden "git-build-info" "curvine-build-info" ci \
  -p curvine-client-core -p curvine-master -p curvine-worker \
  -p curvine-mds -p curvine-bench -p curvine-ufs \
  -p curvine-openraft -p curvine-service-discovery -p curvine-storage-api
check_tree_forbidden "curvine-client-core-final-tree" "$common_client_forbidden" ci -p curvine-client-core
check_tree_forbidden "curvine-cli-final-tree" "$cli_forbidden" ci -p curvine-cli --no-default-features
check_tree_forbidden "curvine-fuse-native-client-tree" "$fuse_current_forbidden" ci -p curvine-fuse --no-default-features
check_tree_forbidden "curvine-fuse-final-tree" "$common_client_forbidden" final -p curvine-fuse
check_tree_forbidden "curvine-libsdk-java-min-final-tree" "$libsdk_java_forbidden" ci -p curvine-libsdk --no-default-features --features java-sdk
check_tree_forbidden "curvine-libsdk-python-min-final-tree" "$libsdk_python_forbidden" ci -p curvine-libsdk --no-default-features --features python-sdk
check_mixed_spdk_feature_risk

echo
if [[ "$failures" -gt 0 ]]; then
  echo "Dependency boundary check failed with $failures violation(s)."
  exit 1
fi

if [[ "$MODE" == "report" ]]; then
  echo "Report mode completed. Warnings are expected until the migration reaches the relevant DAG layer."
elif [[ "$MODE" == "ci" ]]; then
  echo "CI dependency boundary check passed. Final-mode warnings remain explicit migration exceptions."
else
  echo "Final dependency boundary check passed."
fi
