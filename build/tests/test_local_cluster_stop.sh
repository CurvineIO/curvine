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

# `local-cluster.sh stop force` must kill a service that ignored the graceful
# stop, using the PID in its pid file, and nothing else: not an editor, a
# `tail` on a log, or another deployment whose command line mentions curvine.
#
# The harness runs local-cluster.sh from a sandbox whose service scripts are
# stubs that ignore `stop`, so the processes named in the pid files survive the
# graceful stop. Each of those processes is detached from this shell, so a
# killed one is reaped by init instead of lingering as a zombie that
# `kill -0` would still report.

set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
SCRIPT_UNDER_TEST="$ROOT/bin/local-cluster.sh"

TMP_DIR="$(mktemp -d)"
SPAWNED=()
cleanup() {
  local pid
  for pid in "${SPAWNED[@]:-}"; do
    [ -n "$pid" ] && kill -9 "$pid" 2>/dev/null || true
  done
  rm -rf "$TMP_DIR"
}
trap cleanup EXIT

fail() {
  echo "FAIL: $*" >&2
  exit 1
}

# Start `sleep` under the given argv[0] outside this shell's process tree and
# print its PID.
spawn_detached() {
  local name=$1 out="$TMP_DIR/spawn.pid"
  (bash -c "exec -a $name sleep 120" > /dev/null 2>&1 & echo $! > "$out")
  local pid
  pid="$(cat "$out")"
  SPAWNED+=("$pid")
  echo "$pid"
}

alive() {
  kill -0 "$1" 2>/dev/null
}

# A SIGKILLed process disappears once init reaps it, which can take a moment.
gone() {
  local i
  for i in 1 2 3 4 5 6 7 8 9 10; do
    alive "$1" || return 0
    sleep 0.2
  done
  return 1
}

setup_sandbox() {
  SANDBOX="$TMP_DIR/sandbox-$1"
  mkdir -p "$SANDBOX/bin" "$SANDBOX/conf" "$SANDBOX/logs"
  cp "$SCRIPT_UNDER_TEST" "$SANDBOX/bin/local-cluster.sh"
  # local-cluster.sh sources this file unconditionally.
  cat > "$SANDBOX/conf/curvine-env.sh" <<EOF
export CURVINE_CONF_FILE=$SANDBOX/conf/curvine-cluster.toml
export CURVINE_LOG_DIR=$SANDBOX/logs
EOF
  printf '%b\n' '[master]\nrpc_port = 18895\n[worker]\nrpc_port = 18897' > "$SANDBOX/conf/curvine-cluster.toml"
  local svc
  for svc in master worker; do
    # A service that ignores the graceful stop: the stub returns without
    # touching the process or its pid file.
    printf '#!/usr/bin/env bash\necho "curvine-%s.sh $*" >> "%s/calls.log"\n' "$svc" "$SANDBOX" \
      > "$SANDBOX/bin/curvine-$svc.sh"
    chmod +x "$SANDBOX/bin/curvine-$svc.sh"
  done
  MASTER_PID="$(spawn_detached curvine-master-probe)"
  WORKER_PID="$(spawn_detached curvine-worker-probe)"
  echo "$MASTER_PID" > "$SANDBOX/logs/master.pid"
  echo "$WORKER_PID" > "$SANDBOX/logs/worker.pid"
}

run_stop() {
  env -u CURVINE_CONF_FILE -u CURVINE_CONF_DIR -u CURVINE_LOG_DIR \
    bash "$SANDBOX/bin/local-cluster.sh" stop "$@" > "$SANDBOX/run.log" 2>&1 ||
    fail "local-cluster.sh stop $* exited non-zero, log: $(tail -5 "$SANDBOX/run.log")"
}

UNRELATED_PID="$(spawn_detached curvine-innocent-editor)"

# --- scenario 1: plain stop leaves survivors and their pid files ------------

setup_sandbox plain
run_stop
grep -qF 'curvine-worker.sh stop' "$SANDBOX/calls.log" || fail "worker stop script was not called"
grep -qF 'curvine-master.sh stop' "$SANDBOX/calls.log" || fail "master stop script was not called"
alive "$MASTER_PID" || fail "plain stop killed the master"
alive "$WORKER_PID" || fail "plain stop killed the worker"
[ -f "$SANDBOX/logs/worker.pid" ] || fail "plain stop removed the pid file of a running worker"

# --- scenario 2: stop force kills exactly the recorded survivors -----------

setup_sandbox force
run_stop force
grep -qF 'still running' "$SANDBOX/run.log" || fail "the surviving services were not reported"
gone "$MASTER_PID" || fail "stop force left the master running"
gone "$WORKER_PID" || fail "stop force left the worker running"
[ -f "$SANDBOX/logs/master.pid" ] && fail "stop force left master.pid behind"
[ -f "$SANDBOX/logs/worker.pid" ] && fail "stop force left worker.pid behind"
alive "$UNRELATED_PID" || fail "stop force killed an unrelated process whose command line mentions curvine"

echo "PASS: local-cluster.sh stop force kills only the services in its pid files"
