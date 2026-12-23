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

# `launch-process.sh` start, stop and reload may only use the pid file it
# owns: a pid file that survived a reboot or container restart can name a
# reused pid; the force path already refuses those (pid_is_service in
# local-cluster.sh). This harness pins the same rule for the graceful paths
# and for `start`'s already-running check: an invalid pid, or a live pid that
# no longer runs the service binary, must be dropped without a signal.

set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
TMP_DIR="$(mktemp -d)"
SANDBOX="$TMP_DIR/sandbox"
PID_FILE="$SANDBOX/logs/s3-gateway.pid"
COMM_FILE="$SANDBOX/ps-comm"
SLEEP_PID=""

cleanup() {
  if [ -n "$SLEEP_PID" ]; then
    kill -9 "$SLEEP_PID" 2>/dev/null || true
  fi
  rm -rf "$TMP_DIR"
}
trap cleanup EXIT

fail() {
  echo "FAIL: $*" >&2
  exit 1
}

mkdir -p "$SANDBOX/bin" "$SANDBOX/conf" "$SANDBOX/lib" "$SANDBOX/stubs" "$SANDBOX/logs"
cp "$ROOT/bin/launch-process.sh" "$SANDBOX/bin/"
cp "$ROOT/../etc/curvine-env.sh" "$SANDBOX/conf/"
: > "$SANDBOX/conf/curvine-cluster.toml"
unset CURVINE_CONF_DIR CURVINE_CONF_FILE CURVINE_LOG_DIR

# `ps -p <pid> -o comm=` prints the name the scenario recorded for that pid
# (`comm.<pid>`), or the shared fallback when the pid is not mapped.
cat > "$SANDBOX/stubs/ps" <<'STUB'
#!/usr/bin/env bash
pid=""
while [ $# -gt 0 ]; do
  if [ "$1" = "-p" ]; then
    pid=$2
    shift 2
  else
    shift
  fi
done
key="$(dirname "$0")/../comm.${pid}"
if [ -n "$pid" ] && [ -f "$key" ]; then
  cat "$key"
else
  cat "$(dirname "$0")/../ps-comm" 2>/dev/null
fi
STUB
chmod +x "$SANDBOX/stubs/ps"

run() {
  PATH="$SANDBOX/stubs:$PATH" bash "$SANDBOX/bin/launch-process.sh" "$@"
}

# An invalid pid file must never reach kill: `kill 0` signals our own process
# group and `kill -- -1` every process we may signal.
printf 'abc\n' > "$PID_FILE"
output="$(run s3-gateway stop 2>&1)" || fail "stop with a non-numeric pid failed: $output"
[ ! -e "$PID_FILE" ] || fail "invalid pid file was not removed: $output"

printf '1\n' > "$PID_FILE"
output="$(run s3-gateway stop 2>&1)" || fail "stop with pid 1 failed: $output"
[ ! -e "$PID_FILE" ] || fail "pid 1 file was not removed: $output"

# pid 0 is our own process group: even with a matching process name it must
# never reach kill. The fixture name must match the 15-char prefix
# (`curvine-s3-gate`) the launcher derives from `curvine-s3-gateway`,
# otherwise the name check alone rejects pid 0 and this case would not notice
# a regressed pid_is_safe guard.
printf '0\n' > "$PID_FILE"
echo "curvine-s3-gate" > "$COMM_FILE"
output="$(run s3-gateway stop 2>&1)" || fail "stop with pid 0 failed: $output"
[ ! -e "$PID_FILE" ] || fail "pid 0 file was not removed: $output"

# A live pid that no longer runs the service: stop must leave it alone and
# drop the stale file.
sleep 300 &
SLEEP_PID=$!
disown "$SLEEP_PID" 2>/dev/null || true
echo "sleep" > "$COMM_FILE"
printf '%s\n' "$SLEEP_PID" > "$PID_FILE"
output="$(run s3-gateway stop 2>&1)" || fail "stop on a reused pid failed: $output"
kill -0 "$SLEEP_PID" 2>/dev/null || fail "stop killed the unrelated process: $output"
[ ! -e "$PID_FILE" ] || fail "reused pid file was not removed: $output"
[[ "$output" == *"no longer runs s3-gateway"* ]] || fail "no stale-identity message: $output"

# reload signals the same pid file with SIGUSR1 (fuse is the only reloadable
# service): it must refuse a reused pid.
FUSE_PID_FILE="$SANDBOX/logs/fuse.pid"
printf '%s\n' "$SLEEP_PID" > "$FUSE_PID_FILE"
set +e
output="$(run fuse reload 2>&1)"
status=$?
set -e
[ "$status" -eq 1 ] || fail "reload on a reused pid did not fail (status=$status): $output"
kill -0 "$SLEEP_PID" 2>/dev/null || fail "reload signalled the unrelated process: $output"
[[ "$output" == *"refusing to reload"* ]] || fail "no refusal message: $output"
[ ! -e "$FUSE_PID_FILE" ] || fail "reload left the stale pid file in place: $output"
[ ! -e "$SANDBOX/fuse.reload.lock" ] || fail "reload lock file left behind"
kill "$SLEEP_PID" 2>/dev/null || true
wait "$SLEEP_PID" 2>/dev/null || true
SLEEP_PID=""

# The service's own pid: stop keeps working (SIGTERM, graceful exit, file gone).
sleep 300 &
SLEEP_PID=$!
disown "$SLEEP_PID" 2>/dev/null || true
echo "curvine-s3-gate" > "$COMM_FILE"
printf '%s\n' "$SLEEP_PID" > "$PID_FILE"
output="$(run s3-gateway stop 2>&1)" || fail "stop on the service pid failed: $output"
kill -0 "$SLEEP_PID" 2>/dev/null && fail "service process still alive: $output"
[ ! -e "$PID_FILE" ] || fail "service pid file was not removed: $output"
grep -qx "s3-gateway stop gracefully" <<< "$output" || fail "no graceful-stop confirmation: $output"
[[ "$output" != *"did not stop gracefully"* ]] || fail "graceful stop reported as ungraceful: $output"
SLEEP_PID=""

# start must not refuse because of a reused pid: the stale file names a live
# process ("sleep") that is not the service, so start replaces it.
sleep 300 &
SLEEP_PID=$!
disown "$SLEEP_PID" 2>/dev/null || true
echo "sleep" > "$SANDBOX/comm.${SLEEP_PID}"
echo "curvine-server" > "$COMM_FILE"
MASTER_PID_FILE="$SANDBOX/logs/master.pid"
printf '%s\n' "$SLEEP_PID" > "$MASTER_PID_FILE"
cat > "$SANDBOX/lib/curvine-server" <<'FAKE'
#!/usr/bin/env bash
exec sleep 300
FAKE
chmod +x "$SANDBOX/lib/curvine-server"
output="$(run master start 2>&1)" || fail "start over a reused pid failed: $output"
kill -0 "$SLEEP_PID" 2>/dev/null || fail "start signalled the unrelated process: $output"
[[ "$output" != *"running, pid="* ]] || fail "start refused a reused pid: $output"
[[ "$output" == *"master start success"* ]] || fail "no start success message: $output"
MASTER_PID="$(cat "$MASTER_PID_FILE")"
[ "$MASTER_PID" != "$SLEEP_PID" ] || fail "start kept the stale pid in the file: $output"
STALE_PID="$SLEEP_PID"
kill "$MASTER_PID" 2>/dev/null || true
kill "$SLEEP_PID" 2>/dev/null || true
wait "$MASTER_PID" 2>/dev/null || true
wait "$SLEEP_PID" 2>/dev/null || true
SLEEP_PID=""
rm -f "$MASTER_PID_FILE" "$SANDBOX/comm.${STALE_PID}"

# SIGKILL re-check: a pid that proved its identity before the graceful wait
# can exit and be reused while we wait. When its name changes during the wait,
# the ungraceful path must not signal it.
bash -c 'trap "" TERM; sleep 300' &
SLEEP_PID=$!
disown "$SLEEP_PID" 2>/dev/null || true
echo "curvine-s3-gate" > "$SANDBOX/comm.${SLEEP_PID}"
printf '%s\n' "$SLEEP_PID" > "$PID_FILE"
( sleep 2; echo "sleep" > "$SANDBOX/comm.${SLEEP_PID}" ) &
output="$(run s3-gateway stop 2>&1)" || fail "stop with a reused-during-wait pid failed: $output"
kill -0 "$SLEEP_PID" 2>/dev/null || fail "SIGKILL hit the reused pid: $output"
[[ "$output" == *"not sending SIGKILL"* ]] || fail "no SIGKILL re-check message: $output"
[ ! -e "$PID_FILE" ] || fail "SIGKILL-path pid file was not removed: $output"
kill -9 "$SLEEP_PID" 2>/dev/null || true
wait "$SLEEP_PID" 2>/dev/null || true
SLEEP_PID=""

echo "PASS: launch-process.sh stop and reload only signal a pid that still runs the service"
