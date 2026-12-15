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
# graceful stop. The stale-pid scenarios replace the master or worker stub with
# the real `curvine-master.sh` / `curvine-worker.sh` plus `launch-process.sh`:
# their stop deletes a pid file it cannot verify, so the survival assertions
# there fail if local-cluster.sh ever delegates such a file to them.
# Each of those processes is detached from this shell. Whether a
# killed one is then reaped depends on PID 1: CI containers run
# `tail -f /dev/null` as PID 1, which never reaps, so a killed probe stays a
# zombie that `kill -0` still reports. Liveness checks below therefore treat a
# zombie as gone.
#
# A probe is bash started through a symlink named after the service binary:
# Linux names the process after the path passed to exec and macOS reports
# argv[0], so either way `ps -o comm=` shows the service name and
# local-cluster.sh's identity check accepts it. (Not `sleep`: multi-call
# coreutils such as uutils, the Ubuntu default, refuse an unknown name. Not a
# copy of bash: macOS kills copied system binaries.) The unrelated process is a bash whose command line mentions
# curvine but whose process name does not.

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

# A host's real systemd must not decide the outcome: the scripts skip the
# gateway while curvine-s3-gateway.service is active. This stub reports the
# unit active only when FAKE_S3_GATEWAY_UNIT_ACTIVE=1.
mkdir -p "$TMP_DIR/fakebin"
cat > "$TMP_DIR/fakebin/systemctl" <<'STUB'
#!/usr/bin/env bash
[ "$1" = "is-active" ] && [ "${FAKE_S3_GATEWAY_UNIT_ACTIVE:-0}" = "1" ]
STUB
chmod +x "$TMP_DIR/fakebin/systemctl"
export PATH="$TMP_DIR/fakebin:$PATH"
unset FAKE_S3_GATEWAY_UNIT_ACTIVE

mkdir -p "$TMP_DIR/lib"
ln -s "$(command -v bash)" "$TMP_DIR/lib/curvine-server"
ln -s "$(command -v bash)" "$TMP_DIR/lib/curvine-s3-gateway"
# Something to block on without a child process: nothing ever writes to it.
mkfifo "$TMP_DIR/block.fifo"

# Run the given command outside this shell's process tree and print its PID.
spawn_detached() {
  local out="$TMP_DIR/spawn.pid"
  ("$@" > /dev/null 2>&1 & echo $! > "$out")
  local pid
  pid="$(cat "$out")"
  SPAWNED+=("$pid")
  echo "$pid"
}

# A process that looks like the given service binary.
spawn_service_probe() {
  spawn_detached "$TMP_DIR/lib/$1" -c 'read -t 120 <> "$0"' "$TMP_DIR/block.fifo"
}

is_zombie() {
  local state
  if [ -r "/proc/$1/stat" ]; then
    # The state is the first field after the ")" that closes the command name.
    state="$(sed -e 's/^.*) //' "/proc/$1/stat" 2>/dev/null | cut -d' ' -f1)"
    [ "$state" = "Z" ]
  elif command -v ps > /dev/null 2>&1; then
    state="$(ps -p "$1" -o stat= 2>/dev/null)"
    [[ "$state" == Z* ]]
  else
    return 1
  fi
}

alive() {
  kill -0 "$1" 2>/dev/null && ! is_zombie "$1"
}

# A SIGKILLed process takes a moment to exit, and longer to be reaped.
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
export CURVINE_HOME=$SANDBOX
export CURVINE_CONF_FILE=$SANDBOX/conf/curvine-cluster.toml
export CURVINE_LOG_DIR=$SANDBOX/logs
EOF
  printf '%b\n' '[master]\nrpc_port = 18895\n[worker]\nrpc_port = 18897' > "$SANDBOX/conf/curvine-cluster.toml"
  local svc
  for svc in master worker transfer s3-gateway; do
    # A service that ignores the graceful stop: the stub returns without
    # touching the process or its pid file.
    printf '#!/usr/bin/env bash\necho "curvine-%s.sh $*" >> "%s/calls.log"\n' "$svc" "$SANDBOX" \
      > "$SANDBOX/bin/curvine-$svc.sh"
    chmod +x "$SANDBOX/bin/curvine-$svc.sh"
  done
  MASTER_PID="$(spawn_service_probe curvine-server)"
  WORKER_PID="$(spawn_service_probe curvine-server)"
  echo "$MASTER_PID" > "$SANDBOX/logs/master.pid"
  echo "$WORKER_PID" > "$SANDBOX/logs/worker.pid"
}

# Replace a service stub with the repository's real launcher scripts, so a
# delegated stop deletes an unverifiable pid file exactly as a deployed
# cluster would. The scripts are tracked without the executable bit; the
# installers chmod them, as this does.
wire_real_launcher() {
  local svc=$1
  cp "$ROOT/bin/curvine-$svc.sh" "$ROOT/bin/launch-process.sh" "$SANDBOX/bin/"
  chmod +x "$SANDBOX/bin/curvine-$svc.sh" "$SANDBOX/bin/launch-process.sh"
}

run_stop() {
  env -u CURVINE_CONF_FILE -u CURVINE_CONF_DIR -u CURVINE_LOG_DIR -u CURVINE_ENABLE_S3_GATEWAY \
    bash "$SANDBOX/bin/local-cluster.sh" stop "$@" > "$SANDBOX/run.log" 2>&1 ||
    fail "local-cluster.sh stop $* exited non-zero, log: $(tail -5 "$SANDBOX/run.log")"
}

UNRELATED_PID="$(spawn_detached bash -c 'read -t 120 <> "$0"' "$TMP_DIR/block.fifo" curvine-innocent-editor)"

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

grep -qF 'curvine-s3-gateway.sh' "$SANDBOX/calls.log" &&
  fail "the gateway was managed with CURVINE_ENABLE_S3_GATEWAY off and no pid file"

# --- scenario 3: pid files that do not hold a usable PID --------------------
# `kill -9 0` signals the caller's process group and `kill -9 -1` every process
# the user owns, so such a file must not be signalled. Only `0` and a
# non-number are exercised here: running `-1` against a broken script would
# kill the whole test host's user session.

setup_sandbox bad-pid
# The master script is the real launcher here, not the ignoring stub: its
# stop deletes an unusable pid file as stale, so the survival assertions
# below fail if stop ever delegates such a file to it.
wire_real_launcher master
echo 0 > "$SANDBOX/logs/master.pid"
echo not-a-pid > "$SANDBOX/logs/transfer.pid"
run_stop force
gone "$WORKER_PID" || fail "stop force left the worker running next to a bad master.pid"
[ -f "$SANDBOX/logs/master.pid" ] || fail "stop force removed a master.pid holding 0"
[ -f "$SANDBOX/logs/transfer.pid" ] || fail "stop force removed a transfer.pid that holds no PID"
grep -qF 'holds an invalid pid' "$SANDBOX/run.log" &&
  fail "the launcher was asked to stop a service it could only treat as stale"
grep -qF 'leaving it in place' "$SANDBOX/run.log" || fail "the unusable pid files were not reported"
alive "$MASTER_PID" || fail "the real master probe was killed although master.pid named PID 0"
alive "$UNRELATED_PID" || fail "a pid file holding 0 killed an unrelated process"

# --- scenario 4: a pid file whose PID now belongs to another program -------
# After a reboot or a container restart the recorded PID can be reused. When
# ps is available the process name must match the service before SIGKILL, and
# the skipped file stays for `status` to flag.

if command -v ps > /dev/null 2>&1; then
  setup_sandbox reused-pid
  # The real launcher for the worker, so a delegated stop would drop the
  # reused-pid file and the survival assertion below would catch it.
  wire_real_launcher worker
  echo "$UNRELATED_PID" > "$SANDBOX/logs/worker.pid"
  run_stop force
  alive "$UNRELATED_PID" || fail "stop force killed a process that reused the worker's PID"
  [ -f "$SANDBOX/logs/worker.pid" ] || fail "stop force removed a worker.pid naming another program"
  grep -qF 'dropping the stale pid file' "$SANDBOX/run.log" &&
    fail "the launcher was asked to stop a service it could only treat as stale"
  grep -qF 'leaving it in place' "$SANDBOX/run.log" || fail "the skipped kill was not reported"
  gone "$MASTER_PID" || fail "stop force left the master running"
else
  echo "SKIP scenario 4: ps is not installed, so the identity check is skipped too"
fi

# --- scenario 4b: a stale pid file as the only state left behind -----------
# `stop force` must say so and keep the file: it is the marker `status` keys
# its stale hint on, and the next start reports and replaces it.

if command -v ps > /dev/null 2>&1; then
  setup_sandbox stale-only
  # The real launcher, not the ignoring stub: if stop delegates a stale
  # master.pid, launch-process.sh drops it ("dropping the stale pid file")
  # and the survival assertion below fails.
  wire_real_launcher master
  rm -f "$SANDBOX/logs/worker.pid"
  echo "$UNRELATED_PID" > "$SANDBOX/logs/master.pid"
  run_stop force
  [ -f "$SANDBOX/logs/master.pid" ] || fail "stop force dropped a stale master.pid"
  grep -qF 'dropping the stale pid file' "$SANDBOX/run.log" &&
    fail "the launcher was asked to stop a service it could only treat as stale"
  grep -qF 'leaving it in place' "$SANDBOX/run.log" || fail "stop force did not report the stale master.pid"
  env -u CURVINE_CONF_FILE -u CURVINE_CONF_DIR -u CURVINE_LOG_DIR -u CURVINE_ENABLE_S3_GATEWAY \
    bash "$SANDBOX/bin/local-cluster.sh" status > "$SANDBOX/status.log" 2>&1 ||
    fail "local-cluster.sh status exited non-zero after stop force"
  grep -qF 'master is not running (stale PID file exists)' "$SANDBOX/status.log" ||
    fail "status lost the stale hint after stop force"
  alive "$UNRELATED_PID" || fail "stop force killed a process its pid file never named"
else
  echo "SKIP scenario 4b: ps is not installed, so the identity check is skipped too"
fi

# --- scenario 5: flag off, but a gateway from an earlier deployment runs ----
# Its pid file is enough for stop to manage it, and force to kill it.

setup_sandbox leftover-gateway
GATEWAY_PID="$(spawn_service_probe curvine-s3-gateway)"
echo "$GATEWAY_PID" > "$SANDBOX/logs/s3-gateway.pid"
run_stop force
grep -qF 'curvine-s3-gateway.sh stop' "$SANDBOX/calls.log" || fail "a running gateway was not stopped"
gone "$GATEWAY_PID" || fail "stop force left the gateway running"
[ -f "$SANDBOX/logs/s3-gateway.pid" ] && fail "stop force left s3-gateway.pid behind"

# --- scenario 6: CURVINE_ENABLE_S3_GATEWAY=1 in conf/curvine-env.sh ---------
# The gateway stops first, before the worker and master it talks to.

setup_sandbox enabled-gateway
echo 'export CURVINE_ENABLE_S3_GATEWAY=${CURVINE_ENABLE_S3_GATEWAY:-1}' >> "$SANDBOX/conf/curvine-env.sh"
run_stop
stops="$(tr '\n' ' ' < "$SANDBOX/calls.log")"
[ "$stops" = "curvine-s3-gateway.sh stop curvine-worker.sh stop curvine-master.sh stop " ] ||
  fail "unexpected stop order with the gateway enabled: $stops"

# --- scenario 7: flag on, but curvine-s3-gateway.service is active ---------
# That gateway belongs to systemd and has no pid file: stop leaves it alone.

setup_sandbox systemd-gateway
echo 'export CURVINE_ENABLE_S3_GATEWAY=${CURVINE_ENABLE_S3_GATEWAY:-1}' >> "$SANDBOX/conf/curvine-env.sh"
FAKE_S3_GATEWAY_UNIT_ACTIVE=1 run_stop
grep -qF 'curvine-s3-gateway.sh' "$SANDBOX/calls.log" && fail "stop managed a gateway that systemd runs"

# --- scenario 8: status must not trust a pid file that names another program --

if command -v ps > /dev/null 2>&1; then
  setup_sandbox stale-status
  echo "$UNRELATED_PID" > "$SANDBOX/logs/master.pid"
  env -u CURVINE_CONF_FILE -u CURVINE_CONF_DIR -u CURVINE_LOG_DIR -u CURVINE_ENABLE_S3_GATEWAY \
    bash "$SANDBOX/bin/local-cluster.sh" status > "$SANDBOX/run.log" 2>&1 ||
    fail "local-cluster.sh status exited non-zero"
  grep -qF 'master is running' "$SANDBOX/run.log" &&
    fail "status reported a reused PID as the running master"
  grep -qF 'master is not running (stale PID file exists)' "$SANDBOX/run.log" ||
    fail "status did not flag the stale master pid file"
  grep -qF 'Some services are not running' "$SANDBOX/run.log" ||
    fail "status did not report the cluster as down"
else
  echo "SKIP scenario 8: ps is not installed, so the identity check is skipped too"
fi

# --- scenario 9: the stop verification ignores pids that name another program --

if command -v ps > /dev/null 2>&1; then
  setup_sandbox stale-verify
  echo "$UNRELATED_PID" > "$SANDBOX/logs/worker.pid"
  run_stop
  grep -qF 'master is still running' "$SANDBOX/run.log" ||
    fail "stop did not report the master that survived the graceful stop"
  grep -qF 'worker is still running' "$SANDBOX/run.log" &&
    fail "stop reported a reused-pid worker as still running"
else
  echo "SKIP scenario 9: ps is not installed, so the identity check is skipped too"
fi

# --- scenario 10: start proceeds when the only "running" pid is another program --
# The master stub writes no pid file, so wait_service_ready must reject the
# stale master.pid immediately instead of polling its RPC port.

if command -v ps > /dev/null 2>&1; then
  setup_sandbox stale-start
  rm -f "$SANDBOX/logs/worker.pid"
  echo "$UNRELATED_PID" > "$SANDBOX/logs/master.pid"
  env -u CURVINE_CONF_FILE -u CURVINE_CONF_DIR -u CURVINE_LOG_DIR -u CURVINE_ENABLE_S3_GATEWAY \
    bash "$SANDBOX/bin/local-cluster.sh" start > "$SANDBOX/run.log" 2>&1 || true
  grep -qF 'Some services are already running' "$SANDBOX/run.log" &&
    fail "start refused to run: a reused PID was taken as the running master"
  grep -qF 'ignoring it' "$SANDBOX/run.log" ||
    fail "start did not report the ignored stale master pid file"
  grep -qF 'curvine-master.sh start' "$SANDBOX/calls.log" ||
    fail "start never invoked the master start script"
  grep -qF 'master exited before RPC port 18895 became ready' "$SANDBOX/run.log" ||
    fail "wait_service_ready did not reject the stale master pid"
else
  echo "SKIP scenario 10: ps is not installed, so the identity check is skipped too"
fi

# --- scenario 11: a recorded PID that is alive but cannot be signalled -----
# kill -0 fails both for a process that is gone and for one owned by another
# user. The second must not be reported as stopped: stop exits non-zero, keeps
# the pid file, and status does not call it stale. A cross-user process cannot
# be staged without privileges, so PID 1 stands in - every unprivileged run
# gets EPERM from it. As root the probe succeeds and the scenario is skipped.

if kill -0 1 > /dev/null 2>&1; then
  echo "SKIP scenario 11: PID 1 is signalable by this user, so the EPERM case cannot be staged"
else
  setup_sandbox unsignalable
  rm -f "$SANDBOX/logs/worker.pid"
  echo 1 > "$SANDBOX/logs/master.pid"
  if env -u CURVINE_CONF_FILE -u CURVINE_CONF_DIR -u CURVINE_LOG_DIR -u CURVINE_ENABLE_S3_GATEWAY \
    bash "$SANDBOX/bin/local-cluster.sh" stop force > "$SANDBOX/run.log" 2>&1; then
    fail "stop force reported success although a recorded process could not be signalled"
  fi
  grep -qF 'cannot be signalled' "$SANDBOX/run.log" || fail "stop force did not report the unsignalable PID"
  grep -qF 'All services stopped' "$SANDBOX/run.log" && fail "stop force claimed success next to an unsignalable PID"
  [ "$(cat "$SANDBOX/logs/master.pid")" = "1" ] || fail "stop force dropped the pid file of an unsignalable process"
  grep -qF 'curvine-master.sh stop' "$SANDBOX/calls.log" &&
    fail "the launcher was asked to stop a PID local-cluster.sh cannot signal"
  env -u CURVINE_CONF_FILE -u CURVINE_CONF_DIR -u CURVINE_LOG_DIR -u CURVINE_ENABLE_S3_GATEWAY \
    bash "$SANDBOX/bin/local-cluster.sh" status > "$SANDBOX/status.log" 2>&1
  grep -qF 'cannot be signalled' "$SANDBOX/status.log" || fail "status did not surface the unsignalable PID"
  grep -qF 'stale PID file' "$SANDBOX/status.log" && fail "status called a live-but-unsignalable PID stale"
  alive "$UNRELATED_PID" || fail "stop force killed an unrelated process"
fi

echo "PASS: local-cluster.sh only acts on pid files that name the service"
