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

# restart-all.sh must stop services through their own scripts (pid-file based),
# never via a command-line-wide `pkill -f curvine` that also kills unrelated
# processes: an editor holding a file under a curvine checkout, a `tail -f` on
# a log, or a second deployment on the same host.
#
# The harness runs restart-all.sh from a sandbox whose service scripts are
# stubs that record every invocation, so the stop orchestration can be
# asserted without a real cluster. Probe processes keep `wait_for_process`
# happy; a throwaway python listener keeps `wait_for_port` happy on hosts
# that have nc/ss.

set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
SCRIPT_UNDER_TEST="$ROOT/bin/restart-all.sh"

TMP_DIR="$(mktemp -d)"
trap 'kill "${PROBE_PIDS[@]:-}" "${LISTENER_PID:-}" 2>/dev/null || true; rm -rf "$TMP_DIR"' EXIT

fail() {
  echo "FAIL: $*" >&2
  exit 1
}

# The gateway opt-in may be exported by the caller; each scenario sets it.
unset CURVINE_ENABLE_S3_GATEWAY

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


PYTHON="$(command -v python3 || command -v python)" || fail "python is required to fake RPC listeners"

# --- fixtures ---------------------------------------------------------------

setup_sandbox() {
  SANDBOX="$TMP_DIR/sandbox"
  # Start clean: a pid file or curvine-env.sh left by the previous scenario
  # would change what restart-all.sh decides to stop.
  rm -rf "$SANDBOX"
  mkdir -p "$SANDBOX/bin" "$SANDBOX/logs" "$SANDBOX/conf" "$SANDBOX/lib"
  CALLS_LOG="$SANDBOX/calls.log"
  : > "$CALLS_LOG"
  cp "$SCRIPT_UNDER_TEST" "$SANDBOX/bin/restart-all.sh"
  # restart-all.sh starts FUSE only when its binary is installed.
  printf '#!/usr/bin/env bash\n' > "$SANDBOX/lib/curvine-fuse"
  chmod +x "$SANDBOX/lib/curvine-fuse"
  for svc in master worker transfer fuse s3-gateway; do
    cat > "$SANDBOX/bin/curvine-$svc.sh" <<EOF
#!/usr/bin/env bash
echo "curvine-$svc.sh \$*" >> "$CALLS_LOG"
EOF
    chmod +x "$SANDBOX/bin/curvine-$svc.sh"
  done
}

write_conf() {
  # %b turns the \n escapes into real newlines; the awk parsers inside
  # restart-all.sh are line based.
  printf '%b\n' "$1" > "$SANDBOX/conf/curvine-cluster.toml"
}

# A background process whose command line mentions curvine, like an editor or
# tail on a log would. The old `pkill -9 -f "curvine"` killed it (and the
# probes); the pid-file based stops must leave it alone.
spawn_unrelated_process() {
  # exec -a puts the marker in argv[0]: that is what `ps -ef` reports and
  # what `pkill -f curvine` used to match.
  bash -c 'exec -a curvine-innocent-editor sleep 60' &
  UNRELATED_PID=$!
  PROBE_PIDS+=("$UNRELATED_PID")
}

spawn_service_probes() {
  local svc
  for svc in "$@"; do
    bash -c "exec -a curvine-$svc-probe sleep 60" &
    PROBE_PIDS+=("$!")
  done
}

# accept() loop on the RPC ports so nc -z / ss finds them listening.
spawn_listeners() {
  "$PYTHON" - "$@" <<'PYEOF' &
import socket, sys, time
socks = []
for p in (int(a) for a in sys.argv[1:]):
    s = socket.socket()
    s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    s.bind(("127.0.0.1", p))
    s.listen(16)
    socks.append(s)
end = time.time() + 120
while time.time() < end:
    for s in socks:
        s.settimeout(0.5)
        try:
            s.accept()
        except OSError:
            pass
PYEOF
  LISTENER_PID=$!
  PROBE_PIDS+=("$LISTENER_PID")
  sleep 1
}

# The stop section must come before the starts, in reverse start order
# (fuse, [transfer], worker, master) and with no transfer stop unless the
# config asks for the standalone transfer deployment.
assert_stop_sequence() {
  local expected=("$@")
  local actual=()
  # while-read instead of mapfile: mapfile needs bash 4+, macOS still ships 3.2
  local line
  while IFS= read -r line; do
    actual+=("$line")
  done < <(grep -F ' stop' "$CALLS_LOG" || true)
  [ "${#actual[@]}" = "${#expected[@]}" ] ||
    fail "expected ${#expected[@]} stop calls, got ${#actual[@]}: ${actual[*]:-none}"
  local i
  for i in "${!expected[@]}"; do
    [ "${actual[$i]}" = "${expected[$i]}" ] ||
      fail "stop #$((i + 1)) was '${actual[$i]}', want '${expected[$i]}'"
  done
}

# --- the old script must not pass these checks either -----------------------

if grep -qE '^[[:space:]]*pkill' "$SCRIPT_UNDER_TEST"; then
  fail "restart-all.sh still contains a pkill"
fi

# --- scenario 1: default embedded transfer -> fuse, worker, master ----------
# No [transfer] section at all: transfer runs inside the master, so no separate
# transfer process may be stopped or started.

setup_sandbox
write_conf '[master]
rpc_port = 18995
[worker]
rpc_port = 18997'
spawn_listeners 18995 18997
spawn_service_probes master worker
spawn_unrelated_process

CURVINE_CONF_FILE="$SANDBOX/conf/curvine-cluster.toml" bash "$SANDBOX/bin/restart-all.sh" \
  > "$SANDBOX/run.log" 2>&1 || fail "restart-all.sh exited non-zero, log: $(tail -5 "$SANDBOX/run.log")"

assert_stop_sequence "curvine-fuse.sh stop" "curvine-worker.sh stop" "curvine-master.sh stop"
grep -qF 'curvine-transfer.sh' "$CALLS_LOG" &&
  fail "transfer is embedded but a transfer process was managed"
kill -0 "$UNRELATED_PID" 2>/dev/null || fail "unrelated process mentioning curvine was killed"
grep -qF 'curvine-master.sh start' "$CALLS_LOG" || fail "master was not restarted"
grep -qF 'curvine-fuse.sh start' "$CALLS_LOG" || fail "fuse was not restarted"

# --- scenario 2: transfer.mode = standalone -> fuse, transfer, worker, master
# Distinct ports from scenario 1: scenario 1's listener is left running and
# SO_REUSEADDR cannot take a port away from an active listener, so reusing
# 18995/18997 would kill the scenario 2 listener on bind (18999 never opens).

setup_sandbox
write_conf '[master]
rpc_port = 18985
[worker]
rpc_port = 18987
[transfer]
mode = "standalone"
rpc_port = 18989'
spawn_listeners 18985 18987 18989
spawn_service_probes master worker transfer

CURVINE_CONF_FILE="$SANDBOX/conf/curvine-cluster.toml" bash "$SANDBOX/bin/restart-all.sh" \
  > "$SANDBOX/run.log" 2>&1 || fail "restart-all.sh exited non-zero, log: $(tail -5 "$SANDBOX/run.log")"

assert_stop_sequence "curvine-fuse.sh stop" "curvine-transfer.sh stop" "curvine-worker.sh stop" "curvine-master.sh stop"

# --- scenario 3: non-empty transfer.endpoints -> standalone -----------------
# endpoints imply standalone mode, so the dedicated process must be managed.

setup_sandbox
write_conf '[master]
rpc_port = 18975
[worker]
rpc_port = 18977
[transfer]
endpoints = ["transfer-01:19010"]
rpc_port = 18979'
spawn_listeners 18975 18977 18979
spawn_service_probes master worker transfer

CURVINE_CONF_FILE="$SANDBOX/conf/curvine-cluster.toml" bash "$SANDBOX/bin/restart-all.sh" \
  > "$SANDBOX/run.log" 2>&1 || fail "restart-all.sh exited non-zero, log: $(tail -5 "$SANDBOX/run.log")"

assert_stop_sequence "curvine-fuse.sh stop" "curvine-transfer.sh stop" "curvine-worker.sh stop" "curvine-master.sh stop"
grep -qF 'curvine-transfer.sh start' "$CALLS_LOG" || fail "standalone transfer was not started"

# --- scenario 4: empty endpoints and explicit embedded mode -> no transfer --

setup_sandbox
write_conf '[master]
rpc_port = 18965
[worker]
rpc_port = 18967
[transfer]
mode = "embedded"
endpoints = []
rpc_port = 18969'
spawn_listeners 18965 18967
spawn_service_probes master worker

CURVINE_CONF_FILE="$SANDBOX/conf/curvine-cluster.toml" bash "$SANDBOX/bin/restart-all.sh" \
  > "$SANDBOX/run.log" 2>&1 || fail "restart-all.sh exited non-zero, log: $(tail -5 "$SANDBOX/run.log")"

assert_stop_sequence "curvine-fuse.sh stop" "curvine-worker.sh stop" "curvine-master.sh stop"
grep -qF 'curvine-transfer.sh' "$CALLS_LOG" &&
  fail "embedded mode with empty endpoints still managed a transfer process"

# --- scenario 5: leftover standalone transfer.pid under embedded config -----
# The config now selects embedded mode, but a standalone transfer started by an
# earlier deployment is still running. Its pid file is enough to stop it; it
# must not be started again.

setup_sandbox
write_conf '[master]
rpc_port = 18955
[worker]
rpc_port = 18957
[transfer]
mode = "embedded"'
spawn_listeners 18955 18957
spawn_service_probes master worker transfer
echo 1 > "$SANDBOX/logs/transfer.pid"

CURVINE_LOG_DIR="$SANDBOX/logs" \
  CURVINE_CONF_FILE="$SANDBOX/conf/curvine-cluster.toml" bash "$SANDBOX/bin/restart-all.sh" \
  > "$SANDBOX/run.log" 2>&1 || fail "restart-all.sh exited non-zero, log: $(tail -5 "$SANDBOX/run.log")"

assert_stop_sequence "curvine-fuse.sh stop" "curvine-transfer.sh stop" "curvine-worker.sh stop" "curvine-master.sh stop"
grep -qF 'curvine-transfer.sh start' "$CALLS_LOG" &&
  fail "a leftover transfer pid file made the script start a standalone transfer"

# --- scenario 6: CURVINE_LOG_DIR set only in conf/curvine-env.sh -----------
# The launchers source conf/curvine-env.sh, so the pid files live in the
# directory it names. restart-all.sh must read the same file: here the leftover
# transfer.pid is only in that directory, and nothing is exported in the shell.

setup_sandbox
write_conf '[master]
rpc_port = 18945
[worker]
rpc_port = 18947
[transfer]
mode = "embedded"'
mkdir -p "$SANDBOX/env-logs"
echo 1 > "$SANDBOX/env-logs/transfer.pid"
cat > "$SANDBOX/conf/curvine-env.sh" <<EOF
export CURVINE_LOG_DIR=\${CURVINE_LOG_DIR:-$SANDBOX/env-logs}
export CURVINE_CONF_FILE=\${CURVINE_CONF_FILE:-$SANDBOX/conf/curvine-cluster.toml}
EOF
spawn_listeners 18945 18947
spawn_service_probes master worker transfer

env -u CURVINE_LOG_DIR -u CURVINE_CONF_FILE -u CURVINE_CONF_DIR bash "$SANDBOX/bin/restart-all.sh" \
  > "$SANDBOX/run.log" 2>&1 || fail "restart-all.sh exited non-zero, log: $(tail -5 "$SANDBOX/run.log")"

assert_stop_sequence "curvine-fuse.sh stop" "curvine-transfer.sh stop" "curvine-worker.sh stop" "curvine-master.sh stop"

# --- scenario 7: CURVINE_CONF_FILE set only in conf/curvine-env.sh ---------
# The config the launchers read selects a standalone transfer; the default
# conf/curvine-cluster.toml (embedded, other ports) must not be used.

setup_sandbox
write_conf '[master]
rpc_port = 18925
[worker]
rpc_port = 18927'
mkdir -p "$SANDBOX/alt-conf"
printf '%b\n' '[master]
rpc_port = 18935
[worker]
rpc_port = 18937
[transfer]
mode = "standalone"
rpc_port = 18939' > "$SANDBOX/alt-conf/cluster.toml"
cat > "$SANDBOX/conf/curvine-env.sh" <<EOF
export CURVINE_CONF_FILE=\${CURVINE_CONF_FILE:-$SANDBOX/alt-conf/cluster.toml}
EOF
spawn_listeners 18935 18937 18939
spawn_service_probes master worker transfer

env -u CURVINE_LOG_DIR -u CURVINE_CONF_FILE -u CURVINE_CONF_DIR bash "$SANDBOX/bin/restart-all.sh" \
  > "$SANDBOX/run.log" 2>&1 || fail "restart-all.sh exited non-zero, log: $(tail -5 "$SANDBOX/run.log")"

assert_stop_sequence "curvine-fuse.sh stop" "curvine-transfer.sh stop" "curvine-worker.sh stop" "curvine-master.sh stop"
grep -qF 'curvine-transfer.sh start' "$CALLS_LOG" ||
  fail "the config named in conf/curvine-env.sh selects a standalone transfer, but it was not started"

# --- scenario 8: CURVINE_ENABLE_S3_GATEWAY=1 in conf/curvine-env.sh ---------
# The gateway is stopped before worker and master and started after them, and
# its readiness is checked on [s3_gateway] web_port.

setup_sandbox
write_conf '[master]
rpc_port = 18915
[worker]
rpc_port = 18917
[s3_gateway]
web_port = 18919'
cat > "$SANDBOX/conf/curvine-env.sh" <<EOF
export CURVINE_CONF_FILE=\${CURVINE_CONF_FILE:-$SANDBOX/conf/curvine-cluster.toml}
export CURVINE_ENABLE_S3_GATEWAY=\${CURVINE_ENABLE_S3_GATEWAY:-1}
EOF
spawn_listeners 18915 18917 18919
spawn_service_probes master worker s3-gateway

env -u CURVINE_CONF_FILE bash "$SANDBOX/bin/restart-all.sh" \
  > "$SANDBOX/run.log" 2>&1 || fail "restart-all.sh exited non-zero, log: $(tail -5 "$SANDBOX/run.log")"

assert_stop_sequence "curvine-fuse.sh stop" "curvine-s3-gateway.sh stop" "curvine-worker.sh stop" "curvine-master.sh stop"
starts="$(grep -F ' start' "$CALLS_LOG" | tr '\n' ' ')"
[ "$starts" = "curvine-master.sh start curvine-worker.sh start curvine-s3-gateway.sh start curvine-fuse.sh start " ] ||
  fail "unexpected start order with the gateway enabled: $starts"

# --- scenario 9: flag off but a gateway pid file is present -----------------
# A gateway from an earlier deployment must be stopped, and not started again.

setup_sandbox
write_conf '[master]
rpc_port = 18905
[worker]
rpc_port = 18907'
echo 1 > "$SANDBOX/logs/s3-gateway.pid"
spawn_listeners 18905 18907
spawn_service_probes master worker

CURVINE_LOG_DIR="$SANDBOX/logs" \
  CURVINE_CONF_FILE="$SANDBOX/conf/curvine-cluster.toml" bash "$SANDBOX/bin/restart-all.sh" \
  > "$SANDBOX/run.log" 2>&1 || fail "restart-all.sh exited non-zero, log: $(tail -5 "$SANDBOX/run.log")"

assert_stop_sequence "curvine-fuse.sh stop" "curvine-s3-gateway.sh stop" "curvine-worker.sh stop" "curvine-master.sh stop"
grep -qF 'curvine-s3-gateway.sh start' "$CALLS_LOG" &&
  fail "the gateway was started although CURVINE_ENABLE_S3_GATEWAY is off"

# --- scenario 10: no FUSE binary installed ----------------------------------
# An S3-only installation must restart with exit status 0 and skip FUSE.

setup_sandbox
rm -f "$SANDBOX/lib/curvine-fuse"
write_conf '[master]
rpc_port = 18895
[worker]
rpc_port = 18897'
spawn_listeners 18895 18897
spawn_service_probes master worker

CURVINE_CONF_FILE="$SANDBOX/conf/curvine-cluster.toml" bash "$SANDBOX/bin/restart-all.sh" \
  > "$SANDBOX/run.log" 2>&1 || fail "restart-all.sh failed without a FUSE binary, log: $(tail -5 "$SANDBOX/run.log")"

grep -qF 'curvine-fuse.sh start' "$CALLS_LOG" && fail "fuse was started although lib/curvine-fuse is missing"
grep -qF 'Skipping fuse' "$SANDBOX/run.log" || fail "the skipped fuse start was not reported"
grep -qF 'curvine-s3-gateway.sh' "$CALLS_LOG" && fail "the gateway was managed with the flag off and no pid file"

# --- scenario 11: flag on, but curvine-s3-gateway.service is active --------
# The systemd gateway writes no pid file; a second instance would fail to bind
# its ports and fail the restart. The script leaves the gateway to systemd.

setup_sandbox
write_conf '[master]
rpc_port = 18885
[worker]
rpc_port = 18887'
spawn_listeners 18885 18887
spawn_service_probes master worker

FAKE_S3_GATEWAY_UNIT_ACTIVE=1 CURVINE_ENABLE_S3_GATEWAY=1 \
  CURVINE_CONF_FILE="$SANDBOX/conf/curvine-cluster.toml" bash "$SANDBOX/bin/restart-all.sh" \
  > "$SANDBOX/run.log" 2>&1 || fail "restart-all.sh failed next to a systemd gateway, log: $(tail -5 "$SANDBOX/run.log")"

grep -qF 'curvine-s3-gateway.sh' "$CALLS_LOG" && fail "the scripts managed a gateway that systemd runs"
grep -qF 'curvine-s3-gateway.service is active' "$SANDBOX/run.log" || fail "the skipped gateway was not reported"

echo "PASS: restart-all.sh stops only the managed services, in reverse start order"
