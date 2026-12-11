#!/bin/bash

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

. "$(cd "`dirname "$0"`"; pwd)"/../conf/curvine-env.sh

SERVICE_NAME=$1
ACTION=$2
PARAMS=("${@:3}")

GRACEFULLY_TIMEOUT=15
RELOAD_LOCK_FILE=${CURVINE_HOME}/${SERVICE_NAME}.reload.lock
LOG_DIR=${CURVINE_LOG_DIR:-${CURVINE_HOME}/logs}
PID_FILE=${LOG_DIR}/${SERVICE_NAME}.pid
LEGACY_PID_FILE=${CURVINE_HOME}/${SERVICE_NAME}.pid
OUT_FILE=${LOG_DIR}/${SERVICE_NAME}.out

if [ -z "$CURVINE_CONF_FILE" ]; then
  export CURVINE_CONF_FILE=${CURVINE_CONF_DIR:-$CURVINE_HOME/conf}/curvine-cluster.toml
fi

if ! mkdir -p "${LOG_DIR}"; then
  echo "Failed to create Curvine log directory: ${LOG_DIR}" >&2
  exit 1
fi

# Upgrade compatibility: older versions kept the pid file directly under
# CURVINE_HOME. Move it so stop/status still see a running service.
if [ ! -f "${PID_FILE}" ] && [ -f "${LEGACY_PID_FILE}" ]; then
  mv "${LEGACY_PID_FILE}" "${PID_FILE}"
fi

cd "${CURVINE_HOME}"

has_fuse_conf_arg() {
  local arg
  for arg in "${PARAMS[@]}"; do
    case "${arg}" in
      --conf|--conf=*|-c|-c=*|-c?*)
        return 0
        ;;
    esac
  done
  return 1
}

check() {
  if [ -f "${PID_FILE}" ]; then
    local PID
    PID=$(cat "${PID_FILE}")
    # A pid file that survived a reboot or container restart can name a live
    # reused pid. Only a process that still runs this service blocks a start;
    # anything else is stale, exactly like the stop path treats it.
    if pid_is_safe "${PID}" && kill -0 "${PID}" > /dev/null 2>&1 && pid_runs_service "${PID}"; then
      echo "${SERVICE_NAME} running, pid=${PID}. Please execute stop first"
      exit 1
    fi
    rm -f "${PID_FILE}"
  fi
}

# Resolve the command line of SERVICE_NAME into SERVICE_CMD and the expected
# process name into SERVICE_PROC. Shared by the background "start" and the
# foreground "run" actions so both launch exactly the same command.
resolve_service_cmd() {
    if [[ "$SERVICE_NAME" = "worker" ]] || [[ "$SERVICE_NAME" = "master" ]] || [[ "$SERVICE_NAME" = "mds" ]] || [[ "$SERVICE_NAME" = "transfer" ]]; then
      SERVICE_PROC="curvine-server"
      SERVICE_CMD=("${CURVINE_HOME}/lib/curvine-server" --service "${SERVICE_NAME}" --conf "${CURVINE_CONF_FILE}")
    elif [[ "$SERVICE_NAME" = "s3-gateway" ]]; then
      SERVICE_PROC="curvine-s3-gateway"
      SERVICE_CMD=("${CURVINE_HOME}/lib/curvine-s3-gateway" "${PARAMS[@]}")
      if ! has_fuse_conf_arg; then
        SERVICE_CMD+=(--conf "${CURVINE_CONF_FILE}")
      fi
    elif [[ "$SERVICE_NAME" = "fuse" ]]; then
      SERVICE_PROC="curvine-fuse"
      SERVICE_CMD=("${CURVINE_HOME}/lib/curvine-fuse" "${PARAMS[@]}")
      if ! has_fuse_conf_arg; then
        SERVICE_CMD+=(--conf "${CURVINE_CONF_FILE}")
      fi
    else
      echo "Unknown service"
      exit
    fi
}

start() {
    check
    resolve_service_cmd

    nohup "${SERVICE_CMD[@]}" > "${OUT_FILE}" 2>&1 < /dev/null &

    NEW_PID=$!
    sleep 3

    # Linux keeps at most 15 characters of a process name (TASK_COMM_LEN), so
    # `ps -o comm` reports curvine-s3-gateway as curvine-s3-gate.
    if [[ $(ps -p "${NEW_PID}" -o comm=) =~ ${SERVICE_PROC:0:15} ]]; then
        echo "${NEW_PID}" > "${PID_FILE}"
        echo "${SERVICE_NAME} start success, pid=${NEW_PID}"
    else
      echo "${SERVICE_NAME} start failed; inspect ${OUT_FILE}" >&2
      tail -n 80 "${OUT_FILE}" >&2 || true
      return 1
    fi

    head "${OUT_FILE}"
}

# Run the service in the foreground for a supervisor such as systemd.
# exec replaces this shell, so the supervisor tracks the service process
# itself, delivers SIGTERM to it directly and receives its output on
# stdout/stderr. No PID file is written; the supervisor owns the lifecycle.
run_foreground() {
    resolve_service_cmd
    exec "${SERVICE_CMD[@]}"
}

# Whether pid may be signalled at all: an integer above 1. `kill -0` passes
# for 0 (our own process group) and a corrupted pid file must not carry such
# a value into kill.
pid_is_safe() {
  local pid=$1
  case "${pid}" in
    ''|*[!0-9]*) return 1 ;;
  esac
  [ "${pid}" -gt 1 ] || return 1
  return 0
}

# Process name of SERVICE_NAME as `ps -o comm` reports it on Linux (truncated
# to TASK_COMM_LEN). Derived from resolve_service_cmd so the service-to-binary
# mapping lives in one place. Empty for an unknown service, whose pid is not
# checked.
service_process_name() {
  case "${SERVICE_NAME}" in
    master|worker|mds|transfer|s3-gateway|fuse) ;;
    *) echo ""; return 0 ;;
  esac
  ( resolve_service_cmd; printf '%s\n' "${SERVICE_PROC}" )
}

# Whether pid still runs the service binary. A pid file that survived a
# reboot or container restart can name a reused pid; signalling it would hit
# an unrelated process. local-cluster.sh guards the force-kill path the same
# way (pid_is_service). When ps is unavailable, the name check is skipped.
pid_runs_service() {
  local pid=$1 expected comm
  if command -v ps > /dev/null 2>&1; then
    expected="$(service_process_name)"
    [ -n "${expected}" ] || return 0
    comm="$(ps -p "${pid}" -o comm= 2>/dev/null)"
    [[ "${comm}" == *"${expected:0:15}"* ]] || return 1
  fi
  return 0
}

waitPid() {
  PID=$1
  n=`expr ${GRACEFULLY_TIMEOUT} / 3`
  i=0
  while [ $i -le $n ]; do
     if kill -0 ${PID} > /dev/null 2>&1; then
       echo "`date +"%Y-%m-%d %H:%M:%S"` wait ${SERVICE_NAME} stop gracefully"
       sleep 3
      else
        break
     fi
     let i++
  done
}

stop() {
  if [ -f "${PID_FILE}" ]; then
    local PID
    PID=$(cat "${PID_FILE}")
    if ! pid_is_safe "$PID"; then
      echo "pid file ${PID_FILE} holds an invalid pid; removing it"
      rm -f "${PID_FILE}"
      return 0
    fi
    if kill -0 "$PID" > /dev/null 2>&1; then
      if ! pid_runs_service "$PID"; then
        echo "pid=${PID} in ${PID_FILE} no longer runs ${SERVICE_NAME}; dropping the stale pid file"
        rm -f "${PID_FILE}"
        return 0
      fi
      echo "stopping ${SERVICE_NAME}"

      kill "${PID}"
      waitPid "$PID";

      if kill -0 "$PID" > /dev/null 2>&1; then
        # The identity was proven before the wait; the pid may have exited
        # and been reused since. Re-check before the ungraceful signal.
        if pid_runs_service "$PID"; then
          echo "${SERVICE_NAME} did not stop gracefully after ${GRACEFULLY_TIMEOUT} seconds; sending SIGKILL"
          kill -9 "$PID"
        else
          echo "pid=${PID} exited during the graceful wait; not sending SIGKILL"
        fi
      else
        echo "${SERVICE_NAME} stop gracefully"
      fi
      rm -f "${PID_FILE}"
    elif [ -d "/proc/${PID}" ]; then
      echo "process pid=${PID} cannot be signalled; it may belong to another user. Please check permissions"
      exit 1
    else
      # The recorded process is gone: drop the stale file so status and the
      # cluster scripts stop reporting a service that is not there.
      echo "no ${SERVICE_NAME} to stop"
      rm -f "${PID_FILE}"
    fi
  else
    echo "Not found ${SERVICE_NAME} pid file"
  fi
}

reload() {
  # Prevent concurrent reload operations
  if [ -f "${RELOAD_LOCK_FILE}" ]; then
    local LOCK_PID=`cat ${RELOAD_LOCK_FILE} 2>/dev/null`
    if kill -0 $LOCK_PID > /dev/null 2>&1; then
      echo "reload already in progress (lock held by pid ${LOCK_PID})"
      exit 1
    else
      # Stale lock file, remove it
      rm -f "${RELOAD_LOCK_FILE}"
    fi
  fi
  
  # Create lock file
  echo $$ > "${RELOAD_LOCK_FILE}"
  trap 'rm -f "${RELOAD_LOCK_FILE}"' EXIT
  
  if [ -f "${PID_FILE}" ]; then
    local OLD_PID=`cat ${PID_FILE}`
    if ! pid_is_safe "$OLD_PID"; then
      echo "pid file ${PID_FILE} holds an invalid pid; dropping it and refusing to reload"
      rm -f "${PID_FILE}"
      exit 1
    fi
    if kill -0 $OLD_PID > /dev/null 2>&1; then
      if ! pid_runs_service "$OLD_PID"; then
        echo "pid=${OLD_PID} in ${PID_FILE} no longer runs ${SERVICE_NAME}; dropping the stale pid file and refusing to reload"
        rm -f "${PID_FILE}"
        exit 1
      fi
      echo "reloading ${SERVICE_NAME} (sending SIGUSR1 to pid ${OLD_PID})"
      kill -USR1 ${OLD_PID}
      if [ $? -ne 0 ]; then
        echo "failed to send reload signal to ${SERVICE_NAME}"
        exit 1
      fi
      
      echo "${SERVICE_NAME} reload signal sent successfully, waiting for old process to exit and new process to start..."

      # Wait for old process to exit (graceful shutdown)
      # Old process will persist state and spawn new process before exiting
      waitPid $OLD_PID
      
      # Wait a bit for new process to start
      sleep 3

      # Find new process - simple approach: find any running curvine-fuse process
      # Since old process has exited, any found process should be the new one
      # Take the last one as it's the newest process
      local NEW_PID=""
      if command -v pgrep > /dev/null 2>&1; then
        # Get all curvine-fuse PIDs, exclude old PID, take the last one (newest)
        NEW_PID=$(pgrep -f "curvine-fuse" 2>/dev/null | grep -v "^${OLD_PID}$" | tail -1)
      else
        NEW_PID=$(ps aux | grep "curvine-fuse" | awk '{print $2}' | grep -v "^${OLD_PID}$" | tail -1)
      fi
      
      # Verify and update PID file
      if [ -n "$NEW_PID" ] && kill -0 $NEW_PID > /dev/null 2>&1; then
        # Verify it's actually curvine-fuse
        if ps -p $NEW_PID -o comm= 2>/dev/null | grep -q "curvine-fuse"; then
          echo $NEW_PID > ${PID_FILE}
          echo "${SERVICE_NAME} reloaded successfully, new pid=${NEW_PID}"
          exit 0
        fi
      fi

      # If we get here, failed to find new process
      echo "error: could not find new ${SERVICE_NAME} process after ${max_retries} seconds"
      echo "please check ${SERVICE_NAME} status manually"
      exit 1
    else
      echo "${SERVICE_NAME} is not running (pid ${OLD_PID} not found)"
      exit 1
    fi
  else
    echo "Not found ${SERVICE_NAME} pid file"
    exit 1
  fi
}

run() {
case $1 in
    "start")
        start
        ;;
    "stop")
        stop
        ;;
    "restart")
        stop
        sleep 1
        start
        ;;
    "run")
        run_foreground
        ;;
    "reload")
        if [[ "$SERVICE_NAME" != "fuse" ]]; then
          echo "reload is only supported for fuse service, ${SERVICE_NAME} does not support reload"
          exit 1
        fi
        reload
        ;;
     *)
        if [[ "$SERVICE_NAME" = "fuse" ]]; then
          echo "Usage: [start|stop|restart|reload|run]"
        else
          echo "Usage: [start|stop|restart|run]"
        fi
        ;;
esac
}

run "${ACTION}"
