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

# local-cluster.sh -Used to start a stand-alone Curvine cluster locally
# Support start, stop, restart, status operations

# Get the absolute path to the directory where the script is located
BIN_DIR="$(cd "`dirname "$0"`"; pwd)"
CURVINE_HOME="$(cd "$BIN_DIR/.."; pwd)"

# Loading environment variables
. "$CURVINE_HOME/conf/curvine-env.sh"

# Define the service list
SERVICES=("master" "worker")

# Define log directory
LOG_DIR="${CURVINE_LOG_DIR:-$CURVINE_HOME/logs}"
mkdir -p "$LOG_DIR"

# Upgrade compatibility: older versions kept pid files directly under
# CURVINE_HOME. Move them into LOG_DIR so stop/status keep working.
for f in "$CURVINE_HOME"/*.pid; do
  [ -f "$f" ] || continue
  mv "$f" "$LOG_DIR/"
done

# Define color
GREEN="\033[0;32m"
YELLOW="\033[0;33m"
RED="\033[0;31m"
NC="\033[0m" # No Color

# Print a message with color
print_info() {
    echo -e "${GREEN}[INFO]${NC} $1"
}

print_warn() {
    echo -e "${YELLOW}[WARN]${NC} $1"
}

print_error() {
    echo -e "${RED}[ERROR]${NC} $1"
}

# Check service status
check_service_status() {
    local service=$1
    local pid_file="$LOG_DIR/${service}.pid"
    
    if [ -f "$pid_file" ]; then
        local pid=$(cat "$pid_file")
        if pid_is_service "$service" "$pid"; then
            echo "$service is running (PID: $pid)"
            return 0
        else
            if pid_unsignalable "$pid"; then
                echo "$service is not verifiable (PID $pid is alive but cannot be signalled; it may belong to another user)"
            else
                echo "$service is not running (stale PID file exists)"
            fi
            return 1
        fi
    else
        echo "$service is not running"
        return 1
    fi
}

read_rpc_port() {
    local section=$1
    local default_port=$2
    local conf_file="${CURVINE_CONF_FILE:-${CURVINE_CONF_DIR:-$CURVINE_HOME/conf}/curvine-cluster.toml}"

    if [ ! -f "$conf_file" ]; then
        echo "$default_port"
        return
    fi

    awk -v section="[$section]" -v default_port="$default_port" '
        /^[[:space:]]*\[/ {
            line = $0
            sub(/[[:space:]]*#.*/, "", line)
            gsub(/[[:space:]]/, "", line)
            in_section = (line == section)
        }
        in_section && /^[[:space:]]*rpc_port[[:space:]]*=/ {
            line = $0
            sub(/[[:space:]]*#.*/, "", line)
            sub(/^[^=]*=/, "", line)
            gsub(/[[:space:]"]/, "", line)
            if (line != "") {
                print line
                found = 1
                exit
            }
        }
        END {
            if (!found) {
                print default_port
            }
        }
    ' "$conf_file"
}

wait_service_ready() {
    local service=$1
    local port=$2
    local timeout=${3:-60}
    local elapsed=0
    local pid_file="$LOG_DIR/${service}.pid"

    print_info "Waiting for $service RPC port $port to become ready..."
    while [ $elapsed -lt $timeout ]; do
        if [ -f "$pid_file" ]; then
            local pid=$(cat "$pid_file")
            if ! pid_is_service "$service" "$pid"; then
                print_error "$service exited before RPC port $port became ready"
                tail -80 "$LOG_DIR/${service}.out" 2>/dev/null || true
                return 1
            fi
        fi

        if command -v nc >/dev/null 2>&1; then
            if nc -z 127.0.0.1 "$port" >/dev/null 2>&1; then
                print_info "$service RPC port $port is ready"
                return 0
            fi
        elif command -v ss >/dev/null 2>&1; then
            if ss -ltn "( sport = :$port )" | grep -q ":$port"; then
                print_info "$service RPC port $port is ready"
                return 0
            fi
        else
            print_warn "Neither nc nor ss is available; only process start was verified"
            return 0
        fi

        sleep 1
        elapsed=$((elapsed + 1))
    done

    print_error "$service RPC port $port was not ready after ${timeout}s"
    tail -80 "$LOG_DIR/${service}.out" 2>/dev/null || true
    return 1
}

# Print a scalar `key = value` from the given [section] with whitespace and
# quotes stripped, or default_value when the key (or the file) is absent.
read_str() {
    local section=$1
    local key=$2
    local default_value=$3
    local conf_file="${CURVINE_CONF_FILE:-${CURVINE_CONF_DIR:-$CURVINE_HOME/conf}/curvine-cluster.toml}"

    if [ ! -f "$conf_file" ]; then
        echo "$default_value"
        return
    fi

    awk -v section="[$section]" -v key="$key" -v default_value="$default_value" '
        /^[[:space:]]*\[/ {
            line = $0
            sub(/[[:space:]]*#.*/, "", line)
            gsub(/[[:space:]]/, "", line)
            in_section = (line == section)
        }
        in_section {
            line = $0
            sub(/[[:space:]]*#.*/, "", line)
            gsub(/[[:space:]\"]/, "", line)
            if (line ~ "^" key "=") {
                sub(/^[^=]*=/, "", line)
                print line
                found = 1
                exit
            }
        }
        END {
            if (!found) {
                print default_value
            }
        }
    ' "$conf_file"
}

# The transfer service runs embedded inside the master by default and needs no
# extra process. Only the standalone deployment gets one, selected either
# explicitly with `transfer.mode = "standalone"` or implicitly by a non-empty
# `transfer.endpoints` list.
transfer_standalone() {
    local mode endpoints

    mode="$(read_str "transfer" "mode" "")"
    if [ "$mode" = "standalone" ]; then
        return 0
    fi

    endpoints="$(read_str "transfer" "endpoints" "")"
    if [ -z "$endpoints" ] || [ "$endpoints" = "[]" ]; then
        return 1
    fi

    return 0
}

# The gateway is optional and not part of the bare master+worker cluster that CI
# starts, so it joins the lifecycle only when the operator asks for it.
s3_gateway_enabled() {
    case "$(printf '%s' "${CURVINE_ENABLE_S3_GATEWAY:-0}" | tr '[:upper:]' '[:lower:]')" in
        1|true|yes|on) return 0 ;;
        *) return 1 ;;
    esac
}

# A gateway run by curvine-s3-gateway.service writes no pid file, so these
# scripts cannot see it, and a second instance started next to it cannot bind
# its ports. Use either the unit or CURVINE_ENABLE_S3_GATEWAY on a host.
s3_gateway_under_systemd() {
    command -v systemctl > /dev/null 2>&1 &&
        systemctl is-active --quiet curvine-s3-gateway.service 2>/dev/null
}

active_services() {
    local services=("${SERVICES[@]}")
    if transfer_standalone || [ -f "$LOG_DIR/transfer.pid" ]; then
        services+=("transfer")
    fi
    # A gateway that is already running is always managed, even with the flag
    # off, so stop/status never lose track of it. One under systemd is not ours.
    if { s3_gateway_enabled && ! s3_gateway_under_systemd; } || [ -f "$LOG_DIR/s3-gateway.pid" ]; then
        services+=("s3-gateway")
    fi
    echo "${services[@]}"
}

# Start all services
start_all() {
    print_info "Starting Curvine local cluster..."
    
    # Check if there is already a service running
    local running=false
    for service in $(active_services); do
        if [ -f "$LOG_DIR/${service}.pid" ]; then
            local pid=$(cat "$LOG_DIR/${service}.pid")
            if pid_is_service "$service" "$pid"; then
                print_warn "$service is already running (PID: $pid)"
                running=true
            else
                print_warn "$LOG_DIR/${service}.pid does not name a running $service process (PID: $pid); ignoring it"
            fi
        fi
    done
    
    if [ "$running" = true ] && [ "$1" != "force" ]; then
        print_error "Some services are already running. Use 'restart' or 'start force' to restart them."
        return 1
    fi
    
    local master_port=$(read_rpc_port "master" 8995)
    local worker_port=$(read_rpc_port "worker" 8997)
    local transfer_port=$(read_rpc_port "transfer" 9010)

    print_info "Starting master..."
    "$BIN_DIR/curvine-master.sh" start
    wait_service_ready "master" "$master_port" 180 || return 1

    print_info "Starting worker..."
    "$BIN_DIR/curvine-worker.sh" start
    wait_service_ready "worker" "$worker_port" 60 || return 1

    if transfer_standalone; then
        print_info "Starting transfer..."
        "$BIN_DIR/curvine-transfer.sh" start
        wait_service_ready "transfer" "$transfer_port" 60 || return 1
    fi

    if s3_gateway_enabled && s3_gateway_under_systemd; then
        print_warn "Skipping s3-gateway: curvine-s3-gateway.service is active, manage it with systemctl"
    elif s3_gateway_enabled; then
        local s3_gateway_port=$(read_str "s3_gateway" "web_port" 9005)
        print_info "Starting s3-gateway..."
        "$BIN_DIR/curvine-s3-gateway.sh" start || return 1
        wait_service_ready "s3-gateway" "$s3_gateway_port" 60 || return 1
    fi
    
    print_info "All services started. Use 'status' to check cluster status."
}

# Process name of a service as launch-process.sh starts it.
service_process_name() {
    case "$1" in
        master|worker|mds|transfer) echo "curvine-server" ;;
        s3-gateway) echo "curvine-s3-gateway" ;;
        fuse) echo "curvine-fuse" ;;
        *) echo "" ;;
    esac
}

# Whether the PID recorded for a service may be treated as a live instance of
# it. It must be an integer above 1 (`kill -0 0` signals our own process group,
# `kill -0 -1` every process we own), it must be alive, and when ps is
# available it must still run the service's binary: a pid file left from before
# a reboot or a container restart can name a reused PID. Without ps (minimal
# images) the name check is skipped.
pid_is_service() {
    local service=$1 pid=$2 expected comm
    case "$pid" in
        ''|*[!0-9]*) return 1 ;;
    esac
    [ "$pid" -gt 1 ] || return 1
    kill -0 "$pid" > /dev/null 2>&1 || return 1
    if command -v ps > /dev/null 2>&1; then
        expected="$(service_process_name "$service")"
        [ -n "$expected" ] || return 1
        comm="$(ps -p "$pid" -o comm= 2>/dev/null)"
        # Linux keeps at most 15 characters of a process name.
        [[ "$comm" == *"${expected:0:15}"* ]] || return 1
    fi
    return 0
}

# Whether the PID is a live process this user cannot signal (EPERM). kill -0
# fails both for a process that is gone and for one owned by another user, and
# only the second means "still running": a stop path that reads the failure as
# stale would report success while the process survives. The launcher this
# script delegates to already fails on that case explicitly, so stop fails the
# same way. /proc is the existence probe on Linux; elsewhere ps is the only
# one left.
pid_unsignalable() {
    local pid=$1
    case "$pid" in
        ''|*[!0-9]*) return 1 ;;
    esac
    [ "$pid" -gt 0 ] || return 1
    kill -0 "$pid" > /dev/null 2>&1 && return 1
    if [ -d "/proc/${pid}" ]; then
        return 0
    fi
    if command -v ps > /dev/null 2>&1; then
        ps -p "$pid" -o pid= > /dev/null 2>&1 && return 0
    fi
    return 1
}

# Stop all services
stop_all() {
    print_info "Stopping Curvine local cluster..."
    
    # Stop service in reverse order
    local services=($(active_services))
    local unsignalable=false
    for (( idx=${#services[@]}-1 ; idx>=0 ; idx--)) ; do
        service="${services[idx]}"
        print_info "Stopping $service..."
        local pid_file="$LOG_DIR/${service}.pid"
        local recorded=""
        [ -f "$pid_file" ] && recorded="$(cat "$pid_file")"
        # The service launcher's own stop deletes a pid file it cannot verify
        # as stale. Handing it a file this script is about to keep would make
        # the promise in the verification loop below hold only until the
        # delegation: skip it for exactly those files and let the loop report
        # them itself. A file that names a live process we cannot signal is
        # not stale either - the launcher would exit 1 on it, and no one here
        # can stop it - so it is reported and fails the stop.
        if [ -f "$pid_file" ] && ! pid_is_service "$service" "$recorded"; then
            if pid_unsignalable "$recorded"; then
                print_warn "$pid_file names PID $recorded, which is alive but cannot be signalled (it may belong to another user); not asking the launcher to stop it"
                unsignalable=true
            else
                print_warn "$pid_file does not name a running $service process (PID: $recorded); not asking the launcher to stop it"
            fi
        else
            "$BIN_DIR/curvine-${service}.sh" stop
        fi
        sleep 1
    done
    
    # Check if any service is still running
    local still_running=false
    for service in "${services[@]}"; do
        local pid_file="$LOG_DIR/${service}.pid"
        if [ -f "$pid_file" ]; then
            local pid=$(cat "$pid_file")
            if pid_is_service "$service" "$pid"; then
                print_warn "$service is still running (PID: $pid)"
                still_running=true
            elif pid_unsignalable "$pid"; then
                print_warn "$service (PID: $pid) is running but cannot be signalled; it may belong to another user. Please check permissions"
                unsignalable=true
            else
                # A file that names no running service is left in place: it is
                # the marker `status` keys its stale hint on, and the next start
                # warns about it and replaces it. Deleting it here would be the
                # one command that silently drops it - which is why the loop
                # above never delegates such a file to the launcher.
                print_warn "$pid_file does not name a running $service process (PID: $pid); leaving it in place"
            fi
        fi
    done
    
    if [ "$still_running" = true ] && [ "$1" = "force" ]; then
        print_warn "Force killing services that ignored the graceful stop..."
        # Signal only the PIDs these services recorded. Matching on the command
        # line instead (`pkill -f curvine`) also kills an editor open in a
        # curvine checkout, a `tail` on a log, or another deployment on the
        # same host.
        for service in "${services[@]}"; do
            local pid_file="$LOG_DIR/${service}.pid"
            [ -f "$pid_file" ] || continue
            local pid=$(cat "$pid_file")
            if pid_is_service "$service" "$pid"; then
                kill -9 "$pid" > /dev/null 2>&1
                print_warn "killed $service (PID: $pid)"
                rm -f "$pid_file"
            fi
        done
    fi
    
    if [ "$unsignalable" = true ]; then
        print_error "Some services could not be stopped: their pid files name live processes this user cannot signal (another user may own them)."
        return 1
    fi

    print_info "All services stopped."
}

# Restart all services
restart_all() {
    print_info "Restarting Curvine local cluster..."
    # A stop that cannot signal a recorded process leaves a service running;
    # starting on top of it would only collide on its ports.
    stop_all "$1" || return 1
    sleep 3
    start_all "force"
}

# Show all service status
show_status() {
    print_info "Curvine local cluster status:"
    echo "-----------------------------------"
    local services=($(active_services))
    
    local all_running=true
    for service in "${services[@]}"; do
        echo -n "$service: "
        if ! check_service_status "$service"; then
            all_running=false
        fi
    done
    
    echo "-----------------------------------"
    if [ "$all_running" = true ]; then
        print_info "Cluster is fully operational."
    else
        print_warn "Some services are not running."
    fi
}

# Show Help
show_usage() {
echo "Usage: $0 [start|stop|restart|status] [force]"
    echo ""
    echo "Commands:"
    echo "  start   - Start the Curvine local cluster"
    echo "  stop    - Stop the Curvine local cluster"
    echo "  restart - Restart the Curvine local cluster"
    echo "  status  - Show status of all services"
    echo ""
    echo "Options:"
    echo "  force   - Force operation (kill processes if needed)"
}

# Main function
main() {
    local command=$1
    local option=$2
    
    case "$command" in
        "start")
            start_all "$option"
            ;;
        "stop")
            stop_all "$option"
            ;;
        "restart")
            restart_all "$option"
            ;;
        "status")
            show_status
            ;;
        *)
            show_usage
            ;;
    esac
}

# Execute the main function
main "$@"
