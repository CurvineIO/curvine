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

export CURVINE_HOME="$(cd "$(dirname "$0")"/..; pwd)"

LOCAL_HOSTNAME=localhost
LOCAL_IP=localhost

# master bound host name
export CURVINE_MASTER_HOSTNAME=${CURVINE_MASTER_HOSTNAME:-$LOCAL_HOSTNAME}

# worker bound host name
export CURVINE_WORKER_HOSTNAME=${CURVINE_WORKER_HOSTNAME:-$LOCAL_IP}

# The client server hostname is used to determine whether the worker and client are on the same machine.
export CURVINE_CLIENT_HOSTNAME=${CURVINE_CLIENT_HOSTNAME:-$LOCAL_IP}

export ORPC_BIND_HOSTNAME=0.0.0.0

# Configuration directory for curvine-cluster.toml. Can be overridden to
# place the cluster configuration outside CURVINE_HOME, e.g. when the
# installation directory is replaced on upgrade. This file itself always
# comes from the installation so it stays in sync with the launchers.
export CURVINE_CONF_DIR=${CURVINE_CONF_DIR:-$CURVINE_HOME/conf}

export CURVINE_CONF_FILE=${CURVINE_CONF_FILE:-$CURVINE_CONF_DIR/curvine-cluster.toml}

# Directory for service stdout files (*.out) and pid files. The internal log
# files of each service are controlled by log_dir in curvine-cluster.toml.
export CURVINE_LOG_DIR=${CURVINE_LOG_DIR:-$CURVINE_HOME/logs}

# Whether local-cluster.sh and restart-all.sh manage the S3 gateway. Off by
# default: the gateway is an optional process, and CI starts a bare master plus
# worker. Installations that want it in the cluster lifecycle set this to 1 in
# this file or in the environment. A gateway that is already running is always
# stopped, even with the flag off, so it cannot be left behind.
export CURVINE_ENABLE_S3_GATEWAY=${CURVINE_ENABLE_S3_GATEWAY:-0}

# COSN mounts create an embedded libhdfs JVM inside every Curvine process that
# opens one (worker, transfer, or a fuse client built with --ufs cosn).
# Without this, HotSpot caps its heap at 1/4 of physical RAM and that committed
# heap stays resident after a load. Uncomment to size it explicitly; keep at
# least 4g for concurrent 8 MiB preads and restart the worker, transfer, and
# fuse client processes after changing it. See
# crates/adapters/curvine-ufs-cosn/README.md, "Embedded libhdfs JVM".
# export LIBHDFS_OPTS="-Xmx4g -XX:MaxMetaspaceSize=512m"
