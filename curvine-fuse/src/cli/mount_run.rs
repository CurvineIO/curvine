// Copyright 2025 OPPO.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use crate::cli::FuseRuntimeArgs;
use crate::fs::CurvineFileSystem;
use crate::fuse_metrics::FuseMetrics;
use crate::session::reload_client_name;
use crate::session::FuseSession;
use crate::web_server::WebServer;
use curvine_config::FuseConf;
use curvine_core_error::CommonResult;
use curvine_error::FsError;
use curvine_fs_api::{FileSystem, Path};
use curvine_runtime::common::Logger;
use curvine_runtime::runtime::{AsyncRuntime, RpcRuntime};
use curvine_sys::SignalWatch;
use log::{info, warn};
use std::sync::Arc;

/// Runs the default mount command using the given CLI arguments.
pub fn run_mount(args: FuseRuntimeArgs) -> CommonResult<()> {
    unsafe {
        libc::signal(libc::SIGPIPE, libc::SIG_IGN);
    }

    let cluster_conf = args.get_conf()?;
    Logger::init(cluster_conf.fuse.log.clone());
    if let Some((window, attr_timeout)) = cluster_conf.fuse.meta_cache_window_exceeds_attr_timeout()
    {
        warn!(
            "fuse.meta_cache_timeout ({:?}) exceeds fuse.attr_timeout ({:?}): \
             user-side metadata may stay stale past the kernel's own cache window",
            window, attr_timeout
        );
    }
    if let Some(mode) = cluster_conf.fuse.state_dir_unsafe_mode() {
        warn!(
            "fuse.state_dir '{}' (mode {:o}) is writable by other users and has no sticky bit: \
             another user can delete or rename the hot-restart state file",
            cluster_conf.fuse.state_dir, mode
        );
    }
    info!("allocator: {}", curvine_alloc::allocator_type_name());
    info!("git version: {}", curvine_sys::version::GIT_VERSION);
    cluster_conf.print();

    let rt = Arc::new(AsyncRuntime::new(
        "curvine-fuse",
        cluster_conf.fuse.io_threads,
        cluster_conf.fuse.worker_threads,
    ));

    let fuse_rt = rt.clone();

    // A hot-reload successor adopts the previous process's client name, so
    // file locks and writers registered with the master under that name keep
    // matching after the reload (#2693). A fresh mount gets `None` and keeps a
    // generated UUID.
    let reload_client_name = reload_client_name();
    if let Some(name) = &reload_client_name {
        info!("mount: adopting reload client name {}", name);
    }

    rt.block_on(async move {
        // Install the termination and reload handlers before the master handshake
        // and before FuseSession::new, which for a hot-restart successor reopens
        // every persisted handle. Until those handlers exist the kernel applies the
        // default action, so a signal arriving here kills the only holder of the
        // /dev/fuse fd and leaves a dead mount behind. Signals delivered while the
        // session is still starting are buffered by the watch and handled in
        // FuseSession::run. Must stay inside block_on: the Tokio signal driver has
        // to exist before a signal stream can be created.
        //
        // Deferring them is deliberate. Aborting the startup on a signal instead
        // would drop the futures holding the FuseMnt values the restore reopened,
        // and Drop for FuseMnt unmounts the path, so the mount would be yanked out
        // from under its clients rather than handed over; only a failing umount2
        // and fusermount fallback leave it dead. Nothing escalates a startup that
        // hangs here for a reload the launcher did not drive: PID_FILE keeps the
        // dead predecessor, so launch-process.sh `stop` reports "no curvine-fuse to
        // stop" and neither its SIGTERM nor its SIGKILL escalation reaches the
        // successor. A launcher-driven reload rewrites that file, but only after its
        // own waitPid plus a sleep of 3 seconds, so it has the same gap until then.
        // Stopping a successor in either window needs `kill -9 <pid>` by hand.
        let signals = SignalWatch::install()?;

        let fs = CurvineFileSystem::new_with_client_name(
            cluster_conf,
            fuse_rt.clone(),
            reload_client_name,
        )?;
        let conf = fs.conf().clone();

        // Client-master version handshake: report this client's component_info
        // and cache the master's advertised version / protocol / capabilities.
        // A master without a compatibility contract is a legacy peer and is
        // never rejected; a failed handshake degrades to legacy assumptions
        // instead of blocking the mount.
        if let Err(e) = fs.fs().handshake().await {
            warn!("client-master handshake failed: {e}; continuing with legacy assumptions");
        }

        ensure_fs_path_exists(&fs, &conf).await?;

        let node_state = fs.state().clone();
        let web_port = conf.web_port;
        // Start metrics before session construction so Prometheus can observe
        // the lifecycle counter's zero baseline during startup.
        if conf.metrics_enabled {
            FuseMetrics::init_session_metrics();
        }
        match WebServer::bind(web_port).await {
            Ok(listener) => {
                fuse_rt.spawn(async move {
                    if let Err(e) = WebServer::serve(listener, node_state).await {
                        log::error!("Failed to start metrics server: {}", e);
                    }
                });
            }
            Err(e) => log::error!("Failed to start metrics server: {}", e),
        }

        let mut session = FuseSession::new(fuse_rt.clone(), fs, conf).await?;

        session.run(signals).await
    })?;

    Ok(())
}

async fn ensure_fs_path_exists(fs: &CurvineFileSystem, conf: &FuseConf) -> CommonResult<()> {
    let path = Path::from_str(&conf.fs_path)?;
    if path.is_root() || !path.is_cv() {
        return Ok(());
    }

    match fs.fs().get_status(&path).await {
        Ok(status) if status.is_dir => Ok(()),
        Ok(_) => Err(FsError::not_a_directory(path.full_path()).into()),
        Err(FsError::FileNotFound(_)) => {
            if conf.readonly {
                return Err(FsError::read_only(path.full_path()).into());
            }
            fs.fs().mkdir(&path, true).await?;
            info!("created missing FUSE fs-path {}", path.full_path());
            Ok(())
        }
        Err(e) => Err(e.into()),
    }
}
