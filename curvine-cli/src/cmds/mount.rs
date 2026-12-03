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

use crate::util::*;
use clap::Parser;
use curvine_core_error::{err_box, CommonResult};
use curvine_error::{ErrorKind, FsError};
use curvine_fs_api::{FileSystem, Path};
use curvine_model::ProtoUtils;
use curvine_model::{
    is_sensitive_config_key, plan_resync, resync_ufs_start, AccessMode, FileStatus, ListOptions,
    MountInfo, MountOptions, Provider, ResyncAction, StorageType, TtlAction, WriteType,
    MOUNT_RESYNC_CAPABILITY,
};
use curvine_proto::display::{
    access_mode_to_str, provider_to_str, storage_type_to_str, ttl_action_to_str, write_type_to_str,
};
use curvine_runtime::common::{ByteUnit, DurationUnit};
use curvine_unified_fs::{UfsFileSystem, UnifiedFileSystem};
use futures::StreamExt;
use std::collections::{HashMap, VecDeque};
use std::fmt::Write as _;
use std::io::{self, Write};
use std::time::{Duration, Instant};

#[derive(Parser, Debug)]
pub struct MountCommand {
    /// UFS path to mount
    #[arg(default_value = "")]
    ufs_path: String,

    /// Curvine path to mount to
    #[arg(default_value = "")]
    cv_path: String,

    #[arg(short, long)]
    config: Vec<String>,

    /// Update the mount point config if it already exists
    #[arg(long, default_value_t = false)]
    update: bool,

    /// Check that cv_path and ufs_path are consistent
    #[arg(long = "check-path-consist", default_value_t = true, action = clap::ArgAction::Set)]
    check_path_consist: bool,

    /// When reading, verify cache against UFS (mtime and len).
    ///
    /// Bare `--read-verify-ufs` means true; disable it with `--read-verify-ufs=false`
    /// (the `=` is required so a following path is never taken as the value).
    /// Omitted when used with --update, where the stored setting is kept.
    #[arg(
        long = "read-verify-ufs",
        num_args = 0..=1,
        require_equals = true,
        default_missing_value = "true"
    )]
    read_verify_ufs: Option<bool>,

    /// Lifetime of cached data, such as 1h or 7d. 0 means cached data never expires.
    /// Independent of --auto-cache. Default for new mounts: 7d. Omitted when used with --update.
    #[arg(long)]
    ttl_ms: Option<String>,

    #[arg(long)]
    replicas: Option<i32>,

    #[arg(long)]
    block_size: Option<String>,

    #[arg(short, long)]
    storage_type: Option<String>,

    #[arg(
        long,
        default_value = "fs_mode",
        help = "Write type: cache_mode, fs_mode"
    )]
    write_type: String,

    #[arg(
        long,
        help = "UFS provider: auto, oss-hdfs, opendal, cosn. Controls which implementation to use for the given scheme."
    )]
    provider: Option<String>,

    #[arg(
        long,
        help = "Whether to automatically submit a cache job on cache miss or invalid cache. Independent of --ttl-ms. Values: true, false. Default for new mounts: true."
    )]
    auto_cache: Option<bool>,

    #[arg(
        long,
        help = "Access mode for cache_mode mounts: read_only, read_write. Default for new mounts: read_only."
    )]
    access_mode: Option<String>,

    #[arg(
        long = "write-cache",
        help = "Whether cache_mode read_write writes should also mirror sequential create/overwrite data to Curvine. Values: true, false. Default for new mounts: false. Omitted when used with --update."
    )]
    write_cache: Option<bool>,

    #[arg(long, default_value_t = false)]
    check: bool,

    /// Skip the UFS reachability probe performed before mounting.
    ///
    /// A `role`/`auto` S3 mount resolves its credential from the runtime environment of every
    /// participant, which the host running `cv mount` usually does not have. Use this flag when the
    /// mount identity only exists on the cluster side; UFS access failures then surface on the
    /// first data access instead of at mount time.
    #[arg(long = "skip-ufs-probe", default_value_t = false)]
    skip_ufs_probe: bool,

    /// Perform a dry run: scan and report differences without create/delete/set_attr changes.
    #[arg(long, default_value_t = false)]
    dry_run: bool,

    /// Show the full effective configuration of the mount point that contains the given
    /// Curvine path, including every `-c` property stored on the master. Mutually exclusive
    /// with the mount/resync positional paths and --update.
    #[arg(long, conflicts_with_all = ["ufs_path", "cv_path", "update"])]
    info: Option<String>,

    #[arg(long, default_value_t = false)]
    verbose: bool,
}

#[derive(Default)]
struct ResyncStats {
    scanned: usize,
    skip_same_mtime: usize,
    skip_ufs_time_zero: usize,
    skip_writing: usize,
    skip_existing: usize,
    recreated: usize,
    conflicts: usize,
    failed: usize,
}

struct ResyncProgress {
    label: String,
    start: Instant,
    last_print: Instant,
    interval: Duration,
}

impl ResyncProgress {
    fn new(label: impl Into<String>) -> Self {
        let now = Instant::now();
        Self {
            label: label.into(),
            start: now,
            last_print: now.checked_sub(Duration::from_millis(500)).unwrap_or(now),
            interval: Duration::from_millis(500),
        }
    }

    fn tick(&mut self, stats: &ResyncStats, pending_dirs: usize) {
        let now = Instant::now();
        if now.duration_since(self.last_print) < self.interval {
            return;
        }
        self.last_print = now;
        self.render(stats, pending_dirs, false);
    }

    fn finish(&mut self, stats: &ResyncStats) {
        self.render(stats, 0, true);
    }

    fn render(&self, stats: &ResyncStats, pending_dirs: usize, done: bool) {
        let elapsed = self.start.elapsed().as_secs_f32();
        let status = if done { "done" } else { "running" };
        eprint!(
            "\r[resync:{}] status={} elapsed={:.1}s scanned={} recreated={} skipped={} failed={} pending_dirs={}",
            self.label,
            status,
            elapsed,
            stats.scanned,
            stats.recreated,
            stats.skip_same_mtime
                + stats.skip_ufs_time_zero
                + stats.skip_writing
                + stats.skip_existing,
            stats.failed,
            pending_dirs
        );
        let _ = io::stderr().flush();
        if done {
            eprintln!();
        }
    }
}

fn print_resync_summary(stats: &ResyncStats) {
    println!(
        "resync summary: scanned={}, skip_same_mtime={}, skip_ufs_time_zero={}, \
         skip_writing={}, skip_existing={}, recreated={}, conflicts={}, failed={}",
        stats.scanned,
        stats.skip_same_mtime,
        stats.skip_ufs_time_zero,
        stats.skip_writing,
        stats.skip_existing,
        stats.recreated,
        stats.conflicts,
        stats.failed
    );
}

/// Whether the master serving this call advertises the metadata-only rewrite.
/// Rechecked per rewrite because a client retry can land on another leader.
async fn master_supports_rewrite(fs: &UnifiedFileSystem) -> CommonResult<bool> {
    Ok(fs
        .fs_client()
        .handshake()
        .await?
        .capabilities()
        .iter()
        .any(|capability| capability == MOUNT_RESYNC_CAPABILITY))
}

/// Whether the parent listing has an object at exactly `path` (not a directory
/// entry). `stat` resolves the extensionless `name` + `name/` ambiguity in
/// favour of the directory.
async fn ufs_has_exact_object(ufs: &UfsFileSystem, path: &Path) -> CommonResult<bool> {
    let parent = match path.parent() {
        Ok(Some(parent)) => parent,
        _ => return Ok(false),
    };
    let mut stream = match ufs.list_stream(&parent, ListOptions::default()).await {
        Ok(stream) => stream,
        Err(_) => {
            return Ok(ufs
                .list_status(&parent)
                .await?
                .into_iter()
                .any(|entry| !entry.is_dir && entry.path == path.full_path()));
        }
    };
    while let Some(entry) = stream.next().await {
        let entry = entry?;
        if !entry.is_dir && entry.path == path.full_path() {
            return Ok(true);
        }
    }
    Ok(false)
}

/// Whether an object-store prefix has children.
///
/// `known_file` is set when `get_status` already said the path is an object:
/// listing a file is an error on some backends, which means "no children".
/// Without it (a prefix with no stat-able directory object), a backend without
/// `list_stream` falls back to a full listing, which the walk would pay anyway.
async fn ufs_path_has_children(
    ufs: &UfsFileSystem,
    path: &Path,
    known_file: bool,
) -> CommonResult<bool> {
    match ufs.list_stream(path, ListOptions::default()).await {
        Ok(mut stream) => match stream.next().await {
            Some(Ok(_)) => Ok(true),
            Some(Err(err)) => Err(err.into()),
            None => Ok(false),
        },
        Err(_) if known_file => Ok(false),
        Err(_) => Ok(!ufs.list_status(path).await?.is_empty()),
    }
}

fn is_cv_dir_missing(err: &FsError) -> bool {
    matches!(err.kind(), ErrorKind::FileNotFound | ErrorKind::Expired)
}

impl MountCommand {
    pub async fn execute(&self, fs: UnifiedFileSystem) -> CommonResult<()> {
        if self.ufs_path.trim() == "resync" {
            return self.execute_resync(fs).await;
        }

        // Show the full configuration of a single mount point.
        if let Some(path) = self.info.as_deref() {
            return self.execute_info(fs, path).await;
        }

        // If no path argument is given, all mount points are listed.
        if self.ufs_path.trim().is_empty() && self.cv_path.trim().is_empty() {
            let rep = handle_rpc_result(fs.fs_client().get_mount_table()).await;
            if self.check {
                if rep.mount_table.is_empty() {
                    println!("Mount Table: (empty)");
                    return Ok(());
                }
                let mut status = vec![];
                let mut max_len = 8;
                for mnt_proto in &rep.mount_table {
                    let mnt = ProtoUtils::mount_info_from_pb(mnt_proto.clone());
                    let ufs_path = Path::from_str(&mnt.ufs_path)?;
                    max_len = max_len.max(ufs_path.to_string().len());
                    max_len = max_len.max(mnt.cv_path.len());
                    max_len = max_len.max(mnt.mount_id.to_string().len());
                    let res = UfsFileSystem::new(&ufs_path, mnt.properties.clone(), mnt.provider);
                    match res {
                        Err(_) => status.push("Invalid"),
                        Ok(ufs) => {
                            if (ufs.list_status(&ufs_path).await).is_err() {
                                status.push("Invalid");
                            } else {
                                status.push("Valid");
                            }
                        }
                    }
                }
                max_len += 2;
                let separator = format!("{:-<1$}", "", max_len * 4 + 9);
                println!("Mount Table:");
                println!("{}", separator);
                println!(
                    "| {:<width$}| {:<width$}| {:<width$}| {:<width$}|",
                    "ID",
                    "CV Path",
                    "UFS Path",
                    "Status",
                    width = max_len
                );
                println!("{}", separator);
                for mnt in &rep.mount_table {
                    let ufs_path = Path::from_str(&mnt.ufs_path)?;
                    println!(
                        "| {:<width$}| {:<width$}| {:<width$}| {:<width$}|",
                        mnt.mount_id.to_string(),
                        mnt.cv_path,
                        ufs_path.to_string(),
                        status.remove(0),
                        width = max_len
                    );
                    println!("{}", separator);
                }
                println!("Total mount points: {}", rep.mount_table.len());
                return Ok(());
            }
            println!("{}", rep);
            return Ok(());
        }

        if self.cv_path.trim().is_empty() {
            eprintln!("Error: Curvine Path cannot be empty");
            std::process::exit(1);
        }

        if self.ufs_path.trim().is_empty() {
            eprintln!("Error: UFS Path cannot be empty");
            std::process::exit(1);
        }

        println!("Ufs path: {}", self.ufs_path);
        println!("Curvine path: {}", self.cv_path);

        let mut configs = match self.get_config_map() {
            Ok(configs) => configs,
            Err(e) => {
                eprintln!("Error: Invalid config format: {}", e);
                std::process::exit(1);
            }
        };

        if let Some(scheme) = extract_scheme(&self.ufs_path) {
            if scheme == "s3" {
                enrich_s3_configs(&self.ufs_path, &mut configs);
            } else if scheme == "hdfs" {
                enrich_hdfs_configs(&self.ufs_path, &mut configs);
            }
        }

        // Check Kerberos configuration for HDFS
        let kerberos_present = configs.keys().any(|k| k.starts_with("hdfs.kerberos."));
        if kerberos_present {
            let has_ccache = configs.contains_key("hdfs.kerberos.ccache");
            let env_ccache = std::env::var("KRB5CCNAME").is_ok();

            if !has_ccache && !env_ccache {
                eprintln!(
                    "Warning: Kerberos configuration detected but no ticket cache specified."
                );
                eprintln!(
                    "  Please provide 'hdfs.kerberos.ccache' via --config or set KRB5CCNAME environment variable."
                );
                eprintln!(
                    "  You can generate a ticket cache using: kinit -kt /path/to/keytab principal@REALM"
                );
                eprintln!();
            }
        }

        let validation_result = validate_path_and_configs(&self.ufs_path, &configs);
        if let Err(error_msg) = validation_result {
            eprintln!("Error: {}", error_msg);
            std::process::exit(1);
        }

        if !configs.is_empty() {
            println!("Configuration:");
            for (key, value) in &configs {
                println!("  {} = {}", key, display_config_value(key, value));
            }
            println!("\n");
        }

        let ufs_path = Path::from_str(&self.ufs_path)?;
        let cv_path = Path::from_str(&self.cv_path)?;

        if !self.update && self.check_path_consist && ufs_path.authority_path() != cv_path.path() {
            return err_box!(
                "with --check-path-consist, UFS and Curvine paths must match. UFS: {}, Curvine: {}",
                ufs_path.authority_path(),
                cv_path.path()
            );
        }

        let mut mnt_opts = self.to_mnt_opts()?;
        if self.update && mnt_opts.read_verify_ufs.is_none() {
            // `MountOptions::read_verify_ufs` is optional so a master with this
            // change keeps the stored value when the flag is omitted. A master
            // built before it still decodes the field as a required `bool`
            // (absent -> false) and would clear the stored setting, so echo the
            // stored value here: `--update` then sends the right value on every
            // master version.
            let stored = fs.fs_client().get_mount_info(&cv_path).await?;
            fill_stored_read_verify_ufs(&mut mnt_opts, stored.as_ref());
        }
        let environment_resolved = s3_uses_environment_credential(&mnt_opts.add_properties);
        let first_fs_mode_mount = !self.update
            && matches!(mnt_opts.write_type, WriteType::FsMode)
            && fs.fs_client().get_mount_info(&cv_path).await?.is_none();
        let should_auto_resync = first_fs_mode_mount && !self.skip_ufs_probe;

        if self.skip_ufs_probe {
            println!("│ ⏭️  UFS probe skipped (--skip-ufs-probe).");
            if first_fs_mode_mount {
                println!(
                    "│ ⚠️  auto resync is skipped as well: it reads UFS from this host, whose identity may differ from the cluster's"
                );
            }
        } else {
            if environment_resolved {
                eprintln!(
                    "Warning: this mount resolves its S3 credential from the runtime environment of each participant.\n  \
                     The probe below uses this host's identity; if this host has no source identity the probe fails.\n  \
                     Re-run with --skip-ufs-probe to mount without probing."
                );
            }

            let ufs = UfsFileSystem::new(
                &ufs_path,
                mnt_opts.add_properties.clone(),
                mnt_opts.provider,
            )
            .map_err(|err| {
                FsError::common(format!(
                    "Unable to initialize UFS {}: {}. Verify the URI, mount configuration, and credentials.",
                    ufs_path.full_path(),
                    err
                ))
            })?;
            ufs.list_status(&ufs_path).await.map_err(|err| {
                FsError::common(format!(
                    "Unable to access UFS {}: {}. Verify the endpoint, credentials, and network connectivity.",
                    ufs_path.full_path(),
                    err
                ))
            })?;
        }

        handle_rpc_result(fs.mount(&ufs_path, &cv_path, mnt_opts)).await;
        println!("│ ✅️ mount success.");
        if should_auto_resync {
            println!("│ 🔄 first mount detected, start resync...");
            self.run_resync(&fs, &cv_path, "auto").await?;
        }
        Ok(())
    }

    async fn execute_info(&self, fs: UnifiedFileSystem, path: &str) -> CommonResult<()> {
        let path = path.trim();
        if path.is_empty() {
            return err_box!("--info requires a Curvine path, e.g. `cv mount --info /mount/point`");
        }

        let cv_path = Path::from_str(path)?;
        let mount = match fs.fs_client().get_mount_info(&cv_path).await? {
            Some(v) => v,
            None => return err_box!("no mount point found for path: {}", path),
        };

        print!("{}", format_mount_detail(&mount));
        Ok(())
    }

    async fn execute_resync(&self, fs: UnifiedFileSystem) -> CommonResult<()> {
        let cv_path = Path::from_str(&self.cv_path)?;
        if !cv_path.is_cv() {
            return err_box!("resync requires a curvine path, got: {}", self.cv_path);
        }
        self.run_resync(&fs, &cv_path, "manual").await
    }

    async fn run_resync(
        &self,
        fs: &UnifiedFileSystem,
        cv_path: &Path,
        trigger: &str,
    ) -> CommonResult<()> {
        let client = fs.fs_client();

        let mount = match client.get_mount_info(cv_path).await? {
            Some(v) => v,
            None => return err_box!("mount info not found for {}", cv_path),
        };

        if !mount.is_fs_mode() {
            let write_type_str = match mount.write_type {
                WriteType::CacheMode => "cache_mode",
                WriteType::FsMode => "fs_mode",
            };
            return err_box!(
                "resync is only allowed for fs_mode mount; mount point \"{}\" (requested path \"{}\") has write_type \"{}\". \
                Create the mount with --write-type fs_mode to use resync.",
                mount.cv_path,
                cv_path,
                write_type_str
            );
        }
        // A rewrite replaces the inode through `sync_ufs_meta` on an
        // overwrite. A master that predates that change ignores the flag and
        // leaves an empty inode with a registered writer, so the rewrite path
        // revalidates the capability per file (the leader can change during a
        // rolling upgrade). Creating metadata is safe on an old master, so an
        // initial import still works. See `apply_resync_action`.

        // A resync may target one subtree: resolve the UFS directory the
        // requested Curvine path maps to instead of always walking the mount
        // root. `resync_ufs_start` returns the mount root for the mount point
        // itself, so the untargeted form keeps its old scope.
        let ufs_root = Path::from_str(&mount.ufs_path)?;
        let ufs_start = resync_ufs_start(&mount, cv_path)?;
        let ufs = UfsFileSystem::new(&ufs_root, mount.properties.clone(), mount.provider)?;

        let mut stats = ResyncStats::default();
        let mut progress = ResyncProgress::new(trigger);

        // Refuse a path that is only a prefix: object stores answer an empty
        // listing for any prefix, and turning it into a Curvine directory
        // would shadow a real object (or a typo) and replay an UFS mkdir.
        let start_status = match ufs.get_status(&ufs_start).await {
            Ok(status) => Some(status),
            Err(FsError::FileNotFound(_)) => None,
            Err(err) => return Err(err.into()),
        };
        // A status that is not a directory but does have children is
        // ambiguous: treating it as a directory would shadow the object, and
        // treating it as a file would ignore the subtree. Refuse it instead of
        // guessing.
        if let Some(status) = start_status.as_ref() {
            if status.is_dir {
                // `name` (object) and `name/` may coexist; stat prefers the
                // directory for extensionless names. The mount root is exempt:
                // its parent prefix belongs to the bucket, which a
                // mount-scoped credential may not list.
                let at_mount_root = ufs_start.full_path().trim_end_matches('/')
                    == ufs_root.full_path().trim_end_matches('/');
                if !at_mount_root && ufs_has_exact_object(&ufs, &ufs_start).await? {
                    return err_box!(
                        "ambiguous UFS path {}: an object and a directory prefix both exist; \
                         resync the directory explicitly or remove one of them",
                        ufs_start.full_path()
                    );
                }
            } else {
                if ufs_path_has_children(&ufs, &ufs_start, true).await? {
                    return err_box!(
                        "ambiguous UFS path {}: an object and a directory prefix both exist; \
                         resync the directory explicitly or remove one of them",
                        ufs_start.full_path()
                    );
                }
                // The request names one object, not a directory.
                stats.scanned = 1;
                let cv_path = mount.get_cv_path(&ufs_start)?;
                let cv_status = match fs.cv().get_status(&cv_path).await {
                    Ok(status) => Some(status),
                    Err(FsError::FileNotFound(_)) => None,
                    Err(err) => return Err(err.into()),
                };
                if let Err(err) = self
                    .apply_resync_action(
                        fs,
                        &mount,
                        &cv_path,
                        cv_status.as_ref(),
                        status,
                        &mut stats,
                    )
                    .await
                {
                    stats.failed += 1;
                    eprintln!("[resync] failed to reconcile {}: {}", cv_path, err);
                }
                progress.finish(&stats);
                print_resync_summary(&stats);
                return Ok(());
            }
        } else if !ufs_path_has_children(&ufs, &ufs_start, false).await? {
            // Object stores have no directory objects: a prefix that lists
            // children is a directory. An empty prefix is a typo, not a
            // new empty directory.
            //
            // A first mount of an empty prefix is legitimate (staging mounts
            // are created before uploads), so the automatic pass treats it as
            // nothing to do. An explicit resync of a path that does not exist
            // is a mistake.
            if trigger == "auto" {
                return Ok(());
            }
            return err_box!(
                "no UFS object or directory at {}; refusing to create an empty directory",
                ufs_start.full_path()
            );
        }

        let mut queue = VecDeque::from([ufs_start]);
        progress.tick(&stats, queue.len());

        while let Some(ufs_dir) = queue.pop_front() {
            let ufs_entries = match ufs.list_status(&ufs_dir).await {
                Ok(v) => v,
                Err(e) => {
                    stats.failed += 1;
                    eprintln!("[resync] failed to list ufs dir {}: {}", ufs_dir, e);
                    progress.tick(&stats, queue.len());
                    continue;
                }
            };

            let cv_dir = mount.get_cv_path(&ufs_dir)?;
            match fs.fs_client().get_mount_info(&cv_dir).await? {
                Some(current) if current == mount => {}
                Some(_) => {
                    return err_box!("mount {} changed during resync; re-run it", mount.cv_path)
                }
                None => return err_box!("mount {} disappeared during resync", mount.cv_path),
            }
            if !self.dry_run {
                if let Err(e) = fs.cv().mkdir(&cv_dir, true).await {
                    stats.failed += 1;
                    eprintln!("[resync] failed to create cv dir {}: {}", cv_dir, e);
                    progress.tick(&stats, queue.len());
                    continue;
                }
            }

            let cv_entries = match fs
                .cv()
                .list_options_literal(&cv_dir, ListOptions::default())
                .await
            {
                Ok(page) => page.statuses,
                Err(e) if is_cv_dir_missing(&e) => vec![],
                Err(e) => {
                    stats.failed += 1;
                    eprintln!("[resync] failed to list cv dir {}: {}", cv_dir, e);
                    progress.tick(&stats, queue.len());
                    continue;
                }
            };

            let mut cv_map = HashMap::new();
            for entry in cv_entries {
                cv_map.insert(entry.path.to_string(), entry);
            }

            // `name` and `name/` can both appear; leave the ambiguous path and
            // its subtree untouched instead of shadowing one of them.
            let dir_paths: std::collections::HashSet<&str> = ufs_entries
                .iter()
                .filter(|entry| entry.is_dir)
                .map(|entry| entry.path.as_str())
                .collect();
            let file_paths: std::collections::HashSet<&str> = ufs_entries
                .iter()
                .filter(|entry| !entry.is_dir)
                .map(|entry| entry.path.as_str())
                .collect();
            let mut ambiguous_reported: std::collections::HashSet<String> =
                std::collections::HashSet::new();

            for ufs_entry in &ufs_entries {
                let ufs_path = Path::from_str(&ufs_entry.path)?;
                let both_object_and_dir =
                    !ufs_entry.is_dir && dir_paths.contains(ufs_entry.path.as_str());
                if both_object_and_dir {
                    if ambiguous_reported.insert(ufs_entry.path.clone()) {
                        stats.conflicts += 1;
                        eprintln!(
                            "[resync] skip (both an object and a directory prefix): {}",
                            ufs_entry.path
                        );
                    }
                    continue;
                }
                if ufs_entry.is_dir {
                    if file_paths.contains(ufs_entry.path.as_str()) {
                        continue;
                    }
                    queue.push_back(ufs_path);
                    progress.tick(&stats, queue.len());
                    continue;
                }

                if stats.scanned % 256 == 0 {
                    match fs.fs_client().get_mount_info(&cv_dir).await? {
                        Some(current) if current == mount => {}
                        Some(_) => {
                            return err_box!(
                                "mount {} changed during resync; re-run it",
                                mount.cv_path
                            )
                        }
                        None => {
                            return err_box!("mount {} disappeared during resync", mount.cv_path)
                        }
                    }
                }
                stats.scanned += 1;
                let cv_path = mount.get_cv_path(&ufs_path)?;
                let cv_key = cv_path.full_path().to_string();
                let cv_status = cv_map.get(&cv_key);
                if let Err(e) = self
                    .apply_resync_action(fs, &mount, &cv_path, cv_status, ufs_entry, &mut stats)
                    .await
                {
                    stats.failed += 1;
                    eprintln!("[resync] failed to reconcile {}: {}", cv_path, e);
                }
                progress.tick(&stats, queue.len());
            }
        }

        progress.finish(&stats);
        print_resync_summary(&stats);

        Ok(())
    }

    /// Applies one entry's resync plan. Errors are per entry: the caller
    /// counts them and keeps walking.
    #[allow(clippy::too_many_arguments)]
    async fn apply_resync_action(
        &self,
        fs: &UnifiedFileSystem,
        mount: &MountInfo,
        cv_path: &Path,
        cv_status: Option<&FileStatus>,
        ufs_status: &FileStatus,
        stats: &mut ResyncStats,
    ) -> CommonResult<()> {
        let client = fs.fs_client();
        match plan_resync(cv_status, ufs_status) {
            ResyncAction::SkipUnchanged => {
                stats.skip_same_mtime += 1;
                if self.verbose {
                    println!("[resync] skip (same mtime/len): {}", cv_path);
                }
            }
            ResyncAction::SkipUnflushed => {
                stats.skip_ufs_time_zero += 1;
                if self.verbose {
                    println!("[resync] skip (not exported yet): {}", cv_path);
                }
            }
            ResyncAction::SkipWriting => {
                stats.skip_writing += 1;
                if self.verbose {
                    println!("[resync] skip (file is being written): {}", cv_path);
                }
            }
            ResyncAction::Conflict => {
                stats.conflicts += 1;
                eprintln!(
                    "[resync] skip (Curvine and UFS disagree on file type): {}",
                    cv_path
                );
            }
            ResyncAction::Multilink => {
                stats.conflicts += 1;
                eprintln!(
                    "[resync] skip (inode is shared with another name): {}",
                    cv_path
                );
            }
            ResyncAction::Rewrite { ufs_mtime, ufs_len } => {
                if self.verbose || self.dry_run {
                    println!(
                        "[resync] rewrite {} (ufs_mtime={}, ufs_len={})",
                        cv_path, ufs_mtime, ufs_len
                    );
                }
                if self.dry_run {
                    stats.recreated += 1;
                    return Ok(());
                }
                // Revalidate against the master serving this call: a retry can
                // land on another leader, and an older master must never see
                // this overwrite.
                if !master_supports_rewrite(fs).await? {
                    stats.failed += 1;
                    eprintln!(
                        "[resync] cannot rewrite {}: this master does not support the \
                         metadata-only rewrite; upgrade the master",
                        cv_path
                    );
                    return Ok(());
                }
                // Replace the stale Curvine copy with UFS-only metadata. An
                // overwrite drops the blocks (and releases them from workers)
                // and `sync_ufs_meta` records the new UFS snapshot instead of
                // starting a writer, so this is one journal entry and never
                // replays against the UFS. The snapshot we planned against is
                // carried along so a newer export is not replaced by it.
                let mut create_opts = mount.get_sync_opts(&fs.conf().client, ufs_mtime, ufs_len);
                if let Some(cv) = cv_status {
                    create_opts.expected_ufs_mtime = Some(cv.storage_policy.ufs_mtime);
                    create_opts.expected_len = Some(cv.len);
                }
                client.create_with_opts(cv_path, create_opts, true).await?;
                stats.recreated += 1;
            }
            ResyncAction::Create { ufs_mtime, ufs_len } => {
                if self.verbose || self.dry_run {
                    println!(
                        "[resync] create metadata {} (ufs_mtime={})",
                        cv_path, ufs_mtime
                    );
                }
                if self.dry_run {
                    stats.recreated += 1;
                    return Ok(());
                }
                let create_opts = mount.get_sync_opts(&fs.conf().client, ufs_mtime, ufs_len);
                match client.create_with_opts(cv_path, create_opts, false).await {
                    Ok(_) => stats.recreated += 1,
                    // The inode appeared after the directory listing (or the
                    // listing unfolded a glob). The next pass reconciles it;
                    // this one must not overwrite it.
                    Err(FsError::FileAlreadyExists(_)) => stats.skip_existing += 1,
                    Err(err) => return Err(err.into()),
                }
            }
        }
        Ok(())
    }

    pub fn get_config_map(&self) -> CommonResult<HashMap<String, String>> {
        let mut configs = HashMap::new();
        for pair in &self.config {
            let parts: Vec<&str> = pair.splitn(2, '=').collect();
            if parts.len() == 2 {
                configs.insert(parts[0].trim().to_string(), parts[1].trim().to_string());
            } else {
                return err_box!("Invalid config format: {}", pair);
            }
        }

        Ok(configs)
    }

    pub fn to_mnt_opts(&self) -> CommonResult<MountOptions> {
        let write_type = WriteType::try_from(self.write_type.as_str())?;
        // `--ttl-ms` only shapes the lifetime that is actually sent; when it is
        // omitted a new mount keeps the builder default (7d) and an update keeps
        // the stored lifetime.
        let ttl_ms = self
            .ttl_ms
            .as_deref()
            .map(|ttl| DurationUnit::from_str(ttl).map(|v| v.as_millis() as i64))
            .transpose()?;
        let conf_map = self.get_config_map()?;

        let mut opts = MountOptions::builder();
        if self.update {
            // On update, only explicitly provided optional fields are sent so
            // omitted fields (auto_cache/access_mode/write_cache/ttl_ms/
            // read_verify_ufs) keep their existing mount values instead of
            // being reset to defaults.
            opts = opts.update_only_explicit();
        }
        let mut opts = opts
            .update(self.update)
            .set_properties(conf_map)
            .write_type(write_type);

        // A new mount always carries a concrete value: that keeps the request
        // decodable by masters built before the field became optional. On
        // `--update` an omitted flag sends nothing so the stored value survives
        // `MountInfo::merge_with`.
        match self.read_verify_ufs {
            Some(read_verify_ufs) => opts = opts.read_verify_ufs(read_verify_ufs),
            None if !self.update => opts = opts.read_verify_ufs(false),
            None => {}
        }

        if !self.update {
            // A new mount binds `ttl_action` to the requested write type. An
            // update must not send a request-derived action: the master keeps
            // the stored write type (`MountInfo::merge_with`), so the stored
            // action is the only one consistent with it.
            let ttl_action = if matches!(write_type, WriteType::FsMode) {
                TtlAction::Free
            } else {
                TtlAction::Delete
            };
            opts = opts.ttl_action(ttl_action);
        }

        if let Some(ttl_ms) = ttl_ms {
            opts = opts.ttl_ms(ttl_ms);
        }

        if let Some(replicas) = self.replicas {
            opts = opts.replicas(replicas);
        }
        if let Some(block_size) = self.block_size.as_ref() {
            opts = opts.block_size(ByteUnit::from_str(block_size.as_str())?.as_byte() as i64);
        }
        if let Some(storage_type) = self.storage_type.as_ref() {
            opts = opts.storage_type(StorageType::try_from(storage_type.as_str())?);
        }

        if let Some(provider_str) = self.provider.as_ref() {
            let provider = Provider::try_from(provider_str.as_str())?;
            opts = opts.provider(provider);
        }

        if let Some(auto_cache) = self.auto_cache {
            opts = opts.auto_cache(auto_cache);
        }

        if let Some(access_mode_str) = self.access_mode.as_ref() {
            let access_mode = AccessMode::try_from(access_mode_str.as_str())?;
            opts = opts.access_mode(access_mode);
        }

        if let Some(write_cache) = self.write_cache {
            opts = opts.write_cache(write_cache);
        }

        Ok(opts.build())
    }
}

fn display_config_value<'a>(key: &str, value: &'a str) -> &'a str {
    if is_sensitive_config_key(key) {
        "******"
    } else {
        value
    }
}

const CLUSTER_DEFAULT: &str = "(cluster default)";

fn bool_str(v: bool) -> &'static str {
    if v {
        "yes"
    } else {
        "no"
    }
}

fn duration_str(ttl_ms: i64) -> String {
    if ttl_ms < 0 {
        return ttl_ms.to_string();
    }
    if ttl_ms == 0 {
        // `--ttl-ms 0` means cached data never expires, not "expires immediately".
        return "0 (never expires)".to_string();
    }
    DurationUnit::new(ttl_ms as u64).to_string()
}

fn block_size_str(block_size: Option<i64>) -> String {
    match block_size {
        None => CLUSTER_DEFAULT.to_string(),
        Some(v) if v < 0 => v.to_string(),
        Some(v) => ByteUnit::new(v as u64).to_string(),
    }
}

fn replicas_str(replicas: Option<i32>) -> String {
    match replicas {
        None => CLUSTER_DEFAULT.to_string(),
        Some(v) => v.to_string(),
    }
}

fn format_mount_detail(mount: &MountInfo) -> String {
    let mut out = String::new();
    let _ = writeln!(out, "Mount point: {}", mount.cv_path);
    let mut field = |name: &str, value: String| {
        let _ = writeln!(out, "  {:<16}{}", format!("{}:", name), value);
    };

    field("Mount ID", mount.mount_id.to_string());
    field("UFS Path", mount.ufs_path.clone());
    field(
        "Provider",
        match mount.provider {
            None => CLUSTER_DEFAULT.to_string(),
            Some(v) => provider_to_str(Some(v.into())).to_string(),
        },
    );
    field(
        "Write Type",
        write_type_to_str(mount.write_type.into()).to_string(),
    );
    field(
        "Access Mode",
        access_mode_to_str(Some(mount.access_mode.into())).to_string(),
    );
    field("Auto Cache", bool_str(mount.auto_cache).to_string());
    field("Write Cache", bool_str(mount.write_cache).to_string());
    field(
        "Read Verify UFS",
        bool_str(mount.read_verify_ufs).to_string(),
    );
    field("TTL", duration_str(mount.ttl_ms));
    field(
        "TTL Action",
        ttl_action_to_str(mount.ttl_action.into()).to_string(),
    );
    field(
        "Storage Type",
        match mount.storage_type {
            None => CLUSTER_DEFAULT.to_string(),
            Some(v) => storage_type_to_str(Some(v.into())).to_string(),
        },
    );
    field("Block Size", block_size_str(mount.block_size));
    field("Replicas", replicas_str(mount.replicas));

    if mount.properties.is_empty() {
        let _ = writeln!(out, "  Properties: (none)");
    } else {
        let _ = writeln!(out, "  Properties ({}):", mount.properties.len());
        let mut keys: Vec<&String> = mount.properties.keys().collect();
        keys.sort();
        for key in keys {
            let _ = writeln!(
                out,
                "    {} = {}",
                key,
                display_config_value(key, &mount.properties[key])
            );
        }
    }

    out
}

/// Keep an omitted `--read-verify-ufs` from clearing the stored setting on a
/// master that predates the optional wire field.
///
/// The flag is optional so a master with this change keeps the stored value
/// when the field is absent. A master built earlier still decodes
/// `MountOptionsProto.read_verify_ufs` as a required `bool` (absence reads as
/// `false`) and merges it unconditionally, which is the #2104 bug. Echoing the
/// value read with `get_mount_info` keeps `cv mount --update` correct on both
/// sides of a rolling upgrade.
fn fill_stored_read_verify_ufs(opts: &mut MountOptions, stored: Option<&MountInfo>) {
    if opts.read_verify_ufs.is_some() {
        return;
    }
    if let Some(stored) = stored {
        opts.read_verify_ufs = Some(stored.read_verify_ufs);
    }
}

/// True when the mount resolves its credential from the runtime environment instead of carrying a
/// secret in the mount configuration.
fn s3_uses_environment_credential(properties: &HashMap<String, String>) -> bool {
    curvine_ufs_api::S3Conf::credential_plan(properties)
        .map(|plan| plan.is_environment_resolved())
        .unwrap_or(false)
}

#[cfg(test)]
mod tests {
    use super::{
        display_config_value, fill_stored_read_verify_ufs, format_mount_detail,
        s3_uses_environment_credential, MountCommand,
    };
    use clap::Parser;
    use curvine_model::{AccessMode, MountInfo, Provider, TtlAction, WriteType};
    use curvine_runtime::common::DurationUnit;
    use std::collections::HashMap;

    fn parse_mount_info(args: &[&str]) -> MountInfo {
        let cmd = MountCommand::try_parse_from(
            ["mount", "s3://bucket/data", "/data"]
                .iter()
                .chain(args.iter()),
        )
        .unwrap();
        cmd.to_mnt_opts()
            .unwrap()
            .to_info(1, &cmd.cv_path, &cmd.ufs_path)
    }

    fn parse_mnt_opts(args: &[&str]) -> curvine_model::MountOptions {
        let cmd = MountCommand::try_parse_from(
            ["mount", "s3://bucket/data", "/data"]
                .iter()
                .chain(args.iter()),
        )
        .unwrap();
        cmd.to_mnt_opts().unwrap()
    }

    #[test]
    fn new_mount_keeps_default_ttl_when_omitted() {
        // Non-update calls never run `update_only_explicit()`, so the builder
        // default (`MountOptionsBuilder::DEFAULT_TTL_MS`) survives.
        let opts = parse_mnt_opts(&[]);
        assert_eq!(
            opts.ttl_ms,
            Some(curvine_model::MountOptionsBuilder::DEFAULT_TTL_MS)
        );
        // The default write type is fs_mode, so the derived action is Free.
        assert_eq!(opts.ttl_action, Some(TtlAction::Free));
    }

    #[test]
    fn update_without_ttl_ms_keeps_existing_lifetime() {
        let opts = parse_mnt_opts(&["--update", "--auto-cache", "false"]);
        assert_eq!(opts.ttl_ms, None, "omitted --ttl-ms must not be sent");
        assert_eq!(opts.ttl_action, None);
        assert_eq!(opts.auto_cache, Some(false));

        // A mount without a TTL (0 = never expires) must stay that way.
        let existing = MountInfo {
            cv_path: "/data".to_string(),
            ufs_path: "s3://bucket/data".to_string(),
            ttl_ms: 0,
            ttl_action: TtlAction::Delete,
            ..Default::default()
        };
        let merged = existing.merge_with(opts);
        assert_eq!(merged.ttl_ms, 0);
        assert_eq!(merged.ttl_action, TtlAction::Delete);
        assert!(!merged.auto_cache);
    }

    #[test]
    fn update_with_explicit_ttl_ms_still_applies() {
        let opts = parse_mnt_opts(&["--update", "--ttl-ms", "1h"]);
        assert_eq!(opts.ttl_ms, Some(60 * 60 * 1000));
        // The action is not request-derived: the master keeps the stored write
        // type, so only the stored action stays consistent with it.
        assert_eq!(opts.ttl_action, None);

        // A cache_mode mount keeps `Delete` (file reclaimed) instead of being
        // switched to the `Free` that the default `--write-type fs_mode` would
        // derive for an update.
        let existing = MountInfo {
            cv_path: "/data".to_string(),
            ufs_path: "s3://bucket/data".to_string(),
            ttl_ms: 0,
            ttl_action: TtlAction::Delete,
            write_type: curvine_model::WriteType::CacheMode,
            ..Default::default()
        };
        let merged = existing.merge_with(opts);
        assert_eq!(merged.ttl_ms, 60 * 60 * 1000);
        assert_eq!(merged.ttl_action, TtlAction::Delete);
        assert_eq!(merged.write_type, curvine_model::WriteType::CacheMode);
    }

    #[test]
    fn new_mount_derives_ttl_action_from_write_type() {
        let defaults = parse_mnt_opts(&[]);
        assert_eq!(defaults.ttl_action, Some(TtlAction::Free));

        let cache_mode = parse_mnt_opts(&["--write-type", "cache_mode"]);
        assert_eq!(cache_mode.ttl_action, Some(TtlAction::Delete));
    }

    #[test]
    fn read_verify_ufs_parses_in_any_position() {
        // The flag used to be a bare `bool`, so it must keep working wherever it
        // is written relative to the two paths.
        for args in [
            vec!["--read-verify-ufs", "s3://bucket/data", "/data"],
            vec!["s3://bucket/data", "--read-verify-ufs", "/data"],
            vec!["s3://bucket/data", "/data", "--read-verify-ufs"],
        ] {
            let cmd = MountCommand::try_parse_from(["mount"].iter().chain(args.iter()).copied())
                .unwrap_or_else(|err| panic!("{:?} must parse: {err}", args));
            assert_eq!(cmd.ufs_path, "s3://bucket/data");
            assert_eq!(cmd.cv_path, "/data");
            assert_eq!(cmd.read_verify_ufs, Some(true));
        }

        // An explicit value is attached with `=` so a following path is never
        // taken as the value.
        let cmd = MountCommand::try_parse_from([
            "mount",
            "--read-verify-ufs=false",
            "s3://bucket/data",
            "/data",
        ])
        .unwrap();
        assert_eq!(cmd.cv_path, "/data");
        assert_eq!(cmd.read_verify_ufs, Some(false));
    }

    #[test]
    fn update_echoes_stored_read_verify_ufs_for_older_masters() {
        let stored = MountInfo {
            read_verify_ufs: true,
            ..Default::default()
        };

        // A flag-omitted update carries the stored value, so a master that still
        // treats the field as required does not clear it either.
        let mut opts = parse_mnt_opts(&["--update"]);
        fill_stored_read_verify_ufs(&mut opts, Some(&stored));
        assert_eq!(opts.read_verify_ufs, Some(true));

        // An explicit flag still wins.
        let mut opts = parse_mnt_opts(&["--update", "--read-verify-ufs=false"]);
        fill_stored_read_verify_ufs(&mut opts, Some(&stored));
        assert_eq!(opts.read_verify_ufs, Some(false));

        // With no stored mount there is nothing to echo; the master rejects the
        // update as an unknown mount point.
        let mut opts = parse_mnt_opts(&["--update"]);
        fill_stored_read_verify_ufs(&mut opts, None);
        assert_eq!(opts.read_verify_ufs, None);
    }

    #[test]
    fn new_mount_sends_read_verify_ufs() {
        // A new mount resolves the flag to a concrete value; bare means true.
        assert_eq!(parse_mnt_opts(&[]).read_verify_ufs, Some(false));
        assert_eq!(
            parse_mnt_opts(&["--read-verify-ufs"]).read_verify_ufs,
            Some(true)
        );
        assert_eq!(
            parse_mnt_opts(&["--read-verify-ufs=true"]).read_verify_ufs,
            Some(true)
        );
        assert_eq!(
            parse_mnt_opts(&["--read-verify-ufs=false"]).read_verify_ufs,
            Some(false)
        );
    }

    #[test]
    fn update_without_read_verify_ufs_keeps_existing_setting() {
        let opts = parse_mnt_opts(&["--update", "--auto-cache", "false"]);
        assert_eq!(opts.read_verify_ufs, None, "omitted flag must not be sent");

        // The mount was created with verification on; an unrelated update must
        // not silently turn the UFS mtime/len check off.
        let existing = MountInfo {
            cv_path: "/data".to_string(),
            ufs_path: "s3://bucket/data".to_string(),
            read_verify_ufs: true,
            ..Default::default()
        };
        let merged = existing.merge_with(opts);
        assert!(merged.read_verify_ufs);

        let merged = MountInfo::default().merge_with(parse_mnt_opts(&["--update"]));
        assert!(!merged.read_verify_ufs);
    }

    #[test]
    fn update_with_explicit_read_verify_ufs_still_applies() {
        let existing = MountInfo {
            cv_path: "/data".to_string(),
            ufs_path: "s3://bucket/data".to_string(),
            read_verify_ufs: true,
            ..Default::default()
        };

        assert_eq!(
            parse_mnt_opts(&["--update", "--read-verify-ufs=false"]).read_verify_ufs,
            Some(false)
        );
        let merged = existing
            .clone()
            .merge_with(parse_mnt_opts(&["--update", "--read-verify-ufs=false"]));
        assert!(!merged.read_verify_ufs);

        let merged =
            MountInfo::default().merge_with(parse_mnt_opts(&["--update", "--read-verify-ufs"]));
        assert!(merged.read_verify_ufs);
    }

    #[test]
    fn ttl_ms_zero_does_not_disable_auto_cache() {
        let info = parse_mount_info(&["--ttl-ms", "0"]);
        assert_eq!(info.ttl_ms, 0);
        assert!(info.auto_cache());

        let info = parse_mount_info(&["--ttl-ms", "0", "--auto-cache", "true"]);
        assert_eq!(info.ttl_ms, 0);
        assert!(info.auto_cache());

        let info = parse_mount_info(&["--ttl-ms", "0", "--auto-cache", "false"]);
        assert_eq!(info.ttl_ms, 0);
        assert!(!info.auto_cache());

        let info = parse_mount_info(&["--ttl-ms", "7d", "--auto-cache", "false"]);
        assert_eq!(info.ttl_ms, 7 * 24 * 60 * 60 * 1000);
        assert!(!info.auto_cache());
    }

    #[test]
    fn info_flag_rejects_mount_resync_and_update_combinations() {
        // `resync` is the first positional; without exclusivity it would run before the info
        // branch and delete/recreate metadata instead of displaying configuration.
        assert!(
            MountCommand::try_parse_from(["mount", "resync", "/data", "--info", "/data"]).is_err()
        );

        // Mount positionals combined with --info are rejected at parse time.
        assert!(MountCommand::try_parse_from([
            "mount",
            "s3://bucket/data",
            "/data",
            "--info",
            "/data"
        ])
        .is_err());

        // --update mutates the mount; it is rejected together with --info.
        assert!(MountCommand::try_parse_from(["mount", "--update", "--info", "/data"]).is_err());

        // --info on its own still parses.
        assert!(MountCommand::try_parse_from(["mount", "--info", "/data"]).is_ok());
    }

    #[test]
    fn mount_detail_renders_ttl_zero_as_never_expires() {
        // `--ttl-ms 0` is the "cached data never expires" sentinel; it must not read as an
        // immediately-expiring duration.
        let mount = MountInfo {
            ttl_ms: 0,
            ..Default::default()
        };
        let out = format_mount_detail(&mount);
        assert!(out.contains("0 (never expires)"), "in:\n{}", out);
        assert!(!out.contains("TTL:            0ms"), "in:\n{}", out);

        // Any other duration still renders as a duration.
        let mount = MountInfo {
            ttl_ms: DurationUnit::DAY as i64,
            ..Default::default()
        };
        let out = format_mount_detail(&mount);
        assert!(out.contains("1d"), "in:\n{}", out);
    }

    #[test]
    fn mount_detail_shows_all_fields_and_masks_secrets() {
        let mount = MountInfo {
            cv_path: "/hll_dwb.db/dwb_order_base_1d_tm".to_string(),
            ufs_path: "cosn://bigdatahll2/warehouse/table".to_string(),
            mount_id: 3,
            properties: HashMap::from([
                ("cosn.region".to_string(), "ap-guangzhou".to_string()),
                (
                    "fs.cosn.userinfo.appid".to_string(),
                    "1252161381".to_string(),
                ),
                (
                    "s3.credentials.secret".to_string(),
                    "super-secret-value".to_string(),
                ),
                (
                    "gcs.service_account".to_string(),
                    "gcs-service-account-json".to_string(),
                ),
                (
                    "azure.account_key".to_string(),
                    "azure-account-key-value".to_string(),
                ),
            ]),
            ttl_ms: DurationUnit::DAY as i64,
            ttl_action: TtlAction::Delete,
            read_verify_ufs: true,
            storage_type: None,
            block_size: None,
            replicas: Some(3),
            write_type: WriteType::CacheMode,
            provider: Some(Provider::Auto),
            auto_cache: true,
            access_mode: AccessMode::ReadOnly,
            write_cache: false,
        };

        let out = format_mount_detail(&mount);

        // Structural fields are all visible.
        for expected in [
            "Mount point: /hll_dwb.db/dwb_order_base_1d_tm",
            "UFS Path:",
            "cosn://bigdatahll2/warehouse/table",
            "Write Type:",
            "cache_mode",
            "Access Mode:",
            "read_only",
            "Read Verify UFS:",
            "TTL:",
            "1d",
            "TTL Action:",
            "delete",
            "Replicas:",
            "3",
            "(cluster default)",
            "Properties (5):",
        ] {
            assert!(
                out.contains(expected),
                "missing `{}` in:\n{}",
                expected,
                out
            );
        }

        // Non-secret properties are shown in full.
        assert!(out.contains("cosn.region = ap-guangzhou"));
        assert!(out.contains("fs.cosn.userinfo.appid = 1252161381"));

        // Secret properties are masked, including the OpenDAL-consumed GCS and Azure
        // credentials that the generic patterns miss.
        assert!(out.contains("s3.credentials.secret = ******"));
        assert!(out.contains("gcs.service_account = ******"));
        assert!(out.contains("azure.account_key = ******"));
        assert!(!out.contains("super-secret-value"));
        assert!(!out.contains("gcs-service-account-json"));
        assert!(!out.contains("azure-account-key-value"));
    }

    #[test]
    fn new_credential_keys_are_masked() {
        for key in [
            "s3.credentials.access",
            "s3.credentials.secret",
            "s3.credentials.token",
            "s3.session_token",
            "s3.security_token",
            "gcs.service_account",
            "azure.account_key",
            "fs.adapter.api_key",
        ] {
            assert_eq!(display_config_value(key, "value"), "******");
        }
    }

    #[test]
    fn non_secret_credential_keys_are_not_masked() {
        for key in [
            "s3.credentials.type",
            "s3.credentials.role_arn",
            "s3.credentials.role_session_name",
            "s3.credentials.external_id",
            "s3.credentials.disable_config_load",
            "s3.credentials.disable_ec2_metadata",
            "s3.endpoint_url",
        ] {
            assert_eq!(display_config_value(key, "value"), "value");
        }
    }

    #[test]
    fn unknown_credential_keys_stay_masked() {
        // Fail safe: a key the list does not know about is treated as a secret.
        for key in ["s3.credentials.foo", "s3.credentials.token_v2"] {
            assert_eq!(display_config_value(key, "value"), "******");
        }
    }

    #[test]
    fn environment_resolved_mount_types_are_detected() {
        let base = HashMap::from([
            (
                "s3.endpoint_url".to_string(),
                "http://s3.example.com".to_string(),
            ),
            ("s3.region_name".to_string(), "cn-test-1".to_string()),
        ]);

        let mut role = base.clone();
        role.insert("s3.credentials.type".to_string(), "role".to_string());
        role.insert(
            "s3.credentials.role_arn".to_string(),
            "arn:aws:iam::1:role/ufs".to_string(),
        );
        assert!(s3_uses_environment_credential(&role));

        let mut auto = base.clone();
        auto.insert("s3.credentials.type".to_string(), "auto".to_string());
        assert!(s3_uses_environment_credential(&auto));

        let mut stat = base.clone();
        stat.insert("s3.credentials.access".to_string(), "ak".to_string());
        stat.insert("s3.credentials.secret".to_string(), "sk".to_string());
        assert!(!s3_uses_environment_credential(&stat));
    }
}
