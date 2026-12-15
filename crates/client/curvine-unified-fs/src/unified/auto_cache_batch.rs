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

use super::*;
use curvine_proto::{SubmitLoadHintsRequest, LOAD_HINT_BYTES};
use curvine_runtime::common::Utils;
use std::collections::HashMap;
use tokio::sync::mpsc;
use tokio::time::Instant;

const FLUSH_AFTER: Duration = Duration::from_millis(10);
const CAPABILITY_TTL: Duration = Duration::from_secs(30);

pub(super) struct Hint {
    permit: AsyncCachePermit,
    observed: Option<Arc<MountValue>>,
    queued: Instant,
}

impl Hint {
    pub(super) fn new(permit: AsyncCachePermit, observed: Option<Arc<MountValue>>) -> Self {
        Self {
            permit,
            observed,
            queued: Instant::now(),
        }
    }
}

async fn collect_window(rx: &mut mpsc::Receiver<Hint>, first: Hint, limit: usize) -> Vec<Hint> {
    let deadline = first.queued + FLUSH_AFTER;
    let mut hints = vec![first];
    while hints.len() < limit {
        match rx.try_recv() {
            Ok(hint) => {
                hints.push(hint);
                continue;
            }
            Err(mpsc::error::TryRecvError::Disconnected) => break,
            Err(mpsc::error::TryRecvError::Empty) => {}
        }
        match time::timeout_at(deadline, rx.recv()).await {
            Ok(Some(hint)) => hints.push(hint),
            _ => break,
        }
    }
    hints
}

/// Resolve the batch Load capability for one collected window.
///
/// A probe failure must not discard the window: every other failure in this
/// task falls back to the legacy per-hint submission, which retries with
/// backoff. Return `None` for this window only and do not cache the failure,
/// so the next window probes again.
async fn resolve_capability(
    capability: &mut Option<(Instant, Option<usize>)>,
    probe: impl std::future::Future<Output = FsResult<Option<usize>>>,
) -> Option<usize> {
    if let Some((expires, supported)) = *capability {
        if Instant::now() < expires {
            return supported;
        }
    }
    match probe.await {
        Ok(value) => {
            *capability = Some((Instant::now() + CAPABILITY_TTL, value));
            value
        }
        Err(err) => {
            warn!("cannot query batch Load capabilities: {}", err);
            None
        }
    }
}

pub(super) fn start(
    fs: &UnifiedFileSystem,
    limit: usize,
    capacity: usize,
) -> FsResult<mpsc::Sender<Hint>> {
    let client = TransferClient::with_context(fs.fs_context())?;
    let (tx, mut rx) = mpsc::channel(capacity);
    // Clone before installing tx in the public filesystem: closing the last
    // frontend handle then closes this receiver and releases its connector.
    let fs = fs.clone();
    let runtime = fs.fs_context().clone_runtime();
    runtime.spawn(async move {
        let mut capability = None;
        while let Some(first) = rx.recv().await {
            let hints = collect_window(&mut rx, first, limit).await;
            let Ok(slot) = fs
                .async_cache_pending
                .submit_slots
                .clone()
                .acquire_owned()
                .await
            else {
                break;
            };
            let supported = resolve_capability(&mut capability, client.load_hint_limit()).await;
            let fs = fs.clone();
            let client = client.clone();
            fs.fs_context().clone_runtime().spawn(async move {
                let _slot = slot;
                let time = TimeSpent::new();
                for chunk in hints.chunks(supported.unwrap_or(limit)) {
                    flush(&fs, &client, chunk, supported.is_some()).await;
                }
                fs.metrics
                    .metadata_operation_duration
                    .with_label_values(&["SubmitCacheHints"])
                    .observe(time.used_us() as f64);
            });
        }
    });
    Ok(tx)
}

async fn legacy_hint(fs: &UnifiedFileSystem, client: &TransferClient, path: &Path) {
    let result = async {
        let command = fs.cache_transfer_command(path).await?;
        submit_transfer_with_backoff(client, command).await
    }
    .await;
    if let Err(err) = result {
        warn!("legacy auto-cache submission failed for {}: {}", path, err);
    }
}

async fn mount_for_hint(fs: &UnifiedFileSystem, hint: &Hint) -> FsResult<Arc<MountValue>> {
    if let Some(mount) = &hint.observed {
        return Ok(mount.clone());
    }
    let path = Path::from_str(&hint.permit.path)?;
    fs.mount_cache
        .get_mount(fs, &path)
        .await?
        .ok_or_else(|| FsError::common("no mount for Load hint"))
}

enum HintRoute {
    Legacy(Path),
    Batch(String),
}

fn addressed_path(mount: &MountValue, path: &Path) -> FsResult<Path> {
    if path.is_cv() {
        Ok(path.clone())
    } else {
        Ok(mount.get_cv_path(path)?)
    }
}

fn route_hint(mount: &MountValue, path: &Path, supported: bool) -> FsResult<HintRoute> {
    if !supported || mount.info.bind_of.is_some() {
        Ok(HintRoute::Legacy(addressed_path(mount, path)?))
    } else {
        let source = if path.is_cv() {
            mount.get_ufs_path(path)?
        } else {
            path.clone()
        };
        Ok(HintRoute::Batch(source.clone_uri()))
    }
}

async fn flush(fs: &UnifiedFileSystem, client: &TransferClient, hints: &[Hint], supported: bool) {
    let mut groups: HashMap<String, (Arc<MountValue>, Vec<String>)> = HashMap::new();
    for hint in hints {
        let result: FsResult<()> = async {
            let mount = mount_for_hint(fs, hint).await?;
            match route_hint(&mount, &Path::from_str(&hint.permit.path)?, supported)? {
                HintRoute::Legacy(addressed) => legacy_hint(fs, client, &addressed).await,
                HintRoute::Batch(source) => {
                    let key = mount
                        .info
                        .load_hint_fingerprint()
                        .map_err(|_| FsError::common("invalid mount configuration"))?;
                    groups
                        .entry(key)
                        .or_insert_with(|| (mount, Vec::new()))
                        .1
                        .push(source);
                }
            }
            Ok(())
        }
        .await;
        if let Err(err) = result {
            warn!("cannot submit auto-cache hint: {}", err);
        }
    }
    for (fingerprint, (mount, paths)) in groups {
        let base = SubmitLoadHintsRequest {
            request_id: Utils::uuid(),
            mount_id: mount.info.mount_id,
            source_root: mount.info.ufs_path.clone(),
            target_root: mount.info.cv_path.clone(),
            mount_fingerprint: fingerprint,
            sources: Vec::new(),
        };
        let mut req = base.clone();
        let overhead = base.wire_size();
        let mut bytes = overhead;
        for path in paths {
            // A length-delimited protobuf string has one tag and at most ten
            // length bytes. Check before publishing so one long URI cannot
            // force every other hint in this window to fail.
            let cost = path.len().saturating_add(11);
            if overhead.saturating_add(cost) > LOAD_HINT_BYTES {
                warn!("auto-cache hint exceeds RPC byte budget");
                continue;
            }
            if bytes.saturating_add(cost) > LOAD_HINT_BYTES {
                submit_group(fs, client, &mount, req).await;
                req = base.clone();
                req.request_id = Utils::uuid();
                bytes = overhead;
            }
            bytes += cost;
            req.sources.push(path);
        }
        if !req.sources.is_empty() {
            submit_group(fs, client, &mount, req).await;
        }
    }
}

async fn submit_group(
    fs: &UnifiedFileSystem,
    client: &TransferClient,
    mount: &MountValue,
    mut req: SubmitLoadHintsRequest,
) {
    for attempt in 0..TRANSFER_SUBMIT_MAX_ATTEMPTS {
        match client.submit_load_hints(req.clone()).await {
            Ok(reply) if reply.results.len() == req.sources.len() => {
                let mut retry = Vec::new();
                for (path, result) in req.sources.iter().zip(reply.results) {
                    if result.accepted {
                        continue;
                    }
                    if result.retryable.unwrap_or(false) {
                        retry.push(path.clone());
                    } else {
                        warn!(
                            "auto-cache hint rejected for {}: {}",
                            path,
                            result.error.unwrap_or_default()
                        );
                    }
                }
                if retry.is_empty() {
                    return;
                }
                req.sources = retry;
                req.request_id = Utils::uuid();
            }
            Ok(_) => {
                warn!("invalid batch Load reply length");
                return;
            }
            Err(err)
                if matches!(err, FsError::Unsupported(_))
                    || err
                        .to_string()
                        .contains("Unsupported transfer rpc code Undefined") =>
            {
                // The connector can select an older endpoint after the probe.
                for path in &req.sources {
                    match Path::from_str(path)
                        .map_err(FsError::from)
                        .and_then(|source| addressed_path(mount, &source))
                    {
                        Ok(addressed) => legacy_hint(fs, client, &addressed).await,
                        Err(err) => warn!("cannot resolve legacy Load hint {}: {}", path, err),
                    }
                }
                return;
            }
            Err(err) if retryable_transfer_submit_error(&err) => {
                warn!("retryable batch Load submission error: {}", err)
            }
            Err(err) => {
                warn!("batch Load submission failed: {}", err);
                return;
            }
        }
        if attempt + 1 < TRANSFER_SUBMIT_MAX_ATTEMPTS {
            time::sleep(Duration::from_millis(200 << attempt)).await;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn overlapping_mounts_admit_each_target_once_in_both_modes() {
        use curvine_runtime::runtime::AsyncRuntime;
        for batch in [false, true] {
            let rt = Arc::new(AsyncRuntime::single());
            let mut fs = UnifiedFileSystem::with_rt(ClusterConf::default(), rt).unwrap();
            fs.async_cache_pending = AsyncCachePending::new(4, 0);
            let (tx, _held_hints) = mpsc::channel(4);
            fs.batch_hints = batch.then_some(tx);
            let source = Path::from_str("s3://bucket/data/sub/file").unwrap();
            for (root, target, ufs) in [
                ("/all", "/all/sub/file", "s3://bucket/data"),
                ("/subset", "/subset/file", "s3://bucket/data/sub"),
            ] {
                let mount = Arc::new(
                    MountValue::new(MountInfo {
                        cv_path: root.into(),
                        ufs_path: ufs.into(),
                        ..Default::default()
                    })
                    .unwrap(),
                );
                let path = Path::from_str(target).unwrap();
                assert_eq!(mount.get_ufs_path(&path).unwrap(), source);
                fs.async_cache_at_mount(&path, Some(mount.clone())).unwrap();
                fs.async_cache_at_mount(&source, Some(mount)).unwrap();
            }
            assert_eq!(
                *fs.async_cache_pending.paths.lock(),
                HashSet::from(["/all/sub/file".to_owned(), "/subset/file".to_owned()])
            );
            fs.async_cache_pending.submit_slots.close();
        }
    }

    #[test]
    fn bind_view_fallback_preserves_the_addressed_path_and_policy() {
        use curvine_runtime::runtime::AsyncRuntime;
        let rt = Arc::new(AsyncRuntime::single());
        let mut conf = ClusterConf::default();
        conf.client.mount_update_ttl_ms = 60_000;
        let fs = UnifiedFileSystem::with_rt(conf, rt.clone()).unwrap();
        let name = Utils::uuid();
        let file = std::env::temp_dir().join(&name);
        std::fs::write(&file, b"a").unwrap();
        let source_mount = MountInfo {
            mount_id: 7,
            cv_path: "/cache".into(),
            ufs_path: format!("file://{}", file.parent().unwrap().display()),
            ..Default::default()
        };
        let view = MountValue::new(MountInfo {
            mount_id: 8,
            cv_path: "/read-view".into(),
            bind_of: Some(7),
            ttl_ms: 1234,
            replicas: Some(2),
            ..source_mount.clone()
        })
        .unwrap();
        fs.mount_cache.insert_mount_for_test(source_mount).unwrap();
        fs.mount_cache
            .insert_mount_for_test(view.info.clone())
            .unwrap();
        let ufs = format!("file://{}", file.display());
        let cv = format!("/read-view/{name}");
        for supported in [true, false] {
            for input in [&cv, &ufs] {
                let HintRoute::Legacy(addressed) =
                    route_hint(&view, &Path::from_str(input).unwrap(), supported).unwrap()
                else {
                    panic!("bind views must use the addressed legacy command")
                };
                let cmd = rt.block_on(fs.cache_transfer_command(&addressed)).unwrap();
                assert_eq!(cmd.source_path, ufs);
                assert_eq!(cmd.target_path, format!("/cache/{name}"));
                assert_eq!((cmd.ttl_ms(), cmd.replicas()), (Some(1234), Some(2)));
            }
        }
        std::fs::remove_file(file).unwrap();
        let ordinary = MountValue::new(MountInfo {
            cv_path: "/cache".into(),
            ufs_path: "s3://bucket/data".into(),
            ..Default::default()
        })
        .unwrap();
        for input in ["/cache/a", "s3://bucket/data/a"] {
            let HintRoute::Batch(source) =
                route_hint(&ordinary, &Path::from_str(input).unwrap(), true).unwrap()
            else {
                panic!("ordinary mount can batch")
            };
            assert_eq!(source, "s3://bucket/data/a");
            let HintRoute::Legacy(addressed) =
                route_hint(&ordinary, &Path::from_str(&source).unwrap(), false).unwrap()
            else {
                panic!("unsupported endpoint requires fallback")
            };
            assert_eq!(addressed.path(), "/cache/a");
        }
    }

    #[tokio::test]
    async fn probe_failure_falls_back_to_legacy_without_caching() {
        let mut capability = None;
        let failed: Option<usize> = resolve_capability(&mut capability, async {
            Err::<Option<usize>, FsError>(FsError::common("probe failed"))
        })
        .await;
        assert_eq!(failed, None);
        assert!(capability.is_none());

        let probed = resolve_capability(&mut capability, async {
            Ok::<Option<usize>, FsError>(Some(16))
        })
        .await;
        assert_eq!(probed, Some(16));
        // A cached capability answers without consulting the probe.
        let cached = resolve_capability(&mut capability, async {
            Err::<Option<usize>, FsError>(FsError::common("unexpected probe"))
        })
        .await;
        assert_eq!(cached, Some(16));
    }

    #[tokio::test]
    async fn singleton_flushes_and_full_window_preserves_tail_and_permits() {
        let pending = AsyncCachePending::new(4, 1);
        let hint = |p: &str| match pending.try_admit(p.into()) {
            AsyncCacheAdmission::Accepted(permit) => Hint::new(permit, None),
            _ => panic!("test queue should admit"),
        };
        let (tx, mut rx) = mpsc::channel(4);
        let one = time::timeout(
            Duration::from_secs(1),
            collect_window(&mut rx, hint("a"), 3),
        )
        .await
        .unwrap();
        assert_eq!(one.len(), 1);
        assert!(matches!(
            pending.try_admit("a".into()),
            AsyncCacheAdmission::AlreadyPending
        ));
        drop(one);
        tx.try_send(hint("b")).ok().unwrap();
        tx.try_send(hint("c")).ok().unwrap();
        let two = collect_window(&mut rx, hint("a"), 2).await;
        assert_eq!(two.len(), 2);
        assert_eq!(rx.try_recv().unwrap().permit.path, "c");
        drop(two);
        assert!(pending.paths.lock().is_empty());
    }
}
