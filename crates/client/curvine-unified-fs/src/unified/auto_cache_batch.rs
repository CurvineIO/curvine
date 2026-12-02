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
            let supported = match capability {
                Some((expires, supported)) if Instant::now() < expires => supported,
                _ => match client.load_hint_limit().await {
                    Ok(value) => {
                        capability = Some((Instant::now() + CAPABILITY_TTL, value));
                        value
                    }
                    Err(err) => {
                        warn!("cannot query batch Load capabilities: {}", err);
                        continue;
                    }
                },
            };
            let fs = fs.clone();
            let client = client.clone();
            fs.fs_context().clone_runtime().spawn(async move {
                let _slot = slot;
                let time = TimeSpent::new();
                if let Some(max_items) = supported {
                    for chunk in hints.chunks(max_items) {
                        flush(&fs, &client, chunk).await;
                    }
                } else {
                    for hint in &hints {
                        legacy_hint(&fs, &client, &hint.permit.path).await;
                    }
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

async fn legacy_hint(fs: &UnifiedFileSystem, client: &TransferClient, path: &str) {
    let result = async {
        let command = fs.cache_transfer_command(&Path::from_str(path)?).await?;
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

async fn flush(fs: &UnifiedFileSystem, client: &TransferClient, hints: &[Hint]) {
    let mut groups: HashMap<String, (Arc<MountValue>, Vec<String>)> = HashMap::new();
    for hint in hints {
        let result = async {
            let mount = mount_for_hint(fs, hint).await?;
            let key = mount
                .info
                .load_hint_fingerprint()
                .map_err(|_| FsError::common("invalid mount configuration"))?;
            Ok::<_, FsError>((key, mount))
        }
        .await;
        match result {
            Ok((key, mount)) => groups
                .entry(key)
                .or_insert_with(|| (mount, Vec::new()))
                .1
                .push(hint.permit.path.clone()),
            Err(err) => warn!("cannot resolve auto-cache hint: {}", err),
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
                submit_group(fs, client, req).await;
                req = base.clone();
                req.request_id = Utils::uuid();
                bytes = overhead;
            }
            bytes += cost;
            req.sources.push(path);
        }
        if !req.sources.is_empty() {
            submit_group(fs, client, req).await;
        }
    }
}

async fn submit_group(
    fs: &UnifiedFileSystem,
    client: &TransferClient,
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
                    legacy_hint(fs, client, path).await;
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
