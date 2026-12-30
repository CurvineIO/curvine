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

use curvine_core_error::err_box;
use curvine_error::FsResult;
use curvine_fs_api::{ListStream, Path, StateWriter};
use curvine_model::FileStatus;
use futures::StreamExt;
use serde::Deserialize;
use std::collections::{HashSet, VecDeque};
use std::future::Future;
use std::sync::Arc;
use tokio::sync::{Mutex, MutexGuard};

use crate::FuseResult;

// Keep a few response batches for seekdir-heavy workloads while placing a
// strict per-handle bound on retained FileStatus values.
const CACHE_BATCHES: usize = 4;

struct ResumeState {
    skip_prefix: usize,
    skip_names: HashSet<String>,
}

struct InnerStream {
    stream: ListStream,
    stream_path: String,
    cache: VecDeque<Arc<FileStatus>>,
    base_off: usize,
    next_off: usize,
    eof: bool,
    resume: Option<ResumeState>,
}

impl InnerStream {
    pub fn new(stream: ListStream, stream_path: String) -> Self {
        Self {
            stream,
            stream_path,
            cache: VecDeque::new(),
            base_off: 0,
            next_off: 0,
            eof: false,
            resume: None,
        }
    }

    fn from_snapshot(
        stream: ListStream,
        stream_path: String,
        base_off: usize,
        next_off: usize,
        cache: Vec<FileStatus>,
    ) -> Self {
        if base_off.checked_add(cache.len()) != Some(next_off) {
            return Self::new(stream, stream_path);
        }

        let cache: VecDeque<Arc<FileStatus>> = cache.into_iter().map(Arc::new).collect();
        let skip_names = cache.iter().map(|status| status.name.clone()).collect();
        Self {
            stream,
            stream_path,
            cache,
            base_off,
            next_off,
            // The fresh listing is exhausted again: entries added while the
            // reload was in flight must still be returned after old names are
            // skipped.
            eof: false,
            resume: Some(ResumeState {
                skip_prefix: base_off,
                skip_names,
            }),
        }
    }

    fn should_skip_resume(&mut self, status: &FileStatus) -> bool {
        let Some(resume) = self.resume.as_mut() else {
            return false;
        };
        if resume.skip_prefix > 0 {
            resume.skip_prefix -= 1;
            return true;
        }
        resume.skip_names.remove(&status.name)
    }

    fn push(&mut self, status: FileStatus, keep_from: usize, cache_limit: usize) {
        self.cache.push_back(Arc::new(status));
        self.next_off += 1;

        while self.cache.len() > cache_limit && self.base_off < keep_from {
            self.cache.pop_front();
            self.base_off += 1;
        }
    }
}

#[derive(Deserialize)]
pub struct DirHandle {
    pub ino: u64,
    pub fh: u64,
    pub path: String,

    #[serde(skip, default)]
    stream: Option<Mutex<InnerStream>>,
    limit: usize,

    #[serde(default)]
    base_off: usize,
    #[serde(default)]
    next_off: usize,
    #[serde(default)]
    eof: bool,
    #[serde(default)]
    cache: Vec<FileStatus>,
}

impl DirHandle {
    pub fn new(ino: u64, fh: u64, path: &Path, limit: usize, stream: ListStream) -> Self {
        let path = path.clone_uri();
        Self {
            ino,
            fh,
            stream: Some(Mutex::new(InnerStream::new(stream, path.clone()))),
            path,
            limit,
            base_off: 0,
            next_off: 0,
            eof: false,
            cache: Vec::new(),
        }
    }

    pub async fn persist(&self, writer: &mut StateWriter) -> FuseResult<()> {
        #[derive(serde::Serialize)]
        struct PersistedDirHandle<'a> {
            ino: u64,
            fh: u64,
            path: &'a str,
            limit: usize,
            base_off: usize,
            next_off: usize,
            eof: bool,
            cache: &'a [FileStatus],
        }

        let (base_off, next_off, eof, cache) = match self.stream {
            Some(ref stream) => {
                let guard = stream.lock().await;
                (
                    guard.base_off,
                    guard.next_off,
                    guard.eof,
                    guard.cache.iter().map(|s| (**s).clone()).collect(),
                )
            }
            None => (self.base_off, self.next_off, self.eof, self.cache.clone()),
        };
        writer.write_struct(&PersistedDirHandle {
            ino: self.ino,
            fh: self.fh,
            path: &self.path,
            limit: self.limit,
            base_off,
            next_off,
            eof,
            cache: &cache,
        })?;
        Ok(())
    }

    async fn guard(&self) -> FsResult<MutexGuard<'_, InnerStream>> {
        match self.stream {
            Some(ref stream) => Ok(stream.lock().await),
            None => err_box!("path {} list stream not init", self.path),
        }
    }

    fn cache_limit(&self) -> usize {
        self.limit.saturating_mul(CACHE_BATCHES)
    }

    pub async fn get_batch<F, Fut>(
        &self,
        off: usize,
        current_path: &Path,
        new_stream: F,
    ) -> FuseResult<VecDeque<Arc<FileStatus>>>
    where
        F: FnOnce() -> Fut,
        Fut: Future<Output = FuseResult<ListStream>>,
    {
        let mut guard = self.guard().await?;
        let current_path = current_path.full_path();

        // Rename keeps an open directory fd valid, so a stream bound to an old
        // path must be rebuilt even when the requested cookie is still cached.
        if guard.stream_path != current_path || off < guard.base_off {
            *guard = InnerStream::new(new_stream().await?, current_path.to_string());
        }

        let target = off.saturating_add(self.limit);
        let cache_limit = self.cache_limit();

        while guard.next_off < target && !guard.eof {
            match guard.stream.next().await {
                Some(Ok(status)) => {
                    if guard.should_skip_resume(&status) {
                        continue;
                    }
                    guard.push(status, off, cache_limit)
                }
                Some(Err(e)) => return Err(e.into()),
                None => guard.eof = true,
            }
        }

        let start = off.saturating_sub(guard.base_off);
        Ok(guard
            .cache
            .iter()
            .skip(start)
            .take(self.limit)
            .cloned()
            .collect())
    }

    pub fn set_stream(&mut self, path: &Path, stream: ListStream) {
        self.path = path.clone_uri();
        let stream = InnerStream::from_snapshot(
            stream,
            self.path.clone(),
            self.base_off,
            self.next_off,
            std::mem::take(&mut self.cache),
        );
        self.base_off = 0;
        self.next_off = 0;
        self.eof = false;
        self.stream.replace(Mutex::new(stream));
    }
}

#[cfg(test)]
mod tests {
    use super::DirHandle;
    use crate::FuseError;
    use curvine_fs_api::{ListStream, Path};
    use curvine_model::FileStatus;
    use curvine_runtime::runtime::{AsyncRuntime, RpcRuntime};
    use std::cell::Cell;
    use std::sync::Arc;

    fn entries(names: &[&str]) -> Vec<FileStatus> {
        names
            .iter()
            .enumerate()
            .map(|(index, name)| FileStatus::with_name(index as i64 + 10, name.to_string(), false))
            .collect()
    }

    fn test_entries() -> Vec<FileStatus> {
        entries(&["a", "b", "c", "d", "e", "f", "g", "h", "i", "j"])
    }

    fn names(batch: impl IntoIterator<Item = Arc<FileStatus>>) -> Vec<String> {
        batch
            .into_iter()
            .map(|status| status.name.clone())
            .collect()
    }

    #[test]
    fn batches_support_backward_seek_and_rewind() {
        let rt = AsyncRuntime::single();
        rt.block_on(async {
            let path = Path::from_str("/d").unwrap();
            let handle = DirHandle::new(1, 1, &path, 2, ListStream::from_vec(test_entries()));
            let resets = Cell::new(0);

            let fresh = || {
                resets.set(resets.get() + 1);
                async { Ok::<_, FuseError>(ListStream::from_vec(test_entries())) }
            };

            assert_eq!(
                names(handle.get_batch(0, &path, fresh).await.unwrap()),
                ["a", "b"]
            );
            assert_eq!(
                names(handle.get_batch(2, &path, fresh).await.unwrap()),
                ["c", "d"]
            );
            assert_eq!(
                names(handle.get_batch(4, &path, fresh).await.unwrap()),
                ["e", "f"]
            );
            assert_eq!(
                names(handle.get_batch(6, &path, fresh).await.unwrap()),
                ["g", "h"]
            );
            assert_eq!(
                names(handle.get_batch(8, &path, fresh).await.unwrap()),
                ["i", "j"]
            );
            assert!(handle.get_batch(10, &path, fresh).await.unwrap().is_empty());

            // Offset 2 is still in the retained four-batch window.
            assert_eq!(
                names(handle.get_batch(2, &path, fresh).await.unwrap()),
                ["c", "d"]
            );
            assert_eq!(resets.get(), 0);

            // Offset 0 has fallen out of the window and is recovered by replay.
            assert_eq!(
                names(handle.get_batch(0, &path, fresh).await.unwrap()),
                ["a", "b"]
            );
            assert_eq!(resets.get(), 1);

            let guard = handle.guard().await.unwrap();
            assert!(guard.cache.len() <= handle.cache_limit());
            assert_eq!(guard.base_off, 0);
        });
    }

    #[test]
    fn fresh_stream_can_resume_from_nonzero_offset() {
        let rt = AsyncRuntime::single();
        rt.block_on(async {
            let path = Path::from_str("/d").unwrap();
            let handle = DirHandle::new(1, 1, &path, 2, ListStream::from_vec(test_entries()));
            let resets = Cell::new(0);

            let fresh = || {
                resets.set(resets.get() + 1);
                async { Ok::<_, FuseError>(ListStream::from_vec(test_entries())) }
            };

            assert_eq!(
                names(handle.get_batch(9, &path, fresh).await.unwrap()),
                ["j"]
            );
            assert_eq!(resets.get(), 0);

            assert_eq!(
                names(handle.get_batch(1, &path, fresh).await.unwrap()),
                ["b", "c"]
            );
            assert_eq!(resets.get(), 1);

            let guard = handle.guard().await.unwrap();
            assert!(guard.cache.len() <= handle.cache_limit());
            assert_eq!(guard.base_off, 0);
        });
    }

    #[test]
    fn rename_then_rewind_rebuilds_from_current_path() {
        let rt = AsyncRuntime::single();
        rt.block_on(async {
            let old_path = Path::from_str("/old/d").unwrap();
            let new_path = Path::from_str("/new/d").unwrap();
            let handle = DirHandle::new(1, 1, &old_path, 2, ListStream::from_vec(test_entries()));
            let resets = Cell::new(0);

            let fresh = || {
                resets.set(resets.get() + 1);
                async { Ok::<_, FuseError>(ListStream::from_vec(test_entries())) }
            };

            assert_eq!(
                names(handle.get_batch(8, &old_path, fresh).await.unwrap()),
                ["i", "j"]
            );
            assert_eq!(resets.get(), 0);

            // The inode is now reachable through a different path. Rewinding the
            // still-open handle must rebuild from that path, not DirHandle.path.
            assert_eq!(
                names(handle.get_batch(0, &new_path, fresh).await.unwrap()),
                ["a", "b"]
            );
            assert_eq!(resets.get(), 1);

            let guard = handle.guard().await.unwrap();
            assert_eq!(guard.stream_path, new_path.full_path());
        });
    }

    fn restored_handle(base_off: usize, next_off: usize, cached: Vec<FileStatus>) -> DirHandle {
        DirHandle {
            ino: 1,
            fh: 1,
            path: "/d".to_string(),
            stream: None,
            limit: 2,
            base_off,
            next_off,
            eof: true,
            cache: cached,
        }
    }

    #[test]
    fn restored_handle_skips_cached_names_and_emits_new_entries() {
        let rt = AsyncRuntime::single();
        rt.block_on(async {
            let path = Path::from_str("/d").unwrap();
            let mut handle = restored_handle(0, 4, entries(&["a", "b", "c", "d"]));
            // A new entry appeared while the reload was in flight. Resuming the
            // persisted cookie must not duplicate a-d and must still return e and
            // the new entry instead of skipping them.
            handle.set_stream(
                &path,
                ListStream::from_vec(entries(&["a", "new", "b", "c", "d", "e"])),
            );
            let fresh = || async { Ok::<_, FuseError>(ListStream::from_vec(Vec::new())) };

            assert_eq!(
                names(handle.get_batch(4, &path, fresh).await.unwrap()),
                ["new", "e"]
            );
        });
    }

    #[test]
    fn restored_handle_with_expired_window_resumes_at_persisted_offset() {
        let rt = AsyncRuntime::single();
        rt.block_on(async {
            let path = Path::from_str("/d").unwrap();
            let mut handle = restored_handle(4, 6, entries(&["e", "f"]));
            handle.set_stream(
                &path,
                ListStream::from_vec(entries(&["a", "b", "c", "d", "e", "f", "g"])),
            );
            let fresh = || async { Ok::<_, FuseError>(ListStream::from_vec(Vec::new())) };

            assert_eq!(
                names(handle.get_batch(6, &path, fresh).await.unwrap()),
                ["g"]
            );
        });
    }
}
