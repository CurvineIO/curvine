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

use crate::master::MasterHandler;
use curvine_config::MasterConf;
use curvine_core_error::err_ext;
use curvine_core_error::ErrorExt;
use curvine_error::FsError;
use curvine_error::FsResult;
use curvine_fs_api::RpcCode;
use curvine_runtime::common::DurationUnit;
use mini_moka::sync::{Cache, CacheBuilder};
use num_enum::{FromPrimitive, IntoPrimitive};
use std::cell::RefCell;
use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

// Caching the client request, in the case of retry with the same request ID,
// the previous response is returned, which is thread-safe.
#[repr(i8)]
#[derive(Debug, IntoPrimitive, FromPrimitive, Copy, Clone, PartialEq)]
pub enum OperationStatus {
    #[num_enum(default)]
    Init,

    Success,
    Failed,
}

#[derive(Clone)]
pub struct FsRetryCache {
    cache: Arc<Cache<i64, OperationStatus>>,
    transition: Arc<Mutex<()>>,
}

impl FsRetryCache {
    pub fn new(capacity: u64, ttl: Duration) -> Self {
        let cache = CacheBuilder::new(capacity).time_to_live(ttl).build();
        Self {
            cache: Arc::new(cache),
            transition: Arc::new(Mutex::new(())),
        }
    }

    pub fn with_conf(conf: &MasterConf) -> FsResult<Option<FsRetryCache>> {
        if conf.retry_cache_enable {
            let ttl = DurationUnit::from_str(&conf.retry_cache_ttl)
                .map_err(FsError::from)
                .map_err(|e| {
                    e.ctx(format!(
                        "invalid master retry_cache_ttl: {}",
                        conf.retry_cache_ttl
                    ))
                })?
                .as_duration();
            let cache = Self::new(conf.retry_cache_size, ttl);
            Ok(Some(cache))
        } else {
            Ok(None)
        }
    }

    // Check whether it is a retry request.
    pub fn check_is_retry(&self, req_id: i64) -> FsResult<bool> {
        let _guard = self.transition.lock().unwrap_or_else(|e| e.into_inner());
        let result = match self.cache.get(&req_id) {
            None => {
                // First request.
                self.cache.insert(req_id, OperationStatus::Init);
                Ok(false)
            }

            Some(status) => match status {
                OperationStatus::Init => err_ext!(FsError::in_progress(req_id)),
                OperationStatus::Success => Ok(true),
                OperationStatus::Failed => {
                    self.cache.insert(req_id, OperationStatus::Init);
                    Ok(false)
                }
            },
        };
        RetryAttemptScope::mark(req_id, matches!(result, Ok(false)));
        result
    }

    pub fn get(&self, req_id: i64) -> Option<OperationStatus> {
        self.cache.get(&req_id)
    }

    pub fn complete(&self, req_id: i64, success: bool) {
        let status = if success {
            OperationStatus::Success
        } else {
            OperationStatus::Failed
        };
        let _guard = self.transition.lock().unwrap_or_else(|e| e.into_inner());
        if self.cache.get(&req_id) == Some(OperationStatus::Init) {
            self.cache.insert(req_id, status);
        }
    }
}

#[derive(Default)]
struct RetryAttemptState {
    owned: Vec<i64>,
    outcomes: HashMap<i64, bool>,
}

thread_local! {
    static RETRY_ATTEMPT_STATE: RefCell<Option<Arc<Mutex<RetryAttemptState>>>> =
        const { RefCell::new(None) };
}

pub(crate) struct RetryAttemptScope {
    previous: Option<Arc<Mutex<RetryAttemptState>>>,
}

impl RetryAttemptScope {
    fn enter(state: Arc<Mutex<RetryAttemptState>>) -> Self {
        let previous = RETRY_ATTEMPT_STATE.with(|slot| slot.borrow_mut().replace(state));
        Self { previous }
    }

    fn mark(req_id: i64, is_owner: bool) {
        if !is_owner {
            return;
        }
        let state = RETRY_ATTEMPT_STATE.with(|slot| slot.borrow().clone());
        let Some(state) = state else {
            return;
        };
        let mut state = state.lock().unwrap_or_else(|e| e.into_inner());
        if !state.owned.contains(&req_id) {
            state.owned.push(req_id);
        }
    }

    pub(crate) fn record_outcome(req_id: i64, success: bool) {
        let state = RETRY_ATTEMPT_STATE.with(|slot| slot.borrow().clone());
        let Some(state) = state else {
            return;
        };
        let mut state = state.lock().unwrap_or_else(|e| e.into_inner());
        if state.owned.contains(&req_id) {
            state.outcomes.insert(req_id, success);
        }
    }
}

impl Drop for RetryAttemptScope {
    fn drop(&mut self) {
        RETRY_ATTEMPT_STATE.with(|slot| {
            *slot.borrow_mut() = self.previous.take();
        });
    }
}

pub(crate) struct RetryCompletionGuard {
    cache: Option<FsRetryCache>,
    state: Option<Arc<Mutex<RetryAttemptState>>>,
}

impl RetryCompletionGuard {
    pub(crate) fn new(handler: &MasterHandler, code: RpcCode) -> Self {
        let cache = handler
            .retry_cache
            .clone()
            .filter(|_| MasterHandler::uses_retry_cache(code));
        let state = cache
            .as_ref()
            .map(|_| Arc::new(Mutex::new(RetryAttemptState::default())));
        Self { cache, state }
    }

    pub(crate) fn with_scope<T>(&self, f: impl FnOnce() -> T) -> T {
        let _scope = self
            .state
            .as_ref()
            .map(|state| RetryAttemptScope::enter(state.clone()));
        f()
    }

    pub(crate) fn finish(mut self, success: bool) {
        self.complete(Some(success));
    }

    fn complete(&mut self, response: Option<bool>) {
        let (Some(cache), Some(state)) = (self.cache.take(), self.state.take()) else {
            return;
        };
        let (owned, outcomes) = {
            let state = state.lock().unwrap_or_else(|e| e.into_inner());
            (state.owned.clone(), state.outcomes.clone())
        };
        for req_id in owned {
            let success = match response {
                None => false,
                Some(success) if outcomes.is_empty() => success,
                Some(_) => outcomes.get(&req_id).copied().unwrap_or(false),
            };
            cache.complete(req_id, success);
        }
    }
}

impl Drop for RetryCompletionGuard {
    fn drop(&mut self) {
        self.complete(None);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Barrier;

    fn concurrent_single_owner(cache: FsRetryCache, rounds: usize) -> Vec<usize> {
        let threads = 8;
        let barrier = Arc::new(Barrier::new(threads));
        let handles: Vec<_> = (0..threads)
            .map(|_| {
                let cache = cache.clone();
                let barrier = barrier.clone();
                std::thread::spawn(move || {
                    let mut owners = vec![0usize; rounds];
                    for (round, owner) in owners.iter_mut().enumerate() {
                        barrier.wait();
                        let result = cache.check_is_retry(round as i64 + 1);
                        assert!(matches!(result, Ok(false) | Err(FsError::InProgress(_))));
                        if matches!(result, Ok(false)) {
                            *owner += 1;
                        }
                    }
                    owners
                })
            })
            .collect();

        let mut totals = vec![0usize; rounds];
        for handle in handles {
            for (total, owner) in totals.iter_mut().zip(handle.join().unwrap()) {
                *total += owner;
            }
        }
        totals
    }

    #[test]
    fn failed_retry_restarts_as_init_and_can_complete_success() -> FsResult<()> {
        let cache = FsRetryCache::new(16, Duration::from_secs(60));
        assert!(!cache.check_is_retry(1)?);
        cache.complete(1, false);
        assert_eq!(cache.get(1), Some(OperationStatus::Failed));

        assert!(!cache.check_is_retry(1)?);
        assert_eq!(cache.get(1), Some(OperationStatus::Init));
        cache.complete(1, true);
        assert_eq!(cache.get(1), Some(OperationStatus::Success));
        assert!(cache.check_is_retry(1)?);
        Ok(())
    }

    #[test]
    fn concurrent_retry_after_failed_sees_in_progress() -> FsResult<()> {
        let cache = FsRetryCache::new(16, Duration::from_secs(60));
        assert!(!cache.check_is_retry(1)?);
        cache.complete(1, false);

        assert!(!cache.check_is_retry(1)?);
        let err = cache.check_is_retry(1).unwrap_err();
        assert!(matches!(err, FsError::InProgress(_)));
        assert_eq!(cache.get(1), Some(OperationStatus::Init));
        Ok(())
    }

    #[test]
    fn complete_only_finalizes_an_init_entry() -> FsResult<()> {
        let cache = FsRetryCache::new(16, Duration::from_secs(60));
        assert!(!cache.check_is_retry(1)?);
        cache.complete(1, true);
        cache.complete(1, false);
        assert_eq!(cache.get(1), Some(OperationStatus::Success));

        cache.complete(2, true);
        assert_eq!(cache.get(2), None);
        Ok(())
    }

    #[test]
    fn concurrent_first_requests_have_one_owner() {
        let cache = FsRetryCache::new(256, Duration::from_secs(60));
        let owners = concurrent_single_owner(cache, 32);
        assert!(owners.iter().all(|&count| count == 1), "{owners:?}");
    }

    #[test]
    fn concurrent_retries_after_failed_have_one_owner() {
        let cache = FsRetryCache::new(256, Duration::from_secs(60));
        for req_id in 1..=32 {
            assert!(!cache.check_is_retry(req_id).unwrap());
            cache.complete(req_id, false);
        }
        let owners = concurrent_single_owner(cache, 32);
        assert!(owners.iter().all(|&count| count == 1), "{owners:?}");
    }
}
