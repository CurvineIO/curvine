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

//! Zero-heap-allocation RDMA completion handles and 64-bit `wr_id` waiter table.

use crate::error::{RdmaError, RdmaResult};
use parking_lot::Mutex;
use std::collections::VecDeque;
use std::fmt;
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::task::{Context, Poll, Waker};

pub(crate) const MAX_24BIT: u32 = 0x00ff_ffff;
const DEFAULT_WAITER_SLOTS: usize = 1024;

/// Packs the canonical 64-bit `wr_id` bitfield (`SPEC-RDMA-AGENT-001` §2.2):
/// - `[63..48]` (16 bits): `generation_tag`
/// - `[47..24]` (24 bits): `endpoint_idx`
/// - `[23..0]`  (24 bits): `waiter_slot`
pub fn pack_wr_id(generation_tag: u16, endpoint_idx: u32, waiter_slot: u32) -> RdmaResult<u64> {
    if endpoint_idx > MAX_24BIT || waiter_slot > MAX_24BIT {
        return Err(RdmaError::InvalidToken(format!(
            "wr_id component exceeds 24-bit limit: endpoint_idx={endpoint_idx}, waiter_slot={waiter_slot}"
        )));
    }
    Ok(((generation_tag as u64) << 48)
        | (((endpoint_idx & MAX_24BIT) as u64) << 24)
        | ((waiter_slot & MAX_24BIT) as u64))
}

/// Unpacks `(generation_tag, endpoint_idx, waiter_slot)` from a 64-bit `wr_id`.
#[inline]
pub fn unpack_wr_id(wr_id: u64) -> (u16, u32, u32) {
    let generation_tag = (wr_id >> 48) as u16;
    let endpoint_idx = ((wr_id >> 24) as u32) & MAX_24BIT;
    let waiter_slot = (wr_id as u32) & MAX_24BIT;
    (generation_tag, endpoint_idx, waiter_slot)
}

/// Non-blocking drain hook invoked when an in-flight `CompletionFuture` is dropped.
pub trait DrainTrigger: Send + Sync {
    fn trigger_drain_and_close(&self);
}

enum SlotState {
    Free {
        generation: u16,
    },
    Armed {
        generation: u16,
        endpoint_idx: u32,
        claimed: bool,
        waker: Option<Waker>,
    },
    Completed {
        generation: u16,
        endpoint_idx: u32,
        claimed: bool,
        result: Option<RdmaResult<()>>,
    },
    Cancelled {
        generation: u16,
        endpoint_idx: u32,
    },
    Retired,
}

struct FreePool {
    indices: VecDeque<u32>,
    retired: usize,
}

/// Fixed-capacity pre-allocated waiter table mapping 64-bit `wr_id` values to futures
/// without per-IO heap allocations.
pub struct WaiterTable {
    slots: Box<[Mutex<SlotState>]>,
    free_pool: Mutex<FreePool>,
    in_flight: AtomicUsize,
}

impl WaiterTable {
    /// Creates a waiter table with `capacity` reusable slots (default 1024 when `0` is passed).
    pub fn new(capacity: usize) -> Arc<Self> {
        let cap = if capacity == 0 {
            DEFAULT_WAITER_SLOTS
        } else {
            capacity.min((MAX_24BIT as usize) + 1)
        };
        let mut slots = Vec::with_capacity(cap);
        let mut free = VecDeque::with_capacity(cap);
        for idx in 0..cap {
            slots.push(Mutex::new(SlotState::Free { generation: 1 }));
            free.push_back(idx as u32);
        }
        Arc::new(Self {
            slots: slots.into_boxed_slice(),
            free_pool: Mutex::new(FreePool {
                indices: free,
                retired: 0,
            }),
            in_flight: AtomicUsize::new(0),
        })
    }

    pub fn in_flight_count(&self) -> usize {
        self.in_flight.load(Ordering::Acquire)
    }

    /// Allocates a waiter slot and returns its packed 64-bit `wr_id`.
    pub fn allocate(&self, endpoint_idx: u32) -> RdmaResult<u64> {
        if endpoint_idx > MAX_24BIT || self.slots.len().saturating_sub(1) > MAX_24BIT as usize {
            return Err(RdmaError::InvalidToken(format!(
                "endpoint_idx {endpoint_idx} or table capacity exceeds 24-bit limit"
            )));
        }
        let slot_idx = {
            let mut free = self.free_pool.lock();
            match free.indices.pop_front() {
                Some(idx) => idx,
                None if free.retired >= self.slots.len() => {
                    return Err(RdmaError::QpFatal(
                        "waiter wr_id generation space exhausted; rotate endpoint".to_string(),
                    ));
                }
                None => return Err(RdmaError::PoolExhausted),
            }
        };
        let generation = {
            let mut guard = self.slots[slot_idx as usize].lock();
            let generation = match *guard {
                SlotState::Free { generation } => generation,
                _ => unreachable!("free list returned non-free waiter slot {slot_idx}"),
            };
            *guard = SlotState::Armed {
                generation,
                endpoint_idx,
                claimed: false,
                waker: None,
            };
            generation
        };
        let wr_id = pack_wr_id(generation, endpoint_idx, slot_idx)?;
        self.in_flight.fetch_add(1, Ordering::AcqRel);
        Ok(wr_id)
    }

    /// Atomically claims exclusive `CompletionFuture` ownership for a freshly allocated slot.
    ///
    /// Returns `false` if the slot is already claimed, cancelled, recycled, or foreign.
    fn claim_slot(&self, wr_id: u64) -> bool {
        let (generation, endpoint_idx, slot_idx) = unpack_wr_id(wr_id);
        let Some(slot) = self.slots.get(slot_idx as usize) else {
            return false;
        };
        let mut guard = slot.lock();
        match &mut *guard {
            SlotState::Armed {
                generation: slot_gen,
                endpoint_idx: slot_ep,
                claimed,
                ..
            }
            | SlotState::Completed {
                generation: slot_gen,
                endpoint_idx: slot_ep,
                claimed,
                ..
            } if *slot_gen == generation && *slot_ep == endpoint_idx && !*claimed => {
                *claimed = true;
                true
            }
            _ => false,
        }
    }

    /// Immediately releases a slot that was allocated on a submission path that failed
    /// before handoff to the transport driver.
    pub fn abandon_allocated(&self, wr_id: u64) {
        let (generation, endpoint_idx, slot_idx) = unpack_wr_id(wr_id);
        let Some(slot) = self.slots.get(slot_idx as usize) else {
            return;
        };
        let mut old_waker: Option<Waker> = None;
        let mut old_result: Option<RdmaResult<()>> = None;
        let next_state = {
            let mut guard = slot.lock();
            match &mut *guard {
                SlotState::Armed {
                    generation: slot_gen,
                    endpoint_idx: slot_ep,
                    claimed,
                    waker,
                } if *slot_gen == generation && *slot_ep == endpoint_idx && !*claimed => {
                    old_waker = waker.take();
                    let recycled = Self::advance_slot_state(generation);
                    let pushed = !matches!(recycled, SlotState::Retired);
                    *guard = recycled;
                    Some(pushed)
                }
                SlotState::Completed {
                    generation: slot_gen,
                    endpoint_idx: slot_ep,
                    claimed,
                    result,
                } if *slot_gen == generation && *slot_ep == endpoint_idx && !*claimed => {
                    old_result = result.take();
                    let recycled = Self::advance_slot_state(generation);
                    let pushed = !matches!(recycled, SlotState::Retired);
                    *guard = recycled;
                    Some(pushed)
                }
                _ => None,
            }
        };
        drop(old_waker);
        drop(old_result);
        if let Some(requeue) = next_state {
            self.in_flight.fetch_sub(1, Ordering::AcqRel);
            let mut free = self.free_pool.lock();
            if requeue {
                free.indices.push_back(slot_idx);
            } else {
                free.retired += 1;
            }
        }
    }

    fn advance_slot_state(generation: u16) -> SlotState {
        match generation.checked_add(1) {
            Some(next_gen) => SlotState::Free {
                generation: next_gen,
            },
            None => SlotState::Retired,
        }
    }

    /// Completes a previously allocated `wr_id`. Ignores stale generations or foreign endpoints safely.
    pub fn complete(&self, wr_id: u64, res: RdmaResult<()>) {
        let (generation, endpoint_idx, slot_idx) = unpack_wr_id(wr_id);
        let Some(slot) = self.slots.get(slot_idx as usize) else {
            return;
        };

        let mut wake: Option<Waker> = None;
        let mut recycle: Option<bool> = None;
        let mut unused_res: Option<RdmaResult<()>> = Some(res);
        let mut matched = true;

        {
            let mut guard = slot.lock();
            match &mut *guard {
                SlotState::Armed {
                    generation: slot_gen,
                    endpoint_idx: slot_ep,
                    claimed,
                    waker,
                } if *slot_gen == generation && *slot_ep == endpoint_idx => {
                    wake = waker.take();
                    let was_claimed = *claimed;
                    *guard = SlotState::Completed {
                        generation,
                        endpoint_idx,
                        claimed: was_claimed,
                        result: unused_res.take(),
                    };
                }
                SlotState::Cancelled {
                    generation: slot_gen,
                    endpoint_idx: slot_ep,
                } if *slot_gen == generation && *slot_ep == endpoint_idx => {
                    let next = Self::advance_slot_state(generation);
                    let requeue = !matches!(next, SlotState::Retired);
                    *guard = next;
                    recycle = Some(requeue);
                }
                _ => {
                    // Stale CQE for an earlier generation, foreign endpoint, or already finished slot.
                    matched = false;
                }
            }
        }
        drop(unused_res);
        if !matched {
            return;
        }

        if let Some(requeue) = recycle {
            self.in_flight.fetch_sub(1, Ordering::AcqRel);
            let mut free = self.free_pool.lock();
            if requeue {
                free.indices.push_back(slot_idx);
            } else {
                free.retired += 1;
            }
        } else if let Some(w) = wake {
            crate::cq_reactor::wake_waker_isolated(w);
        }
    }

    /// Fails all currently armed or cancelled slots after transport teardown/drain without
    /// invoking registered wakers while the caller holds endpoint locks.
    pub fn fail_all_pending_deferred(&self, err: &RdmaError) -> Vec<Waker> {
        // Normalize before taking any slot locks so a custom `std::error::Error` `Display` impl
        // cannot reenter `WaiterTable` while a slot mutex is held.
        let summary = err.clone_summary();
        let mut wakers = Vec::new();
        let mut freed_indices = Vec::new();
        let mut retired_count = 0usize;

        for (idx, slot) in self.slots.iter().enumerate() {
            let mut guard = slot.lock();
            match &mut *guard {
                SlotState::Armed {
                    generation,
                    endpoint_idx,
                    claimed,
                    waker,
                } => {
                    let gen_val = *generation;
                    let ep_val = *endpoint_idx;
                    let was_claimed = *claimed;
                    if let Some(w) = waker.take() {
                        wakers.push(w);
                    }
                    *guard = SlotState::Completed {
                        generation: gen_val,
                        endpoint_idx: ep_val,
                        claimed: was_claimed,
                        result: Some(Err(summary.clone_summary())),
                    };
                }
                SlotState::Cancelled { generation, .. } => {
                    let next = Self::advance_slot_state(*generation);
                    let requeue = !matches!(next, SlotState::Retired);
                    *guard = next;
                    if requeue {
                        freed_indices.push(idx as u32);
                    } else {
                        retired_count += 1;
                    }
                }
                SlotState::Free { .. } | SlotState::Completed { .. } | SlotState::Retired => {}
            }
        }

        let total_reclaimed = freed_indices.len() + retired_count;
        if total_reclaimed > 0 {
            self.in_flight.fetch_sub(total_reclaimed, Ordering::AcqRel);
            let mut free = self.free_pool.lock();
            free.retired += retired_count;
            free.indices.extend(freed_indices);
        }
        wakers
    }

    /// Fails all currently armed or cancelled slots and immediately wakes waiting futures.
    pub fn fail_all_pending(&self, err: &RdmaError) {
        for waker in self.fail_all_pending_deferred(err) {
            waker.wake();
        }
    }

    fn poll_slot(&self, wr_id: u64, cx: &mut Context<'_>) -> Poll<RdmaResult<()>> {
        let (generation, endpoint_idx, slot_idx) = unpack_wr_id(wr_id);
        let Some(slot) = self.slots.get(slot_idx as usize) else {
            return Poll::Ready(Err(RdmaError::InvalidToken(
                "waiter slot index out of range".to_string(),
            )));
        };

        // Never invoke `Waker::clone` or `Waker::drop` while holding `slot.lock()`, because a
        // custom waker callback may reenter `WaiterTable` on the same thread.
        let mut cloned_waker: Option<Waker> = None;
        let mut old_waker: Option<Waker> = None;
        let result_to_return = loop {
            let mut guard = slot.lock();
            match &mut *guard {
                SlotState::Completed {
                    generation: slot_gen,
                    endpoint_idx: slot_ep,
                    result,
                    ..
                } if *slot_gen == generation && *slot_ep == endpoint_idx => {
                    let res = result.take().unwrap_or(Err(RdmaError::Cancelled));
                    let next = Self::advance_slot_state(generation);
                    let requeue = !matches!(next, SlotState::Retired);
                    *guard = next;
                    break Some((res, requeue));
                }
                SlotState::Armed {
                    generation: slot_gen,
                    endpoint_idx: slot_ep,
                    waker,
                    ..
                } if *slot_gen == generation && *slot_ep == endpoint_idx => {
                    let needs_update = match waker {
                        Some(existing) => !existing.will_wake(cx.waker()),
                        None => true,
                    };
                    if !needs_update {
                        break None;
                    }
                    if let Some(new_waker) = cloned_waker.take() {
                        old_waker = waker.replace(new_waker);
                        break None;
                    }
                    drop(guard);
                    cloned_waker = Some(cx.waker().clone());
                }
                _ => {
                    drop(guard);
                    drop(cloned_waker);
                    return Poll::Ready(Err(RdmaError::Cancelled));
                }
            }
        };
        drop(cloned_waker);
        drop(old_waker);

        if let Some((res, requeue)) = result_to_return {
            self.in_flight.fetch_sub(1, Ordering::AcqRel);
            let mut free = self.free_pool.lock();
            if requeue {
                free.indices.push_back(slot_idx);
            } else {
                free.retired += 1;
            }
            Poll::Ready(res)
        } else {
            Poll::Pending
        }
    }

    /// Marks an unfinished slot cancelled on future drop.
    ///
    /// Returns `true` if the operation was still `Armed` in hardware/transport and requires
    /// triggering non-blocking `force_drain_and_close()`.
    fn cancel_slot(&self, wr_id: u64) -> bool {
        let (generation, endpoint_idx, slot_idx) = unpack_wr_id(wr_id);
        let Some(slot) = self.slots.get(slot_idx as usize) else {
            return false;
        };

        let mut reclaim_now: Option<bool> = None;
        let mut trigger_drain = false;
        let mut old_waker: Option<Waker> = None;
        let mut old_result: Option<RdmaResult<()>> = None;
        {
            let mut guard = slot.lock();
            match &mut *guard {
                SlotState::Armed {
                    generation: slot_gen,
                    endpoint_idx: slot_ep,
                    waker,
                    ..
                } if *slot_gen == generation && *slot_ep == endpoint_idx => {
                    old_waker = waker.take();
                    *guard = SlotState::Cancelled {
                        generation,
                        endpoint_idx,
                    };
                    trigger_drain = true;
                }
                SlotState::Completed {
                    generation: slot_gen,
                    endpoint_idx: slot_ep,
                    result,
                    ..
                } if *slot_gen == generation && *slot_ep == endpoint_idx => {
                    old_result = result.take();
                    let next = Self::advance_slot_state(generation);
                    let requeue = !matches!(next, SlotState::Retired);
                    *guard = next;
                    reclaim_now = Some(requeue);
                }
                _ => {}
            }
        }
        drop(old_waker);
        drop(old_result);

        if let Some(requeue) = reclaim_now {
            self.in_flight.fetch_sub(1, Ordering::AcqRel);
            let mut free = self.free_pool.lock();
            if requeue {
                free.indices.push_back(slot_idx);
            } else {
                free.retired += 1;
            }
        }
        trigger_drain
    }
}

impl fmt::Debug for WaiterTable {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("WaiterTable")
            .field("capacity", &self.slots.len())
            .field("in_flight", &self.in_flight_count())
            .finish()
    }
}

enum CompletionState {
    Ready(Option<RdmaResult<()>>),
    Pending {
        table: Arc<WaiterTable>,
        wr_id: u64,
        drain_trigger: Option<Arc<dyn DrainTrigger>>,
        finished: bool,
    },
}

/// Zero-heap-allocation completion handle returned by `RdmaEndpoint::post_write` and `post_read`.
pub struct CompletionFuture {
    state: CompletionState,
}

impl CompletionFuture {
    /// Creates an already-resolved completion without touching a waiter table.
    pub fn ready(res: RdmaResult<()>) -> Self {
        Self {
            state: CompletionState::Ready(Some(res)),
        }
    }

    /// Creates a waiter-slot-backed completion, enforcing single ownership of `wr_id`.
    ///
    /// If `wr_id` is invalid, already completed/cancelled, or already claimed by another
    /// `CompletionFuture`, returns an immediately resolved `Err(RdmaError::InvalidToken)` future
    /// without disturbing the existing waiter slot.
    pub fn pending(
        table: Arc<WaiterTable>,
        wr_id: u64,
        drain_trigger: Option<Arc<dyn DrainTrigger>>,
    ) -> Self {
        if !table.claim_slot(wr_id) {
            return Self::ready(Err(RdmaError::InvalidToken(
                "waiter slot is invalid or already claimed by another CompletionFuture".to_string(),
            )));
        }
        Self {
            state: CompletionState::Pending {
                table,
                wr_id,
                drain_trigger,
                finished: false,
            },
        }
    }
}

impl Future for CompletionFuture {
    type Output = RdmaResult<()>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();
        match &mut this.state {
            CompletionState::Ready(res) => {
                Poll::Ready(res.take().expect("CompletionFuture polled after Ready"))
            }
            CompletionState::Pending {
                table,
                wr_id,
                finished,
                ..
            } => {
                if *finished {
                    return Poll::Ready(Err(RdmaError::Cancelled));
                }
                match table.poll_slot(*wr_id, cx) {
                    Poll::Ready(res) => {
                        *finished = true;
                        Poll::Ready(res)
                    }
                    Poll::Pending => Poll::Pending,
                }
            }
        }
    }
}

impl Drop for CompletionFuture {
    fn drop(&mut self) {
        if let CompletionState::Pending {
            table,
            wr_id,
            drain_trigger,
            finished,
        } = &mut self.state
        {
            if !*finished && table.cancel_slot(*wr_id) {
                if let Some(trigger) = drain_trigger.as_ref() {
                    trigger.trigger_drain_and_close();
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn complete_isolates_panicking_waker_with_panicking_payload_drop() {
        struct PanicPayloadDrop;
        impl Drop for PanicPayloadDrop {
            fn drop(&mut self) {
                panic!("secondary drop panic");
            }
        }
        struct OuterPanicWaker;
        impl std::task::Wake for OuterPanicWaker {
            fn wake(self: Arc<Self>) {
                std::panic::panic_any(PanicPayloadDrop);
            }
        }
        let table = Arc::new(WaiterTable::new(4));
        let mut fut =
            CompletionFuture::pending(Arc::clone(&table), table.allocate(0).unwrap(), None);
        let waker = Waker::from(Arc::new(OuterPanicWaker));
        let mut cx = Context::from_waker(&waker);
        assert!(matches!(Pin::new(&mut fut).poll(&mut cx), Poll::Pending));
        let wr_id = match fut.state {
            CompletionState::Pending { wr_id, .. } => wr_id,
            CompletionState::Ready(_) => unreachable!(),
        };
        table.complete(wr_id, Ok(()));
        assert!(matches!(
            Pin::new(&mut fut).poll(&mut cx),
            Poll::Ready(Ok(()))
        ));
    }
}
