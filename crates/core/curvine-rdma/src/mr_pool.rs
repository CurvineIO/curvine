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

//! 2 MiB-aligned RDMA memory pool (`MrPool`), zero-copy `Bytes::from_owner(MrSliceOwner)`,
//! multi-replica fan-out remote tracking, and autonomous cancellation quarantine.

use crate::backend::{RdmaBackend, RdmaEndpoint};
use crate::error::{RdmaError, RdmaResult};
use crate::types::{
    MemKind, RailRkey, RdmaReadReq, RdmaWriteReq, RegisteredMr, RemoteToken,
    REMOTE_TOKEN_ADDR_ALIGN,
};
use bytes::Bytes;
use parking_lot::Mutex;
use std::collections::VecDeque;
use std::ptr::{self, NonNull};
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, Ordering};
use std::sync::{Arc, OnceLock, Weak};
use std::task::{Context, Poll, Wake, Waker};
use std::time::Duration;
use tokio::sync::Semaphore;

/// Mandatory 2 MiB slab virtual address and length alignment (`SPEC-RDMA-001` §4.2).
pub const MR_SLAB_ALIGN: usize = 2 * 1024 * 1024;

/// Default slab allocation granularity (`256 MiB`).
pub const DEFAULT_SLAB_BYTES: usize = 256 * 1024 * 1024;

/// Maximum configured slice size (`16 MiB`).
pub const MAX_SLICE_BYTES: usize = 16 * 1024 * 1024;

/// Maximum pool size (in 2 MiB units) for exact DP slab planning (`16 GiB`); larger pools peel
/// high-efficiency slabs into an exact candidate DP tail.
const MAX_EXACT_DP_UNITS: usize = 8192;

/// Configuration for [`MrPool`].
#[derive(Debug, Clone)]
pub struct MrPoolConfig {
    /// Total memory pool capacity in bytes (must be a non-zero multiple of 2 MiB).
    pub pool_bytes: usize,
    /// Fixed slice size in bytes (multiple of 4096B, `<= 16 MiB`, `<= pool_bytes`).
    pub slice_bytes: usize,
    /// Target slab size in bytes (multiple of 2 MiB, `>= slice_bytes`; clamped to `pool_bytes` by [`Self::new`]).
    pub slab_bytes: usize,
    /// Attempt `MAP_HUGETLB | MAP_HUGE_2MB` static hugepages first and fall back to THP (`MADV_HUGEPAGE`).
    pub hugepage: bool,
    /// Memory backing tag passed to `RdmaBackend::register_mr`.
    pub mem_kind: MemKind,
    /// Optional upper bound overriding reported `RailInfo::max_mr_size` (primarily for tests).
    pub max_mr_size_override: Option<u64>,
}

impl MrPoolConfig {
    /// Creates a validated-default [`MrPoolConfig`] with `slab_bytes = min(256 MiB, pool_bytes)`.
    pub fn new(pool_bytes: usize, slice_bytes: usize) -> Self {
        let slab_bytes = DEFAULT_SLAB_BYTES.min(pool_bytes).max(MR_SLAB_ALIGN);
        Self {
            pool_bytes,
            slice_bytes,
            slab_bytes,
            hugepage: true,
            mem_kind: MemKind::HostPinned,
            max_mr_size_override: None,
        }
    }

    pub fn validate(&self) -> RdmaResult<()> {
        if self.pool_bytes == 0 || !self.pool_bytes.is_multiple_of(MR_SLAB_ALIGN) {
            return Err(RdmaError::InvalidToken(format!(
                "mr pool_bytes ({}) must be a non-zero multiple of {} bytes",
                self.pool_bytes, MR_SLAB_ALIGN
            )));
        }
        let align = REMOTE_TOKEN_ADDR_ALIGN as usize;
        if self.slice_bytes == 0
            || !self.slice_bytes.is_multiple_of(align)
            || self.slice_bytes > MAX_SLICE_BYTES
        {
            return Err(RdmaError::InvalidToken(format!(
                "mr slice_bytes ({}) must be non-zero, a multiple of {}B, and <= {}B",
                self.slice_bytes, align, MAX_SLICE_BYTES
            )));
        }
        if self.slab_bytes == 0
            || !self.slab_bytes.is_multiple_of(MR_SLAB_ALIGN)
            || self.slab_bytes < self.slice_bytes
        {
            return Err(RdmaError::InvalidToken(format!(
                "mr slab_bytes ({}) must be a non-zero multiple of {}B and >= slice_bytes ({})",
                self.slab_bytes, MR_SLAB_ALIGN, self.slice_bytes
            )));
        }
        if self.pool_bytes < self.slice_bytes {
            return Err(RdmaError::InvalidToken(format!(
                "mr pool_bytes ({}) must be >= slice_bytes ({})",
                self.pool_bytes, self.slice_bytes
            )));
        }
        if !matches!(self.mem_kind, MemKind::HostPinned) {
            return Err(RdmaError::InvalidToken(
                "anonymous-mmap MrPool currently supports only MemKind::HostPinned".to_string(),
            ));
        }
        Ok(())
    }
}

/// Snapshot of [`MrPool`] occupancy, slab layout, and quarantine counters.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MrPoolStats {
    pub capacity_slots: usize,
    pub slice_bytes: usize,
    pub total_bytes: u64,
    pub slab_count: usize,
    pub sub_mr_count: usize,
    pub free_slots: usize,
    pub armed_slots: usize,
    pub quarantined_slots: usize,
    pub quarantine_events_total: u64,
    pub hugepage_slabs: usize,
    pub thp_fallback_slabs: usize,
}

struct PoolMetrics {
    // Packed atomic counters: `[0..21) free | [21..42) armed | [42..63) quarantined`.
    // Single-instruction `fetch_add` deltas guarantee `free + armed + quarantined == capacity_slots`
    // in every concurrent `stats()` snapshot.
    slot_counts: AtomicU64,
    quarantine_events_total: AtomicU64,
}

const SLOT_COUNT_MASK: u64 = 0x001f_ffff;
const ARMED_SHIFT: u32 = 21;
const QUARANTINED_SHIFT: u32 = 42;
const DELTA_FREE_TO_ARMED: u64 = (1u64 << ARMED_SHIFT).wrapping_sub(1);
const DELTA_ARMED_TO_FREE: u64 = 1u64.wrapping_sub(1u64 << ARMED_SHIFT);
const DELTA_ARMED_TO_QUARANTINED: u64 =
    (1u64 << QUARANTINED_SHIFT).wrapping_sub(1u64 << ARMED_SHIFT);
const DELTA_QUARANTINED_TO_FREE: u64 = 1u64.wrapping_sub(1u64 << QUARANTINED_SHIFT);

impl PoolMetrics {
    fn validate_capacity(capacity_slots: usize) -> RdmaResult<()> {
        if capacity_slots > SLOT_COUNT_MASK as usize {
            return Err(RdmaError::InvalidToken(format!(
                "mr pool capacity {} exceeds packed counter limit {}",
                capacity_slots, SLOT_COUNT_MASK
            )));
        }
        Ok(())
    }

    fn new(capacity_slots: usize) -> RdmaResult<Self> {
        Self::validate_capacity(capacity_slots)?;
        Ok(Self {
            slot_counts: AtomicU64::new(capacity_slots as u64),
            quarantine_events_total: AtomicU64::new(0),
        })
    }

    fn unpack_counts(&self) -> (usize, usize, usize) {
        let packed = self.slot_counts.load(Ordering::Acquire);
        let free = (packed & SLOT_COUNT_MASK) as usize;
        let armed = ((packed >> ARMED_SHIFT) & SLOT_COUNT_MASK) as usize;
        let quarantined = ((packed >> QUARANTINED_SHIFT) & SLOT_COUNT_MASK) as usize;
        (free, armed, quarantined)
    }
}

struct SlabAllocation {
    ptr: NonNull<u8>,
    len: usize,
    #[cfg(not(unix))]
    layout: std::alloc::Layout,
}

// SAFETY: `SlabAllocation` exclusively owns its private allocation until `Drop`.
unsafe impl Send for SlabAllocation {}
// SAFETY: Shared access into the mapped slab is synchronized via `MrSlotState`.
unsafe impl Sync for SlabAllocation {}

impl Drop for SlabAllocation {
    fn drop(&mut self) {
        #[cfg(unix)]
        unsafe {
            let _ = libc::munmap(self.ptr.as_ptr().cast::<std::ffi::c_void>(), self.len);
        }
        #[cfg(not(unix))]
        unsafe {
            std::alloc::dealloc(self.ptr.as_ptr(), self.layout);
        }
    }
}

#[cfg(target_os = "linux")]
unsafe fn try_mmap_hugetlb(len: usize) -> Option<NonNull<u8>> {
    // Request explicit 2 MiB HugeTLB pages so teardown length always matches VMA page granularity.
    const MAP_HUGE_2MB: libc::c_int = 21 << 26;
    let raw = libc::mmap(
        ptr::null_mut(),
        len,
        libc::PROT_READ | libc::PROT_WRITE,
        libc::MAP_PRIVATE | libc::MAP_ANONYMOUS | libc::MAP_HUGETLB | MAP_HUGE_2MB,
        -1,
        0,
    );
    if std::ptr::eq(raw, libc::MAP_FAILED) {
        return None;
    }
    let addr = raw as usize;
    if !addr.is_multiple_of(MR_SLAB_ALIGN) {
        let _ = libc::munmap(raw, len);
        return None;
    }
    NonNull::new(raw.cast::<u8>())
}

#[cfg(not(target_os = "linux"))]
unsafe fn try_mmap_hugetlb(_len: usize) -> Option<NonNull<u8>> {
    None
}

#[cfg(unix)]
unsafe fn allocate_aligned_slab(len: usize, hugepage_hint: bool) -> RdmaResult<SlabAllocation> {
    use std::ffi::c_void;

    // Allocate extra `MR_SLAB_ALIGN` bytes so trimming prefix/suffix yields a single
    // strictly 2 MiB-aligned VMA of exact byte length `len` (zero `/dev/shm` dependency).
    let alloc_len = len
        .checked_add(MR_SLAB_ALIGN)
        .ok_or_else(|| RdmaError::InvalidToken("slab size overflowed address space".to_string()))?;
    let raw = libc::mmap(
        ptr::null_mut(),
        alloc_len,
        libc::PROT_READ | libc::PROT_WRITE,
        libc::MAP_PRIVATE | libc::MAP_ANONYMOUS,
        -1,
        0,
    );
    if std::ptr::eq(raw, libc::MAP_FAILED) {
        return Err(RdmaError::Io(std::io::Error::last_os_error()));
    }

    let raw_addr = raw as usize;
    let aligned_addr = (raw_addr + MR_SLAB_ALIGN - 1) & !(MR_SLAB_ALIGN - 1);
    let prefix = aligned_addr - raw_addr;
    if prefix > 0 {
        let _ = libc::munmap(raw, prefix);
    }
    let tail_start = aligned_addr + len;
    let raw_end = raw_addr + alloc_len;
    if tail_start < raw_end {
        let _ = libc::munmap(tail_start as *mut c_void, raw_end - tail_start);
    }

    #[cfg(target_os = "linux")]
    if hugepage_hint {
        let _ = libc::madvise(aligned_addr as *mut c_void, len, libc::MADV_HUGEPAGE);
    }
    #[cfg(not(target_os = "linux"))]
    let _ = hugepage_hint;

    let ptr = NonNull::new(aligned_addr as *mut u8).ok_or_else(|| {
        RdmaError::Io(std::io::Error::other(
            "aligned mmap returned unexpected null pointer",
        ))
    })?;
    Ok(SlabAllocation { ptr, len })
}

#[cfg(not(unix))]
unsafe fn allocate_aligned_slab(len: usize, _hugepage_hint: bool) -> RdmaResult<SlabAllocation> {
    let layout = std::alloc::Layout::from_size_align(len, MR_SLAB_ALIGN)
        .map_err(|e| RdmaError::InvalidToken(format!("invalid 2 MiB-aligned slab layout: {e}")))?;
    let ptr = unsafe { std::alloc::alloc_zeroed(layout) };
    let ptr = NonNull::new(ptr).ok_or_else(|| {
        RdmaError::Io(std::io::Error::other(
            "aligned slab allocation returned null pointer",
        ))
    })?;
    Ok(SlabAllocation { ptr, len, layout })
}

struct MrSlab {
    // Dropped FIRST so `ibv_dereg_mr` executes while `_allocation` is still mapped.
    _registered_mrs: Vec<Arc<dyn RegisteredMr>>,
    _allocation: std::mem::ManuallyDrop<SlabAllocation>,
    used_hugetlb: bool,
    sub_mr_count: usize,
    base_addr: u64,
    len: usize,
}

impl Drop for MrSlab {
    fn drop(&mut self) {
        let mut all_deregistered = true;
        for mr in &self._registered_mrs {
            if mr.try_deregister().is_err() {
                all_deregistered = false;
            }
        }
        if all_deregistered {
            self._registered_mrs.clear();
            // SAFETY: every MR covering `_allocation` has been deregistered cleanly.
            unsafe {
                std::mem::ManuallyDrop::drop(&mut self._allocation);
            }
        } else {
            // Fail-closed: leak both MR handles and backing allocation rather than unmapping
            // virtual pages that hardware may still keep pinned on a live PD.
            for mr in self._registered_mrs.drain(..) {
                std::mem::forget(mr);
            }
        }
    }
}

/// Separate backing owner retained by [`MrPoolInner`] and by any active quarantine drain until
/// all endpoints finish draining, even if all caller [`MrPool`] handles have been dropped.
struct MrPoolBacking {
    slabs: Box<[MrSlab]>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SlotState {
    Free,
    /// Exclusive CPU access via `MrLease`.
    Leased,
    /// Exclusive DMA target access via `MrRemoteLease` or `read_from_remote` (no CPU alias permitted).
    RemoteExclusive,
    /// Frozen read-only `Bytes` (`MrSliceOwner`) permitting concurrent tracked `RDMA_READ`s / push writes.
    Frozen,
    /// Ownership dropped while remote/DMA ops remained unacknowledged; draining endpoints.
    Quarantined,
}

struct AttachedEndpoint {
    op_id: u64,
    endpoint: Arc<dyn RdmaEndpoint>,
}

struct SlotMutable {
    state: SlotState,
    checkout_gen: u64,
    attached: Vec<AttachedEndpoint>,
    next_op_id: u64,
}

struct MrSlotRecord {
    addr: u64,
    len: usize,
    rail_lkeys: Box<[(u32, u32)]>,
    rail_rkeys: Box<[RailRkey]>,
    outstanding_remotes: AtomicU32,
    state: Mutex<SlotMutable>,
}

struct DrainEntry {
    endpoint: Arc<dyn RdmaEndpoint>,
    waiter_id: Option<u64>,
}

struct PendingDrain {
    _backing: Arc<MrPoolBacking>,
    pool: Weak<MrPoolInner>,
    slot_index: usize,
    checkout_gen: u64,
    entries: Vec<DrainEntry>,
    panic_backoff_ms: u64,
    retry_after: Option<std::time::Instant>,
}

struct CompletedDrain {
    _backing: Arc<MrPoolBacking>,
    pool: Weak<MrPoolInner>,
    slot_index: usize,
    checkout_gen: u64,
}

struct ReaperWaker {
    thread: std::thread::Thread,
    state: Arc<ReaperState>,
}

impl Wake for ReaperWaker {
    fn wake(self: Arc<Self>) {
        self.state.recheck.store(true, Ordering::SeqCst);
        self.thread.unpark();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        self.state.recheck.store(true, Ordering::SeqCst);
        self.thread.unpark();
    }
}

struct ReaperState {
    pending: Mutex<Vec<PendingDrain>>,
    poll_lock: Mutex<()>,
    recheck: AtomicBool,
}

struct DrainReaper {
    state: Arc<ReaperState>,
    reaper_thread: std::thread::Thread,
    reaper_waker: Waker,
}

static REAPER_INSTANCE: OnceLock<DrainReaper> = OnceLock::new();
static REAPER_INIT_LOCK: Mutex<()> = Mutex::new(());

impl DrainReaper {
    /// Fallibly initializes the shared background quarantine reaper BEFORE registering any MRs.
    fn ensure_started() -> RdmaResult<&'static Self> {
        if let Some(reaper) = REAPER_INSTANCE.get() {
            return Ok(reaper);
        }
        let _guard = REAPER_INIT_LOCK.lock();
        if let Some(reaper) = REAPER_INSTANCE.get() {
            return Ok(reaper);
        }

        let state = Arc::new(ReaperState {
            pending: Mutex::new(Vec::new()),
            poll_lock: Mutex::new(()),
            recheck: AtomicBool::new(false),
        });
        let (tx, rx) = std::sync::mpsc::sync_channel::<(std::thread::Thread, Waker)>(1);
        let state_bg = Arc::clone(&state);
        std::thread::Builder::new()
            .name("curvine-rdma-quarantine-reaper".to_string())
            .spawn(move || {
                let thread = std::thread::current();
                let waker = Waker::from(Arc::new(ReaperWaker {
                    thread: thread.clone(),
                    state: Arc::clone(&state_bg),
                }));
                let _ = tx.send((thread, waker.clone()));
                Self::reaper_loop(state_bg, waker);
            })
            .map_err(RdmaError::Io)?;

        let (reaper_thread, reaper_waker) = rx.recv().map_err(|e| {
            RdmaError::Io(std::io::Error::other(format!(
                "quarantine reaper startup channel closed: {e}"
            )))
        })?;
        let _ = REAPER_INSTANCE.set(Self {
            state,
            reaper_thread,
            reaper_waker,
        });
        Ok(REAPER_INSTANCE
            .get()
            .expect("REAPER_INSTANCE set above inside REAPER_INIT_LOCK"))
    }

    fn get() -> Option<&'static Self> {
        REAPER_INSTANCE.get()
    }

    fn reaper_loop(state: Arc<ReaperState>, reaper_waker: Waker) -> ! {
        loop {
            state.recheck.store(false, Ordering::SeqCst);
            let next_retry = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                Self::poll_pending_with(&state, &reaper_waker)
            }))
            .unwrap_or_else(|_| Some(std::time::Instant::now() + Duration::from_millis(5)));
            if state.recheck.swap(false, Ordering::SeqCst) {
                continue;
            }
            if let Some(deadline) = next_retry {
                let now = std::time::Instant::now();
                if deadline <= now {
                    continue;
                }
                std::thread::park_timeout(deadline - now);
            } else {
                std::thread::park();
            }
        }
    }

    fn poll_entry_batch_guarded(
        pending_queue: &Mutex<Vec<PendingDrain>>,
        pending: Vec<PendingDrain>,
        waker: &Waker,
    ) -> (
        Vec<PendingDrain>,
        Vec<CompletedDrain>,
        Option<std::time::Instant>,
    ) {
        struct UnwindRestore<'a> {
            pending_queue: &'a Mutex<Vec<PendingDrain>>,
            remaining: Vec<PendingDrain>,
            active: VecDeque<PendingDrain>,
            armed: bool,
        }

        impl Drop for UnwindRestore<'_> {
            fn drop(&mut self) {
                if self.armed && (!self.remaining.is_empty() || !self.active.is_empty()) {
                    let mut guard = self.pending_queue.lock();
                    guard.append(&mut self.remaining);
                    guard.extend(self.active.drain(..));
                }
            }
        }

        let mut cx = Context::from_waker(waker);
        let mut completed = Vec::new();
        let mut earliest_retry: Option<std::time::Instant> = None;
        let now = std::time::Instant::now();
        let mut restore = UnwindRestore {
            pending_queue,
            remaining: Vec::new(),
            active: VecDeque::from(pending),
            armed: true,
        };

        while let Some(mut record) = restore.active.pop_front() {
            if let Some(deadline) = record.retry_after {
                if now < deadline {
                    earliest_retry = Some(earliest_retry.map_or(deadline, |cur| cur.min(deadline)));
                    restore.remaining.push(record);
                    continue;
                }
            }
            let res = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                record.entries.retain_mut(|entry| {
                    matches!(
                        entry
                            .endpoint
                            .poll_drained_waiter(&mut entry.waiter_id, &mut cx),
                        Poll::Pending
                    )
                });
            }));
            match res {
                Ok(()) => {
                    record.panic_backoff_ms = 0;
                    record.retry_after = None;
                    if record.entries.is_empty() {
                        completed.push(CompletedDrain {
                            _backing: record._backing,
                            pool: record.pool,
                            slot_index: record.slot_index,
                            checkout_gen: record.checkout_gen,
                        });
                    } else {
                        restore.remaining.push(record);
                    }
                }
                Err(_) => {
                    // Schedule bounded exponential backoff retry so final drain after a
                    // transient callback panic does not park the reaper indefinitely.
                    let backoff_ms = if record.panic_backoff_ms == 0 {
                        5
                    } else {
                        (record.panic_backoff_ms.saturating_mul(2)).min(500)
                    };
                    let deadline = std::time::Instant::now() + Duration::from_millis(backoff_ms);
                    record.panic_backoff_ms = backoff_ms;
                    record.retry_after = Some(deadline);
                    earliest_retry = Some(earliest_retry.map_or(deadline, |cur| cur.min(deadline)));
                    restore.remaining.push(record);
                }
            }
        }

        restore.armed = false;
        (
            std::mem::take(&mut restore.remaining),
            completed,
            earliest_retry,
        )
    }

    fn finish_completed(completed: Vec<CompletedDrain>) {
        // Executed AFTER releasing `poll_lock` and `pending` so wakers triggered by
        // `semaphore.add_permits(1)` can never re-enter and deadlock the reaper lock;
        // each item is unwind-isolated so a panicking waker in one pool cannot strand others.
        for item in completed {
            if let Some(pool) = item.pool.upgrade() {
                let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    pool.complete_quarantined_slot(item.slot_index, item.checkout_gen);
                }));
            }
            drop(item._backing);
        }
    }

    fn enqueue(&self, mut record: PendingDrain) {
        if let Some(poll_guard) = self.state.poll_lock.try_lock() {
            let (remaining, completed, _) = Self::poll_entry_batch_guarded(
                &self.state.pending,
                vec![record],
                &self.reaper_waker,
            );
            if !remaining.is_empty() {
                self.state.pending.lock().extend(remaining);
                self.state.recheck.store(true, Ordering::SeqCst);
                self.reaper_thread.unpark();
            }
            drop(poll_guard);
            Self::finish_completed(completed);
            return;
        }

        let mut cx = Context::from_waker(&self.reaper_waker);
        let res = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            record.entries.retain_mut(|entry| {
                matches!(
                    entry
                        .endpoint
                        .poll_drained_waiter(&mut entry.waiter_id, &mut cx),
                    Poll::Pending
                )
            });
        }));
        match res {
            Ok(()) if record.entries.is_empty() => {
                let completed = CompletedDrain {
                    _backing: record._backing,
                    pool: record.pool,
                    slot_index: record.slot_index,
                    checkout_gen: record.checkout_gen,
                };
                Self::finish_completed(vec![completed]);
                return;
            }
            Err(_) => {
                record.panic_backoff_ms = 5;
                record.retry_after = Some(std::time::Instant::now() + Duration::from_millis(5));
            }
            _ => {}
        }
        self.state.pending.lock().push(record);
        self.state.recheck.store(true, Ordering::SeqCst);
        self.reaper_thread.unpark();
    }

    fn poll_pending(&self) {
        // Non-blocking try_lock prevents self-deadlock if an endpoint callback synchronously calls
        // `reclaim_quarantined()` under `poll_lock`; if busy or if retry backoff was armed, wake
        // the background reaper so it polls or parks until the retry deadline.
        let Some(poll_guard) = self.state.poll_lock.try_lock() else {
            self.state.recheck.store(true, Ordering::SeqCst);
            self.reaper_thread.unpark();
            return;
        };
        let batch = {
            let mut guard = self.state.pending.lock();
            if guard.is_empty() {
                return;
            }
            std::mem::take(&mut *guard)
        };
        let (remaining, completed, next_retry) =
            Self::poll_entry_batch_guarded(&self.state.pending, batch, &self.reaper_waker);
        if !remaining.is_empty() {
            let mut guard = self.state.pending.lock();
            guard.extend(remaining);
        }
        drop(poll_guard);
        Self::finish_completed(completed);
        if next_retry.is_some() {
            self.state.recheck.store(true, Ordering::SeqCst);
            self.reaper_thread.unpark();
        }
    }

    fn poll_pending_with(state: &ReaperState, waker: &Waker) -> Option<std::time::Instant> {
        // Poll ONE bounded snapshot batch per pass, then release completed slots immediately so
        // sustained cancellations in one pool never starve another pool's drained slots.
        let (completed, next_retry) = {
            let _poll_guard = state.poll_lock.lock();
            let batch = {
                let mut guard = state.pending.lock();
                if guard.is_empty() {
                    return None;
                }
                std::mem::take(&mut *guard)
            };
            let (remaining, completed, next_retry) =
                Self::poll_entry_batch_guarded(&state.pending, batch, waker);
            if !remaining.is_empty() {
                let mut guard = state.pending.lock();
                guard.extend(remaining);
            }
            (completed, next_retry)
        };
        Self::finish_completed(completed);
        next_retry
    }
}

struct MrPoolInner {
    backing: Arc<MrPoolBacking>,
    // Stored inline without back-`Arc` to `MrPoolInner` so dropping `MrPool` + all active
    // checkouts destroys `MrPoolInner` immediately without reference cycles.
    slots: Box<[MrSlotRecord]>,
    free_slots: Mutex<VecDeque<usize>>,
    semaphore: Semaphore,
    metrics: PoolMetrics,
    slice_bytes: usize,
    total_bytes: u64,
    sub_mr_count: usize,
    hugepage_slabs: usize,
    thp_fallback_slabs: usize,
}

impl MrPoolInner {
    fn slot(&self, slot_index: usize) -> &MrSlotRecord {
        &self.slots[slot_index]
    }

    fn return_free_slot(&self, slot_index: usize, checkout_gen: u64) {
        let slot = self.slot(slot_index);
        {
            let mut guard = slot.state.lock();
            if guard.checkout_gen != checkout_gen {
                return;
            }
            debug_assert!(matches!(
                guard.state,
                SlotState::Leased | SlotState::RemoteExclusive | SlotState::Frozen
            ));
            slot.outstanding_remotes.store(0, Ordering::Release);
            guard.attached.clear();
            guard.state = SlotState::Free;
        }
        self.free_slots.lock().push_back(slot_index);
        self.metrics
            .slot_counts
            .fetch_add(DELTA_ARMED_TO_FREE, Ordering::AcqRel);
        self.semaphore.add_permits(1);
    }

    fn complete_quarantined_slot(&self, slot_index: usize, checkout_gen: u64) {
        let slot = self.slot(slot_index);
        {
            let mut guard = slot.state.lock();
            if guard.checkout_gen != checkout_gen || !matches!(guard.state, SlotState::Quarantined)
            {
                return;
            }
            slot.outstanding_remotes.store(0, Ordering::Release);
            guard.attached.clear();
            guard.state = SlotState::Free;
        }
        self.free_slots.lock().push_back(slot_index);
        self.metrics
            .slot_counts
            .fetch_add(DELTA_QUARANTINED_TO_FREE, Ordering::AcqRel);
        self.semaphore.add_permits(1);
    }

    fn drop_checkout(&self, pool_arc: &Arc<Self>, slot_index: usize, checkout_gen: u64) {
        let slot = self.slot(slot_index);
        let endpoints_to_drain = {
            let mut guard = slot.state.lock();
            if guard.checkout_gen != checkout_gen {
                return;
            }
            debug_assert!(matches!(
                guard.state,
                SlotState::Leased | SlotState::RemoteExclusive | SlotState::Frozen
            ));
            let rem = slot.outstanding_remotes.load(Ordering::Acquire);
            if rem == 0 && guard.attached.is_empty() {
                drop(guard);
                self.return_free_slot(slot_index, checkout_gen);
                return;
            }
            guard.state = SlotState::Quarantined;
            let eps: Vec<Arc<dyn RdmaEndpoint>> = guard
                .attached
                .iter()
                .map(|entry| Arc::clone(&entry.endpoint))
                .collect();
            guard.attached.clear();
            eps
        };

        self.metrics
            .slot_counts
            .fetch_add(DELTA_ARMED_TO_QUARANTINED, Ordering::AcqRel);
        self.metrics
            .quarantine_events_total
            .fetch_add(1, Ordering::Relaxed);

        // Retain `Arc<MrPoolBacking>` inside `UnwindEnqueueGuard` BEFORE invoking any endpoint
        // `trigger_drain_and_close()` callback so panicking triggers never drop backing MRs early.
        let pending_endpoints = endpoints_to_drain.clone();
        struct UnwindEnqueueGuard {
            pending: Option<PendingDrain>,
        }
        impl Drop for UnwindEnqueueGuard {
            fn drop(&mut self) {
                if let Some(record) = self.pending.take() {
                    if let Some(reaper) = DrainReaper::get() {
                        reaper.enqueue(record);
                    }
                }
            }
        }

        let entries = endpoints_to_drain
            .into_iter()
            .map(|endpoint| DrainEntry {
                endpoint,
                waiter_id: None,
            })
            .collect();
        let enqueue_guard = UnwindEnqueueGuard {
            pending: Some(PendingDrain {
                _backing: Arc::clone(&self.backing),
                pool: Arc::downgrade(pool_arc),
                slot_index,
                checkout_gen,
                entries,
                panic_backoff_ms: 0,
                retry_after: None,
            }),
        };

        for ep in &pending_endpoints {
            let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                ep.trigger_drain_and_close();
            }));
        }
        drop(enqueue_guard);
    }
}

/// Active exclusive/shared checkout anchor for one acquired slot.
struct SlotCheckout {
    pool: Arc<MrPoolInner>,
    slot_index: usize,
    checkout_gen: u64,
    valid_len: usize,
}

impl SlotCheckout {
    fn slot(&self) -> &MrSlotRecord {
        self.pool.slot(self.slot_index)
    }

    /// Generates a [`RemoteToken`] restricted strictly to `bound_rail` (the rail of the tracked
    /// endpoint being drained on failure/cancellation).
    fn remote_token_for_rail(
        &self,
        bound_rail: u32,
        len: usize,
        session_nonce: u64,
        seq_id: u32,
    ) -> RdmaResult<RemoteToken> {
        let slot = self.slot();
        if len == 0 || len > slot.len {
            return Err(RdmaError::InvalidToken(format!(
                "token valid_len {} out of range 1..={}",
                len, slot.len
            )));
        }
        let len_u32 = u32::try_from(len)
            .map_err(|_| RdmaError::InvalidToken(format!("valid_len {len} overflows u32")))?;
        let rkey = slice_rkey_for_rail(slot, bound_rail)?;
        let guard = slot.state.lock();
        if guard.checkout_gen != self.checkout_gen
            || !matches!(guard.state, SlotState::RemoteExclusive | SlotState::Frozen)
        {
            return Err(RdmaError::Cancelled);
        }
        Ok(RemoteToken {
            addr: slot.addr,
            len: len_u32,
            session_nonce,
            seq_id,
            rail_rkeys: vec![RailRkey {
                rail_index: bound_rail,
                rkey,
            }],
            preferred_rail: Some(bound_rail),
        })
    }
}

impl Drop for SlotCheckout {
    fn drop(&mut self) {
        self.pool
            .drop_checkout(&self.pool, self.slot_index, self.checkout_gen);
    }
}

fn slice_lkey_for_rail(slot: &MrSlotRecord, rail_index: u32) -> RdmaResult<u32> {
    slot.rail_lkeys
        .iter()
        .find(|(idx, _)| *idx == rail_index)
        .map(|(_, lkey)| *lkey)
        .ok_or_else(|| RdmaError::NoDevice(format!("rail {rail_index} not registered in MrPool")))
}

fn slice_rkey_for_rail(slot: &MrSlotRecord, rail_index: u32) -> RdmaResult<u64> {
    slot.rail_rkeys
        .iter()
        .find(|entry| entry.rail_index == rail_index)
        .map(|entry| entry.rkey)
        .ok_or_else(|| RdmaError::NoDevice(format!("rail {rail_index} not registered in MrPool")))
}

fn trigger_drain_isolated(ep: &Arc<dyn RdmaEndpoint>) {
    let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        ep.trigger_drain_and_close();
    }));
}

fn build_slab_candidates(max_u: usize, min_u: usize, slice_bytes: usize) -> Vec<usize> {
    let max_slots = (max_u * MR_SLAB_ALIGN) / slice_bytes;
    let mut cands = Vec::with_capacity(max_slots.min(max_u - min_u + 1));
    let mut k = 1usize;
    while k <= max_slots {
        let u = (k * slice_bytes).div_ceil(MR_SLAB_ALIGN);
        if u > max_u {
            break;
        }
        if u >= min_u && cands.last().copied() != Some(u) {
            cands.push(u);
        }
        // Jump straight to the first slot count strictly past `u * MR_SLAB_ALIGN` so
        // candidates stay strictly minimal (`u_min(k)`) and `O(max_u)` even for tiny slices.
        k = ((u * MR_SLAB_ALIGN) / slice_bytes) + 1;
    }
    cands
}

fn compute_tail_dp_tables(
    max_units: usize,
    candidates: &[usize],
    slice_bytes: usize,
) -> (Vec<isize>, Vec<isize>, Vec<usize>, Vec<usize>) {
    let mut best_slots = vec![-1isize; max_units + 1];
    let mut best_neg_count = vec![isize::MIN; max_units + 1];
    let mut parent = vec![0usize; max_units + 1];
    let mut choice_u = vec![0usize; max_units + 1];
    best_slots[0] = 0;
    best_neg_count[0] = 0;

    for w in 1..=max_units {
        for &u in candidates {
            if u > w {
                break;
            }
            let prev = w - u;
            if best_slots[prev] < 0 {
                continue;
            }
            let cand_slots = best_slots[prev] + ((u * MR_SLAB_ALIGN) / slice_bytes) as isize;
            let cand_neg_count = best_neg_count[prev] - 1;
            let better = cand_slots > best_slots[w]
                || (cand_slots == best_slots[w]
                    && (cand_neg_count > best_neg_count[w]
                        || (cand_neg_count == best_neg_count[w] && u > choice_u[w])));
            if better {
                best_slots[w] = cand_slots;
                best_neg_count[w] = cand_neg_count;
                parent[w] = prev;
                choice_u[w] = u;
            }
        }
    }

    (best_slots, best_neg_count, parent, choice_u)
}

fn reconstruct_tail_from_tables(
    rem_units: usize,
    best_slots: &[isize],
    best_neg_count: &[isize],
    parent: &[usize],
    choice_u: &[usize],
) -> Vec<usize> {
    let best_w = (0..=rem_units)
        .rev()
        .filter(|&w| best_slots[w] > 0)
        .max_by_key(|&w| (best_slots[w], best_neg_count[w], w));

    let mut slabs = Vec::new();
    if let Some(mut cur) = best_w {
        while cur > 0 {
            let u = choice_u[cur];
            slabs.push(u * MR_SLAB_ALIGN);
            cur = parent[cur];
        }
        slabs.sort_unstable_by(|a, b| b.cmp(a));
    }
    slabs
}

/// Computes optimal 2 MiB-aligned slab sizes up to `target_slab_bytes`, jointly maximizing
/// cumulative achievable slots and minimizing slab count while validating representable slot
/// capacity before building large plans.
fn try_plan_slab_sizes(
    pool_bytes: usize,
    target_slab_bytes: usize,
    slice_bytes: usize,
) -> RdmaResult<Vec<usize>> {
    // Reject provably oversized pool configurations in O(1) time/memory before planning.
    let effective_slab_bytes = target_slab_bytes.min(pool_bytes);
    let full_slabs = pool_bytes / effective_slab_bytes;
    let slots_per_slab = effective_slab_bytes / slice_bytes;
    PoolMetrics::validate_capacity(full_slabs.saturating_mul(slots_per_slab))?;

    let total_units = pool_bytes / MR_SLAB_ALIGN;
    let max_u = (target_slab_bytes / MR_SLAB_ALIGN).min(total_units);
    let min_u = slice_bytes.div_ceil(MR_SLAB_ALIGN).max(1);
    if min_u > max_u {
        PoolMetrics::validate_capacity(pool_bytes / slice_bytes)?;
        return Ok(vec![pool_bytes]);
    }

    if MR_SLAB_ALIGN.is_multiple_of(slice_bytes) {
        let slots_per_unit = MR_SLAB_ALIGN / slice_bytes;
        PoolMetrics::validate_capacity(total_units.saturating_mul(slots_per_unit))?;
        let full = total_units / max_u;
        let rem = total_units % max_u;
        let mut slabs = Vec::with_capacity(full + usize::from(rem > 0));
        slabs.resize(full, max_u * MR_SLAB_ALIGN);
        if rem > 0 {
            slabs.push(rem * MR_SLAB_ALIGN);
        }
        return Ok(slabs);
    }

    let candidates = build_slab_candidates(max_u, min_u, slice_bytes);
    if total_units <= MAX_EXACT_DP_UNITS {
        let (best_slots, best_neg_count, parent, choice_u) =
            compute_tail_dp_tables(total_units, &candidates, slice_bytes);
        let slabs = reconstruct_tail_from_tables(
            total_units,
            &best_slots,
            &best_neg_count,
            &parent,
            &choice_u,
        );
        let total_slots: usize = slabs.iter().map(|slab| slab / slice_bytes).sum();
        PoolMetrics::validate_capacity(total_slots)?;
        return Ok(slabs);
    }

    let mut prefix = Vec::new();
    let mut prefix_slots = 0usize;
    let mut rem = total_units;
    while rem > MAX_EXACT_DP_UNITS {
        let search_hi = max_u.min(rem.saturating_sub(min_u));
        if search_hi < min_u {
            break;
        }
        let mut best_u = search_hi;
        let mut best_s = ((search_hi * MR_SLAB_ALIGN) / slice_bytes) as u128;
        for &u in &candidates {
            if u > search_hi {
                break;
            }
            let s = ((u * MR_SLAB_ALIGN) / slice_bytes) as u128;
            let lhs = s * (best_u as u128);
            let rhs = best_s * (u as u128);
            if lhs > rhs || (lhs == rhs && u > best_u) {
                best_u = u;
                best_s = s;
            }
        }
        let step_slots = (best_u * MR_SLAB_ALIGN) / slice_bytes;
        prefix_slots = prefix_slots.saturating_add(step_slots);
        PoolMetrics::validate_capacity(prefix_slots)?;
        prefix.push(best_u * MR_SLAB_ALIGN);
        rem -= best_u;
    }
    let tail_cands = build_slab_candidates(max_u.min(rem), min_u, slice_bytes);
    let (best_slots, best_neg_count, parent, choice_u) =
        compute_tail_dp_tables(rem, &tail_cands, slice_bytes);
    let tail = reconstruct_tail_from_tables(rem, &best_slots, &best_neg_count, &parent, &choice_u);
    let tail_slots: usize = tail.iter().map(|slab| slab / slice_bytes).sum();
    PoolMetrics::validate_capacity(prefix_slots.saturating_add(tail_slots))?;
    prefix.extend(tail);
    Ok(prefix)
}

/// 2 MiB-aligned RDMA memory pool backing zero-copy `Bytes` slices and cancellation quarantine.
#[derive(Clone)]
pub struct MrPool {
    inner: Arc<MrPoolInner>,
}

impl MrPool {
    /// Allocates 2 MiB-aligned slabs and registers all slices against `backend` rails.
    pub fn new(backend: &dyn RdmaBackend, config: MrPoolConfig) -> RdmaResult<Self> {
        config.validate()?;
        let rails = backend.rails();
        if rails.is_empty() {
            return Err(RdmaError::NoDevice(
                "cannot construct MrPool without at least one active RDMA rail".to_string(),
            ));
        }
        // Start shared quarantine reaper before exposing/registering any memory region.
        let _ = DrainReaper::ensure_started()?;

        let device_max_mr = rails
            .iter()
            .map(|rail| rail.max_mr_size)
            .min()
            .unwrap_or(u64::MAX);
        let effective_max_mr = match config.max_mr_size_override {
            Some(override_max) => device_max_mr.min(override_max),
            None => device_max_mr,
        };
        if effective_max_mr == 0 {
            return Err(RdmaError::InvalidToken(
                "rail max_mr_size must be > 0".to_string(),
            ));
        }

        let slices_per_mr =
            usize::try_from(effective_max_mr / (config.slice_bytes as u64)).unwrap_or(usize::MAX);
        if slices_per_mr == 0 {
            return Err(RdmaError::InvalidToken(format!(
                "rail max_mr_size ({}) is smaller than slice_bytes ({})",
                effective_max_mr, config.slice_bytes
            )));
        }
        let mut mr_chunk_bytes = slices_per_mr.saturating_mul(config.slice_bytes);
        if mr_chunk_bytes >= MR_SLAB_ALIGN && !mr_chunk_bytes.is_multiple_of(MR_SLAB_ALIGN) {
            let aligned_slices =
                ((mr_chunk_bytes / MR_SLAB_ALIGN) * MR_SLAB_ALIGN) / config.slice_bytes;
            if aligned_slices > 0 {
                mr_chunk_bytes = aligned_slices * config.slice_bytes;
            }
        }

        let planned_slabs =
            try_plan_slab_sizes(config.pool_bytes, config.slab_bytes, config.slice_bytes)?;

        let mut slabs = Vec::with_capacity(planned_slabs.len());
        let mut slot_specs = Vec::new();
        let mut sub_mr_count = 0usize;
        let mut hugepage_slabs = 0usize;
        let mut thp_fallback_slabs = 0usize;

        for this_slab_bytes in planned_slabs {
            let (allocation, used_hugetlb) = if config.hugepage {
                if let Some(ptr) = unsafe { try_mmap_hugetlb(this_slab_bytes) } {
                    hugepage_slabs += 1;
                    (
                        SlabAllocation {
                            ptr,
                            len: this_slab_bytes,
                            #[cfg(not(unix))]
                            layout: std::alloc::Layout::from_size_align(
                                this_slab_bytes,
                                MR_SLAB_ALIGN,
                            )
                            .unwrap(),
                        },
                        true,
                    )
                } else {
                    thp_fallback_slabs += 1;
                    (
                        unsafe { allocate_aligned_slab(this_slab_bytes, true)? },
                        false,
                    )
                }
            } else {
                (
                    unsafe { allocate_aligned_slab(this_slab_bytes, false)? },
                    false,
                )
            };

            let base_ptr = allocation.ptr.as_ptr();
            let base_addr = base_ptr as u64;
            debug_assert!((base_addr as usize).is_multiple_of(MR_SLAB_ALIGN));

            // Ensure every byte is initialized before exposing subranges to host-simulated reads.
            unsafe {
                ptr::write_bytes(base_ptr, 0, this_slab_bytes);
            }

            let num_slices_in_slab = this_slab_bytes / config.slice_bytes;
            let usable_bytes = num_slices_in_slab * config.slice_bytes;
            // Construct the `MrSlab` guard immediately after mapping `allocation` so a partial
            // `register_mr` failure on a later chunk/rail still executes checked deregistration
            // and fail-closed backing retention via `MrSlab::drop`.
            let mut slab = MrSlab {
                _registered_mrs: Vec::new(),
                _allocation: std::mem::ManuallyDrop::new(allocation),
                used_hugetlb,
                sub_mr_count: 0,
                base_addr,
                len: this_slab_bytes,
            };
            let mut slice_offset = 0usize;

            while slice_offset < usable_bytes {
                let reg_len = (usable_bytes - slice_offset).min(mr_chunk_bytes);
                let chunk_ptr = unsafe { base_ptr.add(slice_offset) };
                let mut rail_lkeys = Vec::with_capacity(rails.len());
                let mut rail_rkeys = Vec::with_capacity(rails.len());

                for rail in rails {
                    let mr = unsafe {
                        backend.register_mr(rail.rail_index, chunk_ptr, reg_len, config.mem_kind)?
                    };
                    rail_lkeys.push((mr.rail_index(), mr.lkey()));
                    rail_rkeys.push(RailRkey {
                        rail_index: mr.rail_index(),
                        rkey: mr.rkey(),
                    });
                    slab._registered_mrs.push(mr);
                }
                slab.sub_mr_count += 1;

                let lkeys_box: Box<[(u32, u32)]> = rail_lkeys.into_boxed_slice();
                let rkeys_box: Box<[RailRkey]> = rail_rkeys.into_boxed_slice();
                let mut local_off = slice_offset;
                while local_off < slice_offset + reg_len {
                    slot_specs.push((
                        base_addr + local_off as u64,
                        lkeys_box.clone(),
                        rkeys_box.clone(),
                    ));
                    local_off += config.slice_bytes;
                }
                slice_offset += reg_len;
            }

            sub_mr_count += slab.sub_mr_count;
            slabs.push(slab);
        }

        let capacity_slots = slot_specs.len();
        let mut free_slots = VecDeque::with_capacity(capacity_slots);
        let mut slots = Vec::with_capacity(capacity_slots);

        for (slot_index, (addr, rail_lkeys, rail_rkeys)) in slot_specs.into_iter().enumerate() {
            free_slots.push_back(slot_index);
            slots.push(MrSlotRecord {
                addr,
                len: config.slice_bytes,
                rail_lkeys,
                rail_rkeys,
                outstanding_remotes: AtomicU32::new(0),
                state: Mutex::new(SlotMutable {
                    state: SlotState::Free,
                    checkout_gen: 0,
                    attached: Vec::new(),
                    next_op_id: 0,
                }),
            });
        }

        let total_bytes: u64 = slabs.iter().map(|s| s.len as u64).sum();
        let metrics = PoolMetrics::new(capacity_slots)?;
        let backing = Arc::new(MrPoolBacking {
            slabs: slabs.into_boxed_slice(),
        });
        let pool_inner = Arc::new(MrPoolInner {
            backing,
            slots: slots.into_boxed_slice(),
            free_slots: Mutex::new(free_slots),
            semaphore: Semaphore::new(capacity_slots),
            metrics,
            slice_bytes: config.slice_bytes,
            total_bytes,
            sub_mr_count,
            hugepage_slabs,
            thp_fallback_slabs,
        });

        Ok(Self { inner: pool_inner })
    }

    /// Total pool byte capacity (suitable for Worker `non_fs_used`).
    pub fn total_bytes(&self) -> u64 {
        self.inner.total_bytes
    }

    /// Fixed slice capacity in bytes.
    pub fn slice_bytes(&self) -> usize {
        self.inner.slice_bytes
    }

    /// Total number of registered slabs (each strictly 2 MiB-aligned).
    pub fn slab_count(&self) -> usize {
        self.inner.backing.slabs.len()
    }

    /// Total number of registered sub-MR chunks across all slabs.
    pub fn sub_mr_count(&self) -> usize {
        self.inner.sub_mr_count
    }

    /// Total slice slots in this pool.
    pub fn capacity_slots(&self) -> usize {
        self.inner.slots.len()
    }

    /// Explicitly drives the shared quarantine reaper non-blockingly for diagnostics or tests.
    pub fn reclaim_quarantined(&self) {
        if let Some(reaper) = DrainReaper::get() {
            reaper.poll_pending();
        }
    }

    /// Returns a consistent point-in-time snapshot of slot occupancy and slab metrics.
    pub fn stats(&self) -> MrPoolStats {
        let (free_slots, armed_slots, quarantined_slots) = self.inner.metrics.unpack_counts();
        MrPoolStats {
            capacity_slots: self.capacity_slots(),
            slice_bytes: self.inner.slice_bytes,
            total_bytes: self.inner.total_bytes,
            slab_count: self.inner.backing.slabs.len(),
            sub_mr_count: self.inner.sub_mr_count,
            free_slots,
            armed_slots,
            quarantined_slots,
            quarantine_events_total: self
                .inner
                .metrics
                .quarantine_events_total
                .load(Ordering::Acquire),
            hugepage_slabs: self.inner.hugepage_slabs,
            thp_fallback_slabs: self.inner.thp_fallback_slabs,
        }
    }

    /// Returns `(addr, len, used_hugetlb, sub_mr_count)` for each slab.
    pub fn slab_regions(&self) -> Vec<(u64, usize, bool, usize)> {
        self.inner
            .backing
            .slabs
            .iter()
            .map(|slab| {
                (
                    slab.base_addr,
                    slab.len,
                    slab.used_hugetlb,
                    slab.sub_mr_count,
                )
            })
            .collect()
    }

    /// Attempts to acquire a slice immediately without awaiting.
    pub fn try_acquire(&self) -> Option<MrLease> {
        let permit = self.inner.semaphore.try_acquire().ok()?;
        let checkout = self.checkout_slot();
        permit.forget();
        Some(MrLease {
            checkout: Some(checkout),
        })
    }

    /// Asynchronously acquires a slice, applying semaphore backpressure when exhausted.
    pub async fn acquire(&self) -> RdmaResult<MrLease> {
        let permit = self
            .inner
            .semaphore
            .acquire()
            .await
            .map_err(|_| RdmaError::Cancelled)?;
        let checkout = self.checkout_slot();
        permit.forget();
        Ok(MrLease {
            checkout: Some(checkout),
        })
    }

    /// Acquires a slice bounded by `timeout`, returning [`RdmaError::PoolExhausted`] on timeout.
    pub async fn acquire_timeout(&self, timeout: Duration) -> RdmaResult<MrLease> {
        match tokio::time::timeout(timeout, self.acquire()).await {
            Ok(res) => res,
            Err(_) => Err(RdmaError::PoolExhausted),
        }
    }

    fn checkout_slot(&self) -> Arc<SlotCheckout> {
        let slot_index = self
            .inner
            .free_slots
            .lock()
            .pop_front()
            .expect("semaphore permit guarantees available free slot");
        let slot = self.inner.slot(slot_index);
        let checkout_gen = {
            let mut guard = slot.state.lock();
            debug_assert!(matches!(guard.state, SlotState::Free));
            debug_assert!(guard.attached.is_empty());
            debug_assert_eq!(slot.outstanding_remotes.load(Ordering::Acquire), 0);
            guard.checkout_gen = guard.checkout_gen.wrapping_add(1);
            guard.state = SlotState::Leased;
            guard.checkout_gen
        };
        self.inner
            .metrics
            .slot_counts
            .fetch_add(DELTA_FREE_TO_ARMED, Ordering::AcqRel);
        Arc::new(SlotCheckout {
            pool: Arc::clone(&self.inner),
            slot_index,
            checkout_gen,
            valid_len: slot.len,
        })
    }
}

/// Exclusive mutable CPU lease to one [`MrPool`] slice.
///
/// DMA keys (`lkey`/`rkey`) are intentionally withheld here so callers cannot race host CPU
/// borrows against untracked RDMA operations; callers must either execute bound local reads via
/// [`Self::read_from_remote`], expose remote writes via [`Self::expose_for_remote_write`], or
/// freeze into immutable zero-copy [`Bytes`] + [`MrRemoteHandle`].
pub struct MrLease {
    checkout: Option<Arc<SlotCheckout>>,
}

impl MrLease {
    fn checkout(&self) -> &Arc<SlotCheckout> {
        self.checkout
            .as_ref()
            .expect("MrLease holds an active SlotCheckout until consumed")
    }

    /// Fixed byte capacity of this slice.
    pub fn capacity(&self) -> usize {
        self.checkout().slot().len
    }

    /// 4096B-aligned virtual address of this slice.
    pub fn slice_addr(&self) -> u64 {
        self.checkout().slot().addr
    }

    /// Exclusive read-only host CPU view while no remote DMA is active.
    pub fn as_slice(&self) -> &[u8] {
        let slot = self.checkout().slot();
        // SAFETY: `MrLease` guarantees unique host CPU access prior to DMA/freezing.
        unsafe { std::slice::from_raw_parts(slot.addr as usize as *const u8, slot.len) }
    }

    /// Exclusive mutable host CPU view while no remote DMA is active.
    pub fn as_mut_slice(&mut self) -> &mut [u8] {
        let slot = self.checkout().slot();
        // SAFETY: `MrLease` holds unique slot ownership prior to DMA/freezing.
        unsafe { std::slice::from_raw_parts_mut(slot.addr as usize as *mut u8, slot.len) }
    }

    /// Executes a tracked local `RDMA_READ` directly into this lease on `endpoint`, restoring
    /// [`MrLease`] once the bound `CompletionFuture` finishes with `Ok(())`.
    ///
    /// Pre-submission rejections (such as `PoolExhausted` before any WQE is posted) preserve
    /// `endpoint` health and drop cleanly, while fatal transfer errors or async cancellation
    /// drain `endpoint` and quarantine the slot until drained.
    ///
    /// # Safety
    /// Caller must guarantee:
    /// - `[remote_addr .. remote_addr + len)` with `remote_rkey` designates an initialized,
    ///   peer-registered MR slice accessible on `endpoint`'s rail that stays valid, free of
    ///   conflicting CPU/DMA mutations, and bound to active peer checkout ownership until the
    ///   returned future resolves cleanly (or with `err.is_pre_submission_quiescent()`) or the
    ///   peer endpoint completes drain.
    pub async unsafe fn read_from_remote(
        mut self,
        endpoint: Arc<dyn RdmaEndpoint>,
        remote_addr: u64,
        remote_rkey: u64,
        len: u32,
    ) -> RdmaResult<Self> {
        let checkout = self
            .checkout
            .take()
            .expect("MrLease holds an active SlotCheckout until consumed");
        let slot_len = checkout.slot().len;
        if len == 0 || (len as usize) > slot_len {
            self.checkout = Some(checkout);
            return Err(RdmaError::InvalidToken(format!(
                "local read len {} out of range 1..={}",
                len, slot_len
            )));
        }
        let slot = checkout.slot();
        let local_lkey = slice_lkey_for_rail(slot, endpoint.rail_index())?;
        let local_addr = slot.addr;
        let _op_id = {
            let mut guard = slot.state.lock();
            if guard.checkout_gen != checkout.checkout_gen
                || !matches!(guard.state, SlotState::Leased)
            {
                return Err(RdmaError::Cancelled);
            }
            guard.state = SlotState::RemoteExclusive;
            guard.next_op_id = guard.next_op_id.wrapping_add(1);
            let op_id = guard.next_op_id;
            slot.outstanding_remotes.fetch_add(1, Ordering::AcqRel);
            guard.attached.push(AttachedEndpoint {
                op_id,
                endpoint: Arc::clone(&endpoint),
            });
            op_id
        };

        let guard = LocalReadCancelGuard {
            checkout: Some(checkout),
        };
        // SAFETY: `slot.state == RemoteExclusive`, host CPU borrows are excluded until
        // `guard.finish_to_leased()` runs, and `guard` drains `endpoint` before recycling unless
        // `err.is_pre_submission_quiescent()` guarantees zero active DMA.
        let completion = unsafe {
            endpoint.post_read(RdmaReadReq {
                local_addr,
                local_lkey,
                remote_addr,
                remote_rkey,
                len,
            })
        };
        match completion.await {
            Ok(()) => Ok(guard.finish_to_leased()),
            Err(err) => {
                if err.is_pre_submission_quiescent() {
                    let lease = guard.finish_to_leased();
                    drop(lease);
                }
                Err(err)
            }
        }
    }

    /// Transitions this lease into exclusive DMA-write mode bound strictly to `endpoint.rail_index()`,
    /// statically preventing host CPU access until verified completion restores ownership.
    pub fn expose_for_remote_write(
        mut self,
        endpoint: Arc<dyn RdmaEndpoint>,
        valid_len: usize,
        session_nonce: u64,
        seq_id: u32,
    ) -> RdmaResult<MrRemoteLease> {
        let checkout = self
            .checkout
            .take()
            .expect("MrLease holds an active SlotCheckout until consumed");
        let slot_len = checkout.slot().len;
        if valid_len == 0 || valid_len > slot_len {
            self.checkout = Some(checkout);
            return Err(RdmaError::InvalidToken(format!(
                "valid_len {} out of range 1..={}",
                valid_len, slot_len
            )));
        }
        let bound_rail = endpoint.rail_index();
        let slot = checkout.slot();
        // Verify rail registration up front BEFORE transitioning slot state or attaching `endpoint`
        // so an unregistered rail error leaves healthy endpoints untouched.
        let rkey = slice_rkey_for_rail(slot, bound_rail)?;
        let len_u32 = u32::try_from(valid_len)
            .map_err(|_| RdmaError::InvalidToken(format!("valid_len {valid_len} overflows u32")))?;
        let op_id = {
            let mut guard = slot.state.lock();
            if guard.checkout_gen != checkout.checkout_gen
                || !matches!(guard.state, SlotState::Leased)
            {
                return Err(RdmaError::Cancelled);
            }
            guard.state = SlotState::RemoteExclusive;
            guard.next_op_id = guard.next_op_id.wrapping_add(1);
            let op_id = guard.next_op_id;
            slot.outstanding_remotes.fetch_add(1, Ordering::AcqRel);
            guard.attached.push(AttachedEndpoint {
                op_id,
                endpoint: Arc::clone(&endpoint),
            });
            op_id
        };
        let token = RemoteToken {
            addr: slot.addr,
            len: len_u32,
            session_nonce,
            seq_id,
            rail_rkeys: vec![RailRkey {
                rail_index: bound_rail,
                rkey,
            }],
            preferred_rail: Some(bound_rail),
        };
        Ok(MrRemoteLease {
            checkout: Some(checkout),
            token,
            op_id,
        })
    }

    /// Freezes `[0..valid_len)` into immutable zero-copy `Bytes` backed by [`MrSliceOwner`],
    /// returning both `Bytes` and a checkout-bound [`MrRemoteHandle`] for `RDMA_READ` fan-out.
    pub fn into_bytes_with_handle(
        mut self,
        valid_len: usize,
    ) -> RdmaResult<(Bytes, MrRemoteHandle)> {
        let checkout = self
            .checkout
            .take()
            .expect("MrLease holds an active SlotCheckout until consumed");
        let slot_len = checkout.slot().len;
        if valid_len > slot_len {
            self.checkout = Some(checkout);
            return Err(RdmaError::InvalidToken(format!(
                "valid_len {} exceeds slice capacity {}",
                valid_len, slot_len
            )));
        }
        let slot = checkout.slot();
        {
            let mut guard = slot.state.lock();
            if guard.checkout_gen != checkout.checkout_gen
                || !matches!(guard.state, SlotState::Leased)
            {
                return Err(RdmaError::Cancelled);
            }
            guard.state = SlotState::Frozen;
        }
        let mut checkout = checkout;
        Arc::get_mut(&mut checkout)
            .expect("MrLease holds unique SlotCheckout prior to freeze")
            .valid_len = valid_len;

        let handle = MrRemoteHandle {
            checkout: Arc::downgrade(&checkout),
            valid_len,
        };
        let owner = MrSliceOwner { checkout };
        let bytes = Bytes::from_owner(owner);
        Ok((bytes, handle))
    }

    /// Freezes `[0..valid_len)` into immutable zero-copy `Bytes` backed by [`MrSliceOwner`].
    pub fn into_bytes(self, valid_len: usize) -> RdmaResult<Bytes> {
        let (bytes, _handle) = self.into_bytes_with_handle(valid_len)?;
        Ok(bytes)
    }
}

struct LocalReadCancelGuard {
    checkout: Option<Arc<SlotCheckout>>,
}

impl LocalReadCancelGuard {
    fn finish_to_leased(mut self) -> MrLease {
        let checkout = self
            .checkout
            .take()
            .expect("LocalReadCancelGuard holds SlotCheckout until finish/drop");
        release_remote_exclusive_to_leased(checkout)
    }
}

fn release_remote_exclusive_to_leased(checkout: Arc<SlotCheckout>) -> MrLease {
    let slot = checkout.slot();
    {
        let mut guard = slot.state.lock();
        if guard.checkout_gen == checkout.checkout_gen
            && matches!(guard.state, SlotState::RemoteExclusive)
        {
            guard.attached.clear();
            slot.outstanding_remotes.store(0, Ordering::Release);
            guard.state = SlotState::Leased;
        }
    }
    MrLease {
        checkout: Some(checkout),
    }
}

/// Exclusive incoming remote-write lease preventing host CPU access until verified completion
/// restores [`MrLease`]. Dropping this handle prior to completion triggers drain and quarantine.
pub struct MrRemoteLease {
    checkout: Option<Arc<SlotCheckout>>,
    token: RemoteToken,
    op_id: u64,
}

impl MrRemoteLease {
    /// Returns the authorized [`RemoteToken`] restricted to the bound endpoint's rail.
    ///
    /// # Safety
    /// Hardware MR keys remain valid until the enclosing slab deregisters on pool drop, not
    /// solely for this checkout. Caller must ensure the returned token is used exclusively by
    /// the bound endpoint within this checkout's lifetime and that remote writes cease before
    /// restoring host CPU access or dropping this lease.
    pub unsafe fn token(&self) -> &RemoteToken {
        &self.token
    }

    /// Restores [`MrLease`] after external protocol verification of remote write completion
    /// (e.g. multiplexed ORPC header + matching QP `ImmEvent` verified against session nonce and
    /// drained/unique QP sequence numbers).
    ///
    /// # Safety
    /// Caller must ensure:
    /// - All remote DMA writes targeting this slice have completed and their visibility fence
    ///   (scoped to this checkout, never stale cross-session IMM events) has been observed;
    /// - No further remote writes can access `[addr..addr + len)` before host CPU reuse.
    pub unsafe fn assume_remote_write_finished(mut self) -> MrLease {
        let checkout = self
            .checkout
            .take()
            .expect("MrRemoteLease holds SlotCheckout until completion/drop");
        let _ = self.op_id;
        release_remote_exclusive_to_leased(checkout)
    }
}

/// Checkout-bound handle associated with a frozen [`Bytes`] slice (`MrSliceOwner`).
///
/// Holds a weak reference to the specific slot checkout: DMA credentials and source-only writes
/// are exposed exclusively through tracked [`MrRemoteOp`] handles returned by [`Self::begin_remote`].
#[derive(Clone)]
pub struct MrRemoteHandle {
    checkout: Weak<SlotCheckout>,
    valid_len: usize,
}

impl MrRemoteHandle {
    pub fn valid_len(&self) -> usize {
        self.valid_len
    }

    pub fn outstanding_remotes(&self) -> u32 {
        let Some(checkout) = self.checkout.upgrade() else {
            return 0;
        };
        let slot = checkout.slot();
        let guard = slot.state.lock();
        if guard.checkout_gen == checkout.checkout_gen && matches!(guard.state, SlotState::Frozen) {
            slot.outstanding_remotes.load(Ordering::Acquire)
        } else {
            0
        }
    }

    pub fn begin_remote(&self, endpoint: Arc<dyn RdmaEndpoint>) -> RdmaResult<MrRemoteOp> {
        if self.valid_len == 0 {
            return Err(RdmaError::InvalidToken(
                "cannot begin remote transfer on empty 0-byte slice".to_string(),
            ));
        }
        let checkout = self.checkout.upgrade().ok_or(RdmaError::Cancelled)?;
        let rail_index = endpoint.rail_index();
        let slot = checkout.slot();
        // Verify rail registration up front before modifying state.
        let _ = slice_rkey_for_rail(slot, rail_index)?;
        let op_id = {
            let mut guard = slot.state.lock();
            if guard.checkout_gen != checkout.checkout_gen
                || !matches!(guard.state, SlotState::Frozen)
            {
                return Err(RdmaError::Cancelled);
            }
            guard.next_op_id = guard.next_op_id.wrapping_add(1);
            let op_id = guard.next_op_id;
            slot.outstanding_remotes.fetch_add(1, Ordering::AcqRel);
            guard.attached.push(AttachedEndpoint {
                op_id,
                endpoint: Arc::clone(&endpoint),
            });
            op_id
        };
        Ok(MrRemoteOp {
            checkout: Weak::clone(&self.checkout),
            endpoint,
            checkout_gen: checkout.checkout_gen,
            valid_len: self.valid_len,
            rail_index,
            op_id,
            finished: false,
        })
    }

    /// Submits and awaits a source-only local `RDMA_WRITE` reading `[0..len)` from the frozen
    /// `Bytes` slice over `endpoint` to a peer destination (`remote_addr`, `remote_rkey`).
    ///
    /// Holds its own checkout reference and endpoint attachment across `.await` so the underlying
    /// slot cannot be recycled while in-flight, and preserves healthy `endpoint` state when
    /// rejected prior to hardware submission (e.g., `PoolExhausted`).
    ///
    /// # Safety
    /// Caller must guarantee:
    /// - `[remote_addr .. remote_addr + len)` with `remote_rkey` designates a writable,
    ///   peer-registered MR destination accessible on `endpoint`'s rail that stays valid, free
    ///   of conflicting CPU/DMA aliases, and bound to active peer checkout ownership until this
    ///   future resolves cleanly (or with `err.is_pre_submission_quiescent()`) or the peer
    ///   endpoint completes drain.
    pub async unsafe fn post_write(
        &self,
        endpoint: Arc<dyn RdmaEndpoint>,
        remote_addr: u64,
        remote_rkey: u64,
        len: u32,
        imm_data: Option<u32>,
    ) -> RdmaResult<()> {
        if len == 0 || (len as usize) > self.valid_len {
            return Err(RdmaError::InvalidToken(format!(
                "write len {} out of frozen valid_len range 1..={}",
                len, self.valid_len
            )));
        }
        let checkout = self.checkout.upgrade().ok_or(RdmaError::Cancelled)?;
        let rail_index = endpoint.rail_index();
        let slot = checkout.slot();
        let local_lkey = slice_lkey_for_rail(slot, rail_index)?;
        let write_op_id = {
            let mut guard = slot.state.lock();
            if guard.checkout_gen != checkout.checkout_gen
                || !matches!(guard.state, SlotState::Frozen)
            {
                return Err(RdmaError::Cancelled);
            }
            guard.next_op_id = guard.next_op_id.wrapping_add(1);
            let write_op_id = guard.next_op_id;
            slot.outstanding_remotes.fetch_add(1, Ordering::AcqRel);
            guard.attached.push(AttachedEndpoint {
                op_id: write_op_id,
                endpoint: Arc::clone(&endpoint),
            });
            write_op_id
        };

        let write_guard = FrozenWriteGuard {
            checkout: Some(Arc::clone(&checkout)),
            endpoint: Arc::clone(&endpoint),
            write_op_id,
        };
        let completion = unsafe {
            endpoint.post_write(RdmaWriteReq {
                local_addr: slot.addr,
                local_lkey,
                remote_addr,
                remote_rkey,
                len,
                imm_data,
            })
        };
        match completion.await {
            Ok(()) => {
                write_guard.disarm();
                Ok(())
            }
            Err(err) => {
                if err.is_pre_submission_quiescent() {
                    write_guard.disarm();
                }
                Err(err)
            }
        }
    }
}

/// Guard tracking an individual outbound [`MrRemoteHandle::post_write`] submission until
/// completion, preventing slot recycling if `Bytes` drops early or the write future cancels.
struct FrozenWriteGuard {
    checkout: Option<Arc<SlotCheckout>>,
    endpoint: Arc<dyn RdmaEndpoint>,
    write_op_id: u64,
}

impl FrozenWriteGuard {
    fn disarm(mut self) {
        if let Some(checkout) = self.checkout.take() {
            let slot = checkout.slot();
            let mut guard = slot.state.lock();
            if guard.checkout_gen == checkout.checkout_gen
                && matches!(guard.state, SlotState::Frozen)
            {
                if let Some(pos) = guard
                    .attached
                    .iter()
                    .position(|entry| entry.op_id == self.write_op_id)
                {
                    guard.attached.swap_remove(pos);
                    slot.outstanding_remotes.fetch_sub(1, Ordering::AcqRel);
                }
            }
        }
    }
}

impl Drop for FrozenWriteGuard {
    fn drop(&mut self) {
        if self.checkout.take().is_some() {
            trigger_drain_isolated(&self.endpoint);
        }
    }
}

/// Live, tracked peer-pull remote operation on a frozen [`Bytes`] slice (`MrSliceOwner`).
///
/// [`Self::remote_token_for_read`] is `unsafe` because MR rkeys on read-write host slabs permit
/// remote `RDMA_WRITE` if misused by a peer, requiring the caller to uphold read-only usage and
/// checkout lifetime bounds.
pub struct MrRemoteOp {
    checkout: Weak<SlotCheckout>,
    endpoint: Arc<dyn RdmaEndpoint>,
    checkout_gen: u64,
    valid_len: usize,
    rail_index: u32,
    op_id: u64,
    finished: bool,
}

impl MrRemoteOp {
    /// Returns a [`RemoteToken`] restricted to the tracked endpoint's rail for peer `RDMA_READ`.
    ///
    /// # Safety
    /// Because RDMA MRs on writable host slabs allow both remote read and write at the hardware
    /// layer, caller must guarantee the authorized peer only issues `RDMA_READ` (never
    /// `RDMA_WRITE`) against this token within the lifetime of this tracked op and frozen `Bytes`.
    pub unsafe fn remote_token_for_read(
        &self,
        session_nonce: u64,
        seq_id: u32,
    ) -> RdmaResult<RemoteToken> {
        if self.finished {
            return Err(RdmaError::Cancelled);
        }
        let checkout = self.checkout.upgrade().ok_or(RdmaError::Cancelled)?;
        checkout.remote_token_for_rail(self.rail_index, self.valid_len, session_nonce, seq_id)
    }

    /// Marks the remote access acknowledged (ORPC Running ACK or explicit error reply)
    /// and decrements `outstanding_remotes`.
    pub fn finish(mut self) {
        self.finished = true;
        let Some(checkout) = self.checkout.upgrade() else {
            return;
        };
        let slot = checkout.slot();
        let mut guard = slot.state.lock();
        if guard.checkout_gen != self.checkout_gen || !matches!(guard.state, SlotState::Frozen) {
            return;
        }
        if let Some(pos) = guard
            .attached
            .iter()
            .position(|entry| entry.op_id == self.op_id)
        {
            guard.attached.swap_remove(pos);
            slot.outstanding_remotes.fetch_sub(1, Ordering::AcqRel);
        }
    }
}

impl Drop for MrRemoteOp {
    fn drop(&mut self) {
        if self.finished {
            return;
        }
        let Some(checkout) = self.checkout.upgrade() else {
            return;
        };
        let slot = checkout.slot();
        let still_attached = {
            let guard = slot.state.lock();
            guard.checkout_gen == self.checkout_gen
                && matches!(guard.state, SlotState::Frozen)
                && guard.attached.iter().any(|entry| entry.op_id == self.op_id)
        };
        if still_attached {
            // Keep `outstanding_remotes` elevated and `endpoint` attached so `MrSliceOwner::drop`
            // quarantines the slice until hardware drain finishes.
            trigger_drain_isolated(&self.endpoint);
        }
    }
}

/// Zero-copy [`bytes::Bytes`] owner holding an `MrPool` slot alive across clones.
pub struct MrSliceOwner {
    checkout: Arc<SlotCheckout>,
}

// SAFETY: Access to `[addr .. addr + valid_len)` is immutable once frozen in `MrSliceOwner`,
// and the underlying slab remains mapped until `MrPoolInner` drops.
unsafe impl Send for MrSliceOwner {}
unsafe impl Sync for MrSliceOwner {}

impl AsRef<[u8]> for MrSliceOwner {
    fn as_ref(&self) -> &[u8] {
        let slot = self.checkout.slot();
        // SAFETY: `valid_len <= slot.len` was verified at freeze time and no mutable alias exists.
        unsafe {
            std::slice::from_raw_parts(slot.addr as usize as *const u8, self.checkout.valid_len)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::backend::EndpointSide;
    use crate::completion::{CompletionFuture, DrainTrigger};
    use crate::tcp_rma::TcpRmaBackend;
    use crate::types::{BackendKind, BackendProbeReport, RailInfo};
    use std::future::Future;
    use std::net::{IpAddr, Ipv4Addr};
    use std::pin::Pin;
    use std::sync::atomic::AtomicUsize;
    use std::task::{RawWaker, RawWakerVTable};
    use tokio::time::timeout;

    fn test_backend() -> TcpRmaBackend {
        let lo = IpAddr::V4(Ipv4Addr::LOCALHOST);
        TcpRmaBackend::new("mr-pool-test", lo, lo, 1)
    }

    struct CountingMr {
        inner: Arc<dyn RegisteredMr>,
        active_count: Arc<AtomicUsize>,
    }

    impl Drop for CountingMr {
        fn drop(&mut self) {
            self.active_count.fetch_sub(1, Ordering::AcqRel);
        }
    }

    impl RegisteredMr for CountingMr {
        fn rail_index(&self) -> u32 {
            self.inner.rail_index()
        }
        fn addr(&self) -> u64 {
            self.inner.addr()
        }
        fn len(&self) -> usize {
            self.inner.len()
        }
        fn lkey(&self) -> u32 {
            self.inner.lkey()
        }
        fn rkey(&self) -> u64 {
            self.inner.rkey()
        }
        fn mem_kind(&self) -> MemKind {
            self.inner.mem_kind()
        }
        fn try_deregister(&self) -> RdmaResult<()> {
            self.inner.try_deregister()
        }
    }

    struct RailOverrideBackend {
        inner: TcpRmaBackend,
        rails: Vec<RailInfo>,
        active_mrs: Arc<AtomicUsize>,
    }

    impl RailOverrideBackend {
        fn new(max_mr_size: u64) -> Self {
            let inner = test_backend();
            let mut rails = inner.rails().to_vec();
            for rail in &mut rails {
                rail.max_mr_size = max_mr_size;
            }
            Self {
                inner,
                rails,
                active_mrs: Arc::new(AtomicUsize::new(0)),
            }
        }
    }

    impl RdmaBackend for RailOverrideBackend {
        fn kind(&self) -> BackendKind {
            self.inner.kind()
        }

        fn name(&self) -> &str {
            self.inner.name()
        }

        fn rails(&self) -> &[RailInfo] {
            &self.rails
        }

        fn probe(&self) -> RdmaResult<BackendProbeReport> {
            let mut report = self.inner.probe()?;
            report.rails = self.rails.clone();
            Ok(report)
        }

        unsafe fn register_mr(
            &self,
            rail_index: u32,
            addr: *mut u8,
            len: usize,
            mem_kind: MemKind,
        ) -> RdmaResult<Arc<dyn RegisteredMr>> {
            let mr = unsafe { self.inner.register_mr(rail_index, addr, len, mem_kind)? };
            self.active_mrs.fetch_add(1, Ordering::AcqRel);
            Ok(Arc::new(CountingMr {
                inner: mr,
                active_count: Arc::clone(&self.active_mrs),
            }))
        }

        fn prepare_endpoint(
            &self,
            rail_index: u32,
            side: EndpointSide,
        ) -> RdmaResult<Box<dyn crate::backend::RdmaPendingEndpoint>> {
            self.inner.prepare_endpoint(rail_index, side)
        }
    }

    async fn connect_pair_on_rail(
        backend: &TcpRmaBackend,
        rail_index: u32,
    ) -> RdmaResult<(Arc<dyn RdmaEndpoint>, Arc<dyn RdmaEndpoint>)> {
        let init = backend.prepare_endpoint(rail_index, EndpointSide::Initiator)?;
        let resp = backend.prepare_endpoint(rail_index, EndpointSide::Responder)?;
        let init_blob = init.local_handshake().to_vec();
        let resp_blob = resp.local_handshake().to_vec();
        let (ep_i, ep_r) = tokio::join!(init.activate(&resp_blob), resp.activate(&init_blob));
        Ok((ep_i?, ep_r?))
    }

    async fn connect_pair(
        backend: &TcpRmaBackend,
    ) -> RdmaResult<(Arc<dyn RdmaEndpoint>, Arc<dyn RdmaEndpoint>)> {
        connect_pair_on_rail(backend, 0).await
    }

    struct ManualDrainEndpoint {
        rail_index: u32,
        drained: AtomicBool,
        drain_triggered: AtomicBool,
        next_read_error: Mutex<Option<RdmaError>>,
        next_write_error: Mutex<Option<RdmaError>>,
        pending_write: AtomicBool,
        next_imm: Mutex<Option<crate::types::ImmEvent>>,
        waker: Mutex<Option<Waker>>,
    }

    impl ManualDrainEndpoint {
        fn new() -> Arc<Self> {
            Self::with_rail(0)
        }

        fn with_rail(rail_index: u32) -> Arc<Self> {
            Arc::new(Self {
                rail_index,
                drained: AtomicBool::new(false),
                drain_triggered: AtomicBool::new(false),
                next_read_error: Mutex::new(None),
                next_write_error: Mutex::new(None),
                pending_write: AtomicBool::new(false),
                next_imm: Mutex::new(None),
                waker: Mutex::new(None),
            })
        }

        fn complete_drain(&self) {
            self.drained.store(true, Ordering::Release);
            if let Some(w) = self.waker.lock().take() {
                w.wake();
            }
        }
    }

    impl DrainTrigger for ManualDrainEndpoint {
        fn trigger_drain_and_close(&self) {
            self.drain_triggered.store(true, Ordering::Release);
        }
    }

    unsafe impl RdmaEndpoint for ManualDrainEndpoint {
        fn id(&self) -> u64 {
            1
        }
        fn endpoint_idx(&self) -> u32 {
            0
        }
        fn rail_index(&self) -> u32 {
            self.rail_index
        }
        fn generation_tag(&self) -> u16 {
            1
        }
        fn is_alive(&self) -> bool {
            !self.drain_triggered.load(Ordering::Acquire)
        }
        fn local_handshake(&self) -> &[u8] {
            &[]
        }
        unsafe fn post_write(&self, _req: RdmaWriteReq) -> CompletionFuture {
            if let Some(err) = self.next_write_error.lock().take() {
                CompletionFuture::ready(Err(err))
            } else if self.pending_write.load(Ordering::Acquire) {
                let table = crate::completion::WaiterTable::new(4);
                let wr_id = table.allocate(0).unwrap();
                let trigger: Arc<dyn DrainTrigger> = Arc::new(NoopDrainTrigger);
                CompletionFuture::pending(table, wr_id, Some(trigger))
            } else {
                CompletionFuture::ready(Ok(()))
            }
        }
        unsafe fn post_read(&self, _req: RdmaReadReq) -> CompletionFuture {
            if let Some(err) = self.next_read_error.lock().take() {
                CompletionFuture::ready(Err(err))
            } else {
                CompletionFuture::ready(Ok(()))
            }
        }
        fn post_recv_imm(&self, _count: usize) -> RdmaResult<()> {
            Ok(())
        }
        fn poll_recv_imm_waiter(
            &self,
            _waiter_id: &mut Option<u64>,
            _cx: &mut Context<'_>,
        ) -> Poll<RdmaResult<crate::types::ImmEvent>> {
            if let Some(ev) = self.next_imm.lock().take() {
                Poll::Ready(Ok(ev))
            } else {
                Poll::Pending
            }
        }
        fn cancel_recv_imm_waiter(&self, _waiter_id: u64) {}
        fn trigger_drain_and_close(&self) {
            self.drain_triggered.store(true, Ordering::Release);
        }
        fn poll_drained_waiter(
            &self,
            waiter_id: &mut Option<u64>,
            cx: &mut Context<'_>,
        ) -> Poll<()> {
            if self.drained.load(Ordering::Acquire) {
                Poll::Ready(())
            } else {
                *waiter_id = Some(1);
                *self.waker.lock() = Some(cx.waker().clone());
                if self.drained.load(Ordering::Acquire) {
                    *self.waker.lock() = None;
                    Poll::Ready(())
                } else {
                    Poll::Pending
                }
            }
        }
        fn cancel_drained_waiter(&self, _waiter_id: u64) {
            *self.waker.lock() = None;
        }
        fn drain_trigger(&self) -> Arc<dyn DrainTrigger> {
            Arc::new(NoopDrainTrigger)
        }
    }

    struct NoopDrainTrigger;
    impl DrainTrigger for NoopDrainTrigger {
        fn trigger_drain_and_close(&self) {}
    }

    #[test]
    fn dropping_pool_releases_mrs_without_reference_cycle() {
        let backend = RailOverrideBackend::new(u64::MAX);
        let mut cfg = MrPoolConfig::new(4 * 1024 * 1024, 1024 * 1024);
        cfg.hugepage = false;
        let pool = MrPool::new(&backend, cfg).unwrap();
        assert_eq!(backend.active_mrs.load(Ordering::Acquire), 1);

        let weak_inner = Arc::downgrade(&pool.inner);
        drop(pool);
        assert!(
            weak_inner.upgrade().is_none(),
            "MrPoolInner leaked via reference cycle after dropping MrPool"
        );
        assert_eq!(backend.active_mrs.load(Ordering::Acquire), 0);
    }

    #[test]
    fn pool_dropped_before_quarantined_endpoint_drains_keeps_mrs_alive() {
        let backend = RailOverrideBackend::new(u64::MAX);
        let mut cfg = MrPoolConfig::new(2 * 1024 * 1024, 2 * 1024 * 1024);
        cfg.hugepage = false;
        let pool = MrPool::new(&backend, cfg).unwrap();
        let manual_ep = ManualDrainEndpoint::new();

        let remote_lease = pool
            .try_acquire()
            .unwrap()
            .expose_for_remote_write(Arc::clone(&manual_ep) as Arc<dyn RdmaEndpoint>, 4096, 1, 1)
            .unwrap();
        drop(pool);
        drop(remote_lease);

        assert_eq!(
            backend.active_mrs.load(Ordering::Acquire),
            1,
            "backing MR must remain registered until endpoint drain completes"
        );

        manual_ep.complete_drain();
        let deadline = std::time::Instant::now() + Duration::from_secs(2);
        while backend.active_mrs.load(Ordering::Acquire) != 0 {
            assert!(
                std::time::Instant::now() < deadline,
                "quarantined backing MR did not deregister after endpoint drained"
            );
            std::thread::sleep(Duration::from_millis(5));
        }
    }

    #[test]
    fn slabs_are_2mib_aligned_and_split_by_max_mr_size() {
        let backend = RailOverrideBackend::new(3 * 1024 * 1024);
        let mut cfg = MrPoolConfig::new(8 * 1024 * 1024, 1024 * 1024);
        cfg.slab_bytes = 4 * 1024 * 1024;
        cfg.hugepage = false;

        let pool = MrPool::new(&backend, cfg).unwrap();
        assert_eq!(pool.total_bytes(), 8 * 1024 * 1024);
        assert_eq!(pool.slab_count(), 2);
        assert_eq!(pool.capacity_slots(), 8);
        assert_eq!(pool.sub_mr_count(), 4);
        assert_eq!(backend.active_mrs.load(Ordering::Acquire), 4);
        for (addr, len, _hugetlb, sub_mrs) in pool.slab_regions() {
            assert_eq!(addr as usize % MR_SLAB_ALIGN, 0);
            assert_eq!(len % MR_SLAB_ALIGN, 0);
            assert_eq!(sub_mrs, 2);
        }
        let stats = pool.stats();
        assert_eq!(stats.free_slots, 8);
        assert_eq!(stats.armed_slots, 0);
        assert_eq!(stats.quarantined_slots, 0);
        drop(pool);
        assert_eq!(backend.active_mrs.load(Ordering::Acquire), 0);
    }

    #[test]
    fn slab_planner_preserves_full_achievable_slice_capacity_and_large_pool_bounds() {
        let backend = test_backend();
        assert_eq!(
            try_plan_slab_sizes(258 * 1024 * 1024, DEFAULT_SLAB_BYTES, 6 * 1024 * 1024)
                .unwrap()
                .iter()
                .map(|s| s / (6 * 1024 * 1024))
                .sum::<usize>(),
            43
        );
        assert_eq!(
            try_plan_slab_sizes(384 * 1024 * 1024, DEFAULT_SLAB_BYTES, 6 * 1024 * 1024)
                .unwrap()
                .iter()
                .map(|s| s / (6 * 1024 * 1024))
                .sum::<usize>(),
            64
        );

        let slice_14528k = 14_528 * 1024;
        assert_eq!(
            try_plan_slab_sizes(284 * 1024 * 1024, DEFAULT_SLAB_BYTES, slice_14528k)
                .unwrap()
                .iter()
                .map(|s| s / slice_14528k)
                .sum::<usize>(),
            20
        );

        let slice_10160k = 10_160 * 1024;
        let planned_540 =
            try_plan_slab_sizes(540 * 1024 * 1024, DEFAULT_SLAB_BYTES, slice_10160k).unwrap();
        assert_eq!(
            planned_540.iter().map(|s| s / slice_10160k).sum::<usize>(),
            54
        );

        // 12 GiB pool with 7 GiB slab target must never underflow when remaining 5 GiB < 7 GiB.
        let planned_12g = try_plan_slab_sizes(
            12 * 1024 * 1024 * 1024,
            7 * 1024 * 1024 * 1024,
            2 * 1024 * 1024,
        )
        .unwrap();
        assert_eq!(
            planned_12g,
            vec![7 * 1024 * 1024 * 1024, 5 * 1024 * 1024 * 1024]
        );

        // 12 GiB pool with 7 GiB slab target and 6 MiB slices preserves all 2048 slots.
        let planned_12g_6m = try_plan_slab_sizes(
            12 * 1024 * 1024 * 1024,
            7 * 1024 * 1024 * 1024,
            6 * 1024 * 1024,
        )
        .unwrap();
        assert_eq!(
            planned_12g_6m
                .iter()
                .map(|s| s / (6 * 1024 * 1024))
                .sum::<usize>(),
            2048
        );

        // 2056 MiB / 800 MiB / 1028 KiB must find 2048 slots using four 514 MiB slabs.
        let planned_2056 =
            try_plan_slab_sizes(2056 * 1024 * 1024, 800 * 1024 * 1024, 1028 * 1024).unwrap();
        assert_eq!(
            planned_2056
                .iter()
                .map(|s| s / (1028 * 1024))
                .sum::<usize>(),
            2048
        );
        assert_eq!(planned_2056, vec![514 * 1024 * 1024; 4]);

        // 2560 MiB / 1024 MiB / 2 MiB must use 3 slabs `[1024, 1024, 512]` MiB, not 258 slabs.
        let planned_2560 =
            try_plan_slab_sizes(2560 * 1024 * 1024, 1024 * 1024 * 1024, 2 * 1024 * 1024).unwrap();
        assert_eq!(
            planned_2560,
            vec![1024 * 1024 * 1024, 1024 * 1024 * 1024, 512 * 1024 * 1024]
        );

        // 8 GiB pool with 2044 KiB slices must choose 32 x 256 MiB slabs (not 2064 tiny slabs).
        let planned_8g =
            try_plan_slab_sizes(8 * 1024 * 1024 * 1024, DEFAULT_SLAB_BYTES, 2044 * 1024).unwrap();
        assert_eq!(planned_8g.len(), 32);
        assert_eq!(
            planned_8g.iter().map(|s| s / (2044 * 1024)).sum::<usize>(),
            4096
        );

        // 1026 MiB pool with 16 MiB slabs & 16 MiB slices must keep all slabs <= 16 MiB (64 slots)
        // without allocating an unusable sub-slice 2 MiB slab.
        let planned_1026 =
            try_plan_slab_sizes(1026 * 1024 * 1024, 16 * 1024 * 1024, 16 * 1024 * 1024).unwrap();
        assert_eq!(planned_1026.len(), 64);
        assert_eq!(
            planned_1026
                .iter()
                .map(|s| s / (16 * 1024 * 1024))
                .sum::<usize>(),
            64
        );

        // 16 GiB pool with 4160 KiB slices achieves all 4032 slots in 64 full 256 MiB slabs.
        let planned_16g =
            try_plan_slab_sizes(16 * 1024 * 1024 * 1024, DEFAULT_SLAB_BYTES, 4160 * 1024).unwrap();
        assert_eq!(planned_16g.len(), 64);
        assert_eq!(
            planned_16g.iter().map(|s| s / (4160 * 1024)).sum::<usize>(),
            4032
        );

        // 8 GiB pool with 268 KiB slices achieves 31,300 slots in 34 slabs (not 48 small slabs).
        let planned_268k =
            try_plan_slab_sizes(8 * 1024 * 1024 * 1024, DEFAULT_SLAB_BYTES, 268 * 1024).unwrap();
        assert_eq!(
            planned_268k.iter().map(|s| s / (268 * 1024)).sum::<usize>(),
            31_300
        );
        assert_eq!(planned_268k.len(), 34);

        // 10 GiB pool with 5 GiB slab limit and 12 MiB slices finds 853 slots via 3 slabs.
        let planned_10g_12m = try_plan_slab_sizes(
            10 * 1024 * 1024 * 1024,
            5 * 1024 * 1024 * 1024,
            12 * 1024 * 1024,
        )
        .unwrap();
        assert_eq!(
            planned_10g_12m
                .iter()
                .map(|s| s / (12 * 1024 * 1024))
                .sum::<usize>(),
            853
        );

        // 16 GiB pool with 256 MiB target and 4288 KiB slices achieves all 3,912 slots in <= 96
        // slabs using mixed slab sizes (`56 x 134 + 40 x 222` MiB).
        let planned_16g_4288k =
            try_plan_slab_sizes(16 * 1024 * 1024 * 1024, DEFAULT_SLAB_BYTES, 4288 * 1024).unwrap();
        assert_eq!(
            planned_16g_4288k
                .iter()
                .map(|s| s / (4288 * 1024))
                .sum::<usize>(),
            3912
        );
        assert!(planned_16g_4288k.len() <= 96);

        // Near-`usize::MAX` 2 MiB-aligned pool (including `slab_bytes > pool_bytes` with
        // non-dividing slice size) must reject cleanly in O(1) without exhausting memory.
        let huge_aligned_pool = (usize::MAX / MR_SLAB_ALIGN) * MR_SLAB_ALIGN;
        let huge_cfg = MrPoolConfig::new(huge_aligned_pool, 4096);
        assert!(matches!(
            MrPool::new(&backend, huge_cfg),
            Err(RdmaError::InvalidToken(_))
        ));
        let mut oversized_slab_cfg =
            MrPoolConfig::new(huge_aligned_pool - MR_SLAB_ALIGN, 12 * 1024);
        oversized_slab_cfg.slab_bytes = huge_aligned_pool;
        assert!(matches!(
            MrPool::new(&backend, oversized_slab_cfg),
            Err(RdmaError::InvalidToken(_))
        ));

        // Exceeding packed 21-bit slot limit must reject BEFORE allocating or registering any slab.
        let over_cap_backend = RailOverrideBackend::new(u64::MAX);
        let mut over_cap = MrPoolConfig::new(8 * 1024 * 1024 * 1024, 4096);
        over_cap.hugepage = false;
        assert!(matches!(
            MrPool::new(&over_cap_backend, over_cap),
            Err(RdmaError::InvalidToken(_))
        ));
        assert_eq!(over_cap_backend.active_mrs.load(Ordering::Acquire), 0);

        let mut cfg = MrPoolConfig::new(10 * 1024 * 1024, 6 * 1024 * 1024);
        cfg.slab_bytes = 8 * 1024 * 1024;
        cfg.hugepage = false;
        let pool = MrPool::new(&backend, cfg).unwrap();
        assert_eq!(pool.capacity_slots(), 1);
    }

    #[test]
    fn config_rejects_unaligned_pool_and_slice() {
        let backend = test_backend();
        let bad_pool = MrPoolConfig::new(3 * 1024 * 1024, 1024 * 1024);
        assert!(matches!(
            MrPool::new(&backend, bad_pool),
            Err(RdmaError::InvalidToken(_))
        ));

        let bad_slice = MrPoolConfig::new(2 * 1024 * 1024, 4097);
        assert!(matches!(
            MrPool::new(&backend, bad_slice),
            Err(RdmaError::InvalidToken(_))
        ));

        let mut shm_cfg = MrPoolConfig::new(2 * 1024 * 1024, 1024 * 1024);
        shm_cfg.mem_kind = MemKind::HostShm { shm_fd: 3 };
        assert!(matches!(
            MrPool::new(&backend, shm_cfg),
            Err(RdmaError::InvalidToken(_))
        ));

        let mut dmabuf_cfg = MrPoolConfig::new(2 * 1024 * 1024, 1024 * 1024);
        dmabuf_cfg.mem_kind = MemKind::DeviceDmabuf { dmabuf_fd: 4 };
        assert!(matches!(
            MrPool::new(&backend, dmabuf_cfg),
            Err(RdmaError::InvalidToken(_))
        ));

        let tiny_max_mr = RailOverrideBackend::new(512 * 1024);
        let too_big_slice = MrPoolConfig::new(2 * 1024 * 1024, 1024 * 1024);
        assert!(matches!(
            MrPool::new(&tiny_max_mr, too_big_slice),
            Err(RdmaError::InvalidToken(_))
        ));
    }

    #[tokio::test]
    async fn multi_rail_tokens_restrict_keys_and_unregistered_rail_preserves_endpoint() {
        let lo = IpAddr::V4(Ipv4Addr::LOCALHOST);
        let backend = TcpRmaBackend::new("multi-rail-pool-test", lo, lo, 2);
        let mut cfg = MrPoolConfig::new(2 * 1024 * 1024, 1024 * 1024);
        cfg.hugepage = false;
        let pool = MrPool::new(&backend, cfg).unwrap();

        let (ep_r1, peer_r1) = connect_pair_on_rail(&backend, 1).await.unwrap();

        let lease = pool.acquire().await.unwrap();
        let remote_lease = lease
            .expose_for_remote_write(Arc::clone(&ep_r1), 4096, 88, 3)
            .unwrap();
        let tok = unsafe { remote_lease.token() }.clone();
        assert_eq!(tok.preferred_rail, Some(1));
        assert_eq!(tok.rail_rkeys.len(), 1);
        assert_eq!(tok.rail_rkeys[0].rail_index, 1);

        let lease_back = unsafe { remote_lease.assume_remote_write_finished() };
        let (bytes, handle) = lease_back.into_bytes_with_handle(4096).unwrap();
        let op = handle.begin_remote(Arc::clone(&ep_r1)).unwrap();
        let read_tok = unsafe { op.remote_token_for_read(99, 4) }.unwrap();
        assert_eq!(read_tok.preferred_rail, Some(1));
        assert_eq!(read_tok.rail_rkeys.len(), 1);
        assert_eq!(read_tok.rail_rkeys[0].rail_index, 1);

        op.finish();
        drop(bytes);

        // Unregistered rail endpoint error must NOT transition slot or close healthy endpoint.
        let unregistered_ep = ManualDrainEndpoint::with_rail(99);
        let lease_err = pool.acquire().await.unwrap();
        let err = lease_err
            .expose_for_remote_write(
                Arc::clone(&unregistered_ep) as Arc<dyn RdmaEndpoint>,
                4096,
                1,
                1,
            )
            .err()
            .unwrap();
        assert!(matches!(err, RdmaError::NoDevice(_)));
        assert!(unregistered_ep.is_alive());
        assert_eq!(pool.stats().free_slots, 2);
        assert_eq!(pool.stats().quarantined_slots, 0);

        ep_r1.trigger_drain_and_close();
        peer_r1.trigger_drain_and_close();
        ep_r1.wait_drained().await;
        peer_r1.wait_drained().await;
    }

    #[tokio::test]
    async fn zero_copy_bytes_fanout_and_outbound_write_retain_slot_until_completion() {
        let backend = test_backend();
        let mut cfg = MrPoolConfig::new(2 * 1024 * 1024, 1024 * 1024);
        cfg.hugepage = false;
        let pool = MrPool::new(&backend, cfg).unwrap();

        let (ep1, peer1) = connect_pair(&backend).await.unwrap();
        let (ep2, peer2) = connect_pair(&backend).await.unwrap();
        let (ep3, peer3) = connect_pair(&backend).await.unwrap();

        let mut lease = pool.acquire().await.unwrap();
        let expected_addr = lease.slice_addr();
        let payload = b"curvine-rdma-3way-zero-copy";
        lease.as_mut_slice()[..payload.len()].copy_from_slice(payload);

        let (bytes, handle) = lease.into_bytes_with_handle(payload.len()).unwrap();
        assert_eq!(bytes.as_ptr() as u64, expected_addr);
        assert_eq!(bytes.as_ref(), payload);

        let b1 = bytes.clone();
        let b2 = bytes.clone();
        let b3 = bytes.clone();
        drop(bytes);

        let r1 = handle.begin_remote(Arc::clone(&ep1)).unwrap();
        let r2 = handle.begin_remote(Arc::clone(&ep2)).unwrap();
        let r3 = handle.begin_remote(Arc::clone(&ep3)).unwrap();
        assert_eq!(handle.outstanding_remotes(), 3);

        let tok = unsafe { r1.remote_token_for_read(42, 1) }.unwrap();
        let mut dst = vec![0u8; payload.len()];
        let dst_mr = unsafe {
            backend
                .register_mr(0, dst.as_mut_ptr(), dst.len(), MemKind::HostPinned)
                .unwrap()
        };
        unsafe {
            peer1.post_read(RdmaReadReq {
                local_addr: dst_mr.addr(),
                local_lkey: dst_mr.lkey(),
                remote_addr: tok.addr,
                remote_rkey: tok.rkey_for_rail(0).unwrap(),
                len: tok.len,
            })
        }
        .await
        .unwrap();
        assert_eq!(&dst, payload);

        let mut dst2 = vec![0u8; payload.len()];
        let dst2_mr = unsafe {
            backend
                .register_mr(0, dst2.as_mut_ptr(), dst2.len(), MemKind::HostPinned)
                .unwrap()
        };
        unsafe {
            handle
                .post_write(
                    Arc::clone(&ep2),
                    dst2_mr.addr(),
                    dst2_mr.rkey(),
                    payload.len() as u32,
                    None,
                )
                .await
                .unwrap();
        }
        assert_eq!(&dst2, payload);

        r1.finish();
        drop(b1);
        r2.finish();
        drop(b2);
        r3.finish();
        drop(handle);
        drop(b3);
        let stats = pool.stats();
        assert_eq!(stats.free_slots, 2);
        assert_eq!(stats.armed_slots, 0);
        assert_eq!(stats.quarantined_slots, 0);

        // Verify cancelling `handle.post_write(...)` retains/quarantines the slot even if `Bytes`
        // drops while the write future is dropped.
        let mut pool_cfg1 = MrPoolConfig::new(2 * 1024 * 1024, 2 * 1024 * 1024);
        pool_cfg1.hugepage = false;
        let single_pool = MrPool::new(&backend, pool_cfg1).unwrap();
        let pending_ep = ManualDrainEndpoint::new();
        pending_ep.pending_write.store(true, Ordering::Release);

        let mut lease_s = single_pool.acquire().await.unwrap();
        lease_s.as_mut_slice()[..4].copy_from_slice(b"test");
        let (bytes_s, handle_s) = lease_s.into_bytes_with_handle(4096).unwrap();
        {
            const NOOP_VT: RawWakerVTable =
                RawWakerVTable::new(|p| RawWaker::new(p, &NOOP_VT), |_| {}, |_| {}, |_| {});
            let waker = unsafe { Waker::from_raw(RawWaker::new(ptr::null(), &NOOP_VT)) };
            let mut cx = Context::from_waker(&waker);
            let mut write_fut = Box::pin(unsafe {
                handle_s.post_write(
                    Arc::clone(&pending_ep) as Arc<dyn RdmaEndpoint>,
                    0x2000,
                    1,
                    4096,
                    None,
                )
            });
            assert!(matches!(
                Pin::as_mut(&mut write_fut).poll(&mut cx),
                Poll::Pending
            ));
        }
        drop(handle_s);
        drop(bytes_s);
        assert_eq!(single_pool.stats().quarantined_slots, 1);
        assert!(!pending_ep.is_alive());
        pending_ep.complete_drain();
        let deadline = std::time::Instant::now() + Duration::from_secs(2);
        while single_pool.stats().free_slots != 1 {
            assert!(std::time::Instant::now() < deadline);
            std::thread::sleep(Duration::from_millis(5));
        }

        for ep in [ep1, peer1, ep2, peer2, ep3, peer3] {
            ep.trigger_drain_and_close();
            ep.wait_drained().await;
        }
    }

    #[tokio::test]
    async fn stale_remote_handle_rejected_after_bytes_drop_and_slot_reacquire() {
        let backend = test_backend();
        let mut cfg = MrPoolConfig::new(2 * 1024 * 1024, 2 * 1024 * 1024);
        cfg.hugepage = false;
        let pool = MrPool::new(&backend, cfg).unwrap();
        let (ep, peer) = connect_pair(&backend).await.unwrap();

        let mut lease1 = pool.acquire().await.unwrap();
        lease1.as_mut_slice()[..4].copy_from_slice(b"old1");
        let (bytes1, stale_handle) = lease1.into_bytes_with_handle(4096).unwrap();
        let op1 = stale_handle.begin_remote(Arc::clone(&ep)).unwrap();
        op1.finish();
        let cloned_handle = stale_handle.clone();
        drop(bytes1);

        let mut lease2 = pool.acquire().await.unwrap();
        lease2.as_mut_slice()[..4].copy_from_slice(b"new2");
        let (_bytes2, _live_handle) = lease2.into_bytes_with_handle(4096).unwrap();

        assert!(matches!(
            cloned_handle.begin_remote(Arc::clone(&ep)),
            Err(RdmaError::Cancelled)
        ));
        assert_eq!(cloned_handle.outstanding_remotes(), 0);

        ep.trigger_drain_and_close();
        peer.trigger_drain_and_close();
        ep.wait_drained().await;
        peer.wait_drained().await;
    }

    #[tokio::test]
    async fn timeout_cancellation_quarantines_slot_until_endpoint_drains() {
        let backend = test_backend();
        let mut cfg = MrPoolConfig::new(2 * 1024 * 1024, 2 * 1024 * 1024);
        cfg.hugepage = false;
        let pool = MrPool::new(&backend, cfg).unwrap();

        let (ep1, peer1) = connect_pair(&backend).await.unwrap();
        let (ep2, peer2) = connect_pair(&backend).await.unwrap();

        let mut lease = pool.acquire().await.unwrap();
        lease.as_mut_slice()[..8].copy_from_slice(&[0xAB; 8]);
        let (bytes, handle) = lease.into_bytes_with_handle(64 * 1024).unwrap();

        let r1 = handle.begin_remote(Arc::clone(&ep1)).unwrap();
        let r2 = handle.begin_remote(Arc::clone(&ep2)).unwrap();
        r1.finish();
        drop(handle);
        drop(r2);
        drop(bytes);

        assert_eq!(pool.stats().quarantine_events_total, 1);

        let reacquired = timeout(Duration::from_secs(2), pool.acquire())
            .await
            .expect("1-slot pool did not reclaim quarantined slot")
            .unwrap();
        assert!(ep1.is_alive());
        assert!(!ep2.is_alive());
        drop(reacquired);

        let final_stats = pool.stats();
        assert_eq!(final_stats.free_slots, 1);
        assert_eq!(final_stats.armed_slots, 0);
        assert_eq!(final_stats.quarantined_slots, 0);

        for ep in [ep1, peer1, ep2, peer2] {
            ep.trigger_drain_and_close();
            ep.wait_drained().await;
        }
    }

    #[tokio::test]
    async fn pre_submission_rejected_local_read_preserves_healthy_endpoint() {
        let backend = test_backend();
        let mut cfg = MrPoolConfig::new(2 * 1024 * 1024, 2 * 1024 * 1024);
        cfg.hugepage = false;
        let pool = MrPool::new(&backend, cfg).unwrap();
        let manual_ep = ManualDrainEndpoint::new();

        *manual_ep.next_read_error.lock() = Some(RdmaError::PoolExhausted);
        let lease = pool.acquire().await.unwrap();
        let res = unsafe {
            lease
                .read_from_remote(
                    Arc::clone(&manual_ep) as Arc<dyn RdmaEndpoint>,
                    0x1000,
                    1,
                    4096,
                )
                .await
        };
        assert!(matches!(res, Err(RdmaError::PoolExhausted)));
        assert!(
            manual_ep.is_alive(),
            "PoolExhausted rejection must not close healthy endpoint"
        );
        assert_eq!(pool.stats().free_slots, 1);
        assert_eq!(pool.stats().quarantined_slots, 0);
        assert_eq!(pool.stats().quarantine_events_total, 0);

        let lease2 = pool.acquire().await.unwrap();
        let remote_lease = lease2
            .expose_for_remote_write(Arc::clone(&manual_ep) as Arc<dyn RdmaEndpoint>, 4096, 1, 1)
            .unwrap();
        drop(remote_lease);
        assert!(!manual_ep.is_alive());
        assert_eq!(pool.stats().quarantined_slots, 1);
        manual_ep.complete_drain();
        let deadline = std::time::Instant::now() + Duration::from_secs(2);
        while pool.stats().free_slots != 1 {
            assert!(std::time::Instant::now() < deadline);
            std::thread::sleep(Duration::from_millis(5));
        }

        // Pre-submission `PoolExhausted` on outbound `MrRemoteHandle::post_write` must also
        // preserve healthy endpoint and release slot without quarantine.
        let ep_out = ManualDrainEndpoint::new();
        *ep_out.next_write_error.lock() = Some(RdmaError::PoolExhausted);
        let lease3 = pool.acquire().await.unwrap();
        let (bytes3, handle3) = lease3.into_bytes_with_handle(4096).unwrap();
        let write_err = unsafe {
            handle3
                .post_write(
                    Arc::clone(&ep_out) as Arc<dyn RdmaEndpoint>,
                    0x2000,
                    1,
                    4096,
                    None,
                )
                .await
        };
        assert!(matches!(write_err, Err(RdmaError::PoolExhausted)));
        drop(handle3);
        drop(bytes3);
        assert!(
            ep_out.is_alive(),
            "outbound write PoolExhausted must not close healthy endpoint"
        );
        assert_eq!(pool.stats().free_slots, 1);
        assert_eq!(pool.stats().quarantined_slots, 0);
    }

    #[tokio::test]
    async fn single_slot_pool_applies_backpressure_and_reclaims_under_contention() {
        let backend = test_backend();
        let mut cfg = MrPoolConfig::new(2 * 1024 * 1024, 2 * 1024 * 1024);
        cfg.hugepage = false;
        let pool = MrPool::new(&backend, cfg).unwrap();
        assert_eq!(pool.capacity_slots(), 1);

        let held = pool.acquire().await.unwrap();
        assert!(pool.try_acquire().is_none());
        assert!(matches!(
            pool.acquire_timeout(Duration::from_millis(20)).await,
            Err(RdmaError::PoolExhausted)
        ));

        let mut waiters = Vec::new();
        for i in 0..8usize {
            let pool_c = pool.clone();
            waiters.push(tokio::spawn(async move {
                let mut lease = pool_c.acquire().await.unwrap();
                lease.as_mut_slice()[0] = i as u8;
                let b = lease.into_bytes(4096).unwrap();
                assert_eq!(b[0], i as u8);
            }));
        }

        tokio::time::sleep(Duration::from_millis(20)).await;
        drop(held);

        for waiter in waiters {
            timeout(Duration::from_secs(2), waiter)
                .await
                .unwrap()
                .unwrap();
        }
        let stats = pool.stats();
        assert_eq!(stats.free_slots, 1);
        assert_eq!(stats.armed_slots, 0);
        assert_eq!(stats.quarantined_slots, 0);
    }

    #[tokio::test]
    async fn worker_side_rdma_write_and_bound_local_read_expose_zero_copy_bytes() {
        let backend = test_backend();
        let mut cfg = MrPoolConfig::new(4 * 1024 * 1024, 1024 * 1024);
        cfg.hugepage = false;
        let pool = MrPool::new(&backend, cfg).unwrap();

        let (client_ep, worker_ep) = connect_pair(&backend).await.unwrap();
        client_ep.post_recv_imm(2).unwrap();

        let mut src = vec![0x5Cu8; 32 * 1024];
        let src_mr = unsafe {
            backend
                .register_mr(0, src.as_mut_ptr(), src.len(), MemKind::HostPinned)
                .unwrap()
        };

        let lease = pool.acquire().await.unwrap();
        let remote_lease = lease
            .expose_for_remote_write(Arc::clone(&client_ep), src.len(), 77, 9)
            .unwrap();
        let tok = unsafe { remote_lease.token() }.clone();

        unsafe {
            worker_ep.post_write(RdmaWriteReq {
                local_addr: src_mr.addr(),
                local_lkey: src_mr.lkey(),
                remote_addr: tok.addr,
                remote_rkey: tok.rkey_for_rail(0).unwrap(),
                len: tok.len,
                imm_data: Some(9),
            })
        }
        .await
        .unwrap();

        let imm = client_ep.recv_imm().await.unwrap();
        assert_eq!(imm.seq_id, 9);
        let completed_lease = unsafe { remote_lease.assume_remote_write_finished() };
        let bytes = completed_lease.into_bytes(src.len()).unwrap();
        assert_eq!(bytes.as_ref(), src.as_slice());

        let worker_lease = pool.acquire().await.unwrap();
        let pulled_lease = unsafe {
            worker_lease
                .read_from_remote(
                    Arc::clone(&worker_ep),
                    src_mr.addr(),
                    src_mr.rkey(),
                    src.len() as u32,
                )
                .await
                .unwrap()
        };
        assert_eq!(&pulled_lease.as_slice()[..src.len()], src.as_slice());
        drop(pulled_lease);
        drop(bytes);

        let stats = pool.stats();
        assert_eq!(stats.free_slots, 4);
        assert_eq!(stats.armed_slots, 0);
        assert_eq!(stats.quarantined_slots, 0);

        client_ep.trigger_drain_and_close();
        worker_ep.trigger_drain_and_close();
        client_ep.wait_drained().await;
        worker_ep.wait_drained().await;
    }

    #[tokio::test]
    async fn hugepage_fallback_and_remote_lease_cancel_quarantine_work_cleanly() {
        let backend = test_backend();
        let mut cfg = MrPoolConfig::new(2 * 1024 * 1024, 2 * 1024 * 1024);
        cfg.hugepage = true;
        let pool = MrPool::new(&backend, cfg).unwrap();

        let stats_init = pool.stats();
        assert_eq!(stats_init.hugepage_slabs + stats_init.thp_fallback_slabs, 1);

        let (ep, peer) = connect_pair(&backend).await.unwrap();
        let lease = pool.acquire().await.unwrap();
        let remote_lease = lease
            .expose_for_remote_write(Arc::clone(&ep), 4096, 11, 1)
            .unwrap();
        drop(remote_lease);

        assert_eq!(pool.stats().quarantine_events_total, 1);
        let reacquired = timeout(Duration::from_secs(2), pool.acquire())
            .await
            .expect("quarantined remote lease should reclaim cleanly")
            .unwrap();
        drop(reacquired);
        assert_eq!(pool.stats().free_slots, 1);
        assert_eq!(pool.stats().quarantined_slots, 0);

        peer.trigger_drain_and_close();
        ep.wait_drained().await;
        peer.wait_drained().await;
    }

    #[test]
    fn outside_runtime_drop_and_reentrant_waker_calling_reclaim_do_not_deadlock() {
        let backend = test_backend();
        let mut cfg = MrPoolConfig::new(2 * 1024 * 1024, 2 * 1024 * 1024);
        cfg.hugepage = false;
        let pool = MrPool::new(&backend, cfg).unwrap();
        let manual_ep = ManualDrainEndpoint::new();

        let remote_lease = pool
            .try_acquire()
            .unwrap()
            .expose_for_remote_write(Arc::clone(&manual_ep) as Arc<dyn RdmaEndpoint>, 4096, 1, 1)
            .unwrap();
        drop(remote_lease);
        assert_eq!(pool.stats().quarantined_slots, 1);

        struct HookData {
            pool: MrPool,
            unblocked: AtomicBool,
        }
        unsafe fn clone_hook(ptr: *const ()) -> RawWaker {
            Arc::increment_strong_count(ptr as *const HookData);
            RawWaker::new(ptr, &VTABLE)
        }
        unsafe fn wake_hook(ptr: *const ()) {
            let data = unsafe { Arc::from_raw(ptr as *const HookData) };
            data.pool.reclaim_quarantined();
            let _ = data.pool.stats();
            data.unblocked.store(true, Ordering::Release);
        }
        unsafe fn wake_by_ref_hook(ptr: *const ()) {
            let data = unsafe { &*(ptr as *const HookData) };
            data.pool.reclaim_quarantined();
            let _ = data.pool.stats();
            data.unblocked.store(true, Ordering::Release);
        }
        unsafe fn drop_hook(ptr: *const ()) {
            unsafe { Arc::decrement_strong_count(ptr as *const HookData) };
        }
        static VTABLE: RawWakerVTable =
            RawWakerVTable::new(clone_hook, wake_hook, wake_by_ref_hook, drop_hook);

        let hook = Arc::new(HookData {
            pool: pool.clone(),
            unblocked: AtomicBool::new(false),
        });
        let raw = RawWaker::new(Arc::into_raw(Arc::clone(&hook)).cast::<()>(), &VTABLE);
        let custom_waker = unsafe { Waker::from_raw(raw) };
        let mut cx = Context::from_waker(&custom_waker);

        let mut acquire_fut = Box::pin(pool.acquire());
        assert!(matches!(
            Pin::as_mut(&mut acquire_fut).poll(&mut cx),
            Poll::Pending
        ));

        manual_ep.complete_drain();
        let deadline = std::time::Instant::now() + Duration::from_secs(2);
        while !hook.unblocked.load(Ordering::Acquire) {
            assert!(
                std::time::Instant::now() < deadline,
                "reentrant waker did not unblock cleanly"
            );
            std::thread::sleep(Duration::from_millis(5));
        }
        let Poll::Ready(res) = Pin::as_mut(&mut acquire_fut).poll(&mut cx) else {
            panic!("acquire should now be ready after drain completed");
        };
        drop(res.unwrap());
        assert_eq!(pool.stats().free_slots, 1);
        assert_eq!(pool.stats().quarantined_slots, 0);
    }

    #[test]
    fn quarantine_recovers_when_dropping_runtime_stays_idle_or_shuts_down() {
        let backend = test_backend();
        let mut cfg = MrPoolConfig::new(2 * 1024 * 1024, 2 * 1024 * 1024);
        cfg.hugepage = false;
        let pool = MrPool::new(&backend, cfg).unwrap();
        let manual_ep = ManualDrainEndpoint::new();

        let rt1 = tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .build()
            .unwrap();
        rt1.block_on(async {
            let lease = pool.acquire().await.unwrap();
            let remote_lease = lease
                .expose_for_remote_write(
                    Arc::clone(&manual_ep) as Arc<dyn RdmaEndpoint>,
                    4096,
                    1,
                    1,
                )
                .unwrap();
            drop(remote_lease);
        });
        assert_eq!(pool.stats().quarantined_slots, 1);

        let ep_completer = Arc::clone(&manual_ep);
        let finisher = std::thread::spawn(move || {
            std::thread::sleep(Duration::from_millis(25));
            ep_completer.complete_drain();
        });

        let rt2 = tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .build()
            .unwrap();
        let reacquired = rt2.block_on(async {
            timeout(Duration::from_secs(2), pool.acquire())
                .await
                .expect("quarantined slot stalled while original runtime sat idle")
                .unwrap()
        });
        finisher.join().unwrap();
        drop(reacquired);
        drop(rt1);
        drop(rt2);
        assert_eq!(pool.stats().free_slots, 1);
        assert_eq!(pool.stats().quarantined_slots, 0);
    }

    #[test]
    fn empty_slice_begin_remote_rejected_without_closing_endpoint() {
        let backend = test_backend();
        let mut cfg = MrPoolConfig::new(2 * 1024 * 1024, 2 * 1024 * 1024);
        cfg.hugepage = false;
        let pool = MrPool::new(&backend, cfg).unwrap();
        let ep = ManualDrainEndpoint::new();

        let (bytes, handle) = pool
            .try_acquire()
            .unwrap()
            .into_bytes_with_handle(0)
            .unwrap();
        assert!(matches!(
            handle.begin_remote(Arc::clone(&ep) as Arc<dyn RdmaEndpoint>),
            Err(RdmaError::InvalidToken(_))
        ));
        assert!(ep.is_alive());
        assert_eq!(handle.outstanding_remotes(), 0);
        drop(handle);
        drop(bytes);
        assert_eq!(pool.stats().free_slots, 1);
        assert_eq!(pool.stats().quarantined_slots, 0);
    }

    #[test]
    fn panicking_drain_callback_isolates_failure_and_keeps_backing_alive() {
        struct PanicThenRecoverEndpoint {
            panic_remaining: AtomicUsize,
            drained: AtomicBool,
            waker: Mutex<Option<Waker>>,
        }
        impl DrainTrigger for PanicThenRecoverEndpoint {
            fn trigger_drain_and_close(&self) {}
        }
        unsafe impl RdmaEndpoint for PanicThenRecoverEndpoint {
            fn id(&self) -> u64 {
                99
            }
            fn endpoint_idx(&self) -> u32 {
                0
            }
            fn rail_index(&self) -> u32 {
                0
            }
            fn generation_tag(&self) -> u16 {
                1
            }
            fn is_alive(&self) -> bool {
                false
            }
            fn local_handshake(&self) -> &[u8] {
                &[]
            }
            unsafe fn post_write(&self, _req: RdmaWriteReq) -> CompletionFuture {
                unimplemented!()
            }
            unsafe fn post_read(&self, _req: RdmaReadReq) -> CompletionFuture {
                unimplemented!()
            }
            fn post_recv_imm(&self, _count: usize) -> RdmaResult<()> {
                Ok(())
            }
            fn poll_recv_imm_waiter(
                &self,
                _waiter_id: &mut Option<u64>,
                _cx: &mut Context<'_>,
            ) -> Poll<RdmaResult<crate::types::ImmEvent>> {
                Poll::Pending
            }
            fn cancel_recv_imm_waiter(&self, _waiter_id: u64) {}
            fn trigger_drain_and_close(&self) {}
            fn poll_drained_waiter(
                &self,
                _waiter_id: &mut Option<u64>,
                cx: &mut Context<'_>,
            ) -> Poll<()> {
                if self.panic_remaining.load(Ordering::Acquire) > 0 {
                    self.panic_remaining.fetch_sub(1, Ordering::AcqRel);
                    *self.waker.lock() = Some(cx.waker().clone());
                    panic!("simulated backend poll_drained_waiter panic");
                }
                if self.drained.load(Ordering::Acquire) {
                    Poll::Ready(())
                } else {
                    *self.waker.lock() = Some(cx.waker().clone());
                    Poll::Pending
                }
            }
            fn cancel_drained_waiter(&self, _waiter_id: u64) {}
            fn drain_trigger(&self) -> Arc<dyn DrainTrigger> {
                Arc::new(NoopDrainTrigger)
            }
        }

        let backend = RailOverrideBackend::new(u64::MAX);
        let mut cfg = MrPoolConfig::new(4 * 1024 * 1024, 2 * 1024 * 1024);
        cfg.hugepage = false;
        let pool = MrPool::new(&backend, cfg).unwrap();

        let panic_ep = Arc::new(PanicThenRecoverEndpoint {
            panic_remaining: AtomicUsize::new(1),
            drained: AtomicBool::new(false),
            waker: Mutex::new(None),
        });
        let healthy_ep = ManualDrainEndpoint::new();

        let r_bad = pool
            .try_acquire()
            .unwrap()
            .expose_for_remote_write(Arc::clone(&panic_ep) as Arc<dyn RdmaEndpoint>, 4096, 1, 1)
            .unwrap();
        let r_good = pool
            .try_acquire()
            .unwrap()
            .expose_for_remote_write(Arc::clone(&healthy_ep) as Arc<dyn RdmaEndpoint>, 4096, 2, 1)
            .unwrap();

        // Drop `pool` and enqueue the panicking endpoint FIRST so it is in the batch with `r_good`.
        let pool_weak = Arc::downgrade(&pool.inner);
        drop(pool);
        drop(r_bad);
        drop(r_good);

        assert_eq!(backend.active_mrs.load(Ordering::Acquire), 1);

        // Complete the healthy endpoint while panic_ep is still quarantined: backing must remain
        // alive until `panic_ep` recovers and drains too, and reaper must auto-retry without
        // needing an extra external wake or manual poll.
        healthy_ep.complete_drain();
        assert_eq!(backend.active_mrs.load(Ordering::Acquire), 1);

        // Set `panic_ep` drained while `panic_remaining == 0` so after one backoff retry on the
        // reaper thread, backing releases autonomously.
        panic_ep.drained.store(true, Ordering::Release);
        let deadline = std::time::Instant::now() + Duration::from_secs(2);
        while backend.active_mrs.load(Ordering::Acquire) != 0 || pool_weak.upgrade().is_some() {
            assert!(
                std::time::Instant::now() < deadline,
                "quarantine reaper stalled after isolated callback panic"
            );
            std::thread::sleep(Duration::from_millis(5));
        }
    }

    #[test]
    fn panicking_trigger_and_panicking_waiter_waker_preserve_backing_and_sibling_pools() {
        struct PanicTriggerEndpoint {
            drained: AtomicBool,
            waker: Mutex<Option<Waker>>,
        }
        impl DrainTrigger for PanicTriggerEndpoint {
            fn trigger_drain_and_close(&self) {
                panic!("simulated trigger_drain_and_close panic");
            }
        }
        unsafe impl RdmaEndpoint for PanicTriggerEndpoint {
            fn id(&self) -> u64 {
                101
            }
            fn endpoint_idx(&self) -> u32 {
                0
            }
            fn rail_index(&self) -> u32 {
                0
            }
            fn generation_tag(&self) -> u16 {
                1
            }
            fn is_alive(&self) -> bool {
                false
            }
            fn local_handshake(&self) -> &[u8] {
                &[]
            }
            unsafe fn post_write(&self, _req: RdmaWriteReq) -> CompletionFuture {
                unimplemented!()
            }
            unsafe fn post_read(&self, _req: RdmaReadReq) -> CompletionFuture {
                unimplemented!()
            }
            fn post_recv_imm(&self, _count: usize) -> RdmaResult<()> {
                Ok(())
            }
            fn poll_recv_imm_waiter(
                &self,
                _waiter_id: &mut Option<u64>,
                _cx: &mut Context<'_>,
            ) -> Poll<RdmaResult<crate::types::ImmEvent>> {
                Poll::Pending
            }
            fn cancel_recv_imm_waiter(&self, _waiter_id: u64) {}
            fn trigger_drain_and_close(&self) {
                panic!("simulated trigger_drain_and_close panic");
            }
            fn poll_drained_waiter(
                &self,
                _waiter_id: &mut Option<u64>,
                cx: &mut Context<'_>,
            ) -> Poll<()> {
                if self.drained.load(Ordering::Acquire) {
                    Poll::Ready(())
                } else {
                    *self.waker.lock() = Some(cx.waker().clone());
                    Poll::Pending
                }
            }
            fn cancel_drained_waiter(&self, _waiter_id: u64) {}
            fn drain_trigger(&self) -> Arc<dyn DrainTrigger> {
                Arc::new(NoopDrainTrigger)
            }
        }

        // 1. Panicking trigger during drop_checkout still keeps backing alive until endpoint drains.
        let backend = RailOverrideBackend::new(u64::MAX);
        let mut cfg = MrPoolConfig::new(2 * 1024 * 1024, 2 * 1024 * 1024);
        cfg.hugepage = false;
        let pool = MrPool::new(&backend, cfg).unwrap();
        let panic_ep = Arc::new(PanicTriggerEndpoint {
            drained: AtomicBool::new(false),
            waker: Mutex::new(None),
        });
        let lease = pool
            .try_acquire()
            .unwrap()
            .expose_for_remote_write(Arc::clone(&panic_ep) as Arc<dyn RdmaEndpoint>, 4096, 1, 1)
            .unwrap();
        drop(pool);
        // `MrRemoteLease::drop` calls `panic_ep.trigger_drain_and_close()`, unwinding right while
        // `SlotCheckout` ALSO drops: backing MR MUST still stay registered until `complete_drain`!
        let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| drop(lease)));
        assert_eq!(backend.active_mrs.load(Ordering::Acquire), 1);

        panic_ep.drained.store(true, Ordering::Release);
        if let Some(w) = panic_ep.waker.lock().take() {
            w.wake();
        }
        let deadline = std::time::Instant::now() + Duration::from_secs(2);
        while backend.active_mrs.load(Ordering::Acquire) != 0 {
            assert!(std::time::Instant::now() < deadline);
            std::thread::sleep(Duration::from_millis(5));
        }

        // 2. A panicking waker on pool1 must NOT prevent sibling pool2 in the same batch from completing.
        let mut cfg2 = MrPoolConfig::new(2 * 1024 * 1024, 2 * 1024 * 1024);
        cfg2.hugepage = false;
        let pool1 = MrPool::new(&backend, cfg2.clone()).unwrap();
        let pool2 = MrPool::new(&backend, cfg2).unwrap();
        let ep1 = ManualDrainEndpoint::new();
        let ep2 = ManualDrainEndpoint::new();
        let r1 = pool1
            .try_acquire()
            .unwrap()
            .expose_for_remote_write(Arc::clone(&ep1) as Arc<dyn RdmaEndpoint>, 4096, 1, 1)
            .unwrap();
        let r2 = pool2
            .try_acquire()
            .unwrap()
            .expose_for_remote_write(Arc::clone(&ep2) as Arc<dyn RdmaEndpoint>, 4096, 2, 1)
            .unwrap();
        drop(r1);
        drop(r2);

        unsafe fn noop_clone(ptr: *const ()) -> RawWaker {
            RawWaker::new(ptr, &PANIC_VT)
        }
        unsafe fn panic_wake(_ptr: *const ()) {
            panic!("simulated waiter waker panic");
        }
        unsafe fn noop_drop(_ptr: *const ()) {}
        static PANIC_VT: RawWakerVTable =
            RawWakerVTable::new(noop_clone, panic_wake, panic_wake, noop_drop);
        let panic_waker = unsafe { Waker::from_raw(RawWaker::new(ptr::null(), &PANIC_VT)) };
        let mut cx = Context::from_waker(&panic_waker);
        let mut fut1 = Box::pin(pool1.acquire());
        assert!(matches!(
            Pin::as_mut(&mut fut1).poll(&mut cx),
            Poll::Pending
        ));

        ep1.complete_drain();
        ep2.complete_drain();
        let deadline = std::time::Instant::now() + Duration::from_secs(2);
        while pool1.stats().free_slots != 1
            || pool1.stats().quarantined_slots != 0
            || pool2.stats().free_slots != 1
            || pool2.stats().quarantined_slots != 0
        {
            assert!(
                std::time::Instant::now() < deadline,
                "sibling pools did not finish reclaiming after panicking waker"
            );
            std::thread::sleep(Duration::from_millis(5));
        }
    }

    #[test]
    fn stale_remote_op_does_not_retain_destroyed_pool_slabs() {
        let backend = RailOverrideBackend::new(u64::MAX);
        let mut cfg = MrPoolConfig::new(2 * 1024 * 1024, 2 * 1024 * 1024);
        cfg.hugepage = false;
        let pool = MrPool::new(&backend, cfg).unwrap();
        let ep = ManualDrainEndpoint::new();

        let (bytes, handle) = pool
            .try_acquire()
            .unwrap()
            .into_bytes_with_handle(4096)
            .unwrap();
        let stale_op = handle
            .begin_remote(Arc::clone(&ep) as Arc<dyn RdmaEndpoint>)
            .unwrap();
        drop(handle);
        drop(pool);
        assert_eq!(backend.active_mrs.load(Ordering::Acquire), 1);

        drop(bytes);
        ep.complete_drain();
        let deadline = std::time::Instant::now() + Duration::from_secs(2);
        while backend.active_mrs.load(Ordering::Acquire) != 0 {
            assert!(
                std::time::Instant::now() < deadline,
                "stale MrRemoteOp pinned pool backing MRs after drain finished"
            );
            std::thread::sleep(Duration::from_millis(5));
        }
        drop(stale_op);
    }

    #[test]
    fn reentrant_reclaim_inside_drain_poll_and_manual_retry_handoff_work_cleanly() {
        struct ReentrantPollEndpoint {
            pool: Mutex<Option<MrPool>>,
            reentered: AtomicBool,
            drained: AtomicBool,
            waker: Mutex<Option<Waker>>,
        }
        impl DrainTrigger for ReentrantPollEndpoint {
            fn trigger_drain_and_close(&self) {}
        }
        unsafe impl RdmaEndpoint for ReentrantPollEndpoint {
            fn id(&self) -> u64 {
                202
            }
            fn endpoint_idx(&self) -> u32 {
                0
            }
            fn rail_index(&self) -> u32 {
                0
            }
            fn generation_tag(&self) -> u16 {
                1
            }
            fn is_alive(&self) -> bool {
                false
            }
            fn local_handshake(&self) -> &[u8] {
                &[]
            }
            unsafe fn post_write(&self, _req: RdmaWriteReq) -> CompletionFuture {
                unimplemented!()
            }
            unsafe fn post_read(&self, _req: RdmaReadReq) -> CompletionFuture {
                unimplemented!()
            }
            fn post_recv_imm(&self, _count: usize) -> RdmaResult<()> {
                Ok(())
            }
            fn poll_recv_imm_waiter(
                &self,
                _waiter_id: &mut Option<u64>,
                _cx: &mut Context<'_>,
            ) -> Poll<RdmaResult<crate::types::ImmEvent>> {
                Poll::Pending
            }
            fn cancel_recv_imm_waiter(&self, _waiter_id: u64) {}
            fn trigger_drain_and_close(&self) {}
            fn poll_drained_waiter(
                &self,
                _waiter_id: &mut Option<u64>,
                cx: &mut Context<'_>,
            ) -> Poll<()> {
                if !self.reentered.swap(true, Ordering::AcqRel) {
                    if let Some(pool) = self.pool.lock().clone() {
                        // Must NOT self-deadlock on `poll_lock` when re-entered from `poll_drained_waiter`.
                        pool.reclaim_quarantined();
                    }
                }
                if self.drained.load(Ordering::Acquire) {
                    Poll::Ready(())
                } else {
                    *self.waker.lock() = Some(cx.waker().clone());
                    Poll::Pending
                }
            }
            fn cancel_drained_waiter(&self, _waiter_id: u64) {}
            fn drain_trigger(&self) -> Arc<dyn DrainTrigger> {
                Arc::new(NoopDrainTrigger)
            }
        }

        let backend = test_backend();
        let mut cfg = MrPoolConfig::new(2 * 1024 * 1024, 2 * 1024 * 1024);
        cfg.hugepage = false;
        let pool = MrPool::new(&backend, cfg).unwrap();
        let ep = Arc::new(ReentrantPollEndpoint {
            pool: Mutex::new(Some(pool.clone())),
            reentered: AtomicBool::new(false),
            drained: AtomicBool::new(false),
            waker: Mutex::new(None),
        });
        let lease = pool
            .try_acquire()
            .unwrap()
            .expose_for_remote_write(Arc::clone(&ep) as Arc<dyn RdmaEndpoint>, 4096, 1, 1)
            .unwrap();
        drop(lease);
        assert!(ep.reentered.load(Ordering::Acquire));

        ep.drained.store(true, Ordering::Release);
        if let Some(w) = ep.waker.lock().take() {
            w.wake();
        }
        pool.reclaim_quarantined();
        let deadline = std::time::Instant::now() + Duration::from_secs(2);
        while pool.stats().free_slots != 1 {
            assert!(std::time::Instant::now() < deadline);
            std::thread::sleep(Duration::from_millis(5));
        }
    }

    #[test]
    fn concurrent_stats_snapshots_preserve_exact_slot_sum() {
        let backend = test_backend();
        let mut cfg = MrPoolConfig::new(2 * 1024 * 1024, 2 * 1024 * 1024);
        cfg.hugepage = false;
        let pool = MrPool::new(&backend, cfg).unwrap();

        let stop = Arc::new(AtomicBool::new(false));
        let pool_w = pool.clone();
        let stop_w = Arc::clone(&stop);
        let worker = std::thread::spawn(move || {
            for _ in 0..5000 {
                if let Some(lease) = pool_w.try_acquire() {
                    drop(lease);
                }
            }
            stop_w.store(true, Ordering::Release);
        });

        while !stop.load(Ordering::Acquire) {
            let s = pool.stats();
            assert_eq!(s.free_slots + s.armed_slots + s.quarantined_slots, 1);
        }
        worker.join().unwrap();
        let final_s = pool.stats();
        assert_eq!(
            final_s.free_slots + final_s.armed_slots + final_s.quarantined_slots,
            1
        );
    }
}
