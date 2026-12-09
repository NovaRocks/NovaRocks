// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

//! Constant, destructor-free TLS. Hooks only copy Cells and use lane atomics.
use crate::lane::{RecordRef, SlotCore, global_store, work::WorkCommitment};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::{alloc::Layout, cell::Cell};
static NEXT_SHARD: AtomicUsize = AtomicUsize::new(0);
const UNASSIGNED_SHARD: u8 = u8::MAX;
#[derive(Clone, Copy)]
struct ThreadState {
    ambient: RecordRef,
    explicit: RecordRef,
    memory: RecordRef,
    work: WorkBinding,
    slot: SlotCore,
    shard: u8,
    role: u8,
}
impl ThreadState {
    const fn new() -> Self {
        Self {
            ambient: RecordRef::NONE,
            explicit: RecordRef::NONE,
            memory: RecordRef::NONE,
            work: WorkBinding::EMPTY,
            slot: SlotCore::new(),
            shard: UNASSIGNED_SHARD,
            role: 0,
        }
    }
    fn buffered(self, reference: RecordRef) -> bool {
        if self.memory.is_record() {
            self.memory == reference && self.explicit.is_none()
        } else {
            (self.ambient.is_record() || self.explicit.is_record() || self.work.source.is_record())
                && !global_store()
                    .resolve(reference)
                    .is_some_and(|record| record.has_live_route())
        }
    }
}
const _: () = assert!(!std::mem::needs_drop::<ThreadState>());
thread_local! { static STATE: Cell<ThreadState> = const { Cell::new(ThreadState::new()) }; }
thread_local! {
    static RESIZE_SMALL_DELTA: Cell<(RecordRef, i64)> = const { Cell::new((RecordRef::NONE, 0)) };
    static PREPAID_ALLOCATION: Cell<Option<PrepaidAllocation>> = const { Cell::new(None) };
    static SETTLEMENT_PAGES: Cell<u64> = const { Cell::new(0) };
}

#[derive(Clone, Copy)]
struct PrepaidAllocation {
    source: RecordRef,
    layout: Layout,
    redeemed: bool,
}

struct ReturnUnusedPrepayment<'a> {
    work: &'a WorkCommitment,
    bytes: u64,
}

impl Drop for ReturnUnusedPrepayment<'_> {
    fn drop(&mut self) {
        let prepaid = PREPAID_ALLOCATION.with(|slot| slot.take());
        if !prepaid.is_some_and(|allocation| allocation.redeemed) {
            self.work.refund(self.bytes);
        }
    }
}

/// Pays a single exact tagged allocation under the original ordinary source.
/// The hook redeems only a successful allocation of that layout and source.
pub(crate) fn run_prepaid_allocation(
    source: RecordRef,
    work: &WorkCommitment,
    layout: Layout,
    bytes: u64,
    charge: impl FnOnce() -> Result<(), crate::CapacityError>,
    allocate: impl FnOnce() -> bool,
) -> Result<(), crate::WorkPublicationError> {
    let matching = STATE
        .try_with(|cell| {
            let state = cell.get();
            state.work.source == source && !state.work.cleanup && state.explicit.is_none()
        })
        .map_err(|_| crate::WorkPublicationError::BindingUnavailable)?;
    if !matching || PREPAID_ALLOCATION.with(|slot| slot.get().is_some()) {
        return Err(crate::CapacityError::Invalid {
            detail: "exact allocation requires its active ordinary Work binding",
        }
        .into());
    }
    charge()?;
    PREPAID_ALLOCATION.with(|slot| {
        slot.set(Some(PrepaidAllocation {
            source,
            layout,
            redeemed: false,
        }));
    });
    let _refund = ReturnUnusedPrepayment { work, bytes };
    if allocate()
        && !PREPAID_ALLOCATION.with(|slot| slot.get().is_some_and(|payment| payment.redeemed))
    {
        return Err(crate::CapacityError::Invalid {
            detail: "successful allocation did not redeem its exact Work backing",
        }
        .into());
    }
    Ok(())
}

/// A later free uses the original ordinary source carried in the footer.
pub(crate) fn redeem_prepaid_allocation(
    footer: RecordRef,
    layout: Layout,
    allocated_bytes: usize,
) -> bool {
    let (source, ordinary) = footer.split_footer();
    ordinary
        && PREPAID_ALLOCATION
            .try_with(|slot| {
                if let Some(mut prepaid) = slot.get()
                    && prepaid.source == source
                    && prepaid.layout == layout
                    && !prepaid.redeemed
                {
                    prepaid.redeemed = true;
                    slot.set(Some(prepaid));
                    let _ = STATE.try_with(|cell| {
                        let mut state = cell.get();
                        if state.work.source == source {
                            state.work.net_bytes += allocated_bytes as i128;
                            cell.set(state);
                        }
                    });
                    true
                } else {
                    false
                }
            })
            .unwrap_or(false)
}
#[cfg(test)]
thread_local! { static ACCESSES: Cell<u64> = const { Cell::new(0) }; }
#[inline]
fn access() {
    #[cfg(test)]
    ACCESSES.with(|n| n.set(n.get() + 1));
}
#[inline]
pub(crate) fn effective_owner() -> RecordRef {
    access();
    STATE
        .try_with(|cell| {
            let state = cell.get();
            let owner = if !state.explicit.is_none() {
                state.explicit
            } else if state.memory.is_record() {
                state.memory
            } else if state.work.source.is_record() {
                state.work.source.work_footer()
            } else {
                state.ambient
            };
            if owner.is_record() {
                owner
            } else {
                global_store()
                    .unattributed_ref(usize::from(state.role), crate::lane::faults::stack_shard())
            }
        })
        .unwrap_or_else(|_| global_store().unattributed_ref(0, crate::lane::faults::stack_shard()))
}
#[derive(Clone, Copy)]
struct WorkBinding {
    source: RecordRef,
    commitment: *const WorkCommitment,
    cleanup: bool,
    net_bytes: i128,
}

impl WorkBinding {
    const EMPTY: Self = Self {
        source: RecordRef::NONE,
        commitment: std::ptr::null(),
        cleanup: false,
        net_bytes: 0,
    };
}

struct RestoreWork(WorkBinding);

impl Drop for RestoreWork {
    fn drop(&mut self) {
        let _ = replace_work(self.0, true);
    }
}

fn replace_work(
    mut next: WorkBinding,
    restoring: bool,
) -> Result<WorkBinding, crate::WorkPublicationError> {
    STATE
        .try_with(|cell| {
            let mut state = cell.get();
            // SAFETY: the outgoing observation slot owns its unique pin.
            unsafe { state.slot.flush(global_store()) };
            if restoring && state.work.source == next.source {
                next.net_bytes += state.work.net_bytes;
            }
            let previous = std::mem::replace(&mut state.work, next);
            cell.set(state);
            previous
        })
        .map_err(|_| crate::WorkPublicationError::BindingUnavailable)
}

pub(crate) fn with_work<T>(
    source: RecordRef,
    commitment: &WorkCommitment,
    cleanup: bool,
    run: impl FnOnce() -> T,
) -> Result<T, crate::WorkPublicationError> {
    with_work_growth(source, commitment, cleanup, run).map(|(result, _)| result)
}

pub(crate) fn active_work_net(
    source: RecordRef,
    cleanup: bool,
) -> Result<Option<i128>, crate::WorkPublicationError> {
    STATE
        .try_with(|cell| {
            let current = cell.get().work;
            (current.source == source && current.cleanup == cleanup).then_some(current.net_bytes)
        })
        .map_err(|_| crate::WorkPublicationError::BindingUnavailable)
}

pub(crate) fn settlement_pages() -> u64 {
    SETTLEMENT_PAGES.try_with(Cell::get).unwrap_or_default()
}

pub(crate) fn record_settlement_page() {
    let _ = SETTLEMENT_PAGES.try_with(|pages| pages.set(pages.get().saturating_add(1)));
}

pub(crate) fn with_work_growth<T>(
    source: RecordRef,
    commitment: &WorkCommitment,
    cleanup: bool,
    run: impl FnOnce() -> T,
) -> Result<(T, crate::ScopeGrowth), crate::WorkPublicationError> {
    let starting_net = active_work_net(source, cleanup)?;
    let _restore = if starting_net.is_none() {
        let previous = replace_work(
            WorkBinding {
                source,
                commitment,
                cleanup,
                net_bytes: 0,
            },
            false,
        )?;
        Some(RestoreWork(previous))
    } else {
        // The outer scope retains the exact attribution.
        None
    };
    let result = run();
    let net_bytes = STATE.with(|cell| cell.get().work.net_bytes);
    Ok((
        result,
        crate::ScopeGrowth::new(net_bytes - starting_net.unwrap_or(0)),
    ))
}

pub(crate) fn without_work<T>(run: impl FnOnce() -> T) -> T {
    let _restore = replace_work(WorkBinding::EMPTY, false)
        .ok()
        .map(RestoreWork);
    run()
}

/// Updates the original Work's limit before publishing the independent signed
/// observation. The live source or backing protects the record through both.
pub(crate) unsafe fn add_tagged(footer: RecordRef, bytes: i64, count: i64) {
    let (source, ordinary) = footer.split_footer();
    if ordinary && bytes != 0 {
        let local = STATE.try_with(|cell| {
            let mut state = cell.get();
            let active = state.work;
            if active.source == source {
                // SAFETY: the caller's scope is still bound to the exact Work.
                let work = unsafe { &*active.commitment };
                if bytes < 0 {
                    work.refund(bytes.unsigned_abs());
                } else {
                    work.record_growth(bytes as u64);
                }
                state.work.net_bytes += i128::from(bytes);
                cell.set(state);
                return true;
            }
            // A cross-Work grow that already succeeded belongs to its old
            // backing. The operation's coverage error belongs to the caller.
            if bytes > 0 && count == 0 && !active.commitment.is_null() {
                unsafe { &*active.commitment }.flag_coverage();
            }
            false
        });
        if matches!(local, Ok(true)) {
            // The local slot and active scope protect the observation until
            // it publishes its signed delta.
            unsafe { add_transfer(source, bytes, 0, count) };
        } else if let Some(record) = global_store().resolve_hook(source) {
            // An unrelated scope cannot delay this Work's published
            // consumption after the original Work's last scope exits.
            // SAFETY: the live backing protects this original generation.
            unsafe { record.adjust_ordinary_direct(bytes, count) };
        }
    } else {
        if !ordinary
            && bytes != 0
            && let Some(record) = global_store().resolve_hook(source)
            && let Some(funding) = unsafe { record.funded_origin() }
        {
            let small_delta = RESIZE_SMALL_DELTA
                .try_with(|cell| {
                    let (origin, small_delta) = cell.get();
                    if source == origin { small_delta } else { 0 }
                })
                .unwrap_or(0);
            funding.change_live(bytes + small_delta);
        }
        unsafe { add(source, bytes, 0, count) };
    }
}

/// Apply the small side of an explicit resize together with its sole tagged
/// allocation or release. Neither the borrowing thread nor the observation
/// slot owns a second debit.
pub(crate) fn with_resize_small_delta<T>(
    origin: RecordRef,
    delta: i64,
    resize: impl FnOnce() -> T,
) -> T {
    struct Restore((RecordRef, i64));
    impl Drop for Restore {
        fn drop(&mut self) {
            let _ = RESIZE_SMALL_DELTA.try_with(|cell| cell.set(self.0));
        }
    }
    let _restore = RESIZE_SMALL_DELTA
        .try_with(|cell| Restore(cell.replace((origin, delta))))
        .ok();
    resize()
}

/// The caller holds the original record through publication of this event.
pub(crate) unsafe fn adjust_funded_bytes(source: RecordRef, change: i64) {
    if let Some(record) = global_store().resolve_hook(source)
        && let Some(funding) = unsafe { record.funded_origin() }
    {
        funding.change_live(change);
    }
}

/// Stable execution-thread shard. It grants no owner or allocation access.
pub(crate) fn current_shard() -> usize {
    STATE
        .try_with(|cell| {
            let mut state = cell.get();
            if state.shard == UNASSIGNED_SHARD {
                state.shard =
                    (NEXT_SHARD.fetch_add(1, Ordering::Relaxed) % crate::lane::LANE_SHARDS) as u8;
                cell.set(state);
            }
            usize::from(state.shard)
        })
        .unwrap_or_else(|_| crate::lane::faults::stack_shard() % crate::lane::LANE_SHARDS)
}
pub(crate) fn set_thread_role(role: u8) -> bool {
    STATE
        .try_with(|cell| {
            let mut state = cell.get();
            state.role = role;
            cell.set(state);
        })
        .is_ok()
}
/// Caller holds a live owner, genuine allocation, or the slot pin; identity alone
/// is insufficient. The production global store is the only supported store.
pub(crate) unsafe fn add(reference: RecordRef, tagged: i64, small: i64, count: i64) {
    unsafe { add_inner(reference, tagged, small, count, false) };
}
pub(crate) unsafe fn add_transfer(reference: RecordRef, tagged: i64, small: i64, count: i64) {
    unsafe { add_inner(reference, tagged, small, count, true) };
}
unsafe fn add_inner(reference: RecordRef, tagged: i64, small: i64, count: i64, transfer: bool) {
    access();
    if STATE
        .try_with(|cell| {
            let mut state = cell.get();
            let buffered = state.buffered(reference);
            // SAFETY: caller's lifetime capability protects the new reference; the
            // copied slot is used exactly once and immediately replaced in the Cell.
            unsafe {
                if transfer {
                    state.slot.add_transfer(
                        global_store(),
                        reference,
                        tagged,
                        small,
                        count,
                        buffered,
                    );
                } else {
                    state
                        .slot
                        .add(global_store(), reference, tagged, small, count, buffered);
                }
            };
            cell.set(state);
        })
        .is_err()
    {
        // SAFETY: same caller lifetime capability, no TLS slot involved.
        unsafe {
            if transfer {
                SlotCore::direct_transfer(global_store(), reference, tagged, small, count);
            } else {
                SlotCore::direct(global_store(), reference, tagged, small, count);
            }
        };
    }
}
pub(crate) fn flush() {
    access();
    let _ = STATE.try_with(|cell| {
        let mut state = cell.get();
        // SAFETY: this thread's sole slot copy owns its pin and static storage.
        unsafe { state.slot.flush(global_store()) };
        cell.set(state);
    });
}
pub(crate) fn replace(reference: RecordRef, explicit: bool, restoring: bool) -> RecordRef {
    try_replace(reference, explicit, restoring).unwrap_or(RecordRef::NONE)
}
pub(crate) fn try_replace(
    reference: RecordRef,
    explicit: bool,
    restoring: bool,
) -> Option<RecordRef> {
    access();
    STATE
        .try_with(|cell| {
            let mut state = cell.get();
            let old = if explicit {
                state.explicit
            } else {
                state.ambient
            };
            if explicit {
                state.explicit = reference;
            } else {
                state.ambient = reference;
            }
            let flush_binding =
                !state.memory.is_record() && restoring && (!explicit || !state.ambient.is_record());
            if flush_binding {
                // SAFETY: sole slot pin; flush completes before a binding owner drops.
                unsafe { state.slot.flush(global_store()) };
            }
            cell.set(state);
            old
        })
        .ok()
}
pub(crate) struct RestoreMemory {
    ambient: RecordRef,
    memory: RecordRef,
}

pub(crate) fn install_memory(reference: RecordRef) -> Option<RestoreMemory> {
    access();
    STATE
        .try_with(|cell| {
            let mut state = cell.get();
            let previous = RestoreMemory {
                ambient: state.ambient,
                memory: state.memory,
            };
            if state.memory != reference {
                // The saved slot owns its pin, and both scope owners are alive.
                unsafe { state.slot.flush(global_store()) };
            }
            state.ambient = reference;
            state.memory = reference;
            cell.set(state);
            previous
        })
        .ok()
}

pub(crate) fn restore_memory(previous: &RestoreMemory) {
    access();
    let _ = STATE.try_with(|cell| {
        let mut state = cell.get();
        if state.memory != previous.memory {
            unsafe { state.slot.flush(global_store()) };
        }
        state.ambient = previous.ambient;
        state.memory = previous.memory;
        cell.set(state);
    });
}

pub(crate) fn without_memory<T>(run: impl FnOnce() -> T) -> T {
    struct Restore(RestoreMemory);
    impl Drop for Restore {
        fn drop(&mut self) {
            restore_memory(&self.0);
        }
    }
    let _restore = install_memory(RecordRef::NONE).map(Restore);
    run()
}

pub(crate) fn memory_delta(reference: RecordRef) -> i64 {
    STATE
        .try_with(|cell| {
            let state = cell.get();
            if state.memory == reference
                && state.buffered(reference)
                && state.slot.bound() == reference
            {
                state.slot.signed_bytes()
            } else {
                0
            }
        })
        .unwrap_or(0)
}

pub(crate) fn pending_bytes() -> u64 {
    STATE
        .try_with(|cell| cell.get().slot.pending_bytes())
        .unwrap_or(0)
}
#[cfg(test)]
mod tests {
    use super::*;
    use crate::attribution::AttributingAllocator;
    use std::alloc::{GlobalAlloc, Layout, System};
    #[test]
    fn small_alloc_release_and_resize_never_read_tls() {
        let a = AttributingAllocator::new(System);
        let before = ACCESSES.with(Cell::get);
        let old = Layout::from_size_align(64, 8).unwrap();
        // SAFETY: exact live allocation and matching layouts throughout.
        unsafe {
            let p = a.alloc(old);
            assert!(!p.is_null());
            let p = a.realloc(p, old, 128);
            assert!(!p.is_null());
            a.dealloc(p, Layout::from_size_align(128, 8).unwrap());
            let p = a.alloc_zeroed(old);
            assert!(!p.is_null());
            a.dealloc(p, old);
        }
        assert_eq!(ACCESSES.with(Cell::get), before);
    }
}

#[cfg(test)]
mod shard_tests {
    use super::*;
    #[test]
    fn sequential_threads_receive_distinct_stable_shards() {
        let mut shards = Vec::new();
        for _ in 0..crate::lane::LANE_SHARDS {
            shards.push(
                std::thread::spawn(|| {
                    let first = current_shard();
                    assert_eq!(first, current_shard());
                    first
                })
                .join()
                .unwrap(),
            );
        }
        shards.sort_unstable();
        assert_eq!(shards, (0..crate::lane::LANE_SHARDS).collect::<Vec<_>>());
    }
}
