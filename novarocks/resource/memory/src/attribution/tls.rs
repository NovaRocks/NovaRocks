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
use crate::lane::{RecordRef, SlotCore, global_store};
use std::cell::Cell;
use std::sync::atomic::{AtomicUsize, Ordering};
static NEXT_SHARD: AtomicUsize = AtomicUsize::new(0);
const UNASSIGNED_SHARD: u8 = u8::MAX;
/// Installed only inside with_growth. The stack guard borrows the open
/// context and restores the previous operation even when allocation unwinds.
#[derive(Clone, Copy)]
struct ActiveGrowth {
    query: *const crate::QueryContext,
    remaining: u64,
    consumed: u64,
}

impl ActiveGrowth {
    fn settle(&mut self) {
        if self.consumed != 0 {
            // SAFETY: the binding cannot escape the synchronous context borrow.
            unsafe { &*self.query }.consume_growth(std::mem::take(&mut self.consumed));
        }
    }

    fn charge(&mut self, bytes: i64) -> i64 {
        if bytes <= 0 {
            return bytes;
        }
        let covered = self.remaining.min(bytes as u64);
        self.remaining -= covered;
        self.consumed += covered;
        if self.consumed >= crate::lane::SLOT_QUANTUM_BYTES || self.remaining == 0 {
            self.settle();
        }
        bytes - covered as i64
    }
}

fn swap_growth(next: Option<ActiveGrowth>) -> Option<ActiveGrowth> {
    STATE.with(|cell| {
        let mut state = cell.get();
        let mut old = std::mem::replace(&mut state.growth, next);
        if let Some(active) = &mut old {
            active.settle();
        }
        cell.set(state);
        old
    })
}

pub(crate) fn with_growth<T>(
    context: &crate::MemoryTrackingContext,
    remaining: &mut u64,
    run: impl FnOnce() -> T,
) -> T {
    struct Restore<'a> {
        previous: Option<ActiveGrowth>,
        remaining: &'a mut u64,
    }
    impl Drop for Restore<'_> {
        fn drop(&mut self) {
            *self.remaining = swap_growth(self.previous).unwrap().remaining;
        }
    }
    let previous = swap_growth(Some(ActiveGrowth {
        query: std::ptr::from_ref(context.query()),
        remaining: std::mem::take(remaining),
        consumed: 0,
    }));
    let _restore = Restore {
        previous,
        remaining,
    };
    run()
}

pub(crate) fn record_growth(task: RecordRef, delta: i64) {
    STATE.with(|cell| {
        let mut state = cell.get();
        if state.task == task {
            state.memory_growth += i128::from(delta);
            cell.set(state);
        }
    });
}

#[derive(Clone, Copy)]
struct ThreadState {
    ambient: RecordRef,
    explicit: RecordRef,
    memory: RecordRef,
    task: RecordRef,
    query: *const (),
    growth: Option<ActiveGrowth>,
    memory_growth: i128,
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
            task: RecordRef::NONE,
            query: std::ptr::null(),
            growth: None,
            memory_growth: 0,
            slot: SlotCore::new(),
            shard: UNASSIGNED_SHARD,
            role: 0,
        }
    }
    fn buffered(self, reference: RecordRef) -> bool {
        if self.memory.is_record() {
            self.memory == reference && self.explicit.is_none()
        } else {
            (self.ambient.is_record() || self.explicit.is_record())
                && !global_store()
                    .resolve(reference)
                    .is_some_and(|record| record.has_live_route())
        }
    }
}
const _: () = assert!(!std::mem::needs_drop::<ThreadState>());
thread_local! { static STATE: Cell<ThreadState> = const { Cell::new(ThreadState::new()) }; }
// Only bindings and step boundaries need this cursor. Keep it out of the
// ThreadState copied by allocation hooks.
thread_local! { static STEP_START: Cell<i128> = const { Cell::new(0) }; }
thread_local! {
    static RESIZE_SMALL_DELTA: Cell<(RecordRef, i64)> = const { Cell::new((RecordRef::NONE, 0)) };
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
/// Reports the exact origin retained in the tagged allocation footer.
pub(crate) unsafe fn add_tagged(source: RecordRef, bytes: i64, count: i64) {
    let small_delta = RESIZE_SMALL_DELTA
        .try_with(|cell| {
            let (origin, delta) = cell.get();
            if source == origin { delta } else { 0 }
        })
        .unwrap_or(0);
    let charge = bytes + small_delta;
    unsafe {
        add_inner(source, bytes, 0, count, charge, false);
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
    unsafe { add_inner(reference, tagged, small, count, tagged + small, false) };
}
pub(crate) unsafe fn add_transfer(reference: RecordRef, tagged: i64, small: i64, count: i64) {
    unsafe { add_inner(reference, tagged, small, count, 0, true) };
}
unsafe fn add_inner(
    reference: RecordRef,
    tagged: i64,
    small: i64,
    count: i64,
    charge: i64,
    transfer: bool,
) {
    access();
    if STATE
        .try_with(|cell| {
            let mut state = cell.get();
            let mut net = charge;
            if state.memory == reference
                && let Some(growth) = &mut state.growth
            {
                net = growth.charge(charge);
            }
            if net != 0
                && state.task.is_record()
                && (state.memory == reference
                    || global_store()
                        .resolve(reference)
                        .and_then(|record| unsafe { record.task_root() })
                        == Some(state.task))
            {
                state.memory_growth += i128::from(net);
            }
            let buffered = state.buffered(reference);
            // SAFETY: the caller protects the source through this event.
            unsafe {
                state.slot.add_inner(
                    global_store(),
                    reference,
                    tagged,
                    small,
                    count,
                    buffered,
                    net,
                    transfer,
                );
            }
            cell.set(state);
        })
        .is_err()
    {
        unsafe {
            SlotCore::direct_inner(
                global_store(),
                reference,
                tagged,
                small,
                count,
                charge,
                transfer,
            )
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
    task: RecordRef,
    query: *const (),
    growth: Option<ActiveGrowth>,
    memory_growth: i128,
    step_start: Option<i128>,
}

pub(crate) fn install_memory(
    reference: RecordRef,
    task: RecordRef,
    query: *const (),
    start_step: bool,
) -> Option<RestoreMemory> {
    access();
    STATE
        .try_with(|cell| {
            let mut state = cell.get();
            if state.memory != reference
                && let Some(growth) = &mut state.growth
            {
                growth.settle();
            }
            let switch_task = state.task != task;
            let previous = RestoreMemory {
                task: state.task,
                query: state.query,
                growth: state.growth,
                ambient: state.ambient,
                memory: state.memory,
                memory_growth: state.memory_growth,
                step_start: (switch_task || start_step)
                    .then(|| STEP_START.replace(if switch_task { 0 } else { state.memory_growth })),
            };
            if state.memory != reference {
                // The saved slot owns its pin, and both context owners are alive.
                unsafe { state.slot.flush(global_store()) };
                state.growth = None;
            }
            if switch_task {
                state.task = task;
                state.memory_growth = 0;
            }
            state.ambient = reference;
            state.memory = reference;
            state.query = query;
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
            state.growth = previous.growth;
        }
        if state.task != previous.task {
            state.task = previous.task;
            state.memory_growth = previous.memory_growth;
        }
        if let Some(start) = previous.step_start {
            STEP_START.set(start);
        }
        state.ambient = previous.ambient;
        state.memory = previous.memory;
        state.query = previous.query;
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
    let _restore =
        install_memory(RecordRef::NONE, RecordRef::NONE, std::ptr::null(), false).map(Restore);
    run()
}

fn task_progress(task: RecordRef) -> Option<i128> {
    let state = STATE.try_with(Cell::get).ok()?;
    (state.task == task).then_some(state.memory_growth)
}

pub(crate) fn peek_step_growth(task: RecordRef) -> i128 {
    task_progress(task).map_or(0, |current| current - STEP_START.get())
}

pub(crate) fn take_step_growth(task: RecordRef) -> i128 {
    task_progress(task).map_or(0, |current| current - STEP_START.replace(current))
}

pub(crate) fn task_delta(task: RecordRef) -> i64 {
    pending_delta(|state| state.task == task)
}

/// The active memory binding retains this Query generation. Only its slot
/// may contain live query bytes, since foreign sources publish directly.
pub(crate) fn memory_delta(query: &crate::QueryContext) -> i64 {
    pending_delta(|state| state.query == query.identity())
}

fn pending_delta(matches: impl FnOnce(&ThreadState) -> bool) -> i64 {
    STATE
        .try_with(|cell| {
            let state = cell.get();
            if matches(&state) && state.slot.bound() == state.memory {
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
    //! Observe the private, process-wide shard sequence without other lane users.
    use super::*;
    #[test]
    fn sequential_threads_receive_distinct_stable_shards() {
        crate::isolated::run(
            module_path!(),
            "sequential_threads_receive_distinct_stable_shards",
            check_thread_shards,
        );
    }

    fn check_thread_shards() {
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
