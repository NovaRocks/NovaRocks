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

//! The real Work publisher observes std cursor storage only when its
//! allocating process installs the real attribution hook. The allocator in
//! this isolated test executable is not shared with the Execution unit tests.

#![cfg(novarocks_dev_controls)]

use novarocks_execution::runtime::task::{
    LocalTaskLaunchStage, sink::prepare_retained_multicast_for_test,
};
use novarocks_failure_contract::{
    FailureClass, FailureEvidence, FailureProjection, ResourceDimension, ResourceScope,
};
use novarocks_memory::attribution::{
    ATTRIBUTION_THRESHOLD_BYTES, ATTRIBUTION_TOKEN_BYTES, AttributingAllocator,
};
use novarocks_memory::{Account, AuthorityConfig, CapacityError, ExternalRef, MemoryAuthority};
use std::{
    alloc::{GlobalAlloc, Layout, System},
    cell::Cell,
    num::{NonZeroU64, NonZeroUsize},
};

const LANES: NonZeroUsize = NonZeroUsize::new(2).unwrap();
const READERS: usize = 64;
// One full cursor tree has two words per reader. Match the layout the
// original std Vec actually submits, independently from Work diagnostics.
const CURSOR_REQUEST: usize = 2 * READERS * size_of::<usize>();
const CURSOR_CHARGE: u64 = (CURSOR_REQUEST + ATTRIBUTION_TOKEN_BYTES) as u64;
const _: () = assert!(CURSOR_REQUEST >= ATTRIBUTION_THRESHOLD_BYTES);

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
struct CursorAllocations {
    allocated: usize,
    released: usize,
}

thread_local! {
    static PROBE: Cell<Option<CursorAllocations>> = const { Cell::new(None) };
}

struct ObservedAllocator(AttributingAllocator<System>);

fn observe(size: usize, allocated: bool) {
    if size != CURSOR_REQUEST {
        return;
    }
    let _ = PROBE.try_with(|probe| {
        if let Some(mut counters) = probe.get() {
            if allocated {
                counters.allocated = counters.allocated.saturating_add(1);
            } else {
                counters.released = counters.released.saturating_add(1);
            }
            probe.set(Some(counters));
        }
    });
}

// SAFETY: Each operation forwards the unchanged caller layout to the
// original attributing allocator. The probe touches only numeric TLS cells.
unsafe impl GlobalAlloc for ObservedAllocator {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        let pointer = unsafe { self.0.alloc(layout) };
        if !pointer.is_null() {
            observe(layout.size(), true);
        }
        pointer
    }

    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        let pointer = unsafe { self.0.alloc_zeroed(layout) };
        if !pointer.is_null() {
            observe(layout.size(), true);
        }
        pointer
    }

    unsafe fn realloc(&self, pointer: *mut u8, layout: Layout, size: usize) -> *mut u8 {
        let replacement = unsafe { self.0.realloc(pointer, layout, size) };
        if !replacement.is_null() {
            observe(layout.size(), false);
            observe(size, true);
        }
        replacement
    }

    unsafe fn dealloc(&self, pointer: *mut u8, layout: Layout) {
        unsafe { self.0.dealloc(pointer, layout) };
        observe(layout.size(), false);
    }
}

#[global_allocator]
static ALLOCATOR: ObservedAllocator = ObservedAllocator(AttributingAllocator::new(System));

fn measure_cursor_storage<T>(run: impl FnOnce() -> T) -> (T, CursorAllocations) {
    struct StopProbe;
    impl Drop for StopProbe {
        fn drop(&mut self) {
            PROBE.with(|probe| probe.set(None));
        }
    }
    PROBE.with(|probe| assert!(probe.replace(Some(CursorAllocations::default())).is_none()));
    let stop = StopProbe;
    let result = run();
    let observed = PROBE.with(|probe| probe.get().unwrap());
    drop(stop);
    (result, observed)
}

fn work(limit: u64) -> (MemoryAuthority, Account) {
    let mut config = AuthorityConfig::new(128 * 1024, 64 * 1024, 64 * 1024);
    config.max_accounts = 32;
    config.metadata_budget_bytes = 16 * 1024;
    config.max_active_owners = 4;
    let authority = MemoryAuthority::new(config).unwrap();
    let work = authority
        .create_governed_work(ExternalRef::NONE, NonZeroU64::new(limit).unwrap())
        .unwrap();
    (authority, work)
}

#[test]
fn cte_retained_startup_checks_actual_cursor_storage_before_a_factory_can_escape() {
    let actual = 2 * CURSOR_CHARGE;
    let (_authority, allowed) = work(actual * 2);
    let (published, accepted) =
        measure_cursor_storage(|| prepare_retained_multicast_for_test(LANES, READERS, &allowed));
    assert_eq!(
        accepted,
        CursorAllocations {
            allocated: LANES.get(),
            released: 0
        }
    );
    let factory = published.expect("the same cursor inventory fits the high Work");
    assert!(factory.is_sink());
    assert_eq!(allowed.work_committed_bytes(), Some(actual));
    let ((), accepted_drop) = measure_cursor_storage(|| drop(factory));
    assert_eq!(
        accepted_drop,
        CursorAllocations {
            allocated: 0,
            released: LANES.get()
        }
    );
    assert_eq!(allowed.work_committed_bytes(), Some(0));

    let limit = CURSOR_CHARGE;
    let (_authority, refused) = work(limit);
    let (unpublished, rejected) =
        measure_cursor_storage(|| prepare_retained_multicast_for_test(LANES, READERS, &refused));
    assert_eq!(
        rejected,
        CursorAllocations {
            allocated: LANES.get(),
            released: LANES.get()
        }
    );
    let failure = match unpublished {
        Err(failure) => failure,
        Ok(_) => panic!("a driver factory escaped an original Work rejection"),
    };
    assert_eq!(failure.stage(), LocalTaskLaunchStage::Materialize);
    let fact = failure.failure_fact();
    assert_eq!(fact.class(), FailureClass::Resource);
    assert_eq!(fact.evidence(), FailureEvidence::Originating);
    assert_eq!((fact.reason().domain(), fact.reason().code()), (3, 1));
    let resource = fact
        .resource()
        .expect("ordinary Work rejection retains its resource facts");
    assert_eq!(resource.dimension, ResourceDimension::Bytes);
    assert_eq!(resource.request_scope, Some(ResourceScope::Query));
    assert_eq!(resource.constraint_scope, Some(ResourceScope::Query));
    assert_eq!(resource.limit, Some(limit));
    assert_eq!(resource.committed, Some(actual));
    assert_eq!(resource.requested, None);
    assert_eq!(resource.required_growth, None);
    assert_eq!(resource.live, None);
    assert!(matches!(
        refused.work_terminal_failure(),
        Some(CapacityError::QueryLimit(receipt))
            if receipt.limit == limit && receipt.committed == actual
    ));
    assert_eq!(refused.work_committed_bytes(), Some(0));
}
