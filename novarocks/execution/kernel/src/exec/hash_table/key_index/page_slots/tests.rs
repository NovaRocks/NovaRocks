// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied. See the License for the
// specific language governing permissions and limitations
// under the License.

use super::super::route::tests::Fixture;
use super::*;

#[test]
fn results_keep_claim_order_and_each_slot_is_filled_once() {
    let fixture = Fixture::new();
    let work = fixture.work();
    let mut slots = PageSlots::new(work.owner);
    assert_eq!(slots.claim(2, &work, Default::default()).unwrap(), 0);
    assert_eq!(slots.claim(1, &work, Default::default()).unwrap(), 2);
    slots.install(2, vec![30]).unwrap();
    assert!(slots.get(0).is_err());
    slots.install(0, vec![10, 20]).unwrap();
    let read: Vec<_> = (0..slots.len()).map(|n| *slots.get(n).unwrap()).collect();
    assert_eq!(read, [10, 20, 30]);
    assert!(slots.install(1, vec![21]).is_err());
    assert!(slots.install(2, vec![31, 40]).is_err());
    assert_eq!(*slots.get(1).unwrap(), 20);
}

#[test]
fn a_refused_growth_keeps_the_open_slots_and_their_backing() {
    use crate::runtime::query_memory::test_task_memory_context;
    use novarocks_failure_types::{FailureClass, FailureProjection};
    use novarocks_memory::attribution::AttributingAllocator;
    use std::alloc::{GlobalAlloc, Layout, System};

    let fixture = Fixture::new();
    let work = fixture.work();
    let mut slots = PageSlots::new(work.owner);
    slots.claim(1, &work, Default::default()).unwrap();
    while slots.len() < slots.slots.capacity() {
        slots.claim(1, &work, Default::default()).unwrap();
    }
    let count = slots.len();
    slots.install(0, (0..count).collect()).unwrap();
    let (pointer, capacity) = (slots.slots.as_ptr(), slots.slots.capacity());

    let scope = test_task_memory_context(512);
    let allocator = AttributingAllocator::new(System);
    let layout = Layout::from_size_align(1024, 8).unwrap();
    // The sibling is live when the new slots reach publication.
    let live = scope.run(|| unsafe { allocator.alloc(layout) }).unwrap();
    assert!(!live.is_null());
    let cause = slots
        .claim(1, &work, PublicationMemory::for_task(&scope))
        .unwrap_err();
    // SAFETY: the test still owns this exact pointer and layout.
    unsafe { allocator.dealloc(live, layout) };
    assert_eq!(cause.failure_fact().class(), FailureClass::Resource);
    assert_eq!(scope.query().accounted_bytes(), 0);
    assert_eq!(slots.slots.as_ptr(), pointer);
    assert_eq!((slots.len(), slots.slots.capacity()), (count, capacity));
    assert!((0..count).all(|n| *slots.get(n).unwrap() == n));
}
