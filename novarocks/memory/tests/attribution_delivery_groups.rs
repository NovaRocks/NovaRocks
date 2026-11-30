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

#![cfg(not(loom))]
use novarocks_memory::attribution::readout::AttributionSnapshot;
use novarocks_memory::attribution::{AttributingAllocator, binding};
use novarocks_memory::lane::{
    DeliveryAccount, DeliveryError, DeliveryGroup, RecordRegion, RecordStorePin,
    ResponsibilityClass, global_store,
};
use novarocks_memory::{AuthorityConfig, ExternalRef, MemoryAuthority, PreparedPublication};
use std::alloc::{GlobalAlloc, Layout, System};
use std::num::NonZeroU64;

fn layout(bytes: usize) -> Layout {
    Layout::from_size_align(bytes, 8).unwrap()
}

#[test]
fn nested_groups_keep_independent_publication_and_explicit_priority() {
    let account = DeliveryAccount::new();
    let explicit = RecordStorePin::global()
        .acquire(1, ResponsibilityClass::Query, RecordRegion::Funding)
        .unwrap();
    let a = AttributingAllocator::new(System);
    let mut outer = DeliveryGroup::prepare(&account).unwrap();
    let mut inner = DeliveryGroup::prepare(&account).unwrap();
    let (x, y, z) = outer
        .scope(|| {
            let x = unsafe { a.alloc(layout(600)) };
            let y = inner.scope(|| unsafe { a.alloc(layout(700)) }).unwrap();
            let previous = unsafe { binding::install_explicit(explicit.reference()) };
            let z = unsafe { a.alloc(layout(900)) };
            unsafe { binding::restore_explicit(previous) };
            (x, y, z)
        })
        .unwrap();
    assert!(!x.is_null() && !y.is_null() && !z.is_null());
    let prepared = outer.seal();
    assert_eq!(prepared.live_bytes(), 608);
    assert_eq!(inner.seal().publish().unwrap(), 708);
    assert_eq!(account.committed_bytes(), 708);
    assert_eq!(prepared.publish().unwrap(), 608);
    assert_eq!(account.committed_bytes(), 1316);
    assert_eq!(
        global_store()
            .snapshot_ref(explicit.reference())
            .unwrap()
            .tagged_bytes,
        908
    );
    unsafe {
        a.dealloc(x, layout(600));
        a.dealloc(y, layout(700));
        a.dealloc(z, layout(900));
    }
    assert_eq!(account.committed_bytes(), 0);
}

#[test]
fn growth_without_original_scope_preserves_physical_facts_and_flags_publication() {
    let account = DeliveryAccount::new();
    let a = AttributingAllocator::new(System);
    let mut first = DeliveryGroup::prepare(&account).unwrap();
    let p = first.scope(|| unsafe { a.alloc(layout(600)) }).unwrap();
    assert!(!p.is_null());
    first.seal().publish().unwrap();
    let p = unsafe { a.realloc(p, layout(600), 680) };
    assert!(!p.is_null());
    assert_eq!(account.committed_bytes(), 688);
    assert_eq!(account.coverage_faults(), 1);
    assert_eq!(
        DeliveryGroup::prepare(&account).unwrap().seal().publish(),
        Err(DeliveryError::CoverageIncomplete)
    );
    unsafe { a.dealloc(p, layout(680)) };
    assert_eq!(account.committed_bytes(), 0);
}

#[test]
fn shared_service_growth_cannot_become_the_first_callers_delivery() {
    let authority = MemoryAuthority::new(AuthorityConfig::new(16 << 20, 16 << 20, 0)).unwrap();
    let service = authority.root().create_lane_shards();
    let a = AttributingAllocator::new(System);
    let mut first = DeliveryGroup::prepare(&DeliveryAccount::new()).unwrap();
    let shared = first
        .scope(|| service.run_service(|| unsafe { a.alloc(layout(512)) }))
        .unwrap();
    assert!(!shared.is_null());
    assert_eq!(first.seal().publish().unwrap(), 0);

    let second_account = DeliveryAccount::new();
    let mut second = DeliveryGroup::prepare(&second_account).unwrap();
    let (shared, payload) = second
        .scope(|| {
            let shared = service.run_service(|| unsafe { a.realloc(shared, layout(512), 1024) });
            let payload = unsafe { a.alloc(layout(640)) };
            (shared, payload)
        })
        .unwrap();
    assert!(!shared.is_null() && !payload.is_null());
    assert_eq!(second.seal().publish().unwrap(), 648);
    unsafe {
        a.dealloc(shared, layout(1024));
        assert_eq!(second_account.committed_bytes(), 648);
        a.dealloc(payload, layout(640));
    }
    assert_eq!(second_account.committed_bytes(), 0);
}

#[test]
fn two_work_accounts_pin_released_producers_across_record_segments() {
    struct Backing(*mut u8);
    // SAFETY: each value uniquely owns one live allocation until it is freed.
    unsafe impl Send for Backing {}
    impl Backing {
        fn free(self, allocator: &AttributingAllocator<System>) {
            // SAFETY: this consumes the only pointer with its original layout.
            unsafe { allocator.dealloc(self.0, layout(512)) };
        }
    }

    const STEPS_PER_WORK: usize = 300;
    let authority = MemoryAuthority::new(AuthorityConfig::new(16 << 20, 16 << 20, 0)).unwrap();
    let capacity_bytes = authority.install_delivery_metadata_budget().unwrap();
    let accounts = [0, 1].map(|_| {
        authority
            .create_governed_work(ExternalRef::NONE, NonZeroU64::new(1 << 20).unwrap())
            .unwrap()
    });
    let allocator = AttributingAllocator::new(System);
    let observe = || {
        AttributionSnapshot::sample(global_store(), allocator.band_snapshot())
            .delivery_records
            .unwrap()
    };
    let before = observe();
    let mut retained = Vec::with_capacity(2 * STEPS_PER_WORK);
    for step in 1..=STEPS_PER_WORK {
        for work in &accounts {
            let mut group = work.prepare_delivery_group().unwrap();
            let ptr = group
                .scope(|| unsafe { allocator.alloc(layout(512)) })
                .unwrap();
            assert!(!ptr.is_null());
            let prepared = group.seal();
            assert_eq!(prepared.live_bytes(), 520);
            assert_eq!(
                work.publish_delivery(PreparedPublication::new([prepared]))
                    .unwrap(),
                (step * 520) as u64
            );
            retained.push(Backing(ptr));
        }
    }
    let live = observe();
    assert!(live.pinned >= 2 * STEPS_PER_WORK as u32);
    assert!(live.backed >= 2 * STEPS_PER_WORK as u32);
    assert!(live.requested_bytes > before.requested_bytes);
    assert!(live.requested_bytes <= capacity_bytes);
    for work in &accounts {
        assert_eq!(
            work.work_committed_bytes(),
            Some((STEPS_PER_WORK * 520) as u64)
        );
        work.retire_after_owner_exit().unwrap();
    }
    let retired = observe();
    assert_eq!(retired.retired_with_backing, 2 * STEPS_PER_WORK as u32);
    std::thread::scope(|threads| {
        let allocator = &allocator;
        threads.spawn(move || {
            for backing in retained {
                backing.free(allocator);
            }
        });
    });
    let released = observe();
    assert_eq!(released.retired_with_backing, 0);
    assert_eq!(released.requested_bytes, live.requested_bytes);
    for work in &accounts {
        assert_eq!(work.work_committed_bytes(), Some(0));
    }
    eprintln!(
        "delivery records: baseline={before:?} live={live:?} retired={retired:?} released={released:?}"
    );
}
