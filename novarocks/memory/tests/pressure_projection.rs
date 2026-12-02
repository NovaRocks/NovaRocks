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

mod common;
use common::*;
use novarocks_memory::*;

#[test]
fn query_handoff_reclassifies_payload_and_metadata_lowers_u_while_preserving_root_and_n() {
    let a = authority(65_536);
    let group = a
        .create_account(AccountKind::ResourceGroup, ExternalRef::NONE)
        .unwrap();
    let baseline = a.pressure_projection();
    let q = group
        .create_child(AccountKind::Work, ExternalRef::NONE)
        .unwrap();
    let domain = q.create_domain(1_024).unwrap();
    let mut scope = domain.activate(1_024, 0).unwrap();
    let origin = scope.record_allocation(1_024);
    scope.finish();
    let before = a.pressure_projection();
    let obligation = 1_024 + OWNER_METADATA_BYTES;
    assert_eq!(before.query_committed, obligation);
    assert_eq!(before.residual_committed, 0);
    assert_eq!(
        before.root_committed,
        baseline.root_committed + ACCOUNT_METADATA_BYTES + obligation
    );

    q.retire(&exited()).unwrap();
    let after = a.pressure_projection();
    assert_eq!(after.query_committed, 0);
    assert_eq!(after.residual_query_committed, obligation);
    assert_eq!(after.residual_committed, obligation);
    assert_eq!(after.residual_metadata, OWNER_METADATA_BYTES);
    assert_eq!(after.storage_metadata, before.storage_metadata);
    assert_eq!(after.root_committed, before.root_committed);
    assert_eq!(after.query_pressure(), 0);
    assert_eq!(after.non_evictable(0), before.non_evictable(0));
    assert_eq!(
        after.root_committed,
        after.storage_metadata + after.query_committed + after.residual_committed
    );
    assert!(after.root_revision >= before.root_revision);
    assert_eq!(q.committed_bytes(), 0);
    assert_eq!(group.committed_bytes(), obligation);
    assert!(a.snapshot().root.is_internally_consistent());

    free(origin, 1_024);
    drop(domain);
    drop(q);
    a.request_maintenance(MaintenanceReason::ExplicitLocalReclaim);
    while !a.maintain(64).complete {}
    let released = a.pressure_projection();
    assert_eq!(released.query_pressure(), 0);
    assert_eq!(released.non_evictable(0), Some(baseline.root_committed));
}

#[test]
fn service_residual_is_disjoint_from_query_origin_subset() {
    let a = authority(65_536);
    let service = a
        .create_account(AccountKind::Service, ExternalRef::NONE)
        .unwrap();
    let q = work(&a);
    let service_domain = service.create_domain(256).unwrap();
    let query_domain = q.create_domain(512).unwrap();
    let mut service_scope = service_domain.activate(256, 0).unwrap();
    let service_origin = service_scope.record_allocation(256);
    service_scope.finish();
    let mut query_scope = query_domain.activate(512, 0).unwrap();
    let query_origin = query_scope.record_allocation(512);
    query_scope.finish();
    let before = a.pressure_projection();
    service.retire(&exited()).unwrap();
    q.retire(&exited()).unwrap();
    let after = a.pressure_projection();
    assert_eq!(after.query_committed, 0);
    assert_eq!(after.residual_query_committed, 512 + OWNER_METADATA_BYTES);
    assert_eq!(after.residual_committed, 768 + 2 * OWNER_METADATA_BYTES);
    assert_eq!(after.residual_metadata, 2 * OWNER_METADATA_BYTES);
    assert_eq!(after.query_pressure(), 0);
    assert_eq!(after.root_committed, before.root_committed);
    assert_eq!(after.non_evictable(after.root_committed + 1), None);
    free(service_origin, 256);
    free(query_origin, 512);
}

#[test]
fn ordinary_and_independent_backing_join_tree_commitment_once_through_retirement() {
    use novarocks_memory::attribution::AttributingAllocator;
    use std::alloc::{GlobalAlloc, Layout, System};
    use std::num::NonZeroU64;

    const MIB: u64 = 1024 * 1024;
    for redeem_all in [false, true] {
        let authority = common::authority(256 * MIB);
        let work = authority
            .create_governed_work(ExternalRef::NONE, NonZeroU64::new(200 * MIB).unwrap())
            .unwrap();
        work.prefund(80 * MIB + OWNER_METADATA_BYTES).unwrap();
        let domain = work.create_domain(80 * MIB).unwrap();
        let mut scope = domain.activate(80 * MIB, 0).unwrap();
        let first = scope.record_allocation(60 * MIB);
        let remaining = redeem_all.then(|| scope.record_allocation(20 * MIB));
        scope.finish();
        let baseline = authority.root().committed_bytes() - 80 * MIB;
        let credit = work.reserve_already_funded(20 * MIB).unwrap();
        let allocator = AttributingAllocator::new(System);
        let layout = Layout::from_size_align((25 * MIB - 8) as usize, 8).unwrap();
        let ordinary = work
            .run_work_scope(|| unsafe { allocator.alloc(layout) })
            .unwrap();
        assert!(!ordinary.is_null());
        assert_eq!(authority.root().committed_bytes(), baseline + 80 * MIB);
        let active = authority.pressure_projection();
        assert!(active.classification_complete);
        assert_eq!(active.root_committed, baseline + 125 * MIB);
        assert_eq!(active.query_committed - OWNER_METADATA_BYTES, 125 * MIB);
        assert_eq!(active.work_memory.query_ordinary, i128::from(25 * MIB));
        assert_eq!(active.work_memory.query_independent, 20 * MIB);

        work.retire_after_owner_exit().unwrap();
        let residual = authority.pressure_projection();
        let residual_payload = if redeem_all { 125 } else { 105 } * MIB;
        assert!(residual.classification_complete);
        assert_eq!(residual.root_committed, baseline + residual_payload);
        assert_eq!(residual.query_committed, 0);
        assert_eq!(
            residual.residual_query_committed - OWNER_METADATA_BYTES,
            residual_payload
        );

        drop(credit);
        assert_eq!(
            authority.pressure_projection().root_committed,
            baseline + residual_payload - 20 * MIB,
        );
        unsafe { allocator.dealloc(ordinary, layout) };
        assert_eq!(
            authority.pressure_projection().root_committed,
            baseline + residual_payload - 45 * MIB,
        );
        common::free(first, 60 * MIB);
        if let Some(remaining) = remaining {
            common::free(remaining, 20 * MIB);
        }
        authority.request_maintenance(MaintenanceReason::ExplicitLocalReclaim);
        assert!(authority.maintain(64).complete);
        assert_eq!(authority.pressure_projection().root_committed, baseline);
        assert_eq!(authority.work_memory_sample().residual_records, 0);
    }
}

#[test]
fn early_remote_refund_cannot_be_used_as_capacity_for_a_new_be_request() {
    use novarocks_memory::RequestOutcome;
    use novarocks_memory::attribution::AttributingAllocator;
    use std::alloc::{GlobalAlloc, Layout, System};
    use std::num::NonZeroU64;
    use std::sync::Barrier;

    struct Backing(*mut u8);
    // SAFETY: this token conveys exclusive release of the live allocation.
    unsafe impl Send for Backing {}
    impl Backing {
        fn free(self, allocator: &AttributingAllocator<System>, layout: Layout) {
            unsafe { allocator.dealloc(self.0, layout) };
        }
    }

    const KIB: u64 = 1024;
    for settled in [0, 8 * KIB] {
        let authority = common::authority(32 << 20);
        let work = authority
            .create_governed_work(ExternalRef::NONE, NonZeroU64::new(2 << 20).unwrap())
            .unwrap();
        let requester = authority
            .create_account(AccountKind::Service, ExternalRef::NONE)
            .unwrap();
        let allocator = AttributingAllocator::new(System);
        let layout = |bytes| Layout::from_size_align(bytes as usize - 8, 8).unwrap();
        let already_live = (settled != 0).then(|| {
            work.run_work_scope(|| unsafe { allocator.alloc(layout(settled)) })
                .unwrap()
        });
        let request = 4 * KIB;
        let limit = authority.root().committed_bytes() + OWNER_METADATA_BYTES + request + 6 * KIB;
        authority
            .take_capacity_writer()
            .unwrap()
            .set_capacity(limit)
            .unwrap();

        let (send, recv) = std::sync::mpsc::channel::<Backing>();
        let refund_done = Barrier::new(2);
        let measurement_done = Barrier::new(2);
        std::thread::scope(|scope| {
            scope.spawn(|| {
                work.run_work_scope(|| {
                    let pointer = unsafe { allocator.alloc(layout(4 * KIB)) };
                    assert!(!pointer.is_null());
                    send.send(Backing(pointer)).unwrap();
                    refund_done.wait();
                    measurement_done.wait();
                })
                .unwrap();
            });
            recv.recv().unwrap().free(&allocator, layout(4 * KIB));
            refund_done.wait();
            let sample = authority.pressure_projection();
            assert_eq!(
                sample.work_memory.query_ordinary,
                i128::from(settled) - i128::from(4 * KIB)
            );
            assert!(!sample.classification_complete);
            assert_eq!(sample.complete_query_pressure(), None);
            assert_eq!(sample.non_evictable(0), None);
            if settled != 0 {
                assert!(matches!(
                    authority.request_domain(&requester, request, 32),
                    RequestOutcome::SettlementPending(_)
                ));
            }
            measurement_done.wait();
        });
        let latest = authority.pressure_projection();
        assert!(latest.classification_complete);
        assert_eq!(latest.work_memory.query_ordinary, i128::from(settled));
        if let Some(pointer) = already_live {
            unsafe { allocator.dealloc(pointer, layout(settled)) };
        }
    }
}
