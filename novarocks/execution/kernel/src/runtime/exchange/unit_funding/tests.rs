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

use super::*;
use novarocks_memory::attribution::AttributingAllocator;
use novarocks_memory::{AuthorityConfig, ExternalRef, MemoryAuthority};
use novarocks_types::identity::{AttemptId, QueryExecutionId, QueryId};
use std::alloc::{GlobalAlloc, Layout, System};
use std::num::NonZeroU64;
use std::ptr::NonNull;
use std::sync::Arc;

struct AttributedBlock {
    allocator: Arc<AttributingAllocator<System>>,
    pointer: NonNull<u8>,
    layout: Layout,
    length: usize,
}

// SAFETY: the initialized block is exclusively owned and immutable while any
// Bytes alias exists. Its original allocator accepts cross-thread frees.
unsafe impl Send for AttributedBlock {}

impl Deref for AttributedBlock {
    type Target = [u8];
    fn deref(&self) -> &[u8] {
        // SAFETY: allocate initialized exactly layout.size() bytes.
        unsafe { std::slice::from_raw_parts(self.pointer.as_ptr(), self.length) }
    }
}

impl Drop for AttributedBlock {
    fn drop(&mut self) {
        // SAFETY: this is the unique custodian of this allocation.
        unsafe { self.allocator.dealloc(self.pointer.as_ptr(), self.layout) };
    }
}

#[test]
fn independently_owned_wire_backings_refund_on_each_final_arrow_slice() {
    let mut config = AuthorityConfig::new(65_536, 65_536, 0);
    config.max_accounts = 8;
    config.max_active_owners = 8;
    config.metadata_budget_bytes = 16_384;
    let authority = Arc::new(MemoryAuthority::new(config).unwrap());
    let work = authority
        .create_governed_work(ExternalRef::NONE, NonZeroU64::new(16_384).unwrap())
        .unwrap();
    let execution = QueryExecutionId::new(QueryId::new(18, 3), AttemptId::new(1).unwrap()).unwrap();
    let binding = QueryMemoryBinding::try_new(execution, authority, work.clone()).unwrap();
    let creation = crate::runtime::task::exchange::test_receiver_creation_factory();
    let chunk = crate::exec::chunk::typed_fixture::columns(&[], &[], &[], vec![], 1);
    let recipe =
        super::super::prepare_recipe(&chunk.chunk_schema_ref(), &[], creation.as_ref()).unwrap();
    let first = AlignedWireFunding::request(&binding, &recipe, 600).unwrap();
    let second = AlignedWireFunding::request(&binding, &recipe, 700).unwrap();
    let first_physical = first.layout.physical_bytes as u64;
    let second_physical = second.layout.physical_bytes as u64;
    let exact = work.work_committed_bytes().unwrap();
    let original_refunds = work.work_refund_revision().unwrap();
    let allocator = Arc::new(AttributingAllocator::new(System));
    let redeem = |funding: AlignedWireFunding, byte| {
        let wire = funding.layout;
        work.run_work_scope(|| {
            funding.spend(|settlement| {
                // Use the same real attribution hook explicitly. The
                // kernel's unit test binary does not install it globally.
                let layout = Layout::from_size_align(wire.capacity, UNIT_IPC_ALIGNMENT).unwrap();
                // SAFETY: layout is aligned and has a positive size.
                let raw = NonNull::new(unsafe { allocator.alloc(layout) }).unwrap();
                // SAFETY: raw points to the newly allocated extent.
                unsafe { raw.as_ptr().write_bytes(byte, layout.size()) };
                let allocation = AttributedBlock {
                    allocator: allocator.clone(),
                    pointer: raw,
                    layout,
                    length: wire.prefix + wire.wire_bytes,
                };
                Ok(AlignedExchangeUnit::own(
                    allocation,
                    wire.prefix,
                    Some(settlement),
                ))
            })
        })
        .unwrap()
        .unwrap()
    };
    let first = redeem(first, 17);
    let second = redeem(second, 31);
    assert_eq!(work.work_committed_bytes(), Some(exact));
    let a = first.buffer().slice_with_length(61, 25);
    let b = second.buffer().slice_with_length(83, 51);
    drop(first);
    drop(second);
    assert_eq!(work.work_committed_bytes(), Some(exact));
    assert_eq!(work.work_refund_revision(), Some(original_refunds));
    assert_eq!(a.as_slice(), &[17; 25]);
    drop(a);
    assert_eq!(work.work_committed_bytes(), Some(exact - first_physical));
    assert_eq!(work.work_refund_revision(), Some(original_refunds + 1));
    assert_eq!(b.as_slice(), &[31; 51]);
    std::thread::spawn(move || drop(b)).join().unwrap();
    assert_eq!(
        work.work_committed_bytes(),
        Some(exact - first_physical - second_physical)
    );
    assert_eq!(work.work_refund_revision(), Some(original_refunds + 2));
    assert_eq!(allocator.snapshot().live_bytes, 0);
}

#[test]
fn original_query_limit_refusal_advances_only_the_explicit_reclaim_page() {
    let mut config = AuthorityConfig::new(65_536, 65_536, 0);
    config.max_accounts = 8;
    config.max_active_owners = 8;
    config.metadata_budget_bytes = 16_384;
    let authority = Arc::new(MemoryAuthority::new(config).unwrap());
    let work = authority
        .create_governed_work(ExternalRef::NONE, NonZeroU64::new(12_288).unwrap())
        .unwrap();
    let original = work.reserve_already_funded(9_216).unwrap();
    let execution = QueryExecutionId::new(QueryId::new(18, 5), AttemptId::new(1).unwrap()).unwrap();
    let binding =
        QueryMemoryBinding::try_new(execution, Arc::clone(&authority), work.clone()).unwrap();
    let before = authority.settlement_snapshot().legacy;
    let published = authority.funding_domains_created();
    assert!(matches!(
        kernel_memory::request_complete_operation(Some(&binding), 4_096),
        KernelMemoryAdmission::Refused(CapacityError::QueryLimit(error))
            if error.required_growth <= error.limit
    ));
    assert_eq!(authority.settlement_snapshot().legacy, before);
    assert!(matches!(
        request(&binding, 4_096),
        Err(ExchangeFundingUnavailable::Refused(
            CapacityError::QueryLimit(_)
        ))
    ));
    let after = authority.settlement_snapshot().legacy;
    assert_eq!(after.pages, before.pages + 1);
    assert!(
        after.record_visits - before.record_visits <= authority.settlement_page(1).unwrap() as u64
    );
    assert_eq!(authority.funding_domains_created(), published);
    assert_eq!(work.work_committed_bytes(), Some(9_216));
    drop(original);
    assert_eq!(work.work_committed_bytes(), Some(0));
}
