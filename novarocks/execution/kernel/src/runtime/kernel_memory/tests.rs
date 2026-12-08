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

use novarocks_memory::attribution::AttributingAllocator;
use std::alloc::{GlobalAlloc, Layout, System};
use std::ptr::NonNull;

fn authority(bytes: u64) -> novarocks_memory::MemoryAuthority {
    let mut config = novarocks_memory::AuthorityConfig::new(bytes * 2, bytes, bytes);
    config.max_accounts = 32;
    config.metadata_budget_bytes = 16 * 1024;
    config.max_active_owners = 4;
    novarocks_memory::MemoryAuthority::new(config).unwrap()
}
fn layout() -> Layout {
    Layout::from_size_align(600, 8).unwrap()
}
fn allocate(a: &AttributingAllocator<System>) -> NonNull<u8> {
    // SAFETY: the genuine test allocator receives a valid nonzero layout.
    NonNull::new(unsafe { a.alloc(layout()) }).unwrap()
}
fn release(a: &AttributingAllocator<System>, p: NonNull<u8>) {
    // SAFETY: one real block returned by this allocator with this exact layout.
    unsafe { a.dealloc(p.as_ptr(), layout()) }
}

#[test]
fn funded_backing_uses_one_real_origin_and_returns_at_last_alias_exit() {
    use crate::runtime::{
        kernel_memory::{self, KernelMemoryAdmission, KernelMemoryJournal},
        query_memory::QueryMemoryBinding,
    };
    use novarocks_memory::{ExternalRef, OWNER_METADATA_BYTES};
    use novarocks_type_contract::ValueTypeStorageLifetime;
    use novarocks_types::identity::{AttemptId, QueryExecutionId, QueryId};
    use std::{num::NonZeroU64, rc::Rc, sync::Arc};

    struct Body<'a> {
        allocator: &'a AttributingAllocator<System>,
        block: NonNull<u8>,
        _funding: ValueTypeStorageLifetime,
    }
    impl Drop for Body<'_> {
        fn drop(&mut self) {
            release(self.allocator, self.block);
        }
    }

    let authority = Arc::new(authority(65_536));
    let account = authority
        .create_governed_work(ExternalRef::NONE, NonZeroU64::new(18_000).unwrap())
        .unwrap();
    let execution = QueryExecutionId::new(QueryId::new(3, 11), AttemptId::new(1).unwrap()).unwrap();
    let binding = QueryMemoryBinding::try_new(execution, authority, account.clone()).unwrap();
    let initial = account.work_committed_bytes().unwrap();
    let refund_generation = account.work_refund_revision().unwrap();
    let KernelMemoryAdmission::Granted(ready) =
        kernel_memory::request_complete_operation(Some(&binding), 608)
    else {
        panic!("the exact original Work can fund this physical backing");
    };
    let original = initial + OWNER_METADATA_BYTES;
    let settled = ready.backing_storage();
    let allocator = AttributingAllocator::new(System);
    let mut journal = KernelMemoryJournal::default();
    let block = account
        .run_work_scope(|| ready.run(&mut journal, || allocate(&allocator)))
        .unwrap()
        .unwrap();
    let receipt = journal.settlement.unwrap();
    assert_eq!(receipt.accepted_live, 608);
    assert_eq!(receipt.debt, 0);
    assert_eq!(account.work_committed_bytes(), Some(original + 608));
    drop(ready);

    let body = Rc::new(Body {
        allocator: &allocator,
        block,
        _funding: settled,
    });
    let alias = body.clone();
    drop(body);
    assert_eq!(account.work_committed_bytes(), Some(original + 608));
    assert_eq!(account.work_refund_revision(), Some(refund_generation));
    drop(alias);
    assert_eq!(account.work_committed_bytes(), Some(original));
    assert_eq!(account.work_refund_revision(), Some(refund_generation + 1));
    assert_eq!(allocator.snapshot().live_bytes, 0);
}

#[test]
fn legacy_kernel_admission_uses_a_bounded_page_then_reuses_the_work_sample() {
    use crate::runtime::{
        kernel_memory::{self, KernelMemoryAdmission},
        query_memory::QueryMemoryBinding,
    };
    use novarocks_memory::ExternalRef;
    use novarocks_types::identity::{AttemptId, QueryExecutionId, QueryId};
    use std::{num::NonZeroU64, sync::Arc};

    let authority = Arc::new(authority(65_536));
    let account = authority
        .create_governed_work(ExternalRef::NONE, NonZeroU64::new(18_000).unwrap())
        .unwrap();
    let execution = QueryExecutionId::new(QueryId::new(3, 39), AttemptId::new(1).unwrap()).unwrap();
    let binding =
        QueryMemoryBinding::try_new(execution, Arc::clone(&authority), account.clone()).unwrap();
    let page = authority.settlement_page(1).unwrap();

    account
        .run_work_scope_with_boundaries(|scope| {
            let before = authority.settlement_snapshot().legacy;
            let KernelMemoryAdmission::Granted(first) =
                kernel_memory::request_complete_operation(Some(&binding), 608)
            else {
                panic!("the legacy call should fund the complete operation in one page");
            };
            assert_eq!(scope.boundary().settlement_pages, 1);
            let after = authority.settlement_snapshot().legacy;
            assert_eq!(after.pages, before.pages + 1);
            assert!(after.record_visits - before.record_visits <= page as u64);
            let KernelMemoryAdmission::Granted(second) =
                kernel_memory::request_complete_operation(Some(&binding), 608)
            else {
                panic!("already covered Work should reuse the original sample");
            };
            assert_eq!(scope.boundary().settlement_pages, 0);
            assert_eq!(authority.settlement_snapshot().legacy, after);
            (first, second)
        })
        .unwrap();
}
