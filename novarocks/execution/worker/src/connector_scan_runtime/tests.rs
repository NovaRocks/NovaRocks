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
use novarocks_memory::{
    AttemptMemoryLimit, ExternalRef, LocalMemoryManager, MemoryConsumer,
    attribution::AttributingAllocator,
};
use std::alloc::{GlobalAlloc, Layout, System};

fn task(limit: u64) -> MemoryTrackingContext {
    let manager = LocalMemoryManager::for_worker(8192, 0, limit).unwrap();
    let query = manager.open_query(ExternalRef::new(1, 1), None).unwrap();
    query
        .open_memory_context(
            &Arc::new(AttemptMemoryLimit::new()),
            MemoryConsumer::Stage(1),
        )
        .unwrap()
}

#[test]
fn connector_ledger_rejects_reservation_before_fragment_admission() {
    let ledger = WorkerConnectorResourceLedger::new();
    let error = ledger
        .try_reserve(ConnectorResourceClass::ReaderState, 1)
        .err()
        .unwrap();
    assert_eq!(error.kind(), ConnectorErrorKind::InvalidRequest);
    assert!(error.to_string().contains("before fragment admission"));
    assert!(ledger.checkpoint().is_err());
    assert!(
        ledger
            .allocate_layout(Layout::new::<u64>(), &mut || panic!("not admitted"))
            .is_err()
    );
}

#[test]
fn connector_receipts_describe_retention_without_charging_twice() {
    let scope = task(4096);
    let ledger = WorkerConnectorResourceLedger::new();
    ledger.install(&scope).unwrap();
    let allocator = AttributingAllocator::new(System);
    let layout = Layout::new::<[u8; 768]>();
    let mut allocation = std::ptr::null_mut();
    ledger
        .allocate_layout(layout, &mut || {
            allocation = unsafe { allocator.alloc(layout) };
            !allocation.is_null()
        })
        .unwrap();
    assert!(!allocation.is_null());
    assert_eq!(scope.accounted_bytes(), 776);
    let mut receipt = ledger
        .try_reserve(ConnectorResourceClass::ReaderOutput, 8)
        .unwrap();
    assert_eq!(receipt.bytes(), 8);
    receipt.try_grow(5).unwrap();
    assert_eq!(receipt.bytes(), 13);
    receipt.shrink_to(3).unwrap();
    assert_eq!(receipt.bytes(), 3);
    assert_eq!(scope.accounted_bytes(), 776);
    drop(receipt);
    assert_eq!(scope.accounted_bytes(), 776);
    unsafe { allocator.dealloc(allocation, layout) };
    assert_eq!(scope.accounted_bytes(), 0);
}

#[test]
fn connector_ledger_only_allows_idempotent_scope_installation() {
    let ledger = Arc::new(WorkerConnectorResourceLedger::new());
    let original = task(4096);
    let sibling = original.open_peer(MemoryConsumer::Stage(1)).unwrap();
    assert!(ledger.admitted_resources(&original).is_err());
    ledger.install(&original).unwrap();
    ledger.install(&original.clone()).unwrap();
    assert_eq!(
        ledger.install(&sibling),
        Err(ConnectorResourceBindingError::ScopeRebound)
    );
    assert!(ledger.admitted_resources(&sibling).is_err());
    let resources = ledger.admitted_resources(&original).unwrap();
    assert_eq!(resources.checkpoint().unwrap().sequence(), 0);
    assert_eq!(resources.checkpoint().unwrap().sequence(), 1);
}

#[test]
fn execution_resources_keep_original_query_limit_out_of_cache_eviction() {
    use novarocks_execution_types::failure::{FailureProjection, memory_reason};
    let ledger = Arc::new(WorkerConnectorResourceLedger::new());
    let original = task(10);
    ledger.install(&original).unwrap();
    let resources = ledger.admitted_resources(&original).unwrap();
    let mut receipt = resources
        .try_reserve(ConnectorResourceClass::ReaderState, 11)
        .unwrap();
    assert_eq!(original.accounted_bytes(), 0);
    let allocator = AttributingAllocator::new(System);
    let layout = Layout::new::<[u8; 768]>();
    let mut allocation = std::ptr::null_mut();
    let error = ledger
        .allocate_layout(layout, &mut || {
            allocation = unsafe { allocator.alloc(layout) };
            !allocation.is_null()
        })
        .unwrap_err();
    assert!(!allocation.is_null());
    unsafe { allocator.dealloc(allocation, layout) };
    assert_eq!(error.kind(), ConnectorErrorKind::Interrupted);
    assert_eq!(
        error.failure_fact().reason(),
        memory_reason::EXCEEDED_LOCAL_MEMORY_LIMIT
    );
    for failure in [
        resources.checkpoint().unwrap_err(),
        receipt.try_grow(1).unwrap_err(),
        resources
            .try_reserve(ConnectorResourceClass::WriterState, 1)
            .unwrap_err(),
    ] {
        assert_eq!(failure.failure_fact(), error.failure_fact());
        assert_eq!(failure.kind(), ConnectorErrorKind::Interrupted);
        assert!(failure.public_failure_detail().is_some());
    }
    assert_eq!(receipt.bytes(), 11);
    receipt.shrink_to(0).unwrap();
    assert_eq!(original.accounted_bytes(), 0);
}

#[test]
fn required_layout_rechecks_existing_failure_and_never_allocates_denied_growth() {
    use novarocks_execution_types::failure::{FailureProjection, memory_reason};
    for size in [64, 768] {
        let context = task(10);
        let ledger = WorkerConnectorResourceLedger::new();
        ledger.install(&context).unwrap();
        let layout = Layout::from_size_align(size, 8).unwrap();
        assert!(
            ledger
                .try_reserve(ConnectorResourceClass::ReaderState, 11)
                .is_ok()
        );
        let denied = ledger
            .allocate_required(layout, &mut || panic!("denied allocation"))
            .unwrap_err();
        assert_eq!(denied.kind(), ConnectorErrorKind::ResourceExhausted);
        assert_eq!(
            denied.failure_fact().reason(),
            memory_reason::EXCEEDED_LOCAL_MEMORY_LIMIT
        );
        assert_eq!(context.query().outstanding_growth_bytes(), 0);
        let allocator = AttributingAllocator::new(System);
        let large = Layout::new::<[u8; 768]>();
        let block = context.run(|| unsafe { allocator.alloc(large) }).unwrap();
        let original = ledger.checkpoint().unwrap_err();
        let failure = ledger
            .allocate_required(layout, &mut || panic!("stopped allocation"))
            .unwrap_err();
        assert_eq!(failure.kind(), ConnectorErrorKind::Interrupted);
        assert_eq!(failure.failure_fact(), original.failure_fact());
        unsafe { allocator.dealloc(block, large) };
        assert_eq!(context.accounted_bytes(), 0);
    }
}

#[test]
fn required_blocks_credit_new_layout_before_migration_and_refund_on_failure_or_release() {
    let context = task(4096);
    let ledger = WorkerConnectorResourceLedger::new();
    ledger.install(&context).unwrap();
    let allocator = AttributingAllocator::new(System);
    let allocate = |size| {
        let layout = Layout::from_size_align(size, 8).unwrap();
        let mut ptr = std::ptr::null_mut();
        ledger
            .allocate_required(layout, &mut || {
                assert_eq!(context.query().outstanding_growth_bytes(), size as u64);
                ptr = unsafe { allocator.alloc(layout) };
                !ptr.is_null()
            })
            .unwrap();
        assert_eq!(context.query().outstanding_growth_bytes(), 0);
        (ptr, layout)
    };
    let release = |(ptr, layout)| unsafe {
        ledger.release_required(layout, &mut || allocator.dealloc(ptr, layout));
    };
    let old = allocate(80);
    assert_eq!(context.accounted_bytes(), 80);
    let new = allocate(768);
    assert_eq!(context.accounted_bytes(), 80 + 776);
    let refusal = ledger.allocate_required(new.1, &mut || false).unwrap_err();
    assert_eq!(refusal.kind(), ConnectorErrorKind::ResourceExhausted);
    assert_eq!(context.query().outstanding_growth_bytes(), 0);
    assert_eq!(context.accounted_bytes(), 80 + 776);
    release(old);
    assert_eq!(context.accounted_bytes(), 776);
    release(new);
    assert_eq!(context.accounted_bytes(), 0);
}

#[test]
fn concurrent_physical_limit_wins_before_the_new_block_can_be_published() {
    use novarocks_execution_types::failure::FailureProjection;
    let context = task(1024);
    let ledger = WorkerConnectorResourceLedger::new();
    ledger.install(&context).unwrap();
    let allocator = AttributingAllocator::new(System);
    let layout = Layout::new::<[u8; 768]>();
    let mut block = std::ptr::null_mut();
    let failure = ledger
        .allocate_required(layout, &mut || {
            block = unsafe { allocator.alloc(layout) };
            std::thread::scope(|scope| {
                scope.spawn(|| {
                    let other = context.run(|| unsafe { allocator.alloc(layout) }).unwrap();
                    assert!(context.check_limit().is_err());
                    unsafe { allocator.dealloc(other, layout) };
                });
            });
            !block.is_null()
        })
        .unwrap_err();
    assert_eq!(failure.kind(), ConnectorErrorKind::Interrupted);
    assert_eq!(
        failure.failure_fact(),
        ledger.checkpoint().unwrap_err().failure_fact()
    );
    unsafe {
        ledger.release_required(layout, &mut || allocator.dealloc(block, layout));
    }
    assert_eq!(context.query().outstanding_growth_bytes(), 0);
    assert_eq!(context.accounted_bytes(), 0);
}

/// Observe the private ledger before the operator binds it and after a
/// physical overrun. The connector must see the original query failure.
#[test]
fn writer_view_checks_required_growth_before_allocation_and_layout_after_success() {
    use novarocks_execution_types::failure::{FailureProjection, memory_reason};

    let original = task(64);
    let child = original.open_child("TableWriterOperator").unwrap();
    let view = WorkerConnectorResourceLedger::new();
    let layout = Layout::new::<[u8; 768]>();
    let early = view
        .allocate_required(layout, &mut || panic!("unbound writer"))
        .unwrap_err();
    assert_eq!(early.kind(), ConnectorErrorKind::InvalidRequest);
    assert!(early.to_string().contains("before fragment admission"));
    view.bind_memory(&child).unwrap();
    let refusal = view
        .allocate_required(layout, &mut || panic!("growth exceeds the query limit"))
        .unwrap_err();
    assert_eq!(refusal.kind(), ConnectorErrorKind::ResourceExhausted);
    assert_eq!(
        refusal.failure_fact().reason(),
        memory_reason::EXCEEDED_LOCAL_MEMORY_LIMIT
    );
    assert_eq!(original.query().outstanding_growth_bytes(), 0);
    let allocator = AttributingAllocator::new(System);
    let mut allocation = std::ptr::null_mut();
    let overrun = view
        .allocate_layout(layout, &mut || {
            allocation = unsafe { allocator.alloc(layout) };
            !allocation.is_null()
        })
        .unwrap_err();
    assert_eq!(child.accounted_bytes(), 776);
    assert_eq!(overrun.kind(), ConnectorErrorKind::Interrupted);
    // SAFETY: this successful allocation has not escaped the test.
    unsafe { allocator.dealloc(allocation, layout) };
    assert_eq!(original.accounted_bytes(), 0);
    let later = view
        .allocate_required(Layout::new::<u8>(), &mut || panic!("query has failed"))
        .unwrap_err();
    assert_eq!(later.failure_fact(), overrun.failure_fact());
    // The limit fact is latched. Each observation of Top Consumers
    // reports only the positive usage still held at that point.
    use novarocks_execution_types::local_memory::{
        LocalMemoryConsumer, LocalMemoryConsumerBytes, LocalMemoryConsumers,
    };
    assert_eq!(
        LocalMemoryConsumers::decode(overrun.public_failure_detail().unwrap()).unwrap(),
        [LocalMemoryConsumerBytes {
            consumer: LocalMemoryConsumer::Named("TableWriterOperator"),
            bytes: 776,
        }]
    );
    assert!(
        LocalMemoryConsumers::decode(later.public_failure_detail().unwrap())
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        view.checkpoint().unwrap_err().failure_fact(),
        overrun.failure_fact()
    );
}

#[tokio::test]
async fn live_scan_hosts_do_not_own_the_timer_join() {
    let memory = LocalMemoryManager::for_coordinator(64 << 20);
    let mut owner =
        crate::ScanPreparationTimerService::start(memory.create_service_observation()).unwrap();
    let host = ScanStreamHost::new(
        ScanPreparationConfig::default(),
        tokio::runtime::Handle::current(),
        owner.scheduler(),
    );
    let other = host.clone();
    drop(host);
    owner
        .shutdown_before(Some(
            std::time::Instant::now() + std::time::Duration::from_secs(5),
        ))
        .unwrap()
        .unwrap();
    assert!(Arc::ptr_eq(other.timer(), &owner.scheduler()));
    assert!(owner.poll_failure().is_none());
}
