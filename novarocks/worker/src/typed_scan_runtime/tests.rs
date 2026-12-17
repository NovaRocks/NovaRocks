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
