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
#[cfg(test)]
use crate::runtime::layout_probe::LayoutProbe;
use novarocks_failure_types::{FailureClass, FailureProjection, domain};
use novarocks_functions::opaque_memory::OpaqueAllocationHost;

#[test]
fn pooled_state_refusal_keeps_the_query_consumers_through_kernel() {
    use novarocks_execution_types::local_memory::{
        LocalMemoryConsumer, LocalMemoryConsumerBytes, LocalMemoryConsumers, LocalMemoryLimitFacts,
    };
    use novarocks_memory::{AttemptMemoryLimit, ExternalRef, LocalMemoryManager, MemoryConsumer};

    let manager = LocalMemoryManager::for_worker(8192, 0, 1024).unwrap();
    let query = manager.open_query(ExternalRef::new(1, 2), None).unwrap();
    let attempt = Arc::new(AttemptMemoryLimit::new());
    let task = query
        .open_memory_context(&attempt, MemoryConsumer::Stage(3))
        .unwrap();
    let mut existing = task.growth();
    existing.set_bytes(768).unwrap();
    let state = TrackedStateAllocator::for_aggregate(&OperatorMemoryContext::new(
        task.clone(),
        "Operator",
        None,
    ))
    .unwrap();
    let layout = Layout::from_size_align(512, 8).unwrap();
    let failure = ExecutionFailure::from(state.allocate(layout).unwrap_err());
    let detail = failure.safe_detail();
    let facts =
        LocalMemoryLimitFacts::from_failure(failure.failure_fact(), detail.as_str()).unwrap();
    assert_eq!(facts.limit_bytes, 1024);
    assert_eq!(facts.allocated_bytes, 768);
    assert_eq!(facts.delta_bytes, 520);
    assert_eq!(
        LocalMemoryConsumers::decode(detail.as_str()).unwrap(),
        [LocalMemoryConsumerBytes {
            consumer: LocalMemoryConsumer::Stage(
                novarocks_execution_types::StageId::new(3).unwrap()
            ),
            bytes: 768
        }],
    );
    assert_eq!(task.peak_bytes(), 768);
    drop(existing);
    assert_eq!(query.accounted_bytes(), 0);
}

#[test]
fn scalar_memory_retention_propagates_a_real_allocator_refusal_after_grant() {
    use novarocks_functions::allocation_failure::{AllocationRefusal, AllocatorRequestRefusal};
    use novarocks_memory::{AttemptMemoryLimit, ExternalRef, LocalMemoryManager, MemoryConsumer};
    use std::error::Error;

    let manager = LocalMemoryManager::for_worker(1 << 20, 0, 1 << 18).unwrap();
    let query = manager.open_query(ExternalRef::new(1, 3), None).unwrap();
    let attempt = Arc::new(AttemptMemoryLimit::new());
    let scope = query
        .open_memory_context(&attempt, MemoryConsumer::Stage(1))
        .unwrap();
    let allocator =
        RetainedScalarAllocator::new(OperatorMemoryContext::new(scope, "Operator", None));
    let layout = Layout::from_size_align(32, 8).unwrap();
    let existing = allocator.try_allocate(layout).unwrap().unwrap();
    let before = query.accounted_bytes();
    allocator
        .refuse_next_layout
        .store(true, std::sync::atomic::Ordering::Release);
    let refusal = allocator.try_allocate(layout).unwrap_err();
    let mut cause: &dyn Error = &refusal;
    while !cause.is::<AllocationRefusal<AllocatorRequestRefusal>>() {
        cause = cause.source().expect("original allocator refusal");
    }
    assert_eq!(query.accounted_bytes(), before);
    assert_eq!(attempt.status(), novarocks_memory::MemoryLimitStatus::Open);
    // SAFETY: this pointer is the original live block and still has its
    // exact layout. No aliases escaped the test.
    unsafe { allocator.release(existing, layout) };
}

#[test]
fn opaque_request_width_refuses_before_any_charge_and_preserves_conversion_source() {
    let tracker = LayoutProbe::new("runtime state request width");
    let host = TrackedStateAllocator::new(tracker.clone());
    let error = host.reserve_opaque(usize::MAX).unwrap_err();
    let fact = error.failure_fact();
    assert_eq!(fact.class(), FailureClass::Resource);
    assert_eq!(fact.reason().domain(), domain::MEMORY.get());
    assert_eq!(fact.reason().code(), 9);
    assert_eq!(fact.resource().unwrap().requested, Some(usize::MAX as u64));
    assert!(fact.representation().is_none());
    let mut source: &dyn std::error::Error = &error;
    while !source.is::<std::num::TryFromIntError>() {
        source = source.source().expect("actual signed-counter conversion");
    }
    assert_eq!(tracker.current(), 0);
    assert_eq!(tracker.allocated(), 0);
    assert_eq!(tracker.deallocated(), 0);
}
