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
use crate::runtime_filter::domain::{BackendParticipantIdentity, BackendRoutingShard};
use novarocks_memory::attribution::{ATTRIBUTION_THRESHOLD_BYTES, AttributingAllocator};
use novarocks_memory::{AttemptMemoryLimit, ExternalRef, LocalMemoryManager, MemoryConsumer};
use std::alloc::{GlobalAlloc, Layout, System};
use std::sync::atomic::AtomicPtr;

fn install_for(query_id: UniqueId, deployment_epoch: u64) -> BackendParticipantInstall {
    let participant = BackendParticipantIdentity::new(query_id, deployment_epoch);
    let routing = BackendRoutingShard::new(participant, 1, [])
        .expect("empty routing is sufficient for memory-hierarchy tests");
    BackendParticipantInstall::new(participant, 1, [], routing)
        .expect("channel-less install is a valid sealed install")
}

struct Backing<'a>(&'a AttributingAllocator<System>, AtomicPtr<u8>, Layout);

impl Drop for Backing<'_> {
    fn drop(&mut self) {
        // SAFETY: this unique guard owns the original allocation.
        unsafe { self.0.dealloc(*self.1.get_mut(), self.2) };
    }
}

fn allocate(allocator: &AttributingAllocator<System>, bytes: usize) -> Backing<'_> {
    let layout = Layout::from_size_align(bytes, 8).unwrap();
    // SAFETY: the layout is valid and the guard owns the result.
    let ptr = unsafe { allocator.alloc(layout) };
    assert!(!ptr.is_null());
    Backing(allocator, AtomicPtr::new(ptr), layout)
}

/// Install real query pressure without reporting a failure to the RF publisher.
/// Its publication check must discover the limit after preparing a candidate.
pub(in crate::runtime_filter) fn with_publication_memory(
    over_limit: bool,
    verify: impl FnOnce(&RuntimeFilterMemoryDelivery),
) {
    use novarocks_execution_types::failure::{FailureProjection, memory_reason};

    // The successful delivery must have room for both the decoded artifact
    // and the ingress replay maps, including their first allocated nodes.
    let limit = if over_limit {
        (ATTRIBUTION_THRESHOLD_BYTES * 4) as u64
    } else {
        1 << 20
    };
    let manager = LocalMemoryManager::for_worker(limit * 4, 0, limit).unwrap();
    let query = manager.open_query(ExternalRef::new(1, 1), None).unwrap();
    let context = query
        .open_memory_context(
            &Arc::new(AttemptMemoryLimit::new()),
            MemoryConsumer::Named("RuntimeFilter"),
        )
        .unwrap();
    let delivery = RuntimeFilterMemoryDelivery::for_context(context.clone());
    let allocator = AttributingAllocator::new(System);
    let bytes = if over_limit {
        limit * 2
    } else {
        (ATTRIBUTION_THRESHOLD_BYTES * 2) as u64
    };
    let pressure = context
        .run(|| allocate(&allocator, bytes as usize))
        .unwrap();
    assert!(delivery.failure().is_none());
    verify(&delivery);
    drop(pressure);
    assert_eq!(query.accounted_bytes(), 0);
    if over_limit {
        let failure = delivery
            .failure()
            .expect("publication must observe the limit");
        let fact = failure.failure_fact();
        assert_eq!(fact.reason(), memory_reason::EXCEEDED_LOCAL_MEMORY_LIMIT);
        assert_eq!(fact.resource().unwrap().limit, Some(limit));
        assert_eq!(delivery.check_publication().unwrap_err(), failure);
    } else {
        assert!(delivery.failure().is_none());
    }
}

#[test]
fn rf_delivery_preserves_the_attempt_limit_failure_after_the_last_alias_exits() {
    use novarocks_execution_types::failure::{FailureClass, FailureProjection, memory_reason};

    let allocation_bytes = ATTRIBUTION_THRESHOLD_BYTES * 2;
    let limit = (allocation_bytes + allocation_bytes / 2) as u64;
    let manager = LocalMemoryManager::for_worker(limit * 4, 0, limit).unwrap();
    let query = manager.open_query(ExternalRef::new(1, 1), None).unwrap();
    let context = query
        .open_memory_context(
            &Arc::new(AttemptMemoryLimit::new()),
            MemoryConsumer::Named("RuntimeFilter"),
        )
        .unwrap();
    let delivery = RuntimeFilterMemoryDelivery::for_context(context);
    let allocator = AttributingAllocator::new(System);
    let accepted = delivery
        .prepare(|| Ok::<_, ()>(Arc::new(allocate(&allocator, allocation_bytes))))
        .unwrap()
        .unwrap();
    let retained = query.accounted_bytes();
    assert!(retained >= allocation_bytes as i64);
    let alias = accepted.clone();
    drop(accepted);
    assert_eq!(query.accounted_bytes(), retained);

    let failure = delivery
        .prepare(|| Ok::<_, ()>(Arc::new(allocate(&allocator, allocation_bytes))))
        .err()
        .expect("the retained output exceeds the shared query limit");
    assert_eq!(query.accounted_bytes(), retained);
    drop(alias);
    assert_eq!(query.accounted_bytes(), 0);
    assert_eq!(allocator.snapshot().live_bytes, 0);
    assert_eq!(failure.failure_fact().class(), FailureClass::Resource);
    let fact = failure.failure_fact();
    assert_eq!(fact.reason(), memory_reason::EXCEEDED_LOCAL_MEMORY_LIMIT);
    let facts = fact.resource().unwrap();
    assert_eq!(facts.limit, Some(limit));
    assert_eq!(facts.committed, Some(retained as u64));
    assert_eq!(facts.requested, Some(retained as u64));
    assert_eq!(delivery.failure(), Some(failure.clone()));
    let rejected = delivery
        .run(|| -> Result<(), RuntimeFilterContractViolation> {
            panic!("a failed attempt must refuse before invoking another publisher")
        })
        .unwrap_err();
    assert_eq!(rejected.failure_fact(), failure.failure_fact());
    assert_eq!(delivery.failure(), Some(failure));
}

#[test]
fn participant_and_late_delivery_share_the_original_runtime_filter_scope() {
    let id = UniqueId::new(0x7e57_0001, 0x7e57_0002);
    let manager = LocalMemoryManager::for_worker(1 << 25, 0, 1 << 24).unwrap();
    let query = manager
        .open_query(ExternalRef::new(id.high() as u64, id.low() as u64), None)
        .unwrap();
    let context = query
        .open_memory_context(
            &Arc::new(AttemptMemoryLimit::new()),
            MemoryConsumer::Named("RuntimeFilter"),
        )
        .unwrap();
    let participant = WorkerRuntimeFilterParticipant::from_install_with_memory(
        &install_for(id, 23),
        RuntimeFilterMemoryDelivery::for_context(context.clone()),
    )
    .unwrap();
    let delivery = participant.memory_delivery().unwrap().clone();
    assert!(delivery.context.same_context(&context));
    let mut pending = delivery.context.growth();
    pending.set_bytes(64).unwrap();
    drop(participant);
    assert_eq!(context.accounted_bytes(), 64);
    assert_eq!(query.accounted_bytes(), 64);
    drop((pending, delivery));
    assert_eq!(query.accounted_bytes(), 0);
}
