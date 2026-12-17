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

fn install_for(query_id: UniqueId, deployment_epoch: u64) -> BackendParticipantInstall {
    let participant = BackendParticipantIdentity::new(query_id, deployment_epoch);
    let routing = BackendRoutingShard::new(participant, 1, [])
        .expect("empty routing is sufficient for memory-hierarchy tests");
    BackendParticipantInstall::new(participant, 1, [], routing)
        .expect("channel-less install is a valid sealed install")
}

#[test]
fn rf_delivery_preserves_the_attempt_limit_failure_after_the_last_alias_exits() {
    use novarocks_execution_types::failure::{FailureClass, FailureProjection, memory_reason};
    use novarocks_memory::attribution::{ATTRIBUTION_THRESHOLD_BYTES, AttributingAllocator};
    use novarocks_memory::{AttemptMemoryLimit, ExternalRef, LocalMemoryManager, MemoryConsumer};
    use std::alloc::{GlobalAlloc, Layout, System};
    use std::sync::atomic::AtomicPtr;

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
    struct Backing<'a>(&'a AttributingAllocator<System>, AtomicPtr<u8>, Layout);
    impl Drop for Backing<'_> {
        fn drop(&mut self) {
            // SAFETY: this unique guard owns the original allocation.
            unsafe { self.0.dealloc(*self.1.get_mut(), self.2) };
        }
    }
    let allocate = |bytes| {
        let layout = Layout::from_size_align(bytes, 8).unwrap();
        // SAFETY: the layout is valid and the guard owns the result.
        let ptr = unsafe { allocator.alloc(layout) };
        assert!(!ptr.is_null());
        Ok::<_, ()>(Arc::new(Backing(&allocator, AtomicPtr::new(ptr), layout)))
    };
    let accepted = delivery
        .prepare(|| allocate(allocation_bytes))
        .unwrap()
        .unwrap();
    let retained = query.accounted_bytes();
    assert!(retained >= allocation_bytes as i64);
    let alias = accepted.clone();
    drop(accepted);
    assert_eq!(query.accounted_bytes(), retained);

    let failure = delivery
        .prepare(|| allocate(allocation_bytes))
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
    use novarocks_memory::{AttemptMemoryLimit, ExternalRef, LocalMemoryManager, MemoryConsumer};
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
