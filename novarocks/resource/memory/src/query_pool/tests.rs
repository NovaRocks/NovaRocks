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

#[cfg(loom)]
mod loom;

#[cfg(not(loom))]
#[test]
fn growth_refusal_rechecks_the_attempt_after_a_concurrent_report_and_refund() {
    use super::{AttemptMemoryLimit, GrowthError, LocalMemoryManager, MemoryConsumer};
    use crate::{ExternalRef, sync::Arc};
    let manager = LocalMemoryManager::for_worker(200, 0, 100).unwrap();
    let query = manager.open_query(ExternalRef::new(1, 3), None).unwrap();
    let attempt = Arc::new(AttemptMemoryLimit::new());
    let task = query
        .open_memory_context(&attempt, MemoryConsumer::Stage(1))
        .unwrap();
    let mut operation = task.growth();
    operation.set_bytes(90).unwrap();
    let pool = query.pool();
    assert!(pool.try_credit(11));
    let before = query.0.bytes.try_credit(11).unwrap_err();
    std::thread::scope(|threads| {
        threads
            .spawn(|| {
                query.report(&attempt, 20);
                query.report(&attempt, -20);
            })
            .join()
            .unwrap();
    });
    pool.report(-11);
    let cause = task.check_limit().unwrap_err();
    assert_eq!((cause.allocated_bytes, cause.delta_bytes), (90, 20));
    for optional in [true, false] {
        assert_eq!(
            operation.refuse(101, optional, before),
            Err(GrowthError::Exceeded(cause))
        );
    }
    assert_eq!(pool.accounted_bytes(), 90);
    assert_eq!(pool.outstanding_growth_bytes(), 90);
    drop(operation);
    assert_eq!(pool.accounted_bytes(), 0);
}

#[cfg(not(loom))]
#[test]
fn exhausted_query_records_keep_observation_available_and_wait_for_the_last_pin() {
    use super::{AttemptMemoryLimit, LocalMemoryManager, MemoryConsumer};
    use crate::{
        ExternalRef,
        lane::{
            CoverageError, RecordRegion, RecordStorePin, ResponsibilityClass, SlotCore,
            UNATTRIBUTED_RECORDS,
        },
        sync::Arc,
    };
    let store = RecordStorePin::owned(UNATTRIBUTED_RECORDS + 4);
    let records = store.store();
    let snapshot = || records.region_snapshot(RecordRegion::Query);
    let manager = LocalMemoryManager::for_worker(4096, 0, 2048).unwrap();
    let query = manager.open_query(ExternalRef::new(1, 2), None).unwrap();
    let attempt = Arc::new(AttemptMemoryLimit::new());
    let task = query
        .open_context(&store, &attempt, MemoryConsumer::Stage(1), None)
        .unwrap();
    let open = || {
        query.open_context(
            &store,
            &attempt,
            MemoryConsumer::Named("Operator"),
            Some(task.clone()),
        )
    };
    let operator = open().unwrap();
    let old = operator.record_ref();
    assert_eq!(snapshot().capacity, 2);
    assert_eq!(snapshot().active, 2);
    assert_eq!(
        open().err(),
        Some(CoverageError::RecordStoreExhausted {
            region: RecordRegion::Query
        })
    );
    let service = store
        .acquire(0, ResponsibilityClass::Service, RecordRegion::Observation)
        .unwrap();
    assert_eq!(records.region_snapshot(RecordRegion::Observation).active, 1);
    // SAFETY: the scope holds the record through publication. Its sole
    // live allocation then keeps the generation valid after close.
    unsafe { SlotCore::direct(records, old, 600, 0, 1) };
    assert_eq!(task.accounted_bytes(), 600);
    drop(operator);
    assert_eq!(task.accounted_bytes(), 0);
    assert_eq!(query.pool().residual_bytes(), 600);
    assert_eq!((snapshot().active, snapshot().residual_retained), (1, 1));
    std::thread::scope(|scope| {
        scope
            .spawn(|| {
                let mut slot = SlotCore::new();
                // SAFETY: the only matching release obtains a pin before
                // deferring the report and flushes it once on the same thread.
                unsafe { slot.add(records, old, -600, 0, -1, true) };
                assert!(!records.reclaim_exact(old));
                assert_eq!(records.snapshot_ref(old).unwrap().slot_pins, 1);
                unsafe { slot.flush(records) };
            })
            .join()
            .unwrap();
    });
    assert_eq!(query.pool().residual_bytes(), 0);
    assert_eq!(snapshot().pending_reclaim, 1);
    assert!(records.reclaim_exact(old));
    assert_eq!(snapshot().pending_reclaim, 0);
    let next = open().unwrap();
    assert_eq!(next.record_ref().index, old.index);
    assert_ne!(next.record_ref().generation, old.generation);
    assert!(records.resolve(old).is_none());
    drop((next, task, service));
    records.reclaim(32);
    assert_eq!(snapshot().active, 0);
    assert_eq!(snapshot().residual_retained, 0);
    assert_eq!(records.region_snapshot(RecordRegion::Observation).active, 0);
}
