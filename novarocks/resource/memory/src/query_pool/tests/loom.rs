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

use crate::{
    AttemptMemoryLimit, ExternalRef, LocalMemoryManager, MemoryConsumer,
    lane::{RecordStorePin, UNATTRIBUTED_RECORDS},
    sync::Arc,
};

#[test]
fn competing_growth_returns_the_losing_pool_credit_once() {
    let mut model = loom::model::Builder::new();
    model.preemption_bound = Some(2);
    model.check(|| {
        let manager = LocalMemoryManager::for_worker(1024, 0, 512).unwrap();
        let query = manager.open_query(ExternalRef::new(11, 12), None).unwrap();
        let store = RecordStorePin::owned(UNATTRIBUTED_RECORDS + 32);
        let task = query
            .open_context(
                &store,
                &Arc::new(AttemptMemoryLimit::new()),
                MemoryConsumer::Stage(1),
                None,
            )
            .unwrap();
        let mut first = task.growth();
        let mut second = task.growth();
        let concurrent = loom::thread::spawn(move || {
            let accepted = first.try_set_bytes(512).unwrap();
            (first, accepted)
        });
        let accepted = second.try_set_bytes(512).unwrap();
        let (first, other) = concurrent.join().unwrap();
        assert_ne!(accepted, other);
        assert_eq!(query.accounted_bytes(), 512);
        assert_eq!(query.pool().accounted_bytes(), 512);
        assert_eq!(query.outstanding_growth_bytes(), 512);
        assert_eq!(query.pool().outstanding_growth_bytes(), 512);
        drop((first, second));
        assert_eq!(query.accounted_bytes(), 0);
        assert_eq!(query.pool().accounted_bytes(), 0);
        assert_eq!(query.pool().outstanding_growth_bytes(), 0);
        assert_eq!(query.outstanding_growth_bytes(), 0);
    });
}

#[test]
fn observation_racing_close_does_not_pin_the_owner_or_lose_a_remote_release() {
    use crate::lane::SlotCore;
    let mut model = loom::model::Builder::new();
    model.preemption_bound = Some(2);
    model.check(|| {
        let manager = LocalMemoryManager::for_worker(1024, 0, 512).unwrap();
        let query = manager.open_query(ExternalRef::new(91, 2), None).unwrap();
        let store = RecordStorePin::owned(UNATTRIBUTED_RECORDS + 4);
        let scope = query
            .open_context(
                &store,
                &Arc::new(AttemptMemoryLimit::new()),
                MemoryConsumer::Stage(1),
                None,
            )
            .unwrap();
        let record = scope.record_ref();
        let observation = scope.observe();
        // SAFETY: the only publication precedes handing the unique
        // release to the other thread. It pins this exact generation.
        unsafe { SlotCore::direct(store.store(), record, 128, 0, 1) };
        let other = store.clone();
        let release = loom::thread::spawn(move || {
            unsafe { SlotCore::direct(other.store(), record, -128, 0, -1) };
        });
        drop(scope);
        assert_eq!(observation.peak_bytes(), 128);
        assert_eq!(query.accounted_bytes(), 0);
        release.join().unwrap();
        assert_eq!(query.pool().accounted_bytes(), 0);
        assert_eq!(query.pool().residual_bytes(), 0);
        assert!(store.store().reclaim_exact(record));
        assert!(store.store().resolve(record).is_none());
        assert_eq!(observation.peak_bytes(), 128);
    });
}

// The model observes the publication order independently of the socket:
// once a registration sees a newer version it must also see the last byte.
#[test]
fn last_refund_or_expansion_publishes_available_bytes_before_the_version() {
    for expansion in [true, false] {
        loom::model(move || {
            let manager = LocalMemoryManager::for_worker(1024, 0, 1024).unwrap();
            let pool = manager.pool_handle().unwrap();
            pool.publish_capacity_bytes(512);
            pool.report(512);
            let version = pool.decrease_version();
            let writer = pool.clone();
            let publication = loom::thread::spawn(move || {
                if expansion {
                    writer.publish_capacity_bytes(513);
                } else {
                    writer.report(-1);
                }
            });
            let _ticket = pool.register_decrease_wait();
            if pool.decrease_version() != version {
                assert!(!pool.is_full());
            }
            publication.join().unwrap();
            assert_ne!(pool.decrease_version(), version);
            assert!(!pool.is_full());
            assert_eq!(pool.accounted_bytes(), if expansion { 512 } else { 511 });
        });
    }
}

// A previous signal may reach the receiver just as a child refund restores
// the Task guarantee. A cleared hint must have reached one of the two drains.
#[test]
fn old_signal_racing_child_refund_cannot_consume_the_last_hint_unseen() {
    const MIB: u64 = 1024 * 1024;
    let mut model = loom::model::Builder::new();
    model.preemption_bound = Some(2);
    model.check(|| {
        let manager = LocalMemoryManager::for_worker(2 * MIB, 0, 2 * MIB).unwrap();
        let pool = manager.pool().unwrap();
        pool.publish_capacity_bytes(MIB / 2);
        let query = manager.open_query(ExternalRef::new(19, 20), None).unwrap();
        let store = RecordStorePin::owned(UNATTRIBUTED_RECORDS + 8);
        let task = query
            .open_context(
                &store,
                &Arc::new(AttemptMemoryLimit::new()),
                MemoryConsumer::Stage(1),
                None,
            )
            .unwrap();
        let observation = task.observe();
        let mut growth = task.open_child("Aggregation").unwrap().growth();
        growth.set_bytes(5 * MIB / 4 + 1).unwrap();
        let _ticket = pool.register_decrease_wait();
        growth.set_bytes(5 * MIB / 4).unwrap();
        let old_version = pool.decrease_version();
        let publisher = loom::thread::spawn(move || {
            growth.set_bytes(3 * MIB / 4).unwrap();
            growth
        });
        let drain = || pool.take_task_guarantee_hints() && observation.take_guarantee_hint();
        let version = pool.decrease_version();
        let first = drain();
        if version != old_version {
            assert!(first);
            assert_eq!(pool.accounted_bytes(), 3 * MIB as i64 / 4);
        }
        if first {
            assert_eq!(task.accounted_bytes(), 3 * MIB as i64 / 4);
        }
        let growth = publisher.join().unwrap();
        assert_ne!(pool.decrease_version(), old_version);
        assert_ne!(first, drain());
        assert!(pool.is_full());
        drop(growth);
        assert_eq!(pool.accounted_bytes(), 0);
    });
}
