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
