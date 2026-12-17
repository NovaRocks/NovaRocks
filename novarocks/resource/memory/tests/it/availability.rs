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

use std::{
    alloc::{GlobalAlloc, Layout, System},
    time::Duration,
};

use novarocks_memory::{ExternalRef, attribution::AttributingAllocator};

#[test]
fn consumed_growth_survives_scope_close_and_its_last_free_signals() {
    use novarocks_memory::{
        AttemptMemoryLimit, LocalMemoryManager, MemoryConsumer,
        attribution::ATTRIBUTION_TOKEN_BYTES,
    };
    use std::sync::Arc;

    let manager = LocalMemoryManager::for_worker(4096, 1024, 2048).unwrap();
    let pool = manager.pool().unwrap();
    let query = manager.open_query(ExternalRef::new(1, 1), None).unwrap();
    let scope = query
        .open_memory_context(
            &Arc::new(AttemptMemoryLimit::new()),
            MemoryConsumer::Stage(1),
        )
        .unwrap();
    let domain = scope.open_child("KernelBacking").unwrap();
    let allocator = AttributingAllocator::new(System);
    let layout = Layout::from_size_align(600, 8).unwrap();
    let live = (layout.size() + ATTRIBUTION_TOKEN_BYTES) as i64;

    let mut turn = domain.growth();
    turn.set_bytes(1024).unwrap();
    let block = turn.run(|| unsafe { allocator.alloc(layout) }).unwrap();
    assert!(!block.is_null());
    assert_eq!(turn.remaining_bytes(), 1024 - live as u64);
    assert_eq!(query.accounted_bytes(), 1024);
    assert_eq!(pool.accounted_bytes(), 1024);
    drop(turn);

    assert_eq!(domain.accounted_bytes(), live);
    assert_eq!(query.accounted_bytes(), live);
    drop(domain);
    assert_eq!(query.accounted_bytes(), 0);
    assert_eq!(pool.accounted_bytes(), live);
    assert_eq!(pool.residual_bytes(), live);

    let receiver = pool.take_decrease_receiver().unwrap();
    receiver
        .set_read_timeout(Some(Duration::from_secs(3)))
        .unwrap();
    let _waiting = pool.register_decrease_wait();
    let before = pool.decrease_version();
    // No memory context is bound. The tail still routes this exact physical
    // free to the residual right retained after the producer's exit.
    unsafe { allocator.dealloc(block, layout) };
    assert_eq!(receiver.recv(&mut [0]).unwrap(), 1);
    assert!(pool.decrease_version() > before);
    assert_eq!(pool.accounted_bytes(), 0);
    assert_eq!(pool.residual_bytes(), 0);
    assert_eq!(allocator.snapshot().live_bytes, 0);
}

#[test]
fn declined_optional_growth_neither_changes_original_balance_nor_marks_the_attempt() {
    use novarocks_memory::{AttemptMemoryLimit, LocalMemoryManager, MemoryConsumer};
    use std::sync::Arc;

    let manager = LocalMemoryManager::for_worker(4096, 512, 1024).unwrap();
    let pool = manager.pool().unwrap();
    let query = manager.open_query(ExternalRef::new(1, 2), None).unwrap();
    let attempt = Arc::new(AttemptMemoryLimit::new());
    let scope = query
        .open_memory_context(&attempt, MemoryConsumer::Stage(1))
        .unwrap();
    let mut original = scope.growth();
    original.set_bytes(750).unwrap();
    let mut turn = scope.growth();
    turn.set_bytes(100).unwrap();
    let before = pool.decrease_version();
    assert!(!turn.try_set_bytes(400).unwrap());
    assert_eq!(turn.remaining_bytes(), 100);
    assert_eq!(pool.outstanding_growth_bytes(), 850);
    // Rolling back the provisional pool increase also publishes a decrease.
    assert!(pool.decrease_version() > before);
    assert_eq!(pool.accounted_bytes(), 850);
    assert_eq!(query.accounted_bytes(), 850);
    assert_eq!(query.peak_bytes(), 850);
    assert_eq!(attempt.status(), novarocks_memory::MemoryLimitStatus::Open);

    drop(original);
    turn.set_bytes(400).unwrap();
    assert_eq!(pool.accounted_bytes(), 400);
    drop(turn);

    assert_eq!(pool.accounted_bytes(), 0);
}
