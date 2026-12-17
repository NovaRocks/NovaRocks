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
#[test]
fn result_window_and_real_backing_have_independent_lifetimes() {
    use novarocks_memory::{AttemptMemoryLimit, ExternalRef, LocalMemoryManager, MemoryConsumer};

    const MIB: u64 = 1 << 20;
    let manager = LocalMemoryManager::for_worker(64 * MIB, 0, 32 * MIB).unwrap();
    let pool = manager.pool().unwrap();
    let query = manager.open_query(ExternalRef::new(725, 1), None).unwrap();
    let scope = query
        .open_memory_context(
            &Arc::new(AttemptMemoryLimit::new()),
            MemoryConsumer::Named("RootResult"),
        )
        .unwrap();
    let key = ResultBufferKey::Task(test_task_identity(725));
    let cap = NonZeroUsize::new((24 * MIB) as usize).unwrap();
    let budget = ResultRetainedBudget::new(cap);
    let mut credit = granted_result_credit(
        budget
            .try_reserve(key, cap.get(), (20 * MIB) as usize)
            .unwrap_or_else(|_| panic!("original result window must admit 20 MiB")),
    );
    assert_eq!(query.accounted_bytes(), 0);
    assert_eq!(pool.accounted_bytes(), 0);
    assert_eq!(budget.retained_bytes_for_test(), (20 * MIB) as usize);

    use novarocks_memory::attribution::{ATTRIBUTION_TOKEN_BYTES, AttributingAllocator};
    use std::alloc::{GlobalAlloc, Layout, System};
    let allocator = AttributingAllocator::new(System);
    let layout = Layout::from_size_align((20 * MIB) as usize - ATTRIBUTION_TOKEN_BYTES, 8).unwrap();
    // SAFETY: this block is nonzero and deallocated once with the same allocator and layout.
    let block = scope.run(|| unsafe { allocator.alloc(layout) }).unwrap();
    assert!(!block.is_null());
    assert_eq!(query.accounted_bytes(), (20 * MIB) as i64);
    credit.shrink_to((12 * MIB) as usize).unwrap();
    assert_eq!(pool.accounted_bytes(), (20 * MIB) as i64);
    assert_eq!(budget.retained_bytes_for_test(), (12 * MIB) as usize);
    drop(credit);
    assert_eq!(budget.retained_bytes_for_test(), 0);
    assert_eq!(pool.accounted_bytes(), (20 * MIB) as i64);
    drop(scope);
    drop(query);
    assert_eq!(manager.live_queries(), 0);
    assert_eq!(pool.residual_bytes(), (20 * MIB) as i64);
    unsafe { allocator.dealloc(block, layout) };
    assert_eq!(pool.accounted_bytes(), 0);
    assert_eq!(pool.residual_bytes(), 0);
}
