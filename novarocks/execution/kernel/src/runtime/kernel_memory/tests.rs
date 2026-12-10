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

use novarocks_memory::attribution::AttributingAllocator;
use std::alloc::{GlobalAlloc, Layout, System};
use std::ptr::NonNull;

fn layout() -> Layout {
    Layout::from_size_align(600, 8).unwrap()
}
fn allocate(a: &AttributingAllocator<System>) -> NonNull<u8> {
    // SAFETY: the genuine test allocator receives a valid nonzero layout.
    NonNull::new(unsafe { a.alloc(layout()) }).unwrap()
}
fn release(a: &AttributingAllocator<System>, p: NonNull<u8>) {
    // SAFETY: one real block returned by this allocator with this exact layout.
    unsafe { a.dealloc(p.as_ptr(), layout()) }
}

#[test]
fn funded_backing_uses_one_real_origin_and_returns_at_last_alias_exit() {
    use super::{KernelMemoryAdmission, request_pooled_operation};
    use novarocks_memory::{AttemptMemoryLimit, ExternalRef, LocalMemoryManager, MemoryConsumer};
    use novarocks_type_contract::ValueTypeStorageLifetime;
    use std::{rc::Rc, sync::Arc};

    struct Body<'a> {
        allocator: &'a AttributingAllocator<System>,
        block: NonNull<u8>,
        _funding: ValueTypeStorageLifetime,
    }
    impl Drop for Body<'_> {
        fn drop(&mut self) {
            release(self.allocator, self.block);
        }
    }

    let manager = LocalMemoryManager::for_worker(65_536, 0, 18_000).unwrap();
    let query = manager.open_query(ExternalRef::new(3, 11), None).unwrap();
    let scope = query
        .open_memory_scope(
            &Arc::new(AttemptMemoryLimit::new()),
            MemoryConsumer::Stage(1),
        )
        .unwrap();
    let KernelMemoryAdmission::Granted(ready) =
        request_pooled_operation(&scope, "KernelBacking", 608)
    else {
        panic!("the original query can fund this physical backing");
    };
    let settled = ready.backing_storage();
    let allocator = AttributingAllocator::new(System);
    let block = scope
        .run(|| ready.run(|| allocate(&allocator)))
        .unwrap()
        .unwrap();
    assert_eq!(query.accounted_bytes(), 608);
    drop(ready);

    let body = Rc::new(Body {
        allocator: &allocator,
        block,
        _funding: settled,
    });
    let alias = body.clone();
    drop(body);
    assert_eq!(query.accounted_bytes(), 608);
    assert_eq!(manager.pool().unwrap().accounted_bytes(), 608);
    drop(alias);
    assert_eq!(query.accounted_bytes(), 0);
    assert_eq!(manager.pool().unwrap().accounted_bytes(), 0);
    assert_eq!(allocator.snapshot().live_bytes, 0);
}
