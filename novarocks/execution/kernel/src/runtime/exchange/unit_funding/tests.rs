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
use std::ptr::NonNull;
use std::sync::Arc;

struct AttributedBlock {
    allocator: Arc<AttributingAllocator<System>>,
    pointer: NonNull<u8>,
    layout: Layout,
    length: usize,
}

// SAFETY: the initialized block is exclusively owned and immutable while any
// Bytes alias exists. Its original allocator accepts cross-thread frees.
unsafe impl Send for AttributedBlock {}

impl Deref for AttributedBlock {
    type Target = [u8];
    fn deref(&self) -> &[u8] {
        // SAFETY: allocate initialized exactly layout.size() bytes.
        unsafe { std::slice::from_raw_parts(self.pointer.as_ptr(), self.length) }
    }
}

impl Drop for AttributedBlock {
    fn drop(&mut self) {
        // SAFETY: this is the unique custodian of this allocation.
        unsafe { self.allocator.dealloc(self.pointer.as_ptr(), self.layout) };
    }
}

#[test]
fn independently_owned_wire_backings_refund_on_each_final_arrow_slice() {
    let manager = LocalMemoryManager::for_worker(65_536, 0, 16_384).unwrap();
    let query = manager.open_query(ExternalRef::new(18, 3), None).unwrap();
    let scope = query
        .open_memory_scope(
            &Arc::new(AttemptMemoryLimit::new()),
            MemoryConsumer::Stage(1),
        )
        .unwrap();
    let creation = crate::runtime::task::exchange::test_receiver_creation_factory();
    let chunk = crate::exec::chunk::typed_fixture::columns(&[], &[], &[], vec![], 1);
    let recipe =
        super::super::prepare_recipe(&chunk.chunk_schema_ref(), &[], creation.as_ref()).unwrap();
    let first = AlignedWireFunding::request(&scope, &recipe, 600).unwrap();
    let second = AlignedWireFunding::request(&scope, &recipe, 700).unwrap();
    let first_physical = first.layout.physical_bytes as u64;
    let second_physical = second.layout.physical_bytes as u64;
    let exact = (first_physical + second_physical) as i64;
    assert_eq!(query.accounted_bytes(), exact);
    let allocator = Arc::new(AttributingAllocator::new(System));
    let redeem = |funding: AlignedWireFunding, byte| {
        let wire = funding.layout;
        scope
            .run(|| {
                funding.spend(|settlement| {
                    // Use the same real attribution hook explicitly. The
                    // kernel's unit test binary does not install it globally.
                    let layout =
                        Layout::from_size_align(wire.capacity, UNIT_IPC_ALIGNMENT).unwrap();
                    // SAFETY: layout is aligned and has a positive size.
                    let raw = NonNull::new(unsafe { allocator.alloc(layout) }).unwrap();
                    // SAFETY: raw points to the newly allocated extent.
                    unsafe { raw.as_ptr().write_bytes(byte, layout.size()) };
                    let allocation = AttributedBlock {
                        allocator: allocator.clone(),
                        pointer: raw,
                        layout,
                        length: wire.prefix + wire.wire_bytes,
                    };
                    Ok(AlignedExchangeUnit::own(
                        allocation,
                        wire.prefix,
                        Some(settlement),
                    ))
                })
            })
            .unwrap()
            .unwrap()
    };
    let first = redeem(first, 17);
    let second = redeem(second, 31);
    assert_eq!(query.accounted_bytes(), exact);
    let a = first.buffer().slice_with_length(61, 25);
    let b = second.buffer().slice_with_length(83, 51);
    drop(first);
    drop(second);
    let pool = manager.pool().unwrap();
    assert_eq!(pool.accounted_bytes(), exact);
    assert_eq!(a.as_slice(), &[17; 25]);
    drop(a);
    assert_eq!(query.accounted_bytes(), second_physical as i64);
    assert_eq!(b.as_slice(), &[31; 51]);
    std::thread::spawn(move || drop(b)).join().unwrap();
    assert_eq!(query.accounted_bytes(), 0);
    assert_eq!(pool.accounted_bytes(), 0);
    assert_eq!(allocator.snapshot().live_bytes, 0);
}

#[test]
fn exchange_refusal_leaves_the_original_query_and_pool_charge_intact() {
    use novarocks_failure_types::memory_reason;
    let manager = LocalMemoryManager::for_worker(65_536, 0, 12_288).unwrap();
    let query = manager.open_query(ExternalRef::new(18, 5), None).unwrap();
    let scope = query
        .open_memory_scope(
            &Arc::new(AttemptMemoryLimit::new()),
            MemoryConsumer::Stage(1),
        )
        .unwrap();
    let original = scope.try_prepaid(9_216).unwrap();
    let Err(ExchangeFundingUnavailable::PooledRefused(refusal)) = request(&scope, 4_096) else {
        panic!("the exchange request must honor the original query limit");
    };
    assert_eq!(
        refusal.failure_fact().reason(),
        memory_reason::EXCEEDED_LOCAL_MEMORY_LIMIT
    );
    let pool = manager.pool().unwrap();
    assert_eq!(query.accounted_bytes(), 9_216);
    assert_eq!(pool.accounted_bytes(), 9_216);
    drop(original);
    assert_eq!(query.accounted_bytes(), 0);
    assert_eq!(pool.accounted_bytes(), 0);
}
