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

//! Inspect the private mapping table and its original reservation on a refused replacement.

use super::super::ObservedControl;
use super::*;
use novarocks_functions::testkit::{CallbackControl, CountingAllocator};
use std::sync::atomic::AtomicBool;

#[test]
fn mapped_dictionary_growth_charges_requested_entries_and_preserves_the_old_table() {
    let block = size_of::<(usize, usize)>();
    let counter = Arc::new(CountingAllocator::new(block));
    let allocator: Arc<dyn AggregateStateAllocator> = counter.clone();
    let control = ObservedControl {
        original: &CallbackControl::new(KernelFailure::Cancelled, 0),
        refused: AtomicBool::new(false),
        operation_aborted: AtomicBool::new(false),
    };
    let mut work: Work<'_, '_> = Work {
        control: &control,
        pending: 0,
        scalar_host: None,
    };
    let mut map = ScopedMap::<usize, usize>::new();
    map.insert(0, 1, Some(&allocator), &mut work).unwrap();
    let available = map.entries.capacity();
    for key in 1..available {
        map.insert(key, key + 1, Some(&allocator), &mut work)
            .unwrap();
    }
    assert_eq!(counter.reservation_totals(), (block, 0));
    assert_eq!(
        map.insert(available, 0, Some(&allocator), &mut work),
        Err(KernelFailure::ResourceExhausted)
    );
    assert_eq!(map.entries.len(), available);
    assert_eq!(map.get(&available), None);
    for key in 0..available {
        assert_eq!(map.get(&key), Some(&(key + 1)));
    }
    assert_eq!(counter.outstanding(), block);
    drop(map);
    assert_eq!(counter.reservation_totals(), (block, block));
    assert_eq!(counter.outstanding(), 0);
}
