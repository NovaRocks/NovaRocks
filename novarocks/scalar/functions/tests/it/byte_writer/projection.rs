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

use super::{
    Arc, Array, ArrayRef, Control, CountingAllocator, KernelFailure, StringArray, StringViewArray,
};
use allocator_api2::alloc::Global;
use novarocks_functions::{AggregateStateAllocator, selected_copy::selected_utf8_offsets_as_view};
use novarocks_value_arrays::{ByteLayout, build::ValueBuilder};

#[test]
fn one_utf8_dictionary_buffer_needs_one_borrowed_region() {
    let text = "one long UTF-8 dictionary value 雪";
    let bottom = StringArray::from(vec![Some("outside"), Some(text), None, Some("ok")]).slice(1, 3);
    let address = bottom.value(0).as_ptr();
    let source: ArrayRef = Arc::new(bottom);
    let count = 8192;
    let planned = |adopted| {
        ValueBuilder::<Global>::planned_layouts(ByteLayout::Utf8View, count, 0, adopted)
            .unwrap()
            .iter()
            .map(|layout| layout.size())
            .sum::<usize>()
    };
    // Leave room for Arrow owners and wrappers but exclude the old per-row
    // region reservation. Descriptor and validity storage still scale with rows.
    let limit = planned(1) + (planned(count) - planned(1)) / 2;
    let host = Arc::new(CountingAllocator::new(limit));
    let allocator: Arc<dyn AggregateStateAllocator> = host.clone();
    let rows = std::iter::repeat_n(0, count);
    let output =
        selected_utf8_offsets_as_view(&source, rows.clone(), Some(&allocator), &Control).unwrap();
    let strings = output.as_any().downcast_ref::<StringViewArray>().unwrap();
    assert_eq!(strings.len(), count);
    assert_eq!(
        strings
            .data_buffers()
            .iter()
            .filter(|b| !b.is_empty())
            .count(),
        1
    );
    for row in 0..count {
        assert_eq!(strings.value(row).as_ptr(), address);
    }
    assert!(host.outstanding() >= count * size_of::<u128>());
    let alias = output.slice(count - 1, 1);
    drop(output);
    assert!(host.outstanding() > 0);
    drop(alias);
    assert_eq!(host.outstanding(), 0);
    let (reserved, refunded) = host.reservation_totals();
    assert_eq!(reserved, refunded);
    assert!(reserved < planned(count));

    let denied = Arc::new(CountingAllocator::new(count * size_of::<u128>() - 1));
    let allocator: Arc<dyn AggregateStateAllocator> = denied.clone();
    assert!(matches!(
        selected_utf8_offsets_as_view(&source, rows, Some(&allocator), &Control),
        Err(KernelFailure::ResourceExhausted)
    ));
    assert_eq!(denied.outstanding(), 0);
}

#[test]
fn empty_and_inline_selections_do_not_require_a_long_value() {
    let source: ArrayRef = Arc::new(StringArray::from(vec![Some("ok"), None]));
    for indices in [vec![], vec![1, 0, 1, 0]] {
        let values =
            selected_utf8_offsets_as_view(&source, indices.iter().copied(), None, &Control)
                .unwrap();
        let output = values.as_any().downcast_ref::<StringViewArray>().unwrap();
        assert_eq!(
            output.iter().collect::<Vec<_>>(),
            indices
                .iter()
                .map(|&i| (i == 0).then_some("ok"))
                .collect::<Vec<_>>()
        );
    }
}
