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

use arrow_array::{Array, FixedSizeBinaryArray};
use arrow_schema::DataType;
use novarocks_functions::selected_copy::{CopyConstructionError, CopyError};
use novarocks_functions::testkit::selected_copy::{Control, attempt, copied, source};
use std::{cell::Cell, sync::Arc};

#[test]
fn fixed_copy_preserves_selected_order_hidden_null_bytes_and_detaches_source() {
    let original = source(
        3,
        b"aaaxxxcccddd".to_vec(),
        Some(vec![true, false, true, true]),
    );
    let sliced = original.slice(1, 3);
    let other = source(3, b"EEEFFF".to_vec(), None);
    let original_weak = Arc::downgrade(&original);
    let sliced_weak = Arc::downgrade(&sliced);
    let other_weak = Arc::downgrade(&other);
    let pointer = sliced
        .as_any()
        .downcast_ref::<FixedSizeBinaryArray>()
        .unwrap()
        .values()
        .as_ptr();
    let sources = vec![sliced, other];
    let output = copied(&sources, &[(0, 2), (1, 0), (0, 0), (0, 1), (1, 0)]);
    let array = output
        .as_any()
        .downcast_ref::<FixedSizeBinaryArray>()
        .unwrap();
    assert_eq!(array.value_length(), 3);
    assert_eq!(array.len(), 5);
    assert_ne!(array.values().as_ptr(), pointer);
    assert_eq!(array.value_data(), b"dddEEExxxcccEEE");
    assert_eq!(
        (0..5).map(|i| array.is_valid(i)).collect::<Vec<_>>(),
        [true, true, false, true, true]
    );
    let alias = output.slice(1, 3);
    drop(output);
    drop(sources);
    drop(original);
    assert!(original_weak.upgrade().is_none());
    assert!(sliced_weak.upgrade().is_none());
    assert!(other_weak.upgrade().is_none());
    let array = alias
        .as_any()
        .downcast_ref::<FixedSizeBinaryArray>()
        .unwrap();
    assert_eq!(array.len(), 3);
    assert_eq!(array.value(0), b"EEE");
    assert!(array.is_null(1));
    assert_eq!(array.value(1), b"xxx");
    assert_eq!(array.value(2), b"ccc");
}

#[test]
fn zero_width_copy_keeps_row_count_nulls_repetitions_and_empty_selection() {
    for validity in [vec![true, true, true], vec![true, false, true]] {
        let sources = vec![source(0, vec![], Some(validity.clone()))];
        let output = copied(&sources, &[(0, 2), (0, 1), (0, 2), (0, 0), (0, 1)]);
        let array = output
            .as_any()
            .downcast_ref::<FixedSizeBinaryArray>()
            .unwrap();
        assert_eq!(array.len(), 5);
        assert_eq!(array.value_length(), 0);
        assert!(array.values().is_empty());
        assert_eq!(
            (0..5).map(|i| array.is_valid(i)).collect::<Vec<_>>(),
            [
                validity[2],
                validity[1],
                validity[2],
                validity[0],
                validity[1]
            ]
        );
        let empty = copied(&sources, &[]);
        assert_eq!(empty.len(), 0);
        assert_eq!(empty.data_type(), &DataType::FixedSizeBinary(0));
    }
}

#[derive(Debug, Eq, PartialEq)]
struct Refusal(usize);
#[test]
fn fixed_copy_preserves_every_original_creator_refusal_and_never_finishes_after_it() {
    let sources = vec![source(3, b"aaabbb".to_vec(), Some(vec![false, true]))];
    let choices = [(0, 0), (0, 1), (0, 0)];
    let events = Cell::new(0);
    let mut request = |_| {
        events.set(events.get() + 1);
        Ok::<_, Refusal>(())
    };
    let mut opaque = |_| {
        events.set(events.get() + 1);
        Ok::<_, Refusal>(())
    };
    attempt(
        &sources,
        &choices,
        &Control::new(None),
        &mut request,
        &mut opaque,
    )
    .unwrap();
    let total = events.get();
    assert!(total > 0);
    for refuse_at in 1..=total {
        let calls = Cell::new(0);
        let event = || {
            let ordinal = calls.get() + 1;
            calls.set(ordinal);
            if ordinal == refuse_at {
                Err(Refusal(ordinal))
            } else {
                Ok(())
            }
        };
        let result = attempt(
            &sources,
            &choices,
            &Control::new(None),
            &mut |_| event(),
            &mut |_| event(),
        );
        assert!(
            matches!(result, Err(CopyConstructionError::Creator(Refusal(actual))) if actual == refuse_at)
        );
        assert_eq!(calls.get(), refuse_at);
    }
}

#[test]
fn fixed_copy_rejects_invalid_selection_before_destination_allocation() {
    let sources = vec![source(3, b"aaa".to_vec(), None)];
    for choices in [vec![(1, 0)], vec![(0, 1)]] {
        let requests = Cell::new(0);
        let result = attempt(
            &sources,
            &choices,
            &Control::new(None),
            &mut |_| {
                requests.set(requests.get() + 1);
                Ok::<_, ()>(())
            },
            &mut |_| {
                requests.set(requests.get() + 1);
                Ok(())
            },
        );
        assert!(matches!(
            result,
            Err(CopyConstructionError::Copy(CopyError::Invalid(_)))
        ));
        assert_eq!(requests.get(), 0);
    }
}
