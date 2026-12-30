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

//! The helper is private to the crate. Expected sizes are written out by hand
//! from row counts, value lengths and carrier widths.

use std::sync::Arc;

use arrow::array::{
    Array, ArrayRef, DictionaryArray, Int8Array, Int64Array, ListArray, MapArray, StringArray,
    StringViewArray, StructArray,
};
use arrow::buffer::OffsetBuffer;
use arrow::compute::filter;
use arrow::datatypes::{DataType, Field, Fields, Int8Type};

use crate::exec::chunk::value_bytes;

fn bytes(column: ArrayRef) -> u64 {
    let rows = column.len();
    value_bytes(&[column], 0..rows)
}

#[test]
fn slices_count_their_own_rows_and_values() {
    let numbers: ArrayRef = Arc::new(Int64Array::from_iter_values(0..1000));
    let words: ArrayRef = Arc::new(StringArray::from(vec!["a", "bcd", "", "efghi"]));
    assert_eq!(bytes(numbers.clone()), 8000);
    assert_eq!(bytes(numbers.slice(10, 3)), 24);
    assert_eq!(bytes(words.clone()), 9);
    assert_eq!(bytes(words.slice(1, 2)), 3);
    assert_eq!(value_bytes(&[numbers, words], 1..4), 24 + 8);
    assert_eq!(value_bytes(&[], 0..7), 0);
}

#[test]
fn view_rows_count_descriptors_and_only_their_external_values() {
    let long = "x".repeat(20);
    let two: ArrayRef = Arc::new(StringViewArray::from(vec!["abc", &long]));
    assert_eq!(bytes(two), 52);

    // Four batches share one data page. Together they equal the whole.
    let page: ArrayRef = Arc::new(StringViewArray::from_iter_values(
        (0..8).map(|row| "y".repeat(20 + row)),
    ));
    let whole = bytes(page.clone());
    assert_eq!(whole, 8 * 16 + (20..28).sum::<u64>());
    let parts = (0..4)
        .map(|part| bytes(page.slice(part * 2, 2)))
        .sum::<u64>();
    assert_eq!(parts, whole);
    let kept = filter(
        &page,
        &arrow::array::BooleanArray::from_iter((0..8).map(|row| Some(row == 5))),
    )
    .unwrap();
    assert_eq!(bytes(kept), 16 + 25);
}

#[test]
fn dictionaries_use_the_average_entry_and_round_once() {
    // Two entries of 1 and 4 bytes: 2.5 on average.
    let column: ArrayRef = Arc::new(
        DictionaryArray::<Int8Type>::try_new(
            Int8Array::from(vec![Some(0), Some(0), None, Some(1), Some(0)]),
            Arc::new(StringArray::from(vec!["a", "bcde"])),
        )
        .unwrap(),
    );
    assert_eq!(bytes(column.clone()), 5 + 12);
    assert_eq!(bytes(column.slice(0, 1)), 1 + 2);
    let empty: ArrayRef = Arc::new(
        DictionaryArray::<Int8Type>::try_new(
            Int8Array::from(vec![None, None]),
            Arc::new(StringArray::from(Vec::<&str>::new())),
        )
        .unwrap(),
    );
    assert_eq!(bytes(empty), 2);
}

#[test]
fn nested_values_follow_the_selected_children() {
    let item = Arc::new(Field::new("item", DataType::Int64, true));
    let list: ArrayRef = Arc::new(ListArray::new(
        item,
        OffsetBuffer::from_lengths([1, 0, 3]),
        Arc::new(Int64Array::from_iter_values(0..4)),
        None,
    ));
    assert_eq!(bytes(list.clone()), 32);
    assert_eq!(bytes(list.slice(1, 2)), 24);

    let entries = StructArray::new(
        Fields::from(vec![
            Field::new("key", DataType::Utf8, false),
            Field::new("value", DataType::Int64, true),
        ]),
        vec![
            Arc::new(StringArray::from(vec!["a", "bb", "ccc"])),
            Arc::new(Int64Array::from(vec![1, 2, 3])),
        ],
        None,
    );
    assert_eq!(bytes(Arc::new(entries.slice(1, 2))), 5 + 16);
    let map: ArrayRef = Arc::new(MapArray::new(
        Arc::new(Field::new("entries", entries.data_type().clone(), false)),
        OffsetBuffer::from_lengths([2, 1]),
        entries,
        None,
        false,
    ));
    assert_eq!(bytes(map.clone()), 6 + 24);
    assert_eq!(bytes(map.slice(1, 1)), 3 + 8);
}
