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

use std::num::NonZeroUsize;
use std::sync::Arc;

use arrow::array::{Int64Array, StringArray};
use arrow::datatypes::Field;

use super::*;

fn sizing(types: &[DataType], bytes: u64) -> BatchSizing {
    let schema = Schema::new(
        types
            .iter()
            .enumerate()
            .map(|(i, ty)| Field::new(i.to_string(), ty.clone(), true))
            .collect::<Vec<_>>(),
    );
    BatchSizing::new(
        &schema,
        ReaderSizing {
            max_read_rows: NonZeroUsize::new(8192).unwrap(),
            max_read_bytes: bytes,
        },
    )
}

#[test]
fn fixed_columns_share_the_byte_target_and_always_progress() {
    let fields = [DataType::Boolean, DataType::Int64];
    assert_eq!(sizing(&fields, 24).rows(), 2);
    assert_eq!(sizing(&fields, 0).rows(), 1);
    assert_eq!(sizing(&fields, u64::MAX).rows(), 8192);
}

#[test]
fn variable_columns_grow_together_then_follow_the_widest_observation() {
    let fields = [DataType::Utf8, DataType::Int64];
    let mut batches = sizing(&fields, 40);
    assert_eq!(batches.rows(), 1);
    let narrow: [ArrayRef; 2] = [
        Arc::new(StringArray::from(vec!["a"])),
        Arc::new(Int64Array::from(vec![1])),
    ];
    batches.observe(&narrow, 1);
    assert_eq!(batches.rows(), 2);
    batches.observe(
        &[
            Arc::new(StringArray::from(vec!["a very long value"; 2])),
            Arc::new(Int64Array::from(vec![2, 3])),
        ],
        2,
    );
    assert_eq!(batches.rows(), 1);
    batches.observe(&narrow, 1);
    assert_eq!(batches.rows(), 1);
    let mut tiny = sizing(&fields, 0);
    tiny.observe(&narrow, 1);
    assert_eq!(tiny.rows(), 1);
}

#[test]
fn dictionary_expansion_obeys_arrow_offset_width_even_for_a_large_byte_target() {
    let mut batches = sizing(&[DataType::Utf8], u64::MAX);
    let text = "x".repeat(256 * 1024);
    batches.observe(&[Arc::new(StringArray::from(vec![text]))], 1);
    assert_eq!(batches.limit, 8191);
}
