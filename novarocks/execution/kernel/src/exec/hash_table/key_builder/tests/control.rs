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

use super::super::*;
use arrow::array::{Int64Builder, ListBuilder};
use std::cell::Cell;

fn one_large_nested_row() -> ArrayRef {
    let mut outer = ListBuilder::new(ListBuilder::new(Int64Builder::new()));
    for value in 0..4096 {
        outer.values().values().append_value(value);
    }
    outer.values().append(true);
    outer.append(true);
    let array = Arc::new(outer.finish()) as ArrayRef;
    assert_eq!(array.len(), 1);
    assert!(matches!(array.data_type(), DataType::List(item)
        if matches!(item.data_type(), DataType::List(child) if child.data_type() == &DataType::Int64)));
    array
}

fn original_stop() -> ExecutionFailure {
    novarocks_functions::KernelFailure::Operational(novarocks_functions::KernelDiagnostic::new(
        "canonical nested original stop",
    ))
    .into()
}

#[test]
fn one_nested_row_observes_original_stop_during_recursive_sizing() {
    let array = one_large_nested_row();
    let calls = Cell::new(0usize);
    let original = original_stop();
    let checkpoint = || {
        calls.set(calls.get() + 1);
        if calls.get() == 2 {
            Err(original.clone())
        } else {
            Ok(())
        }
    };
    let mut work = ObservedCanonicalKeyWork::new(&checkpoint);
    let failure = encoded_group_key_non_null_len_with(&array, 0, &mut work).unwrap_err();
    assert_eq!(failure, original);
    assert_eq!(
        calls.get(),
        2,
        "the stop is observed before completing one row"
    );
}

#[test]
fn one_nested_row_hash_observes_stop_inside_its_encoder_length_walk() {
    let array = one_large_nested_row();
    let calls = Cell::new(0usize);
    let original = original_stop();
    let failure = canonical_group_key_fnv_hash_observed(&array, 0, &|| {
        calls.set(calls.get() + 1);
        if calls.get() == 3 {
            Err(original.clone())
        } else {
            Ok(())
        }
    })
    .unwrap_err();
    assert_eq!(failure, original);
    assert_eq!(calls.get(), 3);
}

struct MeasuringSink<'a> {
    output: Vec<u8>,
    since_checkpoint: &'a Cell<usize>,
    largest_write: &'a Cell<usize>,
}
impl KeyByteSink for MeasuringSink<'_> {
    fn push_byte(&mut self, value: u8) -> ExecutionResult<()> {
        self.extend_bytes(&[value])
    }
    fn extend_bytes(&mut self, value: &[u8]) -> ExecutionResult<()> {
        self.largest_write
            .set(self.largest_write.get().max(value.len()));
        self.since_checkpoint
            .set(self.since_checkpoint.get() + value.len());
        self.output.extend_from_slice(value);
        Ok(())
    }
}

#[test]
fn encoding_has_an_observable_stop_after_output_started_before_nested_child_finishes() {
    let array = one_large_nested_row();
    let written = Cell::new(0usize);
    let largest = Cell::new(0usize);
    let original = original_stop();
    let mut sink = MeasuringSink {
        output: Vec::new(),
        since_checkpoint: &written,
        largest_write: &largest,
    };
    let checkpoint = || {
        if written.get() > 0 {
            Err(original.clone())
        } else {
            Ok(())
        }
    };
    let mut work = ObservedCanonicalKeyWork::new(&checkpoint);
    let failure =
        encode_group_key_non_null_value_with(&array, 0, &mut sink, &mut work).unwrap_err();
    assert_eq!(failure, original);
    assert!(!sink.output.is_empty());
    assert!(
        sink.output.len() < 4096,
        "control interrupts nested sizing within the encoder"
    );
}

#[test]
fn observed_author_preserves_nested_bytes_and_hash_and_chunks_wide_bytes() {
    for array in [
        one_large_nested_row(),
        Arc::new(StringArray::from(vec!["x".repeat(200_000)])) as ArrayRef,
    ] {
        let expected = encode_group_key_row(&array, 0).unwrap().unwrap();
        let since = Cell::new(0usize);
        let largest = Cell::new(0usize);
        let mut sink = MeasuringSink {
            output: Vec::new(),
            since_checkpoint: &since,
            largest_write: &largest,
        };
        let checkpoint = || {
            assert!(
                since.get() <= 64 * 1024,
                "actual canonical bytes between checkpoints"
            );
            since.set(0);
            Ok(())
        };
        let mut work = ObservedCanonicalKeyWork::new(&checkpoint);
        encode_group_key_non_null_value_with(&array, 0, &mut sink, &mut work).unwrap();
        checkpoint().unwrap();
        assert_eq!(sink.output, expected);
        assert!(largest.get() <= 64 * 1024);
        assert_eq!(
            canonical_group_key_fnv_hash_observed(&array, 0, &|| Ok(())).unwrap(),
            canonical_group_key_fnv_hash(&array, 0).unwrap()
        );
    }
}
