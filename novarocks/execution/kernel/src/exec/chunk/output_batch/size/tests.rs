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

//! Observe pre-copy prefix selection and the physical dictionary output width.

use super::*;
use novarocks_connector_api::connector::ENGINE_OUTPUT_POLICY;

#[test]
fn a_large_value_cannot_overflow_a_preceding_prefix() {
    let policy = ENGINE_OUTPUT_POLICY;
    let mut prefix = OutputExtent::default();
    assert!(prefix.try_push(262_152, policy));
    assert!(!prefix.try_push(2_147_254_272, policy));
    assert_eq!((prefix.rows, prefix.bytes), (1, 262_152));
    let mut next = OutputExtent::default();
    assert!(next.try_push(2_147_254_272, policy));
    assert_eq!(next.push_repeated(0, 1, policy), 0);
    let mut exact = OutputExtent::default();
    let target = u128::from(policy.soft_target_new_column_bytes);
    assert!(exact.try_push(target - 8, policy));
    assert_eq!(exact.push_repeated(8, 2, policy), 1);
    assert_eq!(exact.bytes, target);
    assert!(!exact.try_push(1, policy));
    let mut empty = OutputExtent::default();
    assert_eq!(
        empty.push_repeated(0, usize::MAX, policy),
        policy.max_rows.get() as usize
    );
    assert!(!empty.try_push(0, policy));
}

#[test]
fn repeated_dictionary_value_charges_keys_or_expanded_values() {
    use arrow::array::{DictionaryArray, Int32Array, types::Int32Type};
    let control = novarocks_functions::testkit::EvaluationRecorder::new(false, None);
    let array: ArrayRef = Arc::new(
        DictionaryArray::<Int32Type>::try_new(
            Int32Array::from(vec![0, 0]),
            Arc::new(StringArray::from(vec!["repeated"])),
        )
        .unwrap(),
    );
    for row in 0..2 {
        assert_eq!(
            output_row_bytes(&array, array.data_type(), row, &control).unwrap(),
            4
        );
        assert_eq!(
            output_row_bytes(&array, &DataType::Utf8, row, &control).unwrap(),
            12
        );
    }
}
