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

use crate::aggregate_count_core::{self as count, CountValue, CountVisitError};
use arrow_array::types::Int8Type;
use arrow_array::{Array, ArrayRef, DictionaryArray, Int8Array, Int64Array, NullArray};
use std::sync::Arc;

fn representations() -> (ArrayRef, ArrayRef) {
    let plain: ArrayRef = Arc::new(Int64Array::from(vec![None, Some(42), None, Some(42)]));
    let dictionary: ArrayRef = Arc::new(
        DictionaryArray::<Int8Type>::try_new(
            Int8Array::from(vec![Some(0), Some(1), None, Some(1)]),
            Arc::new(Int64Array::from(vec![None, Some(42), None])),
        )
        .unwrap(),
    );
    (plain, dictionary)
}
#[test]
fn count_value_and_count_window_follow_plain_dictionary_equivalence() {
    let (plain, dictionary) = representations();
    for array in [plain, dictionary] {
        let mut total = 0;
        for row in 0..array.len() {
            total += i64::from(
                count::contributes_observed(
                    CountValue {
                        array: array.as_ref(),
                        row,
                    },
                    &mut |_| Ok::<(), &'static str>(()),
                )
                .unwrap(),
            );
        }
        assert_eq!(total, 2);
        let source = |row| CountValue {
            array: array.as_ref(),
            row,
        };
        let mut output = Vec::new();
        count::window_partition_observed(
            Some(&source),
            0,
            4,
            [(0, 4), (0, 1), (1, 3), (3, 4)]
                .into_iter()
                .map(std::iter::once),
            &mut |count| {
                output.push(count);
                Ok::<(), &'static str>(())
            },
            &mut |_| Ok(()),
        )
        .unwrap();
        assert_eq!(output, [2, 0, 1, 1]);
    }
}
#[test]
fn bare_null_values_contribute_zero_and_count_star_reads_only_rows() {
    let array = NullArray::new(3);
    for row in 0..3 {
        assert!(
            !count::contributes_observed(CountValue { array: &array, row }, &mut |_| Ok::<
                (),
                &'static str,
            >(
                ()
            ))
            .unwrap()
        );
    }
    let mut output = Vec::new();
    count::window_partition_observed(
        None,
        0,
        3,
        [(0, 3); 3].into_iter().map(std::iter::once),
        &mut |count| {
            output.push(count);
            Ok::<(), &'static str>(())
        },
        &mut |_| Ok(()),
    )
    .unwrap();
    assert_eq!(output, [3, 3, 3]);
}
#[test]
fn count_null_inspection_preserves_control_failure_and_rejects_bad_address() {
    let (_, array) = representations();
    assert_eq!(
        count::contributes_observed(
            CountValue {
                array: array.as_ref(),
                row: 0
            },
            &mut |_| Err("original refusal")
        ),
        Err(CountVisitError::Control("original refusal"))
    );
    assert_eq!(
        count::contributes_observed(
            CountValue {
                array: array.as_ref(),
                row: 99
            },
            &mut |_| Ok::<(), &'static str>(())
        ),
        Err(CountVisitError::Invalid(
            novarocks_functions::logical_null::NullAddressViolation::NestedAddress
        ))
    );
}
