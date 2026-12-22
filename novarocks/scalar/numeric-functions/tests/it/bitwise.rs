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

use super::support::{bind, check, error, prepare};
use arrow_array::{ArrayRef, Int8Array, Int16Array, Int32Array, Int64Array};
use arrow_schema::DataType;
use novarocks_functions::{
    DataFailureReason, EvaluatedArgument, FunctionArgument, FunctionArgumentType,
    FunctionBindingError, FunctionValueType, Selection,
    authoring::row::kernel_reason::INVALID_FUNCTION_ARGUMENT,
    testkit::scalar::ExpectedRow::{SqlNull, Value},
};
use std::sync::Arc;

#[test]
fn shifts_keep_sign_width_and_integer_count() {
    macro_rules! shift {
        ($array:ty,$native:ty) => {{
            let input = Arc::new(<$array>::from(vec![
                Some(-1),
                Some(-1),
                Some(<$native>::MAX / 2 + 1),
                Some(-1),
                None,
            ])) as ArrayRef;
            let count = Arc::new(Int32Array::from(vec![1, -64, 1, 64, 1])) as ArrayRef;
            for (name, expected) in [
                (
                    "bitwise_left_shift",
                    vec![Some(-2), Some(-1), Some(<$native>::MIN), Some(0), None],
                ),
                (
                    "bitwise_right_shift",
                    vec![
                        Some(<$native>::MAX),
                        Some(-1),
                        Some(<$native>::MAX / 4 + 1),
                        Some(0),
                        None,
                    ],
                ),
                (
                    "bitwise_right_shift_arithmetic",
                    vec![
                        Some(-1),
                        Some(-1),
                        Some(<$native>::MAX / 4 + 1),
                        Some(-1),
                        None,
                    ],
                ),
            ] {
                check(
                    name,
                    &[input.clone(), count.clone()],
                    Arc::new(<$array>::from(expected)),
                    true,
                    &[Value, Value, Value, Value, SqlNull],
                );
            }
        }};
    }
    shift!(Int8Array, i8);
    shift!(Int16Array, i16);
    shift!(Int32Array, i32);
    shift!(Int64Array, i64);
    assert_eq!(
        bind("bitwise_left_shift", &[DataType::Int8, DataType::Int64]).unwrap_err(),
        FunctionBindingError::NoMatchingOverload
    );
}

#[test]
fn bigint_operations_keep_nullable_results_and_coerce_narrow_arguments() {
    let bound = bind("bitwise_and", &[DataType::Int8, DataType::Int16]).unwrap();
    assert!(
        bound
            .selected
            .argument_types
            .iter()
            .all(|t| matches!(t,FunctionArgumentType::Value(v) if v.data_type()==&DataType::Int64))
    );
    let left = Arc::new(Int64Array::from(vec![15, 0, -9, -1])) as ArrayRef;
    let right = Arc::new(Int64Array::from(vec![3, -1, 64, 32])) as ArrayRef;
    for (name, expected) in [
        ("bitwise_and", vec![3, 0, 64, 32]),
        ("bitwise_or", vec![15, -1, -9, -1]),
        ("bitwise_xor", vec![12, -1, -73, -33]),
    ] {
        check(
            name,
            &[left.clone(), right.clone()],
            Arc::new(Int64Array::from(expected)),
            true,
            &[Value, Value, Value, Value],
        );
    }
    check(
        "bitwise_not",
        &[left],
        Arc::new(Int64Array::from(vec![-16, -1, 8, 0])),
        true,
        &[Value, Value, Value, Value],
    );
}

#[test]
fn bit_count_checks_the_signed_width_of_each_selected_bigint() {
    let numbers = Arc::new(Int64Array::from(vec![
        Some(-7),
        Some(2),
        Some(i64::MIN),
        Some(-1),
        Some(-2),
        Some(-3),
        Some(0),
        None,
        Some(1),
    ]));
    let widths = Arc::new(Int64Array::from(vec![
        Some(4),
        Some(2),
        Some(64),
        Some(64),
        Some(2),
        Some(2),
        Some(65),
        Some(1),
        None,
    ]));
    let invalid = DataFailureReason::Domain(INVALID_FUNCTION_ARGUMENT);
    check(
        "bit_count",
        &[numbers, widths],
        Arc::new(Int64Array::from(vec![
            Some(2),
            None,
            Some(1),
            Some(64),
            Some(1),
            None,
            None,
            None,
            None,
        ])),
        true,
        &[
            Value,
            error(
                invalid,
                "Number must be representable with the bits specified. 2 cannot be represented with 2 bits",
            ),
            Value,
            Value,
            Value,
            error(
                invalid,
                "Number must be representable with the bits specified. -3 cannot be represented with 2 bits",
            ),
            error(
                invalid,
                "Bits specified in bit_count must be between 2 and 64, got 65",
            ),
            SqlNull,
            SqlNull,
        ],
    );
}
#[test]
fn shift_uses_the_primitive_builder_allocation_shape() {
    let count: ArrayRef = Arc::new(Int32Array::from(vec![1]));
    for (values, width) in [
        (
            Arc::new(Int8Array::from(vec![1])) as ArrayRef,
            size_of::<i8>(),
        ),
        (
            Arc::new(Int64Array::from(vec![1])) as ArrayRef,
            size_of::<i64>(),
        ),
    ] {
        let arguments =
            [values.data_type().clone(), DataType::Int32].map(|ty| FunctionArgument::Value {
                value_type: FunctionValueType::new(ty, false),
                constant: None,
            });
        let instance = prepare("bitwise_left_shift", &arguments);
        let profile = instance.invocation_resource_profile().unwrap();
        let inputs = [
            EvaluatedArgument::Scalar(&values),
            EvaluatedArgument::Scalar(&count),
        ];
        let facts = profile.requests_for(Selection::all(513), &inputs).unwrap();
        assert_eq!(facts, profile.requests(513).unwrap());
        assert_eq!(facts.requests(), 6);
        // Adding 512 rows grows the values and the validity bitmap.
        assert_eq!(
            facts.bytes() - profile.requests(1).unwrap().bytes(),
            512 * width + 64
        );
    }
}
