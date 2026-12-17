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

use super::support::*;
use arrow_array::{
    ArrayRef, BooleanArray, Float32Array, Float64Array, Int64Array, LargeBinaryArray,
};
use arrow_schema::DataType;
use novarocks_functions::{
    EvaluatedArgument,
    FunctionIntrinsicRowError::NoRowError,
    FunctionValueType,
    testkit::{
        CallBinding, CallCase,
        scalar::{
            ExpectedRow::{SqlNull, Value},
            ScalarCase, check_scalar,
        },
    },
};
use novarocks_scalar_types::{Number, ValueLogicalType};
use std::sync::Arc;

#[test]
fn classification_preserves_special_values_and_finite_number_outside_double() {
    let numbers =
        ["1e400", "-0", "Infinity", "-Infinity", "NaN"].map(|s| s.parse::<Number>().unwrap());
    let number: ArrayRef = Arc::new(LargeBinaryArray::from_iter(
        numbers.iter().map(|n| Some(n.as_bytes())).chain([None]),
    ));
    let floats = [
        Some(0.),
        Some(-0.),
        Some(f64::INFINITY),
        Some(f64::NEG_INFINITY),
        Some(f64::NAN),
        None,
    ];
    let double: ArrayRef = Arc::new(Float64Array::from(floats.to_vec()));
    let real: ArrayRef = Arc::new(Float32Array::from(
        floats.map(|v| v.map(|x| x as f32)).to_vec(),
    ));
    for (name, (finite, infinite, nan)) in [
        ("is_nan", (false, false, true)),
        ("is_finite", (true, false, false)),
        ("is_infinite", (false, true, false)),
    ] {
        let expected: ArrayRef = Arc::new(BooleanArray::from(vec![
            Some(finite),
            Some(finite),
            Some(infinite),
            Some(infinite),
            Some(nan),
            None,
        ]));
        for array in [&number, &double, &real] {
            let input = match array.data_type() {
                DataType::LargeBinary => FunctionValueType::try_with_logical_type(
                    DataType::LargeBinary,
                    true,
                    ValueLogicalType::Number,
                )
                .unwrap(),
                DataType::Float32 if name == "is_infinite" => continue,
                ty => FunctionValueType::new(ty.clone(), true),
            };
            let args = [argument(input)];
            let call = CallCase::scalar(name, catalogue(), CallBinding::User(name), &args);
            let runtime = [EvaluatedArgument::Column(array)];
            let result = FunctionValueType::new(DataType::Boolean, true);
            let mut case = ScalarCase::new(
                call,
                6,
                &runtime,
                &result,
                Some(&expected),
                &[Value, Value, Value, Value, Value, SqlNull],
            );
            case.additional_selection = Some(&[1, 3, 5]);
            case.broadcast_sources = &[(0, 4)];
            let report = check_scalar(&case).unwrap();
            assert_eq!(report.pair.call_effects().own_row_error, NoRowError);
        }
        for array in [
            Arc::new(Int64Array::from(vec![i64::MIN, -1, 0, i64::MAX])) as ArrayRef,
            decimal(vec![1, -3, 0, 4], 10, 2),
            decimal(vec![10_i128.pow(37), 0, -1, 2], 38, 2),
        ] {
            check(
                name,
                &[array],
                Arc::new(BooleanArray::from(vec![finite; 4])),
                false,
                &[Value, Value, Value, Value],
            );
        }
    }
}

#[test]
fn constants_are_deterministic_double_values() {
    for (name, expected) in [("nan", f64::NAN), ("infinity", f64::INFINITY)] {
        let report = check(
            name,
            &[],
            Arc::new(Float64Array::from(vec![expected; 4])),
            false,
            &[Value, Value, Value, Value],
        );
        assert_eq!(report.pair.call_effects().own_row_error, NoRowError);
    }
}
