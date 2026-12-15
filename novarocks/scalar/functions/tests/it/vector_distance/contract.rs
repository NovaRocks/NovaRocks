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

use arrow_array::{Array, ArrayRef, Float64Array, ListArray, types::Float64Type};
use arrow_schema::DataType;
use novarocks_failure_types::kernel_reason::INVALID_FUNCTION_ARGUMENT;
use novarocks_functions::{
    DataFailureReason, EvaluatedArgument, FunctionArgument, FunctionValueType,
    testkit::{
        CallBinding, CallCase,
        scalar::{ExpectedRow, ScalarCase, check_scalar},
    },
};
use std::sync::Arc;

fn vectors(rows: Vec<Option<Vec<Option<f64>>>>) -> ArrayRef {
    let values = ListArray::from_iter_primitive::<Float64Type, _, _>(rows);
    Arc::new(values.slice(1, values.len() - 1))
}
fn error(message: &str) -> ExpectedRow<'_> {
    ExpectedRow::RowError {
        reason: DataFailureReason::Domain(INVALID_FUNCTION_ARGUMENT),
        message,
        public_diagnostic: None,
    }
}
#[test]
fn vectors_check_sparse_pairing_nulls_and_error_order() {
    use ExpectedRow::{SqlNull, Value};
    let catalogue = crate::legacy_catalogue::shared_installed_builtin_owner_catalogue();
    let base = Some(vec![Some(3.), Some(4.)]);
    let target = Some(vec![Some(6.), Some(8.)]);
    let left = vectors(vec![
        base.clone(),
        base.clone(),
        Some(vec![None, Some(3.)]),
        Some(vec![None]),
        Some(vec![None]),
        Some(vec![]),
        base.clone(),
        None,
    ]);
    let right = vectors(vec![
        target.clone(),
        target.clone(),
        Some(vec![Some(4.), Some(3.)]),
        Some(vec![Some(0.)]),
        target.clone(),
        Some(vec![]),
        target.clone(),
        target,
    ]);
    for nullable in [false, true] {
        let count = if nullable { 7 } else { 6 };
        let arrays = [left.slice(0, count), right.slice(0, count)];
        let arguments = arrays.each_ref().map(|a| FunctionArgument::Value {
            value_type: FunctionValueType::new(a.data_type().clone(), nullable),
            constant: None,
        });
        let runtime = arrays.each_ref().map(EvaluatedArgument::Column);
        let length = "The arguments must have the same length";
        for (name, values, rows) in [
            (
                "euclidean_distance",
                [Some(5.), Some(4.), Some(0.), None, Some(0.), Some(5.), None],
                [Value, Value, Value, error(length), Value, Value, SqlNull],
            ),
            (
                "cosine_similarity",
                [Some(1.), None, None, None, None, Some(1.), None],
                [
                    Value,
                    SqlNull,
                    SqlNull,
                    error(length),
                    error("Vector magnitude cannot be zero"),
                    Value,
                    SqlNull,
                ],
            ),
        ] {
            let call = CallCase::scalar(name, &catalogue, CallBinding::User(name), &arguments);
            let ty =
                FunctionValueType::new(DataType::Float64, nullable || name == "cosine_similarity");
            let expected: ArrayRef = Arc::new(Float64Array::from(values[..count].to_vec()));
            let mut case =
                ScalarCase::new(call, count, &runtime, &ty, Some(&expected), &rows[..count]);
            case.primary_selection = Some(&[0, 1, 3, 5]);
            case.additional_selection = Some(&[0, 1, 5]);
            let report = check_scalar(&case).unwrap();
            assert!(!report.evaluation_replays.is_empty());
            eprintln!(
                "{name} {:?} {:?}",
                report.skipped,
                report.runs.iter().map(|r| &r.coverage).collect::<Vec<_>>()
            );
        }
    }
}
