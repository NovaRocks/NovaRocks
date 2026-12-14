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

use super::scalar_rows::{Control, prepare};
use arrow_array::{Array, ArrayRef, Decimal128Array, Float32Array};
use arrow_schema::DataType;
use novarocks_functions::{DataFailureReason, EvaluatedArgument, FunctionArgument, Selection};
use novarocks_scalar_types::FunctionValueType;
use std::sync::Arc;

fn evaluate(
    name: &str,
    arrays: &[ArrayRef],
    rows: Selection<'_>,
) -> (ArrayRef, Vec<novarocks_functions::RowDataError>) {
    let arguments = arrays
        .iter()
        .map(|array| FunctionArgument::Value {
            value_type: FunctionValueType::new(array.data_type().clone(), array.null_count() != 0),
            constant: None,
        })
        .collect::<Vec<_>>();
    let mut instance = prepare(name, &arguments);
    let input = arrays
        .iter()
        .map(EvaluatedArgument::Column)
        .collect::<Vec<_>>();
    let output = instance.evaluate(rows, &input, &Control).unwrap();
    (output.values().clone(), output.errors().to_vec())
}

#[test]
fn numeric_mod_uses_the_arithmetic_decimal_and_division_contracts() {
    let left: ArrayRef = Arc::new(
        Decimal128Array::from(vec![1542i128, 1234])
            .with_precision_and_scale(5, 2)
            .unwrap(),
    );
    let right: ArrayRef = Arc::new(
        Decimal128Array::from(vec![2300i128, 0])
            .with_precision_and_scale(4, 3)
            .unwrap(),
    );
    let (values, errors) = evaluate("mod", &[left, right], Selection::all(2));
    assert_eq!(values.data_type(), &DataType::Decimal128(4, 3));
    let values = values.as_any().downcast_ref::<Decimal128Array>().unwrap();
    assert_eq!(values.value(0), 1620);
    assert!(values.is_null(1));
    assert_eq!(errors.len(), 1);
    assert_eq!(errors[0].reason(), DataFailureReason::DivisionByZero);
    assert_eq!(errors[0].selected_ordinal(), 1);

    let left: ArrayRef = Arc::new(Float32Array::from(vec![1.0]));
    let right: ArrayRef = Arc::new(Float32Array::from(vec![0.0]));
    let (values, errors) = evaluate("mod", &[left, right], Selection::all(1));
    assert!(errors.is_empty());
    assert!(
        values
            .as_any()
            .downcast_ref::<Float32Array>()
            .unwrap()
            .value(0)
            .is_nan()
    );
}
