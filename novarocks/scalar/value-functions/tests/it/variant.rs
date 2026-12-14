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

use std::sync::Arc;

use arrow_array::{ArrayRef, BooleanArray, LargeBinaryArray};
use arrow_schema::DataType;
use novarocks_functions::{
    EvaluatedArgument, FunctionArgument, FunctionValueType,
    testkit::{
        CallBinding, CallCase,
        scalar::{ExpectedRow, ScalarCase, check_scalar},
    },
};
use novarocks_scalar_types::ValueLogicalType;

#[test]
fn variant_is_null_distinguishes_sql_null_and_encoded_null() {
    let argument = FunctionValueType::try_with_logical_type(
        DataType::LargeBinary,
        true,
        ValueLogicalType::Variant,
    )
    .unwrap();
    let arguments = [FunctionArgument::Value {
        value_type: argument,
        constant: None,
    }];
    let name = "variant_is_null";
    let call = CallCase::scalar(
        name,
        super::installed_catalogue(),
        CallBinding::User(name),
        &arguments,
    );
    let values: ArrayRef = Arc::new(LargeBinaryArray::from(vec![
        Some([4, 0, 0, 0, 1, 0, 0, 0].as_slice()),
        Some([5, 0, 0, 0, 1, 0, 0, 12, 0].as_slice()),
        Some([4, 0, 0, 0, 1, 0, 0, 0].as_slice()),
        None,
        Some([5, 0, 0, 0, 1, 0, 0, 12, 42].as_slice()),
    ]));
    let expected: ArrayRef = Arc::new(BooleanArray::from(vec![
        Some(true),
        Some(false),
        Some(true),
        None,
        Some(false),
    ]));
    check_scalar(&ScalarCase::new(
        call,
        5,
        &[EvaluatedArgument::Column(&values)],
        &FunctionValueType::new(DataType::Boolean, true),
        Some(&expected),
        &[
            ExpectedRow::Value,
            ExpectedRow::Value,
            ExpectedRow::Value,
            ExpectedRow::SqlNull,
            ExpectedRow::Value,
        ],
    ))
    .unwrap();
}
