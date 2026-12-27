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

use arrow_array::{ArrayRef, BinaryArray, Int64Array};
use arrow_schema::DataType;
use novarocks_digest_functions::DigestFunctions;
use novarocks_functions::{
    ConstantPool, DataFailureReason, EvaluatedArgument, FunctionArgument,
    FunctionIntrinsicRowError, FunctionValueType,
    authoring::{FunctionNullBehavior, row::kernel_reason},
    testkit::{
        CallBinding, CallCase, CompileRecorder, constants, installed_bundles,
        scalar::{
            ExpectedRow::{RowError, SqlNull, Value},
            ScalarCase, check_scalar,
        },
    },
};
use novarocks_scalar_types::{CompilePhase, ValueLogicalType};

// Trino 484 empty_approx_set() and approx_set(BIGINT '7').
const EMPTY: &[u8] = &[2, 12, 0, 0];
const SEVEN: &[u8] = &[2, 12, 1, 0, 0x81, 0x29, 0xe1, 0x30];

fn hll(nullable: bool) -> FunctionValueType {
    FunctionValueType::try_with_logical_type(
        DataType::Binary,
        nullable,
        ValueLogicalType::HyperLogLog,
    )
    .unwrap()
}

#[test]
fn zero_argument_constructor_publishes_non_null_public_values() {
    let catalogue = installed_bundles(&[&DigestFunctions]);
    let name = "empty_approx_set";
    let call = CallCase::scalar(name, &catalogue, CallBinding::User(name), &[]);
    let expected: ArrayRef = Arc::new(BinaryArray::from(vec![EMPTY; 4]));
    let report = check_scalar(&ScalarCase::new(
        call,
        4,
        &[],
        &hll(false),
        Some(&expected),
        &[Value, Value, Value, Value],
    ))
    .unwrap();
    assert_eq!(
        report.pair.call_effects().own_row_error,
        FunctionIntrinsicRowError::NoRowError
    );
}

#[test]
fn cardinality_reports_only_selected_invalid_values_and_continues() {
    let catalogue = installed_bundles(&[&DigestFunctions]);
    let name = "cardinality";
    let arguments = [FunctionArgument::Value {
        value_type: hll(true),
        constant: None,
    }];
    let call = CallCase::scalar(name, &catalogue, CallBinding::User(name), &arguments);
    let input: ArrayRef = Arc::new(BinaryArray::from(vec![
        Some(EMPTY),
        Some(SEVEN),
        Some(&[0xff][..]),
        Some(EMPTY),
        None,
        Some(SEVEN),
    ]));
    let expected: ArrayRef = Arc::new(Int64Array::from(vec![
        Some(0),
        Some(1),
        None,
        Some(0),
        None,
        Some(1),
    ]));
    let rows = [
        Value,
        Value,
        RowError {
            reason: DataFailureReason::Domain(kernel_reason::INVALID_HYPER_LOG_LOG),
            message: "Cannot deserialize HyperLogLog",
            public_diagnostic: None,
        },
        Value,
        SqlNull,
        Value,
    ];
    let runtime = [EvaluatedArgument::Column(&input)];
    let result = FunctionValueType::new(DataType::Int64, true);
    let mut case = ScalarCase::new(call, rows.len(), &runtime, &result, Some(&expected), &rows);
    case.primary_selection = Some(&[1, 2, 4, 5]);
    case.additional_selection = Some(&[1, 3, 5]);
    case.broadcast_sources = &[(0, 2)];
    let report = check_scalar(&case).unwrap();
    let effects = report.pair.call_effects();
    assert_eq!(effects.own_row_error, FunctionIntrinsicRowError::MayRaise);
    assert_eq!(effects.null_behavior, FunctionNullBehavior::Strict);
}

#[test]
fn cardinality_reads_only_the_selected_constant_ordinal() {
    let catalogue = installed_bundles(&[&DigestFunctions]);
    let ty = hll(false);
    let array: ArrayRef = Arc::new(BinaryArray::from(vec![&[0xff][..], SEVEN]));
    let pool = ConstantPool::try_new(
        Arc::new(ty.try_to_field("sketch").unwrap()),
        ty.clone(),
        array.to_data(),
        constants::policy(),
        CompilePhase::FunctionSpecialization,
        &CompileRecorder::new(None),
    )
    .unwrap();
    let selected = pool.value(1).unwrap();
    let arguments = [FunctionArgument::Value {
        value_type: ty,
        constant: Some(selected.clone()),
    }];
    let name = "cardinality";
    let call = CallCase::scalar(name, &catalogue, CallBinding::User(name), &arguments);
    let expected: ArrayRef = Arc::new(Int64Array::from(vec![1; 4]));
    check_scalar(&ScalarCase::new(
        call,
        4,
        &[EvaluatedArgument::Constant(&selected)],
        &FunctionValueType::new(DataType::Int64, false),
        Some(&expected),
        &[Value, Value, Value, Value],
    ))
    .unwrap();
}

#[test]
fn matching_binary_storage_does_not_select_the_digest_overload() {
    let catalogue = installed_bundles(&[&DigestFunctions]);
    let arguments = [FunctionArgument::Value {
        value_type: FunctionValueType::new(DataType::Binary, false),
        constant: None,
    }];
    let name = "cardinality";
    let call = CallCase::scalar(name, &catalogue, CallBinding::User(name), &arguments);
    assert!(call.bind(&CompileRecorder::new(None)).is_err());
}
