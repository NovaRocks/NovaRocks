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

use arrow_array::{Int64Array, StringArray};
use novarocks_failure_types::kernel_reason::INVALID_FUNCTION_ARGUMENT;
use novarocks_functions::{
    DataFailureReason, FunctionArgumentType, FunctionIntrinsicRowError, testkit::CompileRecorder,
};
use novarocks_scalar_types::OperatorFunction;

const OBJECT: &[u8] = &[
    17, 0, 0, 0, 1, 2, 0, 1, 2, b'a', b'b', 2, 2, 0, 1, 2, 0, 3, 12, 9, 0,
];
const ARRAY: &[u8] = &[9, 0, 0, 0, 1, 0, 0, 3, 1, 0, 2, 12, 42];
const FORTY_TWO: &[u8] = &[5, 0, 0, 0, 1, 0, 0, 12, 42];

fn variant(nullable: bool) -> FunctionValueType {
    FunctionValueType::try_with_logical_type(
        DataType::LargeBinary,
        nullable,
        ValueLogicalType::Variant,
    )
    .unwrap()
}

fn error(message: &'static str) -> ExpectedRow<'static> {
    ExpectedRow::RowError {
        reason: DataFailureReason::Domain(INVALID_FUNCTION_ARGUMENT),
        message,
        public_diagnostic: None,
    }
}

fn check_access(
    values: Vec<Option<&[u8]>>,
    keys: ArrayRef,
    expected: Vec<Option<&[u8]>>,
    rows: &[ExpectedRow<'_>],
) {
    let values: ArrayRef = Arc::new(LargeBinaryArray::from(values));
    let args = [
        super::value(variant(values.null_count() != 0)),
        super::value(FunctionValueType::new(
            keys.data_type().clone(),
            keys.null_count() != 0,
        )),
    ];
    let op = OperatorFunction::VariantSubscript;
    let call = CallCase::scalar(
        op.catalog_name(),
        super::installed_catalogue(),
        CallBinding::Operator(op),
        &args,
    );
    let expected: ArrayRef = Arc::new(LargeBinaryArray::from(expected));
    let result = variant(rows.iter().any(|row| matches!(row, ExpectedRow::SqlNull)));
    let inputs = [
        EvaluatedArgument::Column(&values),
        EvaluatedArgument::Column(&keys),
    ];
    let mut case = ScalarCase::new(call, rows.len(), &inputs, &result, Some(&expected), rows);
    case.additional_selection = Some(&[1, 3, 4]);
    check_scalar(&case).unwrap();
}

#[test]
fn field_lookup_distinguishes_missing_and_encoded_null_and_preserves_dictionary() {
    use ExpectedRow::*;
    let null = [8, 0, 0, 0, 1, 2, 0, 1, 2, b'a', b'b', 0];
    let nine = [9, 0, 0, 0, 1, 2, 0, 1, 2, b'a', b'b', 12, 9];
    check_access(
        vec![
            Some(OBJECT),
            Some(OBJECT),
            Some(OBJECT),
            Some(ARRAY),
            Some(OBJECT),
        ],
        Arc::new(StringArray::from(vec!["b", "missing", "a", "a", "b"])),
        vec![Some(&nine), None, Some(&null), None, Some(&nine)],
        &[
            Value,
            SqlNull,
            Value,
            error("VARIANT value is array, not an object"),
            Value,
        ],
    );
}

#[test]
fn integer_subscript_reports_exact_one_based_errors_and_preserves_input_nulls() {
    use ExpectedRow::*;
    check_access(
        vec![
            Some(ARRAY),
            Some(ARRAY),
            Some(OBJECT),
            Some(ARRAY),
            Some(ARRAY),
            Some(ARRAY),
        ],
        Arc::new(Int64Array::from(vec![1, 0, 1, -1, i64::MAX, 1])),
        vec![Some(FORTY_TWO), None, None, None, None, Some(FORTY_TWO)],
        &[
            Value,
            error("VARIANT array indices start at 1"),
            error("VARIANT value is object, not an array"),
            error("VARIANT array subscript is negative: -1"),
            error(
                "VARIANT array subscript must be less than or equal to array length: 9223372036854775807 > 1",
            ),
            Value,
        ],
    );
    check_access(
        vec![Some(ARRAY), None, Some(ARRAY), Some(ARRAY), Some(ARRAY)],
        Arc::new(Int64Array::from(vec![
            Some(1),
            Some(0),
            None,
            Some(1),
            Some(1),
        ])),
        vec![
            Some(FORTY_TWO),
            None,
            None,
            Some(FORTY_TWO),
            Some(FORTY_TWO),
        ],
        &[Value, SqlNull, SqlNull, Value, Value],
    );
}

#[test]
fn integer_subscript_is_hidden_and_converts_only_the_key() {
    let op = OperatorFunction::VariantSubscript;
    let catalog = super::installed_catalogue();
    let args = [
        super::value(variant(false)),
        super::value(FunctionValueType::new(DataType::Int16, false)),
    ];
    assert!(
        CallCase::scalar(
            op.catalog_name(),
            catalog,
            CallBinding::User(op.catalog_name()),
            &args
        )
        .bind(&CompileRecorder::new(None))
        .is_err()
    );
    let call = CallCase::scalar(op.catalog_name(), catalog, CallBinding::Operator(op), &args);
    let bound = call.bind(&CompileRecorder::new(None)).unwrap();
    let converted = [
        super::value(variant(false)),
        super::value(FunctionValueType::new(DataType::Int64, false)),
    ];
    let kernel = super::prepare(&CallCase::scalar(
        op.catalog_name(),
        catalog,
        CallBinding::Operator(op),
        &converted,
    ));
    assert_eq!(
        bound.selected.argument_types,
        kernel.contract().selected().argument_types
    );
    assert_eq!(
        bound.selected.result_type,
        kernel.contract().selected().result_type
    );
    assert_eq!(kernel.contract().result_type(), &variant(false));
    assert_eq!(
        kernel.contract().selected().argument_types.as_ref(),
        [
            FunctionArgumentType::Value(variant(false)),
            FunctionArgumentType::Value(FunctionValueType::new(DataType::Int64, false)),
        ]
    );
    assert_eq!(
        kernel.contract().effects().own_row_error,
        FunctionIntrinsicRowError::MayRaise
    );
}
