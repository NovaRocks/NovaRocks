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

use arrow_array::{ArrayRef, BooleanArray, Date32Array, Int64Array};
use arrow_schema::DataType;
use novarocks_builtin_functions::testkit::shared_installed_builtin_owner_catalogue;
use novarocks_functions::{
    EvaluatedArgument, FunctionArgument, FunctionResultType, FunctionValueType,
    testkit::{
        CallBinding, CallCase, CompileRecorder,
        scalar::{ExpectedRow, ScalarCase, check_scalar},
    },
};
use novarocks_scalar_types::{
    IntervalField, IntervalQualifier, OperatorFunction, TemporalPrecision, TemporalType, ValueKind,
    ValueLayout, ValueTypeRef, ValueTypeStorageLifetime,
};

fn argument(value_type: FunctionValueType) -> FunctionArgument {
    FunctionArgument::Value {
        value_type,
        constant: None,
    }
}

fn temporal(ty: TemporalType, nullable: bool) -> FunctionValueType {
    let storage = ValueTypeStorageLifetime::pure();
    let semantic =
        ValueTypeRef::try_new(ValueKind::Temporal(ty), nullable, storage.clone()).unwrap();
    let layout = ValueLayout::try_new(&ty.carrier(), storage).unwrap();
    FunctionValueType::try_from_value(semantic, layout).unwrap()
}

#[test]
fn installed_arithmetic_comparison_and_extrema_preserve_selected_positions() {
    let catalogue = shared_installed_builtin_owner_catalogue();
    let bigint = FunctionValueType::new(DataType::Int64, true);
    let left: ArrayRef = Arc::new(Int64Array::from(vec![
        Some(5),
        Some(-2),
        None,
        Some(3),
        Some(9),
    ]));
    let right: ArrayRef = Arc::new(Int64Array::from(vec![
        Some(5),
        Some(7),
        Some(0),
        None,
        Some(7),
    ]));
    let args = [argument(bigint.clone()), argument(bigint.clone())];
    let values = [
        EvaluatedArgument::Column(&left),
        EvaluatedArgument::Column(&right),
    ];
    let expected = [
        ExpectedRow::Value,
        ExpectedRow::Value,
        ExpectedRow::SqlNull,
        ExpectedRow::SqlNull,
        ExpectedRow::Value,
    ];
    let ints = |a, b, c| {
        Arc::new(Int64Array::from(vec![
            Some(a),
            Some(b),
            None,
            None,
            Some(c),
        ])) as ArrayRef
    };
    for (binding, result, output) in [
        (
            CallBinding::Operator(OperatorFunction::Add),
            &bigint,
            ints(10, 5, 16),
        ),
        (
            CallBinding::Operator(OperatorFunction::Equal),
            &FunctionValueType::new(DataType::Boolean, true),
            Arc::new(BooleanArray::from(vec![
                Some(true),
                Some(false),
                None,
                None,
                Some(false),
            ])) as ArrayRef,
        ),
        (CallBinding::User("greatest"), &bigint, ints(5, 7, 9)),
        (CallBinding::User("least"), &bigint, ints(5, -2, 7)),
        (CallBinding::User("mod"), &bigint, ints(0, -2, 2)),
    ] {
        let call = CallCase::scalar("signed pair", &catalogue, binding, &args);
        let mut case = ScalarCase::new(call, 5, &values, result, Some(&output), &expected);
        case.additional_selection = Some(&[1, 4]);
        check_scalar(&case).unwrap();
    }
}

#[test]
fn installed_date_translation_keeps_date_and_nulls() {
    let catalogue = shared_installed_builtin_owner_catalogue();
    let date = FunctionValueType::new(DataType::Date32, true);
    let day = temporal(
        TemporalType::Interval(
            IntervalQualifier::new(
                IntervalField::Day,
                IntervalField::Second,
                9,
                TemporalPrecision::MICROSECONDS,
            )
            .unwrap(),
        ),
        false,
    );
    let args = [argument(date.clone()), argument(day)];
    let dates: ArrayRef = Arc::new(Date32Array::from(vec![
        Some(-1),
        None,
        Some(31),
        Some(1),
        Some(0),
    ]));
    let offsets: ArrayRef = Arc::new(Int64Array::from(vec![
        86_400_000_000_i64,
        0,
        -86_400_000_000,
        0,
        172_800_000_000,
    ]));
    let values = [
        EvaluatedArgument::Column(&dates),
        EvaluatedArgument::Column(&offsets),
    ];
    let output: ArrayRef = Arc::new(Date32Array::from(vec![
        Some(0),
        None,
        Some(30),
        Some(1),
        Some(2),
    ]));
    let expected = [
        ExpectedRow::Value,
        ExpectedRow::SqlNull,
        ExpectedRow::Value,
        ExpectedRow::Value,
        ExpectedRow::Value,
    ];
    let call = CallCase::scalar(
        "date plus interval",
        &catalogue,
        CallBinding::Operator(OperatorFunction::TemporalAdd),
        &args,
    );
    let mut case = ScalarCase::new(call, 5, &values, &date, Some(&output), &expected);
    case.additional_selection = Some(&[1, 4]);
    check_scalar(&case).unwrap();
}

#[test]
fn installed_decimal_addition_preserves_independent_operand_scales() {
    let catalogue = shared_installed_builtin_owner_catalogue();
    let args = [
        argument(FunctionValueType::new(DataType::Int32, false)),
        argument(FunctionValueType::new(DataType::Decimal128(3, 2), false)),
    ];
    let call = CallCase::scalar(
        "integer plus decimal",
        &catalogue,
        CallBinding::Operator(OperatorFunction::Add),
        &args,
    );
    let bound = call.bind(&CompileRecorder::new(None)).unwrap();
    assert_eq!(
        bound.selected.result_type,
        FunctionResultType::Scalar(FunctionValueType::new(DataType::Decimal128(13, 2), false))
    );
}
