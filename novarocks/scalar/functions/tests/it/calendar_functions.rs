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

use crate::legacy_catalogue::shared_installed_builtin_owner_catalogue;
use arrow_array::{ArrayRef, Date32Array};
use arrow_schema::DataType;
use novarocks_failure_types::kernel_reason::DATE_RESULT_OUT_OF_RANGE;
use novarocks_functions::DataFailureReason;
use novarocks_functions::EvaluatedArgument;
use novarocks_functions::FunctionArgument;
use novarocks_functions::FunctionArgumentType;
use novarocks_functions::FunctionBindingRequest;
use novarocks_functions::FunctionKind;
use novarocks_functions::FunctionResultType;
use novarocks_functions::FunctionValueType;
use novarocks_functions::testkit::CallBinding;
use novarocks_functions::testkit::CallCase;
use novarocks_functions::testkit::scalar::ExpectedRow;
use novarocks_functions::testkit::scalar::ScalarCase;
use novarocks_functions::testkit::scalar::check_scalar;

use super::scalar_rows::Control;

#[test]
fn last_day_of_month_keeps_date_results_and_selected_errors() {
    let catalog = shared_installed_builtin_owner_catalogue();
    let date = FunctionValueType::new(DataType::Date32, true);
    let arguments = [FunctionArgument::Value {
        value_type: date.clone(),
        constant: None,
    }];
    let input: ArrayRef = Arc::new(Date32Array::from(vec![
        Some(19762), // 2024-02-09
        Some(19397), // 2023-02-09
        None,
        Some(i32::MAX), // 5881580-07-11
        None,
    ]));
    let expected: ArrayRef = Arc::new(Date32Array::from(vec![
        Some(19782), // 2024-02-29
        Some(19416), // 2023-02-28
        None,
        None,
        None,
    ]));
    let rows = [
        ExpectedRow::Value,
        ExpectedRow::Value,
        ExpectedRow::SqlNull,
        ExpectedRow::RowError {
            reason: DataFailureReason::Domain(DATE_RESULT_OUT_OF_RANGE),
            message: "Day ordinal 2147483667 exceeds the range for DATE",
            public_diagnostic: None,
        },
        ExpectedRow::SqlNull,
    ];
    let call = CallCase::scalar(
        "last_day_of_month",
        &catalog,
        CallBinding::User("last_day_of_month"),
        &arguments,
    );
    let runtime = [EvaluatedArgument::Column(&input)];
    let mut case = ScalarCase::new(call, rows.len(), &runtime, &date, Some(&expected), &rows);
    case.additional_selection = Some(&[0, 2, 3, 4]);
    check_scalar(&case).unwrap();
}

#[test]
fn last_day_of_month_binds_bare_null_to_date() {
    let catalog = shared_installed_builtin_owner_catalogue();
    let arguments = [FunctionArgument::Value {
        value_type: FunctionValueType::new(DataType::Null, true),
        constant: None,
    }];
    let bound = catalog
        .metadata()
        .resolve_bound_user(
            "last_day_of_month",
            FunctionKind::Scalar,
            FunctionBindingRequest {
                arguments: &arguments,
                logical_argument_count: 1,
                expected_result_type: None,
            },
            &Control,
        )
        .unwrap();
    let date = FunctionValueType::new(DataType::Date32, true);
    assert_eq!(
        bound.selected.argument_types.as_ref(),
        &[FunctionArgumentType::Value(date.clone())]
    );
    assert_eq!(bound.selected.result_type, FunctionResultType::Scalar(date));
}
