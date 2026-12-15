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

use arrow_array::{ArrayRef, StringArray, StringViewArray, new_null_array};
use arrow_schema::{DataType, Field};
use novarocks_functions::{
    EvaluatedArgument, FunctionValueType,
    authoring::{ArgumentControl, FunctionNullBehavior},
    testkit::{
        CallBinding, CallCase,
        scalar::{ExpectedRow, ScalarCase, check_scalar},
    },
};
use novarocks_scalar_types::ValueLogicalType;

fn check(ty: FunctionValueType, name: &str, view: bool) {
    let input = new_null_array(ty.data_type(), 5);
    let arguments = [super::value(ty)];
    let mut call = CallCase::scalar(
        "typeof",
        super::installed_catalogue(),
        CallBinding::User("typeof"),
        &arguments,
    );
    let expected: ArrayRef = if view {
        Arc::new(StringViewArray::from(vec![name; 5]))
    } else {
        Arc::new(StringArray::from(vec![name; 5]))
    };
    let result = FunctionValueType::new(expected.data_type().clone(), false);
    call.request.expected_result_type = Some(&result);
    let kernel = super::prepare(&call);
    assert_eq!(
        kernel.contract().effects().argument_control,
        ArgumentControl::OrderedNull
    );
    assert_eq!(
        kernel.contract().effects().null_behavior,
        FunctionNullBehavior::CalledOnNull
    );
    assert_eq!(kernel.contract().value_argument_types().len(), 1);
    check_scalar(&ScalarCase::new(
        call,
        5,
        &[EvaluatedArgument::Column(&input)],
        &result,
        Some(&expected),
        &vec![ExpectedRow::Value; 5],
    ))
    .unwrap();
}

#[test]
fn null_values_keep_their_nested_declaration_and_input_demand() {
    for view in [false, true] {
        let list = DataType::List(Arc::new(Field::new(
            "item",
            if view {
                DataType::Utf8View
            } else {
                DataType::Utf8
            },
            true,
        )));
        let row = DataType::Struct(
            vec![
                Field::new("x\"y", list.clone(), true),
                Field::new("", DataType::Decimal128(9, 2), false),
            ]
            .into(),
        );
        check(
            FunctionValueType::new(list.clone(), true),
            "array(varchar)",
            view,
        );
        check(
            FunctionValueType::new(row.clone(), true),
            r#"row("x""y" array(varchar), decimal(9,2))"#,
            view,
        );
        check(
            FunctionValueType::new(DataType::Null, true),
            "unknown",
            view,
        );
        check(
            FunctionValueType::try_with_logical_type(
                DataType::LargeBinary,
                true,
                ValueLogicalType::Variant,
            )
            .unwrap(),
            "variant",
            view,
        );
    }
}
