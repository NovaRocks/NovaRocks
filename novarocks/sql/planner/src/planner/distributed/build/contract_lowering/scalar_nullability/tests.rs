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

//! Observe positional rebinding in the private scalar nullability transaction.

use super::*;
use arrow::datatypes::{DataType, Field};
use novarocks_functions::{
    FunctionArgument, FunctionBindingRequest, FunctionKind, FunctionValueType,
};
use novarocks_scalar_types::{DecimalOverflowPolicy, ValueKind};

#[test]
fn row_constructor_constraint_rebinds_actual_nullability_in_original_positions() {
    let control = crate::compiler::SqlCompileControl::unbounded();
    let catalogue = test_metadata![Collection].clone();
    let original = FunctionValueType::new(
        DataType::Struct(
            vec![
                Field::new("ID", DataType::Int32, false),
                Field::new("", DataType::Utf8, true),
            ]
            .into(),
        ),
        false,
    );
    let mut arguments = [
        FunctionArgument::Value {
            value_type: FunctionValueType::new(DataType::Int32, false),
            constant: None,
        },
        FunctionArgument::Value {
            value_type: FunctionValueType::new(DataType::Utf8, true),
            constant: None,
        },
    ];
    let selected = catalogue
        .resolve_bound_trusted(
            "row",
            FunctionKind::Scalar,
            FunctionBindingRequest {
                arguments: &arguments,
                logical_argument_count: arguments.len(),
                expected_result_type: Some(&original),
            },
            &control,
        )
        .unwrap();
    let binding = SqlFunctionBinding::from_plan_with_constraint(
        crate::binding::PlanBindingAuthority::Test,
        selected,
        DecimalOverflowPolicy::OutputNull,
        crate::binding::SqlResultConstraintOrigin::RowConstructor,
        Some(original.clone()),
    );

    arguments[0] = FunctionArgument::Value {
        value_type: FunctionValueType::new(DataType::Int32, true),
        constant: None,
    };
    let mut work = CompileCheckpoints::try_new(&control, CompilePhase::LowerProgram).unwrap();
    let actual = current_constraint(&binding, &arguments, &mut work)
        .unwrap()
        .unwrap();
    work.finish().unwrap();
    assert_eq!(binding.result_constraint(), Some(&original));
    assert!(!actual.nullable());
    let ValueKind::Struct(fields) = actual.value_type().kind() else {
        panic!("the revised constraint is a ROW");
    };
    assert_eq!(fields[0].row_name(), Some("ID"));
    assert!(fields[0].value_type().nullable());
    assert_eq!(fields[1].row_name(), None);
    assert_eq!(actual.child_at(1), original.child_at(1));
}
