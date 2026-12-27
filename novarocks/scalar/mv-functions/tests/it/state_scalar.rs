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

use arrow_schema::DataType;
use novarocks_functions::*;
fn value_argument(
    data_type: DataType,
    nullable: bool,
    constant: Option<novarocks_functions::ConstantValue>,
) -> FunctionArgument {
    FunctionArgument::Value {
        value_type: FunctionValueType::from_legacy_declared_projection(data_type, nullable),
        constant,
    }
}

#[test]
fn mv_state_scalar_owners_validate_their_original_argument_channels() {
    let catalog = testkit::bundle_metadata(&[&novarocks_mv_functions::MvFunctions]);
    let control = novarocks_functions::binding_test_control();
    let select = |name, arguments: &[FunctionArgument]| {
        catalog.resolve_bound_user(
            name,
            FunctionKind::Scalar,
            FunctionBindingRequest {
                arguments,
                logical_argument_count: arguments.len(),
                expected_result_type: None,
            },
            control,
        )
    };
    for (name, arguments) in [
        (
            "count_state_union",
            vec![
                value_argument(DataType::Binary, false, None),
                value_argument(DataType::LargeBinary, false, None),
            ],
        ),
        (
            "avg_state_visible",
            vec![
                value_argument(DataType::Binary, false, None),
                value_argument(DataType::Binary, false, None),
                value_argument(DataType::Int64, false, None),
                value_argument(DataType::Float64, true, None),
            ],
        ),
        (
            "state_all_zero",
            vec![value_argument(DataType::Int64, false, None)],
        ),
        (
            "mv_group_row_id",
            vec![
                value_argument(DataType::Int32, false, None),
                value_argument(DataType::Utf8, false, None),
            ],
        ),
    ] {
        select(name, &arguments).unwrap_or_else(|error| panic!("{name}: {error}"));
    }
    for (name, arguments) in [
        ("mv_group_row_id", vec![]),
        (
            "count_state_visible",
            vec![value_argument(DataType::Utf8, false, None)],
        ),
        (
            "count_state_visible",
            vec![value_argument(DataType::Null, true, None)],
        ),
        (
            "state_all_zero",
            vec![value_argument(DataType::Int32, false, None)],
        ),
        (
            "avg_state_visible",
            vec![
                value_argument(DataType::Binary, false, None),
                value_argument(DataType::Binary, false, None),
                value_argument(DataType::Int32, false, None),
            ],
        ),
    ] {
        assert!(
            matches!(
                select(name, &arguments),
                Err(FunctionBindingError::NoMatchingOverload)
            ),
            "{name}"
        );
    }
}
