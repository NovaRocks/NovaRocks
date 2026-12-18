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
fn resolve_exact_scalar(
    catalog: &EngineFunctionCatalog,
    name: &str,
    arguments: &[FunctionArgument],
) -> ResolvedFunctionBinding {
    catalog
        .resolve_bound_user(
            name,
            FunctionKind::Scalar,
            FunctionBindingRequest {
                expected_result_type: None,
                arguments,
                logical_argument_count: arguments.len(),
            },
            novarocks_functions::binding_test_control(),
        )
        .unwrap_or_else(|error| panic!("{name} must bind exactly: {error}"))
}

fn scalar_result(binding: &ResolvedFunctionBinding) -> &FunctionValueType {
    let FunctionResultType::Scalar(result) = &binding.selected.result_type else {
        panic!("scalar binding must have a scalar result")
    };
    result
}

#[test]
fn literal_dependent_dynamic_scalars_freeze_exact_result_shapes() {
    let catalog = testkit::bundle_metadata(&[&novarocks_collection_functions::CollectionFunctions]);
    let row = signature::declared_struct(
        vec![
            (
                "left".into(),
                FunctionValueType::new(DataType::Int64, false),
            ),
            (
                "right".into(),
                FunctionValueType::new(DataType::Boolean, true),
            ),
        ],
        false,
    )
    .unwrap();
    let field = FunctionValueType::new(DataType::Boolean, true);
    for (name, source, expected) in [
        ("__struct_subfield", row.clone(), field.clone()),
        (
            "__array_struct_subfield",
            signature::declared_list(&row, false).unwrap(),
            signature::declared_list(&field, true).unwrap(),
        ),
    ] {
        let arguments = [
            FunctionArgument::Value {
                value_type: source,
                constant: None,
            },
            FunctionArgument::Value {
                value_type: FunctionValueType::new(DataType::Utf8, false),
                constant: Some(testkit::constants::utf8("right", false)),
            },
        ];
        let binding = resolve_exact_scalar(&catalog, name, &arguments);
        assert_eq!(scalar_result(&binding), &expected, "{name}");
    }
}
