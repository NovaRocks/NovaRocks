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

fn resolve_exact_scalar(
    catalog: &EngineFunctionCatalog,
    name: &str,
    arguments: &[FunctionArgument],
) -> ResolvedFunctionBinding {
    catalog
        .resolve_bound_trusted(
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
    let named = [
        value_argument(
            DataType::Utf8,
            false,
            Some(novarocks_functions::testkit::constants::utf8("left", false)),
        ),
        value_argument(DataType::Int64, false, None),
        value_argument(
            DataType::Utf8,
            false,
            Some(novarocks_functions::testkit::constants::utf8(
                "right", false,
            )),
        ),
        value_argument(DataType::Boolean, true, None),
    ];
    let named = resolve_exact_scalar(&catalog, "named_struct", &named);
    let DataType::Struct(fields) = &scalar_result(&named).data_type() else {
        panic!("named_struct must bind a struct result")
    };
    assert_eq!(fields[0].name(), "left");
    assert_eq!(fields[0].data_type(), &DataType::Int64);
    assert_eq!(fields[1].name(), "right");
    assert_eq!(fields[1].data_type(), &DataType::Boolean);
}
