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
use novarocks_functions::{
    EngineFunctionCatalogBuilder, FunctionArgument, FunctionBindingError, FunctionCatalogError,
    FunctionIntrinsicRowError, FunctionValueType,
    authoring::{
        Signature, TypeSpec,
        fixed::{FixedRules, register_metadata},
    },
};
use novarocks_scalar_types::CompileCheckpoints;

use novarocks_scalar_types::ValueLogicalType;
fn check_document(
    _: &[FunctionArgument],
    argument_types: &[FunctionValueType],
    _: &mut CompileCheckpoints<'_>,
) -> Result<(), FunctionBindingError> {
    let Some(document) = argument_types.first() else {
        return Err(FunctionBindingError::NoMatchingOverload);
    };
    let admitted = document.data_type() == &DataType::Null
        || match document.logical_type() {
            ValueLogicalType::Physical => {
                matches!(
                    document.data_type(),
                    DataType::Utf8 | DataType::Utf8View | DataType::LargeUtf8
                )
            }
            ValueLogicalType::Json => true,
            _ => false,
        };
    if !admitted {
        return Err(FunctionBindingError::NoMatchingOverload);
    }
    Ok(())
}
pub(super) fn register(
    builder: &mut EngineFunctionCatalogBuilder,
) -> Result<(), FunctionCatalogError> {
    // Accessors preserve the original JSON or textual document declaration.
    // Its carrier can differ from the path's text carrier.
    let accessors: &[(&[&str], TypeSpec)] = &[
        (&["get_json_bool", "json_exists"], TypeSpec::Boolean),
        (&["get_json_int"], TypeSpec::Int64),
        (&["get_json_double"], TypeSpec::Float64),
        (&["json_length"], TypeSpec::Int64),
        (&["get_json_string", "get_json_object"], TypeSpec::Utf8),
    ];

    for (names, ret) in accessors {
        for name in *names {
            register_metadata(
                builder,
                name,
                [Signature::new(
                    vec![TypeSpec::AnyType, TypeSpec::Utf8],
                    ret.clone(),
                )],
                FixedRules {
                    check: Some(check_document),
                    ..Default::default()
                },
                FunctionIntrinsicRowError::NoRowError,
            )?;
        }
    }
    register_metadata(
        builder,
        "json_query",
        [Signature::new(
            vec![TypeSpec::AnyType, TypeSpec::Utf8],
            TypeSpec::Json,
        )],
        FixedRules {
            check: Some(check_document),
            domain: Some(ValueLogicalType::Json),
            ..Default::default()
        },
        FunctionIntrinsicRowError::NoRowError,
    )?;
    register_metadata(
        builder,
        "json_keys",
        [Signature::new(vec![TypeSpec::AnyType], TypeSpec::Utf8)],
        FixedRules {
            check: Some(check_document),
            ..Default::default()
        },
        FunctionIntrinsicRowError::NoRowError,
    )
}
