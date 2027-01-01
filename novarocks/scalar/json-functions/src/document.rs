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
    EngineFunctionCatalogBuilder, FunctionArgument, FunctionArgumentEvaluation,
    FunctionBindingError, FunctionBindingResolverOwner, FunctionCatalogError, FunctionDefinition,
    FunctionFailureBehavior, FunctionIntrinsicRowError, FunctionKind, FunctionSemantics,
    FunctionValueType, FunctionVisibility, FunctionVolatility,
    authoring::{
        Implementation, Signature, TypeSpec,
        fixed::{FixedRules, fixed_registration, register_metadata},
    },
};
use novarocks_scalar_types::CompileCheckpoints;
use std::sync::Arc;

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

/// SQL reads these names as syntax. A call of a function with such a name,
/// which takes quotes, finds nothing.
fn register_syntax_name(
    builder: &mut EngineFunctionCatalogBuilder,
    name: &str,
    result: TypeSpec,
    domain: Option<ValueLogicalType>,
) -> Result<(), FunctionCatalogError> {
    let registered = fixed_registration(
        name,
        FunctionKind::Scalar,
        FunctionVisibility::Hidden,
        [Signature::new(
            vec![TypeSpec::AnyType, TypeSpec::Utf8],
            result,
        )],
        FixedRules {
            check: Some(check_document),
            domain,
            ..Default::default()
        },
        Implementation::SemanticsOnly(FunctionSemantics {
            volatility: FunctionVolatility::Immutable,
            argument_evaluation: FunctionArgumentEvaluation::Eager,
            failure_behavior: FunctionFailureBehavior::Propagate,
            intrinsic_row_error: FunctionIntrinsicRowError::NoRowError,
        }),
    )?;
    builder.register(FunctionDefinition::bound_with_owner(
        name,
        FunctionVisibility::Hidden,
        registered.declaration,
        FunctionBindingResolverOwner::fixed_scalar(Arc::new(registered.resolver)),
        None,
    )?)
}

pub(super) fn register(
    builder: &mut EngineFunctionCatalogBuilder,
) -> Result<(), FunctionCatalogError> {
    // Accessors preserve the original JSON or textual document declaration.
    // Its carrier can differ from the path's text carrier.
    let accessors: &[(&[&str], TypeSpec)] = &[
        (&["get_json_bool"], TypeSpec::Boolean),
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
    register_syntax_name(builder, "json_exists", TypeSpec::Boolean, None)?;
    register_syntax_name(
        builder,
        "json_query",
        TypeSpec::Json,
        Some(ValueLogicalType::Json),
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
