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

use novarocks_builtin_functions::builtin_engine_function_catalog;
use novarocks_functions::FunctionKind;
use novarocks_scalar_types::{
    CompileControlError, CompilePhase, OperatorFunction, PureCompileControl,
};

struct Control;
impl PureCompileControl for Control {
    fn checkpoint(&self, _: CompilePhase, _: u32) -> Result<(), CompileControlError> {
        Ok(())
    }
}

#[test]
fn binary_operator_resolution_uses_hidden_identity_and_exact_operand_types() {
    use arrow_schema::DataType;
    use novarocks_functions::{
        FunctionArgument, FunctionArgumentType, FunctionBindingError, FunctionBindingRequest,
        FunctionIntrinsicRowError, FunctionResultType, FunctionValueType, FunctionVisibility,
    };

    let metadata = builtin_engine_function_catalog();
    let operator = OperatorFunction::Divide;
    let arguments = [
        FunctionArgument::Value {
            value_type: FunctionValueType::new(DataType::Int16, false),
            constant: None,
        },
        FunctionArgument::Value {
            value_type: FunctionValueType::new(DataType::Decimal128(3, 2), true),
            constant: None,
        },
    ];
    let request = FunctionBindingRequest {
        arguments: &arguments,
        logical_argument_count: 2,
        expected_result_type: None,
    };
    let id = operator.function_id();
    let definition = metadata.definition_by_id(&id).unwrap();
    assert_eq!(definition.visibility(), FunctionVisibility::Hidden);
    assert!(matches!(
        metadata.resolve_bound_user(
            operator.catalog_name(),
            FunctionKind::Scalar,
            request,
            &Control
        ),
        Err(FunctionBindingError::HiddenFunction | FunctionBindingError::UnknownFunction)
    ));
    let selected = metadata
        .resolve_bound_trusted_by_id(&id, FunctionKind::Scalar, request, &Control)
        .unwrap();
    let [
        FunctionArgumentType::Value(left),
        FunctionArgumentType::Value(right),
    ] = &selected.selected.argument_types[..]
    else {
        panic!("binary operator must freeze two value arguments");
    };
    assert_eq!(
        left,
        &FunctionValueType::new(DataType::Decimal128(5, 0), false)
    );
    assert_eq!(
        right,
        &FunctionValueType::new(DataType::Decimal128(3, 2), true)
    );
    assert_eq!(
        selected.selected.result_type,
        FunctionResultType::Scalar(FunctionValueType::new(DataType::Decimal128(13, 6), true)),
    );
    let effects = definition
        .binding_declaration()
        .unwrap()
        .effect_declaration(&selected.selected.overload)
        .unwrap();
    assert_eq!(effects.own_row_error, FunctionIntrinsicRowError::MayRaise);
}

#[test]
fn installed_binary_operators_reject_wide_inputs_and_retired_frozen_overloads() {
    use arrow_schema::DataType;
    use novarocks_functions::{
        FunctionArgument, FunctionBindingError, FunctionBindingRequest, FunctionOverloadId,
        FunctionResultType, FunctionValueType,
    };
    use novarocks_scalar_types::ValueLogicalType;
    let catalog = novarocks_builtin_functions::testkit::shared_installed_builtin_owner_catalogue();
    let fixed = |domain| {
        FunctionValueType::try_with_logical_type(DataType::FixedSizeBinary(16), false, domain)
            .unwrap()
    };
    let wide = fixed(ValueLogicalType::LargeInt);
    let bigint = FunctionValueType::new(DataType::Int64, false);
    let pair = |a: &FunctionValueType, b: &FunctionValueType| {
        [a, b].map(|ty| FunctionArgument::Value {
            value_type: ty.clone(),
            constant: None,
        })
    };
    for operator in [
        OperatorFunction::Add,
        OperatorFunction::Subtract,
        OperatorFunction::Multiply,
        OperatorFunction::Divide,
        OperatorFunction::Modulo,
    ] {
        let id = operator.function_id();
        let positive = pair(&bigint, &bigint);
        let request = FunctionBindingRequest {
            arguments: &positive,
            logical_argument_count: 2,
            expected_result_type: None,
        };
        let mut bound = catalog
            .metadata()
            .resolve_bound_trusted_by_id(&id, FunctionKind::Scalar, request, &Control)
            .unwrap();
        assert_eq!(
            bound.selected.result_type,
            FunctionResultType::Scalar(bigint.clone())
        );
        catalog
            .metadata()
            .validate_bound(&bound, request, &Control)
            .unwrap();
        let retired = FunctionOverloadId::try_new(format!(
            "builtin.scalar/{}/internal-wide-v1",
            operator.catalog_name()
        ))
        .unwrap();
        bound.selected.overload = retired.clone();
        assert_eq!(
            catalog.metadata().validate_bound(&bound, request, &Control),
            Err(FunctionBindingError::UnknownOverload(retired))
        );
        for operand in [
            wide.clone(),
            fixed(ValueLogicalType::Uuid),
            fixed(ValueLogicalType::Physical),
        ] {
            for other in [
                bigint.clone(),
                wide.clone(),
                FunctionValueType::new(DataType::Decimal128(12, 2), false),
            ] {
                for args in [pair(&operand, &other), pair(&other, &operand)] {
                    assert_eq!(
                        catalog
                            .metadata()
                            .resolve_bound_trusted_by_id(
                                &id,
                                FunctionKind::Scalar,
                                FunctionBindingRequest {
                                    arguments: &args,
                                    ..request
                                },
                                &Control
                            )
                            .unwrap_err(),
                        FunctionBindingError::NoMatchingOverload
                    );
                }
            }
        }
    }
}
