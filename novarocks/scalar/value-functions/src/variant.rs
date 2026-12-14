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

use novarocks_functions::{
    EngineFunctionCatalogBuilder, FunctionBindingRequest, FunctionCatalogError,
    FunctionFailureBehavior, FunctionIntrinsicRowError, FunctionVisibility, FunctionVolatility,
    KernelFailure, PureImplementationId, ScalarCallContract,
    authoring::{
        ArgumentControl, FunctionEffectDeclaration, FunctionInstanceState, FunctionNullBehavior,
        ObservableEffects, PureCompileControl, ScalarFunctionFacts, ScalarImplementation,
        ScalarOverload, ScalarPartialDefinition, ScalarResultType, Signature, TypeSpec,
        row::{Boolean, RowFailure, RowFunction, RowKernelFactory, RowResult, RowWork, Variant},
    },
    variant_value,
};

pub(super) fn contribute(
    builder: &mut EngineFunctionCatalogBuilder,
) -> Result<(), FunctionCatalogError> {
    builder.register_partial_scalar(
        "value-functions",
        ScalarPartialDefinition {
            facts: ScalarFunctionFacts {
                name: "variant_is_null",
                visibility: FunctionVisibility::Public,
                description: "",
            },
            overloads: vec![ScalarOverload {
                signature: Signature::new(vec![TypeSpec::Variant], TypeSpec::Boolean),
                effects: FunctionEffectDeclaration {
                    value_stability: FunctionVolatility::Immutable,
                    own_row_error: FunctionIntrinsicRowError::NoRowError,
                    failure_behavior: FunctionFailureBehavior::Propagate,
                    null_behavior: FunctionNullBehavior::Strict,
                    argument_control: ArgumentControl::OrderedNull,
                    instance_state: FunctionInstanceState::None,
                    observable_effects: ObservableEffects::NONE,
                    environment_dependencies: Box::new([]),
                },
                implementation_id: PureImplementationId::try_new(
                    "builtin.scalar/variant_is_null/selected-v1",
                )?,
                support_version: "scalar-rows-profile-v1",
                result_type: Some(|arguments, _, _| {
                    Ok(ScalarResultType::Declared {
                        nullable: arguments[0].nullable(),
                    })
                }),
                static_row_error: None,
                refine_effects: None,
                implementation: ScalarImplementation::Row(RowKernelFactory::new(IsNull)),
            }],
        },
    )
}

struct IsNull;

impl RowFunction for IsNull {
    type Inputs = Variant;
    type Output = Boolean;
    type State = ();

    fn prepare(
        &self,
        _: &ScalarCallContract,
        _: FunctionBindingRequest<'_>,
        _: &dyn PureCompileControl,
    ) -> Result<(), KernelFailure> {
        Ok(())
    }

    fn evaluate<'batch, 'row, 'control: 'row>(
        &self,
        _: &(),
        value: Option<&'batch [u8]>,
        _: &mut (),
        _: &'row RowWork<'control>,
    ) -> Result<RowResult<bool>, RowFailure> {
        match value {
            Some(bytes) => Ok(RowResult::Value(variant_value::is_null(bytes)?)),
            None => Ok(RowResult::Null),
        }
    }
}
