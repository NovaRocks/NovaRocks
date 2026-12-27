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

//! An identity with a deliberately loose preimage, installed only by SQL tests.

use novarocks_functions::{
    EngineFunctionCatalogBuilder, FunctionBindingRequest, FunctionBundleContributor,
    FunctionCatalogError, FunctionFailureBehavior, FunctionIntrinsicRowError, FunctionVisibility,
    FunctionVolatility, KernelFailure, PureImplementationId, ScalarCallContract,
    authoring::{
        ArgumentControl, FunctionEffectDeclaration, FunctionInstanceState, FunctionNullBehavior,
        ObservableEffects, PureCompileControl, ScalarFunctionFacts, ScalarImplementation,
        ScalarOverload, ScalarPartialDefinition, ScalarResultType, Signature, TypeSpec,
        row::{Date, RowFailure, RowFunction, RowKernelFactory, RowResult, RowWork},
    },
    preimage::{Exactness, Projection, Range, Ranges},
};

pub(crate) struct Conservative;

impl FunctionBundleContributor for Conservative {
    fn contribute(
        &self,
        builder: &mut EngineFunctionCatalogBuilder,
    ) -> Result<(), FunctionCatalogError> {
        builder.register_partial_scalar(
            "test-calendar",
            ScalarPartialDefinition {
                facts: ScalarFunctionFacts {
                    name: "loose_date",
                    visibility: FunctionVisibility::Public,
                    description: "",
                },
                overloads: vec![ScalarOverload {
                    dependencies: Vec::new(),
                    may_raise_invocation_data: false,
                    signature: Signature::new(vec![TypeSpec::Date], TypeSpec::Date),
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
                    implementation_id: PureImplementationId::try_new("test/loose_date/v1")?,
                    result_type: Some(|arguments, _, _| {
                        Ok(ScalarResultType::Declared {
                            nullable: arguments[0].nullable(),
                        })
                    }),
                    static_row_error: None,
                    refine_effects: None,
                    preimage: Some(|binding| {
                        let input = binding.input.clone();
                        Ok(Some(binding.bind(true, move |_, work| {
                            use std::ops::Bound::Unbounded;
                            Ok(Some(Projection {
                                ranges: Ranges::new(
                                    input.clone(),
                                    vec![Range {
                                        low: Unbounded,
                                        high: Unbounded,
                                    }],
                                    work,
                                )?,
                                exactness: Exactness::Conservative,
                            }))
                        })))
                    }),
                    implementation: ScalarImplementation::Row(RowKernelFactory::new(Self)),
                }],
            },
        )
    }
}

impl RowFunction for Conservative {
    type Inputs = Date;
    type Output = Date;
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
        value: Option<i32>,
        _: &mut (),
        _: &'row RowWork<'control>,
    ) -> Result<RowResult<i32>, RowFailure> {
        Ok(value.map_or(RowResult::Null, RowResult::Value))
    }
}
