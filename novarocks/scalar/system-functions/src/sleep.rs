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

//! Waiting is observable even when every successful non-null result is true.

use std::{sync::Arc, time::Duration};

use arrow_array::Int64Array;
use novarocks_functions::{
    AggregateStateAllocator, EngineFunctionCatalogBuilder, FunctionCatalogError,
    FunctionFailureBehavior, FunctionIntrinsicRowError, FunctionVisibility, FunctionVolatility,
    KernelEvaluationControl, KernelFailure, PureImplementationId, ScalarCallInput, SelectedValues,
    authoring::{
        ArgumentControl, BatchAlgorithm, FunctionEffectDeclaration, FunctionInstanceState,
        FunctionNullBehavior, ObservableEffects, ScalarFunctionFacts, ScalarOverload,
        ScalarPartialDefinition, ScalarResultType, Signature, TypeSpec, batch,
        row::{RowResult, boolean_rows},
    },
    internal, invalid,
};

pub(super) fn register(
    builder: &mut EngineFunctionCatalogBuilder,
) -> Result<(), FunctionCatalogError> {
    builder.register_partial_scalar(
        "system",
        ScalarPartialDefinition {
            facts: ScalarFunctionFacts {
                name: "sleep",
                visibility: FunctionVisibility::Public,
                description: "",
            },
            overloads: vec![ScalarOverload {
                signature: Signature::new(vec![TypeSpec::Int64], TypeSpec::Boolean),
                effects: FunctionEffectDeclaration {
                    value_stability: FunctionVolatility::Volatile,
                    own_row_error: FunctionIntrinsicRowError::NoRowError,
                    failure_behavior: FunctionFailureBehavior::Propagate,
                    null_behavior: FunctionNullBehavior::Strict,
                    argument_control: ArgumentControl::OrderedNull,
                    instance_state: FunctionInstanceState::None,
                    observable_effects: ObservableEffects {
                        controlled_wait: true,
                        ..ObservableEffects::NONE
                    },
                    environment_dependencies: Box::new([]),
                },
                implementation_id: PureImplementationId::try_new(
                    "builtin.scalar/sleep/selected-v1",
                )?,
                support_version: "sleep-profile-v1",
                dependencies: Vec::new(),
                may_raise_invocation_data: false,
                result_type: Some(|_, _, _| Ok(ScalarResultType::Declared { nullable: true })),
                static_row_error: None,
                refine_effects: None,
                implementation: batch(|_, _, _, _| Ok(Sleep)),
            }],
        },
    )
}

struct Sleep;

impl BatchAlgorithm for Sleep {
    type State = ();

    fn initialize(&self, _: Option<Arc<dyn AggregateStateAllocator>>) -> Result<(), KernelFailure> {
        Ok(())
    }

    fn evaluate<'a>(
        &self,
        _: &mut (),
        input: ScalarCallInput<'_, 'a>,
        control: &dyn KernelEvaluationControl,
    ) -> Result<SelectedValues<'a>, KernelFailure> {
        let [argument] = input.arguments() else {
            return Err(invalid("sleep requires exactly one checked value argument"));
        };
        let seconds = argument
            .array()
            .as_any()
            .downcast_ref::<Int64Array>()
            .ok_or_else(|| internal("sleep selected Int64 carrier cannot be downcast"))?;
        boolean_rows(input, control, |ordinal, row, work| {
            let value = seconds.value(argument.value_row(ordinal, row));
            // The control must observe zero seconds and every repeated demand.
            work.flush()?;
            control.wait(Duration::from_secs(value.max(0) as u64))?;
            Ok(RowResult::Value(true))
        })
    }
}
