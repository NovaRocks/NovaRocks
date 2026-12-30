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

//! Builtin functions on typed scalar values.

mod control;
mod in_list_owner;
mod nullif_owner;
use novarocks_functions::{
    EngineFunctionCatalogBuilder, FunctionBundleContributor, FunctionCatalogError,
    FunctionFailureBehavior, FunctionIntrinsicRowError, FunctionVisibility, FunctionVolatility,
    KernelDiagnostic, KernelFailure,
    authoring::{
        ArgumentControl, FunctionEffectDeclaration, FunctionInstanceState, FunctionNullBehavior,
        ObservableEffects, ScalarFunctionFacts, ScalarOverload, ScalarPartialDefinition,
    },
};

mod comparison;
mod extrema;
mod ip_address;
mod typeof_value;
mod uuid;
mod variant;

pub struct ValueFunctions;

impl FunctionBundleContributor for ValueFunctions {
    fn contribute(
        &self,
        builder: &mut EngineFunctionCatalogBuilder,
    ) -> Result<(), FunctionCatalogError> {
        control::register(builder)?;
        builder.register(nullif_owner::definition()?)?;
        builder.register(in_list_owner::definition()?)?;
        contribute_values(builder)?;
        contribute_comparisons(builder)
    }
}

fn contribute_values(
    builder: &mut EngineFunctionCatalogBuilder,
) -> Result<(), FunctionCatalogError> {
    typeof_value::contribute(builder)?;
    uuid::contribute(builder)?;
    ip_address::contribute(builder)?;
    variant::contribute(builder)
}

fn contribute_comparisons(
    builder: &mut EngineFunctionCatalogBuilder,
) -> Result<(), FunctionCatalogError> {
    comparison::contribute(builder)?;
    extrema::contribute(builder)
}

fn register(
    builder: &mut EngineFunctionCatalogBuilder,
    name: &'static str,
    visibility: FunctionVisibility,
    overloads: Vec<ScalarOverload>,
) -> Result<(), FunctionCatalogError> {
    builder.register_partial_scalar(
        "value-functions",
        ScalarPartialDefinition {
            facts: ScalarFunctionFacts {
                name,
                visibility,
                description: "",
            },
            overloads,
        },
    )
}

fn effects(
    null_behavior: FunctionNullBehavior,
    own_row_error: FunctionIntrinsicRowError,
) -> FunctionEffectDeclaration {
    FunctionEffectDeclaration {
        value_stability: FunctionVolatility::Immutable,
        own_row_error,
        failure_behavior: FunctionFailureBehavior::Propagate,
        null_behavior,
        argument_control: ArgumentControl::OrderedNull,
        instance_state: FunctionInstanceState::None,
        observable_effects: ObservableEffects::NONE,
        environment_dependencies: Box::new([]),
    }
}

fn invalid(message: &str) -> KernelFailure {
    KernelFailure::InvalidProgram(KernelDiagnostic::new(message))
}
