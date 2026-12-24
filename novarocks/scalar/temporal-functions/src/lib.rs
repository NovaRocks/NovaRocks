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

//! Builtin scalar functions over dates and timestamps.

use novarocks_functions::{
    EngineFunctionCatalogBuilder, FunctionBundleContributor, FunctionCatalogError,
};

mod arithmetic;
mod duration;
mod last_day_of_month;

pub struct TemporalFunctions;

impl FunctionBundleContributor for TemporalFunctions {
    fn contribute(
        &self,
        builder: &mut EngineFunctionCatalogBuilder,
    ) -> Result<(), FunctionCatalogError> {
        last_day_of_month::contribute(builder)?;
        arithmetic::contribute(builder)?;
        calendar::contribute(builder)?;
        context::contribute(builder)?;
        duration::contribute(builder)?;
        iso::contribute(builder)?;
        pattern::contribute(builder)
    }
}

mod calendar;
mod context;
mod iso;
mod pattern;

fn overload<S>(
    signature: S,
    implementation_id: &novarocks_functions::PureImplementationId,
    body: novarocks_functions::authoring::row::RowKernelFactory,
    dependencies: &[novarocks_scalar_types::SemanticParameterKey],
    result_type: Option<novarocks_functions::authoring::ResultTypeHook>,
) -> novarocks_functions::authoring::ScalarOverload<S> {
    use novarocks_functions::{
        FunctionFailureBehavior, FunctionIntrinsicRowError, FunctionVolatility,
        authoring::{
            ArgumentControl, FunctionEffectDeclaration, FunctionInstanceState,
            FunctionNullBehavior, ObservableEffects, ScalarImplementation, ScalarOverload,
        },
    };
    ScalarOverload {
        dependencies: Vec::new(),
        may_raise_invocation_data: false,
        signature,
        effects: FunctionEffectDeclaration {
            value_stability: FunctionVolatility::Immutable,
            own_row_error: FunctionIntrinsicRowError::MayRaise,
            failure_behavior: FunctionFailureBehavior::Propagate,
            null_behavior: FunctionNullBehavior::Strict,
            argument_control: ArgumentControl::OrderedNull,
            instance_state: FunctionInstanceState::None,
            observable_effects: ObservableEffects::NONE,
            environment_dependencies: dependencies.into(),
        },
        implementation_id: implementation_id.clone(),
        result_type,
        static_row_error: None,
        preimage: None,
        refine_effects: None,
        implementation: ScalarImplementation::Row(body),
    }
}

fn strict_result(
    args: &[novarocks_functions::FunctionValueType],
    _: &novarocks_functions::FunctionValueType,
    work: &mut novarocks_functions::authoring::CompileCheckpoints<'_>,
) -> Result<
    novarocks_functions::authoring::ScalarResultType,
    novarocks_functions::FunctionBindingError,
> {
    work.step()?;
    Ok(novarocks_functions::authoring::ScalarResultType::Declared {
        nullable: args
            .iter()
            .any(novarocks_functions::FunctionValueType::nullable),
    })
}

fn varchar(name: &'static str) -> novarocks_functions::authoring::TypeSpec {
    use novarocks_functions::authoring::{CharacterKind, CharacterWidth, TypeSpec};
    TypeSpec::Character(CharacterKind::Varchar, CharacterWidth::Argument(name))
}
