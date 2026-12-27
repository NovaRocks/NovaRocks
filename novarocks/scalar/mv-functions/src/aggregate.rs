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

//! The private state machine uses one exchange overload per operation.
use novarocks_functions::{
    authoring::{FunctionDependency, Implementation, ProtocolOverload, register_overloads},
    *,
};
use novarocks_scalar_types::{
    AggregateStateArgumentContract, ArgumentControl, FunctionEffectDeclaration,
    FunctionInstanceState, FunctionIntrinsicRowError, FunctionNullBehavior, ObservableEffects,
};
fn effects() -> FunctionEffectDeclaration {
    FunctionEffectDeclaration {
        value_stability: FunctionVolatility::Immutable,
        own_row_error: FunctionIntrinsicRowError::NotRowEvaluated,
        failure_behavior: FunctionFailureBehavior::Propagate,
        null_behavior: FunctionNullBehavior::CalledOnNull,
        argument_control: ArgumentControl::Aggregate,
        instance_state: FunctionInstanceState::AggregateInstance,
        observable_effects: ObservableEffects::NONE,
        environment_dependencies: Box::new([]),
    }
}

pub(super) fn register(
    name: &str,
    arguments: &str,
    result: &str,
    intermediate_pattern: &str,
    state_format: AggregateStateFormatIdentity,
    dependency: FunctionDependency,
    version: &str,
) -> Result<
    (
        FunctionBindingDeclaration,
        [PureImplementationDeclaration; 1],
    ),
    FunctionCatalogError,
> {
    let signature = if arguments.contains("->") {
        arguments.into()
    } else {
        format!("{arguments}->{result}").into_boxed_str()
    };
    let registration = register_overloads(
        name,
        FunctionKind::Aggregate,
        FunctionVisibility::Hidden,
        [ProtocolOverload {
            variant: (),
            signature,
            result_pattern: result.into(),
            display: vec![],
            implementation: Implementation::Installed {
                effects: effects(),
                implementation: PureImplementationId::try_new(format!(
                    "builtin.aggregate/{name}/{version}"
                ))?,
                abi: PureKernelAbi::AggregateV1,
            },
            aggregate: Some((
                AggregateBindingDeclaration {
                    state_argument_contract: AggregateStateArgumentContract::ExactSignature,
                    intermediate_pattern: intermediate_pattern.into(),
                    state_format,
                },
                AggregateOverloadFacts {
                    semantics: None,
                    dependencies: vec![dependency],
                },
            )),
        }],
        None,
    )?;
    Ok((
        registration.declaration,
        registration
            .implementations
            .try_into()
            .expect("one installed state operation"),
    ))
}
