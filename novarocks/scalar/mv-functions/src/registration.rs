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

//! Hidden maintenance functions share eager argument demand and the original
//! row error bound. Whole-invocation Data is declared separately per overload.
use novarocks_functions::{
    EngineFunctionCatalogBuilder, FunctionCatalogError, FunctionFailureBehavior,
    FunctionIntrinsicRowError, FunctionVisibility, FunctionVolatility, PureImplementationId,
    authoring::{
        ArgumentControl, FunctionDependency, FunctionEffectDeclaration, FunctionInstanceState,
        FunctionNullBehavior, ObservableEffects, ScalarFunctionFacts, ScalarImplementation,
        ScalarOverload, ScalarPartialDefinition, ValueRelation,
    },
};

pub(super) struct MaintenanceScalar {
    pub name: &'static str,
    pub profile: &'static str,
    pub implementation: &'static str,
    pub signature: ValueRelation,
    pub dependency: Option<FunctionDependency>,
    pub invocation_data: bool,
    pub body: ScalarImplementation,
}

impl MaintenanceScalar {
    pub(super) fn register(
        self,
        builder: &mut EngineFunctionCatalogBuilder,
    ) -> Result<(), FunctionCatalogError> {
        builder.register_partial_scalar(
            "mv",
            ScalarPartialDefinition {
                facts: ScalarFunctionFacts {
                    name: self.name,
                    visibility: FunctionVisibility::Hidden,
                    description: "",
                },
                overloads: vec![ScalarOverload {
                    signature: self.signature,
                    dependencies: self.dependency.into_iter().collect(),
                    may_raise_invocation_data: self.invocation_data,
                    implementation_id: PureImplementationId::try_new(format!(
                        "builtin.scalar/{}/{}",
                        self.name, self.implementation
                    ))?,
                    support_version: self.profile,
                    effects: FunctionEffectDeclaration {
                        value_stability: FunctionVolatility::Immutable,
                        own_row_error: FunctionIntrinsicRowError::MayRaise,
                        failure_behavior: FunctionFailureBehavior::Propagate,
                        null_behavior: FunctionNullBehavior::CalledOnNull,
                        argument_control: ArgumentControl::Eager,
                        instance_state: FunctionInstanceState::None,
                        observable_effects: ObservableEffects::NONE,
                        environment_dependencies: Box::new([]),
                    },
                    result_type: None,
                    static_row_error: None,
                    refine_effects: None,
                    implementation: self.body,
                }],
            },
        )
    }
}
