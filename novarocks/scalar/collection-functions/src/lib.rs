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

#[cfg(novarocks_dev_controls)]
mod array_invocation_diagnostic_probe_owner;
pub mod array_struct_subfield_core;
#[cfg(novarocks_dev_controls)]
pub use projection::array_projection_diagnostic_private_test_catalog;
mod array_invocation_source;
mod array_scalar_diagnostic_source;
mod array_struct_subfield_actual;
mod array_struct_subfield_owner;
#[cfg(test)]
mod array_struct_subfield_owner_tests;
mod array_struct_subfield_port;
mod array_struct_subfield_selected;
mod projection;
mod table_unnest;
mod table_unnest_owner;
#[cfg(test)]
mod table_unnest_tests;
use novarocks_functions::{
    EngineFunctionCatalogBuilder, FunctionBundleContributor, FunctionCatalogError,
    FunctionFailureBehavior, FunctionIntrinsicRowError, FunctionVisibility, FunctionVolatility,
    PureImplementationId,
    authoring::{
        ArgumentControl, FunctionEffectDeclaration, FunctionInstanceState, FunctionNullBehavior,
        ObservableEffects, ScalarFunctionFacts, ScalarImplementation, ScalarOverload,
        ScalarPartialDefinition, ScalarResultType, Signature,
        row::{RowFunction, RowKernelFactory},
    },
};

mod access;
mod collection_lambda;
mod collection_projection;
mod concat;
mod generation;
mod join;
mod map;
mod map_projection;
mod order;
mod relation;
mod structure;

pub struct CollectionFunctions;

impl FunctionBundleContributor for CollectionFunctions {
    fn contribute(
        &self,
        builder: &mut EngineFunctionCatalogBuilder,
    ) -> Result<(), FunctionCatalogError> {
        projection::register(builder)?;
        builder.register(table_unnest_owner::definition()?)?;
        for name in ["none_match", "reduce", "zip_with", "map_zip_with"] {
            let id = novarocks_functions::FunctionOverloadId::try_new(format!(
                "builtin.scalar/{name}/lambda-v1"
            ))
            .expect("valid lambda identity");
            builder.register_name_diagnostic(
                name,
                novarocks_functions::NameDiagnostic::UnavailableLambda(id),
            )?;
        }
        collection_projection::register(builder)?;
        generation::register(builder)?;
        access::register(builder)?;
        structure::register(builder)?;
        map::register(builder)?;
        map_projection::register(builder)?;
        relation::register(builder)?;
        order::register(builder)?;
        collection_lambda::register(builder)?;
        concat::register(builder)?;
        join::register(builder)?;
        Ok(())
    }
}

/// Shared implementation facts of the overloads contributed for one name.
struct Profile {
    name: &'static str,
    implementation_id: PureImplementationId,
}

impl Profile {
    fn new(name: &'static str) -> Result<Self, FunctionCatalogError> {
        Ok(Self {
            name,
            implementation_id: PureImplementationId::try_new(format!(
                "builtin.scalar/{name}/selected-v1"
            ))?,
        })
    }

    fn row(
        &self,
        signature: Signature,
        own_row_error: FunctionIntrinsicRowError,
        body: impl RowFunction,
    ) -> ScalarOverload {
        self.overload(signature, own_row_error, RowKernelFactory::new(body))
    }

    fn overload(
        &self,
        signature: Signature,
        own_row_error: FunctionIntrinsicRowError,
        kernel: RowKernelFactory,
    ) -> ScalarOverload {
        ScalarOverload {
            dependencies: Vec::new(),
            may_raise_invocation_data: false,
            signature,
            effects: FunctionEffectDeclaration {
                value_stability: FunctionVolatility::Immutable,
                own_row_error,
                failure_behavior: FunctionFailureBehavior::Propagate,
                null_behavior: FunctionNullBehavior::Strict,
                argument_control: ArgumentControl::OrderedNull,
                instance_state: FunctionInstanceState::None,
                observable_effects: ObservableEffects::NONE,
                environment_dependencies: Box::new([]),
            },
            implementation_id: self.implementation_id.clone(),
            result_type: Some(|_, _, _| Ok(ScalarResultType::Declared { nullable: true })),
            static_row_error: None,
            refine_effects: None,
            implementation: ScalarImplementation::Row(kernel),
        }
    }

    fn install(
        &self,
        builder: &mut EngineFunctionCatalogBuilder,
        visibility: FunctionVisibility,
        overloads: Vec<ScalarOverload>,
    ) -> Result<(), FunctionCatalogError> {
        builder.register_partial_scalar(
            "collection-functions",
            ScalarPartialDefinition {
                facts: ScalarFunctionFacts {
                    name: self.name,
                    visibility,
                    description: "",
                },
                overloads,
            },
        )
    }
}
