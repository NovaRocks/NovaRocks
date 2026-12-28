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

//! Dedicated window functions. Aggregate windows belong to their aggregate families.

use novarocks_functions::{
    EngineFunctionCatalogBuilder, FunctionBundleContributor, FunctionCatalogError, FunctionKind,
    FunctionVisibility, PureImplementationId, PureKernelAbi,
    authoring::{
        FunctionEffectDeclaration, Implementation, Signature,
        fixed::{FixedRegistration, FixedRules, WindowArguments, fixed_registration},
    },
};

mod frame_offset;
mod window_default;
mod window_ntile;
mod window_ntile_owner;
mod window_offset;
mod window_offset_owner;
mod window_ranking;
mod window_ranking_owner;
mod window_selection;
mod window_value;
mod window_value_owner;
#[cfg(test)]
mod window_value_tests;

pub struct WindowFunctions;

impl FunctionBundleContributor for WindowFunctions {
    fn contribute(
        &self,
        builder: &mut EngineFunctionCatalogBuilder,
    ) -> Result<(), FunctionCatalogError> {
        frame_offset::register(builder)?;
        window_ranking_owner::register(builder)?;
        window_ntile_owner::register(builder)?;
        window_offset_owner::register(builder)?;
        window_value_owner::register(builder)
    }
}

fn registration(
    name: &str,
    signatures: impl IntoIterator<Item = Signature>,
    effects: FunctionEffectDeclaration,
    window_arguments: Option<WindowArguments>,
) -> Result<FixedRegistration, FunctionCatalogError> {
    fixed_registration(
        name,
        FunctionKind::Window,
        FunctionVisibility::Public,
        signatures,
        FixedRules {
            window_arguments,
            ..Default::default()
        },
        Implementation::Installed {
            effects,
            implementation: PureImplementationId::try_new(format!(
                "builtin.window/{name}/selected-v1"
            ))?,
            abi: PureKernelAbi::WindowV1,
        },
    )
}
