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

#![cfg_attr(
    test,
    expect(
        clippy::disallowed_methods,
        reason = "Unit tests exercise thread/task mechanics under their original test owners; see ADR-0218."
    )
)]

pub mod connector;

mod provider_failure;
mod pure_catalogue;
mod read_program;
mod read_recipe;
mod write_layout;
mod write_recipe;

pub use pure_catalogue::{
    PureProviderCatalogError, PureProviderManifestEntry, PureProviderProgramCatalog,
    PureProviderProgramDefinition, PureProviderProgramError,
};
pub use read_recipe::{
    ConnectorReadRecipeSplit, ConnectorReadRelationRecipe, ConnectorReadRelationRecipeCompileError,
    ConnectorReadRelationRecipeCompiler,
};
/// Provider-validated input consumed by a local program.
pub type StaticConnectorScan =
    novarocks_connector_types::ConnectorScan<ConnectorReadRelationRecipe>;
pub use read_program::{
    ConnectorReadProgramCompileError, ConnectorReadProgramCompiler, ConnectorReadProgramRecipe,
};
pub use write_layout::{ConnectorWriteLayoutRecipe, ConnectorWriteLayoutRecipeCompiler};
pub use write_recipe::{
    ConnectorWriteRecipe, ConnectorWriteRecipeCompileError, ConnectorWriteRecipeCompiler,
};

#[cfg(test)]
mod provider_compile_tests;

#[cfg(test)]
mod compiled_scan_tests;
