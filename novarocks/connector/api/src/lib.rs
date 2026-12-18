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

mod connector_failure;
mod pure_catalogue;
mod read_program;
mod write_layout;
mod write_recipe;

pub use pure_catalogue::{
    PureConnectorCatalogError, PureConnectorManifestEntry, PureConnectorProgramCatalog,
    PureConnectorProgramDefinition, PureConnectorProgramError,
};
pub use read_program::{
    ConnectorReadProgramCompileError, ConnectorReadProgramCompiler, ConnectorReadProgramRecipe,
};
pub use write_layout::{ConnectorWriteLayoutRecipe, ConnectorWriteLayoutRecipeCompiler};
pub use write_recipe::{
    ConnectorWriteRecipe, ConnectorWriteRecipeCompileError, ConnectorWriteRecipeCompiler,
};

#[cfg(test)]
mod connector_compile_tests;
