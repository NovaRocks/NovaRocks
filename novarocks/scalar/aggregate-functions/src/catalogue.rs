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

//! Family-only test catalogues.
use super::AggregateFunctions;
use novarocks_functions::*;
use std::sync::LazyLock;
#[cfg(test)]
pub(crate) fn build_builtin_engine_function_catalog()
-> Result<EngineFunctionCatalog, FunctionCatalogError> {
    let mut builder = EngineFunctionCatalogBuilder::new();
    AggregateFunctions.contribute(&mut builder)?;
    builder.seal_bound()
}

#[cfg(test)]
static BUILTIN_ENGINE_FUNCTION_CATALOG: LazyLock<EngineFunctionCatalog> = LazyLock::new(|| {
    build_builtin_engine_function_catalog().expect("builtin engine function catalog must be valid")
});

#[cfg(test)]
pub(crate) fn builtin_engine_function_catalog() -> &'static EngineFunctionCatalog {
    &BUILTIN_ENGINE_FUNCTION_CATALOG
}

pub(super) fn ndv_invocation_data_test_catalog() -> EngineFunctionCatalog {
    let mut builder = EngineFunctionCatalogBuilder::new();
    super::aggregate_hll_owner::register(&mut builder).unwrap();
    builder.seal().unwrap()
}

pub(super) fn map_agg_private_catalog_for_test() -> EngineFunctionCatalog {
    let mut builder = EngineFunctionCatalogBuilder::new();
    super::aggregate_map_owner::register(&mut builder).unwrap();
    builder.seal_bound().unwrap()
}
#[test]
fn incomplete_aggregate_contribution_cannot_be_sealed_on_its_own() {
    let mut builder = EngineFunctionCatalogBuilder::new();
    crate::AggregateFunctions.contribute(&mut builder).unwrap();
    assert!(matches!(
        builder.seal_pure(std::iter::empty()),
        Err(PureCatalogError::MissingOwner(_)
            | PureCatalogError::Binding(FunctionBindingError::MissingEffectDeclaration(_)))
    ));
}
