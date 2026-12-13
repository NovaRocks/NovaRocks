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

use std::sync::LazyLock;

use novarocks_functions::{
    EngineFunctionCatalog, EngineFunctionCatalogBuilder, FunctionBundleContributor,
    FunctionCatalogError, PureEngineFunctionCatalog, builtin::catalogue::LegacyBuiltinFunctions,
    validate_installed_operator_functions,
};

use super::scalar_rows::Control;

pub(super) fn build_builtin_engine_function_catalog()
-> Result<EngineFunctionCatalog, FunctionCatalogError> {
    let mut builder = EngineFunctionCatalogBuilder::new();
    LegacyBuiltinFunctions.contribute(&mut builder)?;
    builder.seal_bound()
}

pub(super) fn builtin_engine_function_catalog() -> &'static EngineFunctionCatalog {
    static CATALOG: LazyLock<EngineFunctionCatalog> = LazyLock::new(|| {
        build_builtin_engine_function_catalog().expect("legacy test catalogue must be valid")
    });
    &CATALOG
}

// Use the same checked installation and declaration closure as Server.
pub(super) fn shared_installed_builtin_owner_catalogue() -> std::sync::Arc<PureEngineFunctionCatalog>
{
    static SHARED: std::sync::OnceLock<std::sync::Arc<PureEngineFunctionCatalog>> =
        std::sync::OnceLock::new();
    std::sync::Arc::clone(
        SHARED.get_or_init(|| std::sync::Arc::new(installed_builtin_owner_catalogue())),
    )
}

pub(super) fn installed_builtin_owner_catalogue() -> PureEngineFunctionCatalog {
    let metadata = builtin_engine_function_catalog();
    let control = Control;
    let mut builder = EngineFunctionCatalogBuilder::new();
    for definition in metadata.definitions() {
        if definition.pure_definition_exclusion().is_none() {
            builder.register(definition.clone()).unwrap();
        }
    }
    let catalog = builder
        .seal_checked_pure(metadata.checked_pure_installations())
        .unwrap();
    validate_installed_operator_functions(&catalog, &control).unwrap();
    catalog
}
