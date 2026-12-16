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

//! Development fixtures for the complete builtin catalogue.

use novarocks_functions::{
    EngineFunctionCatalogBuilder, PureEngineFunctionCatalog, validate_installed_operator_functions,
};

// Use the same checked installation and declaration closure as Server.
pub fn shared_installed_builtin_owner_catalogue() -> std::sync::Arc<PureEngineFunctionCatalog> {
    static SHARED: std::sync::OnceLock<std::sync::Arc<PureEngineFunctionCatalog>> =
        std::sync::OnceLock::new();
    std::sync::Arc::clone(
        SHARED.get_or_init(|| std::sync::Arc::new(installed_builtin_owner_catalogue())),
    )
}

pub fn installed_builtin_owner_catalogue() -> PureEngineFunctionCatalog {
    let metadata = crate::builtin_engine_function_catalog();
    let control = novarocks_functions::testkit::CompileRecorder::new(None);
    let mut builder = EngineFunctionCatalogBuilder::with_session_scalars(metadata);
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

/// Seal only the selected scalar definitions and their original checked installations.
pub fn scalar_subset(names: &[&str]) -> PureEngineFunctionCatalog {
    let metadata = crate::builtin_engine_function_catalog();
    let mut builder = EngineFunctionCatalogBuilder::new();
    let mut ids = Vec::new();
    for name in names {
        let definition = metadata
            .definition(name, novarocks_functions::FunctionKind::Scalar)
            .unwrap();
        ids.push(
            definition
                .binding_declaration()
                .unwrap()
                .function_id()
                .clone(),
        );
        builder.register(definition.clone()).unwrap();
    }
    builder
        .seal_checked_pure(
            metadata
                .checked_pure_installations()
                .filter(|entry| ids.contains(&entry.identity().function)),
        )
        .unwrap()
}

pub fn rng_subset() -> PureEngineFunctionCatalog {
    scalar_subset(&["rand"])
}
