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

//! Development fixtures for installed function calls.

mod call;
mod control;
mod counting_allocator;
pub mod scalar;

pub use call::*;
pub use control::*;
pub use counting_allocator::CountingAllocator;

use crate::{
    EngineFunctionCatalogBuilder, FunctionId, FunctionKind, FunctionOverloadId,
    InstalledPureKernel, PureEngineFunctionCatalog, PureImplementationDeclaration,
    PureImplementationId, PureKernelAbi,
};
#[cfg(test)]
use novarocks_scalar_types::{CompileControlError, CompilePhase, PureCompileControl};

pub fn rng_subset() -> PureEngineFunctionCatalog {
    let mut bundle = EngineFunctionCatalogBuilder::new();
    crate::builtin::catalogue::contribute_legacy_builtin_functions(&mut bundle).unwrap();
    let definition = bundle
        .definition("rand", FunctionKind::Scalar)
        .unwrap()
        .clone();
    let mut builder = EngineFunctionCatalogBuilder::new();
    builder.register(definition).unwrap();
    // This deliberately seals a real RAND-only subset, not the Server catalogue.
    // These independent records name the actual installed implementation ABI.
    builder
        .seal_pure(
            [
                "builtin.scalar/rand/()->f64;strict;legacy",
                "builtin.scalar/rand/(i8)->i8;strict;coerce",
                "builtin.scalar/rand/(i16)->i16;strict;coerce",
                "builtin.scalar/rand/(i32)->i32;strict;coerce",
                "builtin.scalar/rand/(i64)->i64;strict;coerce",
            ]
            .into_iter()
            .map(|overload| InstalledPureKernel {
                function: FunctionId::try_new("builtin.scalar/rand/v1").unwrap(),
                kind: FunctionKind::Scalar,
                implementation: PureImplementationDeclaration {
                    overload: FunctionOverloadId::try_new(overload).unwrap(),
                    implementation: PureImplementationId::try_new(
                        "builtin.scalar/rand/selected-v1",
                    )
                    .unwrap(),
                    abi: PureKernelAbi::ScalarV1,
                },
                aggregate_state_format: None,
            }),
        )
        .unwrap()
}

/// Compose the original ABS adapter with one narrower support rule for a
/// compatibility test. The process declarations remain the same.
pub fn catalogue_with_restricted_i32_abs(
    metadata: &crate::EngineFunctionCatalog,
) -> crate::EngineFunctionCatalog {
    let mut builder = EngineFunctionCatalogBuilder::new();
    for definition in metadata.definitions() {
        let definition =
            if definition.canonical_name() == "abs" && definition.kind() == FunctionKind::Scalar {
                crate::builtin::definition_with_restricted_i32(definition).unwrap()
            } else {
                definition.clone()
            };
        builder.register(definition).unwrap();
    }
    builder.seal_bound().unwrap()
}

#[cfg(test)]
struct FixtureCompileControl;

#[cfg(test)]
impl PureCompileControl for FixtureCompileControl {
    fn checkpoint(&self, _: CompilePhase, _: u32) -> Result<(), CompileControlError> {
        Ok(())
    }
}

#[cfg(test)]
// Use the same checked installation and declaration closure as Server.
pub fn shared_installed_builtin_owner_catalogue() -> std::sync::Arc<PureEngineFunctionCatalog> {
    static SHARED: std::sync::OnceLock<std::sync::Arc<PureEngineFunctionCatalog>> =
        std::sync::OnceLock::new();
    std::sync::Arc::clone(
        SHARED.get_or_init(|| std::sync::Arc::new(installed_builtin_owner_catalogue())),
    )
}

#[cfg(test)]
pub fn installed_builtin_owner_catalogue() -> PureEngineFunctionCatalog {
    let metadata = crate::builtin::catalogue::builtin_engine_function_catalog();
    let control = FixtureCompileControl;
    let mut builder = EngineFunctionCatalogBuilder::new();
    for definition in metadata.definitions() {
        if definition.pure_definition_exclusion().is_none() {
            builder.register(definition.clone()).unwrap();
        }
    }
    let catalog = builder
        .seal_checked_pure(metadata.checked_pure_installations())
        .unwrap();
    crate::validate_installed_operator_functions(&catalog, &control).unwrap();
    catalog
}
