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
//! Real SQL package extraction and LocalCompiler results for seam consumers.
use arrow::datatypes::Field;
use novarocks_functions::PureEngineFunctionCatalog;
use novarocks_local_compiler::{
    LocalCompileOptions, compile_fragment, validate_fragment_connectors,
};
use novarocks_local_program::{KernelAbiVersion, LocalProgram};
use novarocks_physical_plan::*;
use novarocks_sql::compiler::SqlAuthoredPhysicalPlan;
use novarocks_sql_testkit::packages::{Control, connectors};
use novarocks_sql_testkit::packages::{source_packages, source_packages_with_declared_read_fields};
use std::{collections::BTreeMap, num::NonZeroUsize, sync::Arc};

pub(super) fn compile_options() -> LocalCompileOptions {
    LocalCompileOptions {
        pipeline_dop: NonZeroUsize::new(1).unwrap(),
        root_sink_dop: Some(NonZeroUsize::new(1).unwrap()),
        kernel_abi: KernelAbiVersion::CURRENT,
        constants: novarocks_sql_testkit::sql_fixture_constant_policy(),
    }
}
pub(super) fn compiler_results(
    source: &SqlAuthoredPhysicalPlan,
    functions: &PureEngineFunctionCatalog,
) -> BTreeMap<FragmentId, Result<LocalProgram, novarocks_local_compiler::FragmentCompileError>> {
    compiler_results_from_packages(source_packages(source), functions)
}
/// Preserve the supplied SQL source's complete multi-field declaration. The
/// original conjunction fixture retains its separate all-nullable contract.
pub(super) fn compiler_results_with_declared_read_fields(
    source: &SqlAuthoredPhysicalPlan,
    declared_fields: &[Field],
    functions: &PureEngineFunctionCatalog,
) -> BTreeMap<FragmentId, Result<LocalProgram, novarocks_local_compiler::FragmentCompileError>> {
    compiler_results_from_packages(
        source_packages_with_declared_read_fields(source, declared_fields),
        functions,
    )
}
fn compiler_results_from_packages(
    packages: BTreeMap<FragmentId, Arc<FragmentPackage>>,
    functions: &PureEngineFunctionCatalog,
) -> BTreeMap<FragmentId, Result<LocalProgram, novarocks_local_compiler::FragmentCompileError>> {
    packages
        .into_iter()
        .map(|(id, package)| {
            (
                id,
                compile_fragment(
                    validate_fragment_connectors(package, &connectors(), &Control).unwrap(),
                    functions,
                    compile_options(),
                    &Control,
                ),
            )
        })
        .collect()
}
pub(super) fn validate_package(
    package: Arc<FragmentPackage>,
) -> novarocks_local_compiler::ConnectorValidatedFragment {
    validate_fragment_connectors(package, &connectors(), &Control).unwrap()
}
