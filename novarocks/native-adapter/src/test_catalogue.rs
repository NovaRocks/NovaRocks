// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied. See the License for the
// specific language governing permissions and limitations
// under the License.

//! Host fixtures keep the real checked installation for each package's calls.

use novarocks_execution::runtime::function_set::{
    ExecutionFunctionSetBuilder, SealedExecutionFunctionSet,
};
use novarocks_functions::{
    FunctionKind, PureEngineFunctionCatalog,
    builtin::catalogue::LegacyBuiltinFunctions,
    testkit::{bundle_metadata, installed_functions, scalar_subset},
};
use novarocks_numeric_functions::NumericFunctions;
use novarocks_scalar_types::OperatorFunction;
use novarocks_value_functions::ValueFunctions;
use std::sync::{Arc, LazyLock};

/// Non-empty process metadata for tests that do not look up a runtime function.
pub(crate) fn execution_function_set() -> Arc<SealedExecutionFunctionSet> {
    let mut builder = ExecutionFunctionSetBuilder::new();
    builder
        .catalog_builder_mut()
        .register(
            rand_subset()
                .metadata()
                .definition("rand", FunctionKind::Scalar)
                .unwrap()
                .clone(),
        )
        .unwrap();
    Arc::new(builder.seal().unwrap())
}

pub(crate) fn rand_subset() -> PureEngineFunctionCatalog {
    static RAND: LazyLock<PureEngineFunctionCatalog> =
        LazyLock::new(|| scalar_subset(&bundle_metadata(&[&NumericFunctions]), &["rand"]));
    RAND.clone()
}

pub(crate) fn scan_predicate() -> Arc<PureEngineFunctionCatalog> {
    static PREDICATE: LazyLock<Arc<PureEngineFunctionCatalog>> = LazyLock::new(|| {
        let values = bundle_metadata(&[&ValueFunctions]);
        Arc::new(scalar_subset(
            &values,
            &[OperatorFunction::GreaterThan.catalog_name()],
        ))
    });
    Arc::clone(&PREDICATE)
}

pub(crate) fn row_number() -> Arc<PureEngineFunctionCatalog> {
    let metadata = bundle_metadata(&[&LegacyBuiltinFunctions]);
    Arc::new(installed_functions(|builder| {
        builder.register(
            metadata
                .definition("row_number", FunctionKind::Window)
                .unwrap()
                .clone(),
        )
    }))
}

pub(crate) fn membership() -> Arc<PureEngineFunctionCatalog> {
    let metadata = bundle_metadata(&[&LegacyBuiltinFunctions]);
    Arc::new(scalar_subset(
        &metadata,
        &[OperatorFunction::InList.catalog_name()],
    ))
}
