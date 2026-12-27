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

use novarocks_functions::{
    FunctionKind, PureEngineFunctionCatalog,
    testkit::{bundle_metadata, installed_functions, scalar_subset},
};
use novarocks_scalar_types::OperatorFunction;
use novarocks_value_functions::ValueFunctions;
use std::sync::{Arc, LazyLock};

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
    let metadata = bundle_metadata(&[&novarocks_window_functions::WindowFunctions]);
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
    let metadata = bundle_metadata(&[&ValueFunctions]);
    Arc::new(scalar_subset(
        &metadata,
        &[OperatorFunction::InList.catalog_name()],
    ))
}
