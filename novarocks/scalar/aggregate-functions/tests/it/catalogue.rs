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

use novarocks_functions::FunctionBundleContributor;
use std::sync::LazyLock;

use novarocks_aggregate_functions::AggregateFunctions;
use novarocks_functions::{
    EngineFunctionCatalog, EngineFunctionCatalogBuilder, FunctionCatalogError,
};

pub(super) fn build_builtin_engine_function_catalog()
-> Result<EngineFunctionCatalog, FunctionCatalogError> {
    let mut builder = EngineFunctionCatalogBuilder::new();
    AggregateFunctions.contribute(&mut builder)?;
    builder.seal_bound()
}

pub(super) fn builtin_engine_function_catalog() -> &'static EngineFunctionCatalog {
    static CATALOG: LazyLock<EngineFunctionCatalog> = LazyLock::new(|| {
        build_builtin_engine_function_catalog().expect("aggregate test catalogue must be valid")
    });
    &CATALOG
}
