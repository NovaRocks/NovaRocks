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

//! Assembly of the builtin function bundles.

use std::sync::LazyLock;

use novarocks_aggregate_functions::AggregateFunctions;
use novarocks_functions::{
    EngineFunctionCatalog, EngineFunctionCatalogBuilder, FunctionBundleContributor,
    FunctionCatalogError,
};

use novarocks_collection_functions::CollectionFunctions;
use novarocks_conversion_functions::ConversionFunctions;
use novarocks_json_functions::JsonFunctions;
use novarocks_numeric_functions::NumericFunctions;
use novarocks_string_functions::StringFunctions;
use novarocks_temporal_functions::TemporalFunctions;
use novarocks_value_functions::ValueFunctions;

#[cfg(novarocks_dev_controls)]
pub mod testkit;

pub fn contribute_builtin_functions(
    builder: &mut EngineFunctionCatalogBuilder,
) -> Result<(), FunctionCatalogError> {
    // Design: ADR-0328 (docs/adr/ADR-0328-unify-arithmetic-selection-and-retire-internal-wide-operators.md)
    // The bundle and author order determines the candidate order for shared
    // names. Review the selected bindings when changing this order.
    NumericFunctions.contribute(builder)?;
    StringFunctions.contribute(builder)?;
    CollectionFunctions.contribute(builder)?;
    novarocks_color_functions::ColorFunctions.contribute(builder)?;
    novarocks_digest_functions::DigestFunctions.contribute(builder)?;
    TemporalFunctions.contribute(builder)?;
    ValueFunctions.contribute(builder)?;
    ConversionFunctions.contribute(builder)?;
    JsonFunctions.contribute(builder)?;
    novarocks_system_functions::SystemFunctions.contribute(builder)?;
    novarocks_mv_functions::MvFunctions.contribute(builder)?;
    novarocks_window_functions::WindowFunctions.contribute(builder)?;
    AggregateFunctions.contribute(builder)?;
    builder.finish_partial_scalars()
}

pub fn build_builtin_engine_function_catalog() -> Result<EngineFunctionCatalog, FunctionCatalogError>
{
    let mut builder = EngineFunctionCatalogBuilder::new();
    contribute_builtin_functions(&mut builder)?;
    builder.seal_bound()
}

static BUILTIN_ENGINE_FUNCTION_CATALOG: LazyLock<EngineFunctionCatalog> = LazyLock::new(|| {
    build_builtin_engine_function_catalog().expect("builtin engine function catalog must be valid")
});

pub fn builtin_engine_function_catalog() -> &'static EngineFunctionCatalog {
    &BUILTIN_ENGINE_FUNCTION_CATALOG
}
