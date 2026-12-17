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

//! Real contributions for private execution fixtures.

use std::sync::LazyLock;

use novarocks_functions::{
    FunctionBundleContributor, PureEngineFunctionCatalog, testkit::scalar_subset,
};
use novarocks_numeric_functions::NumericFunctions;
use novarocks_value_functions::ValueFunctions;

pub(crate) use novarocks_functions::builtin::catalogue::LegacyBuiltinFunctions;
pub(crate) use novarocks_functions::testkit::{
    bundle_metadata as metadata, installed_bundles as installed,
};

pub(crate) fn scalars(
    bundles: &[&dyn FunctionBundleContributor],
    names: &[&str],
) -> PureEngineFunctionCatalog {
    scalar_subset(&metadata(bundles), names)
}

pub(crate) fn random() -> PureEngineFunctionCatalog {
    scalars(&[&NumericFunctions], &["rand"])
}

/// Fragment authors bind, seal and lower these same arithmetic and predicate calls.
pub(crate) fn operators() -> &'static PureEngineFunctionCatalog {
    use novarocks_scalar_types::OperatorFunction::*;
    static FUNCTIONS: LazyLock<PureEngineFunctionCatalog> = LazyLock::new(|| {
        scalars(
            &[&NumericFunctions, &ValueFunctions],
            &[Add, Multiply, Modulo, LessThan, GreaterThan].map(|op| op.catalog_name()),
        )
    });
    &FUNCTIONS
}
