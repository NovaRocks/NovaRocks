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

//! Only the function authors needed by each fixture.
// Both test targets use these family contributions. The library testkit
// itself cannot depend on the dev-only scalar packages.
#[path = "../../src/test_catalogue.rs"]
mod families;
pub(crate) use families::*;
use novarocks_functions::PureEngineFunctionCatalog;

pub(crate) use novarocks_system_functions::SystemFunctions as System;

pub(crate) fn conversions() -> PureEngineFunctionCatalog {
    scalar_subset(
        &bundle_metadata(&[&Numeric, &Conversion, &Legacy]),
        &[
            "if",
            "coalesce",
            "round",
            novarocks_functions::value_conversion::VALUE_CONVERSION_NAME,
        ],
    )
}

pub(crate) fn predicates() -> PureEngineFunctionCatalog {
    use novarocks_scalar_types::OperatorFunction::*;
    scalar_subset(
        &bundle_metadata(&[&Numeric, &Text, &Value, &Legacy]),
        &[Add, LessThanOrEqual, Like, InList, BooleanNot].map(|op| op.catalog_name()),
    )
}
