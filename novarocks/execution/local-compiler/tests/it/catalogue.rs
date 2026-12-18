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

//! Real registrations limited to the calls authored by each lowering fixture.

use novarocks_functions::{
    EngineFunctionCatalog, PureEngineFunctionCatalog,
    testkit::{bundle_metadata, scalar_subset},
};
use novarocks_numeric_functions::NumericFunctions;

use novarocks_value_functions::ValueFunctions;
use std::sync::LazyLock;

pub(super) fn controls(names: &[&str]) -> PureEngineFunctionCatalog {
    static METADATA: LazyLock<EngineFunctionCatalog> =
        LazyLock::new(|| bundle_metadata(&[&NumericFunctions, &ValueFunctions]));
    scalar_subset(&METADATA, names)
}
