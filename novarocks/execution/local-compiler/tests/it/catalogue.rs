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

use novarocks_functions::PureEngineFunctionCatalog;
use novarocks_local_compiler::testkit::catalogue::Catalogues;

pub(super) static FUNCTIONS: Catalogues = Catalogues::new(
    &novarocks_numeric_functions::NumericFunctions,
    &novarocks_value_functions::ValueFunctions,
    [
        &novarocks_aggregate_functions::AggregateFunctions,
        &novarocks_window_functions::WindowFunctions,
        &novarocks_collection_functions::CollectionFunctions,
    ],
);

pub(super) fn rng_subset() -> PureEngineFunctionCatalog {
    FUNCTIONS.rng_subset()
}

pub(super) fn scan_functions() -> PureEngineFunctionCatalog {
    FUNCTIONS.predicate(novarocks_scalar_types::OperatorFunction::GreaterThan)
}
