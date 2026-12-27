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

//! Function authors selected by each planning fixture.
pub(crate) use novarocks_aggregate_functions::AggregateFunctions as Aggregate;
pub(crate) use novarocks_collection_functions::CollectionFunctions as Collection;
pub(crate) use novarocks_conversion_functions::ConversionFunctions as Conversion;
pub(crate) use novarocks_functions::testkit::{
    bundle_metadata, installed_bundles as installed, scalar_subset,
};
pub(crate) use novarocks_json_functions::JsonFunctions as Json;
pub(crate) use novarocks_numeric_functions::NumericFunctions as Numeric;
pub(crate) use novarocks_string_functions::StringFunctions as Text;
pub(crate) use novarocks_value_functions::ValueFunctions as Value;

/// Sealing requires a nonempty catalogue. No product functions are available
/// to fixtures that only carry literals or observe lifecycle decisions.
pub(crate) use novarocks_functions::testkit::TextIdentity as Identity;

pub(crate) fn identity_only() -> std::sync::Arc<novarocks_functions::PureEngineFunctionCatalog> {
    installed(&[&Identity])
}
