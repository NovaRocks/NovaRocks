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
//! Public SQL completion inputs for owner and compile-to-execute tests.
pub mod packages;
mod source;
mod support;

#[cfg(novarocks_dev_controls)]
pub use source::{
    sql_source_in, sql_source_with_declared_fields_in, sql_source_with_folding_and_semantics_in,
    sql_source_with_folding_in, sql_source_with_semantics_in,
    sql_source_with_single_field_and_core_residuals_in, sql_source_with_single_field_in,
    try_sql_source_with_declared_fields_in, try_sql_source_with_dop_in,
    try_sql_source_with_optimizer_in,
};
pub use support::{parse_query, sql_fixture_constant_policy};

mod approx_source;
mod expression_sources;
mod ndv_source;
pub use approx_source::approx_sql_source_in;
pub use expression_sources::{
    inspect_inlist_source, inspect_like_source, inspect_ordered_scan_source,
    ordered_scan_source_in, signed_inlist_source_in, unit_definitions,
};
pub use ndv_source::{
    connector_contract, fixture_optimizer_settings, ndv_sql_source_in, sql_source_with_columns_in,
    sql_source_with_optimizer_settings_in,
};
