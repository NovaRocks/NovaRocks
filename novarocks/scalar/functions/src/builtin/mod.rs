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

//! Pure builtin signature resolution and source-audited declaration inventory.
//! SQL syntax and the application catalogue stay with their respective owners.

mod registry;

pub mod catalogue;

use crate::temporal_output;

mod aggregate_any_value;
pub mod aggregate_any_value_core;
mod aggregate_any_value_owner;
mod aggregate_approx_percentile;
mod aggregate_approx_percentile_owner;
mod aggregate_array;
pub mod aggregate_array_core;
mod aggregate_array_owner;
mod aggregate_array_source_failure;
pub mod aggregate_basic;
mod aggregate_basic_owner;
mod aggregate_by;
pub mod aggregate_by_core;
mod aggregate_by_owner;
mod aggregate_concat;
mod aggregate_concat_core;
mod aggregate_concat_owner;
mod aggregate_count;
pub mod aggregate_count_core;
pub mod aggregate_count_distinct_core;
mod aggregate_count_distinct_kernel;
mod aggregate_count_distinct_owner;
mod aggregate_count_owner;
mod aggregate_count_window;
pub mod aggregate_distinct_numeric;
mod aggregate_distinct_numeric_kernel;
mod aggregate_distinct_numeric_owner;
mod aggregate_distinct_storage;
pub(crate) mod aggregate_extrema;
mod aggregate_extrema_dispatch;
mod aggregate_extrema_owner;
pub(crate) mod aggregate_extrema_utf8;
pub mod aggregate_hll_core;
mod aggregate_hll_kernel;
mod aggregate_hll_owner;
mod aggregate_n;
pub mod aggregate_n_core;
mod aggregate_n_dispatch;
mod aggregate_n_largeint;
mod aggregate_n_largeint_emission;
mod aggregate_n_largeint_operation;
mod aggregate_n_largeint_resources;
mod aggregate_n_owner;
pub(crate) mod aggregate_sum;
mod aggregate_sum_owner;
mod aggregate_window_adapter;
pub(crate) mod approx_distinct_kernel;
pub use approx_distinct_kernel::fixed_distinct_precision as approx_distinct_fixed_precision;
mod approx_histogram_kernel;
mod approx_percentile_digest;
pub(crate) mod approximate_owner;
mod table_unnest;
mod table_unnest_owner;
pub(crate) use table_unnest_owner::Owner as UnnestOwner;
#[cfg(test)]
mod table_unnest_tests;
mod window_default;
mod window_ntile;
mod window_ntile_owner;
mod window_offset;
pub(crate) mod window_offset_owner;
mod window_ranking;
mod window_ranking_owner;

mod window_value;
mod window_value_owner;
#[cfg(test)]
mod window_value_tests;

pub mod aggregate_map_core;
mod aggregate_map_source_failure;

mod aggregate_map;
mod aggregate_map_owner;

mod aggregate_by_window;

mod aggregate_top_k;
mod aggregate_top_k_owner;

mod mv_numeric_kernel;
pub(crate) mod mv_numeric_owner;

mod mv_extremum_kernel;
pub(crate) mod mv_extremum_owner;
pub(crate) mod mv_extremum_signed_owner;
mod mv_sketch_kernel;
pub(crate) mod mv_sketch_owner;
