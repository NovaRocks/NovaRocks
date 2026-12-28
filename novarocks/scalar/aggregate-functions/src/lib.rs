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

//! Ordinary, approximate and state aggregate declarations and kernels.
mod aggregate_types;
#[cfg(test)]
mod catalogue;
mod registration;
mod state;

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
mod aggregate_bitwise;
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
mod aggregate_distinct_key;
pub mod aggregate_distinct_numeric;
mod aggregate_distinct_numeric_kernel;
mod aggregate_distinct_numeric_owner;
mod aggregate_distinct_storage;
pub(crate) mod aggregate_extrema;
mod aggregate_extrema_dispatch;
mod aggregate_extrema_owner;
pub(crate) mod aggregate_extrema_utf8;
#[cfg(test)]
mod aggregate_fold_tests;
mod aggregate_fold_window;
mod aggregate_maps;
mod aggregate_n;
pub mod aggregate_n_core;
mod aggregate_n_dispatch;
mod aggregate_n_largeint;
mod aggregate_n_largeint_emission;
mod aggregate_n_largeint_operation;
mod aggregate_n_largeint_resources;
mod aggregate_n_owner;
mod aggregate_reduce;
pub(crate) mod aggregate_statistics;
mod aggregate_sum;
mod aggregate_sum_owner;
mod aggregate_window_adapter;
mod aggregate_window_distinct;
pub(crate) mod approx_distinct_kernel;

mod approx_histogram_kernel;
mod approx_percentile_digest;
pub(crate) mod approximate_owner;

mod aggregate_digest_emit;
pub mod aggregate_map_core;
mod aggregate_map_source_failure;
mod aggregate_public_hll;
mod aggregate_public_qdigest;
mod aggregate_public_setdigest;
mod aggregate_public_tdigest;
mod numeric_histogram;
mod public_digest_registration;

mod aggregate_map;
mod aggregate_map_owner;

mod aggregate_by_window;

mod aggregate_top_k;
mod aggregate_top_k_owner;

pub struct AggregateFunctions;
impl novarocks_functions::FunctionBundleContributor for AggregateFunctions {
    fn contribute(
        &self,
        builder: &mut novarocks_functions::EngineFunctionCatalogBuilder,
    ) -> Result<(), novarocks_functions::FunctionCatalogError> {
        state::register(builder)?;
        for definition in approximate_owner::definitions()? {
            builder.register(definition)?;
        }
        aggregate_any_value_owner::register(builder)?;
        aggregate_approx_percentile_owner::register(builder)?;
        aggregate_array_owner::register(builder)?;
        aggregate_basic_owner::register(builder)?;
        aggregate_by_owner::register(builder)?;
        aggregate_concat_owner::register(builder)?;
        aggregate_count_owner::register(builder)?;
        aggregate_count_distinct_owner::register(builder)?;
        aggregate_distinct_numeric_owner::register(builder)?;
        aggregate_extrema_owner::register(builder)?;
        aggregate_map_owner::register(builder)?;
        aggregate_n_owner::register(builder)?;
        aggregate_sum_owner::register(builder)?;
        aggregate_top_k_owner::register(builder)?;
        numeric_histogram::register(builder)?;
        public_digest_registration::register(builder)?;

        Ok(())
    }
}

#[cfg(test)]
mod f3_aggregate_independent_tests;

#[cfg(test)]
mod n_largeint_declaration_tests;

#[cfg(test)]
mod count_null_tests;

#[cfg(test)]
mod state_contract_tests;

#[cfg(test)]
mod count_merge_tests;

#[cfg(test)]
mod frozen_writer_preparation_tests;

#[cfg(test)]
mod by_domain_tests;
