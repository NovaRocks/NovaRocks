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

//! Expression fixtures and independent boundary tests.
#[cfg(test)]
pub(crate) mod fixtures;

#[cfg(test)]
mod cast_decimal_text_oracle_tests;

#[cfg(test)]
mod cast_largeint_text_oracle_tests;

#[cfg(test)]
mod cast_date_float_oracle_tests;

#[cfg(test)]
mod cast_float_date_oracle_tests;

#[cfg(test)]
mod cast_binary_text_oracle_tests;

#[cfg(test)]
mod cast_decimal_float_oracle_tests;

#[cfg(test)]
mod cast_decimal_float32_oracle_tests;

#[cfg(test)]
mod sql_dependency_context_tests;

#[cfg(test)]
mod sql_dependency_artifact_storage_tests;

#[cfg(test)]
mod sql_dependency_type_host_abort_tests;

#[cfg(test)]
mod sql_dependency_binding_host_abort_tests;

#[cfg(test)]
mod sql_dependency_constant_host_abort_tests;

#[cfg(test)]
mod cast_text_time_oracle_tests;

#[cfg(test)]
mod cast_calendar_time_oracle_tests;

#[cfg(test)]
mod cast_float64_decimal128_oracle_tests;

#[cfg(test)]
mod float_arithmetic_required_oracle_tests;

#[cfg(test)]
mod float_arithmetic_conversion_author_tests;

#[cfg(test)]
pub(crate) mod runtime_scalar_memory_actual_sql_tests;

#[cfg(test)]
mod runtime_scalar_memory_actual_sql_bitwise_tests;

#[cfg(test)]
pub(crate) mod test_support;

#[cfg(test)]
mod float_arithmetic_independent_fixture;

#[cfg(test)]
mod f3_project_numeric_root_materialization_tests;
