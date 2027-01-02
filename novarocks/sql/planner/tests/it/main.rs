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
macro_rules! installed {
    ($($family:ident),+ $(,)?) => {
        novarocks_functions::testkit::installed_bundles(&[$(&$crate::fixtures::authors::$family),+])
    };
}

mod analyze_error;
mod analyzer_diagnostics;
mod binding;
mod bound_relations;
mod call_dependency_loans;
mod call_sources;
mod compile_control;
mod completion;
mod constant_folding;
mod constant_limits;
mod cte_multicast;
mod exclude_columns;
mod fixtures;
mod fold_observation;
mod function_catalogue;
mod group_by_auto;
mod grouping_sets;
mod having;
mod iceberg;
mod implementation_availability;
mod json_grouping;
mod json_join;
mod json_table;
mod lateral;
mod mv_aggregate_state_identity;
mod mv_definition_effects;
mod numeric_negation;
mod numeric_operators;
mod pivot;
mod prepared_binding;
mod prepared_description;
mod public_contract;
mod public_qdigest;
mod query_order;
mod root_render_type;
mod row_counts;
mod row_pattern;
mod rule_statistics;
mod sampling;
mod set_operations;
mod subquery;
mod system_relation_visibility;
mod table_changes;
mod table_sequence;
mod trino_capability;
mod truth_test_analysis;

mod connector_predicates;
mod global_order;
mod installed_domains;
mod join_distribution;
mod join_reordering;
mod ordered_window;

mod explain;
