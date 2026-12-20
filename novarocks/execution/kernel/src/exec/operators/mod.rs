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
//! Execution operator module exports.
//!
//! Responsibilities:
//! - Registers operator factories used by pipeline graph builder for each exec-node kind.
//! - Provides a stable import surface for operator construction across execution modules.
//!
//! Current limitations:
//! - Implements only the execution semantics currently wired by novarocks plan lowering and pipeline builder.
//! - Unsupported states should be surfaced as explicit runtime errors instead of fallback behavior.

mod aggregate;
pub(crate) use aggregate::persistent_group_hash::PersistentGroupingHashOperatorFactory;
pub use aggregate::topn_boundary::AggregateTopNBoundaryError;
pub(crate) use aggregate::topn_boundary::OwnedTopNBoundaryError;
#[cfg(test)]
#[path = "../pipeline/builder/compiled_aggregate_fixture.rs"]
pub(crate) mod aggregate_fixture;
pub(crate) mod analytic_shared;
mod assert_num_rows_operator;
mod blocked_duration;
pub(crate) mod compiled_aggregate;
mod compiled_aggregate_topn;
pub(crate) mod compiled_change_events;
pub(crate) mod compiled_change_router;
pub(crate) mod compiled_expression;
pub(crate) mod compiled_generate_series;
pub(crate) mod compiled_grouped_topn;
pub(crate) mod compiled_grouped_topn_resources;
pub(crate) mod compiled_multicast;
pub(crate) mod compiled_repeat;
pub(crate) mod compiled_sort;
pub(crate) mod compiled_table_function;
pub(crate) mod compiled_unpivot;
pub(crate) mod compiled_window;
pub(crate) mod compiled_window_geometry;
pub(crate) mod compiled_writer;
mod compiled_writer_failure;
pub(crate) mod compiled_writer_statistics;
#[cfg_attr(
    not(test),
    expect(
        dead_code,
        reason = "The phased ContentApply builder consumes this kernel at the next integration stage."
    )
)]
pub(crate) mod content_apply;
pub(crate) mod cte_retained;
mod data_stream_sink;
mod exchange_source;
#[cfg(test)]
#[path = "../pipeline/builder/compiled_family_fixture.rs"]
pub(crate) mod family_fixture;
pub(crate) mod hashjoin;
mod limit_operator;
pub(crate) mod local_exchange;
mod local_exchange_sink;
mod local_exchange_source;
pub(crate) mod logical_change_summary;
mod noop_sink;
#[cfg(test)]
mod opaque_memory_host_tests;
pub(crate) mod position_shard;
mod project_processor;
mod repeat_processor;
mod result_buffer_sink;
mod result_sink;
mod retained_views;
mod root_result_sink;
pub(crate) mod runtime_filter;
pub mod scan;
pub(crate) mod setop;
mod sort;
#[cfg(novarocks_dev_controls)]
mod sort_execution_test_support;
mod statistics_materializer;
pub(crate) mod table_finish;
mod table_finish_failure;
pub(crate) mod table_writer;
mod unpivot_processor;
mod values_source;
pub(crate) mod write_layout_key;
mod write_spread;

pub use assert_num_rows_operator::AssertNumRowsOperatorFactory;
pub use data_stream_sink::DataStreamSinkOperatorFactory;
#[cfg(test)]
pub(crate) use data_stream_sink::partition_chunk_by_hash_arrays;
pub(crate) use data_stream_sink::{CompiledPartitionKeys, StreamOutputPolicy};
pub use exchange_source::ExchangeOperatorFactory;
pub use limit_operator::LimitOperatorFactory;
pub use local_exchange_sink::LocalExchangeSinkOperatorFactory;
pub use local_exchange_source::LocalExchangeSourceOperatorFactory;
pub use noop_sink::NoopSinkOperatorFactory;
#[cfg(test)]
pub(crate) use project_processor::{
    ProjectEncodingSource, materialize_project_output, materialize_project_output_owned,
    project_reserve,
};
pub use result_buffer_sink::ResultBufferSinkOperatorFactory;
#[cfg(any(test, novarocks_dev_controls))]
pub(crate) use result_sink::{ResultSinkBuffer, ResultSinkFactory};
pub use root_result_sink::RootResultSinkOperatorFactory;
pub(crate) use setop::UnionAllSharedState;
pub use setop::{UnionAllSinkOperatorFactory, UnionAllSourceOperatorFactory};
#[cfg(novarocks_dev_controls)]
pub use sort::creation::test_support as sort_test_support;
#[cfg(novarocks_dev_controls)]
pub use sort_execution_test_support::{run_funded_program_for_test, run_sort_for_test};
#[cfg(novarocks_dev_controls)]
pub use statistics_materializer::StatisticsMaterializerForTest;
pub(crate) use statistics_materializer::StatisticsMaterializerOperatorFactory;
pub use table_finish::TableFinishOperatorFactory;
pub use table_writer::TableWriterOperatorFactory;
pub use values_source::ValuesSourceFactory;

#[cfg(novarocks_dev_controls)]
pub use compiled_expression::{ProjectOperatorFactory, prepare_project_factory_for_test};

#[cfg(novarocks_dev_controls)]
pub use compiled_window::{WindowOperatorFactory, prepare_window_factory_for_test};
