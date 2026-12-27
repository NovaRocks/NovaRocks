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

#![cfg_attr(
    test,
    expect(
        clippy::disallowed_methods,
        reason = "Unit tests exercise thread/task mechanics under their original test owners; the production library is linted separately; see ADR-0414."
    )
)]

//! Worker-local shared execution, task preparation and result production.

/// Capabilities compiled by this owner; activation still requires a role session.
pub const fn compiled_test_capabilities() -> (&'static str, &'static [&'static str]) {
    (
        env!("CARGO_PKG_NAME"),
        &[
            #[cfg(novarocks_dev_controls)]
            "test-controls",
        ],
    )
}

#[cfg(novarocks_dev_controls)]
pub mod test_controls;
#[cfg(novarocks_dev_controls)]
pub mod test_observation_controls;
// Refuse flags that would make capability reporting disagree with compiled seams.
#[cfg(any(
    all(novarocks_dev_controls, not(debug_assertions)),
    all(not(novarocks_dev_controls), debug_assertions)
))]
compile_error!("novarocks_dev_controls must match debug_assertions");

pub mod compiled_runtime_filter;
pub mod compiled_scan_binding;
pub mod compiled_writer_binding;
#[cfg(any(test, novarocks_dev_controls))]
pub mod connector_scan_test_support;
pub mod connector_write_data_plane;
#[cfg(any(test, novarocks_dev_controls))]
pub mod connector_write_test_support;
mod data;
pub mod descriptor_snapshot;
pub mod established_query_options;
#[cfg(novarocks_dev_controls)]
mod join_build_test_control;
#[cfg(novarocks_dev_controls)]
mod memory_test_control;
pub mod query_options;
pub mod query_resources;
#[cfg(test)]
mod query_resources_tests;
#[cfg(novarocks_dev_controls)]
pub use data::fixture_nodes;
pub use data::{
    NodeData, WorkerData,
    endpoints::ExchangeEndpoints,
    installation::{PreparedInstallationFailure, PreparedTaskInstallation},
    root::{WorkerRootRead, WorkerRootReadError, WorkerRootReadErrorKind},
};
pub mod guarded_bytes;
pub mod ordered_retained_stream;
pub mod root_result_channel;
pub mod root_result_writer;
pub mod root_statistics_codec;
pub mod root_write_commit_codec;
pub mod runtime_filter_connector_scan;
pub mod runtime_filter_feedback;
pub mod runtime_filter_ingress;
pub mod runtime_filter_install;
pub mod runtime_filter_membership;
pub mod runtime_filter_participant;
pub mod runtime_filter_terminal;
#[cfg(any(test, novarocks_dev_controls))]
pub mod runtime_filter_test_support;
pub mod task_execution_observation;
pub mod task_instance;
pub mod task_shared_facts;
pub mod task_submission;
#[cfg(test)]
mod test_catalogue;
pub(crate) mod type_construction;
pub(crate) mod type_decode;
pub mod worker_task_execution;

#[cfg(novarocks_dev_controls)]
pub mod execution_fault;
pub mod execution_metrics;
#[cfg(any(test, novarocks_dev_controls))]
pub mod execution_test_support;
pub mod runtime_filter_envelope;
pub mod runtime_filter_sender;

#[cfg(any(test, novarocks_dev_controls))]
pub mod execution_fixture;

// The isolated execution test process observes the original allocation owners
// even when no RPC listener or server application is linked.
#[cfg(test)]
#[global_allocator]
static TEST_ALLOCATOR: novarocks_memory::attribution::AttributingAllocator<std::alloc::System> =
    novarocks_memory::attribution::AttributingAllocator::new(std::alloc::System);

pub mod connector_batch_transform;
pub mod connector_page_source;
mod connector_preparation_flow;
pub mod connector_scan_filter;
mod connector_scan_runtime;
pub mod connector_scan_source;
pub mod connector_write_runtime;
mod failure_reason;
pub mod read_attempt;
mod runtime_filter_error;
mod scan_sources;
/// Execution-owned runtime-filter artifacts and local resource contracts.
pub mod runtime_filter {
    pub mod artifact;
    pub mod artifact_query;
    pub mod codec;
    pub mod connector_scan;
    pub mod domain;
    pub mod execution_session;
    pub mod fixture;
    pub mod materializer;
    pub mod observation;
    pub mod participant;
    pub mod participant_ingress;
}
pub use connector_preparation_flow::{ScanPreparationTimer, ScanPreparationTimerService};
pub use connector_scan_runtime::{
    CatalogExecutionAccessError, CatalogReadExecutionResolver, CatalogWriteExecutionResolver,
    ConnectorReadDescriptor, ConnectorResourceBindingError, ConnectorScanRuntime,
    RuntimeFilterSessionResolver, ScanPreparationConfig, ScanStreamHost,
};
pub use runtime_filter_error::{RuntimeFilterContractError, RuntimeFilterContractErrorCode};

mod credential_slot;
mod host;
mod task_conclusion;
mod task_domain_execution;
mod task_job;
pub use credential_slot::NodeExecutionCredentialSlot;
pub use host::{HostRejection, PreparationControlLoan, TaskPreparationView};
#[cfg(novarocks_dev_controls)]
pub use task_job::ThreadExitWake;
pub use task_job::{
    PreparationFailure, PreparationRollback, PreparationWork, PreparedTask, StartOutcome,
    StoppedExecution, TaskEndpoints, TaskPreparer, WorkerTaskJobs,
};
