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

mod workload;
pub use workload::{CoordinatorCapacityInputs, CoordinatorWorkloadCapacityProfile};

pub(crate) mod application;
mod cluster_memory;
pub use application::{
    CoordinatorApplicationError, CoordinatorApplicationErrorKind, CoordinatorApplicationHost,
    CoordinatorExecutionConfig, CoordinatorLogicalExecutionRuntimeConfig,
    CoordinatorQueryControlTimeouts,
};
pub use cluster_memory::LowMemoryKillerPolicy;
pub(crate) mod capabilities;
mod catalog_application;
mod catalog_prune;
pub(crate) mod connector;
pub(crate) mod coordination;
mod dml;
pub(crate) mod metrics;
mod mv;
mod rpc;
pub use query_execution::package_freeze::CompiledPackageCarrier;

#[cfg(novarocks_dev_controls)]
mod preparation_diagnostics;
pub(crate) mod query;
mod query_execution;
mod query_reaper;
pub(crate) mod runtime_filter;
pub(crate) mod server;

pub use metrics::CoordinatorProcessMemoryObservation;
pub use server::{
    CoordinatorApplicationOpenConfig, CoordinatorManagementConfig, CoordinatorManagementServer,
    CoordinatorServingConfig, open_coordinator_application_for_server,
    prepare_coordinator_application_for_server, serve_ready_coordinator_session_factory,
    shutdown_coordinator_application_to_convergence, start_coordinator_management_server,
};

pub(crate) mod statistics;
pub(crate) mod system_tables;
pub(crate) mod table_maintenance;
pub(crate) mod task_execution;
pub(crate) mod topology;
mod topology_metrics;
pub use topology::ClusterWorkerOpenConfig;
mod view;
mod wake;
mod worker_announce;
pub(crate) mod workload_lifecycle;

#[cfg(novarocks_dev_controls)]
pub mod test_session;

// Refuse flags that would make capability reporting disagree with compiled seams.
#[cfg(any(
    all(novarocks_dev_controls, not(debug_assertions)),
    all(not(novarocks_dev_controls), debug_assertions)
))]
compile_error!("novarocks_dev_controls must match debug_assertions");

pub use query_execution::required_constant_eval::RequiredConstantInterpreter;

pub(crate) mod control_runtime;

#[cfg(test)]
pub(crate) mod fixtures;

pub mod task_wire;

/// Exercise the FE's actual encoders in cross-role component tests.
#[cfg(any(test, novarocks_dev_controls))]
pub mod test_encoding;
