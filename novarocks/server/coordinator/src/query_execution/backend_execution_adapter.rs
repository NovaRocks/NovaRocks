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

//! Wire the role's transport, worker observations and execution host into Query.
use crate::rpc::data_runtime::CoordinatorDataRuntime;
use novarocks_attempt::config::TaskUpdateRetryPolicy;
use novarocks_coordination::{WorkerProcessObservationService, WorkerTopologyService};
use novarocks_coordinator_rpc::task_result_transport::{
    RpcBoundedRootReadPort, RpcTaskResultTransport, TaskReadGrace,
};
use novarocks_execution_types::{QueryExecutionId, WorkerProcessDescriptor};
pub(crate) use novarocks_query::attempt_preparation::CoordinatorLogicalExecutionBackendPort;
use novarocks_query::{
    api::{AttemptActivationFailure, QueryExecutionError},
    coordination::projection::{Projection, ProjectionTransport},
    cpu::DispatchExecutor,
    execution_error::QueryFailureReason,
    preparation::activation::{attempt_runtime_failure, projection_message},
};
use novarocks_rpc_codec::TransportBudget;
use std::{
    sync::{Arc, Weak},
    time::Duration,
};

#[cfg(test)]
pub(crate) mod child_tests;
#[cfg(all(test, novarocks_dev_controls))]
pub(crate) mod original_install_fixture;

impl ProjectionTransport for CoordinatorDataRuntime {
    type Host = crate::coordination::Coordinator;
    type ResultReader = RpcTaskResultTransport;
    type Root = RpcBoundedRootReadPort;
    type Encoding = novarocks_coordinator_rpc::creation_header::RpcActivationEncoding;
    fn encoding(&self) -> Self::Encoding {
        novarocks_coordinator_rpc::creation_header::RpcActivationEncoding
    }
    fn handle(&self) -> tokio::runtime::Handle {
        self.handle().clone()
    }
    fn limits(&self) -> novarocks_attempt::config::FrozenTransportLimits {
        novarocks_coordinator_rpc::pricing::transport_limits(self.transport_budget())
    }
    fn creation(&self) -> &'static novarocks_coordination::creation::CreationServices {
        &crate::task_execution::creation::CREATION
    }
    fn price_header(&self) -> novarocks_coordination::header::HeaderPricing {
        novarocks_coordinator_rpc::pricing::price_header
    }
    fn result_reader(
        &self,
        _execution: QueryExecutionId,
        workers: Arc<[WorkerProcessDescriptor]>,
    ) -> Result<Self::ResultReader, AttemptActivationFailure> {
        let runtime = self.clone();
        #[cfg(novarocks_dev_controls)]
        let runtime = runtime.for_observation(_execution);
        RpcTaskResultTransport::new(workers, runtime.calls, TaskReadGrace::DEFAULT)
            .map_err(projection_message)
    }
    fn root(
        &self,
        reader: Arc<Self::ResultReader>,
        #[cfg(novarocks_dev_controls)] observation: Option<
            novarocks_query::preparation_diagnostics::StatementObservationHandle,
        >,
    ) -> Self::Root {
        let port = RpcBoundedRootReadPort::new(reader);
        #[cfg(novarocks_dev_controls)]
        let port = port.with_root_observer(observation);
        port
    }
    #[cfg(novarocks_dev_controls)]
    fn bind_controls(
        &self,
        execution: QueryExecutionId,
        nomination: &novarocks_dev_controls::target_binding::StatementWorkNomination,
    ) {
        if let Some(control) = &self.calls.control_rpc {
            control.bind(execution, nomination);
        }
    }
}
/// Explicit process capabilities used to instantiate one logical Backend read.
/// Every field is fixed by server composition; an attempt may only project a
/// manifest through these handles and cannot reacquire policy from globals.
#[derive(Clone)]
pub(crate) struct CoordinatorBackendLogicalExecutionRuntime {
    #[cfg(all(test, novarocks_dev_controls))]
    original_install_probe: Option<Arc<original_install_fixture::OriginalInstallProbe>>,
    #[cfg(novarocks_dev_controls)]
    statement_observation: Option<
        std::sync::Weak<novarocks_query::preparation_diagnostics::StatementObservationOwner>,
    >,
    clock: Arc<dyn novarocks_coordination_types::MonotonicClock>,
    #[cfg(novarocks_dev_controls)]
    split_open_control: Option<Arc<crate::test_session::split_open::SplitOpenControl>>,
    #[cfg(novarocks_dev_controls)]
    test_controls: Option<Arc<novarocks_dev_controls::rpc_binding::RpcBindings>>,
    #[cfg(novarocks_dev_controls)]
    observations: Option<Arc<novarocks_dev_controls::observation_binding::ObservationBindings>>,
    topology: WorkerTopologyService,
    process_observation: WorkerProcessObservationService,
    data_runtime: CoordinatorDataRuntime,
    attempt_runtime: Weak<crate::coordination::install::Process>,
    dispatcher: DispatchExecutor,
    transport_budget: TransportBudget,
    task_update_retry_policy: TaskUpdateRetryPolicy,
    split_initial_wait_cap: Option<Duration>,
    split_affinity: novarocks_coordination::split::SplitAffinityPolicy,
    lifecycle_diagnostics:
        Arc<novarocks_query::lifecycle_diagnostics::CoordinatorLifecycleDiagnostics>,
}

impl std::fmt::Debug for CoordinatorBackendLogicalExecutionRuntime {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("CoordinatorBackendLogicalExecutionRuntime")
            .field("transport_budget", &self.transport_budget())
            .finish_non_exhaustive()
    }
}

impl CoordinatorBackendLogicalExecutionRuntime {
    #[cfg(all(test, novarocks_dev_controls))]
    pub(crate) fn with_original_install_probe(
        mut self,
        probe: Arc<original_install_fixture::OriginalInstallProbe>,
    ) -> Self {
        self.original_install_probe = Some(probe);
        self
    }
    pub(crate) fn transport_budget(&self) -> TransportBudget {
        self.transport_budget
    }

    #[cfg(novarocks_dev_controls)]
    pub(crate) fn with_test_controls(
        mut self,
        controls: Arc<novarocks_dev_controls::rpc_binding::RpcBindings>,
        observations: Option<Arc<novarocks_dev_controls::observation_binding::ObservationBindings>>,
        statement_observation: Option<
            std::sync::Weak<novarocks_query::preparation_diagnostics::StatementObservationOwner>,
        >,
        split_open_control: Option<Arc<crate::test_session::split_open::SplitOpenControl>>,
        control_rpc: Option<Arc<novarocks_coordinator_rpc::control_rpc::ControlRpc>>,
    ) -> Self {
        self.data_runtime.calls.subscription_scope = control_rpc
            .as_ref()
            .and_then(|grant| grant.subscription_scope());
        self.data_runtime.calls.control_rpc = control_rpc;
        self.split_open_control = split_open_control;
        self.statement_observation = statement_observation;
        self.test_controls = Some(controls);
        self.observations = observations;
        self
    }

    pub(crate) fn new(
        topology: WorkerTopologyService,
        process_observation: WorkerProcessObservationService,
        data_runtime: CoordinatorDataRuntime,
        attempt_runtime: Arc<crate::coordination::install::Process>,
        dispatcher: DispatchExecutor,
        task_update_retry_policy: TaskUpdateRetryPolicy,
        split_initial_wait_cap: Option<Duration>,
        split_affinity: novarocks_coordination::split::SplitAffinityPolicy,
        lifecycle_diagnostics: Arc<
            novarocks_query::lifecycle_diagnostics::CoordinatorLifecycleDiagnostics,
        >,
        clock: Arc<dyn novarocks_coordination_types::MonotonicClock>,
    ) -> Self {
        let transport_budget = data_runtime.transport_budget();
        Self {
            #[cfg(all(test, novarocks_dev_controls))]
            original_install_probe: None,
            clock,
            #[cfg(novarocks_dev_controls)]
            statement_observation: None,
            #[cfg(novarocks_dev_controls)]
            split_open_control: None,
            #[cfg(novarocks_dev_controls)]
            test_controls: None,
            #[cfg(novarocks_dev_controls)]
            observations: None,
            topology,
            process_observation,
            data_runtime,
            attempt_runtime: Arc::downgrade(&attempt_runtime),
            dispatcher,
            transport_budget,
            task_update_retry_policy,
            split_initial_wait_cap,
            split_affinity,
            lifecycle_diagnostics,
        }
    }
}

use novarocks_query::statement_launcher::{AttemptLaunch, AttemptRuntime};
pub(crate) type CoordinatorBackendLogicalExecutionLauncher =
    novarocks_query::statement_launcher::StatementLauncher<
        CoordinatorBackendLogicalExecutionRuntime,
    >;
impl AttemptRuntime for CoordinatorBackendLogicalExecutionRuntime {
    type Binding = Arc<crate::coordination::LogicalAttemptBindingCell>;
    fn logical_composition(
        &self,
    ) -> Result<
        (
            Self::Binding,
            novarocks_query::api::LogicalRuntimeComposition,
        ),
        QueryExecutionError,
    > {
        let process = self.attempt_runtime.upgrade().ok_or_else(|| {
            attempt_runtime_failure(
                QueryFailureReason::PreparationProtocol,
                "the original coordinator attempt runtime is closed",
            )
            .error()
            .clone()
        })?;
        let binding =
            crate::coordination::LogicalAttemptBindingCell::new(self.lifecycle_diagnostics.clone());
        let installer = binding.writer_installer(&process);
        #[cfg(novarocks_dev_controls)]
        let installer = {
            let mut installer = installer;
            installer.memory_observer = self.statement_observation.clone();
            installer.control = self.data_runtime.calls.control_rpc.clone();
            installer
        };
        let composition = novarocks_query::api::LogicalRuntimeComposition::new(
            Arc::new(installer),
            binding.clone(),
            Some(binding.clone()),
        );
        Ok((binding, composition))
    }

    fn prepare(
        &self,
        launch: AttemptLaunch<Self::Binding>,
    ) -> impl novarocks_query::api::AttemptPreparationPort {
        let projection = Projection::new(
            self.clock.clone(),
            self.process_observation.clone(),
            self.data_runtime.clone(),
            self.dispatcher.clone(),
            self.task_update_retry_policy,
            self.split_initial_wait_cap,
            self.split_affinity,
            self.lifecycle_diagnostics.clone(),
            #[cfg(novarocks_dev_controls)]
            self.split_open_control.clone(),
        );
        #[cfg(all(test, novarocks_dev_controls))]
        let projection = {
            let mut projection = projection;
            if let Some(probe) = &self.original_install_probe {
                projection.observe(probe.clone());
            }
            projection
        };
        projection.prepare(
            launch,
            self.topology.clone(),
            #[cfg(novarocks_dev_controls)]
            self.test_controls.clone(),
            #[cfg(novarocks_dev_controls)]
            self.observations.clone(),
        )
    }
    #[cfg(novarocks_dev_controls)]
    fn statement_observation(
        &self,
    ) -> Option<&Weak<novarocks_query::preparation_diagnostics::StatementObservationOwner>> {
        self.statement_observation.as_ref()
    }
    #[cfg(novarocks_dev_controls)]
    fn observations(
        &self,
    ) -> Option<&Arc<novarocks_dev_controls::observation_binding::ObservationBindings>> {
        self.observations.as_ref()
    }
}

#[cfg(test)]
mod production_failure_projection_tests {
    use super::*;
    use novarocks_coordination_types::AttemptFailureClass;
    use novarocks_execution_types::{SafeDetail, failure::FailureProjection};
    use novarocks_query::coordination::projection::write_production_failure;

    #[test]
    fn original_production_capacity_refusal_preserves_resource_fact_and_safe_client_detail() {
        let original = crate::query_execution::write_session::production_work_error_for_test(
            novarocks_query::statement_error::StatementError::Capacity(
                "private original production capacity diagnostic",
            ),
        );
        let fact = original.failure_fact();
        let projected = write_production_failure(original);
        let original_failure = projected
            .failure()
            .expect("original production domain refusal");
        let input = original_failure.input();
        assert_eq!(input.fact(), fact);
        assert_eq!(
            original_failure.class(),
            AttemptFailureClass::ResourceGovernance
        );
        assert_ne!(
            input.fact(),
            QueryFailureReason::PreparationProtocol.failure_fact()
        );
        assert_eq!(
            input.detail(),
            &SafeDetail::truncating("backend write production responsibility was refused")
        );
    }
}

#[cfg(all(test, novarocks_dev_controls))]
mod tests {
    use novarocks_query::{
        cancellation::deadlines::{CancellationView, StatementService},
        test_support::AdmittedQuery,
    };
    use novarocks_query_admission::{AdmissionConfig, CancellationReason};
    pub(super) mod activation;
    fn governed_cancellation() -> (StatementService, AdmittedQuery, CancellationView) {
        let control = StatementService::new(AdmissionConfig::default(), std::task::Waker::wake)
            .expect("valid query admission");
        control.admission.open();
        let root = control.test_query();
        let cancellation = root.statement.clone().cancellation();
        (control, root, cancellation)
    }
}
