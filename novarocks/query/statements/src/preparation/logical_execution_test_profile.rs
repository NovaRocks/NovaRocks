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

use crate::cancellation::deadlines::StatementService;
use crate::{
    api::{
        AcceptedExecution, BackendInstalledAttemptPort, InstalledRun, LogicalExecutionBackendPort,
        LogicalInstallRefusal, LogicalRuntimeComposition, LogicalRuntimeInstall,
        QueryExecutionClient, StatementBackendHealthFailure,
    },
    coordination::{
        LogicalExecutionSupervisor, LogicalExecutionSupervisorConfig,
        LogicalExecutionSupervisorShutdownError,
    },
};
use novarocks_cluster_types::CoordinatorProcessId;
use novarocks_coordination::logical_source::LogicalFuture;
use novarocks_execution_types::{QueryExecutionId, QueryProcessNamespace};
use novarocks_query_admission::AdmissionConfig;
use std::{num::NonZeroUsize, sync::Arc, time::Instant};

pub struct IdentityTestOwner {
    _dispatcher: crate::cpu::DispatchExecutorOwner,
    supervisor: Option<LogicalExecutionSupervisor>,
    control: Option<StatementService>,
    complete: bool,
}
pub fn process(
    runtime: tokio::runtime::Handle,
    backend: Arc<dyn LogicalExecutionBackendPort>,
    namespace: QueryProcessNamespace,
    coordinator: CoordinatorProcessId,
    config: LogicalExecutionSupervisorConfig,
) -> (IdentityTestOwner, QueryExecutionClient) {
    process_inner(runtime, backend, namespace, coordinator, config, None)
}

/// Install the original statement source and result-window author before Ready.
pub fn process_with_statement_control(
    runtime: tokio::runtime::Handle,
    backend: Arc<dyn LogicalExecutionBackendPort>,
    namespace: QueryProcessNamespace,
    coordinator: CoordinatorProcessId,
    config: LogicalExecutionSupervisorConfig,
    service: crate::session_control::QueryControlService,
) -> (IdentityTestOwner, QueryExecutionClient) {
    process_inner(
        runtime,
        backend,
        namespace,
        coordinator,
        config,
        Some(service),
    )
}

fn process_inner(
    runtime: tokio::runtime::Handle,
    backend: Arc<dyn LogicalExecutionBackendPort>,
    namespace: QueryProcessNamespace,
    coordinator: CoordinatorProcessId,
    config: LogicalExecutionSupervisorConfig,
    statements: Option<crate::session_control::QueryControlService>,
) -> (IdentityTestOwner, QueryExecutionClient) {
    let count = 4;
    let control = StatementService::new(
        AdmissionConfig {
            query_concurrency_limit: count,
            ..AdmissionConfig::default()
        },
        std::task::Waker::wake,
    )
    .unwrap();
    let dispatcher = crate::cpu::DispatchExecutorOwner::new();
    let (mut supervisor, client) = LogicalExecutionSupervisor::new(
        NonZeroUsize::new(7).unwrap(),
        runtime,
        dispatcher.executor(),
        backend,
        namespace,
        coordinator,
        config,
    );
    if let Some(service) = statements {
        supervisor.install_statement_control(service).unwrap();
    }
    control.admission.open();
    (
        IdentityTestOwner {
            _dispatcher: dispatcher,
            supervisor: Some(supervisor),
            control: Some(control),
            complete: false,
        },
        client,
    )
}
impl IdentityTestOwner {
    pub fn control(&self) -> &StatementService {
        self.control.as_ref().unwrap()
    }

    pub async fn shutdown_until(
        &mut self,
        deadline: Instant,
    ) -> Result<(), LogicalExecutionSupervisorShutdownError> {
        if self.complete {
            return Ok(());
        }
        self.supervisor
            .as_mut()
            .unwrap()
            .shutdown_until(deadline)
            .await?;
        self.control.as_ref().unwrap().admission.close();
        let owner = self.control.take().unwrap();
        owner.assert_idle();
        self.complete = true;
        Ok(())
    }
}
impl Drop for IdentityTestOwner {
    fn drop(&mut self) {
        if !self.complete {
            // Failed assertion/cancelled shutdown retains the same owner graph;
            // dropping a test wrapper never fabricates a successful root join.
            std::mem::forget(self.supervisor.take());
            std::mem::forget(self.control.take());
        }
    }
}

/// Runs accepted executions that end before a writer is installed.
struct Uninstalled;
impl LogicalRuntimeInstall for Uninstalled {
    fn accept(
        &self,
        _: QueryExecutionId,
        accepted: AcceptedExecution,
    ) -> Result<(), LogicalInstallRefusal> {
        // The execution reports its own exit, which each test observes.
        #[expect(
            clippy::disallowed_methods,
            reason = "The fixture observes the accepted execution through its original exit report."
        )]
        tokio::spawn(accepted.task);
        Ok(())
    }
    fn install(
        &self,
        _: novarocks_logical_execution::start::LogicalStart,
        _: novarocks_coordination::execution::LogicalExecutionSupervisorConfig,
        _: crate::coordination::executor::LogicalExecutors,
    ) -> Result<InstalledRun, LogicalInstallRefusal> {
        unreachable!("these executions end before installation")
    }
}
impl BackendInstalledAttemptPort for Uninstalled {
    fn resources_exited(
        &self,
        _: novarocks_coordination_types::AttemptActivationIdentity,
    ) -> LogicalFuture<'_, Result<(), StatementBackendHealthFailure>> {
        unreachable!("these executions end before installation")
    }
}

pub fn uninstalled_runtime() -> LogicalRuntimeComposition {
    LogicalRuntimeComposition::new(Arc::new(Uninstalled), Arc::new(Uninstalled), None)
}
