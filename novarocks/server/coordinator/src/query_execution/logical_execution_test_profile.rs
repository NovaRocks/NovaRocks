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

use novarocks_cluster_types::CoordinatorProcessId;
use novarocks_execution_types::QueryProcessNamespace;
use novarocks_query::{
    api::{LogicalExecutionBackendPort, QueryExecutionClient},
    coordination::{
        LogicalExecutionSupervisor, LogicalExecutionSupervisorConfig,
        LogicalExecutionSupervisorShutdownError,
    },
};
use novarocks_workload_control::{WorkloadConfig, WorkloadControl};
use std::{num::NonZeroUsize, sync::Arc, time::Instant};

pub(crate) struct IdentityTestOwner {
    supervisor: Option<LogicalExecutionSupervisor>,
    control: Option<WorkloadControl>,
    complete: bool,
}
pub(crate) fn process(
    runtime: tokio::runtime::Handle,
    backend: Arc<dyn LogicalExecutionBackendPort>,
    namespace: QueryProcessNamespace,
    coordinator: CoordinatorProcessId,
    config: LogicalExecutionSupervisorConfig,
) -> (IdentityTestOwner, QueryExecutionClient) {
    process_inner(runtime, backend, namespace, coordinator, config, None)
}

/// Install the original statement source and result-window author before Ready.
pub(crate) fn process_with_statement_control(
    runtime: tokio::runtime::Handle,
    backend: Arc<dyn LogicalExecutionBackendPort>,
    namespace: QueryProcessNamespace,
    coordinator: CoordinatorProcessId,
    config: LogicalExecutionSupervisorConfig,
    service: novarocks_query::session_control::QueryControlService,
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
    statements: Option<novarocks_query::session_control::QueryControlService>,
) -> (IdentityTestOwner, QueryExecutionClient) {
    let count = 4;
    let mut control = WorkloadControl::try_new_counted(WorkloadConfig {
        query_concurrency_limit: count,
        ..WorkloadConfig::default()
    })
    .unwrap()
    .owner;
    let (mut supervisor, client) = LogicalExecutionSupervisor::try_new(
        &mut control,
        0,
        NonZeroUsize::new(7).unwrap(),
        runtime,
        backend,
        namespace,
        coordinator,
        config,
    )
    .unwrap();
    if let Some(service) = statements {
        supervisor.install_statement_control(service).unwrap();
    }
    control.mark_ready().unwrap();
    (
        IdentityTestOwner {
            supervisor: Some(supervisor),
            control: Some(control),
            complete: false,
        },
        client,
    )
}
impl IdentityTestOwner {
    pub(crate) fn control(&self) -> &WorkloadControl {
        self.control.as_ref().unwrap()
    }

    pub(crate) async fn shutdown_until(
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
        self.control.as_ref().unwrap().close_admission();
        let owner = self.control.take().unwrap();
        if let Err(failure) = owner.shutdown() {
            let (error, owner) = failure.into_parts();
            self.control = Some(owner);
            panic!("identity fixture kept actual unresolved responsibility: {error}");
        }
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
