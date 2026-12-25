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

//! Acceptance registers the execution's own task. Installation builds the writer
//! which that task runs. The registry authorizes startup.

use super::{
    handle::Handle,
    jobs::scopes::Scopes,
    running::Running,
    supervision,
    writer::{Execution, Writer},
};
use crate::{
    query_execution::lifecycle_diagnostics::CoordinatorLifecycleDiagnostics,
    query_reaper::QueryReaper,
    task_execution::activation::{ActivationRequest, ActivationSlot},
};
use novarocks_coordination_runtime::CoordinationExecutor;
use novarocks_coordination_types::{AttemptActivationIdentity, MonotonicClock};
use novarocks_execution_types::QueryExecutionId;
use novarocks_logical_execution::start::LogicalStart;
use novarocks_query::{
    api::logical_runtime::{
        AcceptedExecution, InstalledRun, LogicalInstallRefusal, LogicalRuntimeInstall,
    },
    coordination::executor::LogicalExecutors,
};
use std::sync::{Arc, OnceLock, Weak};

pub(crate) struct Process {
    pub(crate) running: Running,
    pub(crate) coordination: CoordinationExecutor,
    pub(crate) clock: Arc<dyn MonotonicClock>,
    pub(crate) reaper: Arc<QueryReaper>,
}

pub(crate) struct Binding {
    pub(crate) activation: AttemptActivationIdentity,
    pub(crate) slot: Arc<ActivationSlot>,
    #[cfg(test)]
    pub(crate) consumer: Weak<novarocks_query::coordination::executor::ConsumerExecutor>,
    #[cfg(all(test, novarocks_dev_controls))]
    pub(crate) observation: novarocks_logical_execution::start::ObservationBudgets,
}

pub(crate) struct Installer {
    pub(crate) process: Weak<Process>,
    pub(crate) binding: Arc<OnceLock<Binding>>,
    pub(crate) lifecycle: Arc<CoordinatorLifecycleDiagnostics>,
    #[cfg(novarocks_dev_controls)]
    pub(crate) memory_observer:
        Option<Weak<crate::preparation_diagnostics::StatementObservationOwner>>,
    #[cfg(novarocks_dev_controls)]
    pub(crate) control: Option<Arc<crate::test_session::control_rpc::ControlRpc>>,
}

impl LogicalRuntimeInstall for Installer {
    fn accept(
        &self,
        execution: QueryExecutionId,
        accepted: AcceptedExecution,
    ) -> Result<(), LogicalInstallRefusal> {
        let process = self
            .process
            .upgrade()
            .ok_or(LogicalInstallRefusal::RuntimeClosed)?;
        process
            .running
            .accept(&process.coordination, execution, accepted)
    }

    fn install(
        &self,
        start: LogicalStart,
        wait_caps: novarocks_execution_types::OperationWaitCaps,
        executors: LogicalExecutors,
    ) -> Result<InstalledRun, LogicalInstallRefusal> {
        start
            .validate()
            .map_err(LogicalInstallRefusal::InvalidStart)?;
        let process = self
            .process
            .upgrade()
            .ok_or(LogicalInstallRefusal::RuntimeClosed)?;
        let activation = start.first_attempt.activation;
        let slot = ActivationSlot::new(ActivationRequest {
            wait_caps,
            max_error_duration: start.budgets.remote_cleanup_timeout,
            statement_deadline: start.statement_deadline,
        });
        self.binding
            .set(Binding {
                activation,
                slot: slot.clone(),
                #[cfg(test)]
                consumer: Arc::downgrade(&executors.consumer),
                #[cfg(all(test, novarocks_dev_controls))]
                observation: start.budgets.observation,
            })
            .map_err(|_| LogicalInstallRefusal::DuplicateExecution)?;
        let scopes = Scopes::new(
            Arc::from(start.identity.to_string()),
            process.reaper.clone(),
            process.coordination.jobs().clone(),
        );
        let writer = Writer::new(
            start,
            executors,
            slot,
            process.clock.clone(),
            self.lifecycle.clone(),
        );
        #[cfg(novarocks_dev_controls)]
        let writer = {
            let mut writer = writer;
            writer.memory_observer = self.memory_observer.clone();
            writer.control = self.control.clone();
            writer
        };
        let (handle, commands) = Handle::new(activation, &writer.inbox.sender);
        let task = Execution {
            writer,
            scopes,
            commands,
            progress: handle.progress.clone(),
            installed: handle.clone(),
            ready: false,
            close: None,
        };
        process.running.install(activation.execution(), &handle)?;
        let run = Box::pin(supervision::run(
            Box::new(task),
            handle.clone(),
            process.reaper.clone(),
        ));
        Ok(InstalledRun { handle, run })
    }
}

#[cfg(test)]
mod tests;
