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

use super::activation::{ActivationRequest, ActivationSlot};
use super::{
    handle::Handle,
    jobs::scopes::Scopes,
    running::Running,
    supervision,
    writer::{Execution, Writer},
};
use crate::execution::{
    executor::LogicalExecutors,
    logical_runtime::{
        AcceptedExecution, InstalledRun, LogicalInstallRefusal, LogicalRuntimeInstall,
    },
};
use crate::runtime::ports::*;
use novarocks_coordination_runtime::CoordinationExecutor;
use novarocks_coordination_types::{AttemptActivationIdentity, MonotonicClock};
use novarocks_execution_types::QueryExecutionId;
use novarocks_logical_execution::start::LogicalStart;
use std::sync::{Arc, OnceLock, Weak};

pub struct Process<A: Bindings> {
    pub running: Running<A>,
    pub coordination: CoordinationExecutor,
    pub clock: Arc<dyn MonotonicClock>,
    pub reaper: Arc<A::Reaper>,
}

pub struct Binding<A: Bindings> {
    pub activation: AttemptActivationIdentity,
    pub slot: Arc<ActivationSlot<A>>,
    #[cfg(feature = "test-support")]
    pub consumer: Weak<crate::delivery::ConsumerExecutor>,
}

pub struct Installer<A: Bindings> {
    pub process: Weak<Process<A>>,
    pub binding: Arc<OnceLock<Binding<A>>>,
    pub lifecycle: Arc<A::Lifecycle>,
    #[cfg(novarocks_dev_controls)]
    pub memory_observer: Option<Weak<A::Memory>>,
    #[cfg(novarocks_dev_controls)]
    pub control: Option<Arc<A::Control>>,
}

impl<A: Bindings> LogicalRuntimeInstall for Installer<A> {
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
        config: crate::execution::LogicalExecutionSupervisorConfig,
        executors: LogicalExecutors,
    ) -> Result<InstalledRun, LogicalInstallRefusal> {
        start
            .validate()
            .map_err(LogicalInstallRefusal::InvalidStart)?;
        let process = self
            .process
            .upgrade()
            .ok_or(LogicalInstallRefusal::RuntimeClosed)?;
        executors.governance.observe_with(process.running.1.clone());
        let activation = start.first_attempt.activation;
        let slot = ActivationSlot::new(ActivationRequest {
            wait_caps: config.operation_wait_caps(),
            task_info_update_interval: config.task_info_update_interval(),
            max_error_duration: start.budgets.remote_cleanup_timeout,
            statement_deadline: start.statement_deadline,
        });
        self.binding
            .set(Binding {
                activation,
                slot: slot.clone(),
                #[cfg(feature = "test-support")]
                consumer: Arc::downgrade(&executors.consumer),
            })
            .map_err(|_| LogicalInstallRefusal::DuplicateExecution)?;
        let scopes = Scopes::new::<A>(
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
