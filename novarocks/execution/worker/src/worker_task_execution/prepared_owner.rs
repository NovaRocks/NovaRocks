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

//! Resources created during one preparation, moved once to the execution job.
//! Before that transfer the same job handles rollback, including a Root whose
//! producer was started before the kernel could be constructed.
use crate::root_result_session::RpcRootPreparation;
use novarocks_execution::runtime::{
    task::{ExecutionFailure, ExecutionResult, PreparedTaskExecution, io::RootWorkExitProgress},
    task_control::TaskExecutionControl,
};
use novarocks_execution_types::{
    TaskIdentity,
    failure::{FailureClass, FailureFact, FailureProjection, FailureReason, domain},
};
use novarocks_worker::root_result_channel::{RootPhysicalExitObservation, RootResultChannel};
use std::sync::{Arc, Mutex};

#[derive(Debug)]
enum DuplicateRoot {
    Channel,
    Producer,
}
impl std::fmt::Display for DuplicateRoot {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "Root {:?} already installed during Task preparation",
            self
        )
    }
}
impl std::error::Error for DuplicateRoot {}
impl FailureProjection for DuplicateRoot {
    fn failure_fact(&self) -> FailureFact {
        FailureFact::new(
            FailureClass::Invariant,
            FailureReason::new(domain::RPC, std::num::NonZeroU16::new(9640).unwrap()),
        )
    }
}

#[derive(Default)]
struct State {
    birth: Option<RootPhysicalExitObservation>,
    root: Option<RpcRootPreparation>,
    dormant: Option<PreparedTaskExecution>,
    #[cfg(novarocks_dev_controls)]
    control: Option<Arc<TaskExecutionControl>>,
}

pub(crate) struct PreparedResources {
    identity: TaskIdentity,
    state: Mutex<State>,
    observation: Option<novarocks_memory::lane::LaneShards>,
    #[cfg(novarocks_dev_controls)]
    prepared_exit_gate: Mutex<Option<super::prepared_exit_control::PreparedExitGate>>,
}
impl PreparedResources {
    pub(crate) fn new(
        identity: TaskIdentity,
        observation: Option<novarocks_memory::lane::LaneShards>,
    ) -> Arc<Self> {
        Arc::new(Self {
            identity,
            observation,
            state: Mutex::default(),
            #[cfg(novarocks_dev_controls)]
            prepared_exit_gate: Mutex::default(),
        })
    }
    pub(crate) fn observe<T>(&self, work: impl FnOnce() -> T) -> T {
        match &self.observation {
            Some(owner) => owner.run(work),
            None => work(),
        }
    }

    #[cfg(novarocks_dev_controls)]
    pub(crate) fn inject_prepared_exit_failure(
        &self,
        controls: &crate::test_controls::RpcTestControls,
        runtime: &tokio::runtime::Handle,
        readiness: std::task::Waker,
    ) -> Result<Option<ExecutionFailure>, String> {
        let Some(gate) = super::prepared_exit_control::PreparedExitGate::connect(
            controls,
            self.identity,
            runtime,
            readiness,
        )?
        else {
            return Ok(None);
        };
        // A concurrent original stop may already have begun rollback while the
        // finite runner connection was established. It wins without a new fault.
        if self.state.lock().unwrap().dormant.is_none() {
            return Ok(None);
        }
        let cause = gate.cause().clone();
        let mut slot = self.prepared_exit_gate.lock().unwrap();
        if slot.is_some() {
            return Err("prepared exit gate is already installed".into());
        }
        *slot = Some(gate);
        Ok(Some(cause))
    }

    pub(crate) fn identity(&self) -> TaskIdentity {
        self.identity
    }
    pub(crate) fn record_root_birth(&self, channel: &RootResultChannel) -> ExecutionResult<()> {
        let mut state = self.state.lock().unwrap();
        if state.birth.is_some() {
            return Err(ExecutionFailure::from_domain(DuplicateRoot::Channel));
        }
        state.birth = Some(channel.physical_exit_observation());
        Ok(())
    }
    pub(crate) fn root_birth_matches(&self, channel: &RootResultChannel) -> bool {
        self.state
            .lock()
            .unwrap()
            .birth
            .as_ref()
            .is_some_and(|birth| birth.belongs_to(channel))
    }
    pub(crate) fn install_root(&self, root: RpcRootPreparation) -> ExecutionResult<()> {
        let mut state = self.state.lock().unwrap();
        if state.root.is_some() {
            return Err(ExecutionFailure::from_domain(DuplicateRoot::Producer));
        }
        state.root = Some(root);
        Ok(())
    }
    pub(super) fn install(
        &self,
        dormant: PreparedTaskExecution,
        _control: Arc<TaskExecutionControl>,
    ) {
        let mut state = self.state.lock().unwrap();
        state.dormant = Some(dormant);
        #[cfg(novarocks_dev_controls)]
        {
            state.control = Some(_control);
        }
    }
    pub(crate) fn take_exchange_retirement(
        &self,
    ) -> Option<novarocks_execution::runtime::task::ExchangeReceiverRetirement> {
        self.state
            .lock()
            .unwrap()
            .dormant
            .as_mut()
            .expect("installed prepared kernel")
            .take_exchange_retirement()
    }

    pub(super) fn take_for_job(&self) -> PreparedTaskExecution {
        let mut state = std::mem::take(&mut *self.state.lock().unwrap());
        if let Some(root) = state.root.take() {
            root.adopt_runtime()
        }
        state.dormant.take().expect("prepared kernel")
    }
    pub(crate) fn rollback_job(&self, wait: impl Fn()) {
        let mut state = std::mem::take(&mut *self.state.lock().unwrap());
        if let Some(root) = &state.root {
            root.request_rollback()
        }
        #[cfg(novarocks_dev_controls)]
        if let Some(mut gate) = self.prepared_exit_gate.lock().unwrap().take() {
            let control = state.control.take().expect("prepared Task control");
            while control.accepted().is_none_or(|decision| {
                decision
                    .originating_failure()
                    .is_some_and(|source| source.same_occurrence(gate.cause()))
            }) && !gate.poll_open()
            {
                wait();
            }
        }
        if let Some(dormant) = state.dormant.take() {
            let (send, receive) = tokio::sync::oneshot::channel();
            let mut kernel = dormant.into_execution_job(send);
            kernel.finish_without_start();
            let _stopped = receive
                .blocking_recv()
                .expect("the failed preparation retains its group");
            kernel.rollback();
        }
        if let Some(root) = state.root {
            loop {
                match root.poll_exit() {
                    RootWorkExitProgress::Pending => wait(),
                    RootWorkExitProgress::Exited => break,
                    RootWorkExitProgress::Unresolved => {
                        panic!("Root preparation exit remains unresolved")
                    }
                }
            }
        }
    }
}
