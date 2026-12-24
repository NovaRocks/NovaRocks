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
    task::{ExecutionFailure, ExecutionResult, PreparedTaskExecution, handle::JobTaskExecution},
    task_control::TaskExecutionControl,
};
use novarocks_execution_types::{
    TaskIdentity,
    failure::{FailureClass, FailureFact, FailureProjection, FailureReason, domain},
};
use novarocks_worker::root_result_channel::{RootPhysicalExitObservation, RootResultChannel};
use std::{
    sync::{Arc, Mutex},
    task::{Context, Poll, ready},
};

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
    /// Take what a failed preparation installed. The Root producer is asked to
    /// stop here; every remaining step belongs to the returned rollback.
    pub(crate) fn begin_rollback(&self) -> ResourceRollback {
        let mut state = std::mem::take(&mut *self.state.lock().unwrap());
        if let Some(root) = &state.root {
            root.request_rollback()
        }
        ResourceRollback {
            #[cfg(novarocks_dev_controls)]
            gate: self
                .prepared_exit_gate
                .lock()
                .unwrap()
                .take()
                .map(|gate| (gate, state.control.take().expect("prepared Task control"))),
            dormant: state.dormant.take(),
            kernel: None,
            root: state.root.take(),
        }
    }
}

/// The remaining resources in the order they leave: the runners, the Root
/// producer that may still read for them, then the kernel's own resources.
pub(crate) struct ResourceRollback {
    #[cfg(novarocks_dev_controls)]
    gate: Option<(
        super::prepared_exit_control::PreparedExitGate,
        Arc<TaskExecutionControl>,
    )>,
    dormant: Option<PreparedTaskExecution>,
    kernel: Option<JobTaskExecution>,
    root: Option<RpcRootPreparation>,
}
impl ResourceRollback {
    pub(crate) fn poll(&mut self, cx: &mut Context<'_>) -> Poll<()> {
        #[cfg(novarocks_dev_controls)]
        if let Some((gate, control)) = &mut self.gate {
            let held = control.accepted().is_none_or(|decision| {
                decision
                    .originating_failure()
                    .is_some_and(|source| source.same_occurrence(gate.cause()))
            });
            if held && !gate.poll_open() {
                return Poll::Pending;
            }
            self.gate = None;
        }
        if let Some(dormant) = self.dormant.take() {
            // Nobody waits for this group: the poll below ends with it.
            let (stopped, _) = tokio::sync::oneshot::channel();
            let kernel = self.kernel.insert(dormant.into_execution_job(stopped));
            kernel.finish_without_start();
        }
        if let Some(kernel) = &mut self.kernel {
            ready!(kernel.poll_unstarted(cx));
        }
        if let Some(root) = &self.root {
            ready!(root.poll_exit());
            self.root = None;
        }
        if let Some(kernel) = self.kernel.take() {
            kernel.rollback();
        }
        Poll::Ready(())
    }
}
