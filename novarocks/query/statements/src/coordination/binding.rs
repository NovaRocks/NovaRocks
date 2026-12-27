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

//! Per-request access to the resource exit and convergence.

use crate::api::{BackendInstalledAttemptPort, StatementBackendHealthFailure};
use crate::lifecycle_diagnostics::CoordinatorLifecycleDiagnostics;
use novarocks_coordination::delivery::{ComputationReadyToken, ConsumerObservationPort};
use novarocks_coordination::logical_source::LogicalFuture;
use novarocks_coordination_types::{
    AttemptActivationIdentity, ExecutionFailureInput, ExecutionFailureSite, QueryExecutionError,
    QueryFailureReason,
};
use novarocks_execution_types::{SafeDetail, failure::FailureProjection};
use std::sync::{Arc, Mutex, OnceLock};
use tokio::sync::Notify;

use novarocks_coordination::runtime::{install, ports::Bindings};
pub struct LogicalAttemptBindingCell<A: Bindings> {
    writer: Arc<OnceLock<install::Binding<A>>>,
    writer_observation: OnceLock<Arc<OriginalAttemptObservation>>,
    lifecycle: Arc<CoordinatorLifecycleDiagnostics>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct ReadyConvergencePublished {
    cut: ComputationReadyToken,
    all_node_executions_closed: bool,
    remote_tracking_ended: bool,
    local_resources_exited: bool,
}

struct ObservationState {
    registered_cut: Option<ComputationReadyToken>,
    convergence: Option<ReadyConvergencePublished>,
}

pub struct OriginalAttemptObservation {
    pub activation: AttemptActivationIdentity,
    state: Mutex<ObservationState>,
    changed: Notify,
}

impl<A: Bindings<Lifecycle = CoordinatorLifecycleDiagnostics>> LogicalAttemptBindingCell<A> {
    pub fn new(lifecycle: Arc<CoordinatorLifecycleDiagnostics>) -> Arc<Self> {
        Arc::new(Self {
            writer: Arc::default(),
            writer_observation: OnceLock::new(),
            lifecycle,
        })
    }
    pub fn writer_installer(&self, process: &Arc<install::Process<A>>) -> install::Installer<A> {
        install::Installer {
            binding: self.writer.clone(),
            lifecycle: self.lifecycle.clone(),
            process: Arc::downgrade(process),
            #[cfg(novarocks_dev_controls)]
            memory_observer: None,
            #[cfg(novarocks_dev_controls)]
            control: None,
        }
    }
    pub fn writer_binding(&self) -> Option<&install::Binding<A>> {
        self.writer.get()
    }
    pub fn bind_writer_observation(
        &self,
        activation: AttemptActivationIdentity,
    ) -> Arc<OriginalAttemptObservation> {
        let row = OriginalAttemptObservation::new(activation);
        assert!(self.writer_observation.set(row.clone()).is_ok());
        row
    }
    fn observation(
        &self,
        activation: AttemptActivationIdentity,
    ) -> Result<Arc<OriginalAttemptObservation>, QueryExecutionError> {
        self.writer_observation
            .get()
            .filter(|row| row.activation == activation)
            .cloned()
            .ok_or_else(|| binding_error("original activation has no installed observation row"))
    }
    fn resource_exit(
        &self,
        activation: AttemptActivationIdentity,
    ) -> Result<&novarocks_coordination::runtime::release::ResourceExit, QueryExecutionError> {
        self.writer_binding()
            .filter(|row| row.activation == activation)
            .map(|row| &row.slot.exit)
            .ok_or_else(|| binding_error("original activation has no resource exit"))
    }
}

impl OriginalAttemptObservation {
    pub fn new(activation: AttemptActivationIdentity) -> Arc<Self> {
        Arc::new(Self {
            activation,
            state: Mutex::new(ObservationState {
                registered_cut: None,
                convergence: None,
            }),
            changed: Notify::new(),
        })
    }
    pub fn commit_registered_cut(
        &self,
        original: ComputationReadyToken,
    ) -> Result<(), QueryExecutionError> {
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        if original.activation() != self.activation
            || state.registered_cut.is_some_and(|held| held != original)
        {
            return Err(binding_error("original computation cut cannot be replaced"));
        }
        state.registered_cut = Some(original);
        Ok(())
    }
    pub fn notify_cut_registered(&self) {
        self.changed.notify_waiters();
    }
    async fn wait_registered_cut(
        &self,
        exit: &novarocks_coordination::runtime::release::ResourceExit,
    ) -> Result<ComputationReadyToken, QueryExecutionError> {
        loop {
            let changed = self.changed.notified();
            if let Some(cut) = self
                .state
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .registered_cut
            {
                return Ok(cut);
            }
            tokio::select! {
                _=changed=>{},
                _=exit.wait()=>return self.state.lock().unwrap_or_else(|e|e.into_inner()).registered_cut
                    .ok_or_else(||binding_error("original computation publisher exited without registering its cut")),
            }
        }
    }
}

impl<A: Bindings<Lifecycle = CoordinatorLifecycleDiagnostics>> BackendInstalledAttemptPort
    for LogicalAttemptBindingCell<A>
{
    fn resources_exited(
        &self,
        activation: AttemptActivationIdentity,
    ) -> LogicalFuture<'_, Result<(), StatementBackendHealthFailure>> {
        Box::pin(async move {
            self.resource_exit(activation)
                .map_err(|error| {
                    StatementBackendHealthFailure::actual_exit_unproven(
                        "original activation has no resource exit",
                        Arc::new(error),
                    )
                })?
                .wait()
                .await
        })
    }
}

impl<A: Bindings<Lifecycle = CoordinatorLifecycleDiagnostics>> ConsumerObservationPort
    for LogicalAttemptBindingCell<A>
{
    fn convergence(
        &self,
        activation: AttemptActivationIdentity,
        all_node_executions_closed: bool,
        remote_tracking_ended: bool,
        local_resources_exited: bool,
    ) -> LogicalFuture<'_, Result<(), QueryExecutionError>> {
        Box::pin(async move {
            let row = self.observation(activation)?;
            row.wait_registered_cut(self.resource_exit(activation)?)
                .await?;
            self.publish_registered_convergence(
                activation,
                all_node_executions_closed,
                remote_tracking_ended,
                local_resources_exited,
            )
        })
    }
    fn publish_registered_convergence(
        &self,
        activation: AttemptActivationIdentity,
        all_node_executions_closed: bool,
        remote_tracking_ended: bool,
        local_resources_exited: bool,
    ) -> Result<(), QueryExecutionError> {
        let row = self.observation(activation)?;
        let mut state = row.state.lock().unwrap_or_else(|e| e.into_inner());
        let cut = state
            .registered_cut
            .ok_or_else(|| binding_error("convergence has no registered computation cut"))?;
        let original = ReadyConvergencePublished {
            cut,
            all_node_executions_closed,
            remote_tracking_ended,
            local_resources_exited,
        };
        if state
            .convergence
            .is_some_and(|previous| previous != original)
        {
            return Err(binding_error(
                "original convergence publication cannot be replaced",
            ));
        }
        state.convergence = Some(original);
        drop(state);
        row.changed.notify_waiters();
        Ok(())
    }
}

fn binding_error(detail: impl Into<String>) -> QueryExecutionError {
    let detail = detail.into();
    QueryExecutionError::from_execution(ExecutionFailureInput::new(
        QueryFailureReason::PreparationProtocol.failure_fact(),
        SafeDetail::truncating(&detail),
        ExecutionFailureSite::Coordinator,
    ))
}
