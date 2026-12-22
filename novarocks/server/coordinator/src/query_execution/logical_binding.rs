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

//! Per-request access to the resource exit, diagnostic receipts and lifecycle snapshot.

use crate::query_execution::lifecycle_diagnostics::{
    CoordinatorLifecycleDiagnostics, QueryLifecycleConvergenceSnapshot,
    RuntimeFilterTerminalRollupSnapshot,
};
use novarocks_coordination_types::{
    AttemptActivationIdentity, ExecutionFailureInput, ExecutionFailureSite, MonotonicInstant,
    QueryExecutionError, QueryFailureReason, RuntimeFilterDiagnostic,
};
use novarocks_execution_types::{SafeDetail, failure::FailureProjection};
use novarocks_logical_execution::effect::AttemptLifecycleDiagnostic;
use novarocks_query::{
    api::{
        BackendInstalledAttemptPort, ComputationReadyToken, LogicalFuture,
        StatementBackendHealthFailure,
    },
    coordination::executor::ConsumerObservationPort,
};
use std::sync::{Arc, Mutex, OnceLock};
use tokio::sync::Notify;

pub(crate) struct LogicalAttemptBindingCell {
    writer: Arc<OnceLock<crate::coordination::install::Binding>>,
    writer_observation: OnceLock<Arc<OriginalAttemptObservation>>,
    retain_profile: bool,
    lifecycle: Arc<CoordinatorLifecycleDiagnostics>,
}

/// A small receipt of the original publisher, never a copy of its rich profile
/// snapshot or an additional reader of canonical replies.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum OriginalProfilePublication {
    NoProfile {
        cut: ComputationReadyToken,
    },
    Published {
        cut: ComputationReadyToken,
        selected_at: MonotonicInstant,
        closure: crate::task_execution::profile_diagnostics::ProfileDiagnosticClosure,
    },
}

struct DetachedLifecycle {
    selection: Option<Arc<RuntimeFilterDiagnostic>>,
    snapshot: RuntimeFilterTerminalRollupSnapshot,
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
    profile: Option<Result<OriginalProfilePublication, QueryExecutionError>>,
    convergence: Option<ReadyConvergencePublished>,
    lifecycle: Option<DetachedLifecycle>,
    lifecycle_selection: Option<Arc<RuntimeFilterDiagnostic>>,
}

pub(crate) struct OriginalAttemptObservation {
    activation: AttemptActivationIdentity,
    retain_profile: bool,
    observe_lifecycle: bool,
    state: Mutex<ObservationState>,
    changed: Notify,
}

impl LogicalAttemptBindingCell {
    pub(crate) fn new(
        retain_profile: bool,
        lifecycle: Arc<CoordinatorLifecycleDiagnostics>,
    ) -> Arc<Self> {
        Arc::new(Self {
            writer: Arc::default(),
            writer_observation: OnceLock::new(),
            retain_profile,
            lifecycle,
        })
    }
    pub(crate) fn writer_installer(
        &self,
        process: &Arc<crate::coordination::install::Process>,
    ) -> crate::coordination::install::Installer {
        crate::coordination::install::Installer {
            binding: self.writer.clone(),
            lifecycle: self.lifecycle.clone(),
            process: Arc::downgrade(process),
            #[cfg(novarocks_dev_controls)]
            memory_observer: None,
            #[cfg(novarocks_dev_controls)]
            control: None,
        }
    }
    pub(crate) fn writer_binding(&self) -> Option<&crate::coordination::install::Binding> {
        self.writer.get()
    }
    pub(crate) fn bind_writer_observation(
        &self,
        activation: AttemptActivationIdentity,
        observe_lifecycle: bool,
    ) -> Arc<OriginalAttemptObservation> {
        let row =
            OriginalAttemptObservation::new(activation, self.retain_profile, observe_lifecycle);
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
    ) -> Result<&crate::task_execution::activation::release::ResourceExit, QueryExecutionError>
    {
        self.writer_binding()
            .filter(|row| row.activation == activation)
            .map(|row| &row.slot.exit)
            .ok_or_else(|| binding_error("original activation has no resource exit"))
    }
}

impl OriginalAttemptObservation {
    pub(crate) fn new(
        activation: AttemptActivationIdentity,
        retain_profile: bool,
        observe_lifecycle: bool,
    ) -> Arc<Self> {
        Arc::new(Self {
            activation,
            retain_profile,
            observe_lifecycle,
            state: Mutex::new(ObservationState {
                registered_cut: None,
                profile: None,
                convergence: None,
                lifecycle: None,
                lifecycle_selection: None,
            }),
            changed: Notify::new(),
        })
    }
    pub(crate) fn activation(&self) -> AttemptActivationIdentity {
        self.activation
    }
    pub(crate) fn observes_lifecycle(&self) -> bool {
        self.observe_lifecycle
    }
    pub(crate) fn select_lifecycle(
        &self,
        lifecycle_runtime_filters: Option<Arc<RuntimeFilterDiagnostic>>,
    ) {
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(selection) = lifecycle_runtime_filters {
            assert!(
                state
                    .lifecycle_selection
                    .as_ref()
                    .is_none_or(|previous| Arc::ptr_eq(previous, &selection)),
                "one original lifecycle selection"
            );
            state.lifecycle_selection = Some(selection);
        }
        drop(state);
        self.changed.notify_waiters();
    }

    pub(crate) fn lifecycle_selection(&self) -> Option<Arc<RuntimeFilterDiagnostic>> {
        self.state
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .lifecycle_selection
            .clone()
    }
    pub(crate) fn commit_registered_cut(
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
    pub(crate) fn notify_cut_registered(&self) {
        self.changed.notify_waiters();
    }
    async fn wait_registered_cut(
        &self,
        exit: &crate::task_execution::activation::release::ResourceExit,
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
    pub(crate) fn profile_published(
        &self,
        original: OriginalProfilePublication,
    ) -> Result<(), QueryExecutionError> {
        let cut = match original {
            OriginalProfilePublication::NoProfile { cut }
            | OriginalProfilePublication::Published { cut, .. } => cut,
        };
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        if state.registered_cut != Some(cut)
            || matches!(original, OriginalProfilePublication::NoProfile { .. })
                == self.retain_profile
        {
            return Err(binding_error(
                "profile publication differs from its original cut or policy",
            ));
        }
        if let Some(previous) = &state.profile {
            return if *previous == Ok(original) {
                Ok(())
            } else {
                Err(binding_error(
                    "original profile publication cannot be replaced",
                ))
            };
        }
        state.profile = Some(Ok(original));
        drop(state);
        self.changed.notify_waiters();
        Ok(())
    }
    pub(crate) fn profile_failed(&self, original: QueryExecutionError) {
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        if state.profile.is_none() {
            state.profile = Some(Err(original));
        }
        drop(state);
        self.changed.notify_waiters();
    }
    pub(crate) fn detach_lifecycle(
        &self,
        selection: Option<Arc<RuntimeFilterDiagnostic>>,
        snapshot: RuntimeFilterTerminalRollupSnapshot,
    ) {
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        assert!(
            state.lifecycle.is_none(),
            "one original detached lifecycle snapshot"
        );
        state.lifecycle = Some(DetachedLifecycle {
            selection,
            snapshot,
        });
        drop(state);
        self.changed.notify_waiters();
    }
}

impl BackendInstalledAttemptPort for LogicalAttemptBindingCell {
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

impl ConsumerObservationPort for LogicalAttemptBindingCell {
    fn diagnostics(
        &self,
        activation: AttemptActivationIdentity,
        deadline: MonotonicInstant,
    ) -> LogicalFuture<'_, Result<(), QueryExecutionError>> {
        Box::pin(async move {
            let row = self.observation(activation)?;
            let registered = row
                .wait_registered_cut(self.resource_exit(activation)?)
                .await?;
            loop {
                let changed = row.changed.notified();
                tokio::pin!(changed);
                changed.as_mut().enable();
                let publication = row
                    .state
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .profile
                    .clone();
                let cut = registered;
                if cut.diagnostic_deadline() != deadline {
                    return Err(binding_error(
                        "diagnostic deadline differs from the original cut",
                    ));
                }
                if let Some(original) = publication {
                    return original.map(|_| ());
                }
                if !row.retain_profile {
                    return row.profile_published(OriginalProfilePublication::NoProfile { cut });
                }
                tokio::select! {
                    _=changed=>{},
                    _=self.resource_exit(activation)?.wait()=> {
                        return row.state.lock().unwrap_or_else(|e|e.into_inner()).profile.clone()
                            .ok_or_else(||binding_error("original diagnostic publisher exited without a publication receipt"))?.map(|_|());
                    }
                }
            }
        })
    }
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

impl OriginalAttemptObservation {
    pub(crate) fn publish_lifecycle(
        &self,
        lifecycle: &CoordinatorLifecycleDiagnostics,
        original: AttemptLifecycleDiagnostic,
    ) -> Result<(), QueryExecutionError> {
        if !self.observes_lifecycle() {
            return Ok(());
        }
        let detached = {
            let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
            let detached = state.lifecycle.as_ref().ok_or_else(|| {
                binding_error("original lifecycle snapshot was not transferred before attempt exit")
            })?;
            let same_selection = match (&detached.selection, &original.runtime_filters) {
                (None, None) => true,
                (Some(a), Some(b)) => Arc::ptr_eq(a, b),
                _ => false,
            };
            if !same_selection {
                return Err(binding_error(
                    "lifecycle publication has a foreign original selection",
                ));
            }
            state.lifecycle.take().unwrap()
        };
        lifecycle.publish(QueryLifecycleConvergenceSnapshot {
            execution_id: original.activation.execution(),
            primary_error: None,
            failure: original.accepted_failure,
            worker_node_executions_converged: original.all_node_executions_closed,
            runtime_filter: detached.snapshot,
        });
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
