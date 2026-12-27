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

use super::*;
use crate::logical_source::{
    LogicalFactSource, LogicalFuture, LogicalSourceClosed, LogicalSourceRefusal,
};
use novarocks_coordination_types::{AttemptActivationIdentity, ExecutionEffect, MonotonicInstant};
use novarocks_execution_types::AttemptId;
use novarocks_logical_execution::{LogicalSourceId, start::*};
use std::{
    num::NonZeroU64,
    task::{Context, Poll},
    time::Duration,
};

#[derive(Default)]
pub(super) struct PortState {
    pub(super) sources: usize,
    pub(super) commits: usize,
    pub(super) allow_fact: bool,
    pub(super) readiness: Option<LogicalJoinReadiness>,
    pub(super) exit: Option<LogicalExit>,
    pub(super) facts: Vec<LogicalHostFact>,
    pub(super) closes: Vec<novarocks_logical_execution::input::RegistryClose>,
    pub(super) readiness_requests: Vec<bool>,
    pub(super) failure_ingress_closed: bool,
}
type CommitObservation =
    Box<dyn FnOnce(&crate::execution::logical_runtime::LogicalRegistryCommit) + Send>;
#[derive(Default)]
pub(super) struct Port {
    pub(super) state: Mutex<PortState>,
    pub(super) wake: futures::task::AtomicWaker,
    pub(super) exit_wake: futures::task::AtomicWaker,
    pub(super) commit_observer: Mutex<Option<CommitObservation>>,
}
impl Port {
    pub(super) fn progress(&self) {
        self.exit_wake.wake();
        self.wake.wake();
    }
}
pub(super) struct Source(pub(super) Arc<Port>);
impl LogicalFactSource for Source {
    fn id(&self) -> LogicalSourceId {
        LogicalSourceId::new(NonZeroU64::new(1).unwrap())
    }
    fn send(
        &mut self,
        fact: LogicalHostFact,
    ) -> LogicalFuture<'_, Result<(), LogicalSourceClosed>> {
        Box::pin(async move {
            std::future::poll_fn(|cx| {
                self.0.wake.register(cx.waker());
                let state = self.0.state.lock().unwrap();
                if state.failure_ingress_closed {
                    Poll::Ready(Err(LogicalSourceClosed))
                } else if state.allow_fact {
                    Poll::Ready(Ok(()))
                } else {
                    Poll::Pending
                }
            })
            .await?;
            self.0.state.lock().unwrap().facts.push(fact);
            Ok(())
        })
    }
}
pub(super) struct Installed(pub(super) Arc<Port>);
impl InstalledRuntime for Installed {
    fn registry_committed(
        &self,
        original: crate::execution::logical_runtime::LogicalRegistryCommit,
    ) {
        assert!(original.matches(self));
        let observe = self.0.commit_observer.lock().unwrap().take();
        if let Some(observe) = observe {
            observe(&original);
        }
        let mut state = self.0.state.lock().unwrap();
        state.commits += 1;
        assert_eq!(state.commits, 1, "one exact committed original");
    }
    fn source(
        &self,
        kind: LogicalSourceKind,
    ) -> Result<Box<dyn LogicalFactSource>, LogicalSourceRefusal> {
        assert_eq!(kind, LogicalSourceKind::Registry);
        let mut state = self.0.state.lock().unwrap();
        if state.sources != 0 {
            return Err(LogicalSourceRefusal::AlreadyTaken);
        }
        state.sources += 1;
        Ok(Box::new(Source(self.0.clone())))
    }
    fn request_close(&self, close: novarocks_logical_execution::input::RegistryClose) {
        self.0.state.lock().unwrap().closes.push(close);
    }
    fn join_readiness(
        &self,
        close: bool,
    ) -> LogicalFuture<'_, Result<LogicalJoinReadiness, LogicalSourceClosed>> {
        Box::pin(async move {
            self.0.state.lock().unwrap().readiness_requests.push(close);
            std::future::poll_fn(|cx| {
                self.0.wake.register(cx.waker());
                self.0
                    .state
                    .lock()
                    .unwrap()
                    .readiness
                    .map_or(Poll::Pending, |v| Poll::Ready(Ok(v)))
            })
            .await
        })
    }
    fn poll_exit(&self, cx: &mut Context<'_>) -> Poll<LogicalExit> {
        self.0.exit_wake.register(cx.waker());
        self.0
            .state
            .lock()
            .unwrap()
            .exit
            .clone()
            .map_or(Poll::Pending, Poll::Ready)
    }
}
pub fn execution() -> QueryExecutionId {
    QueryExecutionId::new(QueryId::new(81, 7), AttemptId::new(1).unwrap()).unwrap()
}
pub(super) fn start(actor: LogicalExecutionActorId) -> LogicalStart {
    LogicalStart {
        identity: execution().query_id(),
        actor_instance: actor,
        policy: LogicalPolicy {
            effect: ExecutionEffect::None,
            output: LogicalOutputMode::CompletionOnly,
            finish: LogicalFinishBoundary::TaskCompletion,
            root_carrier: None,
            internal_plan: None,
        },
        budgets: LogicalBudgets {
            remote_cleanup_timeout: Duration::from_secs(1),
            observation: ObservationBudgets {
                convergence: Duration::from_secs(1),
            },
        },
        first_attempt: InitialAttempt {
            activation: AttemptActivationIdentity::from_parts(actor.get(), execution(), 1),
        },
        statement_deadline: None,
        started_at: MonotonicInstant::from_origin(Duration::ZERO),
    }
}
pub(super) fn install_for_original(
    handle: &LogicalExecutionRuntimeRegistryHandle,
    execution: QueryExecutionId,
    node_executions: Vec<NodeExecutionRef>,
    original: Option<Arc<OriginalLogicalExit>>,
) -> (Arc<LogicalExecutionRegistration>, Arc<Port>) {
    let reservation = handle
        .reserve_with_original_exit(execution, node_executions, original)
        .unwrap();
    let mut start = start(reservation.actor_instance());
    start.identity = execution.query_id();
    start.first_attempt.activation =
        AttemptActivationIdentity::from_parts(start.actor_instance.get(), execution, 1);
    let port = Arc::new(Port::default());
    port.state.lock().unwrap().readiness = Some(LogicalJoinReadiness::Ready);
    let installed = reservation
        .install_runtime(&start, Arc::new(Installed(port.clone())))
        .unwrap();
    (installed._registration, port)
}

/// Reuse the explicit scripted runtime contract for Backend component tests.
/// Its exit is supplied by the caller; it certifies no real FA Source exit.
#[cfg(test)]
pub(in crate::execution) fn install_backend_component_runtime(
    handle: &LogicalExecutionRuntimeRegistryHandle,
    execution: QueryExecutionId,
    node_executions: Vec<NodeExecutionRef>,
) -> (
    Arc<LogicalExecutionRegistration>,
    AttemptActivationIdentity,
    impl FnOnce() + Send + use<>,
) {
    install_backend_component_runtime_for_original(handle, execution, node_executions, None)
}
/// The same scripted commit seam may retain the exact original QA body. This
/// helper still supplies no actual FA/AP resource-exit proof.
pub(in crate::execution) fn install_backend_component_runtime_for_original(
    handle: &LogicalExecutionRuntimeRegistryHandle,
    execution: QueryExecutionId,
    node_executions: Vec<NodeExecutionRef>,
    original: Option<Arc<OriginalLogicalExit>>,
) -> (
    Arc<LogicalExecutionRegistration>,
    AttemptActivationIdentity,
    impl FnOnce() + Send + use<>,
) {
    let (registration, port) = install_for_original(handle, execution, node_executions, original);
    let activation = AttemptActivationIdentity::from_parts(registration.generation, execution, 1);
    port.state.lock().unwrap().allow_fact = true;
    (registration, activation, move || {
        port.state.lock().unwrap().exit = Some(LogicalExit::Completed);
        port.progress();
    })
}

/// Complete only the scripted runtime. The caller observes the same registry join.
pub struct InstalledFixture {
    port: Arc<Port>,
    registration: Arc<LogicalExecutionRegistration>,
}

impl InstalledFixture {
    pub async fn finish(self, handle: &LogicalExecutionRuntimeRegistryHandle) {
        self.port.state.lock().unwrap().exit = Some(LogicalExit::Completed);
        self.port.progress();
        handle
            .join_and_retire(LogicalExecutionRegistration {
                registry_id: self.registration.registry_id,
                initial_execution: self.registration.initial_execution,
                generation: self.registration.generation,
            })
            .await
            .unwrap();
    }
}

pub fn install_with_memory(
    execution: QueryExecutionId,
    handle: &LogicalExecutionRuntimeRegistryHandle,
    control: Option<crate::memory::StatementMemoryControl>,
    statement: Option<Arc<dyn crate::feedback::ExecutionStatement>>,
    before: impl FnOnce(),
    committed: impl FnOnce() + Send + 'static,
) -> (MemoryConclusion, InstalledFixture) {
    let source = original(statement);
    let mut reservation = handle
        .reserve_with_original_exit(execution, vec![], Some(source.clone()))
        .unwrap();
    let end = reservation.bind_memory(control).unwrap();
    before();
    let mut start = start(reservation.actor_instance());
    start.identity = execution.query_id();
    start.first_attempt.activation =
        AttemptActivationIdentity::from_parts(start.actor_instance.get(), execution, 1);
    let port = Arc::new(Port::default());
    *port.commit_observer.lock().unwrap() = Some(Box::new(move |_| committed()));
    port.state.lock().unwrap().readiness = Some(LogicalJoinReadiness::Ready);
    let installed = reservation
        .install_runtime(&start, Arc::new(Installed(port.clone())))
        .unwrap();
    source.finish_start(handle, None, None);
    (
        end,
        InstalledFixture {
            port,
            registration: installed._registration,
        },
    )
}
pub fn original(
    statement: Option<Arc<dyn crate::feedback::ExecutionStatement>>,
) -> Arc<OriginalLogicalExit> {
    let mut source = OriginalLogicalExit::new();
    Arc::get_mut(&mut source).unwrap().decision = statement;
    source
}
pub fn install_original(
    handle: &LogicalExecutionRuntimeRegistryHandle,
    id: QueryExecutionId,
    source: Arc<OriginalLogicalExit>,
) -> impl FnOnce() + Send + use<> {
    install_backend_component_runtime_for_original(handle, id, vec![], Some(source)).2
}
pub fn report_failure(
    source: &Arc<OriginalLogicalExit>,
    error: novarocks_coordination_types::QueryExecutionError,
) {
    source.report_failure(error);
}
pub fn report_exit(
    source: &Arc<OriginalLogicalExit>,
    registry: &LogicalExecutionRuntimeRegistryHandle,
) {
    source.report_exit(registry.recovery());
}
pub fn notify_exit(registry: &LogicalExecutionRuntimeRegistryHandle) {
    registry.mark_original_exit_ready();
}
pub fn retained(registry: &LogicalExecutionRuntimeRegistryHandle) -> usize {
    registry.recovery().count()
}
pub fn release_retained(registry: &LogicalExecutionRuntimeRegistryHandle) {
    registry.recovery().release_fixture()
}
