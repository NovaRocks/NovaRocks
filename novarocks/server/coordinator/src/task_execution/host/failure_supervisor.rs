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

//! The original cleanup carrier, separate from normal attempt dispatch.

use super::{
    failure_lifecycle::{CleanupRequest, NodeCleanup},
    failure_publication::FailureContext,
    observations::{ObservationError, host_turn::OrderedObservationFailure},
    transport::{ActorTransportExecutor, FailureAttempt},
};
use crate::control_runtime::actor::{CoordinatorActor, CoordinatorEffect};
use futures::future::{BoxFuture, join_all};
use novarocks_control_runtime::{
    actor_turn::{ActorRegistration, ActorRuntime, EffectTicket},
    completion::ReportSlot,
    exit_custody::ExitCustody,
    exit_work::{ExitWorkError, PanicPayload, PanicSink, run_future},
    obligation::WorkRetirementObserver,
    reported_work::ReportedWork,
    transaction::ScopeHandle,
};
use novarocks_control_runtime_core::{
    completion::ConsumerKind,
    identity::{ConsumerId, ScopedWorkRef},
};
use novarocks_coordination_runtime::TransportExecutor;
use novarocks_coordination_types::{AttemptActionId, MonotonicInstant};
use std::{
    collections::BTreeSet,
    future::Future,
    pin::Pin,
    sync::Arc,
    task::{Context, Poll, Wake, Waker},
};
use tokio::task::{JoinError, JoinHandle};

pub(crate) struct FailureCleanupRequest {
    #[allow(
        dead_code,
        reason = "The original panic allocation remains in the failed attempt custody."
    )]
    pub(crate) core_panic: PanicPayload,
    pub(crate) publication: Result<(), Arc<super::failure_publication::FailurePublicationError>>,
    pub(crate) root_reply: Option<Result<(), Arc<super::publication::PublicationError>>>,
    pub(crate) observation_drain: Result<(), ObservationError>,
    pub(crate) unconfirmed: Box<[CleanupRequest]>,
}

pub(crate) enum NodeResult {
    Closed,
    Unconfirmed(CleanupRequest),
    Attempt(Box<FailureAttempt>),
}

/// The bound Backend/bridge cleanup owner consumes the original requests and
/// transfers unresolved remote responsibility before returning. Its borrowed
/// or child work must really exit before the enclosing job can retire.
pub(crate) trait FailureCleanupPort: Send + 'static {
    /// Each future owns only its original target and its own remaining budget.
    fn prepare(
        &self,
        node: NodeCleanup,
        cut: Option<MonotonicInstant>,
    ) -> BoxFuture<'static, NodeResult>;

    fn finish(
        self: Box<Self>,
        original: FailureCleanupRequest,
        attempts: Vec<FailureAttempt>,
    ) -> BoxFuture<'static, ()>;
}

async fn cleanup_nodes(
    nodes: Vec<BoxFuture<'static, NodeResult>>,
) -> (Vec<FailureAttempt>, Box<[CleanupRequest]>) {
    let mut attempts = Vec::with_capacity(nodes.len());
    let mut unconfirmed = Vec::new();
    // Poll independently, retain the original roster order for residual delivery.
    for result in join_all(nodes).await {
        match result {
            NodeResult::Closed => {}
            NodeResult::Unconfirmed(request) => unconfirmed.push(request),
            NodeResult::Attempt(attempt) => {
                if !attempt.confirmed() {
                    unconfirmed.push(attempt.request);
                }
                attempts.push(*attempt);
            }
        }
    }
    (attempts, unconfirmed.into_boxed_slice())
}

struct SupervisorWake {
    runtime: ActorRuntime<CoordinatorActor>,
    registration: ActorRegistration,
}
impl Wake for SupervisorWake {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }
    fn wake_by_ref(self: &Arc<Self>) {
        let _ = self.runtime.notify_host_actor(&self.registration);
    }
}

/// One unstarted Work, pre-paid in the attempt Scope and named by its immutable
/// runtime registration. The assembler retains it until failure or normal drain.
#[must_use]
pub(crate) struct FailureSupervisor {
    runtime: ActorRuntime<CoordinatorActor>,
    registration: ActorRegistration,
    original: ReportedWork,
    observer: ConsumerId,
    executor: ActorTransportExecutor,
}

impl FailureSupervisor {
    pub(crate) fn new(
        runtime: ActorRuntime<CoordinatorActor>,
        registration: ActorRegistration,
        original: ReportedWork,
        observer: ConsumerId,
        executor: ActorTransportExecutor,
    ) -> Self {
        assert!(registration.matches_scope(original.work().scope()));
        assert_eq!(
            original.report().consumer_kind(observer).unwrap(),
            ConsumerKind::Observer
        );
        Self {
            runtime,
            registration,
            original,
            observer,
            executor,
        }
    }

    pub(crate) fn matches(
        &self,
        runtime: &ActorRuntime<CoordinatorActor>,
        registration: &ActorRegistration,
        work: ScopedWorkRef,
    ) -> bool {
        self.runtime.same_runtime(runtime)
            && self.registration.same_registration(registration)
            && self.original.work().reference() == work
    }
    pub(crate) fn reservation_id(&self) -> novarocks_control_runtime_core::identity::ReservationId {
        self.original.reservation_id()
    }

    // Design: ADR-0360 (docs/adr/ADR-0360-own-rpc-dials-in-the-pool-and-clean-up-dispatched-nodes.md)
    pub(crate) fn start(
        self,
        ticket: EffectTicket<CoordinatorEffect>,
        context: FailureContext,
        unresolved_actions: BTreeSet<AttemptActionId>,
        port: Box<dyn FailureCleanupPort>,
        observations: Option<OrderedObservationFailure>,
    ) -> RunningFailureSupervisor {
        assert_eq!(ticket.actor, self.registration.actor());
        assert_eq!(ticket.descriptor.work, self.original.work().reference());
        self.runtime
            .validate_failure_effect_ticket(&ticket)
            .expect("original supervisor ticket");
        let ticket = Arc::new(ticket);
        let body_ticket = ticket.clone();
        let runtime = self.runtime.clone();
        let FailureContext {
            lifecycle,
            publications,
        } = context;
        let cut = publications.remote_deadline();
        let (lost, nodes) = lifecycle.transfer();
        let reports: Vec<_> = nodes.iter().map(|n| n.reports.clone()).collect();
        let jobs = nodes
            .into_iter()
            .map(|node| port.prepare(node, cut))
            .collect();
        let data = TransportExecutor::data(self.executor.data.clone());
        let body = async move {
            // The original supervisor keeps all branches, including the data
            // Join. Queue disposal precedes tail disposal on that same branch.
            let drain = async move {
                let Some(original) = observations else {
                    return Ok(Ok(()));
                };
                data.spawn_owned(async move {
                    original.dispose_queued()?;
                    original.dispose_tail().await
                })
                .await
            };
            let (done, finished) = tokio::sync::oneshot::channel();
            let cleanup = async move {
                let result = cleanup_nodes(jobs).await;
                let _ = done.send(());
                result
            };
            let ((publication, root_reply), (attempts, unconfirmed), drain) = tokio::join!(
                publications.publish_original(
                    &runtime,
                    &body_ticket,
                    unresolved_actions.into_iter().collect(),
                    lost,
                    reports,
                    finished
                ),
                cleanup,
                drain,
            );
            let observation_drain = drain.unwrap_or_else(|error| match error.try_into_panic() {
                Ok(cause) => std::panic::resume_unwind(cause),
                Err(canceled) => std::panic::resume_unwind(Box::new(canceled)),
            });
            let core_panic = runtime
                .take_failure_payload(body_ticket.actor)
                .expect("original failed actor")
                .expect("original Core failure payload");
            port.finish(
                FailureCleanupRequest {
                    core_panic,
                    publication,
                    root_reply,
                    observation_drain,
                    unconfirmed,
                },
                attempts,
            )
            .await;
        };
        self.launch(Some(ticket), body)
    }

    pub(crate) fn close_unused(
        self,
        port: Box<dyn FailureCleanupPort>,
    ) -> RunningFailureSupervisor {
        let state = self
            .runtime
            .snapshot(self.registration.actor())
            .expect("original attempt registration");
        assert!(state.sealed && !state.failed);
        self.launch(None, async move {
            drop(port);
        })
    }

    fn launch(
        self,
        ticket: Option<Arc<EffectTicket<CoordinatorEffect>>>,
        body: impl Future<Output = ()> + Send + 'static,
    ) -> RunningFailureSupervisor {
        let scope = self.original.work().scope().clone();
        let header = self.original.work().retirement_observer();
        let report = self.original.report().clone();
        let (custody, exit) = ExitCustody::from_admitted(self.original);
        let panic = PanicSink::new();
        let join = self
            .executor
            .control
            .spawn_owned(run_future(exit, body, panic.clone()));
        let waker = Waker::from(Arc::new(SupervisorWake {
            runtime: self.runtime.clone(),
            registration: self.registration.clone(),
        }));
        RunningFailureSupervisor {
            runtime: self.runtime,
            registration: self.registration,
            scope,
            header,
            custody,
            report,
            observer: self.observer,
            ticket,
            join: Some(join),
            panic,
            waker,
            finished: false,
        }
    }
}

#[derive(Debug)]
#[allow(
    dead_code,
    reason = "The failure bridge retains the exact original Join or exit failure."
)]
pub(crate) enum FailureSupervisorError {
    Join(JoinError),
    Exit(ExitWorkError),
    ChildExitUnresolved,
}

#[must_use = "the host retains the supervisor's Join, panic, and original ticket"]
pub(crate) struct RunningFailureSupervisor {
    runtime: ActorRuntime<CoordinatorActor>,
    registration: ActorRegistration,
    scope: ScopeHandle,
    header: WorkRetirementObserver,
    custody: ExitCustody,
    report: ReportSlot,
    observer: ConsumerId,
    ticket: Option<Arc<EffectTicket<CoordinatorEffect>>>,
    join: Option<JoinHandle<Result<(), ExitWorkError>>>,
    panic: PanicSink,
    waker: Waker,
    finished: bool,
}

impl RunningFailureSupervisor {
    /// Passive evidence of the actual failed-owner transfer. The normal
    /// unused-supervisor close has no failure ticket and cannot satisfy it.
    pub(crate) fn holds_original_failure_ticket(
        &self,
        proof: &novarocks_control_runtime::actor_turn::ActorFailureProof,
    ) -> bool {
        self.registration.same_registration(proof.registration())
            && self
                .ticket
                .as_ref()
                .is_some_and(|ticket| ticket.actor == self.registration.actor())
    }
    pub(crate) fn panic(&self) -> &PanicSink {
        &self.panic
    }

    /// Poll once in the original host turn. A pending Join is only woken by
    /// the actual carrier. Publication and a failed Join leave the ticket live.
    pub(crate) fn progress(&mut self) -> Poll<Result<(), FailureSupervisorError>> {
        let Some(join) = self.join.as_mut() else {
            return if self.finished {
                Poll::Ready(Ok(()))
            } else {
                Poll::Pending
            };
        };
        let result = std::task::ready!(Pin::new(join).poll(&mut Context::from_waker(&self.waker)));
        self.join.take();
        match result {
            Err(error) => return Poll::Ready(Err(FailureSupervisorError::Join(error))),
            Ok(Err(error)) => return Poll::Ready(Err(FailureSupervisorError::Exit(error))),
            Ok(Ok(())) => {}
        }
        if !self
            .custody
            .actual_exit_ready()
            .expect("supervisor actual exit")
        {
            return Poll::Ready(Err(FailureSupervisorError::ChildExitUnresolved));
        }
        self.report
            .consume(self.observer)
            .expect("original exit report leg");
        assert!(
            self.custody
                .try_retire()
                .expect("supervisor actual retirement")
        );
        if let Some(ticket) = self.ticket.take() {
            let ticket = Arc::into_inner(ticket).expect("supervisor capture exited");
            let input = ticket.input;
            self.runtime
                .effect_completed_for(&self.registration, ticket)
                .expect("original supervisor completion");
            self.runtime
                .retire_input(self.registration.actor(), input)
                .expect("original supervisor input");
        }
        assert!(
            self.scope
                .reap_observed_header(&self.header)
                .expect("original supervisor header")
        );
        self.finished = true;
        Poll::Ready(Ok(()))
    }
}

#[cfg(test)]
pub(crate) mod tests;
