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

//! A covered stream borrows the one original R and its one external observer.
//! Frame selection is never an acknowledgement of ordered transport delivery.

use super::super::internal::ObservationEvent;
use super::{NodeExecutionRequestError, NodeExecutionRequestHandle};
use crate::control_runtime::{
    actors::{WorkerAction, WorkerActor},
    node_execution_host::{
        NodeExecutionHostRecord,
        observation::{NodeExecutionObservationError, ObservationSubscription},
    },
    request_endpoint::{RequestAwaitError, RequestDelivery},
    service::NodeExecutionHostAddress,
};
use novarocks_control_runtime::{actor_turn::EffectTicket, reply_notification::ReplyObserver};
use novarocks_control_runtime_core::identity::ScopedWorkRef;
use novarocks_execution_types::OperationOutcome;
use novarocks_worker_decisions::{
    node_execution::{NodeExecutionEffect, NodeExecutionReplyBody, RequestResult},
    observation::{CoveredObservationBookmark, SelectedCoveredObservation},
};
use std::{
    future::Future,
    pin::Pin,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    task::{Context, Poll},
};

#[derive(Default)]
pub(super) struct ObservationRequest {
    pub(super) handed_off: bool,
    subscription: Option<ObservationSubscription>,
    initialized: bool,
    unsubscribing: bool,
    failure: Option<Arc<NodeExecutionObservationError>>,
}
pub(crate) enum NodeExecutionObservationStreamError {
    NodeExecutionRemoved,
    UnknownRequest,
    OwnerFailed,
    FrameOutstanding,
    Intake(RequestAwaitError),
    IntakeRejected(NodeExecutionReplyBody),
    Source(Arc<NodeExecutionObservationError>),
}

impl std::fmt::Display for NodeExecutionObservationStreamError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::NodeExecutionRemoved => {
                f.write_str("Observation stream NodeExecution was removed")
            }
            Self::UnknownRequest => f.write_str("Observation stream original request is unknown"),
            Self::OwnerFailed => f.write_str("Observation stream original owner failed"),
            Self::FrameOutstanding => {
                f.write_str("Observation stream still owns its selected frame")
            }
            Self::Intake(error) => {
                write!(f, "Observation stream original intake failed: {error:?}")
            }
            Self::IntakeRejected(_) => {
                f.write_str("Observation stream original intake was rejected; reply retained")
            }
            Self::Source(error) => write!(f, "Observation stream source failed: {error}"),
        }
    }
}
impl std::fmt::Debug for NodeExecutionObservationStreamError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        // The retained reply body is never traversed by diagnostics.
        f.debug_struct("NodeExecutionObservationStreamError")
            .field("cause", &format_args!("{self}"))
            .finish_non_exhaustive()
    }
}
impl std::error::Error for NodeExecutionObservationStreamError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Source(error) => Some(error.as_ref()),
            Self::Intake(RequestAwaitError::Notification(novarocks_control_runtime::reply_notification::ReplyNotificationError::ActorTurn(error))) => Some(error),
            Self::NodeExecutionRemoved | Self::UnknownRequest | Self::OwnerFailed
            | Self::FrameOutstanding | Self::IntakeRejected(_)
            | Self::Intake(RequestAwaitError::AlreadyTaken | RequestAwaitError::Notification(
                novarocks_control_runtime::reply_notification::ReplyNotificationError::WrongWorkScope
                | novarocks_control_runtime::reply_notification::ReplyNotificationError::WorkNotLive
                | novarocks_control_runtime::reply_notification::ReplyNotificationError::ObserverEnded
                | novarocks_control_runtime::reply_notification::ReplyNotificationError::Failed)) => None,
        }
    }
}

/// The original reply delivery remains held until both stream and last frame
/// owner have ended. Only the stream holds the single external Waker observer.
pub(crate) struct NodeExecutionObservationStream {
    address: NodeExecutionHostAddress,
    work: ScopedWorkRef,
    intake: Option<NodeExecutionRequestHandle>,
    delivery: Option<Arc<RequestDelivery<NodeExecutionReplyBody>>>,
    observer: Option<ReplyObserver<WorkerActor>>,
    outstanding: Arc<AtomicBool>,
}
impl NodeExecutionObservationStream {
    pub(crate) fn end(&mut self) {
        if let Some(mut host) = self.address.lock() {
            host.stream_ended(self.work);
        }
    }
    pub(crate) fn from_request(
        address: NodeExecutionHostAddress,
        work: ScopedWorkRef,
        handle: NodeExecutionRequestHandle,
    ) -> Self {
        Self {
            address,
            work,
            intake: Some(handle),
            delivery: None,
            observer: None,
            outstanding: Arc::new(AtomicBool::new(false)),
        }
    }
    fn select(
        &mut self,
    ) -> Result<Option<ObservationFrameDelivery>, NodeExecutionObservationStreamError> {
        if self.outstanding.load(Ordering::Acquire) {
            return Err(NodeExecutionObservationStreamError::FrameOutstanding);
        }
        let Some(mut host) = self.address.lock() else {
            return Err(NodeExecutionObservationStreamError::NodeExecutionRemoved);
        };
        let selected = host.select_observation(self.work)?;
        drop(host);
        Ok(selected.map(|selected| {
            assert!(
                !self.outstanding.swap(true, Ordering::AcqRel),
                "one original selected frame"
            );
            ObservationFrameDelivery {
                address: self.address.clone(),
                work: self.work,
                selected: Some(selected),
                original: self
                    .delivery
                    .as_ref()
                    .expect("actual intake delivery")
                    .clone(),
                outstanding: self.outstanding.clone(),
            }
        }))
    }
    pub(crate) fn poll_next(
        &mut self,
        cx: &mut Context<'_>,
    ) -> Poll<Result<ObservationFrameDelivery, NodeExecutionObservationStreamError>> {
        if let Some(handle) = self.intake.as_mut() {
            match Pin::new(handle).poll(cx) {
                Poll::Pending => return Poll::Pending,
                Poll::Ready(Err(error)) => {
                    return Poll::Ready(Err(NodeExecutionObservationStreamError::Intake(error)));
                }
                Poll::Ready(Ok(mut delivery)) => {
                    self.observer = delivery.take_observer();
                    let accepted = delivery
                        .body()
                        .matches(RequestResult::Outcome(OperationOutcome::Accepted));
                    self.delivery = Some(Arc::new(delivery));
                    self.intake = None;
                    if !accepted {
                        return Poll::Ready(Err(
                            NodeExecutionObservationStreamError::IntakeRejected(
                                self.delivery
                                    .as_ref()
                                    .expect("same original delivery")
                                    .body()
                                    .clone(),
                            ),
                        ));
                    }
                }
            }
        }
        match self.select() {
            Ok(Some(frame)) => return Poll::Ready(Ok(frame)),
            Err(error) => return Poll::Ready(Err(error)),
            Ok(None) => {}
        }
        // External code, including old Waker Drop, never runs under the
        // NodeExecution lock. Recheck the same source after arming its original R.
        match self
            .observer
            .as_mut()
            .expect("same original stream observer")
            .arm(cx.waker().clone())
        {
            Ok(armed) if !armed.failed => {}
            Ok(_) => return Poll::Ready(Err(NodeExecutionObservationStreamError::OwnerFailed)),
            Err(refusal) => {
                drop(refusal.waker);
                return Poll::Ready(Err(NodeExecutionObservationStreamError::Intake(
                    RequestAwaitError::Notification(refusal.error),
                )));
            }
        }
        self.delivery
            .as_ref()
            .expect("same original stream delivery")
            .notify_original();
        match self.select() {
            Ok(Some(frame)) => Poll::Ready(Ok(frame)),
            Err(error) => Poll::Ready(Err(error)),
            Ok(None) => Poll::Pending,
        }
    }
    pub(crate) fn bookmark(
        &self,
    ) -> Result<CoveredObservationBookmark, NodeExecutionObservationStreamError> {
        let Some(mut host) = self.address.lock() else {
            return Err(NodeExecutionObservationStreamError::NodeExecutionRemoved);
        };
        host.observation_bookmark(self.work)
    }
}
impl Drop for NodeExecutionObservationStream {
    fn drop(&mut self) {
        self.end();
        // Observer state is final before the last delivery can mark this R.
        drop(self.observer.take());
        drop(self.intake.take());
        drop(self.delivery.take());
    }
}

#[must_use = "Only actual ordered transport acceptance acknowledges this frame"]
pub(crate) struct ObservationFrameDelivery {
    address: NodeExecutionHostAddress,
    work: ScopedWorkRef,
    selected: Option<SelectedCoveredObservation>,
    original: Arc<RequestDelivery<NodeExecutionReplyBody>>,
    outstanding: Arc<AtomicBool>,
}
impl ObservationFrameDelivery {
    pub(crate) fn selected(&self) -> &SelectedCoveredObservation {
        self.selected.as_ref().expect("original selected frame")
    }
    pub(crate) fn delivered(
        self,
    ) -> Result<CoveredObservationBookmark, (NodeExecutionObservationStreamError, Self)> {
        let result = match self.address.lock() {
            Some(mut host) => {
                host.note_observation_delivered(self.work, self.selected().delivery_id)
            }
            None => Err(NodeExecutionObservationStreamError::NodeExecutionRemoved),
        };
        match result {
            Ok(bookmark) => Ok(bookmark),
            Err(error) => Err((error, self)),
        }
    }
}
impl Drop for ObservationFrameDelivery {
    fn drop(&mut self) {
        drop(self.selected.take());
        self.outstanding.store(false, Ordering::Release);
        self.original.notify_original();
    }
}

impl NodeExecutionHostRecord {
    /// Cancel only the exact original Subscribe action which never issued a
    /// source subscription. The failed owner already preserved the original
    /// intake reply; no replacement stream, reply or external exit is minted.
    pub(crate) fn settle_failed_subscribe(
        &mut self,
        stage: &super::super::failure::ScopePublicationsDrained<'_>,
        ticket: EffectTicket<WorkerAction>,
    ) -> Result<(), (NodeExecutionRequestError, EffectTicket<WorkerAction>)> {
        if let Err(error) = stage.validate_scope(&self.control_runtime, self.actor, self.scope()) {
            return Err((NodeExecutionRequestError::ActorTurn(error), ticket));
        }
        let request = match &ticket.effect {
            WorkerAction::NodeExecution(NodeExecutionEffect::Subscribe { request, .. })
                if ticket.actor == self.actor =>
            {
                *request
            }
            _ => return Err((NodeExecutionRequestError::WrongRequest, ticket)),
        };
        let request = crate::control_runtime::request_endpoint::input_id(request);
        let Some(work) = self.request_inputs.get(&request).copied() else {
            return Err((NodeExecutionRequestError::UnknownRequest, ticket));
        };
        let original = self
            .resources
            .requests
            .get_mut(&work)
            .expect("same Subscribe R index");
        if original.request.map(|request| request.token) != Some(request)
            || !original.endpoint.reply().is_committed()
        {
            return Err((NodeExecutionRequestError::WrongRequest, ticket));
        }
        let Some(state) = original.observation.as_mut() else {
            return Err((NodeExecutionRequestError::WrongRequest, ticket));
        };
        if state.handed_off || state.subscription.is_some() || state.failure.is_some() {
            return Err((NodeExecutionRequestError::WrongPhase, ticket));
        }
        if let Err(refusal) = self.control_runtime.effect_completed(ticket) {
            return Err((
                NodeExecutionRequestError::ActorTurn(refusal.error),
                refusal.ticket,
            ));
        }
        // With no issued subscription, there is nothing to unsubscribe. The
        // real failed NodeExecution still supplies typed OwnerFailed to the reader.
        state.handed_off = true;
        original.reply_completed = true;
        original.notification.published();
        original.endpoint.external().notify();
        Ok(())
    }
    pub(in crate::control_runtime::node_execution_host) fn handoff_observation_subscribe(
        &mut self,
        ticket: EffectTicket<WorkerAction>,
    ) -> Result<(), (NodeExecutionRequestError, EffectTicket<WorkerAction>)> {
        if let Err(error) = self.control_runtime.validate_effect_ticket(&ticket) {
            return Err((NodeExecutionRequestError::ActorTurn(error), ticket));
        }
        let (request, generation, resume_revision) = match &ticket.effect {
            WorkerAction::NodeExecution(NodeExecutionEffect::Subscribe {
                request,
                generation,
                resume_revision,
            }) => (*request, *generation, *resume_revision),
            _ => return Err((NodeExecutionRequestError::WrongRequest, ticket)),
        };
        let request = crate::control_runtime::request_endpoint::input_id(request);
        let Some(work) = self.request_inputs.get(&request).copied() else {
            return Err((NodeExecutionRequestError::UnknownRequest, ticket));
        };
        let original = self
            .resources
            .requests
            .get_mut(&work)
            .expect("original request index");
        let Some(state) = original.observation.as_mut() else {
            return Err((NodeExecutionRequestError::WrongRequest, ticket));
        };
        if state.subscription.is_some() || state.failure.is_some() {
            return Err((NodeExecutionRequestError::WrongPhase, ticket));
        }
        let Some(source) = self.resources.observation.as_mut() else {
            return Err((
                NodeExecutionRequestError::Observation(
                    NodeExecutionObservationError::MissingProjection,
                ),
                ticket,
            ));
        };
        state.handed_off = true;
        let previous = source.current_owner();
        let mut displaced = None;
        match source.begin_original_request(&ticket, work, generation, resume_revision) {
            Ok(subscription) => {
                displaced = previous;
                let pending = self
                    .resources
                    .internal
                    .note_observation(ObservationEvent::Opened(generation, subscription.id, work));
                if state.unsubscribing || original.endpoint.external_ended() {
                    self.resources
                        .internal
                        .note_observation(ObservationEvent::Ended(generation, subscription.id));
                    state.unsubscribing = true;
                }
                state.initialized = !pending;
                state.subscription = Some(subscription);
                original.notification.published();
            }
            Err(error) => {
                state.failure = Some(Arc::new(error));
                original.notification.published();
            }
        }
        original.endpoint.external().notify();
        if let Some(old) = displaced.and_then(|key| self.resources.requests.get_mut(&key)) {
            old.notification.published();
            old.endpoint.external().notify();
        }
        self.notify_host_progress();
        self.control_runtime
            .effect_completed(ticket)
            .map_err(|refusal| {
                (
                    NodeExecutionRequestError::ActorTurn(refusal.error),
                    refusal.ticket,
                )
            })
    }
    pub(in crate::control_runtime::node_execution_host) fn advance_observation_request(
        &mut self,
        work: ScopedWorkRef,
        _budget: usize,
    ) -> Result<(), NodeExecutionRequestError> {
        let Some(original) = self.resources.requests.get_mut(&work) else {
            return Ok(());
        };
        let Some(state) = original.observation.as_mut() else {
            return Ok(());
        };
        if original.endpoint.external_ended() && state.handed_off {
            if let Some(subscription) = &state.subscription {
                let Some(source) = self.resources.observation.as_mut() else {
                    return Ok(());
                };
                if !state.unsubscribing {
                    self.resources
                        .internal
                        .note_observation(ObservationEvent::Ended(
                            subscription.generation,
                            subscription.id,
                        ));
                }
                source
                    .unsubscribe(subscription)
                    .map_err(NodeExecutionRequestError::Observation)?;
            }
            original.observation = None;
        }
        Ok(())
    }
    fn stream_ended(&mut self, work: ScopedWorkRef) {
        let Some(state) = self
            .resources
            .requests
            .get_mut(&work)
            .and_then(|r| r.observation.as_mut())
        else {
            return;
        };
        if !std::mem::replace(&mut state.unsubscribing, true)
            && let Some(s) = &state.subscription
        {
            self.resources
                .internal
                .note_observation(ObservationEvent::Ended(s.generation, s.id));
            self.notify_host_progress();
        }
    }
    fn select_observation(
        &mut self,
        work: ScopedWorkRef,
    ) -> Result<Option<SelectedCoveredObservation>, NodeExecutionObservationStreamError> {
        if self.resources.failure.is_some() {
            return Err(NodeExecutionObservationStreamError::OwnerFailed);
        }
        let original = self
            .resources
            .requests
            .get_mut(&work)
            .ok_or(NodeExecutionObservationStreamError::UnknownRequest)?;
        let state = original
            .observation
            .as_ref()
            .ok_or(NodeExecutionObservationStreamError::UnknownRequest)?;
        if let Some(error) = &state.failure {
            return Err(NodeExecutionObservationStreamError::Source(error.clone()));
        }
        if !state.initialized {
            return Ok(None);
        }
        let source = self
            .resources
            .observation
            .as_mut()
            .ok_or(NodeExecutionObservationStreamError::OwnerFailed)?;
        source
            .select_next(
                state.subscription.as_ref().expect("initialized source"),
                &mut original.notification,
            )
            .map_err(|error| NodeExecutionObservationStreamError::Source(Arc::new(error)))
    }
    fn note_observation_delivered(
        &mut self,
        work: ScopedWorkRef,
        delivery: u64,
    ) -> Result<CoveredObservationBookmark, NodeExecutionObservationStreamError> {
        let original = self
            .resources
            .requests
            .get_mut(&work)
            .ok_or(NodeExecutionObservationStreamError::UnknownRequest)?;
        let state = original
            .observation
            .as_ref()
            .ok_or(NodeExecutionObservationStreamError::UnknownRequest)?;
        self.resources
            .observation
            .as_mut()
            .ok_or(NodeExecutionObservationStreamError::OwnerFailed)?
            .note_delivered(
                state
                    .subscription
                    .as_ref()
                    .ok_or(NodeExecutionObservationStreamError::UnknownRequest)?,
                delivery,
                &mut original.notification,
            )
            .map_err(|error| NodeExecutionObservationStreamError::Source(Arc::new(error)))
    }
    fn observation_bookmark(
        &mut self,
        work: ScopedWorkRef,
    ) -> Result<CoveredObservationBookmark, NodeExecutionObservationStreamError> {
        let original = self
            .resources
            .requests
            .get(&work)
            .ok_or(NodeExecutionObservationStreamError::UnknownRequest)?;
        let state = original
            .observation
            .as_ref()
            .ok_or(NodeExecutionObservationStreamError::UnknownRequest)?;
        self.resources
            .observation
            .as_mut()
            .ok_or(NodeExecutionObservationStreamError::OwnerFailed)?
            .bookmark(
                state
                    .subscription
                    .as_ref()
                    .ok_or(NodeExecutionObservationStreamError::UnknownRequest)?,
            )
            .map_err(|error| NodeExecutionObservationStreamError::Source(Arc::new(error)))
    }
}

impl super::NodeExecutionRequestCustody {
    pub(in crate::control_runtime::node_execution_host) fn scope_id(
        &self,
    ) -> novarocks_control_runtime_core::identity::ScopeId {
        self.scope.id()
    }
    pub(in crate::control_runtime::node_execution_host) fn observation_bound(&mut self) {
        if let Some(subscription) = &mut self.observation {
            subscription.initialized = true;
            self.notification.published();
            self.endpoint.external().notify();
        }
    }
    pub(in crate::control_runtime::node_execution_host) fn observation_published(&mut self) {
        if self.observation.is_some() {
            self.notification.published();
            self.endpoint.external().notify();
        }
    }
}

#[must_use = "A failed subscription handoff retains its exact R or original admission partial"]
pub(crate) enum NodeExecutionSubscriptionRefusal {
    Admission(super::NodeExecutionRequestAdmissionRefusal),
    Submit {
        error: Box<super::NodeExecutionRequestSubmitRefusal>,
        work: ScopedWorkRef,
        _original_handle: NodeExecutionRequestHandle,
    },
}
impl std::fmt::Debug for NodeExecutionSubscriptionRefusal {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Admission(original) => f
                .debug_struct("SubscriptionAdmissionRefusal")
                .field("error", &format_args!("{}", original.error))
                .field("original_partial", &original.partial)
                .finish(),
            Self::Submit {
                error,
                work,
                _original_handle: _,
            } => f
                .debug_struct("SubscriptionSubmissionRefusal")
                .field("error", &format_args!("{}", error.error))
                .field("original_work", work)
                .field("neutral_command_retained", &error.command.is_some())
                .field("original_external_handle", &"retained")
                .finish_non_exhaustive(),
        }
    }
}
impl std::fmt::Display for NodeExecutionSubscriptionRefusal {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Admission(original) => write!(
                f,
                "Observation subscription admission failed: {}",
                original.error
            ),
            Self::Submit {
                error,
                work,
                _original_handle: _,
            } => write!(
                f,
                "Observation subscription original {work:?} submission failed: {}",
                error.error
            ),
        }
    }
}
impl std::error::Error for NodeExecutionSubscriptionRefusal {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Admission(original) => Some(&original.error),
            Self::Submit {
                error,
                work: _,
                _original_handle: _,
            } => Some(&error.error),
        }
    }
}
impl NodeExecutionHostRecord {
    pub(crate) fn begin_status_subscription(
        &mut self,
        ready: &crate::control_runtime::request_ready::ControlRequestReady,
        source: novarocks_control_runtime_core::identity::ActorId,
        operation: novarocks_execution_types::TaskOperationId,
        deadline: novarocks_worker_decisions::retention::MonotonicInstant,
        generation: u64,
        resume_revision: u64,
    ) -> Result<(ScopedWorkRef, NodeExecutionRequestHandle), NodeExecutionSubscriptionRefusal> {
        let (work, handle) = self
            .admit_request(
                ready,
                source,
                novarocks_control_runtime_core::mailbox::InputClass::Control,
                operation,
                deadline,
            )
            .map_err(NodeExecutionSubscriptionRefusal::Admission)?;
        let command = novarocks_worker_decisions::node_execution::NodeExecutionCommand::Subscribe {
            generation,
            resume_revision,
        };
        let submitted = self.submit_request(work, command);
        match submitted {
            Ok(()) => Ok((work, handle)),
            Err(error) => Err(NodeExecutionSubscriptionRefusal::Submit {
                error: Box::new(error),
                work,
                _original_handle: handle,
            }),
        }
    }
}
