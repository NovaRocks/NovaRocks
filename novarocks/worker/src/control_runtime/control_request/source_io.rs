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

//! A bounded turn over one original R's source jobs and observed return.
//! The slots own the admitted J itself, including its authority and captures.
//! Protocol decisions remain inputs to the same Root actor.

use super::*;
use crate::control_runtime::establish_executors::{EstablishExecutorHandles, EstablishSubmitError};
use crate::control_runtime::request_ready::{PendingJob, handoff::Source};
use novarocks_control_runtime_core::identity::Generation;

#[derive(Debug)]
pub(crate) enum RequestIoError {
    Control(ControlRequestError),
    Submit(EstablishSubmitError),
    Observed(EstablishIngressOutcome),
}
impl std::fmt::Display for RequestIoError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Control(error) => write!(f, "Root request IO failed: {error}"),
            Self::Submit(error) => write!(f, "Root request host submission failed: {error:?}"),
            Self::Observed(outcome) => write!(f, "Root request host returned {outcome:?}"),
        }
    }
}
impl std::error::Error for RequestIoError {}
impl From<ControlRequestError> for RequestIoError {
    fn from(error: ControlRequestError) -> Self {
        Self::Control(error)
    }
}
/// These counts describe real handoffs, not admission, reply publication or
/// whole Source exit. A retired R still requires its original retirement gate.
#[derive(Debug, Default)]
pub(crate) struct RequestIoProgress {
    pub visited: usize,
    pub dispatched: usize,
    pub submitted: usize,
    pub retired: usize,
}

/// Only the physical executor can accept the job. On saturation it returns
/// that same capture to the request, including its original exit obligation.
fn submit_pending<J>(
    endpoint: &Endpoint,
    kind: PendingJob,
    source: Option<Source>,
    slot: &mut Option<J>,
    submit: impl FnOnce(J) -> Result<(), (EstablishSubmitError, J)>,
) -> Result<usize, RequestIoError> {
    let Some(job) = slot.take() else { return Ok(0) };
    let before = endpoint.ready.source_capacity_revision();
    match submit(job) {
        Ok(()) => {
            endpoint
                .ready
                .clear_capacity_wait(endpoint.external.slot(), kind)?;
            Ok(1)
        }
        Err((error, original)) => {
            *slot = Some(original);
            match error {
                EstablishSubmitError::Host(ref cause)
                    if super::super::request_endpoint::notification_submit_busy(cause) =>
                {
                    endpoint.ready.park_capacity(
                        endpoint.external.slot(),
                        before,
                        kind,
                        source,
                        *cause,
                    )?;
                    Ok(0)
                }
                other => Err(RequestIoError::Submit(other)),
            }
        }
    }
}

impl ControlRequestCustody {
    pub(in crate::control_runtime) fn stage_reply_disposal(
        &mut self,
        ticket: &EffectTicket<WorkerAction>,
    ) -> Result<(), ControlRequestError> {
        // Forwarding a hosted Abort has no creation payload to dispose.
        // The original request binding is checked by publish_with_receipt.
        if matches!(&ticket.effect, WorkerAction::ForwardClose(_)) && !self.ingress_issued {
            return Ok(());
        }
        let WorkerAction::ControlReply(reply) = &ticket.effect else {
            return Err(ControlRequestError::WrongEffect);
        };
        if !self.ingress_issued
            || self.pending_disposal.is_some()
            || matches!(
                reply.result,
                RequestResult::TimeoutWhileAccepted
                    | RequestResult::Outcome(
                        OperationOutcome::Accepted | OperationOutcome::Idempotent
                    )
            )
        {
            return Ok(());
        }
        self.pending_disposal = self.begin_rejected_ingress_disposal(ticket)?;
        if self.pending_disposal.is_some() {
            self.note_progress();
        }
        Ok(())
    }
    pub(in crate::control_runtime) fn stage_getter(
        &mut self,
        original: EstablishIngressJob,
    ) -> Result<(), (ControlRequestError, EstablishIngressJob)> {
        if self
            .ingress_owner
            .as_ref()
            .is_none_or(|owner| !original.belongs_to_owner(owner))
        {
            return Err((ControlRequestError::WrongRequest, original));
        }
        if self.pending_getter.is_some()
            || self.ingress_outcome.is_some()
            || self.submitted
            || self.withdrawal
        {
            return Err((ControlRequestError::WrongPhase, original));
        }
        self.pending_getter = Some(original);
        self.note_progress();
        Ok(())
    }
    #[cfg(test)]
    pub(in crate::control_runtime) fn stage_disposal(
        &mut self,
        original: EstablishDisposalJob,
    ) -> Result<(), (ControlRequestError, EstablishDisposalJob)> {
        if self
            .ingress_owner
            .as_ref()
            .is_none_or(|owner| !original.belongs_to_owner(owner))
        {
            return Err((ControlRequestError::WrongRequest, original));
        }
        if self.pending_disposal.is_some() {
            return Err((ControlRequestError::WrongPhase, original));
        }
        self.pending_disposal = Some(original);
        self.note_progress();
        Ok(())
    }
    fn dispatch_notification(
        &mut self,
        handles: &EstablishExecutorHandles,
    ) -> Result<usize, RequestIoError> {
        if self.pending_notification.is_none() {
            self.pending_notification = self.notification.take_job().map(|job| {
                super::super::request_endpoint::RequestNotificationJob {
                    original: job,
                    notice: super::super::request_endpoint::RequestNotice(
                        self.endpoint.external.slot().clone(),
                    ),
                }
            });
        }
        submit_pending(
            &self.endpoint,
            PendingJob::Notification,
            self.ingress_enabled.then_some(Source::HeaderCleanup),
            &mut self.pending_notification,
            |job| {
                handles.try_submit_notification(matches!(self.kind, Some(RequestKind::Close)), job)
            },
        )
    }
    fn advance_protocol_observation(
        &mut self,
        handles: &EstablishExecutorHandles,
        ports: Option<&crate::TaskExecutionPorts>,
    ) -> Result<usize, RequestIoError> {
        if self.protocol_observation.failed() {
            return Err(ControlRequestError::SubmissionUnresolved.into());
        }
        if self.pending_protocol_observation.is_none() && self.protocol_observation.has_pending() {
            let ports = ports.ok_or(ControlRequestError::MissingObservationPort)?;
            self.pending_protocol_observation = self.protocol_observation.take_job(
                ports,
                self.scope.id(),
                self.work,
                super::super::request_endpoint::RequestNotice(
                    self.endpoint.external.slot().clone(),
                ),
            );
        }
        submit_pending(
            &self.endpoint,
            PendingJob::Observation,
            self.ingress_enabled.then_some(Source::HeaderCleanup),
            &mut self.pending_protocol_observation,
            |job| {
                handles.try_submit_observation(matches!(self.kind, Some(RequestKind::Close)), job)
            },
        )
    }

    pub(in crate::control_runtime) fn advance_source_io(
        &mut self,
        handles: &EstablishExecutorHandles,
        generation: Generation,
        ports: Option<&crate::TaskExecutionPorts>,
    ) -> Result<RequestIoProgress, RequestIoError> {
        // Each sibling keeps its own refusal on the shared ready address.
        let observed = self.advance_protocol_observation(handles, ports)?;
        let mut progress = self.advance_sources(handles, generation)?;
        progress.dispatched += observed;
        Ok(progress)
    }
    fn advance_sources(
        &mut self,
        handles: &EstablishExecutorHandles,
        generation: Generation,
    ) -> Result<RequestIoProgress, RequestIoError> {
        if self.failed_submission.is_some() {
            return Err(ControlRequestError::SubmissionUnresolved.into());
        }
        let mut progress = RequestIoProgress {
            visited: 1,
            dispatched: submit_pending(
                &self.endpoint,
                PendingJob::Getter,
                self.ingress_enabled.then_some(Source::HeaderRead),
                &mut self.pending_getter,
                |job| handles.try_submit_getter(job),
            )? + self.dispatch_notification(handles)?,

            ..Default::default()
        };
        if self.ingress_issued && !self.submitted && !self.withdrawal {
            // take_establish_ingress restores the original child authority and caches
            // the complete neutral outcome before any branch can return.
            if self.ingress_outcome.is_none()
                && let Err(error) = self.take_establish_ingress()
            {
                if self.ingress_source_phase() == Some(ExitCustodyPhase::Unresolved) {
                    // This existing gate verifies Taken/Unknown and the actual
                    // lost original, without inventing an observed call result.
                    self.submit_ingress_owner_failure()
                        .map_err(|refusal| RequestIoError::Control(refusal.error))?;
                    progress.submitted += 1;
                } else {
                    return Err(error.into());
                }
            }
            if !self.submitted {
                match self.ingress_outcome {
                    Some(EstablishIngressOutcome::Projected(projection)) => {
                        self.submit(ControlInput::CreationHeader {
                            request: projection.operation,
                            node_execution: projection.node_execution,

                            payload: projection.payload,
                            semantics: projection.semantics,
                            generation: local_key(generation.get()),
                        })
                        .map_err(|refusal| RequestIoError::Control(refusal.error))?;
                        progress.submitted += 1;
                    }
                    Some(EstablishIngressOutcome::GetterPanicked) => {
                        self.submit_ingress_owner_failure()
                            .map_err(|refusal| RequestIoError::Control(refusal.error))?;
                        progress.submitted += 1;
                    }
                    Some(observed) => return Err(RequestIoError::Observed(observed)),
                    None => {}
                }
            }
        }
        if self.ingress_source_phase() == Some(ExitCustodyPhase::Unresolved) {
            // The healthy supervisor's reply can drain independently. This
            // original lost child and its raw captures remain Unknown; no
            // getter retry or guessed disposal can release their responsibility.
            progress.dispatched += submit_pending(
                &self.endpoint,
                PendingJob::Disposal,
                self.ingress_enabled.then_some(Source::HeaderCleanup),
                &mut self.pending_disposal,
                |job| handles.try_submit_disposal(job),
            )?;
            return Ok(progress);
        }
        if let Some(route) = &self.route {
            route
                .return_comparison_failure()
                .map_err(ControlRequestError::Route)?;
            if self.pending_comparison.is_none() {
                self.pending_comparison = route
                    .take_comparison_job()
                    .map_err(ControlRequestError::Route)?;
            }
        }
        progress.dispatched += submit_pending(
            &self.endpoint,
            PendingJob::Comparison,
            self.ingress_enabled.then_some(Source::HeaderRead),
            &mut self.pending_comparison,
            |job| handles.try_submit_comparison(job),
        )?;
        if self.pending_disposal.is_none() {
            // These original gates require M's actual loan/call retirement or
            // a cancelled replay's real NodeExecution leg. A reply alone is no proof.
            self.pending_disposal = self
                .take_consumed_creator_disposal()?
                .or_else(|| self.take_retired_route_disposal());
        }
        progress.dispatched += submit_pending(
            &self.endpoint,
            PendingJob::Disposal,
            self.ingress_enabled.then_some(Source::HeaderCleanup),
            &mut self.pending_disposal,
            |job| handles.try_submit_disposal(job),
        )?;
        Ok(progress)
    }
}

use crate::control_runtime::request_endpoint::local_key;
