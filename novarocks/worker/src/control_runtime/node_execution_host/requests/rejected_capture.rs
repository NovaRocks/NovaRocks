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

//! Physical destruction of a never-loaded capture in its original paid R.

//! A failed admission's rich payload stays with its one original R. Only the
//! actual lifecycle worker destroys it; no replacement Work or input is issued.

use super::*;
use crate::control_runtime::{
    node_api::WorkerIngressResponsibility,
    node_execution_ready::NodeExecutionReadyNotice,
    process_control::rejected_ingress::{PanicPayload, RejectedIngressPayload},
};
use novarocks_control_runtime::owned_return::{OwnedReturnReader, OwnedReturnSender};
use novarocks_control_runtime_core::completion::ReturnState;
use std::{mem::ManuallyDrop, sync::Mutex};

pub(crate) struct SameRRawRefusal {
    pub error: NodeExecutionRequestError,
    pub payload: RejectedIngressPayload,
    pub ingress: WorkerIngressResponsibility,
}
impl std::fmt::Debug for SameRRawRefusal {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SameRRawRefusal")
            .field("error", &self.error)
            .finish_non_exhaustive()
    }
}
#[derive(Clone, Copy, Debug)]
pub(crate) enum RejectedCaptureFailure {
    Start(ExitCustodyError),
    Exit(ExitCustodyError),
    Return(RuntimeError),
    DropPanicked,
    JobLost,
}
impl std::fmt::Display for RejectedCaptureFailure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Start(error) => write!(f, "Rejected capture could not start: {error}"),
            Self::Exit(error) => write!(f, "Rejected capture exit observation failed: {error}"),
            Self::Return(error) => write!(f, "Rejected capture original return failed: {error}"),
            Self::DropPanicked => f.write_str(
                "Rejected capture destructor panicked; original custody remains unresolved",
            ),
            Self::JobLost => {
                f.write_str("Rejected capture original job was lost; custody remains unresolved")
            }
        }
    }
}
impl std::error::Error for RejectedCaptureFailure {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Start(error) | Self::Exit(error) => Some(error),
            Self::Return(error) => Some(error),
            Self::DropPanicked | Self::JobLost => None,
        }
    }
}
struct State {
    authority: Option<ExitObligation>,
    payload: Option<ManuallyDrop<RejectedIngressPayload>>,
    sender: Option<OwnedReturnSender<()>>,
    panics: Vec<PanicPayload>,
    failure: Option<RejectedCaptureFailure>,
}
struct Custody {
    work: ScopedWorkRef,
    class: novarocks_control_runtime_core::mailbox::InputClass,
    exit_custody: ExitCustody,
    notice: NodeExecutionReadyNotice,
    state: Mutex<State>,
    // Pure original runtime admission bookkeeping. Unknown cleanup retains it;
    // successful cleanup releases it only after the last actual holder exits.
    _ingress: WorkerIngressResponsibility,
    retained: Mutex<Option<Arc<Custody>>>,
}
pub(crate) struct RejectedAdmissionPartial {
    source: Option<HandoffSource>,
    pressure: crate::control_runtime::request_ready::handoff::HandoffWait,
    owner: Arc<Custody>,
    ledger: RuntimeLedger,
    header: WorkRetirementObserver,
    returned: OwnedReturnReader<()>,
    return_taken: bool,
    sources: Option<SourceSlotIssuePartial>,
    outer: Option<ReservationObligation>,
    job: Option<RejectedCaptureJob>,
    waiting_revision: Option<u64>,
    reap_pending: bool,
}
impl RejectedAdmissionPartial {
    fn capture(
        mut partial: Box<NodeExecutionRequestPartial>,
        payload: RejectedIngressPayload,
        ingress: WorkerIngressResponsibility,
        notice: NodeExecutionReadyNotice,
    ) -> Result<Self, (Box<NodeExecutionRequestPartial>, SameRRawRefusal)> {
        let report = partial.report.take().expect("validated original R report");
        let reported = match ReportedWork::try_new(partial.work, partial.capacity, report) {
            Ok(reported) => reported,
            Err(original) => {
                partial.work = original.work;
                partial.capacity = original.capacity;
                partial.report = Some(original.report);
                return Err((
                    partial,
                    SameRRawRefusal {
                        error: NodeExecutionRequestError::Binding(original.error),
                        payload,
                        ingress,
                    },
                ));
            }
        };
        // This actual report validates Queued/unclaimed/no exit before raw is
        // attached. Capture binding itself never starts the original Work.
        let (sender, returned) = match reported.report().claim_owned_return::<()>() {
            Ok(original) => original,
            Err(error) => {
                let (work, capacity, report) = reported.into_parts();
                partial.work = work;
                partial.capacity = capacity;
                partial.report = Some(report);
                partial.unresolved = true;
                return Err((
                    partial,
                    SameRRawRefusal {
                        error: NodeExecutionRequestError::Runtime(error),
                        payload,
                        ingress,
                    },
                ));
            }
        };
        let work = reported.work().reference();
        let (exit_custody, authority) = ExitCustody::from_admitted(reported);
        let source = (payload.class() == InputClass::Ordinary).then_some(match &payload {
            RejectedIngressPayload::Create { .. } => HandoffSource::Create,
            RejectedIngressPayload::TaskDomain(_)
            | RejectedIngressPayload::NodeExecutionDomain(_) => HandoffSource::RejectedUpdate,
        });
        let owner = Arc::new(Custody {
            work,
            class: payload.class(),
            exit_custody,
            notice,
            state: Mutex::new(State {
                authority: Some(authority),
                payload: Some(ManuallyDrop::new(payload)),
                sender: Some(sender),
                panics: Vec::new(),
                failure: None,
            }),
            _ingress: ingress,
            retained: Mutex::new(None),
        });
        *owner
            .retained
            .lock()
            .expect("original rejected R retention") = Some(owner.clone());
        Ok(Self {
            source,
            pressure: Default::default(),
            ledger: partial.ledger,
            header: partial.work_retirement,
            returned,
            return_taken: false,
            sources: partial.sources,
            outer: partial.outer,
            job: Some(RejectedCaptureJob {
                owner: owner.clone(),
                active: true,
            }),
            owner,
            waiting_revision: None,
            reap_pending: false,
        })
    }
    pub(super) fn try_retire(&mut self) -> Result<bool, NodeExecutionRequestError> {
        self.reap_pending = false;
        if let Some(failure) = self
            .owner
            .state
            .lock()
            .expect("original rejected R state")
            .failure
        {
            return Err(NodeExecutionRequestError::RejectedCapture(failure));
        }
        if !self.return_taken {
            if self
                .returned
                .try_take()
                .map_err(NodeExecutionRequestError::Runtime)?
                .is_none()
            {
                return Ok(false);
            }
            self.return_taken = true;
        }
        if let Some(sources) = &mut self.sources {
            if !sources
                .try_retire(&self.ledger)
                .map_err(NodeExecutionRequestError::SourceSlots)?
            {
                self.reap_pending = true;
                return Ok(false);
            }
            self.sources = None;
        }
        if !self
            .owner
            .exit_custody
            .actual_exit_ready()
            .map_err(NodeExecutionRequestError::Exit)?
        {
            return Ok(false);
        }
        // The actual input was never published and its unused permit was
        // revoked before capture. No input pins this header. Keep the
        // original ingress until this exact retirement.
        if !self.header.is_retired()
            && !self
                .ledger
                .reap_observed_header(&self.header)
                .map_err(NodeExecutionRequestError::Runtime)?
        {
            self.reap_pending = true;
            return Ok(false);
        }
        if self.owner.exit_custody.phase() != ExitCustodyPhase::Retired
            && !self
                .owner
                .exit_custody
                .try_retire()
                .map_err(NodeExecutionRequestError::Exit)?
        {
            return Ok(false);
        }
        if let Some(outer) = &mut self.outer {
            let remaining = outer
                .resources()
                .map_err(NodeExecutionRequestError::Runtime)?;
            outer
                .release_quota(&remaining.quota)
                .and_then(|()| outer.finish())
                .map_err(NodeExecutionRequestError::Runtime)?;
            self.outer = None;
        }
        self.owner
            .retained
            .lock()
            .expect("same rejected R retention")
            .take();
        Ok(true)
    }
    fn advance(
        &mut self,
        requests: &ControlRequestReady,
        ports: &super::super::task_io::TaskIoPorts,
        registration: &novarocks_control_runtime::actor_turn::ActorRegistration,
        node_execution: novarocks_execution_types::NodeExecutionRef,
    ) -> Result<bool, NodeExecutionRequestError> {
        if self.job.is_some() {
            let capacity = ports
                .capacity
                .as_ref()
                .ok_or(NodeExecutionRequestError::MissingNotificationPort)?;
            if self.waiting_revision == Some(capacity.revision()) {
                // Another NodeExecution event can visit this same original row,
                // but only a physical capacity change retries its Full Job.
                return Ok(false);
            }
        }
        if let Some(job) = self.job.take() {
            let Some(executor) = ports.request_executor(self.owner.class) else {
                self.job = Some(job);
                return Err(NodeExecutionRequestError::MissingNotificationPort);
            };
            let Some(capacity) = &ports.capacity else {
                self.job = Some(job);
                return Err(NodeExecutionRequestError::MissingNotificationPort);
            };
            let before = capacity.revision();
            match executor.try_submit_for_group(
                super::super::task_io::TaskIoHostJob::DisposeRejectedPartial(job),
                crate::control_runtime::preparation::HostFairnessGroup::NodeExecution(
                    node_execution,
                ),
            ) {
                Ok(()) => {
                    self.pressure.clear();
                    self.waiting_revision = None;
                }
                Err((error, original)) => {
                    let super::super::task_io::TaskIoHostJob::DisposeRejectedPartial(job) =
                        original
                    else {
                        unreachable!("same original rejected R Job");
                    };
                    self.job = Some(job);
                    self.pressure.observe(requests, self.source, error);
                    if !crate::control_runtime::request_endpoint::notification_submit_busy(&error) {
                        return Err(NodeExecutionRequestError::NotificationSubmit(error));
                    }
                    self.waiting_revision = Some(before);
                    capacity
                        .register_waiter(registration, before)
                        .map_err(|_| NodeExecutionRequestError::MissingNotificationPort)?;
                    // Store -> arm -> probe: a tail between the actual Full
                    // result and waiter insertion cannot lose this retry.
                    if capacity.revision() != before {
                        self.owner.notice.notify();
                    }
                    return Ok(false);
                }
            }
        }
        self.try_retire()
    }
}

#[must_use = "Run this original R's rich capture on its actual lifecycle host"]
pub(crate) struct RejectedCaptureJob {
    owner: Arc<Custody>,
    active: bool,
}
impl RejectedCaptureJob {
    pub(crate) fn queue_key(
        &self,
    ) -> (
        novarocks_control_runtime_core::identity::ScopeId,
        novarocks_control_runtime_core::identity::WorkId,
    ) {
        (self.owner.work.scope, self.owner.work.work)
    }
    pub(crate) fn run(mut self) {
        let (mut authority, payload, sender) = {
            let mut state = self
                .owner
                .state
                .lock()
                .expect("original rejected R capture");
            (
                state.authority.take().expect("original R authority"),
                state.payload.take().expect("original rejected R payload"),
                state.sender.take().expect("original R return"),
            )
        };
        let failure = match authority.start() {
            Err(error) => {
                self.owner
                    .state
                    .lock()
                    .expect("original rejected R start")
                    .payload = Some(payload);
                drop(authority);
                drop(sender);
                Some(RejectedCaptureFailure::Start(error))
            }
            Ok(()) => {
                let panics = ManuallyDrop::into_inner(payload).dispose();
                if !panics.is_empty() {
                    self.owner
                        .state
                        .lock()
                        .expect("original rejected R panics")
                        .panics = panics;
                    drop(authority);
                    drop(sender);
                    Some(RejectedCaptureFailure::DropPanicked)
                } else if let Err(error) = authority.withdraw_unpublished_and_exit() {
                    drop(sender);
                    Some(RejectedCaptureFailure::Exit(error))
                } else if let Err(original) = sender.publish(()) {
                    let error = original.error;
                    // Preserve the actual refused sender/value; never replace
                    // it with a fabricated return or a second report fill.
                    std::mem::forget(original);
                    Some(RejectedCaptureFailure::Return(error))
                } else {
                    None
                }
            }
        };
        self.owner
            .state
            .lock()
            .expect("original rejected R outcome")
            .failure = failure;
        self.active = false;
        self.owner.notice.notify();
    }
}
impl Drop for RejectedCaptureJob {
    fn drop(&mut self) {
        if self.active {
            let (authority, sender) = {
                let mut state = self
                    .owner
                    .state
                    .lock()
                    .expect("original rejected R lost Job");
                state.failure = Some(RejectedCaptureFailure::JobLost);
                (state.authority.take(), state.sender.take())
            };
            // Stable raw and pure runtime backing remain in the original
            // retained custody. Missing Job is Unknown, never unused exit.
            drop(authority);
            drop(sender);
            self.owner.notice.notify();
        }
    }
}

/// Cursor metadata only; the original partial map remains the sole owner.
#[derive(Default)]
pub(in crate::control_runtime::node_execution_host) struct AdmissionPartialSweep {
    version: Option<(u64, Option<u64>)>,
    after: Option<ScopedWorkRef>,
    until: Option<ScopedWorkRef>,
    complete: bool,
}
impl NodeExecutionHostRecord {
    pub(crate) fn capture_failed_admission_partial(
        &mut self,
        work: ScopedWorkRef,
        payload: RejectedIngressPayload,
        ingress: WorkerIngressResponsibility,
    ) -> Result<(), SameRRawRefusal> {
        let refusal = |error, payload, ingress| SameRRawRefusal {
            error,
            payload,
            ingress,
        };
        match self.control_runtime.snapshot(self.actor) {
            Err(error) => {
                return Err(refusal(
                    NodeExecutionRequestError::ActorTurn(error),
                    payload,
                    ingress,
                ));
            }
            Ok(actual) if !actual.failed => {
                return Err(refusal(
                    NodeExecutionRequestError::WrongPhase,
                    payload,
                    ingress,
                ));
            }
            Ok(_) => {}
        }
        let same_node_execution = match &payload {
            RejectedIngressPayload::Create { payload, binding } => {
                payload.request.node_execution() == self.identity
                    && binding.as_ref().is_none_or(|binding| {
                        binding.node_execution == self.identity
                            && binding.registration.same_registration(self.registration())
                    })
            }
            RejectedIngressPayload::TaskDomain(request) => request
                .identity()
                .verify_node_execution(self.identity)
                .is_ok(),
            RejectedIngressPayload::NodeExecutionDomain(request) => {
                request.node_execution() == self.identity
            }
        };
        if !same_node_execution {
            return Err(refusal(
                NodeExecutionRequestError::WrongRequest,
                payload,
                ingress,
            ));
        }
        let Some(NodeExecutionRequestAdmissionPartial::Unused(partial)) =
            self.resources.request_partials.get_mut(&work)
        else {
            return Err(refusal(
                NodeExecutionRequestError::WrongPhase,
                payload,
                ingress,
            ));
        };
        if partial.work.reference() != work
            || !partial.work.scope().same_scope(&self.request_scope)
            || partial.unresolved
            || partial.exited
            || partial.report_revoked
            || partial.report.is_none()
        {
            return Err(refusal(
                NodeExecutionRequestError::WrongPhase,
                payload,
                ingress,
            ));
        }
        match partial
            .report
            .as_ref()
            .expect("validated report")
            .owned_return_state()
        {
            Ok(ReturnState::Unclaimed) => {}
            Ok(_) => {
                return Err(refusal(
                    NodeExecutionRequestError::WrongPhase,
                    payload,
                    ingress,
                ));
            }
            Err(error) => {
                return Err(refusal(
                    NodeExecutionRequestError::Runtime(error),
                    payload,
                    ingress,
                ));
            }
        }
        if let Some(permit) = partial.permit.take()
            && let Err(error) = permit.revoke_unused()
        {
            partial.unresolved = true;
            return Err(refusal(
                NodeExecutionRequestError::ActorTurn(error),
                payload,
                ingress,
            ));
        }
        let notice = self.ready_notice().clone();
        let Some(NodeExecutionRequestAdmissionPartial::Unused(partial)) =
            self.resources.request_partials.remove(&work)
        else {
            unreachable!("same serial NodeExecution owns its unused R partial");
        };
        match RejectedAdmissionPartial::capture(partial, payload, ingress, notice.clone()) {
            Ok(original) => {
                self.resources.request_partials.insert(
                    work,
                    NodeExecutionRequestAdmissionPartial::RejectedCapture(Box::new(original)),
                );
                notice.notify();
                Ok(())
            }
            Err((partial, original)) => {
                self.resources
                    .request_partials
                    .insert(work, NodeExecutionRequestAdmissionPartial::Unused(partial));
                Err(original)
            }
        }
    }

    pub(in crate::control_runtime::node_execution_host) fn advance_admission_partials(
        &mut self,
        requests: &ControlRequestReady,
        ports: &super::super::task_io::TaskIoPorts,
        budget: usize,
    ) -> Result<(), NodeExecutionRequestError> {
        use std::ops::Bound::{Excluded, Included, Unbounded};
        if budget == 0 || self.resources.request_partials.is_empty() {
            return Ok(());
        }
        let version = (
            self.ready_notice().version(),
            ports.capacity.as_ref().map(|signal| signal.revision()),
        );
        let sweep = &mut self.task_io.admission_partial_sweep;
        if sweep.version.is_none() || (sweep.complete && sweep.version != Some(version)) {
            sweep.version = Some(version);
            sweep.after = None;
            sweep.until = self
                .resources
                .request_partials
                .last_key_value()
                .map(|(&key, _)| key);
            sweep.complete = sweep.until.is_none();
        }
        if sweep.complete {
            return Ok(());
        }
        let registration = self.registration().clone();
        let node_execution = self.identity;
        for _ in 0..budget {
            let sweep = &self.task_io.admission_partial_sweep;
            let Some(until) = sweep.until else {
                break;
            };
            let Some((&work, _)) = self
                .resources
                .request_partials
                .range((sweep.after.map_or(Unbounded, Excluded), Included(until)))
                .next()
            else {
                break;
            };
            self.task_io.admission_partial_sweep.after = Some(work);
            let (retired, unused, progressed) = match self.resources.request_partials.get_mut(&work)
            {
                Some(NodeExecutionRequestAdmissionPartial::Unused(original)) => {
                    let progress = original.try_retire_progress()?;
                    (progress.retired, true, progress.progressed)
                }
                Some(NodeExecutionRequestAdmissionPartial::RejectedCapture(original)) => {
                    let retired =
                        original.advance(requests, ports, &registration, node_execution)?;
                    if original.reap_pending {
                        self.ready_notice().notify();
                    }
                    (retired, false, false)
                }
                // A bound cut is Unknown custody, never an unused admission.
                Some(NodeExecutionRequestAdmissionPartial::BoundTask(_)) | None => continue,
            };
            if retired {
                self.resources.request_partials.remove(&work);
                if unused {
                    self.notify_host_progress();
                }
            } else if unused && progressed {
                // Only actual work in this bounded attempt justifies another
                // sweep. A blocked header/report waits for its real source.
                self.ready_notice().notify();
            }
        }
        let sweep = &mut self.task_io.admission_partial_sweep;
        sweep.complete = self
            .resources
            .request_partials
            .range((
                sweep.after.map_or(Unbounded, Excluded),
                Included(sweep.until.expect("original sweep upper key")),
            ))
            .next()
            .is_none();
        if !sweep.complete {
            // Continue only this finite metadata sweep, without incrementing
            // the external notice revision and scheduling another live-I/O sweep.
            self.control_runtime
                .notify_host_actor(&registration)
                .map_err(NodeExecutionRequestError::ActorTurn)?;
        }
        Ok(())
    }
}
