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

//! Composition of the original admission and SendBatch Sources.

use super::{
    ActorSendReports, ActorTransportExecutor, AdmissionSource, AttemptCallSource,
    AttemptSubscriptions, BackendProgressInput, BackendReceiptInput, BodyOutcome,
    FrozenSendRequests, PreparedActorSend, SendContext, SendKey, SendMemberReport, SendReportRows,
    call_source::TransportRelease,
    port_jobs::{OriginalPortJobs, PortFactLoanObligation},
    releases::{ReleaseCapture, TransportReleases},
    send_binding::BackendSplitPayloadStore,
    send_reports::close_unlaunched,
};
use crate::{
    control_runtime::{
        actor::{CoordinatorActor, CoordinatorEffect},
        host::{
            EffectBindRefusal, EffectExecutor, EffectSource, PendingHandoff, PreparedEffectJob,
            SourceProgress,
        },
        transport_withdrawal::AttemptEffectEnvelope,
    },
    task_execution::host::RetirementScan,
    task_execution::host::custody::{ReturnedActorTransportResult, TransportSourceEvent},
    task_execution::host::failure_publication::FailureContext,
    task_execution::host::failure_residual::FailureResidualReceiveObligation,
    task_execution::host::failure_supervisor::{
        FailureCleanupPort, FailureSupervisor, RunningFailureSupervisor,
    },
    task_execution::host::observations::host_turn::OrderedObservationHost,
    task_execution::host::port::abort::AbortReceiptSlot,
    task_execution::host::publication::AttemptDiagnosticSources,
    task_execution::host::pumps::AttemptPumpSource,
};
use novarocks_attempt::{
    effect::{EffectBody, OperationIntent},
    input::SendGeneration,
    start::PayloadRef,
};
use novarocks_cluster_types::WorkerProcessId;
use novarocks_control_runtime::{
    actor_turn::{ActorHostTurn, ActorRegistration, ActorRuntime, ActorTurnError, EffectTicket},
    causal_input::CausalInputObligation,
    exit_custody::ExitCustody,
    obligation::WorkRetirementObserver,
    reported_work::ReportedWork,
    transaction::ScopeHandle,
};
use novarocks_control_runtime_core::{
    identity::{ActorId, InputId, Tick},
    mailbox::InputClass,
    scheduler::SchedulerError,
};
use novarocks_coordination_types::AttemptActionId;
use novarocks_execution_types::TaskOperationId;
use std::{
    collections::{BTreeMap, BTreeSet, VecDeque},
    mem::ManuallyDrop,
    num::NonZeroU64,
    sync::{Arc, Weak},
    task::{Poll, Waker},
};

const PORT_CALLS: usize = super::super::port::facts::FactRole::ALL.len();
const CALL_SOURCES: usize = PORT_CALLS + 5;
const PUBLICATION_CALL: usize = PORT_CALLS + 1;
const RELEASE_CALL: usize = PORT_CALLS + 2;

type Position = CausalInputObligation<CoordinatorActor>;

pub(crate) struct AttemptSendSource {
    pub(crate) requests: FrozenSendRequests,
    pub(crate) contexts: Arc<BTreeMap<WorkerProcessId, SendContext>>,
    pub(crate) report_author: ReportedWork,
    pub(crate) idle: [VecDeque<Position>; 2],
    pub(crate) closed: super::super::port::abort::ClosedParticipations,
}

#[expect(
    clippy::large_enum_variant,
    reason = "the original prepaid fact loan stays inline and keeps its exact return obligation without another allocation"
)]
enum Prepaid {
    Admission,
    Call(usize),
    Port(usize, PortFactLoanObligation),
    OpenSubscription,
    Send(usize, Box<PreparedActorSend>),
    Pump,
    Other,
}

struct SendInFlight {
    lane: usize,
    header: WorkRetirementObserver,
    result: Option<ReturnedActorTransportResult>,
    retired: bool,
    abort_keys: Vec<(TaskOperationId, SendGeneration)>,
}

pub(crate) struct AttemptFailureBinding {
    pub(crate) supervisor: FailureSupervisor,
    pub(crate) port: Box<dyn FailureCleanupPort>,
}

enum Supervisor {
    Armed(AttemptFailureBinding),
    Running(RunningFailureSupervisor),
}

#[must_use = "the failure custodian owns the original send result and header"]
#[expect(
    dead_code,
    reason = "An unresolved result and its actual header stay in original failure custody."
)]
pub(crate) struct FailedSendResult {
    pub(crate) original: ReturnedActorTransportResult,
    pub(crate) header: WorkRetirementObserver,
}

pub(crate) struct AttemptTransportSource {
    runtime: ActorRuntime<CoordinatorActor>,
    registration: ActorRegistration,
    backend_source: ActorId,
    scope: ScopeHandle,
    admission: AdmissionSource,
    calls: [Option<AttemptCallSource>; CALL_SOURCES],
    subscriptions: Option<AttemptSubscriptions>,
    pumps: Option<AttemptPumpSource>,
    diagnostics: Option<Arc<AttemptDiagnosticSources>>,
    next_payload: Option<NonZeroU64>,
    split_next: bool,
    local_pumps_closing: bool,
    requests: FrozenSendRequests,
    contexts: Arc<BTreeMap<WorkerProcessId, SendContext>>,
    closed: super::super::port::abort::ClosedParticipations,
    report_author: Option<ReportedWork>,
    send_idle: [VecDeque<Position>; 2],
    send_live: BTreeMap<AttemptActionId, SendInFlight>,
    abort_receipts: BTreeMap<(TaskOperationId, SendGeneration), Weak<AbortReceiptSlot>>,
    abort_receipt_scan: RetirementScan,
    abort_receipt_after: Option<(TaskOperationId, SendGeneration)>,
    failed_sends: BTreeMap<AttemptActionId, Vec<(TaskOperationId, SendGeneration)>>,
    send_ready: VecDeque<AttemptActionId>,
    send_scan: RetirementScan,
    admission_scan: RetirementScan,
    call_scan: usize,
    pending: Option<Prepaid>,
    ports: Option<OriginalPortJobs>,
    ordered_original_transferred: bool,
    failure: Option<FailureContext>,
    supervisor: Option<Supervisor>,
    supervisor_completed: Option<bool>,
    residual: Option<FailureResidualReceiveObligation>,
    residual_refusal_reported: bool,
    backend_originals: Option<
        ManuallyDrop<
            Box<
                crate::query_execution::backend_execution_adapter::AttemptSourceOriginalsObligation,
            >,
        >,
    >,
    execution_observation:
        Option<Arc<crate::query_execution::logical_binding::OriginalAttemptObservation>>,
    lifecycle_detached: bool,
    in_flight: BTreeSet<AttemptActionId>,
    external_closed: bool,
    releases: Option<TransportReleases>,
    other: Box<dyn EffectSource>,
}

impl AttemptTransportSource {
    pub(crate) fn new(
        runtime: ActorRuntime<CoordinatorActor>,
        registration: ActorRegistration,
        backend_source: ActorId,
        scope: ScopeHandle,
        admission: AdmissionSource,
        calls: [Option<AttemptCallSource>; CALL_SOURCES],
        subscriptions: Option<AttemptSubscriptions>,
        send: AttemptSendSource,
        failure: (FailureContext, AttemptFailureBinding),
        other: Box<dyn EffectSource>,
    ) -> Self {
        assert!(registration.matches_scope(&scope) && admission.matches_scope(&scope));
        assert!(
            calls
                .iter()
                .flatten()
                .all(|source| source.matches_scope(&scope))
        );
        assert!(scope.same_scope(send.report_author.work().scope()));
        let capacity = send.idle.iter().map(VecDeque::len).sum();
        Self {
            runtime,
            registration,
            backend_source,
            scope,
            admission,
            calls,
            subscriptions,
            pumps: None,
            diagnostics: None,
            next_payload: None,
            split_next: false,
            local_pumps_closing: false,
            requests: send.requests,
            contexts: send.contexts,
            closed: send.closed,
            report_author: Some(send.report_author),
            send_idle: send.idle,
            send_live: BTreeMap::new(),
            abort_receipts: BTreeMap::new(),
            abort_receipt_scan: RetirementScan::default(),
            abort_receipt_after: None,
            failed_sends: BTreeMap::new(),
            send_ready: VecDeque::with_capacity(capacity),
            send_scan: RetirementScan::default(),
            admission_scan: RetirementScan::default(),
            call_scan: 0,
            pending: None,
            ports: None,
            ordered_original_transferred: false,
            failure: Some(failure.0),
            supervisor: Some(Supervisor::Armed(failure.1)),
            supervisor_completed: None,
            residual: None,
            residual_refusal_reported: false,
            backend_originals: None,
            execution_observation: None,
            lifecycle_detached: true,
            in_flight: BTreeSet::new(),
            external_closed: false,
            releases: None,
            other,
        }
    }

    pub(crate) fn with_failure_residual(
        mut self,
        original: FailureResidualReceiveObligation,
        activation: novarocks_coordination_types::AttemptActivationIdentity,
    ) -> Self {
        assert!(original.matches(&self.registration, activation));
        assert!(self.supervisor.is_some() && self.supervisor_completed.is_none());
        assert!(self.residual.replace(original).is_none());
        self
    }

    fn residual_retired(&self) -> bool {
        self.residual
            .as_ref()
            .is_none_or(|original| self.supervisor_completed.is_some() && original.is_retired())
    }

    pub(crate) fn with_original_observation(
        mut self,
        observation: Arc<crate::query_execution::logical_binding::OriginalAttemptObservation>,
    ) -> Self {
        assert!(self.execution_observation.is_none());
        assert!(
            self.ports
                .as_ref()
                .is_some_and(|ports| ports.endpoints.activation() == observation.activation())
        );
        self.lifecycle_detached = !observation.observes_lifecycle();
        self.execution_observation = Some(observation);
        self
    }

    pub(crate) fn with_backend_originals(
        mut self,
        original: crate::query_execution::backend_execution_adapter::AttemptSourceOriginalsObligation,
    ) -> Self {
        assert!(self.releases.is_some());
        assert!(
            self.execution_observation
                .as_ref()
                .is_some_and(|observation| observation.activation() == original.activation())
        );
        assert!(
            self.backend_originals
                .replace(ManuallyDrop::new(Box::new(original)))
                .is_none()
        );
        self
    }

    pub(crate) fn with_ports(
        mut self,
        endpoints: Arc<super::super::port::AttemptPortEndpoints>,
        establish: Arc<super::AttemptEstablishMaterial>,
        receipts: Arc<super::super::port::abort::AbortReceiptTable>,
        reader: super::super::port::control::ControlReaderObligation,
        logical: &crate::query_execution::logical_binding::BoundLogicalPorts,
        link: &crate::control_runtime::logical::links::AttemptActivationLinkLoan,
    ) -> Self {
        assert!(endpoints.attempt().same_registration(&self.registration));
        assert!(logical.runtime.same_runtime(&self.runtime));
        assert!(self.closed.same_original(&logical.closed));
        assert!(self.ports.is_none());
        assert!(
            self.residual.as_ref().is_some_and(
                |original| original.matches(&self.registration, endpoints.activation())
            )
        );
        assert!(self.calls[..PORT_CALLS].iter().all(Option::is_some));
        self.failure
            .as_ref()
            .expect("same original failure context")
            .publications
            .bind_ports(endpoints.clone());
        self.ports = Some(OriginalPortJobs::new(
            endpoints, establish, receipts, reader, logical, link,
        ));
        self
    }

    pub(crate) fn with_releases(mut self, executor: tokio::runtime::Handle, wake: Waker) -> Self {
        assert!(self.calls[RELEASE_CALL].is_some());
        self.releases = Some(TransportReleases::new(executor, wake));
        self
    }

    pub(crate) fn with_pumps(
        mut self,
        pumps: AttemptPumpSource,
        diagnostics: Arc<AttemptDiagnosticSources>,
        next_payload: NonZeroU64,
    ) -> Self {
        assert!(self.releases.is_some());
        assert!(pumps.matches(&self.registration));
        assert!(self.pumps.replace(pumps).is_none());
        self.diagnostics = Some(diagnostics);
        self.next_payload = Some(next_payload);
        self
    }

    fn take_unclaimed_release(&mut self) -> Option<TransportRelease> {
        if !self.send_live.is_empty()
            || !self.failed_sends.is_empty()
            || !self.calls[RELEASE_CALL]
                .as_ref()
                .is_none_or(AttemptCallSource::is_quiescent)
        {
            return None;
        }
        if let Some(original) = self.admission.take_unclaimed_grant() {
            return Some(TransportRelease::QueuedInput(original));
        }
        if self
            .pumps
            .as_ref()
            .is_some_and(AttemptPumpSource::has_split_work)
        {
            return None;
        }
        let (task, payload, seed) = self.admission.take_unclaimed_creation()?;
        Some(TransportRelease::Creation {
            request: self.requests.retire_creation(task, payload),
            seed,
        })
    }

    fn backend_jobs_quiescent(&self) -> bool {
        self.in_flight.is_empty()
            && self.send_live.is_empty()
            && self.failed_sends.is_empty()
            && self.admission.awaiting_result_retirement() == 0
            && self
                .calls
                .iter()
                .flatten()
                .all(AttemptCallSource::is_quiescent)
            && self
                .subscriptions
                .as_ref()
                .is_none_or(AttemptSubscriptions::local_exited)
            && self
                .pumps
                .as_ref()
                .is_none_or(AttemptPumpSource::local_exited)
    }

    fn backend_admissions_quiescent(&self) -> bool {
        // A retired admission result can leave its original queued input here
        // until the Core dispatches it or asks this Source to release it.
        self.admission.is_quiescent() && self.admission.grants().is_empty()
    }

    fn transport_drained(&self) -> bool {
        self.backend_originals.is_none()
            && self.ports.as_ref().is_none_or(OriginalPortJobs::is_empty)
            && self
                .subscriptions
                .as_ref()
                .is_none_or(AttemptSubscriptions::is_drained)
            && self
                .pumps
                .as_ref()
                .is_none_or(AttemptPumpSource::is_drained)
            && self
                .calls
                .iter()
                .flatten()
                .all(AttemptCallSource::is_drained)
            && self.abort_receipts.is_empty()
            && self.report_author.is_none()
            && self.send_live.is_empty()
            && self.failed_sends.is_empty()
            && self.requests.is_empty()
            && self.admission.is_drained()
            && self
                .releases
                .as_ref()
                .is_none_or(TransportReleases::is_empty)
    }

    fn advance_supervisor(&mut self, turn: &ActorHostTurn<CoordinatorActor>) -> bool {
        let closing = self.result_admission_closed()
            && self
                .calls
                .iter()
                .flatten()
                .all(AttemptCallSource::is_drained);
        match self.supervisor.as_mut() {
            Some(Supervisor::Armed(_)) if closing => {
                let actor = self.registration.actor();
                if self
                    .runtime
                    .snapshot(actor)
                    .expect("original attempt")
                    .failed
                {
                    return false;
                }
                // The last convergence report can race replies from already
                // issued Backend work. Keep the original Timer available to
                // drain those inputs before sealing both under one gate.
                match turn.seal_drained() {
                    Ok(()) => {}
                    Err(
                        ActorTurnError::ActorNotRetired
                        | ActorTurnError::Scheduler(SchedulerError::Busy),
                    ) => return false,
                    Err(error) => std::panic::resume_unwind(Box::new(error)),
                }
                let Some(Supervisor::Armed(original)) = self.supervisor.take() else {
                    unreachable!()
                };
                self.supervisor = Some(Supervisor::Running(
                    original.supervisor.close_unused(original.port),
                ));
                // Poll the new Join on the next turn to register this host's wake.
                true
            }
            Some(Supervisor::Running(running)) => match running.progress() {
                Poll::Pending => false,
                Poll::Ready(Ok(())) => {
                    // Running::progress has consumed the actual Join/report,
                    // retired its original input and reaped the SAME header.
                    let failed = self
                        .runtime
                        .snapshot(self.registration.actor())
                        .expect("original completed supervisor registration")
                        .failed;
                    assert!(self.supervisor_completed.replace(failed).is_none());
                    self.supervisor.take();

                    true
                }
                Poll::Ready(Err(error)) => {
                    self.other
                        .retain_transport_failure(Box::new((error, running.panic().clone())));
                    false
                }
            },
            _ => false,
        }
    }

    fn reserve_reports(
        &mut self,
        effect: &AttemptEffectEnvelope,
    ) -> Result<Arc<ActorSendReports>, ActorTurnError> {
        let EffectBody::SendBatch { batch, .. } = &effect.protocol.body else {
            unreachable!()
        };
        let work = self
            .report_author
            .as_ref()
            .expect("original live report author")
            .work();
        let next_payload = &mut self.next_payload;
        let diagnostics = self.diagnostics.as_ref();
        let reserve = || {
            let position = self.runtime.reserve_admitted_input_for(
                &self.registration,
                self.backend_source,
                InputClass::Lifecycle,
                work,
            )?;
            position.into_standing_input().map_err(|(error, original)| {
                original
                    .revoke_unused()
                    .expect("unused original report position");
                error
            })
        };
        let started = BackendProgressInput::new(reserve()?);
        let mut members = Vec::with_capacity(batch.operations.len());
        for (operation, grant) in batch.operations.iter().zip(&batch.queued_inputs) {
            let key = SendKey {
                operation: operation.operation_id(),
                generation: grant.generation(),
            };
            let member = (|| {
                let mut receipt = BackendReceiptInput::new(key, operation.kind(), reserve()?);
                let first_poll = match operation {
                    OperationIntent::EstablishParticipation { participation, .. } => {
                        match reserve() {
                            Ok(position) => {
                                Some((*participation, BackendProgressInput::new(position)))
                            }
                            Err(error) => {
                                assert!(matches!(
                                    receipt.retire_ready_after_exit(),
                                    Ok(std::task::Poll::Ready(None))
                                ));
                                return Err(error);
                            }
                        }
                    }
                    _ => None,
                };
                let mut filter = None;
                let diagnostic = if let Some(diagnostics) = diagnostics
                    && let OperationIntent::ReleaseParticipation(request) = operation
                {
                    let next = next_payload
                        .as_mut()
                        .expect("original backend payload namespace");
                    let reference = PayloadRef(*next);
                    *next = next
                        .checked_add(1)
                        .expect("backend payload identities exhausted");
                    filter = Some(reference);
                    Some(
                        diagnostics
                            .release_report(request.participation(), reference)
                            .expect("original release participation"),
                    )
                } else {
                    None
                };
                let mut member = SendMemberReport::new(
                    receipt,
                    filter,
                    self.admission.failure_records(),
                    first_poll,
                );
                if let OperationIntent::AbortParticipation(request) = operation {
                    member.retain_abort_receipt(request.participation(), self.closed.clone());
                }
                if let Some(report) = diagnostic {
                    member.bind_release_diagnostic(report);
                }
                Ok(member)
            })();
            match member {
                Ok(member) => members.push(member),
                Err(error) => {
                    // These positions were never handed to a producer.
                    close_unlaunched(Arc::new(ActorSendReports::new(
                        effect.protocol.id,
                        SendReportRows {
                            started,
                            members: members.into_boxed_slice(),
                        },
                    )));
                    return Err(error);
                }
            }
        }
        Ok(Arc::new(ActorSendReports::new(
            effect.protocol.id,
            SendReportRows {
                started,
                members: members.into_boxed_slice(),
            },
        )))
    }

    fn prepare_send(&mut self, effect: &Arc<AttemptEffectEnvelope>) -> Option<Position> {
        let EffectBody::SendBatch { batch, .. } = &effect.protocol.body else {
            unreachable!()
        };
        let lane = usize::from(batch.control_progress);
        if self.send_idle[lane].is_empty() {
            return None;
        }
        let context = self
            .contexts
            .get(&batch.backend)
            .expect("original frozen send target")
            .clone();
        let reports = match self.reserve_reports(effect) {
            Ok(reports) => reports,
            Err(ActorTurnError::InputCapacity) => return None,
            Err(_) if self.scope.gates().is_ok_and(|gates| gates.failed) => return None,
            Err(error) => std::panic::resume_unwind(Box::new(error)),
        };
        let prepared = PreparedActorSend::prepare(
            effect.clone(),
            &self.requests,
            &self.admission,
            context,
            reports,
        )
        .unwrap_or_else(|original| std::panic::resume_unwind(Box::new(original)))
        .with_lifecycle(
            self.failure
                .as_ref()
                .expect("live attempt lifecycle")
                .lifecycle
                .starts(),
        );
        self.pending = Some(Prepaid::Send(lane, Box::new(prepared)));
        self.send_idle[lane].pop_front()
    }

    fn advance_send(&mut self) -> bool {
        let effect = self
            .send_ready
            .pop_front()
            .expect("original send result scan");
        let row = self.send_live.get_mut(&effect).expect("same original send");
        let result = row.result.as_ref().expect("original send result");
        if !row.retired {
            self.send_ready.push_back(effect);
            return false;
        }
        if !result
            .original
            .retire_ready_after_exit()
            .expect("original send result")
        {
            self.send_ready.push_back(effect);
            return match result.original.take_failed_payload() {
                Ok(Some(original)) => {
                    original.dispose().expect("original failed send input");
                    true
                }
                Ok(None)
                | Err(ActorTurnError::ActorNotRetired | ActorTurnError::InputAuthorMismatch) => {
                    false
                }
                Err(error) => std::panic::resume_unwind(Box::new(error)),
            };
        }
        if !self
            .scope
            .reap_observed_header(&row.header)
            .expect("original send header")
        {
            self.send_ready.push_back(effect);
            return false;
        }
        let row = self.send_live.remove(&effect).expect("same retired send");
        if !row.abort_keys.is_empty() {
            self.abort_receipt_scan.request();
        }
        let result = row.result.unwrap();
        self.send_idle[row.lane].push_back(result.original);
        true
    }
}

impl EffectSource for AttemptTransportSource {
    fn retain_transport_release(&mut self, original: Box<dyn std::any::Any + Send>) {
        let releases = self
            .releases
            .as_mut()
            .expect("same original disposal executor");
        assert!(
            releases.accepts_batch(),
            "the original host obtains disposal credit before transfer"
        );
        releases.retain(ReleaseCapture::Original(original));
    }
    fn prepay_result(&mut self, effect: &CoordinatorEffect) -> Option<Position> {
        assert!(self.pending.is_none());
        if let CoordinatorEffect::Attempt(original) = effect {
            if let Some(pumps) = self
                .pumps
                .as_mut()
                .filter(|source| source.handles(original))
            {
                let result = pumps.prepay(original).expect("original pump prepayment")?;
                self.pending = Some(Prepaid::Pump);
                return Some(result);
            }
            if let EffectBody::ReleaseCreationPayload { payload, .. } = original.protocol.body
                && !self.admission.can_release_creation(payload)
            {
                return None;
            }
            let call_lane = self.calls.iter().position(|source| {
                source
                    .as_ref()
                    .is_some_and(|source| source.handles(original))
            });
            if original.is_attempt_port()
                || original.is_process_call()
                || original.is_publication_call()
                || original.is_transport_release()
                || original.is_read_confirmation()
                || original.is_subscription_control()
            {
                assert!(
                    call_lane.is_some(),
                    "the original closed call family is installed"
                );
            }
            if let Some(lane) = call_lane {
                let port_loan = self.ports.as_ref().and_then(|ports| {
                    let role = super::super::port::facts::FactRole::for_protocol_effect(&original.protocol.body)?;
                    let request = matches!(&original.protocol.body,
                        EffectBody::EstablishAuthorization { .. } | EffectBody::Port(novarocks_attempt::port_output::AttemptToLogical {
                            body: novarocks_attempt::port_output::AttemptToLogicalBody::AuthorizationRequest { .. }
                                | novarocks_attempt::port_output::AttemptToLogicalBody::PreReadyReplacementQuery { .. }
                                | novarocks_attempt::port_output::AttemptToLogicalBody::EstablishSettlement { .. }, .. }));
                    Some(ports.prepay(&self.runtime, role, request))
                });
                let port_loan = match port_loan {
                    Some(None) => {
                        tracing::debug!(
                            target: "novarocks_original_wait",
                            actor = ?self.registration.actor(),
                            activation = ?self.ports.as_ref().map(|ports| ports.endpoints.activation()),
                            action = ?original.protocol.id,
                            call_lane = lane,
                            role = ?super::super::port::facts::FactRole::for_protocol_effect(&original.protocol.body),
                            "attempt original call prepay refused at port credit"
                        );
                        return None;
                    }
                    Some(Some(loan)) => Some(loan),
                    None => None,
                };
                let Some(result) = self.calls[lane]
                    .as_mut()
                    .expect("original attempt call Source")
                    .prepay(original)
                    .expect("original call prepayment")
                else {
                    tracing::debug!(
                        target: "novarocks_original_wait",
                        actor = ?self.registration.actor(),
                        activation = ?self.ports.as_ref().map(|ports| ports.endpoints.activation()),
                        action = ?original.protocol.id,
                        call_lane = lane,
                        role = ?super::super::port::facts::FactRole::for_protocol_effect(&original.protocol.body),
                        "attempt original call prepay refused at call credit"
                    );
                    return None;
                };
                self.pending = Some(match port_loan {
                    Some(loan) => Prepaid::Port(lane, loan),
                    None => Prepaid::Call(lane),
                });
                return Some(result);
            }
            match original.protocol.body {
                EffectBody::AdmitQueuedInput { ref operation, .. } => {
                    let transport = self
                        .contexts
                        .get(&operation.worker_process_id())
                        .expect("original Backend transport context")
                        .transport;
                    let result = self
                        .admission
                        .prepay(original, &self.requests, transport)
                        .expect("original admission prepayment")?;
                    self.pending = Some(Prepaid::Admission);
                    return Some(result);
                }
                EffectBody::SendBatch { .. } => return self.prepare_send(original),
                EffectBody::OpenSubscription(_) => {
                    let result = self
                        .subscriptions
                        .as_mut()
                        .expect("original subscription Source")
                        .prepay(original)?;
                    self.pending = Some(Prepaid::OpenSubscription);
                    return Some(result);
                }
                _ => {}
            }
        }
        let result = self.other.prepay_result(effect)?;
        self.pending = Some(Prepaid::Other);
        Some(result)
    }

    fn bind_job(
        &mut self,
        runtime: &ActorRuntime<CoordinatorActor>,
        turn: &ActorHostTurn<CoordinatorActor>,
        ticket: &EffectTicket<CoordinatorEffect>,
        result: Position,
    ) -> PreparedEffectJob {
        self.try_bind_job(runtime, turn, ticket, result)
            .unwrap_or_else(|refused| std::panic::resume_unwind(Box::new(refused)))
    }

    fn try_bind_effect(
        &mut self,
        runtime: &ActorRuntime<CoordinatorActor>,
        turn: &ActorHostTurn<CoordinatorActor>,
        ticket: &EffectTicket<CoordinatorEffect>,
        result: Position,
    ) -> Result<crate::control_runtime::host::PreparedEffectBinding, EffectBindRefusal> {
        if !matches!(self.pending, Some(Prepaid::Port(..))) {
            return self
                .try_bind_job(runtime, turn, ticket, result)
                .map(crate::control_runtime::host::PreparedEffectBinding::Job);
        }
        let Prepaid::Port(lane, loan) = self.pending.take().unwrap() else {
            unreachable!()
        };
        let CoordinatorEffect::Attempt(effect) = &ticket.effect else {
            unreachable!("same original AP ticket")
        };
        let projected = self.ports.as_ref().unwrap().project(effect, |reference| {
            self.admission
                .project_failure(reference)
                .or_else(|| self.subscriptions.as_ref()?.project_failure(reference))
                .or_else(|| self.pumps.as_ref()?.project_failure(reference))
                .or_else(|| {
                    self.calls
                        .iter()
                        .flatten()
                        .find_map(|source| source.project_failure(reference))
                })
        });
        let message = match projected {
            Ok(message) => message,
            Err(original) => {
                self.calls[lane].as_mut().unwrap().return_unclaimed(result);
                return Err(EffectBindRefusal {
                    error: ActorTurnError::PublicationTargetMismatch,
                    original,
                });
            }
        };
        assert!(self.in_flight.insert(effect.protocol.id));
        self.ports.as_mut().unwrap().bind(
            runtime,
            ticket,
            result,
            self.calls[lane].as_mut().unwrap(),
            loan,
            message,
        )
    }

    fn try_bind_job(
        &mut self,
        runtime: &ActorRuntime<CoordinatorActor>,
        turn: &ActorHostTurn<CoordinatorActor>,
        ticket: &EffectTicket<CoordinatorEffect>,
        result: Position,
    ) -> Result<PreparedEffectJob, EffectBindRefusal> {
        match self.pending.take().expect("same original prepayment") {
            Prepaid::Port(_, _) => unreachable!("passive port uses original retained binding"),
            Prepaid::Call(lane) => {
                let CoordinatorEffect::Attempt(effect) = &ticket.effect else {
                    unreachable!()
                };
                assert!(self.in_flight.insert(effect.protocol.id));
                if effect.is_transport_release() {
                    let release = || match effect.protocol.body {
                        EffectBody::ReleaseQueuedInput { grant } => self
                            .admission
                            .release_grant(grant)
                            .map(TransportRelease::QueuedInput),
                        EffectBody::ReleaseCreationPayload { task, payload } => self
                            .admission
                            .take_creation(task, payload)
                            .map(|seed| TransportRelease::Creation {
                                request: self.requests.retire_creation(task, payload),
                                seed,
                            }),
                        _ => unreachable!("original transport release"),
                    };
                    return Ok(self.calls[lane]
                        .as_mut()
                        .unwrap()
                        .bind_with_release(ticket, result, release));
                }
                Ok(self.calls[lane].as_mut().unwrap().bind(ticket, result))
            }
            Prepaid::OpenSubscription => {
                let CoordinatorEffect::Attempt(effect) = &ticket.effect else {
                    unreachable!()
                };
                assert!(self.in_flight.insert(effect.protocol.id));
                Ok(self
                    .subscriptions
                    .as_mut()
                    .unwrap()
                    .bind_job(ticket, result))
            }
            Prepaid::Admission => {
                let CoordinatorEffect::Attempt(effect) = &ticket.effect else {
                    unreachable!()
                };
                assert!(self.in_flight.insert(effect.protocol.id));
                Ok(self.admission.bind(ticket, result))
            }
            Prepaid::Pump => Ok(self.pumps.as_mut().unwrap().bind_job(ticket, result)),
            Prepaid::Other => self.other.try_bind_job(runtime, turn, ticket, result),
            Prepaid::Send(lane, prepared) => {
                let CoordinatorEffect::Attempt(effect) = &ticket.effect else {
                    unreachable!()
                };
                assert!(self.in_flight.insert(effect.protocol.id));
                let abort_receipts = prepared.abort_receipts();
                let (job, header) = prepared
                    .bind_tracked(runtime, ticket, result, &mut self.admission)
                    .map_err(|original| EffectBindRefusal {
                        error: original.error,
                        original: Box::new(original),
                    })?;
                let abort_keys = abort_receipts
                    .into_iter()
                    .map(|(key, receipt)| {
                        let address = (key.operation, key.generation);
                        if let Some(ports) = &self.ports {
                            ports.register_abort_receipt(
                                &receipt
                                    .upgrade()
                                    .expect("same original unlaunched Abort report"),
                            );
                        }
                        assert!(self.abort_receipts.insert(address, receipt).is_none());
                        self.abort_receipt_scan.request();
                        address
                    })
                    .collect();
                assert!(
                    self.send_live
                        .insert(
                            effect.protocol.id,
                            SendInFlight {
                                lane,
                                header,
                                result: None,
                                retired: false,
                                abort_keys,
                            }
                        )
                        .is_none()
                );
                Ok(job)
            }
        }
    }

    fn return_unclaimed_result(&mut self, result: Position) {
        match self.pending.take().expect("same original prepayment") {
            Prepaid::Call(lane) | Prepaid::Port(lane, _) => {
                self.calls[lane].as_mut().unwrap().return_unclaimed(result)
            }
            Prepaid::Admission => self.admission.return_unclaimed(result),
            Prepaid::Pump => self.pumps.as_mut().unwrap().return_unclaimed(result),
            Prepaid::OpenSubscription => self
                .subscriptions
                .as_mut()
                .unwrap()
                .return_unclaimed(result),
            Prepaid::Other => self.other.return_unclaimed_result(result),
            Prepaid::Send(lane, prepared) => {
                prepared.revoke_unused_reports();
                self.send_idle[lane].push_back(result);
            }
        }
    }

    fn core_consumed(&mut self, inputs: &[InputId]) {
        if let Some(ports) = &mut self.ports {
            ports.core_consumed(&self.runtime, inputs);
        }
        if let Some(subscriptions) = self.subscriptions.as_mut() {
            subscriptions.core_consumed(inputs);
        }
        if let Some(pumps) = &mut self.pumps {
            pumps.core_consumed(&self.runtime, inputs);
        }
        self.other.core_consumed(inputs);
    }

    fn transport_event(&mut self, effect: AttemptActionId, event: TransportSourceEvent) {
        if let TransportSourceEvent::Report(report) = event {
            if report.is_disposable() {
                retain_release(
                    &mut self.releases,
                    &mut self.other,
                    ReleaseCapture::Original(Box::new(report)),
                );
            } else {
                self.other.retain_transport_failure(Box::new(report));
            }
            return;
        }
        if let Some(pumps) = self.pumps.as_mut().filter(|source| source.owns(effect)) {
            if let Err(original) = pumps.transport_event(effect, event) {
                self.other.retain_transport_failure(original);
            }
            return;
        }
        if let Some(subscriptions) = self.subscriptions.as_mut()
            && subscriptions.owns(effect)
        {
            match event {
                TransportSourceEvent::Result(original) => {
                    if let Err(original) = subscriptions.accept(effect, original) {
                        self.other.retain_transport_failure(original);
                    }
                }
                TransportSourceEvent::Retired => {
                    self.in_flight.remove(&effect);
                    subscriptions.transport_retired(effect);
                }
                original => self.other.transport_event(effect, original),
            }
            return;
        }
        if let Some(lane) = self
            .calls
            .iter()
            .position(|source| source.as_ref().is_some_and(|source| source.owns(effect)))
        {
            match event {
                TransportSourceEvent::Result(original) => {
                    let source = self.calls[lane].as_mut().unwrap();
                    if let Ok(proof) = self.runtime.failure_proof_for(&self.registration) {
                        match source.accept_after_owner_failure(original, &proof) {
                            Ok(original) => retain_release(
                                &mut self.releases,
                                &mut self.other,
                                ReleaseCapture::Original(original),
                            ),
                            Err(original) => {
                                self.other.retain_transport_failure(Box::new(original))
                            }
                        }
                        return;
                    }
                    if let Err(refused) = source.accept(original) {
                        #[cfg(test)]
                        eprintln!(
                            "original AP call result refused before infrastructure notification: effect={:?}, body={:?}, publication={:?}, predecessor_input={:?}",
                            refused.original.effect.protocol.id,
                            refused.original.effect.protocol.body,
                            refused.publication.as_ref().map(|original| &original.error),
                            refused
                                .publication
                                .as_ref()
                                .and_then(|original| original.predecessor_input)
                        );
                        self.other.retain_transport_failure(Box::new(refused));
                    }
                    if let Some(original) = source.take_refused_root_input() {
                        if let Some(releases) = &mut self.releases {
                            releases.retain_refused_root(Box::new(original));
                        } else {
                            self.other.retain_transport_release(Box::new(original));
                        }
                    }
                }
                TransportSourceEvent::Retired => {
                    if !self.in_flight.remove(&effect) {
                        let proof = self.runtime.failure_proof_for(&self.registration).expect(
                            "untracked call retirement requires the exact original actor failure",
                        );
                        let transferred = self.failure.is_none()
                            && match &self.supervisor {
                                Some(Supervisor::Running(original)) => {
                                    original.holds_original_failure_ticket(&proof)
                                }
                                _ => self.supervisor_completed == Some(true),
                            };
                        assert!(
                            transferred,
                            "untracked call retirement precedes original failed-owner tracker transfer"
                        );
                    }
                    // The SAME live call still enforces exact identity and
                    // once-only actual retirement; result/header reaping is separate.
                    self.calls[lane].as_mut().unwrap().transport_retired(effect);
                }
                original => self.other.transport_event(effect, original),
            }
            return;
        }
        match event {
            TransportSourceEvent::Result(mut result) => {
                if self.send_live.contains_key(&effect) {
                    let fenced = matches!(&result.outcome, Some(BodyOutcome::Unused(_)))
                        && matches!(&result.withdrawal, Some(Err(refused)) if matches!(
                            refused.error, ActorTurnError::ActorFailed | ActorTurnError::Closed
                        ));
                    if fenced {
                        let Some(Err(original)) = result.withdrawal.take() else {
                            unreachable!("original fenced withdrawal");
                        };
                        retain_release(
                            &mut self.releases,
                            &mut self.other,
                            ReleaseCapture::Original(Box::new(original)),
                        );
                    }
                    let resolved = fenced
                        || matches!(&result.outcome, Some(BodyOutcome::ReceiptsRecorded))
                        || (matches!(&result.outcome, Some(BodyOutcome::Unused(_)))
                            && matches!(&result.withdrawal, Some(Ok(_))));
                    if resolved {
                        let row = self.send_live.get_mut(&effect).unwrap();
                        assert!(row.result.replace(result).is_none());
                        self.send_ready.push_back(effect);
                        self.send_scan.request();
                    } else {
                        // Borrow the SAME unresolved send before boxing its
                        // original result/header. No payload/receipt is printed.
                        #[cfg(test)]
                        {
                            let body_kind = match &result.effect.protocol.body {
                                EffectBody::SendBatch { .. } => "SendBatch",
                                _ => "UnexpectedNonSendBatch",
                            };
                            let outcome = match &result.outcome {
                                None => "None",
                                Some(BodyOutcome::InputAdmitted { .. }) => "InputAdmitted",
                                Some(BodyOutcome::ControlPrepared) => "ControlPrepared",
                                Some(BodyOutcome::ReceiptsRecorded) => "ReceiptsRecorded",
                                Some(BodyOutcome::Unused(_)) => "Unused",
                                Some(BodyOutcome::LocalFailure(_)) => "LocalFailure",
                                Some(BodyOutcome::CreationFailed(_)) => "CreationFailed",
                                Some(BodyOutcome::Call(_)) => "Call",
                                Some(BodyOutcome::CallNotStarted(_)) => "CallNotStarted",
                                Some(BodyOutcome::Pump(_)) => "Pump",
                                Some(BodyOutcome::RawFailure(_)) => "RawFailure",
                            };
                            let raw = match &result.outcome {
                                Some(BodyOutcome::RawFailure(original)) => Some(original.as_ref()),
                                _ => None,
                            };
                            let preparation = raw.and_then(|original| {
                                original.downcast_ref::<super::PreparationFailure>()
                            });
                            let preparation_kind = preparation.map(|original| match original {
                                super::PreparationFailure::WorkloadAdmission(_) => {
                                    "WorkloadAdmission"
                                }
                                super::PreparationFailure::Governance(_) => "Governance",
                                super::PreparationFailure::Runtime(_) => "Runtime",
                                super::PreparationFailure::Role(_) => "Role",
                                super::PreparationFailure::Channel(_) => "Channel",
                                super::PreparationFailure::LocalCall(_) => "LocalCall",
                                super::PreparationFailure::Layout(_) => "Layout",
                            });
                            eprintln!(
                                "original AP unresolved send result: actor={:?}, event_effect={effect:?}, original_effect={:?}, body={body_kind}, outcome={outcome}, withdrawal={:?}, predecessor_input={:?}, raw_type={:?}, preparation={preparation_kind:?}",
                                self.registration.actor(),
                                result.effect.protocol.id,
                                result.withdrawal.as_ref().map(|original| original
                                    .as_ref()
                                    .map(|input| *input)
                                    .map_err(|refused| &refused.error)),
                                result
                                    .withdrawal
                                    .as_ref()
                                    .and_then(|original| original.as_ref().err())
                                    .and_then(|refused| refused.predecessor_input),
                                raw.map(|original| original.type_id())
                            );
                            match &result.outcome {
                                Some(BodyOutcome::Unused(original)) => {
                                    eprintln!("original AP unused send reason: {original:?}")
                                }
                                Some(BodyOutcome::LocalFailure(original)) => {
                                    eprintln!("original AP local send refusal: {original:?}")
                                }
                                Some(BodyOutcome::CallNotStarted(original)) => {
                                    eprintln!("original AP unstarted send call: {original:?}")
                                }
                                _ => {}
                            }
                            match preparation {
                                Some(
                                    super::PreparationFailure::WorkloadAdmission(original)
                                    | super::PreparationFailure::Governance(original),
                                ) => {
                                    eprintln!("original AP send governance refusal: {original:?}")
                                }
                                Some(super::PreparationFailure::Runtime(original)) => {
                                    eprintln!("original AP send runtime refusal: {original:?}")
                                }
                                _ => {}
                            }
                        }
                        let row = self.send_live.remove(&effect).unwrap();
                        assert!(row.result.is_none());
                        assert!(self.failed_sends.insert(effect, row.abort_keys).is_none());
                        self.other
                            .retain_transport_failure(Box::new(FailedSendResult {
                                original: result,
                                header: row.header,
                            }));
                    }
                } else {
                    self.admission_scan.request();
                    if let Err(refused) = self.admission.accept(result, &mut self.requests) {
                        self.other.retain_transport_failure(Box::new(refused));
                    }
                }
            }
            TransportSourceEvent::Retired => {
                self.in_flight.remove(&effect);
                if let Some(row) = self.send_live.get_mut(&effect) {
                    row.retired = true;
                    self.send_scan.request();
                } else if let Some(abort_keys) = self.failed_sends.remove(&effect) {
                    if !abort_keys.is_empty() {
                        self.abort_receipt_scan.request();
                    }
                    self.other
                        .transport_event(effect, TransportSourceEvent::Retired);
                } else {
                    assert!(self.admission.transport_retired(effect));
                    self.admission_scan.request();
                }
            }
            original => self.other.transport_event(effect, original),
        }
    }

    fn owner_failed_binding(
        &mut self,
        ticket: EffectTicket<CoordinatorEffect>,
        refused: EffectBindRefusal,
    ) -> Option<crate::control_runtime::host::OriginalUntrackedTransport> {
        let transport = match &ticket.effect {
            CoordinatorEffect::Attempt(effect) => self
                .ports
                .as_mut()
                .and_then(|ports| ports.failed_binding(effect)),
            _ => None,
        };
        let other = self.other.owner_failed_binding(ticket, refused);
        assert!(
            other.is_none() || transport.is_none(),
            "one original binding destination"
        );
        transport.or(other)
    }

    fn owner_failed_pending(&mut self, pending: PendingHandoff) {
        if matches!(&pending.ticket.effect, CoordinatorEffect::Attempt(effect) if effect.uses_join_custody())
            && pending.job.captures.is::<super::BoundActorTransport>()
        {
            let releases = self.releases.as_ref().expect("original Release executor");
            let PendingHandoff { ticket, job } = pending;
            match super::handoff_actor_transport(releases.executor(), job) {
                Ok(_) => {
                    if let Err(original) = self.runtime.effect_completed(ticket) {
                        self.other.retain_transport_failure(Box::new(original));
                    }
                }
                Err(job) => self
                    .other
                    .owner_failed_pending(PendingHandoff { ticket, job }),
            }
            return;
        }
        self.other.owner_failed_pending(pending);
    }

    fn owner_failed_cleanup(
        &mut self,
        ticket: EffectTicket<CoordinatorEffect>,
        context: Option<FailureContext>,
        observations: Option<
            crate::task_execution::host::observations::host_turn::OrderedObservationFailure,
        >,
    ) {
        assert!(context.is_none());
        let original = self.failure.take().expect("one original failure lifecycle");
        match self.supervisor.take() {
            Some(Supervisor::Armed(binding)) => {
                self.close_external();
                self.supervisor = Some(Supervisor::Running(binding.supervisor.start(
                    ticket,
                    original,
                    std::mem::take(&mut self.in_flight),
                    binding.port,
                    observations,
                )));
            }
            None => std::panic::resume_unwind(Box::new((ticket, original, observations))),
            Some(Supervisor::Running(running)) => {
                std::panic::resume_unwind(Box::new((ticket, original, running, observations)))
            }
        }
    }

    fn close_external(&mut self) {
        if !self.external_closed {
            self.other.close_external();
            self.external_closed = true;
        }
    }

    fn result_admission_closed(&self) -> bool {
        self.other.result_admission_closed()
    }

    fn seals_timer_with_drained_ingress(&self) -> bool {
        true
    }

    fn transport_retirement_ready(&self) -> bool {
        self.releases
            .as_ref()
            .is_none_or(TransportReleases::accepts_batch)
    }

    fn attempt_notice_ready(
        &self,
        notice: &crate::task_execution::host::adapter::AttemptNotice,
    ) -> bool {
        !notice.requires_reporting()
            || self
                .releases
                .as_ref()
                .is_none_or(TransportReleases::accepts_batch)
    }

    fn consume_attempt_notice(
        &mut self,
        notice: Arc<crate::task_execution::host::adapter::AttemptNotice>,
    ) {
        if notice.requires_reporting() {
            self.releases
                .as_mut()
                .expect("original attempt notice release")
                .retain(ReleaseCapture::Notice(notice));
        }
    }

    fn begin_local_convergence(&mut self) {
        self.local_pumps_closing = true;
    }

    fn local_convergence_exited(&self) -> bool {
        self.local_pumps_closing
            && self.backend_jobs_quiescent()
            && self.backend_admissions_quiescent()
            && self.backend_originals.is_none()
            && self
                .releases
                .as_ref()
                .is_none_or(TransportReleases::is_empty)
    }

    fn can_close_ordered_observations(&self, failed: bool) -> bool {
        self.result_admission_closed()
            && self.releases.is_some()
            && self.transport_drained()
            && self.ports.as_ref().is_none_or(OriginalPortJobs::reader_closed)
            // The failed supervisor consumes the original failed tail. In
            // the normal path seal_drained first needs these roles returned.
            && (!failed || self.supervisor.is_none())
    }

    fn close_ordered_observations(&mut self, original: OrderedObservationHost) {
        assert!(!self.ordered_original_transferred);
        self.ordered_original_transferred = true;
        self.releases
            .as_mut()
            .expect("original observation close executor")
            .retain(ReleaseCapture::Observations(original));
    }

    fn progress_retirement(
        &mut self,
        runtime: &ActorRuntime<CoordinatorActor>,
        turn: &ActorHostTurn<CoordinatorActor>,
        now: Tick,
        budget: usize,
    ) -> SourceProgress {
        let mut units = 0;
        let mut progressed = false;
        let mut release_advanced = false;
        if budget != 0
            && let Some(releases) = self.releases.as_mut().filter(|source| source.has_work())
        {
            units += 1;
            match releases.progress(
                self.calls[RELEASE_CALL]
                    .as_ref()
                    .expect("original release author"),
            ) {
                Ok(changed) => release_advanced = changed,
                Err(error) => self.other.retain_transport_failure(Box::new(error)),
            }
        }
        let closing = self.result_admission_closed();
        let failed = self
            .runtime
            .snapshot(self.registration.actor())
            .expect("original attempt transport host")
            .failed;
        if (failed || closing)
            && units < budget
            && self.calls[PUBLICATION_CALL]
                .as_ref()
                .is_none_or(AttemptCallSource::is_quiescent)
            && let Some(releases) = self
                .releases
                .as_mut()
                .filter(|source| source.accepts_batch())
            && let Some(original) = self
                .diagnostics
                .as_ref()
                .and_then(|records| records.take_release_records())
        {
            releases.retain(ReleaseCapture::Original(Box::new(original)));
            units += 1;
            progressed = true;
        }
        let mut port_more = false;
        if let Some(ports) = &mut self.ports {
            if turn.was_notified() {
                ports.notify();
            }
            let control = ports.progress_control(runtime, failed, (budget - units).min(1));
            units += control.units;
            progressed |= control.progressed;
            port_more |= control.more;
            let progress = ports.progress(
                runtime,
                &ActorTransportExecutor(
                    self.releases
                        .as_ref()
                        .expect("same original executor")
                        .executor()
                        .clone(),
                ),
                budget - units,
            );
            units += progress.units;
            progressed |= progress.progressed;
            port_more |= progress.more;
        }
        // A terminal already in flight can still claim an exact raw error
        // from any call Source. Dispose unselected rows only after all paid
        // call results retire and no further result loan can be issued.
        let retire_failures = closing
            && self
                .calls
                .iter()
                .flatten()
                .all(AttemptCallSource::is_quiescent);
        for _ in 0..self.calls.len() {
            if units == budget {
                break;
            }
            let lane = self.call_scan;
            self.call_scan = (lane + 1) % self.calls.len();
            let Some(source) = self.calls[lane]
                .as_mut()
                .filter(|source| source.needs_progress(closing, retire_failures))
            else {
                continue;
            };
            units += 1;
            progressed |= source.retire_result().expect("original call result");
            if closing
                && self
                    .releases
                    .as_ref()
                    .is_none_or(TransportReleases::accepts_batch)
            {
                progressed |= source.close_idle().expect("original idle call role");
                if retire_failures && let Some(original) = source.take_unselected_failure() {
                    retain_release(
                        &mut self.releases,
                        &mut self.other,
                        ReleaseCapture::Original(Box::new(original)),
                    );
                    progressed = true;
                }
                if let Some(original) = source.take_drained_owner() {
                    retain_release(
                        &mut self.releases,
                        &mut self.other,
                        ReleaseCapture::Original(Box::new(original)),
                    );
                    progressed = true;
                }
            }
        }
        let release_accepting = self
            .releases
            .as_ref()
            .is_none_or(TransportReleases::accepts_batch);
        if turn.was_notified() || release_advanced {
            self.abort_receipt_scan.request();
            self.admission_scan.request();
            self.send_scan.request();
            if let Some(subscriptions) = &mut self.subscriptions {
                subscriptions.request_retirement_scan();
            }
            if let Some(pumps) = &mut self.pumps {
                pumps.request_retirement_scan();
            }
        }
        let subscription_progress = self.subscriptions.as_mut().map(|subscriptions| {
            let allowance = if release_accepting {
                (budget - units).min(1)
            } else {
                0
            };
            subscriptions.progress(
                failed,
                closing || self.external_closed || self.local_pumps_closing,
                retire_failures,
                allowance,
                |original| {
                    retain_release(&mut self.releases, &mut self.other, original);
                },
            )
        });
        if let Some(refused) = self
            .subscriptions
            .as_mut()
            .and_then(AttemptSubscriptions::take_publication_refusal)
        {
            self.other.retain_transport_failure(Box::new(refused));
        }
        if let Some(progress) = &subscription_progress {
            units += progress.units;
            progressed |= progress.progressed;
        }
        let mut pump_more = false;
        let mut split_changed = false;
        let pumps_closing = closing || self.local_pumps_closing;
        if let Some(pumps) = &mut self.pumps {
            let releases = self
                .releases
                .as_mut()
                .expect("original pump release executor");
            let split_first = self.split_next;
            for (index, is_split) in [split_first, !split_first].into_iter().enumerate() {
                if units == budget {
                    self.split_next = is_split;
                    pump_more |= (index == 0 || is_split) && pumps.has_split_work();
                    pump_more |= (index == 0 || !is_split)
                        && pumps.needs_retirement_scan(failed || pumps_closing, retire_failures);
                    break;
                }
                if is_split {
                    if !pumps.has_split_work() {
                        continue;
                    }
                    let mut payloads = BackendSplitPayloadStore {
                        requests: &mut self.requests,
                        admission: &mut self.admission,
                        next: self
                            .next_payload
                            .as_mut()
                            .expect("original backend payload namespace"),
                    };
                    let executor = releases.executor().clone();
                    let wake = releases.wake().clone();
                    units += 1;
                    match pumps.progress_split(
                        failed,
                        pumps_closing,
                        pumps_closing || failed && self.supervisor.is_none(),
                        releases.accepts_batch(),
                        &mut payloads,
                        &executor,
                        &wake,
                        |original| releases.retain(ReleaseCapture::Original(original)),
                    ) {
                        Ok(changed) => split_changed = changed,
                        Err(error) => self.other.retain_transport_failure(error),
                    }
                } else {
                    let progress = pumps.progress(
                        failed,
                        pumps_closing,
                        retire_failures,
                        1,
                        releases.accepts_batch(),
                        |original| releases.retain(ReleaseCapture::Original(original)),
                    );
                    units += progress.units;
                    progressed |= progress.progressed;
                    pump_more |= progress.more;
                }
            }
            progressed |= split_changed;
        }
        let supervisor_advanced = if units < budget && self.supervisor.is_some() {
            units += 1;
            self.advance_supervisor(turn)
        } else {
            false
        };
        let mut residual_more = false;
        if let Some(original) = &mut self.residual {
            let was_retired = original.is_retired();
            let progress = original.progress(budget - units, self.supervisor_completed);
            units += progress.units;
            residual_more |= progress.more;
            progressed |= !was_retired && original.is_retired();
            if let Some(error) = progress.error
                && !self.residual_refusal_reported
            {
                self.residual_refusal_reported = true;
                self.other
                    .retain_transport_failure(Box::new((error, original.record().cloned())));
                progressed = true;
            }
            if original.needs_disposal()
                && let Some(releases) = self
                    .releases
                    .as_mut()
                    .filter(|source| source.accepts_batch())
            {
                if units < budget {
                    let record = original
                        .take_disposal()
                        .expect("same unissued original residual disposal");
                    releases.retain(ReleaseCapture::FailureResidual(record));
                    units += 1;
                    progressed = true;
                } else {
                    // Only this unvisited, runnable transfer owns another
                    // turn. Issued disposal waits for its original Join wake.
                    residual_more = true;
                }
            }
        }
        // Normal local convergence must dispose these originals BEFORE AP
        // closure/seal, which consumes LocalConvergenceExited. Failed cleanup
        // additionally retains them until the original residual actually exits.
        let originals_runnable = self.backend_originals.is_some()
            && (failed || closing || self.local_pumps_closing)
            && self.backend_jobs_quiescent()
            && (failed || closing || self.backend_admissions_quiescent())
            && (!failed || self.supervisor.is_none() && self.residual_retired())
            && self
                .releases
                .as_ref()
                .is_some_and(TransportReleases::accepts_batch);
        let originals_more = originals_runnable && units == budget;
        if originals_runnable && units < budget {
            let original = ManuallyDrop::into_inner(self.backend_originals.take().unwrap());
            self.releases
                .as_mut()
                .expect("same original disposal executor")
                .retain(ReleaseCapture::BackendOriginals(original));
            units += 1;
            progressed = true;
        }
        // The final accepted selection is the same Arc carried by the
        // committed AP fact. Detach only its value snapshot before this
        // Source can exit; never reconstruct selection from profile rows.
        let lifecycle_runnable = !self.lifecycle_detached
            && closing
            && self.backend_jobs_quiescent()
            && self.supervisor.is_none()
            && self.residual_retired();
        let lifecycle_more = lifecycle_runnable && units == budget;
        if lifecycle_runnable && units < budget {
            let observation = self
                .execution_observation
                .as_ref()
                .expect("same Execution observation");
            let selection = observation.lifecycle_selection();
            let snapshot = self
                .diagnostics
                .as_ref()
                .expect("same original diagnostics")
                .take_lifecycle_rollup(selection.as_deref())
                .expect("one original final lifecycle snapshot");
            observation.detach_lifecycle(selection, snapshot);
            self.lifecycle_detached = true;
            units += 1;
            progressed = true;
        }
        if self
            .abort_receipt_scan
            .take_visits(self.abort_receipts.len(), (budget - units).min(1))
            != 0
        {
            use std::ops::Bound::{Excluded, Unbounded};
            let next = self
                .abort_receipt_after
                .and_then(|after| {
                    self.abort_receipts
                        .range((Excluded(after), Unbounded))
                        .next()
                })
                .or_else(|| self.abort_receipts.first_key_value())
                .map(|(key, receipt)| (*key, receipt.strong_count() == 0));
            units += 1;
            if let Some((key, actually_dropped)) = next {
                self.abort_receipt_after = Some(key);
                if actually_dropped {
                    if let Some(ports) = &self.ports {
                        ports.retire_abort_receipt(SendKey {
                            operation: key.0,
                            generation: key.1,
                        });
                    }
                    self.abort_receipts.remove(&key);
                    progressed = true;
                }
            }
        }
        if self.admission_scan.take_visits(
            self.admission.awaiting_result_retirement(),
            (budget - units).min(1),
        ) != 0
        {
            units += 1;
            let retired = self
                .admission
                .retire_result()
                .expect("original admission result");
            if retired {
                self.admission_scan.request();
                progressed = true;
            }
        }
        if self
            .send_scan
            .take_visits(self.send_ready.len(), (budget - units).min(1))
            != 0
        {
            units += 1;
            if self.advance_send() {
                self.send_scan.request();
                progressed = true;
            }
        }
        if retire_failures
            && units < budget
            && self.send_live.is_empty()
            && self.failed_sends.is_empty()
            && self.admission.is_quiescent()
            && self
                .releases
                .as_ref()
                .is_none_or(TransportReleases::accepts_batch)
            && let Some(original) = self.admission.take_unselected_failure()
        {
            retain_release(
                &mut self.releases,
                &mut self.other,
                ReleaseCapture::Original(Box::new(original)),
            );
            units += 1;
            progressed = true;
        }
        if closing
            && units < budget
            && self
                .releases
                .as_ref()
                .is_some_and(TransportReleases::accepts_batch)
            && let Some(original) = self.take_unclaimed_release()
        {
            self.releases
                .as_mut()
                .expect("original Release executor")
                .retain(ReleaseCapture::Transport(original));
            units += 1;
            progressed = true;
        }
        if self.result_admission_closed() && units < budget {
            if self
                .admission
                .close_one_idle()
                .expect("original idle admission position")
            {
                units += 1;
                progressed = true;
            } else if let Some(positions) = self
                .send_idle
                .iter_mut()
                .find(|positions| !positions.is_empty())
            {
                positions
                    .front_mut()
                    .unwrap()
                    .close_after_exit()
                    .expect("original idle send position");
                positions.pop_front();
                units += 1;
                progressed = true;
            } else if self.send_live.is_empty()
                && self.failed_sends.is_empty()
                && let Some(original) = self.report_author.take()
            {
                let header = original.work().retirement_observer();
                let (custody, exit) = ExitCustody::from_admitted(original);
                exit.revoke_unused_and_exit()
                    .expect("original report author exit");
                assert!(
                    custody
                        .try_retire()
                        .expect("original report author retirement")
                );
                assert!(
                    self.scope
                        .reap_observed_header(&header)
                        .expect("original report author header")
                );
                units += 1;
                progressed = true;
            } else if self.send_live.is_empty()
                && self.failed_sends.is_empty()
                && self.admission.is_drained()
                && !self.requests.is_empty()
                && self
                    .releases
                    .as_ref()
                    .is_none_or(TransportReleases::accepts_batch)
            {
                retain_release(
                    &mut self.releases,
                    &mut self.other,
                    ReleaseCapture::Original(Box::new(std::mem::take(&mut self.requests))),
                );
                units += 1;
                progressed = true;
            }
        }
        if closing && self.transport_drained() {
            if units < budget
                && let Some(ports) = &mut self.ports
            {
                let (changed, more) = ports.close_recipient_inputs(runtime, failed);
                units += 1;
                progressed |= changed;
                port_more |= more;
            }
            if self.supervisor.is_none()
                && self.residual_retired()
                && let Some(ports) = &self.ports
            {
                progressed |= ports.producer_work_exited();
            }
            // Return protocol inputs before normal seal_drained. The Aux
            // object/raw cell stays here until the final residual/Source gate.
            self.other.transport_roles_drained();
        }
        if units < budget
            && let Some(releases) = self.releases.as_mut().filter(|r| r.accepts_batch())
            && let Some(original) = self
                .ports
                .as_mut()
                .and_then(OriginalPortJobs::take_establish_after_producer_exit)
        {
            releases.retain(ReleaseCapture::Original(Box::new(original)));
            units += 1;
            progressed = true;
        }
        if self.ordered_original_transferred
            && units < budget
            && let Some(releases) = self.releases.as_mut().filter(|r| r.is_empty())
            && let Some(ports) = &mut self.ports
            && let Some(original) = ports.take_input_author_return()
        {
            releases.retain(ReleaseCapture::InputAuthor(original));
            units += 1;
            progressed = true;
        }
        let mut progress = self
            .other
            .progress_retirement(runtime, turn, now, budget - units);
        progress.units += units;
        progress.progressed |= progressed || supervisor_advanced || release_advanced;
        progress.more |= lifecycle_more
            || originals_more
            || port_more
            || residual_more
            || subscription_progress
                .as_ref()
                .is_some_and(|progress| release_accepting && progress.more)
            || pump_more
            || split_changed
            || supervisor_advanced
            || self.abort_receipt_scan.has_work(self.abort_receipts.len())
            || self
                .admission_scan
                .has_work(self.admission.awaiting_result_retirement())
            || self.send_scan.has_work(self.send_ready.len())
            || release_advanced
            || (budget == 0 || progressed)
                && self
                    .releases
                    .as_ref()
                    .is_some_and(TransportReleases::has_work)
            || progressed && self.result_admission_closed();
        progress.retired &= self.supervisor.is_none()
            && self.residual_retired()
            && self.lifecycle_detached
            && self.transport_drained()
            && self
                .ports
                .as_ref()
                .is_none_or(OriginalPortJobs::inputs_return_issued);
        progress
    }
}

fn retain_release(
    releases: &mut Option<TransportReleases>,
    other: &mut Box<dyn EffectSource>,
    original: ReleaseCapture,
) {
    if let Some(releases) = releases {
        releases.retain(original);
    } else if let ReleaseCapture::Original(original) = original {
        other.retain_transport_release(original);
    } else {
        unreachable!("subscription Source requires its original blocking release owner");
    }
}

pub(crate) struct AttemptTransportExecutor {
    pub(crate) actor_transport: ActorTransportExecutor,
    pub(crate) other: Arc<dyn EffectExecutor>,
}
impl EffectExecutor for AttemptTransportExecutor {
    fn handoff(&self, job: PreparedEffectJob) -> Result<(), PreparedEffectJob> {
        if matches!(&job.effect, CoordinatorEffect::Attempt(effect)
            if effect.uses_join_custody()
                && (!effect.is_pump_call() || job.captures.is::<super::BoundActorTransport>()))
        {
            self.actor_transport.handoff(job)
        } else {
            self.other.handoff(job)
        }
    }
}
