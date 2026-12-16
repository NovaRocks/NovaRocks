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

//! Select the original admission or Establish row only when the ordered ACK
//! journal reaches settlement. One actual QA reply may be outstanding.

mod closing;
pub(crate) use closing::CloseProgress;
use closing::ClosingGate;

use super::{
    AdmissionAuthorization, AdmissionGateDirective, AdmissionGateReply,
    AdmissionSettlementDirective,
    establish::{
        AuthorizationReply, Directive, EstablishAuthorization, EstablishAuthorizationStorage,
        SettlementReply, Step,
    },
    observations::ObserverDebt,
};
use crate::port_output::{AttemptAuthorization, AttemptToLogical, AttemptToLogicalBody};
use crate::{
    effect::{AttemptEffect, EffectBody, EffectClass, OperationIntent},
    error::TaskExecutionError,
    failure::AttemptFailure,
};
#[cfg(test)]
use novarocks_coordination_types::AttemptAuthorizationRef;
use novarocks_coordination_types::{
    AttemptActionId, AttemptActivationIdentity, AttemptAuthorizationLimits, AttemptRequestToken,
    LogicalToAttemptBody,
};
use novarocks_execution_types::{ParticipationRef, TaskOperationId};
use std::collections::BTreeMap;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Row {
    Admission(TaskOperationId),
    Establish(TaskOperationId),
}

#[derive(Clone, Copy, Debug)]
struct Flight {
    token: AttemptRequestToken,
    row: Row,
    settling: bool,
}

#[derive(Debug)]
#[expect(
    clippy::large_enum_variant,
    reason = "candidate authorization moves its original QA request directly into the actor output"
)]
pub(crate) enum AuthorizationStep {
    Request(AttemptEffect),
    Ready,
    Waiting,
    Retired,
}

#[derive(Debug)]
#[expect(
    clippy::large_enum_variant,
    reason = "the current ACK observer step moves its QA request directly to the round tail without a heap wrapper"
)]
pub(crate) enum ObserverStep {
    Request(AttemptEffect),
    Consumed { retire: Option<TaskOperationId> },
    Waiting,
}

#[derive(Debug)]
#[expect(
    clippy::large_enum_variant,
    reason = "this synchronous gate result moves the original complete failure inline without allocating another carrier"
)]
pub(crate) enum QaReply {
    Stale,
    Authorized(TaskOperationId),
    AuthorizationFailed(AttemptFailure),
    ObserverProgress,
    ClosingProgress,
    ObserverComplete { retire: Option<TaskOperationId> },
}

#[derive(Debug)]
pub(crate) struct AuthorizationGate {
    activation: AttemptActivationIdentity,
    admission_owners: BTreeMap<ParticipationRef, Option<TaskOperationId>>,
    admissions: BTreeMap<TaskOperationId, AdmissionAuthorization>,
    establish_storage: BTreeMap<ParticipationRef, EstablishAuthorizationStorage>,
    establishments: BTreeMap<TaskOperationId, EstablishAuthorization>,
    flight: Option<Flight>,
    selected_establish: Option<TaskOperationId>,
    first_observer_failure: Option<AttemptFailure>,
    close: ClosingGate,
}

impl AuthorizationGate {
    pub(crate) fn new(
        activation: AttemptActivationIdentity,
        limits: AttemptAuthorizationLimits,
        participations: impl Iterator<Item = ParticipationRef>,
    ) -> Result<Self, TaskExecutionError> {
        let mut admission_owners = BTreeMap::new();
        let mut establish_storage = BTreeMap::new();
        for participation in participations {
            admission_owners.insert(participation, None);
            establish_storage.insert(
                participation,
                EstablishAuthorizationStorage::new(activation, limits, participation)?,
            );
        }
        Ok(Self {
            activation,
            admission_owners,
            admissions: BTreeMap::new(),
            establish_storage,
            establishments: BTreeMap::new(),
            flight: None,
            selected_establish: None,
            first_observer_failure: None,
            close: ClosingGate::default(),
        })
    }

    pub(crate) fn waiting_for_reply(&self) -> bool {
        self.flight.is_some() || self.close.waiting_for_reply()
    }

    /// The candidate has already been chosen at the old gate's authorization
    /// point and its outbound effect has been charged. Replays reuse the row.
    pub(crate) fn authorize(
        &mut self,
        intent: &OperationIntent,
        token: AttemptRequestToken,
        action: AttemptActionId,
    ) -> Result<AuthorizationStep, TaskExecutionError> {
        if self.close.is_closed_to_business() {
            return Ok(AuthorizationStep::Retired);
        }
        if self.flight.is_some() || self.selected_establish.is_some() {
            return Ok(AuthorizationStep::Waiting);
        }
        let operation = intent.operation_id();
        let (row, request) = match intent {
            OperationIntent::AcquireParticipationAdmissionTicket(request) => {
                let owner = self
                    .admission_owners
                    .get_mut(&request.participation())
                    .ok_or(TaskExecutionError::UnknownOperation)?;
                if *owner != Some(operation) {
                    if let Some(previous) = *owner {
                        let row = &self.admissions[&previous];
                        if !row.retired || row.issue.is_some() {
                            return Err(schedule(
                                "new admission overtook its original authorization",
                            ));
                        }
                        self.admissions.remove(&previous);
                    }
                    self.admissions
                        .insert(operation, AdmissionAuthorization::new(*request));
                    *owner = Some(operation);
                }
                let admission = self
                    .admissions
                    .get_mut(&operation)
                    .expect("registered admission");
                let frozen = admission.request;
                if frozen.envelope() != request.envelope()
                    || frozen.participation() != request.participation()
                    || frozen.valid_for() != request.valid_for()
                    || frozen.admission_epoch_capability() != request.admission_epoch_capability()
                {
                    return Err(schedule("admission replay changed its frozen request"));
                }
                let request = match admission.authorize(token) {
                    AdmissionGateDirective::Request(request) => request,
                    AdmissionGateDirective::Waiting => return Ok(AuthorizationStep::Waiting),
                    AdmissionGateDirective::Authorized => return Ok(AuthorizationStep::Ready),
                    AdmissionGateDirective::Retired => return Ok(AuthorizationStep::Retired),
                };
                (Row::Admission(operation), request)
            }
            OperationIntent::EstablishParticipation { participation, .. } => {
                if !self.establishments.contains_key(&operation) {
                    let storage = self
                        .establish_storage
                        .remove(participation)
                        .ok_or(TaskExecutionError::UnknownOperation)?;
                    self.establishments
                        .insert(operation, storage.bind(operation));
                }
                let establish = self
                    .establishments
                    .get_mut(&operation)
                    .expect("registered Establish");
                if establish.participation() != *participation {
                    return Err(schedule("Establish replay changed its participation"));
                }
                let request = match establish.authorize(token) {
                    Directive::Request(request) => request,
                    Directive::Waiting => return Ok(AuthorizationStep::Waiting),
                    Directive::IssueRecorded => return Ok(AuthorizationStep::Ready),
                    Directive::Retired => return Ok(AuthorizationStep::Retired),
                };
                (Row::Establish(operation), request)
            }
            _ => return Err(TaskExecutionError::UnknownOperation),
        };
        self.flight = Some(Flight {
            token,
            row,
            settling: false,
        });
        let port = self.port(
            action,
            AttemptToLogicalBody::AuthorizationRequest { token, request },
        );
        let body = if matches!(request, AttemptAuthorization::Establish { .. }) {
            EffectBody::EstablishAuthorization {
                operation: intent.clone(),
                request: port,
            }
        } else {
            EffectBody::Port(port)
        };
        Ok(AuthorizationStep::Request(AttemptEffect {
            id: action,
            // The flight is already registered. Its original authorization
            // request must reach the logical owner even after cancellation,
            // so the owner can reject it and settle the exact token. Only
            // the subsequent ordinary SendBatch can start business I/O.
            class: EffectClass::Settlement,
            body,
        }))
    }

    /// One selected debt or one guard from the same debt. The caller charges
    /// before advancing and retains the current journal row while waiting.
    pub(crate) fn settle_observation(
        &mut self,
        debt: ObserverDebt,
        token: AttemptRequestToken,
        action: AttemptActionId,
    ) -> Result<ObserverStep, TaskExecutionError> {
        if self.flight.is_some() {
            return Ok(ObserverStep::Waiting);
        }
        let (row, body) = match debt {
            ObserverDebt::Admission(observation) => {
                let operation = observation.operation_id;
                let Some(admission) = self.admissions.get_mut(&operation) else {
                    return Ok(ObserverStep::Consumed { retire: None });
                };
                let AdmissionSettlementDirective::Request(request) =
                    admission.settle_observed(token, observation)?
                else {
                    return Ok(ObserverStep::Consumed { retire: None });
                };
                (
                    Row::Admission(operation),
                    AttemptToLogicalBody::AuthorizationRequest { token, request },
                )
            }
            ObserverDebt::Establish(observation) => {
                let operation = observation.operation_id;
                let Some(establish) = self.establishments.get_mut(&operation) else {
                    // Other UpdateParticipation shapes have no QA observer.
                    return Ok(ObserverStep::Consumed { retire: None });
                };
                match self.selected_establish {
                    None => {
                        establish.begin_observed_settlement(observation)?;
                        self.selected_establish = Some(operation);
                    }
                    Some(selected) if selected == operation => {}
                    Some(_) => {
                        return Err(schedule("Establish observer advanced to another operation"));
                    }
                }
                match establish.advance(token) {
                    Step::Settle {
                        authorization,
                        settlement,
                        ..
                    } => {
                        let body = AttemptToLogicalBody::EstablishSettlement {
                            token,
                            authorization,
                            participation: establish.participation(),
                            operation_id: operation,
                            settlement,
                        };
                        (Row::Establish(operation), body)
                    }
                    Step::Ready => {
                        let completed = establish.finish_empty()?;
                        let retire = self.complete_establish(operation, completed)?;
                        return Ok(ObserverStep::Consumed { retire });
                    }
                    Step::Waiting | Step::WaitingTransport => {
                        return Err(schedule("unexpected Establish observer transition"));
                    }
                }
            }
        };
        self.flight = Some(Flight {
            token,
            row,
            settling: true,
        });
        Ok(ObserverStep::Request(AttemptEffect {
            id: action,
            class: EffectClass::Settlement,
            body: EffectBody::Port(self.port(action, body)),
        }))
    }

    pub(crate) fn replied(
        &mut self,
        body: LogicalToAttemptBody,
    ) -> Result<QaReply, TaskExecutionError> {
        if self.close.waiting_for_reply() {
            return self.close_replied(body);
        }
        let Some(flight) = self.flight else {
            return Ok(QaReply::Stale);
        };
        let reply = match (flight.row, flight.settling, body) {
            (
                Row::Admission(operation),
                settling,
                LogicalToAttemptBody::AuthorizationReply { token, decision },
            ) if token == flight.token => {
                let admission = self
                    .admissions
                    .get_mut(&operation)
                    .expect("original admission QA row");
                match admission.replied(token, decision)? {
                    AdmissionGateReply::Authorized if !settling => QaReply::Authorized(operation),
                    AdmissionGateReply::Settled if settling => QaReply::ObserverComplete {
                        retire: Some(operation),
                    },
                    AdmissionGateReply::Failed {
                        failure,
                        retire_queued_authorization,
                    } if settling => {
                        self.first_observer_failure.get_or_insert(failure);
                        QaReply::ObserverComplete {
                            retire: retire_queued_authorization.then_some(operation),
                        }
                    }
                    AdmissionGateReply::Failed { failure, .. } => {
                        QaReply::AuthorizationFailed(failure)
                    }
                    AdmissionGateReply::Stale => return Ok(QaReply::Stale),
                    _ => return Err(schedule("admission QA reply crossed the selected phase")),
                }
            }
            (
                Row::Establish(operation),
                false,
                LogicalToAttemptBody::AuthorizationReply { token, decision },
            ) if token == flight.token => {
                let establish = self
                    .establishments
                    .get_mut(&operation)
                    .expect("original Establish QA row");
                match establish.authorized(token, decision)? {
                    AuthorizationReply::Stale => return Ok(QaReply::Stale),
                    AuthorizationReply::IssueRecorded(_) => QaReply::Authorized(operation),
                    AuthorizationReply::Failed(failure) => QaReply::AuthorizationFailed(failure),
                }
            }
            (
                Row::Establish(operation),
                true,
                LogicalToAttemptBody::EstablishSettlementReply {
                    token,
                    authorization,
                    result,
                },
            ) if token == flight.token => {
                let establish = self
                    .establishments
                    .get_mut(&operation)
                    .expect("original Establish observer row");
                match establish.settled(
                    token,
                    authorization,
                    result.map_err(AttemptFailure::Logical),
                )? {
                    SettlementReply::Stale => return Ok(QaReply::Stale),
                    SettlementReply::Progress => QaReply::ObserverProgress,
                    completed => QaReply::ObserverComplete {
                        retire: self.complete_establish(operation, completed)?,
                    },
                }
            }
            _ => return Ok(QaReply::Stale),
        };
        self.flight = None;
        Ok(reply)
    }

    fn complete_establish(
        &mut self,
        operation: TaskOperationId,
        completed: SettlementReply,
    ) -> Result<Option<TaskOperationId>, TaskExecutionError> {
        let SettlementReply::Complete {
            failure,
            retire_queued_authorization,
        } = completed
        else {
            return Err(schedule("Establish observer did not complete"));
        };
        self.close.transport_changed();
        self.selected_establish = None;
        if let Some(failure) = failure {
            self.first_observer_failure.get_or_insert(failure);
        }
        Ok(retire_queued_authorization.then_some(operation))
    }

    /// Called on the original queued prefix before taking its reservation or
    /// consuming a grant. The candidate driver queues only authorized rows.
    pub(crate) fn validate_send(&self, intent: &OperationIntent) -> Result<(), TaskExecutionError> {
        if self.close.is_closed_to_business()
            && matches!(
                intent,
                OperationIntent::AcquireParticipationAdmissionTicket(_)
                    | OperationIntent::EstablishParticipation { .. }
            )
        {
            return Err(schedule("Send crossed the closed original QA gate"));
        }
        let operation = intent.operation_id();
        let available = match intent {
            OperationIntent::AcquireParticipationAdmissionTicket(_) => {
                self.admissions.get(&operation).is_some_and(|row| {
                    row.issue.is_some()
                        && !row.retired
                        && !row.closing
                        && row.flight.is_none()
                        && row.emitted.is_none()
                })
            }
            OperationIntent::EstablishParticipation { participation, .. } => {
                self.establishments.get(&operation).is_some_and(|row| {
                    row.participation() == *participation && row.available_for_emission().is_some()
                })
            }
            _ => true,
        };
        if !available {
            return Err(schedule("Send has no matching original QA authorization"));
        }
        Ok(())
    }

    /// Call only after validate_send accepted the entire immutable prefix.
    pub(crate) fn note_sent(
        &mut self,
        intent: &OperationIntent,
        generation: crate::input::SendGeneration,
    ) {
        if matches!(
            intent,
            OperationIntent::AcquireParticipationAdmissionTicket(_)
        ) {
            self.admissions
                .get_mut(&intent.operation_id())
                .expect("validated original Admission authorization")
                .emitted = Some(generation);
        }
        if matches!(intent, OperationIntent::EstablishParticipation { .. }) {
            let row = self
                .establishments
                .get_mut(&intent.operation_id())
                .expect("validated original Establish authorization");
            let authorization = row
                .available_for_emission()
                .expect("validated original Establish guard");
            row.emitted(authorization, generation)
                .expect("validated original Establish emission");
        }
    }

    pub(crate) fn note_admission_physical_result(
        &mut self,
        operation: TaskOperationId,
        generation: crate::input::SendGeneration,
    ) {
        if let Some(row) = self.admissions.get_mut(&operation)
            && row.emitted == Some(generation)
        {
            row.emitted = None;
            self.close.transport_changed();
        }
    }

    pub(crate) fn note_establish_withdrawn(
        &mut self,
        operation: TaskOperationId,
        participation: ParticipationRef,
        generation: crate::input::SendGeneration,
    ) -> Result<(), TaskExecutionError> {
        let Some(row) = self
            .establishments
            .get_mut(&operation)
            .filter(|row| row.participation() == participation)
        else {
            return Err(TaskExecutionError::UnknownOperation);
        };
        if !row.withdrawn(generation) {
            return Err(schedule(
                "withdrawal differs from the emitted Establish generation",
            ));
        }
        self.close.transport_changed();
        Ok(())
    }

    #[cfg(test)]
    fn establish_emitted(
        &mut self,
        operation: TaskOperationId,
        authorization: AttemptAuthorizationRef,
        generation: crate::input::SendGeneration,
    ) -> Result<(), TaskExecutionError> {
        self.establishments
            .get_mut(&operation)
            .ok_or(TaskExecutionError::UnknownOperation)?
            .emitted(authorization, generation)
    }

    pub(crate) fn take_observer_failure(&mut self) -> Option<AttemptFailure> {
        self.first_observer_failure.take()
    }

    fn port(
        &self,
        action: AttemptActionId,
        body: AttemptToLogicalBody<AttemptFailure>,
    ) -> AttemptToLogical<AttemptFailure> {
        AttemptToLogical {
            activation: self.activation,
            action,
            body,
        }
    }
}

fn schedule(detail: &str) -> TaskExecutionError {
    TaskExecutionError::Schedule(detail.into())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        authorization::observations::{EstablishObservation, ObservedDispatch},
        ids::{IdSeed, OperationIds},
        input::SendGeneration,
        start::PayloadRef,
    };
    use novarocks_coordination_types::{AttemptAuthorizationDecision, AttemptIssueSettlement};
    use novarocks_execution_types::{
        AdmissionTicketId, LeaseSequence, LeaseValidFor, OperationEnvelope, OperationKind,
        OperationOutcome,
    };
    use std::{
        num::{NonZeroU64, NonZeroUsize},
        time::Duration,
    };

    fn nz(n: u64) -> NonZeroU64 {
        NonZeroU64::new(n).unwrap()
    }

    fn token(n: u64) -> AttemptRequestToken {
        AttemptRequestToken::new(nz(n))
    }

    fn action(n: u64) -> AttemptActionId {
        AttemptActionId::new(nz(n))
    }

    fn issue(n: u64) -> AttemptAuthorizationRef {
        AttemptAuthorizationRef::new(nz(n))
    }

    fn settlement_effect(
        step: ObserverStep,
    ) -> (
        AttemptRequestToken,
        AttemptAuthorizationRef,
        AttemptIssueSettlement,
    ) {
        let ObserverStep::Request(AttemptEffect {
            body: EffectBody::Port(port),
            ..
        }) = step
        else {
            panic!("expected an actual QA settlement request");
        };
        let AttemptToLogicalBody::EstablishSettlement {
            token,
            authorization,
            settlement,
            ..
        } = port.body
        else {
            panic!("expected Establish guard settlement");
        };
        (token, authorization, settlement)
    }

    #[test]
    fn definitive_establish_settles_oldest_guard_then_current_before_consuming_debt() {
        let (graph, activation) = crate::test_support::graph_with_strict_input(false);
        let participation = *graph.participations().next().unwrap();
        let operation = OperationIds::new(IdSeed::new(20, 200)).issue();
        let mut gate = AuthorizationGate::new(
            activation,
            AttemptAuthorizationLimits {
                activation,
                establish_per_participation: NonZeroUsize::new(2).unwrap(),
                abort_per_participation: NonZeroUsize::new(2).unwrap(),
            },
            graph.participations().copied(),
        )
        .unwrap();
        let intent = OperationIntent::EstablishParticipation {
            envelope: OperationEnvelope::with_default_wait(
                operation,
                OperationKind::UpdateParticipation,
            ),
            participation,
            ticket: AdmissionTicketId::try_from_bytes([9; 16]).unwrap(),
            initial_lease_sequence: LeaseSequence::INITIAL,
            initial_lease_valid_for: LeaseValidFor::new(Duration::from_secs(30)).unwrap(),
            material: PayloadRef(nz(4)),
            queued_bytes: 256,
        };
        let debt = |result| {
            ObserverDebt::Establish(EstablishObservation {
                operation_id: operation,
                result,
            })
        };
        let result = |n, guard, result| LogicalToAttemptBody::EstablishSettlementReply {
            token: token(n),
            authorization: issue(guard),
            result,
        };
        let authorize = |gate: &mut AuthorizationGate, n| {
            let AuthorizationStep::Request(effect) =
                gate.authorize(&intent, token(n), action(n)).unwrap()
            else {
                panic!("expected original authorization request");
            };
            assert_eq!(effect.class, EffectClass::Settlement);
            assert!(match effect.body {
                EffectBody::EstablishAuthorization {
                    operation: original,
                    ..
                } if n == 1 => original.operation_id() == operation,
                EffectBody::Port(port) if n == 3 => matches!(
                    port.body, AttemptToLogicalBody::AuthorizationRequest {
                        request: AttemptAuthorization::ReauthorizeEstablish { operation_id, .. }, ..
                    } if operation_id == operation
                ),
                _ => false,
            });
            assert!(
                matches!(gate.replied(LogicalToAttemptBody::AuthorizationReply {
                token: token(n),
                decision: Ok(AttemptAuthorizationDecision::EstablishAuthorized(issue(n))),
            }).unwrap(), QaReply::Authorized(authorized) if authorized == operation)
            );
            gate.establish_emitted(operation, issue(n), SendGeneration::new(action(n)))
                .unwrap();
        };
        authorize(&mut gate, 1);
        let unknown = debt(ObservedDispatch::Unknown);
        assert_eq!(
            settlement_effect(
                gate.settle_observation(unknown, token(2), action(2))
                    .unwrap()
            ),
            (token(2), issue(1), AttemptIssueSettlement::TransportUnknown)
        );
        assert!(matches!(
            gate.replied(result(2, 1, Ok(()))).unwrap(),
            QaReply::ObserverComplete { retire: None }
        ));
        authorize(&mut gate, 3);

        let worker = debt(ObservedDispatch::Worker(OperationOutcome::Accepted));
        let applied = AttemptIssueSettlement::Worker(OperationOutcome::Accepted);
        assert_eq!(
            settlement_effect(
                gate.settle_observation(worker, token(4), action(4))
                    .unwrap()
            ),
            (token(4), issue(1), applied),
        );
        assert!(matches!(
            gate.replied(result(4, 3, Ok(()))).unwrap(),
            QaReply::Stale
        ));
        assert!(matches!(
            gate.settle_observation(worker, token(5), action(5))
                .unwrap(),
            ObserverStep::Waiting
        ));
        let original = AttemptFailure::Logical(crate::test_support::logical_failure(
            "original selected Establish settlement refused",
        ));
        assert!(matches!(
            gate.replied(result(
                4,
                1,
                Err(crate::test_support::passive_failure(&original))
            ))
            .unwrap(),
            QaReply::ObserverProgress
        ));
        assert_eq!(
            settlement_effect(
                gate.settle_observation(worker, token(5), action(5))
                    .unwrap()
            ),
            (token(5), issue(3), applied),
        );
        assert!(matches!(
            gate.replied(result(5, 3, Ok(()))).unwrap(),
            QaReply::ObserverComplete { retire: Some(retired) } if retired == operation
        ));
        assert_eq!(gate.take_observer_failure(), Some(original));
        assert!(matches!(
            gate.authorize(&intent, token(6), action(6)).unwrap(),
            AuthorizationStep::Retired
        ));
    }
    #[test]
    fn gate_closes_unused_guards_but_retains_late_guards_until_exact_transport_result() {
        use crate::{
            capacity::{QueueStage, StepContext},
            config::DispatchLane,
            terminal::GatePreparation,
        };
        use novarocks_cluster_types::WorkerProcessId;

        struct Units(usize);
        impl StepContext for Units {
            fn charge(&mut self, units: usize) -> bool {
                if let Some(remaining) = self.0.checked_sub(units) {
                    self.0 = remaining;
                    true
                } else {
                    false
                }
            }
            fn reserve_queue_stage(
                &mut self,
                _: DispatchLane,
                _: bool,
                _: WorkerProcessId,
                _: usize,
                _: usize,
            ) -> QueueStage {
                panic!("original QA gate does not reserve backend capacity")
            }
        }

        let (graph, activation) = crate::test_support::graph_with_strict_input(false);
        let mut participations = graph.participations().copied();
        let first = participations.next().unwrap();
        let second = participations.next().unwrap();
        let mut ids = OperationIds::new(IdSeed::new(23, 200));
        let mut gate = AuthorizationGate::new(
            activation,
            AttemptAuthorizationLimits {
                activation,
                establish_per_participation: NonZeroUsize::new(2).unwrap(),
                abort_per_participation: NonZeroUsize::new(2).unwrap(),
            },
            graph.participations().copied(),
        )
        .unwrap();
        let mut intent = |participation| OperationIntent::EstablishParticipation {
            envelope: OperationEnvelope::with_default_wait(
                ids.issue(),
                OperationKind::UpdateParticipation,
            ),
            participation,
            ticket: AdmissionTicketId::try_from_bytes([9; 16]).unwrap(),
            initial_lease_sequence: LeaseSequence::INITIAL,
            initial_lease_valid_for: LeaseValidFor::new(Duration::from_secs(30)).unwrap(),
            material: PayloadRef(nz(4)),
            queued_bytes: 256,
        };
        let older = intent(first);
        let unused = intent(second);
        let authorize = |gate: &mut AuthorizationGate, intent: &OperationIntent, n| {
            assert!(matches!(
                gate.authorize(intent, token(n), action(n)).unwrap(),
                AuthorizationStep::Request(_)
            ));
            assert!(
                matches!(gate.replied(LogicalToAttemptBody::AuthorizationReply {
                token: token(n),
                decision: Ok(AttemptAuthorizationDecision::EstablishAuthorized(issue(n))),
            }).unwrap(), QaReply::Authorized(operation) if operation == intent.operation_id())
            );
        };
        authorize(&mut gate, &older, 1);
        gate.note_sent(&older, SendGeneration::new(action(1)));
        let debt = ObserverDebt::Establish(EstablishObservation {
            operation_id: older.operation_id(),
            result: ObservedDispatch::Unknown,
        });
        assert_eq!(
            settlement_effect(gate.settle_observation(debt, token(2), action(2)).unwrap()),
            (token(2), issue(1), AttemptIssueSettlement::TransportUnknown)
        );
        let settled = |n, guard| LogicalToAttemptBody::EstablishSettlementReply {
            token: token(n),
            authorization: issue(guard),
            result: Ok(()),
        };
        assert!(matches!(
            gate.replied(settled(2, 1)).unwrap(),
            QaReply::ObserverComplete { .. }
        ));
        authorize(&mut gate, &older, 3);
        let emitted = SendGeneration::new(action(3));
        gate.note_sent(&older, emitted);
        authorize(&mut gate, &unused, 4);

        gate.request_close();
        assert!(matches!(
            gate.authorize(&unused, token(10), action(10)).unwrap(),
            AuthorizationStep::Retired
        ));
        assert!(matches!(
            gate.advance_close(action(10), token(10), &mut Units(0))
                .unwrap(),
            CloseProgress::Yield
        ));
        let request = |progress| {
            let CloseProgress::Request(effect) = progress else {
                panic!("expected original close request");
            };
            settlement_effect(ObserverStep::Request(effect))
        };
        assert_eq!(
            request(
                gate.advance_close(action(10), token(10), &mut Units(32))
                    .unwrap()
            ),
            (
                token(10),
                issue(4),
                AttemptIssueSettlement::DefinitelyUnsent
            )
        );
        assert!(matches!(
            gate.replied(settled(10, 3)).unwrap(),
            QaReply::Stale
        ));
        assert!(matches!(
            gate.advance_close(action(11), token(11), &mut Units(0))
                .unwrap(),
            CloseProgress::AwaitReply
        ));
        assert!(matches!(
            gate.replied(settled(10, 4)).unwrap(),
            QaReply::ClosingProgress
        ));
        assert!(matches!(
            gate.advance_close(action(11), token(11), &mut Units(32))
                .unwrap(),
            CloseProgress::WaitingTransport
        ));
        assert_eq!(
            gate.preparation(),
            GatePreparation::Applied { ready: false }
        );
        assert!(!gate.close_needs_drive());
        assert_eq!(
            gate.establishments[&older.operation_id()].local_late_ref_count(),
            1,
            "pure late reference remains until the exact physical generation is withdrawn"
        );
        assert!(
            gate.note_establish_withdrawn(
                older.operation_id(),
                first,
                SendGeneration::new(action(1))
            )
            .is_err()
        );
        assert!(!gate.close_needs_drive());
        gate.note_establish_withdrawn(older.operation_id(), first, emitted)
            .unwrap();
        assert!(gate.close_needs_drive());
        assert_eq!(
            request(
                gate.advance_close(action(12), token(12), &mut Units(32))
                    .unwrap()
            ),
            (
                token(12),
                issue(3),
                AttemptIssueSettlement::DefinitelyUnsent
            )
        );
        assert!(matches!(
            gate.replied(settled(12, 3)).unwrap(),
            QaReply::ClosingProgress
        ));
        let mut done = false;
        for n in 13..77 {
            let before = gate.establishments[&older.operation_id()].local_late_ref_count();
            match gate
                .advance_close(action(n), token(n), &mut Units(1))
                .unwrap()
            {
                CloseProgress::Yield => assert_eq!(gate.preparation(), GatePreparation::Applying),
                CloseProgress::Ready => {
                    done = true;
                }
                other => panic!(
                    "pure local-reference cleanup must not issue an effect or await LP: {other:?}"
                ),
            }
            let after = gate.establishments[&older.operation_id()].local_late_ref_count();
            assert!(
                before - after <= 1,
                "one original pure reference per charged unit"
            );
            if done {
                break;
            }
        }
        assert!(done);
        assert_eq!(
            gate.establishments[&older.operation_id()].local_late_ref_count(),
            0
        );
        assert_eq!(gate.preparation(), GatePreparation::Applied { ready: true });
    }
}
