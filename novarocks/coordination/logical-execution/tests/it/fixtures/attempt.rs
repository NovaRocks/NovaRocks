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

//! Public-core sequences use two real participation identities and complete
//! admission request/receipt metadata. No Backend owner or I/O is simulated.
use super::super::support::*;
use novarocks_cluster_types::{CoordinatorProcessId, WorkerProcessId};
use novarocks_coordination_types::{
    AttemptAuthorizationDecision, AttemptAuthorizationRef, AttemptIssueSettlement,
    ExecutionFailure, ExecutionFailureInput, ExecutionFailureSite, QueryFailureReason,
    logical_port::{AttemptAuthorization, AttemptAuthorizationFailure},
};
use novarocks_execution_types::{
    AcquireParticipationAdmissionTicket, AdmissionEpochCapability, AdmissionTicketId,
    CodecOwnedContent, ConfidentialContent, ContentFingerprint, CredentialDomainId,
    CredentialEpoch, CredentialUpdate, EstablishParticipation, LeaseValidFor, OperationOutcome,
    ParticipationAdmissionTicketReceipt, ParticipationRef, SafeDetail, TaskOperationId,
    failure::FailureProjection,
};
use std::{num::NonZeroU64, sync::Arc, time::Duration};
pub(crate) fn at(ms: u64) -> MonotonicInstant {
    MonotonicInstant::from_origin(Duration::from_millis(ms))
}
pub(crate) fn operation(tag: u128) -> TaskOperationId {
    OperationIds::new(IdSeed::new(tag, 400)).issue()
}
pub(crate) fn participant(attempt: u64, backend: u128) -> ParticipationRef {
    ParticipationRef::new(
        activation(attempt).execution(),
        CoordinatorProcessId::try_from_bytes(operation(900).to_bytes()).unwrap(),
        if backend == 1 {
            root(attempt).worker_process_id()
        } else {
            WorkerProcessId::try_from_bytes(operation(1000 + backend).to_bytes()).unwrap()
        },
    )
}
pub(crate) fn roster(attempt: u64) -> Vec<ParticipationRef> {
    vec![participant(attempt, 1), participant(attempt, 2)]
}

pub(crate) struct Admission {
    pub request: AcquireParticipationAdmissionTicket,
    pub receipt: ParticipationAdmissionTicketReceipt,
}
pub(crate) fn admission(p: ParticipationRef, tag: u8, valid_ms: u64) -> Admission {
    let valid_for = LeaseValidFor::new(Duration::from_millis(valid_ms)).unwrap();
    Admission {
        request: AcquireParticipationAdmissionTicket::new(
            operation(2000 + u128::from(tag)),
            p,
            valid_for,
            AdmissionEpochCapability::try_from_bytes([tag; 16]).unwrap(),
        ),
        receipt: ParticipationAdmissionTicketReceipt::new(
            AdmissionTicketId::try_from_bytes([tag; 16]).unwrap(),
            p,
            valid_for,
        ),
    }
}
pub(crate) fn backend_failure(attempt: u64, text: &'static str) -> ExecutionFailure {
    ExecutionFailure::from_input(ExecutionFailureInput::new(
        QueryFailureReason::BackendLost.failure_fact(),
        SafeDetail::truncating(text),
        ExecutionFailureSite::Backend {
            process: root(attempt).worker_process_id(),
        },
    ))
}
#[derive(Debug)]
struct Metadata(ContentFingerprint);
impl CodecOwnedContent for Metadata {
    fn fingerprint(&self) -> ContentFingerprint {
        self.0
    }
    fn encoded_len(&self) -> usize {
        1
    }
}
struct Secret;
impl ConfidentialContent for Secret {
    fn encoded_len(&self) -> usize {
        1
    }
    fn matches(&self, other: &dyn ConfidentialContent) -> bool {
        other.encoded_len() == 1
    }
}
pub(crate) fn establish_request(
    p: ParticipationRef,
    receipt: ParticipationAdmissionTicketReceipt,
    tag: u8,
) -> AttemptAuthorization {
    let content = |offset| {
        Arc::new(Metadata(ContentFingerprint::from_bytes([tag + offset; 16])))
            as Arc<dyn CodecOwnedContent>
    };
    let original = EstablishParticipation::new(
        operation(3000 + u128::from(tag)),
        p,
        receipt.ticket_id(),
        content(0),
        content(1),
        content(2),
        CredentialUpdate::new(
            CredentialDomainId::new(u64::from(tag)),
            CredentialEpoch::new(1).unwrap(),
            Arc::new(Secret),
        ),
        LeaseValidFor::new(Duration::from_secs(1)).unwrap(),
        novarocks_execution_types::OperationIdentity::Background,
    );
    AttemptAuthorization::Establish {
        participation: p,
        operation_id: original.envelope().operation_id(),
        ticket_id: original.admission_ticket_id(),
        semantics: original.semantic_identity(),
    }
}
#[derive(Clone, Copy)]
pub(crate) struct Issued {
    pub activation: AttemptActivationIdentity,
    pub participation: ParticipationRef,
    pub authorization: AttemptAuthorizationRef,
    pub operation: TaskOperationId,
}
pub(crate) struct AttemptFixture {
    pub f: Fixture,
    next: u64,
}
impl AttemptFixture {
    pub(crate) fn new(output: LogicalOutputMode) -> Self {
        let mut original = start(output);
        original.first_attempt.participations = roster(1).into_boxed_slice();
        let mut result = Self::unstarted(original);
        result.f.begin();
        result
    }
    pub(crate) fn unstarted(original: LogicalStart) -> Self {
        Self {
            f: Fixture::with_start(original),
            next: 1000,
        }
    }
    pub(crate) fn send_port(&mut self, a: AttemptActivationIdentity, body: AttemptToLogicalBody) {
        self.next += 1;
        self.f
            .send(LogicalInput::AttemptPort(Box::new(AttemptToLogical {
                activation: a,
                action: AttemptActionId::new(NonZeroU64::new(self.next).unwrap()),
                body,
            })));
    }
    pub(crate) fn authorize(
        &mut self,
        a: AttemptActivationIdentity,
        request: AttemptAuthorization,
    ) -> Result<AttemptAuthorizationDecision, AttemptAuthorizationFailure> {
        self.next += 1;
        let token = AttemptRequestToken::new(NonZeroU64::new(self.next).unwrap());
        self.send_port(
            a,
            AttemptToLogicalBody::AuthorizationRequest { token, request },
        );
        let effect = self.f.take(|b| matches!(b, LogicalEffectBody::AttemptPort(p) if p.activation == a && matches!(p.body, LogicalToAttemptBody::AuthorizationReply { token: held, .. } if held == token)));
        let LogicalEffectBody::AttemptPort(p) = effect.body else {
            unreachable!()
        };
        let LogicalToAttemptBody::AuthorizationReply { decision, .. } = p.body else {
            unreachable!()
        };
        decision
    }
    pub(crate) fn grant(
        &mut self,
        a: AttemptActivationIdentity,
        p: ParticipationRef,
        tag: u8,
    ) -> Admission {
        let original = admission(p, tag, 1000);
        let AttemptAuthorizationDecision::AdmissionStarted(issue) = self
            .authorize(a, AttemptAuthorization::BeginAdmission(original.request))
            .unwrap()
        else {
            panic!("exact original admission reference required");
        };
        assert!(matches!(
            self.authorize(
                a,
                AttemptAuthorization::SettleAdmission {
                    issue,
                    participation: p,
                    operation_id: original.request.envelope().operation_id(),
                    outcome: Some(OperationOutcome::Accepted),
                    receipt: Some(original.receipt),
                    prior_transport_unknown: false
                }
            ),
            Ok(AttemptAuthorizationDecision::AdmissionGranted)
        ));
        original
    }
    pub(crate) fn issue(
        &mut self,
        a: AttemptActivationIdentity,
        p: ParticipationRef,
        grant: Admission,
        tag: u8,
    ) -> Issued {
        let request = establish_request(p, grant.receipt, tag);
        let AttemptAuthorization::Establish { operation_id, .. } = request else {
            unreachable!()
        };
        let AttemptAuthorizationDecision::EstablishAuthorized(authorization) =
            self.authorize(a, request).unwrap()
        else {
            panic!("original Establish authorization required");
        };
        Issued {
            activation: a,
            participation: p,
            authorization,
            operation: operation_id,
        }
    }
    pub(crate) fn settle(
        &mut self,
        issued: Issued,
        settlement: AttemptIssueSettlement,
    ) -> Result<(), ExecutionFailure> {
        self.next += 1;
        let token = AttemptRequestToken::new(NonZeroU64::new(self.next).unwrap());
        self.send_port(
            issued.activation,
            AttemptToLogicalBody::EstablishSettlement {
                token,
                authorization: issued.authorization,
                participation: issued.participation,
                operation_id: issued.operation,
                settlement,
            },
        );
        let effect = self.f.take(|b| matches!(b, LogicalEffectBody::AttemptPort(p) if p.activation == issued.activation && matches!(p.body, LogicalToAttemptBody::EstablishSettlementReply { token: held, .. } if held == token)));
        let LogicalEffectBody::AttemptPort(p) = effect.body else {
            unreachable!()
        };
        let LogicalToAttemptBody::EstablishSettlementReply { result, .. } = p.body else {
            unreachable!()
        };
        result
    }
    pub(crate) fn establish_initial(&mut self, settlement: AttemptIssueSettlement) -> Vec<Issued> {
        roster(1)
            .into_iter()
            .enumerate()
            .map(|(i, p)| {
                let tag = 10 + i as u8;
                let grant = self.grant(activation(1), p, tag);
                let issued = self.issue(activation(1), p, grant, tag);
                if matches!(
                    settlement,
                    AttemptIssueSettlement::TransportUnknown | AttemptIssueSettlement::Worker(_)
                ) {
                    self.settle(issued, AttemptIssueSettlement::TransportOwned)
                        .unwrap();
                }
                self.settle(issued, settlement).unwrap();
                issued
            })
            .collect()
    }
    pub(crate) fn fail(&mut self, a: AttemptActivationIdentity, failure: ExecutionFailure) {
        self.send_port(
            a,
            AttemptToLogicalBody::AttemptTerminal(AttemptTerminal::Failed(failure)),
        );
    }
    pub(crate) fn relay(&mut self, a: AttemptActivationIdentity, request: RelayRequest) {
        self.next += 1;
        self.f.send(LogicalInput::Relay {
            source: LogicalSourceId::new(NonZeroU64::new(a.generation()).unwrap()),
            token: LogicalRequestToken::new(NonZeroU64::new(self.next).unwrap()),
            activation: a,
            request,
        });
    }
}
