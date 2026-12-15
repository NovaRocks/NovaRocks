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

//! Original fan-in uses the same fixed prepaid mailbox geometry.
use super::progress::{assert_actual_exit, completed, finish_with_history, until};
use crate::fixtures::{AttemptCase, AttemptScript, CoordinatorFixture, LogicalCase, LogicalScript};
use novarocks_coordination_types::{
    AttemptAuthorizationDecision, AttemptConvergenceClosure, AttemptIssueSettlement,
    AttemptParticipationConvergence, AttemptRequestToken, ExecutionFailure, ExecutionFailureInput,
    ExecutionFailureSite, IdSeed, OperationIds, QueryFailureReason,
    logical_port::{
        AttemptAuthorization, AttemptTerminal, AttemptToLogicalBody, LogicalToAttemptBody,
    },
};
use novarocks_execution_types::{
    AcquireParticipationAdmissionTicket, AdmissionEpochCapability, AdmissionTicketId,
    CodecOwnedContent, ConfidentialContent, ContentFingerprint, CredentialDomainId,
    CredentialEpoch, CredentialUpdate, EstablishParticipation, LeaseValidFor, OperationOutcome,
    ParticipationAdmissionTicketReceipt, ParticipationRef, SafeDetail, TaskOperationId,
    failure::FailureProjection,
};
use novarocks_logical_execution::effect::{BackendEffect, ConsumerEffect, LogicalEffectBody};
use novarocks_query::coordination::executor::GovernanceObligationState;
use std::{num::NonZeroU64, sync::Arc, time::Duration};

fn original_failure(participation: ParticipationRef, detail: &'static str) -> ExecutionFailure {
    ExecutionFailure::from_input(ExecutionFailureInput::new(
        QueryFailureReason::BackendLost.failure_fact(),
        SafeDetail::truncating(detail),
        ExecutionFailureSite::Backend {
            process: participation.worker_process_id(),
        },
    ))
}
fn remote_positive(roster: &[ParticipationRef], established: bool) -> AttemptToLogicalBody {
    AttemptToLogicalBody::ConvergenceProgress {
        local_exited: false,
        closure: Some(Arc::new(AttemptConvergenceClosure::Evidence(
            roster
                .iter()
                .copied()
                .map(|p| {
                    (
                        p,
                        if established {
                            AttemptParticipationConvergence::WorkerStoppedAndParticipationFenced
                        } else {
                            AttemptParticipationConvergence::NeverEstablished
                        },
                    )
                })
                .collect(),
        ))),
        lifecycle_runtime_filters: None,
    }
}
async fn settle_script_attempt(
    fixture: &mut CoordinatorFixture,
    logical: &LogicalCase,
    attempt: &AttemptCase,
    roster: &[ParticipationRef],
    established: bool,
) {
    // The script models the remote Worker closure separately from the local
    // attempt lifetime. Neither this Evidence nor RunCompleted is local exit.
    let remote = attempt.script.enqueue(remote_positive(roster, established));
    logical.script.run.open();
    let remote_settled = until(fixture, logical, |actual| {
        let original = actual
            .governor
            .iter()
            .filter(|row| row.activation == attempt.activation)
            .collect::<Vec<_>>();
        attempt.script.published().contains(&remote)
            && !original.is_empty()
            && original
                .iter()
                .all(|row| row.state == GovernanceObligationState::Resolved)
            && actual.cleanup.iter().any(|effect| {
                matches!(effect,
                BackendEffect::FinishResources { activation } if *activation == attempt.activation)
            })
    })
    .await;
    assert!(!remote_settled.effects.iter().any(|effect| matches!(effect,
        LogicalEffectBody::AttemptLifecycleDiagnostic(diagnostic) if diagnostic.activation == attempt.activation)),
        "remote closure and the original Run completion must not manufacture the independent local exit");
    // This is an explicit fact from the approved AP backend model after its
    // scripted local work settles. It is not inferred from Scope closure or
    // from the Backend Run result; actual AP HostExit is checked after finish.
    let local = attempt
        .script
        .enqueue(AttemptToLogicalBody::ConvergenceProgress {
            local_exited: true,
            closure: None,
            lifecycle_runtime_filters: None,
        });
    until(fixture, logical, |actual| attempt.script.published().contains(&local)
        && actual.effects.iter().any(|effect| matches!(effect,
            LogicalEffectBody::AttemptLifecycleDiagnostic(diagnostic) if diagnostic.activation == attempt.activation))).await;
}

fn token(n: u64) -> AttemptRequestToken {
    AttemptRequestToken::new(NonZeroU64::new(n).unwrap())
}
fn operation(tag: u128) -> TaskOperationId {
    OperationIds::new(IdSeed::new(tag, 701)).issue()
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
fn original_establish(
    participation: ParticipationRef,
    receipt: ParticipationAdmissionTicketReceipt,
    tag: u8,
) -> AttemptAuthorization {
    let content = |offset| {
        Arc::new(Metadata(ContentFingerprint::from_bytes([tag + offset; 16])))
            as Arc<dyn CodecOwnedContent>
    };
    let original = EstablishParticipation::new(
        operation(9000 + u128::from(tag)),
        participation,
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
        novarocks_connector_types::testkit::statement_operation_identity(),
    );
    AttemptAuthorization::Establish {
        participation,
        operation_id: original.envelope().operation_id(),
        ticket_id: original.admission_ticket_id(),
        semantics: original.semantic_identity(),
    }
}
async fn establish_all(
    fixture: &mut CoordinatorFixture,
    logical: &LogicalCase,
    attempt: &AttemptCase,
    roster: &[ParticipationRef],
) {
    for (index, participation) in roster.iter().copied().enumerate() {
        let tag = 40 + u8::try_from(index).unwrap();
        let ttl = LeaseValidFor::new(Duration::from_secs(10)).unwrap();
        let request = AcquireParticipationAdmissionTicket::new(
            operation(6000 + index as u128),
            participation,
            ttl,
            AdmissionEpochCapability::try_from_bytes([tag; 16]).unwrap(),
        );
        let receipt = ParticipationAdmissionTicketReceipt::new(
            AdmissionTicketId::try_from_bytes([tag; 16]).unwrap(),
            participation,
            ttl,
        );
        let ask = token(6000 + index as u64 * 2);
        attempt
            .script
            .enqueue(AttemptToLogicalBody::AuthorizationRequest {
                token: ask,
                request: AttemptAuthorization::BeginAdmission(request),
            });
        until(fixture,logical,|_| attempt.script.received().iter().any(|m|matches!(m.body,LogicalToAttemptBody::AuthorizationReply{token,..}if token==ask))).await;
        let issue = attempt
            .script
            .received()
            .iter()
            .find_map(|m| match m.body {
                LogicalToAttemptBody::AuthorizationReply {
                    token,
                    decision: Ok(AttemptAuthorizationDecision::AdmissionStarted(issue)),
                } if token == ask => Some(issue),
                _ => None,
            })
            .expect("original admission request");
        let settle = token(6001 + index as u64 * 2);
        attempt
            .script
            .enqueue(AttemptToLogicalBody::AuthorizationRequest {
                token: settle,
                request: AttemptAuthorization::SettleAdmission {
                    issue,
                    participation,
                    operation_id: request.envelope().operation_id(),
                    outcome: Some(OperationOutcome::Accepted),
                    receipt: Some(receipt),
                    prior_transport_unknown: false,
                },
            });
        until(fixture,logical,|_| attempt.script.received().iter().any(|m|matches!(m.body,LogicalToAttemptBody::AuthorizationReply{token,decision:Ok(AttemptAuthorizationDecision::AdmissionGranted)} if token==settle))).await;
        let request = original_establish(participation, receipt, tag);
        let AttemptAuthorization::Establish { operation_id, .. } = request else {
            unreachable!()
        };
        let asked = token(9000 + index as u64 * 3);
        attempt
            .script
            .enqueue(AttemptToLogicalBody::AuthorizationRequest {
                token: asked,
                request,
            });
        until(fixture, logical, |_| attempt.script.received().iter().any(|message|
            matches!(message.body, LogicalToAttemptBody::AuthorizationReply { token: actual, .. } if actual == asked))).await;
        let authorization = attempt
            .script
            .received()
            .into_iter()
            .find_map(|message| match message.body {
                LogicalToAttemptBody::AuthorizationReply {
                    token: actual,
                    decision: Ok(AttemptAuthorizationDecision::EstablishAuthorized(authorization)),
                } if actual == asked => Some(authorization),
                _ => None,
            })
            .expect("the exact admission ticket must authorize its own participation");
        for (offset, settlement) in [
            (1, AttemptIssueSettlement::TransportOwned),
            (
                2,
                AttemptIssueSettlement::Worker(OperationOutcome::Accepted),
            ),
        ] {
            let asked = token(9000 + index as u64 * 3 + offset);
            attempt
                .script
                .enqueue(AttemptToLogicalBody::EstablishSettlement {
                    token: asked,
                    authorization,
                    participation,
                    operation_id,
                    settlement,
                });
            until(fixture, logical, |_| attempt.script.received().iter().any(|message|
                matches!(message.body, LogicalToAttemptBody::EstablishSettlementReply { token: actual, .. } if actual == asked))).await;
            assert!(attempt.script.received().iter().any(|message| matches!(&message.body,
                LogicalToAttemptBody::EstablishSettlementReply { token: actual, authorization: exact, result: Ok(()) }
                if *actual == asked && *exact == authorization)),
                "each original authorization has its own successful exact settlement reply");
        }
    }
}

#[tokio::test]
async fn original_roster_admits_and_establishes_every_member_before_success() {
    let mut fixture = CoordinatorFixture::new();
    let script = LogicalScript::default();
    let start = LogicalScript::start(8301, 3);
    let activation = start.first_attempt.activation;
    let logical = fixture.install_logical(start, script);
    let current = fixture
        .activate_attempt(
            &logical,
            logical.start.first_attempt.activation,
            AttemptScript::default(),
        )
        .await;
    let roster = &logical.start.first_attempt.participations;
    establish_all(&mut fixture, &logical, &current, roster).await;
    current
        .script
        .enqueue(AttemptToLogicalBody::AttemptTerminal(
            AttemptTerminal::Completed,
        ));
    logical.script.run.open();
    let actual = until(&mut fixture, &logical, completed).await;
    assert!(!actual.failed);
    assert_eq!(
        actual
            .effects
            .iter()
            .filter(|effect| matches!(
                effect,
                LogicalEffectBody::Consumer(ConsumerEffect::PublishCompletion)
            ))
            .count(),
        1
    );
    assert!(!actual.effects.iter().any(|effect| matches!(
        effect,
        LogicalEffectBody::Consumer(ConsumerEffect::PublishFailure(_))
    )));
    assert!(
        current
            .script
            .received()
            .iter()
            .all(|message| message.activation == activation)
    );
    settle_script_attempt(&mut fixture, &logical, &current, roster, true).await;
    let history = finish_with_history(&mut fixture).await;
    assert_actual_exit(&fixture, &logical, &current, &history);
}

#[tokio::test]
async fn fixed_logical_mailbox_capacity_is_independent_of_the_initial_participation_fan_in() {
    let mut fixture = CoordinatorFixture::new();
    let first_start = LogicalScript::start(8302, 1);
    let larger_start = LogicalScript::start(8303, 4);
    let first = fixture.install_logical(first_start, LogicalScript::default());
    let larger = fixture.install_logical(larger_start, LogicalScript::default());
    let first_attempt = fixture
        .activate_attempt(
            &first,
            first.start.first_attempt.activation,
            AttemptScript::default(),
        )
        .await;
    let larger_attempt = fixture
        .activate_attempt(
            &larger,
            larger.start.first_attempt.activation,
            AttemptScript::default(),
        )
        .await;
    assert_eq!(
        fixture.observe(&first).geometry_mailbox,
        fixture.observe(&larger).geometry_mailbox
    );
    for (logical, attempt) in [(&first, &first_attempt), (&larger, &larger_attempt)] {
        let roster = &logical.start.first_attempt.participations;
        let failure = original_failure(roster[0], "original fixture failure");
        let terminal = attempt
            .script
            .enqueue(AttemptToLogicalBody::AttemptTerminal(
                AttemptTerminal::Failed(failure.clone()),
            ));
        let accepted = until(&mut fixture, logical, |actual| {
            attempt.script.published().contains(&terminal)
                && actual.effects.iter().any(|effect| {
                    matches!(effect,
                LogicalEffectBody::Consumer(ConsumerEffect::PublishFailure(error))
                if error.execution_failure() == Some(failure.input()))
                })
        })
        .await;
        assert!(
            !accepted.failed,
            "an original business failure is not a Core infrastructure failure"
        );
        assert!(!accepted.effects.iter().any(|effect| matches!(
            effect,
            LogicalEffectBody::Consumer(ConsumerEffect::PublishCompletion)
        )));
        settle_script_attempt(&mut fixture, logical, attempt, roster, false).await;
    }
    let history = finish_with_history(&mut fixture).await;
    assert_actual_exit(&fixture, &first, &first_attempt, &history);
    assert_actual_exit(&fixture, &larger, &larger_attempt, &history);
}
