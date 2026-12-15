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

use super::super::support::*;
use crate::fixtures::attempt::*;
use novarocks_coordination_types::{
    AttemptIssueSettlement, QueryExecutionError, QueryFailureReason,
    logical_port::AttemptAuthorizationFailure,
};
fn with_running_obligation_held() -> (AttemptFixture, LogicalActionId) {
    let mut original = start(LogicalOutputMode::ResultStream);
    original.first_attempt.participations = roster(1).into_boxed_slice();
    let mut r = AttemptFixture::unstarted(original);
    r.f.send(LogicalInput::Started);
    let registration = r.f.take(|b| matches!(b, LogicalEffectBody::Governance(GovernanceEffect::RegisterObligation { activation: a,  }) if *a == activation(1)));
    let expose = r.f.take(|b| {
        matches!(
            b,
            LogicalEffectBody::Consumer(ConsumerEffect::ExposeOutput { .. })
        )
    });
    r.f.ack(
        expose.action,
        ActionResult::Consumer(ConsumerFact::OutputExposed),
    );
    let activate = r.f.take(|b| {
        matches!(
            b,
            LogicalEffectBody::Backend(BackendEffect::ActivateAttempt { .. })
        )
    });
    r.f.ack(
        activate.action,
        ActionResult::Backend(BackendFact::AttemptActivated {
            activation: activation(1),
            root: Some(root(1)),
        }),
    );
    let run = r.f.take(|b| {
        matches!(
            b,
            LogicalEffectBody::Backend(BackendEffect::RunAttempt { .. })
        )
    });
    r.f.run = Some(run.action);
    (r, registration.action)
}
fn one_bounded_turn(r: &mut AttemptFixture, input: LogicalInput, units: usize) {
    struct Limited(usize);
    impl StepBudget for Limited {
        fn charge(&mut self, n: usize) -> bool {
            if self.0 < n {
                false
            } else {
                self.0 -= n;
                true
            }
        }
    }
    #[derive(Default)]
    struct Collected(Vec<LogicalEffect>);
    impl EffectSink for Collected {
        fn emit(&mut self, effect: LogicalEffect) {
            self.0.push(effect);
        }
    }
    let mut out = Collected::default();
    r.f.core
        .handle(r.f.now, input, &mut Limited(units), &mut out)
        .unwrap();
    assert!(out.0.len() <= units);
    r.f.effects.extend(out.0);
    r.f.core.check_invariants().unwrap();
}
fn mandatory_failure() -> QueryExecutionError {
    novarocks_logical_execution::failure::query_failure(
        QueryFailureReason::PreparationProtocol,
        "original mandatory supervision operation failed",
    )
}
#[test]
fn mandatory_output_failure_discards_queued_activation_and_refuses_new_business_permissions() {
    use novarocks_coordination_types::{
        AttemptAuthorizationDecision, logical_port::AttemptAuthorization,
    };
    let mut original = start(LogicalOutputMode::ResultStream);
    original.first_attempt.participations = roster(1).into_boxed_slice();
    let mut r = AttemptFixture::unstarted(original);
    // Registration and mandatory output handoff consume the entire turn;
    // initial activation remains an unissued intent in the original outbox.
    one_bounded_turn(&mut r, LogicalInput::Started, 2);
    assert!(!r.f.effects.iter().any(|e| matches!(
        e.body,
        LogicalEffectBody::Backend(BackendEffect::ActivateAttempt { .. })
    )));
    let expose = r.f.take(|b| {
        matches!(
            b,
            LogicalEffectBody::Consumer(ConsumerEffect::ExposeOutput { .. })
        )
    });
    let error = mandatory_failure();
    r.f.ack(
        expose.action,
        ActionResult::Consumer(ConsumerFact::Failed(error.clone())),
    );
    assert_eq!(r.f.core.facts().supervision_failure(), Some(&error));
    assert_eq!(r.f.core.facts().conclusion(), None);
    assert!(r.f.core.facts().failure().is_none());
    assert!(!r.f.effects.iter().any(|e| matches!(
        e.body,
        LogicalEffectBody::Backend(
            BackendEffect::ActivateAttempt { .. } | BackendEffect::RunAttempt { .. }
        )
    )));
    assert!(!r.f.core.facts().attempt().authority_open);
    let grant = admission(participant(1, 1), 10, 1000);
    let Err(AttemptAuthorizationFailure::Rejected(refusal)) = r.authorize(
        activation(1),
        AttemptAuthorization::BeginAdmission(grant.request),
    ) else {
        panic!("supervision failure must close new admission authority");
    };
    assert_eq!(refusal.input().fact().reason().code(), 79);
    assert_eq!(
        refusal.input().detail().as_str(),
        "Establish issue authority was revoked before transport ownership"
    );
    for request in [
        RelayRequest::OpenDelivery {
            root: root(1),
            carrier: carrier(false),
        },
        RelayRequest::RequestVisibility,
        RelayRequest::EndConsumed {
            root: root(1),
            end: end(0, 0),
            accepted_packets: 0,
            delivered_through: None,
        },
    ] {
        r.relay(activation(1), request);
    }
    assert_eq!(r.f.effects.iter().filter(|e|matches!(&e.body,LogicalEffectBody::Relay(RelayEffect::Reply{response:RelayResponse::Rejected(original),..})if original==&error)).count(),3);
    let register = r.f.take(|b| {
        matches!(
            b,
            LogicalEffectBody::Governance(GovernanceEffect::RegisterObligation { .. })
        )
    });
    r.f.ack(
        register.action,
        ActionResult::Governance(GovernanceFact::ObligationRegistered {
            activation: activation(1),
        }),
    );
    assert_eq!(r.f.core.facts().conclusion(), None);
    assert!(r.f.core.facts().failure().is_none());
    assert_eq!(r.f.core.facts().supervision_failure(), Some(&error));
    assert_eq!(r.f.core.next_deadline(), None);
    assert!(!r.f.effects.iter().any(|e|matches!(&e.body,LogicalEffectBody::AttemptPort(p)if matches!(p.body,LogicalToAttemptBody::AuthorizationReply{decision:Ok(AttemptAuthorizationDecision::AdmissionStarted(_)|AttemptAuthorizationDecision::EstablishAuthorized(_)),..}))));
}
#[test]
fn supervision_failure_rejects_queued_permissions_but_keeps_original_settlements_and_exits() {
    use novarocks_coordination_types::{
        AttemptAuthorizationDecision,
        logical_port::{AttemptAuthorization, AttemptToLogical},
    };
    let (mut r, registration) = with_running_obligation_held();
    let original_admission = admission(participant(1, 1), 10, 1000);
    let AttemptAuthorizationDecision::AdmissionStarted(original_ref) = r
        .authorize(
            activation(1),
            AttemptAuthorization::BeginAdmission(original_admission.request),
        )
        .unwrap()
    else {
        panic!("original reference required");
    };
    let held = r.grant(activation(1), participant(1, 2), 11);
    let original_establish = r.issue(activation(1), participant(1, 2), held, 11);
    r.settle(original_establish, AttemptIssueSettlement::TransportOwned)
        .unwrap();
    let status = TaskStatus::try_new(
        root(1),
        TaskStatusVersion::new(3).unwrap(),
        TaskState::Running,
        None,
        TaskOutputFacts::new(false),
    )
    .unwrap();
    r.send_port(
        activation(1),
        AttemptToLogicalBody::RootStatus(Box::new(
            novarocks_coordination_types::AttemptRootProjection {
                status,
                failure: novarocks_coordination_types::AttemptRootFailure::None,
            },
        )),
    );
    r.relay(
        activation(1),
        RelayRequest::OpenDelivery {
            root: root(1),
            carrier: carrier(false),
        },
    );
    let schema = r.f.take(|b| {
        matches!(
            b,
            LogicalEffectBody::Consumer(ConsumerEffect::WriteSchema { .. })
        )
    });
    r.f.ack(
        schema.action,
        ActionResult::Consumer(ConsumerFact::SchemaWritten),
    );
    let token = AttemptRequestToken::new(std::num::NonZeroU64::new(880).unwrap());
    one_bounded_turn(
        &mut r,
        LogicalInput::AttemptPort(Box::new(AttemptToLogical {
            activation: activation(1),
            action: AttemptActionId::new(std::num::NonZeroU64::new(881).unwrap()),
            body: AttemptToLogicalBody::AuthorizationRequest {
                token,
                request: AttemptAuthorization::BeginAdmission(original_admission.request),
            },
        })),
        0,
    );
    let visibility_token = LogicalRequestToken::new(std::num::NonZeroU64::new(882).unwrap());
    one_bounded_turn(
        &mut r,
        LogicalInput::Relay {
            source: LogicalSourceId::new(std::num::NonZeroU64::new(883).unwrap()),
            token: visibility_token,
            activation: activation(1),
            request: RelayRequest::RequestVisibility,
        },
        0,
    );
    let error = mandatory_failure();
    r.f.ack(
        registration,
        ActionResult::Governance(GovernanceFact::Failed(error.clone())),
    );
    assert!(r.f.effects.iter().any(|e|matches!(&e.body,LogicalEffectBody::AttemptPort(message)if matches!(&message.body,LogicalToAttemptBody::AuthorizationReply{token:exact,decision:Err(AttemptAuthorizationFailure::Rejected(refusal))}if *exact==token&&refusal.input().fact().reason().code()==79))));
    assert!(r.f.effects.iter().any(|e|matches!(&e.body,LogicalEffectBody::Relay(RelayEffect::Reply{token:exact,response:RelayResponse::Rejected(original),..})if *exact==visibility_token&&original==&error)));
    assert!(!r.f.effects.iter().any(|e|matches!(&e.body,LogicalEffectBody::Relay(RelayEffect::Reply{token:exact,response:RelayResponse::VisibilityGranted,..})if *exact==visibility_token)));
    assert!(matches!(
        r.authorize(
            activation(1),
            AttemptAuthorization::SettleAdmission {
                issue: original_ref,
                participation: participant(1, 1),
                operation_id: original_admission.request.envelope().operation_id(),
                outcome: Some(OperationOutcome::Accepted),
                receipt: Some(original_admission.receipt),
                prior_transport_unknown: false
            }
        ),
        Ok(AttemptAuthorizationDecision::AdmissionGranted)
    ));
    r.settle(
        original_establish,
        AttemptIssueSettlement::Worker(OperationOutcome::Accepted),
    )
    .unwrap();
    let run = r.f.run.take().unwrap();
    r.f.ack(
        run,
        ActionResult::Backend(BackendFact::RunCompleted {
            activation: activation(1),
        }),
    );
    assert_eq!(r.f.core.facts().supervision_failure(), Some(&error));
    assert_eq!(r.f.core.facts().conclusion(), None);
    assert!(r.f.core.facts().failure().is_none());
    assert!(!r.f.core.facts().attempt().authority_open);
    assert_eq!(r.f.effects.iter().filter(|e|matches!(&e.body,LogicalEffectBody::SupervisionFailed(original)if original==&error)).count(),1);
}

use novarocks_execution_types::OperationOutcome;
