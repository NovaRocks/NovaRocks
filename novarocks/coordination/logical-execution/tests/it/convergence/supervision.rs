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
};
fn activated_with_registration_and_output_pending()
-> (AttemptFixture, LogicalActionId, LogicalActionId) {
    let mut original = start(LogicalOutputMode::ResultStream);
    original.first_attempt.node_executions = roster(1).into_boxed_slice();
    let mut r = AttemptFixture::unstarted(original);
    r.f.send(LogicalInput::Started);
    let registration = r.f.take(|b| matches!(b, LogicalEffectBody::Governance(GovernanceEffect::RegisterObligation { activation: a,  }) if *a == activation(1)));
    let expose = r.f.take(|b| {
        matches!(
            b,
            LogicalEffectBody::Consumer(ConsumerEffect::ExposeOutput { .. })
        )
    });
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
    (r, registration.action, expose.action)
}
fn mandatory_failure() -> QueryExecutionError {
    novarocks_logical_execution::failure::query_failure(
        QueryFailureReason::PreparationProtocol,
        "original mandatory supervision operation failed",
    )
}
#[test]
fn mandatory_output_failure_refuses_new_business_permissions() {
    let mut original = start(LogicalOutputMode::ResultStream);
    original.first_attempt.node_executions = roster(1).into_boxed_slice();
    let mut r = AttemptFixture::unstarted(original);
    r.f.send(LogicalInput::Started);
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
        LogicalEffectBody::Backend(BackendEffect::RunAttempt { .. })
    )));
    assert!(!r.f.core.facts().attempt().authority_open);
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
}
#[test]
fn supervision_failure_rejects_new_permissions_but_keeps_original_settlements_and_exits() {
    let (mut r, registration, expose) = activated_with_registration_and_output_pending();
    r.f.ack(
        registration,
        ActionResult::Governance(GovernanceFact::ObligationRegistered {
            activation: activation(1),
        }),
    );
    let run = r.f.take(|b| {
        matches!(
            b,
            LogicalEffectBody::Backend(BackendEffect::RunAttempt { .. })
        )
    });
    r.f.run = Some(run.action);
    let original_header = r.issue(activation(1), participant(1, 2), 11);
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
    let error = mandatory_failure();
    r.f.ack(
        expose,
        ActionResult::Consumer(ConsumerFact::Failed(error.clone())),
    );
    r.relay(activation(1), RelayRequest::RequestVisibility);
    assert!(r.f.effects.iter().any(|e| matches!(&e.body,LogicalEffectBody::Relay(RelayEffect::Reply{response:RelayResponse::Rejected(original),..}) if original==&error)));
    r.settle(
        original_header,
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

#[test]
fn cancellation_after_mandatory_failure_keeps_the_same_supervision_owner() {
    let (mut r, registration, expose) = activated_with_registration_and_output_pending();
    r.f.ack(expose, ActionResult::Consumer(ConsumerFact::OutputExposed));
    let error = mandatory_failure();
    r.f.ack(
        registration,
        ActionResult::Governance(GovernanceFact::Failed(error.clone())),
    );
    assert_eq!(r.f.core.facts().supervision_failure(), Some(&error));
    r.f.send(LogicalInput::Cancelled(
        novarocks_logical_execution::cancel::LogicalCancellationReason::ClientCancelRequested,
    ));
    assert_eq!(r.f.core.facts().supervision_failure(), Some(&error));
    assert_eq!(
        r.f.core.facts().conclusion(),
        Some(LogicalConclusion::Cancelled)
    );
    assert!(!r.f.core.facts().attempt().authority_open);
    assert_eq!(
        r.f.effects
            .iter()
            .filter(|e| matches!(e.body, LogicalEffectBody::SupervisionFailed(_)))
            .count(),
        1
    );
}
