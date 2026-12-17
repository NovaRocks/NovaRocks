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

//! Exact residual assertions from the historical non-P13 component inventory.
//! Stateful cases exercise the public Core; no old reducer or permit is built.
use crate::fixtures::attempt::{AttemptFixture, backend_failure};
use crate::support::*;
use novarocks_coordination_types::AttemptIssueSettlement;
use novarocks_execution_types::OperationOutcome;
use std::num::NonZeroU64;
fn internal_decoded_nonempty() -> (AttemptFixture, InternalEndReceiptId) {
    let mut r = AttemptFixture::new(LogicalOutputMode::InternalResultStream);
    r.dispatch_initial(AttemptIssueSettlement::Worker(OperationOutcome::Accepted));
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
    r.f.internal(InternalRequest::RegisterSource {
        root: root(1),
        plan: PLAN,
        supervised_exit: true,
    });
    r.relay(
        activation(1),
        RelayRequest::OpenDelivery {
            root: root(1),
            carrier: carrier(true),
        },
    );
    assert!(r.f.effects.iter().any(|e| matches!(
        e.body,
        LogicalEffectBody::Relay(RelayEffect::Reply {
            response: RelayResponse::DeliveryGranted,
            ..
        })
    )));
    assert!(!r.f.effects.iter().any(|e| matches!(
        e.body,
        LogicalEffectBody::Consumer(ConsumerEffect::WriteSchema { .. })
    )));
    // Honest Internal delivery has no client visibility request per packet.
    // This nonempty summary is the original relay fact, not a physical payload.
    r.relay(
        activation(1),
        RelayRequest::EndConsumed {
            root: root(1),
            end: end(1, 27),
            accepted_packets: 1,
            delivered_through: Some(0),
        },
    );
    let receipt = InternalEndReceiptId(NonZeroU64::new(17).unwrap());
    let token = r.f.internal(InternalRequest::EndDecoded {
        receipt,
        end: end(1, 27),
    });
    assert!(r.f.effects.iter().any(|e| matches!(&e.body, LogicalEffectBody::Consumer(ConsumerEffect::InternalReply { token: actual, response: InternalResponse::Applied, .. }) if *actual == token)));
    assert!(!r.f.core.facts().output_visible());
    assert!(r.f.core.facts().ready_cut().is_none());
    assert_eq!(r.f.core.facts().conclusion(), None);
    (r, receipt)
}

#[test]
fn internal_nonempty_decoded_end_fails_before_ready_and_is_final_after_its_cut() {
    let (mut r, _) = internal_decoded_nonempty();
    let first = backend_failure(1, "original failure after nonempty Internal EndDecoded");
    r.fail(activation(1), first.clone());
    assert_eq!(r.f.core.facts().failure(), Some(first.error()));
    assert!(!r.f.core.facts().output_visible());
    assert!(r.f.core.facts().ready_cut().is_none());
    assert_eq!(
        r.f.core.facts().attempt().accepted_failure,
        Some(first.input())
    );
    assert_eq!(
        r.f.core.facts().conclusion(),
        Some(LogicalConclusion::Failed)
    );
    assert!(!r.f.core.facts().output_visible());

    let (mut accepted, receipt) = internal_decoded_nonempty();
    accepted.f.finished_root();
    accepted.f.internal(InternalRequest::AcceptReady {
        root: root(1),
        plan: PLAN,
        receipt,
        end: end(1, 27),
    });
    accepted.f.seal();
    assert_eq!(
        accepted.f.core.facts().conclusion(),
        Some(LogicalConclusion::ComputationReady)
    );
    assert!(accepted.f.core.facts().output_visible());
    let cut = accepted.f.core.facts().ready_cut().unwrap();
    assert_eq!(cut.end, end(1, 27));
    accepted.fail(
        activation(1),
        backend_failure(1, "late original failure after accepted Internal Ready"),
    );
    assert_eq!(
        accepted.f.core.facts().conclusion(),
        Some(LogicalConclusion::ComputationReady)
    );
    assert_eq!(accepted.f.core.facts().ready_cut(), Some(cut));
}
