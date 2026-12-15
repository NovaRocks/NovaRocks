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

use crate::fixtures::attempt::*;
use crate::support::*;
use novarocks_coordination_types::{
    AttemptIssueSettlement, AttemptRootFailure, AttemptRootProjection, QueryFailureReason,
};
use std::num::NonZeroU64;

fn internal(
    r: &mut AttemptFixture,
    a: AttemptActivationIdentity,
    source: u64,
    id: u64,
    request: InternalRequest,
) -> LogicalRequestToken {
    let token = LogicalRequestToken::new(NonZeroU64::new(id).unwrap());
    r.f.send(LogicalInput::Internal {
        source: LogicalSourceId::new(NonZeroU64::new(source).unwrap()),
        token,
        activation: a,
        request,
    });
    token
}
fn rejected(r: &AttemptFixture, token: LogicalRequestToken) -> bool {
    r.f.effects.iter().any(|e| {
        matches!(
            &e.body, LogicalEffectBody::Consumer(ConsumerEffect::InternalReply {
                token: held, response: InternalResponse::Rejected(_), ..
            }) if *held == token
        )
    })
}
#[test]

fn failure_after_consumed_end_rejects_pending_ready_once_and_retains_late_exit() {
    let mut r = AttemptFixture::new(LogicalOutputMode::InternalResultStream);
    r.establish_initial(AttemptIssueSettlement::TransportUnknown);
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
        AttemptToLogicalBody::RootStatus(Box::new(AttemptRootProjection {
            status,
            failure: AttemptRootFailure::None,
        })),
    );
    internal(
        &mut r,
        activation(1),
        201,
        1001,
        InternalRequest::RegisterSource {
            root: root(1),
            plan: PLAN,
            supervised_exit: true,
        },
    );
    r.relay(
        activation(1),
        RelayRequest::OpenDelivery {
            root: root(1),
            carrier: carrier(true),
        },
    );
    // The data owner consumed this exact original End, but has not supplied
    // EndDecoded or a Ready proposal. Actual End Drop/Join belongs to P14.
    r.relay(
        activation(1),
        RelayRequest::EndConsumed {
            root: root(1),
            end: end(0, 27),
            accepted_packets: 0,
            delivered_through: None,
        },
    );
    assert_eq!(r.f.core.facts().conclusion(), None);
    assert!(r.f.core.facts().ready_cut().is_none());
    assert!(!r.f.core.facts().output_visible());

    let receipt = InternalEndReceiptId(NonZeroU64::MIN);
    internal(
        &mut r,
        activation(1),
        201,
        1010,
        InternalRequest::EndDecoded {
            receipt,
            end: end(0, 27),
        },
    );
    let pending = internal(
        &mut r,
        activation(1),
        201,
        1011,
        InternalRequest::AcceptReady {
            receipt,
            root: root(1),
            plan: PLAN,
            end: end(0, 27),
        },
    );
    assert!(!rejected(&r, pending));
    let first = backend_failure(1, "original A failure after deferred internal End");
    r.fail(activation(1), first.clone());
    let old_error = novarocks_logical_execution::failure::query_failure(
        QueryFailureReason::InternalConsumerPanicked,
        "old A consumer finally returned its own original error",
    );
    let old_exit = internal(
        &mut r,
        activation(1),
        201,
        1003,
        InternalRequest::ExitObserved {
            outcome: Some(Err(old_error)),
        },
    );
    let old_decoded = internal(
        &mut r,
        activation(1),
        201,
        1004,
        InternalRequest::EndDecoded {
            receipt: InternalEndReceiptId(NonZeroU64::MIN),
            end: end(0, 27),
        },
    );

    assert!(r.f.effects.iter().any(|e| matches!(&e.body,LogicalEffectBody::Consumer(ConsumerEffect::InternalReply{token,response:InternalResponse::Applied,..}) if *token == old_decoded)));
    assert!(!rejected(&r, old_exit));
    assert!(r.f.core.facts().original_internal_consumer_exited());
    assert_eq!(
        r.f.core.facts().conclusion(),
        Some(LogicalConclusion::Failed)
    );
    assert_eq!(r.f.core.facts().failure(), Some(first.error()));
    assert!(r.f.core.facts().ready_cut().is_none());
    assert_eq!(r.f.effects.iter().filter(|e|matches!(&e.body,LogicalEffectBody::Consumer(ConsumerEffect::InternalReply{token,response:InternalResponse::Rejected(_),..})if *token==pending)).count(),1);
}
