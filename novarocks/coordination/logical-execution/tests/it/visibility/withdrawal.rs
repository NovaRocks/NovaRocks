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
fn stream() -> AttemptFixture {
    AttemptFixture::new(LogicalOutputMode::ResultStream)
}
fn end_and_seal_request(r: &mut AttemptFixture) {
    r.f.finished_root();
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
    r.relay(
        activation(1),
        RelayRequest::EndConsumed {
            root: root(1),
            end: end(0, 0),
            accepted_packets: 0,
            delivered_through: None,
        },
    );
    let seal = r.f.take(|b| {
        matches!(
            b, LogicalEffectBody::AttemptPort(p)
                if matches!(p.body, LogicalToAttemptBody::SealRequest)
        )
    });
    let LogicalEffectBody::AttemptPort(seal) = seal.body else {
        unreachable!()
    };
    let LogicalToAttemptBody::SealRequest = seal.body else {
        unreachable!()
    };
}
fn no_end(r: &AttemptFixture) {
    assert!(!r.f.effects.iter().any(|e| matches!(
        e.body,
        LogicalEffectBody::Consumer(
            ConsumerEffect::ReserveEndSlot { .. } | ConsumerEffect::EnqueueEnd { .. }
        )
    )));
}
fn commit_end(r: &mut AttemptFixture) {
    let slot = r.f.take(|b| {
        matches!(
            b,
            LogicalEffectBody::Consumer(ConsumerEffect::ReserveEndSlot { .. })
        )
    });
    assert_eq!(r.f.core.facts().conclusion(), None);
    r.f.ack(
        slot.action,
        ActionResult::Consumer(ConsumerFact::EndSlotReady),
    );
    assert_eq!(
        r.f.core.facts().conclusion(),
        Some(LogicalConclusion::Succeeded)
    );
    assert!(r.f.effects.iter().any(|e| matches!(
        e.body,
        LogicalEffectBody::Consumer(ConsumerEffect::EnqueueEnd { .. })
    )));
    assert!(!r.f.core.facts().protocol_join_ready());
}

#[test]
fn eof_and_success_seal_still_wait_for_the_original_required_header_receipt() {
    let mut r = stream();
    end_and_seal_request(&mut r);
    r.send_port(
        activation(1),
        AttemptToLogicalBody::SealResult { result: Ok(()) },
    );
    assert_eq!(r.f.core.facts().conclusion(), None);
    no_end(&r);
    r.f.port(AttemptToLogicalBody::HeadersReady);
    commit_end(&mut r);
}

#[test]
fn late_refusal_for_withdrawn_peer_cannot_hide_an_original_protocol_fault() {
    for fail in [true, false] {
        let mut r = stream();
        r.f.port(AttemptToLogicalBody::HeadersReady);
        end_and_seal_request(&mut r);
        r.f.port(AttemptToLogicalBody::SealResult { result: Ok(()) });
        if fail {
            let failure = backend_failure(1, "original protocol error");
            r.fail(activation(1), failure.clone());
            assert_eq!(r.f.core.facts().failure(), Some(failure.error()));
            assert!(!r.f.effects.iter().any(|e| matches!(
                e.body,
                LogicalEffectBody::Consumer(ConsumerEffect::EnqueueEnd { .. })
            )));
        } else {
            commit_end(&mut r);
        }
    }
}
fn published_result_errors(
    r: &AttemptFixture,
) -> Vec<novarocks_coordination_types::QueryExecutionError> {
    r.f.effects
        .iter()
        .filter_map(|effect| match &effect.body {
            LogicalEffectBody::Consumer(ConsumerEffect::PublishFailure(error)) => {
                Some(error.clone())
            }
            _ => None,
        })
        .collect()
}
fn mandatory_failure() -> novarocks_coordination_types::QueryExecutionError {
    novarocks_logical_execution::failure::query_failure(
        novarocks_coordination_types::QueryFailureReason::PreparationProtocol,
        "original mandatory supervision operation failed",
    )
}
#[test]
fn supervision_failure_after_committed_success_keeps_the_original_queued_end_obligation() {
    let mut r = AttemptFixture::new(LogicalOutputMode::ResultStream);
    r.f.port(AttemptToLogicalBody::HeadersReady);
    let status = TaskStatus::try_new(
        root(1),
        TaskStatusVersion::new(6).unwrap(),
        TaskState::Finished,
        None,
        TaskOutputFacts::new(true),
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
    r.relay(
        activation(1),
        RelayRequest::EndConsumed {
            root: root(1),
            end: end(0, 0),
            accepted_packets: 0,
            delivered_through: None,
        },
    );
    let seal=r.f.take(|b|matches!(b,LogicalEffectBody::AttemptPort(message)if matches!(message.body,LogicalToAttemptBody::SealRequest)));
    let LogicalEffectBody::AttemptPort(message) = seal.body else {
        unreachable!()
    };
    let LogicalToAttemptBody::SealRequest = message.body else {
        unreachable!()
    };
    r.send_port(
        activation(1),
        AttemptToLogicalBody::SealResult { result: Ok(()) },
    );
    let slot = r.f.take(|b| {
        matches!(
            b,
            LogicalEffectBody::Consumer(ConsumerEffect::ReserveEndSlot { .. })
        )
    });
    r.f.result(
        slot.action,
        ActionResult::Consumer(ConsumerFact::EndSlotReady),
    );
    assert_eq!(
        r.f.core.facts().conclusion(),
        Some(LogicalConclusion::Succeeded)
    );
    let record = r.f.take(|b| {
        matches!(
            b,
            LogicalEffectBody::Backend(BackendEffect::RecordStreamingSuccess { .. })
        )
    });
    let error = mandatory_failure();
    r.f.ack(
        record.action,
        ActionResult::Backend(BackendFact::Failed {
            execution: activation(1).execution(),
            failure: FailureReport {
                error: error.clone(),
                original_attempt_failure: None,
            },
        }),
    );
    let enqueue=r.f.take(|b|matches!(b,LogicalEffectBody::Consumer(ConsumerEffect::EnqueueEnd{activation:a})if *a==activation(1)));
    r.f.ack(
        enqueue.action,
        ActionResult::Consumer(ConsumerFact::EndSettled),
    );
    r.f.exit(slot.action);
    assert_eq!(
        r.f.core.facts().conclusion(),
        Some(LogicalConclusion::Succeeded)
    );
    assert!(r.f.core.facts().failure().is_none());
    assert_eq!(r.f.core.facts().supervision_failure(), Some(&error));
    assert!(published_result_errors(&r).is_empty());
    assert!(!r.f.effects.iter().any(|e| matches!(
        e.body,
        LogicalEffectBody::Consumer(ConsumerEffect::EnqueueEnd { .. })
    )));
}
