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
    assert_eq!(r.f.core.facts().conclusion(), None);
    let enqueue = r.f.end_slot_ready();
    r.f.hand_off_end(enqueue);
    assert_eq!(
        r.f.core.facts().conclusion(),
        Some(LogicalConclusion::Succeeded)
    );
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
fn mandatory_failure() -> novarocks_coordination_types::QueryExecutionError {
    novarocks_logical_execution::failure::query_failure(
        novarocks_coordination_types::QueryFailureReason::PreparationProtocol,
        "original mandatory supervision operation failed",
    )
}
#[test]
fn a_supervision_failure_withholds_only_an_end_that_was_not_handed_off() {
    for handed_off in [false, true] {
        let mut f = Fixture::new(LogicalOutputMode::ResultStream);
        let expose = f.begin_unexposed().unwrap();
        f.port(AttemptToLogicalBody::HeadersReady);
        f.finished_root();
        f.open(false);
        f.relay(RelayRequest::EndConsumed {
            root: root(1),
            end: end(0, 0),
            accepted_packets: 0,
            delivered_through: None,
        });
        f.seal();
        let enqueue = f.end_slot_ready();
        if handed_off {
            f.hand_off_end(enqueue);
        }
        let error = mandatory_failure();
        f.ack(
            expose,
            ActionResult::Consumer(ConsumerFact::Failed(error.clone())),
        );
        assert!(!f.core.end_deliverable(activation(1)));
        f.ack(
            enqueue,
            ActionResult::Consumer(if handed_off {
                ConsumerFact::EndSettled
            } else {
                ConsumerFact::EndWithheld
            }),
        );
        assert_eq!(
            f.core.facts().conclusion(),
            handed_off.then_some(LogicalConclusion::Succeeded)
        );
        assert!(f.core.facts().failure().is_none());
        assert_eq!(f.core.facts().supervision_failure(), Some(&error));
        assert!(!f.effects.iter().any(|e| matches!(
            e.body,
            LogicalEffectBody::Consumer(ConsumerEffect::PublishFailure(_))
        )));
    }
}
