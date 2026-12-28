// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

//! Inspect the original generation's open timestamp, rejection source and budget.

use super::fixtures::{Backend, node, policy, request};
use novarocks_attempt::{
    input::{ObservationEvent, ObservationFailureKind},
    observation::{
        controller::{ObservationDisposition, SubscriptionDirective, SubscriptionStatus},
        opening::COVERED_OPENING_BUDGET,
    },
};
use novarocks_coordination_types::MonotonicInstant;
use novarocks_coordinator_rpc::transport::ChannelAcquisitionError;
use novarocks_rpc_codec::TransportBudget;
use std::{error::Error, time::Duration};
use tokio::time::timeout;

#[tokio::test]
async fn stalled_opening_counts_from_first_poll_and_stops_at_the_original_deadline() {
    let mut b = Backend::start(node(), TransportBudget::DEFAULT).await;
    b.peer.expect_covered_opening_blackhole();
    let (key, reading) = b.prepare(&request(b.node, 3));
    let mut policy = policy(key);
    let observe = async {
        let f = &mut b.capture;
        f.clock.advance(Duration::from_secs(7));
        let phase = f.phase(key).await;
        assert_eq!(
            phase.opening_started_at.since_origin(),
            Duration::from_secs(7)
        );
        assert_eq!(phase.opened_at, None);
        policy.observe_phase(phase).unwrap();
        while b.peer.subscription_requests().is_empty() {
            tokio::task::yield_now().await;
        }
        let deadline = phase
            .opening_started_at
            .saturating_add(COVERED_OPENING_BUDGET);
        assert_eq!(policy.next_deadline(phase.opening_started_at), None);
        f.clock.advance(COVERED_OPENING_BUDGET);
        let novarocks_coordination::subscription::read_record::FrameContent::Observation {
            observation,
            original: Some(original),
            permit: None,
        } = f.frame(key).await
        else {
            panic!("expected opening timeout")
        };
        assert_eq!(observation.opening.opened_at, None);
        assert_eq!(observation.received_at, deadline);
        assert_eq!(
            original
                .source()
                .unwrap()
                .downcast_ref::<tonic::Status>()
                .unwrap()
                .code(),
            tonic::Code::DeadlineExceeded
        );
        policy.observe(observation).unwrap();
        assert!(matches!(
            policy.status(),
            SubscriptionStatus::Backoff { .. }
        ));
        assert_eq!(
            policy.drive(deadline, key.generation).unwrap(),
            Some(SubscriptionDirective::Close {
                generation: key.generation
            })
        );
        f.reception.close(key);
    };
    timeout(COVERED_OPENING_BUDGET + Duration::from_secs(3), async {
        tokio::join!(biased; observe, reading)
    })
    .await
    .unwrap();
    assert_eq!(b.peer.subscription_requests().len(), 1);
    assert!(b.capture.events.is_empty());
    b.exit(key);
    policy.observe_actual_exit(key.generation).unwrap();
    b.finish().await;
}

#[tokio::test]
async fn stopping_before_first_poll_never_opens_an_rpc() {
    let b = Backend::start(node(), TransportBudget::DEFAULT).await;
    let (key, run) = b.prepare(&request(b.node, 2));
    b.capture.reception.close_all();
    run.await;
    assert!(b.peer.subscription_requests().is_empty());
    assert!(b.capture.events.is_empty());
    b.exit(key);
    b.finish().await;
}

#[tokio::test]
async fn rejected_openings_are_fatal_while_only_a_real_connection_loss_counts_as_one() {
    use tonic::Code;
    for code in [
        None,
        Some(Code::Unavailable),
        Some(Code::InvalidArgument),
        Some(Code::ResourceExhausted),
        Some(Code::OutOfRange),
    ] {
        let mut b = Backend::start(node(), TransportBudget::DEFAULT).await;
        if let Some(code) = code {
            b.peer.expect_covered_rejection(code);
        } else {
            b.disconnect().await;
        }
        let (row, original) = b.failed(3).await;
        let key = novarocks_coordination::subscription::read_record::StreamKey {
            node_execution: row.node_execution,
            generation: row.generation,
        };
        let rejected = code.is_some_and(|c| c != Code::Unavailable);
        let mut policy = policy(key);
        assert_eq!(row.opening.opened_at, None);
        assert_eq!(row.opening.started_at, MonotonicInstant::ORIGIN);
        let ObservationEvent::Failed(failure) = row.event else {
            panic!("expected failure")
        };
        let expected = if rejected {
            ObservationFailureKind::RpcRejected
        } else {
            ObservationFailureKind::RecoverableTransport {
                observed_connection_loss: code.is_none(),
            }
        };
        assert_eq!(failure.kind, expected);
        assert_eq!(policy.observe(row).unwrap(), ObservationDisposition::Ignore);
        let source = original.source().unwrap();
        match code {
            None => {
                assert!(source.is::<ChannelAcquisitionError>());
            }
            Some(code) => {
                assert_eq!(source.downcast_ref::<tonic::Status>().unwrap().code(), code);
            }
        }
        if rejected {
            assert_eq!(policy.status(), SubscriptionStatus::Fatal(failure));
        } else {
            assert!(matches!(
                policy.status(),
                SubscriptionStatus::Backoff { .. }
            ));
        }
        assert_eq!(
            policy
                .drive(MonotonicInstant::ORIGIN, key.generation)
                .unwrap(),
            Some(SubscriptionDirective::Close {
                generation: key.generation
            })
        );
        assert_eq!(policy.next_deadline(MonotonicInstant::ORIGIN), None);
        policy.observe_actual_exit(key.generation).unwrap();
        let late = MonotonicInstant::from_origin(Duration::from_secs(100));
        if rejected {
            assert_eq!(policy.next_deadline(MonotonicInstant::ORIGIN), None);
            assert_eq!(policy.drive(late, key.generation).unwrap(), None);
        } else {
            assert!(policy.next_deadline(MonotonicInstant::ORIGIN).is_some());
            assert!(
                matches!(policy.drive(late,key.generation).unwrap(),Some(SubscriptionDirective::Open{generation}) if generation>key.generation)
            );
        }
        assert_eq!(
            b.peer.subscription_requests().len(),
            usize::from(code.is_some())
        );
        b.finish().await;
    }
}
