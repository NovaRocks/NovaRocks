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

//! A real stream cannot advance beyond one unconsumed frame of its own generation.

use super::super::read_record::FrameContent;
use super::fixtures::{Backend, node, request, task, token, wire};
use novarocks_attempt::input::{ObservationEvent, ObservationFact, ObservationFailureKind};
use novarocks_execution_types::{
    TaskFinalCounters, TaskOutputFacts, TaskState, TaskStatus, TaskStatusVersion, TaskStopVersion,
};
use novarocks_rpc_codec::{
    FieldPath, TransportBudget, TransportMessageLimits,
    operation::{
        CoveredCatchUpComplete, CoveredObservationBookmark, CoveredStatusStreamFact,
        decode_revision_status_subscription,
    },
};
use prost::Message;
use std::{error::Error, time::Duration};
use tokio::time::timeout;

#[tokio::test]
async fn status_counters_and_markers_wait_for_application_without_advancing_the_opening_cursor() {
    let mut b = Backend::start(node(), TransportBudget::DEFAULT).await;
    let identity = task(b.node);
    let running = TaskStatus::try_new(
        identity,
        TaskStatusVersion::FIRST,
        TaskState::Running,
        None,
        TaskOutputFacts::default(),
    )
    .unwrap();
    let flushing = TaskStatus::try_new(
        identity,
        TaskStatusVersion::FIRST.next().unwrap(),
        TaskState::Flushing,
        None,
        TaskOutputFacts::default(),
    )
    .unwrap();
    let finished = TaskStatus::try_new(
        identity,
        TaskStatusVersion::FIRST.next().unwrap().next().unwrap(),
        TaskState::Finished,
        None,
        TaskOutputFacts::new(true),
    )
    .unwrap();
    let counters =
        TaskFinalCounters::actual_stopped(identity, TaskStopVersion::FIRST, Default::default());
    let next = TaskFinalCounters::actual_stopped(
        identity,
        TaskStopVersion::FIRST.next().unwrap(),
        Default::default(),
    );
    b.peer.expect_covered_frames_then_close(vec![
        wire(CoveredStatusStreamFact::Status(running.clone()), Some(1)),
        wire(CoveredStatusStreamFact::Status(flushing.clone()), Some(2)),
        wire(CoveredStatusStreamFact::Status(finished.clone()), Some(3)),
        wire(CoveredStatusStreamFact::FinalCounters(counters), Some(4)),
        wire(CoveredStatusStreamFact::FinalCounters(next), Some(5)),
        wire(
            CoveredStatusStreamFact::CatchUpComplete(CoveredCatchUpComplete {
                generation: 7,
                initial_cut: 5,
            }),
            None,
        ),
        wire(
            CoveredStatusStreamFact::Bookmark(CoveredObservationBookmark {
                generation: 7,
                sequence: 1,
                covered_prefix: 5,
                source_cut: 6,
            }),
            None,
        ),
    ]);
    let expected = [
        (ObservationFact::Status(running), Some(1)),
        (ObservationFact::Status(flushing), Some(2)),
        (ObservationFact::Status(finished), Some(3)),
        (ObservationFact::FinalCounters(counters), Some(4)),
        (ObservationFact::FinalCounters(next), Some(5)),
        (
            ObservationFact::CatchUpComplete {
                generation: 7,
                initial_cut: 5,
            },
            None,
        ),
        (
            ObservationFact::Bookmark {
                generation: 7,
                sequence: 1,
                covered_prefix: 5,
                source_cut: 6,
            },
            None,
        ),
    ];
    let (key, run) = b.prepare(&request(b.node, 7));
    let consume = async {
        let f = &mut b.capture;
        f.opened(key).await;
        for (index, (fact, source_revision)) in expected.into_iter().enumerate() {
            let FrameContent::Observation {
                observation,
                original: None,
                permit: Some(permit),
            } = f.frame(key).await
            else {
                panic!("expected a regular frame")
            };
            assert_eq!(
                observation.event,
                ObservationEvent::Fact {
                    fact,
                    source_revision
                }
            );
            // Give the reader a chance to run. Even a complete RPC response
            // cannot make it poll past this position until the permit returns.
            f.clock.advance(Duration::from_secs(9));
            tokio::task::yield_now().await;
            assert!(f.events.is_empty());
            let snapshot = f.reception.confirm(key, token(1)).unwrap();
            assert!(snapshot.reading_paused);
            assert!(snapshot.pauses.paused >= Duration::from_secs(9));
            assert_eq!(snapshot.resume_revision, index as u64);
            let requests = b.peer.subscription_requests();
            assert_eq!(requests.len(), 1);
            let open =
                decode_revision_status_subscription(&requests[0], FieldPath::root("open")).unwrap();
            assert_eq!(open.resume_revision, 0);
            assert_eq!(open.node_execution, key.node_execution);
            assert_eq!(open.generation, key.generation);
            let progress = f.reception.resume(key);
            assert_eq!(progress.resume_revision.get(), index as u64 + 1);
            permit.release();
        }
        let FrameContent::Observation {
            observation,
            original: None,
            permit: None,
        } = f.frame(key).await
        else {
            panic!("expected stream end after all frames")
        };
        assert_eq!(observation.event, ObservationEvent::Closed);
    };
    timeout(Duration::from_secs(3), async { tokio::join!(consume, run) })
        .await
        .unwrap();
    b.exit(key);
    b.peer.expect_covered_frames_then_hold(Vec::new());
    let mut reopened = request(b.node, 8);
    reopened.resume = 5;
    let (key, run) = b.prepare(&reopened);
    let stop = async {
        b.capture.opened(key).await;
        assert_eq!(b.peer.subscription_requests()[1].resume_revision, 5);
        b.capture.reception.close(key);
    };
    timeout(Duration::from_secs(3), async { tokio::join!(stop, run) })
        .await
        .unwrap();
    b.exit(key);
    b.finish().await;
}

#[tokio::test]
async fn stopping_during_a_pause_preserves_the_accepted_frame_and_its_permit() {
    let mut b = Backend::start(node(), TransportBudget::DEFAULT).await;
    let status = TaskStatus::created(task(b.node));
    b.peer.expect_covered_frames_then_hold(vec![
        wire(CoveredStatusStreamFact::Status(status.clone()), Some(1)),
        wire(CoveredStatusStreamFact::Status(status.clone()), Some(2)),
    ]);
    let (key, run) = b.prepare(&request(b.node, 1));
    let take = async {
        b.capture.opened(key).await;
        let frame = b.capture.frame(key).await;
        b.capture.reception.close_all();
        frame
    };
    let (frame, ()) = timeout(Duration::from_secs(3), async { tokio::join!(take, run) })
        .await
        .unwrap();
    let FrameContent::Observation {
        observation,
        permit: Some(permit),
        ..
    } = frame
    else {
        panic!("lost accepted frame")
    };
    assert_eq!(
        observation.event,
        ObservationEvent::Fact {
            fact: ObservationFact::Status(status),
            source_revision: Some(1)
        }
    );
    assert!(b.capture.events.is_empty());
    assert!(
        b.capture
            .reception
            .confirm(key, token(1))
            .unwrap()
            .reading_paused
    );
    b.capture.reception.resume(key);
    permit.release();
    b.exit(key);
    b.finish().await;
}

#[tokio::test]
async fn an_oversized_status_retains_the_typed_decoder_refusal_at_its_position() {
    let node = node();
    let frame = wire(
        CoveredStatusStreamFact::Status(TaskStatus::created(task(node))),
        Some(1),
    );
    let limit = frame.encoded_len() - 1;
    let budget = TransportBudget::new(TransportMessageLimits {
        ordinary_response_max_bytes: limit,
        control_response_max_bytes: limit,
        ..TransportMessageLimits::DEFAULT
    })
    .unwrap();
    let mut b = Backend::start(node, budget).await;
    b.peer.expect_covered_frames_then_close(vec![frame]);
    let (row, original) = b.failed(2).await;
    let ObservationEvent::Failed(failure) = row.event else {
        panic!("expected a typed size refusal")
    };
    assert_eq!(failure.kind, ObservationFailureKind::RpcRejected);
    assert!(row.opening.opened_at.is_some());
    assert_eq!(
        original
            .source()
            .unwrap()
            .downcast_ref::<tonic::Status>()
            .unwrap()
            .code(),
        tonic::Code::OutOfRange
    );
    b.finish().await;
}
