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

//! Drive the reader and its transport with a common, paused runtime clock.

use super::{next_frame, run_with};
use crate::subscription::{SubscriptionError, SubscriptionFailure, SubscriptionStatus};
use novarocks_attempt::input::{ObservationEvent, ObservationFailureKind};
use novarocks_coordination::subscription::{
    read_record::{FrameContent, ReaderExit},
    testing::{Capture, node, request, task},
};
use novarocks_execution_types::TaskStatus;
use novarocks_proto::novarocks::TaskStatusStreamEvent;
use novarocks_rpc_codec::operation::{CoveredCatchUpComplete, CoveredStatusStreamFact};
use novarocks_rpc_codec::operation::{CoveredStatusStreamEvent, encode_revision_status_event};
use std::{pin::pin, time::Duration};
use tokio::{
    sync::{mpsc, oneshot},
    time::{Instant, advance, sleep_until},
};

fn wire(fact: CoveredStatusStreamFact, source_revision: Option<u64>) -> TaskStatusStreamEvent {
    encode_revision_status_event(&CoveredStatusStreamEvent {
        fact,
        source_revision,
    })
    .unwrap()
}

async fn elapse(f: &Capture, ms: u64) {
    let elapsed = Duration::from_millis(ms);
    f.clock.advance(elapsed);
    advance(elapsed).await;
}

#[tokio::test(start_paused = true)]
async fn opening_receives_five_seconds_from_first_poll_and_reports_timeout_once() {
    let mut f = Capture::new();
    let reader = f.prepare(&request(node(), 1));
    let key = reader.key();
    let mut job = pin!(run_with(
        reader,
        async |_, deadline| {
            assert_eq!(deadline - Instant::now(), Duration::from_secs(5));
            sleep_until(deadline).await;
            Err::<(), _>(SubscriptionFailure::Open(
                SubscriptionStatus::from_status_for_test(tonic::Status::deadline_exceeded(
                    "stalled opening",
                )),
            ))
        },
        async |_: &mut ()| unreachable!()
    ));
    elapse(&f, 7000).await;
    assert!(futures::poll!(job.as_mut()).is_pending());
    let phase = f.phase(key).await;
    assert_eq!(
        phase.opening_started_at.since_origin(),
        Duration::from_secs(7)
    );
    assert!(phase.opened_at.is_none());
    elapse(&f, 4999).await;
    assert!(futures::poll!(job.as_mut()).is_pending());
    assert!(f.events.is_empty());
    elapse(&f, 1).await;
    assert!(futures::poll!(job.as_mut()).is_ready());
    f.position(key);
    let FrameContent::Observation {
        observation,
        original: Some(error),
        permit: None,
    } = f.content(key)
    else {
        panic!("expected opening failure")
    };
    assert!(matches!(
        error.cause_for_test::<SubscriptionError>(),
        SubscriptionError::Rpc(SubscriptionFailure::Open(_))
    ));
    assert_eq!(
        observation.received_at.since_origin(),
        Duration::from_secs(12)
    );
    assert_eq!(f.reception.settle(key, false), ReaderExit::Ready);
    assert!(f.events.is_empty());
}

#[tokio::test(start_paused = true)]
async fn ordinary_frames_restart_silence_before_catch_up_and_permit_wait_is_excluded() {
    let mut f = Capture::new();
    let reader = f.prepare(&request(node(), 1));
    let key = reader.key();
    let (frames, rx) = mpsc::unbounded_channel();
    let mut job = pin!(run_with(
        reader,
        async |_, _| Ok(rx),
        async |rx: &mut mpsc::UnboundedReceiver<TaskStatusStreamEvent>| Ok(rx.recv().await)
    ));
    assert!(futures::poll!(job.as_mut()).is_pending());
    f.opened(key).await;
    let status = TaskStatus::created(task(key.node_execution));
    for frame in [
        wire(CoveredStatusStreamFact::Status(status.clone()), Some(1)),
        wire(CoveredStatusStreamFact::Status(status), Some(2)),
        wire(
            CoveredStatusStreamFact::CatchUpComplete(CoveredCatchUpComplete {
                generation: 1,
                initial_cut: 2,
            }),
            None,
        ),
    ] {
        elapse(&f, 4000).await;
        assert!(futures::poll!(job.as_mut()).is_pending());
        assert!(f.events.is_empty());
        frames.send(frame).unwrap();
        assert!(futures::poll!(job.as_mut()).is_pending());
        f.position(key);
        let FrameContent::Observation {
            permit: Some(permit),
            ..
        } = f.content(key)
        else {
            panic!("expected decoded frame")
        };
        elapse(&f, 7000).await;
        assert!(futures::poll!(job.as_mut()).is_pending());
        assert!(f.events.is_empty());
        permit.release();
        assert!(futures::poll!(job.as_mut()).is_pending());
    }
    elapse(&f, 4999).await;
    assert!(futures::poll!(job.as_mut()).is_pending());
    assert!(f.events.is_empty());
    elapse(&f, 1).await;
    assert!(futures::poll!(job.as_mut()).is_ready());
    f.position(key);
    let FrameContent::Observation {
        observation,
        original: Some(error),
        permit: None,
    } = f.content(key)
    else {
        panic!("expected silence")
    };
    assert!(matches!(
        error.cause_for_test::<SubscriptionError>(),
        SubscriptionError::Silence
    ));
    assert_eq!(
        observation.event,
        ObservationEvent::Failed(error.projection())
    );
    assert_eq!(
        error.projection().kind,
        ObservationFailureKind::RecoverableTransport {
            observed_connection_loss: false
        }
    );
    assert_eq!(f.reception.settle(key, false), ReaderExit::Ready);
    assert!(f.events.is_empty());
}

#[tokio::test(start_paused = true)]
async fn a_frame_ready_at_the_deadline_wins_the_position() {
    let mut f = Capture::new();
    let reader = f.prepare(&request(node(), 1));
    let key = reader.key();
    assert!(
        reader
            .poll_open(|| std::task::Poll::Ready(Ok::<_, ()>(())))
            .is_ready()
    );
    f.opened(key).await;
    let (tx, rx) = oneshot::channel();
    let mut next = pin!(next_frame(&reader, async { Ok(rx.await.unwrap()) }));
    assert!(futures::poll!(next.as_mut()).is_pending());
    elapse(&f, 5000).await;
    tx.send(7).unwrap();
    assert_eq!(next.await.unwrap(), 7);
    f.position(key);
    assert!(f.events.is_empty());
}
