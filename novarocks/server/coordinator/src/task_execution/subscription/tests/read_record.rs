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

//! Each poll ends its ordering interval before another reader can overtake deferred control.

use super::super::{
    failure::{OriginalSubscriptionFailure, SubscriptionError},
    read_record::{FrameContent, ReaderExit, StreamKey, SubscriptionEvent},
};
use super::fixtures::{Capture, bookmark, control, id, node, request, token};
use crate::rpc::task_transport::wire::CoveredEventValidationError;
use novarocks_attempt::{
    ids::IdSeed,
    input::{ExecutorFact, ObservationEvent, ObservationFact, ReceptionCoverage},
    observation::controller::{CoveredSubscription, SubscriptionDirective},
};
use novarocks_coordination_types::{AttemptActionId, MonotonicInstant, QueryFailureReason};
use novarocks_execution_types::{NodeExecutionRef, failure::FailureProjection};
use std::{
    panic::{AssertUnwindSafe, catch_unwind},
    task::Poll,
    time::Duration,
};

fn sibling(k: StreamKey) -> NodeExecutionRef {
    NodeExecutionRef::new(
        k.node_execution.query_execution_id(),
        k.node_execution.coordinator_process_id(),
        novarocks_cluster_types::testkit::worker_process_id(),
    )
}

fn fail(f: &mut Capture, key: StreamKey) {
    let error = Box::new(OriginalSubscriptionFailure::new(
        AttemptActionId::new(key.generation),
        key,
        SubscriptionError::Validate(CoveredEventValidationError::ProcessMismatch),
    ));
    let failure = error.projection();
    f.reception
        .finish(key, ObservationEvent::Failed(failure), Some(error));
    let FrameContent::Observation {
        observation,
        original: Some(original),
        permit: None,
    } = f.content(key)
    else {
        panic!("expected the original identity violation")
    };
    assert_eq!(observation.event, ObservationEvent::Failed(failure));
    assert_eq!(original.reference(), failure.cause.original);
}

#[tokio::test]
async fn final_poll_orders_controls_and_wakes_confirmation_on_ready_and_pending() {
    for terminal in [false, true] {
        for ready in [false, true] {
            let mut f = Capture::new();
            let a = f.open(node());
            let b = f.open(sibling(a));
            let r = f.reception.clone();
            let result = r.poll_frame(a, || {
                // Both methods take the reception lock. Neither can be called under it.
                r.root_control(control(a.node_execution, terminal));
                assert!(r.confirm(a, token(1)).is_none());
                assert!(f.events.is_empty());
                if ready {
                    Poll::Ready(())
                } else {
                    Poll::Pending
                }
            });
            assert_eq!(result.is_ready(), ready);
            assert!(futures::poll!(Box::pin(r.changed())).is_ready());
            if ready {
                f.position(a);
            }
            f.control(terminal);
            // Delay all writer processing while a second stream fails.
            assert!(r.poll_frame(b, || Poll::Ready(())).is_ready());
            f.position(b);
            fail(&mut f, b);
            if ready {
                assert!(r.confirm(a, token(1)).is_none());
                assert!(futures::poll!(Box::pin(r.changed())).is_pending());
                fail(&mut f, a);
                assert!(futures::poll!(Box::pin(r.changed())).is_ready());
            }
            let snapshot = r.confirm(a, token(1)).unwrap();
            assert_eq!(
                snapshot.received_through_snapshot,
                ReceptionCoverage::Complete
            );
            assert_eq!(snapshot.closed, ready);
            assert!(f.events.is_empty());
        }
    }
}

#[test]
fn overlapping_polls_only_release_control_at_the_last_return() {
    let mut f = Capture::new();
    let a = f.open(node());
    let b = f.open(sibling(a));
    let r = f.reception.clone();
    assert!(
        r.poll_frame(a, || {
            assert!(
                r.poll_frame(b, || {
                    r.root_control(control(a.node_execution, false));
                    Poll::Ready(())
                })
                .is_ready()
            );
            f.position(b);
            assert!(f.events.is_empty());
            Poll::Ready(())
        })
        .is_ready()
    );
    f.position(a);
    f.control(false);
    fail(&mut f, a);
    fail(&mut f, b);
}

#[test]
fn opening_reports_first_poll_once_and_an_idle_stream_never_blocks_control() {
    let mut f = Capture::new();
    let k = f.prepare(&request(node(), 7)).key();
    let r = f.reception.clone();
    assert_eq!(r.confirm(k, token(1)).unwrap().opening_started_at, None);
    f.clock.advance(Duration::from_secs(1));
    let started = MonotonicInstant::from_origin(Duration::from_secs(1));
    for poll in 0..2 {
        assert!(
            r.poll_open(k, || {
                r.root_control(control(k.node_execution, true));
                assert!(r.confirm(k, token(2)).is_none());
                Poll::<Result<(), ()>>::Pending
            })
            .is_pending()
        );
        f.control(true);
        if poll == 0 {
            let SubscriptionEvent::Progress(phase) = f.take() else {
                panic!("the first poll reports opening progress")
            };
            assert_eq!(phase.opening_started_at, started);
            assert_eq!(phase.opened_at, None);
        }
        assert!(f.events.is_empty());
        let waiting = r.confirm(k, token(2)).unwrap();
        assert_eq!(waiting.opening_started_at, Some(started));
        assert_eq!(waiting.opened_at, None);
        f.clock.advance(Duration::from_secs(1));
    }
    assert!(r.poll_open(k, || Poll::Ready(Ok::<_, ()>(()))).is_ready());
    let opened = r.confirm(k, token(3)).unwrap();
    assert_eq!(
        opened.opened_at,
        Some(started.saturating_add(Duration::from_secs(2)))
    );
    assert!(!opened.had_liveness);
    assert!(
        matches!(f.take(), SubscriptionEvent::Progress(phase) if phase.opened_at == opened.opened_at)
    );
    assert!(r.poll_frame(k, || Poll::<()>::Pending).is_pending());
    r.root_control(control(k.node_execution, false));
    f.control(false);
    assert!(!r.confirm(k, token(4)).unwrap().closed);
}

#[test]
fn opening_failure_occupies_a_position_before_deferred_control() {
    let mut f = Capture::new();
    let k = f.prepare(&request(node(), 7)).key();
    let r = f.reception.clone();
    assert!(
        r.poll_open(k, || {
            r.root_control(control(k.node_execution, false));
            Poll::Ready(Err::<(), _>(()))
        })
        .is_ready()
    );
    f.position(k);
    f.control(false);
    assert!(r.confirm(k, token(1)).is_none());
    let SubscriptionEvent::Progress(phase) = f.take() else {
        panic!("the first poll reports opening progress")
    };
    assert_eq!(phase.opened_at, None);
    let error = Box::new(OriginalSubscriptionFailure::new(
        AttemptActionId::new(k.generation),
        k,
        SubscriptionError::Rpc(
            novarocks_coordinator_rpc::subscription::SubscriptionFailure::Open(
                novarocks_coordinator_rpc::subscription::SubscriptionStatus::from_status_for_test(
                    tonic::Status::failed_precondition("opening rejected"),
                ),
            ),
        ),
    ));
    let failure = error.projection();
    r.finish(k, ObservationEvent::Failed(failure), Some(error));
    let FrameContent::Observation { observation, .. } = f.content(k) else {
        panic!("expected rejected opening")
    };
    assert_eq!(observation.event, ObservationEvent::Failed(failure));
    assert_eq!(observation.opening.opened_at, None);
    assert!(r.confirm(k, token(1)).unwrap().closed);
}

#[test]
fn panic_occupies_the_original_position_or_reserves_one_before_releasing_control() {
    for point in ["before", "open", "read", "decode"] {
        let mut f = Capture::new();
        let k = match point {
            "before" | "open" => f.prepare(&request(node(), 1)).key(),
            _ => f.open(node()),
        };
        let r = f.reception.clone();
        assert!(
            catch_unwind(AssertUnwindSafe(|| {
                match point {
                    "before" => panic!("before first poll"),
                    "open" => {
                        let _: Poll<Result<(), ()>> = r.poll_open(k, || {
                            r.root_control(control(k.node_execution, false));
                            panic!("in opening poll")
                        });
                    }
                    "read" => {
                        let _: Poll<()> = r.poll_frame(k, || {
                            r.root_control(control(k.node_execution, false));
                            panic!("in frame poll")
                        });
                    }
                    _ => {
                        assert!(r.poll_frame(k, || Poll::Ready(())).is_ready());
                        r.root_control(control(k.node_execution, false));
                        panic!("after position")
                    }
                }
            }))
            .is_err()
        );
        if point == "decode" {
            f.position(k);
            f.control(false);
        }
        assert!(f.events.is_empty());
        if point != "before" {
            assert!(r.confirm(k, token(1)).is_none());
        }
        assert_eq!(r.settle(k, true), ReaderExit::FailureQueued);
        if point != "decode" {
            f.position(k);
            if point != "before" {
                f.control(false);
            }
        }
        let FrameContent::ReaderFailed {
            cause, original, ..
        } = f.content(k)
        else {
            panic!("panic must not count as a break")
        };
        assert_eq!(cause.original.0, k.generation);
        assert_eq!(
            original.fact(),
            QueryFailureReason::ExecutorWorkerPanicked.failure_fact()
        );
        assert!(f.events.is_empty());
        assert!(r.confirm(k, token(1)).unwrap().closed);
        let ExecutorFact::SubscriptionExited {
            effect,
            node_execution,
            generation,
        } = r.exit_fact(k)
        else {
            panic!("expected the original reader exit")
        };
        assert_eq!(node_execution, k.node_execution);
        assert_eq!(generation, k.generation);
        assert_eq!(effect, AttemptActionId::new(k.generation));
        r.retire(k);
    }
}

#[test]
fn stopped_or_unstarted_reader_has_one_exit_without_a_fabricated_opening() {
    let mut f = Capture::new();
    let request = request(node(), 10);
    let reader = f.prepare(&request);
    let key = reader.key();
    reader.skip();
    assert_eq!(f.reception.settle(key, false), ReaderExit::Ready);
    let state = f.reception.confirm(key, token(1)).unwrap();
    assert!(state.closed && state.opening_started_at.is_none());
    assert!(
        matches!(f.reception.exit_fact(key), ExecutorFact::SubscriptionExited { generation, .. } if generation == id(10))
    );
    f.reception.retire(key);
    let reader = f.prepare(&request);
    drop(reader);
    assert_eq!(f.reception.settle(key, false), ReaderExit::FailureQueued);
    f.position(key);
    let FrameContent::ReaderFailed { original, .. } = f.content(key) else {
        panic!("missing result must fail")
    };
    assert_eq!(
        original.fact(),
        QueryFailureReason::ExecutorSourceContract.failure_fact()
    );
    f.reception.retire(key);
}

#[test]
fn panic_after_terminal_content_is_reported_without_a_second_result() {
    let mut f = Capture::new();
    let k = f.open(node());
    let r = f.reception.clone();
    assert!(r.poll_frame(k, || Poll::Ready(())).is_ready());
    r.finish(k, ObservationEvent::Closed, None);
    assert_eq!(r.settle(k, true), ReaderExit::FailedAfterResult);
    f.position(k);
    let _ = f.content(k);
    assert!(f.events.is_empty());
}

fn receive(
    f: &mut Capture,
    k: StreamKey,
    event: ObservationEvent,
) -> super::super::read_record::ReadPermit {
    let r = f.reception.clone();
    assert!(r.poll_frame(k, || Poll::Ready(())).is_ready());
    f.position(k);
    let _wait = r.finish(k, event, None);
    let FrameContent::Observation {
        permit: Some(permit),
        ..
    } = f.content(k)
    else {
        panic!("a frame owns one read permit")
    };
    permit
}

#[test]
fn only_new_markers_renew_liveness_and_clip_the_pause_union() {
    let mut f = Capture::new();
    let k = f.open(node());
    let r = f.reception.clone();
    let catch_up = ObservationEvent::Fact {
        source_revision: None,
        fact: ObservationFact::CatchUpComplete {
            generation: 1,
            initial_cut: 0,
        },
    };
    for (i, event) in [
        catch_up.clone(),
        catch_up,
        bookmark(k, 1),
        bookmark(k, 1),
        bookmark(
            StreamKey {
                generation: id(2),
                ..k
            },
            2,
        ),
        bookmark(k, 2),
    ]
    .into_iter()
    .enumerate()
    {
        let permit = receive(&mut f, k, event);
        f.clock.advance(Duration::from_secs(1));
        let snapshot = r.confirm(k, token(1)).unwrap();
        assert!(snapshot.had_liveness && snapshot.reading_paused);
        let last = [0, 0, 2, 2, 2, 5][i];
        assert_eq!(
            snapshot.last_liveness_at.since_origin(),
            Duration::from_secs(last)
        );
        assert_eq!(
            snapshot.pauses.paused,
            Duration::from_secs(i as u64 + 1 - last)
        );
        let progress = r.resume(k);
        assert_eq!(progress.resumed_at, snapshot.snapshot_at);
        assert_eq!(progress.resume_revision.get(), i as u64 + 1);
        permit.release();
    }
}

#[test]
fn long_pause_and_same_tick_progress_preserve_the_original_silence_deadline() {
    let mut f = Capture::new();
    let k = f.open(node());
    f.clock.advance(Duration::from_millis(4900));
    let permit = receive(
        &mut f,
        k,
        ObservationEvent::Fact {
            source_revision: Some(1),
            fact: ObservationFact::Status(novarocks_execution_types::TaskStatus::created(
                super::fixtures::task(k.node_execution),
            )),
        },
    );
    f.clock.advance(Duration::from_millis(55_100));
    let snapshot = f.reception.confirm(k, token(1)).unwrap();
    assert!(!snapshot.had_liveness);
    assert_eq!(snapshot.pauses.paused, Duration::from_millis(55_100));
    let now = snapshot.snapshot_at;
    let progress = f.reception.resume(k);
    let resumed = f.reception.confirm(k, token(2)).unwrap();
    assert!(!resumed.reading_paused);
    assert_eq!(resumed.resume_revision, progress.resume_revision.get());
    assert_eq!(resumed.pauses.paused, snapshot.pauses.paused);
    permit.release();
    for resume_first in [true, false] {
        let mut controller =
            CoveredSubscription::new(k.node_execution, IdSeed::new(37, 1), 3).unwrap();
        controller.activate();
        controller
            .drive(MonotonicInstant::ORIGIN, k.generation, None)
            .unwrap();
        controller
            .observe_phase(novarocks_attempt::input::SubscriptionPhaseSnapshot {
                node_execution: k.node_execution,
                generation: k.generation,
                opening_started_at: MonotonicInstant::ORIGIN,
                opened_at: Some(MonotonicInstant::ORIGIN),
            })
            .unwrap();
        assert!(matches!(
            controller.drive(now, k.generation, Some(token(1))).unwrap(),
            Some(SubscriptionDirective::Confirm(_))
        ));
        if resume_first {
            controller.observe_read_progress(progress).unwrap();
        }
        controller.observe_read_state(snapshot).unwrap();
        if !resume_first {
            assert_eq!(
                controller.next_deadline(now),
                Some(now.saturating_add(Duration::from_secs(5)))
            );
            controller.observe_read_progress(progress).unwrap();
        }
        assert_eq!(
            controller.next_deadline(now),
            Some(now.saturating_add(Duration::from_millis(100)))
        );
    }
}
