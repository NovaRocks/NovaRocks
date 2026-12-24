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
use super::fixtures::{Capture, control, id, node, request};
use crate::rpc::task_transport::wire::CoveredEventValidationError;
use novarocks_attempt::input::{ExecutorFact, ObservationEvent};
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

#[test]
fn final_poll_orders_controls_on_ready_and_pending() {
    for terminal in [false, true] {
        for ready in [false, true] {
            let mut f = Capture::new();
            let a = f.open(node());
            let b = f.open(sibling(a));
            let r = f.reception.clone();
            let result = r.poll_frame(a, || {
                r.root_control(control(a.node_execution, terminal));
                assert!(f.events.is_empty());
                if ready {
                    Poll::Ready(())
                } else {
                    Poll::Pending
                }
            });
            assert_eq!(result.is_ready(), ready);
            if ready {
                f.position(a);
            }
            f.control(terminal);
            // Delay all writer processing while a second stream fails.
            assert!(r.poll_frame(b, || Poll::Ready(())).is_ready());
            f.position(b);
            fail(&mut f, b);
            if ready {
                fail(&mut f, a);
            }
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
    f.clock.advance(Duration::from_secs(1));
    let started = MonotonicInstant::from_origin(Duration::from_secs(1));
    for poll in 0..2 {
        assert!(
            r.poll_open(k, || {
                r.root_control(control(k.node_execution, true));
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
        f.clock.advance(Duration::from_secs(1));
    }
    assert!(r.poll_open(k, || Poll::Ready(Ok::<_, ()>(()))).is_ready());
    let SubscriptionEvent::Progress(opened) = f.take() else {
        panic!("opening phase")
    };
    assert_eq!(opened.opening_started_at, started);
    assert_eq!(
        opened.opened_at,
        Some(started.saturating_add(Duration::from_secs(2)))
    );
    assert!(r.poll_frame(k, || Poll::<()>::Pending).is_pending());
    r.root_control(control(k.node_execution, false));
    f.control(false);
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
    assert!(f.events.is_empty());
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
