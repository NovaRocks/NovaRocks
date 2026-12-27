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

//! The writer decides at the moment it delivers End. A real consumer, both
//! cores and a real worker connection take part.

use crate::coordination::supervision::{
    probe::{Fault, Step},
    tests::{Case, Retired, Rig},
};
use novarocks_attempt::input::{ObservationEvent, ObservationFact};
use novarocks_coordination::delivery::ResultDelivery;
use novarocks_coordination_types::{
    ExecutionFailure, ExecutionFailureInput, ExecutionFailureSite, QueryExecutionError,
    QueryExecutionErrorKind, QueryFailureReason,
    logical_port::{AttemptTerminal, AttemptToLogical, AttemptToLogicalBody},
};
use novarocks_execution_types::{SafeDetail, TaskState, failure::FailureProjection};
use novarocks_logical_execution::{cancel::LogicalCancellationReason, input::LogicalInput};
use std::time::Duration;

const WAIT: Duration = Duration::from_secs(8);

fn failure() -> ExecutionFailureInput {
    ExecutionFailureInput::new(
        QueryFailureReason::BackendFuturePanicked.failure_fact(),
        SafeDetail::truncating("a node failed behind the ready End position"),
        ExecutionFailureSite::Coordinator,
    )
}

fn failed(case: &Case) -> LogicalInput {
    LogicalInput::AttemptPort(Box::new(AttemptToLogical {
        activation: case.slot().activation,
        body: AttemptToLogicalBody::AttemptTerminal(AttemptTerminal::Failed(
            ExecutionFailure::from_input(failure()),
        )),
    }))
}

/// Everything the client reads after the schema: one End, or the failure.
async fn read_to_the_end(case: &mut Case) -> Result<usize, QueryExecutionError> {
    let (mut rows, _handle) = case.client_rows().await;
    let mut ends = 0;
    while let Some(delivery) = tokio::time::timeout(WAIT, rows.next())
        .await
        .expect("the client stream ends")?
    {
        let ResultDelivery::End(end) = delivery else {
            panic!("an empty result has no data")
        };
        assert_eq!(end.root_output_rows(), Some(0));
        end.complete();
        ends += 1;
    }
    Ok(ends)
}

async fn run_behind(
    step: Step,
    input: impl FnOnce(&Case) -> LogicalInput,
) -> Result<usize, QueryExecutionError> {
    let mut rig = Rig::new().await;
    let mut case = rig.client_query().await;
    let slot = case.slot().slot.clone();
    slot.probe.behind.lock().push((step, input(&case)));
    case.launch();
    let read = read_to_the_end(&mut case).await;
    assert!(slot.probe.behind.lock().is_empty(), "{step:?} was reached");
    rig.finish(case, Retired::ByWriter).await;
    rig.drain(false).await;
    read
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn a_failure_behind_the_ready_position_reaches_the_client_instead_of_end() {
    let error = run_behind(Step::EndSlotReady, failed).await.unwrap_err();
    assert_eq!(error.execution_failure(), Some(&failure()));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn a_cancellation_behind_the_ready_position_ends_without_end() {
    let error = run_behind(Step::EndSlotReady, |_| {
        LogicalInput::Cancelled(LogicalCancellationReason::Requested)
    })
    .await
    .unwrap_err();
    assert_eq!(error.kind(), QueryExecutionErrorKind::Cancelled);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn a_failure_after_the_handoff_keeps_the_single_end() {
    assert_eq!(run_behind(Step::EndHandedOff, failed).await, Ok(1));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn an_end_refused_by_the_consumer_fails_the_query() {
    refused_end(Fault::EndRefused, Retired::ByWriter).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn a_failed_consumer_also_refuses_failure_publication_and_requires_takeover() {
    refused_end(Fault::ConsumerFailedBeforeEnd, Retired::BySupervisor).await;
}

async fn refused_end(fault: Fault, retired: Retired) {
    let mut rig = Rig::new().await;
    let mut case = rig.client_query().await;
    let slot = case.slot().slot.clone();
    slot.probe.arm(&[fault]);
    case.launch();
    let error = read_to_the_end(&mut case).await.unwrap_err();
    assert_eq!(error.kind(), QueryExecutionErrorKind::Failed);
    assert_eq!(
        error,
        crate::coordination::writer::infrastructure("the consumer failed before End")
    );
    assert_eq!(slot.probe.fired(), [fault]);
    if retired == Retired::BySupervisor {
        let exit = case.logical.exit.as_mut().unwrap();
        let cause = rig
            .drive(std::future::poll_fn(|cx| {
                match exit.poll_owner_failure(cx) {
                    Some(cause) => std::task::Poll::Ready(cause),
                    None => std::task::Poll::Pending,
                }
            }))
            .await;
        assert_eq!(cause, error);
    }
    // The nodes are aborted: a recorded success would release them.
    rig.finish(case, retired).await;
    assert!(rig.peer.single_root_abort_observed());
    rig.drain(false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn root_success_and_end_deliver_once_in_either_order() {
    for end_first in [true, false] {
        let mut rig = Rig::new().await;
        let mut case = rig.client_query().await;
        let (tx, mut events) = tokio::sync::mpsc::unbounded_channel();
        case.slot().slot.probe.applied.set(tx).unwrap();
        if end_first {
            rig.peer.defer_single_root_terminal().unwrap();
        } else {
            rig.peer.defer_single_root_first_reply().unwrap();
        }
        case.launch();
        tokio::time::timeout(WAIT, async {
            if end_first {
                case.slot().slot.probe.end_consumed.notified().await;
                rig.peer.publish_single_root_terminal(None).unwrap();
            } else {
                loop {
                    if let ObservationEvent::Fact {
                        fact: ObservationFact::Status(status),
                        ..
                    } = events.recv().await.unwrap()
                        && status.state() == TaskState::Finished
                    {
                        break;
                    }
                }
                rig.peer.release_single_root_first_result();
            }
        })
        .await
        .expect("the first of both facts was applied");
        assert_eq!(read_to_the_end(&mut case).await, Ok(1));
        rig.finish(case, Retired::ByWriter).await;
        rig.drain(false).await;
    }
}
