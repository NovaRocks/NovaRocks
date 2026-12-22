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

//! Separate inputs can belong to the same decision without losing their order.

use super::fixtures::*;
use novarocks_attempt::{
    effect::EffectBody,
    error::TaskExecutionError,
    failure::{
        AttemptFailure, AttemptFailureSite, HostFailureKind, HostFailureRef, HostProjectedFailure,
    },
    input::*,
    observation::SubscriptionRequest,
    port_output::{AttemptTerminal, AttemptToLogicalBody as Output},
};
use novarocks_coordination_types::{
    AttemptFailureClass, AttemptRequestToken, LogicalToAttempt, LogicalToAttemptBody,
    QueryFailureReason,
};
use novarocks_execution_types::{
    SafeDetail, TaskFailure, TaskOutputFacts, TaskState, TaskStatus, TaskStatusVersion,
    TerminationDetail, failure::FailureProjection,
};

fn streams() -> (Run, [SubscriptionRequest; 3]) {
    let mut input = start();
    input.plan.coordination.status_subscription_error_budget = 1;
    let mut run = Run::from_start(input);
    let streams = std::array::from_fn(|index| {
        let effects = run.confirm(index);
        effects
            .into_iter()
            .find_map(|effect| match effect.body {
                EffectBody::OpenSubscription(request) => Some(*request),
                _ => None,
            })
            .expect("each accepted header starts observation")
    });
    (run, streams)
}

fn frame(run: &Run, stream: &SubscriptionRequest, event: ObservationEvent) -> AttemptInput {
    AttemptInput::Executor(ExecutorFact::Observations(
        ObservationBatch::new(vec![ReceivedObservation {
            node_execution: stream.node_execution,
            generation: stream.generation,
            received_at: run.now,
            opening: ObservationOpening {
                started_at: run.now,
                opened_at: Some(run.now),
            },
            event,
        }])
        .unwrap(),
    ))
}

fn status(
    run: &Run,
    streams: &[SubscriptionRequest; 3],
    index: usize,
    state: TaskState,
) -> AttemptInput {
    let status = TaskStatus::try_new_with_installed(
        run.task(index),
        TaskStatusVersion::new(4).unwrap(),
        state,
        (state == TaskState::Failed).then(|| {
            TerminationDetail::Failed(TaskFailure::new(
                QueryFailureReason::PreparationFailed.failure_fact(),
                SafeDetail::truncating("original sibling failure"),
            ))
        }),
        TaskOutputFacts::new(state == TaskState::Finished),
        true,
    )
    .unwrap();
    frame(
        run,
        &streams[index],
        ObservationEvent::Fact {
            source_revision: None,
            fact: ObservationFact::Status(status),
        },
    )
}

#[test]
fn task_beats_both_orders_of_loss_but_not_a_subsequent_identity_error() {
    for loss_first in [false, true] {
        for mismatch in [false, true] {
            let (mut run, streams) = streams();
            let mut pair = [
                status(&run, &streams, 1, TaskState::Failed),
                frame(&run, &streams[0], ObservationEvent::Closed),
            ];
            if loss_first {
                pair.swap(0, 1);
            }
            for input in pair {
                run.core.apply(run.now, input).unwrap();
            }
            let cause = HostProjectedFailure {
                original: HostFailureRef(id(77)),
                kind: HostFailureKind::RpcTransport,
                class: AttemptFailureClass::ContractViolation,
                site: AttemptFailureSite::NodeExecution(streams[2].node_execution),
            };
            if mismatch {
                let input = frame(
                    &run,
                    &streams[2],
                    ObservationEvent::Failed(ObservationFailure {
                        kind: ObservationFailureKind::ProcessMismatch,
                        cause,
                    }),
                );
                run.core.apply(run.now, input).unwrap();
            }
            let step = run.core.drive(run.now).unwrap();
            let failures: Vec<_> = run
                .apply(step)
                .into_iter()
                .filter_map(|effect| {
                    if let EffectBody::Port(port) = effect.body
                        && let Output::AttemptTerminal(AttemptTerminal::Failed(failure)) = port.body
                    {
                        Some(failure)
                    } else {
                        None
                    }
                })
                .collect();
            if mismatch {
                assert_eq!(
                    failures,
                    [AttemptFailure::TaskProtocol(Box::new(
                        TaskExecutionError::RpcTransport(cause)
                    ))]
                );
            } else {
                assert!(
                    matches!(failures.as_slice(), [AttemptFailure::SelectedTask(task)] if task.identity() == run.task(1)),
                    "{failures:?}"
                );
            }
        }
    }
}

#[test]
fn seal_consumes_the_first_complete_ordered_prefix() {
    // Root, seal and sibling failure can arrive from independent producers.
    for order in ["RSF", "SRF", "RFS", "SFR", "FRS", "FSR"] {
        let (mut run, streams) = streams();
        let token = AttemptRequestToken::new(id(90));
        for item in order.chars() {
            let input = match item {
                'R' => status(&run, &streams, 0, TaskState::Finished),
                'S' => AttemptInput::Port(LogicalToAttempt {
                    activation: run.activation,
                    body: LogicalToAttemptBody::SealRequest { token },
                }),
                'F' => status(&run, &streams, 1, TaskState::Failed),
                _ => unreachable!(),
            };
            run.core.apply(run.now, input).unwrap();
        }
        let step = run.core.drive(run.now).unwrap();
        let results: Vec<_> = run
            .apply(step)
            .into_iter()
            .filter_map(|effect| {
                if let EffectBody::Port(port) = effect.body
                    && let Output::SealResult {
                        token: actual,
                        result,
                    } = port.body
                {
                    assert_eq!(actual, token);
                    Some(result.is_ok())
                } else {
                    None
                }
            })
            .collect();
        assert_eq!(results, [order.ends_with('F')], "{order}");
    }
}
