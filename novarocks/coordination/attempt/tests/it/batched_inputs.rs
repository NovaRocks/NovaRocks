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

use super::{
    fixtures::*,
    operation_settlement::{accepted, install_graph, observe},
};
use novarocks_attempt::{
    effect::{AttemptEffect, EffectBody},
    error::{NodeExecutionObservationFailure as Loss, TaskExecutionError},
    failure::{
        AttemptFailure, AttemptFailureSite, HostFailureKind, HostFailureRef, HostProjectedFailure,
    },
    input::*,
    observation::SubscriptionRequest,
    port_output::{AttemptTerminal, AttemptToLogicalBody as Output},
};
use novarocks_coordination_types::{
    AttemptFailureClass, LogicalToAttempt, LogicalToAttemptBody, QueryFailureReason,
};
use novarocks_execution_types::{
    ExchangeDeliveryRequirement::DemandDriven, SafeDetail, TaskFailure, TaskOutputFacts, TaskState,
    TaskStatus, TaskStatusVersion, TerminationDetail, failure::FailureProjection,
};

pub(super) fn streams() -> (Run, [SubscriptionRequest; 3]) {
    let mut run = Run::start();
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

pub(super) fn status(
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
                foreign(&run, &streams[0]),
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
        for item in order.chars() {
            let input = match item {
                'R' => status(&run, &streams, 0, TaskState::Finished),
                'S' => AttemptInput::Port(LogicalToAttempt {
                    activation: run.activation,
                    body: LogicalToAttemptBody::SealRequest,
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
                    && let Output::SealResult { result } = port.body
                {
                    Some(result.is_ok())
                } else {
                    None
                }
            })
            .collect();
        assert_eq!(results, [order.ends_with('F')], "{order}");
    }
}

use std::time::Duration;

fn foreign(run: &Run, stream: &SubscriptionRequest) -> AttemptInput {
    frame(
        run,
        stream,
        ObservationEvent::Failed(ObservationFailure {
            kind: ObservationFailureKind::ForeignProcess,
            cause: HostProjectedFailure {
                original: HostFailureRef(id(77)),
                kind: HostFailureKind::RpcTransport,
                class: AttemptFailureClass::ExecutionFailure,
                site: AttemptFailureSite::NodeExecution(stream.node_execution),
            },
        }),
    )
}

fn failure(effects: &[AttemptEffect]) -> Option<&TaskExecutionError> {
    effects.iter().find_map(|e| {
        if let EffectBody::Port(port) = &e.body
            && let Output::AttemptTerminal(AttemptTerminal::Failed(AttemptFailure::TaskProtocol(
                reason,
            ))) = &port.body
        {
            Some(reason.as_ref())
        } else {
            None
        }
    })
}

#[test]
fn a_foreign_process_ends_observation_at_once() {
    for still_needed in [true, false] {
        let (mut run, streams) = streams();
        if !still_needed {
            let finished = status(&run, &streams, 0, TaskState::Finished);
            run.core.apply(run.now, finished).unwrap();
        }
        let step = run.turn(foreign(&run, &streams[0]));
        let effects = run.apply(step);
        if still_needed {
            assert!(
                matches!(failure(&effects),Some(TaskExecutionError::NodeExecutionUnobservable{backend,state:Loss::Subscription(original,ObservationFailureKind::ForeignProcess)}) if *backend==run.task(0).worker_process_id() && original.0==id(77)),
                "{effects:?}"
            );
        } else {
            assert!(!effects.iter().any(|e|matches!(&e.body,EffectBody::Port(port) if matches!(&port.body,Output::AttemptTerminal(AttemptTerminal::Failed(_))))),"{effects:?}");
        }
    }
}

fn opening(
    effects: &[AttemptEffect],
) -> (
    novarocks_coordination_types::AttemptActionId,
    SubscriptionRequest,
) {
    effects
        .iter()
        .find_map(|effect| match &effect.body {
            EffectBody::OpenSubscription(request) => Some((effect.id, **request)),
            _ => None,
        })
        .expect("observation must be active")
}

fn running() -> (
    Run,
    (
        novarocks_coordination_types::AttemptActionId,
        SubscriptionRequest,
    ),
) {
    let mut run = Run::start();
    let initial = opening(&run.confirm(0));
    for n in 1..3 {
        run.confirm(n);
    }
    for n in 0..3 {
        run.create(n, TaskStatus::created(run.task(n)));
    }
    (run, initial)
}

#[test]
fn repeated_breaks_only_end_observation_after_the_error_window() {
    let (mut run, (mut action, mut stream)) = running();
    for _ in 0..2 {
        let step = run.turn(frame(&run, &stream, ObservationEvent::Closed));
        let effects = run.apply(step);
        assert!(failure(&effects).is_none());
        let step = run.turn(AttemptInput::Executor(ExecutorFact::SubscriptionExited {
            effect: action,
            node_execution: stream.node_execution,
            generation: stream.generation,
        }));
        run.apply(step);
        run.now = run.now.saturating_add(Duration::from_secs(10));
        let step = run.turn(AttemptInput::Timer);
        (action, stream) = opening(&run.apply(step));
    }
    let step = run.turn(frame(&run, &stream, ObservationEvent::Closed));
    let effects = run.apply(step);
    assert!(
        matches!(
            failure(&effects),
            Some(TaskExecutionError::NodeExecutionUnobservable {
                state: Loss::Transport("eof"),
                ..
            })
        ),
        "{effects:?}"
    );
}

#[test]
fn an_expired_root_wait_names_the_lost_stream_or_the_protocol_error() {
    for lost in [false, true] {
        let (mut run, (_, root)) = running();
        let demand = AttemptInput::Port(LogicalToAttempt {
            activation: run.activation,
            body: LogicalToAttemptBody::TerminalControlDemand { root: run.task(0) },
        });
        let step = run.turn(demand);
        run.apply(step);
        if lost {
            let step = run.turn(frame(&run, &root, ObservationEvent::Closed));
            let effects = run.apply(step);
            assert!(failure(&effects).is_none());
        }
        run.now = run.now.saturating_add(Duration::from_secs(30));
        let step = run.turn(AttemptInput::Timer);
        let effects = run.apply(step);
        if lost {
            assert!(
                matches!(failure(&effects),Some(TaskExecutionError::NodeExecutionUnobservable{state:Loss::Transport("eof"),backend}) if *backend==run.task(0).worker_process_id()),
                "{effects:?}"
            );
        } else {
            assert!(
                matches!(failure(&effects),Some(TaskExecutionError::Schedule(detail)) if detail.contains("required root terminal control")),
                "{effects:?}"
            );
        }
    }
}

#[derive(Clone, Copy, Debug)]
enum Settling {
    Drive,
    SealRequest,
    TerminalControl,
}

/// Apply both facts, then let the named input decide what the loss means.
fn settle_lost_source(
    input: novarocks_attempt::start::AttemptStart,
    settling: Settling,
    order: &str,
) -> Vec<AttemptEffect> {
    let (mut run, streams, send, op) = install_graph(input);
    run.send(send, accepted(&op));
    for item in order.chars() {
        let input = match item {
            'F' => observe(&run, &streams[1], 1, TaskState::Finished),
            'L' => foreign(&run, &streams[2]),
            'S' => AttemptInput::Port(LogicalToAttempt {
                activation: run.activation,
                body: match settling {
                    Settling::Drive => continue,
                    Settling::SealRequest => LogicalToAttemptBody::SealRequest,
                    Settling::TerminalControl => {
                        LogicalToAttemptBody::TerminalControlDemand { root: run.task(0) }
                    }
                },
            }),
            _ => unreachable!(),
        };
        run.core.apply(run.now, input).unwrap();
    }
    let step = run.core.drive(run.now).unwrap();
    run.apply(step)
}

const SETTLINGS: [Settling; 3] = [
    Settling::Drive,
    Settling::SealRequest,
    Settling::TerminalControl,
];

fn ordinary_source() -> novarocks_attempt::start::AttemptStart {
    start_graph(
        &[(1, 1), (2, 2), (3, 3)],
        &[(DemandDriven, &[1], &[0]), (DemandDriven, &[2], &[1])],
    )
}

#[test]
fn losing_a_source_whose_consumer_finished_in_the_same_turn_is_harmless() {
    for settling in SETTLINGS {
        for order in ["FLS", "LFS"] {
            let effects = settle_lost_source(ordinary_source(), settling, order);
            assert!(
                failure(&effects).is_none(),
                "{settling:?} {order} {effects:?}"
            );
        }
    }
}

#[test]
fn losing_a_source_that_is_still_needed_fails_the_attempt() {
    let with_active_peer = || {
        start_graph(
            &[(1, 1), (2, 2), (3, 3), (4, 3)],
            &[
                (DemandDriven, &[1], &[0]),
                (DemandDriven, &[2], &[1]),
                (DemandDriven, &[3], &[0]),
            ],
        )
    };
    let needing_every_terminal = || {
        let mut input = ordinary_source();
        input.plan.require_all_task_terminals = true;
        input
    };
    let expect_lost = |effects: &[AttemptEffect], context: &str| {
        assert!(
            matches!(
                failure(effects),
                Some(TaskExecutionError::NodeExecutionUnobservable { .. })
            ),
            "{context} {effects:?}"
        );
    };
    for settling in SETTLINGS {
        for order in ["FLS", "LFS"] {
            for (reason, input) in [
                ("active peer", with_active_peer()),
                ("strict reader", start()),
                ("required terminal", needing_every_terminal()),
            ] {
                let effects = settle_lost_source(input, settling, order);
                expect_lost(&effects, &format!("{reason} {settling:?} {order}"));
            }
        }
        // A later finish cannot change what an earlier request decided.
        if !matches!(settling, Settling::Drive) {
            let effects = settle_lost_source(ordinary_source(), settling, "LSF");
            expect_lost(&effects, &format!("late finish {settling:?}"));
        }
    }
}
