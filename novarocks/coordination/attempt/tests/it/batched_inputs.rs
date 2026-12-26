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
    AbortCause, ExchangeDeliveryRequirement::DemandDriven, SafeDetail, TaskFailure, TaskIdentity,
    TaskOutputFacts, TaskState, TaskStatus, TaskStatusVersion, TerminationDetail,
    failure::FailureProjection,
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

/// Close this stream and open the next one after its backoff.
fn reopen(
    run: &mut Run,
    action: novarocks_coordination_types::AttemptActionId,
    stream: &SubscriptionRequest,
) -> (
    novarocks_coordination_types::AttemptActionId,
    SubscriptionRequest,
) {
    let step = run.turn(frame(run, stream, ObservationEvent::Closed));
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
    opening(&run.apply(step))
}

fn break_past_the_error_window(
    run: &mut Run,
    mut action: novarocks_coordination_types::AttemptActionId,
    mut stream: SubscriptionRequest,
) {
    for _ in 0..2 {
        (action, stream) = reopen(run, action, &stream);
    }
    let step = run.turn(frame(run, &stream, ObservationEvent::Closed));
    let effects = run.apply(step);
    let lost = stream.node_execution.worker_process_id();
    assert!(
        matches!(
            failure(&effects),
            Some(TaskExecutionError::NodeExecutionUnobservable {
                state: Loss::Transport("eof"),
                backend,
            }) if *backend == lost
        ),
        "{effects:?}"
    );
}

#[test]
fn repeated_breaks_only_end_observation_after_the_error_window() {
    let (mut run, (action, stream)) = running();
    break_past_the_error_window(&mut run, action, stream);
}

fn demand(run: &Run) -> AttemptInput {
    AttemptInput::Port(LogicalToAttempt {
        activation: run.activation,
        body: LogicalToAttemptBody::TerminalControlDemand { root: run.task(0) },
    })
}

fn selected(effects: &[AttemptEffect]) -> Option<TaskIdentity> {
    effects.iter().find_map(|effect| match &effect.body {
        EffectBody::Port(port) => match &port.body {
            Output::AttemptTerminal(AttemptTerminal::Failed(AttemptFailure::SelectedTask(
                selected,
            ))) => Some(selected.identity()),
            _ => None,
        },
        _ => None,
    })
}

/// Every Task exists, so no send is left whose own window could expire.
fn created_streams() -> (Run, [SubscriptionRequest; 3]) {
    let (mut run, streams) = streams();
    for n in 0..3 {
        run.create(n, TaskStatus::created(run.task(n)));
    }
    (run, streams)
}

/// Nothing may fail the attempt while its root can still name the cause.
fn assert_waits(run: &mut Run, input: AttemptInput) {
    let step = run.turn(input);
    let effects = run.apply(step);
    assert!(failure(&effects).is_none() && selected(&effects).is_none());
    run.now = run.now.saturating_add(Duration::from_secs(3600));
    let step = run.turn(AttemptInput::Timer);
    let effects = run.apply(step);
    assert!(
        failure(&effects).is_none() && selected(&effects).is_none(),
        "{effects:?}"
    );
}

#[test]
fn an_early_result_end_without_a_cause_fails_once_the_root_has_finished() {
    for demand_first in [false, true] {
        let (mut run, streams) = streams();
        let mut pair = [status(&run, &streams, 0, TaskState::Finished), demand(&run)];
        if demand_first {
            pair.swap(0, 1);
        }
        for input in pair {
            run.core.apply(run.now, input).unwrap();
        }
        let step = run.core.drive(run.now).unwrap();
        let effects = run.apply(step);
        let Some(TaskExecutionError::Execution(cause)) = failure(&effects) else {
            panic!("{effects:?}");
        };
        assert_eq!(
            cause.fact,
            QueryFailureReason::ResultProtocol.failure_fact()
        );
        assert_eq!(
            cause.site,
            AttemptFailureSite::RootRead { root: run.task(0) }
        );
    }
}

#[test]
fn an_early_result_end_takes_the_cause_from_the_same_turn() {
    for demand_first in [false, true] {
        let (mut run, streams) = streams();
        let mut pair = [status(&run, &streams, 0, TaskState::Failed), demand(&run)];
        if demand_first {
            pair.swap(0, 1);
        }
        for input in pair {
            run.core.apply(run.now, input).unwrap();
        }
        let step = run.core.drive(run.now).unwrap();
        assert_eq!(selected(&run.apply(step)), Some(run.task(0)));
    }
}

#[test]
fn an_early_result_end_waits_for_a_running_root_to_name_the_cause() {
    let (mut run, streams) = created_streams();
    let input = demand(&run);
    assert_waits(&mut run, input);
    let step = run.turn(status(&run, &streams, 0, TaskState::Failed));
    assert_eq!(selected(&run.apply(step)), Some(run.task(0)));
}

#[test]
fn an_early_result_end_waits_past_a_derived_failure_for_its_origin() {
    let (mut run, streams) = created_streams();
    let derived = TaskStatus::try_new_with_installed(
        run.task(0),
        TaskStatusVersion::new(4).unwrap(),
        TaskState::Aborted,
        Some(TerminationDetail::Aborted(AbortCause::PeerTaskFailed)),
        TaskOutputFacts::new(false),
        true,
    )
    .unwrap();
    let derived = frame(
        &run,
        &streams[0],
        ObservationEvent::Fact {
            source_revision: None,
            fact: ObservationFact::Status(derived),
        },
    );
    run.core.apply(run.now, derived).unwrap();
    let input = demand(&run);
    assert_waits(&mut run, input);
    let step = run.turn(status(&run, &streams, 1, TaskState::Failed));
    assert_eq!(selected(&run.apply(step)), Some(run.task(1)));
}

#[test]
fn an_early_result_end_survives_a_reconnect_that_brings_the_cause() {
    let (mut run, (action, stream)) = running();
    let step = run.turn(demand(&run));
    run.apply(step);
    let (_, stream) = reopen(&mut run, action, &stream);
    let step = run.turn(observe(&run, &stream, 0, TaskState::Failed));
    assert_eq!(selected(&run.apply(step)), Some(run.task(0)));
}

#[test]
fn an_early_result_end_on_a_lost_worker_reports_the_lost_worker() {
    let (mut run, (action, stream)) = running();
    let step = run.turn(demand(&run));
    run.apply(step);
    break_past_the_error_window(&mut run, action, stream);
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
