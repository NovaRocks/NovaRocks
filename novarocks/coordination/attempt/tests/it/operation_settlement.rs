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

use super::fixtures::*;
use novarocks_attempt::{
    AttemptCore, AttemptStep, effect::*, input::*, observation::SubscriptionRequest,
};
use novarocks_coordination_types::{AttemptActionId as Action, MonotonicInstant as Time};
use novarocks_execution_types::{
    ExchangeDeliveryRequirement, ExchangeEdgeId, OperationKind, OperationOutcome,
    TaskDomainReceipt, TaskOutputFacts, TaskState, TaskStatus, TaskStatusVersion,
    UpdateTaskReceipt,
};
use std::time::Duration;

pub(super) fn observe(
    run: &Run,
    stream: &SubscriptionRequest,
    index: usize,
    state: TaskState,
) -> AttemptInput {
    let status = TaskStatus::try_new_with_installed(
        run.task(index),
        TaskStatusVersion::new(4).unwrap(),
        state,
        None,
        TaskOutputFacts::new(state == TaskState::Finished),
        true,
    )
    .unwrap();
    AttemptInput::Executor(ExecutorFact::Observations(
        ObservationBatch::new(vec![ReceivedObservation {
            node_execution: stream.node_execution,
            generation: stream.generation,
            received_at: run.now,
            opening: ObservationOpening {
                started_at: run.now,
                opened_at: Some(run.now),
            },
            event: ObservationEvent::Fact {
                source_revision: None,
                fact: ObservationFact::Status(status),
            },
        }])
        .unwrap(),
    ))
}

pub(super) fn sends(effects: &[AttemptEffect]) -> impl Iterator<Item = (Action, &OperationIntent)> {
    effects
        .iter()
        .filter_map(|e| match &e.body {
            EffectBody::SendBatch { batch } => Some(batch.items().iter().map(|op| (e.id, op))),
            _ => None,
        })
        .flatten()
}

pub(super) fn accepted(op: &OperationIntent) -> OperationReply {
    let ack = match op {
        OperationIntent::UpdateTask {
            identity, domain, ..
        } => {
            let receipt = match domain.as_ref() {
                TaskDomainIntent::OpenExchangeEdges { edges } => {
                    TaskDomainReceipt::OpenExchangeEdges {
                        opened: edges.clone(),
                    }
                }
                TaskDomainIntent::CloseExchangeDestination { destinations } => {
                    TaskDomainReceipt::CloseExchangeDestination {
                        destinations: destinations.clone(),
                    }
                }
                _ => unreachable!(),
            };
            AckPayload::Update(UpdateTaskReceipt::new(*identity, receipt))
        }
        OperationIntent::CancelTask(_) => AckPayload::None,
        _ => unreachable!(),
    };
    worker(op, OperationOutcome::Accepted, ack)
}

fn installed(demand_driven: bool) -> (Run, [SubscriptionRequest; 3], Action, OperationIntent) {
    let mut input = start();
    if demand_driven {
        input
            .plan
            .graph
            .edges
            .get_mut(&ExchangeEdgeId::new(2).unwrap())
            .unwrap()
            .delivery = ExchangeDeliveryRequirement::DemandDriven;
    }
    install_graph(input)
}

// Two consumers of the upstream stage. Closing the middle one still leaves
// the root consuming on its own edge.
pub(super) fn branching() -> (Run, [SubscriptionRequest; 3], Action, OperationIntent) {
    let mut input = start();
    let graph = &mut input.plan.graph;
    let second = graph
        .edges
        .get_mut(&ExchangeEdgeId::new(2).unwrap())
        .unwrap();
    second.delivery = ExchangeDeliveryRequirement::DemandDriven;
    let mut third = second.clone();
    third.edge = ExchangeEdgeId::new(3).unwrap();
    third.destination_node = novarocks_execution_types::descriptor::FragmentNodeId::new(3);
    third.destinations = Box::new([graph.root]);
    third.consumer_stage = graph.root.stage_id();
    graph.edges.insert(third.edge, third);
    install_graph(input)
}

fn install_graph(
    input: novarocks_attempt::start::AttemptStart,
) -> (Run, [SubscriptionRequest; 3], Action, OperationIntent) {
    let mut run = Run::from_start(input);
    let streams = std::array::from_fn(|n| {
        run.confirm(n)
            .into_iter()
            .find_map(|e| match e.body {
                EffectBody::OpenSubscription(stream) => Some(*stream),
                _ => None,
            })
            .unwrap()
    });
    let mut upstream = None;
    for n in 0..3 {
        let effects = run.create(n, TaskStatus::created(run.task(n)).with_installed());
        for (send, op) in sends(&effects) {
            if op.worker_process_id() == run.task(2).worker_process_id() {
                upstream = Some((send, op.clone()));
            } else {
                run.send(send, accepted(op));
            }
        }
    }
    let (send, op) = upstream.unwrap();
    (run, streams, send, op)
}

fn success(run: &mut Run, step: AttemptStep) -> Vec<AttemptEffect> {
    assert!(
        matches!(step.round_result, Some(Ok(()))),
        "{:?}",
        step.round_result
    );
    run.apply(step)
}

fn past_deadline(run: &mut Run, deadline: Time, op: &OperationIntent) {
    run.now = deadline.saturating_add(Duration::from_millis(1));
    let step = run.turn(AttemptInput::Timer);
    let effects = success(run, step);
    assert!(!sends(&effects).any(|(_, item)| item.operation_id() == op.operation_id()));
}

#[test]
fn a_terminal_task_settles_a_waiting_update_and_its_sibling_outlives_the_old_deadline() {
    let (mut run, streams, send, op) = installed(false);
    let end = run.first[2].1.deadline;
    run.send(send, lost(&op));
    let step = run.turn(observe(&run, &streams[2], 2, TaskState::Finished));
    success(&mut run, step);
    past_deadline(&mut run, end, &op);
    for cancel in [false, true] {
        let (mut run, streams, send, op) = if cancel { installed(true) } else { branching() };
        let end = run.first[2].1.deadline;
        run.send(send, accepted(&op));
        let step = run.turn(observe(&run, &streams[1], 1, TaskState::Finished));
        let effects = success(&mut run, step);
        let (send, control) = sends(&effects)
            .find(|(_, o)| {
                o.requires_control_progress()
                    && o.worker_process_id() == op.worker_process_id()
                    && (o.kind() == OperationKind::CancelTask) == cancel
            })
            .unwrap();
        run.send(send, lost(control));
        let step = run.turn(observe(&run, &streams[2], 2, TaskState::Finished));
        success(&mut run, step);
        past_deadline(&mut run, end, control);
    }
}

#[test]
fn a_withdrawn_task_settles_its_waiting_update_without_a_terminal() {
    for timing in 0..3 {
        let (mut run, streams, send, op) = installed(true);
        let end = run.first[2].1.deadline;
        run.send(send, lost(&op));
        let retry = run.core.next_deadline().unwrap();
        assert!(retry > run.now && retry < end);
        run.now = [run.now.saturating_add(Duration::from_millis(1)), retry, end][timing];
        let step = run.turn(observe(&run, &streams[1], 1, TaskState::Flushing));
        let effects = success(&mut run, step);
        let mut cancelled = false;
        for (send, item) in sends(&effects) {
            assert_ne!(item.operation_id(), op.operation_id());
            cancelled |= item.kind() == OperationKind::CancelTask;
            run.send(send, accepted(item));
        }
        assert!(cancelled, "{effects:?}");
        // The subscription has its own clock. Compare against the same turn
        // with an already settled update, including any subscription wake.
        let (mut control, streams, send, done) = installed(true);
        control.send(send, accepted(&done));
        control.now = run.now;
        let step = control.turn(observe(&control, &streams[1], 1, TaskState::Flushing));
        for (send, item) in sends(&success(&mut control, step)) {
            control.send(send, accepted(item));
        }
        assert_eq!(run.core.next_deadline(), control.core.next_deadline());
        past_deadline(&mut run, end, &op);
        assert!(run.core.next_deadline().is_none_or(|at| at > end));
    }
}

fn report(send: Action, reply: OperationReply) -> AttemptInput {
    AttemptInput::Executor(ExecutorFact::Operation(OperationObservation {
        generation: send,
        reply,
        reply_contract_violation: false,
    }))
}
fn creating() -> (Run, SubscriptionRequest, Action, OperationIntent) {
    let mut run = Run::start();
    for n in 0..2 {
        run.confirm(n);
        run.create(n, TaskStatus::created(run.task(n)));
    }
    let stream = run
        .confirm(2)
        .into_iter()
        .find_map(|e| match e.body {
            EffectBody::OpenSubscription(s) => Some(*s),
            _ => None,
        })
        .unwrap();
    let (send, batch) = run.first[2].clone();
    (run, stream, send, batch.items()[0].clone())
}

#[derive(Clone, Copy)]
enum Request {
    Create,
    Update,
    Withdraw,
    Cancel,
}
const REQUESTS: [Request; 4] = [
    Request::Create,
    Request::Update,
    Request::Withdraw,
    Request::Cancel,
];

fn dispatched(request: Request) -> (Run, Action, OperationIntent) {
    if matches!(request, Request::Create) {
        let (run, _, send, item) = creating();
        return (run, send, item);
    }
    let (mut run, streams, send, update) = if matches!(request, Request::Withdraw) {
        branching()
    } else {
        installed(true)
    };
    if matches!(request, Request::Update) {
        return (run, send, update);
    }
    run.send(send, accepted(&update));
    let step = run.turn(observe(&run, &streams[1], 1, TaskState::Finished));
    let effects = success(&mut run, step);
    let (send, control) = sends(&effects)
        .find(|(_, op)| {
            op.worker_process_id() == update.worker_process_id() && op.requires_control_progress()
        })
        .unwrap();
    assert_eq!(
        control.kind() == OperationKind::CancelTask,
        matches!(request, Request::Cancel)
    );
    (run, send, control.clone())
}

fn retry(run: &mut Run, original: &OperationIntent, end: Time) -> Action {
    run.now = run.core.next_deadline().unwrap();
    assert!(run.now < end);
    let step = run.turn(AttemptInput::Timer);
    let effects = success(run, step);
    let mut batch = effects.iter().filter_map(|e| match &e.body {
        EffectBody::SendBatch { batch } => Some((e.id, batch)),
        _ => None,
    });
    let (send, items) = batch.next().expect("original operation should retry");
    assert!(batch.next().is_none());
    assert_eq!(items.deadline, end);
    let [item] = items.items() else {
        panic!("unexpected retry {items:?}")
    };
    assert_eq!(item.operation_id(), original.operation_id());
    match (original, item) {
        (
            OperationIntent::CreateTask {
                identity: a,
                creation: x,
                ..
            },
            OperationIntent::CreateTask {
                identity: b,
                creation: y,
                ..
            },
        ) => assert_eq!((a, x), (b, y)),
        (
            OperationIntent::UpdateTask {
                identity: a,
                domain: x,
                ..
            },
            OperationIntent::UpdateTask {
                identity: b,
                domain: y,
                ..
            },
        ) => {
            assert_eq!(a, b);
            assert!(std::sync::Arc::ptr_eq(x, y));
        }
        (OperationIntent::CancelTask(a), OperationIntent::CancelTask(b)) => {
            assert_eq!((a.identity(), a.reason()), (b.identity(), b.reason()))
        }
        _ => panic!("changed request {item:?}"),
    }
    send
}

fn create_ack(item: &OperationIntent, status: TaskStatus) -> OperationReply {
    worker(
        item,
        OperationOutcome::Accepted,
        AckPayload::Create(Box::new(novarocks_execution_types::CreateTaskReceipt::new(
            status.identity(),
            status,
        ))),
    )
}

#[test]
fn each_operation_settles_once_after_two_unknown_results() {
    for request in REQUESTS {
        let (mut run, mut send, op) = dispatched(request);
        let end = run.first[2].1.deadline;
        for _ in 0..2 {
            run.send(send, lost(&op));
            let next = retry(&mut run, &op, end);
            assert_ne!(send, next);
            send = next;
        }
        let ack = if matches!(request, Request::Create) {
            create_ack(&op, TaskStatus::created(run.task(2)))
        } else {
            accepted(&op)
        };
        let step = run.turn(report(send, ack.clone()));
        success(&mut run, step);
        past_deadline(&mut run, end, &op);
        let step = run.turn(report(send, ack));
        assert!(
            matches!(step.round_result,Some(Err(novarocks_attempt::failure::AttemptFailure::TaskProtocol(ref e))) if matches!(e.as_ref(),novarocks_attempt::error::TaskExecutionError::UnknownOperation)),
            "{step:?}"
        );
    }
}

#[test]
fn retries_never_extend_the_original_deadline() {
    for request in REQUESTS {
        let (mut run, send, op) = dispatched(request);
        let end = run.first[2].1.deadline;
        run.send(send, lost(&op));
        let next = retry(&mut run, &op, end);
        run.send(next, lost(&op));
        run.now = end;
        let step = run.turn(AttemptInput::Timer);
        assert!(
            matches!(step.round_result,Some(Err(novarocks_attempt::failure::AttemptFailure::TaskProtocol(ref e))) if matches!(e.as_ref(),novarocks_attempt::error::TaskExecutionError::OperationDeadlineExpired{operation_id,..} if *operation_id==op.operation_id())),
            "{step:?}"
        );
        assert!(sends(&step.effects).all(|(_, item)| item.operation_id() != op.operation_id()));
    }
}

#[test]
fn a_create_reply_after_the_status_still_applies_its_newer_state() {
    let (mut run, stream, send, op) = creating();
    let step = run.turn(observe(&run, &stream, 2, TaskState::Running));
    let effects = success(&mut run, step);
    assert!(effects.iter().any(
        |e| matches!(e.body,EffectBody::ReleaseCreationPayload{task,..} if task==run.task(2))
    ));
    let finished = TaskStatus::try_new_with_installed(
        run.task(2),
        TaskStatusVersion::new(5).unwrap(),
        TaskState::Finished,
        None,
        TaskOutputFacts::new(true),
        true,
    )
    .unwrap();
    let effects = run.send(send, create_ack(&op, finished.clone()));
    assert!(effects.iter().any(|e|matches!(&e.body,EffectBody::Publish(Publication::ProtocolBatch(b)) if b.changes.iter().any(|r|r.status.as_ref()==Some(&finished)))));
    assert!(
        !effects
            .iter()
            .any(|e| matches!(e.body, EffectBody::ReleaseCreationPayload { .. }))
    );
}

#[test]
fn an_already_terminated_answer_follows_the_operation() {
    for proven in [true, false] {
        let (mut run, stream, send, op) = creating();
        if proven {
            let step = run.turn(observe(&run, &stream, 2, TaskState::Running));
            success(&mut run, step);
        }
        let step = run.turn(report(
            send,
            worker(&op, OperationOutcome::TerminalRejected, AckPayload::None),
        ));
        if proven {
            success(&mut run, step);
        } else {
            assert!(
                matches!(step.round_result,Some(Err(novarocks_attempt::failure::AttemptFailure::TaskProtocol(ref e))) if matches!(e.as_ref(),novarocks_attempt::error::TaskExecutionError::OperationFailed{kind:OperationKind::CreateTask,..})),
                "{step:?}"
            );
        }
    }
    let (mut run, streams, send, op) = installed(false);
    let step = run.turn(report(
        send,
        worker(&op, OperationOutcome::TerminalRejected, AckPayload::None),
    ));
    success(&mut run, step);
    let step = run.turn(observe(&run, &streams[2], 2, TaskState::Finished));
    success(&mut run, step);
}

#[test]
fn a_reply_after_the_terminal_status_keeps_its_own_verdict() {
    for scenario in 0..4 {
        let (mut run, streams, send, op) = installed(false);
        let step = run.turn(observe(&run, &streams[2], 2, TaskState::Finished));
        success(&mut run, step);
        let reply = match scenario {
            0 => accepted(&op),
            1 => worker(&op, OperationOutcome::IdentityMismatch, AckPayload::None),
            2 => lost(&op),
            _ => local(
                &op,
                LocalDispatchResult::IngressRejected(
                    novarocks_attempt::operation::IngressRejection::HandoffBlocked,
                ),
            ),
        };
        let step = run.turn(report(send, reply));
        if scenario == 1 {
            assert!(matches!(step.round_result, Some(Err(_))));
        } else {
            success(&mut run, step);
            let end = run.first[2].1.deadline;
            past_deadline(&mut run, end, &op);
        }
    }
}

fn local(op: &OperationIntent, result: LocalDispatchResult) -> OperationReply {
    let mut reply = lost(op);
    let OperationReplyResult::Local { result: actual, .. } = &mut reply.result else {
        unreachable!()
    };
    *actual = result;
    reply
}

pub(super) fn stop(run: &mut Run) -> AttemptStep {
    use novarocks_coordination_types::{
        AttemptStopReason, ExecutionFailure, ExecutionFailureSite, LogicalToAttempt,
        LogicalToAttemptBody, QueryFailureReason,
    };
    run.turn(AttemptInput::Port(LogicalToAttempt {
        activation: run.activation,
        body: LogicalToAttemptBody::Stop {
            reason: AttemptStopReason::LogicalExecutionFailed,
            failure: ExecutionFailure::from_input(
                novarocks_attempt::port_projection::failure_input(
                    QueryFailureReason::PreparationProtocol,
                    "original stop",
                    ExecutionFailureSite::Coordinator,
                ),
            ),
        },
    }))
}
#[test]
fn a_business_stop_settles_every_waiting_operation() {
    for request in REQUESTS {
        let (mut run, send, op) = dispatched(request);
        run.send(send, lost(&op));
        let due = run.core.next_deadline().unwrap();
        let step = stop(&mut run);
        assert!(step.stop_producing);
        run.now = due;
        let step = run.turn(AttemptInput::Timer);
        assert!(sends(&step.effects).all(|(_, item)| item.operation_id() != op.operation_id()));
        assert!(run.core.next_deadline().is_none_or(|at| at > due));
    }
}

#[test]
fn a_reply_after_the_deadline_is_accepted_once() {
    for request in REQUESTS {
        for outcome in 0..3 {
            let (mut run, send, op) = dispatched(request);
            run.now = run.first[2].1.deadline;
            let expired = run.turn(AttemptInput::Timer);
            assert!(
                matches!(expired.round_result,Some(Err(novarocks_attempt::failure::AttemptFailure::TaskProtocol(ref e))) if matches!(e.as_ref(),novarocks_attempt::error::TaskExecutionError::OperationDeadlineExpired{operation_id,..} if *operation_id==op.operation_id()))
            );
            run.apply(expired);
            let late = match outcome {
                0 => AttemptInput::Executor(ExecutorFact::Withdrawn {
                    effect: send,
                    outcome: WithdrawalOutcome::DefinitelyUnsent,
                }),
                1 => report(send, lost(&op)),
                _ => report(
                    send,
                    if matches!(request, Request::Create) {
                        create_ack(&op, TaskStatus::created(run.task(2)))
                    } else {
                        accepted(&op)
                    },
                ),
            };
            let step = run.turn(late);
            assert!(step.diagnostic_failure.is_none(), "{step:?}");
            assert!(matches!(step.round_result, Some(Ok(()))), "{step:?}");
            assert!(sends(&step.effects).all(|(_, item)| item.operation_id() != op.operation_id()));
            run.apply(step);
            let duplicate = run.turn(report(send, lost(&op)));
            assert!(
                matches!(duplicate.diagnostic_failure,Some(novarocks_attempt::failure::AttemptFailure::TaskProtocol(ref e)) if matches!(e.as_ref(),novarocks_attempt::error::TaskExecutionError::UnknownOperation)),
                "{duplicate:?}"
            );
        }
    }
}

#[test]
fn an_unsent_retry_preserves_the_prior_unknown() {
    for batch in [true, false] {
        let (mut run, _, send, op) = creating();
        let end = run.first[2].1.deadline;
        run.send(send, lost(&op));
        let next = retry(&mut run, &op, end);
        let input = if batch {
            AttemptInput::Executor(ExecutorFact::Withdrawn {
                effect: next,
                outcome: WithdrawalOutcome::DefinitelyUnsent,
            })
        } else {
            report(next, local(&op, LocalDispatchResult::DefinitelyUnsent))
        };
        let step = run.turn(input);
        if batch {
            success(&mut run, step);
            let replay = retry(&mut run, &op, end);
            assert_ne!(next, replay);
        } else {
            assert!(
                matches!(step.round_result,Some(Err(novarocks_attempt::failure::AttemptFailure::TaskProtocol(ref e))) if matches!(e.as_ref(),novarocks_attempt::error::TaskExecutionError::DispatchRejected{kind:OperationKind::CreateTask,..})),
                "{step:?}"
            );
        }
    }
}
