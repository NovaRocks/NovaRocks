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
use novarocks_coordination_types::{
    AttemptActionId as Action, MonotonicInstant as Time, QueryFailureReason,
};
use novarocks_execution_types::{
    ExchangeDeliveryRequirement, ExchangeEdgeId, OperationKind, OperationOutcome, SafeDetail,
    StageId, TaskDomainReceipt, TaskFailure, TaskId, TaskIdentity, TaskOutputFacts, TaskState,
    TaskStatus, TaskStatusVersion, TerminationDetail, UpdateTaskReceipt,
    failure::FailureProjection,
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
        TaskStatusVersion::new(if state == TaskState::Finished { 5 } else { 4 }).unwrap(),
        state,
        (state == TaskState::Failed).then(|| {
            TerminationDetail::Failed(TaskFailure::new(
                QueryFailureReason::PreparationFailed.failure_fact(),
                SafeDetail::truncating("original task failure"),
            ))
        }),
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

pub(super) fn install_graph(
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

pub(super) fn success(run: &mut Run, step: AttemptStep) -> Vec<AttemptEffect> {
    assert!(
        matches!(step.round_result, Some(Ok(()))),
        "{:?}",
        step.round_result
    );
    run.apply(step)
}

pub(super) fn past_deadline(run: &mut Run, deadline: Time, op: &OperationIntent) {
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
        let step = run.turn(observe(&run, &streams[1], 1, TaskState::Finished));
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
        let step = control.turn(observe(&control, &streams[1], 1, TaskState::Finished));
        for (send, item) in sends(&success(&mut control, step)) {
            control.send(send, accepted(item));
        }
        assert_eq!(run.core.next_deadline(), control.core.next_deadline());
        past_deadline(&mut run, end, &op);
        assert!(run.core.next_deadline().is_none_or(|at| at > end));
    }
}

pub(super) fn report(send: Action, reply: OperationReply) -> AttemptInput {
    AttemptInput::Executor(ExecutorFact::Operation(OperationObservation {
        generation: send,
        reply,
        reply_contract_violation: false,
    }))
}
pub(super) fn creating() -> (Run, SubscriptionRequest, Action, OperationIntent) {
    let (mut run, header_send, _) = pending_header();
    let effects = run.confirm(2);
    let stream = effects
        .iter()
        .find_map(|e| match &e.body {
            EffectBody::OpenSubscription(s) => Some(**s),
            _ => None,
        })
        .unwrap();
    let (send, item) = sends(&effects).next().unwrap();
    assert_ne!(send, header_send);
    (run, stream, send, item.clone())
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

pub(super) fn create_ack(item: &OperationIntent, status: TaskStatus) -> OperationReply {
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
    let (mut run, mut send, header) = pending_header();
    for _ in 0..2 {
        run.send(send, lost(&header));
        let (next, batch) = replay_header(&mut run, &header);
        assert!(batch.items().is_empty());
        assert_ne!(send, next);
        send = next;
    }
    let step = run.turn(report(send, confirmed(&header)));
    let effects = success(&mut run, step);
    let (create_send, item) = sends(&effects).next().unwrap();
    let step = run.turn(report(
        create_send,
        create_ack(item, TaskStatus::created(run.task(2))),
    ));
    success(&mut run, step);
    let end = run.first[2].1.deadline;
    past_deadline(&mut run, end, &header);
    let step = run.turn(report(send, confirmed(&header)));
    assert!(
        matches!(step.round_result,Some(Err(novarocks_attempt::failure::AttemptFailure::TaskProtocol(ref e))) if matches!(e.as_ref(),novarocks_attempt::error::TaskExecutionError::UnknownOperation))
    );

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
    let (mut run, send, header) = pending_header();
    let step = run.turn(report(
        send,
        worker(
            &header,
            OperationOutcome::NodeExecutionTerminalReceipt,
            AckPayload::None,
        ),
    ));
    assert!(
        matches!(step.round_result,Some(Err(novarocks_attempt::failure::AttemptFailure::TaskProtocol(ref e))) if matches!(e.as_ref(),novarocks_attempt::error::TaskExecutionError::PreReadyHeaderRejected{..}))
    );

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
                    novarocks_attempt::operation::IngressRejection::DataJobsFull,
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

pub(super) fn local(op: &OperationIntent, result: LocalDispatchResult) -> OperationReply {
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
    for outcome in 0..3 {
        let (mut run, send, header) = pending_header();
        run.now = run.first[2].1.deadline;
        let expired = run.turn(AttemptInput::Timer);
        let (request, node_execution) = expired
            .effects
            .iter()
            .find_map(|e| match e.body {
                EffectBody::ObserveProcess {
                    request,
                    node_execution,
                } => Some((request, node_execution)),
                _ => None,
            })
            .unwrap();
        run.apply(expired);
        let stop = run.turn(AttemptInput::Executor(ExecutorFact::ProcessSnapshot {
            request,
            node_execution,
            sampled_at: run.now,
            observation: MembershipObservation::ExactOriginal,
        }));
        assert!(stop.stop_producing, "{stop:?}");
        run.apply(stop);
        let input = match outcome {
            0 => AttemptInput::Executor(ExecutorFact::Withdrawn {
                effect: send,
                outcome: WithdrawalOutcome::DefinitelyUnsent,
            }),
            1 => report(send, lost(&header)),
            _ => report(send, confirmed(&header)),
        };
        let step = run.turn(input);
        assert!(step.diagnostic_failure.is_none(), "{step:?}");
        run.apply(step);
        let duplicate = run.turn(report(send, lost(&header)));
        assert!(
            matches!(duplicate.diagnostic_failure,Some(novarocks_attempt::failure::AttemptFailure::TaskProtocol(ref e)) if matches!(e.as_ref(),novarocks_attempt::error::TaskExecutionError::UnknownOperation)),
            "{duplicate:?}"
        );
    }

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
        let (mut run, send, header) = pending_header();
        run.send(send, lost(&header));
        let (next, _) = replay_header(&mut run, &header);
        if batch {
            let step = run.turn(AttemptInput::Executor(ExecutorFact::Withdrawn {
                effect: next,
                outcome: WithdrawalOutcome::DefinitelyUnsent,
            }));
            success(&mut run, step);
            let (next, _) = replay_header(&mut run, &header);
            run.send(
                next,
                worker(&header, OperationOutcome::DomainConflict, AckPayload::None),
            );
        } else {
            let step = run.turn(report(
                next,
                local(&header, LocalDispatchResult::DefinitelyUnsent),
            ));
            assert!(matches!(step.round_result, Some(Err(_))), "{step:?}");
            run.apply(step);
        }
        require_cleanup(&mut run, &header);
    }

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

pub(super) fn pending_header() -> (Run, Action, OperationIntent) {
    let mut input = start();
    // The last Task fits alone, but not beside its header.
    input
        .plan
        .graph
        .tasks
        .get_mut(&TaskId::new(3).unwrap())
        .unwrap()
        .creation
        .size
        .reply = input.plan.transport.ordinary_response_max_bytes;
    let mut run = Run::from_start(input);
    for i in 0..2 {
        run.confirm(i);
        run.create(i, TaskStatus::created(run.task(i)));
    }
    let (send, batch) = run.first[2].clone();
    assert!(batch.items().is_empty());
    (run, send, batch.header().unwrap().clone())
}

pub(super) fn replay_header(run: &mut Run, original: &OperationIntent) -> (Action, DispatchBatch) {
    run.now = run.core.next_deadline().unwrap();
    let step = run.turn(AttemptInput::Timer);
    let effects = success(run, step);
    let mut batches = effects.into_iter().filter_map(|e| match e.body {
        EffectBody::SendBatch { batch } if batch.header().is_some() => Some((e.id, batch)),
        _ => None,
    });
    let (send, batch) = batches.next().expect("header must be replayed");
    assert!(batches.next().is_none());
    assert_eq!(batch.deadline, run.first[2].1.deadline);
    let OperationIntent::CreationHeader {
        node_execution,
        material,
        ..
    } = original
    else {
        unreachable!()
    };
    assert!(
        matches!(batch.header(),Some(OperationIntent::CreationHeader{envelope,node_execution:p,material:m})
        if p==node_execution && material==m && envelope.operation_id()==original.operation_id())
    );
    (send, batch)
}

fn require_cleanup(run: &mut Run, header: &OperationIntent) {
    use novarocks_attempt::port_output::AttemptToLogicalBody;
    use novarocks_coordination_types::{
        AttemptConvergenceClosure, AttemptConvergenceMode, LogicalToAttempt, LogicalToAttemptBody,
    };
    let OperationIntent::CreationHeader { node_execution, .. } = header else {
        unreachable!()
    };
    let deadline = run.now.saturating_add(Duration::from_secs(1));
    let step = run.turn(AttemptInput::Port(LogicalToAttempt {
        activation: run.activation,
        body: LogicalToAttemptBody::BeginConvergence {
            mode: AttemptConvergenceMode::Cleanup,
            remote_deadline: deadline,
            computation_ready: None,
            retain_diagnostics: false,
        },
    }));
    let mut effects = run.apply(step);
    assert!(sends(&effects).any(|(_,op)|matches!(op,OperationIntent::AbortNodeExecution(a) if a.node_execution()==*node_execution)));
    run.now = deadline;
    let step = run.turn(AttemptInput::Timer);
    effects.extend(run.apply(step));
    assert!(effects.iter().any(|e|matches!(&e.body,EffectBody::Port(m) if matches!(&m.body,AttemptToLogicalBody::ConvergenceProgress{closure:Some(c),..}
        if matches!(c.as_ref(),AttemptConvergenceClosure::RemoteTrackingEnded{resolved,..} if !resolved.contains_key(node_execution))
    ))),"{effects:?}");
}

#[test]
fn an_unknown_history_survives_every_later_refusal() {
    use OperationOutcome::*;
    for outcome in [
        OwnerFailed,
        OperationTimedOut,
        IdentityMismatch,
        NodeExecutionNotEstablished,
        NodeExecutionConflict,
        DomainConflict,
        NodeExecutionTerminalReceipt,
        InvalidStateOrRequest,
        TerminalRejected,
        Gone,
        ResourceExhausted,
        NotReady,
        ReplyCapacityExceeded,
    ] {
        let (mut run, send, header) = pending_header();
        run.send(send, lost(&header));
        let (next, _) = replay_header(&mut run, &header);
        let step = run.turn(report(next, worker(&header, outcome, AckPayload::None)));
        if outcome == IdentityMismatch {
            // A process sample is independent of the refusal.
            let (request, node_execution) = step
                .effects
                .iter()
                .find_map(|e| match e.body {
                    EffectBody::ObserveProcess {
                        request,
                        node_execution,
                    } => Some((request, node_execution)),
                    _ => None,
                })
                .unwrap();
            run.now = run.first[2].1.deadline;
            let reply = run.turn(AttemptInput::Executor(ExecutorFact::ProcessSnapshot {
                request,
                node_execution,
                sampled_at: run.now,
                observation: MembershipObservation::ExactOriginal,
            }));
            assert!(reply.stop_producing, "{reply:?}");
            run.apply(reply);
        } else {
            assert!(
                matches!(step.round_result, Some(Err(_))),
                "{outcome:?} {step:?}"
            );
            run.apply(step);
        }
        require_cleanup(&mut run, &header);
    }
}

#[test]
fn a_first_reply_that_proves_nothing_still_aborts_the_node() {
    for case in 0..3 {
        let (mut run, send, header) = pending_header();
        let reply = match case {
            0 => worker(&header, OperationOutcome::OwnerFailed, AckPayload::None),
            1 => worker(
                &header,
                OperationOutcome::Accepted,
                confirmed(run.first[0].1.header().unwrap())
                    .payload()
                    .clone(),
            ),
            _ => local(&header, LocalDispatchResult::UnclassifiedRejection),
        };
        let step = run.turn(report(send, reply));
        assert!(matches!(step.round_result, Some(Err(_))), "{step:?}");
        run.apply(step);
        require_cleanup(&mut run, &header);
    }
}

pub(super) fn withdrawable_source(sibling: bool) -> (Run, SubscriptionRequest) {
    source_with_peer(sibling.then_some(ExchangeDeliveryRequirement::MustDrain))
}

pub(super) fn source_with_peer(
    peer: Option<ExchangeDeliveryRequirement>,
) -> (Run, SubscriptionRequest) {
    let mut input = start();
    let graph = &mut input.plan.graph;
    graph
        .edges
        .get_mut(&ExchangeEdgeId::new(2).unwrap())
        .unwrap()
        .delivery = ExchangeDeliveryRequirement::DemandDriven;
    if let Some(delivery) = peer {
        let mut extra = graph.tasks[&TaskId::new(3).unwrap()].clone();
        let task = TaskIdentity::new(
            graph.root.query_execution_id(),
            StageId::new(4).unwrap(),
            TaskId::new(4).unwrap(),
            extra.node_execution.worker_process_id(),
        );
        extra.identity = task;
        extra.fragment_id = 4;
        extra.creation.resource = novarocks_attempt::start::PayloadRef(id(45));
        graph.tasks.insert(task.task_id(), extra);
        graph.stages.insert(task.stage_id(), Box::new([task]));
        let destination = if delivery == ExchangeDeliveryRequirement::MustDrain {
            1
        } else {
            2
        };
        let mut edge = graph.edges[&ExchangeEdgeId::new(destination).unwrap()].clone();
        edge.edge = ExchangeEdgeId::new(3).unwrap();
        edge.producer_stage = task.stage_id();
        edge.producers = Box::new([task]);
        edge.destination_node = novarocks_execution_types::descriptor::FragmentNodeId::new(3);
        edge.delivery = delivery;
        graph.edges.insert(edge.edge, edge);
    }
    let mut run = Run::from_start(input);
    run.confirm(0);
    let stream = run
        .confirm(1)
        .into_iter()
        .find_map(|e| match e.body {
            EffectBody::OpenSubscription(s) => Some(*s),
            _ => None,
        })
        .unwrap();
    for i in 0..2 {
        for (send, item) in sends(&run.create(i, TaskStatus::created(run.task(i)).with_installed()))
        {
            run.send(send, accepted(item));
        }
    }
    (run, stream)
}

pub(super) fn stand_down(run: &mut Run, stream: &SubscriptionRequest) -> Vec<AttemptEffect> {
    let step = run.turn(observe(run, stream, 1, TaskState::Finished));
    success(run, step)
}

#[test]
fn a_header_replay_drops_only_definitely_unsent_tasks() {
    let (mut run, _) = withdrawable_source(true);
    let (send, batch) = run.first[2].clone();
    run.send(send, lost(batch.header().unwrap()));
    run.now = run.now.saturating_add(Duration::from_millis(200));
    let step = run.turn(AttemptInput::Timer);
    let effects = success(&mut run, step);
    assert!(
        !effects
            .iter()
            .any(|e| matches!(&e.body, EffectBody::SendBatch{batch} if batch.header().is_some()))
    );
    run.send(send, lost(&batch.items()[0]));
    let effects = run.send(send, lost(&batch.items()[1]));
    assert!(effects.iter().any(|e| matches!(&e.body,EffectBody::SendBatch{batch:again} if again.header().is_some() && again.operations.iter().map(OperationIntent::operation_id).eq(batch.operations.iter().map(OperationIntent::operation_id)))));

    for withdrawn_first in [false, true] {
        for unknown in [false, true] {
            let (mut run, stream) = withdrawable_source(true);
            let (send, batch) = run.first[2].clone();
            assert_eq!(batch.items().len(), 2);
            if withdrawn_first {
                stand_down(&mut run, &stream);
            }
            if unknown {
                for op in &batch.operations {
                    run.send(send, lost(op));
                }
            } else {
                let step = run.turn(AttemptInput::Executor(ExecutorFact::Withdrawn {
                    effect: send,
                    outcome: WithdrawalOutcome::DefinitelyUnsent,
                }));
                success(&mut run, step);
            }
            if !withdrawn_first {
                stand_down(&mut run, &stream);
            }
            let (_, retry) = replay_header(&mut run, batch.header().unwrap());
            let ids = |items: &[OperationIntent]| {
                items
                    .iter()
                    .map(OperationIntent::operation_id)
                    .collect::<Vec<_>>()
            };
            assert_eq!(
                ids(retry.items()),
                ids(&batch.items()[usize::from(!unknown)..]),
                "withdrawn_first={withdrawn_first} unknown={unknown}"
            );
        }
    }
}

#[test]
fn an_unneeded_create_is_proven_before_its_cancel_while_a_sibling_runs() {
    for status_first in [true, false] {
        let (mut run, stream) = withdrawable_source(true);
        let (send, batch) = run.first[2].clone();
        for op in &batch.operations {
            run.send(send, lost(op));
        }
        let no_cancel = |effects: &[AttemptEffect]| {
            assert!(sends(effects).all(|(_, op)| op.kind() != OperationKind::CancelTask))
        };
        no_cancel(&stand_down(&mut run, &stream));
        let (send, retry) = replay_header(&mut run, batch.header().unwrap());
        let effects = run.send(send, confirmed(retry.header().unwrap()));
        no_cancel(&effects);
        let stream = effects
            .into_iter()
            .find_map(|e| match e.body {
                EffectBody::OpenSubscription(s) => Some(*s),
                _ => None,
            })
            .unwrap();
        let task = run.task(2);
        let ack = create_ack(&retry.items()[0], TaskStatus::created(task));
        let proof = if status_first {
            observe(&run, &stream, 2, TaskState::Running)
        } else {
            report(send, ack.clone())
        };
        let step = run.turn(proof);
        let effects = success(&mut run, step);
        assert!(
            sends(&effects)
                .any(|(_, op)| matches!(op,OperationIntent::CancelTask(c) if c.identity()==task)),
            "{effects:?}"
        );
        if status_first {
            no_cancel(&run.send(send, ack));
        }
        let OperationIntent::CreateTask { identity, .. } = retry.items()[1] else {
            unreachable!()
        };
        let step = run.turn(report(
            send,
            create_ack(
                &retry.items()[1],
                TaskStatus::created(identity).with_installed(),
            ),
        ));
        no_cancel(&success(&mut run, step));
    }
}
