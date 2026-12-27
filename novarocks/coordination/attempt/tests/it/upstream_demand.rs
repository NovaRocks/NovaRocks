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
//! When the last consumer of a Task's output finishes, its producers stop.

use super::{fixtures::*, operation_settlement::*};
use novarocks_attempt::{
    AttemptCore, effect::*, error::TaskExecutionError, failure::AttemptFailure, input::*,
    observation::SubscriptionRequest, port_output::*, start::AttemptStart,
};
use novarocks_coordination_types::AttemptActionId as Action;
use novarocks_execution_types::{
    ExchangeDeliveryRequirement::DemandDriven, ExchangeEdgeId, OperationKind, TaskIdentity,
    TaskState, TaskStatus,
};
use std::time::Duration;

struct Flow {
    run: Run,
    streams: Vec<SubscriptionRequest>,
    /// The first update of every producer, still without a reply.
    waiting: Vec<(Action, OperationIntent)>,
    /// Creations that were sent and not answered.
    creating: Vec<(Action, OperationIntent)>,
}

fn target(op: &OperationIntent) -> TaskIdentity {
    match op {
        OperationIntent::CreateTask { identity, .. }
        | OperationIntent::UpdateTask { identity, .. } => *identity,
        OperationIntent::CancelTask(request) => request.identity(),
        _ => panic!("not a Task operation: {op:?}"),
    }
}

impl Flow {
    fn installed(input: AttemptStart) -> Self {
        Self::installed_except(input, None)
    }

    fn installed_except(input: AttemptStart, unanswered: Option<usize>) -> Self {
        let mut run = Run::from_start(input);
        let unanswered = unanswered.map(|task| run.task(task));
        let mut effects = Vec::new();
        let mut creating = Vec::new();
        for (send, batch) in run.first.clone() {
            effects.extend(run.send(send, confirmed(batch.header().unwrap())));
            for item in batch.items() {
                if Some(target(item)) == unanswered {
                    creating.push((send, item.clone()));
                    continue;
                }
                let installed = TaskStatus::created(target(item)).with_installed();
                effects.extend(run.send(send, create_ack(item, installed)));
            }
        }
        Self {
            waiting: sends(&effects)
                .map(|(send, op)| (send, op.clone()))
                .collect(),
            streams: effects
                .iter()
                .filter_map(|e| match &e.body {
                    EffectBody::OpenSubscription(stream) => Some(**stream),
                    _ => None,
                })
                .collect(),
            creating,
            run,
        }
    }

    /// Every producer has its edges open.
    fn open(input: AttemptStart) -> Self {
        Self::installed(input).accept_waiting()
    }

    fn accept_waiting(mut self) -> Self {
        for (send, op) in std::mem::take(&mut self.waiting) {
            self.run.send(send, accepted(&op));
        }
        self
    }

    fn see(&mut self, task: usize, state: TaskState) -> Vec<AttemptEffect> {
        let worker = self.run.task(task).worker_process_id();
        let stream = self
            .streams
            .iter()
            .find(|s| s.node_execution.worker_process_id() == worker)
            .unwrap();
        let step = self.run.turn(observe(&self.run, stream, task, state));
        self.run.apply(step)
    }

    /// The positions of the Tasks this turn cancels, in order.
    fn cancelled(&self, effects: &[AttemptEffect]) -> Vec<usize> {
        let mut tasks: Vec<_> = sends(effects)
            .filter(|(_, op)| op.kind() == OperationKind::CancelTask)
            .map(|(_, op)| target(op).task_id().get() as usize - 1)
            .collect();
        tasks.sort_unstable();
        tasks
    }

    fn accept(&mut self, effects: &[AttemptEffect]) -> Vec<AttemptEffect> {
        sends(effects)
            .flat_map(|(send, op)| self.run.send(send, accepted(op)))
            .collect()
    }
}

fn closed(effects: &[AttemptEffect]) -> Vec<(TaskIdentity, Vec<(ExchangeEdgeId, TaskIdentity)>)> {
    sends(effects)
        .filter_map(|(_, op)| match op {
            OperationIntent::UpdateTask {
                identity, domain, ..
            } => match domain.as_ref() {
                TaskDomainIntent::CloseExchangeDestination { destinations } => {
                    Some((*identity, destinations.clone()))
                }
                _ => None,
            },
            _ => None,
        })
        .collect()
}

fn reported(effects: &[AttemptEffect], task: TaskIdentity) -> Option<TaskState> {
    effects
        .iter()
        .filter_map(|e| match &e.body {
            EffectBody::Publish(Publication::ProtocolBatch(batch)) => Some(batch),
            _ => None,
        })
        .flat_map(|batch| batch.changes.iter())
        .filter_map(|change| change.status.as_ref())
        .filter(|status| status.identity() == task)
        .map(TaskStatus::state)
        .next_back()
}

fn failure(effects: &[AttemptEffect]) -> Option<&AttemptFailure> {
    effects.iter().find_map(|e| match &e.body {
        EffectBody::Port(port) => match &port.body {
            AttemptToLogicalBody::AttemptTerminal(AttemptTerminal::Failed(failure)) => {
                Some(failure)
            }
            _ => None,
        },
        _ => None,
    })
}

const CONSUMER: usize = 1;
const MIDDLE: usize = 2;
const SOURCE: usize = 3;
const PEER: usize = 4;

/// The Root reads the consumer and an unrelated peer. The consumer reads the
/// middle Task, which reads the source. Source and peer share a Worker.
fn chain() -> AttemptStart {
    start_graph(
        &[(1, 1), (2, 1), (3, 2), (4, 3), (5, 3)],
        &[
            (DemandDriven, &[CONSUMER], &[0]),
            (DemandDriven, &[MIDDLE], &[CONSUMER]),
            (DemandDriven, &[SOURCE], &[MIDDLE]),
            (DemandDriven, &[PEER], &[0]),
        ],
    )
}

#[test]
fn a_finished_consumer_stops_every_upstream_hop_in_the_same_turn() {
    let mut flow = Flow::open(chain());
    let effects = flow.see(CONSUMER, TaskState::Finished);
    assert_eq!(flow.cancelled(&effects), [MIDDLE, SOURCE]);
    assert!(closed(&effects).is_empty(), "{effects:?}");

    // An accepted cancellation is not the Task's terminal.
    let replies = flow.accept(&effects);
    for task in [MIDDLE, SOURCE] {
        assert!(
            reported(&replies, flow.run.task(task)).is_none_or(|state| !state.is_terminal()),
            "{replies:?}"
        );
    }

    let effects = flow.see(PEER, TaskState::Running);
    assert_eq!(
        reported(&effects, flow.run.task(PEER)),
        Some(TaskState::Running)
    );
    assert!(flow.cancelled(&effects).is_empty());
}

#[test]
fn a_shared_producer_stops_once_after_its_last_consumer_finishes() {
    const OTHER: usize = 2;
    const SHARED: usize = 3;
    // The two consumers read one edge, or one edge each.
    for one_edge in [true, false] {
        let mut links: Vec<(_, &[usize], &[usize])> = vec![(DemandDriven, &[SHARED], &[CONSUMER])];
        if one_edge {
            links[0].2 = &[CONSUMER, OTHER];
            links.push((DemandDriven, &[CONSUMER, OTHER], &[0]));
        } else {
            links.push((DemandDriven, &[SHARED], &[OTHER]));
            links.push((DemandDriven, &[CONSUMER], &[0]));
            links.push((DemandDriven, &[OTHER], &[0]));
        }
        let mut flow = Flow::open(start_graph(
            &[(1, 1), (2, 2), (if one_edge { 2 } else { 3 }, 2), (4, 3)],
            &links,
        ));

        let effects = flow.see(CONSUMER, TaskState::Finished);
        assert!(flow.cancelled(&effects).is_empty(), "{effects:?}");
        let edge = ExchangeEdgeId::new(1).unwrap();
        assert_eq!(
            closed(&effects),
            [(flow.run.task(SHARED), vec![(edge, flow.run.task(CONSUMER))])]
        );
        flow.accept(&effects);

        let effects = flow.see(OTHER, TaskState::Finished);
        assert_eq!(flow.cancelled(&effects), [SHARED]);
        assert!(closed(&effects).is_empty(), "{effects:?}");
        let replies = flow.accept(&effects);
        assert_eq!(sends(&replies).count(), 0);
        let step = flow.run.turn(AttemptInput::Timer);
        assert_eq!(sends(&success(&mut flow.run, step)).count(), 0);
    }
}

#[test]
fn neither_end_of_a_strict_edge_stops_with_its_consumer() {
    // Root reads the middle Task on demand, and the middle one drains the last.
    let mut flow = Flow::open(start());
    let effects = flow.see(0, TaskState::Finished);
    let withdrawn = (ExchangeEdgeId::new(1).unwrap(), flow.run.task(0));
    assert_eq!(closed(&effects), [(flow.run.task(1), vec![withdrawn])]);
    assert_eq!(sends(&effects).count(), 1, "{effects:?}");
    assert!(failure(&effects).is_none());
    flow.accept(&effects);
    let effects = flow.see(1, TaskState::Finished);
    assert_eq!(sends(&effects).count(), 0, "{effects:?}");
    assert!(failure(&effects).is_none());
}

#[test]
fn a_failed_consumer_fails_the_attempt_and_withdraws_nothing() {
    let mut flow = Flow::open(chain());
    let effects = flow.see(CONSUMER, TaskState::Failed);
    assert!(
        matches!(failure(&effects), Some(AttemptFailure::SelectedTask(task)) if task.identity() == flow.run.task(CONSUMER)),
        "{effects:?}"
    );
    assert!(flow.cancelled(&effects).is_empty(), "{effects:?}");
    assert!(closed(&effects).is_empty(), "{effects:?}");
}

#[test]
fn an_update_waiting_to_retry_ends_with_the_demand_for_its_task() {
    // The consumer finishes before the retry, when it is due, or when the
    // update expires.
    for timing in 0..3 {
        let mut flow = Flow::installed(chain());
        let end = flow.run.first[0].1.deadline;
        let mut lost_updates = Vec::new();
        for (send, op) in std::mem::take(&mut flow.waiting) {
            let task = target(&op);
            let silent =
                task == flow.run.task(SOURCE) || (task == flow.run.task(PEER) && timing != 2);
            if silent {
                flow.run.send(send, lost(&op));
                lost_updates.push(op);
            } else {
                flow.run.send(send, accepted(&op));
            }
        }
        let retry = flow.run.core.next_deadline().unwrap();
        assert!(retry > flow.run.now && retry < end);
        flow.run.now = [
            flow.run.now.saturating_add(Duration::from_millis(1)),
            retry,
            end,
        ][timing];

        let effects = flow.see(CONSUMER, TaskState::Finished);
        assert!(failure(&effects).is_none(), "{timing}: {effects:?}");
        assert_eq!(flow.cancelled(&effects), [MIDDLE, SOURCE], "{timing}");
        let source = lost_updates
            .iter()
            .find(|op| target(op) == flow.run.task(SOURCE))
            .unwrap();
        assert!(sends(&effects).all(|(_, op)| op.operation_id() != source.operation_id()));
        for (send, op) in sends(&effects).filter(|(_, op)| op.kind() == OperationKind::CancelTask) {
            flow.run.send(send, accepted(op));
        }
        if timing == 2 {
            past_deadline(&mut flow.run, end, source);
            continue;
        }

        // The peer is still needed, so its own update still expires.
        let peer = lost_updates
            .iter()
            .find(|op| target(op) == flow.run.task(PEER))
            .unwrap();
        flow.run.now = end;
        let step = flow.run.turn(AttemptInput::Timer);
        assert!(
            matches!(&step.round_result, Some(Err(AttemptFailure::TaskProtocol(e))) if matches!(e.as_ref(), TaskExecutionError::OperationDeadlineExpired { operation_id, .. } if *operation_id == peer.operation_id())),
            "{timing}: {step:?}"
        );
    }
}

#[test]
fn a_required_terminal_is_cancelled_once_when_custody_is_proven_late() {
    for receipt_first in [true, false] {
        let mut input = chain();
        input.plan.require_all_task_terminals = true;
        let mut flow = Flow::installed_except(input, Some(SOURCE)).accept_waiting();
        let effects = flow.see(CONSUMER, TaskState::Finished);
        assert_eq!(flow.cancelled(&effects), [MIDDLE]);
        flow.accept(&effects);

        let (send, create) = flow.creating.remove(0);
        let receipt = create_ack(&create, TaskStatus::created(target(&create)));
        let (first, second) = if receipt_first {
            let first = flow.run.send(send, receipt);
            flow.accept(&first);
            (first, flow.see(SOURCE, TaskState::Running))
        } else {
            let first = flow.see(SOURCE, TaskState::Running);
            flow.accept(&first);
            (first, flow.run.send(send, receipt))
        };
        assert_eq!(flow.cancelled(&first), [SOURCE], "{receipt_first}");
        assert!(flow.cancelled(&second).is_empty(), "{receipt_first}");
        assert!(failure(&second).is_none(), "{second:?}");
    }
}

/// One producer feeds two consumers, each over its own edge.
fn shared_source() -> AttemptStart {
    start_graph(
        &[(1, 1), (2, 2), (3, 1), (4, 3)],
        &[
            (DemandDriven, &[SOURCE], &[CONSUMER]),
            (DemandDriven, &[SOURCE], &[MIDDLE]),
            (DemandDriven, &[CONSUMER], &[0]),
            (DemandDriven, &[MIDDLE], &[0]),
        ],
    )
}

#[test]
fn a_released_close_ends_with_the_demand_for_its_producer() {
    for in_flight in [true, false] {
        for expiring in [true, false] {
            let mut flow = Flow::open(shared_source());
            let end = flow.run.first[0].1.deadline;
            let effects = flow.see(CONSUMER, TaskState::Finished);
            let (send, close) = sends(&effects).next().unwrap();
            assert_eq!(close.kind(), OperationKind::UpdateTask);
            if !in_flight {
                flow.run.send(send, lost(close));
            }
            if expiring {
                flow.run.now = end;
            }

            let effects = flow.see(MIDDLE, TaskState::Finished);
            let context = format!("in_flight={in_flight} expiring={expiring}");
            assert!(failure(&effects).is_none(), "{context} {effects:?}");
            assert_eq!(flow.cancelled(&effects), [SOURCE], "{context}");
            assert!(closed(&effects).is_empty(), "{context}");
            let replies = flow.accept(&effects);
            assert_eq!(sends(&replies).count(), 0, "{context}");

            if in_flight {
                let replies = flow.run.send(send, lost(close));
                assert_eq!(sends(&replies).count(), 0, "{context}");
                assert!(failure(&replies).is_none(), "{context}");
            }
            past_deadline(&mut flow.run, end, close);
        }
    }
}

#[test]
fn a_close_for_a_producer_still_in_use_is_replayed_until_it_expires() {
    let mut flow = Flow::open(shared_source());
    let end = flow.run.first[0].1.deadline;
    let effects = flow.see(CONSUMER, TaskState::Finished);
    let (send, close) = sends(&effects).next().unwrap();
    flow.run.send(send, lost(close));
    flow.run.now = flow.run.core.next_deadline().unwrap();
    assert!(flow.run.now < end);

    let step = flow.run.turn(AttemptInput::Timer);
    let effects = success(&mut flow.run, step);
    assert_eq!(sends(&effects).count(), 1);
    let (send, replayed) = sends(&effects).next().unwrap();
    assert_eq!(replayed.operation_id(), close.operation_id());
    let withdrawn = (ExchangeEdgeId::new(1).unwrap(), flow.run.task(CONSUMER));
    assert_eq!(closed(&effects), [(flow.run.task(SOURCE), vec![withdrawn])]);
    flow.run.send(send, lost(replayed));
    flow.run.now = end;
    let step = flow.run.turn(AttemptInput::Timer);
    assert!(
        matches!(&step.round_result, Some(Err(AttemptFailure::TaskProtocol(e))) if matches!(e.as_ref(), TaskExecutionError::OperationDeadlineExpired { operation_id, .. } if *operation_id == close.operation_id())),
        "{step:?}"
    );
}

#[test]
fn a_real_failure_after_the_cancellation_is_reported_unchanged() {
    let mut flow = Flow::open(chain());
    let effects = flow.see(CONSUMER, TaskState::Finished);
    flow.accept(&effects);
    let effects = flow.see(SOURCE, TaskState::Failed);
    assert!(
        matches!(failure(&effects), Some(AttemptFailure::SelectedTask(task)) if task.identity() == flow.run.task(SOURCE) && format!("{task:?}").contains("original task failure")),
        "{effects:?}"
    );
}
