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

//! First sends retain the exact task and header identities and both wire bounds.

use super::*;
#[test]
fn dispatch_continuation_preserves_original_effects_and_settlement_order() {
    let (core, step) = boot(start());
    let mut headers = BTreeSet::new();
    let mut sent = BTreeSet::new();
    assert!(step.effects.windows(2).all(|pair| pair[0].id < pair[1].id));
    for effect in step.effects {
        match effect.body {
            EffectBody::Port(message) => {
                if let Output::HeaderDispatch {
                    send,
                    settlement: Settlement::TransportOwned,
                    ..
                } = message.body
                {
                    assert!(headers.insert(send));
                }
            }
            EffectBody::SendBatch { batch } => {
                assert!(headers.remove(&effect.id));
                assert_eq!(batch.items().len(), 1);
                assert_eq!(batch.header().unwrap().kind(), Kind::CreationHeader);
                assert!(sent.insert(batch.backend));
                assert_eq!(batch.deadline, core.now.saturating_add(core.budget));
            }
            _ => {}
        }
    }
    assert_eq!(sent.len(), 3);
    assert!(headers.is_empty());
}
#[test]
fn first_batch_may_be_header_only_but_every_individual_operation_must_fit() {
    for reply in [false, true] {
        let mut input = start();
        if reply {
            input.plan.transport.ordinary_response_max_bytes = 256;
        } else {
            input.plan.transport.ordinary_request_max_bytes = 261;
        }
        let mut valid = start();
        valid.plan = input.plan.clone();
        let (_, step) = boot(valid);
        assert_eq!(batches(&step).count(), 3);
        assert!(
            batches(&step).all(|(_, batch)| batch.items().is_empty() && batch.header().is_some())
        );
        if reply {
            input.plan.transport.ordinary_response_max_bytes -= 1;
        } else {
            input.plan.transport.ordinary_request_max_bytes -= 1;
        }
        let (_, refused) = boot(input);
        assert!(refused.stop_producing);
        assert_eq!(batches(&refused).count(), 0);
        let Some(Err(AttemptFailure::TaskProtocol(error))) = refused.round_result else {
            panic!("expected the indivisible operation to be refused before sending");
        };
        let actual = if reply { 256 } else { 261 };
        assert_eq!(
            *error,
            Error::Capacity(crate::error::CapacityBound::OperationBytes {
                actual,
                limit: actual - 1,
            })
        );
    }
}

#[test]
fn same_batch_preserves_suffix_verdict_and_first_error_before_qa_settlement() {
    use crate::operation::OperationDispatchResult;
    use novarocks_execution_types::{CreateTaskReceipt, TaskStatus};
    let (mut core, step) = boot(start());
    let (send, batch) = batches(&step).next().unwrap();
    let header = batch.header().unwrap();
    let item = &batch.items()[0];
    let OperationIntent::CreateTask { identity: task, .. } = *item else {
        unreachable!()
    };
    let p = core
        .execution
        .graph()
        .node_execution_on_backend(batch.backend)
        .unwrap();
    core.apply(
        core.now,
        AttemptInput::Executor(ExecutorFact::Operation(OperationObservation {
            generation: send,
            reply_contract_violation: true,
            reply: confirmed(header),
        })),
    )
    .unwrap();
    assert!(
        core.execution
            .remote_node_execution(p)
            .unwrap()
            .acknowledged()
    );
    assert!(
        core.effects
            .iter()
            .all(|effect| !matches!(effect.body, EffectBody::SendBatch { .. }))
    );
    let reply = worker(
        item,
        OperationOutcome::Accepted,
        AckPayload::Create(Box::new(CreateTaskReceipt::new(
            task,
            TaskStatus::created(task),
        ))),
    );
    let result = core
        .turn(
            core.now,
            AttemptInput::Executor(ExecutorFact::Operation(OperationObservation {
                generation: send,
                reply_contract_violation: false,
                reply,
            })),
        )
        .unwrap();
    assert!(
        core.execution
            .task(task.task_id())
            .unwrap()
            .create_ownership_proven()
    );
    assert_eq!(batches(&result).count(), 0);
    let Some(Err(AttemptFailure::TaskProtocol(failure))) = result.round_result else {
        panic!("missing contract failure")
    };
    assert!(matches!(
        *failure,
        Error::DispatchRejected {
            kind: Kind::CreationHeader,
            result: OperationDispatchResult::ApplyReplyContractViolation
        }
    ));
}
#[test]
fn missing_item_records_unknown_and_does_not_issue_any_later_create() {
    let mut input = start();
    input.plan.transport.ordinary_response_max_bytes = 256;
    let (mut core, step) = boot(input);
    let (send, batch) = batches(&step).next().unwrap();
    let p = core
        .execution
        .graph()
        .node_execution_on_backend(batch.backend)
        .unwrap();
    let result = core
        .turn(
            core.now,
            AttemptInput::Executor(ExecutorFact::Operation(OperationObservation {
                generation: send,
                reply_contract_violation: true,
                reply: confirmed(batch.header().unwrap()),
            })),
        )
        .unwrap();
    assert!(
        core.execution
            .remote_node_execution(p)
            .unwrap()
            .acknowledged()
    );
    assert!(result.stop_producing);
    assert_eq!(batches(&result).count(), 0);
    assert!(result.round_result.unwrap().is_err());
}

#[test]
fn current_unsent_retracts_a_contributor_only_without_prior_unknown() {
    for unknown in [false, true] {
        let (mut core, initial) = boot(start());
        let (send, batch) = batches(&initial).next().unwrap();
        let item = &batch.items()[0];
        let OperationIntent::CreateTask { identity: task, .. } = *item else {
            unreachable!()
        };
        submit(&mut core, send, confirmed(batch.header().unwrap()));
        let send = if unknown {
            submit(&mut core, send, lost(item));
            let due = core.next_deadline().unwrap();
            let step = core.turn(due, AttemptInput::Timer).unwrap();
            let (retry, b) = batches(&step).next().unwrap();
            assert_eq!(b.items()[0].operation_id(), item.operation_id());
            retry
        } else {
            send
        };
        core.stop_business(true).unwrap();
        core.counters().unwrap();
        assert!(core.effects.iter().any(|e|matches!(&e.body,EffectBody::Publish(Publication::Counter(CounterObservation::Expected(tasks))) if tasks.contains(&task))));
        core.receive(send, item.operation_id(), None).unwrap();
        assert_eq!(core.effects.iter().any(|e|matches!(&e.body,EffectBody::Publish(Publication::Counter(CounterObservation::NotTaken(id))) if *id==task)),!unknown);
    }
}

#[test]
fn a_release_receipt_does_not_settle_the_third_unresolved_create() {
    use novarocks_execution_types::{NodeExecutionReceipt, NodeExecutionState};
    let (mut core, initial) = boot(start());
    for (send, batch) in batches(&initial) {
        submit(&mut core, send, confirmed(batch.header().unwrap()));
    }
    let (send, batch) = batches(&initial).nth(2).unwrap();
    let p = core
        .execution
        .graph()
        .node_execution_on_backend(batch.backend)
        .unwrap();
    let item = &batch.items()[0];
    let OperationIntent::CreateTask { identity: task, .. } = *item else {
        unreachable!()
    };
    core.stop_business(true).unwrap();
    core.counters().unwrap();
    assert!(
        !core
            .effects
            .iter()
            .any(|e| matches!(&e.body,EffectBody::SendBatch{batch}
        if batch.items().iter().any(|op|op.kind()==Kind::ReleaseNodeExecution)))
    );
    core.allow_normal_release();
    let (release, op) = core
        .effects
        .iter()
        .find_map(|e| match &e.body {
            EffectBody::SendBatch { batch }
                if batch.backend == p.worker_process_id()
                    && batch.items()[0].kind() == Kind::ReleaseNodeExecution =>
            {
                Some((e.id, batch.items()[0].clone()))
            }
            _ => None,
        })
        .unwrap();
    assert!(op.requires_control_progress());
    let reply = worker(
        &op,
        OperationOutcome::Accepted,
        AckPayload::NodeExecution(NodeExecutionReceipt::new(p, NodeExecutionState::Releasing)),
    );
    core.receive(release, op.operation_id(), Some(reply))
        .unwrap();
    assert!(core.execution.remote_node_execution(p).unwrap().closed());
    core.receive(send, item.operation_id(), Some(lost(item)))
        .unwrap();
    core.counters().unwrap();
    assert!(
        core.execution
            .remote_node_execution(p)
            .unwrap()
            .counts
            .contains(&task)
    );
    assert!(core.effects.iter().any(|e|matches!(&e.body,EffectBody::Publish(Publication::Counter(CounterObservation::Expected(tasks))) if tasks.contains(&task))));
    assert!(!core.effects.iter().any(|e| {
        match &e.body {
            EffectBody::Publish(Publication::Counter(CounterObservation::Stopped(c))) => {
                c.identity() == task
            }
            EffectBody::Publish(Publication::Counter(CounterObservation::NotTaken(t))) => {
                *t == task
            }
            EffectBody::SendBatch { batch } => batch
                .items()
                .iter()
                .any(|i| i.operation_id() == item.operation_id()),
            _ => false,
        }
    }));
}
fn ingress_busy(op: &OperationIntent) -> OperationReply {
    OperationReply {
        operation_id: op.operation_id(),
        kind: op.kind(),
        result: OperationReplyResult::Local {
            result: LocalDispatchResult::IngressRejected(
                crate::operation::IngressRejection::HandoffBlocked,
            ),
            failure: None,
            protocol_failure: None,
            detail: None,
        },
    }
}

#[test]
fn busy_first_batch_preserves_the_original_deadline_and_prior_uncertainty() {
    for prior_unknown in [false, true] {
        let (mut core, initial) = boot(start());
        let (mut send, batch) = batches(&initial).next().unwrap();
        let header = batch.header().unwrap();
        let item = &batch.items()[0];
        let p = core
            .execution
            .graph()
            .node_execution_on_backend(batch.backend)
            .unwrap();
        let OperationIntent::CreateTask { identity, .. } = item else {
            unreachable!()
        };
        if prior_unknown {
            submit(&mut core, send, lost(header));
            submit(&mut core, send, lost(item));
            let step = core
                .turn(core.next_deadline().unwrap(), AttemptInput::Timer)
                .unwrap();
            send = batches(&step).next().unwrap().0;
        }
        let step = submit(&mut core, send, ingress_busy(header));
        assert!(step.effects.iter().any(|effect| matches!(&effect.body,
            EffectBody::Port(m) if matches!(m.body, Output::HeaderDispatch { settlement: Settlement::PreWorkerRejected, .. }))));
        let step = submit(&mut core, send, ingress_busy(item));
        assert!(!step.stop_producing && batches(&step).next().is_none());
        assert_eq!(
            core.execution
                .remote_node_execution(p)
                .unwrap()
                .may_have_started(),
            prior_unknown
        );
        assert_eq!(
            core.execution
                .task(identity.task_id())
                .unwrap()
                .may_contribute(),
            prior_unknown
        );
        let due = core.next_deadline().unwrap();
        assert!(due > core.now && due < batch.deadline);
        let replay = core.turn(due, AttemptInput::Timer).unwrap();
        let (next, retried) = batches(&replay).next().unwrap();
        assert_ne!(next, send);
        assert_eq!(retried.deadline, batch.deadline);
        assert_eq!(
            retried.header().unwrap().operation_id(),
            header.operation_id()
        );
        assert_eq!(retried.items()[0].operation_id(), item.operation_id());
    }
}

#[test]
fn unused_first_batch_replays_the_same_header_and_creates_together() {
    let (mut core, initial) = boot(start());
    let (first, batch) = batches(&initial).next().unwrap();
    let p = core
        .execution
        .graph()
        .node_execution_on_backend(batch.backend)
        .unwrap();
    let step = core
        .turn(
            core.now,
            AttemptInput::Executor(ExecutorFact::Withdrawn {
                effect: first,
                outcome: WithdrawalOutcome::DefinitelyUnsent,
            }),
        )
        .unwrap();
    assert!(
        !core
            .execution
            .remote_node_execution(p)
            .unwrap()
            .may_have_started()
    );
    assert!(batches(&step).next().is_none());
    let retry = core
        .turn(core.next_deadline().unwrap(), AttemptInput::Timer)
        .unwrap();
    let (second, replay) = batches(&retry).next().unwrap();
    assert_ne!(first, second);
    assert_eq!(
        replay.header().unwrap().operation_id(),
        batch.header().unwrap().operation_id()
    );
    assert!(!batch.items().is_empty());
    assert!(
        replay
            .items()
            .iter()
            .map(OperationIntent::operation_id)
            .eq(batch.items().iter().map(OperationIntent::operation_id))
    );
    assert_eq!(replay.deadline, batch.deadline);
}

fn dispatched_cancel() -> (Core, Action, OperationIntent, Time) {
    use novarocks_execution_types::{CreateTaskReceipt, TaskStatus};
    // Leave no sibling creation at the same deadline as the cancel.
    let mut input = start();
    let root = input.plan.graph.root;
    input.plan.graph.edges.clear();
    input.plan.graph.tasks.retain(|_, row| row.identity == root);
    input
        .plan
        .graph
        .stages
        .retain(|stage, _| *stage == root.stage_id());
    input
        .plan
        .headers
        .retain(|p, _| p.worker_process_id() == root.worker_process_id());
    let (mut core, initial) = boot(input);
    let (first, batch) = batches(&initial)
        .find(|(_, batch)| batch.backend == root.worker_process_id())
        .unwrap();
    submit(&mut core, first, confirmed(batch.header().unwrap()));
    let item = &batch.items()[0];
    let ack = worker(
        item,
        OperationOutcome::Accepted,
        AckPayload::Create(Box::new(CreateTaskReceipt::new(
            root,
            TaskStatus::created(root),
        ))),
    );
    core.receive(first, item.operation_id(), Some(ack)).unwrap();
    core.execution.stand_down_task_normally(root).unwrap();
    core.drive_dirty().unwrap();
    let (send, op) = core
        .effects
        .iter()
        .find_map(|e| match &e.body {
            EffectBody::SendBatch { batch } if batch.items()[0].kind() == Kind::CancelTask => {
                Some((e.id, batch.items()[0].clone()))
            }
            _ => None,
        })
        .unwrap();
    core.effects.clear();
    (core, send, op, batch.deadline)
}

#[test]
fn cancellation_distinguishes_worker_timeout_from_expiry_and_rejection() {
    for outcome in [
        OperationOutcome::OperationTimedOut,
        OperationOutcome::OwnerFailed,
        OperationOutcome::ReplyCapacityExceeded,
    ] {
        let (mut core, send, op, _) = dispatched_cancel();
        let root = core.execution.graph().root_identity();
        let id = op.operation_id();
        let result = core.receive(send, id, Some(worker(&op, outcome, AckPayload::None)));
        if outcome == OperationOutcome::OperationTimedOut {
            result.unwrap();
            core.drive_dirty().unwrap();
            assert!(!core.execution.task(root.task_id()).unwrap().is_terminal());
            assert!(!core.effects.iter().any(|e|matches!(&e.body,EffectBody::SendBatch{batch} if batch.items().iter().any(|i|i.kind()==Kind::CancelTask))));
        } else {
            assert!(
                matches!(result,Err(Error::OperationFailed{kind:Kind::CancelTask,operation_id,..}) if operation_id==id)
            );
        }
    }
    let (mut core, send, op, end) = dispatched_cancel();
    let id = op.operation_id();
    core.receive(send, id, Some(lost(&op))).unwrap();
    core.now = end;
    core.tick_sends().unwrap();
    assert!(
        matches!(core.failure,Some(AttemptFailure::TaskProtocol(ref e)) if matches!(e.as_ref(),Error::OperationDeadlineExpired{operation_id,kind:Kind::CancelTask,..} if *operation_id==id))
    );
}

#[test]
fn unused_cancel_retries_the_original_request_without_overtaking() {
    let (mut core, send, request, end) = dispatched_cancel();
    let op = request.operation_id();
    core.receive(send, op, None).unwrap();
    core.drive_dirty().unwrap();
    assert!(
        core.next_deadline()
            .is_some_and(|at| at > core.now && at < end)
    );
    assert!(
        !core
            .effects
            .iter()
            .any(|e| matches!(e.body, EffectBody::SendBatch { .. }))
    );
    core.now = core.next_deadline().unwrap();
    core.tick_sends().unwrap();
    assert!(core.effects.iter().any(|e|matches!(&e.body,EffectBody::SendBatch{batch} if e.id!=send && batch.items()[0].operation_id()==op)));
}

#[test]
fn header_skips_an_oversized_pair_and_carries_a_later_eligible_task() {
    for reply in [false, true] {
        let mut input = start();
        let (mut graph, activation) = crate::test_support::frozen_graph_with_strict_input(true);
        let large = graph.tasks.values_mut().nth(1).unwrap();
        if reply {
            large.creation.size.reply = 257;
            input.plan.transport.ordinary_response_max_bytes = 512;
        } else {
            large.creation.size.request = 257;
            input.plan.transport.ordinary_request_max_bytes = 517;
        }
        let large = large.identity;
        let small = graph.tasks.values().last().unwrap().identity;
        assert_eq!(large.worker_process_id(), small.worker_process_id());
        input.plan.graph = graph;
        input.activation.identity = activation;
        let (mut core, step) = boot(input);
        let (send, batch) = batches(&step)
            .find(|(_, b)| b.backend == large.worker_process_id())
            .unwrap();
        assert!(
            matches!(batch.items(), [OperationIntent::CreateTask { identity, .. }] if *identity == small)
        );
        let next = submit(&mut core, send, confirmed(batch.header().unwrap()));
        let (_, tail) = batches(&next)
            .find(|(_, b)| b.backend == large.worker_process_id())
            .unwrap();
        assert!(tail.header().is_none());
        assert!(
            matches!(tail.items(), [OperationIntent::CreateTask { identity, .. }] if *identity == large)
        );
    }
}

#[test]
fn permanent_failures_stop_replay_and_preserve_only_possible_remote_effects() {
    use crate::operation::IngressRejection as Reason;
    use LocalDispatchResult as D;
    for (result, possible) in [
        (D::DefinitelyUnsent, false),
        (D::NonWorkerRejected, false),
        (D::IngressRejected(Reason::BodyLimit), false),
        (D::IngressRejected(Reason::RequestPreflight), false),
        (D::IngressRejected(Reason::UnclassifiedCapacity), true),
        (D::UnclassifiedRejection, true),
        (D::ApplyReplyContractViolation, true),
    ] {
        let (mut core, initial) = boot(start());
        let (send, batch) = batches(&initial).next().unwrap();
        let header = batch.header().unwrap();
        let item = &batch.items()[0];
        let p = core
            .execution
            .graph()
            .node_execution_on_backend(batch.backend)
            .unwrap();
        let OperationIntent::CreateTask { identity, .. } = item else {
            unreachable!()
        };
        for op in [header, item] {
            let mut failure = lost(op);
            let OperationReplyResult::Local {
                result: dispatch, ..
            } = &mut failure.result
            else {
                unreachable!()
            };
            *dispatch = result;
            let step = submit(&mut core, send, failure);
            assert!(!batches(&step).any(|(_, b)| {
                b.header().is_some()
                    || b.items()
                        .iter()
                        .any(|op| op.operation_id() == item.operation_id())
            }));
        }
        assert_eq!(
            core.execution
                .remote_node_execution(p)
                .unwrap()
                .may_have_started(),
            possible,
            "{result:?}"
        );
        assert_eq!(
            core.execution
                .task(identity.task_id())
                .unwrap()
                .may_contribute(),
            possible,
            "{result:?}"
        );
    }
}

#[test]
fn a_definitely_unsent_replay_does_not_erase_possible_creation() {
    for whole in [true, false] {
        let (mut core, initial) = boot(start());
        let (first, batch) = batches(&initial).next().unwrap();
        let header = batch.header().unwrap();
        let item = &batch.items()[0];
        let OperationIntent::CreateTask { identity, .. } = item else {
            unreachable!()
        };
        let p = core
            .execution
            .task(identity.task_id())
            .unwrap()
            .node_execution();
        submit(&mut core, first, lost(header));
        submit(&mut core, first, lost(item));
        let step = core
            .turn(core.next_deadline().unwrap(), AttemptInput::Timer)
            .unwrap();
        let (next, _) = batches(&step).next().unwrap();
        if whole {
            core.turn(
                core.now,
                AttemptInput::Executor(ExecutorFact::Withdrawn {
                    effect: next,
                    outcome: WithdrawalOutcome::DefinitelyUnsent,
                }),
            )
            .unwrap();
        } else {
            for op in [header, item] {
                let mut unsent = lost(op);
                let OperationReplyResult::Local { result, .. } = &mut unsent.result else {
                    unreachable!()
                };
                *result = LocalDispatchResult::DefinitelyUnsent;
                submit(&mut core, next, unsent);
            }
        }
        assert!(
            core.execution
                .remote_node_execution(p)
                .unwrap()
                .may_have_started()
        );
        assert!(
            core.execution
                .task(identity.task_id())
                .unwrap()
                .may_contribute()
        );
    }
}
