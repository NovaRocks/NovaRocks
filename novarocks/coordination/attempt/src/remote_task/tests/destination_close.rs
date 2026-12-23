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

//! Exact update replay, owner failure and late closing facts share one Task.

use super::*;
use crate::input::{LocalDispatchResult, OperationReplyResult};
use novarocks_execution_types::{StageId, TaskId};
use novarocks_execution_types::{TaskDomainReceipt, UpdateTaskReceipt};
use std::sync::Arc;
struct TestIds {
    operations: OperationIds,
}
fn identity(task: u32, backend: novarocks_cluster_types::WorkerProcessId) -> TaskIdentity {
    TaskIdentity::new(
        crate::test_support::remote(1)
            .identity()
            .query_execution_id(),
        StageId::new(1).unwrap(),
        TaskId::new(task).unwrap(),
        backend,
    )
}
fn producer_with_two_destinations() -> (
    RemoteTask,
    ExchangeEdgeId,
    TaskIdentity,
    TaskIdentity,
    TestIds,
) {
    let mut producer = crate::test_support::remote(1);
    let backend = producer.identity.worker_process_id();
    let target = identity(2, backend);
    let sibling = identity(3, backend);
    let edge = ExchangeEdgeId::new(1).unwrap();
    producer.domains = TaskDomainIntentTracker::new([], [edge])
        .with_exchange_destinations([(edge, target), (edge, sibling)]);
    producer.creation = None;
    producer.state = RemoteTaskState::Created;
    producer.create_ownership_proven = true;
    producer.status = Some(TaskStatus::created(producer.identity).with_installed());
    (
        producer,
        edge,
        target,
        sibling,
        TestIds {
            operations: OperationIds::new(crate::ids::IdSeed::new(1000, 100)),
        },
    )
}
fn enqueue(
    producer: &mut RemoteTask,
    ids: &mut TestIds,
    update: TaskDomainUpdate,
) -> Result<UpdateAdmission, TaskExecutionError> {
    producer.enqueue_update(ids.operations.issue(), update)
}
fn worker_receipt(
    operation_id: TaskOperationId,
    kind: OperationKind,
    outcome: OperationOutcome,
    payload: AckPayload,
) -> OperationAcknowledgement {
    OperationAcknowledgement {
        operation_id,
        kind,
        result: OperationReplyResult::Worker(
            novarocks_execution_types::operation::OperationResult::Verdict {
                outcome,
                detail: None,
                acknowledgement: Some(payload),
            },
        ),
    }
}
fn transport_unknown(
    operation_id: TaskOperationId,
    kind: OperationKind,
) -> OperationAcknowledgement {
    OperationAcknowledgement {
        operation_id,
        kind,
        result: OperationReplyResult::Local {
            result: LocalDispatchResult::TransportUnknown,
            failure: None,
            protocol_failure: None,
            detail: None,
        },
    }
}
#[test]
fn rejected_create_keeps_custody_and_consumes_the_in_flight_operation_once() {
    for owned in [true, false] {
        let mut task = crate::test_support::remote(1);
        let create = task.release_create().unwrap();
        task.mark_sent(&create);
        let operation = create.operation_id();
        task.create_ownership_proven = owned;
        let ack = worker_receipt(
            operation,
            OperationKind::CreateTask,
            OperationOutcome::IdentityMismatch,
            AckPayload::None,
        );
        task.on_create_ack(&ack).unwrap();
        assert_eq!(task.create_ownership_proven(), owned);
        assert!(task.on_create_ack(&ack).is_err());
    }
}

#[test]
fn destination_close_rejects_nonmembers_and_preserves_each_exact_member() {
    let (mut producer, edge, target, sibling, mut ids) = producer_with_two_destinations();
    let outsider = identity(4, target.worker_process_id());
    let invalid = close_member(edge, outsider);
    assert!(matches!(
        enqueue(&mut producer, &mut ids, invalid),
        Err(TaskExecutionError::DomainRegression {
            conflict: DomainConflict::UnknownMember,
            ..
        })
    ));

    let first = close_member(edge, target);
    assert!(
        matches!(&first,TaskDomainUpdate::CloseExchangeDestination{destinations} if destinations==&[(edge,target)])
    );
    assert!(matches!(
        enqueue(&mut producer, &mut ids, first),
        Ok(UpdateAdmission::Queued)
    ));
    let second = close_member(edge, sibling);
    assert!(
        matches!(&second,TaskDomainUpdate::CloseExchangeDestination{destinations} if destinations==&[(edge,sibling)])
    );
    assert!(matches!(
        enqueue(&mut producer, &mut ids, second),
        Ok(UpdateAdmission::Queued)
    ));
}

#[test]
fn owner_failed_create_stops_replay_without_synthesizing_terminal_status() {
    let mut producer = crate::test_support::remote(1);
    let create = producer.release_create().unwrap();
    producer.mark_sent(&create);
    let operation_id = create.operation_id();
    assert_eq!(
        producer
            .on_create_ack(&worker_receipt(
                operation_id,
                OperationKind::CreateTask,
                OperationOutcome::OwnerFailed,
                AckPayload::None
            ),)
            .unwrap(),
        CreateSettlement::FailedClosed(OperationOutcome::OwnerFailed)
    );
    assert!(producer.may_contribute());
    assert!(!producer.is_terminal());
    assert!(producer.terminal_report().is_none());
    assert!(!producer.create_pending());
    assert!(producer.creation_size().is_none());
    assert!(producer.awaiting_terminal_status);
}

#[test]
fn owner_failed_update_and_cancel_preserve_the_last_real_status() {
    let (mut producer, edge, target, _, mut ids) = producer_with_two_destinations();
    let before = producer.status.clone();
    let close = close_member(edge, target);
    enqueue(&mut producer, &mut ids, close).unwrap();
    let intent = producer.next_update_intent().unwrap().unwrap();
    assert_eq!(
        producer
            .on_update_ack(&worker_receipt(
                intent.operation_id(),
                OperationKind::UpdateTask,
                OperationOutcome::OwnerFailed,
                AckPayload::None,
            ))
            .unwrap(),
        UpdateSettlement::FailedClosed(OperationOutcome::OwnerFailed)
    );
    assert!(!producer.is_terminal());
    assert!(producer.terminal_report().is_none());
    assert_eq!(producer.status, before);
    assert!(producer.next_update_intent().unwrap().is_none());

    let (mut producer, _, _, _, mut ids) = producer_with_two_destinations();
    let before = producer.status.clone();
    let cancel = producer
        .cancel_intent(CancelReason::UpstreamNoLongerNeeded, &mut ids.operations)
        .unwrap();
    assert!(matches!(
        producer.on_cancel_ack(&worker_receipt(
            cancel.operation_id(),
            OperationKind::CancelTask,
            OperationOutcome::OwnerFailed,
            AckPayload::None,
        )),
        Err(TaskExecutionError::OperationFailed { .. })
    ));
    assert!(!producer.is_terminal());
    assert!(producer.terminal_report().is_none());
    assert_eq!(producer.status, before);
}

#[test]
fn destination_close_transport_unknown_replays_the_same_passive_update() {
    let (mut producer, edge, target, _, mut ids) = producer_with_two_destinations();
    let close = close_member(edge, target);
    enqueue(&mut producer, &mut ids, close).unwrap();
    let first = producer.next_update_intent().unwrap().unwrap();
    let OperationIntent::UpdateTask {
        envelope: first_envelope,
        domain: first_domain,
        ..
    } = first
    else {
        panic!("destination close is a task update");
    };
    assert_eq!(
        producer
            .on_update_ack(&transport_unknown(
                first_envelope.operation_id(),
                OperationKind::UpdateTask,
            ))
            .unwrap(),
        UpdateSettlement::RetryExactRequest
    );
    let replay = producer.next_update_intent().unwrap().unwrap();
    let OperationIntent::UpdateTask {
        envelope: replay_envelope,
        domain: replay_domain,
        ..
    } = replay
    else {
        panic!("replay remains a task update");
    };
    let mut busy = transport_unknown(first_envelope.operation_id(), OperationKind::UpdateTask);
    let OperationReplyResult::Local { result, .. } = &mut busy.result else {
        unreachable!()
    };
    *result =
        LocalDispatchResult::IngressRejected(crate::operation::IngressRejection::HandoffBlocked);
    assert_eq!(
        producer.on_update_ack(&busy).unwrap(),
        UpdateSettlement::RetryExactRequest
    );
    let OperationIntent::UpdateTask {
        envelope, domain, ..
    } = producer.next_update_intent().unwrap().unwrap()
    else {
        unreachable!()
    };
    assert_eq!(first_envelope.operation_id(), envelope.operation_id());
    assert!(Arc::ptr_eq(&first_domain, &domain));
    // The pure carrier preserves its original immutable domain allocation.
    // Actual RPC request custody is verified by its own executor tests.
    assert!(Arc::ptr_eq(&first_domain, &replay_domain));
    assert_eq!(
        first_envelope.operation_id(),
        replay_envelope.operation_id()
    );
}

#[test]
fn normal_stand_down_covers_unreleased_withdrawal_and_settles_released_input() {
    let (mut producer, edge, target, _, mut ids) = producer_with_two_destinations();
    enqueue(&mut producer, &mut ids, open(edge)).unwrap();
    let ordinary = producer.next_update_intent().unwrap().unwrap();
    enqueue(&mut producer, &mut ids, close_member(edge, target)).unwrap();
    producer.begin_normal_stand_down();
    assert_eq!(
        producer
            .on_update_ack(&transport_unknown(
                ordinary.operation_id(),
                OperationKind::UpdateTask
            ))
            .unwrap(),
        UpdateSettlement::DiscardedAfterNormalStandDown
    );
    assert!(producer.next_update_intent().unwrap().is_none());
    assert!(
        producer
            .cancel_intent(CancelReason::UpstreamNoLongerNeeded, &mut ids.operations)
            .is_some()
    );
}
fn close_member(edge: ExchangeEdgeId, destination: TaskIdentity) -> TaskDomainUpdate {
    TaskDomainUpdate::CloseExchangeDestination {
        destinations: vec![(edge, destination)],
    }
}
fn open(edge: ExchangeEdgeId) -> TaskDomainUpdate {
    TaskDomainUpdate::OpenExchangeEdges { edges: vec![edge] }
}

#[test]
fn withdrawal_progresses_while_split_outcome_is_unknown_and_retry_is_blocked() {
    use novarocks_execution_types::{PlanNodeId, PlanNodeSplitReceipt, SplitOffer, SplitWatermark};
    for control_first in [false, true] {
        let (mut p, edge, target, sibling, mut ids) = producer_with_two_destinations();
        let node = PlanNodeId::new(42).unwrap();
        p.domains = TaskDomainIntentTracker::new([node], [edge])
            .with_exchange_destinations([(edge, target), (edge, sibling)]);
        let offer = SplitOffer::Seal;
        enqueue(
            &mut p,
            &mut ids,
            TaskDomainUpdate::SplitAssignment {
                node,
                offer,
                payload: PayloadRef(std::num::NonZeroU64::new(1).unwrap()),
                queued_bytes: 12,
            },
        )
        .unwrap();
        let split = p.next_update_intent().unwrap().unwrap();
        assert!(!split.requires_control_progress());
        let mut unknown = transport_unknown(split.operation_id(), OperationKind::UpdateTask);
        assert_eq!(
            p.on_update_ack(&unknown).unwrap(),
            UpdateSettlement::RetryExactRequest
        );
        let replay = p.next_update_intent().unwrap().unwrap();
        assert_eq!(split.operation_id(), replay.operation_id());
        let OperationReplyResult::Local { result, .. } = &mut unknown.result else {
            unreachable!()
        };
        *result = LocalDispatchResult::IngressRejected(
            crate::operation::IngressRejection::HandoffBlocked,
        );
        assert_eq!(
            p.on_update_ack(&unknown).unwrap(),
            UpdateSettlement::RetryExactRequest
        );
        enqueue(&mut p, &mut ids, close_member(edge, target)).unwrap();
        let control = p.next_update_intent().unwrap().unwrap();
        assert!(control.requires_control_progress());
        assert_eq!(control.lane(), crate::config::DispatchLane::Control);
        let control_ack = worker_receipt(
            control.operation_id(),
            OperationKind::UpdateTask,
            OperationOutcome::Accepted,
            AckPayload::Update(UpdateTaskReceipt::new(
                p.identity,
                TaskDomainReceipt::CloseExchangeDestination {
                    destinations: vec![(edge, target)],
                },
            )),
        );
        let split_ack = worker_receipt(
            split.operation_id(),
            OperationKind::UpdateTask,
            OperationOutcome::Idempotent,
            AckPayload::Update(UpdateTaskReceipt::new(
                p.identity,
                TaskDomainReceipt::SplitAssignment(PlanNodeSplitReceipt::new(
                    node,
                    SplitWatermark::empty().apply_offer(offer),
                    false,
                )),
            )),
        );
        let (first, second) = if control_first {
            (control_ack, split_ack)
        } else {
            (split_ack, control_ack)
        };
        let retried = p.next_update_intent().unwrap().unwrap();
        assert_eq!(retried.operation_id(), split.operation_id());
        assert_eq!(p.on_update_ack(&first).unwrap(), UpdateSettlement::Applied);
        assert!(p.next_update_intent().unwrap().is_none());
        assert!(p.on_update_ack(&first).is_err());
        assert_eq!(p.on_update_ack(&second).unwrap(), UpdateSettlement::Applied);
        assert!(p.next_update_intent().unwrap().is_none());
    }
}

#[test]
fn all_withdrawn_prunes_only_unreleased_opens() {
    for frozen in [false, true] {
        let (mut p, edge, a, b, mut ids) = producer_with_two_destinations();
        enqueue(&mut p, &mut ids, open(edge)).unwrap();
        let first = frozen.then(|| p.next_update_intent().unwrap().unwrap());
        for d in [a, b] {
            enqueue(&mut p, &mut ids, close_member(edge, d)).unwrap();
        }
        let control = p.next_update_intent().unwrap().unwrap();
        let OperationIntent::UpdateTask { domain, .. } = control else {
            unreachable!()
        };
        assert!(
            matches!(&*domain,TaskDomainUpdate::CloseExchangeDestination{destinations} if destinations==&[(edge,a),(edge,b)])
        );
        if let Some(first) = first {
            let ack = transport_unknown(first.operation_id(), OperationKind::UpdateTask);
            assert_eq!(
                p.on_update_ack(&ack).unwrap(),
                UpdateSettlement::RetryExactRequest
            );
            assert_eq!(
                p.next_update_intent().unwrap().unwrap().operation_id(),
                first.operation_id()
            );
        }
        assert!(p.next_update_intent().unwrap().is_none());
        assert_eq!(p.pending_updates(), 0);
    }
}

#[test]
fn withdrawal_prefix_respects_both_budgets_and_keeps_the_next_operation() {
    use crate::dispatch::TaskOperationFields;
    use crate::start::OperationSize;
    let mut budget = crate::test_support::test_budget();
    budget.price = |request| {
        let TaskOperationFields::Update {
            domain: TaskDomainUpdate::CloseExchangeDestination { destinations },
            ..
        } = request
        else {
            panic!("expected a withdrawal")
        };
        Ok(OperationSize {
            request: 100 * destinations.len(),
            reply: 70 * destinations.len(),
        })
    };
    for (request, reply, too_small) in [
        (105, 140, false),
        (205, 70, false),
        (104, 140, true),
        (205, 69, true),
    ] {
        let (mut producer, edge, a, b, mut ids) = producer_with_two_destinations();
        let edges = crate::stage::EdgeOpenTracker::installed_for_test(&producer.domains);
        for destination in [a, b] {
            enqueue(&mut producer, &mut ids, close_member(edge, destination)).unwrap();
        }
        budget.limits.control_request_max_bytes = request;
        budget.limits.control_response_max_bytes = reply;
        let original = producer
            .pending_control
            .iter()
            .map(|p| p.operation_id)
            .collect::<Vec<_>>();
        if too_small {
            assert!(matches!(
                producer.release_update(DispatchLane::Control, &edges, budget),
                Err(TaskExecutionError::Capacity(_))
            ));
            assert_eq!(producer.pending_control.len(), 2);
            assert!(producer.released_control.is_none());
            continue;
        }
        for (operation, destination) in original.into_iter().zip([a, b]) {
            let (item, cost) = producer
                .release_update(DispatchLane::Control, &edges, budget)
                .unwrap()
                .unwrap();
            assert_eq!(item.operation_id(), operation);
            assert_eq!((cost.request, cost.reply), (100, 70));
            let OperationIntent::UpdateTask { domain, .. } = item else {
                panic!("withdrawal")
            };
            assert!(
                matches!(&*domain,TaskDomainUpdate::CloseExchangeDestination{destinations} if destinations==&[(edge,destination)])
            );
            assert!(
                producer
                    .release_update(DispatchLane::Control, &edges, budget)
                    .unwrap()
                    .is_none()
            );
            let ack = worker_receipt(
                operation,
                OperationKind::UpdateTask,
                OperationOutcome::Accepted,
                AckPayload::Update(UpdateTaskReceipt::new(
                    producer.identity,
                    TaskDomainReceipt::CloseExchangeDestination {
                        destinations: vec![(edge, destination)],
                    },
                )),
            );
            producer.on_update_ack(&ack).unwrap();
        }
    }
}

/// Ingress backpressure can outlive an RPC but never the original deadline.
#[test]
fn split_backoff_has_one_wake_until_success_stop_or_original_expiry() {
    use crate::{
        config::TaskUpdateRetryPolicy, dispatch::Dispatch, effect::TaskDomainIntent,
        start::PayloadRef,
    };
    use novarocks_coordination_types::{AttemptActionId, MonotonicInstant as Time};
    use novarocks_execution_types::OperationWaitCaps;
    use novarocks_execution_types::{MaxWait, PlanNodeId, SplitOffer, SplitSequence};
    use std::sync::Arc;
    use std::{num::NonZeroU64, time::Duration};

    let retry = TaskUpdateRetryPolicy::default();
    let budget = Duration::from_secs(60);
    let end = Time::from_origin(budget);
    let past_rpc_timeout = Time::from_origin((retry.rpc_timeout() + budget) / 2);
    let id = OperationIds::new(crate::ids::IdSeed::new(11, 1)).issue();
    let kind = OperationKind::UpdateTask;
    let first = SplitSequence::new(1).unwrap();
    let domain = TaskDomainIntent::SplitAssignment {
        node: PlanNodeId::new(7).unwrap(),
        offer: SplitOffer::batch(first, first, true).unwrap(),
        payload: PayloadRef(NonZeroU64::MIN),
        queued_bytes: 16,
    };
    enum Outcome {
        Success,
        Cancel,
        Expire,
    }
    for outcome in [Outcome::Success, Outcome::Cancel, Outcome::Expire] {
        let mut dispatch = Dispatch::new(OperationWaitCaps::DEFAULT, budget, retry, None);
        let mut now = Time::ORIGIN;
        let (mut producer, _, _, _, _) = producer_with_two_destinations();
        producer.domains = TaskDomainIntentTracker::new([PlanNodeId::new(7).unwrap()], []);
        producer.enqueue_update(id, domain.clone()).unwrap();
        let (original, _) = producer
            .release_update(
                DispatchLane::Ordinary,
                &crate::stage::EdgeOpenTracker::installed_for_test(&producer.domains),
                crate::test_support::test_budget(),
            )
            .unwrap()
            .unwrap();
        let OperationIntent::UpdateTask {
            domain: original_domain,
            ..
        } = &original
        else {
            unreachable!()
        };
        let (_, state) = producer.operation(TaskSlot::Update).unwrap();
        let key = OperationKey::of(&original).unwrap();
        let mut sends = 0;
        loop {
            sends += 1;
            let generation = AttemptActionId::new(NonZeroU64::new(sends).unwrap());
            let batch = dispatch
                .batch(
                    now,
                    generation,
                    vec![original.clone()],
                    None,
                    |_, _, first| state.dispatch(generation, first),
                )
                .unwrap();
            let [
                OperationIntent::UpdateTask {
                    envelope,
                    domain: sent,
                    ..
                },
            ] = batch.items()
            else {
                unreachable!()
            };
            assert!(Arc::ptr_eq(sent, original_domain));
            assert_eq!(batch.deadline, end);
            assert_eq!(
                envelope.max_wait(),
                MaxWait::new(end.saturating_duration_since(now).min(retry.rpc_timeout())).unwrap()
            );
            assert_eq!(state.in_flight, Some(generation));
            assert_eq!(dispatch.take(generation, id), Some(key));
            state.receive(generation).unwrap();
            if matches!(outcome, Outcome::Success) && now > past_rpc_timeout {
                dispatch.retire(id, key, state.replay.take().unwrap());
                break;
            }
            dispatch.backoff(now, id, key, state.replay.as_mut().unwrap());
            assert_eq!(
                state.replay.as_ref().unwrap().retry_at,
                dispatch.next_deadline()
            );
            assert!(dispatch.retry_due(now).is_none());
            if now > Time::from_origin(retry.rpc_timeout()) && matches!(outcome, Outcome::Cancel) {
                dispatch.retire(id, key, state.replay.take().unwrap());
                break;
            }
            let due = dispatch.next_deadline().unwrap();
            assert!(due > now && due <= end);
            now = due;
            if let Some((expired, _)) = dispatch.expired(now) {
                let timer = state.replay.take().unwrap();
                let error = timer.expired(now, id, kind);
                dispatch.retire(id, key, timer);
                assert!(matches!(outcome, Outcome::Expire));
                assert_eq!((expired, now), (id, end));
                assert!(
                    matches!(error, TaskExecutionError::OperationDeadlineExpired{waited,..} if waited == budget)
                );
                break;
            }
            assert_eq!(dispatch.retry_due(now), Some((id, key)));
            assert!(dispatch.retry_due(now).is_none());
        }
        assert!(sends > 1 && dispatch.next_deadline().is_none());
        assert!(state.in_flight.is_none());
        assert!(
            dispatch
                .take(AttemptActionId::new(NonZeroU64::new(sends).unwrap()), id)
                .is_none()
        );
    }
}
