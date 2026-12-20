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

//! Independent sends do not renew a stalled operation.

use super::*;
use crate::ids::{IdSeed, OperationIds};
#[test]
fn independent_progress_does_not_move_another_operations_deadline() {
    for count in [10, 100, 1000, 32769] {
        let mut d = Dispatch::new(
            OperationWaitCaps::DEFAULT,
            Duration::from_secs(2),
            TaskUpdateRetryPolicy::default(),
            None,
        );
        let mut ids = OperationIds::new(IdSeed::new(1, 1));
        let op = ids.issue();
        let end = d.begin(Time::ORIGIN, op, OperationKind::CreateTask, None);
        let now = Time::from_origin(Duration::from_secs(1));
        for _ in 0..count {
            let other = ids.issue();
            d.begin(now, other, OperationKind::CreateTask, None);
            d.finish(other);
        }
        assert_eq!(d.begin(now, op, OperationKind::CreateTask, None), end);
        assert_eq!(d.deadlines.len(), 1);
        assert_eq!(d.expire(end).unwrap().0, op);
        assert!(d.next_deadline().is_none());
    }
}

use novarocks_execution_types::{OperationEnvelope, StageId, TaskId, TaskIdentity};
use std::num::NonZeroU64;
fn burst(count: u32, fanout: bool, bytes: usize) -> (Dispatch, Vec<DispatchBatch>) {
    let mut d = Dispatch::new(
        OperationWaitCaps::DEFAULT,
        Duration::from_secs(20),
        TaskUpdateRetryPolicy::default(),
        None,
    );
    let mut ids = OperationIds::new(IdSeed::new(1, 1));
    let now = Time::ORIGIN;
    let query = crate::test_support::remote(1)
        .identity()
        .query_execution_id();
    let mut by_target = BTreeMap::<_, Vec<_>>::new();
    let mut seen = BTreeSet::new();
    for index in 1..=count {
        let (backend, stage) = if !fanout {
            (1, 1)
        } else if index <= count - 5 {
            ((index - 1) % 4 + 1, 1)
        } else if index < count {
            (index - (count - 5), 2)
        } else {
            (1, 3)
        };
        let backend = crate::test_support::backend(u64::from(backend));
        let identity = TaskIdentity::new(
            query,
            StageId::new(stage).unwrap(),
            TaskId::new(index).unwrap(),
            backend,
        );
        let kind = OperationKind::CreateTask;
        let operation = ids.issue();
        by_target
            .entry(backend)
            .or_default()
            .push(OperationIntent::CreateTask {
                envelope: OperationEnvelope::new(
                    operation,
                    kind,
                    OperationWaitCaps::DEFAULT.for_kind(kind),
                ),
                identity,
                creation: crate::start::PayloadRef(NonZeroU64::new(u64::from(index)).unwrap()),
            });
    }
    let mut batches = Vec::new();
    let limits = FrozenTransportLimits {
        ordinary_request_max_bytes: 15 * 1024 * 1024 + 5,
        ordinary_response_max_bytes: 1048576,
        ordinary_response_limit_field_bytes: 5,
        control_request_max_bytes: 1048576,
        control_response_max_bytes: 1048576,
        control_response_limit_field_bytes: 5,
    };
    let mut send = 0;
    for (_, members) in by_target {
        let mut geometry = Geometry::ordinary(limits);
        let mut chunk = Vec::new();
        for item in members {
            let cost = OperationSize {
                request: bytes,
                reply: 24,
            };
            if geometry.add(cost).is_err() {
                send += 1;
                batches.push(
                    d.batch(
                        now,
                        AttemptActionId::new(NonZeroU64::new(send).unwrap()),
                        std::mem::take(&mut chunk),
                        None,
                    )
                    .unwrap(),
                );
                geometry = Geometry::ordinary(limits);
                geometry.add(cost).unwrap();
            }
            assert!(seen.insert(item.operation_id()));
            chunk.push(item);
        }
        send += 1;
        batches.push(
            d.batch(
                now,
                AttemptActionId::new(NonZeroU64::new(send).unwrap()),
                chunk,
                None,
            )
            .unwrap(),
        );
    }
    assert_eq!(seen.len(), count as usize);
    assert_eq!(d.active.len(), seen.len());
    (d, batches)
}
#[test]
fn original_sixty_six_large_quotes_wait_at_the_target_bound_and_drain_without_duplicate_send() {
    let (mut dispatch, batches) = burst(66, false, 15 * 1024 * 1024);
    assert_eq!(batches.len(), 66);
    for batch in batches {
        assert_eq!(batch.items().len(), 1);
        let op = batch.items()[0].operation_id();
        let send = dispatch.active[&op].generation;
        assert!(dispatch.take(send, op).is_some());
        assert!(dispatch.take(send, op).is_none());
        dispatch.finish(op);
    }
    assert!(dispatch.active.is_empty() && dispatch.deadlines.is_empty());
}
#[test]
fn original_ten_hundred_thousand_leaf_fanout_keeps_four_backend_bounds_and_parallel_rounds() {
    for leaves in [10, 100, 1000] {
        let (mut d, batches) = burst(leaves + 5, true, 256);
        assert_eq!(batches.len(), 4);
        let stalled = batches[0].backend;
        for batch in &batches[1..] {
            for op in batch.items() {
                let id = op.operation_id();
                let generation = d.active[&id].generation;
                d.take(generation, id).unwrap();
                d.finish(id);
            }
        }
        assert!(
            d.active
                .values()
                .all(|flight| flight.operation.worker_process_id() == stalled)
        );
        assert_eq!(d.active.len(), batches[0].items().len());
    }
}
#[test]
fn original_sixty_six_create_burst_preserves_lifecycle_in_the_same_rotation() {
    let (mut d, batches) = burst(66, false, 256);
    let member = &batches[0].items()[0];
    let task = crate::test_support::remote(1);
    let op = OperationIds::new(IdSeed::new(11, 2)).issue();
    let control =
        OperationIntent::AbortNodeExecution(novarocks_execution_types::AbortNodeExecution::new(
            op,
            task.node_execution(),
            novarocks_execution_types::AbortCause::QueryFailed,
        ));
    assert_eq!(member.worker_process_id(), control.worker_process_id());
    let batch = d
        .batch(
            Time::ORIGIN,
            AttemptActionId::new(NonZeroU64::new(100).unwrap()),
            vec![control],
            Some(Time::from_origin(Duration::from_secs(5))),
        )
        .unwrap();
    assert!(batch.control_progress);
    assert_eq!(d.active.len(), 67);
}
#[test]
fn more_than_32768_distinct_tasks_dispatch_on_one_backend() {
    let (d, batches) = burst(32769, false, 256);
    assert_eq!(
        batches.iter().map(|b| b.items().len()).sum::<usize>(),
        32769
    );
    assert_eq!(d.active.len(), 32769);
}

/// Drive the real per-send index with explicit time. Busy outlives both a
/// single RPC and the window that a fabricated network loss would open.
#[test]
fn split_backoff_has_one_wake_until_success_stop_or_original_expiry() {
    use crate::{effect::TaskDomainIntent, start::PayloadRef};
    use novarocks_execution_types::{MaxWait, PlanNodeId, SplitOffer, SplitSequence};
    use std::sync::Arc;

    let retry = TaskUpdateRetryPolicy::default();
    let budget = Duration::from_secs(60);
    let end = Time::from_origin(budget);
    let beyond_network_window = Time::from_origin(retry.rpc_timeout() + retry.error_duration());
    let id = OperationIds::new(IdSeed::new(11, 1)).issue();
    let kind = OperationKind::UpdateTask;
    let first = SplitSequence::new(1).unwrap();
    let domains: Arc<[_]> = Arc::from([TaskDomainIntent::SplitAssignment {
        node: PlanNodeId::new(7).unwrap(),
        offer: SplitOffer::batch(first, first, true).unwrap(),
        payload: PayloadRef(NonZeroU64::MIN),
        queued_bytes: 16,
    }]);
    let original = OperationIntent::UpdateTask {
        envelope: OperationEnvelope::new(id, kind, MaxWait::default_for(kind)),
        identity: crate::test_support::remote(1).identity(),
        domains: domains.clone(),
    };
    enum Outcome {
        Success,
        Cancel,
        Expire,
        Late,
    }
    for outcome in [
        Outcome::Success,
        Outcome::Cancel,
        Outcome::Expire,
        Outcome::Late,
    ] {
        let mut dispatch = Dispatch::new(OperationWaitCaps::DEFAULT, budget, retry, None);
        let mut now = Time::ORIGIN;
        let mut sends = 0;
        loop {
            sends += 1;
            let generation = AttemptActionId::new(NonZeroU64::new(sends).unwrap());
            let batch = dispatch
                .batch(now, generation, vec![original.clone()], None)
                .unwrap();
            let [
                OperationIntent::UpdateTask {
                    envelope,
                    domains: sent,
                    ..
                },
            ] = batch.items()
            else {
                unreachable!()
            };
            assert!(Arc::ptr_eq(sent, &domains));
            assert_eq!(batch.deadline, end);
            assert_eq!(
                envelope.max_wait(),
                MaxWait::new(end.saturating_duration_since(now).min(retry.rpc_timeout())).unwrap()
            );
            assert_eq!(dispatch.active.len(), 1);
            let flight = dispatch.take(generation, id).unwrap();
            if matches!(outcome, Outcome::Success) && now > beyond_network_window {
                dispatch.finish(id);
                break;
            }
            let unknown = matches!(outcome, Outcome::Late) && sends == 1;
            dispatch.backoff(now, flight, unknown);
            assert_eq!(dispatch.retries.len(), 1);
            assert!(dispatch.retry_due(now).is_none());
            if now > Time::from_origin(retry.rpc_timeout()) {
                match outcome {
                    Outcome::Cancel => {
                        dispatch.stop_business();
                        break;
                    }
                    Outcome::Late => {
                        let first_send = AttemptActionId::new(NonZeroU64::MIN);
                        assert_eq!(dispatch.late(first_send, id).unwrap().operation_id(), id);
                        assert!(dispatch.late(first_send, id).is_none());
                        dispatch.finish(id);
                        break;
                    }
                    _ => {}
                }
            }
            let due = dispatch.next_deadline().unwrap();
            assert!(due > now && due <= end);
            now = due;
            if let Some((expired, error)) = dispatch.expire(now) {
                assert!(matches!(outcome, Outcome::Expire));
                assert_eq!((expired, now), (id, end));
                assert!(
                    matches!(error, TaskExecutionError::OperationDeadlineExpired{waited,..} if waited == budget)
                );
                break;
            }
            assert_eq!(dispatch.retry_due(now), Some(id));
            assert!(dispatch.retry_due(now).is_none());
        }
        assert!(sends > 1 && dispatch.next_deadline().is_none());
        assert!(dispatch.active.is_empty() && dispatch.late.is_empty());
    }
}
