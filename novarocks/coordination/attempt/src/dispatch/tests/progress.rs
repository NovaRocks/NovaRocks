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
        let key = OperationKey::Task(crate::test_support::remote(1).identity(), TaskSlot::Create);
        let end = Time::from_origin(Duration::from_secs(2));
        d.deadlines.insert((end, op, key));
        let now = Time::from_origin(Duration::from_secs(1));
        for _ in 0..count {
            let other = ids.issue();
            let timer = Replay::new(now, now.saturating_add(d.budget), d.retry);
            d.deadlines.insert((timer.deadline, other, key));
            d.retire(other, key, timer);
        }
        assert_eq!(d.next_deadline(), Some(end));
        assert_eq!(d.deadlines.len(), 1);
        assert_eq!(d.expired(end), Some((op, key)));
        d.retire(op, key, Replay::new(Time::ORIGIN, end, d.retry));
        assert!(d.next_deadline().is_none());
    }
}

use novarocks_execution_types::{OperationEnvelope, StageId, TaskId, TaskIdentity};
use std::num::NonZeroU64;
fn pending(d: &Dispatch) -> usize {
    d.sends.values().map(|s| s.pending.len()).sum()
}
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
                        |_, first| Ok(first.deadline),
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
                |_, first| Ok(first.deadline),
            )
            .unwrap(),
        );
    }
    assert_eq!(seen.len(), count as usize);
    assert_eq!(pending(&d), seen.len());
    (d, batches)
}
#[test]
fn original_sixty_six_large_quotes_wait_at_the_target_bound_and_drain_without_duplicate_send() {
    let (mut dispatch, batches) = burst(66, false, 15 * 1024 * 1024);
    assert_eq!(batches.len(), 66);
    for (index, batch) in batches.into_iter().enumerate() {
        assert_eq!(batch.items().len(), 1);
        let op = batch.items()[0].operation_id();
        let send = AttemptActionId::new(NonZeroU64::new(index as u64 + 1).unwrap());
        let (key, _) = dispatch.take(send, op).unwrap();
        assert!(dispatch.take(send, op).is_none());
        dispatch.retire(
            op,
            key,
            Replay::new(Time::ORIGIN, batch.deadline, dispatch.retry),
        );
    }
    assert!(dispatch.sends.is_empty() && dispatch.deadlines.is_empty());
}
#[test]
fn original_ten_hundred_thousand_leaf_fanout_keeps_four_backend_bounds_and_parallel_rounds() {
    for leaves in [10, 100, 1000] {
        let (mut d, batches) = burst(leaves + 5, true, 256);
        assert_eq!(batches.len(), 4);
        let stalled = batches[0].backend;
        for (index, batch) in batches.iter().enumerate().skip(1) {
            for op in batch.items() {
                let id = op.operation_id();
                let generation = AttemptActionId::new(NonZeroU64::new(index as u64 + 1).unwrap());
                let (key, _) = d.take(generation, id).unwrap();
                d.retire(id, key, Replay::new(Time::ORIGIN, batch.deadline, d.retry));
            }
        }
        assert!(d.sends.values().flat_map(|items| items.pending.values()).all(
            |key| matches!(key,OperationKey::Task(task,_) if task.worker_process_id()==stalled)
        ));
        assert_eq!(pending(&d), batches[0].items().len());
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
            novarocks_execution_types::testkit::protocol_retention(),
        ));
    assert_eq!(member.worker_process_id(), control.worker_process_id());
    let batch = d
        .batch(
            Time::ORIGIN,
            AttemptActionId::new(NonZeroU64::new(100).unwrap()),
            vec![control],
            Some(Time::from_origin(Duration::from_secs(5))),
            |_, first| Ok(first.deadline),
        )
        .unwrap();
    assert!(batch.control_progress);
    assert_eq!(pending(&d), 67);
}
#[test]
fn more_than_32768_distinct_tasks_dispatch_on_one_backend() {
    let (d, batches) = burst(32769, false, 256);
    assert_eq!(
        batches.iter().map(|b| b.items().len()).sum::<usize>(),
        32769
    );
    assert_eq!(pending(&d), 32769);
}
