// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

use std::{num::NonZeroUsize, sync::Arc};

use novarocks_cluster_types::UniqueId;
use novarocks_execution_types::{AttemptId, QueryExecutionId, QueryId, StageId, TaskId};
use novarocks_execution_types::{
    ExchangeInbound, ExchangeSource, ExchangeStreamIdentity, ExchangeTopology, FragmentNodeId,
    NodeExecutionRef, TaskDescriptor, TaskIdentity,
};

use super::{InboundFrameClaim, InboundRetentionSnapshot, TaskInboundCapabilities};

fn descriptor(query: i64, kernel: UniqueId) -> (TaskDescriptor, ExchangeStreamIdentity) {
    let execution =
        QueryExecutionId::new(QueryId::new(query, query + 1), AttemptId::new(1).unwrap()).unwrap();
    let destination = TaskIdentity::new(
        execution,
        StageId::new(1).unwrap(),
        TaskId::new(1).unwrap(),
        novarocks_cluster_types::testkit::worker_process_id(),
    );
    let source = TaskIdentity::new(
        execution,
        StageId::new(2).unwrap(),
        TaskId::new(1).unwrap(),
        novarocks_cluster_types::testkit::worker_process_id(),
    );
    let topology = ExchangeTopology::try_new(
        Vec::new(),
        vec![
            ExchangeInbound::try_new(
                FragmentNodeId::new(7),
                vec![ExchangeSource::new(source, 0)],
                novarocks_execution_types::ExchangeDeliveryRequirement::DemandDriven,
            )
            .unwrap(),
        ],
    )
    .unwrap();
    (
        TaskDescriptor::try_new(
            destination,
            kernel,
            NonZeroUsize::new(1).unwrap(),
            Vec::new(),
            topology,
        )
        .unwrap(),
        ExchangeStreamIdentity::try_new(
            ExchangeSource::new(source, 0),
            destination,
            FragmentNodeId::new(7),
        )
        .unwrap(),
    )
}

#[test]
fn normal_close_metadata_grows_with_actual_records_until_each_node_execution_forgets() {
    let (first, first_source) = descriptor(102, UniqueId::new(101, 102));
    let (second, second_source) = descriptor(202, UniqueId::new(201, 202));
    let (third, _) = descriptor(302, UniqueId::new(301, 302));
    let capabilities = TaskInboundCapabilities::new();
    capabilities.install(Arc::new(first.clone())).unwrap();
    capabilities.close_normally(&first, || {});
    let first_retained = capabilities.inbound_retention();
    assert_eq!(first_retained.0, 1);
    assert!(first_retained.1 > 0);
    capabilities.install(Arc::new(second.clone())).unwrap();
    capabilities.install(Arc::new(third.clone())).unwrap();
    assert_eq!(capabilities.inbound_retention(), first_retained);
    capabilities.close_normally(&second, || {});
    let both_retained = capabilities.inbound_retention();
    assert_eq!(both_retained.0, 2);
    assert_eq!(
        capabilities.try_inbound_retention_snapshot(),
        Some(InboundRetentionSnapshot {
            records: both_retained.0,
            metadata_bytes_estimate: Some(both_retained.1),
        })
    );
    {
        let _original_lock = capabilities.state.lock().unwrap();
        assert!(capabilities.try_inbound_retention_snapshot().is_none());
    }
    assert!(both_retained.1 > first_retained.1);
    assert!(matches!(
        capabilities.claim_stream(first_source).unwrap_err(),
        InboundFrameClaim::NormallyClosed(_)
    ));
    assert!(matches!(
        capabilities.claim_stream(second_source).unwrap_err(),
        InboundFrameClaim::NormallyClosed(_)
    ));
    capabilities.remove(&third);
    assert_eq!(capabilities.inbound_retention(), both_retained);
    capabilities.forget_node_execution(NodeExecutionRef::new(
        first.identity().query_execution_id(),
        novarocks_cluster_types::testkit::coordinator_process_id(),
        first.identity().worker_process_id(),
    ));
    assert_eq!(
        capabilities.claim_stream(first_source).unwrap_err(),
        InboundFrameClaim::NotHeld
    );
    assert_eq!(capabilities.inbound_retention().0, 1);
    let remaining = capabilities.inbound_retention();
    assert_eq!(
        capabilities.try_inbound_retention_snapshot(),
        Some(InboundRetentionSnapshot {
            records: remaining.0,
            metadata_bytes_estimate: Some(remaining.1),
        })
    );
    assert!(matches!(
        capabilities.claim_stream(second_source).unwrap_err(),
        InboundFrameClaim::NormallyClosed(_)
    ));
    capabilities.forget_node_execution(NodeExecutionRef::new(
        second.identity().query_execution_id(),
        novarocks_cluster_types::testkit::coordinator_process_id(),
        second.identity().worker_process_id(),
    ));
    assert_eq!(
        capabilities.claim_stream(second_source).unwrap_err(),
        InboundFrameClaim::NotHeld
    );
    assert_eq!(capabilities.inbound_retention(), (0, 0));
    assert_eq!(
        capabilities.try_inbound_retention_snapshot(),
        Some(InboundRetentionSnapshot {
            records: 0,
            metadata_bytes_estimate: Some(0),
        })
    );
    assert!(capabilities.state.lock().unwrap().retained.is_empty());
}

#[test]
fn wide_inbound_uses_the_same_index_and_exact_routes_after_normal_close() {
    use super::STREAM_LOOKUPS;
    use novarocks_execution_types::{
        ExchangeCloseDisposition, ExchangeDeliveryRequirement, ExchangeFrameSequence,
        ExchangeStreamClose, ExchangeStreamIdentity,
    };
    use std::cell::Cell;

    for width in [4_097, 8_194] {
        let (base, _) = descriptor(502, UniqueId::new(51, 52));
        let destination = base.identity();
        let kernel = base.task_key();
        let node = FragmentNodeId::new(7);
        let source_worker = novarocks_cluster_types::testkit::worker_process_id();
        let source = |ordinal| {
            ExchangeSource::new(
                TaskIdentity::new(
                    destination.query_execution_id(),
                    StageId::new(2).unwrap(),
                    TaskId::new(ordinal + 1).unwrap(),
                    source_worker,
                ),
                ordinal,
            )
        };
        let strict = ExchangeInbound::try_new(
            node,
            (0..width).rev().map(source).collect(),
            ExchangeDeliveryRequirement::MustDrain,
        )
        .unwrap();
        let other_node = FragmentNodeId::new(93);
        let other_input = ExchangeInbound::try_new(
            other_node,
            vec![source(0)],
            ExchangeDeliveryRequirement::DemandDriven,
        )
        .unwrap();
        let descriptor = Arc::new(
            TaskDescriptor::try_new(
                destination,
                kernel,
                NonZeroUsize::new(1).unwrap(),
                Vec::new(),
                ExchangeTopology::try_new(Vec::new(), vec![other_input, strict]).unwrap(),
            )
            .unwrap(),
        );
        let stream =
            |sender, target| ExchangeStreamIdentity::try_new(sender, destination, target).unwrap();
        let exact_source = source(0);
        let exact = stream(exact_source, node);
        let exact_close = ExchangeStreamClose {
            stream: exact,
            disposition: ExchangeCloseDisposition::Consumed {
                final_sequence: ExchangeFrameSequence::FIRST,
            },
        };

        let capabilities = TaskInboundCapabilities::new();
        capabilities.install(Arc::clone(&descriptor)).unwrap();
        let installed_index = Arc::clone(descriptor.topology().inbound_index());

        let check_refusals = || {
            let foreign_task = TaskIdentity::new(
                exact_source.task().query_execution_id(),
                exact_source.task().stage_id(),
                exact_source.task().task_id(),
                novarocks_cluster_types::testkit::worker_process_id(),
            );
            let foreign_destination = TaskIdentity::new(
                destination.query_execution_id(),
                destination.stage_id(),
                destination.task_id(),
                novarocks_cluster_types::testkit::worker_process_id(),
            );
            let missing =
                ExchangeStreamIdentity::try_new(exact_source, foreign_destination, node).unwrap();
            assert_eq!(
                capabilities.claim_stream(missing),
                Err(InboundFrameClaim::NotHeld)
            );
            for wrong in [
                stream(ExchangeSource::new(foreign_task, 0), node),
                stream(ExchangeSource::new(exact_source.task(), 1), node),
                stream(exact_source, FragmentNodeId::new(8)),
            ] {
                assert!(matches!(
                    capabilities.claim_stream(wrong),
                    Err(InboundFrameClaim::Refused(_))
                ));
            }
        };

        // Observe the actual node and source lookups on the synchronous
        // delivery route. The retained route adds one indexed close read.
        let before = STREAM_LOOKUPS.with(Cell::get);
        let open = capabilities.with_claimed_stream(exact, Ok::<_, ()>);
        let admission = open.unwrap().unwrap();
        assert_eq!(admission.source(), exact_source);
        assert_eq!(admission.sender_count(), width);
        assert_eq!(STREAM_LOOKUPS.with(Cell::get) - before, 2);
        check_refusals();

        let mut closes = (0..width)
            .rev()
            .map(|ordinal| ExchangeStreamClose {
                stream: stream(source(ordinal), node),
                disposition: ExchangeCloseDisposition::Consumed {
                    final_sequence: ExchangeFrameSequence::try_new(u64::from(ordinal) + 1).unwrap(),
                },
            })
            .collect::<Vec<_>>();
        closes.push(ExchangeStreamClose {
            stream: stream(source(0), other_node),
            disposition: ExchangeCloseDisposition::Withdrawn,
        });
        capabilities
            .close_normally_with_facts(&descriptor, closes, || {})
            .unwrap();
        {
            let state = capabilities.state.lock().unwrap();
            assert!(Arc::ptr_eq(
                &installed_index,
                &state.retained[&destination].inbound
            ));
        }
        let before = STREAM_LOOKUPS.with(Cell::get);
        let claim: Result<Result<(), ()>, _> = capabilities.with_claimed_stream(exact, |_| {
            panic!("a normally closed stream cannot invoke its receiver")
        });
        let Err(InboundFrameClaim::NormallyClosed(closed)) = claim else {
            panic!("the exact original close remains available")
        };
        assert_eq!(closed.close(), exact_close);
        assert_eq!(closed.sender_count(), width);
        assert_eq!(STREAM_LOOKUPS.with(Cell::get) - before, 3);
        let Err(InboundFrameClaim::NormallyClosed(last)) =
            capabilities.claim_stream(stream(source(width - 1), node))
        else {
            panic!("the final ordinal has its own close fact")
        };
        assert_eq!(
            last.close().disposition,
            ExchangeCloseDisposition::Consumed {
                final_sequence: ExchangeFrameSequence::try_new(u64::from(width)).unwrap()
            }
        );
        assert!(matches!(
            capabilities.claim_stream(stream(source(0), other_node)),
            Err(InboundFrameClaim::NormallyClosed(closed))
                if closed.close().disposition == ExchangeCloseDisposition::Withdrawn
        ));
        check_refusals();
    }
}

#[test]
fn abnormal_retirement_moves_the_original_capture_and_destroys_it_after_both_fences() {
    use std::sync::{
        RwLock,
        atomic::{AtomicUsize, Ordering},
    };
    struct Capture {
        owner: Arc<TaskInboundCapabilities>,
        gate: Arc<RwLock<()>>,
        drops: Arc<AtomicUsize>,
    }
    impl Drop for Capture {
        fn drop(&mut self) {
            assert!(self.gate.try_write().is_ok(), "delivery writer exited");
            assert!(
                self.owner.state.try_lock().is_ok(),
                "capability lock exited"
            );
            self.drops.fetch_add(1, Ordering::SeqCst);
        }
    }
    let (descriptor, _) = descriptor(911, UniqueId::new(93, 94));
    let owner = TaskInboundCapabilities::new();
    owner.install(Arc::new(descriptor.clone())).unwrap();
    let gate = owner.state.lock().unwrap().delivery_gates[&descriptor.identity()].clone();
    let drops = Arc::new(AtomicUsize::new(0));
    let original = Box::new(Capture {
        owner: owner.clone(),
        gate: gate.clone(),
        drops: drops.clone(),
    });
    let identity = std::ptr::from_ref(original.as_ref());
    let detached = owner.remove_with_capture(&descriptor, || {
        assert!(
            gate.try_write().is_err(),
            "same writer fence orders the move"
        );
        assert_eq!(owner.len(), 0, "no process lock encloses the move");
        original
    });
    assert_eq!(std::ptr::from_ref(detached.as_ref()), identity);
    assert_eq!(drops.load(Ordering::SeqCst), 0);
    assert_eq!(owner.inbound_retention(), (0, 0));
    drop(detached);
    assert_eq!(drops.load(Ordering::SeqCst), 1);
}
