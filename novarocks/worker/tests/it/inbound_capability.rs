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

use std::{
    num::NonZeroUsize,
    sync::{Arc, mpsc},
    time::Duration,
};

use novarocks_cluster_types::UniqueId;
use novarocks_execution_types::{AttemptId, QueryExecutionId, QueryId, StageId, TaskId};
use novarocks_execution_types::{
    ExchangeInbound, ExchangeSource, ExchangeStreamIdentity, ExchangeTopology, FragmentNodeId,
    NodeExecutionRef, TaskDescriptor, TaskIdentity,
};

use novarocks_worker::{InboundFrameClaim, TaskInboundCapabilities};

fn descriptor(query: i64, kernel: UniqueId) -> (TaskDescriptor, ExchangeStreamIdentity) {
    descriptor_on(
        query,
        kernel,
        novarocks_cluster_types::testkit::worker_process_id(),
    )
}

fn descriptor_on(
    query: i64,
    kernel: UniqueId,
    worker: novarocks_cluster_types::WorkerProcessId,
) -> (TaskDescriptor, ExchangeStreamIdentity) {
    let execution =
        QueryExecutionId::new(QueryId::new(query, query + 1), AttemptId::new(1).unwrap()).unwrap();
    let destination = TaskIdentity::new(
        execution,
        StageId::new(1).unwrap(),
        TaskId::new(1).unwrap(),
        worker,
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
fn retained_normal_close_does_not_block_new_destination_installation() {
    use novarocks_execution_types::failure::FailureProjection;
    let capabilities = TaskInboundCapabilities::new();
    let (first, source) = descriptor(101, UniqueId::new(1, 2));
    let (second, second_source) = descriptor(201, UniqueId::new(3, 4));
    capabilities.install(Arc::new(first.clone())).unwrap();
    assert_eq!(capabilities.inbound_retention(), (0, 0));
    capabilities.close_normally(&first, || {});
    let retained = capabilities.inbound_retention();
    assert_eq!(retained.0, 1);
    assert!(retained.1 > 0);
    let closed = capabilities.install(Arc::new(first.clone())).unwrap_err();
    assert_eq!(
        closed.failure_fact().evidence(),
        novarocks_execution_types::failure::FailureEvidence::StopObservation
    );
    capabilities.install(Arc::new(second.clone())).unwrap();
    assert_eq!(capabilities.inbound_retention(), retained);
    assert!(matches!(
        capabilities.claim_stream(source).unwrap_err(),
        InboundFrameClaim::NormallyClosed(_)
    ));
    assert_eq!(
        capabilities
            .claim_stream(second_source)
            .unwrap()
            .sender_count(),
        1
    );
    let node_execution = NodeExecutionRef::new(
        first.identity().query_execution_id(),
        novarocks_cluster_types::testkit::coordinator_process_id(),
        first.identity().worker_process_id(),
    );
    capabilities.forget_node_execution(node_execution);
    assert_eq!(capabilities.inbound_retention(), (0, 0));
    assert_eq!(
        capabilities.claim_stream(source).unwrap_err(),
        InboundFrameClaim::NotHeld
    );
    assert_eq!(
        capabilities
            .claim_stream(second_source)
            .unwrap()
            .sender_count(),
        1
    );
    capabilities.remove(&second);
}

#[test]
fn retained_normal_close_keeps_original_facts_across_replay_and_late_removal() {
    use novarocks_execution_types::{ExchangeCloseDisposition, ExchangeFrameSequence};
    use std::cell::Cell;
    let owner = TaskInboundCapabilities::new();
    let (first, source) = descriptor(111, UniqueId::new(11, 12));
    let (second, _) = descriptor(211, UniqueId::new(13, 14));
    owner.install(Arc::new(first.clone())).unwrap();
    let callbacks = Cell::new(0);
    owner.close_normally(&first, || callbacks.set(callbacks.get() + 1));
    let InboundFrameClaim::NormallyClosed(original) = owner.claim_stream(source).unwrap_err()
    else {
        panic!("the original exact normal-close record remains visible");
    };
    let original = original.close();
    let retention = owner.inbound_retention();
    assert_eq!(retention.0, 1);
    assert!(retention.1 > 0);
    owner.install(Arc::new(second.clone())).unwrap();
    owner
        .close_normally_with_facts(&first, vec![original], || {
            callbacks.set(callbacks.get() + 1);
        })
        .unwrap();
    assert_eq!(callbacks.get(), 2);
    assert_eq!(owner.inbound_retention(), retention);

    owner.remove(&first);
    assert_eq!(owner.inbound_retention(), retention);
    let mut conflicting = original;
    conflicting.disposition = ExchangeCloseDisposition::Consumed {
        final_sequence: ExchangeFrameSequence::FIRST,
    };
    assert!(
        owner
            .close_normally_with_facts(&first, vec![conflicting], || {
                callbacks.set(callbacks.get() + 1);
            })
            .is_err(),
        "a replay cannot replace the original receiver-authored close fact"
    );
    assert_eq!(callbacks.get(), 2, "refusal precedes metadata detachment");
    let InboundFrameClaim::NormallyClosed(retained) = owner.claim_stream(source).unwrap_err()
    else {
        panic!("a conflicting replay cannot erase the original record");
    };
    assert_eq!(retained.close(), original);
    assert_eq!(owner.inbound_retention(), retention);

    owner.forget_node_execution(NodeExecutionRef::new(
        first.identity().query_execution_id(),
        novarocks_cluster_types::testkit::coordinator_process_id(),
        first.identity().worker_process_id(),
    ));
    assert_eq!(owner.inbound_retention(), (0, 0));
    owner.remove(&second);
}

#[test]
fn only_exact_frozen_input_receives_normal_close() {
    let capabilities = TaskInboundCapabilities::new();
    let (task, stream) = descriptor(301, UniqueId::new(5, 6));
    capabilities.install(Arc::new(task.clone())).unwrap();
    let mut delivered = 0;
    capabilities
        .with_claimed_stream(stream, |_| {
            delivered += 1;
            Ok::<_, ()>(())
        })
        .unwrap()
        .unwrap();
    capabilities.close_normally(&task, || {});
    let claim = capabilities.with_claimed_stream(stream, |_| {
        delivered += 1;
        Ok::<_, ()>(())
    });
    let Err(InboundFrameClaim::NormallyClosed(proof)) = claim else {
        panic!("missing original close")
    };
    assert_eq!(proof.destination(), task.identity());
    assert_eq!(proof.sender_count(), 1);
    assert_eq!(delivered, 1);
    assert_wrong_routes(&capabilities, stream);
}
fn assert_wrong_routes(owner: &TaskInboundCapabilities, stream: ExchangeStreamIdentity) {
    let source = stream.source();
    let foreign = TaskIdentity::new(
        source.task().query_execution_id(),
        source.task().stage_id(),
        TaskId::new(99).unwrap(),
        source.task().worker_process_id(),
    );
    let other =
        ExchangeStreamIdentity::try_new(source, foreign, stream.destination_node()).unwrap();
    assert_eq!(owner.claim_stream(other), Err(InboundFrameClaim::NotHeld));
    for (sender, node) in [
        (ExchangeSource::new(foreign, 0), stream.destination_node()),
        (
            ExchangeSource::new(source.task(), 1),
            stream.destination_node(),
        ),
        (source, FragmentNodeId::new(12)),
    ] {
        let wrong = ExchangeStreamIdentity::try_new(sender, stream.destination(), node).unwrap();
        assert!(matches!(
            owner.claim_stream(wrong),
            Err(InboundFrameClaim::Refused(_))
        ));
    }
}

#[test]
fn an_inbound_frame_is_admitted_only_while_its_task_holds_a_capability() {
    let owner = TaskInboundCapabilities::new();
    let (task, stream) = descriptor(11, UniqueId::new(71, 72));
    assert_eq!(owner.claim_stream(stream), Err(InboundFrameClaim::NotHeld));
    owner.install(Arc::new(task.clone())).unwrap();
    let admission = owner.claim_stream(stream).unwrap();
    assert_eq!(admission.destination(), task.identity());
    assert_eq!(admission.source(), stream.source());
    assert_eq!(admission.sender_count(), 1);
    owner.remove(&task);
    assert_eq!(owner.claim_stream(stream), Err(InboundFrameClaim::NotHeld));
}
#[test]
fn a_frame_from_a_sender_the_topology_never_froze_is_refused() {
    let owner = TaskInboundCapabilities::new();
    let (task, stream) = descriptor(12, UniqueId::new(71, 72));
    owner.install(Arc::new(task)).unwrap();
    assert_wrong_routes(&owner, stream);
}

#[test]
fn the_task_substrate_claims_its_own_destinations_and_refuses_each_mismatch_by_reason() {
    let owner = TaskInboundCapabilities::new();
    let (task, stream) = descriptor(14, UniqueId::new(81, 82));
    owner.install(Arc::new(task.clone())).unwrap();
    assert!(owner.install(Arc::new(task.clone())).is_err());
    assert_eq!(owner.claim_stream(stream).unwrap().sender_count(), 1);
    assert_wrong_routes(&owner, stream);
    owner.close_normally(&task, || {});
    assert_wrong_routes(&owner, stream);
}
#[test]
fn withdrawing_a_capability_never_removes_another_tasks_entry() {
    let owner = TaskInboundCapabilities::new();
    let key = UniqueId::new(71, 72);
    let (first, a) = descriptor(13, key);
    let (second, b) = descriptor_on(14, key, first.identity().worker_process_id());
    owner.install(Arc::new(first.clone())).unwrap();
    owner.remove(&second);
    assert_eq!(owner.len(), 1);
    owner.install(Arc::new(second.clone())).unwrap();
    assert_eq!(
        owner.claim_stream(a).unwrap().destination(),
        first.identity()
    );
    assert_eq!(
        owner.claim_stream(b).unwrap().destination(),
        second.identity()
    );
    owner.close_normally(&first, || {});
    owner.remove(&first);
    assert!(matches!(
        owner.claim_stream(a),
        Err(InboundFrameClaim::NormallyClosed(_))
    ));
    assert_eq!(
        owner.claim_stream(b).unwrap().destination(),
        second.identity()
    );
    owner.forget_node_execution(NodeExecutionRef::new(
        first.identity().query_execution_id(),
        novarocks_cluster_types::testkit::coordinator_process_id(),
        first.identity().worker_process_id(),
    ));
    owner.remove(&first);
    assert_eq!(owner.claim_stream(a), Err(InboundFrameClaim::NotHeld));
    assert_eq!(owner.claim_stream(b).unwrap().source(), b.source());
    owner.remove(&second);
    assert!(owner.is_empty());
}
#[test]
fn normal_node_execution_close_keeps_installed_data_and_abort_revokes_it_while_late_install_stays_fenced()
 {
    let owner = TaskInboundCapabilities::new();
    let (task, stream) = descriptor(15, UniqueId::new(71, 72));
    let node = NodeExecutionRef::new(
        task.identity().query_execution_id(),
        novarocks_cluster_types::testkit::coordinator_process_id(),
        task.identity().worker_process_id(),
    );
    owner.install(Arc::new(task.clone())).unwrap();
    owner.close_node_execution(node);
    assert_eq!(
        owner.claim_stream(stream).unwrap().source(),
        stream.source()
    );
    owner.abort_node_execution(node);
    assert_eq!(
        owner.claim_stream(stream),
        Err(InboundFrameClaim::FailureStopped { sender_count: 1 })
    );
    owner.remove(&task);
    assert!(owner.node_execution_admission_aborted(node.query_execution_id()));
    assert!(
        owner
            .install(Arc::new(task))
            .unwrap_err()
            .detail()
            .as_str()
            .contains("node execution closed")
    );
}
#[test]
fn abort_revokes_prior_normal_close_evidence() {
    let capabilities = TaskInboundCapabilities::new();
    let kernel = UniqueId::new(8, 9);
    let (descriptor, source) = descriptor(401, kernel);
    capabilities.install(Arc::new(descriptor.clone())).unwrap();
    let node_execution = NodeExecutionRef::new(
        descriptor.identity().query_execution_id(),
        novarocks_cluster_types::testkit::coordinator_process_id(),
        descriptor.identity().worker_process_id(),
    );
    capabilities.close_node_execution(node_execution);
    assert_eq!(
        capabilities.claim_stream(source).unwrap().sender_count(),
        1,
        "normal closure preserves this already installed exact stream"
    );
    capabilities
        .claim_stream(source)
        .expect("the same installed DATA admission remains valid");
    let later = TaskDescriptor::try_new(
        TaskIdentity::new(
            node_execution.query_execution_id(),
            descriptor.identity().stage_id(),
            TaskId::new(2).unwrap(),
            node_execution.worker_process_id(),
        ),
        UniqueId::new(10, 11),
        descriptor.pipeline_dop(),
        Vec::new(),
        descriptor.topology().clone(),
    )
    .unwrap();
    assert!(
        capabilities.install(Arc::new(later)).is_err(),
        "the same normal closure still fences a new destination"
    );
    capabilities.close_normally(&descriptor, || {});
    capabilities.abort_node_execution(node_execution);
    assert_eq!(
        capabilities.claim_stream(source).unwrap_err(),
        InboundFrameClaim::FailureStopped { sender_count: 1 }
    );
}

#[test]
fn failure_stop_preserves_exact_installed_route_through_detach_and_request_horizon() {
    for abort in [false, true] {
        let (descriptor, source) = descriptor(408, UniqueId::new(17, 19));
        let owner = TaskInboundCapabilities::new();
        let task = descriptor.identity();
        let node_execution = NodeExecutionRef::new(
            task.query_execution_id(),
            novarocks_cluster_types::testkit::coordinator_process_id(),
            task.worker_process_id(),
        );
        owner.stop_failed_task(&descriptor);
        assert_eq!(
            owner.claim_stream(source).unwrap_err(),
            InboundFrameClaim::NotHeld
        );
        owner.install(Arc::new(descriptor.clone())).unwrap();
        let input = &descriptor.topology().inbound()[0];
        let stream = novarocks_execution_types::ExchangeStreamIdentity::try_new(
            input.sources()[0],
            task,
            input.node_id(),
        )
        .unwrap();
        // The receiver claimed the callback before the failure fenced new work.
        assert_eq!(
            owner.with_claimed_stream(stream, |_| {
                if abort {
                    owner.abort_node_execution(node_execution);
                } else {
                    owner.stop_failed_task(&descriptor);
                }
                Ok::<_, ()>("original callback")
            }),
            Ok(Ok("original callback")),
        );
        let stopped = InboundFrameClaim::FailureStopped { sender_count: 1 };
        assert_eq!(owner.claim_stream(stream), Err(stopped.clone()));
        owner.remove(&descriptor);
        assert_eq!(owner.claim_stream(stream), Err(stopped));
        let retained = owner.try_inbound_retention_snapshot().unwrap();
        assert_eq!(retained.records, 1);
        assert!(retained.metadata_bytes_estimate.unwrap() > 0);
        let input_source = input.sources()[0];
        let wrong_source = ExchangeSource::new(
            TaskIdentity::new(
                task.query_execution_id(),
                input_source.task().stage_id(),
                input_source.task().task_id(),
                novarocks_cluster_types::testkit::worker_process_id(),
            ),
            input_source.sender_ordinal(),
        );
        let wrong_stream = novarocks_execution_types::ExchangeStreamIdentity::try_new(
            wrong_source,
            task,
            input.node_id(),
        )
        .unwrap();
        assert!(matches!(
            owner.claim_stream(wrong_stream),
            Err(InboundFrameClaim::Refused(_))
        ));
        owner.forget_node_execution(node_execution);
        assert_eq!(owner.claim_stream(stream), Err(InboundFrameClaim::NotHeld));
        assert_eq!(owner.inbound_retention(), (0, 0));
    }
}

#[test]
fn normal_close_waits_for_its_receiver_without_blocking_other_destinations() {
    let capabilities = TaskInboundCapabilities::new();
    let first_key = UniqueId::new(31, 32);
    let second_key = UniqueId::new(41, 42);
    let (first, first_source) = descriptor(501, first_key);
    let (second, second_source) = descriptor(601, second_key);
    capabilities.install(Arc::new(first.clone())).unwrap();
    capabilities.install(Arc::new(second)).unwrap();
    let (entered_tx, entered_rx) = mpsc::channel();
    let (release_tx, release_rx) = mpsc::channel();
    let delivering = Arc::clone(&capabilities);
    let first_push = std::thread::spawn(move || {
        delivering.with_claimed_stream(first_source, |_| {
            entered_tx.send(()).unwrap();
            release_rx.recv().unwrap();
            Ok::<_, ()>(())
        })
    });
    entered_rx.recv_timeout(Duration::from_secs(2)).unwrap();
    let (closed_tx, closed_rx) = mpsc::channel();
    let closing = Arc::clone(&capabilities);
    let close = std::thread::spawn(move || {
        closing.close_normally(&first, || {
            closed_tx.send(()).unwrap();
        })
    });
    assert_eq!(
        capabilities.with_claimed_stream(second_source, |_| Ok::<_, ()>(())),
        Ok(Ok(()))
    );
    assert!(
        closed_rx.recv_timeout(Duration::from_millis(20)).is_err(),
        "retirement must wait for accepted delivery"
    );
    release_tx.send(()).unwrap();
    assert_eq!(first_push.join().unwrap(), Ok(Ok(())));
    close.join().unwrap();
    assert!(matches!(
        capabilities.claim_stream(first_source).unwrap_err(),
        InboundFrameClaim::NormallyClosed(_)
    ));
    assert!(matches!(
        capabilities
            .claim_stream(second_source)
            .unwrap()
            .sender_count(),
        1
    ));
}
#[test]
fn exact_stream_claim_uses_frozen_tasks_and_count() {
    use novarocks_execution_types::{ExchangeSource, ExchangeStreamIdentity};
    let capabilities = TaskInboundCapabilities::new();
    let (descriptor, _) = descriptor(501, UniqueId::new(51, 52));
    capabilities.install(Arc::new(descriptor.clone())).unwrap();
    let node = &descriptor.topology().inbound()[0];
    let source = node.sources()[0];
    let stream =
        ExchangeStreamIdentity::try_new(source, descriptor.identity(), node.node_id()).unwrap();
    assert_eq!(capabilities.claim_stream(stream).unwrap().sender_count(), 1);
    let forged = TaskIdentity::new(
        source.task().query_execution_id(),
        source.task().stage_id(),
        source.task().task_id(),
        novarocks_cluster_types::testkit::worker_process_id(),
    );
    let forged_stream = ExchangeStreamIdentity::try_new(
        ExchangeSource::new(forged, source.sender_ordinal()),
        descriptor.identity(),
        node.node_id(),
    )
    .unwrap();
    assert!(matches!(
        capabilities.claim_stream(forged_stream),
        Err(InboundFrameClaim::Refused(_))
    ));
    let claimed =
        capabilities.with_claimed_stream(stream, |admission| Ok::<_, ()>(admission.sender_count()));
    assert_eq!(claimed, Ok(Ok(1)));
}

#[test]
fn strict_normal_retirement_requires_exact_receiver_consumption_facts() {
    use novarocks_execution_types::{
        ExchangeCloseDisposition, ExchangeDeliveryRequirement, ExchangeFrameSequence,
        ExchangeStreamClose, ExchangeStreamIdentity,
    };
    let (base, _) = descriptor(601, UniqueId::new(61, 62));
    let node = &base.topology().inbound()[0];
    let strict = TaskDescriptor::try_new(
        base.identity(),
        base.task_key(),
        NonZeroUsize::new(1).unwrap(),
        Vec::new(),
        ExchangeTopology::try_new(
            Vec::new(),
            vec![
                ExchangeInbound::try_new(
                    node.node_id(),
                    node.sources().to_vec(),
                    ExchangeDeliveryRequirement::MustDrain,
                )
                .unwrap(),
            ],
        )
        .unwrap(),
    )
    .unwrap();
    let capabilities = TaskInboundCapabilities::new();
    capabilities.install(Arc::new(strict.clone())).unwrap();
    let retired = std::sync::atomic::AtomicBool::new(false);
    let stream =
        ExchangeStreamIdentity::try_new(node.sources()[0], strict.identity(), node.node_id())
            .unwrap();
    assert!(
        capabilities
            .close_normally_with_facts(
                &strict,
                vec![ExchangeStreamClose {
                    stream,
                    disposition: ExchangeCloseDisposition::Withdrawn
                }],
                || retired.store(true, std::sync::atomic::Ordering::SeqCst)
            )
            .is_err()
    );
    assert!(!retired.load(std::sync::atomic::Ordering::SeqCst));
    let close = ExchangeStreamClose {
        stream,
        disposition: ExchangeCloseDisposition::Consumed {
            final_sequence: ExchangeFrameSequence::try_new(7).unwrap(),
        },
    };
    capabilities
        .close_normally_with_facts(&strict, vec![close], || {
            retired.store(true, std::sync::atomic::Ordering::SeqCst)
        })
        .unwrap();
    assert!(retired.load(std::sync::atomic::Ordering::SeqCst));
    let Err(InboundFrameClaim::NormallyClosed(proof)) = capabilities.claim_stream(stream) else {
        panic!("expected frozen per-source close")
    };
    assert_eq!(proof.close(), close);
    assert_eq!(proof.sender_count(), 1);
}
#[test]
fn checked_close_rejects_missing_duplicate_foreign_and_strict_withdrawn_facts() {
    use novarocks_execution_types::{
        ExchangeCloseDisposition, ExchangeDeliveryRequirement, ExchangeFrameSequence,
        ExchangeStreamClose, ExchangeStreamIdentity,
    };
    let (base, _) = descriptor(701, UniqueId::new(71, 72));
    let source = base.topology().inbound()[0].sources()[0];
    let topology = ExchangeTopology::try_new(
        Vec::new(),
        vec![
            ExchangeInbound::try_new(
                FragmentNodeId::new(7),
                vec![source],
                ExchangeDeliveryRequirement::MustDrain,
            )
            .unwrap(),
            ExchangeInbound::try_new(
                FragmentNodeId::new(8),
                vec![source],
                ExchangeDeliveryRequirement::DemandDriven,
            )
            .unwrap(),
        ],
    )
    .unwrap();
    let descriptor = TaskDescriptor::try_new(
        base.identity(),
        base.task_key(),
        NonZeroUsize::new(1).unwrap(),
        Vec::new(),
        topology,
    )
    .unwrap();
    let capabilities = TaskInboundCapabilities::new();
    capabilities.install(Arc::new(descriptor.clone())).unwrap();
    let stream = |node| {
        ExchangeStreamIdentity::try_new(source, descriptor.identity(), FragmentNodeId::new(node))
            .unwrap()
    };
    let first = ExchangeStreamClose {
        stream: stream(7),
        disposition: ExchangeCloseDisposition::Consumed {
            final_sequence: ExchangeFrameSequence::try_new(17).unwrap(),
        },
    };
    let second = ExchangeStreamClose {
        stream: stream(8),
        disposition: ExchangeCloseDisposition::Withdrawn,
    };
    let invalids = [
        vec![],
        vec![first],
        vec![first, first],
        vec![
            first,
            ExchangeStreamClose {
                stream: stream(99),
                ..second
            },
        ],
        vec![
            ExchangeStreamClose {
                disposition: ExchangeCloseDisposition::Withdrawn,
                ..first
            },
            second,
        ],
    ];
    for closes in invalids {
        let retired = std::sync::atomic::AtomicBool::new(false);
        assert!(
            capabilities
                .close_normally_with_facts(&descriptor, closes, || {
                    retired.store(true, std::sync::atomic::Ordering::SeqCst);
                })
                .is_err()
        );
        assert!(!retired.load(std::sync::atomic::Ordering::SeqCst));
        assert!(capabilities.claim_stream(first.stream).is_ok());
    }
    capabilities
        .close_normally_with_facts(&descriptor, vec![second, first], || {})
        .unwrap();
    for expected in [first, second] {
        let Err(InboundFrameClaim::NormallyClosed(proof)) =
            capabilities.claim_stream(expected.stream)
        else {
            panic!("expected exact per-input close fact");
        };
        assert_eq!(proof.close(), expected);
    }
}

#[test]
fn legacy_void_retirement_records_withdrawal_and_never_forges_consumption() {
    use novarocks_execution_types::{ExchangeCloseDisposition, ExchangeStreamIdentity};
    let (descriptor, _) = descriptor(801, UniqueId::new(81, 82));
    let input = &descriptor.topology().inbound()[0];
    let stream =
        ExchangeStreamIdentity::try_new(input.sources()[0], descriptor.identity(), input.node_id())
            .unwrap();
    let capabilities = TaskInboundCapabilities::new();
    capabilities.install(Arc::new(descriptor.clone())).unwrap();
    capabilities.close_normally(&descriptor, || {});
    let Err(InboundFrameClaim::NormallyClosed(proof)) = capabilities.claim_stream(stream) else {
        panic!("expected original DemandDriven normal close");
    };
    assert_eq!(
        proof.close().disposition,
        ExchangeCloseDisposition::Withdrawn
    );
    let forged = TaskIdentity::new(
        stream.source().task().query_execution_id(),
        stream.source().task().stage_id(),
        stream.source().task().task_id(),
        novarocks_cluster_types::testkit::worker_process_id(),
    );
    let forged = ExchangeStreamIdentity::try_new(
        ExchangeSource::new(forged, stream.source().sender_ordinal()),
        descriptor.identity(),
        input.node_id(),
    )
    .unwrap();
    assert!(matches!(
        capabilities.claim_stream(forged),
        Err(InboundFrameClaim::Refused(_))
    ));
    let mut delivered = false;
    assert!(
        capabilities
            .with_claimed_stream(stream, |_| {
                delivered = true;
                Ok::<_, ()>(())
            })
            .is_err()
    );
    assert!(!delivered);
}

#[test]
fn exact_stream_delivery_releases_process_lock_and_retirement_waits_for_callback() {
    use novarocks_execution_types::ExchangeStreamIdentity;
    let (descriptor, _) = descriptor(901, UniqueId::new(91, 92));
    let node = &descriptor.topology().inbound()[0];
    let stream =
        ExchangeStreamIdentity::try_new(node.sources()[0], descriptor.identity(), node.node_id())
            .unwrap();
    let capabilities = TaskInboundCapabilities::new();
    capabilities.install(Arc::new(descriptor.clone())).unwrap();
    let (entered_tx, entered_rx) = mpsc::channel();
    let (release_tx, release_rx) = mpsc::channel();
    let delivery_owner = Arc::clone(&capabilities);
    let delivery = std::thread::spawn(move || {
        delivery_owner.with_claimed_stream(stream, |_| {
            assert_eq!(
                delivery_owner.len(),
                1,
                "callback does not hold process lock"
            );
            entered_tx.send(()).unwrap();
            release_rx.recv().unwrap();
            Ok::<_, ()>(())
        })
    });
    entered_rx.recv_timeout(Duration::from_secs(2)).unwrap();
    let (closed_tx, closed_rx) = mpsc::channel();
    let close_owner = Arc::clone(&capabilities);
    let close = std::thread::spawn(move || {
        close_owner.close_normally(&descriptor, || closed_tx.send(()).unwrap())
    });
    assert!(closed_rx.recv_timeout(Duration::from_millis(20)).is_err());
    release_tx.send(()).unwrap();
    assert_eq!(delivery.join().unwrap(), Ok(Ok(())));
    close.join().unwrap();
    closed_rx.recv_timeout(Duration::from_secs(2)).unwrap();
    assert!(matches!(
        capabilities.claim_stream(stream),
        Err(InboundFrameClaim::NormallyClosed(_))
    ));
}
