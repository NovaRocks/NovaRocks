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

//! Project exact domain requests and retain their aliases through physical replay.

use super::*;
use crate::task_execution::intent::OperationIntent;
use novarocks_attempt::effect::TaskDomainIntent;
use novarocks_execution_types::{
    SplitAssignmentIntent, TaskDomainUpdate, TaskIdentity, UpdateTask,
};

fn split_quote(requests: &FrozenSendRequests, passive: &ProtocolIntent) -> usize {
    use novarocks_rpc_codec::operation::wire_size;
    let ProtocolIntent::UpdateTask {
        envelope,
        identity,
        domain,
    } = passive
    else {
        panic!("original update")
    };
    let TaskDomainIntent::SplitAssignment { payload, .. } = &**domain else {
        panic!("one original split")
    };
    let original = &requests.split_payloads[payload].assignment;
    wire_size::update_parts(
        *envelope,
        *identity,
        wire_size::split_assignment(original).unwrap(),
        false,
    )
    .unwrap()
}

use novarocks_execution_types::{
    AttemptId, NodeExecutionRef, OperationKind, QueryExecutionId, QueryId,
};
#[test]
fn core_exchange_updates_preserve_original_wire_request_on_replay() {
    use novarocks_execution_types::ExchangeEdgeId;
    use novarocks_execution_types::{StageId, TaskId};

    let execution =
        QueryExecutionId::new(QueryId::new(0x7a5c, 7), AttemptId::new(1).unwrap()).unwrap();
    let task = |ordinal| {
        TaskIdentity::new(
            execution,
            StageId::new(ordinal).unwrap(),
            TaskId::new(ordinal).unwrap(),
            novarocks_cluster_types::testkit::worker_process_id(),
        )
    };
    let (producer, destination) = (task(1), task(2));
    let edge = ExchangeEdgeId::new(3).unwrap();
    let requests = FrozenSendRequests::default();
    for (passive, original) in [
        (
            TaskDomainIntent::OpenExchangeEdges { edges: vec![edge] },
            TaskDomainUpdate::OpenExchangeEdges { edges: vec![edge] },
        ),
        (
            TaskDomainIntent::CloseExchangeDestination {
                destinations: vec![(edge, destination)],
            },
            TaskDomainUpdate::CloseExchangeDestination {
                destinations: vec![(edge, destination)],
            },
        ),
    ] {
        let operation = novarocks_execution_types::testkit::task_operation_id();
        let original = UpdateTask::try_new(operation, producer, original).unwrap();
        let passive = ProtocolIntent::UpdateTask {
            envelope: original.envelope(),
            identity: producer,
            domain: Arc::new(passive),
        };
        let encode = |op: &OperationIntent| {
            crate::rpc::task_transport::wire::encode_apply_batch(
                std::slice::from_ref(op),
                novarocks_rpc_codec::TransportBudget::DEFAULT,
            )
            .unwrap()
            .request
        };
        let original = encode(&OperationIntent::UpdateTask(Arc::new(original)));
        for _ in 0..2 {
            let projected = requests.resolve(&passive).unwrap();
            assert_eq!(projected.operation_id(), operation);
            let request = encode(&projected);
            use crate::rpc::task_transport::wire::EncodedMethodRequest as M;
            match (&request, &original) {
                (M::Control(a), M::Control(b)) => assert_eq!(a, b),
                (M::Ordinary(a), M::Ordinary(b)) => assert_eq!(a, b),
                _ => panic!("different update methods"),
            }
            let limit = NonZeroU64::new(request.response_max_bytes()).unwrap();
            let actual = match request {
                crate::rpc::task_transport::wire::EncodedMethodRequest::Ordinary(request) => {
                    assert!(!passive.requires_control_progress());
                    prost::Message::encoded_len(&request)
                }
                crate::rpc::task_transport::wire::EncodedMethodRequest::Control(request) => {
                    assert!(passive.requires_control_progress());
                    prost::Message::encoded_len(&request)
                }
            };
            let response_field =
                novarocks_rpc_codec::operation::wire_size::apply_response_limit_size(limit);
            let OperationIntent::UpdateTask(update) = &projected else {
                unreachable!()
            };
            let encoded = novarocks_rpc_codec::operation::wire_size::update(
                update,
                passive.requires_control_progress(),
            )
            .unwrap();
            assert_eq!(
                novarocks_rpc_codec::operation::wire_size::batch_item(encoded).unwrap()
                    + response_field,
                actual
            );
        }
    }
}

#[test]
fn split_backend_request_keeps_its_original_binding_through_replay_and_alias_exit() {
    use novarocks_execution_types::{PlanNodeId, SplitOffer};
    use novarocks_execution_types::{StageId, TaskId};
    use novarocks_proto::connector_read::SplitAssignment;
    use novarocks_rpc_codec::domain::wire_split_assignment;

    let mut requests = FrozenSendRequests::default();
    let payload = PayloadRef(NonZeroU64::MIN);
    let execution = QueryExecutionId::new(QueryId::new(7, 8), AttemptId::new(1).unwrap()).unwrap();
    let task = TaskIdentity::new(
        execution,
        StageId::new(1).unwrap(),
        TaskId::new(1).unwrap(),
        novarocks_cluster_types::testkit::worker_process_id(),
    );
    let node = PlanNodeId::new(7).unwrap();
    let original = wire_split_assignment(SplitAssignment {
        plan_node_id: 7,
        no_more_splits: true,
        splits: Vec::new(),
    });
    requests
        .install_split_payload(
            payload,
            task,
            SplitAssignmentIntent::new(node, SplitOffer::Seal, original.clone()),
        )
        .unwrap();
    let envelope = OperationEnvelope::with_default_wait(
        novarocks_execution_types::testkit::task_operation_id(),
        OperationKind::UpdateTask,
    );
    let passive = ProtocolIntent::UpdateTask {
        envelope,
        identity: task,
        domain: Arc::new(TaskDomainIntent::SplitAssignment {
            node,
            offer: SplitOffer::Seal,
            payload,
            queued_bytes: original.encoded_len(),
        }),
    };
    let quoted = split_quote(&requests, &passive);
    assert!(
        requests.split_payloads[&payload].request.get().is_none(),
        "queue preflight must not allocate or claim a split request"
    );
    let OperationIntent::UpdateTask(first) = requests.resolve(&passive).unwrap() else {
        panic!("split update")
    };
    let OperationIntent::UpdateTask(replay) = requests.resolve(&passive).unwrap() else {
        panic!("split replay")
    };
    let TaskDomainUpdate::SplitAssignment(assignment) = first.domain() else {
        panic!("original split assignment")
    };
    assert!(Arc::ptr_eq(assignment.payload(), &original));
    assert!(Arc::ptr_eq(&first, &replay));
    assert_eq!(
        quoted,
        novarocks_rpc_codec::operation::wire_size::update(&first, false).unwrap()
    );
    drop(requests.take_split_payload(payload).unwrap());
    assert!(Arc::ptr_eq(&first, &replay));
    assert!(matches!(
        requests.resolve(&passive),
        Err(SendBindingError::MissingRequest)
    ));
    drop((first, replay));
    assert!(requests.is_empty());
}

#[test]
fn original_send_freezes_creation_once_and_replays_the_same_payload() {
    use crate::task_execution::creation::{PricedTaskCreation, tests::original_creation_seed};
    use novarocks_execution_types::OperationKind;
    let seed = original_creation_seed();
    let task = seed.identity();
    let payload = PayloadRef(NonZeroU64::MIN);
    let mut ids = novarocks_coordination_types::OperationIds::new(
        novarocks_coordination_types::IdSeed::new(43, 17),
    );
    let operation = ids.issue();
    let envelope = OperationEnvelope::with_default_wait(operation, OperationKind::CreateTask);
    let (_, original) = PricedTaskCreation::quote(seed, payload, envelope.max_wait()).unwrap();
    let mut bindings = SendPayloads::new(BTreeMap::from([(payload, original)]));
    let withdrawn = bindings.get(task, payload).unwrap();
    drop(withdrawn);
    assert!(
        bindings
            .get(task, PayloadRef(NonZeroU64::new(9).unwrap()))
            .is_none()
    );
    let first = bindings.get(task, payload).unwrap();
    let replay = bindings.get(task, payload).unwrap();
    assert!(Arc::ptr_eq(&first, &replay));
    let initial = first.materialize(envelope).unwrap();
    let (weak, parts) = initial.weak_original_lifetimes();
    let again = replay.materialize(envelope).unwrap();
    assert!(initial.same_original(&again));
    let foreign = OperationEnvelope::with_default_wait(ids.issue(), OperationKind::CreateTask);
    assert!(replay.materialize(foreign).is_err());
    drop((bindings.take(task, payload).unwrap(), first, initial, again));
    assert!(bindings.get(task, payload).is_none());
    assert!(weak.upgrade().is_some() && parts.upgrade().is_some());
    drop(replay);
    assert!(weak.upgrade().is_none() && parts.upgrade().is_none());
}

use crate::query_execution::{
    connector_domain::{PlanNodeAssignmentState, Split, TaskSplitAssignment},
    split_assignment::AssignmentTarget,
};
use novarocks_attempt::graph::TaskGraph;
use novarocks_cluster_types::CoordinatorProcessId;
use novarocks_connector_api::connector::{self as spi, read_stack as read};
use novarocks_execution_types::{PlanNodeId, SplitSequence, StageId, TaskId};
#[derive(Clone, Debug, Eq, PartialEq, Ord, PartialOrd)]
struct Column;
impl read::ColumnHandle for Column {}
#[derive(Debug)]
struct Unit;
impl read::ConnectorSplit for Unit {
    fn retained_size_in_bytes(&self) -> u64 {
        1
    }
}
struct Connector {
    binding: novarocks_connector_types::ConnectorReadBinding,
}
impl read::adapter::TypedConnectorReadRuntime for Connector {
    type Table = ();
    type Execution = ();
    type Column = Column;
    type Transaction = ();
    type Split = Unit;
    fn binding(&self) -> &novarocks_connector_types::ConnectorReadBinding {
        &self.binding
    }
    fn transaction(&self) -> Self::Transaction {}
}
struct Encoder {
    payload: novarocks_connector_types::ConnectorEncodedPayload,
}
impl spi::ConnectorReadWireEncoder for Encoder {
    fn owner(&self) -> &str {
        "original-nonempty-split"
    }
    fn encode_relation_payload(
        &self,
        _: &read::ConnectorReadRelation,
    ) -> Result<
        novarocks_connector_types::ConnectorReadRelationPayload,
        novarocks_connector_types::ConnectorCodecError,
    > {
        unreachable!("this delivery component never encodes a relation")
    }
    fn encode_column_payload(
        &self,
        _: &read::ConnectorReadColumnHandle,
    ) -> Result<
        novarocks_connector_types::ConnectorEncodedPayload,
        novarocks_connector_types::ConnectorCodecError,
    > {
        unreachable!("this delivery component never encodes a column")
    }
    fn encode_transaction_payload(
        &self,
        _: &read::ConnectorReadTransactionHandle,
    ) -> Result<
        novarocks_connector_types::ConnectorEncodedPayload,
        novarocks_connector_types::ConnectorCodecError,
    > {
        unreachable!("this delivery component never encodes a transaction")
    }
    fn encode_split_payload(
        &self,
        _: &read::ConnectorReadSplit,
    ) -> Result<
        novarocks_connector_types::ConnectorReadSplitPayload,
        novarocks_connector_types::ConnectorCodecError,
    > {
        Ok(novarocks_connector_types::ConnectorReadSplitPayload::new(
            novarocks_connector_types::ConnectorReadSplitCategory::SystemRelation,
            self.payload.clone(),
        ))
    }
}
fn original_request(target: &AssignmentTarget, node: PlanNodeId) -> TaskSplitAssignment {
    let selected_catalog_name =
        novarocks_connector_types::CatalogName::parse("original.nonempty").unwrap();
    let catalog = novarocks_connector_types::CatalogHandle::new(
        selected_catalog_name.clone(),
        novarocks_connector_types::CatalogVersion::from_bytes([0x29; 32]),
    );
    let descriptor = novarocks_connector_types::CatalogConnectorBinding {
        connector_name: novarocks_connector_types::ConnectorName::parse("original-nonempty")
            .unwrap(),
        catalog_name: selected_catalog_name,
    };
    let payload = novarocks_connector_types::ConnectorEncodedPayload::new(
        novarocks_connector_types::ConnectorEnvelopeHeader::new(
            descriptor.connector_name.clone(),
            catalog.clone(),
            novarocks_connector_types::ConnectorCodecCategory::ReadSplit,
        ),
        vec![0x42].into(),
    );
    let adapter = read::adapter::ReadRuntimeAdapter::new(Arc::new(Connector {
        binding: novarocks_connector_types::ConnectorReadBinding::new(
            catalog,
            descriptor.connector_name,
        ),
    }));
    let assignment = PlanNodeAssignmentState::new()
        .assign(
            node.get(),
            vec![Split::new(adapter.wrap_split(Unit))],
            true,
            Arc::new(Encoder { payload }),
        )
        .unwrap();
    assert_eq!(assignment.splits().len(), 1);
    assert!(assignment.no_more_splits());
    TaskSplitAssignment::new(target.task_key, assignment)
}

/// A finite frozen component graph author, rather than guessed destinations
/// taken from a live query. Only the two leaf Tasks own this scan node.
fn original_graph(node: PlanNodeId) -> TaskGraph {
    let execution =
        QueryExecutionId::new(QueryId::new(711, 592), AttemptId::new(1).unwrap()).unwrap();
    let backends = [
        novarocks_cluster_types::testkit::worker_process_id(),
        novarocks_cluster_types::testkit::worker_process_id(),
    ];
    let coordinator = CoordinatorProcessId::try_from_bytes(
        novarocks_cluster_types::testkit::worker_process_id().to_bytes(),
    )
    .unwrap();
    let mut tasks = BTreeMap::new();
    let mut stages = BTreeMap::new();
    let mut root = None;
    for value in 1..=3u32 {
        let id = TaskId::new(value).unwrap();
        let fragment = if value == 1 { 3 } else { 1 };
        let stage = StageId::new(fragment).unwrap();
        let identity = TaskIdentity::new(execution, stage, id, backends[usize::from(value == 3)]);
        if value == 1 {
            root = Some(identity);
        }
        stages.entry(stage).or_insert_with(Vec::new).push(identity);
        tasks.insert(
            id,
            FrozenTask {
                identity,
                node_execution: NodeExecutionRef::new(
                    execution,
                    coordinator,
                    identity.worker_process_id(),
                ),
                fragment_id: fragment,
                split_plan_nodes: if value == 1 {
                    Box::new([])
                } else {
                    Box::from([node])
                },
                creation: FrozenCreation {
                    resource: PayloadRef(NonZeroU64::new(u64::from(value)).unwrap()),
                    size: novarocks_attempt::start::OperationSize {
                        request: 256,
                        reply: 256,
                    },
                },
            },
        );
    }
    TaskGraph::from_frozen(FrozenTaskGraph {
        root: root.unwrap(),
        tasks,
        stages: stages
            .into_iter()
            .map(|(stage, rows)| (stage, rows.into_boxed_slice()))
            .collect(),
        edges: BTreeMap::new(),
    })
    .unwrap()
}

#[test]
fn nonempty_split_reuses_both_frozen_targets_and_their_payloads_after_unknown() {
    use novarocks_rpc_codec::domain::{split_offer, wire_split_assignment};
    let mut requests = FrozenSendRequests::default();
    let node = PlanNodeId::new(5).unwrap();
    let graph = original_graph(node);
    let targets: Vec<_> = graph
        .tasks()
        .filter(|task| task.split_plan_nodes().contains(&node))
        .collect();
    assert_eq!(targets.len(), 2);
    for (index, task) in targets.iter().enumerate() {
        let target = AssignmentTarget {
            worker_index: index,
            task_key: task.task_key(),
        };
        let request = original_request(&target, node);
        let proto = request.assignment().to_proto();
        let offer = split_offer(
            &proto,
            novarocks_rpc_codec::FieldPath::root("split_assignment"),
        )
        .unwrap();
        assert_eq!(
            offer.range(),
            Some((
                SplitSequence::new(1).unwrap(),
                SplitSequence::new(1).unwrap()
            ))
        );
        assert!(offer.no_more_splits());
        let canonical = wire_split_assignment(proto);
        let canonical_exit = Arc::downgrade(&canonical);
        let payload = PayloadRef(positive(index as u64 + 1));
        let actual = task.identity();
        requests
            .install_split_payload(
                payload,
                actual,
                SplitAssignmentIntent::new(node, offer, canonical.clone()),
            )
            .unwrap();
        let operation = novarocks_execution_types::testkit::task_operation_id();
        let envelope = OperationEnvelope::with_default_wait(operation, OperationKind::UpdateTask);
        let passive = ProtocolIntent::UpdateTask {
            envelope,
            identity: actual,
            domain: Arc::new(TaskDomainIntent::SplitAssignment {
                node,
                offer,
                payload,
                queued_bytes: canonical.encoded_len(),
            }),
        };
        let quote = split_quote(&requests, &passive);
        assert!(requests.split_payloads[&payload].request.get().is_none());
        let contrary_task = ProtocolIntent::UpdateTask {
            envelope,
            identity: graph.root_identity(),
            domain: Arc::new(TaskDomainIntent::SplitAssignment {
                node,
                offer,
                payload,
                queued_bytes: canonical.encoded_len(),
            }),
        };
        assert!(matches!(
            requests.resolve(&contrary_task),
            Err(SendBindingError::WrongRequest)
        ));
        let contrary_node = ProtocolIntent::UpdateTask {
            envelope,
            identity: actual,
            domain: Arc::new(TaskDomainIntent::SplitAssignment {
                node: PlanNodeId::new(6).unwrap(),
                offer,
                payload,
                queued_bytes: canonical.encoded_len(),
            }),
        };
        assert!(matches!(
            requests.resolve(&contrary_node),
            Err(SendBindingError::WrongRequest)
        ));
        assert!(requests.split_payloads[&payload].request.get().is_none());
        let OperationIntent::UpdateTask(first) = requests.resolve(&passive).unwrap() else {
            panic!("original request")
        };
        let OperationIntent::UpdateTask(replay) = requests.resolve(&passive).unwrap() else {
            panic!("original replay")
        };
        assert!(Arc::ptr_eq(&first, &replay));
        let request_exit = Arc::downgrade(&first);
        let TaskDomainUpdate::SplitAssignment(assignment) = first.domain() else {
            panic!("one split assignment")
        };
        assert!(Arc::ptr_eq(assignment.payload(), &canonical));
        assert_eq!(
            quote,
            novarocks_rpc_codec::operation::wire_size::update(&first, false).unwrap()
        );
        let unknown = crate::task_execution::intent::OperationAcknowledgement::transport_unknown(
            operation,
            OperationKind::UpdateTask,
        );
        let observation = unknown
            .attempt_observation(operation, action(5), false, None)
            .unwrap();
        assert!(matches!(
            novarocks_attempt::split_delivery::settle(&observation.reply),
            novarocks_attempt::split_delivery::SplitDeliverySettlement::Unknown(_)
        ));
        let OperationIntent::UpdateTask(same) = requests.resolve(&passive).unwrap() else {
            panic!("same original operation")
        };
        assert!(Arc::ptr_eq(&first, &same));
        assert_eq!(same.envelope().operation_id(), operation);
        drop(requests.take_split_payload(payload).unwrap());
        drop((first, replay, canonical));
        assert!(canonical_exit.upgrade().is_some() && request_exit.upgrade().is_some());
        drop(same);
        assert!(canonical_exit.upgrade().is_none() && request_exit.upgrade().is_none());
    }
    assert!(requests.is_empty());
}

#[tokio::test]
async fn missing_material_cannot_dispatch_and_waiting_creations_keep_their_admission_identity() {
    use crate::rpc::apply_send_owner::ApplySendOwner;
    use novarocks_attempt::{
        failure::{HostFailureKind, HostFailureRef},
        input::LocalDispatchResult,
    };
    use novarocks_workload_control::WorkError;
    let (_, effect, dispatch, requests, payloads) = creation();
    let node = match dispatch.header().unwrap() {
        ProtocolIntent::CreationHeader { node_execution, .. } => *node_execution,
        _ => unreachable!(),
    };
    assert!(matches!(
        PreparedSendBatch::resolve(
            effect,
            &dispatch,
            &requests,
            &SendPayloads::new(BTreeMap::new())
        ),
        Err(SendBindingError::MissingRequest)
    ));
    assert!(matches!(
        PreparedSendBatch::resolve(effect, &dispatch, &FrozenSendRequests::default(), &payloads),
        Err(SendBindingError::MissingRequest)
    ));
    let mut invalid = dispatch.clone();
    invalid.backend = novarocks_cluster_types::testkit::worker_process_id();
    assert!(matches!(
        PreparedSendBatch::resolve(effect, &invalid, &requests, &payloads),
        Err(SendBindingError::WrongBatch)
    ));
    let mut peer = Loopback::start().await;
    let mut runtime = CoordinatorDataRuntime::new(tokio::runtime::Handle::current());
    let mut failures = SendFailures::default();
    let mut env = env(&peer, node, &runtime);
    let mut roster = roster(node, env.clock.clone());
    let (owner, port) = ApplySendOwner::new();
    drop(owner);
    env.apply = port;
    let before = crate::task_execution::creation::tests::deployment_freezes_on_this_thread();
    let (mut state, job, mut reports) = bind(
        PreparedSendBatch::resolve(action(100), &dispatch, &requests, &payloads).unwrap(),
        &mut roster,
        env.clone(),
    );
    assert!(state.withdraw());
    job.run().await;
    assert!(
        matches!(state.settle(reports.try_recv().unwrap(),&mut failures),Some(ExecutorFact::Withdrawn{effect:original,..}) if original==action(100))
    );
    assert!(reports.try_recv().is_err());
    let (mut state, job, mut reports) = bind(
        PreparedSendBatch::resolve(effect, &dispatch, &requests, &payloads).unwrap(),
        &mut roster,
        env,
    );
    job.run().await;
    let original = HostFailureRef(positive(effect.get()));
    for op in &dispatch.operations {
        let report = reports.try_recv().unwrap();
        assert!(
            matches!(&report.outcome,SendOutcome::Operation{acknowledgement,..} if acknowledgement.governance_failure()==Some(&WorkError::NotReady))
        );
        let Some(ExecutorFact::Operation(fact)) = state.settle(report, &mut failures) else {
            panic!("missing typed refusal")
        };
        assert_eq!(
            (fact.generation, fact.reply.operation_id, fact.reply.kind),
            (effect, op.operation_id(), op.kind())
        );
        let failure = fact.reply.host_failure().unwrap();
        assert_eq!(
            (failure.original, failure.kind),
            (original, HostFailureKind::Workload)
        );
        assert_eq!(
            failures.project_failure(original).unwrap(),
            crate::task_execution::error::TaskExecutionError::Workload(WorkError::NotReady)
                .preparation_input()
        );
        assert!(matches!(
            fact.reply.result,
            novarocks_attempt::input::OperationReplyResult::Local {
                result: LocalDispatchResult::NonWorkerRejected,
                ..
            }
        ));
    }
    assert!(state.complete() && reports.try_recv().is_err());
    assert_eq!(
        before,
        crate::task_execution::creation::tests::deployment_freezes_on_this_thread()
    );
    assert!(peer.applied_requests().is_empty());
    shutdown(&mut peer, &mut runtime).await;
}
