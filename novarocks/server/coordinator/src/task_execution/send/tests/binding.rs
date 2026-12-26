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
use novarocks_attempt::effect::TaskDomainIntent;
use novarocks_coordination::header::SendBindingError;
use novarocks_coordination::intent::OperationIntent;
use novarocks_execution_types::{TaskDomainUpdate, TaskIdentity, UpdateTask};

/// Resolves and materializes one operation the way a send job does.
fn send(
    requests: &FrozenSendRequests,
    passive: &ProtocolIntent,
) -> Result<OperationIntent, SendBindingError> {
    let prepared = resolve(requests, passive)?;
    Ok(prepared.materialize().unwrap().pop().unwrap())
}

fn resolve(
    requests: &FrozenSendRequests,
    passive: &ProtocolIntent,
) -> Result<PreparedSendBatch, SendBindingError> {
    PreparedSendBatch::resolve(
        action(1),
        &batch(vec![passive.clone()]),
        requests,
        &SendPayloads::new(BTreeMap::new()),
    )
}

/// The price the core admits before anything is encoded.
fn split_quote(passive: &ProtocolIntent) -> usize {
    use novarocks_rpc_codec::operation::wire_size;
    let ProtocolIntent::UpdateTask {
        envelope,
        identity,
        domain,
    } = passive
    else {
        panic!("original update")
    };
    let TaskDomainIntent::SplitAssignment { queued_bytes, .. } = &**domain else {
        panic!("one original split")
    };
    wire_size::task_update_sizes(
        envelope.max_wait(),
        *identity,
        wire_size::UpdateFields::Split(*queued_bytes),
    )
    .unwrap()
    .0
}

fn split_operation_bytes(update: &UpdateTask) -> usize {
    use novarocks_rpc_codec::operation::wire_size;
    wire_size::batch_item(wire_size::update(update, false).unwrap()).unwrap()
}

fn split_intent(
    envelope: OperationEnvelope,
    source: &SplitUpdateSource,
    payload: PayloadRef,
) -> ProtocolIntent {
    ProtocolIntent::UpdateTask {
        envelope,
        identity: source.task(),
        domain: Arc::new(TaskDomainIntent::SplitAssignment {
            node: source.node(),
            offer: source.offer(),
            payload,
            queued_bytes: source.encoded_len(),
        }),
    }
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
            novarocks_coordinator_rpc::wire::encode_apply_batch(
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
            use novarocks_coordinator_rpc::wire::EncodedMethodRequest as M;
            match (&request, &original) {
                (M::Control(a), M::Control(b)) => assert_eq!(a, b),
                (M::Ordinary(a), M::Ordinary(b)) => assert_eq!(a, b),
                _ => panic!("different update methods"),
            }
            let limit = NonZeroU64::new(request.response_max_bytes()).unwrap();
            let actual = match request {
                novarocks_coordinator_rpc::wire::EncodedMethodRequest::Ordinary(request) => {
                    assert!(!passive.requires_control_progress());
                    prost::Message::encoded_len(&request)
                }
                novarocks_coordinator_rpc::wire::EncodedMethodRequest::Control(request) => {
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
    use novarocks_execution_types::{StageId, TaskId};

    let mut requests = FrozenSendRequests::default();
    let payload = PayloadRef(NonZeroU64::MIN);
    let execution = QueryExecutionId::new(QueryId::new(7, 8), AttemptId::new(1).unwrap()).unwrap();
    let task = TaskIdentity::new(
        execution,
        StageId::new(1).unwrap(),
        TaskId::new(1).unwrap(),
        novarocks_cluster_types::testkit::worker_process_id(),
    );
    let source = crate::fixtures::splits::seal(task, 7);
    requests
        .install_split_payload(payload, source.clone())
        .unwrap();
    let envelope = OperationEnvelope::with_default_wait(
        novarocks_execution_types::testkit::task_operation_id(),
        OperationKind::UpdateTask,
    );
    let passive = split_intent(envelope, &source, payload);
    let prepared = resolve(&requests, &passive).unwrap();
    assert!(
        !source.is_encoded(),
        "binding a send must not encode the update"
    );
    let OperationIntent::UpdateTask(first) = prepared.materialize().unwrap().pop().unwrap() else {
        panic!("split update")
    };
    let OperationIntent::UpdateTask(replay) = send(&requests, &passive).unwrap() else {
        panic!("split replay")
    };
    assert!(Arc::ptr_eq(&first, &replay));
    assert_eq!(split_quote(&passive), split_operation_bytes(&first));
    drop(source);
    drop(requests.take_split_payload(payload).unwrap());
    assert!(Arc::ptr_eq(&first, &replay));
    assert!(matches!(
        send(&requests, &passive),
        Err(SendBindingError::MissingRequest)
    ));
    drop((first, replay));
    assert!(requests.is_empty());
}

#[test]
fn original_send_freezes_creation_once_and_replays_the_same_payload() {
    use crate::task_execution::creation::tests::original_creation_seed;
    use novarocks_coordination::creation::PricedTaskCreation;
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

use crate::fixtures::splits::Splits;
use novarocks_attempt::graph::TaskGraph;
use novarocks_cluster_types::CoordinatorProcessId;
use novarocks_coordination::split::SplitUpdateSource;
use novarocks_execution_types::{PlanNodeId, SplitOffer, SplitSequence, StageId, TaskId};

/// The last split of one scan, with the terminal marker.
fn final_split(splits: &Splits, task: TaskIdentity, node: PlanNodeId) -> Arc<SplitUpdateSource> {
    let split = splits.measured(100, 1);
    let quote = novarocks_rpc_codec::connector_read::quote_target(
        task,
        node,
        usize::MAX,
        MaxWait::default_for(OperationKind::UpdateTask),
        1,
        std::iter::once(split.encoded_len()),
        true,
    )
    .unwrap();
    assert_eq!((quote.splits, quote.sealed), (1, true));
    Arc::new(SplitUpdateSource::new(
        &novarocks_coordinator_rpc::split::SplitEncoding,
        task,
        node,
        SplitOffer::batch(SplitSequence::FIRST, SplitSequence::FIRST, true).unwrap(),
        vec![split.into_split()],
        quote.assignment_bytes,
        splits.encoder(),
    ))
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
    let mut requests = FrozenSendRequests::default();
    let node = PlanNodeId::new(5).unwrap();
    let graph = original_graph(node);
    let targets: Vec<_> = graph
        .tasks()
        .filter(|task| task.split_plan_nodes().contains(&node))
        .collect();
    assert_eq!(targets.len(), 2);
    for (index, task) in targets.iter().enumerate() {
        let splits = Splits::new(8);
        let source = final_split(&splits, task.identity(), node);
        let payload = PayloadRef(positive(index as u64 + 1));
        requests
            .install_split_payload(payload, source.clone())
            .unwrap();
        let operation = novarocks_execution_types::testkit::task_operation_id();
        let envelope = OperationEnvelope::with_default_wait(operation, OperationKind::UpdateTask);
        let passive = split_intent(envelope, &source, payload);
        let domain = |node| {
            Arc::new(TaskDomainIntent::SplitAssignment {
                node,
                offer: source.offer(),
                payload,
                queued_bytes: source.encoded_len(),
            })
        };
        let contrary_task = ProtocolIntent::UpdateTask {
            envelope,
            identity: graph.root_identity(),
            domain: domain(node),
        };
        let contrary_node = ProtocolIntent::UpdateTask {
            envelope,
            identity: task.identity(),
            domain: domain(PlanNodeId::new(6).unwrap()),
        };
        for contrary in [contrary_task, contrary_node] {
            assert!(matches!(
                resolve(&requests, &contrary),
                Err(SendBindingError::WrongRequest)
            ));
        }
        let prepared = resolve(&requests, &passive).unwrap();
        // Only the measurement has encoded this split so far.
        assert!(!source.is_encoded());
        assert_eq!(splits.encodings(), 1);
        let OperationIntent::UpdateTask(first) = prepared.materialize().unwrap().pop().unwrap()
        else {
            panic!("original request")
        };
        assert_eq!(splits.encodings(), 2);
        assert_eq!(split_quote(&passive), split_operation_bytes(&first));
        let request_exit = Arc::downgrade(&first);
        let TaskDomainUpdate::SplitAssignment(assignment) = first.domain() else {
            panic!("one split assignment")
        };
        assert_eq!(assignment.payload().encoded_len(), source.encoded_len());
        let payload_exit = Arc::downgrade(assignment.payload());
        let unknown = novarocks_coordination::intent::OperationAcknowledgement::transport_unknown(
            operation,
            OperationKind::UpdateTask,
        );
        let observation = unknown
            .attempt_observation(operation, action(5), false, None)
            .unwrap();
        assert!(novarocks_attempt::split_delivery::settle(&observation.reply).is_none());
        let OperationIntent::UpdateTask(same) = send(&requests, &passive).unwrap() else {
            panic!("same original operation")
        };
        assert!(Arc::ptr_eq(&first, &same));
        assert_eq!(same.envelope().operation_id(), operation);
        // A replay with less time left changes the wait and nothing else.
        let hurried = split_intent(
            OperationEnvelope::new(
                operation,
                OperationKind::UpdateTask,
                MaxWait::new(Duration::from_millis(1)).unwrap(),
            ),
            &source,
            payload,
        );
        let OperationIntent::UpdateTask(hurried) = send(&requests, &hurried).unwrap() else {
            panic!("the same update")
        };
        let TaskDomainUpdate::SplitAssignment(replayed) = hurried.domain() else {
            panic!("one split assignment")
        };
        assert!(Arc::ptr_eq(replayed.payload(), assignment.payload()));
        let foreign = OperationEnvelope::with_default_wait(
            novarocks_execution_types::testkit::task_operation_id(),
            OperationKind::UpdateTask,
        );
        assert!(source.materialize(foreign).is_err());
        assert_eq!(splits.encodings(), 2);
        drop(requests.take_split_payload(payload).unwrap());
        drop((source, first, hurried));
        assert!(payload_exit.upgrade().is_some() && request_exit.upgrade().is_some());
        drop(same);
        assert!(payload_exit.upgrade().is_none() && request_exit.upgrade().is_none());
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
