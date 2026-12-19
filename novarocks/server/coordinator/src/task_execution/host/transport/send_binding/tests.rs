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
mod nonempty_split;

fn split_quote(requests: &FrozenSendRequests, passive: &ProtocolIntent) -> usize {
    use novarocks_rpc_codec::operation::wire_size;
    let ProtocolIntent::UpdateTask {
        envelope,
        identity,
        domains,
    } = passive
    else {
        panic!("original update")
    };
    let [TaskDomainIntent::SplitAssignment { payload, .. }] = &**domains else {
        panic!("one original split")
    };
    let original = &requests.split_payloads[payload].assignment;
    wire_size::update_parts(
        *envelope,
        *identity,
        [wire_size::split_assignment(original)],
        false,
    )
    .unwrap()
}
use crate::rpc::task_transport::wire::encode_operation;
use novarocks_execution_types::{
    AttemptId, NodeExecutionRef, OperationKind, QueryExecutionId, QueryId,
};
#[test]
fn core_exchange_updates_preserve_original_wire_request_on_replay() {
    use novarocks_execution_types::{DomainVersion, EdgeOpenVersion, ExchangeEdgeId};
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
            TaskDomainIntent::OpenExchangeEdges {
                version: EdgeOpenVersion::FIRST,
                edges: vec![edge],
            },
            TaskDomainUpdate::OpenExchangeEdges {
                version: EdgeOpenVersion::FIRST,
                edges: vec![edge],
            },
        ),
        (
            TaskDomainIntent::CloseExchangeDestination {
                version: DomainVersion::FIRST,
                edge,
                destination,
            },
            TaskDomainUpdate::CloseExchangeDestination {
                version: DomainVersion::FIRST,
                edge,
                destination,
            },
        ),
    ] {
        let operation = novarocks_execution_types::testkit::task_operation_id();
        let original = UpdateTask::try_new(operation, producer, vec![original]).unwrap();
        let passive = ProtocolIntent::UpdateTask {
            envelope: original.envelope(),
            identity: producer,
            domains: Arc::from([passive]),
        };
        let original = encode_operation(&OperationIntent::UpdateTask(Arc::new(original))).unwrap();
        for _ in 0..2 {
            let projected = requests.resolve(&passive).unwrap();
            assert_eq!(projected.operation_id(), operation);
            assert_eq!(encode_operation(&projected).unwrap(), original);
            // The ordinary DTO is an intermediate carrier. Control closes
            // lose its domain oneof wrapper in the final method request.
            let request = crate::rpc::task_transport::wire::encode_apply_batch(
                std::slice::from_ref(&projected),
                novarocks_rpc_codec::TransportBudget::DEFAULT,
            )
            .unwrap()
            .request;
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
    use novarocks_attempt::input::SplitDeliveryRef;
    use novarocks_execution_types::{PlanNodeId, SplitOffer};
    use novarocks_execution_types::{StageId, TaskId};
    use novarocks_proto::connector_read::SplitAssignment;
    use novarocks_rpc_codec::domain::wire_split_assignment;

    let mut requests = FrozenSendRequests::default();
    let mut next = NonZeroU64::MIN;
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
    let row = SplitPayloadRegistration {
        delivery: SplitDeliveryRef(NonZeroU64::MIN),
        task,
        assignment: SplitAssignmentIntent::new(node, SplitOffer::Seal, original.clone()),
    };
    let mut store = BackendSplitPayloadStore {
        requests: &mut requests,
        next: &mut next,
    };
    let payload = store.install(&row).unwrap().unwrap();
    let envelope = OperationEnvelope::with_default_wait(
        novarocks_execution_types::testkit::task_operation_id(),
        OperationKind::UpdateTask,
    );
    let passive = ProtocolIntent::UpdateTask {
        envelope,
        identity: task,
        domains: Arc::from([TaskDomainIntent::SplitAssignment {
            node,
            offer: SplitOffer::Seal,
            payload,
            queued_bytes: original.encoded_len(),
        }]),
    };
    let quoted = split_quote(store.requests, &passive);
    assert!(
        store.requests.split_payloads[&payload]
            .request
            .get()
            .is_none(),
        "queue preflight must not allocate or claim a split request"
    );
    let OperationIntent::UpdateTask(first) = store.requests.resolve(&passive).unwrap() else {
        panic!("split update")
    };
    let OperationIntent::UpdateTask(replay) = store.requests.resolve(&passive).unwrap() else {
        panic!("split replay")
    };
    let [TaskDomainUpdate::SplitAssignment(assignment)] = first.domains() else {
        panic!("original split assignment")
    };
    assert!(Arc::ptr_eq(assignment.payload(), &original));
    assert!(Arc::ptr_eq(&first, &replay));
    assert_eq!(
        quoted,
        novarocks_rpc_codec::operation::wire_size::update(&first, false).unwrap()
    );
    assert!(store.detach(payload).unwrap().is_none());
    drop((first, replay));
    drop(store.detach(payload).unwrap().unwrap());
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
    let key = |n| SendKey {
        operation,
        generation: novarocks_coordination_types::AttemptActionId::new(NonZeroU64::new(n).unwrap()),
    };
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
    let initial = first.materialize(envelope, key(2)).unwrap();
    let (weak, parts) = initial.weak_original_lifetimes();
    let again = replay.materialize(envelope, key(3)).unwrap();
    assert!(initial.same_original(&again));
    let foreign = OperationEnvelope::with_default_wait(ids.issue(), OperationKind::CreateTask);
    assert!(
        replay
            .materialize(
                foreign,
                SendKey {
                    operation: foreign.operation_id(),
                    ..key(4)
                }
            )
            .is_err()
    );
    drop((bindings.take(task, payload).unwrap(), first, initial, again));
    assert!(bindings.is_drained());
    assert!(weak.upgrade().is_some() && parts.upgrade().is_some());
    drop(replay);
    assert!(weak.upgrade().is_none() && parts.upgrade().is_none());
}
