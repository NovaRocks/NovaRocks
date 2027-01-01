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

use novarocks_cluster_types::WorkerProcessId;
use novarocks_execution_types::task_execution::creation::FrozenBytes;
use novarocks_execution_types::task_execution::domain::{
    CredentialEpoch, DomainVersion, ExchangeEdgeId, PlanNodeId,
};
use novarocks_execution_types::task_execution::identity::{
    NodeExecutionRef, TaskIdentity, TaskOperationId,
};
use novarocks_execution_types::task_execution::status::{
    AbortCause, CancelReason, SafeDetail, TaskFailure, TaskOutputFacts, TaskState, TaskStatus,
    TaskStatusVersion, TerminationDetail,
};
use novarocks_execution_types::task_execution::transition::NodeExecutionState;
use novarocks_execution_types::{AttemptId, QueryExecutionId, QueryId, StageId, TaskId};
use novarocks_execution_types::{OperationKind, OperationOutcome};
use novarocks_proto::{filter, novarocks};
use novarocks_rpc_codec::descriptor::{
    decode_task_descriptor, decode_topology, encode_task_descriptor, encode_topology,
};
use novarocks_rpc_codec::identity::{
    decode_node_execution_ref, decode_task_identity, encode_node_execution_ref,
    encode_task_identity,
};
use novarocks_rpc_codec::operation::*;
use novarocks_rpc_codec::status::{decode_task_status, encode_task_status};
use novarocks_rpc_codec::{FieldPath, ProtocolErrorKind};
use prost::Message;
use std::time::Duration;

use novarocks_rpc_codec::TransportBudget;

const SECRET_SENTINEL: &str = "NOVAROCKS_SECRET_SENTINEL";

fn execution() -> QueryExecutionId {
    QueryExecutionId::new(QueryId::new(11, 12), AttemptId::new(3).expect("nonzero"))
        .expect("nonzero query")
}

fn backend() -> WorkerProcessId {
    novarocks_cluster_types::testkit::worker_process_id()
}

fn identity(stage: u32, task: u32, process: WorkerProcessId) -> TaskIdentity {
    TaskIdentity::new(
        execution(),
        StageId::new(stage).expect("nonzero stage"),
        TaskId::new(task).expect("nonzero task"),
        process,
    )
}

fn node_execution(process: WorkerProcessId) -> NodeExecutionRef {
    NodeExecutionRef::new(
        execution(),
        novarocks_cluster_types::testkit::coordinator_process_id(),
        process,
    )
}

/// A descriptor and an envelope that actually pair.
///
/// These go through the same `validate_initial_credential_lease_envelopes`
/// the old lifecycle stack uses, which requires each envelope to match its
/// descriptor exactly and every secret scalar to be non-empty. A
/// `default()` descriptor beside an `s3: None` envelope satisfies neither,
/// so building the pair properly is what makes these tests exercise the
/// real rule.
fn credential_descriptor(epoch: u64) -> novarocks::CredentialLeaseDescriptor {
    use novarocks_connector_api::connector::{
        CredentialLeaseDescriptor, CredentialLeaseId, CredentialLeaseProvider,
    };
    use novarocks_connector_types::{
        CatalogHandle, CatalogName, CatalogVersion, StorageAccessDomainId, StorageCredentialScope,
    };

    novarocks_rpc_codec::lifecycle::encode_credential_lease_descriptor(
        &CredentialLeaseDescriptor::try_new(
            CredentialLeaseId::try_from_bytes([1; 16]).expect("lease"),
            epoch,
            CatalogHandle::new(
                CatalogName::parse("warehouse").expect("instance"),
                CatalogVersion::from_bytes([7; 32]),
            ),
            CredentialLeaseProvider::S3,
            novarocks_connector_api::connector::CredentialSetBinding {
                set_id: novarocks_connector_api::connector::CredentialSetId::from_bytes([6; 16]),
                ordinal: 0,
                refresh_enabled: true,
                source: novarocks_connector_api::connector::CredentialSource::RoleLocal,
            },
            vec![StorageCredentialScope::try_from_prefix("s3://bucket/data").expect("prefix")],
            Some(99),
            None,
            StorageAccessDomainId::from_bytes([8; 32]),
        )
        .expect("descriptor"),
    )
}

fn query_options(dop: i32) -> novarocks::QueryOptions {
    novarocks::QueryOptions {
        task_concurrency: Some(dop),
        ..Default::default()
    }
}

fn create_request(
    process: WorkerProcessId,
    target: NodeExecutionRef,
) -> novarocks::CreateTaskRequest {
    let mut deployment = simple_descriptor(process);
    deployment.coordinator_process_id = Some(
        novarocks_rpc_codec::identity::encode_coordinator_process_id(
            target.coordinator_process_id(),
        ),
    );
    novarocks::CreateTaskRequest {
        fragment_package: prost::bytes::Bytes::from_static(b"opaque fragment package"),
        deployment: deployment.encode_to_vec().into(),
    }
}

fn decode_create(
    create: novarocks::CreateTaskRequest,
) -> Result<novarocks_rpc_codec::operation::DecodedCreateTask, novarocks_rpc_codec::ProtocolError> {
    let (_, envelope_value) = envelope(OperationKind::CreateTask);
    let operation = novarocks::TaskOperation {
        envelope: Some(envelope_value),
        operation: Some(novarocks::task_operation::Operation::CreateTask(create)),
    };
    match decode_operation(&operation, FieldPath::root("operation"))? {
        DecodedOperation::CreateTask(create) => Ok(create),
        other => panic!("expected a create, got {other:?}"),
    }
}

/// A descriptor with no exchange topology at all, which is the shape of a
/// single-fragment root task.
fn simple_descriptor(process: WorkerProcessId) -> novarocks::TaskDescriptor {
    novarocks::TaskDescriptor {
        identity: Some(encode_task_identity(identity(2, 3, process))),
        coordinator_process_id: Some(
            novarocks_rpc_codec::identity::encode_coordinator_process_id(
                node_execution(process).coordinator_process_id(),
            ),
        ),
        width: Some(novarocks::task_descriptor::Width::Bound(4)),
        topology: Some(novarocks::TaskExchangeTopology::default()),
    }
}

#[test]
fn deployment_charge_matches_the_wire_and_both_fields_are_required() {
    let process = backend();
    let target = node_execution(process);
    let request = create_request(process, target);
    let typed = decode_create(request.clone()).unwrap();
    assert_eq!(typed.request().node_execution(), target);
    let descriptor = typed.descriptor();
    let wire = encode_task_descriptor(descriptor);
    let topology = wire.topology.unwrap().encoded_len();
    assert_eq!(
        novarocks_rpc_codec::creation::size::descriptor(
            descriptor.identity(),
            descriptor.width(),
            topology
        )
        .unwrap(),
        request.deployment.len()
    );
    for package in [true, false] {
        let mut bad = request.clone();
        if package {
            bad.fragment_package = Default::default();
        } else {
            bad.deployment = Default::default();
        }
        assert!(decode_create(bad).is_err());
    }
}

/// Ingress bounds the static fragment but never interprets it. The input
/// the codec hands on owns the exact bounded field bytes, and only the
/// creation winner decodes it.
#[test]
fn a_create_carries_its_static_bytes_unread_to_the_creation_winner() {
    let process = backend();
    let mut create = create_request(process, node_execution(process));
    // Opaque bytes are carried unchanged until preparation.
    create.fragment_package = prost::bytes::Bytes::from_static(&[0x0a, 0x80]);
    let received = create.fragment_package.clone();
    let decoded = decode_create(create)
        .expect("legal metadata admits a create whose static bytes only its winner reads");
    assert_eq!(decoded.descriptor().identity(), identity(2, 3, process));
    let (_, input) = decoded.into_parts();
    assert_eq!(input.fragment_package().bytes(), &received);
    assert_ne!(
        input.fragment_package().bytes().as_ptr(),
        received.as_ptr(),
        "the creation input detaches the bounded field from its ingress backing"
    );
    assert_eq!(input.into_package().bytes(), &received);
}

#[test]
fn multi_item_create_decode_retains_only_each_items_bounded_backing() {
    let process = backend();
    let operations = (0..2)
        .map(|index| {
            let mut request = create_request(process, node_execution(process));
            let mut metadata =
                novarocks::TaskDescriptor::decode(request.deployment.clone()).unwrap();
            metadata.identity = Some(encode_task_identity(identity(2, 3 + index, process)));
            request.deployment = metadata.encode_to_vec().into();
            let (_, envelope) = envelope(OperationKind::CreateTask);
            novarocks::TaskOperation {
                envelope: Some(envelope),
                operation: Some(novarocks::task_operation::Operation::CreateTask(request)),
            }
        })
        .collect::<Vec<_>>();
    let backing = prost::bytes::Bytes::from(
        novarocks::ApplyTaskOperationsRequest {
            creation_header: None,
            response_max_bytes: 67108864,
            operations,
        }
        .encode_to_vec(),
    );
    let start = backing.as_ptr() as usize;
    let end = start + backing.len();
    let batch = novarocks::ApplyTaskOperationsRequest::decode(backing.clone()).unwrap();
    for operation in &batch.operations {
        let Some(novarocks::task_operation::Operation::CreateTask(raw)) = &operation.operation
        else {
            panic!("expected create")
        };
        assert!(
            (start..end).contains(&(raw.fragment_package.as_ptr() as usize)),
            "the fixture must reproduce prost fields sharing the whole batch allocation"
        );
        assert!((start..end).contains(&(raw.deployment.as_ptr() as usize)));
    }
    let decoded = novarocks_rpc_codec::operation::decode_operation_batch(
        &batch,
        TransportBudget::DEFAULT,
        FieldPath::root("batch"),
        std::time::Instant::now(),
    )
    .unwrap();
    for (raw, decoded) in batch.operations.iter().zip(decoded.operations) {
        let Some(novarocks::task_operation::Operation::CreateTask(raw_create)) = &raw.operation
        else {
            panic!("expected create")
        };
        let DecodedOperation::CreateTask(decoded) = decoded else {
            panic!("expected decoded create")
        };
        let (_, input, retained_bytes) = decoded.into_parts_with_retained_bytes();
        assert_eq!(retained_bytes, raw.encoded_len());
        assert_eq!(
            input.fragment_package().bytes(),
            &raw_create.fragment_package
        );
        assert!(
            !(start..end).contains(&(input.fragment_package().bytes().as_ptr() as usize)),
            "a queued item must not retain the other item's ingress backing"
        );
    }
}

/// A create is identified by the task identity it names, never by the
/// bytes it arrived in. The same metadata in another legal protobuf
/// representation -- fields in another order, an unknown field appended --
/// decodes to the same identity, node execution and descriptor.
#[test]
fn a_create_decodes_the_same_identity_from_any_legal_representation() {
    let process = backend();
    let canonical = create_request(process, node_execution(process));
    let mut alternate = canonical.clone();
    let mut bytes = alternate.deployment.to_vec();
    // Unknown varint field 100.
    bytes.extend_from_slice(&[0xa0, 0x06, 0x01]);
    alternate.deployment = bytes.into();
    let original = decode_create(canonical).unwrap();
    let replay = decode_create(alternate).unwrap();
    assert_eq!(
        original.request().node_execution(),
        replay.request().node_execution()
    );
    assert_eq!(original.descriptor(), replay.descriptor());
}

#[test]
fn identity_round_trips_and_rejects_every_malformed_component() {
    let process = backend();
    let value = identity(2, 3, process);
    let encoded = encode_task_identity(value);
    assert_eq!(
        decode_task_identity(&encoded, FieldPath::root("identity")),
        Ok(value)
    );

    let missing_execution = novarocks::TaskIdentity {
        query_execution_id: None,
        ..encoded.clone()
    };
    assert_eq!(
        decode_task_identity(&missing_execution, FieldPath::root("identity"))
            .expect_err("execution id is required")
            .kind(),
        &ProtocolErrorKind::MissingField
    );

    let zero_stage = novarocks::TaskIdentity {
        stage_id: 0,
        ..encoded.clone()
    };
    let error = decode_task_identity(&zero_stage, FieldPath::root("identity"))
        .expect_err("stage id must be nonzero");
    assert_eq!(error.kind(), &ProtocolErrorKind::InvalidValue);
    assert_eq!(error.path().to_string(), "identity.stage_id");

    let zero_task = novarocks::TaskIdentity {
        task_id: 0,
        ..encoded.clone()
    };
    assert_eq!(
        decode_task_identity(&zero_task, FieldPath::root("identity"))
            .expect_err("task id must be nonzero")
            .path()
            .to_string(),
        "identity.task_id"
    );

    let short_process = novarocks::TaskIdentity {
        worker_process_id: Some(novarocks::WorkerProcessId {
            value: vec![0u8; 8],
        }),
        ..encoded.clone()
    };
    let error = decode_task_identity(&short_process, FieldPath::root("identity"))
        .expect_err("process id must be 16 bytes");
    assert_eq!(error.kind(), &ProtocolErrorKind::InvalidValue);
    assert_eq!(error.path().to_string(), "identity.worker_process_id.value");
    assert_eq!(error.detail(), "identity must be exactly 16 bytes");

    let nil_process = novarocks::TaskIdentity {
        worker_process_id: Some(novarocks::WorkerProcessId {
            value: vec![0u8; 16],
        }),
        ..encoded
    };
    assert!(
        decode_task_identity(&nil_process, FieldPath::root("identity")).is_err(),
        "a nil process id is not a process"
    );
}

#[test]
fn a_node_execution_reference_round_trips_with_its_coordinator_fence() {
    let value = node_execution(backend());
    let encoded = encode_node_execution_ref(value);
    assert_eq!(
        decode_node_execution_ref(&encoded, FieldPath::root("node_execution")),
        Ok(value)
    );
    let missing_coordinator = novarocks::NodeExecutionRef {
        coordinator_process_id: None,
        ..encoded
    };
    assert_eq!(
        decode_node_execution_ref(&missing_coordinator, FieldPath::root("node_execution"))
            .expect_err("the coordinator fence is required")
            .path()
            .to_string(),
        "node_execution.coordinator_process_id"
    );
}

#[test]
fn topology_round_trips_task_identities_and_rejects_a_duplicate_source() {
    let process = backend();
    let wire = novarocks::TaskExchangeTopology {
        outbound: vec![novarocks::TaskExchangeEdge {
            edge_id: 1,
            destination_node_id: 20,
            partitioning: novarocks::ExchangePartitioning::Hash as i32,
            destinations: vec![novarocks::TaskExchangeDestination {
                task: Some(encode_task_identity(identity(3, 1, process))),
                endpoint: Some(novarocks::QueryControlEndpoint {
                    host: "127.0.0.1".to_owned(),
                    port: 9060,
                }),
                destination_node_id: 20,
            }],
            sender_ordinal: 1,
            sender_count: 3,
        }],
        inbound: vec![novarocks::TaskExchangeInbound {
            destination_node_id: 30,
            delivery: novarocks::ExchangeDeliveryRequirement::DemandDriven as i32,
            position_shard_source_dops: None,
            sources: vec![
                novarocks::TaskExchangeSource {
                    task: Some(encode_task_identity(identity(1, 1, process))),
                    sender_ordinal: 0,
                },
                novarocks::TaskExchangeSource {
                    task: Some(encode_task_identity(identity(1, 2, process))),
                    sender_ordinal: 1,
                },
            ],
        }],
    };
    let decoded = decode_topology(&wire, FieldPath::root("topology")).expect("legal topology");
    assert_eq!(decoded.outbound().len(), 1);
    assert_eq!(
        decoded.inbound()[0].delivery(),
        novarocks_execution_types::ExchangeDeliveryRequirement::DemandDriven
    );
    for delivery in [
        novarocks::ExchangeDeliveryRequirement::DemandDriven,
        novarocks::ExchangeDeliveryRequirement::MustDrain,
    ] {
        let mut changed = wire.clone();
        changed.inbound[0].delivery = delivery as i32;
        let decoded = decode_topology(&changed, FieldPath::root("topology")).unwrap();
        assert_eq!(encode_topology(&decoded), changed);
    }
    assert_eq!(
        decoded.outbound()[0].destinations()[0].task(),
        identity(3, 1, process)
    );
    assert_eq!(decoded.inbound()[0].expected_sender_count().get(), 2);
    assert_eq!(
        (
            decoded.outbound()[0].sender_ordinal(),
            decoded.outbound()[0].sender_count().get()
        ),
        (1, 3),
        "the producer's position spans the target node's whole producer union"
    );
    assert_eq!(encode_topology(&decoded), wire);

    let mut outside = wire.clone();
    outside.outbound[0].sender_ordinal = 3;
    assert_eq!(
        decode_topology(&outside, FieldPath::root("topology"))
            .expect_err("an ordinal outside the producer union fails closed")
            .kind(),
        &ProtocolErrorKind::OutOfRange
    );
    let mut no_senders = wire.clone();
    no_senders.outbound[0].sender_count = 0;
    assert_eq!(
        decode_topology(&no_senders, FieldPath::root("topology"))
            .expect_err("an edge counts at least its own producer")
            .kind(),
        &ProtocolErrorKind::InvalidValue
    );

    let mut duplicate = wire.clone();
    duplicate.inbound[0]
        .sources
        .push(novarocks::TaskExchangeSource {
            task: Some(encode_task_identity(identity(1, 1, process))),
            sender_ordinal: 0,
        });
    assert_eq!(
        decode_topology(&duplicate, FieldPath::root("topology"))
            .expect_err("a repeated source inflates the sender count")
            .kind(),
        &ProtocolErrorKind::DuplicateField
    );

    let mut wrong_ordinal = wire.clone();
    wrong_ordinal.inbound[0].sources[1].sender_ordinal = 0;
    assert_eq!(
        decode_topology(&wrong_ordinal, FieldPath::root("topology"))
            .expect_err("each source owns exactly one ordinal")
            .kind(),
        &ProtocolErrorKind::InconsistentFields
    );

    let mut unspecified = wire;
    unspecified.outbound[0].partitioning = 0;
    assert_eq!(
        decode_topology(&unspecified, FieldPath::root("topology"))
            .expect_err("the default enum value is not a partitioning")
            .kind(),
        &ProtocolErrorKind::InvalidEnum
    );
}

#[test]
fn position_shard_roster_is_optional_complete_positive_and_must_drain() {
    let process = backend();
    let mut wire = novarocks::TaskExchangeTopology {
        outbound: Vec::new(),
        inbound: vec![novarocks::TaskExchangeInbound {
            destination_node_id: 4,
            delivery: novarocks::ExchangeDeliveryRequirement::MustDrain as i32,
            sources: vec![
                novarocks::TaskExchangeSource {
                    task: Some(encode_task_identity(identity(1, 2, process))),
                    sender_ordinal: 1,
                },
                novarocks::TaskExchangeSource {
                    task: Some(encode_task_identity(identity(1, 1, process))),
                    sender_ordinal: 0,
                },
            ],
            position_shard_source_dops: None,
        }],
    };
    let decode =
        |wire: &novarocks::TaskExchangeTopology| decode_topology(wire, FieldPath::root("topology"));
    let ordinary = decode(&wire).unwrap();
    assert!(ordinary.inbound()[0].position_shard_source_dops().is_none());

    for (dops, expected) in [
        (vec![], ProtocolErrorKind::InconsistentFields),
        (vec![1], ProtocolErrorKind::InconsistentFields),
        (vec![1, 4, 1], ProtocolErrorKind::InconsistentFields),
        (vec![1, 0], ProtocolErrorKind::OutOfRange),
    ] {
        wire.inbound[0].position_shard_source_dops =
            Some(novarocks::TaskPositionShardSourceDops { sender_dops: dops });
        let error = decode(&wire).unwrap_err();
        assert_eq!(error.kind(), &expected);
        assert!(
            error
                .path()
                .to_string()
                .contains("position_shard_source_dops")
        );
    }

    wire.inbound[0].position_shard_source_dops = Some(novarocks::TaskPositionShardSourceDops {
        sender_dops: vec![1, 4],
    });
    let decoded = decode(&wire).unwrap();
    let inbound = &decoded.inbound()[0];
    let dops = inbound.position_shard_source_dops().unwrap();
    assert_eq!(inbound.sources()[0].sender_ordinal(), 1);
    assert_eq!(
        dops[inbound.sources()[0].sender_ordinal() as usize].get(),
        4
    );
    assert_eq!(
        dops[inbound.sources()[1].sender_ordinal() as usize].get(),
        1
    );
    assert_eq!(encode_topology(&decoded), wire);

    wire.inbound[0].delivery = novarocks::ExchangeDeliveryRequirement::DemandDriven as i32;
    assert_eq!(
        decode(&wire).unwrap_err().kind(),
        &ProtocolErrorKind::InconsistentFields
    );
}

#[test]
fn a_descriptor_round_trips_its_own_structure() {
    let process = backend();
    let wire = simple_descriptor(process);
    let descriptor =
        decode_task_descriptor(&wire, FieldPath::root("descriptor")).expect("legal descriptor");
    assert_eq!(descriptor.identity(), identity(2, 3, process));
    assert_eq!(descriptor.task_key(), descriptor.identity().task_key());
    assert_eq!(
        descriptor.width(),
        std::num::NonZeroUsize::new(4).unwrap().into()
    );
    assert_eq!(
        novarocks_rpc_codec::descriptor::encode_task_descriptor(&descriptor),
        wire
    );

    let mut zero_dop = wire.clone();
    zero_dop.width = None;
    assert!(decode_task_descriptor(&zero_dop, FieldPath::root("descriptor")).is_err());
    zero_dop.width = Some(novarocks::task_descriptor::Width::WorkerLocal(
        Default::default(),
    ));
    let local = decode_task_descriptor(&zero_dop, FieldPath::root("descriptor")).unwrap();
    assert_eq!(
        local.width(),
        novarocks_execution_types::descriptor::TaskWidth::WorkerLocal
    );
    assert_eq!(
        novarocks_rpc_codec::descriptor::encode_task_descriptor(&local),
        zero_dop
    );
    zero_dop.width = Some(novarocks::task_descriptor::Width::Bound(0));
    assert_eq!(
        decode_task_descriptor(&zero_dop, FieldPath::root("descriptor"))
            .expect_err("parallelism is nonzero")
            .kind(),
        &ProtocolErrorKind::InvalidValue
    );

    let mut missing = wire;
    missing.coordinator_process_id = None;
    assert_eq!(
        decode_task_descriptor(&missing, FieldPath::root("descriptor"))
            .unwrap_err()
            .kind(),
        &ProtocolErrorKind::MissingField
    );
}

#[test]
fn a_status_snapshot_round_trips_every_termination_family() {
    let process = backend();
    let value = identity(2, 3, process);

    let finished = TaskStatus::try_new(
        value,
        TaskStatusVersion::new(5).expect("nonzero"),
        TaskState::Finished,
        None,
        TaskOutputFacts::new(true),
    )
    .expect("legal");
    let encoded = encode_task_status(&finished);
    assert_eq!(
        decode_task_status(&encoded, FieldPath::root("status")),
        Ok(finished.clone())
    );

    for termination in [
        TerminationDetail::Canceled(CancelReason::UpstreamNoLongerNeeded),
        TerminationDetail::Aborted(AbortCause::Abandoned),
        TerminationDetail::Failed(TaskFailure::new(
            novarocks_execution_types::failure::FailureFact::new(
                novarocks_execution_types::failure::FailureClass::Dependency,
                novarocks_execution_types::failure::FailureReason::new(
                    std::num::NonZeroU16::new(u16::MAX).unwrap(),
                    std::num::NonZeroU16::new(2).unwrap(),
                ),
            ),
            SafeDetail::new("destination failed").expect("fits"),
        )),
    ] {
        let state = match &termination {
            TerminationDetail::Canceled(_) => TaskState::Canceled,
            TerminationDetail::Aborted(_) => TaskState::Aborted,
            TerminationDetail::Failed(_) => TaskState::Failed,
        };
        let status = TaskStatus::try_new(
            value,
            TaskStatusVersion::new(6).expect("nonzero"),
            state,
            Some(termination),
            TaskOutputFacts::default(),
        )
        .expect("legal");
        let encoded = encode_task_status(&status);
        assert_eq!(
            decode_task_status(&encoded, FieldPath::root("status")),
            Ok(status),
            "{state} must round trip with its cause"
        );
    }

    // A terminating state without its cause is not a snapshot.
    let mut no_cause = encode_task_status(&finished);
    no_cause.state = novarocks::TaskState::Failed as i32;
    assert_eq!(
        decode_task_status(&no_cause, FieldPath::root("status"))
            .expect_err("FAILED requires a cause")
            .kind(),
        &ProtocolErrorKind::InconsistentFields
    );

    let mut zero_version = encode_task_status(&finished);
    zero_version.status_version = 0;
    assert!(
        decode_task_status(&zero_version, FieldPath::root("status")).is_err(),
        "a status version is nonzero"
    );

    let mut unspecified_state = encode_task_status(&finished);
    unspecified_state.state = 0;
    assert_eq!(
        decode_task_status(&unspecified_state, FieldPath::root("status"))
            .expect_err("the default enum value is not a state")
            .kind(),
        &ProtocolErrorKind::InvalidEnum
    );
}

#[test]
fn writer_presence_survives_and_a_half_reported_output_pair_is_refused() {
    let process = backend();
    let value = identity(2, 3, process);
    let finished = TaskStatus::try_new(
        value,
        TaskStatusVersion::new(5).expect("nonzero"),
        TaskState::Finished,
        None,
        TaskOutputFacts::new(true),
    )
    .expect("legal");

    for prepared_write_entries in [None, Some(0), Some(2)] {
        let mut wire = encode_task_status(&finished);
        wire.writer = Some(novarocks::TaskWriterFacts {
            prepared_write_entries,
        });
        let decoded = decode_task_status(&wire, FieldPath::root("status")).expect("writer facts");
        let writer = decoded.writer().expect("a writer stays a writer");
        assert_eq!(writer.prepared_write_entries(), prepared_write_entries);
        assert_eq!(encode_task_status(&decoded), wire);
    }

    let mut half_output = encode_task_status(&finished);
    half_output.output = Some(novarocks::TaskOutputFacts {
        responsibility_complete: true,
        buffered_rows: Some(1),
        buffered_bytes: None,
    });
    assert_eq!(
        decode_task_status(&half_output, FieldPath::root("status"))
            .expect_err("the output pair is equally all-or-nothing")
            .kind(),
        &ProtocolErrorKind::InconsistentFields
    );
}

#[test]
fn final_task_info_checks_the_requested_task_and_stop_version() {
    use novarocks_execution_types::{FinalTaskInfo, FinalTaskInfoKey, TaskStopVersion};
    use novarocks_rpc_codec::status::{decode_final_task_info, encode_final_task_info};

    let process = backend();
    let task = identity(2, 3, process);
    let version = TaskStopVersion::new(9).unwrap();
    let key = FinalTaskInfoKey::new(task, version);
    let wire = encode_final_task_info(&FinalTaskInfo::new(key, Vec::new(), false));

    for foreign in [
        FinalTaskInfoKey::new(identity(2, 4, process), version),
        FinalTaskInfoKey::new(task, version.next().unwrap()),
    ] {
        assert_eq!(
            decode_final_task_info(foreign, &wire, FieldPath::root("info"))
                .expect_err("only the requested observation may be adopted")
                .kind(),
            &ProtocolErrorKind::InconsistentFields
        );
    }
    assert_eq!(
        decode_final_task_info(key, &wire, FieldPath::root("info"))
            .unwrap()
            .key(),
        key
    );
}

#[test]
fn final_task_info_lane_inputs_use_bounded_wide_moments_and_explicit_loss() {
    use novarocks_execution_types::{
        FinalTaskInfo, FinalTaskInfoKey, LaneInputStats, OperatorStats, SAFE_DETAIL_MAX_BYTES,
        TaskStopVersion, result_support::RPC_GRPC_DECODED_MESSAGE_MAX_BYTES,
    };
    use novarocks_rpc_codec::status::{decode_final_task_info, encode_final_task_info};
    let key = FinalTaskInfoKey::new(identity(2, 5, backend()), TaskStopVersion::FIRST);
    let big = LaneInputStats::single(1_u64 << 63);
    let wide = big.merge(big).merge(LaneInputStats::single(1));
    assert_eq!(
        wide,
        LaneInputStats::Complete {
            instances: 3,
            nonempty: 3,
            sum: (1_u128 << 64) + 1,
            sum_squares: (1_u128 << 127) + 1,
        }
    );
    let overflow = wide.merge(wide);
    assert_eq!(overflow, LaneInputStats::Incomplete);
    let label = SafeDetail::new("x".repeat(SAFE_DETAIL_MAX_BYTES)).unwrap();
    let row = OperatorStats::new(i32::MIN, label)
        .with_rows(u64::MAX, u64::MAX)
        .with_times(widest_times())
        .with_peak_memory_bytes(u64::MAX)
        .with_local_handoff(true)
        .with_counters_truncated();
    let mut rows = vec![row.clone().with_lane_inputs(wide); 4_100];
    rows[1] = row
        .clone()
        .with_local_handoff(false)
        .with_lane_inputs(overflow);
    rows[2] = row.clone().with_lane_inputs(LaneInputStats::single(0));
    rows[3] = row;
    let info = FinalTaskInfo::new(key, rows, true);
    let mut wire = encode_final_task_info(&info);
    // The non-default state and six populated fixed64 words occupy 56
    // bytes, plus the enclosing tag and one-byte length.
    let mut base = wire.operator_stats[0].clone();
    base.lane_inputs = None;
    assert_eq!(
        wire.operator_stats[0].encoded_len() - base.encoded_len(),
        58
    );
    let bytes = wire.encode_to_vec();
    assert!(bytes.len() < RPC_GRPC_DECODED_MESSAGE_MAX_BYTES);
    let decoded = novarocks::FinalTaskInfo::decode(bytes.as_slice()).unwrap();
    assert_eq!(
        decode_final_task_info(key, &decoded, FieldPath::root("info")).unwrap(),
        info
    );

    wire.operator_stats[0]
        .lane_inputs
        .as_mut()
        .unwrap()
        .nonempty = 4;
    assert!(decode_final_task_info(key, &wire, FieldPath::root("info")).is_err());
    wire.operator_stats[0].lane_inputs.as_mut().unwrap().state = 0;
    assert!(decode_final_task_info(key, &wire, FieldPath::root("info")).is_err());
}

#[test]
fn final_task_info_round_trips_scan_sources_without_profile_diagnostics() {
    use novarocks_execution_types::{
        FinalTaskInfo, FinalTaskInfoKey, OperatorCounter, OperatorStats, TaskStopVersion,
    };
    use novarocks_rpc_codec::status::{decode_final_task_info, encode_final_task_info};

    let key = FinalTaskInfoKey::new(identity(2, 5, backend()), TaskStopVersion::FIRST);
    let scan = OperatorStats::new(1, SafeDetail::new("scan").unwrap()).with_counters(vec![
        OperatorCounter::new(SafeDetail::new("bytesReadExternally").unwrap(), 0),
        OperatorCounter::new(SafeDetail::new("bytesReadFromCache").unwrap(), 65536),
    ]);
    let info = FinalTaskInfo::new(key, vec![scan], false);
    let bytes = encode_final_task_info(&info).encode_to_vec();
    let wire = novarocks::FinalTaskInfo::decode(bytes.as_slice()).unwrap();
    let decoded = decode_final_task_info(key, &wire, FieldPath::root("info")).unwrap();
    assert_eq!(decoded, info);
}

#[test]
fn final_task_info_peak_memory_is_independent_of_counters_and_truncation() {
    use novarocks_execution_types::{
        FinalTaskInfo, FinalTaskInfoKey, OperatorCounter, OperatorStats, SAFE_DETAIL_MAX_BYTES,
        TaskStopVersion,
    };
    use novarocks_rpc_codec::status::{decode_final_task_info, encode_final_task_info};

    let key = FinalTaskInfoKey::new(identity(2, 5, backend()), TaskStopVersion::FIRST);
    let label = SafeDetail::new("x".repeat(SAFE_DETAIL_MAX_BYTES)).unwrap();
    let info = FinalTaskInfo::new(
        key,
        vec![
            OperatorStats::new(1, SafeDetail::truncating("scan")).with_output_rows(1),
            OperatorStats::new(2, SafeDetail::truncating("filter")).with_peak_memory_bytes(0),
            OperatorStats::new(i32::MIN, label.clone())
                .with_rows(u64::MAX, u64::MAX)
                .with_times(widest_times())
                .with_peak_memory_bytes(u64::MAX)
                .with_counters(vec![OperatorCounter::new(label, i64::MIN)])
                .with_counters_truncated(),
        ],
        true,
    );
    let bytes = encode_final_task_info(&info).encode_to_vec();
    let wire = novarocks::FinalTaskInfo::decode(bytes.as_slice()).unwrap();
    assert_eq!(
        wire.operator_stats
            .iter()
            .map(|row| row.peak_memory_bytes)
            .collect::<Vec<_>>(),
        [None, Some(0), Some(u64::MAX)]
    );
    let decoded = decode_final_task_info(key, &wire, FieldPath::root("info")).unwrap();
    assert_eq!(decoded, info);
}

/// Catches a decoder that requires both row counts before reporting
/// either. The producing profile carries the two counters independently,
/// so demanding the pair would turn a counter that was measured into one
/// that was never reported.
#[test]
fn one_operator_row_count_survives_the_wire_without_the_other() {
    use novarocks_execution_types::{
        FinalTaskInfo, FinalTaskInfoKey, OperatorStats, TaskStopVersion,
    };
    use novarocks_rpc_codec::status::{decode_final_task_info, encode_final_task_info};

    let process = backend();
    let task = identity(2, 5, process);
    let key = FinalTaskInfoKey::new(task, TaskStopVersion::FIRST);
    let info = FinalTaskInfo::new(
        key,
        vec![OperatorStats::new(7, SafeDetail::new("SCAN").expect("fits")).with_output_rows(11)],
        false,
    );

    let decoded =
        decode_final_task_info(key, &encode_final_task_info(&info), FieldPath::root("info"))
            .expect("a half pair is legal");

    let entries = decoded.operator_stats();
    assert_eq!(entries.len(), 1);
    assert_eq!(entries[0].input_rows(), None);
    assert_eq!(entries[0].output_rows(), Some(11));
}

#[test]
fn an_absent_state_has_no_wire_form_and_every_worker_outcome_round_trips() {
    assert_eq!(
        encode_node_execution_state(NodeExecutionState::Absent),
        None
    );
    assert!(encode_node_execution_state(NodeExecutionState::Active).is_some());
    for outcome in [
        OperationOutcome::OwnerFailed,
        OperationOutcome::Accepted,
        OperationOutcome::Idempotent,
        OperationOutcome::OperationTimedOut,
        OperationOutcome::IdentityMismatch,
        OperationOutcome::NodeExecutionNotEstablished,
        OperationOutcome::NodeExecutionConflict,
        OperationOutcome::DomainConflict,
        OperationOutcome::NodeExecutionTerminalReceipt,
        OperationOutcome::InvalidStateOrRequest,
        OperationOutcome::TerminalRejected,
        OperationOutcome::Gone,
        OperationOutcome::ResourceExhausted,
        OperationOutcome::ReplyCapacityExceeded,
        OperationOutcome::NotReady,
    ] {
        assert_eq!(
            decode_operation_outcome(
                encode_operation_outcome(outcome),
                FieldPath::root("operation_outcome"),
            ),
            Ok(outcome),
            "{outcome:?} must have one exact Worker receipt encoding"
        );
    }
}

#[test]
fn owner_failed_has_a_distinct_wire_value_and_unknown_outcomes_are_refused() {
    assert_eq!(encode_operation_outcome(OperationOutcome::OwnerFailed), 21);
    assert_eq!(
        decode_operation_outcome(21, FieldPath::root("operation_outcome")),
        Ok(OperationOutcome::OwnerFailed)
    );
    for invalid in [0, 5, 16, i32::MAX] {
        assert_eq!(
            decode_operation_outcome(invalid, FieldPath::root("operation_outcome"))
                .unwrap_err()
                .kind(),
            &ProtocolErrorKind::InvalidEnum
        );
    }
}

#[test]
fn final_info_read_round_trips_its_exact_stop_address() {
    use novarocks_execution_types::{FinalTaskInfoKey, TaskStopVersion};
    let process = backend();
    let root = identity(4, 7, process);

    let key = FinalTaskInfoKey::new(root, TaskStopVersion::new(41).unwrap());
    let read = encode_get_final_task_info(key, std::num::NonZeroU64::new(4096).unwrap());
    let operation = novarocks_execution_types::testkit::task_operation_id();
    let decoded = decode_get_final_task_info(&read, operation, FieldPath::root("info"))
        .expect("a legal read");
    assert_eq!(decoded.key(), key);
    assert_eq!(decoded.envelope().operation_id(), operation);
    let unversioned = novarocks::GetFinalTaskInfoRequest {
        actual_stop_version: 0,
        ..read
    };
    assert!(decode_get_final_task_info(&unversioned, operation, FieldPath::root("info")).is_err());
}

fn envelope(kind: OperationKind) -> (TaskOperationId, novarocks::TaskOperationEnvelope) {
    let id = novarocks_execution_types::testkit::task_operation_id();
    let millis = match kind {
        OperationKind::CreationHeader | OperationKind::CreateTask => 15000,
        _ => 5_000,
    };
    (
        id,
        novarocks::TaskOperationEnvelope {
            operation_id: Some(novarocks_rpc_codec::identity::encode_task_operation_id(id)),
            max_wait_millis: millis,
        },
    )
}

#[test]
fn a_batch_decodes_each_item_independently_with_its_own_envelope() {
    let process = backend();
    let (create_id, create_envelope) = envelope(OperationKind::CreateTask);
    let (cancel_id, cancel_envelope) = envelope(OperationKind::CancelTask);
    let request = novarocks::ApplyTaskOperationsRequest {
        creation_header: None,
        response_max_bytes: 67108864,
        operations: vec![
            novarocks::TaskOperation {
                envelope: Some(create_envelope),
                operation: Some(novarocks::task_operation::Operation::CreateTask(
                    create_request(process, node_execution(process)),
                )),
            },
            novarocks::TaskOperation {
                envelope: Some(cancel_envelope),
                operation: Some(novarocks::task_operation::Operation::CancelTask(
                    novarocks::CancelTaskRequest {
                        identity: Some(encode_task_identity(identity(2, 3, process))),
                        reason: novarocks::TaskCancelReason::UpstreamNoLongerNeeded as i32,
                    },
                )),
            },
        ],
    };
    let decoded = decode_operation_batch(
        &request,
        TransportBudget::DEFAULT,
        FieldPath::root("batch"),
        std::time::Instant::now(),
    )
    .expect("legal batch")
    .operations;
    assert_eq!(decoded.len(), 2);
    assert_eq!(decoded[0].kind(), OperationKind::CreateTask);
    assert_eq!(
        decoded[0].envelope().max_wait().get(),
        Duration::from_secs(15)
    );
    assert_eq!(decoded[1].kind(), OperationKind::CancelTask);
    assert_eq!(
        decoded[1].envelope().max_wait().get(),
        Duration::from_secs(5)
    );
    match &decoded[0] {
        DecodedOperation::CreateTask(create) => {
            assert_eq!(create.descriptor().identity(), identity(2, 3, process));
            assert_eq!(create.request().envelope().operation_id(), create_id);
        }
        other => panic!("expected a create, got kind {:?}", other.kind()),
    }
    match &decoded[1] {
        DecodedOperation::CancelTask(cancel) => {
            assert_eq!(cancel.reason(), CancelReason::UpstreamNoLongerNeeded);
            assert_eq!(cancel.envelope().operation_id(), cancel_id);
        }
        other => panic!("expected a cancel, got kind {:?}", other.kind()),
    }
}

#[test]
fn both_methods_round_trip_33_items_and_obey_the_encoded_boundary() {
    use novarocks_execution_types::{CancelTask, UpdateTask};
    use novarocks_rpc_codec::{TransportMessageLimits, resource_preflight::*};
    let process = backend();
    let budget = TransportBudget::DEFAULT;
    let mut ordinary = Vec::new();
    let mut control = Vec::new();
    for task in 1..=33 {
        let target = identity(2, task, process);
        let domain = novarocks_execution_types::TaskDomainUpdate::OpenExchangeEdges {
            edges: vec![ExchangeEdgeId::new(task).unwrap()],
        };
        let wire = novarocks_rpc_codec::domain::encode_neutral_task_domain(
            &domain,
            FieldPath::root("domain"),
        )
        .unwrap();
        let op =
            UpdateTask::try_new(envelope(OperationKind::UpdateTask).0, target, domain).unwrap();
        ordinary.push(encode_update_task(&op, wire));
        control.push(
            control_operation(encode_cancel_task(CancelTask::new(
                envelope(OperationKind::CancelTask).0,
                target,
                CancelReason::UpstreamNoLongerNeeded,
            )))
            .unwrap(),
        );
    }
    let request = encode_operation_batch(ordinary.clone(), budget).unwrap();
    let small = encode_control_operation_batch(control.clone(), budget).unwrap();
    let raw = request.encode_to_vec();
    let raw_control = small.encode_to_vec();
    check_operation_batch(&raw).unwrap();
    check_control_operation_batch(&raw_control).unwrap();
    let path = FieldPath::root("apply");
    let items = decode_ordinary_operation_batch(
        &novarocks::ApplyTaskOperationsRequest::decode(&*raw).unwrap(),
        budget,
        path.clone(),
        std::time::Instant::now(),
    )
    .unwrap()
    .operations;
    let controls = decode_control_operation_batch(
        &novarocks::ApplyTaskControlOperationsRequest::decode(&*raw_control).unwrap(),
        budget,
        path,
    )
    .unwrap();
    for (input, output) in [
        (
            ordinary.iter().map(|op| &op.envelope).collect::<Vec<_>>(),
            items,
        ),
        (control.iter().map(|op| &op.envelope).collect(), controls),
    ] {
        assert_eq!(output.len(), 33);
        for (op, decoded) in input.iter().zip(output) {
            assert_eq!(op.as_ref().unwrap(), &encode_envelope(decoded.envelope()));
        }
    }
    for delta in [-1isize, 0, 1] {
        let ordinary_limit = raw.len().checked_add_signed(delta).unwrap();
        let control_limit = raw_control.len().checked_add_signed(delta).unwrap();
        let limits = TransportMessageLimits {
            ordinary_request_max_bytes: ordinary_limit,
            control_request_max_bytes: 1,
            ..TransportMessageLimits::DEFAULT
        };
        assert_eq!(
            encode_operation_batch(ordinary.clone(), TransportBudget::new(limits).unwrap()).is_ok(),
            delta >= 0
        );
        let limits = TransportMessageLimits {
            control_request_max_bytes: control_limit,
            ..TransportMessageLimits::DEFAULT
        };
        assert_eq!(
            encode_control_operation_batch(control.clone(), TransportBudget::new(limits).unwrap())
                .is_ok(),
            delta >= 0
        );
    }
    assert!(encode_operation_batch(vec![], budget).is_err());
    assert!(encode_control_operation_batch(vec![], budget).is_err());
}
#[test]
fn a_batch_response_must_answer_every_item_in_request_order() {
    let first = novarocks_execution_types::testkit::task_operation_id();
    let second = novarocks_execution_types::testkit::task_operation_id();
    let receipt = |id: TaskOperationId, outcome: novarocks::TaskOperationOutcome| {
        novarocks::TaskOperationReceipt {
            operation_id: Some(novarocks_rpc_codec::identity::encode_task_operation_id(id)),
            result: Some(novarocks::task_operation_receipt::Result::Verdict(
                novarocks::TaskOperationVerdict {
                    outcome: outcome as i32,
                    safe_detail: String::new(),
                    safe_field_path: None,
                    ack: None,
                },
            )),
        }
    };

    // A partial failure is reported per item; it never becomes a
    // batch-global failure.
    let response = novarocks::ApplyTaskOperationsResponse {
        header_receipt: None,
        receipts: vec![
            receipt(first, novarocks::TaskOperationOutcome::Accepted),
            receipt(second, novarocks::TaskOperationOutcome::DomainConflict),
        ],
    };
    let decoded = decode_receipt_batch(
        &response,
        &[first, second],
        None,
        FieldPath::root("response"),
    )
    .expect("legal response")
    .receipts;
    assert_eq!(decoded[0].outcome(), OperationOutcome::Accepted);
    assert_eq!(decoded[1].outcome(), OperationOutcome::DomainConflict);

    let swapped = novarocks::ApplyTaskOperationsResponse {
        header_receipt: None,
        receipts: vec![
            receipt(second, novarocks::TaskOperationOutcome::Accepted),
            receipt(first, novarocks::TaskOperationOutcome::Accepted),
        ],
    };
    assert!(
        decode_receipt_batch(
            &swapped,
            &[first, second],
            None,
            FieldPath::root("response")
        )
        .is_err(),
        "a receipt must correspond to its own request item"
    );

    let short = novarocks::ApplyTaskOperationsResponse {
        header_receipt: None,
        receipts: vec![receipt(first, novarocks::TaskOperationOutcome::Accepted)],
    };
    assert!(
        decode_receipt_batch(&short, &[first, second], None, FieldPath::root("response")).is_err(),
        "every item must be answered"
    );
}

#[test]
fn header_checks_scope_and_credentials() {
    let process = backend();
    let target = node_execution(process);
    let (_, envelope_value) = envelope(OperationKind::CreationHeader);
    let batch = |descriptors: usize| novarocks::ApplyTaskOperationsRequest {
        response_max_bytes: 67108864,
        operations: vec![],
        creation_header: Some(novarocks::NodeExecutionCreationHeader {
            envelope: Some(envelope_value.clone()),
            identity: Some(
                novarocks::node_execution_creation_header::Identity::Background(
                    novarocks::NodeExecutionBackgroundIdentity {},
                ),
            ),
            node_execution: Some(encode_node_execution_ref(target)),
            catalog_assignment: Some(
                novarocks_rpc_codec::catalog::NodeExecutionCatalogAssignment::Static(Vec::new())
                    .into_proto(),
            ),
            initial_runtime_filter: Some(novarocks::RuntimeFilterContribution::default()),
            query_credentials: vec![],
            initial_credential: Some(novarocks::NodeExecutionCredentialDomain {
                credential_domain_id: 1,
                epoch: 1,
                descriptors: vec![credential_descriptor(1); descriptors],
            }),
            query_options: Some(query_options(1)),
            query_deadline_remaining_ms: None,
            task_info_update_interval_nanos: Some(3_000_000_000),
            protocol_retention_millis: Some(75_000),
        }),
    };
    let decode = |request: &novarocks::ApplyTaskOperationsRequest| {
        decode_operation_batch(
            request,
            TransportBudget::DEFAULT,
            FieldPath::root("batch"),
            std::time::Instant::now(),
        )
    };
    let mut first = batch(1);
    let decoded = decode(&first).unwrap();
    assert_eq!(decoded.creation_header.unwrap().node_execution(), target);
    assert!(decoded.operations.is_empty());
    first.operations.push(novarocks::TaskOperation {
        envelope: Some(envelope(OperationKind::CreateTask).1),
        operation: Some(novarocks::task_operation::Operation::CreateTask(
            create_request(process, target),
        )),
    });
    assert_eq!(decode(&first).unwrap().operations.len(), 1);
    let mut second = create_request(process, target);
    let mut wire = novarocks::TaskDescriptor::decode(second.deployment.clone()).unwrap();
    wire.identity = Some(encode_task_identity(identity(2, 4, process)));
    second.deployment = wire.encode_to_vec().into();
    let mut multiple = first.clone();
    multiple.operations.push(novarocks::TaskOperation {
        envelope: Some(envelope(OperationKind::CreateTask).1),
        operation: Some(novarocks::task_operation::Operation::CreateTask(second)),
    });
    assert_eq!(decode(&multiple).unwrap().operations.len(), 2);
    for foreign in [node_execution(process), node_execution(backend())] {
        let mut other = multiple.clone();
        other.operations[1].operation = Some(novarocks::task_operation::Operation::CreateTask(
            create_request(foreign.worker_process_id(), foreign),
        ));
        assert!(decode(&other).is_err());
    }
    let mut other = first.clone();
    other.creation_header.as_mut().unwrap().node_execution =
        Some(encode_node_execution_ref(node_execution(backend())));
    assert!(decode(&other).is_err());
    first.operations.push(encode_cancel_task(
        novarocks_execution_types::CancelTask::new(
            envelope(OperationKind::CancelTask).0,
            identity(2, 3, process),
            CancelReason::UpstreamNoLongerNeeded,
        ),
    ));
    assert!(decode(&first).is_err());
    let mut missing_options = batch(1);
    missing_options
        .creation_header
        .as_mut()
        .unwrap()
        .query_options = None;
    assert_eq!(
        decode_operation_batch(
            &missing_options,
            TransportBudget::DEFAULT,
            FieldPath::root("batch"),
            std::time::Instant::now(),
        )
        .expect_err("query options are an immutable header fact")
        .path()
        .to_string(),
        "batch.creation_header.query_options"
    );
    // The rule itself belongs to the shared credential validator, so this
    // asserts the refusal comes from there rather than from a second
    // ordering check maintained here.
    assert_eq!(
        decode_operation_batch(
            &batch(2),
            TransportBudget::DEFAULT,
            FieldPath::root("batch"),
            std::time::Instant::now(),
        )
        .expect_err("two announcements may not repeat one lease id")
        .detail(),
        "credential lease descriptors must be strictly sorted and unique by lease id"
    );
}
#[test]
fn credential_material_never_reaches_a_rendering_or_an_error() {
    let process = backend();
    let (_, envelope_value) = envelope(OperationKind::UpdateNodeExecution);
    let request = novarocks::ApplyTaskOperationsRequest {
        creation_header: None,
        response_max_bytes: 67108864,
        operations: vec![novarocks::TaskOperation {
            envelope: Some(envelope_value),
            operation: Some(novarocks::task_operation::Operation::UpdateNodeExecution(
                novarocks::UpdateNodeExecutionRequest {
                    advance_domain: Some(novarocks::AdvanceNodeExecutionDomainRequest {
                        node_execution: Some(encode_node_execution_ref(node_execution(process))),
                        domain: Some(novarocks::NodeExecutionDomainUpdate {
                            domain: Some(
                                novarocks::node_execution_domain_update::Domain::Credential(
                                    novarocks::NodeExecutionCredentialDomain {
                                        credential_domain_id: 1,
                                        epoch: 2,
                                        descriptors: vec![credential_descriptor(2)],
                                    },
                                ),
                            ),
                        }),
                    }),
                },
            )),
        }],
    };
    let decoded = decode_operation_batch(
        &request,
        TransportBudget::DEFAULT,
        FieldPath::root("batch"),
        std::time::Instant::now(),
    )
    .expect("legal advance")
    .operations;
    let sentinel = SECRET_SENTINEL;
    match &decoded[0] {
        DecodedOperation::UpdateNodeExecution(command) => {
            let neutral = command.domain.as_neutral();
            let rendered = format!("{neutral:?}");
            assert!(
                !rendered.contains(sentinel),
                "credential material leaked into a rendering: {rendered}"
            );
            assert!(rendered.contains("<redacted>"), "{rendered}");
            assert!(rendered.contains("epoch"), "{rendered}");
        }
        other => panic!(
            "expected a node execution update, got kind {:?}",
            other.kind()
        ),
    }
}

#[test]
fn task_updates_require_their_business_payload_and_complete_members() {
    use novarocks::update_task_request::Update;
    let target = identity(2, 3, backend());
    let decode = |update| {
        let batch = novarocks::ApplyTaskOperationsRequest {
            creation_header: None,
            response_max_bytes: 67108864,
            operations: vec![novarocks::TaskOperation {
                envelope: Some(envelope(OperationKind::UpdateTask).1),
                operation: Some(novarocks::task_operation::Operation::UpdateTask(
                    novarocks::UpdateTaskRequest {
                        identity: Some(encode_task_identity(target)),
                        update,
                    },
                )),
            }],
        };
        decode_operation_batch(
            &batch,
            TransportBudget::DEFAULT,
            FieldPath::root("batch"),
            std::time::Instant::now(),
        )
    };
    let open = |edge_ids| {
        Some(Update::OpenExchangeEdges(
            novarocks::OpenExchangeEdgesDomain { edge_ids },
        ))
    };
    assert!(decode(None).is_err());
    assert!(decode(open(vec![7, 9])).is_ok());
    assert!(decode(open(vec![])).is_err());
    assert!(decode(open(vec![7, 0])).is_err());
    let filter = |version| {
        Some(Update::DynamicFilter(novarocks::TaskDynamicFilterDomain {
            version,
            envelope: Some(filter::RuntimeFilterEnvelope::default()),
        }))
    };
    assert!(decode(filter(0)).is_err());
    assert!(decode(filter(2)).is_ok());
}
#[test]
fn a_split_assignment_projects_its_watermark_tokens() {
    let process = backend();
    let (_, envelope_value) = envelope(OperationKind::UpdateTask);
    let assignment = novarocks_proto::connector_read::SplitAssignment {
        plan_node_id: 10,
        splits: Vec::new(),
        no_more_splits: true,
    };
    let request = novarocks::ApplyTaskOperationsRequest {
        creation_header: None,
        response_max_bytes: 67108864,
        operations: vec![novarocks::TaskOperation {
            envelope: Some(envelope_value),
            operation: Some(novarocks::task_operation::Operation::UpdateTask(
                novarocks::UpdateTaskRequest {
                    identity: Some(encode_task_identity(identity(2, 3, process))),
                    update: Some(novarocks::update_task_request::Update::SplitAssignment(
                        assignment,
                    )),
                },
            )),
        }],
    };
    let decoded = decode_operation_batch(
        &request,
        TransportBudget::DEFAULT,
        FieldPath::root("batch"),
        std::time::Instant::now(),
    )
    .expect("a standalone terminal marker is a legal assignment")
    .operations;
    match &decoded[0] {
        DecodedOperation::UpdateTask(update) => match update.domain() {
            novarocks_execution_types::TaskDomainUpdate::SplitAssignment(intent) => {
                assert_eq!(intent.node(), PlanNodeId::new(10).expect("nonnegative"));
                assert!(intent.no_more_splits());
            }
            _ => panic!("expected a split assignment"),
        },
        other => panic!("expected an update, got kind {:?}", other.kind()),
    }

    // An assignment with no splits and no terminal marker says nothing.
    let mut silent = request;
    if let Some(novarocks::task_operation::Operation::UpdateTask(update)) =
        silent.operations[0].operation.as_mut()
        && let Some(novarocks::update_task_request::Update::SplitAssignment(assignment)) =
            update.update.as_mut()
    {
        assignment.no_more_splits = false;
    }
    assert!(
        decode_operation_batch(
            &silent,
            TransportBudget::DEFAULT,
            FieldPath::root("batch"),
            std::time::Instant::now()
        )
        .is_err(),
        "an assignment with neither splits nor a terminal marker is empty"
    );
}

#[test]
fn an_envelope_must_carry_an_identity_and_a_bounded_wait() {
    let process = backend();
    let cancel = |envelope: Option<novarocks::TaskOperationEnvelope>| {
        novarocks::ApplyTaskOperationsRequest {
            creation_header: None,
            response_max_bytes: 67108864,
            operations: vec![novarocks::TaskOperation {
                envelope,
                operation: Some(novarocks::task_operation::Operation::CancelTask(
                    novarocks::CancelTaskRequest {
                        identity: Some(encode_task_identity(identity(2, 3, process))),
                        reason: novarocks::TaskCancelReason::UpstreamNoLongerNeeded as i32,
                    },
                )),
            }],
        }
    };
    assert!(
        decode_operation_batch(
            &cancel(None),
            TransportBudget::DEFAULT,
            FieldPath::root("batch"),
            std::time::Instant::now(),
        )
        .is_err(),
        "an operation without an envelope has no identity or deadline"
    );

    let zero_wait = cancel(Some(novarocks::TaskOperationEnvelope {
        operation_id: Some(novarocks_rpc_codec::identity::encode_task_operation_id(
            novarocks_execution_types::testkit::task_operation_id(),
        )),
        max_wait_millis: 0,
    }));
    assert!(
        decode_operation_batch(
            &zero_wait,
            TransportBudget::DEFAULT,
            FieldPath::root("batch"),
            std::time::Instant::now(),
        )
        .is_err(),
        "a zero wait is not a deadline"
    );

    let unbounded_wait = cancel(Some(novarocks::TaskOperationEnvelope {
        operation_id: Some(novarocks_rpc_codec::identity::encode_task_operation_id(
            novarocks_execution_types::testkit::task_operation_id(),
        )),
        max_wait_millis: 10_000_000,
    }));
    assert_eq!(
        decode_operation_batch(
            &unbounded_wait,
            TransportBudget::DEFAULT,
            FieldPath::root("batch"),
            std::time::Instant::now(),
        )
        .expect_err("over the representable range")
        .kind(),
        &ProtocolErrorKind::OutOfRange
    );
}

#[test]
fn closed_destination_projection_keeps_the_original_update_envelope_and_receipt() {
    use novarocks_execution_types::{
        TaskDomainReceipt, TaskDomainUpdate, UpdateTask, UpdateTaskReceipt,
    };
    let target = identity(2, 3, backend());
    let (id, _) = envelope(OperationKind::UpdateTask);
    let destinations = vec![
        (ExchangeEdgeId::new(1).unwrap(), identity(4, 5, backend())),
        (ExchangeEdgeId::new(2).unwrap(), identity(4, 6, backend())),
    ];
    let update = UpdateTask::try_new(
        id,
        target,
        TaskDomainUpdate::CloseExchangeDestination {
            destinations: destinations.clone(),
        },
    )
    .unwrap();
    assert!(
        novarocks_rpc_codec::domain::encode_neutral_task_domain(
            update.domain(),
            FieldPath::root("ordinary")
        )
        .is_err()
    );
    let withdrawal = encode_withdrawal(&update).unwrap();
    let cancel = control_operation(encode_cancel_task(
        novarocks_execution_types::CancelTask::new(
            envelope(OperationKind::CancelTask).0,
            identity(2, 7, backend()),
            CancelReason::UpstreamNoLongerNeeded,
        ),
    ))
    .unwrap();
    let mut batch =
        encode_control_operation_batch(vec![withdrawal, cancel], TransportBudget::DEFAULT).unwrap();
    let decode = |batch: &_| {
        decode_control_operation_batch(batch, TransportBudget::DEFAULT, FieldPath::root("control"))
    };
    let decoded = decode(&batch).unwrap();
    let [
        DecodedOperation::UpdateTask(original),
        DecodedOperation::CancelTask(_),
    ] = decoded.as_slice()
    else {
        panic!("expected withdrawal and cancel")
    };
    assert_eq!(original.identity(), target);
    assert_eq!(original.envelope(), update.envelope());
    assert!(
        matches!(original.domain(),TaskDomainUpdate::CloseExchangeDestination{destinations:d} if *d==destinations)
    );
    let ack = UpdateTaskReceipt::new(
        target,
        TaskDomainReceipt::CloseExchangeDestination { destinations },
    );
    let encoded = encode_update_task_ack(&ack).unwrap();
    assert_eq!(
        decode_update_task_ack(&encoded, target, FieldPath::root("ack"))
            .unwrap()
            .receipt(),
        ack.receipt()
    );
    let Some(novarocks::task_control_operation::Control::WithdrawExchangeDestinations(w)) =
        &mut batch.operations[0].control
    else {
        unreachable!()
    };
    w.destinations.clear();
    assert!(decode(&batch).is_err());
}
#[test]
fn small_control_method_preserves_cancel_and_rejects_create() {
    use novarocks_rpc_codec::operation::{
        decode_control_operation_batch, decode_ordinary_operation_batch,
        encode_control_operation_batch,
    };

    let process = backend();
    let (_, cancel_envelope) = envelope(OperationKind::CancelTask);
    let cancel = novarocks::TaskOperation {
        envelope: Some(cancel_envelope),
        operation: Some(novarocks::task_operation::Operation::CancelTask(
            novarocks::CancelTaskRequest {
                identity: Some(encode_task_identity(identity(2, 3, process))),
                reason: novarocks::TaskCancelReason::UpstreamNoLongerNeeded as i32,
            },
        )),
    };
    assert!(
        decode_ordinary_operation_batch(
            &novarocks::ApplyTaskOperationsRequest {
                creation_header: None,
                response_max_bytes: 67108864,
                operations: vec![cancel.clone()],
            },
            TransportBudget::DEFAULT,
            FieldPath::root("ordinary"),
            std::time::Instant::now(),
        )
        .is_err(),
        "a control mutation cannot silently use the ordinary method"
    );
    let control = encode_control_operation_batch(
        vec![control_operation(cancel).unwrap()],
        TransportBudget::DEFAULT,
    )
    .expect("Cancel is a small control command");
    let decoded = decode_control_operation_batch(
        &control,
        TransportBudget::DEFAULT,
        FieldPath::root("control"),
    )
    .expect("control roundtrip");
    assert!(matches!(
        decoded.as_slice(),
        [DecodedOperation::CancelTask(_)]
    ));

    let (_, create_envelope) = envelope(OperationKind::CreateTask);
    let create = novarocks::TaskOperation {
        envelope: Some(create_envelope),
        operation: Some(novarocks::task_operation::Operation::CreateTask(
            novarocks::CreateTaskRequest::default(),
        )),
    };
    assert!(
        control_operation(create).is_err(),
        "Create cannot be disguised as a small control command"
    );

    let (_, update_envelope) = envelope(OperationKind::UpdateNodeExecution);
    let advance = novarocks::TaskOperation {
        envelope: Some(update_envelope.clone()),
        operation: Some(novarocks::task_operation::Operation::UpdateNodeExecution(
            novarocks::UpdateNodeExecutionRequest {
                advance_domain: Some(novarocks::AdvanceNodeExecutionDomainRequest::default()),
            },
        )),
    };
    assert!(
        control_operation(advance).is_err(),
        "a domain advance cannot use the small control method"
    );
}
#[test]
fn what_the_coordinator_encodes_is_what_the_backend_decodes() {
    use novarocks_execution_types::task_execution::operation::{
        CancelTask, CreateTask, ReleaseNodeExecution,
    };
    use novarocks_rpc_codec::operation::{
        encode_cancel_task, encode_create_task, encode_operation_batch,
        encode_release_node_execution,
    };

    let process = backend();
    let identity = identity(2, 3, process);
    let node_execution = node_execution(process);

    let mut wire_descriptor = simple_descriptor(process);
    wire_descriptor.coordinator_process_id = Some(
        novarocks_rpc_codec::identity::encode_coordinator_process_id(
            node_execution.coordinator_process_id(),
        ),
    );
    let descriptor =
        decode_task_descriptor(&wire_descriptor, FieldPath::root("d")).expect("legal descriptor");

    let create_id = novarocks_execution_types::testkit::task_operation_id();
    let create = CreateTask::new(create_id, descriptor);
    let fragment_package =
        FrozenBytes::freeze(prost::bytes::Bytes::from_static(b"opaque fragment package"));
    let deployment = FrozenBytes::freeze(
        encode_task_descriptor(create.descriptor())
            .encode_to_vec()
            .into(),
    );
    let cancel_id = novarocks_execution_types::testkit::task_operation_id();
    let cancel = CancelTask::new(cancel_id, identity, CancelReason::UpstreamNoLongerNeeded);
    let release_id = novarocks_execution_types::testkit::task_operation_id();
    let release = ReleaseNodeExecution::new(
        release_id,
        node_execution,
        novarocks_execution_types::testkit::protocol_retention(),
    );

    let batch = encode_operation_batch(
        vec![
            encode_create_task(create.envelope(), &fragment_package, &deployment),
            encode_cancel_task(cancel),
            encode_release_node_execution(release),
        ],
        TransportBudget::DEFAULT,
    )
    .expect("inside the transport budget");

    let decoded = decode_operation_batch(
        &batch,
        TransportBudget::DEFAULT,
        FieldPath::root("batch"),
        std::time::Instant::now(),
    )
    .unwrap()
    .operations;
    assert_eq!(decoded.len(), 3);
    assert_eq!(
        decoded
            .iter()
            .map(|operation| operation.envelope().operation_id())
            .collect::<Vec<_>>(),
        vec![create_id, cancel_id, release_id],
        "operation ids must survive in request order"
    );
    assert_eq!(
        decoded
            .iter()
            .map(DecodedOperation::kind)
            .collect::<Vec<_>>(),
        vec![
            OperationKind::CreateTask,
            OperationKind::CancelTask,
            OperationKind::ReleaseNodeExecution,
        ]
    );
    match &decoded[0] {
        DecodedOperation::CreateTask(create) => {
            assert_eq!(create.descriptor().identity(), identity);
            assert_eq!(create.request().node_execution(), node_execution);
            assert!(
                create
                    .input()
                    .fragment_package()
                    .bytes()
                    .eq(fragment_package.bytes()),
                "the static carrier arrives exactly as it was frozen"
            );
        }
        other => panic!("expected a create, got {other:?}"),
    }
}
#[test]
fn a_credential_receipt_reports_its_lease_and_epoch() {
    use novarocks_execution_types::task_execution::domain::{
        CredentialDomainId, DomainProgression,
    };
    use novarocks_execution_types::task_execution::operation::NodeExecutionDomainReceipt;
    use novarocks_rpc_codec::operation::encode_node_execution_domain_receipt;

    let receipt = NodeExecutionDomainReceipt::Credential {
        credential_domain_id: CredentialDomainId::new(7),
        accepted_epoch: CredentialEpoch::new(4).expect("nonzero"),
        progression: DomainProgression::Apply,
    };
    let encoded =
        encode_node_execution_domain_receipt(&receipt).expect("an applied receipt encodes");
    match encoded.receipt.expect("a receipt body") {
        novarocks::node_execution_domain_receipt::Receipt::Credential(credential) => {
            assert_eq!(
                credential.credential_domain_id, 7,
                "the lease must be reported, not zero"
            );
            assert_eq!(credential.accepted_epoch, 4);
        }
        other => panic!("expected a credential receipt, got {other:?}"),
    }
}

#[test]
fn a_domain_version_may_skip_values_but_a_credential_epoch_may_not() {
    assert!(DomainVersion::new(9).is_ok());
    assert!(DomainVersion::new(0).is_err());
    assert!(CredentialEpoch::new(0).is_err());
    assert_eq!(
        CredentialEpoch::FIRST.next().expect("no overflow"),
        CredentialEpoch::new(2).expect("nonzero")
    );
    assert!(ExchangeEdgeId::new(0).is_err());
}

// -----------------------------------------------------------------------
// Acknowledgement bodies
//
// These close the direction the wire could not previously answer: the
// coordinator could send an operation and read its outcome, but could not
// read what the backend accepted. An applied create whose body cannot be
// decoded settles as a missing receipt, which reads to the scheduler as
// "installed nothing".
// -----------------------------------------------------------------------

#[test]
fn a_neutral_task_domain_encodes_back_to_what_it_was_decoded_from() {
    use novarocks_rpc_codec::domain::{decode_task_domain, encode_neutral_task_domain};

    // The coordinator holds its domains neutrally, behind a fingerprint. If
    // the encode direction could not project them back, the only way to
    // put one on the wire would be to rebuild it from the neutral fields
    // -- and the split payload has no neutral form at all, so that would
    // silently ship an empty assignment.
    let wire = novarocks::update_task_request::Update::SplitAssignment(
        novarocks_proto::connector_read::SplitAssignment {
            plan_node_id: 7,
            no_more_splits: true,
            splits: Vec::new(),
        },
    );
    let decoded = decode_task_domain(&wire, FieldPath::root("domain")).expect("a legal assignment");
    let reencoded = encode_neutral_task_domain(&decoded, FieldPath::root("domain"))
        .expect("a decoded domain re-encodes");
    assert_eq!(reencoded, wire, "the round trip changed the request");
}

#[test]
fn every_accepted_domain_receipt_survives_a_round_trip() {
    use novarocks_execution_types::task_execution::domain::{
        CredentialDomainId, DomainProgression, SplitSequence, SplitWatermark,
    };
    use novarocks_execution_types::task_execution::operation::{
        NodeExecutionDomainReceipt, PlanNodeSplitReceipt, TaskDomainReceipt,
    };
    use novarocks_rpc_codec::operation::{
        decode_node_execution_domain_receipt, decode_task_domain_receipt,
        encode_node_execution_domain_receipt, encode_task_domain_receipt,
    };

    let progressions = [
        DomainProgression::Apply,
        DomainProgression::Idempotent,
        DomainProgression::Older,
    ];
    for progression in progressions {
        let watermark =
            SplitWatermark::empty().apply_batch(SplitSequence::new(4).expect("nonzero"), true);
        let task_cases = vec![
            TaskDomainReceipt::SplitAssignment(PlanNodeSplitReceipt::new(
                PlanNodeId::new(7).unwrap(),
                watermark,
                false,
            )),
            TaskDomainReceipt::SplitAssignment(PlanNodeSplitReceipt::new(
                PlanNodeId::new(7).unwrap(),
                SplitWatermark::empty(),
                true,
            )),
            TaskDomainReceipt::TaskDynamicFilter {
                accepted_version: DomainVersion::new(9).unwrap(),
                progression,
            },
            TaskDomainReceipt::OpenExchangeEdges {
                opened: vec![
                    ExchangeEdgeId::new(1).unwrap(),
                    ExchangeEdgeId::new(4).unwrap(),
                ],
            },
        ];
        for case in task_cases {
            let encoded = encode_task_domain_receipt(&case).expect("an applied receipt encodes");
            let decoded =
                decode_task_domain_receipt(&encoded, FieldPath::root("receipt")).expect("decodes");
            assert_eq!(decoded, case, "a task domain receipt lost information");
        }

        let node_execution_cases = vec![
            NodeExecutionDomainReceipt::CatalogBinding {
                accepted_version: Some(DomainVersion::new(2).expect("nonzero")),
                progression,
            },
            NodeExecutionDomainReceipt::SharedDynamicFilter {
                accepted_version: None,
                progression,
            },
            NodeExecutionDomainReceipt::Credential {
                credential_domain_id: CredentialDomainId::new(7),
                accepted_epoch: CredentialEpoch::new(4).expect("nonzero"),
                progression,
            },
        ];
        for case in node_execution_cases {
            let encoded =
                encode_node_execution_domain_receipt(&case).expect("an applied receipt encodes");
            let decoded =
                decode_node_execution_domain_receipt(&encoded, FieldPath::root("receipt"))
                    .expect("decodes");
            assert_eq!(
                decoded, case,
                "a node execution domain receipt lost information"
            );
        }
    }

    let empty = novarocks::update_task_ack::Receipt::OpenExchangeEdges(
        novarocks::OpenExchangeEdgesReceipt {
            opened_edge_ids: vec![],
        },
    );
    assert!(decode_task_domain_receipt(&empty, FieldPath::root("receipt")).is_err());
}

#[test]
fn a_conflicting_domain_never_ships_inside_an_applied_acknowledgement() {
    use novarocks_execution_types::task_execution::domain::{DomainConflict, DomainProgression};
    use novarocks_execution_types::task_execution::operation::{
        NodeExecutionDomainReceipt, TaskDomainReceipt, UpdateTaskReceipt,
    };
    use novarocks_rpc_codec::operation::{
        encode_node_execution_domain_receipt, encode_task_domain_receipt, encode_update_task_ack,
    };

    // A conflicting domain refuses its whole operation, so no ack body can
    // represent one. The encoders must refuse rather than pick the nearest
    // representable neighbour, which would report a refusal as an apply.
    for conflict in [
        DomainConflict::SameTokenDifferentContent,
        DomainConflict::Gap,
        DomainConflict::AfterSeal,
        DomainConflict::UnknownMember,
        DomainConflict::NotMonotonic,
    ] {
        let task = TaskDomainReceipt::TaskDynamicFilter {
            accepted_version: DomainVersion::FIRST,
            progression: DomainProgression::Conflict(conflict),
        };
        assert!(
            encode_task_domain_receipt(&task).is_none(),
            "{conflict:?} must not encode as an accepted task domain"
        );
        let node_execution = NodeExecutionDomainReceipt::CatalogBinding {
            accepted_version: None,
            progression: DomainProgression::Conflict(conflict),
        };
        assert!(
            encode_node_execution_domain_receipt(&node_execution).is_none(),
            "{conflict:?} must not encode as an accepted node execution domain"
        );

        // And the refusal must propagate: an ack whose domain list cannot
        // be encoded must not ship a shortened list, which would read as
        // "that domain was never in the request".
        let process = backend();
        let task_identity = identity(1, 1, process);
        assert!(
            encode_update_task_ack(&UpdateTaskReceipt::new(task_identity, task)).is_none(),
            "an update acknowledgement must refuse an unrepresentable domain"
        );
    }
}

#[test]
fn an_acknowledgement_for_another_task_is_not_this_task_s_proof() {
    use novarocks_execution_types::task_execution::operation::{
        CreateTaskReceipt, NodeExecutionReceipt, UpdateTaskReceipt,
    };
    use novarocks_rpc_codec::operation::{
        decode_create_task_ack, decode_node_execution_ack, decode_update_task_ack,
        encode_create_task_ack, encode_node_execution_ack, encode_update_task_ack,
    };

    let process = backend();
    let mine = identity(1, 1, process);
    let theirs = identity(1, 2, process);

    let create =
        encode_create_task_ack(&CreateTaskReceipt::new(theirs, TaskStatus::created(theirs)));
    assert_eq!(
        decode_create_task_ack(&create, mine, FieldPath::root("ack"))
            .expect_err("a create acknowledgement for another task is refused")
            .kind(),
        &ProtocolErrorKind::InvalidValue
    );
    // The same body against its own task decodes, so the fence above is the
    // identity check and not a broken decoder.
    let decoded = decode_create_task_ack(&create, theirs, FieldPath::root("ack"))
        .expect("its own acknowledgement decodes");
    assert_eq!(decoded.identity(), theirs);
    assert_eq!(decoded.current_status().identity(), theirs);

    let update = encode_update_task_ack(&UpdateTaskReceipt::new(
        theirs,
        novarocks_execution_types::TaskDomainReceipt::OpenExchangeEdges {
            opened: vec![ExchangeEdgeId::new(1).unwrap()],
        },
    ))
    .expect("an applied update encodes");
    assert_eq!(
        decode_update_task_ack(&update, mine, FieldPath::root("ack"))
            .expect_err("an update acknowledgement for another task is refused")
            .kind(),
        &ProtocolErrorKind::InvalidValue
    );

    let my_node_execution = node_execution(process);
    let their_node_execution = node_execution(process);
    let ack = encode_node_execution_ack(&NodeExecutionReceipt::new(
        their_node_execution,
        NodeExecutionState::Active,
    ))
    .expect("an active receipt encodes");
    assert_eq!(
        decode_node_execution_ack(&ack, my_node_execution, FieldPath::root("ack"))
            .expect_err("a node execution acknowledgement for another node execution is refused")
            .kind(),
        &ProtocolErrorKind::InvalidValue
    );
    let receipt = decode_node_execution_ack(&ack, their_node_execution, FieldPath::root("ack"))
        .expect("its own acknowledgement decodes");
    assert_eq!(receipt.state(), NodeExecutionState::Active);
    assert!(
        receipt.termination_cause().is_none(),
        "an active node execution has no cause"
    );
}

#[test]
fn unsupported_task_failure_round_trips_category_and_both_phases() {
    use novarocks_execution_types::TaskFailurePhase;
    for (phase, installed) in [
        (TaskFailurePhase::Preparation, false),
        (TaskFailurePhase::Execution, true),
    ] {
        let failed = TaskStatus::try_new_with_installed(
            identity(2, 3, backend()),
            TaskStatusVersion::new(2).unwrap(),
            TaskState::Failed,
            Some(TerminationDetail::Failed(TaskFailure::new_in_phase(
                novarocks_execution_types::failure::FailureFact::new(
                    novarocks_execution_types::failure::FailureClass::Unsupported,
                    novarocks_execution_types::failure::FailureReason::new(
                        std::num::NonZeroU16::new(u16::MAX).unwrap(),
                        std::num::NonZeroU16::new(1).unwrap(),
                    ),
                ),
                SafeDetail::truncating("FULL OUTER hash join"),
                phase,
            ))),
            TaskOutputFacts::default(),
            installed,
        )
        .unwrap();
        let wire = encode_task_status(&failed);
        assert_eq!(
            decode_task_status(&wire, FieldPath::root("unsupported")).unwrap(),
            failed
        );
    }
}

#[test]
fn operation_domain_failure_round_trips_its_original_facts_without_an_ack() {
    use novarocks_execution_types::operation::{
        DomainFailureOutcome, OperationDomainFailure, OperationResult,
    };
    let fact = complete_canonical_fact();
    let operation = novarocks_execution_types::testkit::task_operation_id();
    for outcome in [
        DomainFailureOutcome::InvalidStateOrRequest,
        DomainFailureOutcome::ResourceExhausted,
        DomainFailureOutcome::DomainConflict,
    ] {
        let failure =
            OperationDomainFailure::new(fact, SafeDetail::new("producer-safe refusal").unwrap());
        let wire = novarocks_rpc_codec::operation::encode_receipt(
            operation,
            OperationResult::DomainFailure {
                outcome,
                failure: failure.clone(),
            },
        );
        let bytes = wire.encode_to_vec();
        let wire = novarocks::TaskOperationReceipt::decode(bytes.as_slice()).unwrap();
        let header = novarocks_rpc_codec::operation::decode_receipt_header(
            &wire,
            FieldPath::root("receipt"),
        )
        .unwrap();
        assert_eq!(header.operation_id(), operation);
        let OperationResult::DomainFailure {
            outcome: decoded,
            failure: carried,
        } = header.result()
        else {
            panic!("the original domain branch must survive")
        };
        assert_eq!(*decoded, outcome);
        assert_eq!(carried, &failure);
        assert_eq!(carried.fact(), fact);
    }
}
#[test]
fn operation_domain_failure_requires_facts_and_a_domain_refusal_outcome() {
    use novarocks_execution_types::operation::{
        DomainFailureOutcome, OperationDomainFailure, OperationResult,
    };
    let operation = novarocks_execution_types::testkit::task_operation_id();
    let valid = novarocks_rpc_codec::operation::encode_receipt(
        operation,
        OperationResult::DomainFailure {
            outcome: DomainFailureOutcome::InvalidStateOrRequest,
            failure: OperationDomainFailure::new(
                complete_canonical_fact(),
                SafeDetail::new("safe").unwrap(),
            ),
        },
    );
    for case in 0..7 {
        let mut wire = valid.clone();
        if case == 0 {
            wire.result = None;
        } else {
            let Some(novarocks::task_operation_receipt::Result::DomainFailure(domain)) =
                wire.result.as_mut()
            else {
                panic!("domain")
            };
            match case {
                1 => domain.failure = None,
                2 => domain.failure.as_mut().unwrap().fact = None,
                3 => domain.outcome = novarocks::TaskOperationOutcome::Accepted as i32,
                4 => domain.outcome = 20,
                5 => {
                    domain
                        .failure
                        .as_mut()
                        .unwrap()
                        .fact
                        .as_mut()
                        .unwrap()
                        .reason
                        .as_mut()
                        .unwrap()
                        .domain = 0
                }
                6 => domain.failure.as_mut().unwrap().safe_detail = "é".repeat(257),
                _ => unreachable!(),
            }
        }
        assert!(
            novarocks_rpc_codec::operation::decode_receipt_header(
                &wire,
                FieldPath::root("receipt")
            )
            .is_err(),
            "case {case}"
        );
    }
    // Normal protocol deferral has no failure and remains in its own branch.
    let wire = novarocks_rpc_codec::operation::encode_receipt(
        operation,
        OperationResult::Verdict {
            outcome: OperationOutcome::NotReady,
            detail: None,
            acknowledgement: None,
        },
    );
    let header =
        novarocks_rpc_codec::operation::decode_receipt_header(&wire, FieldPath::root("receipt"))
            .unwrap();
    assert!(matches!(
        header.result(),
        OperationResult::Verdict {
            outcome: OperationOutcome::NotReady,
            ..
        }
    ));
}

fn canonical_status(fact: novarocks_execution_types::failure::FailureFact) -> TaskStatus {
    TaskStatus::try_new_with_installed(
        identity(2, 3, backend()),
        TaskStatusVersion::new(2).unwrap(),
        TaskState::Failed,
        Some(TerminationDetail::Failed(TaskFailure::new_in_phase(
            fact,
            SafeDetail::new("producer redacted detail").unwrap(),
            novarocks_execution_types::TaskFailurePhase::Preparation,
        ))),
        TaskOutputFacts::default(),
        false,
    )
    .unwrap()
}
fn canonical_wire_failure(wire: &mut novarocks::TaskStatus) -> &mut novarocks::TaskFailure {
    let Some(novarocks::task_termination::Cause::Failed(failure)) =
        wire.termination.as_mut().unwrap().cause.as_mut()
    else {
        panic!("expected the authored failure");
    };
    failure
}
fn complete_canonical_fact() -> novarocks_execution_types::failure::FailureFact {
    use novarocks_execution_types::failure::*;
    let nonzero = |n| std::num::NonZeroU16::new(n).unwrap();
    FailureFact::new(
        FailureClass::Representation,
        FailureReason::new(nonzero(65534), nonzero(65535)),
    )
    .with_row_position(FailureRowPosition {
        selected_ordinal: 0,
        batch_row: u64::MAX,
    })
    .with_resource(ResourceFacts {
        request_scope: Some(ResourceScope::Driver),
        constraint_scope: Some(ResourceScope::Query),
        dimension: ResourceDimension::Bytes,
        requested: Some(0),
        required_growth: None,
        limit: Some(u64::MAX),
        live: Some(0),
        committed: None,
    })
    .with_representation(RepresentationFacts {
        boundary: RepresentationBoundary::SingleOutput,
        layout: RepresentationLayout {
            domain: nonzero(65535),
            code: nonzero(65534),
        },
        required: Some(0),
        extent_limit: Some(u64::MAX),
        representable_prefix: None,
    })
}
#[test]
fn canonical_failure_facts_survive_status_protobuf_bytes() {
    use novarocks_execution_types::failure::*;
    let full = complete_canonical_fact();
    let reason = full.reason();
    for fact in [
        full,
        FailureFact::new(FailureClass::Data, reason),
        FailureFact::new(FailureClass::Dependency, reason),
        FailureFact::new(FailureClass::Resource, reason),
        FailureFact::new(FailureClass::Invariant, reason),
        FailureFact::new(FailureClass::Unexpected, reason),
        FailureFact::new(FailureClass::Control, reason),
        FailureFact::new(FailureClass::Unsupported, reason),
        FailureFact::stop_observation(reason),
    ]
    .into_iter()
    .chain((1..=4).map(|code| {
        FailureFact::new(
            FailureClass::Dependency,
            FailureReason::new(
                domain::STORAGE_AUTHORITY,
                std::num::NonZeroU16::new(code).unwrap(),
            ),
        )
    })) {
        let status = canonical_status(fact);
        let wire = encode_task_status(&status);
        let bytes = wire.encode_to_vec();
        let decoded_wire = novarocks::TaskStatus::decode(bytes.as_slice()).unwrap();
        assert_eq!(
            decode_task_status(&decoded_wire, FieldPath::root("status")).unwrap(),
            status
        );
    }
    // Absent facts are distinct from actual zero, through the wire DTO too.
    let mut wire = encode_task_status(&canonical_status(full));
    let fact = canonical_wire_failure(&mut wire).fact.as_ref().unwrap();
    assert_eq!(fact.row_position.as_ref().unwrap().selected_ordinal, 0);
    let resource = fact.resource.as_ref().unwrap();
    assert_eq!(resource.requested, Some(0));
    assert_eq!(resource.required_growth, None);
    assert_eq!(resource.live, Some(0));
    assert_eq!(resource.committed, None);
    let representation = fact.representation.as_ref().unwrap();
    assert_eq!(representation.required, Some(0));
    assert_eq!(representation.representable_prefix, None);
}
#[test]
fn canonical_failure_wire_rejects_missing_unknown_and_out_of_range_facts() {
    let status = canonical_status(complete_canonical_fact());
    // Each corruption goes through the real status ingress, independently.
    type FailureMutation = (
        fn(&mut novarocks::TaskFailure),
        ProtocolErrorKind,
        &'static str,
    );
    let mutations: &[FailureMutation] = &[
        (
            |f| f.fact = None,
            ProtocolErrorKind::MissingField,
            "status.termination.failed.fact",
        ),
        (
            |f| f.fact.as_mut().unwrap().class = 0,
            ProtocolErrorKind::InvalidEnum,
            "status.termination.failed.fact.class",
        ),
        (
            |f| f.fact.as_mut().unwrap().class = 999,
            ProtocolErrorKind::InvalidEnum,
            "status.termination.failed.fact.class",
        ),
        (
            |f| f.fact.as_mut().unwrap().evidence = 0,
            ProtocolErrorKind::InvalidEnum,
            "status.termination.failed.fact.evidence",
        ),
        (
            |f| f.fact.as_mut().unwrap().evidence = 999,
            ProtocolErrorKind::InvalidEnum,
            "status.termination.failed.fact.evidence",
        ),
        (
            |f| {
                f.fact.as_mut().unwrap().evidence =
                    novarocks::FailureEvidence::StopObservation as i32
            },
            ProtocolErrorKind::InconsistentFields,
            "status.termination.failed.fact.class",
        ),
        (
            |f| f.fact.as_mut().unwrap().reason = None,
            ProtocolErrorKind::MissingField,
            "status.termination.failed.fact.reason",
        ),
        (
            |f| f.fact.as_mut().unwrap().reason.as_mut().unwrap().domain = 0,
            ProtocolErrorKind::OutOfRange,
            "status.termination.failed.fact.reason.domain",
        ),
        (
            |f| f.fact.as_mut().unwrap().reason.as_mut().unwrap().code = 0,
            ProtocolErrorKind::OutOfRange,
            "status.termination.failed.fact.reason.code",
        ),
        (
            |f| f.fact.as_mut().unwrap().reason.as_mut().unwrap().domain = 65536,
            ProtocolErrorKind::OutOfRange,
            "status.termination.failed.fact.reason.domain",
        ),
        (
            |f| f.fact.as_mut().unwrap().reason.as_mut().unwrap().code = u32::MAX,
            ProtocolErrorKind::OutOfRange,
            "status.termination.failed.fact.reason.code",
        ),
        (
            |f| {
                f.fact
                    .as_mut()
                    .unwrap()
                    .resource
                    .as_mut()
                    .unwrap()
                    .request_scope = Some(0)
            },
            ProtocolErrorKind::InvalidEnum,
            "status.termination.failed.fact.resource.request_scope",
        ),
        (
            |f| {
                f.fact
                    .as_mut()
                    .unwrap()
                    .resource
                    .as_mut()
                    .unwrap()
                    .constraint_scope = Some(999)
            },
            ProtocolErrorKind::InvalidEnum,
            "status.termination.failed.fact.resource.constraint_scope",
        ),
        (
            |f| {
                f.fact
                    .as_mut()
                    .unwrap()
                    .resource
                    .as_mut()
                    .unwrap()
                    .dimension = 0
            },
            ProtocolErrorKind::InvalidEnum,
            "status.termination.failed.fact.resource.dimension",
        ),
        (
            |f| {
                f.fact
                    .as_mut()
                    .unwrap()
                    .resource
                    .as_mut()
                    .unwrap()
                    .dimension = 999
            },
            ProtocolErrorKind::InvalidEnum,
            "status.termination.failed.fact.resource.dimension",
        ),
        (
            |f| {
                f.fact
                    .as_mut()
                    .unwrap()
                    .representation
                    .as_mut()
                    .unwrap()
                    .boundary = 0
            },
            ProtocolErrorKind::InvalidEnum,
            "status.termination.failed.fact.representation.boundary",
        ),
        (
            |f| {
                f.fact
                    .as_mut()
                    .unwrap()
                    .representation
                    .as_mut()
                    .unwrap()
                    .boundary = 999
            },
            ProtocolErrorKind::InvalidEnum,
            "status.termination.failed.fact.representation.boundary",
        ),
        (
            |f| {
                f.fact
                    .as_mut()
                    .unwrap()
                    .representation
                    .as_mut()
                    .unwrap()
                    .layout = None
            },
            ProtocolErrorKind::MissingField,
            "status.termination.failed.fact.representation.layout",
        ),
        (
            |f| {
                f.fact
                    .as_mut()
                    .unwrap()
                    .representation
                    .as_mut()
                    .unwrap()
                    .layout
                    .as_mut()
                    .unwrap()
                    .domain = 0
            },
            ProtocolErrorKind::OutOfRange,
            "status.termination.failed.fact.representation.layout.domain",
        ),
        (
            |f| {
                f.fact
                    .as_mut()
                    .unwrap()
                    .representation
                    .as_mut()
                    .unwrap()
                    .layout
                    .as_mut()
                    .unwrap()
                    .code = 0
            },
            ProtocolErrorKind::OutOfRange,
            "status.termination.failed.fact.representation.layout.code",
        ),
        (
            |f| {
                f.fact
                    .as_mut()
                    .unwrap()
                    .representation
                    .as_mut()
                    .unwrap()
                    .layout
                    .as_mut()
                    .unwrap()
                    .domain = 65536
            },
            ProtocolErrorKind::OutOfRange,
            "status.termination.failed.fact.representation.layout.domain",
        ),
        (
            |f| {
                f.fact
                    .as_mut()
                    .unwrap()
                    .representation
                    .as_mut()
                    .unwrap()
                    .layout
                    .as_mut()
                    .unwrap()
                    .code = u32::MAX
            },
            ProtocolErrorKind::OutOfRange,
            "status.termination.failed.fact.representation.layout.code",
        ),
        (
            |f| f.safe_detail = "é".repeat(257),
            ProtocolErrorKind::OutOfRange,
            "status.termination.failed.safe_detail",
        ),
    ];
    for (case, (mutate, kind, path)) in mutations.iter().enumerate() {
        let mut wire = encode_task_status(&status);
        mutate(canonical_wire_failure(&mut wire));
        let error = decode_task_status(&wire, FieldPath::root("status")).unwrap_err();
        assert_eq!(error.kind(), kind, "corruption {case}");
        assert_eq!(error.path().to_string(), *path, "corruption {case}");
    }
    // The exact UTF-8 limit is accepted; truncation is never delegated to ingress.
    let mut wire = encode_task_status(&status);
    canonical_wire_failure(&mut wire).safe_detail = "é".repeat(256);
    let decoded = decode_task_status(&wire, FieldPath::root("status")).unwrap();
    let Some(TerminationDetail::Failed(failure)) = decoded.termination() else {
        panic!("failure")
    };
    assert_eq!(failure.detail().as_str(), "é".repeat(256));
}

#[test]
fn canonical_failure_wire_preserves_all_scopes_dimensions_and_boundaries() {
    use novarocks_execution_types::failure::*;
    for scope in [
        None,
        Some(ResourceScope::Request),
        Some(ResourceScope::Operator),
        Some(ResourceScope::Driver),
        Some(ResourceScope::Task),
        Some(ResourceScope::Query),
        Some(ResourceScope::Process),
    ] {
        for dimension in [
            ResourceDimension::Bytes,
            ResourceDimension::Items,
            ResourceDimension::Positions,
        ] {
            for boundary in [
                RepresentationBoundary::MinimumUnit,
                RepresentationBoundary::SingleOutput,
            ] {
                let mut resource = complete_canonical_fact().resource().unwrap();
                resource.request_scope = scope;
                resource.constraint_scope = scope;
                resource.dimension = dimension;
                let mut representation = complete_canonical_fact().representation().unwrap();
                representation.boundary = boundary;
                representation.representable_prefix = Some(0);
                let fact = complete_canonical_fact()
                    .with_resource(resource)
                    .with_representation(representation);
                let status = canonical_status(fact);
                assert_eq!(
                    decode_task_status(&encode_task_status(&status), FieldPath::root("status"))
                        .unwrap(),
                    status
                );
            }
        }
    }
}

#[test]
fn installed_history_and_preparation_failure_phase_are_required_wire_facts() {
    let task = identity(2, 3, backend());
    let accepted = TaskStatus::created(task);
    let mut wire = encode_task_status(&accepted);
    wire.installed = None;
    assert!(decode_task_status(&wire, FieldPath::root("missing_installed")).is_err());
    let failed = TaskStatus::try_new_with_installed(
        task,
        TaskStatusVersion::new(2).unwrap(),
        TaskState::Failed,
        Some(TerminationDetail::Failed(TaskFailure::new_in_phase(
            novarocks_execution_types::failure::FailureFact::new(
                novarocks_execution_types::failure::FailureClass::Invariant,
                novarocks_execution_types::failure::FailureReason::new(
                    std::num::NonZeroU16::new(u16::MAX).unwrap(),
                    std::num::NonZeroU16::new(3).unwrap(),
                ),
            ),
            SafeDetail::truncating("invalid preparation"),
            novarocks_execution_types::TaskFailurePhase::Preparation,
        ))),
        TaskOutputFacts::default(),
        false,
    )
    .unwrap();
    let mut wire = encode_task_status(&failed);
    assert_eq!(
        decode_task_status(&wire, FieldPath::root("failed")).unwrap(),
        failed
    );
    let Some(novarocks::task_termination::Cause::Failed(failure)) =
        wire.termination.as_mut().unwrap().cause.as_mut()
    else {
        panic!("expected failure")
    };
    failure.phase = 0;
    assert!(decode_task_status(&wire, FieldPath::root("missing_phase")).is_err());
    let Some(novarocks::task_termination::Cause::Failed(failure)) =
        wire.termination.as_mut().unwrap().cause.as_mut()
    else {
        panic!("expected failure")
    };
    failure.phase = 99;
    assert!(decode_task_status(&wire, FieldPath::root("unknown_phase")).is_err());
    wire.installed = Some(true);
    let Some(novarocks::task_termination::Cause::Failed(failure)) =
        wire.termination.as_mut().unwrap().cause.as_mut()
    else {
        panic!("expected failure")
    };
    failure.phase = novarocks::TaskFailurePhase::Preparation as i32;
    assert!(decode_task_status(&wire, FieldPath::root("inconsistent_history")).is_err());
}

#[test]
fn a_terminated_node_execution_reports_why_rather_than_dropping_it() {
    use novarocks_execution_types::task_execution::operation::NodeExecutionReceipt;
    use novarocks_rpc_codec::operation::{decode_node_execution_ack, encode_node_execution_ack};

    // The cause is the only statement of why a node execution the coordinator still
    // believed in is gone. Validating and discarding it would leave the
    // coordinator with a terminal state and no reason.
    let process = backend();
    let node_execution_ref = node_execution(process);
    let ack = encode_node_execution_ack(
        &NodeExecutionReceipt::new(node_execution_ref, NodeExecutionState::TerminalRetained)
            .with_termination_cause(Some(AbortCause::Abandoned)),
    )
    .expect("a terminally retained receipt encodes");
    let receipt = decode_node_execution_ack(&ack, node_execution_ref, FieldPath::root("ack"))
        .expect("decodes");
    assert_eq!(receipt.state(), NodeExecutionState::TerminalRetained);
    assert_eq!(receipt.termination_cause(), Some(AbortCause::Abandoned));

    let sealed = novarocks_rpc_codec::lifecycle::terminal::QueryTerminalProfileContributionTelemetry::parse(
        novarocks::QueryTerminalProfileContributionTelemetry {
            telemetry: Some(
                novarocks::query_terminal_profile_contribution_telemetry::Telemetry::Available(
                    novarocks::QueryTerminalProfileContributionV1 {
                        version: novarocks_rpc_codec::lifecycle::terminal::QUERY_TERMINAL_PROFILE_CONTRIBUTION_VERSION_V1,
                        channels: vec![novarocks::QueryTerminalRuntimeFilterChannelV1 {
                            channel_binding_id: 1,
                            channel_id: 7,
                            install_state:
                                novarocks::QueryTerminalRuntimeFilterChannelInstallStateV1::Installed
                                    as i32,
                            terminal_state:
                                novarocks::QueryTerminalRuntimeFilterChannelTerminalStateV1::Completed
                                    as i32,
                            latest_published_logical_version: Some(3),
                            published_count: 1,
                            completed_count: 1,
                            unavailable_count: 0,
                            cancelled_count: 0,
                        }],
                        ..Default::default()
                    },
                ),
            ),
        },
    )
    .expect("the sealed contribution satisfies the terminal contract");
    use novarocks_rpc_codec::operation::{
        decode_final_node_execution_info, encode_final_node_execution_info,
    };
    let mut carried = encode_final_node_execution_info(node_execution_ref, Ok(&sealed));
    let bytes = carried.encode_to_vec();
    let check = novarocks_rpc_codec::resource_preflight::check_final_node_execution_reply;
    assert!(check(&bytes, bytes.len() - 1).is_err());
    check(&bytes, bytes.len()).unwrap();
    let decode = |wire: &novarocks::GetFinalNodeExecutionInfoResponse| {
        decode_final_node_execution_info(wire, node_execution_ref, FieldPath::root("reply"))
    };
    assert_eq!(
        decode(&novarocks::GetFinalNodeExecutionInfoResponse::decode(&*bytes).unwrap())
            .unwrap()
            .unwrap(),
        sealed
    );
    assert!(
        decode_final_node_execution_info(
            &carried,
            node_execution(backend()),
            FieldPath::root("reply")
        )
        .is_err()
    );
    carried.result = Some(
        novarocks::get_final_node_execution_info_response::Result::RuntimeFilter(Default::default()),
    );
    assert!(decode(&carried).is_err());
}

#[test]
fn both_apply_encoders_include_the_decoding_limit_at_varint_boundaries() {
    use novarocks_rpc_codec::operation::wire_size::{apply_response_limit_size, batch_item};
    use std::num::NonZeroU64;
    let budget = TransportBudget::DEFAULT;
    let process = backend();
    let ordinary = novarocks::TaskOperation {
        envelope: Some(envelope(OperationKind::CreateTask).1),
        operation: Some(novarocks::task_operation::Operation::CreateTask(
            create_request(process, node_execution(process)),
        )),
    };
    let control =
        encode_release_node_execution(novarocks_execution_types::ReleaseNodeExecution::new(
            envelope(OperationKind::ReleaseNodeExecution).0,
            node_execution(process),
            novarocks_execution_types::testkit::protocol_retention(),
        ));
    let path = FieldPath::root("request");
    assert!(decode_apply_response_limit(0, path.clone()).is_err());
    assert!(decode_apply_response_limit(u32::MAX as u64 + 1, path.clone()).is_err());
    for size in [1, 127, 128, 16_384, u32::MAX as u64] {
        let limit = NonZeroU64::new(size).unwrap();
        let data =
            encode_operation_batch_with_response_limit(vec![ordinary.clone(); 33], budget, limit)
                .unwrap();
        let ctl = encode_control_operation_batch_with_response_limit(
            vec![control_operation(control.clone()).unwrap(); 33],
            budget,
            limit,
        )
        .unwrap();
        let bytes = data.encode_to_vec();
        let data = novarocks::ApplyTaskOperationsRequest::decode(bytes.as_slice()).unwrap();
        assert_eq!(
            decode_apply_response_limit(data.response_max_bytes, path.clone()).unwrap(),
            limit
        );
        assert_eq!(
            bytes.len(),
            apply_response_limit_size(limit) + 33 * batch_item(ordinary.encoded_len()).unwrap()
        );
        let bytes = ctl.encode_to_vec();
        let ctl = novarocks::ApplyTaskControlOperationsRequest::decode(bytes.as_slice()).unwrap();
        assert_eq!(
            decode_apply_response_limit(ctl.response_max_bytes, path.clone()).unwrap(),
            limit
        );
        assert_eq!(
            bytes.len(),
            apply_response_limit_size(limit)
                + 33 * batch_item(ctl.operations[0].encoded_len()).unwrap()
        );
    }
}
#[test]
fn shared_and_item_receipts_are_correlated_separately() {
    let id = || novarocks_execution_types::testkit::task_operation_id();
    let (header, a, b) = (id(), id(), id());
    let mut response = novarocks::ApplyTaskOperationsResponse {
        header_receipt: Some(encode_reply_capacity_refusal(header)),
        receipts: vec![
            encode_reply_capacity_refusal(a),
            encode_reply_capacity_refusal(b),
        ],
    };
    let check = |response: &novarocks::ApplyTaskOperationsResponse, header, items: &[_]| {
        decode_receipt_batch(response, items, header, FieldPath::root("response"))
    };
    let decode = novarocks_rpc_codec::resource_preflight::OperationReplyDecodePlan::for_response;
    let bytes = response.encode_to_vec();
    decode(3, bytes.len()).unwrap().check(&bytes).unwrap();
    assert!(decode(2, bytes.len()).unwrap().check(&bytes).is_err());
    check(&response, Some(header), &[a, b]).unwrap();
    assert!(check(&response, None, &[a, b]).is_err());
    assert!(check(&response, Some(a), &[a, b]).is_err());
    response.receipts[1] = encode_reply_capacity_refusal(header);
    assert!(check(&response, Some(header), &[a, header]).is_err());
    response.receipts.clear();
    check(&response, Some(header), &[]).unwrap();
    response.header_receipt = None;
    assert!(check(&response, Some(header), &[]).is_err());
}

#[test]
fn a_diagnostic_read_preserves_its_remaining_wait_and_reply_limit() {
    let read = FinalNodeExecutionRead {
        node_execution: node_execution(backend()),
        max_wait: novarocks_execution_types::MaxWait::new(Duration::from_millis(23)).unwrap(),
        response_max_bytes: std::num::NonZeroU64::new(127).unwrap(),
    };
    let mut wire = encode_final_node_execution_read(read);
    let decode = |request: &novarocks::GetFinalNodeExecutionInfoRequest| {
        decode_final_node_execution_read(request, FieldPath::root("request"))
    };
    assert_eq!(decode(&wire).unwrap(), read);
    wire.max_wait_millis = 0;
    assert!(decode(&wire).is_err());
    wire.max_wait_millis = 23;
    wire.response_max_bytes = 0;
    assert!(decode(&wire).is_err());
    let reply =
        encode_final_node_execution_info(read.node_execution, Err(OperationOutcome::NotReady));
    assert_eq!(
        decode_final_node_execution_info(&reply, read.node_execution, FieldPath::root("reply"))
            .unwrap(),
        Err(OperationOutcome::NotReady)
    );
    let bad =
        encode_final_node_execution_info(read.node_execution, Err(OperationOutcome::Accepted));
    assert!(
        decode_final_node_execution_info(&bad, read.node_execution, FieldPath::root("reply"))
            .is_err()
    );
}

#[test]
fn the_priced_create_length_is_the_encoded_operation_length() {
    use novarocks_execution_types::task_execution::{
        creation::FrozenBytes,
        operation::{OperationEnvelope, OperationKind},
    };
    use novarocks_rpc_codec::creation::{
        create_task_operation_encoded_len, default_create_task_operation_encoded_len,
    };
    use novarocks_rpc_codec::operation::encode_create_task;
    use prost::{Message, bytes::Bytes};
    let envelope = OperationEnvelope::with_default_wait(
        novarocks_execution_types::testkit::task_operation_id(),
        OperationKind::CreateTask,
    );
    for (fragment, metadata) in [(0, 0), (1, 1), (127, 128), (16_384, 3), (70_000, 200_000)] {
        let fragment_package = FrozenBytes::freeze(Bytes::from(vec![7_u8; fragment]));
        let deployment = FrozenBytes::freeze(Bytes::from(vec![9_u8; metadata]));
        let operation = encode_create_task(envelope, &fragment_package, &deployment);
        assert_eq!(
            create_task_operation_encoded_len(envelope, fragment, metadata),
            operation.encoded_len(),
            "fragment {fragment} metadata {metadata}"
        );
        assert_eq!(
            default_create_task_operation_encoded_len(fragment, metadata),
            operation.encoded_len(),
        );
    }
}

#[test]
fn every_closing_operation_requires_its_protocol_retention() {
    use novarocks_execution_types::{
        AbortCause, AbortNodeExecution, ProtocolRetention, ReleaseNodeExecution,
    };
    use novarocks_proto::novarocks::task_operation::Operation;
    use novarocks_rpc_codec::operation::{
        encode_abort_node_execution, encode_release_node_execution,
    };
    let retention = ProtocolRetention::new(Duration::from_millis(75_001)).unwrap();
    let id = novarocks_execution_types::testkit::task_operation_id;
    let node = node_execution(backend());
    let abort = encode_abort_node_execution(AbortNodeExecution::new(
        id(),
        node,
        AbortCause::QueryFailed,
        retention,
    ));
    let release = encode_release_node_execution(ReleaseNodeExecution::new(id(), node, retention));
    for (mut operation, millis) in [(abort, Some(75_001)), (release, Some(75_001))]
        .into_iter()
        .flat_map(|(operation, millis)| {
            [millis, None, Some(0)].map(|millis| (operation.clone(), millis))
        })
    {
        let field = match operation.operation.as_mut().unwrap() {
            Operation::AbortNodeExecution(request) => &mut request.protocol_retention_millis,
            Operation::ReleaseNodeExecution(request) => &mut request.protocol_retention_millis,
            _ => unreachable!(),
        };
        assert_eq!(*field, Some(75_001));
        *field = millis;
        let decoded = decode_operation_batch(
            &novarocks::ApplyTaskOperationsRequest {
                creation_header: None,
                operations: vec![operation],
                response_max_bytes: 4096,
            },
            TransportBudget::DEFAULT,
            FieldPath::root("apply"),
            std::time::Instant::now(),
        );
        assert_eq!(decoded.is_ok(), millis.is_some_and(|millis| millis != 0));
    }
}

fn widest_times() -> novarocks_execution_types::OperatorTimes {
    let nanos = Duration::from_nanos(u64::MAX);
    let time = novarocks_execution_types::OperatorTime {
        cpu: nanos,
        wall: nanos,
    };
    novarocks_execution_types::OperatorTimes {
        add_input: time,
        get_output: time,
        finish: time,
        blocked: nanos,
    }
}
