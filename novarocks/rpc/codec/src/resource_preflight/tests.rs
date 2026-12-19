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
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Small, allocation-free resource checks before prost builds task objects.
// Exercises private pre-decode resource accounting across merged fields.
use super::*;
use novarocks_proto::novarocks;
use prost::Message;

#[test]
fn creation_decodes_wide_frozen_topology_and_exact_assignment() {
    use crate::creation::take_task_assignment;
    use crate::descriptor::encode_task_descriptor;
    use crate::identity::{encode_node_execution_ref, encode_task_identity};
    use crate::operation::{DecodedOperation, decode_operation, encode_create_task};
    use crate::{FieldPath, ProtocolError, ProtocolErrorKind};
    use novarocks_execution_types::{AttemptId, QueryExecutionId, QueryId, StageId, TaskId};
    use novarocks_execution_types::{
        FrozenBytes, NodeExecutionRef, OperationEnvelope, OperationKind, TaskIdentity,
    };
    use novarocks_proto::common;

    let execution =
        QueryExecutionId::new(QueryId::new(11, 12), AttemptId::new(3).unwrap()).unwrap();
    let process = novarocks_cluster_types::testkit::worker_process_id();
    let node_execution = NodeExecutionRef::new(
        execution,
        novarocks_cluster_types::testkit::coordinator_process_id(),
        process,
    );
    let identity = |stage, task| {
        TaskIdentity::new(
            execution,
            StageId::new(stage).unwrap(),
            TaskId::new(task).unwrap(),
            process,
        )
    };
    let unique = |hi, lo| common::UniqueId { hi, lo };
    let destinations = |node, count| {
        (1..=count)
            .map(|id| novarocks::TaskExchangeDestination {
                task: Some(encode_task_identity(identity(3, id))),
                task_key: Some(unique(3, i64::from(id))),
                endpoint: Some(novarocks::QueryControlEndpoint {
                    host: "127.0.0.1".to_owned(),
                    port: 9060,
                }),
                destination_node_id: node,
            })
            .collect()
    };
    let source = |ordinal| novarocks::TaskExchangeSource {
        task: Some(encode_task_identity(identity(1, ordinal + 1))),
        task_key: Some(unique(1, i64::from(ordinal + 1))),
        sender_ordinal: ordinal,
    };
    let topology = novarocks::TaskExchangeTopology {
        outbound: (1..=257)
            .map(|edge_id| novarocks::TaskExchangeEdge {
                edge_id,
                destination_node_id: 20,
                partitioning: novarocks::ExchangePartitioning::Hash as i32,
                destinations: destinations(20, if edge_id == 1 { 4_097 } else { 1 }),
                sender_ordinal: 0,
                sender_count: 1,
            })
            .collect(),
        inbound: (30..287)
            .map(|destination_node_id| {
                let mut node = novarocks::TaskExchangeInbound {
                    destination_node_id,
                    delivery: novarocks::ExchangeDeliveryRequirement::MustDrain as i32,
                    sources: vec![source(0)],
                    position_shard_source_dops: None,
                };
                if destination_node_id == 30 {
                    // Carrier order need not match sender ordinal order.
                    node.sources = (0..4_097).rev().map(source).collect();
                    node.position_shard_source_dops =
                        Some(novarocks::TaskPositionShardSourceDops {
                            sender_dops: (1..=4_097).map(|n| n % 4 + 1).collect(),
                        });
                }
                node
            })
            .collect(),
    };
    let descriptor = novarocks::TaskDescriptor {
        split_plan_nodes: (0..1_025).collect(),
        topology: Some(topology),
        identity: Some(encode_task_identity(identity(2, 3))),
        task_key: Some(unique(7, 8)),
        pipeline_dop: 4,
        catalog_handles: None,
    };
    let assignment = novarocks::TaskAssignment {
        sink_edge_ids: (1..=257).rev().collect(),
        initial_scan_ranges: (0..1_025)
            .map(|plan_node_id| novarocks::TaskScanRanges {
                plan_node_id,
                ..Default::default()
            })
            .collect(),
        instance_ordinal: 0,
    };
    let fragment = FrozenBytes::freeze_encoded(
        novarocks::FrozenFragment {
            package: prost::bytes::Bytes::from_static(b"opaque fragment package"),
        }
        .encode_to_vec(),
    );
    let decode = |descriptor, assignment| -> Result<_, ProtocolError> {
        let metadata = FrozenBytes::freeze_encoded(
            novarocks::CreationMetadata {
                node_execution: Some(encode_node_execution_ref(node_execution)),
                descriptor: Some(descriptor),
                initial_domains: Vec::new(),
                assignment: Some(assignment),
            }
            .encode_to_vec(),
        );
        let operation = encode_create_task(
            OperationEnvelope::with_default_wait(
                novarocks_execution_types::testkit::task_operation_id(),
                OperationKind::CreateTask,
            ),
            &fragment,
            &metadata,
        );
        match decode_operation(&operation, FieldPath::root("operation"))? {
            DecodedOperation::CreateTask(create) => Ok(create),
            other => panic!("expected a create, got {other:?}"),
        }
    };

    let accepted = decode(descriptor.clone(), assignment.clone()).unwrap();
    assert_eq!(encode_task_descriptor(accepted.descriptor()), descriptor);
    let (_, input) = accepted.into_parts();
    let (_, content) = input.into_parts();
    assert_eq!(
        take_task_assignment(content).unwrap().into_wire().unwrap(),
        assignment
    );

    let mut wrong_sink = assignment.clone();
    wrong_sink.sink_edge_ids[0] = 258;
    assert_eq!(
        decode(descriptor.clone(), wrong_sink).err().unwrap().kind(),
        &ProtocolErrorKind::InconsistentFields
    );
    let mut duplicate_sink = assignment.clone();
    duplicate_sink.sink_edge_ids[0] = 256;
    assert_eq!(
        decode(descriptor.clone(), duplicate_sink)
            .err()
            .unwrap()
            .kind(),
        &ProtocolErrorKind::DuplicateField
    );
    let mut duplicate_scan = assignment.clone();
    duplicate_scan.initial_scan_ranges[1_024].plan_node_id = 1_023;
    assert_eq!(
        decode(descriptor.clone(), duplicate_scan)
            .err()
            .unwrap()
            .kind(),
        &ProtocolErrorKind::DuplicateField
    );
    let mut wrong_roster = descriptor;
    wrong_roster.topology.as_mut().unwrap().inbound[0]
        .position_shard_source_dops
        .as_mut()
        .unwrap()
        .sender_dops
        .pop();
    assert_eq!(
        decode(wrong_roster, assignment).err().unwrap().kind(),
        &ProtocolErrorKind::InconsistentFields
    );
}

#[test]
fn catalog_metadata_bounds_decoded_allocations_across_merged_descriptors() {
    let mut empty_handle = Vec::new();
    write_bytes_field(&mut empty_handle, 1, &[]);
    let per_object = 2
        * (std::mem::size_of::<novarocks_proto::catalog::CatalogHandle>()
            + std::mem::size_of::<CatalogHandle>())
        + 2 * std::mem::size_of::<usize>();
    let count = RPC_GRPC_DECODED_MESSAGE_MAX_BYTES / per_object / 2 + 1;
    let mut handles = Vec::new();
    for _ in 0..count {
        handles.extend_from_slice(&empty_handle);
    }
    let mut descriptor = Vec::new();
    write_bytes_field(&mut descriptor, 7, &handles);
    let mut metadata = Vec::new();
    write_bytes_field(&mut metadata, 2, &descriptor);
    assert!(check_creation_metadata(&metadata).is_ok());
    write_bytes_field(&mut metadata, 2, &descriptor);
    assert_eq!(
        check_creation_metadata(&metadata).unwrap_err().to_string(),
        "catalog metadata exceeds decode capacity"
    );
}

#[test]
fn managed_catalog_domains_share_the_decode_budget_across_batch_items() {
    let mut development = Vec::new();
    let count = RPC_GRPC_DECODED_MESSAGE_MAX_BYTES
        / (4 * std::mem::size_of::<novarocks_proto::catalog::DevelopmentCatalogDefinition>())
        / 2
        + 1;
    for _ in 0..count {
        write_bytes_field(&mut development, 2, &[]);
    }
    let wrap = |number, body: &[u8]| {
        let mut encoded = Vec::new();
        write_bytes_field(&mut encoded, number, body);
        encoded
    };
    let assignment = wrap(2, &development);
    let header = wrap(3, &wrap(9, &assignment));
    let advance = wrap(
        1,
        &wrap(4, &wrap(2, &wrap(2, &wrap(1, &wrap(3, &assignment))))),
    );
    assert!(check_operation_batch(&header).is_ok());
    assert!(check_operation_batch(&advance).is_ok());
    let batch = [header, advance].concat();
    assert_eq!(
        check_operation_batch(&batch).unwrap_err().to_string(),
        "catalog metadata exceeds decode capacity"
    );
}

#[test]
fn a_retired_instance_parameter_field_is_no_longer_a_creation_carrier() {
    // Field 3 is reserved and is not walked. Prost remains the sole
    // interpreter of unknown fields.
    let mut metadata = Vec::new();
    write_bytes_field(&mut metadata, 3, &[0x5a, 0x00]);
    assert!(check_creation_metadata(&metadata).is_ok());
}

#[test]
fn subscription_preflight_rejects_retired_and_duplicate_fields() {
    for field in [2, 3, 5, 6, 7] {
        let mut raw = Vec::new();
        write_bytes_field(&mut raw, field, &[]);
        assert_eq!(
            check_status_subscription(&raw).unwrap_err().to_string(),
            "status subscription contains an unexpected field"
        );
    }
    let mut identity = Vec::new();
    write_bytes_field(&mut identity, 1, &[]);
    assert!(check_status_subscription(&identity).is_ok());
    write_bytes_field(&mut identity, 1, &[]);
    assert_eq!(
        check_status_subscription(&identity)
            .unwrap_err()
            .to_string(),
        "status subscription repeats a field"
    );
    let oversized = vec![0; MAX_STATUS_SUBSCRIPTION_BYTES + 1];
    assert_eq!(
        check_status_subscription(&oversized)
            .unwrap_err()
            .to_string(),
        "status subscription exceeds fixed envelope"
    );
}

#[test]
fn nested_domain_limits_are_checked_before_prost_expansion() {
    let mut open = Vec::new();
    write_bytes_field(&mut open, 2, &vec![0; MAX_OPEN_EDGES + 1]);
    let mut domain = Vec::new();
    write_bytes_field(&mut domain, 3, &open);
    let mut metadata = Vec::new();
    write_bytes_field(&mut metadata, 4, &domain);
    assert_eq!(
        check_creation_metadata(&metadata).unwrap_err().to_string(),
        "open exchange domain exceeds 256 edges"
    );

    let mut credential = Vec::new();
    for _ in 0..=crate::domain::MAX_CREDENTIAL_DESCRIPTORS {
        write_bytes_field(&mut credential, 3, &[]);
    }
    let mut header = Vec::new();
    write_bytes_field(&mut header, 4, &credential);

    let mut batch = Vec::new();
    write_bytes_field(&mut batch, 3, &header);
    assert_eq!(
        check_operation_batch(&batch).unwrap_err().to_string(),
        "query credential domain exceeds 64 descriptors"
    );

    let mut query_domain = Vec::new();
    write_bytes_field(&mut query_domain, 3, &credential);
    let mut advance = Vec::new();
    write_bytes_field(&mut advance, 2, &query_domain);
    let mut update = Vec::new();
    write_bytes_field(&mut update, 2, &advance);
    let mut operation = Vec::new();
    write_bytes_field(&mut operation, 4, &update);
    let mut batch = Vec::new();
    write_bytes_field(&mut batch, 1, &operation);
    assert_eq!(
        check_operation_batch(&batch).unwrap_err().to_string(),
        "query credential domain exceeds 64 descriptors"
    );
}

#[test]
fn unknown_field_and_noncanonical_varint_follow_prost() {
    // An unknown length-delimited field and a noncanonical one-byte value
    // are legal protobuf shapes. The scanner must not enforce canonicality.
    let raw = [0x98, 0x06, 0x80, 0x00, 0xa2, 0x06, 0x01, 0xff];
    assert!(check_operation_batch(&raw).is_ok());
    assert!(novarocks::ApplyTaskOperationsRequest::decode(raw.as_slice()).is_ok());
    assert!(check_operation_batch(&[0x0a, 0x80]).is_ok());
    assert!(novarocks::ApplyTaskOperationsRequest::decode(&[0x0a, 0x80][..]).is_err());
}

fn write_bytes_field(destination: &mut Vec<u8>, number: u32, bytes: &[u8]) {
    encode_varint(destination, u64::from(number << 3 | 2));
    encode_varint(destination, bytes.len() as u64);
    destination.extend_from_slice(bytes);
}

fn encode_varint(destination: &mut Vec<u8>, mut value: u64) {
    while value >= 0x80 {
        destination.push((value as u8 & 0x7f) | 0x80);
        value >>= 7;
    }
    destination.push(value as u8);
}
