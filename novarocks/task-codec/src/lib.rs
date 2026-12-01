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

//! Central codec for the native task protocol.
//!
//! This module is the only place that converts between the transport-neutral
//! task domain and the generated wire messages. It validates structure,
//! identity, enum closure, and every payload bound, and it does no scheduler,
//! connector, or plan business of its own.
//!
//! The physical fragment plan has no transport-neutral representation, and it
//! does not need one: it crosses both roles as the immutable bytes it was
//! encoded to once, and only the backend that wins a task's creation decodes
//! it, through [`creation`]. Every other value crosses this boundary as a
//! neutral Rust type.

pub mod budget;
pub mod creation;
pub mod descriptor;
pub mod domain;
pub mod exchange_flow_codec;
pub mod exchange_unit_codec;
pub mod identity;
pub mod lease;
pub mod operation;
pub mod participation_convergence;
pub mod resource_preflight;
pub mod status;

pub use budget::{TransportBudget, TransportMessageLimits};

use novarocks_proto_codec::{FieldPath, ProtocolError, ProtocolErrorKind};

pub(crate) fn missing(path: FieldPath, detail: impl Into<String>) -> ProtocolError {
    ProtocolError::new(path, ProtocolErrorKind::MissingField, detail)
}

pub(crate) fn invalid(path: FieldPath, detail: impl Into<String>) -> ProtocolError {
    ProtocolError::new(path, ProtocolErrorKind::InvalidValue, detail)
}

pub(crate) fn invalid_enum(path: FieldPath, detail: impl Into<String>) -> ProtocolError {
    ProtocolError::new(path, ProtocolErrorKind::InvalidEnum, detail)
}

pub(crate) fn out_of_range(path: FieldPath, detail: impl Into<String>) -> ProtocolError {
    ProtocolError::new(path, ProtocolErrorKind::OutOfRange, detail)
}

pub(crate) fn inconsistent(path: FieldPath, detail: impl Into<String>) -> ProtocolError {
    ProtocolError::new(path, ProtocolErrorKind::InconsistentFields, detail)
}

pub(crate) fn duplicate(path: FieldPath, detail: impl Into<String>) -> ProtocolError {
    ProtocolError::new(path, ProtocolErrorKind::DuplicateField, detail)
}

#[cfg(test)]
mod tests {
    use super::creation::{decode_static_package, encode_creation_metadata, take_task_assignment};
    use super::descriptor::{
        decode_task_descriptor, decode_topology, encode_task_descriptor, encode_topology,
    };
    use super::identity::{
        decode_participation_ref, decode_task_identity, encode_admission_ticket_id,
        encode_participation_ref, encode_task_identity,
    };
    use super::lease::{
        LeaseGrant, decode_lease_grant, decode_lease_receipt, encode_lease_grant,
        encode_lease_receipt,
    };
    use super::operation::{
        DecodedOperation, DecodedUpdateParticipation, decode_get_final_task_info, decode_operation,
        decode_operation_batch, decode_operation_outcome,
        decode_participation_admission_ticket_ack, decode_receipt_batch,
        encode_acquire_participation_admission_ticket, encode_get_final_task_info,
        encode_operation_outcome, encode_participation_admission_ticket_ack,
        encode_participation_state,
    };
    use super::status::{decode_task_status, encode_task_status};
    use novarocks_execution_contract::task_execution::creation::FrozenBytes;
    use novarocks_execution_contract::task_execution::domain::{
        CredentialEpoch, DomainVersion, EdgeOpenVersion, ExchangeEdgeId, PlanNodeId,
    };
    use novarocks_execution_contract::task_execution::identity::{
        AdmissionEpochCapability, AdmissionTicketId, ParticipationRef, TaskIdentity,
        TaskOperationId,
    };
    use novarocks_execution_contract::task_execution::lease::{
        LeaseReceipt, LeaseSequence, LeaseValidFor,
    };
    use novarocks_execution_contract::task_execution::operation::{
        AcquireParticipationAdmissionTicket, OperationKind, OperationOutcome,
        ParticipationAdmissionTicketReceipt, ReleaseOutcome,
    };
    use novarocks_execution_contract::task_execution::status::{
        AbortCause, CancelReason, SafeDetail, TaskFailure, TaskOutputFacts, TaskState, TaskStatus,
        TaskStatusVersion, TerminationDetail,
    };
    use novarocks_execution_contract::task_execution::transition::ParticipationState;
    use novarocks_proto_codec::{FieldPath, ProtocolErrorKind};
    use novarocks_proto_models::{catalog, common, filter, novarocks};
    use novarocks_types::NativeCompatibilityId;
    use novarocks_types::identity::{
        AttemptId, BackendProcessId, FrontendProcessId, QueryExecutionId, QueryId, StageId, TaskId,
    };
    use prost::Message;
    use std::time::Duration;

    use crate::TransportBudget;

    const SECRET_SENTINEL: &str = "NOVAROCKS_SECRET_SENTINEL";

    fn execution() -> QueryExecutionId {
        QueryExecutionId::new(QueryId::new(11, 12), AttemptId::new(3).expect("nonzero"))
            .expect("nonzero query")
    }

    fn backend() -> BackendProcessId {
        BackendProcessId::new_v7()
    }

    fn identity(stage: u32, task: u32, process: BackendProcessId) -> TaskIdentity {
        TaskIdentity::new(
            execution(),
            StageId::new(stage).expect("nonzero stage"),
            TaskId::new(task).expect("nonzero task"),
            process,
        )
    }

    fn participation(process: BackendProcessId) -> ParticipationRef {
        ParticipationRef::new(execution(), FrontendProcessId::new_v7(), process)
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
        use novarocks_spi::connector::{
            CatalogHandle, CatalogVersion, ConnectorInstanceId, CredentialLeaseDescriptor,
            CredentialLeaseId, CredentialLeaseProvider, StorageAccessDomainId,
            StorageCredentialScopePrefix,
        };

        novarocks_proto_codec::lifecycle::encode_credential_lease_descriptor(
            &CredentialLeaseDescriptor::try_new(
                CredentialLeaseId::try_from_bytes([1; 16]).expect("lease"),
                epoch,
                CatalogHandle::new(
                    ConnectorInstanceId::parse("warehouse").expect("instance"),
                    CatalogVersion::from_bytes([7; 32]),
                ),
                CredentialLeaseProvider::S3,
                vec![
                    StorageCredentialScopePrefix::try_from_normalized("s3://bucket/data")
                        .expect("prefix"),
                ],
                99,
                true,
                None,
                StorageAccessDomainId::from_bytes([8; 32]),
            )
            .expect("descriptor"),
        )
    }

    fn unique(hi: i64, lo: i64) -> common::UniqueId {
        common::UniqueId { hi, lo }
    }

    fn query_options(dop: i32) -> novarocks::QueryOptions {
        novarocks::QueryOptions {
            pipeline_dop: dop,
            ..Default::default()
        }
    }

    fn frozen_fragment(_dop: u32) -> novarocks::FrozenFragment {
        novarocks::FrozenFragment {
            package: prost::bytes::Bytes::from_static(b"opaque fragment package"),
        }
    }

    fn simple_assignment() -> novarocks::TaskAssignment {
        novarocks::TaskAssignment {
            instance_ordinal: 0,
            initial_scan_ranges: Vec::new(),
            sink_edge_ids: Vec::new(),
        }
    }

    fn creation_metadata(
        target_participation: ParticipationRef,
        descriptor: novarocks::TaskDescriptor,
        assignment: novarocks::TaskAssignment,
    ) -> novarocks::CreationMetadata {
        novarocks::CreationMetadata {
            participation: Some(encode_participation_ref(target_participation)),
            descriptor: Some(descriptor),
            initial_domains: Vec::new(),
            assignment: Some(assignment),
        }
    }

    fn create_request(
        process: BackendProcessId,
        target_participation: ParticipationRef,
    ) -> novarocks::CreateTaskRequest {
        novarocks::CreateTaskRequest {
            frozen_fragment: frozen_fragment(4).encode_to_vec().into(),
            creation_metadata: creation_metadata(
                target_participation,
                simple_descriptor(process),
                simple_assignment(),
            )
            .encode_to_vec()
            .into(),
        }
    }

    fn decode_create(
        create: novarocks::CreateTaskRequest,
    ) -> Result<super::operation::DecodedCreateTask, novarocks_proto_codec::ProtocolError> {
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
    fn simple_descriptor(process: BackendProcessId) -> novarocks::TaskDescriptor {
        novarocks::TaskDescriptor {
            identity: Some(encode_task_identity(identity(2, 3, process))),
            task_key: Some(unique(7, 8)),
            pipeline_dop: 4,
            split_plan_nodes: vec![10, 11],
            topology: Some(novarocks::TaskExchangeTopology::default()),
            catalog_handles: None,
        }
    }

    #[test]
    fn task_catalog_handles_preserve_presence_order_and_exact_wire_size() {
        use crate::creation::size;
        use novarocks_proto_models::catalog::{CatalogHandle, CatalogHandles};
        use prost::encoding::encoded_len_varint;

        let alpha = CatalogHandle {
            catalog_name: "alpha".into(),
            version: vec![1; 32],
        };
        let beta = CatalogHandle {
            catalog_name: "β-lake".into(),
            version: vec![2; 32],
        };
        let roster = |handles| Some(CatalogHandles { handles });
        let path = FieldPath::root("descriptor");
        let process = backend();
        let mut wire = simple_descriptor(process);
        for handles in [
            None,
            roster(vec![]),
            roster(vec![alpha.clone(), beta.clone()]),
        ] {
            wire.catalog_handles = handles;
            let typed = decode_task_descriptor(&wire, path.clone()).unwrap();
            assert_eq!(
                typed.catalog_handles().map(<[_]>::len),
                wire.catalog_handles
                    .as_ref()
                    .map(|value| value.handles.len())
            );
            assert_eq!(encode_task_descriptor(&typed), wire);
            let split_bytes = wire
                .split_plan_nodes
                .iter()
                .map(|&node| encoded_len_varint(node as u64))
                .sum();
            assert_eq!(
                size::descriptor(
                    typed.identity(),
                    typed.task_key(),
                    typed.pipeline_dop().get(),
                    split_bytes,
                    wire.topology.as_ref().unwrap().encoded_len(),
                    typed.catalog_handles(),
                )
                .unwrap(),
                wire.encoded_len(),
            );
        }
        for handles in [
            vec![beta, alpha.clone()],
            vec![alpha.clone(), alpha],
            vec![CatalogHandle {
                catalog_name: "ALPHA".into(),
                version: vec![1; 32],
            }],
            vec![CatalogHandle {
                catalog_name: "alpha".into(),
                version: vec![1; 31],
            }],
        ] {
            wire.catalog_handles = roster(handles);
            assert!(decode_task_descriptor(&wire, path.clone()).is_err());
        }
    }

    /// Ingress bounds the static fragment but never interprets it. The input
    /// the codec hands on owns the exact bounded field bytes, and only the
    /// creation winner decodes it.
    #[test]
    fn a_create_carries_its_static_bytes_unread_to_the_creation_winner() {
        let process = backend();
        let mut create = create_request(process, participation(process));
        // A truncated field that prost itself refuses as a FrozenFragment.
        create.frozen_fragment = prost::bytes::Bytes::from_static(&[0x0a, 0x80]);
        let received = create.frozen_fragment.clone();
        let decoded = decode_create(create)
            .expect("legal metadata admits a create whose static bytes only its winner reads");
        assert_eq!(decoded.descriptor().identity(), identity(2, 3, process));
        let (_, input) = decoded.into_parts();
        assert_eq!(input.static_fragment().bytes(), &received);
        assert_ne!(
            input.static_fragment().bytes().as_ptr(),
            received.as_ptr(),
            "the creation input detaches the bounded field from its ingress backing"
        );
        assert!(
            decode_static_package(input.static_fragment(), FieldPath::root("fragment")).is_err(),
            "the winner refuses the bytes ingress never read"
        );
    }

    #[test]
    fn multi_item_create_decode_retains_only_each_items_bounded_backing() {
        let process = backend();
        let operations = (0..2)
            .map(|index| {
                let mut request = create_request(process, participation(process));
                let mut metadata =
                    novarocks::CreationMetadata::decode(request.creation_metadata.clone()).unwrap();
                metadata.descriptor.as_mut().unwrap().identity =
                    Some(encode_task_identity(identity(2, 3 + index, process)));
                request.creation_metadata = metadata.encode_to_vec().into();
                let (_, envelope) = envelope(OperationKind::CreateTask);
                novarocks::TaskOperation {
                    envelope: Some(envelope),
                    operation: Some(novarocks::task_operation::Operation::CreateTask(request)),
                }
            })
            .collect::<Vec<_>>();
        let backing = prost::bytes::Bytes::from(
            novarocks::ApplyTaskOperationsRequest { operations }.encode_to_vec(),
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
                (start..end).contains(&(raw.frozen_fragment.as_ptr() as usize)),
                "the fixture must reproduce prost fields sharing the whole batch allocation"
            );
            assert!((start..end).contains(&(raw.creation_metadata.as_ptr() as usize)));
        }
        let decoded = super::operation::decode_operation_batch(
            &batch,
            TransportBudget::DEFAULT,
            FieldPath::root("batch"),
        )
        .unwrap();
        for (raw, decoded) in batch.operations.iter().zip(decoded) {
            let Some(novarocks::task_operation::Operation::CreateTask(raw_create)) = &raw.operation
            else {
                panic!("expected create")
            };
            let DecodedOperation::CreateTask(decoded) = decoded else {
                panic!("expected decoded create")
            };
            let (_, input, retained_bytes) = decoded.into_parts_with_retained_bytes();
            assert_eq!(retained_bytes, raw.encoded_len());
            assert_eq!(input.static_fragment().bytes(), &raw_create.frozen_fragment);
            assert!(
                !(start..end).contains(&(input.static_fragment().bytes().as_ptr() as usize)),
                "a queued item must not retain the other item's ingress backing"
            );
        }
    }

    /// A create is identified by the task identity it names, never by the
    /// bytes it arrived in. The same metadata in another legal protobuf
    /// representation -- fields in another order, an unknown field appended --
    /// decodes to the same identity, participation and descriptor.
    #[test]
    fn a_create_decodes_the_same_identity_from_any_legal_representation() {
        let process = backend();
        let canonical = create_request(process, participation(process));
        let metadata = novarocks::CreationMetadata::decode(canonical.creation_metadata.as_ref())
            .expect("canonical metadata");
        let mut reordered = Vec::new();
        for (tag, encoded) in [
            (
                5_u32,
                metadata.assignment.as_ref().map(Message::encode_to_vec),
            ),
            (2, metadata.descriptor.as_ref().map(Message::encode_to_vec)),
            (
                1,
                metadata.participation.as_ref().map(Message::encode_to_vec),
            ),
        ] {
            let encoded = encoded.expect("present field");
            prost::encoding::encode_key(
                tag,
                prost::encoding::WireType::LengthDelimited,
                &mut reordered,
            );
            prost::encoding::encode_varint(encoded.len() as u64, &mut reordered);
            reordered.extend_from_slice(&encoded);
        }
        // An unknown varint field, which prost skips.
        prost::encoding::encode_key(99, prost::encoding::WireType::Varint, &mut reordered);
        prost::encoding::encode_varint(7, &mut reordered);
        assert_ne!(reordered.as_slice(), canonical.creation_metadata.as_ref());

        let first = decode_create(canonical.clone()).expect("canonical create");
        let second = decode_create(novarocks::CreateTaskRequest {
            frozen_fragment: canonical.frozen_fragment.clone(),
            creation_metadata: reordered.into(),
        })
        .expect("a legal alternate representation");
        assert_eq!(first.request().identity(), second.request().identity());
        assert_eq!(
            first.request().participation(),
            second.request().participation()
        );
        assert_eq!(first.descriptor(), second.descriptor());
    }

    /// The assignment reaches the winner exactly as it was decoded, and a
    /// create without one is incomplete rather than defaulted.
    #[test]
    fn a_create_moves_its_decoded_assignment_to_the_creation_winner() {
        let process = backend();
        let mut assignment = simple_assignment();
        assignment.instance_ordinal = 5;
        assignment.initial_scan_ranges = vec![novarocks::TaskScanRanges {
            plan_node_id: 10,
            ranges: Vec::new(),
        }];
        let create = novarocks::CreateTaskRequest {
            frozen_fragment: frozen_fragment(4).encode_to_vec().into(),
            creation_metadata: creation_metadata(
                participation(process),
                simple_descriptor(process),
                assignment.clone(),
            )
            .encode_to_vec()
            .into(),
        };
        let (_, input) = decode_create(create).expect("legal create").into_parts();
        let (_, content) = input.into_parts();
        let recovered = take_task_assignment(content).expect("the codec's own assignment");
        assert_eq!(
            recovered
                .into_wire()
                .expect("validated assignment restores"),
            assignment
        );

        let missing = novarocks::CreateTaskRequest {
            frozen_fragment: frozen_fragment(4).encode_to_vec().into(),
            creation_metadata: novarocks::CreationMetadata {
                assignment: None,
                ..creation_metadata(
                    participation(process),
                    simple_descriptor(process),
                    simple_assignment(),
                )
            }
            .encode_to_vec()
            .into(),
        };
        assert_eq!(
            decode_create(missing)
                .err()
                .expect("an assignment is required")
                .kind(),
            &ProtocolErrorKind::MissingField
        );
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
            backend_process_id: Some(novarocks::BackendProcessId {
                value: vec![0u8; 8],
            }),
            ..encoded.clone()
        };
        assert_eq!(
            decode_task_identity(&short_process, FieldPath::root("identity"))
                .expect_err("process id must be 16 bytes")
                .detail(),
            "identity must be exactly 16 bytes"
        );

        let nil_process = novarocks::TaskIdentity {
            backend_process_id: Some(novarocks::BackendProcessId {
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
    fn a_participation_reference_round_trips_with_its_frontend_fence() {
        let value = participation(backend());
        let encoded = encode_participation_ref(value);
        assert_eq!(
            decode_participation_ref(&encoded, FieldPath::root("participation")),
            Ok(value)
        );
        let missing_frontend = novarocks::ParticipationRef {
            frontend_process_id: None,
            ..encoded
        };
        assert_eq!(
            decode_participation_ref(&missing_frontend, FieldPath::root("participation"))
                .expect_err("the frontend fence is required")
                .path()
                .to_string(),
            "participation.frontend_process_id"
        );
    }

    #[test]
    fn lease_grants_and_receipts_round_trip_and_reject_zero_durations() {
        let grant = LeaseGrant::new(
            LeaseSequence::INITIAL,
            LeaseValidFor::new(Duration::from_secs(30)).expect("representable"),
        );
        let encoded = encode_lease_grant(grant);
        assert_eq!(encoded.valid_for_millis, 30_000);
        assert_eq!(
            decode_lease_grant(&encoded, FieldPath::root("lease")),
            Ok(grant)
        );

        let zero = novarocks::ParticipationLeaseGrant {
            sequence: 1,
            valid_for_millis: 0,
        };
        assert_eq!(
            decode_lease_grant(&zero, FieldPath::root("lease"))
                .expect_err("a zero lease is not a lease")
                .detail(),
            "duration must be greater than zero"
        );

        let receipt = LeaseReceipt::new(
            LeaseSequence::new(4),
            LeaseValidFor::new(Duration::from_secs(45)).expect("representable"),
            Duration::from_secs(30),
        );
        let encoded = encode_lease_receipt(receipt);
        assert_eq!(encoded.requested_valid_for_millis, 45_000);
        assert_eq!(encoded.effective_valid_for_millis, 30_000);
        assert_eq!(
            decode_lease_receipt(&encoded, FieldPath::root("lease")),
            Ok(receipt)
        );

        let zero_effective = novarocks::ParticipationLeaseReceipt {
            effective_valid_for_millis: 0,
            ..encoded
        };
        assert!(
            decode_lease_receipt(&zero_effective, FieldPath::root("lease")).is_err(),
            "the frontend schedules from the effective duration, so it cannot be zero"
        );
    }

    #[test]
    fn topology_round_trips_both_addresses_and_rejects_a_duplicate_source() {
        let process = backend();
        let wire = novarocks::TaskExchangeTopology {
            outbound: vec![novarocks::TaskExchangeEdge {
                edge_id: 1,
                destination_node_id: 20,
                partitioning: novarocks::ExchangePartitioning::Hash as i32,
                destinations: vec![novarocks::TaskExchangeDestination {
                    task: Some(encode_task_identity(identity(3, 1, process))),
                    task_key: Some(unique(3, 1)),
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
                        task_key: Some(unique(1, 1)),
                        sender_ordinal: 0,
                    },
                    novarocks::TaskExchangeSource {
                        task: Some(encode_task_identity(identity(1, 2, process))),
                        task_key: Some(unique(1, 2)),
                        sender_ordinal: 1,
                    },
                ],
            }],
        };
        let decoded = decode_topology(&wire, FieldPath::root("topology")).expect("legal topology");
        assert_eq!(decoded.outbound().len(), 1);
        assert_eq!(
            decoded.inbound()[0].delivery(),
            novarocks_execution_contract::ExchangeDeliveryRequirement::DemandDriven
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
            decoded.outbound()[0].destinations()[0].task_key(),
            novarocks_types::UniqueId::new(3, 1)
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
                task_key: Some(unique(1, 1)),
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
                        task_key: Some(unique(1, 2)),
                        sender_ordinal: 1,
                    },
                    novarocks::TaskExchangeSource {
                        task: Some(encode_task_identity(identity(1, 1, process))),
                        task_key: Some(unique(1, 1)),
                        sender_ordinal: 0,
                    },
                ],
                position_shard_source_dops: None,
            }],
        };
        let decode = |wire: &novarocks::TaskExchangeTopology| {
            decode_topology(wire, FieldPath::root("topology"))
        };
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
        assert_eq!(descriptor.task_key(), novarocks_types::UniqueId::new(7, 8));
        assert_eq!(descriptor.pipeline_dop().get(), 4);
        assert!(descriptor.accepts_split_plan_node(PlanNodeId::new(10).expect("nonnegative")));
        assert!(!descriptor.accepts_split_plan_node(PlanNodeId::new(12).expect("nonnegative")));
        assert_eq!(super::descriptor::encode_task_descriptor(&descriptor), wire);

        let mut zero_dop = wire.clone();
        zero_dop.pipeline_dop = 0;
        assert_eq!(
            decode_task_descriptor(&zero_dop, FieldPath::root("descriptor"))
                .expect_err("parallelism is nonzero")
                .kind(),
            &ProtocolErrorKind::InvalidValue
        );

        let mut duplicate_node = wire.clone();
        duplicate_node.split_plan_nodes = vec![10, 10];
        assert!(
            decode_task_descriptor(&duplicate_node, FieldPath::root("descriptor")).is_err(),
            "a repeated split plan node is ambiguous"
        );

        let mut negative_node = wire.clone();
        negative_node.split_plan_nodes = vec![-1];
        assert_eq!(
            decode_task_descriptor(&negative_node, FieldPath::root("descriptor"))
                .expect_err("a plan node id is nonnegative")
                .kind(),
            &ProtocolErrorKind::OutOfRange
        );

        let mut no_kernel_key = wire;
        no_kernel_key.task_key = None;
        assert_eq!(
            decode_task_descriptor(&no_kernel_key, FieldPath::root("descriptor"))
                .expect_err("the kernel key is required")
                .kind(),
            &ProtocolErrorKind::MissingField
        );
    }

    /// A create's assignment binds each outbound edge of its own descriptor
    /// exactly once. That is local to the metadata, so ingress proves it for
    /// every request; the static sink branches those edges serve are the
    /// creation winner's to prove.
    #[test]
    fn a_create_assignment_binds_each_outbound_edge_of_its_own_descriptor() {
        let process = backend();
        let target = identity(3, 1, process);
        let descriptor = novarocks::TaskDescriptor {
            identity: Some(encode_task_identity(identity(2, 3, process))),
            task_key: Some(unique(7, 8)),
            pipeline_dop: 1,
            split_plan_nodes: Vec::new(),
            topology: Some(novarocks::TaskExchangeTopology {
                outbound: vec![novarocks::TaskExchangeEdge {
                    edge_id: 1,
                    destination_node_id: 20,
                    partitioning: novarocks::ExchangePartitioning::Random as i32,
                    destinations: vec![novarocks::TaskExchangeDestination {
                        task: Some(encode_task_identity(target)),
                        task_key: Some(unique(3, 1)),
                        endpoint: Some(novarocks::QueryControlEndpoint {
                            host: "127.0.0.1".to_owned(),
                            port: 9060,
                        }),
                        destination_node_id: 20,
                    }],
                    sender_ordinal: 0,
                    sender_count: 2,
                }],
                inbound: Vec::new(),
            }),
            catalog_handles: None,
        };
        let create = |descriptor: novarocks::TaskDescriptor, sink_edge_ids: Vec<u32>| {
            novarocks::CreateTaskRequest {
                frozen_fragment: frozen_fragment(1).encode_to_vec().into(),
                creation_metadata: creation_metadata(
                    participation(process),
                    descriptor,
                    novarocks::TaskAssignment {
                        sink_edge_ids,
                        ..simple_assignment()
                    },
                )
                .encode_to_vec()
                .into(),
            }
        };
        assert!(
            decode_create(create(descriptor.clone(), vec![1])).is_ok(),
            "a mapped topology with a valid endpoint and sender ordinal must be accepted"
        );
        assert_eq!(
            decode_create(create(descriptor.clone(), vec![2]))
                .err()
                .expect("a sink edge absent from topology must fail closed")
                .kind(),
            &ProtocolErrorKind::InconsistentFields
        );
        assert_eq!(
            decode_create(create(descriptor.clone(), Vec::new()))
                .err()
                .expect("an outbound edge nothing binds must fail closed")
                .kind(),
            &ProtocolErrorKind::InconsistentFields
        );

        let mut missing_endpoint = descriptor.clone();
        missing_endpoint
            .topology
            .as_mut()
            .expect("topology")
            .outbound[0]
            .destinations[0]
            .endpoint = None;
        assert_eq!(
            decode_create(create(missing_endpoint, vec![1]))
                .err()
                .expect("a topology destination without an endpoint must fail closed")
                .kind(),
            &ProtocolErrorKind::MissingField
        );

        let mut invalid_ordinal = descriptor;
        invalid_ordinal
            .topology
            .as_mut()
            .expect("topology")
            .outbound[0]
            .sender_ordinal = 2;
        assert_eq!(
            decode_create(create(invalid_ordinal, vec![1]))
                .err()
                .expect("a topology sender ordinal outside its sender count must fail closed")
                .kind(),
            &ProtocolErrorKind::OutOfRange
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
            TerminationDetail::Aborted(AbortCause::LeaseExpired),
            TerminationDetail::Failed(TaskFailure::new(
                novarocks_execution_contract::failure::FailureFact::new(
                    novarocks_execution_contract::failure::FailureClass::Dependency,
                    novarocks_execution_contract::failure::FailureReason::new(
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
    fn a_half_reported_writer_pair_is_refused_rather_than_dropped() {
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

        let mut half = encode_task_status(&finished);
        half.writer = Some(novarocks::TaskWriterFacts {
            written_rows: Some(7),
            written_bytes: None,
            prepared_write_entries: None,
        });
        assert_eq!(
            decode_task_status(&half, FieldPath::root("status"))
                .expect_err("a half-reported pair loses a metric silently otherwise")
                .kind(),
            &ProtocolErrorKind::InconsistentFields
        );

        let mut both = encode_task_status(&finished);
        both.writer = Some(novarocks::TaskWriterFacts {
            written_rows: Some(7),
            written_bytes: Some(64),
            prepared_write_entries: Some(2),
        });
        let decoded =
            decode_task_status(&both, FieldPath::root("status")).expect("a complete pair is legal");
        let writer = decoded.writer().expect("writer facts");
        assert_eq!(writer.written_rows(), Some(7));
        assert_eq!(writer.written_bytes(), Some(64));
        assert_eq!(writer.prepared_write_entries(), Some(2));

        // The output pair has always behaved this way; the writer pair now
        // matches it.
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
    fn final_task_info_is_checked_against_the_task_the_caller_asked_about() {
        use super::status::decode_final_task_info;

        let process = backend();
        let asked_about = identity(2, 3, process);
        let answered_about = identity(2, 4, process);
        let terminal = TaskStatus::try_new(
            answered_about,
            TaskStatusVersion::new(9).expect("nonzero"),
            TaskState::Finished,
            None,
            TaskOutputFacts::new(true),
        )
        .expect("legal");
        let wire = novarocks::FinalTaskInfo {
            final_status: Some(encode_task_status(&terminal)),
            operator_statistics: Vec::new(),
            operator_statistics_truncated: false,
        };

        // The wire message carries only a status, so without the expected
        // identity a caller would accept another task's final info.
        assert_eq!(
            decode_final_task_info(asked_about, &wire, FieldPath::root("info"))
                .expect_err("final info must answer the task that was asked about")
                .kind(),
            &ProtocolErrorKind::InconsistentFields
        );
        let matched = decode_final_task_info(answered_about, &wire, FieldPath::root("info"))
            .expect("the matching task is legal");
        assert_eq!(matched.final_status().version().get(), 9);

        // A non-terminal status is never a final info.
        let running = TaskStatus::try_new(
            answered_about,
            TaskStatusVersion::new(9).expect("nonzero"),
            TaskState::Running,
            None,
            TaskOutputFacts::default(),
        )
        .expect("legal");
        let not_terminal = novarocks::FinalTaskInfo {
            final_status: Some(encode_task_status(&running)),
            operator_statistics: Vec::new(),
            operator_statistics_truncated: false,
        };
        assert!(
            decode_final_task_info(answered_about, &not_terminal, FieldPath::root("info")).is_err()
        );
    }

    /// Catches a decoder that requires both row counts before reporting
    /// either. The producing profile carries the two counters independently,
    /// so demanding the pair would turn a counter that was measured into one
    /// that was never reported.
    #[test]
    fn one_operator_row_count_survives_the_wire_without_the_other() {
        use super::status::{decode_final_task_info, encode_final_task_info};
        use novarocks_execution_contract::{FinalTaskInfo, OperatorStatistics};

        let process = backend();
        let task = identity(2, 5, process);
        let terminal = TaskStatus::try_new(
            task,
            TaskStatusVersion::new(3).expect("nonzero"),
            TaskState::Finished,
            None,
            TaskOutputFacts::new(true),
        )
        .expect("legal");
        let info = FinalTaskInfo::try_new(
            task,
            terminal,
            vec![
                OperatorStatistics::new(7, SafeDetail::new("SCAN").expect("fits"))
                    .with_output_rows(11),
            ],
            false,
        )
        .expect("legal");

        let decoded = decode_final_task_info(
            task,
            &encode_final_task_info(&info),
            FieldPath::root("info"),
        )
        .expect("a half pair is legal");

        let entries = decoded.operator_statistics();
        assert_eq!(entries.len(), 1);
        assert_eq!(entries[0].input_rows(), None);
        assert_eq!(entries[0].output_rows(), Some(11));
    }

    #[test]
    fn an_absent_state_has_no_wire_form_and_every_worker_outcome_round_trips() {
        assert_eq!(encode_participation_state(ParticipationState::Absent), None);
        assert!(encode_participation_state(ParticipationState::Active).is_some());
        for outcome in [
            OperationOutcome::OwnerFailed,
            OperationOutcome::Accepted,
            OperationOutcome::Idempotent,
            OperationOutcome::OperationTimedOut,
            OperationOutcome::IdentityMismatch,
            OperationOutcome::CompatibilityMismatch,
            OperationOutcome::ParticipationNotEstablished,
            OperationOutcome::ParticipationConflict,
            OperationOutcome::DomainConflict,
            OperationOutcome::LeaseExpired,
            OperationOutcome::ReleaseNotReady,
            OperationOutcome::ParticipationTerminalReceipt,
            OperationOutcome::InvalidStateOrRequest,
            OperationOutcome::TerminalRejected,
            OperationOutcome::Gone,
            OperationOutcome::ResourceExhausted,
            OperationOutcome::AdmissionTicketStillActive,
            OperationOutcome::NotReady,
            OperationOutcome::PreparationBusy,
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
    fn final_info_read_round_trips_its_exact_task_identity() {
        let process = backend();
        let root = identity(4, 7, process);

        let read = encode_get_final_task_info(root);
        let operation = TaskOperationId::new_v7();
        let decoded = decode_get_final_task_info(&read, operation, FieldPath::root("info"))
            .expect("a legal read");
        assert_eq!(decoded.identity(), root);
        assert_eq!(decoded.envelope().operation_id(), operation);
    }

    fn envelope(kind: OperationKind) -> (TaskOperationId, novarocks::TaskOperationEnvelope) {
        let id = TaskOperationId::new_v7();
        let millis = match kind {
            OperationKind::AcquireParticipationAdmissionTicket
            | OperationKind::CreateTask
            | OperationKind::UpdateParticipation => 15_000,
            _ => 5_000,
        };
        (
            id,
            novarocks::TaskOperationEnvelope {
                operation_id: Some(super::identity::encode_task_operation_id(id)),
                max_wait_millis: millis,
            },
        )
    }

    #[test]
    fn admission_ticket_request_and_receipt_round_trip_the_exact_grant() {
        let target_participation = participation(backend());
        let valid_for = LeaseValidFor::new(Duration::from_secs(12)).expect("representable");
        let native_compatibility_id = NativeCompatibilityId::new([0x47; 32]);
        let admission_epoch_capability =
            AdmissionEpochCapability::try_from_bytes([0x51; 16]).expect("nonzero epoch");
        let request = AcquireParticipationAdmissionTicket::new(
            TaskOperationId::new_v7(),
            target_participation,
            valid_for,
            native_compatibility_id,
            admission_epoch_capability,
        );
        let wire = encode_acquire_participation_admission_ticket(request);
        let decoded = decode_operation_batch(
            &novarocks::ApplyTaskOperationsRequest {
                operations: vec![wire.clone()],
            },
            TransportBudget::DEFAULT,
            FieldPath::root("batch"),
        )
        .expect("the acquisition request is legal");
        let DecodedOperation::AcquireParticipationAdmissionTicket(decoded_request) = decoded[0]
        else {
            panic!("fixture carries an admission ticket acquisition");
        };
        assert_eq!(decoded_request.participation(), target_participation);
        assert_eq!(decoded_request.valid_for(), valid_for);
        assert_eq!(
            decoded_request.native_compatibility_id(),
            native_compatibility_id
        );
        assert_eq!(
            decoded_request.admission_epoch_capability(),
            admission_epoch_capability
        );

        let mut missing_epoch = wire.clone();
        let Some(novarocks::task_operation::Operation::AcquireParticipationAdmissionTicket(
            acquire,
        )) = missing_epoch.operation.as_mut()
        else {
            panic!("fixture carries an admission ticket acquisition");
        };
        acquire.admission_epoch_capability = None;
        assert_eq!(
            decode_operation_batch(
                &novarocks::ApplyTaskOperationsRequest {
                    operations: vec![missing_epoch],
                },
                TransportBudget::DEFAULT,
                FieldPath::root("batch"),
            )
            .expect_err("admission epoch is required before worker admission")
            .kind(),
            &ProtocolErrorKind::MissingField
        );

        let mut zero_epoch = wire.clone();
        let Some(novarocks::task_operation::Operation::AcquireParticipationAdmissionTicket(
            acquire,
        )) = zero_epoch.operation.as_mut()
        else {
            panic!("fixture carries an admission ticket acquisition");
        };
        acquire.admission_epoch_capability =
            Some(novarocks::AdmissionEpochCapability { value: vec![0; 16] });
        assert_eq!(
            decode_operation_batch(
                &novarocks::ApplyTaskOperationsRequest {
                    operations: vec![zero_epoch],
                },
                TransportBudget::DEFAULT,
                FieldPath::root("batch"),
            )
            .expect_err("an all-zero admission epoch must fail")
            .kind(),
            &ProtocolErrorKind::InvalidValue
        );

        let mut missing_compatibility = wire.clone();
        let Some(novarocks::task_operation::Operation::AcquireParticipationAdmissionTicket(
            acquire,
        )) = missing_compatibility.operation.as_mut()
        else {
            panic!("fixture carries an admission ticket acquisition");
        };
        acquire.native_compatibility_id = None;
        assert_eq!(
            decode_operation_batch(
                &novarocks::ApplyTaskOperationsRequest {
                    operations: vec![missing_compatibility],
                },
                TransportBudget::DEFAULT,
                FieldPath::root("batch"),
            )
            .expect_err("compatibility is required before worker admission")
            .kind(),
            &ProtocolErrorKind::MissingField
        );

        let mut malformed_compatibility = wire.clone();
        let Some(novarocks::task_operation::Operation::AcquireParticipationAdmissionTicket(
            acquire,
        )) = malformed_compatibility.operation.as_mut()
        else {
            panic!("fixture carries an admission ticket acquisition");
        };
        acquire.native_compatibility_id = Some(novarocks::NativeCompatibilityId {
            value: vec![0x47; 31],
        });
        assert_eq!(
            decode_operation_batch(
                &novarocks::ApplyTaskOperationsRequest {
                    operations: vec![malformed_compatibility],
                },
                TransportBudget::DEFAULT,
                FieldPath::root("batch"),
            )
            .expect_err("compatibility must be exactly 32 bytes")
            .kind(),
            &ProtocolErrorKind::InvalidValue
        );

        let ticket_id = AdmissionTicketId::try_from_bytes([0x54; 16]).expect("nonzero ticket");
        let receipt =
            ParticipationAdmissionTicketReceipt::new(ticket_id, target_participation, valid_for);
        let wire_ack = encode_participation_admission_ticket_ack(receipt);
        let decoded_receipt = decode_participation_admission_ticket_ack(
            &wire_ack,
            request,
            FieldPath::root("receipt.participation_admission_ticket"),
        )
        .expect("the acknowledgement binds the exact request");
        assert_eq!(decoded_receipt, receipt);

        let mut zero_ticket = wire_ack.clone();
        zero_ticket.ticket_id = Some(novarocks::AdmissionTicketId { value: vec![0; 16] });
        assert_eq!(
            decode_participation_admission_ticket_ack(
                &zero_ticket,
                request,
                FieldPath::root("receipt.participation_admission_ticket"),
            )
            .expect_err("an all-zero ticket nonce must fail")
            .kind(),
            &ProtocolErrorKind::InvalidValue
        );

        let other_valid_for = LeaseValidFor::new(Duration::from_secs(13)).expect("representable");
        let wrong_validity = AcquireParticipationAdmissionTicket::new(
            request.envelope().operation_id(),
            target_participation,
            other_valid_for,
            native_compatibility_id,
            admission_epoch_capability,
        );
        assert_eq!(
            decode_participation_admission_ticket_ack(
                &wire_ack,
                wrong_validity,
                FieldPath::root("receipt.participation_admission_ticket"),
            )
            .expect_err("a receipt for different requested validity must fail")
            .kind(),
            &ProtocolErrorKind::InvalidValue
        );

        let other_participation = participation(BackendProcessId::new_v7());
        let wrong_participation = AcquireParticipationAdmissionTicket::new(
            request.envelope().operation_id(),
            other_participation,
            valid_for,
            native_compatibility_id,
            admission_epoch_capability,
        );
        assert_eq!(
            decode_participation_admission_ticket_ack(
                &wire_ack,
                wrong_participation,
                FieldPath::root("receipt.participation_admission_ticket"),
            )
            .expect_err("a receipt for another participation must fail")
            .kind(),
            &ProtocolErrorKind::InvalidValue
        );
    }

    #[test]
    fn a_batch_decodes_each_item_independently_with_its_own_envelope() {
        let process = backend();
        let (create_id, create_envelope) = envelope(OperationKind::CreateTask);
        let (cancel_id, cancel_envelope) = envelope(OperationKind::CancelTask);
        let request = novarocks::ApplyTaskOperationsRequest {
            operations: vec![
                novarocks::TaskOperation {
                    envelope: Some(create_envelope),
                    operation: Some(novarocks::task_operation::Operation::CreateTask(
                        create_request(process, participation(process)),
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
        let decoded =
            decode_operation_batch(&request, TransportBudget::DEFAULT, FieldPath::root("batch"))
                .expect("legal batch");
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
    fn a_batch_that_exceeds_its_item_budget_is_refused_before_anything_is_walked() {
        let process = backend();
        let (_, envelope_value) = envelope(OperationKind::CancelTask);
        let one = novarocks::TaskOperation {
            envelope: Some(envelope_value),
            operation: Some(novarocks::task_operation::Operation::CancelTask(
                novarocks::CancelTaskRequest {
                    identity: Some(encode_task_identity(identity(2, 3, process))),
                    reason: novarocks::TaskCancelReason::UpstreamNoLongerNeeded as i32,
                },
            )),
        };
        let too_many = novarocks::ApplyTaskOperationsRequest {
            operations: vec![one.clone(); TransportBudget::DEFAULT.max_batch_items() + 1],
        };
        assert_eq!(
            decode_operation_batch(
                &too_many,
                TransportBudget::DEFAULT,
                FieldPath::root("batch")
            )
            .expect_err("over the item budget")
            .kind(),
            &ProtocolErrorKind::OutOfRange
        );

        let empty = novarocks::ApplyTaskOperationsRequest {
            operations: Vec::new(),
        };
        assert!(
            decode_operation_batch(&empty, TransportBudget::DEFAULT, FieldPath::root("batch"))
                .is_err(),
            "an empty batch is not a batch"
        );
    }

    #[test]
    fn a_batch_response_must_answer_every_item_in_request_order() {
        let first = TaskOperationId::new_v7();
        let second = TaskOperationId::new_v7();
        let receipt = |id: TaskOperationId, outcome: novarocks::TaskOperationOutcome| {
            novarocks::TaskOperationReceipt {
                operation_id: Some(super::identity::encode_task_operation_id(id)),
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
            receipts: vec![
                receipt(first, novarocks::TaskOperationOutcome::Accepted),
                receipt(second, novarocks::TaskOperationOutcome::DomainConflict),
            ],
        };
        let decoded =
            decode_receipt_batch(&response, &[first, second], FieldPath::root("response"))
                .expect("legal response");
        assert_eq!(decoded[0].outcome(), OperationOutcome::Accepted);
        assert_eq!(decoded[1].outcome(), OperationOutcome::DomainConflict);

        let swapped = novarocks::ApplyTaskOperationsResponse {
            receipts: vec![
                receipt(second, novarocks::TaskOperationOutcome::Accepted),
                receipt(first, novarocks::TaskOperationOutcome::Accepted),
            ],
        };
        assert!(
            decode_receipt_batch(&swapped, &[first, second], FieldPath::root("response")).is_err(),
            "a receipt must correspond to its own request item"
        );

        let short = novarocks::ApplyTaskOperationsResponse {
            receipts: vec![receipt(first, novarocks::TaskOperationOutcome::Accepted)],
        };
        assert!(
            decode_receipt_batch(&short, &[first, second], FieldPath::root("response")).is_err(),
            "every item must be answered"
        );
    }

    #[test]
    fn an_establish_must_carry_lease_sequence_zero() {
        let process = backend();
        let ticket_id = AdmissionTicketId::try_from_bytes([0x55; 16]).expect("nonzero ticket");
        let (_, envelope_value) = envelope(OperationKind::UpdateParticipation);
        let establish = |sequence: u64,
                         descriptors: usize|
         -> novarocks::ApplyTaskOperationsRequest {
            novarocks::ApplyTaskOperationsRequest {
                operations: vec![novarocks::TaskOperation {
                    envelope: Some(envelope_value.clone()),
                    operation: Some(novarocks::task_operation::Operation::UpdateParticipation(
                        novarocks::UpdateParticipationRequest {
                            command: Some(
                                novarocks::update_participation_request::Command::Establish(
                                    novarocks::EstablishParticipationRequest {
                                        participation: Some(encode_participation_ref(
                                            participation(process),
                                        )),
                                        catalog_assignment: Some(novarocks_proto_codec::catalog::ParticipationCatalogAssignment::Static(Vec::new()).into_proto()),
                                        initial_runtime_filter: Some(
                                            novarocks::RuntimeFilterContribution::default(),
                                        ),
                                        initial_credential: Some(
                                            novarocks::ParticipationCredentialDomain {
                                                credential_domain_id: 1,
                                                epoch: 1,
                                                descriptors: vec![
                                                    credential_descriptor(1);
                                                    descriptors
                                                ],
                                            },
                                        ),
                                        initial_lease: Some(novarocks::ParticipationLeaseGrant {
                                            sequence,
                                            valid_for_millis: 30_000,
                                        }),
                                        query_options: Some(query_options(1)),
                                        native_compatibility_id: Some(
                                            novarocks::NativeCompatibilityId {
                                                value: [0x71; 32].to_vec(),
                                            },
                                        ),
                                        admission_ticket_id: Some(encode_admission_ticket_id(
                                            ticket_id,
                                        )),
                                    },
                                ),
                            ),
                        },
                    )),
                }],
            }
        };

        let decoded = decode_operation_batch(
            &establish(0, 1),
            TransportBudget::DEFAULT,
            FieldPath::root("batch"),
        )
        .expect("sequence zero with matched descriptors is the legal shape");
        let DecodedOperation::UpdateParticipation(DecodedUpdateParticipation::Establish(request)) =
            &decoded[0]
        else {
            panic!("fixture carries an establish");
        };
        assert_eq!(
            request.native_compatibility_id(),
            NativeCompatibilityId::new([0x71; 32]),
            "the exact typed compatibility identity reaches admission"
        );
        assert_eq!(request.admission_ticket_id(), ticket_id);

        let mut missing_ticket = establish(0, 1);
        let Some(novarocks::task_operation::Operation::UpdateParticipation(update)) =
            missing_ticket.operations[0].operation.as_mut()
        else {
            panic!("fixture carries an update participation");
        };
        let Some(novarocks::update_participation_request::Command::Establish(establish_request)) =
            update.command.as_mut()
        else {
            panic!("fixture carries an establish");
        };
        establish_request.admission_ticket_id = None;
        let error = decode_operation_batch(
            &missing_ticket,
            TransportBudget::DEFAULT,
            FieldPath::root("batch"),
        )
        .expect_err("an establish must carry its admission ticket id");
        assert_eq!(error.kind(), &ProtocolErrorKind::MissingField);
        assert_eq!(
            error.path().to_string(),
            "batch.operations[0].update_participation.establish.admission_ticket_id"
        );

        let mut missing_compatibility = establish(0, 1);
        let Some(novarocks::task_operation::Operation::UpdateParticipation(update)) =
            missing_compatibility.operations[0].operation.as_mut()
        else {
            panic!("fixture carries an update participation");
        };
        let Some(novarocks::update_participation_request::Command::Establish(establish_request)) =
            update.command.as_mut()
        else {
            panic!("fixture carries an establish");
        };
        establish_request.native_compatibility_id = None;
        let error = decode_operation_batch(
            &missing_compatibility,
            TransportBudget::DEFAULT,
            FieldPath::root("batch"),
        )
        .expect_err("an establish must carry its native compatibility identity");
        assert_eq!(error.kind(), &ProtocolErrorKind::MissingField);
        assert_eq!(
            error.path().to_string(),
            "batch.operations[0].update_participation.establish.native_compatibility_id"
        );

        for invalid_len in [31, 33] {
            let mut invalid_compatibility = establish(0, 1);
            let Some(novarocks::task_operation::Operation::UpdateParticipation(update)) =
                invalid_compatibility.operations[0].operation.as_mut()
            else {
                panic!("fixture carries an update participation");
            };
            let Some(novarocks::update_participation_request::Command::Establish(
                establish_request,
            )) = update.command.as_mut()
            else {
                panic!("fixture carries an establish");
            };
            establish_request.native_compatibility_id = Some(novarocks::NativeCompatibilityId {
                value: vec![0x71; invalid_len],
            });
            let error = decode_operation_batch(
                &invalid_compatibility,
                TransportBudget::DEFAULT,
                FieldPath::root("batch"),
            )
            .expect_err("a native compatibility identity has an exact wire width");
            assert_eq!(error.kind(), &ProtocolErrorKind::InvalidValue);
            assert_eq!(
                error.path().to_string(),
                "batch.operations[0].update_participation.establish.native_compatibility_id.value"
            );
            assert!(
                error.detail().contains(&format!("got {invalid_len}")),
                "unexpected detail: {}",
                error.detail()
            );
        }
        let mut missing_options = establish(0, 1);
        let Some(novarocks::task_operation::Operation::UpdateParticipation(update)) =
            missing_options.operations[0].operation.as_mut()
        else {
            panic!("fixture carries an update participation");
        };
        let Some(novarocks::update_participation_request::Command::Establish(establish_request)) =
            update.command.as_mut()
        else {
            panic!("fixture carries an establish");
        };
        establish_request.query_options = None;
        assert_eq!(
            decode_operation_batch(
                &missing_options,
                TransportBudget::DEFAULT,
                FieldPath::root("batch")
            )
            .expect_err("query options are an immutable establish fact")
            .path()
            .to_string(),
            "batch.operations[0].update_participation.establish.query_options"
        );
        assert_eq!(
            decode_operation_batch(
                &establish(1, 1),
                TransportBudget::DEFAULT,
                FieldPath::root("batch")
            )
            .expect_err("an establish may only carry the initial sequence")
            .detail(),
            "an initial lease must carry sequence zero"
        );
        // The rule itself belongs to the shared credential validator, so this
        // asserts the refusal comes from there rather than from a second
        // ordering check maintained here.
        assert_eq!(
            decode_operation_batch(
                &establish(0, 2),
                TransportBudget::DEFAULT,
                FieldPath::root("batch")
            )
            .expect_err("two announcements may not repeat one lease id")
            .detail(),
            "credential lease descriptors must be strictly sorted and unique by lease id"
        );
    }

    #[test]
    fn credential_material_never_reaches_a_rendering_or_an_error() {
        let process = backend();
        let (_, envelope_value) = envelope(OperationKind::UpdateParticipation);
        let request = novarocks::ApplyTaskOperationsRequest {
            operations: vec![novarocks::TaskOperation {
                envelope: Some(envelope_value),
                operation: Some(novarocks::task_operation::Operation::UpdateParticipation(
                    novarocks::UpdateParticipationRequest {
                        command: Some(
                            novarocks::update_participation_request::Command::AdvanceDomain(
                                novarocks::AdvanceParticipationDomainRequest {
                                    participation: Some(encode_participation_ref(participation(
                                        process,
                                    ))),
                                    domain: Some(novarocks::ParticipationDomainUpdate {
                                        domain: Some(
                                            novarocks::participation_domain_update::Domain::Credential(
                                                novarocks::ParticipationCredentialDomain {
                                                    credential_domain_id: 1,
                                                    epoch: 2,
                                                    descriptors: vec![credential_descriptor(2)],
                                                },
                                            ),
                                        ),
                                    }),
                                },
                            ),
                        ),
                    },
                )),
            }],
        };
        let decoded =
            decode_operation_batch(&request, TransportBudget::DEFAULT, FieldPath::root("batch"))
                .expect("legal advance");
        let sentinel = SECRET_SENTINEL;
        match &decoded[0] {
            DecodedOperation::UpdateParticipation(command) => {
                assert!(
                    !command.may_create(),
                    "an advance never creates a participation"
                );
                let neutral = match command {
                    super::operation::DecodedUpdateParticipation::AdvanceDomain {
                        domain, ..
                    } => domain.as_neutral(),
                    _ => panic!("expected an advance"),
                };
                let rendered = format!("{neutral:?}");
                assert!(
                    !rendered.contains(sentinel),
                    "credential material leaked into a rendering: {rendered}"
                );
                assert!(rendered.contains("<redacted>"), "{rendered}");
                assert!(rendered.contains("epoch"), "{rendered}");
            }
            other => panic!(
                "expected a participation update, got kind {:?}",
                other.kind()
            ),
        }
    }

    #[test]
    fn task_domains_decode_their_tokens_and_leave_progression_to_the_domain() {
        let process = backend();
        let (_, envelope_value) = envelope(OperationKind::UpdateTask);
        let update = |domain: novarocks::TaskDomainUpdate| novarocks::ApplyTaskOperationsRequest {
            operations: vec![novarocks::TaskOperation {
                envelope: Some(envelope_value.clone()),
                operation: Some(novarocks::task_operation::Operation::UpdateTask(
                    novarocks::UpdateTaskRequest {
                        identity: Some(encode_task_identity(identity(2, 3, process))),
                        domains: vec![domain],
                    },
                )),
            }],
        };

        let open = update(novarocks::TaskDomainUpdate {
            domain: Some(novarocks::task_domain_update::Domain::OpenExchangeEdges(
                novarocks::OpenExchangeEdgesDomain {
                    version: 1,
                    edge_ids: vec![1, 2],
                },
            )),
        });
        assert!(
            decode_operation_batch(&open, TransportBudget::DEFAULT, FieldPath::root("batch"))
                .is_ok()
        );

        // The defect this catches: the decoder pinned an edge open to version
        // one. A producer that feeds several exchange nodes has its edges
        // decided one at a time and mints a version per decision, so pinning
        // the wire rejected every edge after the first -- which is every
        // multi-cast query. Whether a version is a legal progression belongs
        // to the receiving domain, which sees the accepted edge sets; the
        // decoder only sees one message.
        let second_version = update(novarocks::TaskDomainUpdate {
            domain: Some(novarocks::task_domain_update::Domain::OpenExchangeEdges(
                novarocks::OpenExchangeEdgesDomain {
                    version: 2,
                    edge_ids: vec![3],
                },
            )),
        });
        assert!(
            decode_operation_batch(
                &second_version,
                TransportBudget::DEFAULT,
                FieldPath::root("batch")
            )
            .is_ok(),
            "a producer's later edge-open decision carries a later version"
        );

        let zero_version = update(novarocks::TaskDomainUpdate {
            domain: Some(novarocks::task_domain_update::Domain::OpenExchangeEdges(
                novarocks::OpenExchangeEdgesDomain {
                    version: 0,
                    edge_ids: vec![1],
                },
            )),
        });
        assert!(
            decode_operation_batch(
                &zero_version,
                TransportBudget::DEFAULT,
                FieldPath::root("batch")
            )
            .is_err(),
            "an edge-open version is nonzero"
        );

        let empty_edges = update(novarocks::TaskDomainUpdate {
            domain: Some(novarocks::task_domain_update::Domain::OpenExchangeEdges(
                novarocks::OpenExchangeEdgesDomain {
                    version: 1,
                    edge_ids: Vec::new(),
                },
            )),
        });
        assert!(
            decode_operation_batch(
                &empty_edges,
                TransportBudget::DEFAULT,
                FieldPath::root("batch")
            )
            .is_err(),
            "an edge-open must name an edge"
        );

        let filter = update(novarocks::TaskDomainUpdate {
            domain: Some(novarocks::task_domain_update::Domain::DynamicFilter(
                novarocks::TaskDynamicFilterDomain {
                    version: 0,
                    envelope: Some(filter::RuntimeFilterEnvelope::default()),
                },
            )),
        });
        assert!(
            decode_operation_batch(&filter, TransportBudget::DEFAULT, FieldPath::root("batch"))
                .is_err(),
            "a domain version is nonzero"
        );

        let no_domain = novarocks::ApplyTaskOperationsRequest {
            operations: vec![novarocks::TaskOperation {
                envelope: Some(envelope(OperationKind::UpdateTask).1),
                operation: Some(novarocks::task_operation::Operation::UpdateTask(
                    novarocks::UpdateTaskRequest {
                        identity: Some(encode_task_identity(identity(2, 3, process))),
                        domains: Vec::new(),
                    },
                )),
            }],
        };
        assert!(
            decode_operation_batch(
                &no_domain,
                TransportBudget::DEFAULT,
                FieldPath::root("batch")
            )
            .is_err(),
            "an update with no domain change is meaningless"
        );
    }

    #[test]
    fn a_split_assignment_projects_its_watermark_tokens() {
        let process = backend();
        let (_, envelope_value) = envelope(OperationKind::UpdateTask);
        let assignment = novarocks_proto_models::connector_read::SplitAssignment {
            plan_node_id: 10,
            splits: Vec::new(),
            no_more_splits: true,
        };
        let request = novarocks::ApplyTaskOperationsRequest {
            operations: vec![novarocks::TaskOperation {
                envelope: Some(envelope_value),
                operation: Some(novarocks::task_operation::Operation::UpdateTask(
                    novarocks::UpdateTaskRequest {
                        identity: Some(encode_task_identity(identity(2, 3, process))),
                        domains: vec![novarocks::TaskDomainUpdate {
                            domain: Some(novarocks::task_domain_update::Domain::SplitAssignment(
                                novarocks::TaskSplitAssignmentDomain {
                                    assignment: Some(assignment.clone()),
                                },
                            )),
                        }],
                    },
                )),
            }],
        };
        let decoded =
            decode_operation_batch(&request, TransportBudget::DEFAULT, FieldPath::root("batch"))
                .expect("a standalone terminal marker is a legal assignment");
        match &decoded[0] {
            DecodedOperation::UpdateTask(update) => match &update.domains()[0] {
                super::domain::DecodedTaskDomain::SplitAssignment { intent, .. } => {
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
            && let Some(novarocks::task_domain_update::Domain::SplitAssignment(split)) =
                update.domains[0].domain.as_mut()
            && let Some(assignment) = split.assignment.as_mut()
        {
            assignment.no_more_splits = false;
        }
        assert!(
            decode_operation_batch(&silent, TransportBudget::DEFAULT, FieldPath::root("batch"))
                .is_err(),
            "an assignment with neither splits nor a terminal marker is empty"
        );
    }

    #[test]
    fn an_envelope_must_carry_an_identity_and_a_bounded_wait() {
        let process = backend();
        let cancel = |envelope: Option<novarocks::TaskOperationEnvelope>| {
            novarocks::ApplyTaskOperationsRequest {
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
                FieldPath::root("batch")
            )
            .is_err(),
            "an operation without an envelope has no identity or deadline"
        );

        let zero_wait = cancel(Some(novarocks::TaskOperationEnvelope {
            operation_id: Some(super::identity::encode_task_operation_id(
                TaskOperationId::new_v7(),
            )),
            max_wait_millis: 0,
        }));
        assert!(
            decode_operation_batch(
                &zero_wait,
                TransportBudget::DEFAULT,
                FieldPath::root("batch")
            )
            .is_err(),
            "a zero wait is not a deadline"
        );

        let unbounded_wait = cancel(Some(novarocks::TaskOperationEnvelope {
            operation_id: Some(super::identity::encode_task_operation_id(
                TaskOperationId::new_v7(),
            )),
            max_wait_millis: 10_000_000,
        }));
        assert_eq!(
            decode_operation_batch(
                &unbounded_wait,
                TransportBudget::DEFAULT,
                FieldPath::root("batch")
            )
            .expect_err("over the representable range")
            .kind(),
            &ProtocolErrorKind::OutOfRange
        );
    }

    #[test]
    fn a_create_whose_participation_names_another_backend_fails_closed() {
        let process = backend();
        let (_, envelope_value) = envelope(OperationKind::CreateTask);
        let request = novarocks::ApplyTaskOperationsRequest {
            operations: vec![novarocks::TaskOperation {
                envelope: Some(envelope_value),
                operation: Some(novarocks::task_operation::Operation::CreateTask(
                    create_request(process, participation(backend())),
                )),
            }],
        };
        assert!(
            decode_operation_batch(&request, TransportBudget::DEFAULT, FieldPath::root("batch"))
                .is_err(),
            "a create must address the participation of its own backend"
        );
    }

    #[test]
    fn closed_destination_projection_keeps_the_original_update_envelope_and_receipt() {
        use super::operation::{
            decode_control_operation_batch, decode_ordinary_operation_batch,
            encode_control_operation_batch,
        };
        let process = backend();
        let (_, envelope) = envelope(OperationKind::UpdateTask);
        let target = identity(2, 3, process);
        let destination = identity(4, 5, backend());
        let domain = novarocks::TaskDomainUpdate {
            domain: Some(
                novarocks::task_domain_update::Domain::CloseExchangeDestination(
                    novarocks::CloseExchangeDestinationDomain {
                        version: 17,
                        edge_id: 9,
                        destination_task: Some(encode_task_identity(destination)),
                    },
                ),
            ),
        };
        let update = novarocks::TaskOperation {
            envelope: Some(envelope.clone()),
            operation: Some(novarocks::task_operation::Operation::UpdateTask(
                novarocks::UpdateTaskRequest {
                    identity: Some(encode_task_identity(target)),
                    domains: vec![domain],
                },
            )),
        };
        assert!(
            decode_ordinary_operation_batch(
                &novarocks::ApplyTaskOperationsRequest {
                    operations: vec![update.clone()]
                },
                TransportBudget::DEFAULT,
                FieldPath::root("ordinary")
            )
            .is_err()
        );
        let control =
            encode_control_operation_batch(vec![update.clone()], TransportBudget::DEFAULT).unwrap();
        assert_eq!(control.operations[0].envelope.as_ref(), Some(&envelope));
        let decoded = decode_control_operation_batch(
            &control,
            TransportBudget::DEFAULT,
            FieldPath::root("control"),
        )
        .unwrap();
        assert_eq!(decoded[0].envelope().kind(), OperationKind::UpdateTask);
        assert_eq!(
            decoded[0].envelope().operation_id().to_bytes().as_slice(),
            envelope.operation_id.as_ref().unwrap().value.as_slice()
        );
        let DecodedOperation::UpdateTask(decoded) = &decoded[0] else {
            panic!("expected original UpdateTask");
        };
        assert_eq!(decoded.request().identity(), target);
        assert!(matches!(
            &decoded.domains()[0],
            super::domain::DecodedTaskDomain::CloseExchangeDestination { .. }
        ));
        let mut mixed = update;
        let Some(novarocks::task_operation::Operation::UpdateTask(request)) = &mut mixed.operation
        else {
            unreachable!();
        };
        request.domains.push(novarocks::TaskDomainUpdate {
            domain: Some(novarocks::task_domain_update::Domain::OpenExchangeEdges(
                novarocks::OpenExchangeEdgesDomain {
                    version: 1,
                    edge_ids: vec![9],
                },
            )),
        });
        assert!(
            encode_control_operation_batch(vec![mixed.clone()], TransportBudget::DEFAULT).is_err()
        );
        assert!(
            decode_ordinary_operation_batch(
                &novarocks::ApplyTaskOperationsRequest {
                    operations: vec![mixed]
                },
                TransportBudget::DEFAULT,
                FieldPath::root("ordinary")
            )
            .is_ok()
        );
    }
    #[test]
    fn small_control_method_preserves_cancel_and_rejects_create() {
        use super::operation::{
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
                    operations: vec![cancel.clone()],
                },
                TransportBudget::DEFAULT,
                FieldPath::root("ordinary"),
            )
            .is_err(),
            "a control mutation cannot silently use the ordinary method"
        );
        let control = encode_control_operation_batch(vec![cancel], TransportBudget::DEFAULT)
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
            encode_control_operation_batch(vec![create], TransportBudget::DEFAULT).is_err(),
            "Create cannot be disguised as a small control command"
        );

        let (_, update_envelope) = envelope(OperationKind::UpdateParticipation);
        let advance = novarocks::TaskOperation {
            envelope: Some(update_envelope.clone()),
            operation: Some(novarocks::task_operation::Operation::UpdateParticipation(
                novarocks::UpdateParticipationRequest {
                    command: Some(
                        novarocks::update_participation_request::Command::AdvanceDomain(
                            novarocks::AdvanceParticipationDomainRequest::default(),
                        ),
                    ),
                },
            )),
        };
        assert!(
            encode_control_operation_batch(vec![advance], TransportBudget::DEFAULT).is_err(),
            "a domain advance cannot use the small control method"
        );
        let renewal = novarocks::TaskOperation {
            envelope: Some(update_envelope),
            operation: Some(novarocks::task_operation::Operation::UpdateParticipation(
                novarocks::UpdateParticipationRequest {
                    command: Some(
                        novarocks::update_participation_request::Command::RenewLease(
                            novarocks::RenewParticipationLeaseRequest::default(),
                        ),
                    ),
                },
            )),
        };
        assert!(
            encode_control_operation_batch(vec![renewal], TransportBudget::DEFAULT).is_ok(),
            "lease renewal belongs to the small control method"
        );
    }

    /// The frontend encodes and the backend decodes, so the two halves have to
    /// agree. Going through the encode side and back is the only check that
    /// catches them drifting apart.
    #[test]
    fn what_the_frontend_encodes_is_what_the_backend_decodes() {
        use super::operation::{
            encode_cancel_task, encode_create_task, encode_operation_batch,
            encode_release_participation, encode_renew_lease,
        };
        use novarocks_execution_contract::task_execution::operation::{
            CancelTask, CreateTask, ReleaseParticipation, RenewParticipationLease,
        };

        let process = backend();
        let identity = identity(2, 3, process);
        let participation = participation(process);

        let wire_descriptor = simple_descriptor(process);
        let descriptor = decode_task_descriptor(&wire_descriptor, FieldPath::root("d"))
            .expect("legal descriptor");

        let create_id = TaskOperationId::new_v7();
        let create = CreateTask::try_new(create_id, participation, descriptor, Vec::new())
            .expect("matching participation");
        let frozen_fragment = FrozenBytes::freeze(frozen_fragment(4).encode_to_vec().into());
        let creation_metadata = FrozenBytes::freeze(
            encode_creation_metadata(
                participation,
                create.descriptor(),
                simple_assignment(),
                Vec::new(),
            )
            .encode_to_vec()
            .into(),
        );
        let cancel_id = TaskOperationId::new_v7();
        let cancel = CancelTask::new(cancel_id, identity, CancelReason::UpstreamNoLongerNeeded);
        let renew_id = TaskOperationId::new_v7();
        let renew = RenewParticipationLease::new(
            renew_id,
            participation,
            LeaseSequence::new(1),
            LeaseValidFor::new(Duration::from_secs(5)).expect("representable"),
        );
        let release_id = TaskOperationId::new_v7();
        let release = ReleaseParticipation::new(release_id, participation);

        let batch = encode_operation_batch(
            vec![
                encode_create_task(create.envelope(), &frozen_fragment, &creation_metadata),
                encode_cancel_task(cancel),
                encode_renew_lease(&renew),
                encode_release_participation(release),
            ],
            TransportBudget::DEFAULT,
        )
        .expect("inside the transport budget");

        let decoded =
            decode_operation_batch(&batch, TransportBudget::DEFAULT, FieldPath::root("batch"))
                .expect("what was encoded must decode");
        assert_eq!(decoded.len(), 4);
        assert_eq!(
            decoded
                .iter()
                .map(|operation| operation.envelope().operation_id())
                .collect::<Vec<_>>(),
            vec![create_id, cancel_id, renew_id, release_id],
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
                OperationKind::UpdateParticipation,
                OperationKind::ReleaseParticipation,
            ]
        );
        match &decoded[0] {
            DecodedOperation::CreateTask(create) => {
                assert_eq!(create.descriptor().identity(), identity);
                assert_eq!(create.request().participation(), participation);
                assert!(
                    create
                        .input()
                        .static_fragment()
                        .bytes()
                        .eq(frozen_fragment.bytes()),
                    "the static carrier arrives exactly as it was frozen"
                );
                let fragment =
                    decode_static_package(create.input().static_fragment(), FieldPath::root("f"))
                        .expect("the winner decodes the frozen fragment");
                assert_eq!(fragment.package().as_ref(), b"opaque fragment package");
            }
            other => panic!("expected a create, got {other:?}"),
        }
        match &decoded[2] {
            DecodedOperation::UpdateParticipation(command) => {
                assert!(
                    !command.may_create(),
                    "a renewal never creates a participation"
                );
                assert_eq!(command.participation(), participation);
            }
            other => panic!("expected a participation update, got {other:?}"),
        }
    }

    #[test]
    fn an_encoded_batch_over_the_budget_is_refused_before_the_wire() {
        use super::operation::{encode_cancel_task, encode_operation_batch};
        use novarocks_execution_contract::task_execution::operation::CancelTask;

        let process = backend();
        let one = encode_cancel_task(CancelTask::new(
            TaskOperationId::new_v7(),
            identity(2, 3, process),
            CancelReason::UpstreamNoLongerNeeded,
        ));
        let over = vec![one; TransportBudget::DEFAULT.max_batch_items() + 1];
        assert_eq!(
            encode_operation_batch(over, TransportBudget::DEFAULT)
                .expect_err("over the item budget")
                .kind(),
            &ProtocolErrorKind::OutOfRange,
            "the sender refuses its own oversized batch rather than shipping it"
        );
        assert!(
            encode_operation_batch(Vec::new(), TransportBudget::DEFAULT).is_err(),
            "an empty batch is not a batch on either side"
        );
    }

    #[test]
    fn a_credential_receipt_reports_its_lease_and_epoch() {
        use super::operation::encode_participation_domain_receipt;
        use novarocks_execution_contract::task_execution::domain::{
            CredentialDomainId, DomainProgression,
        };
        use novarocks_execution_contract::task_execution::operation::ParticipationDomainReceipt;

        let receipt = ParticipationDomainReceipt::Credential {
            credential_domain_id: CredentialDomainId::new(7),
            accepted_epoch: CredentialEpoch::new(4).expect("nonzero"),
            progression: DomainProgression::Apply,
        };
        let encoded =
            encode_participation_domain_receipt(&receipt).expect("an applied receipt encodes");
        match encoded.receipt.expect("a receipt body") {
            novarocks::participation_domain_receipt::Receipt::Credential(credential) => {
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
        assert_eq!(EdgeOpenVersion::FIRST.get(), 1);
        assert!(ExchangeEdgeId::new(0).is_err());
    }

    // -----------------------------------------------------------------------
    // Acknowledgement bodies
    //
    // These close the direction the wire could not previously answer: the
    // frontend could send an operation and read its outcome, but could not
    // read what the backend accepted. An applied create whose body cannot be
    // decoded settles as a missing receipt, which reads to the scheduler as
    // "installed nothing".
    // -----------------------------------------------------------------------

    #[test]
    fn a_neutral_task_domain_encodes_back_to_what_it_was_decoded_from() {
        use super::domain::{decode_task_domain, encode_neutral_task_domain};

        // The frontend holds its domains neutrally, behind a fingerprint. If
        // the encode direction could not project them back, the only way to
        // put one on the wire would be to rebuild it from the neutral fields
        // -- and the split payload has no neutral form at all, so that would
        // silently ship an empty assignment.
        let wire = novarocks::TaskDomainUpdate {
            domain: Some(novarocks::task_domain_update::Domain::SplitAssignment(
                novarocks::TaskSplitAssignmentDomain {
                    assignment: Some(novarocks_proto_models::connector_read::SplitAssignment {
                        plan_node_id: 7,
                        // The terminal marker with no splits: the case a task
                        // that received nothing still has to hear, and the one
                        // whose payload has no neutral form to rebuild from.
                        no_more_splits: true,
                        splits: Vec::new(),
                    }),
                },
            )),
        };
        let decoded =
            decode_task_domain(&wire, FieldPath::root("domain")).expect("a legal assignment");
        let reencoded =
            encode_neutral_task_domain(&decoded.as_neutral(), FieldPath::root("domain"))
                .expect("a decoded domain re-encodes");
        assert_eq!(reencoded, wire, "the round trip changed the request");
    }

    #[test]
    fn every_accepted_domain_receipt_survives_a_round_trip() {
        use super::operation::{
            decode_participation_domain_receipt, decode_task_domain_receipt,
            encode_participation_domain_receipt, encode_task_domain_receipt,
        };
        use novarocks_execution_contract::task_execution::domain::{
            CredentialDomainId, DomainProgression, SplitSequence, SplitWatermark,
        };
        use novarocks_execution_contract::task_execution::operation::{
            ParticipationDomainReceipt, PlanNodeSplitReceipt, TaskDomainReceipt,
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
                TaskDomainReceipt::SplitAssignment {
                    nodes: vec![
                        PlanNodeSplitReceipt::new(
                            PlanNodeId::new(7).expect("nonnegative"),
                            watermark,
                        )
                        .with_queued_splits(3),
                    ],
                    progression,
                },
                TaskDomainReceipt::TaskDynamicFilter {
                    accepted_version: Some(DomainVersion::new(9).expect("nonzero")),
                    progression,
                },
                // Nothing accepted yet is a legal receipt, not a malformed one.
                TaskDomainReceipt::TaskDynamicFilter {
                    accepted_version: None,
                    progression,
                },
                TaskDomainReceipt::OpenExchangeEdges {
                    accepted_version: EdgeOpenVersion::new(6).expect("nonzero"),
                    opened: vec![
                        ExchangeEdgeId::new(1).expect("nonzero"),
                        ExchangeEdgeId::new(4).expect("nonzero"),
                    ],
                    progression,
                },
            ];
            for case in task_cases {
                let encoded =
                    encode_task_domain_receipt(&case).expect("an applied receipt encodes");
                let decoded = decode_task_domain_receipt(&encoded, FieldPath::root("receipt"))
                    .expect("decodes");
                assert_eq!(decoded, case, "a task domain receipt lost information");
            }

            let participation_cases = vec![
                ParticipationDomainReceipt::CatalogBinding {
                    accepted_version: Some(DomainVersion::new(2).expect("nonzero")),
                    progression,
                },
                ParticipationDomainReceipt::SharedDynamicFilter {
                    accepted_version: None,
                    progression,
                },
                ParticipationDomainReceipt::Credential {
                    credential_domain_id: CredentialDomainId::new(7),
                    accepted_epoch: CredentialEpoch::new(4).expect("nonzero"),
                    progression,
                },
            ];
            for case in participation_cases {
                let encoded =
                    encode_participation_domain_receipt(&case).expect("an applied receipt encodes");
                let decoded =
                    decode_participation_domain_receipt(&encoded, FieldPath::root("receipt"))
                        .expect("decodes");
                assert_eq!(
                    decoded, case,
                    "a participation domain receipt lost information"
                );
            }
        }

        let zero_edge_version = novarocks::TaskDomainReceipt {
            receipt: Some(novarocks::task_domain_receipt::Receipt::OpenExchangeEdges(
                novarocks::OpenExchangeEdgesReceipt {
                    opened_edge_ids: vec![1],
                    accepted_version: 0,
                },
            )),
            progression: novarocks::AcceptedDomainProgression::Apply as i32,
        };
        assert!(
            decode_task_domain_receipt(&zero_edge_version, FieldPath::root("receipt"),).is_err(),
            "zero cannot be decoded as an accepted edge-open version"
        );
    }

    #[test]
    fn a_conflicting_domain_never_ships_inside_an_applied_acknowledgement() {
        use super::operation::{
            encode_create_task_ack, encode_participation_domain_receipt,
            encode_task_domain_receipt, encode_update_task_ack,
        };
        use novarocks_execution_contract::task_execution::domain::{
            DomainConflict, DomainProgression,
        };
        use novarocks_execution_contract::task_execution::operation::{
            CreateTaskReceipt, ParticipationDomainReceipt, TaskDomainReceipt, UpdateTaskReceipt,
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
                accepted_version: None,
                progression: DomainProgression::Conflict(conflict),
            };
            assert!(
                encode_task_domain_receipt(&task).is_none(),
                "{conflict:?} must not encode as an accepted task domain"
            );
            let participation = ParticipationDomainReceipt::CatalogBinding {
                accepted_version: None,
                progression: DomainProgression::Conflict(conflict),
            };
            assert!(
                encode_participation_domain_receipt(&participation).is_none(),
                "{conflict:?} must not encode as an accepted participation domain"
            );

            // And the refusal must propagate: an ack whose domain list cannot
            // be encoded must not ship a shortened list, which would read as
            // "that domain was never in the request".
            let process = backend();
            let task_identity = identity(1, 1, process);
            assert!(
                encode_create_task_ack(&CreateTaskReceipt::new(
                    task_identity,
                    vec![task.clone()],
                    TaskStatus::created(task_identity),
                ))
                .is_none(),
                "a create acknowledgement must refuse an unrepresentable domain"
            );
            assert!(
                encode_update_task_ack(&UpdateTaskReceipt::new(task_identity, vec![task]))
                    .is_none(),
                "an update acknowledgement must refuse an unrepresentable domain"
            );
        }
    }

    #[test]
    fn an_acknowledgement_for_another_task_is_not_this_task_s_proof() {
        use super::operation::{
            decode_create_task_ack, decode_participation_ack, decode_update_task_ack,
            encode_create_task_ack, encode_participation_ack, encode_update_task_ack,
        };
        use novarocks_execution_contract::task_execution::operation::{
            CreateTaskReceipt, ParticipationReceipt, UpdateTaskReceipt,
        };

        let process = backend();
        let mine = identity(1, 1, process);
        let theirs = identity(1, 2, process);

        let create = encode_create_task_ack(&CreateTaskReceipt::new(
            theirs,
            Vec::new(),
            TaskStatus::created(theirs),
        ))
        .expect("an applied create encodes");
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

        let update = encode_update_task_ack(&UpdateTaskReceipt::new(theirs, Vec::new()))
            .expect("an applied update encodes");
        assert_eq!(
            decode_update_task_ack(&update, mine, FieldPath::root("ack"))
                .expect_err("an update acknowledgement for another task is refused")
                .kind(),
            &ProtocolErrorKind::InvalidValue
        );

        let my_participation = participation(process);
        let their_participation = participation(process);
        let ack = encode_participation_ack(
            &ParticipationReceipt::new(their_participation, ParticipationState::Active),
            None,
        )
        .expect("an active receipt encodes");
        assert_eq!(
            decode_participation_ack(&ack, my_participation, FieldPath::root("ack"))
                .expect_err("a participation acknowledgement for another participation is refused")
                .kind(),
            &ProtocolErrorKind::InvalidValue
        );
        let (receipt, cause) =
            decode_participation_ack(&ack, their_participation, FieldPath::root("ack"))
                .expect("its own acknowledgement decodes");
        assert_eq!(receipt.state(), ParticipationState::Active);
        assert!(cause.is_none(), "an active participation has no cause");
    }

    #[test]
    fn quiesce_control_and_membership_round_trip() {
        use super::operation::{
            DecodedOperation, decode_control_operation_batch, decode_quiesce_ack,
            encode_control_operation_batch, encode_quiesce_ack, encode_quiesce_participation,
        };
        use novarocks_execution_contract::task_execution::operation::{
            QuiesceParticipation, QuiesceParticipationReceipt,
        };

        let backend = backend();
        let participation = participation(backend);
        let request = QuiesceParticipation::new(TaskOperationId::new_v7(), participation);
        let batch = encode_control_operation_batch(
            vec![encode_quiesce_participation(request)],
            TransportBudget::DEFAULT,
        )
        .expect("quiesce is a small control");
        let decoded = decode_control_operation_batch(
            &batch,
            TransportBudget::DEFAULT,
            FieldPath::root("control"),
        )
        .expect("control decodes");
        assert!(
            matches!(&decoded[0], DecodedOperation::QuiesceParticipation(value) if value.participation() == participation)
        );

        let receipt = QuiesceParticipationReceipt::new(
            participation,
            1,
            Vec::new(),
            ParticipationState::Quiescing,
        );
        let wire = encode_quiesce_ack(&receipt).expect("closing state encodes");
        assert_eq!(
            decode_quiesce_ack(&wire, FieldPath::root("ack")).expect("receipt decodes"),
            receipt
        );
    }

    #[test]
    fn unsupported_task_failure_round_trips_category_and_both_phases() {
        use novarocks_execution_contract::TaskFailurePhase;
        for (phase, installed) in [
            (TaskFailurePhase::Preparation, false),
            (TaskFailurePhase::Execution, true),
        ] {
            let failed = TaskStatus::try_new_with_installed(
                identity(2, 3, backend()),
                TaskStatusVersion::new(2).unwrap(),
                TaskState::Failed,
                Some(TerminationDetail::Failed(TaskFailure::new_in_phase(
                    novarocks_execution_contract::failure::FailureFact::new(
                        novarocks_execution_contract::failure::FailureClass::Unsupported,
                        novarocks_execution_contract::failure::FailureReason::new(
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
        use novarocks_execution_contract::operation::{
            DomainFailureOutcome, OperationDomainFailure, OperationResult,
        };
        let fact = complete_canonical_fact();
        let operation = TaskOperationId::new_v7();
        for outcome in [
            DomainFailureOutcome::InvalidStateOrRequest,
            DomainFailureOutcome::ResourceExhausted,
            DomainFailureOutcome::DomainConflict,
        ] {
            let failure = OperationDomainFailure::new(
                fact,
                SafeDetail::new("producer-safe refusal").unwrap(),
            );
            let wire = super::operation::encode_receipt(
                operation,
                OperationResult::DomainFailure {
                    outcome,
                    failure: failure.clone(),
                },
            );
            let bytes = wire.encode_to_vec();
            let wire = novarocks::TaskOperationReceipt::decode(bytes.as_slice()).unwrap();
            let header =
                super::operation::decode_receipt_header(&wire, FieldPath::root("receipt")).unwrap();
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
        use novarocks_execution_contract::operation::{
            DomainFailureOutcome, OperationDomainFailure, OperationResult,
        };
        let operation = TaskOperationId::new_v7();
        let valid = super::operation::encode_receipt(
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
                    4 => domain.outcome = novarocks::TaskOperationOutcome::PreparationBusy as i32,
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
                super::operation::decode_receipt_header(&wire, FieldPath::root("receipt")).is_err(),
                "case {case}"
            );
        }
        // Normal protocol deferral has no failure and remains in its own branch.
        let wire = super::operation::encode_receipt(
            operation,
            OperationResult::Verdict {
                outcome: OperationOutcome::PreparationBusy,
                detail: None,
                acknowledgement: None,
            },
        );
        let header =
            super::operation::decode_receipt_header(&wire, FieldPath::root("receipt")).unwrap();
        assert!(matches!(
            header.result(),
            OperationResult::Verdict {
                outcome: OperationOutcome::PreparationBusy,
                ..
            }
        ));
    }

    fn canonical_status(fact: novarocks_execution_contract::failure::FailureFact) -> TaskStatus {
        TaskStatus::try_new_with_installed(
            identity(2, 3, backend()),
            TaskStatusVersion::new(2).unwrap(),
            TaskState::Failed,
            Some(TerminationDetail::Failed(TaskFailure::new_in_phase(
                fact,
                SafeDetail::new("producer redacted detail").unwrap(),
                novarocks_execution_contract::TaskFailurePhase::Preparation,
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
    fn complete_canonical_fact() -> novarocks_execution_contract::failure::FailureFact {
        use novarocks_execution_contract::failure::*;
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
    fn canonical_failure_facts_survive_status_and_final_info_protobuf_bytes() {
        use super::status::{decode_final_task_info, encode_final_task_info};
        use novarocks_execution_contract::failure::*;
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
            let info = novarocks_execution_contract::FinalTaskInfo::try_new(
                status.identity(),
                status,
                Vec::new(),
                false,
            )
            .unwrap();
            let bytes = encode_final_task_info(&info).encode_to_vec();
            let decoded_wire = novarocks::FinalTaskInfo::decode(bytes.as_slice()).unwrap();
            assert_eq!(
                decode_final_task_info(
                    info.final_status().identity(),
                    &decoded_wire,
                    FieldPath::root("final_info")
                )
                .unwrap(),
                info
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
        use novarocks_execution_contract::failure::*;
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
                novarocks_execution_contract::failure::FailureFact::new(
                    novarocks_execution_contract::failure::FailureClass::Invariant,
                    novarocks_execution_contract::failure::FailureReason::new(
                        std::num::NonZeroU16::new(u16::MAX).unwrap(),
                        std::num::NonZeroU16::new(3).unwrap(),
                    ),
                ),
                SafeDetail::truncating("invalid preparation"),
                novarocks_execution_contract::TaskFailurePhase::Preparation,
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
    fn quiesce_wire_rejects_invalid_fence_state_and_membership() {
        use super::operation::{decode_quiesce_ack, encode_quiesce_ack};
        use novarocks_execution_contract::task_execution::operation::QuiesceParticipationReceipt;
        let process = backend();
        let participation_ref = participation(process);
        let task = identity(2, 3, process);
        let wire = encode_quiesce_ack(&QuiesceParticipationReceipt::new(
            participation_ref,
            1,
            vec![task],
            ParticipationState::Quiescing,
        ))
        .unwrap();
        assert!(decode_quiesce_ack(&wire, FieldPath::root("valid")).is_ok());
        let mut invalid = wire.clone();
        invalid.fence_version = 0;
        assert!(decode_quiesce_ack(&invalid, FieldPath::root("zero_fence")).is_err());
        invalid = wire.clone();
        invalid.state = novarocks::ParticipationState::Active as i32;
        assert!(decode_quiesce_ack(&invalid, FieldPath::root("active_fence")).is_err());
        invalid = wire.clone();
        invalid
            .accepted_tasks
            .push(invalid.accepted_tasks[0].clone());
        assert!(decode_quiesce_ack(&invalid, FieldPath::root("duplicate")).is_err());
        invalid = wire.clone();
        invalid.accepted_tasks[0] = encode_task_identity(identity(2, 3, backend()));
        assert!(decode_quiesce_ack(&invalid, FieldPath::root("foreign_member")).is_err());
        invalid = wire;
        invalid.accepted_tasks = vec![
            invalid.accepted_tasks[0].clone();
            TransportBudget::DEFAULT.max_tasks_per_participation() + 1
        ];
        assert!(decode_quiesce_ack(&invalid, FieldPath::root("oversized_membership")).is_err());
    }

    #[test]
    fn a_terminated_participation_reports_why_rather_than_dropping_it() {
        use super::operation::{
            decode_participation_ack, decode_release_ack, encode_participation_ack,
            encode_release_ack,
        };
        use novarocks_execution_contract::task_execution::operation::ParticipationReceipt;

        // The cause is the only statement of why a participation the frontend still
        // believed in is gone. Validating and discarding it would leave the
        // frontend with a terminal state and no reason.
        let process = backend();
        let participation_ref = participation(process);
        let ack = encode_participation_ack(
            &ParticipationReceipt::new(participation_ref, ParticipationState::TerminalRetained),
            Some(AbortCause::LeaseExpired),
        )
        .expect("a terminally retained receipt encodes");
        let (receipt, cause) =
            decode_participation_ack(&ack, participation_ref, FieldPath::root("ack"))
                .expect("decodes");
        assert_eq!(receipt.state(), ParticipationState::TerminalRetained);
        assert_eq!(cause, Some(AbortCause::LeaseExpired));

        // The release acknowledgement answers the same question, so it must
        // not be the one path that validates the cause and throws it away.
        let mut release = encode_release_ack(
            participation_ref,
            ReleaseOutcome::AlreadyTerminal,
            ParticipationState::TerminalRetained,
            None,
        )
        .expect("a terminally retained release encodes");
        release.termination_cause = Some(super::operation::encode_abort_cause_field(
            AbortCause::LeaseExpired,
        ));
        let decoded = decode_release_ack(&release, FieldPath::root("ack")).expect("decodes");
        let (acked, outcome, state, cause) = (
            decoded.participation,
            decoded.outcome,
            decoded.state,
            decoded.termination_cause,
        );
        assert!(
            decoded.runtime_filter.is_none(),
            "a release that sealed no participant carries no contribution"
        );

        // The release acknowledgement is the only message that carries a
        // backend's terminal runtime-filter observation. A codec that dropped
        // it would leave every part of the carrier correct and the frontend
        // with nothing.
        let sealed = novarocks_proto_codec::lifecycle::terminal::QueryTerminalProfileContributionTelemetry::parse(
            novarocks::QueryTerminalProfileContributionTelemetry {
                telemetry: Some(
                    novarocks::query_terminal_profile_contribution_telemetry::Telemetry::Available(
                        novarocks::QueryTerminalProfileContributionV1 {
                            version: novarocks_proto_codec::lifecycle::terminal::QUERY_TERMINAL_PROFILE_CONTRIBUTION_VERSION_V1,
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
        let carried = encode_release_ack(
            participation_ref,
            ReleaseOutcome::Released,
            ParticipationState::TerminalRetained,
            Some(&sealed),
        )
        .expect("a release carrying a contribution encodes");
        assert_eq!(
            decode_release_ack(&carried, FieldPath::root("ack"))
                .expect("decodes")
                .runtime_filter
                .expect("the contribution survives the round trip"),
            sealed
        );

        // A contribution that does not satisfy the terminal contract is
        // refused on the release that carried it, not discovered several hops
        // later.
        let mut malformed = carried.clone();
        malformed.runtime_filter =
            Some(novarocks::QueryTerminalProfileContributionTelemetry { telemetry: None });
        assert!(
            decode_release_ack(&malformed, FieldPath::root("ack")).is_err(),
            "an empty telemetry oneof is neither available nor unavailable"
        );
        assert_eq!(acked, participation_ref);
        assert_eq!(outcome, ReleaseOutcome::AlreadyTerminal);
        assert_eq!(state, ParticipationState::TerminalRetained);
        assert_eq!(cause, Some(AbortCause::LeaseExpired));
    }
}

pub mod root_result;
