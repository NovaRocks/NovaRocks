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

//! Cross-check the borrowed invoice against the original operation and method
//! codecs. These fixtures create no RPC execution or resource authority.
use super::wire_size as size;
use super::*;
use crate::domain::MANAGED_CATALOG_DOMAIN_TAG;
use crate::domain::{WireContent, WireCredential, stored_credential, stored_message};
use novarocks_execution_types::task_execution::{
    domain::{
        ContentFingerprint, CredentialDomainId, CredentialEpoch, DomainVersion, EdgeOpenVersion,
        ExchangeEdgeId, PlanNodeId, SplitOffer,
    },
    lease::LeaseSequence,
    operation::{
        CredentialUpdate, ParticipationDomainUpdate, SplitAssignmentIntent, TaskDomainUpdate,
    },
    status::{AbortCause, CancelReason},
};
use novarocks_execution_types::{StageId, TaskId};
use novarocks_proto::{catalog, filter};
use std::time::Duration;

fn pair(bound: u32) -> (ParticipationRef, TaskIdentity) {
    let (participation, task) = super::observation_test_identity();
    (
        participation,
        TaskIdentity::new(
            task.query_execution_id(),
            StageId::new(bound).unwrap(),
            TaskId::new(bound).unwrap(),
            task.worker_process_id(),
        ),
    )
}
fn ordinary(invoice: size::SizeResult, actual: novarocks::TaskOperation) {
    let item = invoice.unwrap();
    assert_eq!(item, actual.encoded_len());
    let batch = encode_operation_batch(vec![actual], TransportBudget::DEFAULT).unwrap();
    assert_eq!(size::batch_item(item).unwrap(), batch.encoded_len());
}
fn control(invoice: size::SizeResult, actual: novarocks::TaskOperation) {
    let batch = encode_control_operation_batch(vec![actual], TransportBudget::DEFAULT).unwrap();
    assert_eq!(invoice.unwrap(), batch.operations[0].encoded_len());
    assert_eq!(
        size::batch_item(invoice.unwrap()).unwrap(),
        batch.encoded_len()
    );
}
fn catalog(width: usize) -> catalog::ParticipationCatalogAssignment {
    use catalog::participation_catalog_assignment::Mode;
    let handles = (width != 0)
        .then(|| catalog::CatalogHandle {
            catalog_name: "c".repeat(width),
            version: vec![0x71; 32],
        })
        .into_iter()
        .collect();
    catalog::ParticipationCatalogAssignment {
        mode: Some(Mode::StaticHandles(catalog::CatalogHandles { handles })),
    }
}
fn contribution(value: u32) -> novarocks::RuntimeFilterContribution {
    novarocks::RuntimeFilterContribution {
        participant_id: value,
        ..Default::default()
    }
}
fn descriptor(epoch: u64, width: usize) -> novarocks::CredentialLeaseDescriptor {
    use novarocks_connector_api::connector::{
        CredentialLeaseDescriptor, CredentialLeaseId, CredentialLeaseProvider,
    };
    use novarocks_connector_types::{
        CatalogHandle, CatalogVersion, ConnectorInstanceId, StorageAccessDomainId,
        StorageCredentialScopePrefix,
    };
    // Same original typed descriptor factory as domain.rs::descriptor_for.
    crate::lifecycle::encode_credential_lease_descriptor(
        &CredentialLeaseDescriptor::try_new(
            CredentialLeaseId::try_from_bytes([1; 16]).unwrap(),
            epoch,
            CatalogHandle::new(
                ConnectorInstanceId::parse("warehouse").unwrap(),
                CatalogVersion::from_bytes([7; 32]),
            ),
            CredentialLeaseProvider::S3,
            vec![
                StorageCredentialScopePrefix::try_from_normalized(&format!(
                    "s3://bucket/{}",
                    "x".repeat(width.min(
                        novarocks_connector_types::MAX_STORAGE_CREDENTIAL_SCOPE_PREFIX_BYTES
                            - "s3://bucket/".len(),
                    ))
                ))
                .unwrap(),
            ],
            99,
            true,
            None,
            StorageAccessDomainId::from_bytes([8; 32]),
        )
        .unwrap(),
    )
}
fn credential(value: u64, nonempty: bool) -> CredentialUpdate {
    let descriptors = if nonempty {
        vec![descriptor(value.max(1), value as usize)]
    } else {
        vec![]
    };
    CredentialUpdate::new(
        CredentialDomainId::new(value),
        CredentialEpoch::new(value.max(1)).unwrap(),
        Arc::new(WireCredential::decode(&descriptors, FieldPath::root("credential")).unwrap()),
    )
}
fn establish_request(
    participation: ParticipationRef,
    catalog: Arc<dyn CodecOwnedContent>,
    filter: Arc<dyn CodecOwnedContent>,
    options: Arc<dyn CodecOwnedContent>,
    credential: CredentialUpdate,
    wait: u64,
) -> EstablishParticipation {
    EstablishParticipation::new(
        novarocks_execution_types::testkit::task_operation_id(),
        participation,
        AdmissionTicketId::try_from_bytes([0x61; 16]).unwrap(),
        catalog,
        filter,
        options,
        credential,
        LeaseValidFor::new(Duration::from_millis(wait)).unwrap(),
        novarocks_execution_types::OperationIdentity::Background,
    )
}
fn encoded_establish(value: &EstablishParticipation, now: Instant) -> novarocks::TaskOperation {
    let catalog =
        stored_message::<catalog::ParticipationCatalogAssignment>(value.catalog_binding().as_ref())
            .unwrap();
    let filter = stored_message::<novarocks::RuntimeFilterContribution>(
        value.initial_runtime_filter().as_ref(),
    )
    .unwrap()
    .clone();
    let options =
        *stored_message::<novarocks::QueryOptions>(value.query_options().as_ref()).unwrap();
    let material = stored_credential(value.initial_credential().material().as_ref()).unwrap();
    encode_establish_participation(
        value,
        catalog,
        filter,
        novarocks::ParticipationCredentialDomain {
            credential_domain_id: value.initial_credential().credential_domain_id().get(),
            epoch: value.initial_credential().epoch().get(),
            descriptors: material.descriptors().to_vec(),
        },
        options,
        now,
    )
}

#[test]
fn establish_projects_the_same_deadline_bytes_at_the_same_send_time() {
    use crate::ProtocolErrorKind;
    use novarocks::task_operation::Operation;
    use novarocks::update_participation_request::Command;

    let (participation, _) = pair(1);
    let sent_at = Instant::now() + Duration::from_secs(1);
    let received_at = sent_at + Duration::from_secs(11);
    let path = FieldPath::root("batch");
    let cases = [
        (None, None, None),
        (None, Some(sent_at - Duration::from_millis(1)), Some(0)),
        // An Internal computation can inherit a deadline without a session limit.
        (
            None,
            Some(sent_at + Duration::from_micros(30_000_123)),
            Some(30_000),
        ),
        (
            Some(8),
            Some(sent_at + Duration::from_micros(8_999)),
            Some(8),
        ),
    ];
    for (limit, deadline, remaining_ms) in cases {
        let request = establish_request(
            participation,
            Arc::new(WireContent::new(MANAGED_CATALOG_DOMAIN_TAG, catalog(0))),
            Arc::new(WireContent::new(
                ESTABLISH_FILTER_DOMAIN_TAG,
                contribution(1),
            )),
            Arc::new(WireContent::new(
                ESTABLISH_QUERY_OPTIONS_DOMAIN_TAG,
                novarocks::QueryOptions {
                    query_max_run_time_ms: limit,
                    ..Default::default()
                },
            )),
            credential(1, false),
            30_000,
        )
        .with_query_deadline(deadline);
        let encoded = encoded_establish(&request, sent_at);
        assert_eq!(
            encoded.encode_to_vec(),
            encoded_establish(&request, sent_at).encode_to_vec()
        );
        assert_eq!(size::establish(&request).unwrap(), encoded.encoded_len());
        let Some(Operation::UpdateParticipation(update)) = &encoded.operation else {
            panic!("expected an UpdateParticipation");
        };
        let Some(Command::Establish(wire)) = &update.command else {
            panic!("expected an Establish");
        };
        assert_eq!(wire.query_deadline_remaining_ms, remaining_ms);

        let mut batch = encode_operation_batch(vec![encoded], TransportBudget::DEFAULT).unwrap();
        let decoded =
            decode_operation_batch(&batch, TransportBudget::DEFAULT, path.clone(), received_at)
                .expect("the receiver restores the deadline from its own local clock");
        let DecodedOperation::UpdateParticipation(operation) = &decoded[0] else {
            panic!("expected an UpdateParticipation");
        };
        let Some(UpdateParticipation::Establish(establish)) = operation.as_neutral() else {
            panic!("expected an Establish");
        };
        assert_eq!(
            establish.query_deadline(),
            remaining_ms.map(|ms| received_at + Duration::from_millis(ms)),
        );

        if let Some(limit) = limit {
            for invalid_budget in [None, Some(limit + 1)] {
                let Some(Operation::UpdateParticipation(update)) =
                    &mut batch.operations[0].operation
                else {
                    panic!("expected an UpdateParticipation");
                };
                let Some(Command::Establish(wire)) = &mut update.command else {
                    panic!("expected an Establish");
                };
                wire.query_deadline_remaining_ms = invalid_budget;
                let error = decode_operation_batch(
                    &batch,
                    TransportBudget::DEFAULT,
                    path.clone(),
                    received_at,
                )
                .unwrap_err();
                assert_eq!(error.kind(), &ProtocolErrorKind::InvalidValue);
                assert_eq!(
                    error.path(),
                    &path
                        .field("operations")
                        .index(0)
                        .field("update_participation")
                        .field("establish")
                        .field("query_deadline_remaining_ms"),
                );
            }
        }
    }
}

#[test]
fn acquire_establish_and_renew_match_original_wire_at_scalar_and_nested_length_boundaries() {
    for value in [1u32, 127, 128, 16383, 16384] {
        let (participation, _) = pair(value);
        let acquire=AcquireParticipationAdmissionTicket::new(novarocks_execution_types::testkit::task_operation_id(),participation,
            LeaseValidFor::new(Duration::from_millis(value as u64)).unwrap(),
            novarocks_execution_types::task_execution::identity::AdmissionEpochCapability::try_from_bytes([0x62;16]).unwrap());
        ordinary(
            size::acquire(acquire),
            encode_acquire_participation_admission_ticket(acquire),
        );
        for sequence in [0, value as u64] {
            let renew = RenewParticipationLease::new(
                novarocks_execution_types::testkit::task_operation_id(),
                participation,
                LeaseSequence::new(sequence),
                LeaseValidFor::new(Duration::from_millis(value as u64)).unwrap(),
            );
            ordinary(size::renew(&renew, false), encode_renew_lease(&renew));
            control(size::renew(&renew, true), encode_renew_lease(&renew));
        }
    }
    for width in [0usize, 1, 127, 128, 16383, 16384] {
        let (participation, _) = pair(1);
        let options = novarocks::QueryOptions {
            node_query_memory_limit_bytes: Some(width as i64),
            pipeline_dop: if width == 0 { 0 } else { 128 },
            ..Default::default()
        };
        let value = establish_request(
            participation,
            Arc::new(WireContent::new(MANAGED_CATALOG_DOMAIN_TAG, catalog(width))),
            Arc::new(WireContent::new(
                ESTABLISH_FILTER_DOMAIN_TAG,
                contribution(width as u32),
            )),
            Arc::new(WireContent::new(
                ESTABLISH_QUERY_OPTIONS_DOMAIN_TAG,
                options,
            )),
            credential(width as u64, width != 0),
            width.max(1) as u64,
        );
        ordinary(
            size::establish(&value),
            encoded_establish(&value, Instant::now()),
        );
        // Initial LeaseSequence is genuinely zero; optional default messages
        // remain present, while their scalar/empty repeated fields are omitted.
        assert_eq!(value.initial_lease_sequence(), LeaseSequence::INITIAL);
    }
}

#[test]
fn managed_catalog_assignments_have_exact_establish_and_advance_wire_sizes() {
    use catalog::participation_catalog_assignment::Mode;
    use novarocks_execution_types::CatalogManagementMode;

    let handles = catalog::CatalogHandles {
        handles: vec![catalog::CatalogHandle {
            catalog_name: "lake".into(),
            version: vec![7; 32],
        }],
    };
    let property = |key: &str, value: &str| catalog::CatalogProperty {
        key: key.into(),
        value: value.into(),
    };
    let definition = catalog::DevelopmentCatalogDefinition {
        handle: Some(handles.handles[0].clone()),
        provider_id: "iceberg".into(),
        config_format_version: 1,
        execution_properties: vec![
            property("iceberg.catalog.type", "rest"),
            property("uri", "http://catalog.example"),
        ],
    };
    for (mode, expected) in [
        (
            Mode::StaticHandles(catalog::CatalogHandles::default()),
            CatalogManagementMode::Static,
        ),
        (
            Mode::StaticHandles(handles.clone()),
            CatalogManagementMode::Static,
        ),
        (
            Mode::DevMemory(catalog::DevelopmentCatalogAssignment {
                required_handles: Some(handles.clone()),
                definitions: vec![definition.clone()],
            }),
            CatalogManagementMode::DevMemory,
        ),
    ] {
        let (participation, _) = pair(1);
        let catalog = catalog::ParticipationCatalogAssignment { mode: Some(mode) };
        let content: Arc<dyn CodecOwnedContent> =
            Arc::new(WireContent::new(MANAGED_CATALOG_DOMAIN_TAG, catalog));
        let value = establish_request(
            participation,
            Arc::clone(&content),
            Arc::new(WireContent::new(
                ESTABLISH_FILTER_DOMAIN_TAG,
                contribution(0),
            )),
            Arc::new(WireContent::new(
                ESTABLISH_QUERY_OPTIONS_DOMAIN_TAG,
                novarocks::QueryOptions::default(),
            )),
            credential(1, false),
            1000,
        )
        .with_required_task_catalogs(true);
        let actual = encoded_establish(&value, Instant::now());
        let DecodedOperation::UpdateParticipation(decoded) =
            decode_operation(&actual, FieldPath::root("request"), Instant::now()).unwrap()
        else {
            panic!("encoded Establish must decode as an update");
        };
        let DecodedUpdateParticipation::Establish(decoded) = &decoded else {
            panic!("encoded Establish must stay an Establish");
        };
        assert_eq!(decoded.catalog_assignment_mode(), expected);
        ordinary(size::establish(&value), actual);

        let domain = ParticipationDomainUpdate::CatalogBinding {
            version: DomainVersion::new(1).unwrap(),
            payload: Arc::clone(&content),
        };
        let wire =
            crate::domain::encode_neutral_participation_domain(&domain, FieldPath::root("domain"))
                .unwrap();
        let decoded =
            crate::domain::decode_participation_domain(&wire, FieldPath::root("domain")).unwrap();
        let ParticipationDomainUpdate::CatalogBinding { payload, .. } = decoded.as_neutral() else {
            panic!("catalog Advance must retain its original domain");
        };
        assert_eq!(content.fingerprint(), payload.fingerprint());
        assert_eq!(
            wire.encoded_len(),
            size::participation_domain(&domain).unwrap()
        );
        let advance = AdvanceParticipationDomain::new(
            novarocks_execution_types::testkit::task_operation_id(),
            participation,
            domain,
        );
        ordinary(
            size::advance(&advance),
            encode_advance_participation_domain(&advance, wire),
        );
    }
}

#[test]
fn catalog_wire_rejects_absent_carriers_and_bad_dev_replay_without_value_details() {
    use crate::catalog::ParticipationCatalogAssignment;
    use catalog::participation_catalog_assignment::Mode;
    let path = FieldPath::root("catalog");
    assert!(decode_catalog_assignment(None, path.clone()).is_err());
    let handle = catalog::CatalogHandle {
        catalog_name: "lake".into(),
        version: vec![1; 32],
    };
    let dev = |handle: catalog::CatalogHandle, supplied: catalog::CatalogHandle, value: &str| {
        catalog::ParticipationCatalogAssignment {
            mode: Some(Mode::DevMemory(catalog::DevelopmentCatalogAssignment {
                required_handles: Some(catalog::CatalogHandles {
                    handles: vec![handle],
                }),
                definitions: vec![catalog::DevelopmentCatalogDefinition {
                    handle: Some(supplied),
                    provider_id: "iceberg".into(),
                    config_format_version: 1,
                    execution_properties: vec![
                        catalog::CatalogProperty {
                            key: "iceberg.catalog.type".into(),
                            value: "rest".into(),
                        },
                        catalog::CatalogProperty {
                            key: "uri".into(),
                            value: value.into(),
                        },
                    ],
                }],
            })),
        }
    };
    let mut wrong = handle.clone();
    wrong.version.fill(2);
    assert!(
        ParticipationCatalogAssignment::from_proto(
            &dev(handle.clone(), wrong, "http://catalog.example"),
            path.clone()
        )
        .is_err()
    );
    let forbidden = "http://user:secret-marker@catalog.example";
    let error =
        ParticipationCatalogAssignment::from_proto(&dev(handle.clone(), handle, forbidden), path)
            .unwrap_err();
    assert!(!error.to_string().contains("secret-marker"));
}

#[test]
fn all_three_participation_domain_advances_match_their_original_codec() {
    for value in [1u64, 127, 128, 16383, 16384] {
        let (participation, _) = pair(1);
        let domains = [
            ParticipationDomainUpdate::CatalogBinding {
                version: DomainVersion::new(value).unwrap(),
                payload: Arc::new(WireContent::new(
                    b"size.catalog",
                    catalog(if value == 1 { 0 } else { value as usize }),
                )),
            },
            ParticipationDomainUpdate::SharedDynamicFilter {
                version: DomainVersion::new(value).unwrap(),
                payload: Arc::new(WireContent::new(
                    b"size.filter",
                    contribution(if value == 1 { 0 } else { value as u32 }),
                )),
            },
            ParticipationDomainUpdate::Credential(credential(value, value != 1)),
        ];
        for domain in domains {
            let wire = crate::domain::encode_neutral_participation_domain(
                &domain,
                FieldPath::root("domain"),
            )
            .unwrap();
            assert_eq!(
                size::participation_domain(&domain).unwrap(),
                wire.encoded_len()
            );
            let request = AdvanceParticipationDomain::new(
                novarocks_execution_types::testkit::task_operation_id(),
                participation,
                domain,
            );
            ordinary(
                size::advance(&request),
                encode_advance_participation_domain(&request, wire),
            );
        }
    }
}

#[test]
fn update_all_four_domains_and_control_close_match_original_projection() {
    for bound in [1u32, 127, 128, 16383, 16384] {
        let (_, identity) = pair(bound);
        let split = TaskDomainUpdate::SplitAssignment(SplitAssignmentIntent::new(
            PlanNodeId::new(0).unwrap(),
            SplitOffer::Seal,
            Arc::new(WireContent::new(
                b"size.split",
                novarocks_proto::connector_read::SplitAssignment {
                    plan_node_id: if bound == 1 { 0 } else { bound as i32 },
                    splits: vec![],
                    no_more_splits: bound != 1,
                },
            )),
        ));
        let dynamic = TaskDomainUpdate::TaskDynamicFilter {
            version: DomainVersion::new(bound as u64).unwrap(),
            payload: Arc::new(WireContent::new(
                b"size.dynamic",
                filter::RuntimeFilterEnvelope {
                    schema_digest: vec![0x71; if bound == 1 { 0 } else { 32 }],
                    payload: vec![0x42; if bound == 1 { 0 } else { bound as usize }],
                    ..Default::default()
                },
            )),
        };
        let edges = TaskDomainUpdate::OpenExchangeEdges {
            version: EdgeOpenVersion::new(bound).unwrap(),
            edges: vec![
                ExchangeEdgeId::new(bound).unwrap(),
                ExchangeEdgeId::new(bound + 1).unwrap(),
            ],
        };
        let close = TaskDomainUpdate::CloseExchangeDestination {
            version: DomainVersion::new(bound as u64).unwrap(),
            edge: ExchangeEdgeId::new(bound).unwrap(),
            destination: identity,
        };
        let all = vec![split, dynamic, edges, close];
        let original = all
            .iter()
            .map(|domain| {
                crate::domain::encode_neutral_task_domain(domain, FieldPath::root("domain"))
                    .unwrap()
            })
            .collect();
        let request = UpdateTask::try_new(
            novarocks_execution_types::testkit::task_operation_id(),
            identity,
            all.clone(),
        )
        .unwrap();
        ordinary(
            size::update(&request, false),
            encode_update_task(&request, original),
        );
        for domain in all {
            let wire =
                crate::domain::encode_neutral_task_domain(&domain, FieldPath::root("domain"))
                    .unwrap();
            assert_eq!(size::task_domain(&domain).unwrap(), wire.encoded_len());
            let control_close =
                matches!(&domain, TaskDomainUpdate::CloseExchangeDestination { .. });
            let request = UpdateTask::try_new(
                novarocks_execution_types::testkit::task_operation_id(),
                identity,
                vec![domain],
            )
            .unwrap();
            ordinary(
                size::update(&request, false),
                encode_update_task(&request, vec![wire.clone()]),
            );
            if control_close {
                control(
                    size::update(&request, true),
                    encode_update_task(&request, vec![wire]),
                );
            } else {
                assert_eq!(
                    size::update(&request, true),
                    Err(size::WireSizeError::NotCodecProduced)
                );
                assert!(
                    encode_control_operation_batch(
                        vec![encode_update_task(&request, vec![wire])],
                        TransportBudget::DEFAULT
                    )
                    .is_err()
                );
            }
        }
    }
    let (_, identity) = pair(1);
    for count in [0usize, 1, 63, 64, 127, 128, 256] {
        let domain = TaskDomainUpdate::OpenExchangeEdges {
            version: EdgeOpenVersion::FIRST,
            edges: (1..=count)
                .map(|id| ExchangeEdgeId::new(id as u32).unwrap())
                .collect(),
        };
        let wire =
            crate::domain::encode_neutral_task_domain(&domain, FieldPath::root("packed")).unwrap();
        assert_eq!(size::task_domain(&domain).unwrap(), wire.encoded_len());
    }
    for count in [1usize, 2, 127, 128, 256] {
        let domains = (1..=count)
            .map(|id| TaskDomainUpdate::CloseExchangeDestination {
                version: DomainVersion::FIRST,
                edge: ExchangeEdgeId::new(id as u32).unwrap(),
                destination: identity,
            })
            .collect::<Vec<_>>();
        let original = domains
            .iter()
            .map(|domain| {
                crate::domain::encode_neutral_task_domain(domain, FieldPath::root("close")).unwrap()
            })
            .collect();
        let request = UpdateTask::try_new(
            novarocks_execution_types::testkit::task_operation_id(),
            identity,
            domains,
        )
        .unwrap();
        control(
            size::update(&request, true),
            encode_update_task(&request, original),
        );
    }
    assert!(
        UpdateTask::try_new(
            novarocks_execution_types::testkit::task_operation_id(),
            identity,
            vec![]
        )
        .is_err()
    );
    let empty = TaskDomainUpdate::OpenExchangeEdges {
        version: EdgeOpenVersion::FIRST,
        edges: vec![],
    };
    let wire =
        crate::domain::encode_neutral_task_domain(&empty, FieldPath::root("domain")).unwrap();
    assert_eq!(size::task_domain(&empty).unwrap(), wire.encoded_len());
    // Size observation does not bypass the original nonempty edge-set gate.
    assert!(
        UpdateTask::try_new(
            novarocks_execution_types::testkit::task_operation_id(),
            identity,
            vec![empty]
        )
        .is_err()
    );
}

#[test]
fn cancel_abort_release_and_quiesce_match_both_real_method_codecs() {
    for bound in [1u32, 127, 128, 16383, 16384] {
        let (participation, identity) = pair(bound);
        let cancel = CancelTask::new(
            novarocks_execution_types::testkit::task_operation_id(),
            identity,
            CancelReason::UpstreamNoLongerNeeded,
        );
        ordinary(size::cancel(cancel, false), encode_cancel_task(cancel));
        control(size::cancel(cancel, true), encode_cancel_task(cancel));
        for cause in [
            AbortCause::QueryFailed,
            AbortCause::LeaseExpired,
            AbortCause::PeerTaskFailed,
        ] {
            let abort = AbortParticipation::new(
                novarocks_execution_types::testkit::task_operation_id(),
                participation,
                cause,
            );
            ordinary(size::abort(abort, false), encode_abort_participation(abort));
            control(size::abort(abort, true), encode_abort_participation(abort));
        }
        let release = ReleaseParticipation::new(
            novarocks_execution_types::testkit::task_operation_id(),
            participation,
        );
        ordinary(
            size::release(release, false),
            encode_release_participation(release),
        );
        control(
            size::release(release, true),
            encode_release_participation(release),
        );
        let quiesce = QuiesceParticipation::new(
            novarocks_execution_types::testkit::task_operation_id(),
            participation,
        );
        ordinary(
            size::quiesce(quiesce, false),
            encode_quiesce_participation(quiesce),
        );
        control(
            size::quiesce(quiesce, true),
            encode_quiesce_participation(quiesce),
        );
    }
}

#[test]
fn create_prices_empty_fields_and_every_original_length_prefix_boundary() {
    for wait in [1u64, 127, 128, 16383, 16384] {
        let envelope = OperationEnvelope::new(
            novarocks_execution_types::testkit::task_operation_id(),
            OperationKind::CreateTask,
            MaxWait::new(Duration::from_millis(wait)).unwrap(),
        );
        for len in [0usize, 1, 126, 127, 128, 16383, 16384] {
            let fragment = FrozenBytes::freeze(bytes::Bytes::from(vec![0x31; len]));
            let metadata = FrozenBytes::freeze(bytes::Bytes::from(vec![0x42; len]));
            ordinary(
                size::create(envelope, fragment.len(), metadata.len()),
                encode_create_task(envelope, &fragment, &metadata),
            );
        }
    }
}

#[derive(Debug)]
struct ForeignContent;
impl CodecOwnedContent for ForeignContent {
    fn fingerprint(&self) -> novarocks_execution_types::task_execution::domain::ContentFingerprint {
        ContentFingerprint::from_bytes([0; 16])
    }
    fn encoded_len(&self) -> usize {
        0
    }
}
struct ForeignCredential;
impl novarocks_execution_types::task_execution::domain::ConfidentialContent for ForeignCredential {
    fn encoded_len(&self) -> usize {
        0
    }
    fn matches(
        &self,
        _: &dyn novarocks_execution_types::task_execution::domain::ConfidentialContent,
    ) -> bool {
        false
    }
}
#[test]
fn a_numeric_length_or_foreign_type_is_not_a_codec_produced_source() {
    let foreign: Arc<dyn CodecOwnedContent> = Arc::new(ForeignContent);
    let (participation, _) = pair(1);
    let bad_credential = CredentialUpdate::new(
        CredentialDomainId::new(1),
        CredentialEpoch::FIRST,
        Arc::new(ForeignCredential),
    );
    for domain in [
        ParticipationDomainUpdate::CatalogBinding {
            version: DomainVersion::FIRST,
            payload: foreign.clone(),
        },
        ParticipationDomainUpdate::SharedDynamicFilter {
            version: DomainVersion::FIRST,
            payload: foreign.clone(),
        },
        ParticipationDomainUpdate::Credential(bad_credential.clone()),
    ] {
        assert_eq!(
            size::participation_domain(&domain),
            Err(size::WireSizeError::NotCodecProduced)
        );
        assert!(
            crate::domain::encode_neutral_participation_domain(&domain, FieldPath::root("domain"))
                .is_err()
        );
        let advance = AdvanceParticipationDomain::new(
            novarocks_execution_types::testkit::task_operation_id(),
            participation,
            domain,
        );
        assert_eq!(
            size::advance(&advance),
            Err(size::WireSizeError::NotCodecProduced)
        );
    }
    for domain in [
        TaskDomainUpdate::SplitAssignment(SplitAssignmentIntent::new(
            PlanNodeId::new(0).unwrap(),
            SplitOffer::Seal,
            foreign.clone(),
        )),
        TaskDomainUpdate::TaskDynamicFilter {
            version: DomainVersion::FIRST,
            payload: foreign.clone(),
        },
    ] {
        assert_eq!(
            size::task_domain(&domain),
            Err(size::WireSizeError::NotCodecProduced)
        );
        assert!(
            crate::domain::encode_neutral_task_domain(&domain, FieldPath::root("domain")).is_err()
        );
    }
    let good_catalog: Arc<dyn CodecOwnedContent> =
        Arc::new(WireContent::new(MANAGED_CATALOG_DOMAIN_TAG, catalog(0)));
    let good_filter: Arc<dyn CodecOwnedContent> = Arc::new(WireContent::new(
        ESTABLISH_FILTER_DOMAIN_TAG,
        contribution(0),
    ));
    let good_options: Arc<dyn CodecOwnedContent> = Arc::new(WireContent::new(
        ESTABLISH_QUERY_OPTIONS_DOMAIN_TAG,
        novarocks::QueryOptions::default(),
    ));
    let values = [
        establish_request(
            participation,
            foreign.clone(),
            good_filter.clone(),
            good_options.clone(),
            credential(1, false),
            1,
        ),
        establish_request(
            participation,
            good_catalog.clone(),
            foreign.clone(),
            good_options.clone(),
            credential(1, false),
            1,
        ),
        establish_request(
            participation,
            good_catalog.clone(),
            good_filter.clone(),
            foreign.clone(),
            credential(1, false),
            1,
        ),
        establish_request(
            participation,
            good_catalog,
            good_filter,
            good_options,
            bad_credential,
            1,
        ),
    ];
    for value in values {
        assert_eq!(
            size::establish(&value),
            Err(size::WireSizeError::NotCodecProduced)
        );
    }
    // A codec-produced value of the wrong concrete message is also refused.
    let wrong = TaskDomainUpdate::TaskDynamicFilter {
        version: DomainVersion::FIRST,
        payload: Arc::new(WireContent::new(b"wrong", catalog(0))),
    };
    assert_eq!(
        size::task_domain(&wrong),
        Err(size::WireSizeError::NotCodecProduced)
    );
}

/// Observe the borrowed size projection before the codec creates any DTO.
#[test]
fn establish_identity_is_mandatory_canonical_and_fully_invoiced() {
    use crate::ProtocolErrorKind;
    use novarocks::establish_participation_request::Identity;
    use novarocks::task_operation::Operation;
    use novarocks::update_participation_request::Command;
    let (participation, _) = pair(1);
    let now = Instant::now();
    let build = |identity| {
        EstablishParticipation::new(
            novarocks_execution_types::testkit::task_operation_id(),
            participation,
            AdmissionTicketId::try_from_bytes([0x61; 16]).unwrap(),
            Arc::new(WireContent::new(MANAGED_CATALOG_DOMAIN_TAG, catalog(0))),
            Arc::new(WireContent::new(
                ESTABLISH_FILTER_DOMAIN_TAG,
                contribution(1),
            )),
            Arc::new(WireContent::new(
                ESTABLISH_QUERY_OPTIONS_DOMAIN_TAG,
                novarocks::QueryOptions::default(),
            )),
            credential(1, false),
            LeaseValidFor::new(Duration::from_millis(30_000)).unwrap(),
            identity,
        )
    };
    let subject = |name: &str, groups| {
        OperationIdentity::Statement(ConnectorIdentity::new(name, groups).unwrap())
    };
    let alice = build(subject("alice", vec!["beta".into(), "alpha".into()]));
    let replay = build(subject(
        "alice",
        vec!["alpha".into(), "beta".into(), "alpha".into()],
    ));
    assert_eq!(alice.semantic_identity(), replay.semantic_identity());
    for other in [
        build(subject("alice", vec!["beta".into()])),
        build(subject("bob", vec!["alpha".into(), "beta".into()])),
        build(OperationIdentity::Background),
    ] {
        assert_ne!(alice.semantic_identity(), other.semantic_identity());
    }
    let decode = |batch: &novarocks::ApplyTaskOperationsRequest| {
        decode_ordinary_operation_batch(
            batch,
            TransportBudget::DEFAULT,
            FieldPath::root("batch"),
            now,
        )
    };
    for width in [0, 1, 126, 127, 128, 16_383, 16_384] {
        let groups = if width == 0 {
            Vec::new()
        } else {
            vec!["z".repeat(width), "alpha".into()]
        };
        let request = build(subject("álîce", groups));
        let encoded = encoded_establish(&request, now);
        assert_eq!(size::establish(&request).unwrap(), encoded.encoded_len());
        let mut batch = encode_operation_batch(vec![encoded], TransportBudget::DEFAULT).unwrap();
        {
            let Some(Operation::UpdateParticipation(update)) = &mut batch.operations[0].operation
            else {
                panic!()
            };
            let Some(Command::Establish(wire)) = &mut update.command else {
                panic!()
            };
            let Some(Identity::Statement(statement)) = &mut wire.identity else {
                panic!()
            };
            if width > 0 {
                assert_eq!(statement.groups, ["alpha", "z".repeat(width).as_str()]);
                statement.groups.reverse();
            }
        }
        let decoded = decode(&batch).unwrap();
        let DecodedOperation::UpdateParticipation(operation) = &decoded[0] else {
            panic!()
        };
        let Some(UpdateParticipation::Establish(actual)) = operation.as_neutral() else {
            panic!()
        };
        assert_eq!(actual.identity(), request.identity());
        assert_eq!(
            actual.semantic_identity().identity(),
            request.semantic_identity().identity()
        );
        for (identity, kind) in [
            (None, ProtocolErrorKind::MissingField),
            (
                Some(Identity::Statement(
                    novarocks::ParticipationStatementIdentity::default(),
                )),
                ProtocolErrorKind::InvalidValue,
            ),
            (
                Some(Identity::Statement(
                    novarocks::ParticipationStatementIdentity {
                        user: "alice".into(),
                        groups: vec![String::new()],
                    },
                )),
                ProtocolErrorKind::InvalidValue,
            ),
        ] {
            let Some(Operation::UpdateParticipation(update)) = &mut batch.operations[0].operation
            else {
                panic!()
            };
            let Some(Command::Establish(wire)) = &mut update.command else {
                panic!()
            };
            wire.identity = identity;
            assert_eq!(decode(&batch).unwrap_err().kind(), &kind);
        }
    }
}
