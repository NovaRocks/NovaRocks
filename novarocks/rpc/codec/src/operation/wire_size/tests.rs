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

//! Private codec-owned payloads exercise size calculation without materializing a second request.
use super::super::*;
use crate::operation::wire_size as size;
fn limit_size() -> usize {
    size::apply_response_limit_size(NonZeroU64::new(64 * 1024 * 1024).unwrap())
}
fn header_batch(
    header: novarocks::NodeExecutionCreationHeader,
) -> novarocks::ApplyTaskOperationsRequest {
    encode_creation_batch(
        header,
        vec![],
        TransportBudget::DEFAULT,
        NonZeroU64::new(64 * 1024 * 1024).unwrap(),
    )
    .unwrap()
}
use crate::domain::MANAGED_CATALOG_DOMAIN_TAG;
use crate::domain::{WireContent, WireCredential, stored_credential, stored_message};
use novarocks_execution_types::task_execution::{
    domain::{
        ContentFingerprint, CredentialDomainId, CredentialEpoch, DomainVersion, ExchangeEdgeId,
        PlanNodeId, SplitOffer,
    },
    operation::{
        CredentialUpdate, NodeExecutionDomainUpdate, SplitAssignmentIntent, TaskDomainUpdate,
    },
    status::{AbortCause, CancelReason},
};
use novarocks_execution_types::{StageId, TaskId};
use novarocks_proto::{catalog, filter};
use std::time::Duration;

fn pair(bound: u32) -> (NodeExecutionRef, TaskIdentity) {
    let (node_execution, task) = super::super::observation_test_identity();
    (
        node_execution,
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
    assert_eq!(
        size::batch_item(item).unwrap(),
        batch.encoded_len() - limit_size()
    );
}
fn control(invoice: size::SizeResult, actual: novarocks::TaskOperation) {
    let batch = encode_control_operation_batch(
        vec![crate::operation::control_operation(actual).unwrap()],
        TransportBudget::DEFAULT,
    )
    .unwrap();
    assert_eq!(invoice.unwrap(), batch.operations[0].encoded_len());
    assert_eq!(
        size::batch_item(invoice.unwrap()).unwrap(),
        batch.encoded_len() - limit_size()
    );
}
fn catalog(width: usize) -> catalog::NodeExecutionCatalogAssignment {
    use catalog::node_execution_catalog_assignment::Mode;
    let handles = (width != 0)
        .then(|| catalog::CatalogHandle {
            catalog_name: "c".repeat(width),
            version: vec![0x71; 32],
        })
        .into_iter()
        .collect();
    catalog::NodeExecutionCatalogAssignment {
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
        CatalogHandle, CatalogName, CatalogVersion, StorageAccessDomainId, StorageCredentialScope,
    };
    // Same original typed descriptor factory as domain.rs::descriptor_for.
    crate::lifecycle::encode_credential_lease_descriptor(
        &CredentialLeaseDescriptor::try_new(
            CredentialLeaseId::try_from_bytes([1; 16]).unwrap(),
            epoch,
            CatalogHandle::new(
                CatalogName::parse("warehouse").unwrap(),
                CatalogVersion::from_bytes([7; 32]),
            ),
            CredentialLeaseProvider::S3,
            novarocks_connector_api::connector::CredentialSetBinding {
                set_id: novarocks_connector_api::connector::CredentialSetId::from_bytes([6; 16]),
                ordinal: 0,
                refresh_enabled: true,
                source: novarocks_connector_api::connector::CredentialSource::RoleLocal,
            },
            vec![
                StorageCredentialScope::try_from_prefix(&format!(
                    "s3://bucket/{}",
                    "x".repeat(width.min(4096))
                ))
                .unwrap(),
            ],
            Some(99),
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
fn header_request(
    node_execution: NodeExecutionRef,
    catalog: Arc<dyn CodecOwnedContent>,
    filter: Arc<dyn CodecOwnedContent>,
    options: Arc<dyn CodecOwnedContent>,
    credential: CredentialUpdate,
    wait: u64,
) -> NodeExecutionCreationHeader {
    NodeExecutionCreationHeader::new(
        novarocks_execution_types::testkit::task_operation_id(),
        node_execution,
        catalog,
        filter,
        options,
        credential,
        novarocks_execution_types::OperationIdentity::Background,
        novarocks_execution_types::testkit::node_execution_timing(),
    )
    .with_max_wait(MaxWait::new(Duration::from_millis(wait)).unwrap())
}
fn encoded_header(
    value: &NodeExecutionCreationHeader,
    now: Instant,
) -> novarocks::NodeExecutionCreationHeader {
    let catalog =
        stored_message::<catalog::NodeExecutionCatalogAssignment>(value.catalog_binding().as_ref())
            .unwrap();
    let filter = stored_message::<novarocks::RuntimeFilterContribution>(
        value.initial_runtime_filter().as_ref(),
    )
    .unwrap()
    .clone();
    let options =
        *stored_message::<novarocks::QueryOptions>(value.query_options().as_ref()).unwrap();
    let material = stored_credential(value.initial_credential().material().as_ref()).unwrap();
    encode_creation_header(value, catalog, filter, material, options, now)
}

#[test]
fn header_projects_the_same_deadline_bytes_at_the_same_send_time() {
    use crate::ProtocolErrorKind;

    let (node_execution, _) = pair(1);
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
        let request = header_request(
            node_execution,
            Arc::new(WireContent::new(MANAGED_CATALOG_DOMAIN_TAG, catalog(0))),
            Arc::new(WireContent::new(
                CREATION_HEADER_FILTER_DOMAIN_TAG,
                contribution(1),
            )),
            Arc::new(WireContent::new(
                CREATION_HEADER_QUERY_OPTIONS_DOMAIN_TAG,
                novarocks::QueryOptions {
                    query_max_run_time_ms: limit,
                    ..Default::default()
                },
            )),
            credential(1, false),
            30_000,
        )
        .with_query_deadline(deadline);
        let encoded = encoded_header(&request, sent_at);
        assert_eq!(
            encoded.encode_to_vec(),
            encoded_header(&request, sent_at).encode_to_vec()
        );
        assert_eq!(
            size::creation_header(&request).unwrap(),
            header_batch(encoded.clone()).encoded_len() - limit_size()
        );
        let wire = &encoded;
        assert_eq!(wire.query_deadline_remaining_ms, remaining_ms);

        let mut batch = header_batch(encoded);
        let decoded =
            decode_operation_batch(&batch, TransportBudget::DEFAULT, path.clone(), received_at)
                .expect("the receiver restores the deadline from its own local clock");
        let header = decoded.creation_header.unwrap().as_neutral().unwrap();
        assert_eq!(
            header.query_deadline(),
            remaining_ms.map(|ms| received_at + Duration::from_millis(ms)),
        );

        if let Some(limit) = limit {
            for invalid_budget in [None, Some(limit + 1)] {
                let wire = batch.creation_header.as_mut().unwrap();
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
                        .field("creation_header")
                        .field("query_deadline_remaining_ms"),
                );
            }
        }
    }
}

#[test]
fn header_matches_wire_at_scalar_and_nested_length_boundaries() {
    for width in [0usize, 1, 127, 128, 16383, 16384] {
        let (node_execution, _) = pair(1);
        let options = novarocks::QueryOptions {
            query_memory_limit_per_node_bytes: Some(width as i64),
            task_concurrency: (width != 0).then_some(128),
            ..Default::default()
        };
        let value = header_request(
            node_execution,
            Arc::new(WireContent::new(MANAGED_CATALOG_DOMAIN_TAG, catalog(width))),
            Arc::new(WireContent::new(
                CREATION_HEADER_FILTER_DOMAIN_TAG,
                contribution(width as u32),
            )),
            Arc::new(WireContent::new(
                CREATION_HEADER_QUERY_OPTIONS_DOMAIN_TAG,
                options,
            )),
            credential(width as u64, width != 0),
            width.max(1) as u64,
        );
        assert_eq!(
            size::creation_header(&value).unwrap(),
            header_batch(encoded_header(&value, Instant::now())).encoded_len() - limit_size()
        );
    }
}

#[test]
fn query_credentials_are_creation_only_scoped_confidential_and_fully_invoiced() {
    use novarocks_connector_types::{
        CatalogHandle, CatalogName, CatalogVersion, LoginOverride, QueryCredentials,
    };
    use novarocks_execution_types::task_execution::domain::ConfidentialContent;
    let (node_execution, _) = pair(1);
    let owner = CatalogHandle::new(
        CatalogName::try_from_canonical("c").unwrap(),
        CatalogVersion::from_bytes([0x71; 32]),
    );
    let now = Instant::now();
    let make = |secret: &str| {
        let fields = LoginOverride {
            user: Some("".into()),
            password: Some(secret.into()),
        };
        let query = QueryCredentials::new([(owner.clone(), fields)].into());
        WireCredential::decode(&[], FieldPath::root("credential"))
            .unwrap()
            .with_query_credentials(query)
    };
    let original = make("private-A");
    assert!(!original.is_empty());
    assert!(original.leases().is_empty());
    assert!(!original.matches_exact(&make("private-B")));
    assert_eq!(original.encoded_len(), make("private-B").encoded_len());
    let update = CredentialUpdate::new(
        CredentialDomainId::new(1),
        CredentialEpoch::FIRST,
        Arc::new(original),
    );
    assert!(
        crate::domain::encode_neutral_node_execution_domain(
            &NodeExecutionDomainUpdate::Credential(update.clone()),
            FieldPath::root("domain"),
        )
        .is_err()
    );
    let request = NodeExecutionCreationHeader::new(
        novarocks_execution_types::testkit::task_operation_id(),
        node_execution,
        Arc::new(WireContent::new(MANAGED_CATALOG_DOMAIN_TAG, catalog(1))),
        Arc::new(WireContent::new(
            CREATION_HEADER_FILTER_DOMAIN_TAG,
            contribution(0),
        )),
        Arc::new(WireContent::new(
            CREATION_HEADER_QUERY_OPTIONS_DOMAIN_TAG,
            novarocks::QueryOptions::default(),
        )),
        update,
        OperationIdentity::Statement(ConnectorIdentity::new("alice", vec![]).unwrap()),
        novarocks_execution_types::testkit::node_execution_timing(),
    );
    let invoice = size::creation_header(&request).unwrap();
    let wire = encoded_header(&request, now);
    let batch = header_batch(wire.clone());
    assert_eq!(invoice, batch.encoded_len() - limit_size());
    assert!(!format!("{batch:?}").contains("private-A"));
    let decode = |header: &novarocks::NodeExecutionCreationHeader| {
        decode_creation_header(header, FieldPath::root("header"), now)
    };
    let decoded = decode(&wire).unwrap().as_neutral().unwrap();
    let material = stored_credential(decoded.initial_credential().material().as_ref()).unwrap();
    assert!(material.matches_exact(&make("private-A")));
    assert_eq!(
        material
            .query_credentials()
            .get(&owner)
            .unwrap()
            .user
            .as_deref(),
        Some("")
    );
    let mut malformed = wire.clone();
    malformed
        .query_credentials
        .push(wire.query_credentials[0].clone());
    assert!(decode(&malformed).is_err());
    let mut malformed = wire.clone();
    malformed.query_credentials[0].owner = None;
    assert!(decode(&malformed).is_err());
    let mut malformed = wire;
    malformed.query_credentials[0].user = None;
    malformed.query_credentials[0].password = None;
    assert!(decode(&malformed).is_err());
}

#[test]
fn managed_catalog_assignments_have_exact_header_and_advance_wire_sizes() {
    use catalog::node_execution_catalog_assignment::Mode;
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
        connector_name: "iceberg".into(),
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
        let (node_execution, _) = pair(1);
        let catalog = catalog::NodeExecutionCatalogAssignment { mode: Some(mode) };
        let content: Arc<dyn CodecOwnedContent> =
            Arc::new(WireContent::new(MANAGED_CATALOG_DOMAIN_TAG, catalog));
        let value = header_request(
            node_execution,
            Arc::clone(&content),
            Arc::new(WireContent::new(
                CREATION_HEADER_FILTER_DOMAIN_TAG,
                contribution(0),
            )),
            Arc::new(WireContent::new(
                CREATION_HEADER_QUERY_OPTIONS_DOMAIN_TAG,
                novarocks::QueryOptions::default(),
            )),
            credential(1, false),
            1000,
        );
        let actual = encoded_header(&value, Instant::now());
        let decoded =
            decode_creation_header(&actual, FieldPath::root("request"), Instant::now()).unwrap();
        assert_eq!(decoded.catalog_assignment_mode(), expected);
        assert_eq!(
            size::creation_header(&value).unwrap(),
            header_batch(actual).encoded_len() - limit_size()
        );

        let domain = NodeExecutionDomainUpdate::CatalogBinding {
            version: DomainVersion::new(1).unwrap(),
            payload: Arc::clone(&content),
        };
        let wire =
            crate::domain::encode_neutral_node_execution_domain(&domain, FieldPath::root("domain"))
                .unwrap();
        let decoded =
            crate::domain::decode_node_execution_domain(&wire, FieldPath::root("domain")).unwrap();
        let NodeExecutionDomainUpdate::CatalogBinding { payload, .. } = decoded.as_neutral() else {
            panic!("catalog Advance must retain its original domain");
        };
        assert_eq!(content.fingerprint(), payload.fingerprint());
        assert_eq!(
            wire.encoded_len(),
            size::node_execution_domain(&domain).unwrap()
        );
        let advance = AdvanceNodeExecutionDomain::new(
            novarocks_execution_types::testkit::task_operation_id(),
            node_execution,
            domain,
        );
        ordinary(
            size::advance(&advance),
            encode_advance_node_execution_domain(&advance, wire),
        );
    }
}

#[test]
fn catalog_wire_rejects_absent_carriers_and_bad_dev_replay_without_value_details() {
    use crate::catalog::NodeExecutionCatalogAssignment;
    use catalog::node_execution_catalog_assignment::Mode;
    let path = FieldPath::root("catalog");
    assert!(decode_catalog_assignment(None, path.clone()).is_err());
    let handle = catalog::CatalogHandle {
        catalog_name: "lake".into(),
        version: vec![1; 32],
    };
    let dev = |handle: catalog::CatalogHandle, supplied: catalog::CatalogHandle, value: &str| {
        catalog::NodeExecutionCatalogAssignment {
            mode: Some(Mode::DevMemory(catalog::DevelopmentCatalogAssignment {
                required_handles: Some(catalog::CatalogHandles {
                    handles: vec![handle],
                }),
                definitions: vec![catalog::DevelopmentCatalogDefinition {
                    handle: Some(supplied),
                    connector_name: "iceberg".into(),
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
        NodeExecutionCatalogAssignment::from_proto(
            &dev(handle.clone(), wrong, "http://catalog.example"),
            path.clone()
        )
        .is_err()
    );
    let forbidden = "http://user:secret-marker@catalog.example";
    let error =
        NodeExecutionCatalogAssignment::from_proto(&dev(handle.clone(), handle, forbidden), path)
            .unwrap_err();
    assert!(!error.to_string().contains("secret-marker"));
}

#[test]
fn all_three_node_execution_domain_advances_match_their_original_codec() {
    for value in [1u64, 127, 128, 16383, 16384] {
        let (node_execution, _) = pair(1);
        let domains = [
            NodeExecutionDomainUpdate::CatalogBinding {
                version: DomainVersion::new(value).unwrap(),
                payload: Arc::new(WireContent::new(
                    b"size.catalog",
                    catalog(if value == 1 { 0 } else { value as usize }),
                )),
            },
            NodeExecutionDomainUpdate::SharedDynamicFilter {
                version: DomainVersion::new(value).unwrap(),
                payload: Arc::new(WireContent::new(
                    b"size.filter",
                    contribution(if value == 1 { 0 } else { value as u32 }),
                )),
            },
            NodeExecutionDomainUpdate::Credential(credential(value, value != 1)),
        ];
        for domain in domains {
            let wire = crate::domain::encode_neutral_node_execution_domain(
                &domain,
                FieldPath::root("domain"),
            )
            .unwrap();
            assert_eq!(
                size::node_execution_domain(&domain).unwrap(),
                wire.encoded_len()
            );
            let request = AdvanceNodeExecutionDomain::new(
                novarocks_execution_types::testkit::task_operation_id(),
                node_execution,
                domain,
            );
            ordinary(
                size::advance(&request),
                encode_advance_node_execution_domain(&request, wire),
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
            edges: vec![
                ExchangeEdgeId::new(bound).unwrap(),
                ExchangeEdgeId::new(bound + 1).unwrap(),
            ],
        };
        for domain in [split, dynamic, edges] {
            let wire =
                crate::domain::encode_neutral_task_domain(&domain, FieldPath::root("domain"))
                    .unwrap();
            let request = UpdateTask::try_new(
                novarocks_execution_types::testkit::task_operation_id(),
                identity,
                domain,
            )
            .unwrap();
            let fields = match request.domain() {
                TaskDomainUpdate::SplitAssignment(split) => {
                    size::UpdateFields::Split(split.payload().encoded_len())
                }
                TaskDomainUpdate::TaskDynamicFilter { version, payload } => {
                    size::UpdateFields::Filter(*version, payload.encoded_len())
                }
                TaskDomainUpdate::OpenExchangeEdges { edges } => size::UpdateFields::Open(edges),
                _ => unreachable!(),
            };
            assert_eq!(
                size::task_update_sizes(request.envelope().max_wait(), identity, fields).unwrap(),
                (
                    size::batch_item(size::update(&request, false).unwrap()).unwrap(),
                    size::update_reply_bound(identity, request.domain()).unwrap()
                )
            );
            let ordinary_request = encode_update_task(&request, wire);
            assert!(crate::operation::control_operation(ordinary_request.clone()).is_err());
            ordinary(size::update(&request, false), ordinary_request);
            assert!(size::update(&request, true).is_err());
        }
    }
    let (_, identity) = pair(1);
    for count in [0usize, 1, 63, 64, 127, 128, 256] {
        let domain = TaskDomainUpdate::OpenExchangeEdges {
            edges: (1..=count)
                .map(|id| ExchangeEdgeId::new(id as u32).unwrap())
                .collect(),
        };
        let wire =
            crate::domain::encode_neutral_task_domain(&domain, FieldPath::root("packed")).unwrap();
        let request = novarocks::UpdateTaskRequest {
            identity: None,
            update: Some(wire),
        };
        assert_eq!(size::task_domain(&domain).unwrap(), request.encoded_len());
    }
    for count in [1usize, 2, 127, 128, 256] {
        let destinations = (1..=count)
            .map(|id| (ExchangeEdgeId::new(id as u32).unwrap(), identity))
            .collect();
        let request = UpdateTask::try_new(
            novarocks_execution_types::testkit::task_operation_id(),
            identity,
            TaskDomainUpdate::CloseExchangeDestination { destinations },
        )
        .unwrap();
        assert!(size::update(&request, false).is_err());
        let TaskDomainUpdate::CloseExchangeDestination { destinations } = request.domain() else {
            unreachable!()
        };
        let wire = crate::operation::encode_withdrawal(&request).unwrap();
        assert_eq!(
            size::task_update_sizes(
                request.envelope().max_wait(),
                identity,
                size::UpdateFields::Withdraw(destinations)
            )
            .unwrap(),
            (
                size::batch_item(wire.encoded_len()).unwrap(),
                size::update_reply_bound(identity, request.domain()).unwrap()
            )
        );
        assert_eq!(size::update(&request, true).unwrap(), wire.encoded_len());
        let batch = encode_control_operation_batch(vec![wire], TransportBudget::DEFAULT).unwrap();
        assert_eq!(
            size::batch_item(size::update(&request, true).unwrap()).unwrap(),
            batch.encoded_len() - limit_size()
        );
    }
    let empty = TaskDomainUpdate::OpenExchangeEdges { edges: vec![] };
    assert!(
        UpdateTask::try_new(
            novarocks_execution_types::testkit::task_operation_id(),
            identity,
            empty
        )
        .is_err()
    );
}

#[test]
fn cancel_abort_release_match_both_real_method_codecs() {
    for bound in [1u32, 127, 128, 16383, 16384] {
        let (node_execution, identity) = pair(bound);
        let cancel = CancelTask::new(
            novarocks_execution_types::testkit::task_operation_id(),
            identity,
            CancelReason::UpstreamNoLongerNeeded,
        );
        ordinary(size::cancel(cancel, false), encode_cancel_task(cancel));
        control(size::cancel(cancel, true), encode_cancel_task(cancel));
        for cause in [
            AbortCause::QueryFailed,
            AbortCause::Abandoned,
            AbortCause::PeerTaskFailed,
        ] {
            let abort = AbortNodeExecution::new(
                novarocks_execution_types::testkit::task_operation_id(),
                node_execution,
                cause,
                novarocks_execution_types::testkit::protocol_retention(),
            );
            ordinary(
                size::abort(abort, false),
                encode_abort_node_execution(abort),
            );
            control(size::abort(abort, true), encode_abort_node_execution(abort));
        }
        let release = ReleaseNodeExecution::new(
            novarocks_execution_types::testkit::task_operation_id(),
            node_execution,
            novarocks_execution_types::testkit::protocol_retention(),
        );
        ordinary(
            size::release(release, false),
            encode_release_node_execution(release),
        );
        control(
            size::release(release, true),
            encode_release_node_execution(release),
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
    let (node_execution, _) = pair(1);
    let bad_credential = CredentialUpdate::new(
        CredentialDomainId::new(1),
        CredentialEpoch::FIRST,
        Arc::new(ForeignCredential),
    );
    for domain in [
        NodeExecutionDomainUpdate::CatalogBinding {
            version: DomainVersion::FIRST,
            payload: foreign.clone(),
        },
        NodeExecutionDomainUpdate::SharedDynamicFilter {
            version: DomainVersion::FIRST,
            payload: foreign.clone(),
        },
        NodeExecutionDomainUpdate::Credential(bad_credential.clone()),
    ] {
        assert_eq!(
            size::node_execution_domain(&domain),
            Err(size::WireSizeError::NotCodecProduced)
        );
        assert!(
            crate::domain::encode_neutral_node_execution_domain(&domain, FieldPath::root("domain"))
                .is_err()
        );
        let advance = AdvanceNodeExecutionDomain::new(
            novarocks_execution_types::testkit::task_operation_id(),
            node_execution,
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
        CREATION_HEADER_FILTER_DOMAIN_TAG,
        contribution(0),
    ));
    let good_options: Arc<dyn CodecOwnedContent> = Arc::new(WireContent::new(
        CREATION_HEADER_QUERY_OPTIONS_DOMAIN_TAG,
        novarocks::QueryOptions::default(),
    ));
    let values = [
        header_request(
            node_execution,
            foreign.clone(),
            good_filter.clone(),
            good_options.clone(),
            credential(1, false),
            1,
        ),
        header_request(
            node_execution,
            good_catalog.clone(),
            foreign.clone(),
            good_options.clone(),
            credential(1, false),
            1,
        ),
        header_request(
            node_execution,
            good_catalog.clone(),
            good_filter.clone(),
            foreign.clone(),
            credential(1, false),
            1,
        ),
        header_request(
            node_execution,
            good_catalog,
            good_filter,
            good_options,
            bad_credential,
            1,
        ),
    ];
    for value in values {
        assert_eq!(
            size::creation_header(&value),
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
fn header_identity_is_mandatory_canonical_and_fully_invoiced() {
    use crate::ProtocolErrorKind;
    use novarocks::node_execution_creation_header::Identity;
    let (node_execution, _) = pair(1);
    let now = Instant::now();
    let build = |identity| {
        NodeExecutionCreationHeader::new(
            novarocks_execution_types::testkit::task_operation_id(),
            node_execution,
            Arc::new(WireContent::new(MANAGED_CATALOG_DOMAIN_TAG, catalog(0))),
            Arc::new(WireContent::new(
                CREATION_HEADER_FILTER_DOMAIN_TAG,
                contribution(1),
            )),
            Arc::new(WireContent::new(
                CREATION_HEADER_QUERY_OPTIONS_DOMAIN_TAG,
                novarocks::QueryOptions::default(),
            )),
            credential(1, false),
            identity,
            novarocks_execution_types::testkit::node_execution_timing(),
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
        let encoded = encoded_header(&request, now);
        assert_eq!(
            size::creation_header(&request).unwrap(),
            header_batch(encoded.clone()).encoded_len() - limit_size()
        );
        let mut batch = header_batch(encoded);
        {
            let wire = batch.creation_header.as_mut().unwrap();
            let Some(Identity::Statement(statement)) = &mut wire.identity else {
                panic!()
            };
            if width > 0 {
                assert_eq!(statement.groups, ["alpha", "z".repeat(width).as_str()]);
                statement.groups.reverse();
            }
        }
        let decoded = decode(&batch).unwrap();
        let actual = decoded.creation_header.unwrap().as_neutral().unwrap();
        assert_eq!(actual.identity(), request.identity());
        assert_eq!(
            actual.semantic_identity().identity(),
            request.semantic_identity().identity()
        );
        for (identity, kind) in [
            (None, ProtocolErrorKind::MissingField),
            (
                Some(Identity::Statement(
                    novarocks::NodeExecutionStatementIdentity::default(),
                )),
                ProtocolErrorKind::InvalidValue,
            ),
            (
                Some(Identity::Statement(
                    novarocks::NodeExecutionStatementIdentity {
                        user: "alice".into(),
                        groups: vec![String::new()],
                    },
                )),
                ProtocolErrorKind::InvalidValue,
            ),
        ] {
            let wire = batch.creation_header.as_mut().unwrap();
            wire.identity = identity;
            assert_eq!(decode(&batch).unwrap_err().kind(), &kind);
        }
    }
}

fn full_width_counters() -> novarocks::TaskExecutionCounters {
    novarocks::TaskExecutionCounters {
        total_drivers: Some(u64::MAX),
        queued_drivers: Some(u64::MAX),
        running_drivers: Some(u64::MAX),
        completed_drivers: Some(u64::MAX),
        processed_rows: Some(u64::MAX),
        physical_input_bytes: Some(u64::MAX),
        internal_network_input_bytes: Some(u64::MAX),
        physical_written_bytes: Some(u64::MAX),
        committed_write_rows: Some(u64::MAX),
        unknown_write_rows: Some(u64::MAX),
        cpu_time_nanos: Some(u64::MAX),
        blocked_drivers: Some(u64::MAX),
        waiting_for_memory: Some(true),
        scheduled_nanos: Some(u64::MAX),
        physical_input_read_nanos: Some(u64::MAX),
        physical_input_rows: Some(u64::MAX),
        internal_network_input_rows: Some(u64::MAX),
        processed_bytes: Some(u64::MAX),
        output_rows: Some(u64::MAX),
        output_bytes: Some(u64::MAX),
        written_rows: Some(u64::MAX),
        logical_written_bytes: Some(u64::MAX),
    }
}

#[test]
fn status_bound_includes_every_scan_and_peak_memory() {
    let progress = (0..novarocks_execution_types::MAX_SPLIT_PROGRESS_NODES)
        .map(|index| novarocks::SplitProgress {
            plan_node_id: i32::MAX
                - (novarocks_execution_types::MAX_SPLIT_PROGRESS_NODES - index) as i32,
            received_through: Some(u64::MAX),
            dequeued_through: Some(u64::MAX - 1),
            queued_items: 1,
            queued_bytes: u64::MAX,
            window_bytes: u64::MAX,
            closed: false,
        })
        .collect();
    let resources = novarocks::TaskResourceFacts {
        memory_reservation_bytes: Some(u64::MAX),
        peak_memory_reservation_bytes: Some(u64::MAX),
        cumulative_user_memory_byte_millis: Some(f64::MAX),
    };
    let counters = full_width_counters();
    assert_eq!(resources.encoded_len(), size::task_resource_facts_bound());
    assert_eq!(
        counters.encoded_len(),
        size::task_execution_counters_bound().unwrap()
    );
    let status = novarocks::TaskStatus {
        installed: Some(true),
        split_progress: progress,
        resources: Some(resources),
        execution_counters: Some(counters),
        diagnostics: Some(novarocks::TaskDiagnostics {
            created_unix_millis: Some(u64::MAX),
            first_start_unix_millis: Some(u64::MAX),
            last_start_unix_millis: Some(u64::MAX),
            last_end_unix_millis: Some(u64::MAX),
            ended_unix_millis: Some(u64::MAX),
            blocked_nanos: Some(u64::MAX),
            buffered_bytes: Some(u64::MAX),
        }),
        ..Default::default()
    };
    assert!(size::task_status_reply_bound().unwrap() >= status.encoded_len());
    assert!(size::create_ack_bound().unwrap() >= size::message(3, status.encoded_len()).unwrap());
}

#[test]
fn create_replay_and_cancel_pay_for_the_status_backing_before_decode() {
    use crate::resource_preflight::OperationReplyDecodePlan;
    use novarocks::task_operation_verdict::Ack;
    let mut status = novarocks::TaskStatus {
        installed: Some(true),
        execution_counters: Some(full_width_counters()),
        split_progress: (0..novarocks_execution_types::MAX_SPLIT_PROGRESS_NODES)
            .map(|i| novarocks::SplitProgress {
                plan_node_id: i as i32,
                window_bytes: 64 << 20,
                ..Default::default()
            })
            .collect(),
        ..Default::default()
    };
    for valid in [true, false] {
        for ack in [
            Ack::CreateTask(novarocks::CreateTaskAck {
                current_status: Some(status.clone()),
                ..Default::default()
            }),
            Ack::CancelTask(status.clone()),
        ] {
            let wire = novarocks::ApplyTaskOperationsResponse {
                header_receipt: None,
                receipts: vec![novarocks::TaskOperationReceipt {
                    result: Some(novarocks::task_operation_receipt::Result::Verdict(
                        novarocks::TaskOperationVerdict {
                            ack: Some(ack),
                            ..Default::default()
                        },
                    )),
                    ..Default::default()
                }],
            }
            .encode_to_vec();
            let plan = OperationReplyDecodePlan::for_response(1, wire.len()).unwrap();
            assert_eq!(plan.check(&wire).is_ok(), valid);
            let short = OperationReplyDecodePlan::for_response(1, wire.len() - 1).unwrap();
            assert!(short.check(&wire).is_err());
        }
        status.split_progress.push(novarocks::SplitProgress {
            plan_node_id: status.split_progress.len() as i32,
            window_bytes: 64 << 20,
            ..Default::default()
        });
    }
}
