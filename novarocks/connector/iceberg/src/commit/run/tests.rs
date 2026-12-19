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

use novarocks_connector_api::connector::{
    ConnectorDocumentVersion, ConnectorSnapshotRecord, KeyedPublication, KeyedPublicationIntent,
};
use novarocks_connector_types::ConnectorDocumentFormat;

struct PreparedKeyed {
    declaration: ConnectorDocumentPublicationDeclaration,
    intent: KeyedPublicationIntent,
    base_snapshot_id: Option<i64>,
    records: BTreeMap<String, String>,
    expected_properties: HashMap<String, String>,
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn aggregate_state_layout_transition_commits_one_snapshot_with_both_specs_and_schemas() {
    let fixture = row_lineage_fixture().await;
    verify_aggregate_layout_retention(&fixture, false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn aggregate_state_first_full_publication_installs_changed_empty_layout() {
    let fixture = row_lineage_fixture().await;
    verify_aggregate_layout_retention(&fixture, true).await;
}

#[test]
#[ignore = "starts a private Docker Iceberg REST and MinIO fixture"]
fn aggregate_state_layout_retention_on_real_rest() {
    use novarocks_cluster_harness::isolated_iceberg_rest::IsolatedIcebergRestFixture;

    if let Some(manifest) = std::env::var_os("NOVA_UEA7B4_REST_FIXTURE_MANIFEST") {
        let manifest =
            serde_json::from_slice(&std::fs::read(manifest).expect("read REST fixture manifest"))
                .expect("decode isolated fixture endpoints and credentials");
        verify_rest_aggregate_fixture(manifest);
        return;
    }

    let root = tempfile::tempdir().expect("create isolated REST fixture root");
    let mut fixture = IsolatedIcebergRestFixture::start(root.path())
        .expect("start isolated Iceberg REST and MinIO");
    let endpoints = fixture.endpoints();
    let identity = fixture.static_s3_identity();
    verify_rest_aggregate_fixture(FixtureManifest {
        minio: FixtureMinio {
            endpoint: endpoints.minio_endpoint.clone(),
            access_key_id: identity.access_key_id,
            secret_access_key: identity.secret_access_key,
        },
        iceberg_rest: FixtureRest {
            uri: endpoints.rest_uri.clone(),
            warehouse: endpoints.rest_warehouse.clone(),
        },
    });
    fixture
        .shutdown()
        .expect("close isolated Iceberg REST and MinIO");
}

#[derive(serde::Deserialize)]
struct FixtureManifest {
    minio: FixtureMinio,
    iceberg_rest: FixtureRest,
}

#[derive(serde::Deserialize)]
struct FixtureMinio {
    endpoint: String,
    access_key_id: String,
    secret_access_key: String,
}

#[derive(serde::Deserialize)]
struct FixtureRest {
    uri: String,
    warehouse: String,
}

fn verify_rest_aggregate_fixture(manifest: FixtureManifest) {
    // Keep fixture management outside the async connector runtime.
    tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .expect("start connector test runtime")
        .block_on(async {
            let fixture = rest_aggregate_fixture(manifest).await;
            verify_aggregate_layout_retention(&fixture, false).await;
            verify_aggregate_layout_retention(&fixture, true).await;
        });
}

async fn rest_aggregate_fixture(manifest: FixtureManifest) -> Fixture {
    let store = novarocks_fs::ObjectStoreConfig {
        endpoint: manifest.minio.endpoint,
        access_key_id: novarocks_fs::SecretValue::new(manifest.minio.access_key_id),
        access_key_secret: novarocks_fs::SecretValue::new(manifest.minio.secret_access_key),
        session_token: None,
        enable_path_style_access: Some(true),
        region: Some("us-east-1".into()),
        retry_max_times: None,
        retry_min_delay_ms: None,
        retry_max_delay_ms: None,
        timeout_ms: None,
        io_timeout_ms: None,
    };
    let runtime = tokio::runtime::Handle::current();
    let binding = crate::access_binding::IcebergReadBinding::new(
        Some(store.clone()),
        novarocks_fs::FsAccessResolver::new(),
        Arc::new(novarocks_fs::TokioFileIoRuntime::new(runtime.clone())),
        novarocks_fs::TokioRefreshExecutor::shared(runtime.clone()),
        Arc::new(novarocks_fs::TokioFileIoSpawner::new(runtime.clone())),
    );
    let configuration =
        crate::catalog_config::parse_catalog_configuration_with_object_store_binding(
            "ice",
            &[
                ("iceberg.catalog.type".into(), "rest".into()),
                ("uri".into(), manifest.iceberg_rest.uri),
                ("warehouse".into(), manifest.iceberg_rest.warehouse),
            ],
            Some(&store),
        )
        .unwrap();
    let runtime = Arc::new(
        crate::metadata_context::IcebergMetadataContext::try_new(
            crate::catalog_control::IcebergCatalogControlState::new(configuration),
            crate::resources::IcebergMetadataResources::new(binding, runtime),
        )
        .unwrap(),
    );
    let descriptor = novarocks_connector_types::CatalogConnectorBinding {
        connector_name: novarocks_connector_types::ConnectorName::parse("iceberg").unwrap(),
        catalog_name: novarocks_connector_types::CatalogName::parse("ice").unwrap(),
    };
    let incarnation = novarocks_connector_types::LocalConnectorBindingEpoch::from_bytes([6; 16]);
    let catalog_handle = novarocks_connector_types::CatalogHandle::new(
        descriptor.catalog_name.clone(),
        novarocks_connector_types::CatalogVersion::from_bytes([17; 32]),
    );
    let table = crate::catalog::admission_test_support::create_static_fixture_table(
        &runtime,
        incarnation,
        crate::catalog::CatalogNamespaceName::new("db"),
        TableCreation::builder()
            .name("aggregate_state_visible_storage".into())
            .schema(
                Schema::builder()
                    .with_fields([Arc::new(NestedField::required(
                        1,
                        "id",
                        Type::Primitive(PrimitiveType::Long),
                    ))])
                    .build()
                    .unwrap(),
            )
            .format_version(FormatVersion::V3)
            .build(),
    )
    .await;
    Fixture {
        catalog: RecordingCatalog::for_transport(None),
        table,
        connector: crate::metadata::IcebergMetadata::new(descriptor, incarnation, runtime),
        catalog_handle,
        _warehouse: None,
        load_modes: Arc::new(Mutex::new(Vec::new())),
    }
}

async fn verify_aggregate_layout_retention(fixture: &Fixture, empty: bool) {
    use crate::document_storage::keyed::{keys, record};
    use novarocks_connector_api::connector::{
        AGGREGATE_STATE_DOCUMENT_OWNER as OWNER, AGGREGATE_STATE_LAYOUT_NAME,
        AGGREGATE_STATE_RECORD_NAME, ConnectorAggregateStateFieldReplacement,
        ConnectorAggregateStateHead, ConnectorAggregateStateHistory,
        ConnectorAggregateStateLayoutDefinition, KeyedDocumentObservationRequest,
        aggregate_state_create_documents, aggregate_state_table_name,
    };
    use novarocks_connector_types::{ConnectorColumnDefinition, ConnectorDataType};
    use novarocks_scalar_types::FunctionValueType;

    let storage =
        crate::document_storage::observation::table_object_id(fixture.table.metadata()).unwrap();
    let planning = document_control_planning_pin(fixture);
    let lease = planning.derive_document_storage_lease().unwrap();
    let name = aggregate_state_table_name(ConnectorMutationOperationId::from_bytes(
        novarocks_connector_types::testkit::lake_publication_id().to_bytes(),
    ));
    let schema = Schema::builder()
        .with_fields([
            NestedField::required(1, "id", Type::Primitive(PrimitiveType::Long)).into(),
            NestedField::required(
                2,
                "_mv_state_0_0",
                Type::Primitive(PrimitiveType::Fixed(16)),
            )
            .into(),
        ])
        .build()
        .unwrap();
    let mut properties = crate::document_storage::keyed::write::create_properties(
        &aggregate_state_create_documents(&storage).unwrap(),
    )
    .unwrap();
    properties.insert(
        crate::stats_assembler::COLLECT_ON_WRITE_PROPERTY.into(),
        "false".into(),
    );
    properties.insert("write.row-lineage".into(), "true".into());
    use crate::catalog::admission_test_support::{
        load_static_fixture_table, publish_catalog_fixture_with_owner,
    };
    use crate::catalog::catalog_request::CatalogPublicationRequest;
    let runtime = fixture.connector.runtime();
    let created = publish_catalog_fixture_with_owner(
        Arc::clone(runtime.novarocks_catalog()),
        runtime.resources().planning_binding().clone(),
        fixture.connector.incarnation(),
        CatalogPublicationRequest::CreateTable {
            namespace: crate::catalog::CatalogNamespaceName::new("db"),
            creation: TableCreation::builder()
                .name(name.clone())
                .schema(schema)
                .properties(properties)
                .format_version(FormatVersion::V3)
                .build(),
            no_op_if_exists: false,
        },
    )
    .await;
    assert!(matches!(
        created,
        crate::catalog::error::CatalogOutcome::KnownCommitted { .. }
    ));
    let table = load_static_fixture_table(
        runtime.as_ref(),
        &TableIdent::from_strs(["db", &name]).unwrap(),
    )
    .await;
    let object = crate::document_storage::observation::table_object_id(table.metadata()).unwrap();
    let declaration = |parent, root| {
        let publication_id = novarocks_connector_types::testkit::lake_publication_id();
        let admission = lease
            .admit_management(
                ConnectorDocumentManagementAdmissionRequest::try_new(
                    lease.owner().clone(),
                    lease.catalog_handle().clone(),
                    ConnectorMutationOperationId::from_bytes(publication_id.to_bytes()),
                    ConnectorTableIdentity {
                        catalog_name: fixture.connector.descriptor().catalog_name.clone(),
                        namespace: "db".into(),
                        table: name.clone().into(),
                    },
                    Some(object.clone()),
                    ConnectorDocumentManagementOperation::Publication,
                    context(),
                )
                .unwrap(),
            )
            .unwrap();
        let base = crate::commit::write_shared::mv_aggregate_state_base(
            &table.metadata().uuid().to_string(),
            "main",
            parent,
        )
        .unwrap();
        let declaration = ConnectorDocumentPublicationDeclaration::try_new(
            publication_id,
            admission,
            object.clone(),
            base,
            ConnectorManagedPublicationTechnique::Full,
            ConnectorManagedPublicationEmptyInputDisposition::CommitEmptyWrite,
            None,
            None,
        )
        .unwrap()
        .for_aggregate_state(storage.clone(), parent)
        .unwrap();
        match root {
            Some(root) => declaration.with_expected_root(OWNER.into(), root).unwrap(),
            None => declaration,
        }
    };
    let layout = |version, content: &'static [u8]| {
        ConnectorDocumentVersion::try_new(
            OWNER,
            AGGREGATE_STATE_LAYOUT_NAME,
            ConnectorDocumentFormat::try_new(OWNER, AGGREGATE_STATE_LAYOUT_NAME, version).unwrap(),
            vec![],
            Bytes::from_static(content),
        )
        .unwrap()
    };
    let publish = async |declaration: ConnectorDocumentPublicationDeclaration,
                         layout: &ConnectorDocumentVersion,
                         state_field: &str,
                         width,
                         payload: &'static [u8]| {
        let snapshot = ConnectorSnapshotRecord {
            owner: OWNER.into(),
            name: AGGREGATE_STATE_RECORD_NAME.into(),
            binding: Some(layout.identity()),
            payload: Bytes::from_static(payload),
        };
        let prepared = PreparedKeyed {
            declaration: declaration.clone(),
            base_snapshot_id: declaration.aggregate_state_head().flatten(),
            intent: KeyedPublicationIntent {
                refresh_state: None,
                partition_removal: None,
                declaration,
                documents: KeyedPublication {
                    versions: vec![layout.clone()],
                    roots: BTreeMap::from([(OWNER.into(), layout.identity())]),
                    records: vec![snapshot.clone()],
                },
                partition_replace: None,
            },
            records: BTreeMap::from([(
                keys::record_key(OWNER, AGGREGATE_STATE_RECORD_NAME),
                record::encode_record(&snapshot).unwrap(),
            )]),
            expected_properties: HashMap::new(),
        };
        let mut request = keyed_begin(&prepared);
        request.table = format!("db.{name}").into();
        request.input = ConnectorWriteInputRequest::Data {
            fields: vec![
                ConnectorWriteFieldRequest::try_new_typed(
                    Field::new("id", DataType::Int64, false),
                    FunctionValueType::new(DataType::Int64, false),
                )
                .unwrap(),
                // Canonical writes carry bytes and the exact separate Iceberg Fixed storage declaration.
                ConnectorWriteFieldRequest::try_new_typed(
                    Field::new(state_field, DataType::Binary, false),
                    FunctionValueType::new(DataType::Binary, false),
                )
                .unwrap()
                .with_storage_type(FunctionValueType::new(
                    DataType::FixedSizeBinary(width),
                    false,
                ))
                .unwrap(),
            ],
        };
        let control = write_control(fixture);
        let plan = control.begin_write(request).unwrap();
        iceberg_handle(fixture, &plan)
            .bind_document_records(prepared.records.clone())
            .unwrap();
        let fixed_bytes = vec![width as u8; width as usize];
        let columns: Vec<arrow::array::ArrayRef> = vec![
            Arc::new(arrow::array::Int64Array::from(vec![7])),
            Arc::new(arrow::array::BinaryArray::from(vec![
                fixed_bytes.as_slice(),
            ])),
        ];
        receive_writer_row(fixture, &plan, columns).await;
        let result = control
            .finish_write(ConnectorWriteFinishRequest {
                commit: plan.commit_session(),
                row_count: 1,
                statistics: vec![],
                publication: ConnectorWriteFinishPublication::KeyedDocuments(
                    prepared.intent.clone(),
                ),
                context: context(),
            })
            .unwrap();
        let ExternalMutationOutcome::KnownCommitted {
            receipt,
            finalization: ExternalMutationFinalization::Complete,
            ..
        } = result
        else {
            panic!("private state complete publication did not commit: {result:?}");
        };
        receipt
            .committed_version()
            .and_then(|version| version.snapshot_id())
            .unwrap()
    };

    let old_layout = layout(1, b"fixed16");
    let new_layout = layout(2, b"fixed32");
    let parent = if empty {
        None
    } else {
        Some(
            publish(
                declaration(None, None),
                &old_layout,
                "_mv_state_0_0",
                16,
                b"complete-v1",
            )
            .await,
        )
    };
    let old = load_static_fixture_table(runtime.as_ref(), table.identifier()).await;
    let old_schema = old.metadata().current_schema_id();
    let old_spec = old.metadata().default_partition_spec_id();
    let original = declaration(parent, parent.map(|_| old_layout.identity()));
    let replacement = ConnectorAggregateStateFieldReplacement {
        original_field_id: Bytes::copy_from_slice(&2_i32.to_be_bytes()),
        column: ConnectorColumnDefinition {
            name: "_mv_state_0_0".into(),
            data_type: ConnectorDataType::Binary,
            nullable: false,
            default: None,
        },
        value_type: FunctionValueType::new(DataType::FixedSizeBinary(32), false)
            .value_type()
            .clone(),
    };
    let partition = ConnectorManagedPartitionSpecReplacement::try_new(
        original.publication_id().into(),
        ConnectorManagedPartitionSpecObservation::try_from_fields(old_spec, &[]).unwrap(),
        vec![
            ConnectorManagedPartitionField::try_new(
                1,
                0,
                ConnectorManagedPartitionTransform::Bucket { buckets: 8 },
            )
            .unwrap(),
        ],
    )
    .unwrap();
    let replacement_type = replacement.value_type.clone();
    let state_field = if empty {
        "_mv_state_new"
    } else {
        "_mv_state_0_0"
    };
    let preview = if empty {
        let definition = ConnectorAggregateStateLayoutDefinition {
            columns: vec![
                ConnectorColumnDefinition {
                    name: "id".into(),
                    data_type: ConnectorDataType::BigInt,
                    nullable: false,
                    default: None,
                },
                ConnectorColumnDefinition {
                    name: state_field.into(),
                    ..replacement.column
                },
            ],
            declarations: vec![
                FunctionValueType::new(DataType::Int64, false)
                    .value_type()
                    .clone(),
                replacement_type,
            ],
            partitioning: vec![Some("bucket(id, 8)".into())],
            sort_columns: vec![Some("id".into())],
        };
        crate::commit::write_stack::aggregate_state_layout::prepare_replacement(
            &original,
            old.metadata(),
            &definition,
            &context(),
        )
    } else {
        crate::commit::write_stack::aggregate_state_layout::prepare(
            &original,
            old.metadata(),
            &[replacement],
            Some(&partition),
            &context(),
        )
    }
    .unwrap();
    let next_spec = preview.partitioning().spec_id();
    assert_ne!(old_spec, next_spec);
    assert_eq!(
        preview.fields()[1].connector_field_id().as_ref(),
        &3_i32.to_be_bytes()
    );
    let next_declaration = original
        .with_aggregate_state_layout(preview, new_layout.identity())
        .unwrap();
    fixture.catalog.clear();
    let head = publish(
        next_declaration,
        &new_layout,
        state_field,
        32,
        b"complete-v2",
    )
    .await;
    let after = load_static_fixture_table(runtime.as_ref(), table.identifier()).await;
    let committed = after.metadata();
    assert_eq!(committed.uuid(), old.metadata().uuid());
    assert_eq!(committed.current_snapshot_id(), Some(head));
    assert_eq!(
        committed.current_snapshot().unwrap().parent_snapshot_id(),
        parent
    );
    assert_eq!(
        committed.current_snapshot().unwrap().schema_id(),
        Some(committed.current_schema_id())
    );
    if let Some(parent) = parent {
        assert_eq!(
            committed.snapshot_by_id(parent).unwrap().schema_id(),
            Some(old_schema)
        );
        let previous_snapshot = committed.snapshot_by_id(parent).unwrap();
        let previous_list =
            crate::manifest::load_manifest_list(previous_snapshot, after.file_io(), committed)
                .await
                .unwrap();
        let [previous_manifest] = previous_list.entries() else {
            panic!("T5 must retain the original state manifest");
        };
        assert_eq!(previous_manifest.partition_spec_id, old_spec);
    } else {
        assert_eq!(committed.snapshots().count(), 1);
        assert_eq!(
            committed
                .current_schema()
                .field_by_name(state_field)
                .unwrap()
                .id,
            3
        );
        assert_eq!(committed.default_sort_order().fields.len(), 1);
        let live = live_data_for_test(runtime.as_ref(), &after).await.unwrap();
        assert_eq!(live.len(), 1);
    }
    assert_eq!(
        committed
            .current_schema()
            .field_by_id(3)
            .unwrap()
            .field_type
            .as_ref(),
        &Type::Primitive(PrimitiveType::Fixed(32))
    );
    assert_eq!(
        committed
            .schema_by_id(old_schema)
            .unwrap()
            .field_by_id(2)
            .unwrap()
            .field_type
            .as_ref(),
        &Type::Primitive(PrimitiveType::Fixed(16))
    );
    assert_eq!(committed.default_partition_spec_id(), next_spec);
    assert!(
        committed
            .partition_spec_by_id(old_spec)
            .unwrap()
            .is_unpartitioned()
    );
    let observation_request = KeyedDocumentObservationRequest {
        owner: lease.owner().clone(),
        catalog_handle: lease.catalog_handle().clone(),
        object_id: object,
        context: context(),
        target: ConnectorTableIdentity {
            catalog_name: fixture.connector.descriptor().catalog_name.clone(),
            namespace: "db".into(),
            table: name.clone().into(),
        },
    };
    let observed = lease
        .observe_aggregate_state(observation_request.clone(), &storage, parent)
        .await
        .unwrap();
    assert_eq!(
        observed.current.roots[OWNER].identity,
        new_layout.identity()
    );
    let ConnectorAggregateStateHead::Proven(latest) = observed.head else {
        panic!("private state layout transition has no proven latest snapshot");
    };
    assert_eq!(latest.snapshot_id, head);
    assert_eq!(latest.record.payload, Bytes::from_static(b"complete-v2"));
    if parent.is_some() {
        assert_eq!(
            observed.history,
            ConnectorAggregateStateHistory::Changes(vec![latest])
        );
    }
    if fixture.catalog.inner.is_some() {
        let commits = fixture.catalog.commits();
        assert_eq!(commits.len(), 1);
        assert_eq!(commits[0].uuid_requirements, [committed.uuid()]);
        assert_eq!(commits[0].ref_requirements, [("main".into(), parent)]);
        assert_eq!(commits[0].ref_updates, [("main".into(), head)]);
        for requirement in [
            "assert-current-schema-id",
            "assert-last-field-id",
            "assert-default-spec-id",
            "assert-last-partition-id",
            "assert-default-sort-order-id",
        ] {
            assert!(commits[0].requirement_kinds.contains(&requirement));
        }
        assert_eq!(actual_snapshot_updates(fixture).len(), 1);
    }
    if let Some(parent) = parent {
        verify_compacted_layout_retention(
            fixture,
            &planning,
            &storage,
            observation_request,
            &after,
            parent,
            &old_layout,
            &new_layout,
        )
        .await;
    }
}

struct CompactFixtureState {
    live_spec_id: i32,
}

#[async_trait::async_trait]
impl crate::commit::staging::Preparer for CompactFixtureState {
    async fn prepare(
        &self,
        view: &crate::commit::staging::StagedView<'_>,
        intent: &crate::commit::model::OperationIntent,
    ) -> crate::iceberg::Result<crate::commit::staging::PreparedChange> {
        use crate::commit::overwrite::{SnapshotSummaryMode, prepare_snapshot_change_with_summary};
        use crate::commit::snapshot_lifecycle_helpers::rewrite_manifests::merge_manifest_group;
        use crate::iceberg::spec::Operation;

        let source = view.metadata().current_snapshot().unwrap();
        let snapshot_id = view.stage_snapshot_id()?;
        let input = crate::manifest::load_manifest_list(
            source,
            view.artifacts().file_io(),
            view.metadata(),
        )
        .await?;
        // Model an external manifest-only rewrite without copying the keyed
        // snapshot record. The old spec has only tombstones after the overwrite.
        let live_manifests = input
            .entries()
            .iter()
            .filter(|manifest| manifest.partition_spec_id == self.live_spec_id)
            .cloned()
            .collect::<Vec<_>>();
        let descriptor = merge_manifest_group(
            view.artifacts(),
            view.metadata(),
            source,
            &live_manifests,
            snapshot_id,
        )
        .await?;
        prepare_snapshot_change_with_summary(
            view,
            intent,
            snapshot_id,
            Operation::Replace,
            vec![descriptor],
            HashMap::new(),
            SnapshotSummaryMode::Inherit,
        )
        .await
    }
}

async fn verify_compacted_layout_retention(
    fixture: &Fixture,
    planning: &ConnectorControlPlanningPin,
    storage: &ConnectorTableObjectId,
    request: novarocks_connector_api::connector::KeyedDocumentObservationRequest,
    before: &Table,
    t5: i64,
    l1: &ConnectorDocumentVersion,
    l2: &ConnectorDocumentVersion,
) {
    use std::collections::BTreeSet;

    use crate::catalog::admission::CatalogOperation;
    use crate::catalog::admission_test_support::{load_static_fixture_table, publish_frozen};
    use crate::catalog::error::CatalogOutcome;
    use crate::commit::model::{
        AttemptArtifacts, AttemptToken, BaseIdentity, CommitProtocol, Dependency, FileChanges,
        FrozenRequest, FrozenRequestParts, OperationIntent, OperationIntentParts, OperationToken,
        RequestShape, StartSnapshot, TableTarget,
    };
    use crate::commit::staging::{StagingBase, StagingEngine};
    use crate::iceberg::spec::{ManifestContentType, ManifestStatus, Operation};
    use novarocks_connector_api::connector::{
        AGGREGATE_STATE_DOCUMENT_OWNER as OWNER, AGGREGATE_STATE_RECORD_NAME,
        ConnectorAggregateStateHead, ConnectorAggregateStateHistory,
        ConnectorCatalogMutationOperation, ConnectorCatalogMutationReceiving,
        KeyedDocumentReadError, KeyedExpiry, KeyedMutation, KeyedMutationIntent,
    };
    use novarocks_connector_types::{ConnectorErrorKind, ConnectorTableObjectBindingFailure};

    let lease = planning.derive_document_storage_lease().unwrap();
    let runtime = fixture.connector.runtime();
    let source = before.metadata();
    let source_snapshot = source.current_snapshot().unwrap();
    let t6 = source_snapshot.snapshot_id();
    let source_files = live_data_for_test(runtime.as_ref(), before).await.unwrap();
    assert_eq!(source_files.len(), 1);
    assert_eq!(source_files.values().copied().collect::<Vec<_>>(), [1]);
    let source_list =
        crate::manifest::load_manifest_list(source_snapshot, before.file_io(), source)
            .await
            .unwrap();
    assert_eq!(source_list.entries().len(), 2);
    let live_spec_id = source.default_partition_spec_id();
    let live_manifest = source_list
        .entries()
        .iter()
        .find(|manifest| manifest.partition_spec_id == live_spec_id)
        .unwrap();
    let tombstone_manifest = source_list
        .entries()
        .iter()
        .find(|manifest| manifest.partition_spec_id != live_spec_id)
        .unwrap();
    assert_eq!(live_manifest.content, ManifestContentType::Data);
    assert_eq!(tombstone_manifest.content, ManifestContentType::Data);
    assert_eq!(live_manifest.added_snapshot_id, t6);
    assert_eq!(tombstone_manifest.added_snapshot_id, t6);
    assert!(
        !source
            .partition_spec_by_id(live_spec_id)
            .unwrap()
            .is_unpartitioned()
    );
    let live_entries = crate::manifest::load_manifest(live_manifest, before.file_io())
        .await
        .unwrap();
    let [live_entry] = live_entries.entries() else {
        panic!("T6 must have one new state file");
    };
    assert_eq!(live_entry.status(), ManifestStatus::Added);
    assert!(source_files.contains_key(live_entry.file_path()));

    let old_snapshot = source.snapshot_by_id(t5).unwrap();
    let old_list = crate::manifest::load_manifest_list(old_snapshot, before.file_io(), source)
        .await
        .unwrap();
    let [old_manifest] = old_list.entries() else {
        panic!("T5 must have one data manifest");
    };
    assert_eq!(
        tombstone_manifest.partition_spec_id,
        old_manifest.partition_spec_id
    );
    let old_entries = crate::manifest::load_manifest(old_manifest, before.file_io())
        .await
        .unwrap();
    let [old_entry] = old_entries.entries() else {
        panic!("T5 must have one live file");
    };
    let tombstones = crate::manifest::load_manifest(tombstone_manifest, before.file_io())
        .await
        .unwrap();
    let [tombstone] = tombstones.entries() else {
        panic!("T6 must tombstone the old state file");
    };
    assert!(old_entry.is_alive());
    assert_eq!(tombstone.status(), ManifestStatus::Deleted);
    assert_eq!(tombstone.file_path(), old_entry.file_path());
    assert_ne!(tombstone.file_path(), live_entry.file_path());

    let mut wrong = request.clone();
    wrong.object_id =
        ConnectorTableObjectId::try_new(Bytes::from(Uuid::now_v7().to_string())).unwrap();
    let KeyedDocumentReadError::Invalid(error) = lease
        .observe_aggregate_state(wrong, storage, Some(t5))
        .await
        .unwrap_err()
    else {
        panic!("wrong UUID must fail with a typed binding error");
    };
    assert_eq!(error.kind(), ConnectorErrorKind::InvalidRequest);
    assert_eq!(
        error.table_object_binding_failure(),
        Some(ConnectorTableObjectBindingFailure::Replaced),
    );

    let operation = operation_for_test(runtime.as_ref(), before).unwrap();
    let attempt = operation.begin_attempt().unwrap();
    let intent = OperationIntent::new(OperationIntentParts {
        target: TableTarget {
            ident: before.identifier().clone(),
            uuid: Some(source.uuid()),
        },
        target_ref: "main".into(),
        start: Some(StartSnapshot {
            snapshot_id: t6,
            sequence_number: source_snapshot.sequence_number(),
        }),
        changes: FileChanges {
            added: vec![],
            removed: vec![],
        },
        dependencies: vec![Dependency::NoRead],
        protocol: CommitProtocol::Legacy,
        shape: RequestShape::SnapshotProducing,
        summary: Default::default(),
        token: operation.token(),
    })
    .unwrap();
    let mut engine = StagingEngine::begin(
        StagingBase::Existing {
            metadata: source.clone(),
            metadata_location: before.metadata_location().unwrap().into(),
        },
        &intent,
        &attempt,
    )
    .unwrap();
    engine
        .stage(&CompactFixtureState { live_spec_id })
        .await
        .unwrap();
    let t7 = engine.metadata().current_snapshot_id().unwrap();
    let compact = engine.freeze().unwrap();
    eprintln!(
        "T7 frozen compact request {}",
        compact.to_rest_json().unwrap()
    );
    let outcome = publish_frozen(
        Arc::clone(runtime.novarocks_catalog()),
        fixture.connector.descriptor().clone(),
        fixture.connector.incarnation(),
        compact,
        CatalogOperation::RewriteManifests,
        context(),
        None,
    )
    .await;
    assert!(
        matches!(outcome, CatalogOutcome::KnownCommitted { .. }),
        "{outcome:?}"
    );
    let rewritten = load_static_fixture_table(runtime.as_ref(), before.identifier()).await;
    let metadata = rewritten.metadata();
    let snapshot = metadata.current_snapshot().unwrap();
    let record_key =
        crate::document_storage::keyed::keys::record_key(OWNER, AGGREGATE_STATE_RECORD_NAME);
    assert_eq!(snapshot.snapshot_id(), t7);
    assert_eq!(snapshot.parent_snapshot_id(), Some(t6));
    assert_eq!(snapshot.summary().operation, Operation::Replace);
    assert!(
        !snapshot
            .summary()
            .additional_properties
            .contains_key(&record_key)
    );
    assert_ne!(snapshot.manifest_list(), source_snapshot.manifest_list());
    let rewritten_list =
        crate::manifest::load_manifest_list(snapshot, rewritten.file_io(), metadata)
            .await
            .unwrap();
    let [new_manifest] = rewritten_list.entries() else {
        panic!("expected one compacted manifest");
    };
    assert_ne!(new_manifest.manifest_path, live_manifest.manifest_path);
    assert_eq!(new_manifest.partition_spec_id, live_spec_id);
    assert_eq!(
        live_data_for_test(runtime.as_ref(), &rewritten)
            .await
            .unwrap(),
        source_files
    );

    let data_path = source_files.keys().next().unwrap();
    let expected_data_bytes = before
        .file_io()
        .new_input(data_path)
        .unwrap()
        .read()
        .await
        .unwrap();
    let rewritten_bytes = rewritten
        .file_io()
        .new_input(data_path)
        .unwrap()
        .read()
        .await
        .unwrap();
    assert_eq!(rewritten_bytes, expected_data_bytes);
    let reader =
        parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(rewritten_bytes)
            .unwrap()
            .build()
            .unwrap();
    let batches = reader.collect::<Result<Vec<_>, _>>().unwrap();
    let [batch] = batches.as_slice() else {
        panic!("expected one compacted state batch");
    };
    assert_eq!(batch.num_rows(), 1);
    assert_eq!(
        batch
            .column(0)
            .as_any()
            .downcast_ref::<arrow::array::Int64Array>()
            .unwrap()
            .value(0),
        7
    );
    assert_eq!(
        batch
            .column(1)
            .as_any()
            .downcast_ref::<arrow::array::FixedSizeBinaryArray>()
            .unwrap()
            .value(0),
        &[32; 32]
    );
    eprintln!(
        "T6={} T7={} T7 parent={} row position=({data_path}, 0) dropped tombstone manifest={} old live manifest={} new live manifest={}",
        t6,
        t7,
        t6,
        tombstone_manifest.manifest_path,
        live_manifest.manifest_path,
        new_manifest.manifest_path
    );

    let full = lease
        .observe_full_keyed_documents_async(request.clone())
        .await
        .unwrap();
    assert!(full.current.versions.contains_key(&l1.identity()));
    assert!(full.current.versions.contains_key(&l2.identity()));

    let expiry = FrozenRequest::new(FrozenRequestParts {
        shape: RequestShape::RefRetention,
        target: rewritten.identifier().clone(),
        target_ref: "main".into(),
        base: BaseIdentity::Existing {
            uuid: metadata.uuid(),
            parent: Some(t7),
            metadata_location: rewritten.metadata_location().unwrap().into(),
        },
        requirements: vec![
            TableRequirement::UuidMatch {
                uuid: metadata.uuid(),
            },
            TableRequirement::RefSnapshotIdMatch {
                r#ref: "main".into(),
                snapshot_id: Some(t7),
            },
        ],
        updates: vec![TableUpdate::RemoveSnapshots {
            snapshot_ids: vec![t5, t6],
        }],
        artifacts: AttemptArtifacts::empty(AttemptToken::new(
            OperationToken::from_mutation(
                novarocks_connector_types::testkit::connector_mutation_operation_id(),
            ),
            0,
        )),
    })
    .unwrap();
    eprintln!(
        "T7 frozen snapshot-only expiry request {}",
        expiry.to_rest_json().unwrap()
    );
    let outcome = publish_frozen(
        Arc::clone(runtime.novarocks_catalog()),
        fixture.connector.descriptor().clone(),
        fixture.connector.incarnation(),
        expiry,
        CatalogOperation::ExpireSnapshots,
        context(),
        None,
    )
    .await;
    assert!(
        matches!(outcome, CatalogOutcome::KnownCommitted { .. }),
        "{outcome:?}"
    );

    let expired = lease
        .observe_full_keyed_documents_async(request.clone())
        .await
        .unwrap();
    assert_eq!(
        expired
            .snapshots
            .iter()
            .map(|snapshot| snapshot.snapshot_id)
            .collect::<Vec<_>>(),
        [t7]
    );
    assert_eq!(expired.snapshots[0].parent, Some(t6));
    assert!(expired.current.versions.contains_key(&l1.identity()));
    let operation_id = novarocks_connector_types::testkit::connector_mutation_operation_id();
    let context = context();
    let admission = lease
        .admit_management(
            ConnectorDocumentManagementAdmissionRequest::try_new(
                lease.owner().clone(),
                lease.catalog_handle().clone(),
                operation_id,
                request.target.clone(),
                Some(request.object_id.clone()),
                ConnectorDocumentManagementOperation::SingleTargetUpdate,
                context.clone(),
            )
            .unwrap(),
        )
        .unwrap();
    assert_eq!(expired.current.current_snapshot, Some(t7));
    let mutation = planning.derive_mutation_lease().unwrap();
    let receiving = ConnectorCatalogMutationReceiving::new();
    mutation
        .execute_operation_async_in(
            operation_id,
            ConnectorCatalogMutationOperation::KeyedDocuments {
                intent: KeyedMutationIntent {
                    admission,
                    expected_metadata: expired.current.metadata_version,
                    expected_snapshot: expired.current.current_snapshot,
                    mutation: KeyedMutation::Expiry(Box::new(KeyedExpiry {
                        observation: expired.token,
                        remove_snapshots: BTreeSet::new(),
                    })),
                },
            },
            context,
            &receiving,
        )
        .await
        .unwrap();
    {
        let observed = receiving.observation();
        assert_eq!(observed.operation_id(), Some(operation_id));
        assert!(observed.connector_call_started());
        assert!(observed.connector_call_exited());
        let reclamation = observed.validated_outcome();
        let Some(Ok(ExternalMutationOutcome::KnownCommitted {
            effect: ExternalMutationEffect::Applied,
            receipt,
            finalization: ExternalMutationFinalization::Complete,
            ..
        })) = reclamation
        else {
            panic!("{reclamation:?}");
        };
        assert_eq!(observed.applied_receipt(), Some(receipt));
    }

    let final_table = load_static_fixture_table(runtime.as_ref(), before.identifier()).await;
    let final_metadata = final_table.metadata();
    assert_eq!(final_metadata.uuid(), source.uuid());
    assert_eq!(final_metadata.current_snapshot_id(), Some(t7));
    assert!(final_metadata.snapshot_by_id(t5).is_none());
    assert!(final_metadata.snapshot_by_id(t6).is_none());
    assert_eq!(
        final_metadata
            .current_snapshot()
            .unwrap()
            .parent_snapshot_id(),
        Some(t6)
    );
    assert_eq!(
        live_data_for_test(runtime.as_ref(), &final_table)
            .await
            .unwrap(),
        source_files
    );
    let observed = lease
        .observe_aggregate_state(request, storage, Some(t5))
        .await
        .unwrap();
    assert_eq!(observed.history, ConnectorAggregateStateHistory::Incomplete);
    assert!(
        observed
            .current
            .current_records
            .iter()
            .all(|record| record.owner != OWNER)
    );
    let ConnectorAggregateStateHead::Proven(latest) = observed.head else {
        panic!("T7 must retain the last complete state record");
    };
    assert_eq!(latest.snapshot_id, t6);
    assert_eq!(latest.record.binding, Some(l2.identity()));
    assert_eq!(latest.record.payload.as_ref(), b"complete-v2");
    let retained = &observed.current.versions[&observed.current.roots[OWNER].identity];
    assert_eq!(retained.identity(), l2.identity());
    assert_eq!(retained.format().version(), 2);
    let width = std::str::from_utf8(retained.content())
        .unwrap()
        .strip_prefix("fixed")
        .unwrap()
        .parse::<usize>()
        .unwrap();
    let surviving_component = batch
        .column(1)
        .as_any()
        .downcast_ref::<arrow::array::FixedSizeBinaryArray>()
        .unwrap();
    assert_eq!(width, surviving_component.value(0).len());
    let properties = final_metadata.properties();
    assert!(
        properties.contains_key(&crate::document_storage::keyed::keys::version_key(
            l2.identity()
        ))
    );
    assert!(
        !properties.contains_key(&crate::document_storage::keyed::keys::version_key(
            l1.identity()
        ))
    );
    assert!(!observed.current.versions.contains_key(&l1.identity()));
    let final_visible =
        load_static_fixture_table(runtime.as_ref(), fixture.table.identifier()).await;
    assert_eq!(
        final_visible.metadata().uuid(),
        fixture.table.metadata().uuid()
    );
    assert_eq!(
        final_visible.metadata_location(),
        fixture.table.metadata_location()
    );
    eprintln!(
        "T5={} expired T6={} expired T7={} retained L2={} reclaimed L1={}",
        t5,
        t6,
        t7,
        l2.identity().to_hex(),
        l1.identity().to_hex(),
    );
}

async fn keyed_fixture() -> Fixture {
    fixture().await
}

async fn prepare_keyed(fixture: &Fixture, payload: &'static [u8]) -> PreparedKeyed {
    let loaded = fixture
        .catalog
        .load_table(fixture.table.identifier())
        .await
        .unwrap();
    let metadata = loaded.metadata();
    let uuid = metadata.uuid().to_string();
    let base_snapshot_id = metadata.current_snapshot_id();
    let object = ConnectorTableObjectId::try_new(Bytes::copy_from_slice(uuid.as_bytes())).unwrap();
    let publication_id = novarocks_connector_types::testkit::lake_publication_id();
    let admission = document_storage_lease(fixture)
        .admit_management(
            ConnectorDocumentManagementAdmissionRequest::try_new(
                LocalConnectorBindingKey {
                    catalog_name: fixture.connector.descriptor().catalog_name.clone(),
                    incarnation: fixture.connector.incarnation(),
                },
                fixture.catalog_handle.clone(),
                ConnectorMutationOperationId::from_bytes(publication_id.to_bytes()),
                ConnectorTableIdentity {
                    catalog_name: fixture.connector.descriptor().catalog_name.clone(),
                    namespace: "db".into(),
                    table: "t".into(),
                },
                Some(object.clone()),
                ConnectorDocumentManagementOperation::Publication,
                context(),
            )
            .unwrap(),
        )
        .unwrap();
    let base = ConnectorWriteBaseVersion::try_new(Bytes::from(format!(
        "iceberg/write-base/v1/{uuid}/main/{}",
        crate::commit::write_shared::snapshot_token(base_snapshot_id)
    )))
    .unwrap();
    let declaration = ConnectorDocumentPublicationDeclaration::try_new(
        publication_id,
        admission,
        object,
        base,
        ConnectorManagedPublicationTechnique::Full,
        ConnectorManagedPublicationEmptyInputDisposition::CommitEmptyWrite,
        None,
        None,
    )
    .unwrap();
    // Connector-neutral opaque payloads. The connector owns framing/closure, not
    // the MV-specific interpretation of these D/L/B-shaped facts.
    let make = |name, version, refs, content: &'static [u8]| {
        ConnectorDocumentVersion::try_new(
            "novarocks.test",
            name,
            ConnectorDocumentFormat::try_new("novarocks.test", name, version).unwrap(),
            refs,
            Bytes::from_static(content),
        )
        .unwrap()
    };
    let d = make("definition", 1, vec![], b"definition");
    let l = make(
        "interpretation",
        2,
        vec![("definition".into(), d.identity())],
        b"layout",
    );
    let b = make(
        "binding",
        1,
        vec![
            ("definition".into(), d.identity()),
            ("interpretation".into(), l.identity()),
        ],
        b"binding",
    );
    let encoded_payload = match payload {
        b"result" => "cmVzdWx0",
        b"next" => "bmV4dA",
        _ => panic!("add a literal expected payload, not an encoder oracle"),
    };
    let records = BTreeMap::from([(
        "novarocks.doc.v2.record.novarocks.test~publication".into(),
        format!("2.{}.{encoded_payload}", b.identity().to_hex()),
    )]);
    // Independent literal JSON field order and base64url payloads. These
    // expectations do not call the product envelope encoder or property parser.
    let version_json = |name: &str, version: u32, refs: &str, content: &str, id: String| {
        format!(
            r#"{{"v":2,"owner":"novarocks.test","name":"{name}","format":{{"owner":"novarocks.test","name":"{name}","version":{version}}},"refs":{refs},"content":"{content}","id":"{id}"}}"#
        )
    };
    let d_id = d.identity().to_hex();
    let l_id = l.identity().to_hex();
    let b_id = b.identity().to_hex();
    let expected_properties = HashMap::from([
        (
            format!("novarocks.doc.v2.rev.{d_id}"),
            version_json("definition", 1, "[]", "ZGVmaW5pdGlvbg", d_id.clone()),
        ),
        (
            format!("novarocks.doc.v2.rev.{l_id}"),
            version_json(
                "interpretation",
                2,
                &format!(r#"[{{"rel":"definition","id":"{d_id}"}}]"#),
                "bGF5b3V0",
                l_id.clone(),
            ),
        ),
        (
            format!("novarocks.doc.v2.rev.{b_id}"),
            version_json(
                "binding",
                1,
                &format!(
                    r#"[{{"rel":"definition","id":"{d_id}"}},{{"rel":"interpretation","id":"{l_id}"}}]"#
                ),
                "YmluZGluZw",
                b_id.clone(),
            ),
        ),
        ("novarocks.doc.v2.root.novarocks.test".into(), b_id),
    ]);
    let documents = KeyedPublication {
        records: vec![ConnectorSnapshotRecord {
            owner: "novarocks.test".into(),
            name: "publication".into(),
            binding: Some(b.identity()),
            payload: Bytes::from_static(payload),
        }],
        versions: vec![d, l, b.clone()],
        roots: BTreeMap::from([("novarocks.test".into(), b.identity())]),
    };
    PreparedKeyed {
        intent: KeyedPublicationIntent {
            refresh_state: None,
            partition_removal: None,
            declaration: declaration.clone(),
            documents,
            partition_replace: None,
        },
        declaration,
        base_snapshot_id,
        records,
        expected_properties,
    }
}

fn keyed_begin(prepared: &PreparedKeyed) -> ConnectorWriteBeginRequest {
    ConnectorWriteBeginRequest {
        catalog_session: Default::default(),
        table: Arc::from("db.t"),
        target_ref: ConnectorWriteTargetRef::main(),
        intent: ConnectorWriteIntent::Append,
        purpose: ConnectorWriteAdmissionPurpose::MaterializedViewRefresh,
        input: data_input(),
        base: Some(prepared.declaration.expected_base().clone()),
        flavor: ConnectorWriteSessionFlavor::ApplicationDocumentPublication {
            declaration: Box::new(prepared.declaration.clone()),
            shape: ConnectorManagedPublicationShape::Data,
        },
        context: context(),
    }
}

fn empty_keyed_finish<'a>(
    control: &dyn ConnectorWriteControl,
    plan: &'a novarocks_connector_api::connector::write_stack::session::ConnectorWriteSessionPlan,
    prepared: &PreparedKeyed,
) -> ConnectorWriteFinishRequest<'a> {
    if prepared.declaration.technique() != ConnectorManagedPublicationTechnique::MetadataOnly {
        receive_write_query(
            control,
            plan.commit_session(),
            &plan.expected_targets(),
            Vec::new(),
        )
        .unwrap();
    }
    ConnectorWriteFinishRequest {
        commit: plan.commit_session(),
        row_count: 0,
        statistics: vec![],
        publication: ConnectorWriteFinishPublication::KeyedDocuments(prepared.intent.clone()),
        context: context(),
    }
}

fn expected_record_digest(records: &BTreeMap<String, String>) -> [u8; 32] {
    use sha2::{Digest, Sha256};
    let mut hash = Sha256::new();
    for (key, value) in records {
        for bytes in [key.as_bytes(), value.as_bytes()] {
            hash.update((bytes.len() as u32).to_be_bytes());
            hash.update(bytes);
        }
    }
    hash.finalize().into()
}

fn assert_keyed_evidence(
    fixture: &Fixture,
    plan: &novarocks_connector_api::connector::write_stack::session::ConnectorWriteSessionPlan,
    prepared: &PreparedKeyed,
) -> serde_json::Value {
    let evidence = iceberg_handle(fixture, plan).recovery_evidence().unwrap();
    assert_eq!(evidence.schema_version(), 5);
    let payload =
        crate::commit::write_stack::control::decode_write_recovery_facts_for_test(&evidence)
            .unwrap();
    assert_eq!(payload["version"], serde_json::json!(5));
    assert_eq!(
        payload["document_record_digest"],
        serde_json::json!(expected_record_digest(&prepared.records))
    );
    payload
}

fn actual_snapshot_updates(fixture: &Fixture) -> Vec<crate::iceberg::spec::Snapshot> {
    fixture
        .catalog
        .raw_updates()
        .iter()
        .flatten()
        .filter_map(|update| match update {
            TableUpdate::AddSnapshot { snapshot } => Some(snapshot.clone()),
            _ => None,
        })
        .collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn real_keyed_empty_full_begin_finish_reasserts_closure_with_v4_evidence() {
    let fixture = keyed_fixture().await;
    // The full replacement has both stages even with no parent and no rows.
    for expected_parent in [None, Some(())] {
        let prepared = prepare_keyed(
            &fixture,
            if expected_parent.is_none() {
                b"result"
            } else {
                b"next"
            },
        )
        .await;
        assert_eq!(
            prepared.base_snapshot_id.is_some(),
            expected_parent.is_some()
        );
        fixture.catalog.clear();
        fixture.load_modes.lock().unwrap().clear(); // passive owner trace extension
        let control = write_control(&fixture);
        let plan = control.begin_write(keyed_begin(&prepared)).unwrap();
        let result = control
            .finish_write(empty_keyed_finish(&control, &plan, &prepared))
            .unwrap();
        let ExternalMutationOutcome::KnownCommitted {
            receipt,
            finalization: ExternalMutationFinalization::Complete,
            ..
        } = result
        else {
            panic!("keyed finish must commit")
        };
        let id = receipt
            .committed_version()
            .and_then(|v| v.snapshot_id())
            .unwrap();
        let snapshots = actual_snapshot_updates(&fixture);
        let [deleted, appended] = snapshots.as_slice() else {
            panic!("Full refresh must publish both snapshots");
        };
        assert_eq!(deleted.parent_snapshot_id(), prepared.base_snapshot_id);
        assert_eq!(
            deleted.summary().operation,
            crate::iceberg::spec::Operation::Delete
        );
        assert_eq!(
            deleted.summary().additional_properties["total-records"],
            "0"
        );
        assert!(
            !deleted
                .summary()
                .additional_properties
                .contains_key(ICEBERG_WRITE_SESSION_MARKER_PROPERTY)
        );
        assert_eq!(appended.snapshot_id(), id);
        assert_eq!(appended.parent_snapshot_id(), Some(deleted.snapshot_id()));
        assert_eq!(
            appended.summary().operation,
            crate::iceberg::spec::Operation::Append
        );
        assert_eq!(
            appended.summary().additional_properties["total-records"],
            "0"
        );
        assert!(
            appended
                .summary()
                .additional_properties
                .contains_key(ICEBERG_WRITE_SESSION_MARKER_PROPERTY)
        );
        for (key, value) in &prepared.records {
            assert!(!deleted.summary().additional_properties.contains_key(key));
            assert_eq!(
                appended.summary().additional_properties.get(key),
                Some(value)
            );
        }
        let commits = fixture.catalog.commits();
        assert_eq!(commits.len(), 1);
        assert_eq!(
            commits[0].uuid_requirements,
            vec![fixture.table.metadata().uuid()]
        );
        assert_eq!(
            commits[0].ref_requirements,
            vec![("main".into(), prepared.base_snapshot_id)]
        );
        assert_eq!(
            commits[0].ref_updates,
            vec![("main".into(), deleted.snapshot_id()), ("main".into(), id)]
        );
        let updates = fixture.catalog.raw_updates();
        let properties: HashMap<_, _> = updates
            .iter()
            .flatten()
            .filter_map(|u| match u {
                TableUpdate::SetProperties { updates } => Some(updates),
                _ => None,
            })
            .flat_map(|p| p.iter())
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect();
        assert_eq!(properties, prepared.expected_properties);
        assert!(
            appended
                .summary()
                .additional_properties
                .keys()
                .all(|k| !k.starts_with("novarocks.managed.") && k != "novarocks.documents.v1")
        );
        let payload = assert_keyed_evidence(&fixture, &plan, &prepared);
        assert!(payload.get("attempt_owned").is_none());
        assert_eq!(payload["published_snapshot_id"], serde_json::json!(id));
        let modes = fixture.load_modes.lock().unwrap();
        assert!(!modes.is_empty());
        assert!(
            modes
                .iter()
                .all(|m| *m == crate::catalog::SnapshotLoading::Refs)
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn keyed_full_zero_output_deletes_then_appends_an_empty_snapshot() {
    let fixture = keyed_fixture().await;
    append_snapshot_for_test(
        fixture.connector.clone(),
        fixture.table.clone(),
        vec![written_file(&fixture.table, "keyed-old-data")],
        "main".into(),
        BTreeMap::new(),
    )
    .await
    .unwrap();
    let prepared = prepare_keyed(&fixture, b"result").await;
    fixture.catalog.clear();
    let control = write_control(&fixture);
    let plan = control.begin_write(keyed_begin(&prepared)).unwrap();
    assert!(matches!(
        control
            .finish_write(empty_keyed_finish(&control, &plan, &prepared))
            .unwrap(),
        ExternalMutationOutcome::KnownCommitted { .. }
    ));
    let snapshots = actual_snapshot_updates(&fixture);
    let [deleted, appended] = snapshots.as_slice() else {
        panic!("Full refresh must publish a deletion and an empty append");
    };
    assert_eq!(
        deleted.summary().operation,
        crate::iceberg::spec::Operation::Delete
    );
    assert_eq!(
        appended.summary().operation,
        crate::iceberg::spec::Operation::Append
    );
    assert_eq!(appended.parent_snapshot_id(), Some(deleted.snapshot_id()));
    assert_eq!(
        appended.summary().additional_properties["total-records"],
        "0"
    );
    let committed = fixture
        .catalog
        .load_table(fixture.table.identifier())
        .await
        .unwrap();
    assert!(live_data_paths(&fixture, &committed).await.is_empty());
    assert_eq!(fixture.catalog.commits().len(), 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn full_refresh_lost_reply_recognizes_delete_stage_and_recovers_the_original_append() {
    let fixture = publication_fixture(FormatVersion::V2, false, true, None).await;
    let prepared = prepare_keyed(&fixture, b"result").await;
    let control = write_control(&fixture);
    let plan = control.begin_write(keyed_begin(&prepared)).unwrap();
    let (request, path) = keyed_data_finish(&fixture, &plan, &prepared).await;
    let ExternalMutationOutcome::CommitUnknown { evidence, .. } =
        control.finish_write(request).unwrap()
    else {
        panic!("the applied send reply was lost");
    };
    let snapshots = actual_snapshot_updates(&fixture);
    let [deleted, append] = snapshots.as_slice() else {
        panic!("the original send must publish two snapshots");
    };
    let mut marked = snapshots.iter().filter(|snapshot| {
        snapshot
            .summary()
            .additional_properties
            .contains_key(ICEBERG_WRITE_SESSION_MARKER_PROPERTY)
    });
    assert_eq!(marked.next().unwrap().snapshot_id(), append.snapshot_id());
    assert!(marked.next().is_none());
    assert_eq!(append.parent_snapshot_id(), Some(deleted.snapshot_id()));
    assert_eq!(deleted.parent_snapshot_id(), prepared.base_snapshot_id);
    let storage = fixture
        .catalog
        .load_table(fixture.table.identifier())
        .await
        .unwrap();
    let (_, journal) = iceberg_handle(&fixture, &plan)
        .retained_publication()
        .unwrap()
        .unwrap();
    let original = journal
        .entry_descriptor(journal.current_entry().unwrap())
        .unwrap();
    let crate::commit::publication_descriptor::AttributionPlan::KeyedSnapshot(selection) =
        &original.attribution
    else {
        panic!("the frozen request must own grouped send attribution");
    };
    assert_eq!(selection.snapshot, append.snapshot_id());
    assert_eq!(selection.parent, prepared.base_snapshot_id);
    let witness = &deleted.summary().additional_properties
        [crate::commit::mv_send::FULL_REFRESH_STAGE_SUMMARY_KEY];
    let proof: serde_json::Value = serde_json::from_str(witness).unwrap();
    assert_eq!(proof["delete_snapshot"], deleted.snapshot_id());
    assert_eq!(proof["append_snapshot"], append.snapshot_id());
    assert_eq!(proof["table_uuid"], storage.metadata().uuid().to_string());

    let mut without_append = serde_json::to_value(storage.metadata()).unwrap();
    without_append["snapshots"]
        .as_array_mut()
        .unwrap()
        .retain(|snapshot| snapshot["snapshot-id"] != append.snapshot_id());
    without_append["current-snapshot-id"] = deleted.snapshot_id().into();
    without_append["refs"]["main"]["snapshot-id"] = deleted.snapshot_id().into();
    let without_append = serde_json::from_value(without_append).unwrap();
    assert!(matches!(
        original.attribution.observe_table_metadata(&without_append),
        Some(
            crate::commit::publication_descriptor::PositiveAttributionObservation::KeyedSnapshot {
                observed: crate::commit::mv_send::KeyedSnapshotObservation::Delete { .. },
                ..
            }
        )
    ));
    let ExternalMutationOutcome::KnownCommitted { receipt, .. } = control
        .reconcile_write(ConnectorWriteSessionReconcileRequest {
            commit: plan.commit_session(),
            evidence,
            context: context(),
        })
        .unwrap()
    else {
        panic!("the original append marker must reconcile the applied request");
    };
    assert_eq!(
        receipt.committed_version().and_then(|v| v.snapshot_id()),
        Some(append.snapshot_id())
    );
    assert_eq!(receipt.resulting_row_count(), Some(1));
    assert_eq!(fixture.catalog.commits().len(), 1);
    let table = fixture
        .catalog
        .load_table(fixture.table.identifier())
        .await
        .unwrap();
    assert_eq!(live_data_paths(&fixture, &table).await, [path]);
}

// Stage a real local Parquet object through the writer sealed by this session,
// then hand its original creation receipt to the publication owner.
async fn keyed_data_finish<'a>(
    fixture: &Fixture,
    plan: &'a novarocks_connector_api::connector::write_stack::session::ConnectorWriteSessionPlan,
    prepared: &PreparedKeyed,
) -> (ConnectorWriteFinishRequest<'a>, String) {
    let (request, path, _) = keyed_data_finish_observed(fixture, plan, prepared).await;
    (request, path)
}

async fn keyed_data_finish_observed<'a>(
    fixture: &Fixture,
    plan: &'a novarocks_connector_api::connector::write_stack::session::ConnectorWriteSessionPlan,
    prepared: &PreparedKeyed,
) -> (
    ConnectorWriteFinishRequest<'a>,
    String,
    Arc<std::sync::atomic::AtomicUsize>,
) {
    let (path, live) = receive_one_writer_row(fixture, plan).await;
    (
        ConnectorWriteFinishRequest {
            commit: plan.commit_session(),
            row_count: 1,
            statistics: vec![],
            publication: ConnectorWriteFinishPublication::KeyedDocuments(prepared.intent.clone()),
            context: context(),
        },
        path,
        live,
    )
}

async fn receive_one_writer_row(
    fixture: &Fixture,
    plan: &novarocks_connector_api::connector::write_stack::session::ConnectorWriteSessionPlan,
) -> (String, Arc<std::sync::atomic::AtomicUsize>) {
    receive_writer_row(
        fixture,
        plan,
        vec![Arc::new(arrow::array::Int64Array::from(vec![7]))],
    )
    .await
}

async fn receive_writer_row(
    fixture: &Fixture,
    plan: &novarocks_connector_api::connector::write_stack::session::ConnectorWriteSessionPlan,
    columns: Vec<arrow::array::ArrayRef>,
) -> (String, Arc<std::sync::atomic::AtomicUsize>) {
    use crate::commit::write_stack::execution::IcebergWriteStackExecution;
    use crate::commit::write_stack::test_support::{received_write_proof, write_query_identity};
    use novarocks_connector_api::connector::write_stack::{
        ConnectorOpenWriterRequest, ConnectorWriteExecution, ConnectorWriterPhysicalContext,
    };

    let [target] = plan.targets() else {
        panic!("the test write must seal one writer target");
    };
    let schema = Arc::new(arrow::datatypes::Schema::new(
        target
            .input()
            .fields_iter()
            .map(|binding| binding.field().clone())
            .collect::<Vec<_>>(),
    ));
    let batch = arrow::record_batch::RecordBatch::try_new(schema.clone(), columns).unwrap();
    let adapter = crate::commit::write_stack::runtime::build_write_adapter(
        novarocks_connector_types::ConnectorWriteBinding::new(
            fixture.catalog_handle.clone(),
            fixture.connector.descriptor().connector_name.clone(),
        ),
    );
    let execution = IcebergWriteStackExecution::new(
        fixture.catalog_handle.clone(),
        adapter.clone(),
        fixture
            .connector
            .runtime()
            .resources()
            .planning_binding()
            .clone(),
    );
    let physical = ConnectorWriterPhysicalContext::new(
        *Uuid::now_v7().as_bytes(),
        1,
        [2; 16],
        0,
        target.ordinal().get(),
    );
    let control = write_control(fixture);
    let query = write_query_identity();
    control
        .begin_write_query(
            plan.commit_session(),
            &query,
            &[target.ordinal()],
            Some(received_write_proof(target.ordinal(), physical)),
            None,
        )
        .unwrap();
    let mut writer = execution
        .open_writer(ConnectorOpenWriterRequest {
            physical_written_bytes: None,
            resources: Some(crate::commit::write_stack::test_support::writer_resources()),
            handle: target.handle().clone(),
            target: target.ordinal(),
            expected_schema: schema,
            physical,
            context: context(),
        })
        .await
        .unwrap();
    writer.append(batch).await.unwrap();
    let fragments = writer.finish().await.unwrap();
    let (fragments, author, live) =
        crate::commit::write_stack::test_support::paid_fragments_counted(&adapter, fragments);
    let [fragment] = fragments.as_slice() else {
        panic!("one writer row must produce one commit fragment");
    };
    let path = adapter
        .commit_fragment(fragment)
        .unwrap()
        .new_object_path()
        .unwrap()
        .to_owned();
    control
        .arrive_write_fragments(
            plan.commit_session(),
            &query,
            fragments
                .into_iter()
                .map(|fragment| (target.ordinal(), fragment))
                .collect(),
            &author,
        )
        .unwrap();
    control
        .confirm_write_received(plan.commit_session(), &query)
        .unwrap();
    (path, live)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn compact_row_delta_publishes_equality_files_with_inherited_sequence() {
    use crate::iceberg::spec::{DataContentType, ManifestContentType, Operation};
    use crate::write_codec::{IcebergWrittenOutputFacts, decode_write_receipt_output_facts};

    let fixture = fixture().await;
    seed_empty_snapshot(&fixture).await;
    let before = fixture
        .catalog
        .load_table(fixture.table.identifier())
        .await
        .unwrap();
    let control = write_control(&fixture);
    let plan = control
        .begin_write(ConnectorWriteBeginRequest {
            catalog_session: Default::default(),
            table: Arc::from("db.t"),
            target_ref: ConnectorWriteTargetRef::main(),
            intent: ConnectorWriteIntent::RowDelta,
            purpose: ConnectorWriteAdmissionPurpose::OrdinaryDml,
            input: novarocks_connector_api::connector::ConnectorWriteInputRequest::EqualityDelete {
                equality_fields: vec![
                    ConnectorWriteFieldRequest::try_new_typed(
                        Field::new("id", DataType::Int64, false),
                        novarocks_scalar_types::FunctionValueType::new(DataType::Int64, false),
                    )
                    .unwrap(),
                ],
            },
            base: None,
            flavor: ConnectorWriteSessionFlavor::Ordinary,
            context: context(),
        })
        .unwrap();
    let (path, live) = receive_one_writer_row(&fixture, &plan).await;
    assert!(live.load(std::sync::atomic::Ordering::Relaxed) > 0);
    let outcome = control
        .finish_write(ConnectorWriteFinishRequest {
            commit: plan.commit_session(),
            row_count: 1,
            statistics: vec![],
            publication: ConnectorWriteFinishPublication::None,
            context: context(),
        })
        .unwrap();
    let ExternalMutationOutcome::KnownCommitted { receipt, .. } = outcome else {
        panic!("the equality RowDelta must commit: {outcome:?}");
    };
    assert_eq!(
        decode_write_receipt_output_facts(&receipt).unwrap(),
        Some(IcebergWrittenOutputFacts {
            equality_delete_files: 1,
            ..IcebergWrittenOutputFacts::default()
        })
    );
    assert_eq!(live.load(std::sync::atomic::Ordering::Relaxed), 0);
    let after = fixture
        .catalog
        .load_table(fixture.table.identifier())
        .await
        .unwrap();
    let snapshot = after.metadata().current_snapshot().unwrap();
    assert_eq!(
        snapshot.parent_snapshot_id(),
        before.metadata().current_snapshot_id()
    );
    assert_eq!(snapshot.summary().operation, Operation::Delete);
    for key in [
        "added-equality-delete-files",
        "added-equality-deletes",
        "total-equality-deletes",
    ] {
        assert_eq!(
            snapshot
                .summary()
                .additional_properties
                .get(key)
                .map(String::as_str),
            Some("1"),
            "{key}"
        );
    }
    let list = crate::manifest::load_manifest_list(snapshot, after.file_io(), after.metadata())
        .await
        .unwrap();
    let [descriptor] = list.entries() else {
        panic!("one equality delete file must produce one manifest");
    };
    assert_eq!(descriptor.content, ManifestContentType::Deletes);
    assert_eq!(descriptor.sequence_number, snapshot.sequence_number());
    let manifest = crate::manifest::load_manifest(descriptor, after.file_io())
        .await
        .unwrap();
    let [entry] = manifest.entries() else {
        panic!("the compact manifest must contain the original writer file");
    };
    let file = entry.data_file();
    assert_eq!(file.content_type(), DataContentType::EqualityDeletes);
    assert_eq!(file.equality_ids(), Some(vec![1]));
    assert_eq!(file.file_path(), path);
    assert_eq!(file.record_count(), 1);
    assert_exact_target_mutation(
        &fixture,
        before.metadata().current_snapshot_id(),
        &["add-snapshot", "set-snapshot-ref"],
        snapshot.snapshot_id(),
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn keyed_unknown_retains_session_data_and_manifest_without_resend() {
    let fixture = keyed_fixture().await;
    let prepared = prepare_keyed(&fixture, b"result").await;
    assert_keyed_unknown_retains_artifacts(fixture, prepared).await;
}

pub(in crate::commit) async fn assert_compact_keyed_unknown_retains_artifacts() {
    let fixture = keyed_fixture().await;
    let prepared = prepare_keyed_variant(
        &fixture,
        ConnectorManagedPublicationTechnique::Incremental,
        false,
    )
    .await;
    assert_keyed_unknown_retains_artifacts(fixture, prepared).await;
}

async fn assert_keyed_unknown_retains_artifacts(fixture: Fixture, prepared: PreparedKeyed) {
    use std::sync::atomic::Ordering;
    let control = write_control(&fixture);
    let full = prepared.declaration.technique() == ConnectorManagedPublicationTechnique::Full;
    let shape = if full {
        ConnectorManagedPublicationShape::Data
    } else {
        ConnectorManagedPublicationShape::InsertOnlyChangeStream
    };
    let plan = control
        .begin_write(keyed_begin_shape(&prepared, shape))
        .unwrap();
    iceberg_handle(&fixture, &plan)
        .with_active_receiving(|receiving| {
            assert!(receiving.compact_files().is_empty());
            Ok(())
        })
        .unwrap();
    let (request, data, live) = keyed_data_finish_observed(&fixture, &plan, &prepared).await;
    assert!(live.load(Ordering::SeqCst) > 0);
    fixture.catalog.clear();
    fixture
        .catalog
        .fail_next(crate::iceberg::ErrorKind::Unexpected);
    let ExternalMutationOutcome::CommitUnknown { evidence, .. } =
        control.finish_write(request).unwrap()
    else {
        panic!("ambiguous send must stay unknown")
    };
    assert_eq!(live.load(Ordering::SeqCst), 0);
    let payload = assert_keyed_evidence(&fixture, &plan, &prepared);
    let (operation, _) = iceberg_handle(&fixture, &plan)
        .retained_publication()
        .unwrap()
        .unwrap();
    let records = operation.artifacts().unwrap();
    let paths: Vec<_> = records
        .iter()
        .map(|record| record.object.path().to_owned())
        .collect();
    assert!(paths.contains(&data));
    assert!(paths.len() > 1);
    let session_objects: Vec<_> = records
        .iter()
        .filter(|record| {
            matches!(
                record.origin,
                crate::commit::model::ArtifactOrigin::Received {
                    publishes: crate::commit::model::ReceivedPublication::ViaManifest,
                }
            )
        })
        .map(|record| record.object.path())
        .collect();
    assert_eq!(session_objects, [data.as_str()]);
    assert!(payload.get("artifacts").is_none());
    assert!(payload.get("session_references").is_none());
    for path in &paths {
        assert!(std::path::Path::new(path.strip_prefix("file://").unwrap()).exists());
    }
    let lists = actual_snapshot_updates(&fixture);
    assert_eq!(lists.len(), if full { 2 } else { 1 });
    assert!(
        lists
            .iter()
            .all(|snapshot| paths.contains(&snapshot.manifest_list().to_string()))
    );
    let append = lists.last().unwrap();
    assert_eq!(append.summary().additional_properties["added-records"], "1");
    if full {
        let deleted = &lists[0];
        assert_eq!(deleted.parent_snapshot_id(), prepared.base_snapshot_id);
        assert_eq!(append.parent_snapshot_id(), Some(deleted.snapshot_id()));
        assert_eq!(
            deleted.summary().additional_properties["total-records"],
            "0"
        );
        assert_eq!(append.summary().additional_properties["total-records"], "1");
    }
    assert_eq!(
        lists
            .iter()
            .filter(|snapshot| snapshot
                .summary()
                .additional_properties
                .contains_key(ICEBERG_WRITE_SESSION_MARKER_PROPERTY))
            .count(),
        1
    );
    assert_eq!(fixture.catalog.commits().len(), 1);
    assert!(matches!(
        control
            .reconcile_write(ConnectorWriteSessionReconcileRequest {
                commit: plan.commit_session(),
                evidence,
                context: context()
            })
            .unwrap(),
        ExternalMutationOutcome::CommitUnknown { .. }
    ));
    assert_eq!(fixture.catalog.commits().len(), 1);
    for path in &paths {
        assert!(std::path::Path::new(path.strip_prefix("file://").unwrap()).exists());
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn keyed_full_refresh_conflict_with_zero_retries_cleans_owned_files() {
    use novarocks_failure_types::{
        FailureProjection, connector_reason::COMMIT_TRANSACTION_CONFLICT,
    };

    let fixture = publication_fixture(FormatVersion::V2, false, false, Some(0)).await;
    let prepared = prepare_keyed(&fixture, b"result").await;
    let control = write_control(&fixture);
    let plan = control.begin_write(keyed_begin(&prepared)).unwrap();
    let (request, data) = keyed_data_finish(&fixture, &plan, &prepared).await;
    fixture.catalog.clear();
    fixture
        .catalog
        .fail_next(crate::iceberg::ErrorKind::CatalogCommitConflicts);
    let ExternalMutationOutcome::KnownUncommitted {
        failure,
        cleanup: ExternalMutationFinalization::Complete,
    } = control.finish_write(request).unwrap()
    else {
        panic!("definite conflict must reject")
    };
    assert_eq!(
        failure.kind(),
        novarocks_connector_api::connector::ConnectorMutationFailureKind::Conflict
    );
    assert_eq!(failure.failure_fact().reason(), COMMIT_TRANSACTION_CONFLICT);
    assert_eq!(fixture.catalog.commits().len(), 1);
    let snapshots = actual_snapshot_updates(&fixture);
    let [deleted, appended] = snapshots.as_slice() else {
        panic!("one rejected Full request contains two snapshots");
    };
    assert_eq!(
        deleted.summary().operation,
        crate::iceberg::spec::Operation::Delete
    );
    assert_eq!(
        appended.summary().operation,
        crate::iceberg::spec::Operation::Append
    );
    assert_eq!(appended.parent_snapshot_id(), Some(deleted.snapshot_id()));
    assert!(!std::path::Path::new(data.strip_prefix("file://").unwrap()).exists());
    for snapshot in snapshots {
        let list = std::path::Path::new(snapshot.manifest_list().strip_prefix("file://").unwrap());
        assert!(
            !list.exists(),
            "rejected manifest list still exists: {list:?}"
        );
    }
    assert!(
        fixture
            .catalog
            .load_table(fixture.table.identifier())
            .await
            .unwrap()
            .metadata()
            .current_snapshot_id()
            .is_none()
    );
}

// Preserve the two legacy session tests' unique branch/repartition facts while
// using the existing independent record and closure expectations.
async fn prepare_keyed_variant(
    fixture: &Fixture,
    technique: ConnectorManagedPublicationTechnique,
    repartition: bool,
) -> PreparedKeyed {
    let mut prepared = prepare_keyed(fixture, b"result").await;
    let (replacement, expected_partitioning) = if repartition {
        let loaded = fixture
            .catalog
            .load_table(fixture.table.identifier())
            .await
            .unwrap();
        let metadata = loaded.metadata();
        assert!(metadata.default_partition_spec().is_unpartitioned());
        let prior = ConnectorManagedPartitionSpecObservation::try_from_fields(
            metadata.default_partition_spec_id(),
            &[],
        )
        .unwrap();
        let replacement = ConnectorManagedPartitionSpecReplacement::try_new(
            ConnectorWriteOperationId::from_bytes(prepared.declaration.publication_id().to_bytes()),
            prior,
            vec![
                ConnectorManagedPartitionField::try_new(
                    1,
                    0,
                    ConnectorManagedPartitionTransform::Identity,
                )
                .unwrap(),
            ],
        )
        .unwrap();
        let expected = crate::commit::write_stack::repartition::prepare_managed_repartition(
            metadata,
            &replacement,
            &context(),
        )
        .unwrap()
        .committed()
        .clone();
        assert_ne!(expected.spec_id(), metadata.default_partition_spec_id());
        assert_eq!(expected.fields().len(), 1);
        assert_eq!(expected.fields()[0].source_field_id(), 1);
        assert_eq!(expected.fields()[0].source_column_name(), "id");
        assert_eq!(
            expected.fields()[0].transform(),
            ConnectorManagedPartitionTransform::Identity
        );
        (Some(replacement), Some(expected))
    } else {
        (None, None)
    };
    let declaration = ConnectorDocumentPublicationDeclaration::try_new(
        prepared.declaration.publication_id(),
        prepared.declaration.admission().clone(),
        prepared.declaration.target_object_id().clone(),
        prepared.declaration.expected_base().clone(),
        technique,
        ConnectorManagedPublicationEmptyInputDisposition::CommitEmptyWrite,
        replacement,
        expected_partitioning,
    )
    .unwrap();
    prepared.intent.declaration = declaration.clone();
    prepared.declaration = declaration;
    prepared
}

fn keyed_begin_shape(
    prepared: &PreparedKeyed,
    shape: ConnectorManagedPublicationShape,
) -> ConnectorWriteBeginRequest {
    let mut request = keyed_begin(prepared);
    request.intent = match (prepared.declaration.technique(), shape) {
        (ConnectorManagedPublicationTechnique::Full, _) => ConnectorWriteIntent::Append,
        (
            ConnectorManagedPublicationTechnique::Incremental,
            ConnectorManagedPublicationShape::RowMutation,
        ) => ConnectorWriteIntent::RowDelta,
        (ConnectorManagedPublicationTechnique::Incremental, _)
        | (ConnectorManagedPublicationTechnique::MetadataOnly, _) => ConnectorWriteIntent::Append,
    };
    request.input = match shape {
        ConnectorManagedPublicationShape::RowMutation => row_mutation_input(),
        ConnectorManagedPublicationShape::Data
        | ConnectorManagedPublicationShape::InsertOnlyChangeStream => data_input(),
    };
    request.flavor = ConnectorWriteSessionFlavor::ApplicationDocumentPublication {
        declaration: Box::new(prepared.declaration.clone()),
        shape,
    };
    request
}

async fn assert_keyed_branch_publication(
    fixture: &Fixture,
    prepared: &PreparedKeyed,
    snapshot_id: i64,
    expected_updates: &[&'static str],
) -> Table {
    let commits = fixture.catalog.commits();
    let snapshots = actual_snapshot_updates(fixture);
    let published = snapshots.last().expect("publication snapshot");
    assert_eq!(published.snapshot_id(), snapshot_id);
    if prepared.declaration.technique() == ConnectorManagedPublicationTechnique::Full {
        let [deleted, append] = snapshots.as_slice() else {
            panic!("Full publication requires a delete followed by append");
        };
        assert_eq!(commits.len(), 1);
        assert_eq!(
            commits[0].uuid_requirements,
            vec![fixture.table.metadata().uuid()]
        );
        assert_eq!(
            commits[0].ref_requirements,
            vec![("main".into(), prepared.base_snapshot_id)]
        );
        assert_eq!(commits[0].update_kinds, expected_updates);
        assert_eq!(
            commits[0].ref_updates,
            vec![
                ("main".into(), deleted.snapshot_id()),
                ("main".into(), snapshot_id)
            ]
        );
        assert_eq!(deleted.parent_snapshot_id(), prepared.base_snapshot_id);
        assert_eq!(append.parent_snapshot_id(), Some(deleted.snapshot_id()));
        assert_eq!(
            deleted.summary().operation,
            crate::iceberg::spec::Operation::Delete
        );
        assert_eq!(
            append.summary().operation,
            crate::iceberg::spec::Operation::Append
        );
        assert!(
            !deleted
                .summary()
                .additional_properties
                .contains_key(ICEBERG_WRITE_SESSION_MARKER_PROPERTY)
        );
        assert!(
            prepared
                .records
                .keys()
                .all(|key| !deleted.summary().additional_properties.contains_key(key))
        );
    } else {
        assert_exact_target_mutation(
            fixture,
            prepared.base_snapshot_id,
            expected_updates,
            snapshot_id,
        );
        assert_eq!(snapshots.len(), 1);
        assert_eq!(published.parent_snapshot_id(), prepared.base_snapshot_id);
    }
    for requirement in ["assert-current-schema-id", "assert-default-spec-id"] {
        assert!(commits[0].requirement_kinds.contains(&requirement));
    }
    let actual_records: BTreeMap<_, _> = published
        .summary()
        .additional_properties
        .iter()
        .filter(|(key, _)| key.starts_with("novarocks.doc.v2.record."))
        .map(|(key, value)| (key.clone(), value.clone()))
        .collect();
    assert_eq!(actual_records, prepared.records);
    let updates = fixture.catalog.raw_updates();
    let actual_private: HashMap<_, _> = updates
        .iter()
        .flatten()
        .filter_map(|u| match u {
            TableUpdate::SetProperties { updates } => Some(updates),
            _ => None,
        })
        .flat_map(|p| p.iter())
        .filter(|(key, _)| key.starts_with("novarocks.doc."))
        .map(|(key, value)| (key.clone(), value.clone()))
        .collect();
    assert_eq!(actual_private, prepared.expected_properties);
    let table = fixture
        .catalog
        .load_table(fixture.table.identifier())
        .await
        .unwrap();
    let committed_private: HashMap<_, _> = table
        .metadata()
        .properties()
        .iter()
        .filter(|(key, _)| key.starts_with("novarocks.doc."))
        .map(|(key, value)| (key.clone(), value.clone()))
        .collect();
    assert_eq!(committed_private, prepared.expected_properties);
    table
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn real_keyed_incremental_row_mutation_prepares_begins_and_finishes_one_exact_publication() {
    use crate::commit::write_stack::domain::IcebergWriteBranch;
    let fixture = row_lineage_fixture().await;
    seed_empty_snapshot(&fixture).await;
    let before = fixture
        .catalog
        .load_table(fixture.table.identifier())
        .await
        .unwrap();
    let before_live = live_data_for_test(fixture.connector.runtime().as_ref(), &before)
        .await
        .unwrap();
    assert!(before_live.is_empty());
    let mut prepared = prepare_keyed_variant(
        &fixture,
        ConnectorManagedPublicationTechnique::Incremental,
        false,
    )
    .await;
    let expected_base = crate::commit::write_shared::mv_content_position_base(
        before.metadata(),
        "main",
        prepared.base_snapshot_id,
    )
    .unwrap();
    let previous = &prepared.declaration;
    let declaration = ConnectorDocumentPublicationDeclaration::try_new(
        previous.publication_id(),
        previous.admission().clone(),
        previous.target_object_id().clone(),
        expected_base,
        previous.technique(),
        previous.empty_input(),
        None,
        None,
    )
    .unwrap();
    prepared.intent.declaration = declaration.clone();
    prepared.declaration = declaration;
    let request = keyed_begin_shape(&prepared, ConnectorManagedPublicationShape::RowMutation);
    assert_eq!(request.intent, ConnectorWriteIntent::RowDelta);
    fixture.catalog.clear();
    let control = write_control(&fixture);
    let plan = control.begin_write(request).unwrap();
    let handle = iceberg_handle(&fixture, &plan);
    assert_eq!(handle.table().format_version(), 3);
    assert_eq!(
        handle.table().schema_id(),
        before.metadata().current_schema_id()
    );
    assert_eq!(handle.table().base_snapshot_id(), prepared.base_snapshot_id);
    assert_eq!(
        handle
            .targets()
            .iter()
            .map(|target| target.branch())
            .collect::<Vec<_>>(),
        vec![IcebergWriteBranch::Data, IcebergWriteBranch::DeletionVector]
    );
    assert_eq!(plan.targets().len(), 2);
    assert!(plan.targets()[0].route().is_some());
    assert!(plan.targets()[1].position_materialization().is_some());
    assert!(handle.mutation_read().is_some());
    // The exact bytes may be bound before finish; finish's same-value binding
    // must be idempotent and retain these bytes through checked send.
    assert!(handle.document_records().unwrap().is_none());
    handle
        .bind_document_records(prepared.records.clone())
        .unwrap();
    assert_eq!(
        handle.document_records().unwrap(),
        Some(prepared.records.clone())
    );
    assert!(fixture.catalog.commits().is_empty());
    let result = control
        .finish_write(empty_keyed_finish(&control, &plan, &prepared))
        .unwrap();
    let ExternalMutationOutcome::KnownCommitted {
        receipt,
        finalization: ExternalMutationFinalization::Complete,
        ..
    } = result
    else {
        panic!("keyed incremental publication must commit")
    };
    assert_eq!(receipt.resulting_row_count(), Some(0));
    let snapshot_id = receipt
        .committed_version()
        .and_then(|v| v.snapshot_id())
        .unwrap();
    let after = assert_keyed_branch_publication(
        &fixture,
        &prepared,
        snapshot_id,
        &["set-properties", "add-snapshot", "set-snapshot-ref"],
    )
    .await;
    assert_eq!(
        live_data_for_test(fixture.connector.runtime().as_ref(), &after)
            .await
            .unwrap(),
        before_live
    );
    assert_eq!(
        after.metadata().current_schema().as_ref(),
        before.metadata().current_schema().as_ref()
    );
    assert_eq!(
        handle.document_records().unwrap(),
        Some(prepared.records.clone())
    );
    assert_keyed_evidence(&fixture, &plan, &prepared);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn real_keyed_eager_repartition_prepares_begins_and_finishes_one_exact_publication() {
    use crate::commit::write_stack::domain::IcebergWriteBranch;
    let fixture = keyed_fixture().await;
    let before = fixture
        .catalog
        .load_table(fixture.table.identifier())
        .await
        .unwrap();
    let prepared =
        prepare_keyed_variant(&fixture, ConnectorManagedPublicationTechnique::Full, true).await;
    let expected = prepared
        .declaration
        .expected_committed_partitioning()
        .unwrap()
        .clone();
    let request = keyed_begin_shape(&prepared, ConnectorManagedPublicationShape::Data);
    fixture.catalog.clear();
    let control = write_control(&fixture);
    let plan = control.begin_write(request).unwrap();
    let handle = iceberg_handle(&fixture, &plan);
    assert_eq!(plan.targets().len(), 1);
    assert_eq!(handle.targets()[0].branch(), IcebergWriteBranch::Data);
    // Commit authority remains on the old generation; writer binding already
    // names the prospective partition spec before any file can be produced.
    assert_eq!(
        handle.table().schema_id(),
        before.metadata().current_schema_id()
    );
    assert_eq!(
        handle.table().default_partition_spec_id(),
        before.metadata().default_partition_spec_id()
    );
    let adapter = crate::commit::write_stack::runtime::build_write_adapter(
        novarocks_connector_types::ConnectorWriteBinding::new(
            fixture.catalog_handle.clone(),
            fixture.connector.descriptor().connector_name.clone(),
        ),
    );
    let writer = adapter.writer_handle(plan.targets()[0].handle()).unwrap();
    assert_eq!(
        writer.table().schema_id(),
        before.metadata().current_schema_id()
    );
    assert_eq!(
        writer.table().default_partition_spec_id(),
        expected.spec_id()
    );
    let data = writer.data().unwrap();
    // The recipe freezes the connector's authoritative SDK schema, while the
    // execution input schema is admitted separately by write adaptation.
    let target_schema: crate::iceberg::spec::Schema = serde_json::from_str(
        data.target_schema_json()
            .expect("eager repartition must retain its frozen target schema"),
    )
    .unwrap();
    assert_eq!(&target_schema, before.metadata().current_schema().as_ref());
    assert_eq!(data.partition_source_column_names(), &["id".to_string()]);
    assert_eq!(data.transform_exprs(), &["identity".to_string()]);
    assert_eq!(
        data.partition_column_names(),
        &[expected.fields()[0].partition_field_name().to_string()]
    );
    assert!(handle.document_records().unwrap().is_none());
    handle
        .bind_document_records(prepared.records.clone())
        .unwrap();
    assert!(fixture.catalog.commits().is_empty());
    let result = control
        .finish_write(empty_keyed_finish(&control, &plan, &prepared))
        .unwrap();
    let ExternalMutationOutcome::KnownCommitted {
        receipt,
        finalization: ExternalMutationFinalization::Complete,
        ..
    } = result
    else {
        panic!("keyed eager repartition must commit")
    };
    assert_eq!(receipt.resulting_row_count(), Some(0));
    assert_eq!(receipt.committed_partitioning(), Some(&expected));
    let snapshot_id = receipt
        .committed_version()
        .and_then(|v| v.snapshot_id())
        .unwrap();
    let after = assert_keyed_branch_publication(
        &fixture,
        &prepared,
        snapshot_id,
        &[
            "add-spec",
            "set-default-spec",
            "add-snapshot",
            "set-snapshot-ref",
            "add-snapshot",
            "set-snapshot-ref",
            "set-properties",
        ],
    )
    .await;
    assert_eq!(
        after.metadata().default_partition_spec_id(),
        expected.spec_id()
    );
    assert_eq!(
        after.metadata().current_schema().as_ref(),
        before.metadata().current_schema().as_ref()
    );
    assert!(
        live_data_for_test(fixture.connector.runtime().as_ref(), &after)
            .await
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        handle.document_records().unwrap(),
        Some(prepared.records.clone())
    );
    assert_keyed_evidence(&fixture, &plan, &prepared);
    let evidence = handle.recovery_evidence().unwrap();
    let reconciled = control
        .reconcile_write(ConnectorWriteSessionReconcileRequest {
            commit: plan.commit_session(),
            evidence,
            context: context(),
        })
        .unwrap();
    let ExternalMutationOutcome::KnownCommitted {
        receipt: reconciled,
        finalization: ExternalMutationFinalization::Complete,
        ..
    } = reconciled
    else {
        panic!("known keyed eager repartition must reconcile idempotently")
    };
    assert_eq!(reconciled.resulting_row_count(), Some(0));
    assert_eq!(reconciled.committed_partitioning(), Some(&expected));
    assert_eq!(
        reconciled.committed_version().and_then(|v| v.snapshot_id()),
        Some(snapshot_id)
    );
    assert_eq!(fixture.catalog.commits().len(), 1);

    // A later Full refresh reads an evolved storage table and writes only its
    // current default spec. The older spec still has to remain available.
    assert!(after.metadata().partition_specs_iter().count() > 1);
    let next = prepare_keyed(&fixture, b"next").await;
    assert_eq!(next.base_snapshot_id, Some(snapshot_id));
    fixture.catalog.clear();
    let plan = control.begin_write(keyed_begin(&next)).unwrap();
    let (request, path) = keyed_data_finish(&fixture, &plan, &next).await;
    let ExternalMutationOutcome::KnownCommitted { receipt, .. } =
        control.finish_write(request).unwrap()
    else {
        panic!("Full refresh must accept storage with more than one spec");
    };
    assert_eq!(receipt.resulting_row_count(), Some(1));
    let snapshots = actual_snapshot_updates(&fixture);
    let [deleted, appended] = snapshots.as_slice() else {
        panic!("Full refresh must publish both snapshots");
    };
    assert_eq!(deleted.parent_snapshot_id(), Some(snapshot_id));
    assert_eq!(appended.parent_snapshot_id(), Some(deleted.snapshot_id()));
    assert_eq!(
        deleted.summary().additional_properties["total-records"],
        "0"
    );
    assert_eq!(
        appended.summary().additional_properties["total-records"],
        "1"
    );
    let after = fixture
        .catalog
        .load_table(fixture.table.identifier())
        .await
        .unwrap();
    assert_eq!(
        after.metadata().default_partition_spec_id(),
        expected.spec_id()
    );
    assert_eq!(live_data_paths(&fixture, &after).await, [path]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn keyed_fixed_result_conflict_at_write_admission_does_not_send() {
    use novarocks_failure_types::{
        FailureProjection, connector_reason::ICEBERG_COMMIT_VALIDATION_CONFLICT,
    };

    let fixture = row_lineage_fixture().await;
    seed_empty_snapshot(&fixture).await;
    let before = fixture
        .catalog
        .load_table(fixture.table.identifier())
        .await
        .unwrap();
    let head = before.metadata().current_snapshot_id();
    let mut prepared = prepare_keyed_variant(
        &fixture,
        ConnectorManagedPublicationTechnique::Incremental,
        false,
    )
    .await;
    let original = prepared.declaration.clone();
    let position =
        crate::commit::write_shared::mv_content_position_base(before.metadata(), "main", head)
            .unwrap();
    append_snapshot_for_test(
        fixture.connector.clone(),
        before,
        Vec::new(),
        "main".into(),
        BTreeMap::new(),
    )
    .await
    .unwrap();
    fixture
        .connector
        .runtime()
        .control_state()
        .invalidate_table_cache("db", "t");
    let winner = fixture
        .catalog
        .load_table(fixture.table.identifier())
        .await
        .unwrap();
    assert_ne!(head, winner.metadata().current_snapshot_id());
    fixture.catalog.clear();
    let control = write_control(&fixture);
    use ConnectorManagedPublicationShape::{Data, InsertOnlyChangeStream, RowMutation};
    use ConnectorManagedPublicationTechnique::{Full, Incremental, MetadataOnly};
    let declared = || original.expected_base().clone();
    for (technique, shape, base, fixed, conflict) in [
        (Incremental, InsertOnlyChangeStream, declared(), true, true),
        (Incremental, RowMutation, position, true, true),
        (MetadataOnly, Data, declared(), true, true),
        (Full, Data, declared(), true, true),
        // A full overwrite may retry after admission. It has no fixed-head
        // conflict classification for an unrelated stale admission token.
        (Full, Data, declared(), false, false),
        (Incremental, RowMutation, declared(), true, false),
        (Incremental, Data, declared(), true, false),
        (
            Incremental,
            InsertOnlyChangeStream,
            ConnectorWriteBaseVersion::try_new(Bytes::from_static(b"invalid-base")).unwrap(),
            true,
            false,
        ),
    ] {
        let declaration = ConnectorDocumentPublicationDeclaration::try_new(
            original.publication_id(),
            original.admission().clone(),
            original.target_object_id().clone(),
            base,
            technique,
            original.empty_input(),
            None,
            None,
        )
        .unwrap();
        prepared.declaration = if fixed {
            declaration.with_fixed_result_head(head).unwrap()
        } else {
            declaration
        };
        let Err(error) = control.begin_write(keyed_begin_shape(&prepared, shape)) else {
            panic!("stale or malformed publication reached a write session");
        };
        assert_eq!(
            error.failure_fact().reason() == ICEBERG_COMMIT_VALIDATION_CONFLICT,
            conflict,
            "{technique:?} {shape:?} fixed={fixed}: {error:?}"
        );
        if !conflict {
            assert_eq!(
                error.kind(),
                novarocks_connector_types::ConnectorErrorKind::InvalidRequest
            );
        }
        assert!(fixture.catalog.commits().is_empty());
    }
}
