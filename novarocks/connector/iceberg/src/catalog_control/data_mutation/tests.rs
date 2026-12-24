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

use super::*;
use std::time::{Duration, Instant};

use novarocks_connector_api::connector::{
    ConnectorDataMutationExecuteRequest, ConnectorDataMutationPlanningRequest, ConnectorMetadata,
    ConnectorRequestContext, ConnectorTableRequest, ConnectorTableResolution,
};
use novarocks_connector_types::{
    CatalogConnectorBinding, CatalogName, ConnectorMutationOperationId, ConnectorName,
    ConnectorTableHandle, ConnectorTableIdentity, LocalConnectorBindingEpoch,
};

use crate::access_binding::IcebergReadBinding;
use crate::catalog_control::IcebergCatalogControlState;
use crate::iceberg::TableCreation;
use crate::iceberg::spec::{FormatVersion, NestedField, PrimitiveType, Schema, Type};
use crate::resources::IcebergMetadataResources;

pub(super) fn table_context() -> ConnectorRequestContext {
    ConnectorRequestContext::try_new(
        Instant::now() + Duration::from_secs(30),
        novarocks_resource_api::stop::StopSource::new().view(),
        novarocks_connector_types::testkit::statement_operation_identity(),
    )
    .expect("table context")
}

pub(super) fn exact_connector_with_empty_table() -> (
    tokio::runtime::Runtime,
    crate::testkit::rest_catalog::RestTestCatalog,
    Arc<IcebergMetadata>,
) {
    exact_connector_with_table(
        FormatVersion::V2,
        NestedField::optional(1, "value", Type::Primitive(PrimitiveType::Long)),
        Vec::new(),
        None,
    )
}

pub(super) fn exact_connector_with_table(
    version: FormatVersion,
    field: NestedField,
    properties: Vec<(String, String)>,
    object_store: Option<novarocks_fs::ObjectStoreConfig>,
) -> (
    tokio::runtime::Runtime,
    crate::testkit::rest_catalog::RestTestCatalog,
    Arc<IcebergMetadata>,
) {
    let warehouse = crate::testkit::rest_catalog::RestTestCatalog::start();
    let mut definition = warehouse.catalog_properties().to_vec();
    definition.push(("iceberg.add-files-procedure.enabled".into(), "true".into()));
    let (executor, connector) =
        connector_with_table(version, field, properties, object_store, &definition);
    (executor, warehouse, connector)
}

fn connector_with_table(
    version: FormatVersion,
    field: NestedField,
    properties: Vec<(String, String)>,
    object_store: Option<novarocks_fs::ObjectStoreConfig>,
    definition: &[(String, String)],
) -> (tokio::runtime::Runtime, Arc<IcebergMetadata>) {
    let executor = tokio::runtime::Runtime::new().expect("runtime");
    let configuration = crate::catalog_config::parse_catalog_configuration("ice", definition)
        .expect("configuration");
    let binding = IcebergReadBinding::new(
        object_store,
        novarocks_fs::FsAccessResolver::new(),
        Arc::new(novarocks_fs::TokioFileIoRuntime::new(
            executor.handle().clone(),
        )),
        novarocks_fs::TokioRefreshExecutor::shared(executor.handle().clone()),
        Arc::new(novarocks_fs::TokioFileIoSpawner::new(
            executor.handle().clone(),
        )),
    );
    let resources = IcebergMetadataResources::new(binding, executor.handle().clone());
    let runtime = Arc::new(
        IcebergMetadataContext::try_new(IcebergCatalogControlState::new(configuration), resources)
            .expect("control runtime"),
    );
    executor.block_on(async {
        use crate::catalog::CatalogNamespaceName;
        use crate::catalog::catalog_request::CatalogPublicationRequest;
        use crate::catalog::error::CatalogOutcome;
        let generation = LocalConnectorBindingEpoch::from_bytes([8; 16]);
        let outcome = crate::catalog::admission_test_support::publish_catalog_fixture(
            &runtime,
            generation,
            CatalogPublicationRequest::CreateNamespace {
                namespace: CatalogNamespaceName::new("db"),
                properties: HashMap::new(),
                no_op_if_exists: false,
            },
        )
        .await;
        assert!(
            matches!(outcome, CatalogOutcome::KnownCommitted { .. }),
            "{outcome:?}"
        );
        let schema = Schema::builder()
            .with_fields(vec![field.into()])
            .build()
            .unwrap();
        let outcome = crate::catalog::admission_test_support::publish_catalog_fixture(
            &runtime,
            generation,
            CatalogPublicationRequest::CreateTable {
                namespace: CatalogNamespaceName::new("db"),
                creation: TableCreation::builder()
                    .name("t".into())
                    .schema(schema)
                    .format_version(version)
                    .properties(properties)
                    .build(),
                no_op_if_exists: false,
            },
        )
        .await;
        assert!(
            matches!(outcome, CatalogOutcome::KnownCommitted { .. }),
            "{outcome:?}"
        );
    });
    let descriptor = CatalogConnectorBinding {
        connector_name: ConnectorName::parse("iceberg").expect("connector"),
        catalog_name: CatalogName::parse("ice").expect("instance"),
    };
    let connector = Arc::new(IcebergMetadata::new(
        descriptor,
        LocalConnectorBindingEpoch::from_bytes([8; 16]),
        runtime,
    ));
    (executor, connector)
}

fn truncate_request(
    key: LocalConnectorBindingKey,
    catalog_name: CatalogName,
    operation_id: ConnectorMutationOperationId,
    target_ref: &str,
) -> ConnectorDataMutationPlanningRequest {
    let handle =
        ConnectorTableHandle::try_new(catalog_name, Bytes::from_static(b"table")).expect("handle");
    ConnectorDataMutationPlanningRequest::try_new(
        operation_id,
        key,
        ConnectorDataMutationOperation::truncate(handle, target_ref).expect("operation"),
        table_context(),
    )
    .expect("request")
}

#[test]
fn a_slow_truncate_plan_does_not_hold_up_a_different_table_in_the_same_generation() {
    use crate::catalog::{
        CatalogNamespaceName, admission_test_support::publish_catalog_fixture,
        catalog_request::CatalogPublicationRequest, error::CatalogOutcome,
    };
    use crate::testkit::rest_catalog::{RestTestCatalog, hold_request};
    use std::sync::atomic::{AtomicBool, Ordering};

    let armed = Arc::new(AtomicBool::new(false));
    let gate = armed.clone();
    let (intercept, mut held) = hold_request(move |req| {
        gate.load(Ordering::SeqCst)
            && req.method == "GET"
            && req.path() == "/v1/namespaces/db/tables/t"
    });
    let warehouse = RestTestCatalog::with_interceptor(intercept);
    let field = || NestedField::optional(1, "value", Type::Primitive(PrimitiveType::Long));
    let (executor, connector) = connector_with_table(
        FormatVersion::V2,
        field(),
        vec![],
        None,
        &warehouse.catalog_properties(),
    );
    let adapter = IcebergDataMutationAdapter::try_new(Arc::clone(&connector)).unwrap();
    let result = executor.block_on(publish_catalog_fixture(
        connector.runtime(),
        connector.incarnation(),
        CatalogPublicationRequest::CreateTable {
            namespace: CatalogNamespaceName::new("db"),
            creation: TableCreation::builder()
                .name("other".into())
                .schema(
                    Schema::builder()
                        .with_fields(vec![field().into()])
                        .build()
                        .unwrap(),
                )
                .format_version(FormatVersion::V2)
                .build(),
            no_op_if_exists: false,
        },
    ));
    assert!(
        matches!(result, CatalogOutcome::KnownCommitted { .. }),
        "{result:?}"
    );
    let planning = |table: &str, context: ConnectorRequestContext| {
        let target = connector.load_table(ConnectorTableRequest {
            table: ConnectorTableIdentity {
                catalog_name: connector.descriptor().catalog_name.clone(), namespace: "db".into(), table: table.into()
            },
            resolution: ConnectorTableResolution::StrictBaseTable, context: table_context(),
        }, &mut novarocks_connector_api::connector::read_stack::ConnectorReadSchemaCreation::new(
            novarocks_scalar_types::ValueTypeStorageLifetime::pure(), &mut |_| Ok(()), &mut |_| Ok(()),
        )).unwrap();
        ConnectorDataMutationPlanningRequest::try_new(
            novarocks_connector_types::testkit::connector_mutation_operation_id(),
            adapter.binding_key().clone(),
            ConnectorDataMutationOperation::truncate_main(target.table),
            context,
        )
        .unwrap()
    };
    let stop = novarocks_resource_api::stop::StopSource::new();
    let slow = planning(
        "t",
        ConnectorRequestContext::try_new(
            Instant::now() + Duration::from_secs(30),
            stop.view(),
            novarocks_connector_types::testkit::statement_operation_identity(),
        )
        .unwrap(),
    );
    let fast = planning("other", table_context());
    armed.store(true, Ordering::SeqCst);
    std::thread::scope(|scope| {
        let pending = scope.spawn(|| adapter.plan_mutation(slow));
        executor.block_on(held.reached());
        let (tx, rx) = std::sync::mpsc::channel();
        let owner = &adapter;
        let applied = scope.spawn(move || {
            let context = fast.context.clone();
            let result = owner.plan_mutation(fast).and_then(|plan| {
                owner.execute(ConnectorDataMutationExecuteRequest::new(plan, context))
            });
            tx.send(result).unwrap();
        });
        let result = rx.recv_timeout(Duration::from_secs(15));
        stop.request_stop();
        held.release();
        applied.join().unwrap();
        let cancelled = pending.join().unwrap();
        assert!(
            matches!(
                result,
                Ok(Ok(ExternalMutationOutcome::KnownCommitted { .. }))
            ),
            "{result:?}"
        );
        assert_eq!(cancelled.unwrap_err().kind(), ConnectorErrorKind::Cancelled);
    });
    assert!(
        executor
            .block_on(warehouse.load_table("db", "other"))
            .1
            .current_snapshot()
            .is_some()
    );
    assert!(
        executor
            .block_on(warehouse.load_table("db", "t"))
            .1
            .current_snapshot()
            .is_none()
    );
}

#[test]
fn exact_runtime_truncate_commits_and_releases_its_plan_while_the_generation_is_live() {
    let (_executor, _warehouse, connector) = exact_connector_with_empty_table();
    let adapter = IcebergDataMutationAdapter::try_new(Arc::clone(&connector)).expect("adapter");
    let metadata = connector
        .load_table(
            ConnectorTableRequest {
                table: ConnectorTableIdentity {
                    catalog_name: connector.descriptor().catalog_name.clone(),
                    namespace: Arc::from("db"),
                    table: Arc::from("t"),
                },
                resolution: ConnectorTableResolution::StrictBaseTable,
                context: table_context(),
            },
            &mut novarocks_connector_api::connector::read_stack::ConnectorReadSchemaCreation::new(
                novarocks_scalar_types::ValueTypeStorageLifetime::pure(),
                &mut |_| Ok(()),
                &mut |_| Ok(()),
            ),
        )
        .expect("load table");
    let operation_id = novarocks_connector_types::testkit::connector_mutation_operation_id();
    let planning = ConnectorDataMutationPlanningRequest::try_new(
        operation_id,
        adapter.binding_key().clone(),
        ConnectorDataMutationOperation::truncate_main(metadata.table),
        table_context(),
    )
    .expect("planning request");
    let plan = adapter.plan_mutation(planning).expect("plan truncate");
    let frozen = Arc::downgrade(plan.frozen::<PlannedIcebergMutation>().unwrap());
    let request = ConnectorDataMutationExecuteRequest::new(plan, table_context());
    let outcome = adapter.execute(request).expect("execute truncate");
    assert!(matches!(
        outcome,
        ExternalMutationOutcome::KnownCommitted { .. }
    ));
    assert!(frozen.upgrade().is_none());
    assert!(
        connector
            .runtime()
            .load_table_for_request("db", "t", &table_context())
            .unwrap()
            .table
            .metadata()
            .current_snapshot()
            .is_some()
    );
}

#[test]
fn missing_planned_truncate_target_preserves_operation_specific_failure() {
    use crate::catalog::admission_test_support::publish_catalog_fixture;
    use crate::catalog::catalog_request::CatalogPublicationRequest;
    use crate::catalog::error::CatalogOutcome;
    use novarocks_failure_types::FailureProjection;

    for main_truncate in [true, false] {
        let (executor, _warehouse, connector) = exact_connector_with_empty_table();
        let adapter = IcebergDataMutationAdapter::try_new(Arc::clone(&connector)).unwrap();
        let context = table_context();
        let metadata = connector
            .load_table(
                ConnectorTableRequest {
                    table: ConnectorTableIdentity {
                        catalog_name: connector.descriptor().catalog_name.clone(),
                        namespace: Arc::from("db"),
                        table: Arc::from("t"),
                    },
                    resolution: ConnectorTableResolution::StrictBaseTable,
                    context: context.clone(),
                },
                &mut novarocks_connector_api::connector::read_stack::ConnectorReadSchemaCreation::new(
                    novarocks_scalar_types::ValueTypeStorageLifetime::pure(),
                    &mut |_| Ok(()),
                    &mut |_| Ok(()),
                ),
            )
            .unwrap();
        let operation = if main_truncate {
            ConnectorDataMutationOperation::truncate_main(metadata.table)
        } else {
            ConnectorDataMutationOperation::truncate(metadata.table, "main").unwrap()
        };
        let plan = adapter
            .plan_mutation(
                ConnectorDataMutationPlanningRequest::try_new(
                    novarocks_connector_types::testkit::connector_mutation_operation_id(),
                    adapter.binding_key().clone(),
                    operation,
                    context,
                )
                .unwrap(),
            )
            .unwrap();

        let dropped = executor.block_on(publish_catalog_fixture(
            connector.runtime(),
            connector.incarnation(),
            CatalogPublicationRequest::DropTable {
                table: CatalogTableName::new("db", "t"),
                no_op_if_missing: false,
                purge: false,
                capture: None,
            },
        ));
        assert!(
            matches!(dropped, CatalogOutcome::KnownCommitted { .. }),
            "{dropped:?}"
        );

        let outcome = adapter
            .execute(ConnectorDataMutationExecuteRequest::new(
                plan,
                table_context(),
            ))
            .unwrap();
        let ExternalMutationOutcome::KnownUncommitted {
            failure,
            cleanup: ExternalMutationFinalization::Complete,
        } = outcome
        else {
            panic!("missing table must be known uncommitted: {outcome:?}");
        };
        if main_truncate {
            assert_eq!(failure.kind(), ConnectorMutationFailureKind::Conflict);
            assert_eq!(
                failure.failure_fact().reason(),
                connector_reason::ICEBERG_COMMIT_VALIDATION_CONFLICT
            );
            assert_eq!(
                failure.connector_source().unwrap().public_failure_detail(),
                Some(
                    "Failed to commit during truncate: Iceberg commit target table does not exist"
                )
            );
        } else {
            assert_eq!(failure.kind(), ConnectorMutationFailureKind::NotFound);
            assert_ne!(
                failure.failure_fact().reason(),
                connector_reason::ICEBERG_COMMIT_VALIDATION_CONFLICT
            );
        }
    }
}

pub(super) fn write_external_parquet(
    directory: &std::path::Path,
    rows: Vec<i64>,
) -> std::path::PathBuf {
    use arrow::array::Int64Array;
    use arrow::datatypes::{DataType, Field, Schema as ArrowSchema};
    use arrow::record_batch::RecordBatch;
    use parquet::arrow::ArrowWriter;
    let path = directory.join("external.parquet");
    let schema = Arc::new(ArrowSchema::new(vec![
        Field::new("value", DataType::Int64, true)
            .with_metadata(HashMap::from([("PARQUET:field_id".into(), "1".into())])),
    ]));
    let batch =
        RecordBatch::try_new(schema.clone(), vec![Arc::new(Int64Array::from(rows))]).unwrap();
    let mut writer =
        ArrowWriter::try_new(std::fs::File::create(&path).unwrap(), schema, None).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
    path
}

#[tokio::test]
async fn marker_source_uses_snapshot_sequence_when_another_ref_advances() {
    use crate::commit::fast_append::FastAppendPreparer;
    use crate::commit::overwrite::preparer_tests::Fixture;
    let fixture = Fixture::new();
    let base = fixture.metadata(FormatVersion::V3);
    let main_intent = fixture.intent(&base, "main", vec![]);
    let (main, _) = fixture.stage(base, &main_intent, &FastAppendPreparer).await;
    let initial = source_snapshot(&main, "main").unwrap().unwrap();
    let dev_intent = fixture.intent(&main, "dev", vec![]);
    let (after, _) = fixture.stage(main, &dev_intent, &FastAppendPreparer).await;
    assert!(after.last_sequence_number() > initial.sequence_number);
    assert_eq!(source_snapshot(&after, "main").unwrap(), Some(initial));
    assert_eq!(
        source_snapshot(&after, "dev")
            .unwrap()
            .unwrap()
            .sequence_number,
        after.last_sequence_number()
    );
}

#[test]
fn marker_codec_is_canonical_and_rejects_unknown_fields() {
    let marker = IcebergDataMutationMarkerV1 {
        version: 1,
        identity_digest_hex: "11".repeat(32),
        incarnation_hex: "22".repeat(16),
        operation_id_hex: "33".repeat(16),
        operation_kind: "truncate".to_string(),
        request_digest_hex: "44".repeat(32),
        plan_digest_hex: "55".repeat(32),
        state_digest_hex: "66".repeat(32),
        target_ref: "main".to_string(),
        base_snapshot_id: Some(7),
        file_count: 0,
        row_count: 0,
        total_bytes: 0,
    };
    let encoded = canonical_json(&marker, "marker").expect("encode");
    assert_eq!(
        decode_canonical_json::<IcebergDataMutationMarkerV1>(&encoded, "marker").expect("decode"),
        marker
    );
    let mut value: serde_json::Value = serde_json::from_slice(&encoded).expect("json");
    value["credential"] = serde_json::Value::String("secret".to_string());
    assert!(
        decode_canonical_json::<IcebergDataMutationMarkerV1>(
            &serde_json::to_vec(&value).expect("json"),
            "marker"
        )
        .is_err()
    );
}

#[test]
fn truncate_state_digest_binds_ref_and_base() {
    let mut payload = IcebergDataMutationPlanPayloadV2 {
        version: 1,
        namespace: "db".to_string(),
        table: "orders".to_string(),
        table_uuid: "uuid".to_string(),
        target_ref: "main".to_string(),
        base_snapshot_id: Some(7),
        base_sequence_number: Some(3),
        schema_id: 1,
        default_spec_id: 0,
        metadata_version_digest_hex: "aa".repeat(32),
    };
    let first = truncate_state_digest(&payload);
    payload.target_ref = "dev".to_string();
    assert_ne!(first, truncate_state_digest(&payload));
    payload.target_ref = "main".to_string();
    payload.base_snapshot_id = Some(8);
    assert_ne!(first, truncate_state_digest(&payload));
}

fn admission_runtime(
    catalog_type: &str,
    add_files_enabled: bool,
) -> (
    tokio::runtime::Runtime,
    tempfile::TempDir,
    Arc<IcebergMetadataContext>,
    std::net::TcpListener,
) {
    let executor = tokio::runtime::Runtime::new().expect("runtime");
    let warehouse = tempfile::tempdir().expect("warehouse");
    let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("catalog probe listener");
    listener.set_nonblocking(true).expect("nonblocking probe");
    let mut properties = vec![
        ("iceberg.catalog.type".to_string(), catalog_type.to_string()),
        (
            "iceberg.catalog.warehouse".to_string(),
            warehouse.path().display().to_string(),
        ),
    ];
    properties.push((
        "iceberg.add-files-procedure.enabled".into(),
        add_files_enabled.to_string(),
    ));
    if catalog_type == "hive" {
        properties.push((
            "hive.metastore.uris".to_string(),
            format!(
                "thrift://{}",
                listener.local_addr().expect("listener address")
            ),
        ));
    } else {
        properties.push((
            "uri".into(),
            format!(
                "http://{}",
                listener.local_addr().expect("listener address")
            ),
        ));
    }
    let configuration = crate::catalog_config::parse_catalog_configuration("ice", &properties)
        .expect("configuration");
    let binding = crate::access_binding::IcebergReadBinding::new(
        None,
        novarocks_fs::FsAccessResolver::new(),
        Arc::new(novarocks_fs::TokioFileIoRuntime::new(
            executor.handle().clone(),
        )),
        novarocks_fs::TokioRefreshExecutor::shared(executor.handle().clone()),
        Arc::new(novarocks_fs::TokioFileIoSpawner::new(
            executor.handle().clone(),
        )),
    );
    let runtime = Arc::new(
        IcebergMetadataContext::try_new(
            crate::catalog_control::IcebergCatalogControlState::new(configuration),
            crate::resources::IcebergMetadataResources::new(binding, executor.handle().clone()),
        )
        .expect("control runtime"),
    );
    (executor, warehouse, runtime, listener)
}

fn admission_context() -> ConnectorRequestContext {
    ConnectorRequestContext::try_new(
        std::time::Instant::now() + std::time::Duration::from_secs(30),
        novarocks_resource_api::stop::StopSource::new().view(),
        novarocks_connector_types::testkit::statement_operation_identity(),
    )
    .expect("context")
}

fn admission_table(
    selected_catalog_name: novarocks_connector_types::CatalogName,
) -> ConnectorTableHandle {
    ConnectorTableHandle::try_new(selected_catalog_name, Bytes::from_static(br#"{"namespace":"db","table":"absent","metadata_location":null,"table_info":null,"metadata_columns":[],"metadata_table_type":null,"prepared_files":[],"explicit_files":null}"#)).expect("table handle")
}

fn assert_admission_left_no_io(warehouse: &tempfile::TempDir, listener: &std::net::TcpListener) {
    assert_eq!(
        std::fs::read_dir(warehouse.path())
            .expect("warehouse inventory")
            .count(),
        0
    );
    let error = listener
        .accept()
        .expect_err("admission must not connect to HMS");
    assert_eq!(error.kind(), std::io::ErrorKind::WouldBlock);
}

#[test]
fn planning_refuses_hms_before_backend_io() {
    let (_executor, warehouse, runtime, listener) = admission_runtime("hive", false);
    let descriptor = CatalogConnectorBinding {
        connector_name: ConnectorName::parse("iceberg").expect("connector"),
        catalog_name: CatalogName::parse("ice").expect("instance"),
    };
    let connector = Arc::new(IcebergMetadata::new(
        descriptor,
        LocalConnectorBindingEpoch::from_bytes([8; 16]),
        runtime,
    ));
    let adapter = IcebergDataMutationAdapter::try_new(connector).expect("adapter");
    for operation in [
        ConnectorDataMutationOperation::DeleteByCondition {
            table: admission_table(adapter.key.catalog_name.clone()),
            condition: ConnectorDeleteCondition::AllRows,
        },
        ConnectorDataMutationOperation::truncate(
            admission_table(adapter.key.catalog_name.clone()),
            "main",
        )
        .expect("truncate"),
        ConnectorDataMutationOperation::register_existing_files(
            admission_table(adapter.key.catalog_name.clone()),
            Some(warehouse.path().join("source").display().to_string().into()),
            Some(ConnectorAddFilesFormat::Parquet),
            ConnectorAddFilesRecursion::Fail,
        ),
    ] {
        let request = ConnectorDataMutationPlanningRequest::try_new(
            novarocks_connector_types::testkit::connector_mutation_operation_id(),
            adapter.key.clone(),
            operation,
            admission_context(),
        )
        .expect("request");
        let error = adapter
            .plan_mutation(request)
            .expect_err("catalog admission must refuse planning");
        assert_eq!(error.kind(), ConnectorErrorKind::Unsupported);
        assert!(error.to_string().contains("read-only compatibility entry"));
        assert_admission_left_no_io(&warehouse, &listener);
    }
}

#[test]
fn registration_version_precedes_readable_format_admission() {
    use crate::iceberg::spec::FormatVersion;
    use ConnectorAddFilesFormat::{Avro, Orc, Parquet};

    for version in [FormatVersion::V1, FormatVersion::V2] {
        validate_registration_target("db", "t", version, Parquet).unwrap();
        for format in [Orc, Avro] {
            let error = validate_registration_target("db", "t", version, format).unwrap_err();
            assert_eq!(error.kind(), ConnectorErrorKind::Unsupported);
            assert_eq!(
                error.message(),
                "NovaRocks ADD FILES only reads Parquet data files"
            );
        }
    }
    let error = validate_registration_target("db", "t", FormatVersion::V3, Orc).unwrap_err();
    assert_eq!(error.kind(), ConnectorErrorKind::Unsupported);
    assert_eq!(
        error.message(),
        "ADD_FILES is not supported for Iceberg table format version > 2. Table \"db\".\"t\" format version is 3.",
    );
}

#[test]
fn registration_switch_and_required_arguments_are_admitted_in_order_without_io() {
    use novarocks_failure_types::FailureProjection;

    for (enabled, location, message, reason) in [
        (
            false,
            None,
            "add_files procedure is disabled",
            connector_reason::ADD_FILES_DISABLED,
        ),
        (
            true,
            None,
            "Required procedure argument 'location' is missing",
            connector_reason::PROCEDURE_ARGUMENT_INVALID,
        ),
        (
            true,
            Some("s3://bucket/source"),
            "Required procedure argument 'format' is missing",
            connector_reason::PROCEDURE_ARGUMENT_INVALID,
        ),
    ] {
        let (_executor, warehouse, runtime, listener) = admission_runtime("rest", enabled);
        let descriptor = CatalogConnectorBinding {
            connector_name: ConnectorName::parse("iceberg").unwrap(),
            catalog_name: CatalogName::parse("ice").unwrap(),
        };
        let connector = Arc::new(IcebergMetadata::new(
            descriptor,
            LocalConnectorBindingEpoch::from_bytes([8; 16]),
            runtime,
        ));
        let adapter = IcebergDataMutationAdapter::try_new(connector).unwrap();
        let request = ConnectorDataMutationPlanningRequest::try_new(
            novarocks_connector_types::testkit::connector_mutation_operation_id(),
            adapter.key.clone(),
            ConnectorDataMutationOperation::register_existing_files(
                admission_table(adapter.key.catalog_name.clone()),
                location.map(Arc::from),
                None,
                ConnectorAddFilesRecursion::Fail,
            ),
            admission_context(),
        )
        .unwrap();
        let error = adapter.plan_mutation(request).unwrap_err();
        assert_eq!(error.message(), message);
        assert_eq!(error.failure_fact().reason(), reason);
        assert_admission_left_no_io(&warehouse, &listener);
    }
}

#[test]
fn main_truncate_and_full_branch_delete_have_distinct_operation_digests() {
    let catalog_name = CatalogName::parse("ice").unwrap();
    let key = LocalConnectorBindingKey {
        catalog_name: catalog_name.clone(),
        incarnation: LocalConnectorBindingEpoch::from_bytes([3; 16]),
    };
    let operation_id = novarocks_connector_types::testkit::connector_mutation_operation_id();
    let legacy = truncate_request(key.clone(), catalog_name.clone(), operation_id, "main");
    let handle =
        ConnectorTableHandle::try_new(catalog_name, Bytes::from_static(b"table")).expect("handle");
    let truncate = ConnectorDataMutationPlanningRequest::try_new(
        operation_id,
        key,
        ConnectorDataMutationOperation::truncate_main(handle),
        table_context(),
    )
    .expect("request");
    assert_eq!(legacy.operation().kind(), truncate.operation().kind());
    assert_ne!(legacy.request_digest(), truncate.request_digest());
}
