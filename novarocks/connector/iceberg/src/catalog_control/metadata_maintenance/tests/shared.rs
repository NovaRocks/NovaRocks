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
    ConnectorMetadataMaintenanceExecuteRequest, ConnectorMetadataMaintenanceOperation,
    ConnectorMetadataMaintenancePlanningRequest,
};
use novarocks_connector_types::{
    CatalogName, ConnectorName, ConnectorTableHandle, LocalConnectorBindingEpoch,
};

use crate::access_binding::IcebergReadBinding;
use crate::catalog_control::IcebergCatalogControlState;
use crate::resources::IcebergMetadataResources;
use crate::testkit::{http::Reply, rest_catalog::RestTestCatalog};

trait MaintenanceExecuteForTest {
    async fn execute(
        &self,
        request: ConnectorMetadataMaintenanceExecuteRequest,
    ) -> Result<ConnectorMetadataMaintenanceOutcome, ConnectorError>;
}
impl MaintenanceExecuteForTest
    for novarocks_connector_api::connector::ConnectorMetadataMaintenanceSession
{
    async fn execute(
        &self,
        request: ConnectorMetadataMaintenanceExecuteRequest,
    ) -> Result<ConnectorMetadataMaintenanceOutcome, ConnectorError> {
        let mut execution = self.begin_execute(request)?;
        execution.wait().await
    }
}
fn context() -> novarocks_connector_api::connector::ConnectorRequestContext {
    novarocks_connector_api::connector::ConnectorRequestContext::try_new(
        Instant::now() + Duration::from_secs(30),
        novarocks_resource_api::stop::StopSource::new().view(),
        novarocks_connector_types::testkit::statement_operation_identity(),
    )
    .expect("context")
}

type MaintenanceFixture = (
    tokio::runtime::Runtime,
    RestTestCatalog,
    IcebergMetadataMaintenanceAdapter,
    LocalConnectorBindingKey,
);

fn adapter() -> MaintenanceFixture {
    adapter_with_catalog(RestTestCatalog::start())
}

fn adapter_with_commit_conflicts() -> (MaintenanceFixture, Arc<std::sync::atomic::AtomicBool>) {
    use std::sync::atomic::{AtomicBool, Ordering};

    let conflict = Arc::new(AtomicBool::new(false));
    let armed = Arc::clone(&conflict);
    let catalog = RestTestCatalog::with_interceptor(move |request| {
        if request.method != "POST"
            || !request.path().contains("/tables/")
            || !armed.swap(false, Ordering::SeqCst)
        {
            return None;
        }
        Some(Reply::json(
            409,
            &serde_json::json!({
                "error": {
                    "message": "Concurrent table commit",
                    "type": "CommitFailedException",
                    "code": 409
                }
            }),
        ))
    });
    (adapter_with_catalog(catalog), conflict)
}

fn adapter_with_catalog(warehouse: RestTestCatalog) -> MaintenanceFixture {
    let executor = tokio::runtime::Runtime::new().expect("runtime");
    let configuration =
        crate::catalog_config::parse_catalog_configuration("ice", &warehouse.catalog_properties())
            .expect("configuration");
    let binding = IcebergReadBinding::new(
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
            IcebergCatalogControlState::new(configuration),
            IcebergMetadataResources::new(binding, executor.handle().clone()),
        )
        .expect("control runtime"),
    );
    let key = LocalConnectorBindingKey {
        catalog_name: CatalogName::parse("ice").expect("instance"),
        incarnation: LocalConnectorBindingEpoch::from_bytes([7; 16]),
    };
    runtime
        .novarocks_catalog()
        .bind_publication_generation(key.incarnation)
        .expect("test generation");
    let adapter = IcebergMetadataMaintenanceAdapter::new(key.clone(), runtime).expect("adapter");
    (executor, warehouse, adapter, key)
}

fn plan(
    key: LocalConnectorBindingKey,
    operation_id: ConnectorMutationOperationId,
    table_payload: &'static [u8],
) -> ConnectorMetadataMaintenancePlan {
    let table =
        ConnectorTableHandle::try_new(key.catalog_name.clone(), Bytes::from_static(table_payload))
            .expect("table handle");
    let request = ConnectorMetadataMaintenancePlanningRequest::try_new(
        operation_id,
        key,
        ConnectorMetadataMaintenanceOperation::optimize_manifests(table),
        context(),
    )
    .expect("planning request");
    ConnectorMetadataMaintenancePlan::try_new(
        &request,
        [3; 32],
        ConnectorMetadataMaintenancePlanSummary::new(1, 2, 3, 4, 5),
        Bytes::from_static(b"provider-plan"),
    )
    .expect("plan")
}

#[test]
fn maintenance_hex_codec_is_canonical_and_strict() {
    let digest = Sha256::digest(b"maintenance");
    let encoded = hex_encode(digest);
    assert_eq!(encoded.len(), 64);
    assert_eq!(hex_decode(&encoded).as_deref(), Some(digest.as_slice()));
    assert!(hex_decode("0").is_none());
    assert!(hex_decode("xy").is_none());
}

fn create_local_table(
    executor: &tokio::runtime::Runtime,
    adapter: &IcebergMetadataMaintenanceAdapter,
) -> crate::iceberg::table::Table {
    create_local_table_with_version(executor, adapter, crate::iceberg::spec::FormatVersion::V2)
}

fn create_local_table_with_version(
    executor: &tokio::runtime::Runtime,
    adapter: &IcebergMetadataMaintenanceAdapter,
    version: crate::iceberg::spec::FormatVersion,
) -> crate::iceberg::table::Table {
    use crate::iceberg::spec::{NestedField, PrimitiveType, Schema, Type};
    use crate::iceberg::{NamespaceIdent, TableCreation};

    executor.block_on(async {
        use crate::catalog::CatalogNamespaceName;
        use crate::catalog::catalog_request::CatalogPublicationRequest;
        use crate::catalog::error::CatalogOutcome;
        let outcome = crate::catalog::admission_test_support::publish_catalog_fixture(
            &adapter.runtime,
            adapter.key.incarnation,
            CatalogPublicationRequest::CreateNamespace {
                namespace: CatalogNamespaceName::new("maintenance_test"),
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
            .with_fields(vec![Arc::new(NestedField::required(
                1,
                "id",
                Type::Primitive(PrimitiveType::Long),
            ))])
            .build()
            .unwrap();
        let outcome = crate::catalog::admission_test_support::publish_catalog_fixture(
            &adapter.runtime,
            adapter.key.incarnation,
            CatalogPublicationRequest::CreateTable {
                namespace: CatalogNamespaceName::new("maintenance_test"),
                creation: TableCreation::builder()
                    .name("t".into())
                    .schema(schema)
                    .format_version(version)
                    .build(),
                no_op_if_exists: false,
            },
        )
        .await;
        assert!(
            matches!(outcome, CatalogOutcome::KnownCommitted { .. }),
            "{outcome:?}"
        );
        crate::catalog::admission_test_support::load_static_fixture_table(
            &adapter.runtime,
            &crate::iceberg::TableIdent::new(
                NamespaceIdent::new("maintenance_test".into()),
                "t".into(),
            ),
        )
        .await
    })
}

fn append_local_file(
    executor: &tokio::runtime::Runtime,
    adapter: &IcebergMetadataMaintenanceAdapter,
    ident: &crate::iceberg::TableIdent,
    name: &str,
) {
    executor.block_on(append_fixture_file(adapter, ident, name));
}

async fn append_fixture_file(
    adapter: &IcebergMetadataMaintenanceAdapter,
    ident: &crate::iceberg::TableIdent,
    name: &str,
) {
    use crate::iceberg::spec::{DataContentType, DataFileBuilder, DataFileFormat, Struct};
    let table =
        crate::catalog::admission_test_support::load_static_fixture_table(&adapter.runtime, ident)
            .await;
    let location = format!("{}/data/{name}.parquet", table.metadata().location());
    table
        .file_io()
        .new_output(&location)
        .expect("data output")
        .write(Bytes::from_static(b"test data"))
        .await
        .expect("write data file");
    let file = DataFileBuilder::default()
        .content(DataContentType::Data)
        .file_path(location)
        .file_format(DataFileFormat::Parquet)
        .record_count(1)
        .file_size_in_bytes(9)
        .partition(Struct::empty())
        .build()
        .expect("synthetic data file");
    let contents = vec![
        crate::commit::model::AddedContent::new_logical_data(
            file,
            table.metadata().default_partition_spec_id(),
        )
        .unwrap(),
    ];
    let connector = crate::metadata::IcebergMetadata::new(
        adapter.descriptor.clone(),
        adapter.key.incarnation,
        Arc::clone(&adapter.runtime),
    );
    crate::commit::run::append_contents_for_test(
        connector,
        table,
        contents,
        "main".into(),
        BTreeMap::new(),
    )
    .await
    .expect("publish fixture append through its owner");
}

fn local_planning_request(
    key: &LocalConnectorBindingKey,
    expire: bool,
) -> ConnectorMetadataMaintenancePlanningRequest {
    let table = ConnectorTableHandle::try_new(
        key.catalog_name.clone(),
        Bytes::from_static(br#"{"namespace":"maintenance_test","table":"t","metadata_location":null,"table_info":null,"metadata_columns":[],"metadata_table_type":null,"prepared_files":[],"explicit_files":null}"#),
    )
    .expect("table handle");
    let operation = if expire {
        ConnectorMetadataMaintenanceOperation::expire_snapshots(
            table,
            i64::MAX,
            Some(1),
            novarocks_connector_api::connector::ConnectorExpireSnapshotsExecute {
                retention: novarocks_connector_types::ConnectorMaintenanceRetention {
                    requested: novarocks_connector_types::ConnectorMaintenanceDuration::SEVEN_DAYS,
                    session_minimum: None,
                },
                clean_expired_metadata: false,
            },
        )
        .expect("valid SQL expiry")
    } else {
        ConnectorMetadataMaintenanceOperation::optimize_manifests(table)
    };
    ConnectorMetadataMaintenancePlanningRequest::try_new(
        novarocks_connector_types::testkit::connector_mutation_operation_id(),
        key.clone(),
        operation,
        context(),
    )
    .expect("planning request")
}

fn inventory_without_private_artifacts(root: &std::path::Path) -> Vec<std::path::PathBuf> {
    fn visit(path: &std::path::Path, inventory: &mut Vec<std::path::PathBuf>) {
        for entry in std::fs::read_dir(path).expect("table inventory") {
            let entry = entry.expect("table entry");
            assert_ne!(
                entry.file_name(),
                "_novarocks",
                "private maintenance artifact"
            );
            inventory.push(entry.path());
            if entry.file_type().expect("entry type").is_dir() {
                visit(&entry.path(), inventory);
            }
        }
    }
    let mut inventory = Vec::new();
    visit(root, &mut inventory);
    inventory.sort();
    inventory
}

// Responsibility: real REST/FileIO adapter behavior, including no-op and
// rejected plans. SQL/system tests own the distributed product surface.
#[test]
fn metadata_maintenance_keeps_plans_and_receipts_out_of_table_locations() {
    let (executor, _warehouse, adapter, key) = adapter();
    let table = create_local_table(&executor, &adapter);
    let location =
        novarocks_fs::FsLocation::parse(table.metadata().location()).expect("table location");
    let root = std::path::PathBuf::from(location.path());
    for expire in [false, true] {
        let before = inventory_without_private_artifacts(&root);
        let plan = executor
            .block_on(adapter.plan_maintenance(local_planning_request(&key, expire)))
            .expect("no-op plan");
        assert_eq!(inventory_without_private_artifacts(&root), before);
        let payload: IcebergMetadataMaintenancePlanPayloadV1 =
            decode_canonical_json(plan.connector_payload(), "test plan").expect("plan payload");
        assert!(payload.evaluation_time_ms > 0);
        assert_eq!(payload.table_uuid, table.metadata().uuid().to_string());
        let outcome = executor
            .block_on(
                adapter.execute(
                    ConnectorMetadataMaintenanceExecuteRequest::try_new(plan, context())
                        .expect("execute request"),
                ),
            )
            .expect("no-op execute");
        let ExternalMutationOutcome::KnownCommitted { receipt, .. } = outcome else {
            panic!("no-op maintenance must complete")
        };
        assert_eq!(
            receipt.summary(),
            ConnectorMetadataMaintenanceReceiptSummary::default()
        );
        assert_eq!(inventory_without_private_artifacts(&root), before);
    }

    append_local_file(&executor, &adapter, table.identifier(), "a");
    append_local_file(&executor, &adapter, table.identifier(), "b");
    for expire in [false, true] {
        let before = inventory_without_private_artifacts(&root);
        let plan = executor
            .block_on(adapter.plan_maintenance(local_planning_request(&key, expire)))
            .expect("maintenance plan");
        assert_eq!(inventory_without_private_artifacts(&root), before);
        let outcome = executor
            .block_on(
                adapter.execute(
                    ConnectorMetadataMaintenanceExecuteRequest::try_new(plan, context())
                        .expect("execute request"),
                ),
            )
            .expect("maintenance execute");
        let ExternalMutationOutcome::KnownCommitted { receipt, .. } = outcome else {
            panic!("maintenance must commit")
        };
        if expire {
            assert!(receipt.summary().affected_versions > 0);
        } else {
            assert!(receipt.summary().rewritten_items > 0);
        }
        let payload: serde_json::Value =
            serde_json::from_slice(receipt.connector_payload()).expect("receipt JSON");
        assert_eq!(payload.as_object().expect("receipt object").len(), 7);
        assert_eq!(
            payload["frozen_request_digest_hex"].as_str().unwrap().len(),
            64
        );
        assert_eq!(payload["attempt_id_hex"].as_str().unwrap().len(), 32);
        assert!(payload.get("snapshot_id").is_some());
        inventory_without_private_artifacts(&root);
    }
}

#[test]
fn metadata_maintenance_rejected_payload_leaves_no_artifacts_and_fresh_attempt_accepts_advance() {
    let (executor, _warehouse, adapter, key) = adapter();
    let table = create_local_table(&executor, &adapter);
    let location =
        novarocks_fs::FsLocation::parse(table.metadata().location()).expect("table location");
    let root = std::path::PathBuf::from(location.path());
    for expire in [false, true] {
        let request = local_planning_request(&key, expire);
        let plan = executor
            .block_on(adapter.plan_maintenance(request.clone()))
            .expect("plan");
        let before = inventory_without_private_artifacts(&root);
        let mut payload: IcebergMetadataMaintenancePlanPayloadV1 =
            decode_canonical_json(plan.connector_payload(), "test plan").expect("payload");
        payload.operation_kind = "mismatched-operation".to_string();
        let invalid_plan = ConnectorMetadataMaintenancePlan::try_new(
            &request,
            plan.intent_digest(),
            plan.summary(),
            canonical_json(&payload, "test invalid plan").expect("encode payload"),
        )
        .expect("invalid connector plan");
        let error = executor
            .block_on(
                adapter.execute(
                    ConnectorMetadataMaintenanceExecuteRequest::try_new(invalid_plan, context())
                        .expect("execute request"),
                ),
            )
            .expect_err("connector payload must be validated without a cache");
        assert_eq!(error.kind(), ConnectorErrorKind::InvalidRequest);
        assert_eq!(inventory_without_private_artifacts(&root), before);

        append_local_file(
            &executor,
            &adapter,
            table.identifier(),
            if expire {
                "expire-conflict"
            } else {
                "rewrite-conflict"
            },
        );
        let fixed_payload = plan.connector_payload().clone();
        let fixed_intent = plan.intent_digest();
        let execute_plan = plan.clone();
        let outcome = executor
            .block_on(
                adapter.execute(
                    ConnectorMetadataMaintenanceExecuteRequest::try_new(execute_plan, context())
                        .expect("execute request"),
                ),
            )
            .expect("fresh policy attempt outcome");
        assert!(matches!(
            outcome,
            ExternalMutationOutcome::KnownCommitted { .. }
        ));
        assert_eq!(plan.connector_payload(), &fixed_payload);
        assert_eq!(plan.intent_digest(), fixed_intent);
        inventory_without_private_artifacts(&root);
    }
}

#[test]
fn v3_empty_maintenance_is_noop_without_publication_or_artifacts() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    let (executor, _warehouse, base, key) = adapter();
    let table =
        create_local_table_with_version(&executor, &base, crate::iceberg::spec::FormatVersion::V3);
    let location = novarocks_fs::FsLocation::parse(table.metadata().location()).unwrap();
    let before = inventory_without_private_artifacts(std::path::Path::new(location.path()));
    let calls = Arc::new(AtomicUsize::new(0));
    let seen = calls.clone();
    let actual = recorded_adapter(
        &base,
        Arc::new(move |_, _| {
            seen.fetch_add(1, Ordering::SeqCst);
        }),
    );
    let lease = real_maintenance_lease(actual);
    for expire in [false, true] {
        let plan = executor
            .block_on(lease.plan_maintenance(local_planning_request(&key, expire)))
            .unwrap();
        let outcome = executor
            .block_on(lease.execute(
                ConnectorMetadataMaintenanceExecuteRequest::try_new(plan, context()).unwrap(),
            ))
            .unwrap();
        let ExternalMutationOutcome::KnownCommitted {
            cleanup: _,
            effect: ExternalMutationEffect::NoOp,
            receipt,
            finalization: ExternalMutationFinalization::Complete,
        } = outcome
        else {
            panic!("empty V3 must be a complete no-op")
        };
        assert_eq!(
            receipt.summary(),
            ConnectorMetadataMaintenanceReceiptSummary::default()
        );
        assert_eq!(
            inventory_without_private_artifacts(std::path::Path::new(location.path())),
            before
        );
    }
    assert_eq!(calls.load(Ordering::SeqCst), 0);
}

type TableMaintenanceRecorder =
    Arc<dyn Fn(&[crate::iceberg::TableRequirement], &[crate::iceberg::TableUpdate]) + Send + Sync>;

fn recorded_adapter(
    adapter: &IcebergMetadataMaintenanceAdapter,
    recorder: TableMaintenanceRecorder,
) -> IcebergMetadataMaintenanceAdapter {
    let owner = crate::catalog::admission_test_support::all_admitted_recording(
        Arc::clone(adapter.runtime.novarocks_catalog()),
        recorder,
    );
    let runtime = IcebergMetadataContext::with_catalog_for_test(
        adapter.runtime.control_state().clone(),
        adapter.runtime.resources().clone(),
        owner,
    );
    IcebergMetadataMaintenanceAdapter::new(adapter.key.clone(), Arc::new(runtime)).unwrap()
}
fn real_maintenance_lease(
    adapter: IcebergMetadataMaintenanceAdapter,
) -> novarocks_connector_api::connector::ConnectorMetadataMaintenanceSession {
    let descriptor = adapter.descriptor.clone();
    let epoch = adapter.key.incarnation;
    let metadata = Arc::new(crate::metadata::IcebergMetadata::new(
        descriptor.clone(),
        epoch,
        Arc::clone(&adapter.runtime),
    ));
    novarocks_connector_api::connector::ConnectorMetadataMaintenanceSession::new(
        descriptor,
        novarocks_connector_types::testkit::connector_control_runtime_id(),
        epoch,
        metadata,
        Arc::new(adapter),
        || {},
    )
    .expect("real metadata and maintenance adapter share the exact generation")
}

struct ObservationCpu {
    descriptor: CatalogConnectorBinding,
    epoch: novarocks_connector_types::LocalConnectorBindingEpoch,
    calls: std::sync::atomic::AtomicUsize,
    first_receipt: Mutex<Option<tokio::sync::oneshot::Receiver<()>>>,
    footer: Mutex<tokio::sync::oneshot::Receiver<()>>,
    closed: std::sync::atomic::AtomicBool,
}
// Component-only CPU executor: runs the real private phase. The independent
// footer verifies Source custody, not the FA Work/physical CPU admission.
impl novarocks_connector_api::connector::ConnectorMetadataCpuPort for ObservationCpu {
    fn submit_metadata_in(
        &self,
        input: &mut Option<novarocks_connector_api::connector::ConnectorMetadataCpuInput>,
    ) -> Result<(), ConnectorError> {
        use std::sync::atomic::Ordering;
        let source = input.as_ref().expect("original phase");
        assert_eq!(source.descriptor(), &self.descriptor);
        assert_eq!(source.incarnation(), self.epoch);
        assert_eq!(
            source.original_source_type_id(),
            std::any::TypeId::of::<
                crate::catalog_control::statistics::scoped_cpu::IcebergMetadataCpuOriginal,
            >()
        );
        self.calls.fetch_add(1, Ordering::SeqCst);
        input.take().unwrap().run_original_phase();
        Ok(())
    }
    fn poll_finished(&self, cx: &mut Context<'_>) -> Poll<Result<(), ConnectorError>> {
        let mut receipt = self.first_receipt.lock().unwrap();
        if let Some(receiving) = receipt.as_mut() {
            std::task::ready!(Pin::new(receiving).poll(cx))
                .expect("original first CPU receipt released");
            *receipt = None;
        }
        Poll::Ready(Ok(()))
    }
    fn poll_closed(&self, cx: &mut Context<'_>) -> Poll<Result<(), ConnectorError>> {
        use std::sync::atomic::Ordering;
        if self.closed.load(Ordering::SeqCst) {
            return Poll::Ready(Ok(()));
        }
        std::task::ready!(Pin::new(&mut *self.footer.lock().unwrap()).poll(cx))
            .expect("original footer released");
        self.closed.store(true, Ordering::SeqCst);
        Poll::Ready(Ok(()))
    }
    fn local_failure(&self) -> Option<Arc<dyn std::error::Error + Send + Sync>> {
        None
    }
}

fn competing_adapter(
    base: &IcebergMetadataMaintenanceAdapter,
) -> Arc<IcebergMetadataMaintenanceAdapter> {
    Arc::new(
        IcebergMetadataMaintenanceAdapter::new(base.key.clone(), Arc::clone(&base.runtime))
            .unwrap(),
    )
}

fn foreign_properties(
    runtime: crate::resources::IcebergCatalogRuntime,
    catalog: Arc<IcebergMetadataMaintenanceAdapter>,
    ident: crate::iceberg::TableIdent,
    properties: HashMap<String, String>,
) {
    runtime
        .block_on(async move {
            let table = crate::catalog::admission_test_support::load_static_fixture_table(
                &catalog.runtime,
                &ident,
            )
            .await;
            let operation = OperationToken::from_mutation(
                novarocks_connector_types::testkit::connector_mutation_operation_id(),
            );
            let preparation = context();
            let frozen = crate::commit::staging::freeze_existing_change(
                ident,
                "main",
                table.metadata(),
                table.metadata_location().unwrap(),
                RequestShape::MetadataOnly,
                AttemptToken::new(operation, 0),
                PreparedChange {
                    requirements: vec![],
                    updates: vec![crate::iceberg::TableUpdate::SetProperties {
                        updates: properties,
                    }],
                },
                &preparation,
            )
            .unwrap();
            let outcome = crate::catalog::admission_test_support::publish_frozen(
                Arc::clone(catalog.runtime.novarocks_catalog()),
                catalog.descriptor.clone(),
                catalog.key.incarnation,
                frozen,
                CatalogOperation::AlterProperties,
                preparation,
                None,
            )
            .await;
            assert!(
                matches!(
                    outcome,
                    crate::catalog::error::CatalogOutcome::KnownCommitted { .. }
                ),
                "{outcome:?}"
            );
        })
        .unwrap();
}

fn assert_manual_rewrite_conflict(outcome: ConnectorMetadataMaintenanceOutcome) {
    use std::error::Error;
    let ExternalMutationOutcome::KnownUncommitted {
        failure,
        cleanup: ExternalMutationFinalization::Complete,
    } = outcome
    else {
        panic!("{outcome:?}")
    };
    assert_eq!(failure.kind(), ConnectorMutationFailureKind::Unavailable);
    let source = failure.connector_source().unwrap();
    assert!(
        source
            .public_failure_detail()
            .unwrap()
            .starts_with("Failed to commit during optimize_manifests: ")
    );
    let mut cause: &dyn Error = source;
    while let Some(next) = cause.source() {
        if let Some(original) = next.downcast_ref::<ConnectorMutationFailure>() {
            assert_eq!(original.kind(), ConnectorMutationFailureKind::Conflict);
            return;
        }
        cause = next;
    }
    panic!("missing original catalog conflict: {failure:?}");
}

#[test]
fn bounded_confirmed_conflicts_stop_without_metadata_effect_or_operation_artifact_leaks() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    let ((executor, _warehouse, base, key), conflict) = adapter_with_commit_conflicts();
    let table = create_local_table(&executor, &base);
    append_local_file(&executor, &base, table.identifier(), "first");
    append_local_file(&executor, &base, table.identifier(), "second");
    let catalog = competing_adapter(&base);
    let runtime = base.runtime.resources().catalog_runtime().clone();
    foreign_properties(
        runtime.clone(),
        catalog.clone(),
        table.identifier().clone(),
        HashMap::from([
            ("commit.retry.num-retries".into(), "2".into()),
            ("commit.retry.min-wait-ms".into(), "1".into()),
            ("commit.retry.max-wait-ms".into(), "1".into()),
        ]),
    );
    let calls = Arc::new(AtomicUsize::new(0));
    let seen = calls.clone();
    let ident = table.identifier().clone();
    let adapter = recorded_adapter(
        &base,
        Arc::new(move |_, _| {
            let n = seen.fetch_add(1, Ordering::SeqCst);
            foreign_properties(
                runtime.clone(),
                catalog.clone(),
                ident.clone(),
                HashMap::from([("external-interference".into(), n.to_string())]),
            );
            conflict.store(true, Ordering::SeqCst);
        }),
    );
    let plan = executor
        .block_on(adapter.plan_maintenance(local_planning_request(&key, false)))
        .unwrap();
    let operation = OperationToken::from_mutation(plan.operation_id()).path_component();
    let outcome =
        executor
            .block_on(adapter.execute(
                ConnectorMetadataMaintenanceExecuteRequest::try_new(plan, context()).unwrap(),
            ))
            .unwrap();
    assert_manual_rewrite_conflict(outcome);
    assert_eq!(calls.load(Ordering::SeqCst), 3);
    let location = novarocks_fs::FsLocation::parse(table.metadata().location()).unwrap();
    assert!(
        inventory_without_private_artifacts(std::path::Path::new(location.path()))
            .iter()
            .all(|path| !path
                .file_name()
                .unwrap()
                .to_string_lossy()
                .contains(&operation))
    );
}
#[test]
fn foreign_generation_is_rejected_before_catalog_access() {
    let (executor, _warehouse, adapter, key) = adapter();
    let foreign_key = LocalConnectorBindingKey {
        catalog_name: key.catalog_name,
        incarnation: LocalConnectorBindingEpoch::from_bytes([8; 16]),
    };
    let foreign = plan(
        foreign_key,
        novarocks_connector_types::testkit::connector_mutation_operation_id(),
        b"foreign-table",
    );
    let error = executor
        .block_on(
            adapter.execute(
                ConnectorMetadataMaintenanceExecuteRequest::try_new(foreign, context())
                    .expect("execute request"),
            ),
        )
        .expect_err("foreign generation must fail closed");
    assert_eq!(error.kind(), ConnectorErrorKind::InvalidRequest);
    assert!(error.to_string().contains("exact connector generation"));
}

#[test]
fn connector_descriptor_remains_exact_for_terminal_receipts() {
    let (_executor, _warehouse, adapter, key) = adapter();
    assert_eq!(
        adapter.descriptor.connector_name,
        ConnectorName::parse("iceberg").expect("connector")
    );
    assert_eq!(adapter.descriptor.catalog_name, key.catalog_name);
}

fn admission_runtime(
    catalog_type: &str,
) -> (
    tokio::runtime::Runtime,
    tempfile::TempDir,
    Arc<IcebergMetadataContext>,
    std::net::TcpListener,
) {
    let executor = tokio::runtime::Runtime::new().expect("runtime");
    let warehouse = tempfile::tempdir().expect("warehouse");
    let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("HMS probe listener");
    listener.set_nonblocking(true).expect("nonblocking probe");
    let mut properties = vec![
        ("iceberg.catalog.type".to_string(), catalog_type.to_string()),
        (
            "iceberg.catalog.warehouse".to_string(),
            warehouse.path().display().to_string(),
        ),
    ];
    if catalog_type == "hive" {
        properties.push((
            "hive.metastore.uris".to_string(),
            format!(
                "thrift://{}",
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

fn admission_context() -> novarocks_connector_api::connector::ConnectorRequestContext {
    novarocks_connector_api::connector::ConnectorRequestContext::try_new(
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
fn planning_refuses_hms_before_maintenance_artifacts() {
    let (executor, warehouse, runtime, listener) = admission_runtime("hive");
    let key = LocalConnectorBindingKey {
        catalog_name: CatalogName::parse("ice").expect("instance"),
        incarnation: LocalConnectorBindingEpoch::from_bytes([8; 16]),
    };
    let adapter = IcebergMetadataMaintenanceAdapter::new(key.clone(), runtime).expect("adapter");
    for operation in [
        ConnectorMetadataMaintenanceOperation::optimize_manifests(admission_table(
            key.catalog_name.clone(),
        )),
        ConnectorMetadataMaintenanceOperation::expire_snapshots(
            admission_table(key.catalog_name.clone()),
            i64::MAX,
            Some(1),
            novarocks_connector_api::connector::ConnectorExpireSnapshotsExecute {
                retention: novarocks_connector_types::ConnectorMaintenanceRetention {
                    requested: novarocks_connector_types::ConnectorMaintenanceDuration::SEVEN_DAYS,
                    session_minimum: None,
                },
                clean_expired_metadata: false,
            },
        )
        .expect("expire snapshots"),
    ] {
        let request = ConnectorMetadataMaintenancePlanningRequest::try_new(
            novarocks_connector_types::testkit::connector_mutation_operation_id(),
            key.clone(),
            operation,
            admission_context(),
        )
        .expect("request");
        let error = executor
            .block_on(adapter.plan_maintenance(request))
            .expect_err("catalog admission must refuse planning");
        assert_eq!(error.kind(), ConnectorErrorKind::Unsupported);
        assert!(error.to_string().contains("read-only compatibility entry"));
        assert_admission_left_no_io(&warehouse, &listener);
    }
}

// Collect only this poller's structured refresh events. No process-global
// subscriber or test-only diagnostic path is installed.
#[derive(Clone, Default)]
struct RefreshLog(Arc<Mutex<Vec<(String, serde_json::Value)>>>);

impl tracing::Subscriber for RefreshLog {
    fn enabled(&self, metadata: &tracing::Metadata<'_>) -> bool {
        metadata.is_event() && metadata.target().contains("metadata_maintenance")
    }

    fn new_span(&self, _: &tracing::span::Attributes<'_>) -> tracing::span::Id {
        tracing::span::Id::from_u64(1)
    }

    fn record(&self, _: &tracing::span::Id, _: &tracing::span::Record<'_>) {}
    fn record_follows_from(&self, _: &tracing::span::Id, _: &tracing::span::Id) {}
    fn enter(&self, _: &tracing::span::Id) {}
    fn exit(&self, _: &tracing::span::Id) {}

    fn event(&self, event: &tracing::Event<'_>) {
        event.record(
            &mut |field: &tracing::field::Field, value: &dyn std::fmt::Debug| {
                if field.name() == "message"
                    && let Some((marker, payload)) = format!("{value:?}").split_once(' ')
                    && matches!(
                        marker,
                        novarocks_observation_markers::MV_REFRESH_SNAPSHOT_EXPIRY_PREPARED
                            | novarocks_observation_markers::MV_REFRESH_SNAPSHOT_EXPIRY_RECLAMATION
                    )
                {
                    self.0
                        .lock()
                        .unwrap()
                        .push((marker.into(), serde_json::from_str(payload).unwrap()));
                }
            },
        );
    }
}

impl RefreshLog {
    fn assert_events(
        &self,
        operation: ConnectorMutationOperationId,
        prepared: &[(&str, Option<usize>)],
        reclaimed: Option<(usize, usize)>,
    ) {
        let events = self.0.lock().unwrap();
        assert_eq!(
            events.len(),
            prepared.len() + usize::from(reclaimed.is_some()),
            "{events:?}"
        );
        for (i, (reason, count)) in prepared.iter().enumerate() {
            let (marker, event) = &events[i];
            assert_eq!(
                marker,
                novarocks_observation_markers::MV_REFRESH_SNAPSHOT_EXPIRY_PREPARED
            );
            assert_eq!(event["operation_id"], hex_encode(operation.to_bytes()));
            assert_eq!(event["attempt"], i + 1);
            assert_eq!(event["reason"], *reason);
            match count {
                Some(n) => assert_eq!(event["planned_removed_snapshots"], *n),
                None => assert_eq!(event["planned_removed_snapshots"], ""),
            }
        }
        if let Some((deleted, failed)) = reclaimed {
            let (marker, event) = events.last().unwrap();
            assert_eq!(
                marker,
                novarocks_observation_markers::MV_REFRESH_SNAPSHOT_EXPIRY_RECLAMATION
            );
            assert_eq!(event["operation_id"], hex_encode(operation.to_bytes()));
            assert_eq!(event["attempt"], prepared.len());
            assert_eq!(event["deleted_files"], deleted);
            assert_eq!(event["failed_files"], failed);
        }
    }
}
