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

//! Observe the real MV guard's connector boundary before any document lookup.
//! A query's sink alone cannot consume a vended table response: its collection
//! port must also carry this exact retained catalog's execution properties.
use super::{IcebergMvUserMutation, reject_if_iceberg_mv_table_with_planning_pin_and_context};
use crate::catalog_application::resolver::ResolvedTableTarget;
use novarocks_connector_api::connector::*;
use novarocks_connector_types::{
    CatalogConnectorBinding, CatalogName, CatalogProperties, ConnectorError, ConnectorErrorKind,
    ConnectorName, ConnectorTableDefinitionFacts, ConnectorTableHandle, ConnectorTableIdentity,
    ConnectorTableObjectSelector, ConnectorTablePlanningFacts, LocalConnectorBindingEpoch,
    LocalConnectorBindingKey,
};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

fn missing_table() -> ConnectorError {
    ConnectorError::new(ConnectorErrorKind::NotFound, "guard test table is absent")
}

struct RecordingMetadata {
    selected_catalog_name: CatalogName,
    captured: Mutex<Option<ConnectorTableObjectCaptureRequest>>,
    result: Result<ConnectorTableObjectBinding, ConnectorError>,
}

impl ConnectorMetadata for RecordingMetadata {
    fn catalog_name(&self) -> &CatalogName {
        &self.selected_catalog_name
    }

    fn namespace_exists(&self, _: ConnectorNamespaceRequest) -> Result<bool, ConnectorError> {
        Err(missing_table())
    }

    fn table_exists(&self, _: ConnectorTableRequest) -> Result<bool, ConnectorError> {
        Err(missing_table())
    }

    fn list_tables(
        &self,
        _: ConnectorListTablesRequest,
    ) -> Result<Vec<ConnectorTableIdentity>, ConnectorError> {
        Err(missing_table())
    }

    fn load_table(
        &self,
        _: ConnectorTableRequest,
        _: &mut read_stack::ConnectorReadSchemaCreation<'_>,
    ) -> Result<
        ConnectorTableMetadata,
        novarocks_connector_types::PureConnectorCompileError<ConnectorError>,
    > {
        Err(missing_table().into())
    }

    fn capture_table_object_binding(
        &self,
        request: ConnectorTableObjectCaptureRequest,
    ) -> Result<ConnectorTableObjectBinding, ConnectorError> {
        *self.captured.lock().unwrap() = Some(request);
        // Refusal fixtures stop before document lookup. Positive fixtures
        // return their exact binding, then use the selected document capability.
        self.result.clone()
    }

    fn capture_table_object_binding_async(
        &self,
        request: ConnectorTableObjectCaptureRequest,
    ) -> std::pin::Pin<
        Box<
            dyn std::future::Future<Output = Result<ConnectorTableObjectBinding, ConnectorError>>
                + Send
                + '_,
        >,
    > {
        Box::pin(async move {
            *self.captured.lock().unwrap() = Some(request);
            self.result.clone()
        })
    }

    fn capture_table_object_with_snapshot_cpu(
        &self,
        request: ConnectorTableObjectCaptureRequest,
        _: Arc<dyn ConnectorMetadataCpuPort>,
    ) -> std::pin::Pin<
        Box<
            dyn std::future::Future<
                    Output = Result<(ConnectorTableObjectBinding, Option<i64>), ConnectorError>,
                > + Send
                + '_,
        >,
    > {
        Box::pin(async move {
            *self.captured.lock().unwrap() = Some(request);
            self.result.clone().map(|binding| (binding, None))
        })
    }
}

struct UnusedSink;

impl ConnectorVendedCredentialLeaseSink for UnusedSink {
    fn offer_vended_s3_credential_lease(
        &self,
        _: &CatalogProperties,
        _: VendedS3CredentialLeaseContribution,
    ) -> Result<(), ConnectorError> {
        panic!("the absent test table cannot contribute credentials")
    }
}

fn fixture(with_properties: bool) -> (ConnectorControlPlanningPin, Arc<RecordingMetadata>) {
    refusal_fixture(with_properties, missing_table())
}

fn refusal_fixture(
    with_properties: bool,
    refusal: ConnectorError,
) -> (ConnectorControlPlanningPin, Arc<RecordingMetadata>) {
    let selected_catalog_name = CatalogName::parse("guard_catalog").unwrap();
    let original =
        novarocks_catalog::test_support::test_control_binding_for(selected_catalog_name.clone(), 8);
    let metadata = Arc::new(RecordingMetadata {
        selected_catalog_name: selected_catalog_name.clone(),
        captured: Mutex::new(None),
        result: Err(refusal),
    });
    let mut binding = ConnectorControlBinding::try_new(
        original.descriptor().clone(),
        original.incarnation(),
        novarocks_connector_types::testkit::connector_control_runtime_id(),
        metadata.clone(),
        original.planning().clone(),
        original.execution_distribution().clone(),
        None,
    )
    .unwrap();
    if with_properties {
        binding = binding
            .with_catalog_properties(super::super::test_admission::catalog_properties(
                &selected_catalog_name,
            ))
            .unwrap();
    }
    (
        ConnectorControlPlanningPin::new(Arc::new(binding), || {}),
        metadata,
    )
}

fn context(stop: &novarocks_resource_api::stop::StopSource) -> ConnectorRequestContext {
    ConnectorRequestContext::try_new(
        Instant::now() + Duration::from_secs(30),
        stop.view(),
        4096,
        64 * 1024,
        novarocks_connector_types::testkit::statement_operation_identity(),
    )
    .unwrap()
}

fn invoke(
    lease: &ConnectorControlPlanningPin,
    context: ConnectorRequestContext,
    catalog: &str,
) -> String {
    let target = ResolvedTableTarget {
        connector_name: ConnectorName::parse("iceberg").unwrap(),
        catalog: catalog.into(),
        namespace: "db".into(),
        table: "table".into(),
    };
    reject_if_iceberg_mv_table_with_planning_pin_and_context(
        &UnavailableMvStorageObservationPort,
        lease,
        &target,
        IcebergMvUserMutation::Insert,
        context,
    )
    .unwrap_err()
}

#[test]
fn attempt_guard_collects_with_retained_catalog_and_original_sink() {
    let (lease, connector) = fixture(true);
    let stop = novarocks_resource_api::stop::StopSource::new();
    let sink: Arc<dyn ConnectorVendedCredentialLeaseSink> = Arc::new(UnusedSink);
    let original = context(&stop).with_vended_credential_lease_sink(sink.clone());
    assert!(original.vended_credential_lease_collection().is_none());
    let error = invoke(&lease, original.clone(), "guard_catalog");
    assert!(error.contains("guard test table is absent"));
    let recorded = connector.captured.lock().unwrap();
    let request = recorded.as_ref().unwrap();
    let collection = request.context.vended_credential_lease_collection().expect(
        "MV guard must bind the attempt sink to its exact retained catalog before connector I/O",
    );
    assert_eq!(
        collection.catalog_properties(),
        lease.binding().catalog_properties().unwrap()
    );
    assert!(Arc::ptr_eq(
        request.context.vended_credential_lease_sink().unwrap(),
        &sink
    ));
    assert_eq!(request.context.deadline(), original.deadline());
    assert_eq!(
        request.table.catalog_name,
        lease.binding().descriptor().catalog_name
    );
    assert!(matches!(
        request.selector,
        ConnectorTableObjectSelector::Current
    ));
    assert!(matches!(
        request.resolution,
        ConnectorTableResolution::StrictBaseTable
    ));
    stop.request_stop();
    assert!(request.context.is_cancelled());
    assert!(original.vended_credential_lease_collection().is_none());
}

#[test]
fn control_guard_does_not_require_execution_properties_or_mint_an_attempt() {
    let (lease, connector) = fixture(false);
    assert!(lease.binding().catalog_properties().is_err());
    let original = context(&novarocks_resource_api::stop::StopSource::new());
    assert!(
        invoke(&lease, original.clone(), "guard_catalog").contains("guard test table is absent")
    );
    let recorded = connector.captured.lock().unwrap();
    let request = recorded.as_ref().unwrap();
    assert!(request.context.vended_credential_lease_sink().is_none());
    assert!(
        request
            .context
            .vended_credential_lease_collection()
            .is_none()
    );
    assert_eq!(request.context.deadline(), original.deadline());
}

#[test]
fn mismatched_catalog_is_rejected_before_connector_capture() {
    let (lease, connector) = fixture(true);
    let original = context(&novarocks_resource_api::stop::StopSource::new())
        .with_vended_credential_lease_sink(Arc::new(UnusedSink));
    assert!(
        invoke(&lease, original, "another_catalog").contains("does not match the target connector")
    );
    assert!(connector.captured.lock().unwrap().is_none());
}

// The connector refuses before creating a metadata CPU input. This port must
// never be used as a fabricated positive admission or an actual-exit proof.
struct UnusedMetadataCpu;
impl ConnectorMetadataCpuPort for UnusedMetadataCpu {
    fn submit_metadata_in(
        &self,
        _: &mut Option<ConnectorMetadataCpuInput>,
    ) -> Result<(), ConnectorError> {
        panic!("connector already refused before CPU input")
    }
    fn poll_finished(
        &self,
        _: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Result<(), ConnectorError>> {
        panic!("no CPU input was dispatched")
    }
    fn poll_closed(
        &self,
        _: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Result<(), ConnectorError>> {
        panic!("the fixture claims no CPU exit")
    }
    fn local_failure(&self) -> Option<Arc<dyn std::error::Error + Send + Sync>> {
        None
    }
}

struct GuardRefusalPort {
    error: novarocks_query::session_error::QueryServiceError,
}
impl novarocks_table_maintenance::product::TableMaintenanceEffectPort for GuardRefusalPort {
    fn reject_user_action_on_mv<'a>(
        &'a self,
        _: &'a novarocks_table_maintenance::MaintenanceTarget,
    ) -> novarocks_table_maintenance::product::MaintenanceFuture<
        'a,
        Result<(), novarocks_table_maintenance::runtime::TerminalError>,
    > {
        Box::pin(async move {
            Err(
                crate::query_execution::maintenance::rewrite_job::guard_terminal_error(
                    self.error.clone(),
                ),
            )
        })
    }
    fn execute_metadata<'a>(
        &'a self,
        _: novarocks_table_maintenance::MaintenanceActionRequest,
    ) -> novarocks_table_maintenance::product::MaintenanceFuture<
        'a,
        Result<
            novarocks_table_maintenance::MaintenanceActionOutcome,
            novarocks_table_maintenance::runtime::TerminalError,
        >,
    > {
        Box::pin(async { panic!("MV guard refusal precedes metadata effects") })
    }
    fn begin_rewrite<'a>(
        &'a self,
        _: &'a novarocks_table_maintenance::MaintenanceTarget,
        _: novarocks_table_maintenance::product::RewriteIntent,
    ) -> novarocks_table_maintenance::product::MaintenanceFuture<
        'a,
        Result<
            Box<dyn novarocks_table_maintenance::product::DistributedRewriteSession + 'a>,
            String,
        >,
    > {
        Box::pin(async { panic!("MV guard refusal precedes Rewrite") })
    }
}

#[tokio::test]
async fn asynchronous_guard_connector_cause_survives_cleanup_product_and_service() {
    use novarocks_failure_types::{FailureProjection, SharedFailureCause};
    use novarocks_table_maintenance::{
        MaintenanceActionRequest, MaintenanceTarget, product::TableMaintenanceProduct,
        runtime::MaintenanceJobState,
    };
    for control in [
        novarocks_scalar_types::CompileControlError::ResourceExhausted,
        novarocks_scalar_types::CompileControlError::Cancelled,
    ] {
        for governed in [false, true] {
            let original = ConnectorError::from_domain_static(
                ConnectorErrorKind::Interrupted,
                control.clone(),
                "actual guard connector refusal",
            );
            let cause = std::error::Error::source(&original)
                .unwrap()
                .downcast_ref::<SharedFailureCause>()
                .unwrap()
                .clone();
            let expected = original.failure_fact();
            let (lease, connector) = refusal_fixture(true, original);
            let target = ResolvedTableTarget {
                connector_name: ConnectorName::parse("iceberg").unwrap(),
                catalog: "guard_catalog".into(),
                namespace: "db".into(),
                table: "table".into(),
            };
            let stop = novarocks_resource_api::stop::StopSource::new();
            let error = if governed {
                super::reject_if_iceberg_mv_table_with_governed_planning_pin_and_context_async(
                    &UnavailableMvStorageObservationPort,
                    &lease,
                    &target,
                    IcebergMvUserMutation::Maintenance,
                    context(&stop),
                    Arc::new(UnusedMetadataCpu),
                )
                .await
                .unwrap_err()
            } else {
                super::reject_if_iceberg_mv_table_with_planning_pin_and_context_async(
                    &UnavailableMvStorageObservationPort,
                    &lease,
                    &target,
                    IcebergMvUserMutation::Insert,
                    context(&stop),
                )
                .await
                .unwrap_err()
            };
            assert!(
                connector.captured.lock().unwrap().is_some(),
                "actual selected connector capture was called"
            );
            assert_eq!(error.failure_cause(), Some(&cause));
            assert_eq!(error.execution_failure().unwrap().fact(), expected);
            let terminal = TableMaintenanceProduct::default()
                .execute_user_action(
                    &GuardRefusalPort { error },
                    MaintenanceActionRequest::RemoveOrphanFiles {
                        target: MaintenanceTarget {
                            catalog: target.catalog,
                            namespace: target.namespace,
                            table: target.table,
                        },
                        older_than_ms: 1,
                    },
                )
                .await
                .unwrap_err();
            assert_eq!(terminal.state, MaintenanceJobState::PreEffectFailed);
            assert_eq!(
                terminal.effect,
                Some(novarocks_coordination_types::ExecutionEffect::None)
            );
            assert_eq!(terminal.failure_cause.as_ref(), Some(&cause));
            assert_eq!(terminal.selected_failure_fact(), Some(expected));
            let service =
                crate::query_execution::maintenance::rewrite_job::computation_service_error(
                    terminal,
                );
            assert_eq!(service.failure_cause(), Some(&cause));
            assert_eq!(service.execution_failure().unwrap().fact(), expected);
        }
    }
}

#[tokio::test]
async fn ordinary_mv_policy_denial_has_no_invented_source_or_failure_fact() {
    use novarocks_table_maintenance::{
        MaintenanceActionRequest, MaintenanceTarget, product::TableMaintenanceProduct,
    };
    let message = "table guard_catalog.db.table is a materialized view; use ALTER MATERIALIZED VIEW or DROP MATERIALIZED VIEW";
    let error = super::materialized_view_denial(
        &ResolvedTableTarget {
            connector_name: ConnectorName::parse("iceberg").unwrap(),
            catalog: "guard_catalog".into(),
            namespace: "db".into(),
            table: "table".into(),
        },
        IcebergMvUserMutation::Maintenance,
    );
    let terminal = TableMaintenanceProduct::default()
        .execute_user_action(
            &GuardRefusalPort { error },
            MaintenanceActionRequest::RemoveOrphanFiles {
                target: MaintenanceTarget {
                    catalog: "guard_catalog".into(),
                    namespace: "db".into(),
                    table: "table".into(),
                },
                older_than_ms: 1,
            },
        )
        .await
        .unwrap_err();
    assert!(terminal.failure_cause.is_none());
    assert!(terminal.selected_failure_fact().is_none());
    let service =
        crate::query_execution::maintenance::rewrite_job::computation_service_error(terminal);
    assert_eq!(service.message(), message);
    assert!(service.failure_cause().is_none());
    assert!(service.execution_failure().is_none());
}

// A fixed actual Connector view, with no execution/CPU or mutation capability.
// Re-reading or resolving here is not required to deny a user mutation.
pub(super) struct GuardDocuments {
    descriptor: CatalogConnectorBinding,
    epoch: LocalConnectorBindingEpoch,
    reply: Result<KeyedDocumentView, KeyedDocumentReadError>,
    observed: std::sync::atomic::AtomicUsize,
}
impl ConnectorDocumentStorageObservation for GuardDocuments {
    fn descriptor(&self) -> &CatalogConnectorBinding {
        &self.descriptor
    }
    fn incarnation(&self) -> LocalConnectorBindingEpoch {
        self.epoch
    }
    fn observe_keyed_documents(
        &self,
        _: KeyedDocumentObservationRequest,
    ) -> Result<KeyedDocumentView, KeyedDocumentReadError> {
        self.observed
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        self.reply.clone()
    }
    fn observe_keyed_documents_async(
        &self,
        request: KeyedDocumentObservationRequest,
    ) -> std::pin::Pin<
        Box<
            dyn std::future::Future<Output = Result<KeyedDocumentView, KeyedDocumentReadError>>
                + Send
                + '_,
        >,
    > {
        Box::pin(async move { self.observe_keyed_documents(request) })
    }
    fn observe_full_keyed_documents(
        &self,
        _: KeyedDocumentObservationRequest,
    ) -> Result<FullKeyedDocumentView, KeyedDocumentReadError> {
        panic!("a rejected mutation does not need full document observation")
    }
    fn decode_keyed_slot_change_evidence(
        &self,
        _: KeyedDocumentObservationRequest,
        _: ExternalMutationEvidence,
    ) -> Result<UnknownCommitEvidence, ConnectorError> {
        panic!("a rejected mutation does not decode another operation's evidence")
    }
    fn resolve_keyed_commit(
        &self,
        _: KeyedDocumentObservationRequest,
        _: UnknownCommitEvidence,
    ) -> Result<CommitConclusion, ConnectorError> {
        panic!("a rejected mutation does not settle another operation")
    }
    fn discover_documents(
        &self,
        _: ConnectorDocumentDiscoveryRequest,
    ) -> Result<ConnectorDocumentDiscoveryPage, ConnectorError> {
        panic!("the exact guard does not discover other targets")
    }
}

pub(super) fn observed_guard_fixture() -> (ConnectorControlBinding, KeyedDocumentView) {
    use novarocks_mv::persistence::test_support::{KeyedProjectionFixture, observed_current_keyed};
    let selected_catalog_name = CatalogName::parse("guard_catalog").unwrap();
    let properties = super::super::test_admission::catalog_properties(&selected_catalog_name);
    let projection = KeyedProjectionFixture::new(
        novarocks_mv::product::MvTarget::from_parts(Some("guard_catalog"), "db", "table"),
        Some(2),
    )
    .build()
    .unwrap();
    let mut view = observed_current_keyed(&projection, properties.handle().clone()).view;
    let original =
        novarocks_catalog::test_support::test_control_binding_for(selected_catalog_name.clone(), 8);
    view.owner = LocalConnectorBindingKey {
        catalog_name: selected_catalog_name.clone(),
        incarnation: original.incarnation(),
    };
    let metadata = crate::connector::schema_creation::declared_test_metadata(
        ConnectorTableMetadataHeader {
            identity: view.table.clone(),
            planning_facts: ConnectorTablePlanningFacts::empty(),
            definition_facts: ConnectorTableDefinitionFacts::empty(),
            version: None,
            statistics_data_version: None,
            table: ConnectorTableHandle::try_new(
                selected_catalog_name.clone(),
                bytes::Bytes::from_static(b"guard-table"),
            )
            .unwrap(),
        },
        Arc::new(arrow::datatypes::Schema::empty()),
        Vec::new(),
    );
    let metadata = Arc::new(RecordingMetadata {
        selected_catalog_name,
        captured: Mutex::new(None),
        result: Ok(ConnectorTableObjectBinding {
            metadata,
            object_id: view.object_id.clone(),
        }),
    });
    let binding = ConnectorControlBinding::try_new(
        original.descriptor().clone(),
        original.incarnation(),
        novarocks_connector_types::testkit::connector_control_runtime_id(),
        metadata,
        original.planning().clone(),
        original.execution_distribution().clone(),
        None,
    )
    .unwrap()
    .with_catalog_properties(properties)
    .unwrap();
    (binding, view)
}
pub(super) fn guard_documents_lease(
    binding: ConnectorControlBinding,
    reply: Result<KeyedDocumentView, KeyedDocumentReadError>,
) -> (ConnectorControlPlanningPin, Arc<GuardDocuments>) {
    let documents = Arc::new(GuardDocuments {
        descriptor: binding.descriptor().clone(),
        epoch: binding.incarnation(),
        reply,
        observed: std::sync::atomic::AtomicUsize::new(0),
    });
    let storage = ConnectorDocumentStorageBinding::try_new(
        binding.descriptor().clone(),
        binding.incarnation(),
        Some(documents.clone()),
        None,
    )
    .unwrap();
    (
        ConnectorControlPlanningPin::new(
            Arc::new(binding.try_with_document_storage(Some(storage)).unwrap()),
            || {},
        ),
        documents,
    )
}
async fn guard_with_observed_documents(
    asynchronous: bool,
    lease: &ConnectorControlPlanningPin,
    mutation: IcebergMvUserMutation,
) -> Result<(), String> {
    let target = ResolvedTableTarget {
        connector_name: ConnectorName::parse("iceberg").unwrap(),
        catalog: "guard_catalog".into(),
        namespace: "db".into(),
        table: "table".into(),
    };
    let stop = novarocks_resource_api::stop::StopSource::new();
    if asynchronous {
        super::reject_if_iceberg_mv_table_with_governed_planning_pin_and_context_async(
            &UnavailableMvStorageObservationPort,
            lease,
            &target,
            mutation,
            context(&stop),
            Arc::new(UnusedMetadataCpu),
        )
        .await
        .map_err(|error| error.message().to_owned())
    } else {
        reject_if_iceberg_mv_table_with_planning_pin_and_context(
            &UnavailableMvStorageObservationPort,
            lease,
            &target,
            mutation,
            context(&stop),
        )
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn marked_table_guard_denies_without_repository_or_second_connector_observation() {
    for asynchronous in [false, true] {
        for publication in ["valid", "missing", "malformed"] {
            let (binding, mut view) = observed_guard_fixture();
            match publication {
                "missing" => view.current_records.clear(),
                "malformed" => {
                    view.current_records[0].payload = bytes::Bytes::from_static(b"invalid P")
                }
                _ => {}
            }
            let (lease, documents) = guard_documents_lease(binding, Ok(view));
            let error = guard_with_observed_documents(
                asynchronous,
                &lease,
                IcebergMvUserMutation::Maintenance,
            )
            .await
            .unwrap_err();
            assert_eq!(
                error,
                "table guard_catalog.db.table is a materialized view; use ALTER MATERIALIZED VIEW or DROP MATERIALIZED VIEW"
            );
            assert_eq!(
                documents.observed.load(std::sync::atomic::Ordering::SeqCst),
                1
            );
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn ordinary_table_is_allowed_without_store() {
    for asynchronous in [false, true] {
        let (binding, mut view) = observed_guard_fixture();
        view.slots.clear();
        view.versions.clear();
        view.roots.clear();
        view.current_records.clear();
        let (lease, documents) = guard_documents_lease(binding, Ok(view));
        guard_with_observed_documents(asynchronous, &lease, IcebergMvUserMutation::Maintenance)
            .await
            .unwrap();
        assert_eq!(
            documents.observed.load(std::sync::atomic::Ordering::SeqCst),
            1
        );
    }
}
