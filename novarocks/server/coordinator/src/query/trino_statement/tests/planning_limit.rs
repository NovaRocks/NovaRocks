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

//! Planning limits of whole statements over a real Iceberg REST catalog. The
//! Connector's read preparation and statistics can be held, so a test chooses
//! where planning waits when its limit is reached.

mod references;
mod worker_wait;
mod write_cpu;

use super::*;
use novarocks_catalog::ConnectorControlHost;
use novarocks_connector_api::connector::document_storage::{
    ConnectorDocumentStorage, ConnectorDocumentStorageBinding, ConnectorDocumentStorageObservation,
    KeyedDocumentDefinitionRequest, KeyedDocumentObservationRequest, KeyedDocumentReadError,
    KeyedDocumentView,
};
use novarocks_connector_api::connector::{
    CatalogActivityReader, CatalogScopeIdentity, CommitConclusion, ConnectorAttemptContext,
    ConnectorCatalogControlFactory, ConnectorControlBinding, ConnectorControlPlanningPin,
    ConnectorControlReadBinding, ConnectorControlRoleBinding, ConnectorControlRoleBindingFactory,
    ConnectorDocumentDiscoveryPage, ConnectorDocumentDiscoveryRequest,
    ConnectorMaterializationError, ConnectorMetadataCpuPort,
    ConnectorMetadataMaintenanceIoGeometry, ConnectorOriginalResultScope, ConnectorPlanningContext,
    ConnectorProcessLocalPayload, ConnectorRowMutationCurrent, ConnectorStatistics,
    ConnectorTableMetadata, ConnectorTableRequest, ExternalMutationEvidence, FullKeyedDocumentView,
    MaterializationContext, NormalizedCatalogProperties, StatisticsCollection,
    StatisticsReadRequest, StatisticsReader, StatisticsSummaryReadOriginal, UnknownCommitEvidence,
    read_stack::{
        ConnectorDeleteConditionOutcome, ConnectorDeleteTargetFacts,
        ConnectorMvTargetPartitionSelection, ConnectorPreparedSourceRead,
        ConnectorPreparedSourceReadFuture, ConnectorReadAttemptAccessMint,
        ConnectorReadAttemptAccessReacquirer, ConnectorReadAttemptAccessSealer,
        ConnectorReadAttemptAccessSource, ConnectorReadAttemptRuntime, ConnectorReadColumnBinding,
        ConnectorReadColumnHandle, ConnectorReadMetadata, ConnectorReadOpenedRelation,
        ConnectorReadOriginalTableObservation, ConnectorReadPublicSchema, ConnectorReadRelation,
        ConnectorReadRelationPreparation, ConnectorReadRelationPreparationFuture,
        ConnectorReadRelationPreparationRequest, ConnectorReadRequestControl,
        ConnectorReadRequestControlFactory, ConnectorReadSchemaCreation,
        ConnectorReadSourcePreparationRequest, ConnectorReadSystemTablePlan,
        ConnectorReadTableHandle, ConnectorSession, SchemaTableName,
        negotiation::{ConnectorReadFrozen, ReadFreezeRequest, ReadNegotiated, ReadNegotiation},
    },
};
use novarocks_connector_types::{
    CatalogConnectorBinding, CatalogProperties, ConnectorError, ConnectorName,
    ConnectorPinnedFileSet, ConnectorReadBinding, ConnectorReadChangeWindow,
    ConnectorReadMetadataRequest, ConnectorReadRelationKind, ConnectorReadRelationVersion,
    ConnectorReadSourceProjection, ConnectorTableObjectId, LocalConnectorBindingEpoch,
    PureConnectorCompileError, StatisticsDataVersion, StatisticsEvidence,
};
use novarocks_iceberg::{
    access_binding::IcebergReadBinding, novarocks_fs, resources::IcebergMetadataResources,
    testkit::rest_catalog::RestTestCatalog,
};
use std::{
    pin::Pin,
    sync::{
        Mutex,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

#[derive(Clone, Copy, Default)]
enum Wait {
    #[default]
    None,
    Delay(Duration),
    Forever,
}

/// One external call that planning waits for.
#[derive(Default)]
struct Gate {
    arrivals: AtomicUsize,
    wait: Mutex<Wait>,
}
impl Gate {
    async fn pass(&self) {
        self.arrivals.fetch_add(1, Ordering::SeqCst);
        let wait = *self.wait.lock().unwrap();
        match wait {
            Wait::None => {}
            Wait::Delay(delay) => tokio::time::sleep(delay).await,
            Wait::Forever => std::future::pending().await,
        }
    }
    /// Reset the count and select what the next calls do.
    fn set(&self, wait: Wait) {
        self.arrivals.store(0, Ordering::SeqCst);
        *self.wait.lock().unwrap() = wait;
    }
    fn arrivals(&self) -> usize {
        self.arrivals.load(Ordering::SeqCst)
    }
}

#[derive(Default)]
struct Gates {
    metadata: Gate,
    statistics: Gate,
}

struct GatedMetadata(Arc<dyn ConnectorReadMetadata>, Arc<Gates>);
impl ConnectorReadMetadata for GatedMetadata {
    fn prepare_relation<'a>(
        &'a self,
        session: &'a ConnectorSession,
        request: &'a ConnectorReadRelationPreparationRequest,
    ) -> ConnectorReadRelationPreparationFuture<'a> {
        Box::pin(async move {
            self.1.metadata.pass().await;
            self.0.prepare_relation(session, request).await
        })
    }
    fn prepare_source_read<'a>(
        &'a self,
        session: &'a ConnectorSession,
        request: &'a ConnectorReadSourcePreparationRequest,
        cpu: &'a Arc<dyn ConnectorMetadataCpuPort>,
        original: &'a ConnectorOriginalResultScope,
        owner: &'a mut Option<ConnectorProcessLocalPayload>,
    ) -> ConnectorPreparedSourceReadFuture<'a> {
        self.0
            .prepare_source_read(session, request, cpu, original, owner)
    }
    fn project_prepared_source_read(
        &self,
        session: &ConnectorSession,
        source: &ConnectorPreparedSourceRead,
        projection: ConnectorReadSourceProjection,
    ) -> Result<ConnectorReadTableHandle, ConnectorError> {
        self.0
            .project_prepared_source_read(session, source, projection)
    }
    fn create_prepared_relation(
        &self,
        prepared: ConnectorReadRelationPreparation,
    ) -> Result<Option<ConnectorReadOpenedRelation>, ConnectorError> {
        self.0.create_prepared_relation(prepared)
    }
    fn binding(&self) -> &ConnectorReadBinding {
        self.0.binding()
    }
    fn relation(
        &self,
        session: &ConnectorSession,
        kind: ConnectorReadRelationKind,
        table: ConnectorReadTableHandle,
    ) -> Result<ConnectorReadRelation, ConnectorError> {
        self.0.relation(session, kind, table)
    }
    fn get_table_handle(
        &self,
        session: &ConnectorSession,
        name: &SchemaTableName,
        version: ConnectorReadRelationVersion,
        reference: Option<&str>,
    ) -> Result<Option<ConnectorReadTableHandle>, ConnectorError> {
        self.0.get_table_handle(session, name, version, reference)
    }
    fn get_mv_target_handle(
        &self,
        session: &ConnectorSession,
        name: &SchemaTableName,
        object: &ConnectorTableObjectId,
        snapshot: Option<i64>,
    ) -> Result<Option<ConnectorReadTableHandle>, ConnectorError> {
        self.0.get_mv_target_handle(session, name, object, snapshot)
    }
    fn get_pinned_file_set_handle(
        &self,
        session: &ConnectorSession,
        name: &SchemaTableName,
        pinned: &ConnectorPinnedFileSet,
    ) -> Result<Option<ConnectorReadTableHandle>, ConnectorError> {
        self.0.get_pinned_file_set_handle(session, name, pinned)
    }
    fn get_mv_target_partition_handle(
        &self,
        session: &ConnectorSession,
        name: &SchemaTableName,
        selection: &ConnectorMvTargetPartitionSelection,
    ) -> Result<Option<ConnectorReadTableHandle>, ConnectorError> {
        self.0
            .get_mv_target_partition_handle(session, name, selection)
    }
    fn get_column_bindings(
        &self,
        session: &ConnectorSession,
        table: &ConnectorReadTableHandle,
    ) -> Result<Vec<ConnectorReadColumnBinding>, ConnectorError> {
        self.0.get_column_bindings(session, table)
    }
    fn freeze(
        &self,
        session: &ConnectorSession,
        request: &ReadFreezeRequest,
    ) -> Result<ConnectorReadFrozen<ConnectorReadColumnHandle>, ConnectorError> {
        self.0.freeze(session, request)
    }
    fn read_public_schema(
        &self,
        session: &ConnectorSession,
        table: &ConnectorReadTableHandle,
        columns: &[ConnectorReadColumnHandle],
        creation: &mut ConnectorReadSchemaCreation<'_>,
    ) -> Result<ConnectorReadPublicSchema, PureConnectorCompileError<ConnectorError>> {
        self.0.read_public_schema(session, table, columns, creation)
    }
    fn negotiate(
        &self,
        session: &ConnectorSession,
        negotiation: &ReadNegotiation,
    ) -> Result<ReadNegotiated, ConnectorError> {
        self.0.negotiate(session, negotiation)
    }
    fn get_system_table_plan(
        &self,
        session: &ConnectorSession,
        name: &SchemaTableName,
    ) -> Result<Option<ConnectorReadSystemTablePlan>, ConnectorError> {
        self.0.get_system_table_plan(session, name)
    }
    fn get_system_table_plan_for_request(
        &self,
        session: &ConnectorSession,
        name: &SchemaTableName,
        request: &ConnectorReadMetadataRequest,
    ) -> Result<Option<ConnectorReadSystemTablePlan>, ConnectorError> {
        self.0
            .get_system_table_plan_for_request(session, name, request)
    }
    fn get_change_window_plan(
        &self,
        session: &ConnectorSession,
        name: &SchemaTableName,
        window: ConnectorReadChangeWindow,
    ) -> Result<Option<ConnectorReadTableHandle>, ConnectorError> {
        self.0.get_change_window_plan(session, name, window)
    }
}

struct GatedStatistics(Arc<dyn ConnectorStatistics>, Arc<Gates>);
impl StatisticsReader for GatedStatistics {
    fn descriptor(&self) -> &CatalogConnectorBinding {
        StatisticsReader::descriptor(self.0.as_ref())
    }
    fn incarnation(&self) -> LocalConnectorBindingEpoch {
        StatisticsReader::incarnation(self.0.as_ref())
    }
    fn read_statistics(
        &self,
        request: StatisticsReadRequest,
    ) -> Result<StatisticsEvidence, ConnectorError> {
        self.0.read_statistics(request)
    }
    fn prepare_scoped_summary_read(
        &self,
        request: ConnectorTableRequest,
        original: ConnectorOriginalResultScope,
    ) -> Result<Arc<dyn StatisticsSummaryReadOriginal>, ConnectorError> {
        self.0.prepare_scoped_summary_read(request, original)
    }
    fn row_mutation_statistics_version(
        &self,
        source: &ConnectorRowMutationCurrent,
    ) -> Result<StatisticsDataVersion, ConnectorError> {
        self.0.row_mutation_statistics_version(source)
    }
    fn read_statistics_async(
        &self,
        request: StatisticsReadRequest,
    ) -> Pin<Box<dyn Future<Output = Result<StatisticsEvidence, ConnectorError>> + Send + '_>> {
        Box::pin(async move {
            self.1.statistics.pass().await;
            self.0.read_statistics_async(request).await
        })
    }
}
impl ConnectorStatistics for GatedStatistics {
    fn collection(&self) -> Option<&dyn StatisticsCollection> {
        self.0.collection()
    }
}

/// The product Iceberg connector with its planning calls behind the gates.
struct GatedFactory {
    iceberg: novarocks_iceberg::IcebergControlRoleBindingFactory,
    gates: Arc<Gates>,
}
impl GatedFactory {
    fn new(gates: Arc<Gates>) -> Self {
        let runtime = tokio::runtime::Handle::current();
        let resources = IcebergMetadataResources::new(
            IcebergReadBinding::new(
                None,
                novarocks_fs::FsAccessResolver::new(),
                Arc::new(novarocks_fs::TokioFileIoRuntime::new(runtime.clone())),
                novarocks_fs::TokioRefreshExecutor::shared(runtime.clone()),
                Arc::new(novarocks_fs::TokioFileIoSpawner::new(runtime.clone())),
            ),
            runtime,
        );
        Self {
            iceberg: novarocks_iceberg::IcebergControlRoleBindingFactory::new(
                resources,
                std::num::NonZeroUsize::MIN,
            ),
            gates,
        }
    }
}
impl ConnectorControlRoleBindingFactory for GatedFactory {
    fn connector_name(&self) -> ConnectorName {
        self.iceberg.connector_name()
    }
    fn normalize_and_validate(
        &self,
        properties: CatalogProperties,
    ) -> Result<NormalizedCatalogProperties, ConnectorMaterializationError> {
        self.iceberg.normalize_and_validate(properties)
    }
    fn open_catalog(
        &self,
        identity: CatalogScopeIdentity,
    ) -> Arc<dyn ConnectorCatalogControlFactory> {
        Arc::new(GatedCatalog(
            self.iceberg.open_catalog(identity),
            self.gates.clone(),
        ))
    }
}

struct GatedCatalog(Arc<dyn ConnectorCatalogControlFactory>, Arc<Gates>);
impl ConnectorCatalogControlFactory for GatedCatalog {
    fn activity_reader(&self) -> Option<Arc<dyn CatalogActivityReader>> {
        self.0.activity_reader()
    }
    fn materialize(
        &self,
        properties: NormalizedCatalogProperties,
        context: MaterializationContext,
    ) -> Pin<
        Box<
            dyn Future<Output = Result<ConnectorControlRoleBinding, ConnectorMaterializationError>>
                + Send
                + 'static,
        >,
    > {
        let binding = self.0.materialize(properties, context);
        let gates = self.1.clone();
        Box::pin(async move { Ok(gated(binding.await?, gates)) })
    }
}

/// The original table facts of one request. No attempt starts in these tests.
struct PlanningAccess(ConnectorReadRequestControl);
impl ConnectorReadAttemptAccessSealer for PlanningAccess {
    fn seal(
        &self,
        _: &ConnectorReadTableHandle,
        mint: ConnectorReadAttemptAccessMint,
    ) -> Result<ConnectorReadAttemptAccessSource, ConnectorError> {
        Ok(mint.seal(Arc::new(NoAttempt)))
    }
    fn observe_delete_target(
        &self,
        original: &ConnectorReadOriginalTableObservation,
        reference: Option<&str>,
    ) -> Result<Option<ConnectorDeleteTargetFacts>, ConnectorError> {
        self.0.observe_delete_target_on_ref(original, reference)
    }
    fn seal_delete_condition<'a>(
        &'a self,
        frozen: &'a ConnectorReadTableHandle,
    ) -> futures::future::BoxFuture<'a, Result<ConnectorDeleteConditionOutcome, ConnectorError>>
    {
        Box::pin(self.0.seal_delete_condition(frozen))
    }
    fn rewritten_target_fact(
        &self,
        frozen: &ConnectorReadTableHandle,
    ) -> Result<ConnectorProcessLocalPayload, ConnectorError> {
        self.0.rewritten_target_fact(frozen)
    }
}
struct NoAttempt;
impl ConnectorReadAttemptAccessReacquirer for NoAttempt {
    fn for_attempt<'a>(
        &'a self,
        _: &'a ConnectorAttemptContext,
    ) -> futures::future::BoxFuture<'a, Result<ConnectorReadAttemptRuntime, ConnectorError>> {
        unreachable!("no attempt starts")
    }
}

/// Queries plan with the metadata of one request, so the gate belongs here.
struct GatedRequests(Arc<dyn ConnectorReadRequestControlFactory>, Arc<Gates>);
impl ConnectorReadRequestControlFactory for GatedRequests {
    fn planning_io_geometry(
        &self,
    ) -> Result<ConnectorMetadataMaintenanceIoGeometry, ConnectorError> {
        self.0.planning_io_geometry()
    }
    fn visit_planning_dependencies(
        &self,
        visit: &mut dyn FnMut(
            &novarocks_resource_api::SharedDependency,
        ) -> Result<(), ConnectorError>,
    ) -> Result<(), ConnectorError> {
        self.0.visit_planning_dependencies(visit)
    }
    fn for_planning(
        &self,
        request: &ConnectorPlanningContext,
    ) -> Result<ConnectorReadRequestControl, ConnectorError> {
        let control = self.0.for_planning(request)?;
        Ok(
            ConnectorReadRequestControl::connector_reacquire_attempt_access(
                Arc::new(GatedMetadata(control.metadata(), self.1.clone())),
                control.splits(),
                Arc::new(PlanningAccess(control)),
            ),
        )
    }
}

/// Document reads of the wrapped binding, which the write guard consults.
struct OriginalDocuments(Arc<ConnectorControlBinding>);
impl OriginalDocuments {
    fn storage(&self) -> Result<ConnectorDocumentStorage, ConnectorError> {
        ConnectorControlPlanningPin::new(self.0.clone(), || {}).derive_document_storage_lease()
    }
}
impl ConnectorDocumentStorageObservation for OriginalDocuments {
    fn descriptor(&self) -> &CatalogConnectorBinding {
        self.0.descriptor()
    }
    fn incarnation(&self) -> LocalConnectorBindingEpoch {
        self.0.incarnation()
    }
    fn observe_keyed_documents(
        &self,
        request: KeyedDocumentObservationRequest,
    ) -> Result<KeyedDocumentView, KeyedDocumentReadError> {
        self.storage()?.observe_keyed_documents(request)
    }
    fn observe_keyed_documents_async(
        &self,
        request: KeyedDocumentObservationRequest,
    ) -> Pin<Box<dyn Future<Output = Result<KeyedDocumentView, KeyedDocumentReadError>> + Send + '_>>
    {
        Box::pin(async move { self.storage()?.observe_keyed_documents_async(request).await })
    }
    fn project_keyed_documents_from_observed(
        &self,
        request: &KeyedDocumentDefinitionRequest,
        table: &ConnectorTableMetadata,
    ) -> Result<KeyedDocumentView, KeyedDocumentReadError> {
        self.storage()?
            .project_keyed_documents_from_observed(table, request.context.clone())
    }
    fn observe_full_keyed_documents(
        &self,
        _: KeyedDocumentObservationRequest,
    ) -> Result<FullKeyedDocumentView, KeyedDocumentReadError> {
        unreachable!("a write guard reads no complete document history")
    }
    fn decode_keyed_slot_change_evidence(
        &self,
        _: KeyedDocumentObservationRequest,
        _: ExternalMutationEvidence,
    ) -> Result<UnknownCommitEvidence, ConnectorError> {
        unreachable!("no document commit is sent")
    }
    fn resolve_keyed_commit(
        &self,
        _: KeyedDocumentObservationRequest,
        _: UnknownCommitEvidence,
    ) -> Result<CommitConclusion, ConnectorError> {
        unreachable!("no document commit is sent")
    }
    fn discover_documents(
        &self,
        _: ConnectorDocumentDiscoveryRequest,
    ) -> Result<ConnectorDocumentDiscoveryPage, ConnectorError> {
        unreachable!("a write guard names its table")
    }
}

fn gated(binding: ConnectorControlRoleBinding, gates: Arc<Gates>) -> ConnectorControlRoleBinding {
    let (access, properties, control, read, write) = binding.into_parts();
    let gated = ConnectorControlBinding::try_new_with_all_maintenance_capabilities_cleanup_and_staged_create(
        control.descriptor().clone(),
        control.incarnation(),
        control.control_runtime_id(),
        control.metadata().clone(),
        control.planning().clone(),
        control.execution_distribution().clone(),
        control.mutation().cloned(),
        control.data_mutation().cloned(),
        control.metadata_maintenance().cloned(),
        control.distributed_rewrite().cloned(),
        control.cleanup_maintenance().cloned(),
        control.staged_create().cloned(),
        control.write().cloned(),
        control.statistics().map(|statistics| {
            Arc::new(GatedStatistics(statistics.clone(), gates.clone()))
                as Arc<dyn ConnectorStatistics>
        }),
    )
    .unwrap()
    .with_catalog_properties(control.catalog_properties().unwrap().clone())
    .unwrap()
    .try_with_view_metadata(control.view_metadata().cloned())
    .and_then(|binding| {
        binding.try_with_document_storage(Some(ConnectorDocumentStorageBinding::try_new(
            control.descriptor().clone(),
            control.incarnation(),
            Some(Arc::new(OriginalDocuments(control.clone()))),
            None,
        )?))
    })
    .unwrap();
    let read = read.unwrap();
    let read = ConnectorControlReadBinding::new(
        read.metadata(),
        read.splits(),
        Some(Arc::new(GatedRequests(
            read.request_factory().unwrap(),
            gates,
        ))),
        read.encoder(),
    );
    ConnectorControlRoleBinding::try_new(access, properties, Arc::new(gated), Some(read), write)
        .unwrap()
}

struct Lake<'a> {
    service: &'a CoordinatorQueryService,
    workload: &'a novarocks_query::cancellation::deadlines::StatementService,
    host: &'a ConnectorControlHost,
    gates: Arc<Gates>,
    policy: Arc<TestPolicy>,
    workers: Arc<novarocks_query::statement_workers::testkit::TestWorkerTopology>,
    catalog: RestTestCatalog,
    /// How long the catalog takes to answer a table load.
    load_delay: Arc<Mutex<Duration>>,
}
impl Lake<'_> {
    /// Run one statement as its own client query under a planning limit.
    async fn run(&self, limit: &str, sql: &str) -> Outcome {
        self.run_with(&[("query_max_planning_time", limit)], sql)
            .await
    }

    async fn run_with(&self, properties: &[(&str, &str)], sql: &str) -> Outcome {
        self.run_observed(properties, sql, |_| {}).await
    }

    async fn run_observed(
        &self,
        properties: &[(&str, &str)],
        sql: &str,
        registered: impl FnOnce(&novarocks_query::query_control::ClientQueryRegistration),
    ) -> Outcome {
        use novarocks_query::query_control::{
            ClientQueryColumns, ClientQueryConclusion, ClientQueryStart, ClientQueryTime,
        };
        let control = &self.service.query_control();
        let identity = novarocks_query::identity::StatementIdentity::declared("alice").unwrap();
        let id = control.mint_client_query_id();
        let registration = control
            .register_client_query(
                id.clone(),
                identity.clone(),
                Default::default(),
                None,
                ClientQueryTime::now(),
            )
            .unwrap();
        let ClientQueryStart::Claimed(claim) =
            control.claim_client_query(&registration, ClientQueryTime::now())
        else {
            panic!("the only claim is available")
        };
        let session = self
            .service
            .open_coordinator_statement_session(
                StatementSessionRequest::new(
                    id.clone(),
                    identity,
                    novarocks_query::session_value::SessionValue::try_new(
                        None,
                        None,
                        [("query_max_run_time", "1h")]
                            .iter()
                            .chain(properties)
                            .map(|(name, value)| ((*name).into(), (*value).into()))
                            .collect(),
                        None,
                        novarocks_result_types::ClientPresentationFamily::TrinoJson(
                            novarocks_result_types::TrinoJsonFacts::default(),
                        ),
                    )
                    .unwrap(),
                    self.host.access_control(),
                )
                .with_client_query_claim(claim),
            )
            .unwrap();
        registered(&registration);
        let result = tokio::time::timeout(Duration::from_secs(60), execute(&session, sql))
            .await
            .unwrap_or_else(|_| panic!("statement did not stop: {sql}"));
        let (rows, _) = control
            .visible_client_queries(
                session.access(),
                Some(&[id.as_str().to_owned()].into()),
                None,
                1,
                ClientQueryColumns::default(),
                ClientQueryTime::now(),
            )
            .await
            .unwrap();
        let references = registration.facts().unwrap().references().cloned();
        session.close();
        control.settle_client_query(
            &registration,
            ClientQueryConclusion::Finished,
            ClientQueryTime::now(),
        );
        self.workload.wait_until_idle().await;
        Outcome {
            result,
            planning: rows[0].planning,
            references,
        }
    }

    fn requests(&self, method: &str, path: &str) -> usize {
        self.catalog
            .requests()
            .iter()
            .filter(|request| request.method == method && request.path().ends_with(path))
            .count()
    }

    async fn setup(&self, statements: &[&str]) {
        for sql in statements {
            self.run("10m", sql).await.result.unwrap();
        }
    }
}

struct Outcome {
    result: Result<(), QueryServiceError>,
    planning: Option<Duration>,
    /// As published by the time the statement returned.
    references: Option<novarocks_sql::compiler::StatementReferences>,
}
impl Outcome {
    #[track_caller]
    fn assert_planning_timeout(&self, limit: &str) {
        let error = self.result.as_ref().unwrap_err();
        assert_eq!(error.kind(), QueryServiceErrorKind::Timeout, "{error:?}");
        assert!(
            error.message().contains(&format!(
                "Query exceeded the maximum planning time limit of {limit}"
            )),
            "{error:?}"
        );
    }
}

async fn with_lake(run: impl AsyncFnOnce(Lake<'_>)) {
    let load_delay = Arc::new(Mutex::new(Duration::ZERO));
    let delay = Arc::clone(&load_delay);
    let catalog = RestTestCatalog::with_interceptor(move |request| {
        if request.path() == "/v1/namespaces/db/views/source_view" {
            return write_cpu::source_view(&request.method);
        }
        if request.method == "GET" && request.path().contains("/tables/") {
            let delay = *delay.lock().unwrap();
            std::thread::sleep(delay);
        }
        None
    });
    let (policy, _) = policy();
    let gates = Arc::new(Gates::default());
    let host = Arc::new(
        ConnectorControlHost::with_role_factories(vec![Arc::new(GatedFactory::new(gates.clone()))])
            .unwrap()
            .with_system_policies(vec![policy.clone()])
            .unwrap(),
    );
    crate::server::with_development_catalogs(host.clone(), async |mut service, workload, _| {
        let workers = novarocks_query::statement_workers::testkit::TestWorkerTopology::new(1);
        service.set_test_topology(workers.clone());
        let lake = Lake {
            service: &service,
            workload: &workload,
            host: &host,
            gates: gates.clone(),
            policy,
            workers,
            catalog,
            load_delay,
        };
        let properties = lake
            .catalog
            .catalog_properties()
            .iter()
            .map(|(name, value)| format!("\"{name}\" = '{value}'"))
            .collect::<Vec<_>>()
            .join(", ");
        lake.setup(&[
            &format!("CREATE CATALOG ice USING iceberg WITH ({properties})"),
            // A namespace location selects a staged transaction for the
            // CTAS cancellation tests, even when SQL supplies no location.
            &format!(
                "CREATE SCHEMA ice.db WITH (location = '{}/db')",
                lake.catalog.warehouse()
            ),
        ])
        .await;
        // The no-worker and planning checks require no current snapshot,
        // including no metadata POST before the statement being measured.
        for (name, version) in [("source", 2), ("target", 3)] {
            lake.catalog.create_snapshotless_table("db", name, version, serde_json::json!({
                "type": "struct", "schema-id": 0,
                "fields": [{
                    "id": 1, "name": "id", "required": false,
                    "type": {"type": "list", "element-id": 2, "element": "long", "element-required": false}
                }]
            })).await;
        }
        run(lake).await;
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn planning_that_waits_for_the_connector_stops_at_its_limit() {
    // Array columns carry no written statistics, which keeps the Connector's
    // statistics aggregate out of the function catalog of these tests.
    with_lake(async |lake| {
        let metadata = &lake.gates.metadata;
        let statistics = &lake.gates.statistics;
        for (sql, gate) in [
            ("SELECT id FROM ice.db.source", metadata),
            (
                "INSERT INTO ice.db.target SELECT id FROM ice.db.source",
                statistics,
            ),
        ] {
            gate.set(Wait::Forever);
            let outcome = lake.run("2s", sql).await;
            assert_ne!(gate.arrivals(), 0, "{sql}: {:?}", outcome.result);
            outcome.assert_planning_timeout("2.00s");
            assert!(outcome.planning.unwrap() >= Duration::from_secs(2), "{sql}");
            gate.set(Wait::None);
        }
    })
    .await;
}

/// Neither gate is reached, so only a compile checkpoint can stop the work.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn logical_planning_stops_at_a_checkpoint_before_it_asks_the_connector() {
    with_lake(async |lake| {
        for sql in [
            "SELECT id FROM ice.db.source",
            "EXPLAIN (TYPE LOGICAL) SELECT id FROM ice.db.source",
            "INSERT INTO ice.db.target SELECT id FROM ice.db.source",
        ] {
            lake.gates.metadata.set(Wait::None);
            lake.gates.statistics.set(Wait::None);
            lake.run("0s", sql).await.assert_planning_timeout("0.00s");
            assert_eq!(lake.gates.metadata.arrivals(), 0, "{sql}");
            assert_eq!(lake.gates.statistics.arrivals(), 0, "{sql}");
        }
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_limit_and_the_reported_time_cover_planning_but_not_binding() {
    let explain = "EXPLAIN SELECT id FROM ice.db.source";
    with_lake(async |lake| {
        let loads = || lake.requests("GET", "/tables/source");
        let before = loads();
        *lake.load_delay.lock().unwrap() = Duration::from_secs(4);
        let outcome = lake.run("3s", explain).await;
        outcome.result.unwrap();
        assert!(loads() > before, "binding must load the table");
        assert!(outcome.planning.unwrap() < Duration::from_secs(3));

        *lake.load_delay.lock().unwrap() = Duration::ZERO;
        let wait = Duration::from_millis(300);
        lake.gates.metadata.set(Wait::Delay(wait));
        let outcome = lake.run("10m", explain).await;
        outcome.result.unwrap();
        assert!(outcome.planning.unwrap() >= wait);

        // The statement limit is one hour, so the text can only be the
        // planning limit of this statement.
        lake.run("1ms", explain)
            .await
            .assert_planning_timeout("1.00ms");
    })
    .await;
}

/// The staged table exists only in the catalog's create transaction by the
/// time the write is planned.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_ctas_that_expires_while_planning_its_write_publishes_no_table() {
    with_lake(async |lake| {
        lake.gates.metadata.set(Wait::Forever);
        let outcome = lake
            .run(
                "2s",
                "CREATE TABLE ice.db.created AS SELECT id FROM ice.db.source",
            )
            .await;
        assert_ne!(lake.gates.metadata.arrivals(), 0, "{:?}", outcome.result);
        outcome.assert_planning_timeout("2.00s");
        // The target was staged before its write was planned, so the limit
        // expired in the second planning segment, and that segment counts.
        assert!(outcome.planning.unwrap() >= Duration::from_secs(2));
        let staged = lake
            .catalog
            .requests()
            .iter()
            .filter(|request| {
                let body = String::from_utf8_lossy(&request.body);
                request.method == "POST"
                    && request.path().ends_with("/tables")
                    && body.contains("\"created\"")
                    && body.contains("\"stage-create\":true")
            })
            .count();
        assert_eq!(staged, 1);
        assert_eq!(lake.requests("POST", "/tables/created"), 0);
        lake.gates.metadata.set(Wait::None);
        let read = lake
            .run("10m", "EXPLAIN SELECT id FROM ice.db.created")
            .await;
        assert!(read.result.is_err());
    })
    .await;
}
