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

use novarocks_connector_types::{
    CatalogConnectorBinding, CatalogName, ConnectorError, ConnectorErrorKind, ConnectorName,
    ConnectorNamespaceIdentity, ConnectorObjectKind, ConnectorScanHandle,
    ConnectorStorageTableIdentifier, ConnectorTableHandle, ConnectorTableIdentity,
    ConnectorViewIdentity, ConnectorViewMetadataValue, LocalConnectorBinding,
    LocalConnectorBindingEpoch, LocalConnectorBindingKey,
};
use std::sync::{Arc, Mutex};

use novarocks_catalog::{CatalogAdmission, CatalogApplicationPort, CatalogRuntimeObservation};
use novarocks_connector_api::connector::*;

use novarocks_catalog::query_catalog::{
    CatalogServiceSource, QueryCatalogService, new_query_catalog_service,
};
use novarocks_catalog::statement::{CatalogDropContext, execute_drop_database_statement};
use novarocks_catalog::test_support::TestConnectorControlRegistry;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum FailurePoint {
    NamespaceExists,
    Namespaces,
    Tables,
    SecondNamespaceTables,
    Views,
    MaterializedViews,
}

pub(crate) fn error_kinds() -> [ConnectorErrorKind; 3] {
    [
        ConnectorErrorKind::DeadlineExceeded,
        ConnectorErrorKind::Cancelled,
        ConnectorErrorKind::ResourceExhausted,
    ]
}

#[derive(Default)]
pub(crate) struct ListingMetadataGate {
    started: std::sync::atomic::AtomicBool,
    ready: tokio::sync::Notify,
    released: Mutex<bool>,
    changed: std::sync::Condvar,
}
impl ListingMetadataGate {
    fn run(&self) {
        self.started
            .store(true, std::sync::atomic::Ordering::Release);
        self.ready.notify_waiters();
        let mut released = self.released.lock().unwrap();
        while !*released {
            released = self.changed.wait(released).unwrap();
        }
    }
    pub(crate) async fn wait_started(&self) {
        let ready = self.ready.notified();
        tokio::pin!(ready);
        ready.as_mut().enable();
        if !self.started.load(std::sync::atomic::Ordering::Acquire) {
            ready.await;
        }
    }
    pub(crate) fn release(&self) {
        *self.released.lock().unwrap() = true;
        self.changed.notify_all();
    }
}

pub(crate) struct ListingFixture {
    pub(crate) registry: Arc<TestConnectorControlRegistry>,
    pub(crate) catalog_service: Arc<QueryCatalogService>,
    connector: Arc<ListingConnector>,
}

impl ListingFixture {
    pub(crate) fn new(failure: FailurePoint, kind: ConnectorErrorKind) -> Self {
        let connector = Arc::new(ListingConnector {
            descriptor: CatalogConnectorBinding {
                connector_name: ConnectorName::parse("paimon").unwrap(),
                catalog_name: CatalogName::parse("catalog").unwrap(),
            },
            incarnation: novarocks_connector_types::testkit::local_connector_binding_epoch(),
            failure,
            kind,
            calls: Arc::new(Mutex::new(Vec::new())),
            metadata_in_views: std::sync::atomic::AtomicBool::new(false),
            metadata_gate: Mutex::new(None),
            held_view: Mutex::new(None),
            stop_in_view_poll: Mutex::new(None),
            table_observation: Mutex::new(None),
        });
        let binding = ConnectorControlBinding::try_new(
            connector.descriptor.clone(),
            connector.incarnation,
            novarocks_connector_types::testkit::connector_control_runtime_id(),
            connector.clone(),
            connector.clone(),
            connector.clone(),
            Some(connector.clone()),
        )
        .unwrap()
        .try_with_view_metadata(Some(connector.clone()))
        .unwrap();
        let registry = Arc::new(TestConnectorControlRegistry::default());
        registry.register(binding).unwrap();
        Self {
            registry,
            catalog_service: Arc::new(new_query_catalog_service()),
            connector,
        }
    }

    pub(crate) fn stop_inside_view_poll(
        &self,
        original: novarocks_query::cancellation::deadlines::StatementContext,
    ) {
        *self.connector.stop_in_view_poll.lock().unwrap() = Some(original);
    }

    pub(crate) fn hold_metadata_cpu(&self, gate: Arc<ListingMetadataGate>) {
        *self.connector.metadata_gate.lock().unwrap() = Some(gate);
        self.form_metadata_in_views();
    }
    pub(crate) fn form_metadata_in_views(&self) {
        self.connector
            .metadata_in_views
            .store(true, std::sync::atomic::Ordering::Release);
    }

    pub(crate) fn hold_views(&self, gate: Arc<tokio::sync::Notify>) {
        *self.connector.held_view.lock().unwrap() = Some(gate);
    }

    pub(crate) fn set_table_observation(&self, result: Result<DiscoveredRelation, ConnectorError>) {
        *self.connector.table_observation.lock().unwrap() = Some(result);
    }

    pub(crate) fn expected_error(&self) -> String {
        self.connector.error().to_string()
    }

    pub(crate) fn calls(&self) -> Vec<String> {
        self.connector.calls.lock().unwrap().clone()
    }
}

impl CatalogApplicationPort for ListingFixture {
    fn admit_catalog(&self, catalog_name: &CatalogName) -> CatalogAdmission {
        assert_eq!(catalog_name, &self.connector.descriptor.catalog_name);
        CatalogAdmission::Ready(CatalogRuntimeObservation {
            source_entry_id: uuid::Uuid::nil(),
            catalog_name: catalog_name.clone(),
            connector_name: self.connector.descriptor.connector_name.clone(),
            generation: 1,
        })
    }
}

impl novarocks_catalog::resolver::CatalogAdmission for ListingFixture {
    fn catalog_application(&self) -> Option<&dyn CatalogApplicationPort> {
        Some(self)
    }
}

impl CatalogServiceSource for ListingFixture {
    fn catalog_service(&self) -> &Arc<QueryCatalogService> {
        &self.catalog_service
    }
}

impl CatalogDropContext for ListingFixture {
    fn table_protection(&self) -> &dyn novarocks_catalog::protection::TableProtection {
        panic!("no table mutation in this fixture")
    }
    fn connector_control(&self) -> &dyn ConnectorControlRegistry {
        self.registry.as_ref()
    }
}

struct ListingConnector {
    descriptor: CatalogConnectorBinding,
    incarnation: LocalConnectorBindingEpoch,
    failure: FailurePoint,
    kind: ConnectorErrorKind,
    calls: Arc<Mutex<Vec<String>>>,
    metadata_in_views: std::sync::atomic::AtomicBool,
    metadata_gate: Mutex<Option<Arc<ListingMetadataGate>>>,
    held_view: Mutex<Option<Arc<tokio::sync::Notify>>>,
    stop_in_view_poll: Mutex<Option<novarocks_query::cancellation::deadlines::StatementContext>>,
    table_observation: Mutex<Option<Result<DiscoveredRelation, ConnectorError>>>,
}

impl ListingConnector {
    fn error(&self) -> ConnectorError {
        ConnectorError::new(
            self.kind,
            format!("injected {:?} listing failure", self.failure),
        )
    }

    fn call(&self, name: impl Into<String>) {
        self.calls.lock().unwrap().push(name.into());
    }
}

impl ConnectorMetadata for ListingConnector {
    fn connector_metadata_cpu_author(
        &self,
    ) -> Option<(LocalConnectorBindingKey, std::any::TypeId)> {
        Some((
            LocalConnectorBindingKey {
                catalog_name: self.descriptor.catalog_name.clone(),
                incarnation: self.incarnation,
            },
            std::any::TypeId::of::<Self>(),
        ))
    }
    fn catalog_name(&self) -> &CatalogName {
        &self.descriptor.catalog_name
    }

    fn namespace_exists(&self, _: ConnectorNamespaceRequest) -> Result<bool, ConnectorError> {
        self.call("namespace_exists");
        if self.failure == FailurePoint::NamespaceExists {
            Err(self.error())
        } else {
            Ok(true)
        }
    }

    fn list_namespaces(
        &self,
        request: ConnectorListNamespacesRequest,
    ) -> Result<Vec<ConnectorNamespaceIdentity>, ConnectorError> {
        self.call("namespaces");
        if self.failure == FailurePoint::Namespaces {
            return Err(self.error());
        }
        Ok(["a", "b"]
            .into_iter()
            .map(|namespace| ConnectorNamespaceIdentity {
                catalog_name: request.catalog_name.clone(),
                namespace: Arc::from(namespace),
            })
            .collect())
    }

    fn list_namespaces_async(
        &self,
        request: ConnectorListNamespacesRequest,
    ) -> futures::future::BoxFuture<'_, Result<Vec<ConnectorNamespaceIdentity>, ConnectorError>>
    {
        Box::pin(async move { self.list_namespaces(request) })
    }

    fn list_tables(
        &self,
        request: ConnectorListTablesRequest,
    ) -> Result<Vec<ConnectorTableIdentity>, ConnectorError> {
        self.call(format!("tables:{}", request.namespace.namespace));
        if self.failure == FailurePoint::Tables
            || (self.failure == FailurePoint::SecondNamespaceTables
                && request.namespace.namespace.as_ref() == "b")
        {
            return Err(self.error());
        }
        Ok(vec![ConnectorTableIdentity {
            catalog_name: request.namespace.catalog_name,
            namespace: request.namespace.namespace,
            table: Arc::from("existing_table"),
        }])
    }

    fn list_tables_async(
        &self,
        request: ConnectorListTablesRequest,
    ) -> futures::future::BoxFuture<'_, Result<Vec<ConnectorTableIdentity>, ConnectorError>> {
        Box::pin(async move { self.list_tables(request) })
    }

    fn table_exists(&self, _: ConnectorTableRequest) -> Result<bool, ConnectorError> {
        unreachable!("listing must not resolve a table")
    }

    fn discover_table_async(
        &self,
        request: ConnectorTableRequest,
        projection: DiscoveryProjection,
        _: Arc<dyn ConnectorMetadataCpuPort>,
    ) -> futures::future::BoxFuture<'_, Result<DiscoveredRelation, ConnectorError>> {
        Box::pin(async move {
            self.call(format!("columns:{}", request.table.table));
            assert!(projection.columns.is_some());
            self.table_observation
                .lock()
                .unwrap()
                .take()
                .expect("table observation")
        })
    }

    fn load_table(
        &self,
        _: ConnectorTableRequest,
        _creation: &mut novarocks_connector_api::connector::read_stack::ConnectorReadSchemaCreation<
            '_,
        >,
    ) -> Result<
        ConnectorTableMetadata,
        novarocks_connector_types::PureConnectorCompileError<ConnectorError>,
    > {
        unreachable!("listing must not load a table")
    }
}

// The same closed fixture author can execute one finite metadata phase.
// Ordinary fault tests refuse before that phase; explicit CPU tests use
// the actual qualified factory/packet/worker and its physical footer.
impl ConnectorMetadataCpuSource for ListingConnector {
    fn descriptor(&self) -> &CatalogConnectorBinding {
        &self.descriptor
    }
    fn incarnation(&self) -> LocalConnectorBindingEpoch {
        self.incarnation
    }
    fn run_metadata(&self) {
        let gate = self.metadata_gate.lock().unwrap().clone();
        if let Some(gate) = gate {
            self.call("metadata-start");
            gate.run();
        }
        self.call("metadata-cpu");
    }
}

impl ConnectorViewMetadata for ListingConnector {
    fn classify_view(
        &self,
        _: ConnectorViewRequest,
    ) -> Result<Option<ConnectorObjectKind>, ConnectorError> {
        unreachable!("the FORCE preflight must fail before a successful view classification")
    }

    fn list_classified_views(
        &self,
        request: ConnectorListViewsRequest,
    ) -> Result<Vec<(ConnectorViewIdentity, ConnectorObjectKind)>, ConnectorError> {
        if self.failure == FailurePoint::MaterializedViews {
            self.call("classified-views");
            return Ok(["mv_z", "mv_a"]
                .into_iter()
                .map(|name| {
                    (
                        ConnectorViewIdentity {
                            catalog_name: self.descriptor.catalog_name.clone(),
                            namespace: request.namespace.namespace.clone(),
                            view: name.into(),
                        },
                        ConnectorObjectKind::MaterializedView {
                            storage_table: ConnectorStorageTableIdentifier {
                                namespace: vec!["db".into()].into(),
                                name: format!("{name}_storage").into(),
                                catalog: None,
                            },
                        },
                    )
                })
                .collect());
        }
        self.list_views(request).map(|views| {
            views
                .into_iter()
                .map(|view| (view, ConnectorObjectKind::View))
                .collect()
        })
    }

    fn descriptor(&self) -> &CatalogConnectorBinding {
        &self.descriptor
    }

    fn incarnation(&self) -> LocalConnectorBindingEpoch {
        self.incarnation
    }

    fn list_views(
        &self,
        _: ConnectorListViewsRequest,
    ) -> Result<Vec<ConnectorViewIdentity>, ConnectorError> {
        self.call("views");
        if self.failure == FailurePoint::Views {
            Err(self.error())
        } else {
            unreachable!("the FORCE preflight must fail before a successful view listing")
        }
    }

    fn list_views_async(
        &self,
        request: ConnectorListViewsRequest,
        cpu: Arc<dyn ConnectorMetadataCpuPort>,
    ) -> futures::future::BoxFuture<'_, Result<Vec<ConnectorViewIdentity>, ConnectorError>> {
        Box::pin(async move {
            let gate = self.held_view.lock().unwrap().clone();
            if let Some(gate) = gate {
                self.call("views-start");
                gate.notified().await;
            }
            let stop = self.stop_in_view_poll.lock().unwrap().take();
            if let Some(original) = stop {
                original.cancel(novarocks_query_admission::CancellationReason::DeadlineExceeded);
            }
            if self
                .metadata_in_views
                .load(std::sync::atomic::Ordering::Acquire)
            {
                let original = Arc::new(Self {
                    descriptor: self.descriptor.clone(),
                    incarnation: self.incarnation,
                    failure: self.failure,
                    kind: self.kind,
                    calls: self.calls.clone(),
                    held_view: Mutex::new(None),
                    stop_in_view_poll: Mutex::new(None),
                    metadata_in_views: std::sync::atomic::AtomicBool::new(false),
                    metadata_gate: Mutex::new(self.metadata_gate.lock().unwrap().clone()),
                    table_observation: Mutex::new(None),
                });
                let mut input = Some(ConnectorMetadataCpuInput(original));
                cpu.submit_metadata_in(&mut input)?;
                assert!(
                    input.is_none(),
                    "same closed metadata input transferred once"
                );
                self.call("metadata-submit");
                let held = self.metadata_gate.lock().unwrap().clone();
                if let Some(held) = held {
                    // Deliberately return the original error after the
                    // SAME actual worker started, before its footer. The
                    // outer Action must retain and close this exact port.
                    tokio::select! {
                        _ = held.wait_started() => {},
                        result = std::future::poll_fn(|cx| cpu.poll_finished(cx)) => result?,
                    }
                } else {
                    std::future::poll_fn(|cx| cpu.poll_finished(cx)).await?;
                }
            }
            self.list_views(request)
        })
    }

    fn view_exists(&self, _: ConnectorViewRequest) -> Result<bool, ConnectorError> {
        unreachable!("listing must not resolve a view")
    }

    fn load_view(
        &self,
        _: ConnectorViewRequest,
        _: &mut novarocks_connector_api::connector::read_stack::ConnectorReadSchemaCreation<'_>,
    ) -> Result<
        ConnectorViewMetadataValue,
        novarocks_connector_types::PureConnectorCompileError<ConnectorError>,
    > {
        unreachable!("listing must not load a view")
    }
}

impl ConnectorScanPlanning for ListingConnector {
    fn catalog_name(&self) -> &CatalogName {
        &self.descriptor.catalog_name
    }

    fn begin_scan(
        &self,
        _: &ConnectorTableHandle,
        _: ConnectorBeginScanRequest,
    ) -> Result<ConnectorScan, ConnectorError> {
        unreachable!("listing must not begin a scan")
    }

    fn plan_splits(
        &self,
        _: &ConnectorScanHandle,
        _: ConnectorSplitPlanningRequest,
    ) -> Result<ConnectorSplitPlanningResult, ConnectorError> {
        unreachable!("listing must not plan splits")
    }
}

impl ConnectorExecutionDistribution for ListingConnector {
    fn declaration(
        &self,
        _: &ConnectorRequestContext,
    ) -> Result<LocalConnectorBinding, ConnectorError> {
        unreachable!("listing must not distribute a connector")
    }
}

impl ConnectorCatalogMutation for ListingConnector {
    fn descriptor(&self) -> &CatalogConnectorBinding {
        &self.descriptor
    }

    fn incarnation(&self) -> LocalConnectorBindingEpoch {
        self.incarnation
    }

    fn admit(&self, request: &ConnectorCatalogMutationRequest) -> Result<(), ConnectorError> {
        request.context.check_active()?;
        assert!(
            matches!(&request.operation, ConnectorCatalogMutationOperation::DropNamespace { namespace, .. }
                    if namespace.catalog_name == self.descriptor.catalog_name && namespace.namespace.as_ref() == "db")
        );
        self.call("admit");
        Ok(())
    }

    fn execute(
        &self,
        _: ConnectorCatalogMutationRequest,
    ) -> Result<ExternalMutationOutcome<ConnectorCatalogMutationReceipt>, ConnectorError> {
        self.call("mutation");
        Err(ConnectorError::new(
            ConnectorErrorKind::Internal,
            "unexpected destructive mutation",
        ))
    }

    fn reconcile(
        &self,
        _: ConnectorCatalogMutationReconcileRequest,
    ) -> Result<ExternalMutationOutcome<ConnectorCatalogMutationReceipt>, ConnectorError> {
        unreachable!("listing must not reconcile a mutation")
    }
}

#[test]
fn drop_database_force_lists_materialized_views_before_any_mutation() {
    let fixture = ListingFixture::new(
        FailurePoint::MaterializedViews,
        ConnectorErrorKind::Internal,
    );
    let error = execute_drop_database_statement(
        &fixture,
        &novarocks_sql::semantic::ObjectName {
            parts: vec!["catalog".into(), "db".into()],
        },
        None,
        false,
        true,
        &novarocks_catalog::test_support::test_request_context(),
    )
    .unwrap_err();
    assert_eq!(
        error.to_string(),
        "Cannot drop schema catalog.db with CASCADE: materialized views exist: mv_a, mv_z"
    );
    assert_eq!(
        fixture.calls(),
        ["admit", "namespace_exists", "tables:db", "classified-views"]
    );
}

#[test]
fn drop_database_force_listing_errors_precede_every_destructive_mutation() {
    for kind in error_kinds() {
        for (point, calls) in [
            (
                FailurePoint::NamespaceExists,
                vec!["admit", "namespace_exists"],
            ),
            (
                FailurePoint::Tables,
                vec!["admit", "namespace_exists", "tables:db"],
            ),
            (
                FailurePoint::Views,
                vec!["admit", "namespace_exists", "tables:db", "views"],
            ),
        ] {
            let fixture = ListingFixture::new(point, kind);
            let result = execute_drop_database_statement(
                &fixture,
                &novarocks_sql::semantic::ObjectName {
                    parts: vec!["catalog".into(), "db".into()],
                },
                None,
                false,
                true,
                &novarocks_catalog::test_support::test_request_context(),
            );
            assert_eq!(
                result.err().map(|error| error.to_string()),
                Some(fixture.expected_error()),
                "{point:?}, {kind:?}"
            );
            assert_eq!(
                fixture.calls(),
                calls,
                "no child or namespace deletion may precede completed listings"
            );
        }
    }
}
