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
use crate::connector::schema_creation::CoordinatorSchemaLoad;
use novarocks_connector_api::connector::read_stack::ConnectorReadSchemaCreation;
use novarocks_connector_types::ConnectorObjectKind;
use novarocks_connector_types::PureConnectorCompileError;
use novarocks_connector_types::{
    CatalogConnectorBinding, ConnectorControlRuntimeId, ConnectorCurrentView,
    ConnectorExactSemanticRevision, ConnectorName, ConnectorReadNamedReference,
    ConnectorReadReferenceFacts, ConnectorReadReferenceKind, ConnectorStorageTableIdentifier,
    ConnectorTableDefinitionFacts, ConnectorTableHandle, ConnectorTableObjectId,
    ConnectorTablePlanningFacts, ConnectorViewColumn, ConnectorViewDefinition,
    ConnectorViewDialect, ConnectorViewIdentity, ConnectorViewMetadataValue,
    LocalConnectorBindingEpoch, LocalConnectorBindingKey,
};
use novarocks_scalar_types::FunctionValueType;
use std::collections::HashMap;
use std::sync::{
    Mutex,
    atomic::{AtomicBool, AtomicUsize, Ordering},
};

#[derive(Default)]
struct Counts {
    acquired: AtomicUsize,
    table_load: AtomicUsize,
    table_prepare: AtomicUsize,
    public_mv: Mutex<Option<ConnectorCurrentView>>,
    completions: AtomicUsize,
    source_prepare: AtomicUsize,
    table_create: AtomicUsize,
    view_load: AtomicUsize,
    expose_current_view: AtomicBool,
    current_view: AtomicUsize,
    view_prepare: AtomicUsize,
    view_create: AtomicUsize,
    reference: AtomicUsize,
    resolutions: Mutex<Vec<ConnectorTableResolution>>,
    table_requests: Mutex<Vec<ConnectorTableIdentity>>,
    events: Mutex<Vec<&'static str>>,
    namespace_result: Mutex<Option<Result<bool, ConnectorError>>>,
    ordinary_view: Option<(&'static str, &'static str)>,
}
struct ObservedMetadata {
    owner: CatalogName,
    connector: ConnectorName,
    epoch: LocalConnectorBindingEpoch,
    error: Option<ConnectorError>,
    counts: Arc<Counts>,
}
impl ObservedMetadata {
    fn check_table(&self, request: &ConnectorTableRequest) -> Result<(), ConnectorError> {
        if self
            .counts
            .ordinary_view
            .is_some_and(|(name, _)| request.table.table.as_ref() == name)
        {
            return Err(absent());
        }
        if let Some(error) = &self.error {
            return Err(error.clone());
        }
        Ok(())
    }

    fn create(
        &self,
        request: ConnectorTableRequest,
        full: bool,
        creation: &mut ConnectorReadSchemaCreation<'_>,
    ) -> Result<ConnectorTableMetadata, PureConnectorCompileError<ConnectorError>> {
        let data_type = match request.resolution {
            ConnectorTableResolution::HistoricalSnapshot(10) => arrow::datatypes::DataType::Int32,
            _ => arrow::datatypes::DataType::Int64,
        };
        let mut fields = vec![arrow::datatypes::Field::new("x", data_type.clone(), false)];
        let mut values = vec![FunctionValueType::new(data_type, false)];
        if full {
            let added = arrow::datatypes::DataType::Int64;
            fields.push(arrow::datatypes::Field::new("added", added.clone(), true));
            values.push(FunctionValueType::new(added, true));
        }
        let observation = crate::connector::schema_creation::declared_test_metadata_with_creation(
            ConnectorTableMetadataHeader {
                identity: request.table,
                planning_facts: ConnectorTablePlanningFacts::empty(),
                definition_facts: ConnectorTableDefinitionFacts::empty(),
                version: None,
                statistics_data_version: None,
                table: ConnectorTableHandle::try_new(
                    self.owner.clone(),
                    bytes::Bytes::from_static(b"same observed table"),
                )?,
            },
            Arc::new(arrow::datatypes::Schema::new(fields)),
            values,
            creation,
        )?;
        if full || self.counts.public_mv.lock().unwrap().is_some() {
            Ok(
                observation.with_source_read_facts(ConnectorProcessLocalPayload::new(
                    LocalConnectorBindingKey {
                        catalog_name: self.owner.clone(),
                        incarnation: self.epoch,
                    },
                    Arc::new(()),
                )),
            )
        } else {
            Ok(observation)
        }
    }
    fn references(
        &self,
        _request: ConnectorReadReferenceFactsRequest,
    ) -> Result<ConnectorReadReferenceFacts, ConnectorError> {
        self.counts.reference.fetch_add(1, Ordering::Relaxed);
        self.counts.events.lock().unwrap().push("reference");
        ConnectorReadReferenceFacts::try_new(
            vec![10, 20],
            vec![],
            vec![ConnectorReadNamedReference {
                name: "backup".into(),
                kind: ConnectorReadReferenceKind::Tag,
                snapshot_id: 10,
            }],
            Some(20),
        )
    }
}
impl ConnectorMetadata for ObservedMetadata {
    fn catalog_name(&self) -> &CatalogName {
        &self.owner
    }
    fn exact_semantic_revision(
        &self,
        table: &ConnectorTableHandle,
        _: ConnectorReadSelector,
    ) -> Result<ConnectorExactSemanticRevision, ConnectorError> {
        ConnectorExactSemanticRevision::try_from_table_object_and_snapshot(
            self.connector.clone(),
            &ConnectorTableObjectId::try_new(table.payload().clone())?,
            Some(20),
        )
    }
    fn namespace_exists(&self, request: ConnectorNamespaceRequest) -> Result<bool, ConnectorError> {
        assert_eq!(request.namespace.catalog_name, self.owner);
        assert_eq!(request.namespace.namespace.as_ref(), "db");
        self.counts.events.lock().unwrap().push("namespace");
        self.counts
            .namespace_result
            .lock()
            .unwrap()
            .clone()
            .expect("no namespace existence probe expected")
    }
    fn namespace_exists_async(
        &self,
        request: ConnectorNamespaceRequest,
    ) -> std::pin::Pin<
        Box<dyn std::future::Future<Output = Result<bool, ConnectorError>> + Send + '_>,
    > {
        Box::pin(async move { self.namespace_exists(request) })
    }
    fn table_exists(&self, _: ConnectorTableRequest) -> Result<bool, ConnectorError> {
        panic!("must use the real table observation")
    }
    fn list_tables(
        &self,
        _: ConnectorListTablesRequest,
    ) -> Result<Vec<ConnectorTableIdentity>, ConnectorError> {
        panic!("no listing")
    }
    fn load_table(
        &self,
        request: ConnectorTableRequest,
        creation: &mut ConnectorReadSchemaCreation<'_>,
    ) -> Result<ConnectorTableMetadata, PureConnectorCompileError<ConnectorError>> {
        self.counts.table_load.fetch_add(1, Ordering::Relaxed);
        self.counts.events.lock().unwrap().push("table");
        self.counts
            .resolutions
            .lock()
            .unwrap()
            .push(request.resolution);
        self.counts
            .table_requests
            .lock()
            .unwrap()
            .push(request.table.clone());
        self.check_table(&request)?;
        self.create(request, false, creation)
    }
    fn prepare_table(&self, request: ConnectorTableRequest) -> ConnectorTablePreparationFuture<'_> {
        Box::pin(async move {
            self.counts.table_prepare.fetch_add(1, Ordering::Relaxed);
            self.counts.events.lock().unwrap().push("table-prepare");
            self.counts
                .resolutions
                .lock()
                .unwrap()
                .push(request.resolution);
            self.counts
                .table_requests
                .lock()
                .unwrap()
                .push(request.table.clone());
            self.check_table(&request)?;
            tokio::task::yield_now().await;
            Ok(ConnectorTablePreparation::new(
                self.owner.clone(),
                (request, false),
            ))
        })
    }
    fn prepare_source_table(
        &self,
        request: ConnectorTableRequest,
    ) -> ConnectorTablePreparationFuture<'_> {
        Box::pin(async move {
            self.counts.source_prepare.fetch_add(1, Ordering::Relaxed);
            self.counts
                .resolutions
                .lock()
                .unwrap()
                .push(request.resolution);
            self.check_table(&request)?;
            Ok(ConnectorTablePreparation::new(
                self.owner.clone(),
                (request, true),
            ))
        })
    }
    fn observed_read_references(
        &self,
        original: &ConnectorTableMetadata,
        context: &ConnectorRequestContext,
    ) -> Result<(ConnectorReadReferenceFacts, bool), ConnectorError> {
        let facts = self.references(ConnectorReadReferenceFactsRequest {
            table: original.identity.clone(),
            context: context.clone(),
        })?;
        let complete = original.source_read_facts().is_some()
            && self.counts.public_mv.lock().unwrap().is_none();
        Ok((facts, complete))
    }
    fn complete_table_observation<'a>(
        &'a self,
        original: &'a ConnectorTableMetadata,
        context: ConnectorRequestContext,
    ) -> ConnectorTablePreparationFuture<'a> {
        self.counts.completions.fetch_add(1, Ordering::Relaxed);
        self.prepare_source_table(ConnectorTableRequest {
            table: original.identity.clone(),
            resolution: ConnectorTableResolution::StrictBaseTable,
            context,
        })
    }
    fn create_observed_snapshot(
        &self,
        original: &ConnectorTableMetadata,
        snapshot: i64,
        context: &ConnectorRequestContext,
        creation: &mut ConnectorReadSchemaCreation<'_>,
    ) -> Result<ConnectorTableMetadata, PureConnectorCompileError<ConnectorError>> {
        self.create(
            ConnectorTableRequest {
                table: original.identity.clone(),
                resolution: ConnectorTableResolution::HistoricalSnapshot(snapshot),
                context: context.clone(),
            },
            false,
            creation,
        )
    }
    fn create_prepared_table(
        &self,
        prepared: ConnectorTablePreparation,
        creation: &mut ConnectorReadSchemaCreation<'_>,
    ) -> Result<ConnectorTableMetadata, PureConnectorCompileError<ConnectorError>> {
        let (request, full) = prepared.into_facts::<(ConnectorTableRequest, bool)>(&self.owner)?;
        self.counts.table_create.fetch_add(1, Ordering::Relaxed);
        self.create(request, full, creation)
    }
    fn read_reference_facts(
        &self,
        request: ConnectorReadReferenceFactsRequest,
    ) -> Result<ConnectorReadReferenceFacts, ConnectorError> {
        self.references(request)
    }
    fn read_reference_facts_async(
        &self,
        request: ConnectorReadReferenceFactsRequest,
    ) -> std::pin::Pin<
        Box<
            dyn std::future::Future<Output = Result<ConnectorReadReferenceFacts, ConnectorError>>
                + Send
                + '_,
        >,
    > {
        Box::pin(async move { self.references(request) })
    }
}
struct ObservedView {
    descriptor: CatalogConnectorBinding,
    epoch: LocalConnectorBindingEpoch,
    counts: Arc<Counts>,
    error: Option<ConnectorError>,
}
impl ObservedView {
    fn create(
        &self,
        request: ConnectorViewRequest,
        version: Arc<str>,
    ) -> Result<ConnectorViewMetadataValue, ConnectorError> {
        ConnectorViewMetadataValue::try_new(
            novarocks_connector_types::ViewExecutionMode::Invoker,
            request.view,
            ConnectorViewDefinition {
                dialect: ConnectorViewDialect::Trino,
                raw_sql: self
                    .counts
                    .ordinary_view
                    .map_or("SELECT 1 AS x", |(_, sql)| sql)
                    .into(),
                default_catalog: Some(self.descriptor.catalog_name.as_str().into()),
                default_namespace: "db".into(),
                columns: vec![ConnectorViewColumn {
                    name: "x".into(),
                    value_type: FunctionValueType::new(arrow::datatypes::DataType::Int64, true),
                }]
                .into(),
            },
            version,
            Some(novarocks_connector_types::ConnectorIcebergViewVersion {
                uuid: [7; 16],
                version_id: 8,
            }),
            None,
            vec![],
        )
    }
}
impl ConnectorViewMetadata for ObservedView {
    fn current_view(
        &self,
        request: ConnectorViewRequest,
    ) -> futures::future::BoxFuture<'_, Result<Option<ConnectorCurrentView>, ConnectorError>> {
        Box::pin(async move {
            if let Some(public) = self.counts.public_mv.lock().unwrap().as_ref() {
                assert_eq!(public.identity, request.view);
                return Ok(Some(public.clone()));
            }
            if !self.counts.expose_current_view.load(Ordering::Relaxed) {
                return Err(ConnectorError::new(
                    ConnectorErrorKind::Unsupported,
                    "test connector exposes ordinary view preparation",
                ));
            }
            self.counts.current_view.fetch_add(1, Ordering::Relaxed);
            let metadata = self.create(request, "observed-v1".into())?;
            Ok(Some(ConnectorCurrentView {
                identity: metadata.identity.clone(),
                version: metadata.iceberg_version.unwrap(),
                version_timestamp_ms: Some(1),
                kind: ConnectorObjectKind::MaterializedView {
                    storage_table: ConnectorStorageTableIdentifier {
                        namespace: Arc::from([Arc::from("db")]),
                        name: "_private_storage".into(),
                        catalog: None,
                    },
                },
                creation_operation: None,
                metadata_location: None,
                storage_catalog_present: false,
                metadata: Ok(metadata),
            }))
        })
    }

    fn classify_view(
        &self,
        _: ConnectorViewRequest,
    ) -> Result<Option<ConnectorObjectKind>, ConnectorError> {
        panic!("no view classification")
    }

    fn list_classified_views(
        &self,
        _: ConnectorListViewsRequest,
    ) -> Result<Vec<(ConnectorViewIdentity, ConnectorObjectKind)>, ConnectorError> {
        panic!("no classified view listing")
    }

    fn descriptor(&self) -> &CatalogConnectorBinding {
        &self.descriptor
    }
    fn incarnation(&self) -> LocalConnectorBindingEpoch {
        self.epoch
    }
    fn view_exists(&self, _: ConnectorViewRequest) -> Result<bool, ConnectorError> {
        panic!("no view existence probe")
    }
    fn list_views(
        &self,
        _: ConnectorListViewsRequest,
    ) -> Result<Vec<ConnectorViewIdentity>, ConnectorError> {
        panic!("no view listing")
    }
    fn load_view(
        &self,
        request: ConnectorViewRequest,
        _: &mut ConnectorReadSchemaCreation<'_>,
    ) -> Result<ConnectorViewMetadataValue, PureConnectorCompileError<ConnectorError>> {
        self.counts.view_load.fetch_add(1, Ordering::Relaxed);
        self.counts.events.lock().unwrap().push("view");
        if let Some(error) = &self.error {
            return Err(error.clone().into());
        }
        Ok(self.create(request, "observed-v1".into())?)
    }
    fn prepare_view(&self, request: ConnectorViewRequest) -> ConnectorViewPreparationFuture<'_> {
        Box::pin(async move {
            self.counts.view_prepare.fetch_add(1, Ordering::Relaxed);
            self.counts.events.lock().unwrap().push("view-prepare");
            if let Some(error) = &self.error {
                return Err(error.clone());
            }
            let facts = (request, Arc::<str>::from("observed-v1"));
            tokio::task::yield_now().await;
            Ok(ConnectorViewPreparation::new(
                &self.descriptor,
                self.epoch,
                facts,
            ))
        })
    }
    fn create_prepared_view(
        &self,
        prepared: ConnectorViewPreparation,
        _: &mut ConnectorReadSchemaCreation<'_>,
    ) -> Result<ConnectorViewMetadataValue, PureConnectorCompileError<ConnectorError>> {
        let (request, version) = prepared
            .into_facts::<(ConnectorViewRequest, Arc<str>)>(&self.descriptor, self.epoch)?;
        self.counts.view_create.fetch_add(1, Ordering::Relaxed);
        Ok(self.create(request, version)?)
    }
}
struct CountedResolver {
    binding: Arc<ConnectorControlBinding>,
    counts: Arc<Counts>,
}
impl ConnectorControlResolver for CountedResolver {
    fn observe_current_binding(
        &self,
        _: &CatalogName,
    ) -> Result<LocalConnectorBindingKey, ConnectorError> {
        panic!("must keep the acquired planning pin")
    }
    fn observe_current_control_runtime(
        &self,
        _: &CatalogName,
    ) -> Result<ConnectorControlRuntimeId, ConnectorError> {
        panic!("must keep the acquired planning pin")
    }
    fn acquire_current(
        &self,
        _: &CatalogName,
    ) -> Result<ConnectorControlPlanningPin, ConnectorError> {
        self.counts.acquired.fetch_add(1, Ordering::Relaxed);
        Ok(ConnectorControlPlanningPin::new(
            self.binding.clone(),
            || {},
        ))
    }
}
fn fixture(
    table_error: Option<ConnectorError>,
    view: Option<Option<ConnectorError>>,
) -> CountedResolver {
    fixture_with_counts(table_error, view, Counts::default())
}

fn fixture_with_counts(
    table_error: Option<ConnectorError>,
    view: Option<Option<ConnectorError>>,
    counts: Counts,
) -> CountedResolver {
    let base =
        crate::connector::scan_model::planned_files_fixture_binding("ice", HashMap::new(), None);
    let counts = Arc::new(counts);
    let metadata = Arc::new(ObservedMetadata {
        owner: base.descriptor().catalog_name.clone(),
        connector: base.descriptor().connector_name.clone(),
        epoch: base.incarnation(),
        error: table_error,
        counts: counts.clone(),
    });
    let capability = view.map(|error| {
        Arc::new(ObservedView {
            descriptor: base.descriptor().clone(),
            epoch: base.incarnation(),
            counts: counts.clone(),
            error,
        }) as Arc<dyn ConnectorViewMetadata>
    });
    let binding = ConnectorControlBinding::try_new(
        base.descriptor().clone(),
        base.incarnation(),
        novarocks_connector_types::testkit::connector_control_runtime_id(),
        metadata,
        base.planning().clone(),
        base.execution_distribution().clone(),
        None,
    )
    .unwrap()
    .with_catalog_properties(base.catalog_properties().unwrap().clone())
    .unwrap()
    .try_with_view_metadata(capability)
    .unwrap();
    CountedResolver {
        binding: Arc::new(binding),
        counts,
    }
}
fn need(sql: &str) -> CatalogRelationNeed {
    need_for_table(sql, "orders")
}

fn need_for_table(sql: &str, table: &str) -> CatalogRelationNeed {
    let query = novarocks_sql_parser::parser::parse_query(sql).unwrap();
    let source = novarocks_sql::compiler::SqlCapturedCatalogPreparation::try_new(
        query.clone(),
        Some("ice"),
        "db",
        novarocks_sql::compiler::SqlCompileControl::unbounded(),
    )
    .unwrap();
    source
        .needs()
        .iter()
        .find(|need| need.relation().table == table)
        .unwrap()
        .clone()
}
fn context() -> ConnectorRequestContext {
    crate::connector::test_request_context()
}
fn absent() -> ConnectorError {
    ConnectorError::new(ConnectorErrorKind::NotFound, "actual absence")
}
fn source_kind(error: CatalogResolutionError) -> ConnectorErrorKind {
    let novarocks_sql::compiler::SqlCompileError::CompilationSource(source) = error.into_compile()
    else {
        panic!("original connector cause")
    };
    source.downcast_ref::<ConnectorError>().unwrap().kind()
}

#[test]
fn one_planning_pin_table_success_does_not_probe_a_view() {
    let resolver = fixture(None, Some(None));
    let ConnectorQueryRelationMaterialization::Table {
        materialization,
        selection,
    } = load_relation(&resolver, context(), &need("SELECT x FROM ice.db.orders")).unwrap()
    else {
        panic!("table")
    };
    assert!(selection.is_none());
    assert_eq!(
        materialization.planning_pin.control_runtime_id(),
        resolver.binding.control_runtime_id()
    );
    assert_eq!(resolver.counts.acquired.load(Ordering::Relaxed), 1);
    assert_eq!(resolver.counts.table_prepare.load(Ordering::Relaxed), 1);
    assert_eq!(resolver.counts.view_prepare.load(Ordering::Relaxed), 0);
}
#[test]
fn only_actual_table_absence_enters_the_same_generation_view_capability() {
    let resolver = fixture(Some(absent()), Some(None));
    let ConnectorQueryRelationMaterialization::View(view) =
        load_relation(&resolver, context(), &need("SELECT x FROM ice.db.orders")).unwrap()
    else {
        panic!("view")
    };
    assert_eq!(view.definition.version.as_ref(), "observed-v1");
    assert_eq!(
        view.definition.origin,
        novarocks_sql::planning::catalog::SqlViewOrigin::Iceberg {
            uuid: [7; 16],
            version_id: 8,
        },
    );
    assert_eq!(
        view.definition.dialect,
        novarocks_sql::planning::catalog::SqlViewDialect::Trino,
    );
    assert_eq!(
        view.planning_pin.control_runtime_id(),
        resolver.binding.control_runtime_id()
    );
    assert_eq!(resolver.counts.acquired.load(Ordering::Relaxed), 1);
    assert_eq!(resolver.counts.table_prepare.load(Ordering::Relaxed), 1);
    assert_eq!(resolver.counts.view_prepare.load(Ordering::Relaxed), 1);
    for kind in [
        ConnectorErrorKind::Unavailable,
        ConnectorErrorKind::Unsupported,
        ConnectorErrorKind::CorruptData,
        ConnectorErrorKind::PermissionDenied,
    ] {
        let resolver = fixture(
            Some(ConnectorError::new(
                kind,
                "unknown table: message must not select absence",
            )),
            Some(None),
        );
        let Err(error) = load_relation(&resolver, context(), &need("SELECT x FROM ice.db.orders"))
        else {
            panic!("hard failure")
        };
        assert_eq!(source_kind(error), kind);
        assert_eq!(resolver.counts.view_prepare.load(Ordering::Relaxed), 0);
    }
    for (exists, expected) in [
        (true, CatalogRelationMissingKind::Table),
        (false, CatalogRelationMissingKind::Schema),
    ] {
        let resolver = fixture(Some(absent()), None);
        *resolver.counts.namespace_result.lock().unwrap() = Some(Ok(exists));
        assert!(matches!(
            load_relation(&resolver, context(), &need("SELECT x FROM ice.db.orders")),
            Err(CatalogResolutionError::Missing { kind, .. }) if kind == expected
        ));
        assert_eq!(resolver.counts.acquired.load(Ordering::Relaxed), 1);
        assert_eq!(
            resolver.counts.events.lock().unwrap().as_slice(),
            &["table-prepare", "namespace"]
        );
    }
    let resolver = fixture(Some(absent()), Some(Some(absent())));
    *resolver.counts.namespace_result.lock().unwrap() = Some(Ok(true));
    assert!(matches!(
        load_relation(&resolver, context(), &need("SELECT x FROM ice.db.orders")),
        Err(CatalogResolutionError::Missing {
            kind: CatalogRelationMissingKind::Table,
            ..
        })
    ));
}

#[tokio::test]
async fn ordinary_missing_relations_probe_namespace_after_table_and_view() {
    use novarocks_failure_types::FailureProjection;
    let request = need("SELECT * FROM ice.db.orders");
    for namespace in [
        Ok(true),
        Ok(false),
        Err(ConnectorError::new(
            ConnectorErrorKind::PermissionDenied,
            "namespace denied",
        )),
        Err(ConnectorError::new(
            ConnectorErrorKind::Unavailable,
            "connector offline",
        )),
        Err(ConnectorError::observed_cancellation("original cancelled")),
        Err(ConnectorError::observed_deadline("original deadline")),
    ] {
        let resolver = fixture(Some(absent()), Some(Some(absent())));
        *resolver.counts.namespace_result.lock().unwrap() = Some(namespace.clone());
        let result = load_relation_async(&resolver, context(), &request).await;
        let Err(error) = result else {
            panic!("no relation was supplied")
        };
        match namespace {
            Ok(exists) => {
                let missing = if exists {
                    CatalogRelationMissingKind::Table
                } else {
                    CatalogRelationMissingKind::Schema
                };
                assert!(
                    matches!(error, CatalogResolutionError::Missing { kind, .. } if kind == missing)
                );
            }
            Err(namespace_error) => {
                let (connector, source) =
                    error.original_connector().expect("typed namespace failure");
                assert_eq!(connector, &namespace_error);
                assert_eq!(source.failure_fact(), namespace_error.failure_fact());
            }
        }
        assert_eq!(resolver.counts.acquired.load(Ordering::Relaxed), 1);
        assert_eq!(
            resolver.counts.events.lock().unwrap().as_slice(),
            &["table-prepare", "view-prepare", "namespace"]
        );
    }
}
#[tokio::test]
async fn async_view_capture_prepares_then_creates_without_a_joining_reload() {
    let resolver = fixture(Some(absent()), Some(None));
    let request = need("SELECT x FROM ice.db.orders");
    let future = load_relation_async(&resolver, context(), &request);
    tokio::pin!(future);
    assert!(futures::poll!(&mut future).is_pending());
    assert_eq!(resolver.counts.view_create.load(Ordering::Relaxed), 0);
    let ConnectorQueryRelationMaterialization::View(view) = future.await.unwrap() else {
        panic!("view")
    };
    assert_eq!(view.definition.version.as_ref(), "observed-v1");
    assert_eq!(resolver.counts.acquired.load(Ordering::Relaxed), 1);
    assert_eq!(resolver.counts.table_prepare.load(Ordering::Relaxed), 1);
    assert_eq!(resolver.counts.table_create.load(Ordering::Relaxed), 0);
    assert_eq!(resolver.counts.view_prepare.load(Ordering::Relaxed), 1);
    assert_eq!(resolver.counts.view_create.load(Ordering::Relaxed), 1);
    assert_eq!(resolver.counts.table_load.load(Ordering::Relaxed), 0);
    assert_eq!(resolver.counts.view_load.load(Ordering::Relaxed), 0);
}
#[tokio::test]
async fn named_and_indexed_reads_share_one_exact_public_view_observation() {
    use crate::catalog_application::query_bindings::QueryTableBindingStore;
    let resolver = fixture(Some(absent()), Some(None));
    resolver
        .counts
        .expose_current_view
        .store(true, Ordering::Relaxed);
    let bindings = QueryTableBindingStore::try_new().unwrap();
    let ConnectorQueryRelationMaterialization::View(named) = load_statement_relation(
        &bindings,
        &resolver,
        context(),
        &need("SELECT x FROM ice.db.orders"),
        false,
        StatementCatalogIo::Async,
    )
    .await
    .unwrap() else {
        panic!("expected original public view")
    };
    let current = named.current.unwrap();
    bindings.seal_catalog_observations().await;
    let indexed =
        load_statement_public_view(&bindings, &named.planning_pin, &current.identity, context())
            .await
            .unwrap()
            .unwrap();
    assert!(Arc::ptr_eq(&current, &indexed.current.unwrap()));
    assert_eq!(resolver.counts.table_prepare.load(Ordering::Relaxed), 1);
    assert_eq!(resolver.counts.current_view.load(Ordering::Relaxed), 1);
    assert_eq!(resolver.counts.view_prepare.load(Ordering::Relaxed), 0);
}

#[tokio::test]
async fn historical_selection_uses_the_same_planning_pin_and_actual_selected_schema() {
    let resolver = fixture(None, Some(None));
    let ConnectorQueryRelationMaterialization::Table {
        materialization,
        selection,
    } = load_relation_async(
        &resolver,
        context(),
        &need("SELECT x FROM ice.db.orders FOR VERSION AS OF 'backup'"),
    )
    .await
    .unwrap()
    else {
        panic!("selected table")
    };
    assert_eq!(selection.unwrap().snapshot_id(), 10);
    assert_eq!(
        materialization.read_selector,
        ConnectorReadSelector::SnapshotId(10)
    );
    assert_eq!(
        materialization.read_schema.field(0).data_type(),
        &arrow::datatypes::DataType::Int32
    );
    assert_eq!(
        materialization.planning_pin.control_runtime_id(),
        resolver.binding.control_runtime_id()
    );
    assert_eq!(*resolver.counts.events.lock().unwrap(), vec!["reference"]);
    assert_eq!(
        *resolver.counts.resolutions.lock().unwrap(),
        vec![ConnectorTableResolution::StrictBaseTable]
    );
    assert_eq!(resolver.counts.acquired.load(Ordering::Relaxed), 1);
    assert_eq!(resolver.counts.table_create.load(Ordering::Relaxed), 1);
    assert_eq!(resolver.counts.view_prepare.load(Ordering::Relaxed), 0);
    assert_eq!(resolver.counts.table_load.load(Ordering::Relaxed), 0);
}
#[tokio::test]
async fn names_for_the_same_object_keep_the_first_observation_through_sealing() {
    use crate::catalog_application::query_bindings::QueryTableBindingStore;

    let resolver = fixture(None, None);
    let bindings = QueryTableBindingStore::try_new().unwrap();
    let load = |sql, table, complete_first| {
        let need = need_for_table(sql, table);
        let bindings = &bindings;
        let resolver = &resolver;
        async move {
            load_statement_relation(
                bindings,
                resolver,
                context(),
                &need,
                complete_first,
                StatementCatalogIo::Async,
            )
            .await
        }
    };
    load("SELECT x FROM ice.db.orders", "orders", true)
        .await
        .unwrap();
    load("SELECT x FROM ice.db.order_alias", "order_alias", false)
        .await
        .unwrap();
    bindings.seal_catalog_observations().await;
    let ConnectorQueryRelationMaterialization::Table {
        materialization, ..
    } = load(
        "SELECT x FROM ice.db.order_alias FOR VERSION AS OF 10",
        "order_alias",
        false,
    )
    .await
    .unwrap()
    else {
        panic!("the observed alias must retain its original table");
    };
    assert_eq!(
        materialization.read_selector,
        ConnectorReadSelector::SnapshotId(10)
    );
    assert_eq!(
        materialization.source_metadata.identity.table.as_ref(),
        "orders"
    );
    assert_eq!(
        materialization.read_schema.field(0).data_type(),
        &arrow::datatypes::DataType::Int32
    );
    assert!(
        load("SELECT x FROM ice.db.unseen", "unseen", false)
            .await
            .is_err()
    );
    assert_eq!(resolver.counts.acquired.load(Ordering::Relaxed), 2);
    assert_eq!(resolver.counts.source_prepare.load(Ordering::Relaxed), 1);
    assert_eq!(resolver.counts.table_prepare.load(Ordering::Relaxed), 1);
}

fn catalog_generation(
    resolver: &CountedResolver,
    generation: u64,
) -> novarocks_catalog::CatalogRuntimeObservation {
    let descriptor = resolver.binding.descriptor();
    novarocks_catalog::CatalogRuntimeObservation {
        source_entry_id: uuid::Uuid::from_u128(1),
        catalog_name: descriptor.catalog_name.clone(),
        connector_name: descriptor.connector_name.clone(),
        generation,
    }
}

#[cfg(novarocks_dev_controls)]
mod development {
    use super::*;
    use crate::catalog_application::drop_reference_tests::DevelopmentCatalogs;
    use crate::catalog_application::drop_reference_tests::create_command;
    use crate::catalog_application::drop_reference_tests::drop_command;
    use crate::catalog_application::query_bindings::QueryTableBindingStore;
    use crate::catalog_application::query_catalog::new_query_catalog_service;
    use crate::catalog_application::query_materializer::CatalogServiceMaterializer;
    use crate::catalog_application::query_materializer::iceberg_table_binding_loader;
    use novarocks_catalog::{
        CatalogAdmission, CatalogApplicationPort, test_support::memory_mutation,
    };
    use novarocks_connector_types::{ConnectorScanHandle, ConnectorScanSelection, ConnectorSplit};
    use novarocks_query::preparation::bindings::QueryScanMaterialization;
    use novarocks_sql::compiler::{
        CatalogRelationOutcome, SqlCapturedCatalogPreparation, SqlCompileControl, SqlCompileError,
    };
    use std::{collections::BTreeSet, num::NonZeroUsize};
    use url::Url;

    // Each generation serves the same table handle. Only its own planning
    // binding knows which warehouse supplies the single BIGINT row.
    struct Warehouse {
        key: LocalConnectorBindingKey,
        file: Url,
    }

    impl ConnectorScanPlanning for Warehouse {
        fn catalog_name(&self) -> &CatalogName {
            &self.key.catalog_name
        }

        fn begin_scan(
            &self,
            table: &ConnectorTableHandle,
            request: ConnectorBeginScanRequest,
        ) -> Result<ConnectorScan, ConnectorError> {
            assert_eq!(table.owner(), &self.key.catalog_name);
            assert_eq!(table.payload().as_ref(), b"same observed table");
            let ConnectorScanSelection::Snapshot(selector) = request.selection;
            ConnectorScan::try_new_snapshot(
                self.key.clone(),
                selector,
                ConnectorScanHandle::try_new(table.owner().clone(), self.file.to_string().into())?,
                Arc::new(arrow::datatypes::Schema::new(vec![
                    arrow::datatypes::Field::new("x", arrow::datatypes::DataType::Int64, false),
                ])),
                vec![],
            )
        }

        fn plan_splits(
            &self,
            scan: &ConnectorScanHandle,
            _: ConnectorSplitPlanningRequest,
        ) -> Result<ConnectorSplitPlanningResult, ConnectorError> {
            ConnectorSplitPlanningResult::try_new(
                vec![ConnectorSplit::try_new(
                    scan.owner().clone(),
                    "db.t",
                    scan.payload().clone(),
                    Some(8),
                )?],
                ConnectorSplitPlanningMetrics {
                    candidate_units_considered: 1,
                    candidate_units_pruned: 0,
                    composite_splits_planned: 1,
                    scan_units_planned: 1,
                },
            )
        }
    }

    fn warehouse_binding(base: ConnectorControlBinding) -> ConnectorControlBinding {
        let properties = base.catalog_properties().unwrap();
        let root = properties
            .execution_properties()
            .iter()
            .find(|property| property.key() == "iceberg.catalog.warehouse")
            .unwrap();
        let file = Url::parse(root.value()).unwrap().join("db/t").unwrap();
        let counts = Arc::new(Counts {
            ordinary_view: Some(("v", "SELECT x FROM lake.db.t")),
            ..Default::default()
        });
        let descriptor = base.descriptor().clone();
        let epoch = base.incarnation();
        ConnectorControlBinding::try_new(
            descriptor.clone(),
            epoch,
            base.control_runtime_id(),
            Arc::new(ObservedMetadata {
                owner: descriptor.catalog_name.clone(),
                connector: descriptor.connector_name.clone(),
                epoch,
                error: None,
                counts: counts.clone(),
            }),
            Arc::new(Warehouse {
                key: LocalConnectorBindingKey {
                    catalog_name: descriptor.catalog_name.clone(),
                    incarnation: epoch,
                },
                file,
            }),
            base.execution_distribution().clone(),
            None,
        )
        .unwrap()
        .with_catalog_properties(properties.clone())
        .unwrap()
        .try_with_view_metadata(Some(Arc::new(ObservedView {
            descriptor,
            epoch,
            counts,
            error: None,
        })))
        .unwrap()
    }

    async fn create(fixture: &DevelopmentCatalogs, directory: &tempfile::TempDir, row: i64) {
        std::fs::create_dir(directory.path().join("db")).unwrap();
        std::fs::write(directory.path().join("db/t"), row.to_le_bytes()).unwrap();
        let mut command = create_command("lake");
        let (_, warehouse) = command
            .properties
            .iter_mut()
            .find(|(key, _)| key == "iceberg.catalog.warehouse")
            .unwrap();
        *warehouse = Url::from_directory_path(directory.path())
            .unwrap()
            .to_string();
        let (mutation, publication) = memory_mutation(true);
        fixture
            .application
            .create_catalog_in_memory(command, mutation)
            .await
            .unwrap();
        assert_eq!(publication.committed.load(Ordering::SeqCst), 1);
    }

    fn read_x(input: &QueryScanMaterialization) -> i64 {
        let planning = input.planning_pin.binding().planning();
        let selection = ConnectorScanSelection::Snapshot(input.selector);
        let scan = planning
            .begin_scan(
                &input.table,
                ConnectorBeginScanRequest {
                    projection: vec![0],
                    static_predicates: vec![],
                    selection,
                    purpose: ConnectorReadPurpose::Query,
                    limit: None,
                    batch: ConnectorBatchBudget {
                        max_rows: NonZeroUsize::new(1).unwrap(),
                        max_bytes: NonZeroUsize::new(8).unwrap(),
                    },
                    context: context(),
                },
            )
            .unwrap();
        scan.validate(
            &LocalConnectorBindingKey {
                catalog_name: input.table.owner().clone(),
                incarnation: input.planning_pin.binding().incarnation(),
            },
            selection,
        )
        .unwrap();
        let result = planning
            .plan_splits(
                scan.handle(),
                ConnectorSplitPlanningRequest {
                    target_parallelism: NonZeroUsize::new(1).unwrap(),
                    max_split_bytes: None,
                    context: context(),
                },
            )
            .unwrap();
        let [split] = result.splits.as_slice() else {
            panic!("one table file")
        };
        let file = Url::parse(std::str::from_utf8(split.payload()).unwrap())
            .unwrap()
            .to_file_path()
            .unwrap();
        i64::from_le_bytes(std::fs::read(file).unwrap().try_into().unwrap())
    }

    fn preparation(sql: &str) -> SqlCapturedCatalogPreparation {
        SqlCapturedCatalogPreparation::try_new(
            novarocks_sql_parser::parser::parse_query(sql).unwrap(),
            Some("lake"),
            "db",
            SqlCompileControl::unbounded(),
        )
        .unwrap()
    }

    async fn bind(
        fixture: &DevelopmentCatalogs,
        bindings: &Arc<QueryTableBindingStore>,
        request: SqlCapturedCatalogPreparation,
    ) -> Result<SqlCapturedCatalogPreparation, SqlCompileError> {
        let [need] = request.needs() else {
            panic!("one relation per round")
        };
        let service = new_query_catalog_service();
        let materializer = CatalogServiceMaterializer::new(
            Some("lake"),
            &service,
            bindings.clone(),
            iceberg_table_binding_loader(fixture.control.as_ref(), context()),
        )
        .with_catalog_application(Some(fixture.application.as_ref()));
        let fact = materializer.resolve_relation_fact_async(need).await?;
        match need.relation().table.as_str() {
            "v" => assert!(matches!(fact.outcome(), CatalogRelationOutcome::View(_))),
            "t" => assert!(matches!(
                fact.outcome(),
                CatalogRelationOutcome::Resolved(_)
            )),
            _ => panic!("unexpected relation"),
        }
        request.continue_catalog(vec![fact].into_boxed_slice())
    }

    async fn finish(
        fixture: &DevelopmentCatalogs,
        bindings: &Arc<QueryTableBindingStore>,
        request: SqlCapturedCatalogPreparation,
    ) -> QueryScanMaterialization {
        let completed = bind(fixture, bindings, request).await.unwrap();
        assert!(completed.needs().is_empty());
        completed.capture(&[]).unwrap();
        bindings.seal_catalog_observations().await;
        let captured = bindings.captured_bindings();
        let [(id, _)] = captured.as_slice() else {
            panic!("one base table binding")
        };
        bindings.scan_materialization(*id).unwrap().unwrap()
    }

    #[tokio::test]
    async fn recreate_between_view_and_table_rounds_fails_but_completed_scans_keep_their_warehouse()
    {
        let fixture = DevelopmentCatalogs::with_binding(warehouse_binding);
        let a = tempfile::tempdir().unwrap();
        let b = tempfile::tempdir().unwrap();
        create(&fixture, &a, 1).await;
        let name = CatalogName::parse("lake").unwrap();
        let configuration = || {
            fixture
                .application
                .admit_catalog_configuration(&name)
                .require_ready(&name)
                .unwrap()
        };
        let original = configuration();
        let query = "SELECT x FROM lake.db.v";
        let finished = Arc::new(QueryTableBindingStore::try_new().unwrap());
        let dependency = bind(&fixture, &finished, preparation(query)).await.unwrap();
        let old = finish(&fixture, &finished, dependency).await;
        assert_eq!(
            old.planning_pin.control_runtime_id(),
            original.control_runtime_id
        );
        drop(finished);

        // Suspend this second statement exactly after verification of the
        // view. Its compiler has discovered t but no scan has been bound.
        let interrupted = Arc::new(QueryTableBindingStore::try_new().unwrap());
        let dependency = bind(&fixture, &interrupted, preparation(query))
            .await
            .unwrap();
        assert_eq!(dependency.needs()[0].relation().table, "t");
        assert!(interrupted.captured_bindings().is_empty());
        let (mutation, publication) = memory_mutation(true);
        fixture
            .application
            .drop_catalog_in_memory(drop_command("lake"), mutation)
            .await
            .unwrap();
        assert_eq!(publication.committed.load(Ordering::SeqCst), 1);
        assert_eq!(
            fixture.application.admit_catalog(&name),
            CatalogAdmission::Absent
        );
        create(&fixture, &b, 2).await;
        let successor = configuration();
        assert_ne!(
            original.runtime.source_entry_id,
            successor.runtime.source_entry_id
        );
        assert_ne!(original.runtime.generation, successor.runtime.generation);
        assert_ne!(original.binding_key, successor.binding_key);
        assert_ne!(original.control_runtime_id, successor.control_runtime_id);
        let Err(SqlCompileError::Compilation(reason)) =
            bind(&fixture, &interrupted, dependency).await
        else {
            panic!("the original view must not capture the replacement table")
        };
        assert_eq!(
            reason,
            "catalog generation changed while acquiring its planning pin"
        );
        assert!(interrupted.captured_bindings().is_empty());
        drop(interrupted);

        let fresh = Arc::new(QueryTableBindingStore::try_new().unwrap());
        let new = finish(&fixture, &fresh, preparation("SELECT x FROM lake.db.t")).await;
        assert_eq!(
            new.planning_pin.control_runtime_id(),
            successor.control_runtime_id
        );
        let old_handle = old.planning_pin.binding().catalog_handle().unwrap().clone();
        let new_handle = new.planning_pin.binding().catalog_handle().unwrap().clone();
        assert_ne!(old_handle, new_handle);
        assert_eq!(
            fixture.control.reachable_catalog_handles().unwrap(),
            BTreeSet::from([old_handle, new_handle.clone()])
        );
        assert_eq!(read_x(&new), 2);
        assert_eq!(read_x(&old), 1);
        assert!(fixture.retired.lock().unwrap().is_empty());
        drop(old);
        assert_eq!(
            *fixture.retired.lock().unwrap(),
            [original.control_runtime_id]
        );
        assert_eq!(
            fixture.control.reachable_catalog_handles().unwrap(),
            BTreeSet::from([new_handle])
        );
    }
}

#[tokio::test]
async fn view_dependency_must_bind_the_same_catalog_across_materializer_rounds() {
    use crate::catalog_application::{
        query_bindings::QueryTableBindingStore,
        query_materializer::{
            CatalogServiceMaterializer, catalog_admissions, iceberg_table_binding_loader,
        },
    };
    use novarocks_catalog::{CatalogAdmission, CatalogApplicationError, CatalogRuntimeObservation};
    use novarocks_sql::compiler::{
        CatalogRelationOutcome, SqlCapturedCatalogPreparation, SqlCompileControl, SqlCompileError,
    };

    let service = crate::catalog_application::query_catalog::new_query_catalog_service();
    let resolver = fixture_with_counts(
        None,
        Some(None),
        Counts {
            ordinary_view: Some(("v", "SELECT x FROM ice.db.t")),
            ..Default::default()
        },
    );
    let first = catalog_generation(&resolver, 1);
    let ready = CatalogAdmission::Ready(first.clone());
    for next in [
        ready.clone(),
        CatalogAdmission::Ready(catalog_generation(&resolver, 2)),
        CatalogAdmission::Ready(CatalogRuntimeObservation {
            source_entry_id: uuid::Uuid::from_u128(2),
            ..first.clone()
        }),
        CatalogAdmission::Absent,
        CatalogAdmission::Unavailable {
            reason: "original admission failure".into(),
        },
    ] {
        let bindings = Arc::new(QueryTableBindingStore::try_new().unwrap());
        let application = catalog_admissions(vec![
            ready.clone(),
            ready.clone(),
            next.clone(),
            next.clone(),
        ]);
        let materializer = || {
            CatalogServiceMaterializer::new(
                Some("ice"),
                &service,
                bindings.clone(),
                iceberg_table_binding_loader(&resolver, context()),
            )
            .with_catalog_application(Some(&application))
        };
        let query = novarocks_sql_parser::parser::parse_query("SELECT x FROM ICE.db.v").unwrap();
        let preparation = SqlCapturedCatalogPreparation::try_new(
            query,
            Some("ice"),
            "db",
            SqlCompileControl::unbounded(),
        )
        .unwrap();
        let [view] = preparation.needs() else {
            panic!("one view")
        };
        let fact = materializer()
            .resolve_relation_fact_async(view)
            .await
            .unwrap();
        assert!(matches!(fact.outcome(), CatalogRelationOutcome::View(_)));
        assert!(bindings.captured_bindings().is_empty());
        let preparation = preparation
            .continue_catalog(vec![fact].into_boxed_slice())
            .unwrap();
        let [base] = preparation.needs() else {
            panic!("one view dependency")
        };
        assert_eq!(base.relation().table, "t");
        let before = resolver.counts.acquired.load(Ordering::Relaxed);
        let result = materializer().resolve_relation_fact_async(base).await;
        match next.require_ready(&first.catalog_name) {
            Ok(observed) if observed == first => {
                let fact = result.unwrap();
                assert!(matches!(
                    fact.outcome(),
                    CatalogRelationOutcome::Resolved(_)
                ));
                assert!(
                    preparation
                        .continue_catalog(vec![fact].into_boxed_slice())
                        .unwrap()
                        .needs()
                        .is_empty()
                );
                continue;
            }
            Ok(_) => assert_eq!(
                result.unwrap_err(),
                SqlCompileError::Compilation(
                    "catalog generation changed while acquiring its planning pin".into()
                ),
            ),
            Err(expected) => {
                let Err(SqlCompileError::CompilationSource(source)) = result else {
                    panic!("a withdrawn catalog must preserve its admission failure")
                };
                assert_eq!(
                    source.downcast_ref::<CatalogApplicationError>(),
                    Some(&expected)
                );
            }
        }
        assert_eq!(resolver.counts.acquired.load(Ordering::Relaxed), before);
        assert!(bindings.captured_bindings().is_empty());
    }
}

#[tokio::test]
async fn production_relation_loader_memo_keeps_the_view_across_materializer_rounds() {
    use crate::catalog_application::{
        query_bindings::QueryTableBindingStore,
        query_materializer::{
            CatalogServiceMaterializer, catalog_admissions, iceberg_table_binding_loader,
        },
    };
    let resolver = fixture(Some(absent()), Some(None));
    let service = crate::catalog_application::query_catalog::new_query_catalog_service();
    let bindings = Arc::new(QueryTableBindingStore::try_new().unwrap());
    let first = novarocks_catalog::CatalogAdmission::Ready(catalog_generation(&resolver, 1));
    let mut answers = vec![first; 4];
    answers.push(novarocks_catalog::CatalogAdmission::Ready(
        catalog_generation(&resolver, 2),
    ));
    let application = catalog_admissions(answers);
    let materializer = || {
        CatalogServiceMaterializer::new(
            Some("ice"),
            &service,
            bindings.clone(),
            iceberg_table_binding_loader(&resolver, context()),
        )
        .with_catalog_application(Some(&application))
    };
    for sql in [
        "SELECT x FROM ice.db.orders",
        "SELECT b.x FROM ice.db.other a JOIN ice.db.orders b ON 1=1",
    ] {
        let request = need(sql);
        let fact = materializer()
            .resolve_relation_fact_async(&request)
            .await
            .unwrap();
        assert_eq!(fact.id(), request.id());
        let novarocks_sql::compiler::CatalogRelationOutcome::View(view) = fact.outcome() else {
            panic!("view")
        };
        assert_eq!(view.version.as_ref(), "observed-v1");
    }
    let cached = need("SELECT x FROM ice.db.orders");
    assert_eq!(
        materializer()
            .resolve_relation_fact_async(&cached)
            .await
            .unwrap_err(),
        novarocks_sql::compiler::SqlCompileError::Compilation(
            "catalog generation changed while acquiring its planning pin".into(),
        )
    );
    assert_eq!(resolver.counts.acquired.load(Ordering::Relaxed), 1);
    assert_eq!(resolver.counts.view_prepare.load(Ordering::Relaxed), 1);
    assert!(bindings.captured_bindings().is_empty());
}
#[tokio::test]
async fn unknown_ref_is_a_pure_fact_and_its_memo_does_not_reload_connector_metadata() {
    use crate::catalog_application::{
        query_bindings::QueryTableBindingStore,
        query_materializer::{CatalogServiceMaterializer, iceberg_table_binding_loader},
    };
    let resolver = fixture(None, Some(None));
    let service = crate::catalog_application::query_catalog::new_query_catalog_service();
    let bindings = Arc::new(QueryTableBindingStore::try_new().unwrap());
    for sql in [
        "SELECT x FROM ice.db.orders FOR VERSION AS OF 'missing'",
        "SELECT b.x FROM ice.db.other a JOIN ice.db.orders FOR VERSION AS OF 'missing' b ON 1=1",
    ] {
        let source = CatalogServiceMaterializer::new(
            Some("ice"),
            &service,
            bindings.clone(),
            iceberg_table_binding_loader(&resolver, context()),
        );
        let request = need(sql);
        let fact = source.resolve_relation_fact_async(&request).await.unwrap();
        assert_eq!(fact.id(), request.id());
        assert!(matches!(
            fact.outcome(),
            novarocks_sql::compiler::CatalogRelationOutcome::SelectionRefused(_)
        ));
    }
    assert_eq!(resolver.counts.reference.load(Ordering::Relaxed), 1);
    assert_eq!(resolver.counts.acquired.load(Ordering::Relaxed), 1);
    assert_eq!(resolver.counts.table_prepare.load(Ordering::Relaxed), 0);
    assert_eq!(resolver.counts.source_prepare.load(Ordering::Relaxed), 1);
    assert_eq!(resolver.counts.view_prepare.load(Ordering::Relaxed), 0);
}

#[tokio::test]
async fn production_materialization_keeps_the_frozen_snapshot_scan_and_reuses_its_binding() {
    use crate::catalog_application::{
        query_bindings::QueryTableBindingStore,
        query_materializer::{CatalogServiceMaterializer, iceberg_table_binding_loader},
    };
    let resolver = fixture(None, Some(None));
    let service = crate::catalog_application::query_catalog::new_query_catalog_service();
    let bindings = Arc::new(QueryTableBindingStore::try_new().unwrap());
    let mut first_binding = None;
    for sql in [
        "SELECT x FROM ice.db.orders FOR VERSION AS OF 'backup'",
        "SELECT b.x FROM ice.db.other a JOIN ice.db.orders FOR VERSION AS OF 'backup' b ON 1=1",
    ] {
        let source = CatalogServiceMaterializer::new(
            Some("ice"),
            &service,
            bindings.clone(),
            iceberg_table_binding_loader(&resolver, context()),
        );
        let request = need(sql);
        let fact = source.resolve_relation_fact_async(&request).await.unwrap();
        assert_eq!(fact.id(), request.id());
        let novarocks_sql::compiler::CatalogRelationOutcome::Resolved(table) = fact.outcome()
        else {
            panic!("table")
        };
        let catalog = novarocks_sql::planning::catalog::catalog_table(table);
        assert_eq!(catalog.identity, request.relation().clone());
        assert_eq!(catalog.identity.table, "orders");
        assert_eq!(
            catalog.columns[0].data_type,
            arrow::datatypes::DataType::Int32
        );
        assert_eq!(
            novarocks_sql::planning::catalog::frozen_input_snapshot_id(table),
            Some(10)
        );
        let binding = novarocks_sql::planning::catalog::table_binding_id(table);
        if let Some(first) = first_binding {
            assert_eq!(binding, first)
        } else {
            first_binding = Some(binding)
        }
    }
    assert_eq!(resolver.counts.reference.load(Ordering::Relaxed), 1);
    assert_eq!(resolver.counts.acquired.load(Ordering::Relaxed), 1);
    assert_eq!(resolver.counts.table_prepare.load(Ordering::Relaxed), 0);
    assert_eq!(resolver.counts.source_prepare.load(Ordering::Relaxed), 1);
    assert_eq!(bindings.captured_bindings().len(), 1);
}

#[test]
fn original_schema_source_control_is_not_reclassified_as_absence_or_a_view_probe() {
    use novarocks_scalar_types::{
        CompileControlError, owned_resources::layout::LayoutResourceError,
    };
    let original = CompileControlError::from_domain(LayoutResourceError::SourceModel);
    let resolver = fixture(
        Some(ConnectorError::compile_interruption(original.clone())),
        Some(None),
    );
    let Err(error) = load_relation(&resolver, context(), &need("SELECT x FROM ice.db.orders"))
    else {
        panic!("source refusal")
    };
    assert_eq!(
        error.into_compile(),
        novarocks_sql::compiler::SqlCompileError::from(original)
    );
    assert_eq!(resolver.counts.view_load.load(Ordering::Relaxed), 0);
}

#[path = "tests/gated_original.rs"]
mod gated_original;

#[test]
fn a_connector_table_from_another_relation_cannot_be_relabelled_as_the_requested_input() {
    for (namespace, table) in [("other", "orders"), ("db", "other")] {
        let resolver = fixture(None, Some(None));
        let (planning_pin, expected, context) =
            begin(&resolver, context(), &need("SELECT x FROM ice.db.orders")).unwrap();
        let mut returned = expected.clone();
        returned.namespace = namespace.into();
        returned.table = table.into();
        let metadata = planning_pin
            .binding()
            .metadata()
            .load_coordinator_table(ConnectorTableRequest {
                table: returned,
                resolution: ConnectorTableResolution::StrictBaseTable,
                context,
            })
            .unwrap();
        let error = match finish_table(metadata, planning_pin, None, &expected) {
            Err(error) => error,
            Ok(_) => panic!("a different relation cannot supply the requested table"),
        };
        assert_eq!(source_kind(error), ConnectorErrorKind::CorruptData);
        assert_eq!(resolver.counts.view_load.load(Ordering::Relaxed), 0);
    }
}

mod ownership;
mod row_mutation_current;
