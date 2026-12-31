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

//! Lake-backed refresh reader, named SourceRead gate and public receipt.
//! Tiny immutable connector facts exercise FE routing, not Iceberg discovery.

use super::*;
use crate::persistence::{
    codec::PhysicalFieldLogicalIdentity,
    identity::FieldIdentity,
    keyed_documents::{MvKeyedDocumentProjection, MvKeyedObservedCurrentDocuments},
    test_support::{
        KeyedProjectionFixture, fixture_mapping, fixture_public_view, fixture_type,
        observed_current_keyed,
    },
};
use arrow::datatypes::{DataType, Field, Schema};
use bytes::Bytes;
use novarocks_connector_api::connector::document_storage::*;
use novarocks_connector_api::connector::read_stack::adapter::*;
use novarocks_connector_api::connector::read_stack::*;
use novarocks_connector_api::connector::*;
use novarocks_connector_types::{
    CatalogConnectorBinding, CatalogHandle, CatalogName, CatalogProperties, CatalogVersion,
    ConnectorCanonicalReadPoint, ConnectorCodecError, ConnectorCurrentView,
    ConnectorEncodedPayload, ConnectorError, ConnectorErrorKind, ConnectorExactSemanticRevision,
    ConnectorName, ConnectorObjectKind, ConnectorPinnedFileSet, ConnectorReadNamedReference,
    ConnectorReadReferenceFacts, ConnectorReadReferenceKind, ConnectorReadRelationPayload,
    ConnectorReadRelationVersion, ConnectorReadSelector, ConnectorReadSplitPayload,
    ConnectorTableColumnPlanningFact, ConnectorTableColumnRole, ConnectorTableColumnVisibility,
    ConnectorTableDefinitionFacts, ConnectorTableIdentity, ConnectorTableObjectId,
    ConnectorTablePlanningFacts, ConnectorViewColumn, ConnectorViewDefinition,
    ConnectorViewDialect, ConnectorViewIdentity, ConnectorViewMetadataValue, Constraint,
    LocalConnectorBindingEpoch, LocalConnectorBindingKey, MvCurrentStorageMapping,
    MvObservedStorageMapping, MvStorageColumnDeclaration, MvStorageColumnRequest,
    MvStoragePushdownClass, StatisticsDataVersion, StatisticsEvidence, StatisticsEvidenceRevision,
    StatisticsMetric, StatisticsMetricObservation, StatisticsMetricSource, StatisticsMetricState,
    StatisticsMetricValue, StatisticsNumericNature, StatisticsRowCoverage, ViewExecutionMode,
};
use novarocks_connector_types::{
    ConnectorReadChangeWindow, ConnectorReadSourceProjection, ConnectorReadSourceSelection,
};
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::atomic::AtomicUsize,
};

type CompileResult<T> =
    Result<T, novarocks_connector_types::PureConnectorCompileError<ConnectorError>>;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum InitialSourceSchema {
    Original,
    #[cfg(test)]
    MissingBoundField,
    #[cfg(test)]
    ChangedBoundType,
    #[cfg(test)]
    UnrelatedField,
    ReplacedObject,
}

/// The other names and access doubles used by the definition access tests.
struct DefinitionAccessFixture {
    execution_mode: ViewExecutionMode,
    policy: Arc<dyn novarocks_access_control::SystemAccessControl>,
    groups: Arc<dyn novarocks_access_control::UserGroups>,
    previews: AtomicUsize,
}

pub struct ReadObservation {
    pub partial: bool,
    pub window: ConnectorMvSourceWindow,
    pub completion_error: Option<ConnectorError>,
    pub storage_error: Option<ConnectorError>,
    pub missing_source: bool,
    pub changed_mapping: std::sync::atomic::AtomicBool,
    pub runtime: novarocks_connector_types::ConnectorControlRuntimeId,
    pub completions: AtomicUsize,
    pub windows: AtomicUsize,
    pub grace: bool,
    pub changed_version: bool,
    pub definition: Option<&'static str>,
    published: bool,
}

struct InventoryEntry {
    public_view: ConnectorCurrentView,
    view: KeyedDocumentView,
}
pub struct SourceFixture {
    inventory: Vec<InventoryEntry>,
    page_error: Option<ConnectorError>,
    pub pages: AtomicUsize,
    pub storage_reads: AtomicUsize,
    pub read: Option<ReadObservation>,
    access: Option<DefinitionAccessFixture>,
    descriptor: CatalogConnectorBinding,
    epoch: LocalConnectorBindingEpoch,
    binding: novarocks_connector_types::ConnectorReadBinding,
    projection: MvKeyedDocumentProjection,
    pub current: MvKeyedObservedCurrentDocuments,
    target_names: BTreeMap<FieldIdentity, String>,
    pub initial_observations: AtomicUsize,
    pub target_observations: AtomicUsize,
    target_readers: Mutex<Vec<novarocks_sql::compiler::CheckSubject>>,
    denied_reader: Option<novarocks_sql::compiler::CheckSubject>,
    publication_history: BTreeMap<i64, KeyedSnapshotObservation>,
    preparations: AtomicUsize,
    requests: Mutex<Vec<ConnectorReadSourcePreparationRequest>>,
    historical_requests: Mutex<Vec<ConnectorReadSourcePreparationRequest>>,
    cost_requests: Mutex<Vec<(i64, Vec<StatisticsMetric>)>>,
    schema_projections: AtomicUsize,
    captured_context: Mutex<Option<ConnectorRequestContext>>,
    snapshot: i64,
    initial_schema: InitialSourceSchema,
}
/// Build the visible-only target for a non-aggregate MV. Source occurrences
/// retain their own identities, including for UNION ALL and self joins.
fn row_projection(
    fixture: &mut KeyedProjectionFixture,
    self_join: bool,
) -> BTreeMap<FieldIdentity, String> {
    let field = |id| FieldIdentity::try_new(vec![id]).unwrap();
    fixture.definition.query.effective_sql = if self_join {
        "SELECT o.amount AS amount FROM ice.sales.orders o JOIN ice.sales.orders o2 ON o.order_id=o2.order_id".into()
    } else {
        "SELECT o.amount AS amount FROM ice.sales.orders o UNION ALL SELECT o2.amount AS amount FROM ice.sales.orders o2".into()
    };
    for occurrence in &mut fixture.binding.occurrences {
        occurrence
            .paths
            .iter_mut()
            .find(|path| path.nodes[0].name_at_binding == "amount")
            .unwrap()
            .leaf_type = fixture_type("double");
    }
    let output = &mut fixture.binding.outputs[0];
    output.name = "amount".into();
    if self_join {
        output
            .source_fields
            .retain(|value| value.occurrence_id == 7);
    }
    fixture.interpretation.outputs[0].source_type = fixture_type("double");
    fixture.interpretation.branches.clear();
    fixture.interpretation.aggregates.clear();
    fixture.interpretation.state_slots.clear();
    fixture.interpretation.apply_key = None;
    fixture.interpretation.target.fields.retain_mut(|binding| {
        if matches!(
            binding.logical_identity,
            PhysicalFieldLogicalIdentity::Output(_)
        ) {
            binding.source_type = fixture_type("double");
            true
        } else {
            false
        }
    });
    fixture.mapping = fixture_mapping(&fixture.binding, &fixture.interpretation);
    BTreeMap::from([(field(31), "amount".into())])
}

impl SourceFixture {
    fn new(self_join: bool) -> Arc<Self> {
        Self::with_definition(self_join, None)
    }

    pub fn dependency_inventory(
        include_matches: bool,
        page_error: Option<ConnectorError>,
    ) -> (Arc<Self>, crate::persistence::codec::BindingDocument) {
        use crate::persistence::codec::{BindingDependency, QueryDialect};
        let mut connector = Self::for_read(false);
        let fixture = Arc::get_mut(&mut connector).unwrap();
        fixture.page_error = page_error;
        let mut binding = fixture.projection.binding().clone();
        binding.occurrences.clear();
        binding.dependencies.clear();
        for name in ["zeta", "replaced", "stale", "alpha"] {
            let mut input = KeyedProjectionFixture::new(
                crate::product::MvTarget::from_parts(Some("ice"), "sales", name),
                Some(11),
            );
            input.object_id =
                ConnectorTableObjectId::try_new(Bytes::copy_from_slice(name.as_bytes())).unwrap();
            let facts = input.build().unwrap();
            let observed = observed_current_keyed(&facts, fixture.binding.catalog_handle().clone());
            let current = InventoryEntry {
                public_view: fixture_public_view(
                    &observed.view.table,
                    facts.definition(),
                    facts.binding(),
                    facts.interpretation(),
                ),
                view: observed.view,
            };
            let mut version = current.public_view.version;
            if name == "replaced" || !include_matches {
                version.uuid[0] ^= 1;
            }
            binding.dependencies.push(BindingDependency {
                catalog: "ice".into(),
                namespace: vec!["sales".into()],
                name: current.public_view.identity.view.to_string(),
                iceberg_version: Some((version.uuid, version.version_id)),
                depth: 1,
                materialized: true,
                exact_declaration: Bytes::from_static(b"view"),
                dialect: QueryDialect::Trino,
                canonical: Bytes::copy_from_slice(name.as_bytes()),
            });
            binding
                .dependencies
                .push(binding.dependencies.last().unwrap().clone());
            fixture.inventory.push(current);
        }
        (connector, binding)
    }
    pub fn for_read(partial: bool) -> Arc<Self> {
        let mut source = Self::new(false);
        Arc::get_mut(&mut source).unwrap().read = Some(ReadObservation {
            partial,
            window: ConnectorMvSourceWindow::Equivalent,
            completion_error: None,
            storage_error: None,
            missing_source: false,
            changed_mapping: std::sync::atomic::AtomicBool::new(false),
            runtime: novarocks_connector_types::testkit::connector_control_runtime_id(),
            completions: AtomicUsize::new(0),
            windows: AtomicUsize::new(0),
            grace: false,
            changed_version: false,
            definition: None,
            published: false,
        });
        let facts = source.bind_original_projection();
        let fixture = Arc::get_mut(&mut source).unwrap();
        fixture.current = observed_current_keyed(&facts, fixture.binding.catalog_handle().clone());
        fixture.projection = facts;
        fixture.read.as_mut().unwrap().published = true;
        *fixture.schema_projections.get_mut() = 0;
        source
    }

    #[cfg(test)]
    pub(crate) async fn with_read_catalog<F: std::future::Future<Output = ()>>(
        self: &Arc<Self>,
        index: crate::rewrite_index::RewriteIndex,
        elapsed: std::time::Duration,
        check: impl FnOnce(ReadCatalog, Arc<crate::bindings::QueryTableBindingStore>) -> F,
    ) {
        use crate::bindings::QueryTableBindingStore;
        use novarocks_scalar_types::{
            StatementStartUtc, StatementTimeEnvironment, TemporalLocale, TimeZoneKey,
        };
        let (_control, _root, capacity, _handle) =
            novarocks_query::internal_result_cpu::admitted_internal_fixture();
        let bindings = Arc::new(QueryTableBindingStore::try_new().unwrap());
        let start = std::time::Duration::from_millis(
            self.current
                .servable_publication()
                .unwrap()
                .refresh_state
                .as_ref()
                .unwrap()
                .refresh_start_timestamp_ms,
        ) + elapsed;
        let access = novarocks_query::preparation::CompilationAccess::new(
            novarocks_query::preparation::ConnectorCreatorMode::BindingOnly,
            &Default::default(),
            bindings.clone(),
            novarocks_catalog::test_support::test_request_context(),
            Some("ice"),
            capacity.scope(),
            capacity.clone(),
        )
        .unwrap();
        let time = StatementTimeEnvironment {
            start: StatementStartUtc::try_new(
                i64::try_from(start.as_secs()).unwrap(),
                start.subsec_nanos(),
            )
            .unwrap(),
            zone: TimeZoneKey::UTC,
            locale: TemporalLocale::English,
        };
        let (constants, functions) =
            novarocks_query::preparation::required_constant_eval::test_constant_functions(&[
                &crate::test_functions::Value,
            ]);
        let views = bindings.capture_local_views(|| {
            novarocks_query::view::ViewService::catalog_snapshot(
                &novarocks_query::view::QueryViewService::new(),
            )
        });
        check(
            ReadCatalog {
                access,
                views,
                time,
                index,
                constants,
                control: self.control_host(),
                observation: self.clone(),
                functions: crate::view_storage::ViewReadFunctions {
                    catalog: functions,
                    policy: novarocks_query::preparation::testing::test_constant_policy(),
                },
                service: novarocks_catalog::query_catalog::new_query_catalog_service(),
                system: Arc::new(
                    novarocks_query::system_tables::SystemTableRegistry::try_new([]).unwrap(),
                ),
                resolving: tokio::sync::Mutex::new(()),
            },
            bindings,
        )
        .await;
    }

    #[cfg(test)]
    fn read_identity(&self) -> novarocks_catalog_types::naming::TableIdentity {
        novarocks_catalog_types::naming::TableIdentity::new("ice", "sales", self.view_name())
    }

    fn with_definition(self_join: bool, stored_sql: Option<&str>) -> Arc<Self> {
        let mut fixture = KeyedProjectionFixture::repeated(
            crate::product::MvTarget::from_parts(Some("ice"), "sales", "mv"),
            Some(11),
        );
        let target_names = row_projection(&mut fixture, self_join);
        if let Some(sql) = stored_sql {
            fixture.definition.query.effective_sql = sql.into();
        }
        let projection = fixture.build().unwrap();
        let catalog = CatalogHandle::new(
            CatalogName::parse("ice").unwrap(),
            CatalogVersion::from_bytes([1; 32]),
        );
        let current = observed_current_keyed(&projection, catalog.clone());
        let mut source = Arc::new(Self {
            read: None,
            access: None,
            descriptor: CatalogConnectorBinding {
                connector_name: ConnectorName::parse("iceberg").unwrap(),
                catalog_name: CatalogName::parse("ice").unwrap(),
            },
            epoch: current.view.owner.incarnation,
            binding: novarocks_connector_types::ConnectorReadBinding::new(
                catalog,
                ConnectorName::parse("iceberg").unwrap(),
            ),
            projection,
            current,
            target_names,
            initial_observations: AtomicUsize::new(0),
            target_observations: AtomicUsize::new(0),
            target_readers: Mutex::new(Vec::new()),
            denied_reader: None,
            publication_history: BTreeMap::new(),
            preparations: AtomicUsize::new(0),
            requests: Mutex::new(Vec::new()),
            historical_requests: Mutex::new(Vec::new()),
            cost_requests: Mutex::new(Vec::new()),
            schema_projections: AtomicUsize::new(0),
            captured_context: Mutex::new(None),
            snapshot: 18,
            initial_schema: InitialSourceSchema::Original,
            inventory: Vec::new(),
            page_error: None,
            pages: AtomicUsize::new(0),
            storage_reads: AtomicUsize::new(0),
        });
        // Invalid stored SQL must reach the real refresh reader without
        // running fixture-time analysis or changing the published document.
        if stored_sql.is_some() {
            return source;
        }
        let facts = source.bind_original_projection();
        let source_mut = Arc::get_mut(&mut source).unwrap();
        source_mut.current =
            observed_current_keyed(&facts, source_mut.binding.catalog_handle().clone());
        source_mut.projection = facts;
        *source_mut.schema_projections.get_mut() = 0;
        source
    }

    fn bind_original_projection(
        self: &Arc<Self>,
    ) -> crate::persistence::keyed_documents::MvKeyedDocumentProjection {
        use crate::bindings::QueryTableBindingStore;
        use crate::domain::{
            analysis::refresh_property::derive_fragment_property,
            analysis_adapter::analyze_mv_select_with_captured_catalog,
            persistence::source_bindings::{
                MvViewBindingInput, MvViewBindingTarget, observe_mv_view_binding,
            },
            refresh::definition::{read_stored_mv_query, stored_mv_identity},
        };
        use crate::persistence::{
            create_documents::{MvInterpretationFacts, build_mv_refresh_interpretation},
            exact_revision::persist_exact_connector_revision,
            storage_mapping::{build_storage_mapping, storage_mapping_requests},
        };
        use novarocks_catalog::query_catalog::connector_table_materialization_from_metadata;
        use novarocks_catalog::query_materializer::connector_query_binding_from_materialization;
        use novarocks_query::preparation::bindings::QueryTableBindingKey;
        use novarocks_sql::compiler::{
            CatalogRelationFact, SqlCapturedCatalogPreparation, SqlCompileControl,
        };

        let context = novarocks_catalog::test_support::test_request_context();
        let host = self.control_host();
        let pin =
            novarocks_catalog::connector::metadata_binding_typed(host.as_ref(), "ice").unwrap();
        let metadata = |source| {
            novarocks_catalog::connector::schema_creation::with_schema_creation(
                &context,
                |creation| self.metadata(source, creation),
            )
            .unwrap()
        };
        let source = metadata(true);
        let materialization =
            connector_table_materialization_from_metadata(source.clone(), pin.clone()).unwrap();
        let bindings = QueryTableBindingStore::try_new().unwrap();
        let binding = bindings
            .resolve_or_insert_with_id(
                QueryTableBindingKey::strict_base("ice", "sales", "orders"),
                |id| {
                    connector_query_binding_from_materialization(
                        materialization,
                        "ice",
                        "sales",
                        "orders",
                        id,
                    )
                },
            )
            .unwrap();
        let definition = self.projection.definition();
        let query = read_stored_mv_query(
            &definition.query.effective_sql,
            &stored_mv_identity(&self.projection),
        )
        .unwrap();
        let control = SqlCompileControl::unbounded();
        let preparation = SqlCapturedCatalogPreparation::try_new(
            query.clone(),
            Some("ice"),
            "sales",
            control.clone(),
        )
        .unwrap();
        let relation = bindings.binding(binding).unwrap().resolved.clone();
        let relations = preparation
            .needs()
            .iter()
            .map(|need| CatalogRelationFact::resolved(need, relation.clone()).unwrap())
            .collect::<Vec<_>>();
        let catalog = preparation.capture(&relations).unwrap();
        use crate::test_functions::{Value, installed};
        let sealed = installed(&[&Value]);
        let analysis = analyze_mv_select_with_captured_catalog(
            Some("ice"),
            &catalog,
            "sales",
            &query,
            novarocks_sql::compiler::CheckSubject::Statement,
            sealed.metadata(),
            sealed.clone(),
            novarocks_query::preparation::testing::test_constant_policy(),
            control.clone(),
        )
        .unwrap();
        let sql = analysis.refresh_input.create_persistence_facts().unwrap();
        let public = self.projection.public_view();
        let observed = observe_mv_view_binding(
            self.as_ref(),
            &sql,
            &bindings,
            context.clone(),
            MvViewBindingInput {
                catalog: public.identity.catalog_name.as_str(),
                target: MvViewBindingTarget {
                    view_uuid: Some(public.version.uuid),
                    reset_operation_id: None,
                },
            },
        )
        .unwrap();
        let property = derive_fragment_property(&analysis, &control).unwrap();
        let storage = metadata(false);
        let schema = crate::domain::storage_observation::observe_schema_validation(
            self.as_ref(),
            &pin,
            &storage,
            context.clone(),
        )
        .unwrap();
        let interpretation = build_mv_refresh_interpretation(
            MvInterpretationFacts {
                definition,
                sql_facts: &sql,
                source_observations: &observed.relations,
                runtime_layout: &crate::domain::iceberg_refresh::stateless_mv_runtime_layout(),
                target_identity: &property.identity,
                apply_key_column_name: None,
                branch_column_name: None,
            },
            schema.exact_schema(),
        )
        .unwrap();
        let requests = storage_mapping_requests(&sql, &interpretation).unwrap();
        let mapped = self
            .observe_current_storage_mapping(&pin, &storage, &requests, context)
            .unwrap();
        let mapping = build_storage_mapping(&sql, &requests, mapped.columns).unwrap();
        let prior = self
            .exact_semantic_revision(&source.table, ConnectorReadSelector::SnapshotId(17))
            .unwrap();
        let (object_id, native_data_version) = persist_exact_connector_revision(&prior).unwrap();
        let mut publication = self.current.publication.clone().unwrap();
        publication.inputs = observed
            .document
            .occurrences
            .iter()
            .map(|occurrence| crate::persistence::codec::PublicationInput {
                relation_occurrence_id: occurrence.occurrence_id,
                object_id: object_id.clone(),
                native_data_version: native_data_version.clone(),
            })
            .collect();
        KeyedProjectionFixture {
            target: crate::product::MvTarget::from_parts(Some("ice"), "sales", "mv"),
            object_id: self.current.view.object_id.clone(),
            definition: definition.clone(),
            binding: observed.document,
            mapping,
            interpretation,
            configuration: self.projection.configuration().clone(),
            publication: Some(publication),
            metadata_version: self.current.view.metadata_version.clone(),
            file_totals: self.current.view.current_snapshot_file_totals,
        }
        .build()
        .unwrap()
    }

    /// A materialized view with the given owner. `ice.sales.orders_view` is a
    /// DEFINER view of `ice.sales.orders` owned by `view_owner`.
    #[cfg(test)]
    pub(crate) fn with_access(
        stored_sql: Option<&str>,
        execution_mode: ViewExecutionMode,
        policy: Arc<dyn novarocks_access_control::SystemAccessControl>,
        groups: Arc<dyn novarocks_access_control::UserGroups>,
    ) -> Arc<Self> {
        let mut source = Self::with_definition(false, stored_sql);
        Arc::get_mut(&mut source).unwrap().access = Some(DefinitionAccessFixture {
            execution_mode,
            policy,
            groups,
            previews: AtomicUsize::new(0),
        });
        source
    }

    #[cfg(test)]
    pub(crate) fn definition_previews(&self) -> usize {
        self.access
            .as_ref()
            .unwrap()
            .previews
            .load(Ordering::SeqCst)
    }

    fn ordinary_view(&self, requested: &ConnectorViewIdentity) -> Option<ConnectorCurrentView> {
        if self.access.is_none() || requested.view.as_ref() != "orders_view" {
            return None;
        }
        let version = novarocks_connector_types::ConnectorIcebergViewVersion {
            uuid: [9; 16],
            version_id: 1,
        };
        Some(ConnectorCurrentView {
            identity: requested.clone(),
            version,
            version_timestamp_ms: None,
            kind: ConnectorObjectKind::View,
            creation_operation: None,
            metadata_location: None,
            storage_catalog_present: false,
            metadata: Ok(ConnectorViewMetadataValue {
                execution_mode: ViewExecutionMode::Definer {
                    owner: "view_owner".into(),
                },
                identity: requested.clone(),
                definition: ConnectorViewDefinition {
                    dialect: ConnectorViewDialect::Trino,
                    raw_sql: "SELECT amount FROM ice.sales.orders".into(),
                    default_catalog: Some("ice".into()),
                    default_namespace: "sales".into(),
                    columns: vec![ConnectorViewColumn {
                        name: "amount".into(),
                        value_type: novarocks_scalar_types::FunctionValueType::new(
                            DataType::Float64,
                            true,
                        ),
                    }]
                    .into(),
                },
                version: "orders view".into(),
                iceberg_version: Some(version),
                comment: None,
                properties: Vec::new(),
            }),
        })
    }

    pub fn view_name(&self) -> &str {
        &self.projection.public_view().identity.view
    }

    fn original_public_view(
        &self,
        requested: &ConnectorViewIdentity,
    ) -> Option<ConnectorCurrentView> {
        use crate::domain::rewrite::context::arrow_type_from_connector_type;
        use novarocks_scalar_types::FunctionValueType;

        let facts = &self.projection;
        let mut public = fixture_public_view(
            &self.current.view.table,
            facts.definition(),
            facts.binding(),
            facts.interpretation(),
        );
        if &public.identity != requested {
            return None;
        }
        let target_fields = self.target_fields();
        let columns = facts
            .binding()
            .outputs
            .iter()
            .map(|output| {
                let mapping = facts
                    .versions()
                    .mapping_document
                    .columns
                    .iter()
                    .find(|mapping| mapping.output_ordinal == output.ordinal)
                    .expect("fixture output has a storage mapping");
                let (_, field) = target_fields
                    .iter()
                    .find(|(_, field)| {
                        field.connector_field_id().as_ref() == mapping.storage_field_id.as_bytes()
                    })
                    .expect("fixture mapping names a declared storage field");
                ConnectorViewColumn {
                    name: output.name.clone().into(),
                    value_type: FunctionValueType::new(
                        arrow_type_from_connector_type(field.source_type()).unwrap(),
                        field.nullable(),
                    ),
                }
            })
            .collect::<Vec<_>>();
        let metadata = public.metadata.as_mut().unwrap();
        metadata.definition.columns = columns.into();
        metadata.execution_mode = self.access.as_ref().map_or_else(
            || ViewExecutionMode::Definer {
                owner: "mv_owner".into(),
            },
            |access| access.execution_mode.clone(),
        );
        if let Some(read) = &self.read {
            metadata.properties.push((
                crate::freshness::MV_GRACE_PERIOD_PROPERTY.into(),
                if read.grace { "PT10S" } else { "PT0S" }.into(),
            ));
            if read.changed_version {
                public.version.version_id += 1;
                metadata.iceberg_version = Some(public.version);
            }
            if let Some(definition) = read.definition {
                metadata.definition.raw_sql = definition.into();
            }
        }
        Some(public)
    }

    /// Names other than the base table and the storage table are not tables.
    fn require_table(&self, table: &ConnectorTableIdentity) -> Result<(), ConnectorError> {
        if (self.access.is_some() || self.read.is_some())
            && *table != self.source_identity()
            && *table != self.projection.source_revision().target
        {
            return Err(ConnectorError::new(
                ConnectorErrorKind::NotFound,
                "no table with this name",
            ));
        }
        Ok(())
    }

    fn object(&self) -> ConnectorTableObjectId {
        crate::persistence::exact_revision::restore_persisted_object(
            &self.projection.binding().occurrences[0].object_id,
        )
        .unwrap()
    }
    fn initial_object(&self) -> ConnectorTableObjectId {
        if self.initial_schema == InitialSourceSchema::ReplacedObject {
            ConnectorTableObjectId::try_new(Bytes::from_static(b"replacement-source-object"))
                .unwrap()
        } else {
            self.object()
        }
    }
    fn source_identity(&self) -> ConnectorTableIdentity {
        ConnectorTableIdentity {
            catalog_name: self.descriptor.catalog_name.clone(),
            namespace: "sales".into(),
            table: "orders".into(),
        }
    }
    fn source_fields(&self) -> Vec<MvObservedSourceField> {
        [
            (2, "amount", "double", true),
            (1, "order_id", "bigint", false),
        ]
        .into_iter()
        .map(|(id, name, kind, nullable)| {
            MvObservedSourceField::try_new(
                Bytes::from(vec![id]),
                name.into(),
                fixture_type(kind),
                nullable,
            )
            .unwrap()
        })
        .collect()
    }
    fn observed_source_fields(&self, initial: bool) -> Vec<MvObservedSourceField> {
        let fields = self.source_fields();
        #[cfg(test)]
        let mut fields = fields;
        if initial {
            match self.initial_schema {
                #[cfg(test)]
                InitialSourceSchema::MissingBoundField => {
                    fields.retain(|field| field.name() != "amount");
                }
                #[cfg(test)]
                InitialSourceSchema::ChangedBoundType => {
                    let amount = fields
                        .iter_mut()
                        .find(|field| field.name() == "amount")
                        .unwrap();
                    *amount = MvObservedSourceField::try_new(
                        amount.connector_field_id().clone(),
                        amount.name().to_owned(),
                        fixture_type("bigint"),
                        amount.nullable(),
                    )
                    .unwrap();
                }
                #[cfg(test)]
                InitialSourceSchema::UnrelatedField => fields.push(
                    MvObservedSourceField::try_new(
                        Bytes::from_static(b"unrelated-current-field"),
                        "unrelated_current".to_owned(),
                        fixture_type("bigint"),
                        true,
                    )
                    .unwrap(),
                ),
                InitialSourceSchema::Original | InitialSourceSchema::ReplacedObject => {}
            }
        }
        fields
    }
    fn target_fields(&self) -> Vec<(u32, MvObservedSourceField)> {
        let mut seen = BTreeSet::new();
        self.projection
            .interpretation()
            .target
            .fields
            .iter()
            .filter(|v| seen.insert(v.target_field_id.clone()))
            .enumerate()
            .map(|(i, v)| {
                (
                    u32::try_from(i).unwrap(),
                    MvObservedSourceField::try_new(
                        Bytes::copy_from_slice(v.target_field_id.as_bytes()),
                        self.target_names[&v.target_field_id].clone(),
                        v.source_type.clone(),
                        v.nullable,
                    )
                    .unwrap(),
                )
            })
            .collect()
    }
    fn metadata(
        &self,
        source: bool,
        creation: &mut ConnectorReadSchemaCreation<'_>,
    ) -> CompileResult<ConnectorTableMetadata> {
        self.metadata_for_projection(
            source,
            true,
            if source { self.snapshot } else { 11 },
            creation,
        )
    }
    fn statistics_version(snapshot: i64) -> StatisticsDataVersion {
        StatisticsDataVersion::new(Bytes::copy_from_slice(&snapshot.to_be_bytes()))
    }
    fn metadata_for_projection(
        &self,
        source: bool,
        initial: bool,
        snapshot: i64,
        creation: &mut ConnectorReadSchemaCreation<'_>,
    ) -> CompileResult<ConnectorTableMetadata> {
        let identity = if source {
            self.source_identity()
        } else {
            self.projection.source_revision().target.clone()
        };
        let fields: Vec<Field> = if source {
            vec![
                Field::new("amount", DataType::Float64, true),
                Field::new("order_id", DataType::Int64, false),
                Field::new("_row_id", DataType::Int64, false),
            ]
        } else {
            self.target_fields()
                .iter()
                .map(|(_, v)| {
                    Field::new(
                        v.name(),
                        crate::domain::rewrite::context::arrow_type_from_connector_type(
                            v.source_type(),
                        )
                        .unwrap(),
                        v.nullable(),
                    )
                })
                .collect()
        };
        #[cfg(test)]
        let mut fields = fields;
        // The implicit Current window uses the pin's schema on its prepared To.
        // The cost-only From request still projects its historical schema.
        if source && snapshot == self.snapshot {
            match self.initial_schema {
                #[cfg(test)]
                InitialSourceSchema::MissingBoundField => {
                    fields.retain(|field| field.name() != "amount");
                }
                #[cfg(test)]
                InitialSourceSchema::ChangedBoundType => {
                    let amount = fields
                        .iter_mut()
                        .find(|field| field.name() == "amount")
                        .unwrap();
                    *amount = Field::new("amount", DataType::Int64, true);
                }
                #[cfg(test)]
                InitialSourceSchema::UnrelatedField => {
                    fields.push(Field::new("unrelated_current", DataType::Int64, true));
                }
                InitialSourceSchema::Original | InitialSourceSchema::ReplacedObject => {}
            }
        }
        let types = fields
            .iter()
            .map(|v| {
                novarocks_scalar_types::FunctionValueType::new(
                    v.data_type().clone(),
                    v.is_nullable(),
                )
            })
            .collect();
        let schema = Arc::new(Schema::new(fields));
        let column_facts = schema
            .fields()
            .iter()
            .enumerate()
            .map(|(i, _)| {
                ConnectorTableColumnPlanningFact::new(
                    u32::try_from(i).unwrap(),
                    ConnectorTableColumnVisibility::Sql,
                    if source && schema.field(i).name() == "_row_id" {
                        ConnectorTableColumnRole::RowLineageSystem
                    } else {
                        ConnectorTableColumnRole::Ordinary
                    },
                )
            })
            .collect();
        let facts = if source {
            ConnectorTablePlanningFacts::try_new_snapshot_source(
                &schema,
                column_facts,
                vec![],
                vec![],
            )
        } else {
            ConnectorTablePlanningFacts::try_new(&schema, column_facts, vec![], vec![], vec![])
        }
        .unwrap();
        let result = novarocks_catalog::test_support::schema::declared_test_metadata_with_creation(
            ConnectorTableMetadataHeader {
                identity,
                planning_facts: facts,
                definition_facts: ConnectorTableDefinitionFacts::empty(),
                version: Some(if source {
                    Bytes::from_static(b"source-schema")
                } else {
                    self.projection.metadata_version().payload().clone()
                }),
                statistics_data_version: Some(Self::statistics_version(snapshot)),
                table: novarocks_connector_types::ConnectorTableHandle::try_new(
                    self.descriptor.catalog_name.clone(),
                    Bytes::from_static(match (source, initial, snapshot) {
                        (true, true, 18) => b"original-source-18",
                        (true, false, 18) => b"prepared-source-to-18",
                        (true, false, 17) => b"prepared-source-from-17",
                        (false, _, 11) => b"original-target-11",
                        _ => panic!("unexpected original projection snapshot {snapshot}"),
                    }),
                )
                .unwrap(),
            },
            schema,
            types,
            creation,
        )?;
        Ok(
            result.with_source_read_facts(ConnectorProcessLocalPayload::new(
                LocalConnectorBindingKey {
                    catalog_name: self.descriptor.catalog_name.clone(),
                    incarnation: self.epoch,
                },
                Arc::new(snapshot),
            )),
        )
    }
    pub fn control_host(self: &Arc<Self>) -> Arc<novarocks_catalog::ConnectorControlHost> {
        let template = novarocks_catalog::test_support::test_control_binding_for(
            self.descriptor.catalog_name.clone(),
            self.epoch.to_bytes()[0],
        );
        let control = ConnectorControlBinding::try_new_with_statistics(
            self.descriptor.clone(),
            self.epoch,
            self.read.as_ref().map_or_else(
                novarocks_connector_types::testkit::connector_control_runtime_id,
                |read| read.runtime,
            ),
            self.clone(),
            template.planning().clone(),
            template.execution_distribution().clone(),
            None,
            Some(self.clone()),
        )
        .unwrap()
        .with_catalog_properties(
            CatalogProperties::new(
                self.binding.catalog_handle().clone(),
                self.descriptor.connector_name.clone(),
                1,
                vec![],
                vec![],
            )
            .unwrap(),
        )
        .unwrap()
        .try_with_document_storage(Some(
            ConnectorDocumentStorageBinding::try_new(
                self.descriptor.clone(),
                self.epoch,
                Some(self.clone()),
                None,
            )
            .unwrap(),
        ))
        .unwrap()
        .try_with_view_metadata(Some(self.clone()))
        .unwrap()
        .with_session_defaults(BTreeMap::from([(
            crate::session_properties::INCREMENTAL_REFRESH_ENABLED,
            ConnectorSessionDefault::Public(ConnectorSessionDefaultValue::Boolean(true)),
        )]));
        let adapter = Arc::new(ReadRuntimeAdapter::new(self.clone()));
        let mut host = novarocks_catalog::ConnectorControlHost::new();
        if let Some(access) = &self.access {
            host = host
                .with_system_policies(vec![access.policy.clone()])
                .unwrap()
                .with_user_groups(access.groups.clone());
        }
        let host = Arc::new(host);
        novarocks_catalog::test_support::register_role_binding(
            &host,
            ConnectorControlRoleBinding::try_new(
                std::sync::Arc::new(novarocks_access_control_rules::AllowAll),
                NormalizedCatalogProperties::try_new(control.catalog_properties().unwrap().clone())
                    .unwrap(),
                Arc::new(control),
                Some(ConnectorControlReadBinding::new(
                    adapter.clone(),
                    adapter.clone(),
                    Some(Arc::new(SourceRequestFactory(adapter))),
                    Arc::new(NoEncoding),
                )),
                None,
            )
            .unwrap(),
        )
        .unwrap();
        host
    }

    #[cfg(test)]
    pub(crate) fn ports(self: &Arc<Self>) -> IcebergMvCorePorts {
        let host = self.control_host();
        {
            let trc_catalog =
                Arc::new(novarocks_catalog::query_catalog::new_query_catalog_service());
            let trc_controls = host.clone();
            let trc_system_relations = std::sync::Arc::new(
                novarocks_query::system_tables::SystemTableRegistry::try_new([])
                    .expect("sealed declaration fixture"),
            );
            use crate::test_functions::{Value, installed};
            let sealed = installed(&[&Value]);
            IcebergMvCorePorts::new(
                Arc::new(sealed.metadata().clone()),
                trc_catalog.clone(),
                None,
                trc_controls.clone(),
                host,
                Default::default(),
                self.clone(),
                novarocks_query::preparation::testing::test_constant_policy(),
                Arc::new(novarocks_query::view::QueryViewService::new()),
                trc_system_relations,
                sealed,
            )
        }
    }
}
// The retained control generation authenticates this closed fixture author.
// Its preparation below returns tiny immutable facts and never submits work;
// a new CPU dispatch would be an unexpected change to this test's boundary.
impl ConnectorMetadataCpuSource for SourceFixture {
    fn descriptor(&self) -> &CatalogConnectorBinding {
        &self.descriptor
    }
    fn incarnation(&self) -> LocalConnectorBindingEpoch {
        self.epoch
    }
    fn run_metadata(&self) {
        panic!("tiny immutable Source preparation must not submit metadata CPU work")
    }
}
impl ConnectorMetadata for SourceFixture {
    fn connector_metadata_cpu_author(
        &self,
    ) -> Option<(LocalConnectorBindingKey, std::any::TypeId)> {
        Some((
            LocalConnectorBindingKey {
                catalog_name: self.descriptor.catalog_name.clone(),
                incarnation: self.epoch,
            },
            std::any::TypeId::of::<SourceFixture>(),
        ))
    }
    fn catalog_name(&self) -> &CatalogName {
        &self.descriptor.catalog_name
    }
    fn namespace_exists(&self, _: ConnectorNamespaceRequest) -> Result<bool, ConnectorError> {
        assert!(self.read.is_some(), "no listing in refresh preparation");
        Ok(true)
    }
    fn namespace_exists_async(
        &self,
        request: ConnectorNamespaceRequest,
    ) -> futures::future::BoxFuture<'_, Result<bool, ConnectorError>> {
        Box::pin(async move { self.namespace_exists(request) })
    }

    fn table_exists(&self, _: ConnectorTableRequest) -> Result<bool, ConnectorError> {
        panic!("no existence fallback")
    }
    fn list_tables(
        &self,
        _: ConnectorListTablesRequest,
    ) -> Result<Vec<ConnectorTableIdentity>, ConnectorError> {
        panic!("no table listing")
    }
    fn prepare_table(&self, request: ConnectorTableRequest) -> ConnectorTablePreparationFuture<'_> {
        Box::pin(async move {
            if let Some(index) = self
                .inventory
                .iter()
                .position(|d| d.view.table == request.table)
            {
                return Ok(ConnectorTablePreparation::new(
                    self.descriptor.catalog_name.clone(),
                    (false, true, Some(index)),
                ));
            }
            self.require_table(&request.table)?;
            if request.table == self.source_identity() {
                self.initial_observations.fetch_add(1, Ordering::SeqCst);
                *self.captured_context.lock().unwrap() = Some(request.context.clone());
                if self.read.as_ref().is_some_and(|read| read.missing_source) {
                    return Err(ConnectorError::new(
                        ConnectorErrorKind::NotFound,
                        "base table is missing",
                    ));
                }
                return Ok(ConnectorTablePreparation::new(
                    self.descriptor.catalog_name.clone(),
                    (true, true, None::<usize>),
                ));
            }
            if let Some(error) = self
                .read
                .as_ref()
                .and_then(|read| read.storage_error.as_ref())
            {
                return Err(error.clone());
            }
            assert_eq!(
                request.table,
                self.projection.source_revision().target,
                "source must never late-reload Current through generic metadata"
            );
            self.target_observations.fetch_add(1, Ordering::SeqCst);
            use novarocks_sql::compiler::CheckSubject;
            let reader = request
                .context
                .definer()
                .cloned()
                .map_or(CheckSubject::Statement, CheckSubject::Explicit);
            self.target_readers.lock().unwrap().push(reader.clone());
            if self.denied_reader.as_ref() == Some(&reader) {
                return Err(ConnectorError::new(
                    ConnectorErrorKind::PermissionDenied,
                    "Storage access denied",
                ));
            }
            Ok(ConnectorTablePreparation::new(
                self.descriptor.catalog_name.clone(),
                (false, true, None::<usize>),
            ))
        })
    }
    fn create_prepared_table(
        &self,
        prepared: ConnectorTablePreparation,
        creation: &mut ConnectorReadSchemaCreation<'_>,
    ) -> CompileResult<ConnectorTableMetadata> {
        let (source, initial, entry) =
            prepared.into_facts::<(bool, bool, Option<usize>)>(&self.descriptor.catalog_name)?;
        if let Some(index) = entry {
            let mut metadata = self.metadata(false, creation)?;
            metadata.identity = self.inventory[index].view.table.clone();
            return Ok(metadata);
        }
        if initial {
            self.metadata(source, creation)
        } else {
            self.metadata_for_projection(source, false, self.snapshot, creation)
        }
    }

    fn create_observed_snapshot(
        &self,
        original: &ConnectorTableMetadata,
        snapshot: i64,
        _: &ConnectorRequestContext,
        creation: &mut ConnectorReadSchemaCreation<'_>,
    ) -> CompileResult<ConnectorTableMetadata> {
        if original.identity == self.source_identity() {
            return self.metadata_for_projection(true, false, snapshot, creation);
        }
        assert_eq!(original.identity, self.current.view.table);
        assert_eq!(snapshot, 11);
        Ok(original.clone())
    }

    fn complete_table_observation<'a>(
        &'a self,
        original: &'a ConnectorTableMetadata,
        context: ConnectorRequestContext,
    ) -> ConnectorTablePreparationFuture<'a> {
        Box::pin(async move {
            context.check_active()?;
            let read = self.read.as_ref().unwrap();
            assert!(read.partial);
            assert_eq!(original.table.payload().as_ref(), b"original-source-18");
            read.completions.fetch_add(1, Ordering::SeqCst);
            if let Some(error) = &read.completion_error {
                return Err(error.clone());
            }
            Ok(ConnectorTablePreparation::new(
                self.descriptor.catalog_name.clone(),
                (true, false, None::<usize>),
            ))
        })
    }

    fn mv_source_window_relation(
        &self,
        observed: &ConnectorTableMetadata,
        from: &ConnectorExactSemanticRevision,
        to: &ConnectorExactSemanticRevision,
        _: &ConnectorRequestContext,
    ) -> Result<ConnectorMvSourceWindow, ConnectorError> {
        assert_eq!(
            self.read_selector_from_exact_revision(&observed.table, from)?,
            ConnectorReadSelector::SnapshotId(17)
        );
        assert_eq!(
            self.read_selector_from_exact_revision(&observed.table, to)?,
            ConnectorReadSelector::SnapshotId(18)
        );
        let Some(read) = &self.read else {
            // EXPLAIN observes the append from 17 to 18 on the initial table.
            assert_eq!(observed.table.payload().as_ref(), b"original-source-18");
            return Ok(ConnectorMvSourceWindow::Advanced);
        };
        assert_eq!(
            observed.table.payload().as_ref(),
            if read.partial {
                &b"prepared-source-to-18"[..]
            } else {
                &b"original-source-18"[..]
            }
        );
        read.windows.fetch_add(1, Ordering::SeqCst);
        Ok(read.window)
    }
    fn load_table(
        &self,
        _: ConnectorTableRequest,
        _: &mut ConnectorReadSchemaCreation<'_>,
    ) -> CompileResult<ConnectorTableMetadata> {
        panic!("no synchronous catalog fallback")
    }
    fn observed_read_references(
        &self,
        original: &ConnectorTableMetadata,
        _context: &ConnectorRequestContext,
    ) -> Result<(ConnectorReadReferenceFacts, bool), ConnectorError> {
        if original.identity == self.source_identity() {
            let partial = self.read.as_ref().is_some_and(|read| read.partial)
                && original.table.payload().as_ref() == b"original-source-18";
            return Ok((
                ConnectorReadReferenceFacts::try_new(
                    if partial { vec![18] } else { vec![17, 18] },
                    vec![],
                    vec![ConnectorReadNamedReference {
                        name: "main".into(),
                        kind: ConnectorReadReferenceKind::Branch,
                        snapshot_id: 18,
                    }],
                    Some(18),
                )?,
                !partial,
            ));
        }
        assert_eq!(original.identity, self.current.view.table);
        assert_eq!(original.table.payload().as_ref(), b"original-target-11");
        let snapshot = self.current.view.current_snapshot.unwrap();
        let facts = ConnectorReadReferenceFacts::try_new(
            self.publication_history
                .keys()
                .copied()
                .chain([snapshot])
                .collect(),
            vec![],
            vec![ConnectorReadNamedReference {
                name: "main".into(),
                kind: ConnectorReadReferenceKind::Branch,
                snapshot_id: snapshot,
            }],
            Some(snapshot),
        )?;
        Ok((facts, true))
    }
    fn exact_semantic_revision(
        &self,
        table: &novarocks_connector_types::ConnectorTableHandle,
        selector: ConnectorReadSelector,
    ) -> Result<ConnectorExactSemanticRevision, ConnectorError> {
        let source = match table.payload().as_ref() {
            b"original-source-18" | b"prepared-source-to-18" | b"prepared-source-from-17" => true,
            b"original-target-11" => false,
            _ => panic!("unknown original table revision request"),
        };
        let snapshot = match selector {
            ConnectorReadSelector::Current => match table.payload().as_ref() {
                b"prepared-source-from-17" => 17,
                _ if source => self.snapshot,
                _ => 11,
            },
            ConnectorReadSelector::SnapshotId(id) => id,
            _ => panic!("no other selector"),
        };
        assert!(if source {
            matches!(snapshot, 17 | 18)
        } else {
            snapshot == 11
        });
        let object = if source {
            if table.payload().as_ref() == b"original-source-18" {
                self.initial_object()
            } else {
                self.object()
            }
        } else {
            self.projection.source_revision().target_object_id.clone()
        };
        ConnectorExactSemanticRevision::try_from_table_object_and_snapshot(
            self.descriptor.connector_name.clone(),
            &object,
            Some(snapshot),
        )
    }
    fn read_selector_from_exact_revision(
        &self,
        table: &novarocks_connector_types::ConnectorTableHandle,
        revision: &ConnectorExactSemanticRevision,
    ) -> Result<ConnectorReadSelector, ConnectorError> {
        let source = match table.payload().as_ref() {
            b"original-source-18" | b"prepared-source-to-18" | b"prepared-source-from-17" => true,
            b"original-target-11" => false,
            _ => panic!("unknown original table revision selector request"),
        };
        let object = if source {
            if table.payload().as_ref() == b"original-source-18" {
                self.initial_object()
            } else {
                self.object()
            }
        } else {
            self.projection.source_revision().target_object_id.clone()
        };
        assert_eq!(revision.object_identity().value(), object.as_bytes());
        let Some(ConnectorCanonicalReadPoint::Snapshot(Some(id))) = revision.canonical_read_point()
        else {
            panic!("exact original table revision")
        };
        assert!(if source {
            matches!(id, 17 | 18)
        } else {
            id == 11
        });
        Ok(ConnectorReadSelector::SnapshotId(id))
    }
}
#[derive(Clone, Debug, Eq, PartialEq, Ord, PartialOrd)]
pub struct Column;
impl ColumnHandle for Column {}
#[derive(Debug)]
pub struct Split;
impl novarocks_connector_api::connector::read_stack::ConnectorSplit for Split {
    fn retained_size_in_bytes(&self) -> u64 {
        0
    }
}
impl TypedConnectorReadRuntime for SourceFixture {
    type Table = ();
    type Execution = ();
    type Column = Column;
    type Transaction = ();
    type Split = Split;
    fn binding(&self) -> &novarocks_connector_types::ConnectorReadBinding {
        &self.binding
    }
    fn transaction(&self) {}
}
impl TypedConnectorReadMetadata for SourceFixture {
    type PreparedSourceRead = ();
    type PreparedRelation = ();
    fn prepare_source_read<'a>(
        &'a self,
        _: &'a ConnectorSession,
        request: &'a ConnectorReadSourcePreparationRequest,
        _: &'a Arc<dyn ConnectorMetadataCpuPort>,
        _: &'a ConnectorOriginalResultScope,
        _: &'a mut Option<ConnectorProcessLocalPayload>,
    ) -> futures::future::BoxFuture<'a, Result<TypedConnectorPreparedSourceRead<()>, ConnectorError>>
    {
        Box::pin(async move {
            request
                .observed_source_facts()
                .validate_owner(&LocalConnectorBindingKey {
                    catalog_name: self.descriptor.catalog_name.clone(),
                    incarnation: self.epoch,
                })?;
            assert_eq!(
                request.name(),
                &SchemaTableName::try_new("sales", "orders").unwrap()
            );
            assert_eq!(request.object_id(), &self.object());
            assert_eq!(
                request.observed_table().payload().as_ref(),
                b"original-source-18"
            );
            let from = ConnectorExactSemanticRevision::try_from_table_object_and_snapshot(
                self.descriptor.connector_name.clone(),
                &self.object(),
                Some(17),
            )?;
            let to = ConnectorExactSemanticRevision::try_from_table_object_and_snapshot(
                self.descriptor.connector_name.clone(),
                &self.object(),
                Some(18),
            )?;
            if request.selection() == ConnectorReadSourceSelection::Snapshot(17) {
                assert!(!request.uses_current_schema());
                assert!(request.from_revision().is_none());
                assert_eq!(request.to_revision(), &from);
                self.historical_requests
                    .lock()
                    .unwrap()
                    .push(request.clone());
                let context = novarocks_catalog::test_support::test_request_context();
                let metadata = novarocks_catalog::connector::schema_creation::with_schema_creation(
                    &context,
                    |creation| self.metadata_for_projection(true, false, 17, creation),
                )
                .map_err(novarocks_catalog::connector::schema_creation::connector_schema_error)?;
                return Ok(TypedConnectorPreparedSourceRead::snapshot(
                    (),
                    Arc::new(metadata),
                ));
            }
            assert_eq!(
                request.selection(),
                ConnectorReadSourceSelection::ChangeWindow(ConnectorReadChangeWindow::new(17, 18))
            );
            assert!(request.uses_current_schema());
            assert_eq!(request.from_revision(), Some(&from));
            assert_eq!(request.to_revision(), &to);
            self.preparations.fetch_add(1, Ordering::SeqCst);
            self.requests.lock().unwrap().push(request.clone());
            let context = novarocks_catalog::test_support::test_request_context();
            let metadata = novarocks_catalog::connector::schema_creation::with_schema_creation(
                &context,
                |creation| self.metadata_for_projection(true, false, 18, creation),
            )
            .map_err(novarocks_catalog::connector::schema_creation::connector_schema_error)?;
            Ok(TypedConnectorPreparedSourceRead::change_window(
                (),
                ConnectorChangeWindowFacts::Difference {
                    negative_weight: ConnectorChangeWindowNegativeWeight::Absent,
                    partition_impact: ConnectorChangeWindowPartitionImpact::Unpartitioned,
                    volume: ConnectorChangeWindowVolume {
                        source_event_rows_upper_bound: 1,
                        source_data_file_bytes: 128,
                    },
                },
                Arc::new(metadata),
            ))
        })
    }
    fn project_prepared_source_read(
        &self,
        _: &ConnectorSession,
        _: &ConnectorReadSourcePreparationRequest,
        _: &(),
        _: ConnectorReadSourceProjection,
    ) -> Result<(), ConnectorError> {
        panic!("EXPLAIN must not open execution relations")
    }
    fn prepare_relation<'a>(
        &'a self,
        _: &'a ConnectorSession,
        _: &'a ConnectorReadRelationPreparationRequest,
    ) -> futures::future::BoxFuture<'a, Result<Option<()>, ConnectorError>> {
        panic!("no generic read preparation")
    }
    fn create_prepared_relation(
        &self,
        _: (),
    ) -> Result<Option<TypedConnectorReadOpenedRelation<()>>, ConnectorError> {
        panic!("no generic relation")
    }
    fn get_table_handle(
        &self,
        _: &ConnectorSession,
        _: &SchemaTableName,
        _: ConnectorReadRelationVersion,
        _: Option<&str>,
    ) -> Result<Option<()>, ConnectorError> {
        panic!("no Current relation fallback")
    }
    fn get_pinned_file_set_handle(
        &self,
        _: &ConnectorSession,
        _: &SchemaTableName,
        _: &ConnectorPinnedFileSet,
    ) -> Result<Option<()>, ConnectorError> {
        panic!("no pinned file set")
    }
    fn get_column_bindings(
        &self,
        _: &ConnectorSession,
        _: &(),
    ) -> Result<Vec<TypedConnectorReadColumnBinding<Column>>, ConnectorError> {
        panic!("EXPLAIN catalog comes from source metadata")
    }
    fn apply_filter(
        &self,
        _: &ConnectorSession,
        _: &(),
        _: &Constraint<Column>,
    ) -> TypedConnectorReadFilterResult<(), Column> {
        panic!("no runtime pushdown")
    }
    fn apply_projection(
        &self,
        _: &ConnectorSession,
        _: &(),
        _: &[Assignment<Column>],
    ) -> Result<Option<()>, ConnectorError> {
        panic!("no runtime projection")
    }
    fn apply_limit(
        &self,
        _: &ConnectorSession,
        _: &(),
        _: u64,
    ) -> Result<Option<TypedConnectorReadLimitApplication<()>>, ConnectorError> {
        panic!("no runtime limit")
    }
    fn get_system_table_plan(
        &self,
        _: &ConnectorSession,
        _: &SchemaTableName,
    ) -> Result<Option<TypedConnectorReadSystemTablePlan<()>>, ConnectorError> {
        panic!("no runtime metadata relation")
    }
    fn get_change_window_plan(
        &self,
        _: &ConnectorSession,
        _: &SchemaTableName,
        _: ConnectorReadChangeWindow,
    ) -> Result<Option<()>, ConnectorError> {
        panic!("EXPLAIN must reuse the original prepared source receipt")
    }
}
impl TypedConnectorSplitManager for SourceFixture {
    fn get_splits<'a>(
        &'a self,
        _: &'a ConnectorSession,
        _: &'a (),
        _: &'a [Assignment<Column>],
        _: &'a BTreeSet<Column>,
        _: &'a Constraint<Column>,
    ) -> futures::future::BoxFuture<
        'a,
        Result<Box<dyn TypedConnectorSplitSource<Self>>, ConnectorError>,
    > {
        panic!("EXPLAIN must never enumerate splits")
    }
}
struct SourceRequestFactory(Arc<ReadRuntimeAdapter<SourceFixture>>);
impl ConnectorReadRequestControlFactory for SourceRequestFactory {
    fn for_planning(
        &self,
        _: &ConnectorPlanningContext,
    ) -> Result<ConnectorReadRequestControl, ConnectorError> {
        Ok(ConnectorReadRequestControl::unsupported_attempt_access(
            self.0.clone(),
            self.0.clone(),
        ))
    }
}
struct NoEncoding;
impl ConnectorReadWireEncoder for NoEncoding {
    fn owner(&self) -> &str {
        "iceberg"
    }
    fn encode_relation_payload(
        &self,
        _: &ConnectorReadRelation,
    ) -> Result<ConnectorReadRelationPayload, ConnectorCodecError> {
        panic!("EXPLAIN does not freeze connector execution")
    }
    fn encode_column_payload(
        &self,
        _: &ConnectorReadColumnHandle,
    ) -> Result<ConnectorEncodedPayload, ConnectorCodecError> {
        panic!("EXPLAIN does not freeze columns")
    }
    fn encode_transaction_payload(
        &self,
        _: &ConnectorReadTransactionHandle,
    ) -> Result<ConnectorEncodedPayload, ConnectorCodecError> {
        panic!("EXPLAIN does not freeze transaction")
    }
    fn encode_split_payload(
        &self,
        _: &ConnectorReadSplit,
    ) -> Result<ConnectorReadSplitPayload, ConnectorCodecError> {
        panic!("EXPLAIN does not freeze splits")
    }
}
impl MvStorageObservationPort for SourceFixture {
    fn compare_source_mapping(
        &self,
        _: &ConnectorControlPlanningPin,
        metadata: &ConnectorTableMetadata,
        published: &[u8],
        current: &[u8],
        from: Option<i64>,
        context: &ConnectorRequestContext,
    ) -> Result<MvSourceMappingComparison, ConnectorError> {
        assert_eq!(from, Some(17));
        assert_eq!(published, b"old mapping");
        assert_eq!(current, b"extended mapping");
        if !self.observed_read_references(metadata, context)?.1 {
            return Ok(MvSourceMappingComparison::NeedHistory);
        }
        Ok(
            if self
                .read
                .as_ref()
                .unwrap()
                .changed_mapping
                .load(Ordering::SeqCst)
            {
                MvSourceMappingComparison::Changed
            } else {
                MvSourceMappingComparison::Same
            },
        )
    }

    fn observe_source_binding(
        &self,
        _: &ConnectorControlPlanningPin,
        metadata: &ConnectorTableMetadata,
        paths: &[MvSourceFieldPath],
        _: ConnectorRequestContext,
    ) -> Result<MvSourceBindingObservation, ConnectorError> {
        use novarocks_scalar_types::CanonicalFactWriter;

        let (initial, snapshot_id) = match metadata.table.payload().as_ref() {
            b"original-source-18" => (true, 18),
            b"prepared-source-from-17" => (false, 17),
            _ => panic!("source binding must use the original pin or a selected snapshot"),
        };
        let object_id = if initial {
            self.initial_object()
        } else {
            self.object()
        };
        let fields = self.observed_source_fields(initial);
        let mut path_fact = CanonicalFactWriter::new("fixture.mv.source-paths", 1);
        let mut type_fact = CanonicalFactWriter::new("fixture.mv.source-types", 1);
        path_fact.sequence(paths.len());
        type_fact.sequence(paths.len());
        let paths = paths
            .iter()
            .map(|path| {
                let [coordinate] = path.fields.as_slice() else {
                    panic!("expected a scalar path");
                };
                let field = &fields[usize::try_from(coordinate.ordinal).unwrap()];
                assert_eq!(field.name(), coordinate.name);
                path_fact.bytes(field.connector_field_id());
                path_fact.text(field.name());
                path_fact.boolean(path.whole_subtree);
                type_fact.bytes(&field.source_type().canonical_bytes());
                type_fact.boolean(field.nullable());
                let mut read_declaration = CanonicalFactWriter::new("fixture.mv.source-read", 1);
                read_declaration.bytes(field.connector_field_id());
                read_declaration.boolean(path.whole_subtree);
                MvSourcePathBinding {
                    fields: vec![MvSourceFieldBinding {
                        connector_field_id: field.connector_field_id().clone(),
                        required: !field.nullable(),
                        kind: MvSourceFieldKind::Scalar,
                    }],
                    leaf_type: field.source_type().clone(),
                    whole_subtree: path.whole_subtree,
                    read_declaration: MvSourceBindingFact::from_canonical_bytes(
                        read_declaration.finish(),
                    ),
                }
            })
            .collect();
        Ok(MvSourceBindingObservation {
            catalog_instance: self.descriptor.catalog_name.clone(),
            object_fact: MvSourceBindingFact::from_canonical_bytes(object_id.as_bytes().to_vec()),
            object_id,
            object_kind: MvSourceObjectKind::Table,
            paths,
            path_fact: MvSourceBindingFact::from_canonical_bytes(path_fact.finish()),
            type_fact: MvSourceBindingFact::from_canonical_bytes(type_fact.finish()),
            read_declarations_fact: MvSourceBindingFact::from_canonical_bytes(
                b"fixture-declarations".to_vec(),
            ),
            complete_name_mapping: self.read.as_ref().map(|read| {
                MvSourceBindingFact::from_canonical_bytes(if read.published {
                    b"extended mapping".to_vec()
                } else {
                    b"old mapping".to_vec()
                })
            }),
            endpoint_visibility: MvSourceEndpointVisibility::Unproven { snapshot_id },
        })
    }

    fn observe_current_storage_mapping(
        &self,
        _: &ConnectorControlPlanningPin,
        metadata: &ConnectorTableMetadata,
        requests: &[MvStorageColumnRequest],
        _: ConnectorRequestContext,
    ) -> Result<MvCurrentStorageMapping, ConnectorError> {
        assert_eq!(metadata.table.payload().as_ref(), b"original-target-11");
        let fields = self.target_fields();
        let columns = requests
            .iter()
            .map(|request| {
                let field = fields
                    .iter()
                    .map(|(_, field)| field)
                    .find(|field| field.connector_field_id() == &request.field_id)
                    .unwrap();
                MvObservedStorageMapping {
                    output_ordinal: request.output_ordinal,
                    field_id: request.field_id.clone(),
                    logical_type: request.logical_type.clone(),
                    storage_type: field.source_type().clone(),
                    storage_nullable: field.nullable(),
                    declaration: MvStorageColumnDeclaration {
                        read_type: request.logical_type.clone(),
                        write_type: request.logical_type.clone(),
                        connector_declaration: Bytes::from_static(b"fixture-storage"),
                        storage_format_version: 1,
                        encode_identity: Bytes::from_static(b"fixture-encode"),
                        decode_identity: Bytes::from_static(b"fixture-decode"),
                        content_contract: Bytes::from_static(b"fixture-content"),
                    },
                    pushdown: MvStoragePushdownClass::Identity,
                }
            })
            .collect();
        Ok(MvCurrentStorageMapping {
            target_object: self.current.view.object_id.clone(),
            target_version: self.current.view.metadata_version.clone(),
            columns,
        })
    }

    fn observe_source_schema(
        &self,
        _: &ConnectorControlPlanningPin,
        metadata: &ConnectorTableMetadata,
        context: ConnectorRequestContext,
    ) -> Result<novarocks_connector_api::connector::MvSourceSchemaObservation, ConnectorError> {
        if metadata.identity == self.current.view.table {
            return MvSourceSchemaObservation::try_new(
                metadata.identity.clone(),
                self.current.view.object_id.clone(),
                metadata.version.clone().unwrap(),
                MvSourceFormatVersion::V3,
                Some(11),
                true,
                self.target_fields()
                    .into_iter()
                    .map(|(_, field)| field)
                    .collect(),
                &context,
            );
        }
        let (initial, snapshot) = match metadata.table.payload().as_ref() {
            b"original-source-18" => (true, 18),
            b"prepared-source-to-18" => (true, 18),
            b"prepared-source-from-17" => (false, 17),
            _ => panic!("source schema must project the original pin or a retained snapshot"),
        };
        self.schema_projections.fetch_add(1, Ordering::SeqCst);
        novarocks_connector_api::connector::MvSourceSchemaObservation::try_new(
            metadata.identity.clone(),
            if initial {
                self.initial_object()
            } else {
                self.object()
            },
            metadata.version.clone().unwrap(),
            novarocks_connector_api::connector::MvSourceFormatVersion::V3,
            Some(snapshot),
            true,
            self.observed_source_fields(initial),
            &context,
        )
    }
    fn observe_refresh_base(
        &self,
        _: &ConnectorControlPlanningPin,
        metadata: &ConnectorTableMetadata,
        context: ConnectorRequestContext,
    ) -> Result<novarocks_connector_api::connector::MvRefreshBaseObservation, ConnectorError> {
        assert_eq!(metadata.identity, self.source_identity());
        novarocks_connector_api::connector::MvRefreshBaseObservation::try_new(
            metadata.identity.clone(),
            self.initial_object(),
            Some(self.snapshot),
            &context,
        )
    }
    fn observe_schema_validation(
        &self,
        _: &ConnectorControlPlanningPin,
        metadata: &ConnectorTableMetadata,
        context: ConnectorRequestContext,
    ) -> Result<novarocks_connector_api::connector::MvSchemaValidationObservation, ConnectorError>
    {
        let target = &self.projection.interpretation().target;
        novarocks_connector_api::connector::MvSchemaValidationObservation::try_new(
            metadata.identity.clone(),
            self.projection.source_revision().target_object_id.clone(),
            self.projection.metadata_version().clone(),
            Bytes::copy_from_slice(target.schema_version.as_bytes()),
            Bytes::copy_from_slice(target.partition_spec_version.as_bytes()),
            Bytes::copy_from_slice(target.sort_order_version.as_bytes()),
            true,
            self.target_fields(),
            vec![],
            &context,
        )
    }
    fn observe_refresh_target(
        &self,
        _: &ConnectorControlPlanningPin,
        metadata: &ConnectorTableMetadata,
        context: ConnectorRequestContext,
    ) -> Result<novarocks_connector_api::connector::MvRefreshTargetObservation, ConnectorError>
    {
        let fields = self
            .target_fields()
            .iter()
            .map(|(_, v)| i32::from(v.connector_field_id()[0]))
            .collect();
        novarocks_connector_api::connector::MvRefreshTargetObservation::try_new(
            metadata.identity.clone(),
            "original-target".into(),
            3,
            MvObservedPartitionSpec::new(0, vec![]),
            Some(11),
            BTreeMap::from([("main".into(), 11)]),
            fields,
            vec![11],
            BTreeMap::new(),
            &context,
        )
    }
    fn observe_created_target(
        &self,
        _: &ConnectorControlPlanningPin,
        _: &ConnectorTableMetadata,
        _: ConnectorRequestContext,
    ) -> Result<MvCreatedTargetObservation, ConnectorError> {
        panic!("EXPLAIN cannot create target")
    }
    fn observe_maintenance_metadata(
        &self,
        _: &ConnectorControlPlanningPin,
        _: &ConnectorTableMetadata,
        _: ConnectorRequestContext,
    ) -> Result<MvMaintenanceMetadataObservation, ConnectorError> {
        panic!("no maintenance during EXPLAIN")
    }
}
impl StatisticsReader for SourceFixture {
    fn descriptor(&self) -> &CatalogConnectorBinding {
        &self.descriptor
    }

    fn incarnation(&self) -> LocalConnectorBindingEpoch {
        self.epoch
    }

    fn read_statistics(
        &self,
        request: StatisticsReadRequest,
    ) -> Result<StatisticsEvidence, ConnectorError> {
        assert!(request.row_mutation_current.is_none() && request.narrowed_read.is_none());
        let retention = request
            .observed_source
            .as_ref()
            .expect("original statistics pin");
        retention.validate_owner(&LocalConnectorBindingKey {
            catalog_name: self.descriptor.catalog_name.clone(),
            incarnation: self.epoch,
        })?;
        let snapshot = **retention.value::<i64>(self.descriptor.catalog_name.as_str())?;
        self.cost_requests
            .lock()
            .unwrap()
            .push((snapshot, request.metrics.metrics().to_vec()));
        let (rows, bytes) = match (snapshot, request.table.payload().as_ref()) {
            (17, b"prepared-source-from-17") => (1, 128),
            (18, b"prepared-source-to-18" | b"original-source-18") => (2, 256),
            (11, b"original-target-11") => (
                self.current
                    .publication
                    .as_ref()
                    .and_then(|publication| publication.logical_result_rows)
                    .expect("fixture target row count"),
                128,
            ),
            _ => panic!("statistics do not describe the retained snapshot {snapshot}"),
        };
        let data_version = Self::statistics_version(snapshot);
        assert_eq!(request.data_version, data_version);
        let metrics = request
            .metrics
            .metrics()
            .iter()
            .map(|metric| {
                let count = match metric {
                    StatisticsMetric::RowCount => rows,
                    StatisticsMetric::DataFileBytes => bytes,
                    _ => panic!("unexpected manifest volume metric {metric:?}"),
                };
                (
                    metric.clone(),
                    StatisticsMetricState::Available(StatisticsMetricObservation::new(
                        StatisticsMetricValue::U64(count),
                        data_version.clone(),
                        StatisticsMetricSource::CurrentManifest,
                        StatisticsNumericNature::Exact,
                    )),
                )
            })
            .collect();
        StatisticsEvidence::try_new(
            data_version.clone(),
            StatisticsEvidenceRevision::new(data_version.as_bytes().clone()),
            StatisticsRowCoverage::AllVisibleRows,
            metrics,
        )
    }

    fn read_statistics_async(
        &self,
        request: StatisticsReadRequest,
    ) -> futures::future::BoxFuture<'_, Result<StatisticsEvidence, ConnectorError>> {
        Box::pin(async move { self.read_statistics(request) })
    }
}

impl ConnectorStatistics for SourceFixture {}

impl ConnectorViewMetadata for SourceFixture {
    fn descriptor(&self) -> &CatalogConnectorBinding {
        &self.descriptor
    }

    fn incarnation(&self) -> LocalConnectorBindingEpoch {
        self.epoch
    }

    fn view_capabilities(
        &self,
        _: ConnectorRequestContext,
    ) -> futures::future::BoxFuture<
        '_,
        Result<novarocks_connector_types::ConnectorViewCapabilities, ConnectorError>,
    > {
        Box::pin(async {
            Ok(novarocks_connector_types::ConnectorViewCapabilities {
                list: true,
                load: true,
                create: true,
                commit: true,
                drop: true,
                rename: true,
                storage_table: true,
            })
        })
    }

    fn preview_materialized_view_definition(
        &self,
        definition: &ConnectorViewDefinition,
        _: &novarocks_connector_types::ConnectorStorageTableIdentifier,
        _: &ConnectorRequestContext,
    ) -> Result<Arc<[ConnectorViewColumn]>, ConnectorError> {
        self.access
            .as_ref()
            .expect("only the access tests create a view")
            .previews
            .fetch_add(1, Ordering::SeqCst);
        Ok(definition.columns.clone())
    }

    fn list_view_page(
        &self,
        request: ConnectorViewPageRequest,
    ) -> futures::future::BoxFuture<
        '_,
        Result<novarocks_connector_types::ConnectorViewListPage, ConnectorError>,
    > {
        Box::pin(async move {
            assert_eq!(request.listing.namespace.namespace.as_ref(), "sales");
            let offset = match request.mode {
                ConnectorListingMode::Page(None) => 0,
                ConnectorListingMode::Page(Some(token)) if token.as_ref() == "next" => 2,
                _ => panic!("unexpected namespace cursor"),
            };
            self.pages.fetch_add(1, Ordering::SeqCst);
            if offset == 2
                && let Some(error) = &self.page_error
            {
                return Err(error.clone());
            }
            Ok(novarocks_connector_types::ConnectorViewListPage {
                views: self.inventory[offset..offset + 2]
                    .iter()
                    .map(|d| d.public_view.identity.clone())
                    .collect(),
                next_page_token: (offset == 0).then(|| Arc::from("next")),
            })
        })
    }
    fn current_view(
        &self,
        request: ConnectorViewRequest,
    ) -> futures::future::BoxFuture<'_, Result<Option<ConnectorCurrentView>, ConnectorError>> {
        Box::pin(async move {
            if !self.inventory.is_empty() {
                return Ok(self
                    .inventory
                    .iter()
                    .find(|d| d.public_view.identity == request.view)
                    .map(|d| d.public_view.clone()));
            }
            Ok(self
                .original_public_view(&request.view)
                .or_else(|| self.ordinary_view(&request.view)))
        })
    }

    fn view_exists(&self, request: ConnectorViewRequest) -> Result<bool, ConnectorError> {
        Ok(self.original_public_view(&request.view).is_some())
    }

    fn classify_view(
        &self,
        request: ConnectorViewRequest,
    ) -> Result<Option<ConnectorObjectKind>, ConnectorError> {
        Ok(self
            .original_public_view(&request.view)
            .map(|view| view.kind))
    }

    fn list_classified_views(
        &self,
        _: ConnectorListViewsRequest,
    ) -> Result<Vec<(ConnectorViewIdentity, ConnectorObjectKind)>, ConnectorError> {
        panic!("EXPLAIN does not enumerate views")
    }

    fn load_view(
        &self,
        _: ConnectorViewRequest,
        _: &mut ConnectorReadSchemaCreation<'_>,
    ) -> CompileResult<ConnectorViewMetadataValue> {
        panic!("EXPLAIN must use its original public view observation")
    }

    fn list_views(
        &self,
        _: ConnectorListViewsRequest,
    ) -> Result<Vec<ConnectorViewIdentity>, ConnectorError> {
        panic!("EXPLAIN does not enumerate views")
    }
}

impl ConnectorDocumentStorageObservation for SourceFixture {
    fn descriptor(&self) -> &CatalogConnectorBinding {
        &self.descriptor
    }
    fn incarnation(&self) -> LocalConnectorBindingEpoch {
        self.epoch
    }
    fn observe_keyed_documents(
        &self,
        request: KeyedDocumentObservationRequest,
    ) -> Result<KeyedDocumentView, KeyedDocumentReadError> {
        assert_eq!(request.target, self.current.view.table);
        assert_eq!(request.owner, self.current.view.owner);
        assert_eq!(request.object_id, self.current.view.object_id);
        assert_eq!(&request.catalog_handle, self.binding.catalog_handle());
        Ok(self.current.view.clone())
    }
    fn observe_keyed_documents_async(
        &self,
        request: KeyedDocumentObservationRequest,
    ) -> futures::future::BoxFuture<'_, Result<KeyedDocumentView, KeyedDocumentReadError>> {
        Box::pin(async move { self.observe_keyed_documents(request) })
    }
    fn project_keyed_documents_from_observed(
        &self,
        request: &KeyedDocumentDefinitionRequest,
        table: &ConnectorTableMetadata,
    ) -> Result<KeyedDocumentView, KeyedDocumentReadError> {
        if let Some(row) = self
            .inventory
            .iter()
            .find(|d| d.view.table == request.target)
        {
            assert_eq!(table.identity, request.target);
            assert_eq!(row.view.owner, request.owner);
            assert_eq!(&request.catalog_handle, self.binding.catalog_handle());
            self.storage_reads.fetch_add(1, Ordering::SeqCst);
            return Ok(row.view.clone());
        }
        assert_eq!(request.target, self.current.view.table);
        assert_eq!(request.owner, self.current.view.owner);
        assert_eq!(&request.catalog_handle, self.binding.catalog_handle());
        assert_eq!(table.identity, request.target);
        assert_eq!(table.table.payload().as_ref(), b"original-target-11");
        Ok(self.current.view.clone())
    }
    fn project_keyed_snapshot(
        &self,
        table: &ConnectorTableMetadata,
        snapshot_id: i64,
        include_private_records: bool,
        _: &ConnectorRequestContext,
    ) -> Result<Option<KeyedSnapshotObservation>, KeyedDocumentReadError> {
        assert_eq!(table.identity, self.current.view.table);
        assert_eq!(table.table.payload().as_ref(), b"original-target-11");
        assert!(include_private_records);
        Ok(self
            .publication_history
            .get(&snapshot_id)
            .cloned()
            .or_else(|| {
                crate::domain::test_admission::fixture_head_snapshot(
                    &self.current.view,
                    snapshot_id,
                )
            }))
    }
    fn observe_full_keyed_documents(
        &self,
        _: KeyedDocumentObservationRequest,
    ) -> Result<FullKeyedDocumentView, KeyedDocumentReadError> {
        panic!("no recovery in stable EXPLAIN")
    }
    fn decode_keyed_slot_change_evidence(
        &self,
        _: KeyedDocumentObservationRequest,
        _: ExternalMutationEvidence,
    ) -> Result<UnknownCommitEvidence, ConnectorError> {
        panic!("EXPLAIN has no effect")
    }
    fn resolve_keyed_commit(
        &self,
        _: KeyedDocumentObservationRequest,
        _: UnknownCommitEvidence,
    ) -> Result<CommitConclusion, ConnectorError> {
        panic!("EXPLAIN has no commit")
    }
    fn discover_documents(
        &self,
        _: ConnectorDocumentDiscoveryRequest,
    ) -> Result<ConnectorDocumentDiscoveryPage, ConnectorError> {
        panic!("no discovery")
    }
}

#[tokio::test]
async fn named_grace_skips_definition_and_quoted_catalog_on_initial_and_cached_reads() {
    use std::time::Duration;
    let mut source = SourceFixture::for_read(true);
    let read = Arc::get_mut(&mut source).unwrap().read.as_mut().unwrap();
    read.grace = true;
    read.definition = Some(r#"SELECT amount FROM absent.sales."orders$snapshots""#);
    let name = source.read_identity();
    source
        .with_read_catalog(
            Default::default(),
            Duration::from_secs(10),
            |catalog, bindings| async move {
                for _ in 0..2 {
                    assert!(
                        catalog
                            .storage()
                            .resolve_test_storage(name.clone())
                            .await
                            .unwrap()
                    );
                    assert!(
                        !bindings
                            .catalog
                            .has_catalog_qualification(&CatalogName::parse("absent").unwrap())
                    );
                    let nested = bindings.mv.mv_nested_view_reads();
                    assert_eq!(nested.len(), 1);
                    assert_eq!(nested.values().next().unwrap().sources_exact, None);
                }
            },
        )
        .await;
    assert_eq!(source.target_observations.load(Ordering::SeqCst), 1);
    assert_eq!(source.initial_observations.load(Ordering::SeqCst), 0);
    assert_eq!(source.schema_projections.load(Ordering::SeqCst), 0);
}

// Observe both the physical loads and the private binding tokens. A repeated
// name must not return a different reader's stored publication capability.
#[tokio::test]
async fn named_storage_freezes_the_input_and_authorizes_each_reader_separately() {
    use novarocks_connector_types::ConnectorIdentity;
    use novarocks_sql::compiler::{
        CatalogRelationOutcome, CheckSubject, SqlCapturedCatalogPreparation, SqlCompileControl,
    };
    use novarocks_sql::planning::catalog::table_binding_id;

    let bob = CheckSubject::Explicit(ConnectorIdentity::new("bob", vec![]).unwrap());
    let carol = CheckSubject::Explicit(ConnectorIdentity::new("carol", vec![]).unwrap());
    for denied in [bob.clone(), carol.clone()] {
        let mut source = SourceFixture::for_read(true);
        let fixture = Arc::get_mut(&mut source).unwrap();
        fixture.read.as_mut().unwrap().grace = true;
        fixture.denied_reader = Some(denied.clone());
        let sql = format!("SELECT * FROM {}", source.read_identity().fqn());
        let readers = [CheckSubject::Statement, bob.clone(), carol.clone()];
        let expected = readers.clone();
        source
            .with_read_catalog(
                Default::default(),
                std::time::Duration::from_secs(1),
                |catalog, bindings| async move {
                    let storage = catalog.storage();
                    let materializer = storage.relations.materializer().unwrap();
                    let context = storage.relations.access.connector_context();
                    let mut ids = Vec::new();
                    for subject in readers {
                        let preparation = SqlCapturedCatalogPreparation::try_new_for_storage(
                            novarocks_sql_parser::parser::parse_query(&sql).unwrap(),
                            Some("ice"),
                            "sales",
                            SqlCompileControl::unbounded(),
                            Default::default(),
                            subject.clone(),
                        )
                        .unwrap();
                        let [need] = preparation.needs() else {
                            panic!("one named MV")
                        };
                        assert_eq!(need.subject(), &subject);
                        for _ in 0..2 {
                            let result = storage
                                .resolve_view_storage(
                                    &materializer,
                                    need,
                                    false,
                                    true,
                                    &mut std::collections::HashSet::new(),
                                )
                                .await;
                            if subject == denied {
                                let Err(error) = result else {
                                    panic!("denied reader inherited a grant")
                                };
                                assert_eq!(
                                    error
                                        .source_failure()
                                        .unwrap()
                                        .downcast_ref::<ConnectorError>()
                                        .unwrap()
                                        .kind(),
                                    ConnectorErrorKind::PermissionDenied,
                                );
                                continue;
                            }
                            let fact = result.unwrap();
                            let CatalogRelationOutcome::Resolved(table) = fact.outcome() else {
                                panic!("eligible MV must use storage");
                            };
                            let id = table_binding_id(table);
                            let reader = bindings.context_for_binding(id, context).unwrap();
                            match &subject {
                                CheckSubject::Statement => assert!(reader.definer().is_none()),
                                CheckSubject::Explicit(owner) => {
                                    assert_eq!(reader.definer(), Some(owner))
                                }
                            }
                            ids.push(id);
                        }
                    }
                    assert_eq!(ids.len(), 4);
                    assert_eq!(ids[0], ids[1]);
                    assert_eq!(ids[2], ids[3]);
                    assert_ne!(ids[0], ids[2]);
                    let observations = bindings.mv.mv_nested_view_reads();
                    assert_eq!(observations[&ids[0]].snapshot, Some(11));
                    assert_eq!(observations[&ids[2]].snapshot, Some(11));
                },
            )
            .await;
        assert_eq!(*source.target_readers.lock().unwrap(), expected);
        assert_eq!(source.initial_observations.load(Ordering::SeqCst), 0);
    }
}

#[tokio::test]
async fn named_grace_requires_matching_version_time_and_intact_publication() {
    use std::time::Duration;
    for (changed, elapsed) in [
        (true, Duration::from_secs(1)),
        (false, Duration::from_secs(10) + Duration::from_nanos(1)),
    ] {
        let mut source = SourceFixture::for_read(false);
        let read = Arc::get_mut(&mut source).unwrap().read.as_mut().unwrap();
        read.grace = true;
        read.changed_version = changed;
        let name = source.read_identity();
        source
            .with_read_catalog(
                Default::default(),
                elapsed,
                |catalog, bindings| async move {
                    assert!(catalog.storage().resolve_test_storage(name).await.unwrap());
                    assert_eq!(
                        bindings
                            .mv
                            .mv_nested_view_reads()
                            .values()
                            .next()
                            .unwrap()
                            .sources_exact,
                        Some(!changed)
                    );
                },
            )
            .await;
        assert_eq!(source.initial_observations.load(Ordering::SeqCst), 1);
    }
    let mut source = SourceFixture::for_read(false);
    let fixture = Arc::get_mut(&mut source).unwrap();
    fixture.read.as_mut().unwrap().grace = true;
    fixture.current.view.current_records.clear();
    let name = source.read_identity();
    source
        .with_read_catalog(
            Default::default(),
            Duration::from_secs(1),
            |catalog, bindings| async move {
                assert!(catalog.storage().resolve_test_storage(name).await.is_err());
                assert!(bindings.mv.mv_nested_view_reads().is_empty());
            },
        )
        .await;
}

#[tokio::test]
async fn named_mapping_and_ancestry_share_one_completion_per_observed_table() {
    use ConnectorMvSourceWindow::{Advanced, Equivalent, Unproven};
    use std::time::Duration;
    for partial in [true, false] {
        for window in [Equivalent, Advanced, Unproven] {
            let mut source = SourceFixture::for_read(partial);
            Arc::get_mut(&mut source)
                .unwrap()
                .read
                .as_mut()
                .unwrap()
                .window = window;
            let name = source.read_identity();
            source
                .with_read_catalog(
                    Default::default(),
                    Duration::from_secs(1),
                    |catalog, _| async move {
                        assert_eq!(
                            catalog.storage().resolve_test_storage(name).await.unwrap(),
                            window == Equivalent
                        );
                    },
                )
                .await;
            let read = source.read.as_ref().unwrap();
            assert_eq!(
                read.completions.load(Ordering::SeqCst),
                usize::from(partial)
            );
            assert_eq!(
                read.windows.load(Ordering::SeqCst),
                if window == Unproven { 1 } else { 2 }
            );
        }
    }
}

#[tokio::test]
async fn named_history_completion_preserves_conflict_io_and_resource_errors() {
    use novarocks_sql::compiler::SqlCompileError;
    use std::time::Duration;
    for (kind, message) in [
        (
            ConnectorErrorKind::InvalidRequest,
            "observation version changed",
        ),
        (ConnectorErrorKind::Unavailable, "history I/O failed"),
        (
            ConnectorErrorKind::ResourceExhausted,
            "metadata CPU unavailable",
        ),
    ] {
        let mut source = SourceFixture::for_read(true);
        let error = ConnectorError::new(kind, message);
        Arc::get_mut(&mut source)
            .unwrap()
            .read
            .as_mut()
            .unwrap()
            .completion_error = Some(error.clone());
        let name = source.read_identity();
        source
            .with_read_catalog(
                Default::default(),
                Duration::from_secs(1),
                |catalog, _| async move {
                    let failure = catalog
                        .storage()
                        .resolve_test_storage(name)
                        .await
                        .unwrap_err();
                    if kind == ConnectorErrorKind::ResourceExhausted {
                        assert!(matches!(failure, SqlCompileError::ResourceExhausted));
                    } else {
                        assert_eq!(
                            failure
                                .source_failure()
                                .unwrap()
                                .downcast_ref::<ConnectorError>(),
                            Some(&error)
                        );
                    }
                },
            )
            .await;
        let read = source.read.as_ref().unwrap();
        assert_eq!(read.completions.load(Ordering::SeqCst), 1);
        assert_eq!(read.windows.load(Ordering::SeqCst), 0);
    }
}

#[tokio::test(flavor = "current_thread")]
async fn current_publication_does_not_visit_older_damaged_publications() {
    use crate::bindings::QueryTableBindingStore;
    use crate::domain::test_admission::fixture_head_snapshot;
    use crate::domain::view_read::observe_mv_storage_candidate_in_query;
    use crate::persistence::{
        identity::PublicationIdentity,
        keyed_documents::{build_view_keyed_versions, keyed_publication_document_set},
    };
    use novarocks_catalog::query_catalog::relation::load_statement_public_view;
    let mut source = SourceFixture::new(false);
    let fixture = Arc::get_mut(&mut source).unwrap();
    let current = &mut fixture.current;
    let mut prior_binding = current.versions.binding_document.clone();
    prior_binding.view.as_mut().unwrap().reset_operation_id = Some([7; 16]);
    let prior_versions = build_view_keyed_versions(
        &current.interpretation,
        prior_binding,
        current.versions.mapping_document.clone(),
        None,
    )
    .unwrap();
    assert_ne!(
        current.versions.binding.identity(),
        prior_versions.binding.identity()
    );
    let mut prior_publication = current.publication.clone().unwrap();
    prior_publication.publication_id = PublicationIdentity::try_new(vec![7; 16]).unwrap();
    prior_publication.definition_revision = prior_versions.definition_revision();
    prior_publication.interpretation_revision = prior_versions.interpretation_revision();
    let carrier = KeyedSnapshotObservation {
        snapshot_id: 7,
        records: keyed_publication_document_set(&prior_versions, &prior_publication)
            .unwrap()
            .records,
        ..fixture_head_snapshot(&current.view, 11).unwrap()
    };
    let replace = |snapshot_id, parent| KeyedSnapshotObservation {
        snapshot_id,
        parent: Some(parent),
        operation: ConnectorSnapshotOperation::Replace,
        refresh_state: Ok(None),
        records: Vec::new(),
        ..carrier.clone()
    };
    let malformed = KeyedSnapshotObservation {
        snapshot_id: 10,
        refresh_state: Err(ConnectorError::new(
            ConnectorErrorKind::CorruptData,
            "fixture historical refresh-state damage",
        )),
        ..carrier.clone()
    };
    fixture.publication_history = BTreeMap::from([
        (7, carrier.clone()),
        (8, replace(8, 7)),
        (9, replace(9, 8)),
        (10, malformed),
    ]);
    current.view.versions.extend(
        prior_versions
            .versions()
            .into_iter()
            .map(|version| (version.identity(), version)),
    );
    let public_identity = current.public_view.identity.clone();
    let head_publication = current.publication.as_ref().unwrap().publication_id.clone();

    let context = novarocks_catalog::test_support::test_request_context();
    let host = source.control_host();
    let planning =
        novarocks_catalog::connector::metadata_binding_typed(host.as_ref(), "ice").unwrap();
    let bindings = QueryTableBindingStore::try_new().unwrap();
    let view = load_statement_public_view(&bindings, &planning, &public_identity, context.clone())
        .await
        .unwrap()
        .unwrap();
    let [column] = view.definition.columns.as_ref() else {
        panic!("the fixture's public view must retain the single mapped output");
    };
    assert_eq!(column.name.as_ref(), "amount");
    assert_eq!(column.value_type.data_type(), &DataType::Float64);
    let head =
        observe_mv_storage_candidate_in_query(&view, &bindings, context.clone(), None, |_| true)
            .await
            .unwrap()
            .unwrap();
    assert_eq!(head.current.scan_snapshot, Some(11));
    assert_eq!(
        head.current.servable_publication().unwrap().publication_id,
        head_publication
    );
    assert_ne!(head_publication, prior_publication.publication_id);

    let second = observe_mv_storage_candidate_in_query(&view, &bindings, context, None, |_| true)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(second.current.scan_snapshot, Some(11));
    assert_eq!(source.target_observations.load(Ordering::SeqCst), 1);
}

#[tokio::test(flavor = "current_thread")]
async fn original_explain_union_occurrences_prepare_once_across_a_and_b_without_splits() {
    explain_counted(false).await;
}
#[tokio::test(flavor = "current_thread")]
async fn original_explain_self_join_binds_one_window_for_both_occurrences() {
    explain_counted(true).await;
}
#[tokio::test(flavor = "current_thread")]
async fn explain_reports_public_view_for_catalog_and_full_analysis_failures() {
    for (expr, reason) in [
        ("mystery '1'", "mystery"),
        ("CAST(NULL AS DECIMAL(39,0))", "DECIMAL precision"),
    ] {
        let sql = format!("SELECT {expr} AS v FROM ice.sales.orders");
        let source = SourceFixture::with_definition(false, Some(&sql));
        assert_eq!(source.view_name(), "v_mv");
        assert_eq!(
            source.projection.source_revision().target.table.as_ref(),
            "mv"
        );
        let mut fixture = Fixture::with_source_explain(
            Some(novarocks_sql::compiler::ExplainLevel::Verbose),
            Some(source.clone()),
        )
        .await;
        let rows = match fixture.business().await {
            Ok(StatementActionValue::Local(rows)) => rows,
            Err(error) => panic!("expected an invalid definition: {error:?}"),
            _ => panic!("expected local EXPLAIN rows"),
        };
        let mut cursor = rows.into_cursor();
        let mut output = [0; 4096];
        let rendered = cursor.step(&mut output).unwrap();
        assert!(rendered.completed_rows >= 2);
        let mut bytes = &output[..];
        let mut row = || {
            let len = u32::from_le_bytes(bytes[..4].try_into().unwrap()) as usize;
            let values: Vec<String> = serde_json::from_slice(&bytes[4..4 + len]).unwrap();
            bytes = &bytes[4 + len..];
            values
        };
        assert_eq!(row(), ["MV refresh: InvalidDefinition"]);
        let diagnostic = row().remove(0);
        assert!(diagnostic.contains("ice.sales.v_mv"), "{diagnostic}");
        assert!(diagnostic.contains(reason), "{diagnostic}");
        assert!(diagnostic.contains(" at 1:"), "{diagnostic}");
        assert_eq!(source.preparations.load(Ordering::SeqCst), 0);
        drop(cursor);
        fixture.close().await;
    }
}

#[tokio::test(flavor = "current_thread")]
async fn original_explain_classifies_initial_definition_drift_without_preparing_frozen_to() {
    for (drift, expected) in [
        (
            #[cfg(test)]
            InitialSourceSchema::MissingBoundField,
            "MV refresh: InvalidDefinition",
        ),
        (
            #[cfg(test)]
            InitialSourceSchema::ChangedBoundType,
            "MV refresh: InvalidDefinition",
        ),
        (
            InitialSourceSchema::ReplacedObject,
            "MV refresh: FullReplace",
        ),
    ] {
        let mut source = SourceFixture::new(false);
        Arc::get_mut(&mut source).unwrap().initial_schema = drift;
        let mut fixture = Fixture::with_source_explain(
            Some(novarocks_sql::compiler::ExplainLevel::Verbose),
            Some(source.clone()),
        )
        .await;
        let result = fixture.business().await;
        let rows = match result {
            Ok(StatementActionValue::Local(rows)) => rows,
            Err(error) => panic!("definition drift must render EXPLAIN for {drift:?}: {error:?}"),
            _ => panic!("definition drift must render local rows for {drift:?}"),
        };
        let state = fixture.state.as_ref().unwrap();
        assert!(
            state.local_health().is_none(),
            "definition refusal is not backend health"
        );
        let mut cursor = rows.into_cursor();
        let mut output = [0; 4096];
        let rendered = cursor.step(&mut output).unwrap();
        assert!(rendered.completed_rows > 0);
        let first_row_len = u32::from_le_bytes(output[..4].try_into().unwrap()) as usize;
        let first_row: Vec<String> = serde_json::from_slice(&output[4..4 + first_row_len]).unwrap();
        assert_eq!(first_row, [expected], "{drift:?}");
        assert_eq!(source.initial_observations.load(Ordering::SeqCst), 1);
        assert_eq!(source.preparations.load(Ordering::SeqCst), 0);
        assert!(source.requests.lock().unwrap().is_empty());
        drop(cursor);
        fixture.close().await;
    }
}

#[tokio::test(flavor = "current_thread")]
async fn original_explain_uses_initial_schema_for_admission_and_frozen_to_for_reads() {
    explain_counted_with_initial_schema(false, InitialSourceSchema::UnrelatedField).await;
}

#[cfg(test)]
async fn explain_counted(self_join: bool) {
    explain_counted_with_initial_schema(self_join, InitialSourceSchema::Original).await;
}
#[cfg(test)]
async fn explain_counted_with_initial_schema(self_join: bool, initial_schema: InitialSourceSchema) {
    let mut source = SourceFixture::new(self_join);
    Arc::get_mut(&mut source).unwrap().initial_schema = initial_schema;
    let mut fixture = Fixture::with_source_explain(
        Some(novarocks_sql::compiler::ExplainLevel::Verbose),
        Some(source.clone()),
    )
    .await;
    let result = fixture.business().await;
    let state = fixture.state.as_ref().unwrap();
    assert!(state.local_health().is_none());
    let explain = state.explain.as_ref().unwrap();
    match explain.result.as_ref() {
        Some(Ok(MvRefreshPreparationOutput::Explain(_))) => {}
        Some(Err(error)) => panic!("original EXPLAIN preparation failed: {error}"),
        _ => panic!("original EXPLAIN did not return its rendered plan"),
    }
    let Ok(StatementActionValue::Local(rows)) = &result else {
        panic!("original EXPLAIN must transfer its rendered Local result")
    };
    assert!(rows.row_count() > 0);
    assert_eq!(
        rows.columns().map(|column| column.name).collect::<Vec<_>>(),
        ["Explain String"]
    );
    assert_eq!(
        source.initial_observations.load(Ordering::SeqCst),
        1,
        "actual source metadata callback must pin the object once"
    );
    assert_eq!(
        source.preparations.load(Ordering::SeqCst),
        1,
        "A, B and each occurrence must reuse one actual public-adapter preparation callback"
    );
    assert!(
        source.schema_projections.load(Ordering::SeqCst) >= 2,
        "each D occurrence must consume To schema"
    );
    // EXPLAIN reached B's final exact overlays; A's production policy helper
    // is a different caller. Exercise that actual helper against this SAME
    // original gate/receipt, once for each original D occurrence.
    let from = source.requests.lock().unwrap()[0]
        .from_revision()
        .unwrap()
        .clone();
    let context = source.captured_context.lock().unwrap().take().unwrap();
    let table = novarocks_catalog_types::naming::TableIdentity::new("ice", "sales", "orders");
    if initial_schema == InitialSourceSchema::UnrelatedField {
        let io = explain.reader.original_io_for_test();
        let captured = io.captured_sources().require(&table).unwrap();
        assert!(
            captured
                .observed
                .schema()
                .field_with_name("unrelated_current")
                .is_ok()
        );
        assert!(
            captured
                .metadata()
                .unwrap()
                .schema()
                .field_with_name("unrelated_current")
                .is_ok()
        );
        assert_eq!(
            captured.metadata().unwrap().table.payload().as_ref(),
            b"prepared-source-to-18",
        );
        // The same fake Connector projects the retained source facts; this call
        // cannot load metadata or start SourceRead work (both callbacks panic).
        let actual_read_schema = io
            .schema(
                fixture.explain_ports.as_ref().unwrap(),
                source.projection.binding().occurrences[0].occurrence_id,
                &context,
            )
            .await
            .unwrap();
        assert!(
            actual_read_schema
                .fields()
                .iter()
                .any(|field| field.name == "unrelated_current")
        );
    }
    let projections_before = source.schema_projections.load(Ordering::SeqCst);
    let mut occurrences = BTreeSet::new();
    for occurrence in &source.projection.binding().occurrences {
        let (window_facts,observation)=crate::domain::refresh::rewrite_context::project_prepared_change_window_for_table_original(
            explain.reader.original_io_for_test(),source.as_ref(),occurrence.occurrence_id,&from,17,18,&context,
        ).unwrap();
        assert!(matches!(
            window_facts,
            ConnectorChangeWindowFacts::Difference {
                negative_weight: ConnectorChangeWindowNegativeWeight::Absent,
                ..
            }
        ));
        crate::domain::refresh::schema_contract::validate_relation_occurrence_schema(
            occurrence,
            &observation,
        )
        .unwrap();
        assert!(occurrences.insert(occurrence.occurrence_id));
    }
    assert_eq!(occurrences, BTreeSet::from([0, 1]));
    assert_eq!(
        source.schema_projections.load(Ordering::SeqCst),
        projections_before + 2
    );
    assert_eq!(
        source.preparations.load(Ordering::SeqCst),
        1,
        "A may only project B's original completed receipt"
    );
    drop(context);
    {
        let statistics = source.cost_requests.lock().unwrap();
        for id in [17, 18] {
            let volumes = statistics
                .iter()
                .filter(|(snapshot, _)| *snapshot == id)
                .collect::<Vec<_>>();
            assert_eq!(
                volumes.len(),
                1,
                "each observed endpoint serves both occurrences and all candidates: {statistics:?}"
            );
            assert_eq!(
                volumes[0].1,
                [StatisticsMetric::RowCount, StatisticsMetric::DataFileBytes]
            );
        }
    }
    {
        let history = source.historical_requests.lock().unwrap();
        let [read] = history.as_slice() else {
            panic!(
                "cost comparison must obtain one exact historical snapshot for the repeated table"
            );
        };
        assert_eq!(read.selection(), ConnectorReadSourceSelection::Snapshot(17));
        assert_eq!(read.to_revision(), &from);
        assert_eq!(read.object_id(), &source.object());
    }
    {
        let requests = source.requests.lock().unwrap();
        assert_eq!(requests.len(), 1);
        assert_eq!(
            requests[0].from_revision().unwrap().canonical_read_point(),
            Some(ConnectorCanonicalReadPoint::Snapshot(Some(17)))
        );
        assert_eq!(
            requests[0].to_revision().canonical_read_point(),
            Some(ConnectorCanonicalReadPoint::Snapshot(Some(18)))
        );
    }
    drop(result);
    fixture.close().await;
}

#[cfg(test)]
pub(crate) struct ReadCatalog {
    access:
        novarocks_query::preparation::CompilationAccess<crate::bindings::QueryTableBindingStore>,
    views:
        Result<novarocks_query::view::LocalViewSnapshot, novarocks_sql::compiler::SqlCompileError>,
    time: novarocks_scalar_types::StatementTimeEnvironment,
    index: crate::rewrite_index::RewriteIndex,
    constants: novarocks_query::preparation::required_constant_eval::RequiredConstantInterpreter,
    control: Arc<novarocks_catalog::ConnectorControlHost>,
    observation: Arc<SourceFixture>,
    functions: crate::view_storage::ViewReadFunctions,
    service: novarocks_catalog::query_catalog::QueryCatalogService,
    system: Arc<novarocks_query::system_tables::SystemTableRegistry>,
    resolving: tokio::sync::Mutex<()>,
}
#[cfg(test)]
impl ReadCatalog {
    pub(crate) fn storage(&self) -> crate::view_storage::StorageReader<'_> {
        crate::view_storage::StorageReader {
            relations: novarocks_catalog::query_materializer::RelationInputs {
                access: &self.access,
                control: &self.control,
                service: &self.service,
                overlays: &[],
                application: None,
                views: &self.views,
                system: &self.system,
            },
            resolving: &self.resolving,
            functions: Some(&self.functions),
            observation: self.observation.as_ref(),
            required_constants: &self.constants,
            materialized_views: &self.index,
            planning: None,
            statement_time: Some(self.time),
        }
    }
}
