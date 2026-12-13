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

//! Application-side freezing for optional materialized-view rewrite.
//!
//! Repository enumeration and connector metadata reads belong here. The SQL
//! compiler receives the resulting immutable definition index and owns all
//! candidate parse/analyze/statistics/selection work.

use std::{
    collections::{BTreeMap, HashSet},
    sync::Arc,
};

use crate::catalog_application::query_bindings::{QueryTableBindingKey, QueryTableBindingStore};
use crate::catalog_application::query_catalog::CatalogResolutionError;
use crate::mv::domain::readiness::MvCandidateReader;
use crate::mv::domain::refresh::definition::read_stored_mv_query;
use crate::query_execution::completion_facts::CoordinatorCatalogFacts;
use novarocks_catalog_types::naming::TableIdentity;
use novarocks_failure_types::{FailureClass, FailureProjection};
use novarocks_mv::persistence::{
    documents::MvDocumentError, exact_revision::restore_exact_query_revision,
    keyed_documents::MvKeyedObservedCurrentDocuments, keyed_documents::StoredKeyedMvProjection,
};
use novarocks_sql::compiler::{
    MaterializedViewFact, MaterializedViewNeed, SqlCompileError, SqlMvDefinitionResolutionContext,
    SqlMvRelationOccurrenceId, SqlMvRewriteBaseTableFacts, SqlMvRewriteDefinitionFacts,
    SqlMvRewritePublicationInput, SqlMvRewritePublicationRelation, SqlMvRewriteSelectionFacts,
    SqlMvRewriteSourceOccurrenceFacts,
};

/// Freeze the optional rewrite facts for exactly one SQL completion need.
///
/// The repository can only enumerate a request-local inventory, so this
/// function filters it before any connector or storage observation. A
/// definition is relevant only when all of its base relations occur in the
/// need: SQL rejects a fact containing an unrequested base relation, and a
/// partial match would otherwise make that compiler contract ambiguous.
///
/// Optional inventory or candidate failures leave the original SQL plan
/// available. Statement control and resource failures keep their typed outcome.
pub(crate) async fn freeze_materialized_view_fact_with_ports_async(
    need: &MaterializedViewNeed,
    candidate_reader: &MvCandidateReader,
    _connector_control: &novarocks_catalog::ConnectorControlHost,
    bindings: &QueryTableBindingStore,
    catalog_facts: Option<&CoordinatorCatalogFacts>,
    context: &novarocks_connector_api::connector::ConnectorRequestContext,
) -> Result<MaterializedViewFact, SqlCompileError> {
    check_rewrite_request(context)?;
    let definitions = candidate_reader.list_candidate_definitions_async().await;
    let definitions = match definitions {
        Ok(definitions) => definitions,
        Err(error) => {
            if let Some(cause) = error.original_failure()
                && matches!(
                    cause.failure_fact().class(),
                    FailureClass::Control | FailureClass::Resource
                )
            {
                return Err(SqlCompileError::CompilationSource(cause.clone()));
            }
            check_rewrite_request(context)?;
            tracing::debug!(error = %error, "skip MV rewrite discovery because the inventory is unavailable");
            return Ok(MaterializedViewFact::missing(
                need,
                "materialized-view rewrite inventory is unavailable",
            )
            .expect("a static MV inventory diagnostic is non-empty"));
        }
    };
    check_rewrite_request(context)?;
    let requested_relations = need
        .referenced_relations()
        .iter()
        .map(novarocks_catalog_types::naming::TableIdentity::fqn)
        .collect::<HashSet<_>>();
    let mut requested_physical = requested_relations.clone();
    {
        let observed = bindings.mv_view_reads.lock().await;
        for relation in need.referenced_relations() {
            if let Some(Some(read)) = observed.get(relation) {
                let physical = &read.current.view.table;
                requested_physical.insert(format!(
                    "{}.{}.{}",
                    physical.instance_id.as_str(),
                    physical.namespace,
                    physical.table
                ));
            }
        }
    }
    let relevant = definitions.into_iter().filter(|definition| {
        candidate_base_tables_are_requested(&definition_base_names(definition), &requested_physical)
    });
    let mut accepted = Vec::new();
    for definition in relevant {
        let identity = definition.mv_id.to_string();
        if let Some(facts) = accept_mv_rewrite_candidate(
            &identity,
            freeze_mv_rewrite_definition_async(catalog_facts, definition, &requested_relations)
                .await,
        )? {
            accepted.push(facts);
        }
    }
    check_rewrite_request(context)?;
    Ok(MaterializedViewFact::observed(need, accepted))
}

fn check_rewrite_request(
    context: &novarocks_connector_api::connector::ConnectorRequestContext,
) -> Result<(), SqlCompileError> {
    use novarocks_connector_api::connector::ConnectorOperationControl;

    context
        .original_operation_control()
        .check_active()
        .map_err(|error| CatalogResolutionError::from_connector(error).into_compile())
}

#[derive(Debug)]
enum MvRewriteDefinitionError {
    Unavailable(String),
    CatalogRead(SqlCompileError),
    PublicationRecord(MvDocumentError),
    StoredDefinition(novarocks_sql::analyze_error::AnalyzeError),
    Statement(SqlCompileError),
}

impl From<SqlCompileError> for MvRewriteDefinitionError {
    fn from(error: SqlCompileError) -> Self {
        if is_statement_control_failure(&error) {
            Self::Statement(error)
        } else {
            Self::CatalogRead(error)
        }
    }
}

pub(crate) fn is_statement_control_failure(error: &SqlCompileError) -> bool {
    matches!(
        error,
        SqlCompileError::Cancelled
            | SqlCompileError::DeadlineExceeded
            | SqlCompileError::ResourceExhausted
    ) || matches!(
        error,
        SqlCompileError::Analyze(cause) if cause.control_error().is_some()
    ) || matches!(
        error,
        SqlCompileError::CompilationSource(cause)
            if matches!(cause.failure_fact().class(), FailureClass::Control | FailureClass::Resource)
    )
}

impl From<novarocks_connector_types::ConnectorError> for MvRewriteDefinitionError {
    fn from(error: novarocks_connector_types::ConnectorError) -> Self {
        CatalogResolutionError::from_connector(error).into()
    }
}

impl From<CatalogResolutionError> for MvRewriteDefinitionError {
    fn from(error: CatalogResolutionError) -> Self {
        error.into_compile().into()
    }
}

impl From<MvDocumentError> for MvRewriteDefinitionError {
    fn from(error: MvDocumentError) -> Self {
        match error {
            MvDocumentError::Connector(error)
            | MvDocumentError::KeyedStorage(
                novarocks_connector_api::connector::KeyedDocumentReadError::Invalid(error),
            ) => error.into(),
            other => Self::PublicationRecord(other),
        }
    }
}
impl From<String> for MvRewriteDefinitionError {
    fn from(message: String) -> Self {
        Self::Unavailable(message)
    }
}
impl From<&str> for MvRewriteDefinitionError {
    fn from(message: &str) -> Self {
        Self::Unavailable(message.into())
    }
}

fn accept_mv_rewrite_candidate(
    identity: &str,
    result: Result<SqlMvRewriteDefinitionFacts, MvRewriteDefinitionError>,
) -> Result<Option<SqlMvRewriteDefinitionFacts>, SqlCompileError> {
    match result {
        Ok(facts) => Ok(Some(facts)),
        Err(MvRewriteDefinitionError::Statement(error)) => Err(error),
        Err(MvRewriteDefinitionError::StoredDefinition(error)) => {
            let public = error.to_user_error(None);
            tracing::warn!(candidate = identity,
                mv = ?error.stored_definition().map(|definition| definition.name()),
                error_code = public.code().as_str(), error = public.message(),
                "skip invalid stored MV rewrite definition");
            Ok(None)
        }
        Err(MvRewriteDefinitionError::CatalogRead(error)) => {
            tracing::debug!(candidate = identity, %error, "skip unavailable MV rewrite read");
            Ok(None)
        }
        Err(MvRewriteDefinitionError::PublicationRecord(error)) => {
            tracing::debug!(candidate = identity, %error, "skip invalid MV rewrite publication");
            Ok(None)
        }
        Err(MvRewriteDefinitionError::Unavailable(error)) => {
            let diagnostic = novarocks_mv::candidate::CandidateDiagnostic::new(identity, error);
            tracing::debug!(
                candidate = diagnostic.identity(),
                error = diagnostic.message(),
                "skip unavailable MV rewrite candidate"
            );
            Ok(None)
        }
    }
}

fn candidate_base_tables_are_requested(
    base_table_refs: &[String],
    requested_relations: &HashSet<String>,
) -> bool {
    !base_table_refs.is_empty()
        && base_table_refs
            .iter()
            .all(|base_table| requested_relations.contains(base_table))
}

fn definition_base_names(projection: &StoredKeyedMvProjection) -> Vec<String> {
    projection
        .facts
        .binding()
        .occurrences
        .iter()
        .map(occurrence_table)
        .map(|table| table.fqn())
        .collect()
}

fn occurrence_table(
    occurrence: &novarocks_mv::persistence::codec::BindingOccurrence,
) -> TableIdentity {
    TableIdentity {
        catalog: occurrence.catalog_at_binding.clone(),
        namespace: occurrence.namespace_at_binding.clone(),
        table: occurrence.relation_at_binding.clone(),
    }
}

async fn freeze_mv_rewrite_definition_async(
    catalog: Option<&CoordinatorCatalogFacts>,
    projection: StoredKeyedMvProjection,
    original_requests: &HashSet<String>,
) -> Result<SqlMvRewriteDefinitionFacts, MvRewriteDefinitionError> {
    let indexed = projection.facts.public_view();
    let catalog = catalog.ok_or("MV rewrite has no original catalog fact owner")?;
    let read = catalog
        .qualify_indexed_view_storage(indexed)
        .await?
        .ok_or("MV publication is ineligible for this read")?;
    let frozen = &read.current;
    let public = &frozen.public_view;
    if frozen.view.object_id != projection.facts.source_revision().target_object_id
        || public.version.uuid != indexed.version.uuid
    {
        return Err("MV rewrite inventory and current public object differ".into());
    }
    let published = &frozen.versions.binding_document;
    let mut requested_relations = Vec::new();
    let sources = published
        .occurrences
        .iter()
        .map(|occurrence| {
            let revision = read
                .sources
                .get(&occurrence.occurrence_id)
                .ok_or("MV rewrite source has no exact statement observation")?;
            let physical = occurrence_table(occurrence);
            requested_relations.push(
                revision
                    .public_alias
                    .clone()
                    .unwrap_or_else(|| physical.clone()),
            );
            let state = if revision.current == revision.from || !revision.same_content {
                SqlMvRewriteBaseTableFacts::resolved(revision.current.clone())
            } else {
                SqlMvRewriteBaseTableFacts::resolved_replace_only(
                    revision.current.clone(),
                    revision.from.clone(),
                )?
            };
            SqlMvRewriteSourceOccurrenceFacts::try_new(
                SqlMvRelationOccurrenceId::new(occurrence.occurrence_id),
                physical,
                occurrence.qualifier_at_binding.clone(),
                Some(revision.from.clone()),
                state,
            )
        })
        .collect::<Result<Vec<_>, String>>()?;
    let definition = &frozen.definition;
    if requested_relations
        .iter()
        .any(|relation| !original_requests.contains(&relation.fqn()))
    {
        return Err("MV definition sources do not belong to the original catalog needs".into());
    }
    let identity = TableIdentity::new(
        public.identity.instance_id.as_str(),
        &public.identity.namespace,
        &public.identity.view,
    );
    let query = read_stored_mv_query(&definition.query.effective_sql, &identity)
        .map_err(MvRewriteDefinitionError::StoredDefinition)?;
    novarocks_mv::persistence::aggregate_bindings::validate_published_aggregate_contracts(
        &frozen.interpretation,
    )?;
    let selection =
        freeze_mv_rewrite_selection(frozen, read.revision.clone(), Some(&read.sources))?;
    let target = &frozen.view.table;
    let definition_facts = SqlMvRewriteDefinitionFacts::try_new(
        projection.mv_id,
        *frozen.versions.definition_revision().as_bytes(),
        query,
        SqlMvDefinitionResolutionContext::try_new(
            definition.query.resolution.default_catalog.clone(),
            definition.query.resolution.default_namespace.clone(),
        )?,
        read.revision
            .object_identity()
            .provider()
            .as_str()
            .to_string(),
        Some(TableIdentity::new(
            target.instance_id.as_str(),
            &target.namespace,
            &target.table,
        )),
        sources,
    )?
    .with_selection_facts(selection)?
    .with_frozen_target(read.storage_table.clone(), &read.revision)?
    .with_publication_output_mapping(
        identity.table,
        &read.storage_names,
        read.definition_relations.clone(),
        requested_relations,
    )?;
    Ok(definition_facts)
}

pub(crate) fn bind_publication_snapshot(
    bindings: &QueryTableBindingStore,
    planning: &novarocks_connector_api::connector::ConnectorControlPlanningPin,
    original: &novarocks_connector_api::connector::ConnectorTableMetadata,
    view: &novarocks_connector_api::connector::KeyedDocumentView,
    snapshot: i64,
    revision: &novarocks_connector_types::ConnectorExactSemanticRevision,
    context: &novarocks_connector_api::connector::ConnectorRequestContext,
) -> Result<novarocks_sql::planning::catalog::ResolvedAnalyzerTable, SqlCompileError> {
    use crate::catalog_application::query_bindings::QueryTableBindingAdmission;
    use crate::catalog_application::query_catalog::connector_table_materialization_from_metadata;
    use crate::catalog_application::query_materializer::connector_query_binding_from_materialization;
    use crate::connector::schema_creation;
    use crate::mv::domain::view_read::provider_error;
    use novarocks_connector_types::ConnectorReadSelector;

    let provider = planning.binding().metadata();
    let projected = schema_creation::with_schema_creation(context, |creation| {
        provider.create_observed_snapshot(original, snapshot, context, creation)
    })
    .map_err(|error| provider_error(schema_creation::connector_schema_error(error)))?;
    let selector = provider
        .read_selector_from_exact_revision(&projected.table, revision)
        .map_err(provider_error)?;
    if projected.identity != original.identity
        || projected.source_read_facts().is_none()
        || selector != ConnectorReadSelector::SnapshotId(snapshot)
        || &provider
            .exact_semantic_revision(&original.table, ConnectorReadSelector::SnapshotId(snapshot))
            .map_err(provider_error)?
            != revision
        || projected.version != original.version
    {
        return Err(SqlCompileError::Compilation(
            "MV snapshot projection changed the exact original read".into(),
        ));
    }
    let table = &projected.identity;
    let key = QueryTableBindingKey::mv_rewrite_snapshot(
        table,
        planning.control_runtime_id(),
        view.object_id.clone(),
        snapshot,
        view.metadata_version.digest(),
    );
    let catalog = table.instance_id.clone();
    let namespace = table.namespace.clone();
    let name = table.table.clone();
    let mut materialization =
        connector_table_materialization_from_metadata(projected, planning.clone())
            .map_err(SqlCompileError::Compilation)?;
    materialization.read_selector = selector;
    let id = bindings
        .resolve_or_insert_with_id(key, |id| {
            let mut binding = connector_query_binding_from_materialization(
                materialization,
                catalog.as_str(),
                &namespace,
                &name,
                id,
            )?;
            binding.admission =
                QueryTableBindingAdmission::MvRewriteSnapshot(planning.clone(), revision.clone());
            Ok(binding)
        })
        .map_err(SqlCompileError::Compilation)?;
    Ok(bindings
        .binding(id)
        .map_err(SqlCompileError::Compilation)?
        .resolved
        .clone())
}

fn freeze_mv_rewrite_selection(
    frozen: &MvKeyedObservedCurrentDocuments,
    target_revision: novarocks_connector_types::ConnectorExactSemanticRevision,
    sources: Option<&BTreeMap<u32, super::view_read::MvReadSource>>,
) -> Result<SqlMvRewriteSelectionFacts, String> {
    let publication = frozen
        .publication
        .as_ref()
        .ok_or("MV rewrite target has no current publication")?;
    let publication_id = publication
        .publication_id
        .as_bytes()
        .try_into()
        .map_err(|_| "MV SQL rewrite requires a 16-byte publication identity".to_string())?;
    let inputs = frozen
        .versions
        .binding_document
        .occurrences
        .iter()
        .zip(&publication.inputs)
        .map(|(occurrence, input)| {
            if occurrence.occurrence_id != input.relation_occurrence_id {
                return Err("MV rewrite D/P occurrence order differs".into());
            }
            let mut selected = SqlMvRewritePublicationInput::try_new(
                SqlMvRelationOccurrenceId::new(occurrence.occurrence_id),
                SqlMvRewritePublicationRelation::new(
                    occurrence_table(occurrence).fqn(),
                    restore_exact_query_revision(&input.object_id, &input.native_data_version)
                        .map_err(|error| format!("restore MV rewrite input: {error}"))?,
                )?,
            )?;
            if let Some(sources) = sources {
                let source = sources
                    .get(&occurrence.occurrence_id)
                    .ok_or("MV rewrite publication input has no original read binding")?;
                selected = selected.with_original_binding(source.binding);
                if source.same_content {
                    selected =
                        selected.with_equivalent_observed_revision(source.current.clone())?;
                }
            }
            Ok(selected)
        })
        .collect::<Result<Vec<_>, String>>()?;
    let target = &frozen.view.table;
    SqlMvRewriteSelectionFacts::try_new_with_publication(
        publication_id,
        frozen.versions.binding.identity().to_bytes(),
        *frozen.versions.definition_revision().as_bytes(),
        *frozen.versions.interpretation_revision().as_bytes(),
        Arc::from(format!(
            "document:{}:output:{}",
            hex::encode(
                frozen
                    .publication_revision
                    .as_ref()
                    .ok_or("MV rewrite target has no P revision")?
                    .as_bytes()
            ),
            hex::encode(frozen.view.metadata_version.digest())
        )),
        inputs,
        SqlMvRewritePublicationRelation::new(
            format!(
                "{}.{}.{}",
                target.instance_id.as_str(),
                target.namespace,
                target.table
            ),
            target_revision,
        )?,
    )
}

#[cfg(test)]
mod tests {
    use std::{
        collections::{BTreeMap, HashSet},
        sync::{Arc, Mutex},
    };

    use super::{
        MvRewriteDefinitionError, accept_mv_rewrite_candidate, candidate_base_tables_are_requested,
    };

    #[test]
    fn rewrite_requires_the_exact_original_view_declaration() {
        use super::freeze_mv_rewrite_selection;
        use crate::mv::domain::persistence::source_bindings::view_binding_dependency;
        use novarocks_connector_types::{
            CatalogHandle, CatalogVersion, ConnectorExactSemanticRevision, ConnectorInstanceId,
            ConnectorProviderId,
        };
        use novarocks_mv::freshness::mv_read_binding_matches;
        use novarocks_mv::persistence::codec::{SourceEndpointVisibility, ViewBindingFacts};
        use novarocks_mv::persistence::keyed_documents::resolve_current_view_documents;
        use novarocks_mv::{
            persistence::{
                codec::{InvalidDefinitionKind, Marker, MarkerScope},
                test_support::{KeyedProjectionFixture, observed_current_keyed},
            },
            product::MvTarget,
        };
        use novarocks_sql::planning::catalog::{
            SqlMvViewDependency, SqlViewColumn, SqlViewDefinition, SqlViewDialect, SqlViewOrigin,
        };
        let stored = SqlViewDefinition {
            identity: novarocks_catalog_types::naming::TableIdentity::new(
                "ice",
                "sales",
                "orders_view",
            ),
            origin: SqlViewOrigin::Iceberg {
                uuid: [7; 16],
                version_id: 1,
            },
            dialect: SqlViewDialect::Trino,
            version: "exact-original-declaration".into(),
            raw_sql: "SELECT id FROM orders".into(),
            default_catalog: "ice".into(),
            default_database: "sales".into(),
            columns: Arc::from([SqlViewColumn {
                name: "id".into(),
                value_type: novarocks_scalar_types::FunctionValueType::new(
                    arrow::datatypes::DataType::Int64,
                    false,
                ),
            }]),
        };
        let fixture =
            KeyedProjectionFixture::new(MvTarget::from_parts(Some("ice"), "sales", "mv"), Some(11));
        let projection = fixture.build().unwrap();
        let catalog = CatalogHandle::new(
            ConnectorInstanceId::parse("ice").unwrap(),
            CatalogVersion::from_bytes([1; 32]),
        );
        let frozen = observed_current_keyed(&projection, catalog.clone());
        let mut published = frozen.versions.binding_document.clone();
        published.dependencies.push(view_binding_dependency(
            &SqlMvViewDependency::try_from_definition(&stored, 1).unwrap(),
        ));
        published.view = Some(ViewBindingFacts {
            view_uuid: Some([1; 16]),
            reset_operation_id: None,
            uses: Vec::new(),
            source_nodes: Vec::new(),
        });
        for occurrence in &mut published.occurrences {
            occurrence.endpoint_visibility = Some(SourceEndpointVisibility::Unproven);
        }
        assert!(mv_read_binding_matches(&published, &published));
        let output = ConnectorExactSemanticRevision::try_from_table_object_and_snapshot(
            ConnectorProviderId::parse("iceberg").unwrap(),
            &frozen.view.object_id,
            frozen.publication_snapshot,
        )
        .unwrap();
        assert!(freeze_mv_rewrite_selection(&frozen, output, None).is_ok());
        let mut absent = published.clone();
        absent.dependencies.clear();
        assert!(!mv_read_binding_matches(&published, &absent));

        let changed_declaration = SqlViewDefinition {
            version: "exact-replacement-declaration".into(),
            raw_sql: "SELECT id FROM replacement_orders".into(),
            ..stored.clone()
        };
        let changed_version = SqlViewDefinition {
            origin: SqlViewOrigin::Iceberg {
                uuid: [7; 16],
                version_id: 2,
            },
            ..stored.clone()
        };
        for current in [changed_declaration, changed_version] {
            let mut observed = published.clone();
            observed.dependencies = vec![view_binding_dependency(
                &SqlMvViewDependency::try_from_definition(&current, 1).unwrap(),
            )];
            assert!(!mv_read_binding_matches(&published, &observed));
        }
        let (key, marker) = Marker::InvalidDefinition {
            scope: MarkerScope::Publication(
                frozen.publication.as_ref().unwrap().publication_id.clone(),
            ),
            kind: InvalidDefinitionKind::Resolution,
            diagnostic: "The publication's stored view could not be resolved".into(),
        }
        .encode()
        .unwrap();
        let mut marked_view = frozen.view;
        marked_view.markers.insert(key, marker);
        let public = novarocks_mv::persistence::test_support::fixture_public_view(
            &marked_view.table,
            projection.definition(),
            projection.binding(),
            projection.interpretation(),
        );
        let marked = resolve_current_view_documents(marked_view, catalog, &public).unwrap();
        assert!(marked.servable_publication().is_none());
    }

    struct CapturedEvent {
        level: tracing::Level,
        fields: BTreeMap<String, String>,
    }

    #[derive(Clone, Default)]
    struct Capture(Arc<Mutex<Vec<CapturedEvent>>>);

    impl tracing::Subscriber for Capture {
        fn enabled(&self, _: &tracing::Metadata<'_>) -> bool {
            true
        }

        fn new_span(&self, _: &tracing::span::Attributes<'_>) -> tracing::span::Id {
            tracing::span::Id::from_u64(1)
        }

        fn record(&self, _: &tracing::span::Id, _: &tracing::span::Record<'_>) {}
        fn record_follows_from(&self, _: &tracing::span::Id, _: &tracing::span::Id) {}

        fn event(&self, event: &tracing::Event<'_>) {
            struct Fields(BTreeMap<String, String>);
            impl tracing::field::Visit for Fields {
                fn record_str(&mut self, field: &tracing::field::Field, value: &str) {
                    self.0.insert(field.name().into(), value.into());
                }

                fn record_debug(
                    &mut self,
                    field: &tracing::field::Field,
                    value: &dyn std::fmt::Debug,
                ) {
                    self.0.insert(field.name().into(), format!("{value:?}"));
                }
            }
            let mut fields = Fields(BTreeMap::new());
            event.record(&mut fields);
            self.0.lock().unwrap().push(CapturedEvent {
                level: *event.metadata().level(),
                fields: fields.0,
            });
        }

        fn enter(&self, _: &tracing::span::Id) {}
        fn exit(&self, _: &tracing::span::Id) {}
    }

    #[test]
    fn completion_need_filters_out_partial_mv_base_matches() {
        let requested = HashSet::from([
            "iceberg.sales.orders".to_string(),
            "iceberg.sales.customers".to_string(),
        ]);

        assert!(candidate_base_tables_are_requested(
            &[
                "iceberg.sales.orders".to_string(),
                "iceberg.sales.customers".to_string(),
            ],
            &requested,
        ));
        assert!(!candidate_base_tables_are_requested(
            &[
                "iceberg.sales.orders".to_string(),
                "iceberg.sales.lineitem".to_string(),
            ],
            &requested,
        ));
        assert!(!candidate_base_tables_are_requested(&[], &requested));
    }

    #[test]
    fn unreadable_stored_definition_is_skipped_with_a_typed_warn_event() {
        let source = "SELECT\n  1 + )";
        let target = novarocks_catalog_types::naming::TableIdentity::new(
            "iceberg",
            "published",
            "broken_mv",
        );
        let error = crate::mv::domain::refresh::definition::read_stored_mv_query(source, &target)
            .expect_err("stored query must fail in the real parser");
        let parser = novarocks_sql_parser::parser::parse_query(source)
            .unwrap_err()
            .to_user_error(source);
        let location = parser.location().expect("parser source position");
        assert_eq!((location.line(), location.column()), (2, 7));

        let capture = Capture::default();
        tracing::subscriber::with_default(capture.clone(), || {
            assert!(
                accept_mv_rewrite_candidate(
                    "candidate-17",
                    Err(MvRewriteDefinitionError::StoredDefinition(error)),
                )
                .unwrap()
                .is_none()
            );
        });
        let events = capture.0.lock().unwrap();
        let [event] = events.as_slice() else {
            panic!("one diagnostic must describe the skipped candidate");
        };
        assert_eq!(event.level, tracing::Level::WARN);
        assert_eq!(event.fields["candidate"], "candidate-17");
        assert_eq!(event.fields["error_code"], "sql.analyze.invalid_view");
        assert!(event.fields["mv"].contains(&target.fqn()));
        assert!(event.fields["error"].contains(&target.fqn()));
        assert!(event.fields["error"].contains(parser.code().as_str()));
        assert!(event.fields["error"].contains(" at 2:7: "));
        assert!(event.fields["error"].contains(parser.message()));
    }

    #[test]
    fn unavailable_candidate_is_skipped_with_the_original_debug_diagnostic() {
        let capture = Capture::default();
        tracing::subscriber::with_default(capture.clone(), || {
            assert!(
                accept_mv_rewrite_candidate(
                    "candidate-18",
                    Err(MvRewriteDefinitionError::Unavailable(
                        "catalog binding temporarily unavailable".into(),
                    )),
                )
                .unwrap()
                .is_none()
            );
        });
        let events = capture.0.lock().unwrap();
        let [event] = events.as_slice() else {
            panic!("one diagnostic must describe the skipped candidate");
        };
        assert_eq!(event.level, tracing::Level::DEBUG);
        assert_eq!(event.fields["candidate"], "candidate-18");
        assert_eq!(
            event.fields["error"],
            "catalog binding temporarily unavailable"
        );
        assert!(!event.fields.contains_key("error_code"));
        assert!(
            event
                .fields
                .values()
                .all(|value| !value.contains("sql.analyze.invalid_view")),
        );
    }

    #[test]
    fn rewrite_observation_preserves_statement_failures() {
        use novarocks_connector_api::connector::KeyedDocumentReadError;
        use novarocks_connector_types::{ConnectorError, ConnectorErrorKind};
        use novarocks_mv::persistence::documents::MvDocumentError;
        use novarocks_sql::compiler::SqlCompileError;

        for (kind, expected) in [
            (ConnectorErrorKind::Cancelled, SqlCompileError::Cancelled),
            (
                ConnectorErrorKind::DeadlineExceeded,
                SqlCompileError::DeadlineExceeded,
            ),
            (
                ConnectorErrorKind::ResourceExhausted,
                SqlCompileError::ResourceExhausted,
            ),
        ] {
            let error = ConnectorError::new(kind, "original rewrite observation failed");
            let result = accept_mv_rewrite_candidate(
                "candidate-19",
                Err(MvDocumentError::KeyedStorage(KeyedDocumentReadError::Invalid(error)).into()),
            );
            assert_eq!(result.unwrap_err(), expected);
        }
    }
}
