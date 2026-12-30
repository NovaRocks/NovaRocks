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
//! Index lookup and connector metadata reads belong here. The SQL
//! compiler receives the resulting immutable definition index and owns all
//! candidate parse/analyze/statistics/selection work.

use novarocks_query::preparation::bindings::access_subject;
use std::{
    collections::{BTreeMap, HashSet},
    sync::Arc,
};

use crate::bindings::QueryTableBindingStore;
use crate::domain::refresh::definition::read_stored_mv_query;
use crate::persistence::{
    documents::MvDocumentError, exact_revision::restore_exact_query_revision,
    keyed_documents::MvKeyedObservedCurrentDocuments,
};
use crate::rewrite_index::{RewriteHit, RewriteIndex};
use crate::view_storage::StorageReader;
use novarocks_catalog_types::naming::TableIdentity;
use novarocks_connector_types::{CatalogName, ConnectorControlRuntimeId};
use novarocks_failure_types::{FailureClass, FailureProjection};
use novarocks_query::preparation::bindings::CatalogResolutionError;
use novarocks_query::preparation::bindings::QueryTableBindingKey;
use novarocks_sql::compiler::MvIdentity;
use novarocks_sql::compiler::{
    MaterializedViewFact, MaterializedViewNeed, SqlCompileError, SqlMvDefinitionResolutionContext,
    SqlMvRelationOccurrenceId, SqlMvRewriteBaseTableFacts, SqlMvRewriteDefinitionFacts,
    SqlMvRewritePublicationInput, SqlMvRewritePublicationRelation, SqlMvRewriteSelectionFacts,
    SqlMvRewriteSourceOccurrenceFacts,
};

pub fn admitted_runtime(
    application: Option<&dyn novarocks_catalog::CatalogApplicationPort>,
    catalog: &CatalogName,
) -> Option<ConnectorControlRuntimeId> {
    match application?.admit_catalog_configuration(catalog) {
        novarocks_catalog::CatalogConfigurationAdmission::Ready(facts) => {
            Some(facts.control_runtime_id)
        }
        _ => None,
    }
}

// Design: ADR-0374 (docs/adr/ADR-0374-keep-sql-completion-independent-of-estimated-batch-bytes.md)
// Match the StarRocks default candidate limit. Count names before any lake
// reads, including ineligible names and aliases for the same public UUID.
const MAX_REWRITE_NAMES: usize = 16;

fn visible_names(
    hits: Vec<RewriteHit>,
    mut admit: impl FnMut(&CatalogName) -> Option<ConnectorControlRuntimeId>,
) -> Vec<RewriteHit> {
    let mut current = std::collections::HashMap::new();
    for hit in &hits {
        let catalog = &hit.candidate.public_name.catalog_name;
        current
            .entry(catalog.clone())
            .or_insert_with(|| admit(catalog));
    }
    hits.into_iter()
        .filter(|hit| hit.is_visible(current[&hit.candidate.public_name.catalog_name]))
        .take(MAX_REWRITE_NAMES)
        .collect()
}

/// Snapshot local hints only after SQL has resolved the original query.
/// Each candidate is independently verified under this statement's pins.
pub async fn freeze_materialized_view_fact_with_ports_async(
    need: &MaterializedViewNeed,
    index: &RewriteIndex,
    application: Option<&dyn novarocks_catalog::CatalogApplicationPort>,
    bindings: &QueryTableBindingStore,
    catalog_facts: &StorageReader<'_>,
    context: &novarocks_connector_api::connector::ConnectorRequestContext,
) -> Result<MaterializedViewFact, SqlCompileError> {
    check_rewrite_request(context)?;
    let requested_relations: HashSet<_> = need.referenced_relations().iter().cloned().collect();
    let mut requested_physical = requested_relations.clone();
    {
        let observed = bindings.mv.mv_view_reads.lock().await;
        for relation in need.referenced_relations() {
            if let Some(Some(read)) = observed.get(&(relation.clone(), access_subject(context))) {
                let physical = &read.current.view.table;
                requested_physical.insert(TableIdentity::new(
                    physical.catalog_name.as_str(),
                    &physical.namespace,
                    &physical.table,
                ));
            }
        }
    }
    let hits = index.snapshot_hits(&requested_physical);
    let visible = visible_names(hits, |catalog| admitted_runtime(application, catalog));
    let visible_count = visible.len();
    let mut delivered = HashSet::new();
    let mut accepted = Vec::new();
    for hit in visible {
        check_rewrite_request(context)?;
        let identity = format!("{:?}", hit.candidate.public_name);
        if let Some(facts) = accept_mv_rewrite_candidate(
            &mut delivered,
            &identity,
            freeze_mv_rewrite_definition_async(
                catalog_facts,
                &hit,
                &requested_relations,
                &requested_physical,
            )
            .await,
        )? {
            accepted.push(facts);
        }
    }
    check_rewrite_request(context)?;
    if visible_count == 0 {
        tracing::debug!("no visible MV rewrite candidates");
    } else if accepted.is_empty() {
        tracing::debug!(
            visible_count,
            "no visible MV rewrite candidate passed statement checks"
        );
    }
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
            match error {
                SqlCompileError::Analyze(cause) if cause.stored_definition().is_some() => {
                    Self::StoredDefinition(cause)
                }
                other => Self::CatalogRead(other),
            }
        }
    }
}

pub fn is_statement_control_failure(error: &SqlCompileError) -> bool {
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
    delivered: &mut HashSet<MvIdentity>,
    identity: &str,
    result: Result<SqlMvRewriteDefinitionFacts, MvRewriteDefinitionError>,
) -> Result<Option<SqlMvRewriteDefinitionFacts>, SqlCompileError> {
    match result {
        Ok(facts) => Ok(delivered.insert(facts.identity().clone()).then_some(facts)),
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
            let diagnostic = crate::candidate::CandidateDiagnostic::new(identity, error);
            tracing::debug!(
                candidate = diagnostic.identity(),
                error = diagnostic.message(),
                "skip unavailable MV rewrite candidate"
            );
            Ok(None)
        }
    }
}

pub fn binding_sources_requested(
    binding: &crate::persistence::codec::BindingDocument,
    requested: &HashSet<TableIdentity>,
) -> bool {
    !binding.occurrences.is_empty()
        && binding
            .occurrences
            .iter()
            .all(|source| requested.contains(&occurrence_table(source)))
}

fn occurrence_table(occurrence: &crate::persistence::codec::BindingOccurrence) -> TableIdentity {
    TableIdentity {
        catalog: occurrence.catalog_at_binding.clone(),
        namespace: occurrence.namespace_at_binding.clone(),
        table: occurrence.relation_at_binding.clone(),
    }
}

async fn freeze_mv_rewrite_definition_async(
    catalog: &StorageReader<'_>,
    hit: &RewriteHit,
    original_requests: &HashSet<TableIdentity>,
    physical: &HashSet<TableIdentity>,
) -> Result<SqlMvRewriteDefinitionFacts, MvRewriteDefinitionError> {
    let indexed = &hit.candidate;
    let (read, functions) = catalog
        .qualify_indexed_view_storage(hit, physical)
        .await?
        .ok_or("MV publication is ineligible for this read")?;
    let frozen = &read.current;
    let public = &frozen.public_view;
    if frozen.view.object_id != indexed.storage_object_id
        || public.version.uuid != indexed.view_uuid
    {
        return Err("MV rewrite inventory and current public object differ".into());
    }
    let proven = read
        .sources
        .as_ref()
        .ok_or("MV rewrite has no source proof")?;
    let published = &frozen.versions.binding_document;
    let mut requested_relations = Vec::new();
    let sources = published
        .occurrences
        .iter()
        .map(|occurrence| {
            let revision = proven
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
        .any(|relation| !original_requests.contains(relation))
    {
        return Err("MV definition sources do not belong to the original catalog needs".into());
    }
    let identity = TableIdentity::new(
        public.identity.catalog_name.as_str(),
        &public.identity.namespace,
        &public.identity.view,
    );
    let query = read_stored_mv_query(&definition.query.effective_sql, &identity)
        .map_err(MvRewriteDefinitionError::StoredDefinition)?;
    crate::persistence::aggregate_bindings::validate_published_aggregate_contracts(
        &frozen.interpretation,
        functions,
    )?;
    let selection = freeze_mv_rewrite_selection(frozen, read.revision.clone(), Some(proven))?;
    let target = &frozen.view.table;
    let definition_facts = SqlMvRewriteDefinitionFacts::try_new(
        indexed.identity(),
        *frozen.versions.definition_revision().as_bytes(),
        query,
        SqlMvDefinitionResolutionContext::try_new(
            definition.query.resolution.default_catalog.clone(),
            definition.query.resolution.default_namespace.clone(),
        )?,
        read.revision
            .object_identity()
            .connector()
            .as_str()
            .to_string(),
        Some(TableIdentity::new(
            target.catalog_name.as_str(),
            &target.namespace,
            &target.table,
        )),
        sources,
    )?
    .with_selection_facts(selection)?
    .with_frozen_target(read.storage_table.clone(), &read.revision)?
    .with_publication_output_mapping(
        &read.public_table,
        &read.storage_names,
        requested_relations,
    )?;
    Ok(definition_facts)
}

pub fn bind_publication_snapshot(
    bindings: &QueryTableBindingStore,
    planning: &novarocks_connector_api::connector::ConnectorControlPlanningPin,
    original: &novarocks_connector_api::connector::ConnectorTableMetadata,
    view: &novarocks_connector_api::connector::KeyedDocumentView,
    snapshot: i64,
    revision: &novarocks_connector_types::ConnectorExactSemanticRevision,
    context: &novarocks_connector_api::connector::ConnectorRequestContext,
) -> Result<novarocks_sql::planning::catalog::ResolvedAnalyzerTable, SqlCompileError> {
    use crate::domain::view_read::connector_error;
    use novarocks_catalog::connector::schema_creation;
    use novarocks_catalog::query_catalog::connector_table_materialization_from_metadata;
    use novarocks_catalog::query_materializer::connector_query_binding_from_materialization;
    use novarocks_connector_types::ConnectorReadSelector;
    use novarocks_query::preparation::bindings::QueryTableBindingAdmission;

    let connector = planning.binding().metadata();
    let projected = schema_creation::with_schema_creation(context, |creation| {
        connector.create_observed_snapshot(original, snapshot, context, creation)
    })
    .map_err(|error| connector_error(schema_creation::connector_schema_error(error)))?;
    let selector = connector
        .read_selector_from_exact_revision(&projected.table, revision)
        .map_err(connector_error)?;
    if projected.identity != original.identity
        || projected.source_read_facts().is_none()
        || selector != ConnectorReadSelector::SnapshotId(snapshot)
        || &connector
            .exact_semantic_revision(&original.table, ConnectorReadSelector::SnapshotId(snapshot))
            .map_err(connector_error)?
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
    let catalog = table.catalog_name.clone();
    let namespace = table.namespace.clone();
    let name = table.table.clone();
    let mut materialization =
        connector_table_materialization_from_metadata(projected, planning.clone())
            .map_err(SqlCompileError::Compilation)?;
    materialization.read_selector = selector;
    let id = bindings
        .insert_for(key, &access_subject(context), |id| {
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
                target.catalog_name.as_str(),
                target.namespace,
                target.table
            ),
            target_revision,
        )?,
    )
}

#[cfg(test)]
mod tests {
    use std::{collections::HashSet, sync::Arc};

    use super::{MvRewriteDefinitionError, accept_mv_rewrite_candidate};
    use crate::test_events::Capture;

    use novarocks_sql::compiler::SqlCompileError;
    use novarocks_sql::planning::catalog::{
        SqlMvViewDependency, SqlViewColumn, SqlViewDefinition, SqlViewDialect, SqlViewOrigin,
    };

    fn stored_view() -> SqlViewDefinition {
        SqlViewDefinition {
            materialized: false,
            execution_mode: novarocks_connector_types::ViewExecutionMode::Invoker,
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
        }
    }

    #[test]
    fn qualification_failure_describes_the_named_view_and_skips_only_that_candidate() {
        use crate::view_storage::prepare_storage_definition;
        use novarocks_sql::compiler::SqlCompileControl;
        let mut view = stored_view();
        view.raw_sql = "SELECT mystery '1' AS id FROM orders".into();
        let control = SqlCompileControl::unbounded();
        let prepare = |definition: &_| {
            prepare_storage_definition(
                definition,
                &novarocks_sql::compiler::CheckSubject::Statement,
                &control,
                |_| Ok(Default::default()),
            )
        };
        let error = prepare(&view)
            .err()
            .expect("bad type during storage qualification");
        let SqlCompileError::Analyze(cause) = &error else {
            panic!("expected analysis failure")
        };
        assert_eq!(
            cause.stored_definition().unwrap().name(),
            view.identity.fqn()
        );
        assert_eq!(
            cause.stored_view_definition_source(),
            Some(view.raw_sql.as_ref())
        );
        let capture = Capture::default();
        tracing::subscriber::with_default(capture.clone(), || {
            assert!(
                accept_mv_rewrite_candidate(&mut HashSet::new(), "bad", Err(error.into()))
                    .unwrap()
                    .is_none()
            );
        });
        let events = capture.0.lock().unwrap();
        let [event] = events.as_slice() else {
            panic!("one warning per skipped candidate")
        };
        assert_eq!(event.level, tracing::Level::WARN);
        assert!(event.fields["error"].contains(&view.identity.fqn()));
        assert!(event.fields["error"].contains(" at 1:8: "));
        let (_, next) = prepare(&stored_view()).unwrap();
        assert_eq!(next.needs()[0].relation().fqn(), "ice.sales.orders");
    }

    #[test]
    fn rewrite_requires_the_exact_original_view_declaration() {
        use super::freeze_mv_rewrite_selection;
        use crate::domain::persistence::source_bindings::view_binding_dependency;
        use crate::freshness::mv_read_binding_matches;
        use crate::persistence::codec::{SourceEndpointVisibility, ViewBindingFacts};
        use crate::{
            persistence::test_support::{KeyedProjectionFixture, observed_current_keyed},
            product::MvTarget,
        };
        use novarocks_connector_types::{
            CatalogHandle, CatalogName, CatalogVersion, ConnectorExactSemanticRevision,
            ConnectorName,
        };
        let mut stored = stored_view();
        stored.execution_mode = novarocks_connector_types::ViewExecutionMode::Definer {
            owner: "etl".into(),
        };
        let fixture =
            KeyedProjectionFixture::new(MvTarget::from_parts(Some("ice"), "sales", "mv"), Some(11));
        let projection = fixture.build().unwrap();
        let catalog = CatalogHandle::new(
            CatalogName::parse("ice").unwrap(),
            CatalogVersion::from_bytes([1; 32]),
        );
        let frozen = observed_current_keyed(&projection, catalog);
        assert!(frozen.servable_publication().is_some());
        let mut published = frozen.versions.binding_document.clone();
        published.dependencies.push(view_binding_dependency(
            &SqlMvViewDependency::try_from_definition(&stored, 1).unwrap(),
        ));
        published.view = Some(ViewBindingFacts {
            unknown_sources: Vec::new(),
            policy_applied: false,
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
            ConnectorName::parse("iceberg").unwrap(),
            &frozen.view.object_id,
            frozen.publication_snapshot,
        )
        .unwrap();
        assert!(freeze_mv_rewrite_selection(&frozen, output, None).is_ok());
        let mut absent = published.clone();
        absent.dependencies.clear();
        assert!(!mv_read_binding_matches(&published, &absent));

        let transferred = SqlViewDefinition {
            materialized: false,
            execution_mode: novarocks_connector_types::ViewExecutionMode::Definer {
                owner: "dana".into(),
            },
            ..stored.clone()
        };
        let mut observed = published.clone();
        observed.dependencies = vec![view_binding_dependency(
            &SqlMvViewDependency::try_from_definition(&transferred, 1).unwrap(),
        )];
        assert!(mv_read_binding_matches(&published, &observed));

        let changed_declaration = SqlViewDefinition {
            materialized: false,
            version: "exact-replacement-declaration".into(),
            raw_sql: "SELECT id FROM replacement_orders".into(),
            ..stored.clone()
        };
        let changed_version = SqlViewDefinition {
            materialized: false,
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
    }

    #[tokio::test]
    async fn binding_recovery_qualifies_the_same_index_revision_without_a_write() {
        use crate::actions::mv_read_action::tests::source_projection::SourceFixture;
        use crate::rewrite_index::{Candidate, RewriteIndex};
        use novarocks_catalog_types::naming::TableIdentity;
        use std::{sync::atomic::Ordering, time::Duration};
        for partial in [false, true] {
            let source = SourceFixture::for_read(partial);
            let read = source.read.as_ref().unwrap();
            let index = RewriteIndex::default();
            let bases = HashSet::from([TableIdentity::new("ice", "sales", "orders")]);
            let candidate = Candidate::from_current(&source.current);
            index
                .write(Some(read.runtime), read.runtime, candidate)
                .unwrap();
            let original = index.snapshot_hits(&bases).pop().unwrap();
            let ticket = index.begin_install();
            for changed in [true, false] {
                read.changed_mapping.store(changed, Ordering::SeqCst);
                let hit = index.snapshot_hits(&bases).pop().unwrap();
                assert!(Arc::ptr_eq(&hit.candidate, &original.candidate));
                let physical = bases.clone();
                source
                    .with_read_catalog(
                        index.clone(),
                        Duration::from_secs(1),
                        |catalog, _| async move {
                            let result = catalog
                                .storage()
                                .qualify_indexed_view_storage(&hit, &physical)
                                .await
                                .unwrap();
                            assert_eq!(result.is_some(), !changed);
                        },
                    )
                    .await;
                assert!(!ticket.changed_since(&original.candidate.public_name));
            }
            assert_eq!(read.windows.load(Ordering::SeqCst), 2);
            assert_eq!(
                read.completions.load(Ordering::SeqCst),
                if partial { 2 } else { 0 }
            );
        }
    }

    #[test]
    fn a_single_name_limit_applies_after_runtime_admission_and_before_verification() {
        use crate::persistence::identity::ObjectIdentity;
        use crate::rewrite_index::{Candidate, RewriteIndex, SourceRef};
        use novarocks_catalog_types::naming::TableIdentity;
        use novarocks_connector_types::{
            CatalogName, ConnectorControlRuntimeId, ConnectorTableObjectId, ConnectorViewIdentity,
        };
        let index = RewriteIndex::default();
        let runtime = ConnectorControlRuntimeId::from_bytes([1; 16]);
        let base = TableIdentity::new("raw", "sales", "orders");
        for catalog in ["reporting", "mart", "cold", "absent"] {
            for ordinal in (0..10).rev() {
                let public_name = ConnectorViewIdentity {
                    catalog_name: CatalogName::parse(catalog).unwrap(),
                    namespace: "db".into(),
                    view: format!("v{ordinal}").into(),
                };
                index
                    .write(
                        Some(runtime),
                        runtime,
                        Candidate {
                            public_name,
                            view_uuid: [ordinal; 16],
                            storage_object_id: ConnectorTableObjectId::try_new(
                                bytes::Bytes::from_static(b"s"),
                            )
                            .unwrap(),
                            sources: vec![SourceRef {
                                occurrence_id: 0,
                                table: base.clone(),
                                object_id: ObjectIdentity::try_new(vec![7]).unwrap(),
                            }],
                        },
                    )
                    .unwrap();
            }
        }
        let mut admissions = HashSet::new();
        let hits =
            super::visible_names(index.snapshot_hits(&HashSet::from([base.clone()])), |id| {
                assert!(admissions.insert(id.clone()));
                match id.as_str() {
                    "cold" => Some(ConnectorControlRuntimeId::from_bytes([2; 16])),
                    "absent" => None,
                    _ => Some(runtime),
                }
            });
        assert_eq!(admissions.len(), 4);
        let reads = hits
            .iter()
            .map(|hit| {
                let id = hit.candidate.identity();
                (id.catalog.as_str().to_owned(), id.view_uuid[0])
            })
            .collect::<Vec<_>>();
        let expected = (0..10)
            .map(|i| ("mart".to_string(), i))
            .chain((0..6).map(|i| ("reporting".to_string(), i)))
            .collect::<Vec<_>>();
        assert_eq!(reads, expected);
    }

    #[test]
    fn only_the_first_qualified_alias_of_each_identity_is_delivered() {
        use super::{
            CatalogName, MvIdentity, SqlMvDefinitionResolutionContext, SqlMvRelationOccurrenceId,
            SqlMvRewriteBaseTableFacts, SqlMvRewriteDefinitionFacts,
            SqlMvRewriteSourceOccurrenceFacts, TableIdentity,
        };
        let definition = |catalog: &str| {
            SqlMvRewriteDefinitionFacts::try_new(
                MvIdentity::new(CatalogName::parse(catalog).unwrap(), [7; 16]),
                [11; 32],
                novarocks_sql_parser::parser::parse_query("SELECT * FROM orders").unwrap(),
                SqlMvDefinitionResolutionContext::try_new(catalog.into(), "db".into()).unwrap(),
                "iceberg".into(),
                None,
                vec![
                    SqlMvRewriteSourceOccurrenceFacts::try_new(
                        SqlMvRelationOccurrenceId::new(0),
                        TableIdentity::new(catalog, "db", "orders"),
                        "orders".into(),
                        None,
                        SqlMvRewriteBaseTableFacts::unavailable("not published".into()),
                    )
                    .unwrap(),
                ],
            )
            .unwrap()
        };
        let mut delivered = HashSet::new();
        let mut accept = |name, result| accept_mv_rewrite_candidate(&mut delivered, name, result);
        assert!(
            accept(
                "stale",
                Err(MvRewriteDefinitionError::Unavailable("stale".into()))
            )
            .unwrap()
            .is_none()
        );
        assert!(accept("current", Ok(definition("mart"))).unwrap().is_some());
        assert!(accept("alias", Ok(definition("mart"))).unwrap().is_none());
        assert!(
            accept("other", Ok(definition("reporting")))
                .unwrap()
                .is_some()
        );
        assert_eq!(delivered.len(), 2);
    }

    #[test]
    fn unreadable_stored_definition_is_skipped_with_a_typed_warn_event() {
        let source = "SELECT\n  1 + )";
        let target = novarocks_catalog_types::naming::TableIdentity::new(
            "iceberg",
            "published",
            "broken_mv",
        );
        let error = crate::domain::refresh::definition::read_stored_mv_query(source, &target)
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
                    &mut HashSet::new(),
                    "candidate-17",
                    Err(SqlCompileError::Analyze(error).into()),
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
                    &mut HashSet::new(),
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
        use crate::persistence::documents::MvDocumentError;
        use novarocks_connector_api::connector::KeyedDocumentReadError;
        use novarocks_connector_types::{ConnectorError, ConnectorErrorKind};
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
                &mut HashSet::new(),
                "candidate-19",
                Err(MvDocumentError::KeyedStorage(KeyedDocumentReadError::Invalid(error)).into()),
            );
            assert_eq!(result.unwrap_err(), expected);
        }
    }
}
