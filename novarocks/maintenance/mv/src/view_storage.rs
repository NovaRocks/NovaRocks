// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements. See the NOTICE file distributed
// with this work for additional information regarding copyright ownership.
// The ASF licenses this file to you under the Apache License, Version 2.0.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::Duration;

use crate::freshness::{
    MvIneligibleReason, MvNamedRead, MvReadFreshness, MvStaleReason, rewrite_eligible,
    route_named_read,
};

use crate::persistence::keyed_documents::MvKeyedObservedCurrentDocuments;
use futures::future::BoxFuture;
use novarocks_catalog_types::naming::TableIdentity;
use novarocks_connector_api::connector::ConnectorOperationControl;
use novarocks_sql::compiler::{
    CatalogQualifications, CatalogRelationFact, CatalogRelationMissingKind, CatalogRelationNeed,
    CatalogRelationOutcome, SqlCapturedCatalogPreparation, SqlCompileControl, SqlCompileError,
    quoted_metadata_catalogs,
};

use crate::bindings::CatalogServiceMaterializer;
use crate::domain::{
    analysis_adapter::analyze_mv_select_with_captured_catalog,
    refresh::definition::{is_definition_failure, read_stored_mv_query, stored_analysis_error},
    view_read::{
        MvHistoricalRead, MvInventoryRead, MvSourceAssessment, MvStorageReadCandidate,
        QualifiedMvStorageRead, connector_error, observe_mv_storage_candidate_in_query,
    },
};
use novarocks_catalog::query_catalog::relation::ConnectorQueryViewMaterialization;
use novarocks_query::preparation::planning::sql_compile_control_from_connector_request;
use novarocks_sql::planning::catalog::SqlViewDefinition;

/// All view qualification paths borrow the same statement bindings, locks,
/// catalogue generation and function catalogue as ordinary relation resolution.
pub struct StorageReader<'a> {
    pub relations:
        novarocks_catalog::query_materializer::RelationInputs<'a, crate::bindings::MvBindings>,
    pub resolving: &'a tokio::sync::Mutex<()>,
    pub functions: Option<&'a ViewReadFunctions>,
    pub observation: &'a dyn novarocks_connector_api::connector::MvStorageObservationPort,
    pub required_constants:
        &'a novarocks_query::preparation::required_constant_eval::RequiredConstantInterpreter,
    pub materialized_views: &'a crate::rewrite_index::RewriteIndex,
    pub planning: Option<&'a novarocks_sql::compiler::SqlCompileControl>,
    pub statement_start: Option<novarocks_scalar_types::StatementStartUtc>,
}

use crate::rewrite_index::RewriteHit;
pub use novarocks_catalog::completion_facts::ViewReadFunctions;

enum ViewStorageUse<'a> {
    NamedRead,
    Historical(MvHistoricalRead),
    Rewrite(&'a RewriteHit, &'a HashSet<TableIdentity>),
}

fn definition_failure(definition: &SqlViewDefinition, error: SqlCompileError) -> SqlCompileError {
    match error {
        SqlCompileError::Analyze(cause)
            if is_definition_failure(&cause) && cause.stored_definition().is_none() =>
        {
            SqlCompileError::Analyze(stored_analysis_error(
                &definition.identity,
                &definition.raw_sql,
                cause,
            ))
        }
        other => other,
    }
}

/// Both named reads and indexed candidates must qualify the original stored query.
pub fn prepare_storage_definition(
    definition: &SqlViewDefinition,
    control: &SqlCompileControl,
    observe: impl FnOnce(
        &[novarocks_connector_types::CatalogName],
    ) -> Result<CatalogQualifications, SqlCompileError>,
) -> Result<
    (
        novarocks_sql_parser::ast::Query,
        SqlCapturedCatalogPreparation,
    ),
    SqlCompileError,
> {
    let query = read_stored_mv_query(&definition.raw_sql, &definition.identity)?;
    let catalog = Some(definition.default_catalog.as_ref());
    let database = definition.default_database.as_ref();
    let names = quoted_metadata_catalogs(&query, catalog, database, control)
        .map_err(|error| definition_failure(definition, error))?;
    let preparation = SqlCapturedCatalogPreparation::try_new_with_qualifications(
        query.clone(),
        catalog,
        database,
        control.clone(),
        observe(&names)?,
    )
    .map_err(|error| definition_failure(definition, error))?;
    Ok((query, preparation))
}

impl<'r> StorageReader<'r> {
    #[cfg(any(test, feature = "test-support"))]
    pub async fn resolve_test_storage(
        &self,
        identity: TableIdentity,
        historical: Option<MvHistoricalRead>,
    ) -> Result<bool, SqlCompileError> {
        use novarocks_sql::compiler::{CatalogLookupTarget, fixtures};
        use novarocks_sql::planning::catalog::TableLookupMode;
        let materializer = self.relations.materializer()?;
        let need = fixtures::catalog_relation_need(
            1,
            identity.clone(),
            CatalogLookupTarget::Table {
                mode: TableLookupMode::SchemaOnly,
            },
        )
        .unwrap();
        let mut active = HashSet::new();
        let fact = if let Some(edge) = historical {
            self.resolve_historical_dependency(
                &materializer,
                &need,
                false,
                &HashMap::from([(identity, edge)]),
                &mut active,
            )
            .await?
        } else {
            Some(
                self.resolve_view_storage(&materializer, &need, false, true, &mut active)
                    .await?,
            )
        };
        Ok(fact.is_some_and(|fact| matches!(fact.outcome(), CatalogRelationOutcome::Resolved(_))))
    }

    pub fn resolve_view_storage<'a>(
        &'a self,
        materializer: &'a CatalogServiceMaterializer<'_>,
        need: &'a CatalogRelationNeed,
        complete_first: bool,
        allow_storage: bool,
        active: &'a mut HashSet<TableIdentity>,
    ) -> BoxFuture<'a, Result<CatalogRelationFact, SqlCompileError>> {
        Box::pin(async move {
            let fact = materializer
                .resolve_relation_fact_with_coverage(need, complete_first, true)
                .await?;
            let CatalogRelationOutcome::View(definition) = fact.outcome() else {
                return Ok(fact);
            };
            if allow_storage
                && self.functions.is_some()
                && let Some(view) = materializer.retained_view(need)?
                && Arc::ptr_eq(definition, &view.definition)
                && let Some(storage) = self
                    .qualify_view_storage(materializer, view, ViewStorageUse::NamedRead, active)
                    .await?
            {
                return CatalogRelationFact::resolved(need, storage.public_table.clone())
                    .map_err(|error| SqlCompileError::Compilation(error.to_string()));
            }
            materializer.complete_view_fact(fact)
        })
    }

    fn resolve_historical_dependency<'a>(
        &'a self,
        materializer: &'a CatalogServiceMaterializer<'_>,
        need: &'a CatalogRelationNeed,
        complete_first: bool,
        children: &'a HashMap<TableIdentity, MvHistoricalRead>,
        active: &'a mut HashSet<TableIdentity>,
    ) -> BoxFuture<'a, Result<Option<CatalogRelationFact>, SqlCompileError>> {
        Box::pin(async move {
            let fact = materializer
                .resolve_relation_fact_with_coverage(need, complete_first, false)
                .await?;
            let expected = children.get(need.relation());
            let CatalogRelationOutcome::View(definition) = fact.outcome() else {
                return Ok(expected.is_none().then_some(fact));
            };
            if need.version().is_some() {
                return Ok(expected.is_none().then_some(fact));
            }
            let Some(view) = materializer.retained_view(need)? else {
                return Ok(expected.is_none().then_some(fact));
            };
            let expected = expected.or_else(|| children.get(&view.definition.identity));
            let Some(expected) = expected else {
                return Ok(Some(fact));
            };
            if !Arc::ptr_eq(definition, &view.definition) {
                return Ok(None);
            }
            let Some(storage) = self
                .qualify_view_storage(
                    materializer,
                    view,
                    ViewStorageUse::Historical(expected.clone()),
                    active,
                )
                .await?
            else {
                return Ok(None);
            };
            CatalogRelationFact::resolved(need, storage.public_table.clone())
                .map(Some)
                .map_err(|error| SqlCompileError::Compilation(error.to_string()))
        })
    }

    // Inventory owns its V/S observation. Never look up the name again here:
    // the same V can acquire a different publication while we are listing it.
    pub async fn qualify_inventory_storage(
        &self,
        current: &MvKeyedObservedCurrentDocuments,
        definition: &SqlViewDefinition,
    ) -> Result<(MvReadFreshness, Option<u64>), SqlCompileError> {
        let _round = self.resolving.lock().await;
        let control = self
            .relations
            .access
            .connector_context()
            .original_operation_control();
        control.check_active().map_err(connector_error)?;
        let cache = &self.relations.access.bindings().mv.mv_inventory_reads;
        let key = &definition.identity;
        if let Some(freshness) = cache.lock().await.get(key).and_then(|entry| {
            entry
                .for_row(current)
                .map(|freshness| (freshness, entry.last_fresh_ms))
        }) {
            return Ok(freshness);
        }
        let (freshness, last_fresh_ms) =
            if current.servable_publication().is_none() || current.scan_snapshot.is_none() {
                (
                    MvReadFreshness::Ineligible(
                        MvStorageReadCandidate::missing_publication_reason(current),
                    ),
                    None,
                )
            } else if let Some(functions) = self.functions {
                let materializer = self.relations.materializer()?;
                let mut active = HashSet::from([key.clone()]);
                let assessment = self
                    .assess_sources(
                        &materializer,
                        current,
                        definition,
                        functions,
                        &mut active,
                        false,
                    )
                    .await?;
                let time = current
                    .servable_publication()
                    .and_then(|p| p.refresh_state.as_ref())
                    .and_then(|state| {
                        assessment
                            .changes
                            .last_fresh_ms(state.refresh_start_timestamp_ms)
                    });
                (assessment.freshness, time)
            } else {
                return Ok((MvReadFreshness::Unavailable, None));
            };
        control.check_active().map_err(connector_error)?;
        let mut entry = MvInventoryRead::new(current, freshness);
        entry.last_fresh_ms = last_fresh_ms;
        cache.lock().await.insert(key.clone(), entry);
        Ok((freshness, last_fresh_ms))
    }

    fn invalidate_hit(&self, hit: &RewriteHit) {
        let current = crate::domain::rewrite_prep::admitted_runtime(
            self.relations.application,
            &hit.candidate.public_name.catalog_name,
        );
        self.materialized_views
            .remove_if_same(current, &hit.candidate);
    }

    /// Keep the qualified candidate paired with its statement function catalogue.
    pub async fn qualify_indexed_view_storage(
        &self,
        hit: &RewriteHit,
        physical: &HashSet<TableIdentity>,
    ) -> Result<
        Option<(
            Arc<QualifiedMvStorageRead>,
            &'r novarocks_functions::EngineFunctionCatalog,
        )>,
        SqlCompileError,
    > {
        let _round = self.resolving.lock().await;
        let Some(functions) = self.functions else {
            return Ok(None);
        };
        let materializer = self.relations.materializer()?;
        let Some(view) = materializer
            .retained_indexed_view(&hit.candidate.public_name)
            .await?
        else {
            self.invalidate_hit(hit);
            return Ok(None);
        };
        if view.planning_pin.control_runtime_id() != hit.runtime {
            return Ok(None);
        }
        if let Some(current) = &view.current {
            if current.version.uuid != hit.candidate.view_uuid
                || !matches!(
                    current.kind,
                    novarocks_connector_types::ConnectorObjectKind::MaterializedView { .. }
                )
            {
                self.invalidate_hit(hit);
                return Ok(None);
            }
        } else {
            return Ok(None);
        }
        let read = self
            .qualify_view_storage(
                &materializer,
                view,
                ViewStorageUse::Rewrite(hit, physical),
                &mut HashSet::new(),
            )
            .await?;
        Ok(read.map(|read| (read, functions.catalog.as_ref())))
    }

    async fn qualify_view_storage(
        &self,
        materializer: &CatalogServiceMaterializer<'_>,
        view: ConnectorQueryViewMaterialization,
        usage: ViewStorageUse<'_>,
        active: &mut HashSet<TableIdentity>,
    ) -> Result<Option<Arc<QualifiedMvStorageRead>>, SqlCompileError> {
        let key = view.definition.identity.clone();
        let context = self.relations.access.connector_context();
        let control = context.original_operation_control();
        control.check_active().map_err(connector_error)?;
        let bindings = self.relations.access.bindings();
        let cached = match &usage {
            ViewStorageUse::Historical(edge) => bindings
                .mv
                .mv_historical_reads
                .lock()
                .await
                .get(edge)
                .cloned(),
            ViewStorageUse::NamedRead => bindings.mv.mv_view_reads.lock().await.get(&key).cloned(),
            ViewStorageUse::Rewrite(..) => None,
        };
        if let Some(result) = cached {
            return Ok(result);
        }
        if !active.insert(key.clone()) {
            return Err(SqlCompileError::Analyze(
                novarocks_sql::analyze_error::AnalyzeError::view_is_recursive(
                    format!(
                        "Materialized view '{}' recursively depends on itself",
                        key.fqn()
                    ),
                    None,
                ),
            ));
        }
        let result = self
            .prove_view_storage(materializer, &view, &usage, active)
            .await;
        active.remove(&key);
        control.check_active().map_err(connector_error)?;
        let qualified = result?.map(Arc::new);
        match usage {
            ViewStorageUse::Historical(edge) => {
                bindings
                    .mv
                    .mv_historical_reads
                    .lock()
                    .await
                    .insert(edge, qualified.clone());
            }
            ViewStorageUse::NamedRead => {
                bindings
                    .mv
                    .mv_view_reads
                    .lock()
                    .await
                    .insert(key, qualified.clone());
            }
            ViewStorageUse::Rewrite(..) => {}
        }
        Ok(qualified)
    }

    async fn prove_view_storage(
        &self,
        materializer: &CatalogServiceMaterializer<'_>,
        view: &ConnectorQueryViewMaterialization,
        usage: &ViewStorageUse<'_>,
        active: &mut HashSet<TableIdentity>,
    ) -> Result<Option<QualifiedMvStorageRead>, SqlCompileError> {
        let Some(functions) = self.functions else {
            return Ok(None);
        };
        let context = self.relations.access.connector_context();
        let expected = match usage {
            ViewStorageUse::Historical(edge) => Some(edge),
            ViewStorageUse::NamedRead | ViewStorageUse::Rewrite(..) => None,
        };
        let Some(candidate) = observe_mv_storage_candidate_in_query(
            view,
            expected,
            self.relations.access.bindings(),
            context.clone(),
            |object| {
                if let ViewStorageUse::Rewrite(hit, _) = usage
                    && object != &hit.candidate.storage_object_id
                {
                    self.invalidate_hit(hit);
                    return false;
                }
                true
            },
        )
        .await?
        else {
            return Ok(None);
        };
        if matches!(usage, ViewStorageUse::Rewrite(..))
            && candidate.current.publication_policy_applied()
        {
            tracing::debug!(view = %view.definition.identity.fqn(), "Skipping MV rewrite because stored rows were computed under read policies");
            return Ok(None);
        }
        let policy = match usage {
            ViewStorageUse::Historical(_) => None,
            ViewStorageUse::NamedRead | ViewStorageUse::Rewrite(..) => {
                Some(candidate.read_policy()?)
            }
        };
        let definition = &view.definition;
        if candidate.current.servable_publication().is_none()
            || candidate.current.scan_snapshot.is_none()
        {
            if matches!(usage, ViewStorageUse::NamedRead) {
                self.apply_named_policy(
                    &definition.identity,
                    MvReadFreshness::Ineligible(
                        MvStorageReadCandidate::missing_publication_reason(&candidate.current),
                    ),
                    policy,
                )?;
            }
            return Ok(None);
        };
        let storage = self.observation;
        let bindings = self.relations.access.bindings();
        if matches!(usage, ViewStorageUse::NamedRead)
            && let Some(policy) = policy
            && policy.grace != Some(Duration::ZERO)
            && candidate.usable_refresh_dependency()
            && let Some(state) = candidate
                .current
                .servable_publication()
                .and_then(|p| p.refresh_state.as_ref())
            && policy.permits_stale(
                state.refresh_start_timestamp_ms,
                self.statement_start_duration()?,
            )
        {
            return candidate
                .bind(storage, bindings, None, None, context.clone())
                .map(Some);
        }
        if let ViewStorageUse::Rewrite(_, physical) = usage
            && !crate::domain::rewrite_prep::binding_sources_requested(
                &candidate.current.versions.binding_document,
                physical,
            )
        {
            return Ok(None);
        }
        let assessment = self
            .assess_sources(
                materializer,
                &candidate.current,
                definition,
                functions,
                active,
                matches!(usage, ViewStorageUse::Rewrite(..)),
            )
            .await?;
        let freshness = assessment.freshness;
        let serving = match usage {
            ViewStorageUse::Historical(_) => matches!(
                freshness,
                MvReadFreshness::Exact
                    | MvReadFreshness::Unknown { .. }
                    | MvReadFreshness::Stale {
                        reason: MvStaleReason::SourcesOlder,
                        ..
                    }
            ),
            ViewStorageUse::NamedRead => {
                self.apply_named_policy(&definition.identity, freshness, policy)?
            }
            ViewStorageUse::Rewrite(..) => {
                !assessment.changes.unknown
                    && rewrite_eligible(
                        freshness,
                        policy.expect("rewrite has its view policy"),
                        self.mv_query_started_at(freshness)?,
                    )
            }
        };
        if !serving {
            return Ok(None);
        }
        candidate
            .bind(storage, bindings, None, Some(assessment), context.clone())
            .map(Some)
    }

    /// Keep the same classification through SQL analysis, persistence projection
    /// and source observation. A rewrite also reports the stored diagnostic.
    async fn assess_sources(
        &self,
        materializer: &CatalogServiceMaterializer<'_>,
        current: &MvKeyedObservedCurrentDocuments,
        definition: &SqlViewDefinition,
        functions: &ViewReadFunctions,
        active: &mut HashSet<TableIdentity>,
        rewrite: bool,
    ) -> Result<MvSourceAssessment, SqlCompileError> {
        let mut assessment = match self
            .prove_view_sources(materializer, current, definition, functions, active)
            .await
        {
            Err(SqlCompileError::Analyze(cause)) if is_definition_failure(&cause) => {
                if rewrite {
                    return Err(definition_failure(
                        definition,
                        SqlCompileError::Analyze(cause),
                    ));
                }
                Ok(MvSourceAssessment::ineligible(
                    MvIneligibleReason::DefinitionRejected,
                ))
            }
            result => result,
        }?;
        // Named reads and inventory share this exact V/S observation. Policy
        // changes alone do not invalidate P. Only its recorded inputs matter.
        if let Some(publication) = current.servable_publication()
            && let Some(state) = &publication.refresh_state
        {
            let policy = crate::domain::policy_sources::compare_policy_sources(
                Some(publication),
                self.relations.control,
                self.relations.access.connector_context(),
                None,
            )
            .await
            .map_err(connector_error)?;
            assessment.changes.merge(policy);
            if matches!(assessment.freshness, MvReadFreshness::Ineligible(_)) {
                assessment.changes.record(None);
            } else {
                assessment.freshness =
                    MvStorageReadCandidate::read_freshness(current, assessment.changes);
            }
            assessment.changes = assessment
                .changes
                .at_publication(state.refresh_start_timestamp_ms);
            assessment.sources_exact = assessment.changes.exact();
        }
        Ok(assessment)
    }

    async fn prove_view_sources(
        &self,
        materializer: &CatalogServiceMaterializer<'_>,
        current: &MvKeyedObservedCurrentDocuments,
        definition: &SqlViewDefinition,
        functions: &ViewReadFunctions,
        active: &mut HashSet<TableIdentity>,
    ) -> Result<MvSourceAssessment, SqlCompileError> {
        let children = MvStorageReadCandidate::historical_children(current)?;
        let context = self.relations.access.connector_context();
        let catalog = Some(definition.default_catalog.as_ref());
        let database = definition.default_database.as_ref();
        let control = self
            .planning
            .cloned()
            .unwrap_or_else(|| sql_compile_control_from_connector_request(context));
        let (query, mut preparation) = prepare_storage_definition(definition, &control, |names| {
            self.relations
                .access
                .bindings()
                .observe_catalog_qualifications(names, self.relations.application)
        })?;
        let in_definition = |error| definition_failure(definition, error);
        while !preparation.needs().is_empty() {
            let mut facts = Vec::with_capacity(preparation.needs().len());
            let mut bound_source_missing = false;
            for need in preparation.needs() {
                let complete = preparation.needs().iter().any(|request| {
                    request.version().is_some() && request.relation() == need.relation()
                });
                let Some(fact) = self
                    .resolve_historical_dependency(materializer, need, complete, &children, active)
                    .await?
                else {
                    return Ok(MvSourceAssessment::ineligible(
                        MvIneligibleReason::HistoryBroken,
                    ));
                };
                if matches!(
                    fact.outcome(),
                    CatalogRelationOutcome::Missing {
                        kind: CatalogRelationMissingKind::Table,
                        ..
                    }
                ) && current
                    .versions
                    .binding_document
                    .occurrences
                    .iter()
                    .any(|occurrence| {
                        let relation = need.relation();
                        occurrence.catalog_at_binding == relation.catalog
                            && occurrence.namespace_at_binding == relation.namespace
                            && occurrence.relation_at_binding == relation.table
                    })
                {
                    bound_source_missing = true;
                }
                facts.push(fact);
            }
            if bound_source_missing {
                // The original source is absent, so this read cannot establish
                // the publication's source coverage. INLINE reuses the retained
                // relation observation to report the actual missing source.
                return Ok(MvSourceAssessment::ineligible(
                    MvIneligibleReason::DefinitionRejected,
                ));
            }
            self.relations.complete_view_owners(&mut facts).await?;
            preparation = preparation
                .continue_catalog(facts.into_boxed_slice())
                .map_err(in_definition)?;
        }
        let captured = preparation.capture(&[]).map_err(in_definition)?;
        // This only decides whether the stored data still matches the current
        // definition. The caller's own access to the materialized view is
        // checked by the query, so the definition's access records are unused.
        let analysis = analyze_mv_select_with_captured_catalog(
            catalog,
            &captured,
            database,
            &query,
            novarocks_sql::compiler::CheckSubject::Statement,
            functions.catalog.as_ref(),
            self.required_constants.sealed_functions(),
            functions.policy,
            control,
        )?;
        let sql = analysis.refresh_input.create_persistence_facts()?;
        drop(analysis);
        MvStorageReadCandidate::prove_sources(
            current,
            self.observation,
            &sql,
            self.relations.access.bindings(),
            context.clone(),
        )
        .await
    }

    fn apply_named_policy(
        &self,
        view: &TableIdentity,
        freshness: MvReadFreshness,
        policy: Option<crate::freshness::MvRefreshPolicy>,
    ) -> Result<bool, SqlCompileError> {
        let policy = policy.expect("named read has its view policy");
        Ok(
            match route_named_read(freshness, policy, self.mv_query_started_at(freshness)?) {
                MvNamedRead::Storage => true,
                MvNamedRead::Inline => false,
                MvNamedRead::Fail => {
                    return Err(SqlCompileError::Analyze(
                        novarocks_sql::analyze_error::AnalyzeError::view_is_stale(
                            format!("Materialized view '{}' is stale", view.fqn()),
                            None,
                        ),
                    ));
                }
            },
        )
    }

    fn mv_query_started_at(&self, freshness: MvReadFreshness) -> Result<Duration, SqlCompileError> {
        if !matches!(
            freshness,
            MvReadFreshness::Stale { .. } | MvReadFreshness::Unknown { .. }
        ) {
            return Ok(Duration::ZERO);
        }
        self.statement_start_duration()
    }

    fn statement_start_duration(&self) -> Result<Duration, SqlCompileError> {
        let start = self.statement_start.ok_or_else(|| {
            SqlCompileError::InvalidRequest(
                "MV staleness requires the original statement time".into(),
            )
        })?;
        let seconds = u64::try_from(start.seconds()).map_err(|_| {
            SqlCompileError::InvalidRequest("MV statement start precedes the Unix epoch".into())
        })?;
        Ok(Duration::new(seconds, start.nanos()))
    }
}
