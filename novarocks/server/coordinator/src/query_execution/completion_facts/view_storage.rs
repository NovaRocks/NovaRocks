// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements. See the NOTICE file distributed
// with this work for additional information regarding copyright ownership.
// The ASF licenses this file to you under the Apache License, Version 2.0.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::Duration;

use novarocks_mv::freshness::{
    MvNamedRead, MvReadFreshness, MvStaleReason, rewrite_eligible, route_named_read,
};

use futures::future::BoxFuture;
use novarocks_catalog_types::naming::TableIdentity;
use novarocks_connector_api::connector::ConnectorOperationControl;
use novarocks_sql::analyze_error::AnalyzeErrorKind;
use novarocks_sql::compiler::{
    CatalogQualifications, CatalogRelationFact, CatalogRelationMissingKind, CatalogRelationNeed,
    CatalogRelationOutcome, SqlCapturedCatalogPreparation, SqlCompileControl, SqlCompileError,
    quoted_metadata_catalogs,
};

use crate::catalog_application::query_catalog::relation::ConnectorQueryViewMaterialization;
use crate::catalog_application::query_materializer::CatalogServiceMaterializer;
use crate::mv::domain::{
    analysis_adapter::analyze_mv_select_with_captured_catalog,
    refresh::definition::{is_definition_failure, read_stored_mv_query, stored_analysis_error},
    view_read::{
        MvHistoricalRead, QualifiedMvStorageRead, connector_error,
        observe_mv_storage_candidate_in_query,
    },
};
use crate::query_execution::planning::sql_compile_control_from_connector_request;
use novarocks_sql::planning::catalog::SqlViewDefinition;

use super::CoordinatorCatalogFacts;

pub(crate) mod authorization;
use authorization::{MvReadAccess, MvReadAuthorization};

#[derive(Clone)]
pub(super) struct ViewReadFunctions {
    pub(super) catalog: Arc<novarocks_functions::EngineFunctionCatalog>,
    pub(super) policy: novarocks_functions::ConstantValidation,
    pub(super) authorization: Option<Arc<dyn MvReadAuthorization>>,
}

use novarocks_mv::rewrite_index::RewriteHit;

enum ViewStorageUse<'a> {
    NamedRead,
    Inventory,
    Historical(MvHistoricalRead),
    Rewrite(&'a RewriteHit, &'a HashSet<TableIdentity>),
}

fn definition_failure(definition: &SqlViewDefinition, error: SqlCompileError) -> SqlCompileError {
    match error {
        SqlCompileError::Analyze(cause) if is_definition_failure(&cause) => {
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
pub(crate) fn prepare_storage_definition(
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

impl CoordinatorCatalogFacts {
    pub(super) fn resolve_view_storage<'a>(
        &'a self,
        materializer: &'a CatalogServiceMaterializer<'_>,
        need: &'a CatalogRelationNeed,
        complete_first: bool,
        allow_storage: bool,
        active: &'a mut HashSet<TableIdentity>,
    ) -> BoxFuture<'a, Result<CatalogRelationFact, SqlCompileError>> {
        Box::pin(async move {
            let fact = materializer
                .resolve_relation_fact_with_coverage(need, complete_first)
                .await?;
            if !allow_storage || self.owners.view_read_functions.is_none() {
                return Ok(fact);
            }
            let CatalogRelationOutcome::View(definition) = fact.outcome() else {
                return Ok(fact);
            };
            let Some(view) = materializer.retained_view(need)? else {
                return Ok(fact);
            };
            if !Arc::ptr_eq(definition, &view.definition) {
                return Ok(fact);
            }
            let Some(storage) = self
                .qualify_view_storage(
                    materializer,
                    view,
                    ViewStorageUse::NamedRead,
                    &self.mv_access(),
                    active,
                )
                .await?
            else {
                return Ok(fact);
            };
            CatalogRelationFact::resolved(need, storage.public_table.clone())
                .map_err(|error| SqlCompileError::Compilation(error.to_string()))
        })
    }

    fn resolve_historical_dependency<'a>(
        &'a self,
        materializer: &'a CatalogServiceMaterializer<'_>,
        need: &'a CatalogRelationNeed,
        complete_first: bool,
        children: &'a HashMap<TableIdentity, MvHistoricalRead>,
        access: &'a MvReadAccess,
        active: &'a mut HashSet<TableIdentity>,
    ) -> BoxFuture<'a, Result<Option<CatalogRelationFact>, SqlCompileError>> {
        Box::pin(async move {
            access.authorize_select(
                self.mv_authorization(),
                need.relation(),
                &self.scope.connector_context,
            )?;
            let fact = materializer
                .resolve_relation_fact_with_coverage(need, complete_first)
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
                    access,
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

    // System-table freshness comes from the statement's public inventory.
    // It neither discovers nor populates rewrite hints.
    pub(super) async fn qualify_inventory_storage(
        &self,
        expected: &novarocks_mv::persistence::keyed_documents::MvPublicViewObservation,
    ) -> Result<Option<Arc<QualifiedMvStorageRead>>, SqlCompileError> {
        let _round = self.resolving.lock().await;
        let materializer = self.materializer()?;
        let Some(view) = materializer
            .retained_indexed_view(&expected.identity)
            .await?
        else {
            return Ok(None);
        };
        if view
            .current
            .as_ref()
            .is_none_or(|current| current.version.uuid != expected.version.uuid)
        {
            return Ok(None);
        }
        self.qualify_view_storage(
            &materializer,
            view,
            ViewStorageUse::Inventory,
            &self.mv_access(),
            &mut HashSet::new(),
        )
        .await
    }

    fn invalidate_hit(&self, hit: &RewriteHit) {
        let current = crate::mv::domain::rewrite_prep::admitted_runtime(
            self.owners.catalog_application.as_deref(),
            &hit.candidate.public_name.catalog_name,
        );
        self.owners
            .materialized_views
            .remove_if_same(current, &hit.candidate);
    }

    /// Keep the qualified candidate paired with its statement function catalogue.
    pub(crate) async fn qualify_indexed_view_storage(
        &self,
        hit: &RewriteHit,
        physical: &HashSet<TableIdentity>,
    ) -> Result<
        Option<(
            Arc<QualifiedMvStorageRead>,
            &novarocks_functions::EngineFunctionCatalog,
        )>,
        SqlCompileError,
    > {
        let _round = self.resolving.lock().await;
        let Some(functions) = &self.owners.view_read_functions else {
            return Ok(None);
        };
        let materializer = self.materializer()?;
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
                &self.mv_access(),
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
        access: &MvReadAccess,
        active: &mut HashSet<TableIdentity>,
    ) -> Result<Option<Arc<QualifiedMvStorageRead>>, SqlCompileError> {
        let key = view.definition.identity.clone();
        let context = &self.scope.connector_context;
        let control = context.original_operation_control();
        control.check_active().map_err(connector_error)?;
        let bindings = &self.scope.bindings;
        if !matches!(usage, ViewStorageUse::Historical(_)) {
            access.authorize_select(self.mv_authorization(), &key, context)?;
        }
        let cached = match &usage {
            ViewStorageUse::Historical(edge) => bindings
                .mv_historical_reads
                .lock()
                .await
                .get(&(edge.clone(), access.clone()))
                .cloned(),
            ViewStorageUse::NamedRead => bindings.mv_view_reads.lock().await.get(&key).cloned(),
            ViewStorageUse::Rewrite(..) => None,
            ViewStorageUse::Inventory => {
                bindings.mv_inventory_reads.lock().await.get(&key).cloned()
            }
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
            .prove_view_storage(materializer, &view, &usage, access, active)
            .await;
        active.remove(&key);
        control.check_active().map_err(connector_error)?;
        let qualified = result?.map(Arc::new);
        match usage {
            ViewStorageUse::Historical(edge) => {
                bindings
                    .mv_historical_reads
                    .lock()
                    .await
                    .insert((edge, access.clone()), qualified.clone());
            }
            ViewStorageUse::NamedRead => {
                bindings
                    .mv_view_reads
                    .lock()
                    .await
                    .insert(key, qualified.clone());
            }
            ViewStorageUse::Rewrite(..) => {}
            ViewStorageUse::Inventory => {
                bindings
                    .mv_inventory_reads
                    .lock()
                    .await
                    .insert(key, qualified.clone());
            }
        }
        Ok(qualified)
    }

    async fn prove_view_storage(
        &self,
        materializer: &CatalogServiceMaterializer<'_>,
        view: &ConnectorQueryViewMaterialization,
        usage: &ViewStorageUse<'_>,
        access: &MvReadAccess,
        active: &mut HashSet<TableIdentity>,
    ) -> Result<Option<QualifiedMvStorageRead>, SqlCompileError> {
        let Some(functions) = &self.owners.view_read_functions else {
            return Ok(None);
        };
        let context = &self.scope.connector_context;
        let expected = match usage {
            ViewStorageUse::Historical(edge) => Some(edge),
            ViewStorageUse::NamedRead | ViewStorageUse::Inventory | ViewStorageUse::Rewrite(..) => {
                None
            }
        };
        let Some(candidate) = observe_mv_storage_candidate_in_query(
            view,
            expected,
            &self.scope.bindings,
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
        let policy = match usage {
            ViewStorageUse::Historical(_) => None,
            ViewStorageUse::NamedRead | ViewStorageUse::Inventory | ViewStorageUse::Rewrite(..) => {
                Some(candidate.read_policy()?)
            }
        };
        let definition = &view.definition;
        let admitted = match (
            candidate.current.servable_publication(),
            candidate.current.scan_snapshot,
        ) {
            (Some(publication), Some(_)) => access.admit_publication(
                self.mv_authorization(),
                &candidate.current.public_view,
                publication,
                context,
            )?,
            _ => None,
        };
        let Some(definition_access) = admitted else {
            if matches!(usage, ViewStorageUse::NamedRead) {
                self.apply_named_policy(
                    &definition.identity,
                    MvReadFreshness::Unavailable,
                    policy,
                )?;
            }
            return Ok(None);
        };
        if let ViewStorageUse::Rewrite(_, physical) = usage
            && !crate::mv::domain::rewrite_prep::binding_sources_requested(
                &candidate.current.versions.binding_document,
                physical,
            )
        {
            return Ok(None);
        }
        let children = candidate.historical_children()?;

        let catalog = Some(definition.default_catalog.as_ref());
        let database = definition.default_database.as_ref();
        let control = self
            .scope
            .planning
            .as_ref()
            .map(|input| input.control.clone())
            .unwrap_or_else(|| sql_compile_control_from_connector_request(context));
        let (query, mut preparation) = prepare_storage_definition(definition, &control, |names| {
            self.scope
                .bindings
                .observe_catalog_qualifications(names, self.owners.catalog_application.as_deref())
        })?;
        let in_definition = |error| definition_failure(definition, error);
        let mut definition_relations = Vec::new();
        let mut seen = HashSet::new();
        while !preparation.needs().is_empty() {
            let mut facts = Vec::with_capacity(preparation.needs().len());
            let mut bound_source_missing = false;
            for need in preparation.needs() {
                if seen.insert(need.relation().clone()) {
                    definition_relations.push(need.relation().clone());
                }
                let complete = preparation.needs().iter().any(|request| {
                    request.version().is_some() && request.relation() == need.relation()
                });
                let Some(fact) = self
                    .resolve_historical_dependency(
                        materializer,
                        need,
                        complete,
                        &children,
                        &definition_access,
                        active,
                    )
                    .await?
                else {
                    if matches!(usage, ViewStorageUse::NamedRead) {
                        self.apply_named_policy(
                            &definition.identity,
                            MvReadFreshness::Unavailable,
                            policy,
                        )?;
                    }
                    return Ok(None);
                };
                if matches!(
                    fact.outcome(),
                    CatalogRelationOutcome::Missing {
                        kind: CatalogRelationMissingKind::Table,
                        ..
                    }
                ) && candidate
                    .current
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
                if matches!(usage, ViewStorageUse::NamedRead) {
                    self.apply_named_policy(
                        &definition.identity,
                        MvReadFreshness::Unavailable,
                        policy,
                    )?;
                }
                return Ok(None);
            }
            self.complete_view_owners(&mut facts).await?;
            preparation = preparation
                .continue_catalog(facts.into_boxed_slice())
                .map_err(in_definition)?;
        }
        let captured = preparation.capture(&[]).map_err(in_definition)?;
        let analysis = match analyze_mv_select_with_captured_catalog(
            catalog,
            &captured,
            database,
            &query,
            functions.catalog.as_ref(),
            self.owners.required_constants.sealed_functions(),
            functions.policy,
            control,
        ) {
            Err(SqlCompileError::Analyze(error))
                if matches!(
                    error.kind(),
                    AnalyzeErrorKind::UnknownColumn | AnalyzeErrorKind::MvDefinitionEffect
                ) && candidate.usable_refresh_dependency()
                    && matches!(usage, ViewStorageUse::NamedRead) =>
            {
                // A rebound view can invalidate storage eligibility even with
                // unchanged snapshots. INLINE analyzes the current definition
                // as a query, while FAIL still rejects unavailable storage.
                self.apply_named_policy(
                    &definition.identity,
                    MvReadFreshness::Unavailable,
                    policy,
                )?;
                return Ok(None);
            }
            result => result.map_err(in_definition)?,
        };
        let sql = analysis.refresh_input.create_persistence_facts()?;
        drop(analysis);
        let bindings = &self.scope.bindings;
        let storage = self.owners.mv_storage_observation.as_ref();
        let Some(revisions) = candidate
            .prove_sources(storage, &sql, bindings, context.clone())
            .await?
        else {
            if matches!(usage, ViewStorageUse::NamedRead) {
                self.apply_named_policy(
                    &definition.identity,
                    MvReadFreshness::Unavailable,
                    policy,
                )?;
            }
            return Ok(None);
        };
        let freshness = candidate.read_freshness(&revisions);
        let serving = match usage {
            ViewStorageUse::Historical(_) => matches!(
                freshness,
                MvReadFreshness::Exact
                    | MvReadFreshness::Stale {
                        reason: MvStaleReason::SourcesOlder,
                        ..
                    }
            ),
            ViewStorageUse::NamedRead => {
                self.apply_named_policy(&definition.identity, freshness, policy)?
            }
            ViewStorageUse::Inventory | ViewStorageUse::Rewrite(..) => rewrite_eligible(
                freshness,
                policy.expect("rewrite has its view policy"),
                self.mv_query_started_at(freshness)?,
            ),
        };
        if !serving {
            return Ok(None);
        }
        candidate
            .bind(
                storage,
                bindings,
                None,
                revisions,
                definition_relations,
                context.clone(),
            )
            .map(Some)
    }

    fn mv_access(&self) -> MvReadAccess {
        let caller = self.scope.query_observer_principal.clone();
        MvReadAccess {
            statement_start: self.scope.statement_start,
            principal: caller.clone(),
            caller,
        }
    }

    fn mv_authorization(&self) -> Option<&dyn MvReadAuthorization> {
        self.owners
            .view_read_functions
            .as_ref()?
            .authorization
            .as_deref()
    }

    fn apply_named_policy(
        &self,
        view: &TableIdentity,
        freshness: MvReadFreshness,
        policy: Option<novarocks_mv::freshness::MvRefreshPolicy>,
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
        if !matches!(freshness, MvReadFreshness::Stale { .. }) {
            return Ok(Duration::ZERO);
        }
        let start = self.scope.statement_start.ok_or_else(|| {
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
