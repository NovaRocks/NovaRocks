// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements. See the NOTICE file distributed
// with this work for additional information regarding copyright ownership.
// The ASF licenses this file to you under the Apache License, Version 2.0.

use std::collections::HashSet;
use std::sync::Arc;

use futures::future::BoxFuture;
use novarocks_spi::connector::ConnectorOperationControl;
use novarocks_sql::compiler::{
    CatalogRelationFact, CatalogRelationNeed, CatalogRelationOutcome,
    SqlCapturedCatalogPreparation, SqlCompileError, quoted_metadata_catalogs,
};
use novarocks_types::naming::TableIdentity;

use crate::catalog_application::query_catalog::relation::ConnectorQueryViewMaterialization;
use crate::catalog_application::query_materializer::CatalogServiceMaterializer;
use crate::mv::domain::{
    analysis_adapter::analyze_mv_select_with_captured_catalog,
    refresh::definition::read_stored_mv_query,
    view_read::{
        QualifiedMvStorageRead, observe_mv_storage_candidate, optional_read, provider_error,
    },
};
use crate::query_execution::planning::sql_compile_control_from_connector_request;

use super::FrontendCatalogFacts;

#[derive(Clone)]
pub(super) struct ViewReadFunctions {
    pub(super) catalog: Arc<novarocks_functions::EngineFunctionCatalog>,
    pub(super) policy: novarocks_functions::ConstantValidation,
}

impl FrontendCatalogFacts {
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
                .qualify_view_storage(materializer, view, active)
                .await?
            else {
                return Ok(fact);
            };
            CatalogRelationFact::resolved(need, storage.public_table.clone())
                .map_err(|error| SqlCompileError::Compilation(error.to_string()))
        })
    }

    pub(crate) async fn qualify_indexed_view_storage(
        &self,
        expected: &novarocks_mv_application::persistence::keyed_documents::MvPublicViewObservation,
    ) -> Result<Option<Arc<QualifiedMvStorageRead>>, SqlCompileError> {
        let _round = self.resolving.lock().await;
        if self.owners.view_read_functions.is_none() {
            return Ok(None);
        }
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
        self.qualify_view_storage(&materializer, view, &mut HashSet::new())
            .await
    }

    async fn qualify_view_storage(
        &self,
        materializer: &CatalogServiceMaterializer<'_>,
        view: ConnectorQueryViewMaterialization,
        active: &mut HashSet<TableIdentity>,
    ) -> Result<Option<Arc<QualifiedMvStorageRead>>, SqlCompileError> {
        let key = view.definition.identity.clone();
        let context = &self.scope.connector_context;
        let control = context.original_operation_control();
        control.check_active().map_err(provider_error)?;
        let bindings = &self.scope.bindings;
        if let Some(result) = bindings.mv_view_reads.lock().await.get(&key).cloned() {
            return Ok(result);
        }
        // Raw view expansion still owns the diagnosed cycle. An optional
        // storage proof cannot bypass it or leave an in-progress entry pinned.
        if !active.insert(key.clone()) {
            return Ok(None);
        }
        let result = self.prove_view_storage(materializer, &view, active).await;
        active.remove(&key);
        control.check_active().map_err(provider_error)?;
        let qualified = optional_read(result)?.flatten().map(Arc::new);
        bindings
            .mv_view_reads
            .lock()
            .await
            .insert(key, qualified.clone());
        Ok(qualified)
    }

    async fn prove_view_storage(
        &self,
        materializer: &CatalogServiceMaterializer<'_>,
        view: &ConnectorQueryViewMaterialization,
        active: &mut HashSet<TableIdentity>,
    ) -> Result<Option<QualifiedMvStorageRead>, SqlCompileError> {
        let Some(functions) = &self.owners.view_read_functions else {
            return Ok(None);
        };
        let context = &self.scope.connector_context;
        let Some(candidate) = observe_mv_storage_candidate(view, context.clone(), None).await?
        else {
            return Ok(None);
        };
        let definition = &view.definition;
        let query = read_stored_mv_query(&definition.raw_sql, &definition.identity)?;
        let catalog = Some(definition.default_catalog.as_ref());
        let database = definition.default_database.as_ref();
        let control = self
            .scope
            .planning
            .as_ref()
            .map(|input| input.control.clone())
            .unwrap_or_else(|| sql_compile_control_from_connector_request(context));
        let qualification_names = quoted_metadata_catalogs(&query, catalog, database, &control)?;
        let qualifications = self.scope.bindings.observe_catalog_qualifications(
            &qualification_names,
            self.owners.catalog_application.as_deref(),
        )?;
        let mut preparation = SqlCapturedCatalogPreparation::try_new_with_qualifications(
            query.clone(),
            catalog,
            database,
            control.clone(),
            qualifications,
        )?;
        let mut definition_relations = Vec::new();
        let mut seen = HashSet::new();
        while !preparation.needs().is_empty() {
            let mut facts = Vec::with_capacity(preparation.needs().len());
            for need in preparation.needs() {
                if seen.insert(need.relation().clone()) {
                    definition_relations.push(need.relation().clone());
                }
                let complete = preparation.needs().iter().any(|request| {
                    request.version().is_some() && request.relation() == need.relation()
                });
                facts.push(
                    self.resolve_view_storage(
                        materializer,
                        need,
                        complete,
                        need.version().is_none(),
                        active,
                    )
                    .await?,
                );
            }
            preparation = preparation.continue_catalog(facts.into_boxed_slice())?;
        }
        let captured = preparation.capture(&[])?;
        let analysis = analyze_mv_select_with_captured_catalog(
            catalog,
            &captured,
            database,
            &query,
            functions.catalog.as_ref(),
            self.owners.required_constants.sealed_functions(),
            functions.policy,
            control,
        )?;
        let sql = analysis.refresh_input.create_persistence_facts()?;
        drop(analysis);
        let bindings = &self.scope.bindings;
        let storage = self.owners.mv_storage_observation.as_ref();
        let Some(revisions) = candidate
            .prove_sources(storage, &sql, bindings, context.clone())
            .await?
        else {
            return Ok(None);
        };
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
}
