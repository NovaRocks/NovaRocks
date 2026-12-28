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

//! Resolve storage and rewrites from the same observed catalog facts.
pub mod inventory;
use crate::{
    domain::rewrite_prep::freeze_materialized_view_fact_with_ports_async,
    rewrite_index::RewriteIndex, view_storage,
};
use async_trait::async_trait;
use novarocks_catalog::completion_facts::CatalogViews;
#[cfg(novarocks_dev_controls)]
use novarocks_connector_api::connector::ConnectorOperationControl;
#[cfg(novarocks_dev_controls)]
use novarocks_query::preparation::bindings::CatalogResolutionError;
use novarocks_sql::compiler::{
    CatalogRelationFact, CatalogRelationNeed, MaterializedViewFact, MaterializedViewNeed,
    SqlCompileError,
};
pub type CoordinatorCatalogFacts =
    novarocks_catalog::completion_facts::CoordinatorCatalogFacts<RewriteIndex>;
pub type CoordinatorSystemTableFacts =
    novarocks_catalog::completion_facts::system_source::CoordinatorSystemTableFacts<RewriteIndex>;
pub trait StorageReaderExt {
    fn storage(&self) -> view_storage::StorageReader<'_>;
}
impl StorageReaderExt for CoordinatorCatalogFacts {
    fn storage(&self) -> view_storage::StorageReader<'_> {
        view_storage::StorageReader {
            relations: novarocks_catalog::query_materializer::RelationInputs {
                access: &self.scope.access,
                control: &self.owners.connector_control,
                service: &self.owners.catalog_service,
                overlays: &self.scope.query_local_overlays,
                application: self.owners.catalog_application.as_deref(),
                views: &self.local_views,
                system: self.owners.system_relations(),
            },
            resolving: &self.resolving,
            functions: self.owners.view_read_functions.as_ref(),
            observation: self.owners.mv_storage_observation.as_ref(),
            required_constants: &self.owners.required_constants,
            materialized_views: &self.owners.materialized_views,
            planning: self.scope.planning.as_ref().map(|input| &input.control),
            statement_start: self.scope.statement_start,
        }
    }
}
#[async_trait]
impl CatalogViews for RewriteIndex {
    type Bindings = crate::bindings::MvBindings;
    type InventoryRow = inventory::InventoryRow;
    async fn project_rows(
        source: &CoordinatorSystemTableFacts,
        request: &novarocks_query::system_tables::SystemTableRequest<'_>,
        batches: &mut novarocks_query::system_tables::Batches<'_>,
    ) -> Result<(), novarocks_query::system_tables::SystemTableError> {
        crate::system_tables::project_rows(source, request, batches).await
    }
    async fn resolve_relations(
        catalog: &CoordinatorCatalogFacts,
        needs: &[CatalogRelationNeed],
    ) -> Result<Vec<CatalogRelationFact>, SqlCompileError> {
        let storage = catalog.storage();
        let materializer = storage.relations.materializer()?;
        let mut visiting = std::collections::HashSet::new();
        let historical_names: std::collections::HashSet<_> = needs
            .iter()
            .filter(|need| need.version().is_some())
            .map(CatalogRelationNeed::relation)
            .collect();
        let mut facts = Vec::with_capacity(needs.len());
        for need in needs {
            // Local views and generated overlays retain their precedence.
            if let Some(fact) = materializer.local_view_fact(need) {
                facts.push(fact?);
                continue;
            }
            facts.push(
                storage
                    .resolve_view_storage(
                        &materializer,
                        need,
                        historical_names.contains(need.relation()),
                        need.allows_fresh_mv_storage(),
                        &mut visiting,
                    )
                    .await?,
            );
        }
        storage.relations.complete_view_owners(&mut facts).await?;
        Ok(facts)
    }
    /// A missing candidate is an optional fact. Original statement control
    /// failures retain their typed outcome.
    async fn resolve_materialized_views(
        catalog: &CoordinatorCatalogFacts,
        needs: &[MaterializedViewNeed],
    ) -> Result<Vec<MaterializedViewFact>, SqlCompileError> {
        let mut facts = Vec::with_capacity(needs.len());
        for need in needs {
            let fact = freeze_materialized_view_fact_with_ports_async(
                need,
                &catalog.owners.materialized_views,
                catalog.owners.catalog_application.as_deref(),
                catalog.scope.access.bindings(),
                &catalog.storage(),
                catalog.scope.access.connector_context(),
            )
            .await?;
            #[cfg(novarocks_dev_controls)]
            if let Some(rewrite) = &catalog.scope.rewrite_observation
                && matches!(
                    fact.outcome(),
                    novarocks_sql::compiler::MaterializedViewOutcome::Observed(definitions)
                    if !definitions.is_empty()
                )
                && let Err(error) = rewrite.after_verified_candidate().await
            {
                catalog
                    .scope
                    .access
                    .connector_context()
                    .original_operation_control()
                    .check_active()
                    .map_err(|cause| {
                        CatalogResolutionError::from_connector(cause).into_compile()
                    })?;
                return Err(SqlCompileError::InvalidRequest(error));
            }
            facts.push(fact);
        }
        Ok(facts)
    }
}
