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

//! Complete ordinary observations with the original refresh's storage qualification.
use super::io_gate::{MvRefreshPreparationIo, connector_error, contract_error};
use crate::bindings::CatalogServiceMaterializer;
use crate::domain::application::{MvApplicationError, MvApplicationErrorKind};
use novarocks_catalog::query_materializer::{CapturedRelation, OriginalCatalogError};
use novarocks_query::preparation::bindings::CatalogResolutionError;
use novarocks_sql::compiler::{CatalogRelationFact, CatalogRelationNeed};
use std::sync::Arc;

pub fn catalog_error(error: OriginalCatalogError) -> MvApplicationError {
    match error {
        OriginalCatalogError::Contract(message) => contract_error(message),
        OriginalCatalogError::Admission(error) => {
            let cause = error
                .source_failure()
                .cloned()
                .unwrap_or_else(|| novarocks_failure_types::SharedFailureCause::new(error.clone()));
            MvApplicationError::new(MvApplicationErrorKind::Engine, error.to_string())
                .with_original_failure(cause)
        }
        OriginalCatalogError::Compile(error) => MvApplicationError::from_compile(error),
        OriginalCatalogError::Relation(error) => original_relation_error(error),
        OriginalCatalogError::Connector(error) => connector_error(error),
    }
}
fn original_relation_error(
    error: CatalogResolutionError,
) -> crate::domain::application::MvApplicationError {
    use crate::domain::application::MvApplicationError;
    match error.original_connector() {
        Some((connector, source)) => {
            let control = source
                .downcast_ref::<novarocks_scalar_types::CompileControlError>()
                .cloned();
            MvApplicationError::new(
                crate::execution::refresh_preparation::io_gate::connector_error_kind(connector),
                error.message(),
            )
            .with_original_failure(source.clone())
            .with_compile_control(control)
        }
        None => MvApplicationError::from_compile(error.into_compile()),
    }
}

pub async fn resolve_original_relation_fact(
    materializer: &CatalogServiceMaterializer<'_>,
    storage: Option<&dyn novarocks_connector_api::connector::MvStorageObservationPort>,
    need: &CatalogRelationNeed,
    controls: &dyn novarocks_connector_api::connector::ConnectorControlResolver,
    context: novarocks_connector_api::connector::ConnectorRequestContext,
    io: &MvRefreshPreparationIo,
    complete_first: bool,
) -> Result<CatalogRelationFact, MvApplicationError> {
    let fact = match materializer
        .capture_original_relation(need, controls, context.clone(), io, complete_first)
        .await
        .map_err(catalog_error)?
    {
        CapturedRelation::Completed(fact) => return Ok(fact),
        CapturedRelation::Observed(fact) => fact,
    };
    let bindings = materializer.bindings();
    let relation = need.relation();
    if let (Some(storage), novarocks_sql::compiler::CatalogRelationOutcome::View(definition)) =
        (storage, fact.outcome())
        && let Some(view) = materializer
            .retained_view(need)
            .map_err(crate::domain::application::MvApplicationError::from_compile)?
        && Arc::ptr_eq(definition, &view.definition)
    {
        use crate::domain::application::MvApplicationError;
        use crate::domain::view_read::{observe_mv_storage_candidate, optional_read};
        let previous = bindings
            .mv
            .mv_view_reads
            .lock()
            .await
            .get(relation)
            .cloned();
        let qualified = if let Some(previous) = previous {
            previous
        } else {
            let retained = bindings
                .mv
                .retained_mv_views
                .lock()
                .await
                .get(relation)
                .cloned();
            let needs_captured_source = retained.is_some();
            let observed = if retained.is_some() {
                retained
            } else if bindings.require_catalog_observation_allowed().is_ok() {
                let mut candidate = observe_mv_storage_candidate(&view, context.clone(), Some(io))
                    .await
                    .map_err(MvApplicationError::from_compile)?;
                if let Some(value) = &candidate
                    && !crate::domain::policy_sources::policy_sources_current(
                        value.current.servable_publication(),
                        controls,
                        &context,
                        Some(io),
                    )
                    .await
                    .map_err(crate::execution::refresh_preparation::io_gate::connector_error)?
                {
                    candidate = None;
                }
                candidate
            } else {
                None
            };
            let qualified = match observed {
                Some(candidate) if needs_captured_source => {
                    let binding = materializer
                        .bind_captured_storage(&candidate.current.view.table)
                        .map_err(original_relation_error)?
                        .ok_or_else(|| {
                            crate::execution::refresh_preparation::io_gate::contract_error(
                                "Nested MV replan has no original prepared storage source",
                            )
                        })?;
                    Some(Arc::new(
                        candidate
                            .bind(storage, bindings, Some(binding), None, context)
                            .map_err(MvApplicationError::from_compile)?,
                    ))
                }
                Some(candidate) if candidate.usable_refresh_dependency() => {
                    optional_read(candidate.bind(storage, bindings, None, None, context))
                        .map_err(MvApplicationError::from_compile)?
                        .map(Arc::new)
                }
                Some(_) | None => None,
            };
            bindings
                .mv
                .mv_view_reads
                .lock()
                .await
                .insert(relation.clone(), qualified.clone());
            qualified
        };
        if let Some(qualified) = qualified {
            return CatalogRelationFact::resolved(need, qualified.public_table.clone())
                .map_err(|error| {
                    novarocks_sql::compiler::SqlCompileError::Compilation(format!(
                        "build captured relation fact: {error}"
                    ))
                })
                .map_err(MvApplicationError::from_compile);
        }
    }
    materializer
        .complete_view_fact(fact)
        .map_err(crate::domain::application::MvApplicationError::from_compile)
}
