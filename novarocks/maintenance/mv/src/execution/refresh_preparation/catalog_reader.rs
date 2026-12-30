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
    need: &CatalogRelationNeed,
    controls: &dyn novarocks_connector_api::connector::ConnectorControlResolver,
    context: novarocks_connector_api::connector::ConnectorRequestContext,
    io: &MvRefreshPreparationIo,
) -> Result<CatalogRelationFact, MvApplicationError> {
    let fact = match materializer
        .capture_original_relation(need, controls, context, io, false)
        .await
        .map_err(catalog_error)?
    {
        CapturedRelation::Completed(fact) => return Ok(fact),
        CapturedRelation::Observed(fact) => fact,
    };
    // Keep public definitions in the logical plan, including generated reads.
    // Storage eligibility affects authorization only after the subtree is known.
    if matches!(
        fact.outcome(),
        novarocks_sql::compiler::CatalogRelationOutcome::View(_)
    ) && let Some(view) = materializer
        .retained_view(need)
        .map_err(MvApplicationError::from_compile)?
    {
        materializer
            .bindings()
            .mv
            .definition_views
            .lock()
            .await
            .insert(
                (view.definition.identity.clone(), need.subject().clone()),
                view,
            );
    }
    materializer
        .complete_view_fact(fact)
        .map_err(crate::domain::application::MvApplicationError::from_compile)
}
