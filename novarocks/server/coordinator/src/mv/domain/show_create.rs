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

use novarocks_connector_api::connector::ConnectorRequestContext;
use novarocks_connector_types::{ConnectorObjectKind, ConnectorViewIdentity};
use novarocks_mv::freshness::{
    MV_GRACE_PERIOD_PROPERTY, MV_WHEN_STALE_PROPERTY, MvRefreshPolicy, MvWhenStale,
};
use novarocks_query::{
    api::{CatalogTableReadBinding, LocalResultProducer, OwnedLocalResult},
    session_error::QueryServiceError,
};
use novarocks_sql::analyze_error::AnalyzeError;
use novarocks_sql_parser::{
    Span, ast::MaterializedViewWhenStale, build, printer::print_create_materialized_view_definition,
};

use super::application::{
    application_error, connector_application_error, document_application_error,
};
use crate::catalog_application::query_catalog::relation::{
    NamedViewStorage, observe_public_view, observe_public_view_storage,
};

pub(crate) async fn execute(
    binding: CatalogTableReadBinding,
    context: ConnectorRequestContext,
    source: &str,
    span: Span,
    producer: LocalResultProducer,
) -> Result<OwnedLocalResult, QueryServiceError> {
    let (target, planning) = binding.into_parts();
    let context =
        novarocks_query::preparation::request::context_for_planning_pin_typed(&planning, context)
            .map_err(connector_application_error)?;
    let view = observe_public_view(
        &planning,
        ConnectorViewIdentity {
            catalog_name: target.catalog_name.clone(),
            namespace: target.namespace.clone(),
            view: target.table.clone(),
        },
        context.clone(),
        None,
    )
    .await
    .map_err(connector_application_error)?;
    let name = format!(
        "{}.{}.{}",
        target.catalog_name.as_str(),
        target.namespace,
        target.table
    );
    let wrong_kind = |kind: &str| {
        QueryServiceError::from_failure_cause(novarocks_failure_types::SharedFailureCause::new(
            novarocks_failure_types::connector_reason::CatalogDdlFailure::NotSupported(format!(
                "Relation '{name}' is a {kind}, not a materialized view"
            )),
        ))
    };
    let view = match view {
        Some(view) if matches!(view.kind, ConnectorObjectKind::MaterializedView { .. }) => view,
        Some(_) => return Err(wrong_kind("view")),
        None => {
            use novarocks_connector_api::connector::{
                ConnectorTableRequest, ConnectorTableResolution,
            };
            use novarocks_connector_types::ConnectorErrorKind;
            match crate::connector::schema_creation::load_coordinator_table_async(
                planning.binding().metadata().as_ref(),
                ConnectorTableRequest {
                    table: target,
                    resolution: ConnectorTableResolution::StrictBaseTable,
                    context: context.clone(),
                },
            )
            .await
            {
                Ok(_) => return Err(wrong_kind("table")),
                Err(error) if error.kind() == ConnectorErrorKind::NotFound => {
                    let error = AnalyzeError::unknown_table(
                        format!("Materialized view '{name}' does not exist"),
                        span,
                    );
                    return Err(QueryServiceError::from_user_error(
                        error.to_user_error(Some(source)),
                    ));
                }
                Err(error) => return Err(connector_application_error(error)),
            }
        }
    };
    let definition = view
        .metadata
        .as_ref()
        .map_err(|error| connector_application_error(error.clone()))?;
    let storage = observe_public_view_storage(&planning, &view, context.clone(), None)
        .await
        .map_err(document_application_error)?;
    let property = |name: &str| {
        definition
            .properties
            .iter()
            .find_map(|(key, value)| (key.as_ref() == name).then_some(value.as_ref()))
    };
    let policy = MvRefreshPolicy::from_view_properties(
        property(MV_GRACE_PERIOD_PROPERTY),
        property(MV_WHEN_STALE_PROPERTY),
        matches!(&storage, NamedViewStorage::Managed { .. }),
    )
    .map_err(document_application_error)?;
    let when_stale = match policy.when_stale {
        MvWhenStale::Inline => MaterializedViewWhenStale::Inline,
        MvWhenStale::Fail => MaterializedViewWhenStale::Fail,
    };
    let mut properties = match storage {
        NamedViewStorage::Managed { original, .. } | NamedViewStorage::Foreign(original) => {
            planning
                .binding()
                .metadata()
                .mv_storage_definition_properties(&original, &context)
                .map_err(connector_application_error)?
        }
        NamedViewStorage::CannotResolve => Vec::new(),
        NamedViewStorage::OrdinaryView => unreachable!("SHOW CREATE admitted a materialized view"),
    };
    let name = build::object_name(
        [
            target.catalog_name.as_str(),
            &target.namespace,
            &target.table,
        ]
        .into_iter()
        .map(build::ident_from_catalog)
        .collect(),
    )
    .map_err(|error| application_error(error.to_string()))?;
    properties.sort_unstable_by(|left, right| left.0.cmp(&right.0));
    let properties =
        crate::catalog_application::create_table_ddl::definition_properties(properties)
            .map_err(application_error)?;
    let sql = print_create_materialized_view_definition(
        &name,
        policy.grace,
        when_stale,
        definition.comment.as_deref(),
        &properties,
        &definition.definition.raw_sql,
    )
    .map_err(|error| application_error(error.to_string()))?;
    producer.text_row(&[("Create Materialized View", &sql)])
}
