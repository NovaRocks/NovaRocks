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

//! Ordinary external view access on the selected catalog generation.

use std::sync::Arc;

use novarocks_connector_api::connector::ConnectorControlRegistry;
use novarocks_connector_api::connector::{
    ConnectorCatalogMutationOperation, ConnectorRequestContext, ConnectorViewRequest,
};
use novarocks_connector_types::{CatalogName, ConnectorError, ConnectorErrorKind};
use novarocks_connector_types::{
    ConnectorViewDefinition, ConnectorViewDialect, ConnectorViewIdentity, CreateOrReplacePolicy,
    DropPolicy,
};
use novarocks_query::persisted_query_definition::{
    PersistedQueryDefinition, PersistedQueryDialect,
};
use novarocks_query::view::{
    CreateExternalViewRequest, ResolvedExternalView, ViewEngine, ViewTarget,
};
#[cfg(test)]
use novarocks_query::view::{ViewCommand, ViewRequestContext, ViewService, ViewStatementResult};
use novarocks_sql::compiler::SqlCapturedCatalogPreparation;
use novarocks_sql::sql_mode::StatementSessionEnvironment;

#[derive(Clone, Copy, Debug, Default)]
#[cfg(test)]
pub(super) struct EmptyViewService;

#[cfg(test)]
impl ViewService for EmptyViewService {
    fn catalog_snapshot(&self) -> Result<novarocks_query::view::LocalViewSnapshot, String> {
        // This fixture explicitly has no local DDL. Production supplies its
        // original process service through the composition root.
        novarocks_query::view::QueryViewService::new().catalog_snapshot()
    }

    fn execute_command(
        &self,
        _engine: &dyn ViewEngine,
        _command: ViewCommand<'_>,
        _context: ViewRequestContext<'_>,
    ) -> Result<ViewStatementResult, novarocks_query::api::CommandError> {
        Err("view service is not injected".to_string().into())
    }

    fn analyze_create(
        &self,
        _engine: &dyn ViewEngine,
        _pending: novarocks_query::view::PendingViewCreation,
        _preparation: SqlCapturedCatalogPreparation,
        _statement_session: Option<&StatementSessionEnvironment>,
    ) -> Result<novarocks_query::view::PreparedViewCreation, novarocks_query::api::CommandError>
    {
        Err("view service is not injected".to_string().into())
    }

    fn publish_create(
        &self,
        _engine: &dyn novarocks_query::view::ViewEngine,
        _prepared: novarocks_query::view::PreparedViewCreation,
        _source: &str,
        _context: &ConnectorRequestContext,
    ) -> Result<(), novarocks_query::api::CommandError> {
        Err("view service is not injected".to_string().into())
    }

    fn publish_transfer(
        &self,
        _engine: &dyn ViewEngine,
        _prepared: novarocks_query::view::PreparedViewTransfer,
        _source: &str,
        _context: &ConnectorRequestContext,
    ) -> Result<(), novarocks_query::api::CommandError> {
        Err("view service is not injected".to_string().into())
    }

    fn drop_database(&self, _catalog: &str, _database: &str) -> Result<(), String> {
        Ok(())
    }
}

pub struct CatalogViewEngine {
    functions: Arc<novarocks_functions::EngineFunctionCatalog>,
    connector_control: Arc<dyn ConnectorControlRegistry>,
    constant_policy: novarocks_functions::ConstantValidation,
    sealed_functions: Arc<novarocks_functions::PureEngineFunctionCatalog>,
}
impl CatalogViewEngine {
    pub fn new(
        functions: Arc<novarocks_functions::EngineFunctionCatalog>,
        connector_control: Arc<dyn ConnectorControlRegistry>,
        constant_policy: novarocks_functions::ConstantValidation,
        sealed_functions: Arc<novarocks_functions::PureEngineFunctionCatalog>,
    ) -> Self {
        Self {
            functions,
            connector_control,
            constant_policy,
            sealed_functions,
        }
    }
}

impl ViewEngine for CatalogViewEngine {
    fn observe_view(
        &self,
        target: &ViewTarget,
        purpose: novarocks_query::view::ViewObservation,
        context: &ConnectorRequestContext,
    ) -> Result<Option<novarocks_query::view::ViewObject>, novarocks_query::api::CommandError> {
        use crate::connector::mutation::command_error_from_connector as command_error;
        use novarocks_connector_api::connector::{ConnectorTableRequest, ConnectorTableResolution};
        use novarocks_connector_types::{ConnectorObjectKind, ConnectorTableIdentity};
        use novarocks_query::view::{ViewObject, ViewObservation};

        let pin = crate::connector::metadata_binding_typed(
            self.connector_control.as_ref(),
            &target.catalog,
        )
        .map_err(command_error)?;
        let context = novarocks_query::preparation::request::context_for_planning_pin_typed(
            &pin,
            context.clone(),
        )
        .map_err(command_error)?;
        let binding = pin.binding();
        let views = binding.view_metadata().ok_or_else(|| {
            command_error(ConnectorError::new(
                ConnectorErrorKind::Unsupported,
                "connector control generation does not declare view metadata",
            ))
        })?;
        let catalog_name = binding.descriptor().catalog_name.clone();
        let request = ConnectorViewRequest {
            view: ConnectorViewIdentity {
                catalog_name: catalog_name.clone(),
                namespace: target.database.as_str().into(),
                view: target.view.as_str().into(),
            },
            context: context.clone(),
        };
        let observed = match purpose {
            ViewObservation::Transfer => views
                .identify_view(request)
                .map_err(command_error)?
                .map(|(kind, uuid)| (kind, Some(uuid))),
            ViewObservation::CreateIfAbsent => views
                .classify_view(request)
                .map_err(command_error)?
                .map(|kind| (kind, None)),
        };
        if let Some((kind, uuid)) = observed {
            return Ok(Some(match kind {
                ConnectorObjectKind::View => ViewObject::View { uuid },
                ConnectorObjectKind::MaterializedView { .. } => ViewObject::MaterializedView,
                ConnectorObjectKind::Table => ViewObject::Table,
            }));
        }
        if matches!(purpose, ViewObservation::Transfer) {
            return Ok(None);
        }
        let exists = binding
            .metadata()
            .table_exists(ConnectorTableRequest {
                table: ConnectorTableIdentity {
                    catalog_name,
                    namespace: target.database.as_str().into(),
                    table: target.view.as_str().into(),
                },
                resolution: ConnectorTableResolution::StrictBaseTable,
                context,
            })
            .map_err(command_error)?;
        Ok(exists.then_some(ViewObject::Table))
    }

    fn set_view_owner(
        &self,
        target: &ViewTarget,
        expected_uuid: [u8; 16],
        owner: &str,
        context: &ConnectorRequestContext,
    ) -> Result<(), novarocks_query::api::CommandError> {
        let catalog_name = CatalogName::parse(&target.catalog).map_err(|error| {
            novarocks_query::api::CommandError::from_failure_cause(
                novarocks_failure_types::SharedFailureCause::new(error),
            )
        })?;
        crate::connector::mutation::execute_catalog_mutation_for_command(
            self.connector_control.as_ref(),
            &catalog_name,
            ConnectorCatalogMutationOperation::SetViewOwner {
                view: ConnectorViewIdentity {
                    catalog_name: catalog_name.clone(),
                    namespace: target.database.as_str().into(),
                    view: target.view.as_str().into(),
                },
                expected_uuid,
                owner: owner.into(),
            },
            context.clone(),
        )
        .map(|_| ())
    }

    fn create_external_view(
        &self,
        request: CreateExternalViewRequest,
        context: &ConnectorRequestContext,
    ) -> Result<(), novarocks_query::api::CommandError> {
        let columns: Arc<[novarocks_connector_types::ConnectorViewColumn]> = request
            .columns
            .into_iter()
            .map(|column| novarocks_connector_types::ConnectorViewColumn {
                name: column.name,
                value_type: column.value_type,
            })
            .collect::<Vec<_>>()
            .into();
        let catalog_name = CatalogName::parse(&request.target.catalog).map_err(|error| {
            novarocks_query::api::CommandError::from_failure_cause(
                novarocks_failure_types::SharedFailureCause::new(error),
            )
        })?;
        crate::connector::mutation::execute_catalog_mutation_for_command(
            self.connector_control.as_ref(),
            &catalog_name,
            ConnectorCatalogMutationOperation::CreateView {
                execution_mode: request.execution_mode,
                view: ConnectorViewIdentity {
                    catalog_name: catalog_name.clone(),
                    namespace: Arc::from(request.target.database),
                    view: Arc::from(request.target.view),
                },
                definition: ConnectorViewDefinition {
                    dialect: ConnectorViewDialect::Trino,
                    raw_sql: Arc::from(request.definition.raw_query_source),
                    default_catalog: Some(Arc::from(request.definition.resolution.default_catalog)),
                    default_namespace: Arc::from(request.definition.resolution.default_database),
                    columns,
                },
                comment: request.comment.map(Arc::from),
                properties: request
                    .properties
                    .into_iter()
                    .map(|(key, value)| (Arc::from(key), Arc::from(value)))
                    .collect(),
                policy: if request.or_replace {
                    CreateOrReplacePolicy::ReplaceIfExists
                } else if request.if_not_exists {
                    CreateOrReplacePolicy::NoOpIfExists
                } else {
                    CreateOrReplacePolicy::FailIfExists
                },
            },
            context.clone(),
        )
        .map(|_| ())
    }

    fn drop_external_view(
        &self,
        target: &ViewTarget,
        context: &ConnectorRequestContext,
        policy: DropPolicy,
    ) -> Result<(), novarocks_query::api::CommandError> {
        let catalog_name = CatalogName::parse(&target.catalog).map_err(|error| {
            novarocks_query::api::CommandError::from_failure_cause(
                novarocks_failure_types::SharedFailureCause::new(error),
            )
        })?;
        crate::connector::mutation::execute_catalog_mutation_for_command(
            self.connector_control.as_ref(),
            &catalog_name,
            ConnectorCatalogMutationOperation::DropView {
                view: ConnectorViewIdentity {
                    catalog_name: catalog_name.clone(),
                    namespace: Arc::from(target.database.as_str()),
                    view: Arc::from(target.view.as_str()),
                },
                policy,
            },
            context.clone(),
        )
        .map(|_| ())
    }

    fn load_external_view(
        &self,
        target: &ViewTarget,
        context: &ConnectorRequestContext,
    ) -> Result<Option<ResolvedExternalView>, novarocks_query::api::CommandError> {
        let planning_pin = crate::connector::metadata_binding_typed(
            self.connector_control.as_ref(),
            &target.catalog,
        )
        .map_err(crate::connector::mutation::command_error_from_connector)?;
        let context = novarocks_query::preparation::request::context_for_planning_pin_typed(
            &planning_pin,
            context.clone(),
        )
        .map_err(crate::connector::mutation::command_error_from_connector)?;
        let binding = planning_pin.binding();
        let capability = binding.view_metadata().ok_or_else(|| {
            crate::connector::mutation::command_error_from_connector(ConnectorError::new(
                ConnectorErrorKind::Unsupported,
                "connector control generation does not declare view metadata",
            ))
        })?;
        let catalog_name = binding.descriptor().catalog_name.clone();
        match crate::connector::schema_creation::load_coordinator_view(
            capability.as_ref(),
            ConnectorViewRequest {
                view: ConnectorViewIdentity {
                    catalog_name,
                    namespace: Arc::from(target.database.as_str()),
                    view: Arc::from(target.view.as_str()),
                },
                context,
            },
        ) {
            Ok(view) => resolved_external_view(target, view)
                .map(Some)
                .map_err(Into::into),
            Err(error) if error.kind() == ConnectorErrorKind::NotFound => Ok(None),
            Err(error) => Err(crate::connector::mutation::command_error_from_connector(
                error,
            )),
        }
    }

    fn analyze_view_definition(
        &self,
        preparation: SqlCapturedCatalogPreparation,
        statement_session: Option<&StatementSessionEnvironment>,
    ) -> Result<novarocks_query::view::ViewAnalysis, novarocks_sql::compiler::SqlCompileError> {
        preparation
            .analyze_view_definition_with_access(
                self.functions.as_ref(),
                Arc::clone(&self.sealed_functions),
                self.constant_policy,
                statement_session,
            )
            .map(|(columns, reads, references)| (columns.into_vec(), reads, references))
    }
}

fn resolved_external_view(
    target: &ViewTarget,
    view: novarocks_connector_types::ConnectorViewMetadataValue,
) -> Result<ResolvedExternalView, String> {
    let default_catalog = view
        .definition
        .default_catalog
        .as_deref()
        .unwrap_or(target.catalog.as_str());
    let definition = PersistedQueryDefinition::new(
        view.definition.raw_sql.to_string(),
        match view.definition.dialect {
            ConnectorViewDialect::Trino => PersistedQueryDialect::Trino,
        },
        default_catalog,
        &view.definition.default_namespace,
    )?;
    Ok(ResolvedExternalView {
        execution_mode: view.execution_mode,
        definition,
        comment: view.comment.map(|comment| comment.to_string()),
        properties: view
            .properties
            .into_iter()
            .map(|(key, value)| (key.to_string(), value.to_string()))
            .collect(),
    })
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use super::*;

    #[derive(Default)]
    struct FakeViewEngine;

    impl ViewEngine for FakeViewEngine {
        fn observe_view(
            &self,
            _target: &ViewTarget,
            _purpose: novarocks_query::view::ViewObservation,
            _context: &novarocks_connector_api::connector::ConnectorRequestContext,
        ) -> Result<Option<novarocks_query::view::ViewObject>, novarocks_query::api::CommandError>
        {
            unreachable!("unexpected view observation")
        }

        fn set_view_owner(
            &self,
            _target: &ViewTarget,
            _expected_uuid: [u8; 16],
            _owner: &str,
            _context: &novarocks_connector_api::connector::ConnectorRequestContext,
        ) -> Result<(), novarocks_query::api::CommandError> {
            unreachable!("unexpected view transfer")
        }

        fn create_external_view(
            &self,
            _request: CreateExternalViewRequest,
            _context: &ConnectorRequestContext,
        ) -> Result<(), novarocks_query::api::CommandError> {
            unreachable!("empty view service must not access the engine")
        }

        fn drop_external_view(
            &self,
            _target: &ViewTarget,
            _context: &ConnectorRequestContext,
            _policy: DropPolicy,
        ) -> Result<(), novarocks_query::api::CommandError> {
            unreachable!("empty view service must not access the engine")
        }

        fn load_external_view(
            &self,
            _target: &ViewTarget,
            _context: &ConnectorRequestContext,
        ) -> Result<Option<ResolvedExternalView>, novarocks_query::api::CommandError> {
            unreachable!("empty view service must not access the engine")
        }

        fn analyze_view_definition(
            &self,
            _preparation: SqlCapturedCatalogPreparation,
            _statement_session: Option<&StatementSessionEnvironment>,
        ) -> Result<novarocks_query::view::ViewAnalysis, novarocks_sql::compiler::SqlCompileError>
        {
            unreachable!("empty view service must not access the engine")
        }
    }

    #[test]
    fn view_ports_and_dtos_are_constructible_by_the_owning_module() {
        let target = ViewTarget {
            catalog: "rest".to_string(),
            database: "analytics".to_string(),
            view: "daily_sales".to_string(),
        };
        let request = CreateExternalViewRequest {
            execution_mode: novarocks_connector_types::ViewExecutionMode::Invoker,
            target: target.clone(),
            columns: vec![novarocks_query::view::ViewColumnDefinition {
                name: "sale_count".into(),
                value_type: novarocks_scalar_types::FunctionValueType::new(
                    arrow::datatypes::DataType::Int64,
                    true,
                ),
            }],
            definition: PersistedQueryDefinition::new(
                "SELECT COUNT(*) AS sale_count FROM sales",
                PersistedQueryDialect::Trino,
                "rest",
                "analytics",
            )
            .expect("valid definition"),
            comment: Some("Daily sales".to_string()),
            or_replace: false,
            if_not_exists: false,
            properties: vec![],
        };
        let resolved = ResolvedExternalView {
            execution_mode: novarocks_connector_types::ViewExecutionMode::Invoker,
            definition: request.definition.clone(),
            comment: request.comment.clone(),
            properties: HashMap::new(),
        };
        let context = ViewRequestContext {
            current_catalog: Some("rest"),
            current_database: "analytics",
            connector_context: None,
        };

        fn ports_are_object_safe(_service: &dyn ViewService, _engine: &dyn ViewEngine) {}
        let _ = ports_are_object_safe;
        let _ = (request, resolved, context, ViewStatementResult::Ok);
    }

    #[test]
    fn empty_view_service_rejects_view_ddl_and_exposes_an_empty_snapshot() {
        let service: Arc<dyn ViewService> = Arc::new(EmptyViewService);
        let engine = FakeViewEngine;
        let ctx = ViewRequestContext {
            current_catalog: None,
            current_database: "db",
            connector_context: None,
        };
        let sql = "CREATE VIEW v AS SELECT 1";
        let novarocks_sql_parser::ast::TrinoStatement::CreateView(statement) =
            novarocks_sql_parser::parser::parse_statement(sql).expect("parse")
        else {
            panic!("expected view statement");
        };
        let command =
            novarocks_query::view::ViewCommand::trino_create(sql, &statement, "alice".into())
                .unwrap();
        assert!(
            service
                .execute_command(&engine, command, ctx)
                .unwrap_err()
                .to_string()
                .contains("view service is not injected")
        );
        let identity =
            novarocks_catalog_types::naming::TableIdentity::new("default_catalog", "db", "t");
        assert!(service.catalog_snapshot().unwrap().get(&identity).is_none());
    }
}
