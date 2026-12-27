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

//! Closed typed executor for Iceberg MV statements.

mod trino;
#[cfg(test)]
pub use trino::create_query_source;
pub use trino::{TrinoMvPropertyPreparation, resolve_trino_target};

pub const CROSS_CATALOG_MV_RENAME: &str =
    "Materialized View rename across catalogs is not supported";

use crate::domain::application::{
    MvAlterAction, MvAlterStatement, MvCreateStatement, MvDropStatement, MvRefreshRequest,
    MvRepartitionFields,
};
use crate::domain::iceberg_refresh::IcebergMvCorePorts;
use novarocks_connector_types::{DdlPropertyChange, DdlPropertyValue};
use novarocks_query::admitted_query_context::RequestContext;
use novarocks_query::api::{CommandContext, CommandError, CommandErrorKind};
use novarocks_query::protocol_delivery::QuerySessionOutput as StatementResult;
use novarocks_query::sql::PreparedMaintenanceCall;
use novarocks_sql_parser::ast::ObjectName;

use super::CoordinatorMvProductAdapter;
use std::sync::Arc;

#[derive(Clone)]
pub struct MvCommandExecutor {
    execution_services: Option<crate::actions::mv_action::MvExecutionServices>,
    ports: IcebergMvCorePorts,
    refresh_service: Arc<CoordinatorMvProductAdapter>,
}

impl MvCommandExecutor {
    pub fn new(
        ports: IcebergMvCorePorts,
        refresh_service: Arc<CoordinatorMvProductAdapter>,
    ) -> Self {
        Self {
            execution_services: None,
            ports,
            refresh_service,
        }
    }

    pub fn with_execution_services(
        mut self,
        services: crate::actions::mv_action::MvExecutionServices,
    ) -> Self {
        self.execution_services = Some(services);
        self
    }

    fn prepare_refresh_explain(
        &self,
        catalog: Option<&str>,
        statement: MvRefreshRequest,
        level: novarocks_sql::compiler::ExplainLevel,
        context: &RequestContext,
        command_context: &CommandContext,
    ) -> Result<Box<dyn novarocks_query::session_control::GovernedStatementAction>, CommandError>
    {
        let services = self.execution_services.clone().ok_or_else(|| {
            CommandError::new(
                CommandErrorKind::Unsupported,
                "MV execution services are unavailable",
            )
        })?;
        let request = Box::new(
            crate::execution::refresh_explain::MvExplainPreparationInput {
                query_memory_budget_bytes: services.query_memory_budget_bytes,
                optimizer_settings: context.session().optimizer_settings().clone(),
                session_properties: Some(Arc::clone(context.session().property_inputs())),
                ports: self.ports.clone(),
                current_catalog: catalog.map(str::to_owned),
                current_database: context.session().current_database().to_owned(),
                statement,
                level,
                context: command_context.connector_context().clone(),
            },
        );
        let presentation = context.session().presentation().copied().ok_or_else(|| {
            CommandError::new(
                CommandErrorKind::Rejected,
                "MV client result requires an explicit presentation",
            )
        })?;
        crate::actions::mv_read_action::prepare(
            services,
            request,
            context.execution().clone(),
            presentation,
        )
    }

    pub fn prepare_trino_refresh(
        &self,
        refresh: novarocks_sql_parser::ast::TrinoRefreshMaterializedView,
        explain: bool,
        context: &RequestContext,
        command_context: &CommandContext,
    ) -> Result<Box<dyn novarocks_query::session_control::GovernedStatementAction>, CommandError>
    {
        let (_, target) = trino::resolve_trino_target(
            &refresh.table.name,
            context.session().current_catalog(),
            context.session().current_database(),
        )
        .map_err(novarocks_query::command_result::procedure_command_error)?;
        let statement = MvRefreshRequest {
            name_parts: vec![target.namespace.clone(), target.table.clone()],
            mode: crate::domain::application::MvRefreshRequestMode::IncrementalAllowed,
        };
        if explain {
            return self.prepare_refresh_explain(
                Some(&target.catalog),
                statement,
                refresh_explain_level(context.session().property_inputs())?,
                context,
                command_context,
            );
        }
        self.prepare_command_request(
            crate::actions::mv_action::MvCommandRequest::Refresh {
                statement,
                requested: novarocks_sql::planning::mv::SqlMvTarget {
                    catalog: Some(target.catalog),
                    database: target.namespace,
                    name: target.table,
                },
                session_properties: Arc::clone(context.session().property_inputs()),
            },
            context,
            command_context,
        )
    }

    pub fn prepare_trino_mv_rename(
        &self,
        rename: novarocks_sql_parser::ast::TrinoRenameMaterializedView,
        context: &RequestContext,
        command_context: &CommandContext,
    ) -> Result<Box<dyn novarocks_query::session_control::GovernedStatementAction>, CommandError>
    {
        use crate::actions::mv_action::MvCommandRequest;
        use crate::actions::mv_action::MvControlRequest;
        use crate::actions::mv_action::PublicMvDdl;
        let (_, source) = trino::resolve_trino_target(
            &rename.source,
            context.session().current_catalog(),
            context.session().current_database(),
        )
        .map_err(novarocks_query::command_result::procedure_command_error)?;
        let (_, destination) =
            trino::resolve_trino_target(&rename.target, Some(&source.catalog), &source.namespace)
                .map_err(novarocks_query::command_result::procedure_command_error)?;
        self.prepare_command_request(
            MvCommandRequest::Control(MvControlRequest::PublicView {
                target: sql_mv_target(source),
                action: PublicMvDdl::Rename {
                    destination: sql_mv_target(destination),
                    if_exists: rename.exists,
                },
            }),
            context,
            command_context,
        )
    }

    pub fn prepare_trino_mv_comment(
        &self,
        mut comment: novarocks_sql_parser::ast::TrinoComment,
        context: &RequestContext,
        command_context: &CommandContext,
    ) -> Result<Box<dyn novarocks_query::session_control::GovernedStatementAction>, CommandError>
    {
        use crate::actions::mv_action::MvCommandRequest;
        use crate::actions::mv_action::MvControlRequest;
        use crate::actions::mv_action::PublicMvDdl;
        let value = comment.comment.map(Arc::from);
        let action = if comment.kind == novarocks_sql_parser::ast::CommentKind::Column {
            if comment.name.parts.len() < 2 {
                return Err(CommandError::from(
                    "COMMENT ON COLUMN requires a table and a column".to_owned(),
                ));
            }
            let column = comment.name.parts.pop().expect("validated column name");
            PublicMvDdl::CommentColumn {
                column: Arc::from(column.value),
                value,
            }
        } else {
            PublicMvDdl::Comment { value }
        };
        let (_, target) = trino::resolve_trino_target(
            &comment.name,
            context.session().current_catalog(),
            context.session().current_database(),
        )
        .map_err(novarocks_query::command_result::procedure_command_error)?;
        self.prepare_command_request(
            MvCommandRequest::Control(MvControlRequest::PublicView {
                target: sql_mv_target(target),
                action,
            }),
            context,
            command_context,
        )
    }

    pub fn prepare_trino_mv_authorization(
        &self,
        node: novarocks_sql_parser::ast::TrinoSetAuthorization,
        context: &RequestContext,
        command_context: &CommandContext,
    ) -> Result<Box<dyn novarocks_query::session_control::GovernedStatementAction>, CommandError>
    {
        use crate::actions::mv_action::MvCommandRequest;
        use crate::actions::mv_action::MvControlRequest;
        use crate::actions::mv_action::PublicMvDdl;
        use novarocks_sql::analyze_error::AnalyzeError;
        use novarocks_sql_parser::ast::StatementPrincipalKind;
        let (_, target) = trino::resolve_trino_target(
            &node.source,
            context.session().current_catalog(),
            context.session().current_database(),
        )
        .map_err(novarocks_query::command_result::procedure_command_error)?;
        // A system table is never a materialized view. The shared preparation
        // would report it as read-only instead of missing.
        if novarocks_sql::system_table::is_system_table_name(&target.catalog, &target.namespace) {
            let missing = novarocks_connector_types::ConnectorError::from_domain(
                novarocks_connector_types::ConnectorErrorKind::InvalidRequest,
                novarocks_failure_types::connector_reason::CatalogDdlFailure::RelationNotFound(
                    format!(
                        "Materialized view '{}.{}.{}' does not exist",
                        target.catalog, target.namespace, target.table
                    ),
                ),
            )
            .with_public_failure_detail();
            return Err(CommandError::from_failure_cause(
                crate::domain::application::connector_failure_cause(missing),
            ));
        }
        let principal = node.principal;
        let owner = if principal.kind == StatementPrincipalKind::Role {
            Err(Box::new(AnalyzeError::unsupported_query_shape(
                "Materialized view authorization cannot be set to a role",
                principal.name.span,
            )))
        } else if principal.name.value.trim().is_empty() {
            Err(Box::new(AnalyzeError::invalid_argument(
                "Materialized view owner must not be blank",
                principal.name.span,
            )))
        } else {
            Ok(Arc::from(principal.name.value))
        };
        self.prepare_command_request(
            MvCommandRequest::Control(MvControlRequest::PublicView {
                target: sql_mv_target(target),
                action: PublicMvDdl::SetOwner {
                    owner,
                    span: node.span,
                },
            }),
            context,
            command_context,
        )
    }

    pub fn prepare_trino_drop(
        &self,
        drop: novarocks_sql_parser::ast::TrinoDropMaterializedView,
        context: &RequestContext,
        command_context: &CommandContext,
    ) -> Result<Box<dyn novarocks_query::session_control::GovernedStatementAction>, CommandError>
    {
        let (_, target) = trino::resolve_trino_target(
            &drop.name,
            context.session().current_catalog(),
            context.session().current_database(),
        )
        .map_err(novarocks_query::command_result::procedure_command_error)?;
        let statement = MvDropStatement {
            name_parts: vec![target.namespace.clone(), target.table.clone()],
            if_exists: drop.exists,
        };
        let target = novarocks_sql::planning::mv::SqlMvTarget {
            catalog: Some(target.catalog),
            database: target.namespace,
            name: target.table,
        };
        self.prepare_command_request(
            crate::actions::mv_action::MvCommandRequest::Control(
                crate::actions::mv_action::MvControlRequest::Drop { target, statement },
            ),
            context,
            command_context,
        )
    }

    pub fn trino_property_planning(
        &self,
        name: &ObjectName,
        context: &RequestContext,
        source: &str,
    ) -> Result<
        novarocks_connector_api::connector::ConnectorControlPlanningPin,
        novarocks_query::session_error::QueryServiceError,
    > {
        self.trino_target_planning(name, context, source)
            .map(|(_, pin)| pin)
    }

    pub fn trino_target_planning(
        &self,
        name: &ObjectName,
        context: &RequestContext,
        source: &str,
    ) -> Result<
        (
            crate::domain::refresh::target::IcebergMvTarget,
            novarocks_connector_api::connector::ConnectorControlPlanningPin,
        ),
        novarocks_query::session_error::QueryServiceError,
    > {
        use novarocks_connector_api::connector::ConnectorControlResolver;
        use novarocks_connector_types::CatalogName;
        use novarocks_query::session_error::{QueryServiceError, QueryServiceErrorKind};
        let (_, target) = trino::resolve_trino_target(
            name,
            context.session().current_catalog(),
            context.session().current_database(),
        )?;
        if novarocks_sql::system_table::is_system_table_name(&target.catalog, &target.namespace) {
            return Err(
                novarocks_query::sql::trino_admission::unsupported_statement(
                    source,
                    name.span,
                    "Modifying a system catalog or information_schema",
                ),
            );
        }
        let services = self.execution_services.as_ref().ok_or_else(|| {
            QueryServiceError::new(
                QueryServiceErrorKind::Unsupported,
                "MV execution services are unavailable",
            )
        })?;
        let selected_catalog_name = CatalogName::parse(&target.catalog).map_err(|error| {
            QueryServiceError::new(QueryServiceErrorKind::InvalidValue, error.to_string())
        })?;
        services
            .connector_control
            .acquire_current(&selected_catalog_name)
            .map(|pin| (target, pin))
            .map_err(|error| {
                QueryServiceError::from_failure_cause(
                    novarocks_failure_types::SharedFailureCause::new(error),
                )
            })
    }

    /// Send the admitted CREATE properties to the original staged target Action.
    pub fn prepare_evaluated_create(
        &self,
        statement: MvCreateStatement,
        context: &RequestContext,
        command_context: &CommandContext,
    ) -> Result<Box<dyn novarocks_query::session_control::GovernedStatementAction>, CommandError>
    {
        use crate::actions::mv_action::CreateRequest;
        use crate::actions::mv_action::MvCommandRequest;
        let target = &statement.storage.target;
        let target = novarocks_sql::planning::mv::SqlMvTarget {
            catalog: Some(target.catalog.clone()),
            database: target.namespace.clone(),
            name: target.table.clone(),
        };
        self.prepare_command_request(
            MvCommandRequest::Create(Box::new(CreateRequest { target, statement })),
            context,
            command_context,
        )
    }

    /// Start the original governed Alter with the exact resolved target.
    pub fn prepare_evaluated_alter(
        &self,
        target: novarocks_sql::planning::mv::SqlMvTarget,
        statement: MvAlterStatement,
        context: &RequestContext,
        command_context: &CommandContext,
    ) -> Result<Box<dyn novarocks_query::session_control::GovernedStatementAction>, CommandError>
    {
        let request = alter_command_for_target(target, statement)?;
        self.prepare_command_request(request, context, command_context)
    }

    pub fn begin_maintenance(&self) -> Result<crate::activity::MvActivityPermit, CommandError> {
        let (product, _) = self.refresh_service.original_refresh_ports();
        product.begin_activity().map_err(|_| {
            CommandError::new(
                CommandErrorKind::Rejected,
                "MV activity admission is closed",
            )
        })
    }

    fn prepare_command_request(
        &self,
        request: crate::actions::mv_action::MvCommandRequest,
        context: &RequestContext,
        command_context: &CommandContext,
    ) -> Result<Box<dyn novarocks_query::session_control::GovernedStatementAction>, CommandError>
    {
        let catalog = context.session().current_catalog();
        let database = context.session().current_database();
        let services = self.execution_services.clone().ok_or_else(|| {
            novarocks_query::api::CommandError::new(
                novarocks_query::api::CommandErrorKind::Unsupported,
                "MV execution services are unavailable",
            )
        })?;
        let (product, activation) = self.refresh_service.original_refresh_ports();
        crate::actions::mv_action::prepare(
            catalog.map(str::to_owned),
            database.to_owned(),
            self.ports.clone(),
            activation,
            product,
            services,
            request,
            context.execution().clone(),
            command_context.connector_context().clone(),
        )
    }

    pub fn owns_typed_call(_name: &novarocks_sql_parser::ast::ObjectName) -> bool {
        #[cfg(novarocks_dev_controls)]
        {
            crate::domain::document_expiry::is_document_expiry(_name)
                || _name.parts.last().is_some_and(|part| {
                    part.value
                        .eq_ignore_ascii_case(crate::domain::stateless_rebuild::PROCEDURE_NAME)
                })
        }
        #[cfg(not(novarocks_dev_controls))]
        false
    }

    #[cfg(novarocks_dev_controls)]
    pub fn prepare_document_expiry_call(
        &self,
        statement: &PreparedMaintenanceCall,
        request: &RequestContext,
        command: &CommandContext,
    ) -> Result<
        Option<Box<dyn novarocks_query::session_control::GovernedStatementAction>>,
        CommandError,
    > {
        use crate::actions::mv_action::MvCommandRequest;
        use crate::actions::mv_action::MvControlRequest;

        let Some(expiry) = crate::domain::document_expiry::decode_call(statement)? else {
            return Ok(None);
        };
        let target = novarocks_sql::planning::mv::SqlMvTarget {
            catalog: Some(expiry.catalog),
            database: expiry.namespace,
            name: expiry.mv,
        };
        self.prepare_command_request(
            MvCommandRequest::Control(MvControlRequest::DocumentExpiry {
                target,
                keep_last: expiry.keep_last,
                token: expiry.token,
            }),
            request,
            command,
        )
        .map(Some)
    }

    pub fn try_execute_typed_call(
        &self,
        statement: &PreparedMaintenanceCall,
        request: &RequestContext,
        connector_context: &novarocks_connector_api::connector::ConnectorRequestContext,
    ) -> Result<Option<StatementResult>, novarocks_query::api::CommandError> {
        #[cfg(novarocks_dev_controls)]
        return crate::domain::execute_typed_novarocks_imv_stateless_rebuild(
            self.ports.connector_control(),
            self.execution_services.as_ref().ok_or_else(|| {
                CommandError::new(
                    CommandErrorKind::Unsupported,
                    "MV execution services are unavailable",
                )
            })?,
            statement,
            request,
            connector_context.clone(),
        )
        .map_err(novarocks_query::command_result::procedure_command_error);
        #[cfg(not(novarocks_dev_controls))]
        {
            let _ = (statement, request, connector_context);
            Ok(None)
        }
    }
}

pub fn mv_application_command_error(
    error: crate::domain::application::MvApplicationError,
) -> novarocks_query::api::CommandError {
    use crate::domain::application::MvApplicationErrorKind;
    use novarocks_query::api::StatementExternalEffectDisposition;
    // These two kinds are emitted only with the original publication's fact.
    // Other business failures alone do not prove the absence of an effect.
    let disposition = match error.kind() {
        MvApplicationErrorKind::CommitUnknown => {
            Some(StatementExternalEffectDisposition::CommitUnknown)
        }
        MvApplicationErrorKind::KnownCommittedFinalizeFailed => {
            Some(StatementExternalEffectDisposition::KnownCommitted)
        }
        _ => None,
    };
    let command = if let Some(cause) = error.original_failure() {
        // A Connector source is not a compiler failure. Retain a compile
        // sidecar only when the actual compiler already supplied one.
        novarocks_query::api::CommandError::from_failure_cause(cause.clone())
            .with_compile_control(error.compile_control_error())
    } else {
        mv_command_error(mv_compile_error(error))
    };
    command.with_external_effect_disposition(disposition)
}

fn mv_compile_error(
    error: crate::domain::application::MvApplicationError,
) -> novarocks_sql::compiler::SqlCompileError {
    match error.compile_control_error() {
        Some(error) => error.into(),
        None => match error.analyze_error() {
            Some(analyze) => novarocks_sql::compiler::SqlCompileError::Analyze(analyze.clone()),
            None => novarocks_sql::compiler::SqlCompileError::Compilation(error.to_string()),
        },
    }
}

#[cfg(any(test, feature = "test-support"))]
pub fn project_product_failure_for_test(
    error: crate::domain::application::MvApplicationError,
) -> novarocks_query::api::CommandError {
    mv_application_command_error(error)
}

fn mv_command_error(
    error: novarocks_sql::compiler::SqlCompileError,
) -> novarocks_query::api::CommandError {
    match error {
        novarocks_sql::compiler::SqlCompileError::Cancelled => {
            novarocks_query::api::CommandError::from_compile_control(
                novarocks_scalar_types::CompileControlError::Cancelled,
            )
        }
        novarocks_sql::compiler::SqlCompileError::DeadlineExceeded => {
            novarocks_query::api::CommandError::from_compile_control(
                novarocks_scalar_types::CompileControlError::DeadlineExceeded,
            )
        }
        novarocks_sql::compiler::SqlCompileError::ResourceExhausted => {
            novarocks_query::api::CommandError::from_compile_control(
                novarocks_scalar_types::CompileControlError::ResourceExhausted,
            )
        }
        novarocks_sql::compiler::SqlCompileError::CompilationSource(source) => {
            novarocks_query::api::CommandError::from_compile_control(
                novarocks_scalar_types::CompileControlError::Source(source),
            )
        }
        novarocks_sql::compiler::SqlCompileError::Analyze(error) => match error.control_error() {
            Some(error) => novarocks_query::api::CommandError::from_compile_control(error),
            None => novarocks_query::api::CommandError::from_user_error(error.to_user_error(None)),
        },
        error => novarocks_query::api::CommandError::new(
            novarocks_query::api::CommandErrorKind::Failed,
            error.to_string(),
        ),
    }
}

fn alter_command_for_target(
    target: novarocks_sql::planning::mv::SqlMvTarget,
    statement: MvAlterStatement,
) -> Result<crate::actions::mv_action::MvCommandRequest, CommandError> {
    use crate::actions::mv_action::MvCommandRequest;
    use crate::actions::mv_action::MvControlRequest;
    let MvAlterAction::Storage { owner, properties } = &statement.action;
    let fields = {
        let mut partitioning = properties
            .iter()
            .enumerate()
            .filter(|(_, (name, _))| name.as_ref() == "partitioning");
        if let Some((partitioning_index, (_, change))) = partitioning.next() {
            if partitioning.next().is_some() {
                return Err(CommandError::new(
                    CommandErrorKind::Invalid,
                    "Duplicate evaluated MV partitioning property",
                ));
            }
            let value = match change {
                DdlPropertyChange::Set(value) | DdlPropertyChange::Reset(value) => value,
            };
            if !matches!(value, DdlPropertyValue::ArrayVarchar(_)) {
                return Err(CommandError::new(
                    CommandErrorKind::Invalid,
                    "Evaluated MV partitioning must be array(varchar)",
                ));
            }
            Some(MvRepartitionFields {
                owner: owner.clone(),
                properties: Arc::clone(properties),
                partitioning_index,
            })
        } else {
            None
        }
    };
    Ok(if let Some(fields) = fields {
        MvCommandRequest::Repartition {
            statement: MvRefreshRequest {
                name_parts: vec![target.database.clone(), target.name.clone()],
                mode: crate::domain::application::MvRefreshRequestMode::IncrementalAllowed,
            },
            target,
            fields,
        }
    } else {
        MvCommandRequest::Control(MvControlRequest::Alter { target, statement })
    })
}

fn refresh_explain_level(
    properties: &novarocks_query::sql::session::registry::SessionPropertyInputs,
) -> Result<novarocks_sql::compiler::ExplainLevel, CommandError> {
    use novarocks_query::sql::session::{ExplainDetail, session_property_error};
    let detail = properties.explain_detail().map_err(|error| {
        let error = session_property_error(error);
        match error.failure_cause() {
            Some(cause) => CommandError::from_failure_cause(cause.clone()),
            None => CommandError::new(CommandErrorKind::Failed, error.message()),
        }
    })?;
    if detail == ExplainDetail::Contract {
        return Err(CommandError::new(
            CommandErrorKind::Unsupported,
            "EXPLAIN REFRESH MATERIALIZED VIEW has no physical plan contract",
        ));
    }
    // REFRESH always uses the original logical refresh planner.
    Ok(novarocks_query::command_result::explain_detail_mode(detail).0)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn explain_refresh_uses_the_frozen_session_detail() {
        use novarocks_query::sql::session::registry::{
            SessionPropertyInputs, SessionPropertyRegistry, SessionPropertyValue,
        };
        use novarocks_sql::compiler::ExplainLevel;

        let registry = SessionPropertyRegistry::new().unwrap();
        let mut inputs = SessionPropertyInputs::default();
        assert_eq!(
            refresh_explain_level(&inputs).unwrap(),
            ExplainLevel::Normal
        );
        inputs.insert(
            registry
                .prepare_sql(
                    "novarocks_explain_detail",
                    SessionPropertyValue::Varchar("LOGICAL_VERBOSE".into()),
                )
                .unwrap(),
        );
        assert_eq!(
            refresh_explain_level(&inputs).unwrap(),
            ExplainLevel::Verbose
        );
        inputs.insert(
            registry
                .prepare_sql(
                    "novarocks_explain_detail",
                    SessionPropertyValue::Varchar("CONTRACT".into()),
                )
                .unwrap(),
        );
        assert_eq!(
            refresh_explain_level(&inputs).unwrap_err().kind(),
            CommandErrorKind::Unsupported,
        );
    }
}

#[cfg(test)]
mod refresh_refusal_projection_tests {
    use super::mv_application_command_error;
    use crate::domain::application::MvApplicationErrorKind;
    use crate::execution::refresh_preparation::async_facts::PreparationError;
    use novarocks_functions::{FunctionBindingError, FunctionOverloadId};
    use novarocks_query::api::CommandErrorKind;
    use novarocks_query::api::ExecutionFailurePresentation;
    use novarocks_scalar_types::CompileControlError;
    use novarocks_sql::{
        analyze_error::{AnalyzeError, AnalyzeErrorKind},
        compiler::SqlCompileError,
    };

    fn prepare_failure(error: SqlCompileError) -> crate::domain::application::MvApplicationError {
        let failure = PreparationError::from(error).0;
        assert_eq!(failure.kind(), MvApplicationErrorKind::InvalidRequest);
        failure
    }

    #[test]
    fn refresh_prepare_step_missing_implementation_reaches_command_sql_code() {
        let compile = SqlCompileError::from(FunctionBindingError::UnavailableImplementation(
            FunctionOverloadId::try_new("fixture/mv/prepare-step/missing-pure-v1").unwrap(),
        ));
        let SqlCompileError::Analyze(expected) = &compile else {
            panic!("the binding owner must return typed analysis");
        };
        let expected_user = expected.to_user_error(None).to_string();
        let failure = prepare_failure(compile.clone());
        let analyze = failure
            .analyze_error()
            .expect("preparation must keep the typed analysis cause");
        assert_eq!(analyze, expected);
        assert_eq!(analyze.kind(), AnalyzeErrorKind::UnavailableImplementation);
        assert_eq!(
            analyze.code().as_str(),
            "sql.analyze.unavailable_implementation"
        );
        let user = mv_application_command_error(failure);
        assert_eq!(user.kind(), CommandErrorKind::Failed);
        assert_eq!(user.compile_control_error(), None);
        assert_eq!(user.to_string(), expected_user);
    }

    #[test]
    fn definition_errors_retain_original_identity_through_refresh_and_product_bridges() {
        use crate::ports::{MvConnectorFailure, MvConnectorFailureKind};
        for original in [
            AnalyzeError::missing_column_name("missing position 1", None),
            AnalyzeError::duplicate_column_name("duplicate a", None),
            AnalyzeError::mismatched_column_aliases("wrong width", None),
            AnalyzeError::invalid_view("invalid stored body", None),
            AnalyzeError::view_is_stale("changed header", None),
            AnalyzeError::view_is_recursive("recursive body", None),
        ] {
            let refresh = crate::domain::lifecycle::RefreshError::from(SqlCompileError::Analyze(
                original.clone(),
            ));
            let prepared = PreparationError::from(refresh)
                .with_context("refresh preparation")
                .0;
            assert_eq!(prepared.analyze_error(), Some(&original));
            let product =
                MvConnectorFailure::new(MvConnectorFailureKind::InvalidRequest, prepared.message())
                    .with_analyze_error(prepared.analyze_error().cloned())
                    .into_product_error();
            let application =
                crate::domain::application::MvApplicationError::from_refresh_product(&product);
            assert_eq!(application.analyze_error(), Some(&original));
            let command = mv_application_command_error(application);
            let expected = original.to_user_error(None);
            assert_eq!(command.user_error(), Some(&expected));
            assert_eq!(command.compile_control_error(), None);
        }
    }

    #[test]
    fn refresh_prepare_step_source_reaches_command_without_reauthoring() {
        use novarocks_failure_types::{FailureProjection, SharedFailureCause};
        for original in [
            novarocks_plan_codec::PhysicalEncodeError::UnsupportedCapability("router".into()),
            novarocks_plan_codec::PhysicalEncodeError::Invalid("unsupported diagnostic".into()),
        ] {
            let source = SharedFailureCause::new(original);
            let fact = source.failure_fact();
            let failure = prepare_failure(SqlCompileError::CompilationSource(source.clone()));
            assert_eq!(failure.analyze_error(), None);
            assert_eq!(failure.original_failure(), Some(&source));
            let actual = mv_application_command_error(failure.clone());
            assert_eq!(actual.kind(), CommandErrorKind::Failed);
            assert_eq!(actual.failure_cause(), Some(&source));
            assert_eq!(actual.failure_cause().unwrap().failure_fact(), fact);
            assert_eq!(actual.execution_failure().unwrap().fact(), fact);
            assert_eq!(
                actual.compile_control_error(),
                Some(CompileControlError::Source(source.clone()))
            );
            assert_eq!(
                actual.to_string(),
                actual.execution_failure().unwrap().user_error().to_string()
            );
        }
    }

    #[test]
    fn refresh_prepare_step_diagnostic_text_does_not_gain_refusal_identity() {
        let message = "unsupported diagnostic: UnavailableImplementation UnsupportedCompiledShape";
        for compile in [
            SqlCompileError::Analyze(AnalyzeError::internal(message)),
            SqlCompileError::Compilation(message.into()),
        ] {
            let expected = match &compile {
                SqlCompileError::Analyze(error) => Some(error.clone()),
                _ => None,
            };
            let failure = prepare_failure(compile);
            assert_eq!(failure.analyze_error(), expected.as_ref());
            let user = mv_application_command_error(failure);
            assert_eq!(user.failure_cause(), None);
            assert_eq!(user.execution_failure(), None);
            assert_eq!(
                user.user_error().map(|error| error.code().as_str()),
                expected.as_ref().map(|error| error.code().as_str())
            );
            assert_eq!(user.kind(), CommandErrorKind::Failed);
            assert_eq!(user.compile_control_error(), None);
            assert_eq!(
                user.to_string(),
                expected.map_or_else(
                    || message.to_string(),
                    |error| error.to_user_error(None).to_string()
                )
            );
        }
    }

    #[test]
    fn refresh_prepare_step_control_keeps_command_cause_and_priority() {
        for control in [
            CompileControlError::Cancelled,
            CompileControlError::DeadlineExceeded,
            CompileControlError::ResourceExhausted,
        ] {
            for compile in [
                SqlCompileError::from(control.clone()),
                SqlCompileError::Analyze(AnalyzeError::control(control.clone())),
            ] {
                let expected = match &compile {
                    SqlCompileError::Analyze(error) => Some(error.clone()),
                    _ => None,
                };
                let failure = prepare_failure(compile);
                assert_eq!(failure.compile_control_error(), Some(control.clone()));
                assert_eq!(failure.analyze_error(), expected.as_ref());
                let user = mv_application_command_error(failure);
                assert_eq!(user.compile_control_error(), Some(control.clone()));
                assert_eq!(user.to_string(), control.to_string());
                assert_eq!(
                    user.kind(),
                    if control == CompileControlError::Cancelled {
                        CommandErrorKind::Cancelled
                    } else {
                        CommandErrorKind::Failed
                    }
                );
            }
            let missing = SqlCompileError::from(FunctionBindingError::UnavailableImplementation(
                FunctionOverloadId::try_new("fixture/mv/controlled/missing-pure-v1").unwrap(),
            ));
            let failure = prepare_failure(missing).with_compile_control(Some(control.clone()));
            assert!(failure.analyze_error().is_some());
            let user = mv_application_command_error(failure);
            assert_eq!(user.compile_control_error(), Some(control.clone()));
            assert_eq!(user.to_string(), control.to_string());
        }
    }
}

#[cfg(test)]
mod original_publication_effect_tests {
    use super::*;
    use crate::domain::application::{MvApplicationError, MvApplicationErrorKind};
    use novarocks_failure_types::{FailureProjection, SharedFailureCause};
    use novarocks_query::api::StatementExternalEffectDisposition;

    #[test]
    fn original_publication_fact_survives_the_independent_connector_failure() {
        let source =
            SharedFailureCause::new(novarocks_query::statement_error::StatementError::Capacity(
                "original connector operation failed",
            ));
        let original_fact = source.failure_fact();
        for (kind, effect) in [
            (
                MvApplicationErrorKind::CommitUnknown,
                Some(StatementExternalEffectDisposition::CommitUnknown),
            ),
            (
                MvApplicationErrorKind::KnownCommittedFinalizeFailed,
                Some(StatementExternalEffectDisposition::KnownCommitted),
            ),
            (MvApplicationErrorKind::Engine, None),
            (MvApplicationErrorKind::InvalidRequest, None),
        ] {
            let command = mv_application_command_error(
                MvApplicationError::new(kind, "MV operation failed")
                    .with_original_failure(source.clone()),
            );
            assert_eq!(command.failure_cause(), Some(&source));
            assert_eq!(
                command.failure_cause().unwrap().failure_fact(),
                original_fact
            );
            assert_eq!(command.compile_control_error(), None);
            assert_eq!(command.external_effect_disposition(), effect);
            if let Some(effect) = effect {
                assert!(effect.do_not_retry());
            }
        }
        // The publication fact is independent of whether this older error
        // already carries a typed cause, so a legacy diagnostic keeps it too.
        for (kind, effect) in [
            (
                MvApplicationErrorKind::CommitUnknown,
                StatementExternalEffectDisposition::CommitUnknown,
            ),
            (
                MvApplicationErrorKind::KnownCommittedFinalizeFailed,
                StatementExternalEffectDisposition::KnownCommitted,
            ),
        ] {
            let command =
                mv_application_command_error(MvApplicationError::new(kind, "publication failed"));
            assert_eq!(command.external_effect_disposition(), Some(effect));
            assert_eq!(command.failure_cause(), None);
        }
    }
}

fn sql_mv_target(
    target: crate::domain::refresh::target::IcebergMvTarget,
) -> novarocks_sql::planning::mv::SqlMvTarget {
    novarocks_sql::planning::mv::SqlMvTarget {
        catalog: Some(target.catalog),
        database: target.namespace,
        name: target.table,
    }
}
