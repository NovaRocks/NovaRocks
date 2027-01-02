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

//! Prepare SQL statements within their admitted session and resource scope.
use crate::{
    command_result::{RoutedExecutionError, internal_error, routed_execution_service_error},
    preparation::{property_cpu_context, property_cpu_context::poisoned_state},
    session_error::QueryServiceError,
    statement_computation,
};
use compiler::CoordinatorQueryCompilerError;
use novarocks_query_results::ResultWindowClass;
use novarocks_scalar_types::CompileControlError;
use novarocks_sql_parser::ast;
pub mod compiler;
pub mod session_property_computation;
pub enum QueryFamily {
    Read(Box<ast::Query>),
    Show(crate::sql::trino_admission::TrinoShowAction),
    Explain(compiler::ExplainInput),
}

impl QueryFamily {
    pub fn query(&self) -> &ast::Query {
        match self {
            Self::Read(query) => query,
            Self::Show(_) => unreachable!("SHOW has no original Query AST"),
            Self::Explain(input) => &input.query,
        }
    }

    pub fn from_trino(action: crate::sql::trino_admission::TrinoQueryAction) -> Self {
        use crate::sql::trino_admission::TrinoQueryAction;
        match action {
            TrinoQueryAction::Read(query) => Self::Read(Box::new(query)),
            TrinoQueryAction::Show(show) => Self::Show(show),
            TrinoQueryAction::Validate(query) => {
                Self::Explain(compiler::ExplainInput::validate(Box::new(query)))
            }
            TrinoQueryAction::DistributedJson { query, logical } => Self::Explain(
                compiler::ExplainInput::distributed_json(Box::new(query), logical),
            ),
            TrinoQueryAction::Io(query) => {
                Self::Explain(compiler::ExplainInput::io(Box::new(query)))
            }
            TrinoQueryAction::Explain(query) => {
                Self::Explain(compiler::ExplainInput::plan(Box::new(query)))
            }
            TrinoQueryAction::ExplainAnalyze { query, verbose } => {
                Self::Explain(compiler::ExplainInput::analyze(Box::new(query), verbose))
            }
        }
    }

    pub fn window_class(&self) -> ResultWindowClass {
        match self {
            Self::Read(_) | Self::Show(_) => ResultWindowClass::Client,
            Self::Explain(input) if input.is_analyze() => ResultWindowClass::Internal,
            Self::Explain(_) => ResultWindowClass::Local,
        }
    }
}

pub fn routed_compiler_failure(
    error: CoordinatorQueryCompilerError,
    sql: &str,
) -> RoutedExecutionError {
    match error {
        CoordinatorQueryCompilerError::Engine(error) => RoutedExecutionError::Engine(error),
        CoordinatorQueryCompilerError::Application(error) => {
            RoutedExecutionError::Application(error)
        }
        CoordinatorQueryCompilerError::Control(error) => RoutedExecutionError::Control(error),
        CoordinatorQueryCompilerError::Source(source) => {
            RoutedExecutionError::Control(CompileControlError::Source(source))
        }
        CoordinatorQueryCompilerError::Analyze(error) => {
            let user = error.to_user_error(Some(sql));
            match error.expression_source_arc() {
                Some(source) => RoutedExecutionError::Application(
                    QueryServiceError::from_user_error(user).with_trino_statement_source(
                        crate::sql::trino_admission::TrinoStatementSource::request(source.clone()),
                    ),
                ),
                None => RoutedExecutionError::User(user),
            }
        }
    }
}

#[cfg(novarocks_dev_controls)]
pub mod rewrite;

pub mod command_worker;
pub mod table_operation;

use crate::{
    admitted_query_context::{RequestAdmission, RequestContext},
    api::QueryExecutionError,
    cancellation::{QueryCancellationReason, QueryCancellationView},
    completion::PreparedQueryOperation,
    logical_execution::LogicalExecutionLauncher,
    session_control::StatementToken,
    session_outcome::{cancellation_error, governed_query_execution_error},
    sql::{
        catalog::SessionCatalogService,
        session::{SessionExecutionSettings, SessionSqlState},
    },
    statement_workers::StatementWorkers,
};
use compiler::{CoordinatorQueryCompiler, CoordinatorQueryPurpose};
use novarocks_cluster_types::ClusterRole;
use novarocks_coordination::WorkerTopologyService;
use novarocks_execution_types::query_options::QueryOptions;
use novarocks_query_results::ResultWindowAlias;
use std::{pin::Pin, sync::Arc, time::Instant};
pub mod explain_action;
pub mod query_session_action;
pub mod read_action;
/// Capture the effective session settings before physical submission.
pub fn query_options_from_session_settings(settings: &SessionExecutionSettings) -> QueryOptions {
    QueryOptions {
        query_memory_limit_per_node_bytes: settings.query_mem_limit_bytes(),
        query_max_run_time_ms: settings.query_max_run_time().map(|duration| {
            u64::try_from(duration.as_millis()).expect("Admitted query run time fits u64")
        }),
        task_concurrency: settings.task_concurrency(),
        max_drivers_per_task: settings.max_drivers_per_task(),
        coordinator_task_concurrency: settings.coordinator_task_concurrency(),
        ..Default::default()
    }
}

pub mod operation_access;
pub mod prepared_description;
use crate::{
    api::CommandContext,
    session::{StatementAdmission, StatementOutputShape},
    session_error::QueryServiceErrorKind,
    sql::{
        ProductSqlCommand,
        trino_admission::{TrinoQueryAction, TrinoStatementAction, TrinoStatementPreparation},
    },
    statement_kind::StatementKind,
};
pub struct CommandPlan {
    pub admission: StatementAdmission,
    pub window_class: ResultWindowClass,
}

impl CommandPlan {
    /// Whether the command creates query executions, or explains one. Only
    /// those look up the execution policy of the session.
    pub fn creates_query_execution(&self) -> bool {
        self.window_class == ResultWindowClass::Internal
            || self.admission.kind == StatementKind::Explain
    }

    pub fn local(kind: StatementKind, shape: StatementOutputShape) -> Self {
        Self {
            admission: StatementAdmission { kind, shape },
            window_class: ResultWindowClass::Local,
        }
    }

    pub fn write(kind: StatementKind) -> Self {
        Self {
            admission: StatementAdmission {
                kind,
                shape: StatementOutputShape::Rows,
            },
            window_class: ResultWindowClass::Internal,
        }
    }
}

pub struct CommandContextInput {
    pub request: RequestContext,
    pub command: CommandContext,
    pub statement_started_at: std::time::SystemTime,
    pub options: QueryOptions,
    pub explain_detail: crate::sql::session::ExplainDetail,
    pub explain_family: Option<novarocks_result_types::ClientPresentationFamily>,
    pub cancellation: QueryCancellationView,
    pub deadline: Option<Instant>,
    #[cfg(novarocks_dev_controls)]
    pub observation: Option<crate::preparation_diagnostics::StatementObservationHandle>,
}

pub fn preparation_plan(
    preparation: &TrinoStatementPreparation,
) -> Result<CommandPlan, QueryServiceError> {
    use crate::sql::table_procedure::{
        TableProcedureKind as Procedure, declared_table_procedure_kind,
    };
    use StatementKind::*;
    use StatementOutputShape::{Empty, ResultSet, UndeterminedCall};
    use TrinoStatementPreparation as Prep;

    let local = |kind| CommandPlan::local(kind, Empty);
    let result = match preparation {
        Prep::CreateCatalog(_) => local(CreateCatalog),
        Prep::CreateSchema(_) => local(CreateDatabase),
        Prep::DropSchemaCascade(_) => local(DropDatabase),
        Prep::RenameSchema(_) => local(CreateDatabase),
        Prep::CreateTable(_) => local(CreateTable),
        Prep::CreateTableAsSelect(_) => CommandPlan::write(CreateTable),
        Prep::AddColumn(_) => local(AddColumn),
        Prep::RenameColumn(_) => local(RenameColumn),
        Prep::DropColumn(_) => local(DropColumn),
        Prep::SetColumnType(_) => local(AlterColumnType),
        Prep::DropNotNullConstraint(_) => local(DropColumnNotNull),
        Prep::SetTableProperties { .. } => local(SetTableProperties),
        Prep::CommentTable(_) => local(CommentTable),
        Prep::CommentColumn(_) => local(CommentColumn),
        Prep::MaterializedViewExecute(node) => CommandPlan {
            admission: StatementAdmission {
                kind: MaterializedViewExecute,
                shape: ResultSet,
            },
            window_class: if declared_table_procedure_kind(&node.procedure_name)
                == Some(Procedure::Optimize)
            {
                ResultWindowClass::Internal
            } else {
                ResultWindowClass::Local
            },
        },
        Prep::TableExecute(node) => match declared_table_procedure_kind(&node.procedure_name) {
            Some(Procedure::Optimize) => CommandPlan {
                admission: StatementAdmission {
                    kind: Optimize,
                    shape: ResultSet,
                },
                window_class: ResultWindowClass::Internal,
            },
            Some(Procedure::OptimizeManifests) => CommandPlan::local(RewriteManifests, ResultSet),
            Some(Procedure::RollbackToSnapshot) => {
                CommandPlan::local(RollbackToSnapshot, ResultSet)
            }
            Some(Procedure::DropExtendedStats) => CommandPlan::local(DropExtendedStats, ResultSet),
            Some(Procedure::ExpireSnapshots) => CommandPlan::local(ExpireSnapshots, ResultSet),
            Some(Procedure::RemoveOrphanFiles) => CommandPlan::local(RemoveOrphanFiles, ResultSet),
            Some(Procedure::AddFiles) => CommandPlan::local(AddFiles, ResultSet),
            Some(Procedure::MoveColumn) => local(ReorderColumn),
            Some(Procedure::SetColumnNotNull) => local(SetColumnNotNull),
            Some(Procedure::UnsetExtraProperties) => local(UnsetTableProperties),
            Some(Procedure::CreateTag) => local(CreateTag),
            Some(Procedure::DropTag) => local(DropTag),
            #[cfg(novarocks_dev_controls)]
            Some(Procedure::AddEqualityDelete) => CommandPlan {
                admission: StatementAdmission {
                    kind: AddEqualityDelete,
                    shape: Empty,
                },
                ..CommandPlan::write(AddEqualityDelete)
            },
            None => CommandPlan::local(Call, UndeterminedCall),
        },
        Prep::Analyze(_) => CommandPlan::write(Analyze),
        Prep::CreateBranch(_) => local(CreateBranch),
        Prep::DropBranch(_) => local(DropBranch),
        Prep::FastForwardBranch(_) | Prep::ShowBranches(_) => local(Call),
        Prep::Insert(_) => CommandPlan::write(Insert),
        Prep::Delete(_) => CommandPlan::write(Delete),
        Prep::Update(_) => CommandPlan::write(Update),
        Prep::Merge(_) => CommandPlan::write(Merge),
        #[cfg(novarocks_dev_controls)]
        Prep::Call(node) if crate::sql::materialized_view::is_document_expiry(&node.name) => {
            CommandPlan {
                // Applied expiry uses the original internal window for
                // metadata CPU while settling its Current projection.
                window_class: ResultWindowClass::Internal,
                ..local(Call)
            }
        }
        Prep::Call(_) => CommandPlan::local(Call, UndeterminedCall),
        Prep::RollbackCall(_) | Prep::CatalogCall(_) | Prep::KillQuery(_) => local(Call),
        Prep::SetViewAuthorization(_) => local(SetViewAuthorization),
        Prep::SetMaterializedViewAuthorization(_) => local(SetMaterializedViewAuthorization),
        Prep::CreateView(_) => local(CreateView),
        Prep::DropView(_) => local(DropView),
        Prep::ShowCreateView(_) => CommandPlan::local(ShowCreateView, ResultSet),
        Prep::ShowCreateMaterializedView(_) => {
            CommandPlan::local(ShowCreateMaterializedView, ResultSet)
        }
        Prep::CreateMaterializedView { .. } => local(CreateMaterializedView),
        Prep::DropMaterializedView(_) => local(DropMaterializedView),
        Prep::RenameMaterializedView(_) => local(RenameMaterializedView),
        Prep::CommentMaterializedView(_) => local(CommentMaterializedView),
        Prep::RefreshMaterializedView(_) => CommandPlan {
            admission: StatementAdmission {
                kind: RefreshMaterializedView,
                shape: StatementOutputShape::Rows,
            },
            window_class: ResultWindowClass::Internal,
        },
        Prep::ExplainRefreshMaterializedView(..) => {
            CommandPlan::local(ExplainMaterializedViewRefresh, ResultSet)
        }
        Prep::ExplainDelete(_) | Prep::ValidateInsert(_) | Prep::IoInsert(_) => CommandPlan {
            admission: StatementAdmission {
                kind: Explain,
                shape: ResultSet,
            },
            window_class: ResultWindowClass::Local,
        },
        Prep::SetMaterializedViewProperties { properties, .. } => {
            let mut plan = local(AlterMaterializedViewProperties);
            if properties
                .iter()
                .any(|property| property.name.value.eq_ignore_ascii_case("partitioning"))
            {
                plan.window_class = ResultWindowClass::Internal;
            }
            plan
        }
    };
    Ok(result)
}

pub fn product_plan(command: &ProductSqlCommand) -> Result<CommandPlan, QueryServiceError> {
    use StatementKind::*;
    use StatementOutputShape::{Empty, ResultSet};
    use novarocks_sql::semantic::{CatalogSqlCommand, StatisticsSqlCommand};
    match command {
        ProductSqlCommand::Catalog(command) => {
            let plan = match command.as_ref() {
                CatalogSqlCommand::DropCatalog { .. } => CommandPlan::local(DropCatalog, Empty),
                CatalogSqlCommand::DropDatabase { .. } => CommandPlan::local(DropDatabase, Empty),
                CatalogSqlCommand::DropTable { .. } => CommandPlan::local(DropTable, Empty),
                CatalogSqlCommand::RenameTable { .. } => CommandPlan::local(RenameTable, Empty),
                CatalogSqlCommand::TruncateTable { .. } => CommandPlan::local(TruncateTable, Empty),
                CatalogSqlCommand::ShowCreateSchema { .. } => {
                    CommandPlan::local(ShowCreateSchema, ResultSet)
                }
                CatalogSqlCommand::ShowCreateTable { .. } => {
                    CommandPlan::local(ShowCreateTable, ResultSet)
                }
                _ => {
                    return Err(internal_error(
                        "Product admission returned an unclassified catalog command",
                    ));
                }
            };
            Ok(plan)
        }
        ProductSqlCommand::Statistics(StatisticsSqlCommand::ShowStats { .. }) => {
            Ok(CommandPlan::local(ShowStats, ResultSet))
        }
        _ => Err(internal_error(
            "Product admission returned an unclassified command",
        )),
    }
}

pub mod writes;

pub mod product_command;

pub mod catalog_properties;
pub mod property_action_tail;

pub mod materialized_view;

pub mod statement_clock;
pub mod statement_session;
