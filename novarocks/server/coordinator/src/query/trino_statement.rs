// SPDX-License-Identifier: Apache-2.0

//! Admit Trino syntax and route each statement through the original resource group.

pub(crate) mod prepared_description;

use super::*;

mod kill_query;
mod operation_access;
#[cfg(test)]
pub(super) mod tests;
use crate::query_execution::dml::truncate::{TruncateCommand, TruncateTarget};
use novarocks_query::{
    admitted_query_context::QueryResultCapacityBinding,
    session::{QuerySessionStatement, StatementAdmission, StatementOutputShape},
    session_control::{GovernedQueryStatementOwner, StatementCompletionProjection},
    sql::trino_admission::{
        AdmittedTrinoStatement, TrinoQueryAction, TrinoStatementAction, TrinoStatementPreparation,
        admit_trino_statement_request_in_namespace,
    },
    statement_kind::StatementKind,
};

struct CommandPlan {
    admission: StatementAdmission,
    window_class: ResultWindowClass,
}

impl CommandPlan {
    fn local(kind: StatementKind, shape: StatementOutputShape) -> Self {
        Self {
            admission: StatementAdmission { kind, shape },
            window_class: ResultWindowClass::Local,
        }
    }

    fn write(kind: StatementKind) -> Self {
        Self {
            admission: StatementAdmission {
                kind,
                shape: StatementOutputShape::Rows,
            },
            window_class: ResultWindowClass::Internal,
        }
    }
}

struct CommandContextInput {
    request: RequestContext,
    command: CommandContext,
    statement_started_at: std::time::SystemTime,
    options: QueryOptions,
    explain_detail: novarocks_query::sql::session::ExplainDetail,
    explain_family: Option<novarocks_result_types::ClientPresentationFamily>,
    cancellation: QueryCancellationView,
    deadline: Option<Instant>,
    #[cfg(novarocks_dev_controls)]
    observation: Option<novarocks_query::preparation_diagnostics::StatementObservationHandle>,
}

struct CommandEntry {
    statement: GovernedQueryStatementOwner,
    input: CommandContextInput,
}

enum CommandStart {
    Ready(Box<CommandEntry>),
    Error(Box<StatementResult>),
}

impl CoordinatorQuerySession {
    pub(crate) async fn execute_trino_one_statement(
        &self,
        raw: &str,
    ) -> Result<QuerySessionStatement, QueryServiceError> {
        let (statement_started_at, statement_time) = self
            .service
            .statement_clock
            .capture()
            .map_err(internal_error)?;
        {
            let properties = self
                .state
                .lock()
                .map_err(poisoned_state)?
                .property_inputs()
                .clone();
            self.execution_authorization
                .check(&self.access, &properties)
                .await?;
        }
        let source: Arc<str> = Arc::from(statement_execution_source(raw));
        let statement = novarocks_query::sql::parse_single_statement(&source)
            .map_err(|error| QueryServiceError::from_user_error(error.to_user_error(&source)))?;
        let snapshots =
            std::mem::take(&mut *self.prepared_statements.lock().map_err(poisoned_state)?);
        let (catalog, schema) = {
            let state = self.state.lock().map_err(poisoned_state)?;
            (
                state.current_catalog().map(str::to_owned),
                state.explicit_database().map(str::to_owned),
            )
        };
        let AdmittedTrinoStatement {
            source: statement_source,
            query_type,
            parameters,
            action,
        } = admit_trino_statement_request_in_namespace(
            source,
            statement,
            &snapshots,
            catalog.as_deref(),
            schema.as_deref(),
        )?;
        drop(snapshots);
        // Design: ADR-0410 (docs/adr/ADR-0410-select-statement-groups-before-applying-session-overrides.md)
        let inputs = &self.selection_inputs;
        let criteria = novarocks_resource_group_types::SelectionCriteria {
            user: self.identity.user(),
            groups: self.identity.groups(),
            original_user: &self.identity.original_user,
            authenticated_user: inputs.authenticated_user.as_deref(),
            source: inputs.source.as_deref(),
            client_tags: &inputs.client_tags,
            estimates: inputs.estimates,
            query_text: raw,
            query_type,
        };
        #[cfg(test)]
        self.selected_queries
            .lock()
            .unwrap()
            .push((criteria.query_text.to_owned(), criteria.query_type));
        let group = novarocks_query_admission::select_resource_group(criteria);
        let source = statement_source.sql().clone();
        let result = async {
            match action {
                TrinoStatementAction::Query(action) => {
                    let kind = match &action {
                        TrinoQueryAction::Read(_) | TrinoQueryAction::Show(_) => {
                            StatementKind::Query
                        }
                        TrinoQueryAction::Explain(_) | TrinoQueryAction::ExplainAnalyze { .. } => {
                            StatementKind::Explain
                        }
                    };
                    let result = self
                        .execute_trino_query_family(
                            group,
                            statement_source.clone(),
                            parameters,
                            action,
                            statement_time,
                        )
                        .await?;
                    Ok(QuerySessionStatement::output_owned(result, kind))
                }
                TrinoStatementAction::Session(action) => {
                    self.execute_trino_session_action(
                        source,
                        action,
                        group,
                        parameters,
                        statement_time,
                    )
                    .await
                }
                command @ (TrinoStatementAction::Product(_) | TrinoStatementAction::Prepare(_)) => {
                    let plan = match &command {
                        TrinoStatementAction::Product(command) => product_plan(command)?,
                        TrinoStatementAction::Prepare(preparation) => {
                            preparation_plan(preparation)?
                        }
                        _ => unreachable!(),
                    };
                    let kind = plan.admission.kind;
                    let (statement, state, deadline) =
                        self.admit_command(&source, &plan, group).await?;
                    let decision = statement.decision().clone();
                    let session = self.command_context(&state, plan.admission);
                    let result = self
                        .run_command(decision, async move {
                            let entry = match session
                                .enter_command(
                                    &source,
                                    statement_started_at,
                                    statement_time,
                                    parameters,
                                    statement,
                                    state,
                                    deadline,
                                )
                                .await?
                            {
                                CommandStart::Ready(entry) => *entry,
                                CommandStart::Error(result) => return Ok(*result),
                            };
                            match command {
                                TrinoStatementAction::Product(command) => {
                                    session.execute_trino_product(command, entry).await
                                }
                                TrinoStatementAction::Prepare(preparation) => {
                                    session
                                        .execute_trino_preparation(source, preparation, entry)
                                        .await
                                }
                                _ => unreachable!(),
                            }
                        })
                        .await?;
                    Ok(QuerySessionStatement::output_owned(result, kind))
                }
                TrinoStatementAction::Describe(description) => {
                    self.execute_trino_describe(
                        group,
                        statement_source.clone(),
                        description,
                        parameters,
                        statement_started_at,
                        statement_time,
                    )
                    .await
                }
            }
        }
        .await;
        result
            .map(|result| result.with_trino_statement_source(statement_source.clone()))
            .map_err(|error| error.with_trino_statement_source(statement_source))
    }

    async fn admit_command(
        &self,
        source: &Arc<str>,
        plan: &CommandPlan,
        group: ResourceGroup,
    ) -> Result<
        (
            GovernedQueryStatementOwner,
            SessionSqlState,
            Option<Instant>,
        ),
        QueryServiceError,
    > {
        self.publish_admission(plan.admission)?;
        let state = self.state.lock().map_err(poisoned_state)?.clone();
        let (deadline, timeout_ms) = governed_query_deadline(&state)?;
        let token = self.token()?;
        let statement = self
            .service
            .query_control
            .begin_queued_governed_query_statement_with_result(
                token,
                &self.service.statement_service,
                deadline.map(tokio::time::Instant::from_std),
                timeout_ms,
                Some(source.clone()),
                plan.window_class,
                statement_scheduling(group, &state)?,
            )
            .await
            .map_err(novarocks_query::session_outcome::governed_statement_begin_error)?;
        Ok((statement, state, deadline))
    }

    async fn enter_command(
        &self,
        source: &Arc<str>,
        statement_started_at: std::time::SystemTime,
        statement_time: novarocks_scalar_types::StatementTimeEnvironment,
        parameters: Option<Arc<novarocks_sql::compiler::SqlPreparedParameters>>,
        mut statement: GovernedQueryStatementOwner,
        state: SessionSqlState,
        deadline: Option<Instant>,
    ) -> Result<CommandStart, QueryServiceError> {
        #[cfg(novarocks_dev_controls)]
        let observation = match self
            .service
            .statement_observation
            .as_ref()
            .map(|owner| owner.bind_statement(statement.token(), source))
            .transpose()
        {
            Ok(handle) => handle.flatten(),
            Err(error) => {
                return Ok(CommandStart::Error(Box::new(
                    self.governed_typed_error(internal_error(error), statement),
                )));
            }
        };
        #[cfg(novarocks_dev_controls)]
        if let Some(hold) = observation
            .as_ref()
            .and_then(|handle| handle.selected_work_hold())
            && let Err(error) = hold.wait(novarocks_dev_controls::HOLD_FE_COMMAND).await
        {
            return Ok(CommandStart::Error(Box::new(
                self.governed_typed_error(internal_error(error), statement),
            )));
        }
        let cancellation = statement.query_cancellation();
        if let Some(reason) = cancellation.reason() {
            return Ok(CommandStart::Error(Box::new(
                self.governed_typed_error(cancellation_error(reason), statement),
            )));
        }
        let presentation = state.presentation().copied();
        let statement_time = state.statement_time(statement_time);
        let (catalog, database, settings, mut optimizer, semantics, properties) =
            state.into_query_attempt_inputs();
        if optimizer.optimizer_query_mem_limit_bytes.is_none() {
            optimizer.optimizer_query_mem_limit_bytes =
                Some(self.service.optimizer_query_mem_limit_bytes as f64);
        }
        statement.freeze_memory_limits(settings.cluster_memory_limits());
        if let Some(limit) = settings.query_max_planning_time() {
            statement.decision().freeze_planning_limit(limit.clone());
        }
        let options = query_options_from_session_settings(&settings);
        let entered = (|| {
            let window = statement
                .result_window_alias()
                .ok_or_else(|| internal_error("typed statement has no admitted result capacity"))?;
            let capacity = QueryResultCapacityBinding::try_new(statement.scope(), window.clone())
                .map_err(|error| internal_error(error.to_string()))?;
            let request = RequestContext::admit(
                RequestAdmission::new(
                    catalog,
                    database,
                    self.service.role,
                    Arc::new(StatementWorkers::new(
                        Arc::clone(&self.service.topology),
                        settings.worker_wait().clone(),
                        deadline,
                        cancellation.clone(),
                    )),
                    deadline,
                    cancellation.clone(),
                    optimizer,
                    semantics.with_statement_time(statement_time),
                    presentation,
                )
                .with_session_property_inputs(properties)
                .with_session_memory_limit(&settings),
            )
            .with_prepared_parameters(parameters)
            .with_result_capacity(capacity)
            .map_err(|error| internal_error(error.to_string()))?;
            let connector =
                novarocks_query::preparation::request::connector_request_context_for_execution(
                    Some(&options),
                    request.execution(),
                )
                .map_err(|error| internal_error(error.to_string()))?;
            #[cfg(novarocks_dev_controls)]
            let request = match observation.as_ref().and_then(|handle| handle.nomination()) {
                Some(nomination) => {
                    let installed =
                        connector.request_scope_extension_or_insert_with(|| nomination.clone());
                    if installed.as_ref() != &nomination {
                        return Err(internal_error(
                            "typed statement nomination conflicts with its request scope",
                        ));
                    }
                    request
                        .with_test_statement_nomination(Arc::new(nomination))
                        .map_err(internal_error)?
                }
                None => request,
            };
            let command = CommandContext::new(
                statement.scope().clone(),
                connector,
                statement.token(),
                self.identity.user().clone(),
            )
            .with_result_window(window)
            .map_err(|error| internal_error(error.to_string()))?;
            Ok(CommandContextInput {
                request,
                command,
                statement_started_at,
                options,
                explain_detail: settings.explain_detail(),
                explain_family: presentation,
                cancellation,
                deadline,
                #[cfg(novarocks_dev_controls)]
                observation,
            })
        })();
        match entered {
            Ok(input) => Ok(CommandStart::Ready(Box::new(CommandEntry {
                statement,
                input,
            }))),
            Err(error) => Ok(CommandStart::Error(Box::new(
                self.governed_typed_error(error, statement),
            ))),
        }
    }
}

fn preparation_plan(
    preparation: &TrinoStatementPreparation,
) -> Result<CommandPlan, QueryServiceError> {
    use StatementKind::*;
    use StatementOutputShape::{Empty, ResultSet, UndeterminedCall};
    use TrinoStatementPreparation as Prep;
    use novarocks_query::sql::table_procedure::{
        TableProcedureKind as Procedure, declared_table_procedure_kind,
    };

    let local = |kind| CommandPlan::local(kind, Empty);
    let result = match preparation {
        Prep::CreateCatalog(_) => local(CreateCatalog),
        Prep::CreateSchema(_) => local(CreateDatabase),
        Prep::DropSchemaCascade(_) => local(DropDatabase),
        Prep::RenameSchema(_) => local(CreateDatabase),
        Prep::CreateTable(_) => local(CreateTable),
        Prep::CreateTableAsSelect(_) => CommandPlan::write(CreateTable),
        Prep::RenameTable(_) => local(CreateTable),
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
        Prep::Delete(node) if node.predicate.is_none() => {
            CommandPlan::local(Delete, StatementOutputShape::Rows)
        }
        Prep::Delete(_) => CommandPlan::write(Delete),
        Prep::DeleteEntireBranch { .. } => CommandPlan::local(Delete, StatementOutputShape::Rows),
        Prep::Update(_) => CommandPlan::write(Update),
        Prep::Merge(_) => CommandPlan::write(Merge),
        #[cfg(novarocks_dev_controls)]
        Prep::Call(node) if crate::mv::domain::document_expiry::is_document_expiry(&node.name) => {
            CommandPlan {
                // Applied expiry uses the original internal window for
                // metadata CPU while settling its Current projection.
                window_class: ResultWindowClass::Internal,
                ..local(Call)
            }
        }
        Prep::Call(_) => CommandPlan::local(Call, UndeterminedCall),
        Prep::KillQuery(_) => CommandPlan::local(Call, Empty),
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
        Prep::ExplainDelete(_) => CommandPlan {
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

fn product_plan(command: &ProductSqlCommand) -> Result<CommandPlan, QueryServiceError> {
    use StatementKind::*;
    use StatementOutputShape::{Empty, ResultSet};
    use novarocks_sql::semantic::{CatalogSqlCommand, StatisticsSqlCommand};
    match command {
        ProductSqlCommand::Catalog(command) => {
            let plan = match command.as_ref() {
                CatalogSqlCommand::DropCatalog { .. } => CommandPlan::local(DropCatalog, Empty),
                CatalogSqlCommand::DropDatabase { .. } => CommandPlan::local(DropDatabase, Empty),
                CatalogSqlCommand::DropTable { .. } => CommandPlan::local(DropTable, Empty),
                CatalogSqlCommand::TruncateTable { .. } => CommandPlan::local(TruncateTable, Empty),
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

impl CoordinatorQuerySession {
    async fn execute_trino_product(
        &self,
        command: ProductSqlCommand,
        entry: CommandEntry,
    ) -> Result<StatementResult, QueryServiceError> {
        use novarocks_sql::semantic::CatalogSqlCommand;
        let CommandEntry {
            mut statement,
            input,
        } = entry;
        let access = operation_access::CommandAccess::new(&self.access, &input);
        if let Err(error) = operation_access::while_active(&input, access.product(&command)).await {
            return Ok(self.governed_typed_error(error, statement));
        }
        let router = self.service.product_command_router.clone();
        let command = match command {
            ProductSqlCommand::Catalog(command) => match *command {
                command @ (CatalogSqlCommand::CreateCatalog(_)
                | CatalogSqlCommand::DropCatalog { .. }) => {
                    let action = router
                        .prepare_catalog_statement_action(command, input.request, input.command)
                        .map_err(product_command_service_error);
                    return self.run_trino_action(statement, action).await;
                }
                command @ (CatalogSqlCommand::DropDatabase { .. }
                | CatalogSqlCommand::DropTable { .. }) => {
                    match router.prepare_catalog_drop_action(
                        &command,
                        &input.request,
                        &input.command,
                    ) {
                        Ok(Some(action)) => {
                            return self.run_trino_action(statement, Ok(action)).await;
                        }
                        Err(error) => {
                            return self
                                .run_trino_action(
                                    statement,
                                    Err(product_command_service_error(error)),
                                )
                                .await;
                        }
                        Ok(None) => {}
                    }
                    ProductSqlCommand::Catalog(Box::new(command))
                }
                CatalogSqlCommand::TruncateTable {
                    table,
                    target_ref: _,
                } => {
                    return self
                        .execute_trino_truncate(
                            TruncateCommand {
                                target_parts: table.parts,
                                target: TruncateTarget::Main,
                            },
                            None,
                            CommandEntry { statement, input },
                        )
                        .await;
                }
                command => ProductSqlCommand::Catalog(Box::new(command)),
            },
            ProductSqlCommand::Statistics(command) => {
                let action = router
                    .prepare_statistics_statement_action(command, input.request, input.command)
                    .map_err(product_command_service_error);
                return self.run_trino_action(statement, action).await;
            }
        };
        let execution_owner = statement
            .take_execution_owner()
            .expect("SQL command has one execution owner");
        let worker = Box::pin(execute_product_statement(
            router,
            command,
            input.request,
            input.command,
            execution_owner,
            statement.take_control_timing(),
        )) as TypedCommandWorker;
        self.finish_command_worker(statement, input.cancellation, worker)
            .await
    }

    async fn run_trino_action(
        &self,
        statement: GovernedQueryStatementOwner,
        action: Result<Box<dyn GovernedStatementAction>, QueryServiceError>,
    ) -> Result<StatementResult, QueryServiceError> {
        match action {
            Ok(action) => {
                self.execute_observed_statement_action(statement, action)
                    .await
            }
            Err(error) => Ok(self.governed_typed_error(error, statement)),
        }
    }
}

impl CoordinatorQuerySession {
    async fn execute_trino_truncate(
        &self,
        command: TruncateCommand,
        count_projection: Option<StatementCompletionProjection>,
        entry: CommandEntry,
    ) -> Result<StatementResult, QueryServiceError> {
        let CommandEntry {
            mut statement,
            input,
        } = entry;
        let execution_owner = statement
            .take_execution_owner()
            .expect("SQL command has one execution owner");

        let dml = Arc::clone(&self.service.dml);
        let engine = Arc::clone(&self.service.truncate_engine);
        let prepare_dml = Arc::clone(&dml);
        let prepare_engine = Arc::clone(&engine);
        let worker = Box::pin(execute_prepared_dml_statement(
            self.service.dispatch_executor.clone(),
            input.cancellation.clone(),
            execution_owner,
            input.command.result_window_alias(),
            statement.take_control_timing(),
            move || {
                dml_result(prepare_dml.prepare_truncate(
                    prepare_engine.as_ref(),
                    command,
                    &input.request,
                    Some(&input.options),
                ))
            },
            move |prepared| {
                dml_result(dml.execute_prepared_truncate(engine.as_ref(), prepared))
                    .map(|()| StatementResult::Ok)
            },
        )) as TypedCommandWorker;
        self.finish_command_worker_with_unknown_count(
            statement,
            input.cancellation,
            worker,
            count_projection,
        )
        .await
    }
}

/// Resolve the relations of a pending view definition from the coordinator's
/// catalog facts. Existence and publication keep the local view snapshot that
/// admission captured, so resolution reads that same snapshot.
async fn resolve_view_definition(
    compiler: &compiler::CoordinatorQueryCompiler,
    request: &RequestContext,
    command: &CommandContext,
    pending: &novarocks_query::view::PendingViewCreation,
    source: &str,
    health: &mut Option<novarocks_query::api::StatementBackendHealthFailure>,
) -> Result<novarocks_sql::compiler::SqlCapturedCatalogPreparation, RoutedExecutionError> {
    let custody = crate::query_execution::completion_facts::CoordinatorCompletionCustody::new();
    let result =
        capture_view_definition(compiler, request, command, pending, source, &custody).await;
    if let Err(failure) = custody.close().await {
        *health = Some(failure);
    }
    result
}

async fn capture_view_definition(
    compiler: &compiler::CoordinatorQueryCompiler,
    request: &RequestContext,
    command: &CommandContext,
    pending: &novarocks_query::view::PendingViewCreation,
    source: &str,
    custody: &crate::query_execution::completion_facts::CoordinatorCompletionCustody,
) -> Result<novarocks_sql::compiler::SqlCapturedCatalogPreparation, RoutedExecutionError> {
    use crate::query_execution::completion_facts::StatementFactScope;

    let internal = |error: String| RoutedExecutionError::Application(internal_error(error));
    let failed = |error: novarocks_sql::compiler::SqlCompileError| {
        product_command_error(CommandError::from(error).with_analysis_source(source))
    };
    let execution = request.execution();
    let semantics = execution.sql_semantics();
    let connector = command.connector_context();
    let capacity = execution
        .result_capacity()
        .ok_or_else(|| internal("CREATE VIEW has no admitted result capacity".into()))?;
    let control =
        novarocks_query::preparation::planning::sql_compile_control_from_execution(execution);
    let bindings = Arc::new(
        crate::catalog_application::query_bindings::QueryTableBindingStore::try_new()
            .map_err(internal)?,
    );
    bindings
        .capture_local_views(|| Ok(pending.local_views().clone()))
        .map_err(failed)?;
    let candidates = novarocks_sql::compiler::quoted_metadata_catalogs(
        pending.query(),
        Some(pending.default_catalog()),
        pending.default_database(),
        &control,
    )
    .map_err(failed)?;
    let qualifications = compiler
        .describe_catalog_qualifications(&bindings, &candidates)
        .map_err(failed)?;
    let mut preparation = pending
        .capture_definition(control.clone(), qualifications)
        .map_err(failed)?;
    if semantics.has_default_computation_semantics() {
        preparation = preparation.allow_fresh_mv_storage();
    }
    let scope = StatementFactScope::binding_only(
        execution.view_owners(),
        Arc::clone(&bindings),
        connector.clone(),
        Some(pending.default_catalog()),
        capacity.scope(),
        capacity.clone(),
    )
    .map_err(|error| {
        RoutedExecutionError::Application(statement_computation::statement_work_error(error))
    })?
    .with_statement_time(semantics.statement_time())
    .with_snapshot_planning_owned(control, execution.cancellation().clone());
    let preparation = prepared_description::capture_catalog_facts(
        custody,
        compiler.completion_fact_owners(),
        scope,
        novarocks_query::preparation::request::connector_session(connector).map_err(internal)?,
        Arc::clone(execution.session_property_inputs()),
        preparation,
    )
    .await
    .map_err(internal)?
    .map_err(failed)?;
    bindings.seal_catalog_observations().await;
    Ok(preparation)
}

impl CoordinatorQuerySession {
    async fn execute_trino_preparation(
        &self,
        source: Arc<str>,
        preparation: TrinoStatementPreparation,
        entry: CommandEntry,
    ) -> Result<StatementResult, QueryServiceError> {
        use super::{
            mv_property_action::TrinoMvProperties, table_create_action::TablePropertyInput,
        };
        use TrinoStatementPreparation as Prep;
        use novarocks_query::sql::{
            lower_object_name, trino_admission::unsupported_statement, trino_table_command as table,
        };
        use novarocks_sql::semantic::CatalogSqlCommand;

        let CommandEntry { statement, input } = entry;
        if let Err(error) =
            novarocks_query::sql::trino_admission::admit_persisted_definition_semantics(
                &source,
                &preparation,
                input.request.execution().sql_semantics(),
            )
        {
            return Ok(self.governed_typed_error(error, statement));
        }
        let access = operation_access::CommandAccess::new(&self.access, &input);
        if let Err(error) =
            operation_access::while_active(&input, access.preparation(&source, &preparation)).await
        {
            return Ok(self.governed_typed_error(error, statement));
        }
        let catalog = |value| ProductSqlCommand::Catalog(Box::new(value));
        let explain_refresh = matches!(&preparation, Prep::ExplainRefreshMaterializedView(..));
        let command = match preparation {
            Prep::CreateCatalog(node) => {
                return self
                    .execute_observed_trino_catalog_create(
                        source,
                        node,
                        input.request,
                        input.command,
                        input.deadline,
                        statement,
                    )
                    .await;
            }
            Prep::CreateSchema(node) => {
                let action = super::schema_create_action::prepare(
                    &self.service.query_compiler,
                    self.service.required_constant_interpreter.clone(),
                    &self.service.product_command_router,
                    super::schema_create_action::SchemaCreateInput {
                        statement: node,
                        source,
                        context: input.request,
                        command: input.command,
                        deadline: input.deadline,
                        cancellation: input.cancellation,
                    },
                );
                return self.run_trino_action(statement, action).await;
            }
            Prep::DropSchemaCascade(node) => Ok(catalog(CatalogSqlCommand::DropDatabase {
                name: lower_object_name(&node.schema_name),
                if_exists: node.exists,
                force: true,
            })),
            Prep::RenameSchema(node) => Err(unsupported_statement(
                &source,
                node.span,
                "ALTER SCHEMA RENAME",
            )),
            Prep::CreateTable(node) => {
                return self
                    .execute_observed_table_properties(
                        source,
                        TablePropertyInput::TrinoCreate(node),
                        input.request,
                        input.command,
                        input.deadline,
                        statement,
                    )
                    .await;
            }
            Prep::SetTableProperties {
                name, properties, ..
            } => {
                return self
                    .execute_observed_table_properties(
                        source,
                        TablePropertyInput::TrinoSet { name, properties },
                        input.request,
                        input.command,
                        input.deadline,
                        statement,
                    )
                    .await;
            }
            Prep::CreateTableAsSelect(node) => {
                let action = self.service.ctas_engine.prepare_trino_statement_action(
                    crate::query_execution::dml::ctas::TrinoCtasInput {
                        statement: node,
                        execution: super::ctas_action::CtasExecutionInput {
                            sql: source,
                            context: input.request,
                            query_options: input.options,
                            launcher: self.statement_logical_execution_launcher(),
                            #[cfg(novarocks_dev_controls)]
                            observation: input.observation,
                        },
                        command: input.command,
                        deadline: input.deadline,
                        cancellation: input.cancellation,
                        compiler: Arc::new(self.service.query_compiler.clone()),
                        interpreter: self.service.required_constant_interpreter.clone(),
                    },
                );
                return self.run_trino_action(statement, action).await;
            }
            Prep::RenameTable(node) => table::lower_trino_rename_table(&source, &node).map(catalog),
            Prep::AddColumn(node) => table::lower_trino_add_column(
                &source,
                &node,
                &novarocks_sql::compiler::SqlCompileControl::new(
                    input.deadline,
                    novarocks_query::preparation::planning::sql_cancellation_observation(
                        input.cancellation.clone(),
                    ),
                ),
            )
            .map(catalog),
            Prep::RenameColumn(node) => {
                table::lower_trino_rename_column(&source, &node).map(catalog)
            }
            Prep::DropColumn(node) => table::lower_trino_drop_column(&source, &node).map(catalog),
            Prep::SetColumnType(node) => table::lower_trino_set_column_type(
                &source,
                &node,
                &novarocks_sql::compiler::SqlCompileControl::new(
                    input.deadline,
                    novarocks_query::preparation::planning::sql_cancellation_observation(
                        input.cancellation.clone(),
                    ),
                ),
            )
            .map(catalog),
            Prep::DropNotNullConstraint(node) => {
                table::lower_trino_drop_not_null(&source, &node).map(catalog)
            }
            Prep::CommentTable(node) => {
                table::lower_trino_table_comment(&source, &node).map(catalog)
            }
            Prep::MaterializedViewExecute(node) => {
                return self
                    .execute_mv_procedure(source, node, CommandEntry { statement, input })
                    .await;
            }
            Prep::TableExecute(node) => {
                return self
                    .execute_trino_table_procedure(source, node, CommandEntry { statement, input })
                    .await;
            }
            Prep::Analyze(node) => {
                return self
                    .execute_trino_analyze(source, node, CommandEntry { statement, input })
                    .await;
            }
            Prep::CreateBranch(node) => {
                return self
                    .execute_trino_create_branch(source, node, CommandEntry { statement, input })
                    .await;
            }
            Prep::DropBranch(node) => {
                let mut command = table::lower_trino_drop_branch(&node);
                let CatalogSqlCommand::AlterIcebergTable(reference) = &mut command else {
                    unreachable!("DROP BRANCH produces its existing reference action");
                };
                match novarocks_catalog_types::naming::resolve_catalog_table_name(
                    &reference.table.parts,
                    input.request.session().current_catalog(),
                    input.request.session().current_database(),
                ) {
                    Ok(target) => {
                        reference.table.parts =
                            vec![target.catalog, target.namespace, target.table];
                        Ok(catalog(command))
                    }
                    Err(error) => Err(internal_error(error)),
                }
            }
            Prep::FastForwardBranch(node) => {
                table::lower_trino_fast_forward_branch(&source, &node).map(catalog)
            }
            Prep::ShowBranches(node) => {
                table::lower_trino_show_branches(&source, &node).map(catalog)
            }
            Prep::Insert(node) => {
                return self
                    .execute_trino_write(
                        source,
                        TrinoWrite::Insert(node),
                        CommandEntry { statement, input },
                    )
                    .await;
            }
            Prep::DeleteEntireBranch { table, branch } => {
                let projection = self
                    .state
                    .lock()
                    .map_err(poisoned_state)?
                    .presentation()
                    .copied()
                    .map(|family| {
                        StatementCompletionProjection::new(StatementOutputShape::Rows, family)
                    });
                let Some(projection) = projection else {
                    return Ok(self.governed_typed_error(
                        internal_error("client statement requires an explicit presentation"),
                        statement,
                    ));
                };
                return self
                    .execute_trino_truncate(
                        TruncateCommand {
                            target_parts: table.parts,
                            target: TruncateTarget::WholeBranch(branch),
                        },
                        Some(projection),
                        CommandEntry { statement, input },
                    )
                    .await;
            }
            Prep::Delete(node) => {
                return self
                    .execute_trino_write(
                        source,
                        TrinoWrite::Delete(node),
                        CommandEntry { statement, input },
                    )
                    .await;
            }
            Prep::Update(node) => {
                return self
                    .execute_trino_write(
                        source,
                        TrinoWrite::Update(node),
                        CommandEntry { statement, input },
                    )
                    .await;
            }
            Prep::Merge(node) => {
                return self
                    .execute_trino_write(
                        source,
                        TrinoWrite::Merge(node),
                        CommandEntry { statement, input },
                    )
                    .await;
            }
            Prep::KillQuery(call) => {
                return self
                    .execute_kill_query(source, call, CommandEntry { statement, input })
                    .await;
            }
            Prep::Call(node) => {
                return self
                    .execute_trino_call(node, CommandEntry { statement, input })
                    .await;
            }
            Prep::SetViewAuthorization(node) => {
                return self
                    .execute_trino_view(
                        source,
                        TrinoViewInput::SetAuthorization(node),
                        CommandEntry { statement, input },
                    )
                    .await;
            }
            Prep::CreateView(node) => {
                return self
                    .execute_trino_view(
                        source,
                        TrinoViewInput::Create(Box::new(node)),
                        CommandEntry { statement, input },
                    )
                    .await;
            }
            Prep::DropView(node) => {
                return self
                    .execute_trino_view(
                        source,
                        TrinoViewInput::Drop(node),
                        CommandEntry { statement, input },
                    )
                    .await;
            }
            Prep::ShowCreateView(node) => {
                return self
                    .execute_trino_view(
                        source,
                        TrinoViewInput::ShowCreate(node),
                        CommandEntry { statement, input },
                    )
                    .await;
            }
            Prep::ShowCreateMaterializedView(node) => {
                return self
                    .execute_trino_show_create_mv(source, node, CommandEntry { statement, input })
                    .await;
            }
            Prep::CreateMaterializedView {
                statement: node,
                policy,
            } => {
                return self
                    .execute_observed_trino_mv_properties(
                        source,
                        TrinoMvProperties::Create {
                            statement: Box::new(node),
                            policy,
                        },
                        input.request,
                        input.command,
                        input.deadline,
                        statement,
                    )
                    .await;
            }
            Prep::SetMaterializedViewProperties {
                name, properties, ..
            } => {
                return self
                    .execute_observed_trino_mv_properties(
                        source,
                        TrinoMvProperties::Alter { name, properties },
                        input.request,
                        input.command,
                        input.deadline,
                        statement,
                    )
                    .await;
            }
            Prep::RenameMaterializedView(node) => {
                let action = self
                    .service
                    .command_executor
                    .mv_call
                    .prepare_trino_mv_rename(node, &input.request, &input.command)
                    .map_err(product_command_service_error);
                return self.run_trino_action(statement, action).await;
            }
            Prep::CommentMaterializedView(node) | Prep::CommentColumn(node) => {
                let action = self
                    .service
                    .command_executor
                    .mv_call
                    .prepare_trino_mv_comment(node, &input.request, &input.command)
                    .map_err(product_command_service_error);
                return self.run_trino_action(statement, action).await;
            }
            Prep::SetMaterializedViewAuthorization(node) => {
                let action = self
                    .service
                    .command_executor
                    .mv_call
                    .prepare_trino_mv_authorization(node, &input.request, &input.command)
                    .map_err(product_command_service_error);
                return self.run_trino_action(statement, action).await;
            }
            Prep::DropMaterializedView(node) => {
                let action = self
                    .service
                    .command_executor
                    .mv_call
                    .prepare_trino_drop(node, &input.request, &input.command)
                    .map_err(product_command_service_error);
                return self.run_trino_action(statement, action).await;
            }
            Prep::ExplainDelete(node) => {
                return self
                    .execute_trino_explain_delete(source, node, CommandEntry { statement, input })
                    .await;
            }
            Prep::RefreshMaterializedView(node) | Prep::ExplainRefreshMaterializedView(node, _) => {
                let action = self
                    .service
                    .command_executor
                    .mv_call
                    .prepare_trino_refresh(node, explain_refresh, &input.request, &input.command)
                    .map_err(product_command_service_error);
                return self.run_trino_action(statement, action).await;
            }
        };
        match command {
            Ok(command) => {
                self.execute_trino_product(command, CommandEntry { statement, input })
                    .await
            }
            Err(error) => Ok(self.governed_typed_error(error, statement)),
        }
    }
}

enum TrinoWrite {
    Insert(ast::TrinoInsert),
    Delete(ast::TrinoDelete),
    Update(ast::TrinoUpdate),
    Merge(ast::TrinoMerge),
}

enum TrinoViewInput {
    SetAuthorization(ast::TrinoSetAuthorization),
    Create(Box<ast::TrinoCreateView>),
    Drop(ast::TrinoDropView),
    ShowCreate(ast::TrinoShowCreate),
}

impl CoordinatorQuerySession {
    /// Both preparation steps run before an Action or mutation can own
    /// the statement. A late CPU result returns its original owner but
    /// never gives a cancelled statement the right to start another step.
    async fn prepare_command_stage<T: Send + 'static>(
        &self,
        statement: &mut GovernedQueryStatementOwner,
        window: ResultWindowAlias,
        prepare: impl FnOnce() -> Result<T, RoutedExecutionError> + Send + 'static,
    ) -> Result<(Result<T, RoutedExecutionError>, Option<ResultWindowAlias>), QueryServiceError>
    {
        let cancellation = statement.query_cancellation();
        let (result, owner, window) = execute_synchronous_stage(
            self.service.dispatch_executor.clone(),
            cancellation.clone(),
            statement
                .take_execution_owner()
                .expect("original preparation owner"),
            Some(window),
            None,
            prepare,
        )
        .await?;
        statement.restore_execution_owner(owner);
        let result = if let Some(reason) = cancellation.reason() {
            Err(RoutedExecutionError::Application(cancellation_error(
                reason,
            )))
        } else {
            result
        };
        Ok((result, window))
    }

    async fn execute_trino_write(
        &self,
        source: Arc<str>,
        command: TrinoWrite,
        entry: CommandEntry,
    ) -> Result<StatementResult, QueryServiceError> {
        use crate::dml::{
            insert::prepare_trino_insert_shape,
            mutation::{prepare_trino_merge_shape, prepare_trino_update_shape},
            prepare_trino_delete_shape,
        };
        use crate::query_execution::dml::{
            delete::DeleteStatementInput, insert::InsertStatementInput,
            mutation::MutationStatementInput,
        };
        let CommandEntry {
            mut statement,
            mut input,
        } = entry;
        if let TrinoWrite::Insert(node) = &command
            && let Some(parameters) = input.request.execution().prepared_parameters().cloned()
            && !parameters.contextual_needs(&node.query).is_empty()
        {
            let window = input
                .command
                .result_window_alias()
                .ok_or_else(|| internal_error("Prepared INSERT has no original result window"))?;
            let control =
                novarocks_query::preparation::planning::sql_compile_control_from_execution(
                    input.request.execution(),
                );
            let context = self.service.query_compiler.property_cpu_context(
                input.request.session().current_database().to_owned(),
                input.request.execution().sql_semantics().clone(),
                self.service.required_constant_interpreter.clone(),
                control,
                input.command.scope().clone(),
                window.clone(),
            );
            let query = (*node.query).clone();
            let argument_source = source.clone();
            let (completed, _window) = self
                .prepare_command_stage(&mut statement, window, move || {
                    super::session_property_computation::complete_prepared_context(
                        parameters,
                        &query,
                        &context,
                        &argument_source,
                    )
                    .map_err(RoutedExecutionError::Application)
                })
                .await?;
            match completed {
                Ok(parameters) => {
                    input.request = input.request.with_prepared_parameters(Some(parameters));
                }
                Err(error) => {
                    return Ok(
                        self.governed_typed_error(routed_execution_service_error(error), statement)
                    );
                }
            }
        }
        let dml_error =
            |error| routed_execution_service_error(dml_result::<()>(Err(error)).unwrap_err());
        let action = (|| {
            let sql = source.to_string();
            let launcher = self.statement_logical_execution_launcher();
            match command {
                TrinoWrite::Insert(node) => {
                    let (command, reference) =
                        prepare_trino_insert_shape(node, &source).map_err(dml_error)?;
                    self.service
                        .insert_engine
                        .prepare_statement_action(InsertStatementInput {
                            command,
                            reference,
                            sql,
                            context: input.request,
                            query_options: input.options,
                            launcher,
                            #[cfg(novarocks_dev_controls)]
                            observation: input.observation,
                        })
                        .map_err(|error| error.into_service())
                }
                TrinoWrite::Delete(node) => {
                    let statement = prepare_trino_delete_shape(node, &source).map_err(dml_error)?;
                    self.service
                        .delete_engine
                        .prepare_statement_action(DeleteStatementInput {
                            statement,
                            sql,
                            context: input.request,
                            query_options: input.options,
                            launcher,
                            #[cfg(novarocks_dev_controls)]
                            observation: input.observation,
                        })
                        .map_err(|error| error.into_service())
                }
                TrinoWrite::Update(_) | TrinoWrite::Merge(_) => {
                    let statement = match command {
                        TrinoWrite::Update(node) => prepare_trino_update_shape(node, &source),
                        TrinoWrite::Merge(node) => prepare_trino_merge_shape(node, &source),
                        _ => unreachable!("selected row mutation"),
                    }
                    .map_err(dml_error)?;
                    self.service
                        .mutation_engine
                        .prepare_statement_action(MutationStatementInput {
                            statement,
                            sql,
                            context: input.request,
                            query_options: input.options,
                            launcher,
                            #[cfg(novarocks_dev_controls)]
                            observation: input.observation,
                        })
                        .map_err(|error| error.into_service())
                }
            }
        })();
        self.run_trino_action(statement, action).await
    }
}

impl CoordinatorQuerySession {
    async fn execute_trino_explain_delete(
        &self,
        source: Arc<str>,
        node: ast::TrinoDelete,
        entry: CommandEntry,
    ) -> Result<StatementResult, QueryServiceError> {
        use super::explain_action::DeleteExplainStatementInput;

        let CommandEntry { statement, input } = entry;
        let Some(family) = input.explain_family else {
            return Ok(self.governed_typed_error(
                internal_error("client statement requires an explicit presentation"),
                statement,
            ));
        };
        let action = crate::dml::prepare_trino_delete_shape(node, &source)
            .map_err(|error| {
                routed_execution_service_error(dml_result::<()>(Err(error)).unwrap_err())
            })
            .and_then(|delete| {
                super::prepare_delete_explain(
                    self.service.delete_engine.explain_kernel(),
                    DeleteExplainStatementInput {
                        statement: delete,
                        sql: source,
                        context: input.request,
                        command: input.command,
                        query_options: input.options,
                        detail: input.explain_detail,
                        timing: Some(statement.client_query_timing()),
                        environment: QueryActionEnvironment::new(&self.service),
                        family,
                        #[cfg(novarocks_dev_controls)]
                        observation: input.observation,
                    },
                )
            });
        self.run_trino_action(statement, action).await
    }

    async fn execute_trino_show_create_mv(
        &self,
        source: Arc<str>,
        node: ast::TrinoShowCreate,
        entry: CommandEntry,
    ) -> Result<StatementResult, QueryServiceError> {
        let CommandEntry {
            mut statement,
            input,
        } = entry;
        let name = novarocks_query::sql::lower_object_name(&node.name);
        let binding = match self
            .service
            .product_command_router
            .acquire_table_read_binding(&name, &input.request)
        {
            Ok(binding) => binding,
            Err(error) => {
                return Ok(
                    self.governed_typed_error(product_command_service_error(error), statement)
                );
            }
        };
        let producer = match local_command_producer(&input.request) {
            Ok(producer) => producer,
            Err(error) => return Ok(self.governed_typed_error(error, statement)),
        };
        let execution_owner = statement
            .take_execution_owner()
            .expect("one original materialized view definition owner");
        let context = input.command.connector_context().clone();
        let timing = statement.take_control_timing();

        let worker = Box::pin(async move {
            if let Some(timing) = timing
                && input.command.scope().check().is_ok()
            {
                timing.start_control();
            }
            let result = crate::mv::domain::show_create::execute(
                binding, context, &source, node.span, producer,
            )
            .await
            .map(|result| StatementResult::Local(result, None))
            .map_err(RoutedExecutionError::Application);
            Ok((result, execution_owner))
        }) as TypedCommandWorker;
        self.finish_command_worker(statement, input.cancellation, worker)
            .await
    }

    async fn execute_trino_view(
        &self,
        source: Arc<str>,
        command: TrinoViewInput,
        entry: CommandEntry,
    ) -> Result<StatementResult, QueryServiceError> {
        use novarocks_query::view::ViewCommand;

        let CommandEntry {
            mut statement,
            input,
        } = entry;
        let execution_owner = statement
            .take_execution_owner()
            .expect("one original View owner");
        let view = self.service.command_executor.view.clone();
        let compiler = self.service.query_compiler.clone();
        let executor = self.service.dispatch_executor.clone();
        let timing = statement.take_control_timing();

        let access = self.access.clone();
        let worker = Box::pin(async move {
            let publisher = view.clone();
            let user = access.subject.user().clone();
            let original = source.clone();
            let mut health = None;
            let body = move |request: &RequestContext, context: &CommandContext| {
                let command = match &command {
                    TrinoViewInput::Create(node) => ViewCommand::trino_create(&source, node, user)
                        .map_err(procedure_command_error)?,
                    TrinoViewInput::SetAuthorization(node) => ViewCommand::SetAuthorization {
                        source: &source,
                        node,
                    },
                    TrinoViewInput::Drop(node) => ViewCommand::Drop {
                        source: &source,
                        node,
                    },
                    TrinoViewInput::ShowCreate(node) => ViewCommand::ShowCreate {
                        source: &source,
                        name: &node.name,
                    },
                };
                if let Some(timing) = timing {
                    timing.start_control();
                }
                view.execute_command(
                    command,
                    request.session().current_catalog(),
                    request.session().current_database(),
                    context.connector_context(),
                    request,
                )
                .map_err(|error| error.with_analysis_source(&source))
            };
            let result = async {
                let result = run_product_command(
                    executor.clone(),
                    input.request.clone(),
                    input.command.clone(),
                    body,
                )
                .await
                .map_err(|error| product_command_error(error.into_command_error()))?;
                let pending = match result {
                    novarocks_query::view::command::ViewExecution::Complete(output) => {
                        return Ok(*output);
                    }
                    novarocks_query::view::command::ViewExecution::Transfer(prepared) => {
                        use novarocks_access_control::{CatalogAction, TableName};
                        let target = &prepared.target;
                        crate::query_execution::completion_facts::wait_for_access(
                            input.command.connector_context().stop(),
                            prepared.span,
                            access.check_catalog(
                                &target.catalog,
                                CatalogAction::SetViewAuthorization {
                                    view: TableName::new(&target.database, &target.view),
                                    user: prepared.owner.clone(),
                                },
                            ),
                        )
                        .await
                        .map_err(|error| {
                            product_command_error(
                                CommandError::from(error).with_analysis_source(&original),
                            )
                        })?;
                        return execute_product_command_edge(
                            executor,
                            input.request,
                            input.command,
                            move |_, context| {
                                publisher.publish_transfer(
                                    *prepared,
                                    &original,
                                    context.connector_context(),
                                )
                            },
                        )
                        .await
                        .map_err(product_command_error);
                    }
                    novarocks_query::view::command::ViewExecution::Create(pending) => pending,
                };
                // Catalog lookups wait on the statement's own runtime, so a
                // blocking worker is held only for the analysis itself.
                let preparation = resolve_view_definition(
                    &compiler,
                    &input.request,
                    &input.command,
                    &pending,
                    &original,
                    &mut health,
                )
                .await?;
                let analyzer = publisher.clone();
                let source = original.clone();
                let prepared = run_product_command(
                    executor.clone(),
                    input.request.clone(),
                    input.command.clone(),
                    move |request, _| {
                        analyzer
                            .analyze_create(
                                *pending,
                                preparation,
                                request.session().sql_semantics().statement_session(),
                            )
                            .map_err(|error| error.with_analysis_source(&source))
                    },
                )
                .await
                .map_err(|error| product_command_error(error.into_command_error()))?;
                // The analysis that produced the declaration also fixed the
                // caller or nested view owner for each access.
                for read in &prepared.reads {
                    crate::query_execution::completion_facts::check_access_record(
                        input.command.connector_context().stop(),
                        &access,
                        read,
                    )
                    .await
                    .map_err(|error| {
                        product_command_error(
                            CommandError::from(error).with_analysis_source(&original),
                        )
                    })?;
                }
                execute_product_command_edge(
                    executor,
                    input.request,
                    input.command,
                    move |_, context| {
                        publisher.publish_create(prepared, &original, context.connector_context())
                    },
                )
                .await
                .map_err(product_command_error)
            }
            .await;
            if let Some(health) = health {
                // Without the original exits the root cannot be handed back.
                return Err(internal_error(format!(
                    "{}: {}",
                    health.detail(),
                    health.cause()
                )));
            }
            Ok((result, execution_owner))
        }) as TypedCommandWorker;
        self.finish_command_worker(statement, input.cancellation, worker)
            .await
    }

    async fn execute_trino_call(
        &self,
        syntax: ast::TrinoCall,
        entry: CommandEntry,
    ) -> Result<StatementResult, QueryServiceError> {
        use novarocks_query::sql::PreparedMaintenanceCall;
        let CommandEntry {
            mut statement,
            input,
        } = entry;
        if !crate::mv::command::MvCommandExecutor::owns_typed_call(&syntax.name) {
            let error =
                novarocks_query::sql::trino_admission::procedure_not_registered(&syntax.name);
            return Ok(self.governed_typed_error(error, statement));
        }
        let command = match PreparedMaintenanceCall::from_trino(&syntax) {
            Ok(call) => Arc::new(call),
            Err(error) => {
                return Ok(
                    self.governed_typed_error(product_command_service_error(error), statement)
                );
            }
        };
        #[cfg(novarocks_dev_controls)]
        match self
            .service
            .command_executor
            .mv_call
            .prepare_document_expiry_call(&command, &input.request, &input.command)
        {
            Ok(Some(action)) => return self.run_trino_action(statement, Ok(action)).await,
            Err(error) => {
                return self
                    .run_trino_action(statement, Err(product_command_service_error(error)))
                    .await;
            }
            Ok(None) => {}
        }
        let execution_owner = statement
            .take_execution_owner()
            .expect("one original CALL owner");
        let specialized = self.service.command_executor.clone();
        let timing = statement.take_control_timing();

        let worker = Box::pin(async move {
            if let Some(timing) = timing
                && input.command.scope().check().is_ok()
            {
                timing.start_control();
            }
            let result = specialized
                .execute_maintenance_call(command, &input.request, &input.command)
                .await
                .map_err(SynchronousCommandFailure::into_specialized_call_error)
                .and_then(|output| {
                    output.ok_or_else(|| {
                        RoutedExecutionError::Engine(
                            "Registered CALL procedure did not produce a result".to_string(),
                        )
                    })
                });
            Ok((result, execution_owner))
        }) as TypedCommandWorker;
        self.finish_command_worker(statement, input.cancellation, worker)
            .await
    }
}

impl CoordinatorQuerySession {
    async fn execute_trino_analyze(
        &self,
        source: Arc<str>,
        syntax: ast::TrinoAnalyze,
        entry: CommandEntry,
    ) -> Result<StatementResult, QueryServiceError> {
        use super::analyze_property_computation::AnalyzeProperties;

        let CommandEntry { statement, input } = entry;
        let action = (|| {
            let window = input.command.result_window_alias().ok_or_else(|| {
                internal_error("ANALYZE properties have no original result window")
            })?;
            let control = novarocks_sql::compiler::SqlCompileControl::new(
                input.deadline,
                novarocks_query::preparation::planning::sql_cancellation_observation(
                    input.cancellation,
                ),
            );
            let compiler = &self.service.query_compiler;
            let context = compiler.property_cpu_context(
                input.request.session().current_database().to_owned(),
                input.request.execution().sql_semantics().clone(),
                self.service.required_constant_interpreter.clone(),
                control,
                input.command.scope().clone(),
                window,
            );
            self.service
                .statistics_command
                .prepare_trino_analyze(
                    AnalyzeProperties {
                        source,
                        syntax,
                        context,
                        cpu: compiler.new_planning_cpu_source(),
                    },
                    &input.request,
                    input.command.connector_context(),
                )
                .map_err(product_command_service_error)
        })();
        self.run_trino_action(statement, action).await
    }
}

impl CoordinatorQuerySession {
    async fn execute_trino_create_branch(
        &self,
        source: Arc<str>,
        node: ast::TrinoCreateBranch,
        entry: CommandEntry,
    ) -> Result<StatementResult, QueryServiceError> {
        let CommandEntry {
            mut statement,
            input,
        } = entry;
        let Some(window) = input.command.result_window_alias() else {
            return Ok(self.governed_typed_error(
                internal_error("CREATE BRANCH has no original result window"),
                statement,
            ));
        };
        let control = novarocks_sql::compiler::SqlCompileControl::new(
            input.deadline,
            novarocks_query::preparation::planning::sql_cancellation_observation(
                input.cancellation.clone(),
            ),
        );
        let cpu_context = self.service.query_compiler.property_cpu_context(
            input.request.session().current_database().to_owned(),
            input.request.execution().sql_semantics().clone(),
            self.service.required_constant_interpreter.clone(),
            control,
            input.command.scope().clone(),
            window.clone(),
        );
        let execution_owner = statement
            .take_execution_owner()
            .expect("one original branch owner");
        let engine = self.service.iceberg_ref_command.clone();
        let connector = input.command.connector_context().clone();
        let prepare_connector = connector.clone();
        let worker = Box::pin(execute_prepared_dml_statement(
            self.service.dispatch_executor.clone(),
            input.cancellation.clone(),
            execution_owner,
            Some(window),
            statement.take_control_timing(),
            move || {
                let mut constants = cpu_context.constant_port();
                engine
                    .prepare_trino_branch(
                        &source,
                        &node,
                        &input.request,
                        &prepare_connector,
                        &mut constants,
                        &cpu_context.control,
                    )
                    .map_err(RoutedExecutionError::Application)
            },
            move |prepared| prepared.execute(&connector).map_err(product_command_error),
        )) as TypedCommandWorker;
        self.finish_command_worker(statement, input.cancellation, worker)
            .await
    }
}

impl CoordinatorQuerySession {
    async fn execute_mv_procedure(
        &self,
        source: Arc<str>,
        node: ast::TrinoMaterializedViewExecute,
        entry: CommandEntry,
    ) -> Result<StatementResult, QueryServiceError> {
        let CommandEntry {
            mut statement,
            input,
        } = entry;
        let Some(window) = input.command.result_window_alias() else {
            return Ok(self.governed_typed_error(
                internal_error("ALTER MATERIALIZED VIEW EXECUTE has no original result window"),
                statement,
            ));
        };
        let control = novarocks_sql::compiler::SqlCompileControl::new(
            input.deadline,
            novarocks_query::preparation::planning::sql_cancellation_observation(
                input.cancellation.clone(),
            ),
        );
        let cpu_context = self.service.query_compiler.property_cpu_context(
            input.request.session().current_database().to_owned(),
            input.request.execution().sql_semantics().clone(),
            self.service.required_constant_interpreter.clone(),
            control,
            input.command.scope().clone(),
            window.clone(),
        );
        let maintenance = self.service.maintenance_command.clone();
        let request = input.request.clone();
        let command = input.command.clone();
        let statement_started_at = input.statement_started_at;
        let mv = self.service.command_executor.mv_call.clone();
        #[cfg(novarocks_dev_controls)]
        let observation = input.observation.clone();
        let (result, _window) = self
            .prepare_command_stage(&mut statement, window, move || {
                super::mv_maintenance_action::prepare(
                    maintenance,
                    &mv,
                    &source,
                    &node,
                    request,
                    command,
                    statement_started_at,
                    &mut cpu_context.constant_port(),
                    #[cfg(novarocks_dev_controls)]
                    observation,
                )
                .map_err(product_command_error)
            })
            .await?;
        self.run_trino_action(statement, result.map_err(routed_execution_service_error))
            .await
    }

    async fn execute_trino_table_procedure(
        &self,
        source: Arc<str>,
        node: ast::TrinoTableExecute,
        entry: CommandEntry,
    ) -> Result<StatementResult, QueryServiceError> {
        use super::maintenance_action::{PreparedTrinoTableExecute, prepare_trino_table_execute};

        let CommandEntry {
            mut statement,
            input,
        } = entry;
        let Some(window) = input.command.result_window_alias() else {
            return Ok(self.governed_typed_error(
                internal_error("ALTER TABLE EXECUTE has no original result window"),
                statement,
            ));
        };
        let control = novarocks_sql::compiler::SqlCompileControl::new(
            input.deadline,
            novarocks_query::preparation::planning::sql_cancellation_observation(
                input.cancellation.clone(),
            ),
        );
        let cpu_context = self.service.query_compiler.property_cpu_context(
            input.request.session().current_database().to_owned(),
            input.request.execution().sql_semantics().clone(),
            self.service.required_constant_interpreter.clone(),
            control,
            input.command.scope().clone(),
            window.clone(),
        );
        let maintenance = self.service.maintenance_command.clone();
        let request = input.request.clone();
        let command = input.command.clone();
        let statement_started_at = input.statement_started_at;
        let node = Arc::new(node);
        #[cfg(novarocks_dev_controls)]
        let equality_source = source.clone();
        #[cfg(novarocks_dev_controls)]
        let observation = input.observation.clone();
        let (result, window) = self
            .prepare_command_stage(&mut statement, window, move || {
                prepare_trino_table_execute(
                    &maintenance,
                    &source,
                    &node,
                    &request,
                    &command,
                    statement_started_at,
                    &mut cpu_context.constant_port(),
                    #[cfg(novarocks_dev_controls)]
                    observation,
                )
                .map_err(product_command_error)
            })
            .await?;
        let resolved = match result {
            Ok(PreparedTrinoTableExecute::Action(action)) => {
                return self
                    .execute_observed_statement_action(statement, action)
                    .await;
            }
            Ok(PreparedTrinoTableExecute::Mutation(prepared)) => {
                let execution_owner = statement
                    .take_execution_owner()
                    .expect("same original table procedure owner");
                let executor = self.service.dispatch_executor.clone();
                let cancellation = input.cancellation.clone();
                let connector = input.command.connector_context().clone();
                let timing = statement.take_control_timing();
                let worker = Box::pin(async move {
                    execute_synchronous_stage(
                        executor,
                        cancellation,
                        execution_owner,
                        window,
                        timing,
                        move || prepared.execute(&connector).map_err(product_command_error),
                    )
                    .await
                    .map(|(result, owner, _window)| (result, owner))
                }) as TypedCommandWorker;
                return self
                    .finish_command_worker(statement, input.cancellation, worker)
                    .await;
            }
            Ok(PreparedTrinoTableExecute::AddFiles(resolved)) => resolved,
            #[cfg(novarocks_dev_controls)]
            Ok(PreparedTrinoTableExecute::EqualityDelete(prepared)) => {
                use crate::query_execution::dml::delete::DeleteStatementInput;
                let action = self
                    .service
                    .delete_engine
                    .prepare_statement_action(DeleteStatementInput {
                        statement: prepared,
                        sql: equality_source.to_string(),
                        context: input.request,
                        query_options: input.options,
                        launcher: self.statement_logical_execution_launcher(),
                        observation: input.observation,
                    })
                    .map_err(|error| error.into_service());
                return self.run_trino_action(statement, action).await;
            }
            Err(error) => {
                return Ok(
                    self.governed_typed_error(routed_execution_service_error(error), statement)
                );
            }
        };

        let dml = Arc::clone(&self.service.dml);
        let engine = Arc::clone(&self.service.add_files_engine);
        let planner = Arc::clone(&dml);
        let prepare_engine = Arc::clone(&engine);
        let Some(window) = window else {
            return Ok(self.governed_typed_error(
                internal_error("ADD FILES has no original result window"),
                statement,
            ));
        };
        let byte_author = crate::dml::add_files::registration_byte_author(window.clone());
        use crate::table_maintenance::result::{MaintenanceReportShape, PreparedMaintenanceReport};
        let result_producer = match local_command_producer(&input.request) {
            Ok(producer) => producer,
            Err(error) => return Ok(self.governed_typed_error(error, statement)),
        };
        let planning_cancellation = input.cancellation.clone();
        let dispatch_cancellation = input.cancellation.clone();
        let worker = Box::pin(execute_prepared_dml_statement(
            self.service.dispatch_executor.clone(),
            input.cancellation.clone(),
            statement
                .take_execution_owner()
                .expect("same original ADD FILES owner"),
            Some(window),
            statement.take_control_timing(),
            move || {
                add_files_dml_result(
                    planner.prepare_resolved_add_files(
                        prepare_engine.as_ref(),
                        resolved,
                        &input.request,
                        Some(&input.options),
                    ),
                    &planning_cancellation,
                )
            },
            move |prepared| {
                let report = PreparedMaintenanceReport::prepare(
                    result_producer,
                    MaintenanceReportShape::AddFiles,
                )
                .map_err(RoutedExecutionError::Application)?;
                let count = add_files_dml_result(
                    dml.execute_prepared_add_files(engine.as_ref(), prepared, byte_author),
                    &dispatch_cancellation,
                )?;
                let effect =
                    novarocks_query::api::StatementExternalEffectDisposition::KnownCommitted;
                report
                    .finish_add_files(count)
                    .map(|result| StatementResult::Local(result, Some(effect)))
                    .map_err(|error| {
                        RoutedExecutionError::Application(
                            error.attach_external_effect_disposition(effect),
                        )
                    })
            },
        )) as TypedCommandWorker;
        self.finish_command_worker(statement, input.cancellation, worker)
            .await
    }
}

fn add_files_dml_result<T>(
    result: Result<T, crate::dml::DmlError>,
    cancellation: &QueryCancellationView,
) -> Result<T, RoutedExecutionError> {
    dml_result(result).map_err(|error| match error {
        RoutedExecutionError::Application(error) => {
            RoutedExecutionError::Application(error.reconcile_local_stop_observation(cancellation))
        }
        other => other,
    })
}

#[cfg(test)]
mod add_files_control_tests {
    use super::*;
    use novarocks_failure_types::SharedFailureCause;
    use novarocks_query::cancellation::QueryCancellationSource;
    use novarocks_query::statement_error::StatementError;
    use novarocks_query_admission::CancellationReason;

    #[test]
    fn add_files_stop_uses_the_original_accepted_deadline_and_retains_the_cause() {
        let cancellation = QueryCancellationSource::new();
        let cause =
            SharedFailureCause::new(StatementError::Cancelled(CancellationReason::Requested));
        let dml_error = || {
            crate::dml::DmlError::from_application(QueryServiceError::from_failure_cause(
                cause.clone(),
            ))
        };
        let observed = routed_execution_service_error(
            add_files_dml_result::<()>(Err(dml_error()), &cancellation.view()).unwrap_err(),
        );
        assert_ne!(observed.kind(), QueryServiceErrorKind::Timeout);
        let _ = cancellation.request(QueryCancellationReason::DeadlineExceeded { timeout_ms: 51 });
        let accepted = routed_execution_service_error(
            add_files_dml_result::<()>(Err(dml_error()), &cancellation.view()).unwrap_err(),
        );
        assert_eq!(accepted.kind(), QueryServiceErrorKind::Timeout);
        assert_eq!(accepted.failure_cause(), Some(&cause));
    }
}

#[cfg(test)]
mod explain_delete_tests {
    use super::*;
    use novarocks_query::sql::trino_admission::admit_trino_statement;

    #[test]
    fn explain_delete_uses_the_original_local_result() {
        let sql = "EXPLAIN DELETE FROM lake.db.t WHERE part >= 10";
        let parsed = novarocks_sql_parser::parser::parse_statement(sql).unwrap();
        let TrinoStatementAction::Prepare(preparation) =
            admit_trino_statement(sql, parsed).unwrap()
        else {
            panic!("expected EXPLAIN DELETE preparation");
        };
        let plan = preparation_plan(&preparation).unwrap();
        assert_eq!(plan.admission.kind, StatementKind::Explain);
        assert_eq!(plan.admission.shape, StatementOutputShape::ResultSet);
        assert_eq!(plan.window_class, ResultWindowClass::Local);
    }
}

#[cfg(test)]
mod branch_delete_tests {
    use super::*;
    use novarocks_query::sql::trino_admission::admit_trino_statement;

    #[test]
    fn delete_enters_the_original_root_before_selecting_compute() {
        for (sql, window_class) in [
            ("DELETE FROM lake.db.t", ResultWindowClass::Local),
            (
                "DELETE FROM lake.db.t WHERE FALSE",
                ResultWindowClass::Internal,
            ),
            (
                "DELETE FROM lake.db.t WHERE id = 9",
                ResultWindowClass::Internal,
            ),
        ] {
            let statement = novarocks_sql_parser::parser::parse_statement(sql).unwrap();
            let TrinoStatementAction::Prepare(preparation) =
                admit_trino_statement(sql, statement).unwrap()
            else {
                panic!("expected typed DELETE preparation");
            };
            let plan = preparation_plan(&preparation).unwrap();
            assert_eq!(plan.admission.kind, StatementKind::Delete);
            assert_eq!(plan.window_class, window_class);
        }
    }

    #[test]
    fn whole_branch_delete_uses_the_same_target_with_delete_completion() {
        let sql = "DELETE FROM lake.db.t @dev";
        let parsed = novarocks_sql_parser::parser::parse_statement(sql).unwrap();
        let TrinoStatementAction::Prepare(preparation) =
            admit_trino_statement(sql, parsed).unwrap()
        else {
            panic!("expected whole-branch preparation");
        };
        let plan = preparation_plan(&preparation).unwrap();
        assert_eq!(plan.admission.kind, StatementKind::Delete);
        assert_eq!(plan.admission.shape, StatementOutputShape::Rows);
        assert_eq!(plan.window_class, ResultWindowClass::Local);

        let TrinoStatementPreparation::DeleteEntireBranch { table, branch } = preparation else {
            panic!("expected whole-branch delete preparation");
        };
        assert_eq!(table.parts, ["lake", "db", "t"]);
        assert_eq!(branch, "dev");
    }
}

#[cfg(test)]
mod call_routing_tests {
    use super::*;
    use crate::mv::command::MvCommandExecutor;
    use novarocks_query::sql::trino_admission::procedure_not_registered;

    fn name(sql: &str) -> ast::ObjectName {
        let ast::TrinoStatement::Call(call) =
            novarocks_sql_parser::parser::parse_statement(sql).unwrap()
        else {
            panic!("expected CALL");
        };
        call.name
    }

    #[test]
    fn document_expiry_uses_the_original_statement_root_for_projection_settlement() {
        for (procedure, expected_window, expected_shape) in [
            (
                "novarocks_mv_document_expiry",
                if cfg!(novarocks_dev_controls) {
                    ResultWindowClass::Internal
                } else {
                    ResultWindowClass::Local
                },
                if cfg!(novarocks_dev_controls) {
                    StatementOutputShape::Empty
                } else {
                    StatementOutputShape::UndeterminedCall
                },
            ),
            (
                "novarocks_imv_stateless_rebuild",
                ResultWindowClass::Local,
                StatementOutputShape::UndeterminedCall,
            ),
        ] {
            let sql = format!("CALL ice.system.{procedure}()");
            let ast::TrinoStatement::Call(call) =
                novarocks_sql_parser::parser::parse_statement(&sql).unwrap()
            else {
                panic!("expected CALL");
            };
            let plan = preparation_plan(&TrinoStatementPreparation::Call(call)).unwrap();
            assert_eq!(plan.window_class, expected_window);
            assert_eq!(plan.admission.kind, StatementKind::Call);
            assert_eq!(plan.admission.shape, expected_shape);
        }
    }

    #[test]
    fn development_calls_resolve_only_with_development_controls() {
        for procedure in [
            "novarocks_mv_document_expiry",
            "novarocks_imv_stateless_rebuild",
        ] {
            assert_eq!(
                MvCommandExecutor::owns_typed_call(&name(&format!(
                    "CALL ice.system.{procedure}()"
                ))),
                cfg!(novarocks_dev_controls)
            );
        }
    }

    #[test]
    fn unknown_procedure_reports_its_normalized_name() {
        let name = name("CALL ice.system.UNKNOWN_PROC()");
        assert!(!MvCommandExecutor::owns_typed_call(&name));
        let error = procedure_not_registered(&name);
        let user_error = error.user_error().expect("typed user error");
        assert_eq!(user_error.code().as_str(), "sql.admit.procedure_not_found");
        assert_eq!(
            user_error.message(),
            "Procedure not registered: system.unknown_proc"
        );
    }
}

#[cfg(test)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn queued_missing_table_does_not_reach_the_catalog_until_granted() {
    use novarocks_query_admission::AdmissionConfig;
    use std::sync::atomic::{AtomicUsize, Ordering};
    crate::server::with_statement_service(
        AdmissionConfig {
            query_concurrency_limit: 1,
            waiting_limit: 1,
        },
        novarocks_execution::runtime::termination::Termination::DEFAULT_TIMEOUT,
        async |mut service, workload, request| {
            service.topology = super::tests::ready_statement_topology();
            let catalog = Arc::new(AtomicUsize::new(0));
            service.query_compiler.catalog_requests = Some(catalog.clone());
            let open = || {
                service
                    .open_coordinator_statement_session(request(&service.query_control, "root"))
                    .unwrap()
            };

            // Keep a successful local command unconsumed while the next
            // statement and the rejected submissions use the same entry.
            let first = open();
            let completed = first
                .execute_trino_one_statement("SET SESSION query_max_run_time = '30s'")
                .await
                .unwrap();
            assert_eq!(workload.admission.snapshot().admitted_queries, 1);
            let missing = "SELECT * FROM system.runtime.no_such_relation";
            let second = open();
            let pending = second.execute_trino_one_statement(missing);
            tokio::pin!(pending);
            assert!(futures::poll!(&mut pending).is_pending());
            assert_eq!(workload.admission.snapshot().queued_queries, 1);
            for sql in [
                missing,
                "SET SESSION query_max_run_time = '1s'",
                "PREPARE probe FROM SELECT 1",
                "CALL system.runtime.kill_query('missing')",
            ] {
                let third = open();
                let error = third
                    .execute_trino_one_statement(sql)
                    .await
                    .err()
                    .unwrap_or_else(|| panic!("queue rejection expected for {sql}"));
                assert_eq!(
                    error.user_error().unwrap().code().as_str(),
                    "query.execution.query_queue_full",
                    "{sql}: {error:?}"
                );
                third.close();
            }
            let invalid = open();
            let syntax = invalid
                .execute_trino_one_statement("SELECT * FROM")
                .await
                .err()
                .expect("syntax");
            assert!(
                syntax
                    .user_error()
                    .unwrap()
                    .code()
                    .as_str()
                    .starts_with("sql.parse.")
            );
            invalid.close();
            assert_eq!(workload.admission.snapshot().queued_queries, 1);
            assert_eq!(catalog.load(Ordering::SeqCst), 0);

            let (result, terminal) = completed.into_parts();
            let StatementResult::GovernedCompletion(completion) = result else {
                panic!("SET must complete")
            };
            let (_, mut protocol) = completion.into_parts();
            let _ = protocol.seal_success_visibility();
            let _ = protocol.complete();
            terminal.complete();
            first.close();
            let (result, terminal) =
                tokio::time::timeout(std::time::Duration::from_secs(10), pending)
                    .await
                    .unwrap()
                    .unwrap()
                    .into_parts();
            let StatementResult::GovernedError(result) = result else {
                panic!("missing relation must fail")
            };
            let (error, mut protocol) = result.into_parts();
            assert!(catalog.load(Ordering::SeqCst) > 0, "{error:?}");
            assert_eq!(
                error.user_error().unwrap().code().as_str(),
                "sql.analyze.unknown_table",
                "{error:?}"
            );
            let _ = protocol.fail();
            terminal.complete();
            second.close();
            assert_eq!(workload.admission.snapshot().admitted_queries, 0);
            assert_eq!(workload.admission.snapshot().queued_queries, 0);
        },
    )
    .await;
}

#[cfg(test)]
#[tokio::test(flavor = "current_thread")]
async fn a_cancelled_use_cannot_replace_the_next_generation_or_its_output() {
    use novarocks_query::sql::catalog::SessionCatalogPort;
    use novarocks_query::sql::session::registry::{
        SessionCatalogPropertyAdmission, SessionCatalogPropertyPort,
    };
    use novarocks_query_admission::AdmissionConfig;
    use tokio::sync::Notify;
    #[derive(Default)]
    struct Catalog {
        entered: Notify,
        release: Notify,
        exited: Notify,
        calls: std::sync::atomic::AtomicUsize,
    }
    impl SessionCatalogPropertyPort for Catalog {
        fn session_property_catalog(
            &self,
            _: &str,
        ) -> Result<SessionCatalogPropertyAdmission, QueryServiceError> {
            panic!("USE does not need session properties")
        }
    }
    #[async_trait::async_trait]
    impl SessionCatalogPort for Catalog {
        fn database_exists(&self, name: &str) -> Result<bool, QueryServiceError> {
            Ok(name == "next_db")
        }
        fn require_external_catalog_ready(&self, catalog: &str) -> Result<(), QueryServiceError> {
            assert_eq!(catalog, "lake");
            Ok(())
        }
        async fn external_namespace_exists(
            &self,
            _: novarocks_connector_api::connector::ConnectorRequestContext,
            _: &novarocks_query::admitted_query_context::QueryResultCapacityBinding,
            catalog: &str,
            database: &str,
        ) -> Result<bool, QueryServiceError> {
            assert_eq!((catalog, database), ("lake", "old_db"));
            self.calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            self.entered.notify_one();
            self.release.notified().await;
            self.exited.notify_one();
            Ok(true)
        }
    }
    crate::server::with_statement_service(
        AdmissionConfig {
            query_concurrency_limit: 1,
            waiting_limit: 1,
        },
        std::time::Duration::from_millis(20),
        async |mut service, workload, request| {
            let catalog = Arc::new(Catalog::default());
            service.session_catalog_resolver = catalog.clone();
            service.topology = super::tests::ready_statement_topology();
            let first = request(&service.query_control, "root");
            let admission = first.admission();
            let session = service.open_coordinator_statement_session(first).unwrap();
            let use_old = session.execute_trino_one_statement("USE lake.old_db");
            tokio::pin!(use_old);
            tokio::select! {
                _ = catalog.entered.notified() => (),
                _ = &mut use_old => panic!("USE escaped its original lookup"),
            }
            let first_shape = admission.current().unwrap();
            tokio::time::pause();
            session.cancel_current(QueryCancellationReason::ClientCancelRequested);
            assert!(futures::poll!(&mut use_old).is_pending());
            // Check both sides of the configured cut. Resume the host clock
            // before joining supervisor services.
            let tick = std::time::Duration::from_millis(1);
            tokio::time::advance(service.query_control.termination_timeout() - tick).await;
            assert!(futures::poll!(&mut use_old).is_pending());
            tokio::time::advance(tick).await;
            tokio::time::resume();
            assert!(use_old.await.is_err());
            assert_eq!(workload.admission.snapshot().admitted_queries, 0);
            assert_ne!(
                session.state.lock().unwrap().explicit_database(),
                Some("old_db")
            );

            let (result, terminal) = session
                .execute_trino_one_statement("USE default_catalog.next_db")
                .await
                .unwrap()
                .into_parts();
            let StatementResult::GovernedCompletion(completed) = result else {
                panic!("second USE must succeed")
            };
            let (_, mut owner) = completed.into_parts();
            let _ = owner.complete();
            terminal.complete();
            assert_eq!(
                session.state.lock().unwrap().explicit_database(),
                Some("next_db")
            );
            let (result, terminal) = session
                .execute_trino_one_statement("SELECT * FROM system.runtime.no_such_relation")
                .await
                .unwrap()
                .into_parts();
            let StatementResult::GovernedError(failed) = result else {
                panic!("expected missing table")
            };
            let (error, mut owner) = failed.into_parts();
            assert_eq!(
                error.user_error().unwrap().code().as_str(),
                "sql.analyze.unknown_table"
            );
            assert_ne!(
                session.admission.lock().unwrap().current().unwrap().shape,
                first_shape.shape
            );
            assert_eq!(admission.current(), Some(first_shape));
            catalog.release.notify_one();
            catalog.exited.notified().await;
            let _ = owner.fail();
            terminal.complete();
            session.close();
            workload.wait_until_idle().await;
            assert_eq!(
                session.state.lock().unwrap().explicit_database(),
                Some("next_db")
            );
            assert_eq!(workload.admission.snapshot().admitted_queries, 0);
            assert_eq!(catalog.calls.load(std::sync::atomic::Ordering::SeqCst), 1);
        },
    )
    .await;
}

/// The exact transition from command preparation to another domain owner
/// is private. Keep a real admitted statement and its DispatchExecutor job
/// on either side of that transition for both result window classes.
#[tokio::test]
async fn prepared_insert_and_table_execute_only_transfer_live_preparations() {
    use novarocks_query::sql::trino_admission::admit_trino_statement;
    use novarocks_query_admission::AdmissionConfig;

    crate::server::with_statement_service(
        AdmissionConfig {
            query_concurrency_limit: 1,
            waiting_limit: 1,
        },
        std::time::Duration::from_millis(20),
        async |service, workload, request| {
            for sql in [
                "INSERT INTO t SELECT 1",
                "ALTER TABLE t EXECUTE expire_snapshots(retention_threshold => '7d')",
            ] {
                for cancel in [true, false] {
                    let parsed = novarocks_sql_parser::parser::parse_statement(sql).unwrap();
                    let TrinoStatementAction::Prepare(preparation) =
                        admit_trino_statement(sql, parsed).unwrap()
                    else {
                        panic!("expected preparation")
                    };
                    let plan = preparation_plan(&preparation).unwrap();
                    let session = service
                        .open_coordinator_statement_session(request(&service.query_control, "root"))
                        .unwrap();
                    let (mut statement, state, _) = session
                        .admit_command(&Arc::from(sql), &plan, ResourceGroup::Global)
                        .await
                        .unwrap();
                    let decision = statement.decision().clone();
                    let window = statement.result_window_alias().unwrap();
                    let context = session.command_context(&state, plan.admission);
                    let (entered, started) = tokio::sync::oneshot::channel();
                    let (release, gate) = std::sync::mpsc::channel();
                    let (advanced, after) = tokio::sync::oneshot::channel();
                    let call = session.run_command(decision.clone(), async move {
                        let (result, _) = context
                            .prepare_command_stage(&mut statement, window, move || {
                                entered.send(()).unwrap();
                                gate.recv().unwrap();
                                Ok(17)
                            })
                            .await?;
                        let _ = advanced.send(result.is_ok());
                        result.map_err(routed_execution_service_error)?;
                        Ok(statement)
                    });
                    tokio::pin!(call);
                    tokio::select! {
                        result = started => result.unwrap(),
                        _ = &mut call => panic!("command returned before CPU release"),
                    }
                    assert_eq!(workload.admission.snapshot().admitted_queries, 1);
                    if cancel {
                        tokio::time::pause();
                        session.cancel_current(QueryCancellationReason::ClientCancelRequested);
                        assert!(futures::poll!(&mut call).is_pending());
                        // Check both sides of the configured cut. Resume the host clock
                        // before joining supervisor services.
                        let tick = std::time::Duration::from_millis(1);
                        tokio::time::advance(service.query_control.termination_timeout() - tick)
                            .await;
                        assert!(futures::poll!(&mut call).is_pending());
                        tokio::time::advance(tick).await;
                        tokio::time::resume();
                        assert!(call.await.is_err());
                        assert!(decision.is_frozen());
                        assert_eq!(workload.admission.snapshot().admitted_queries, 0);
                        release.send(()).unwrap();
                        assert!(!after.await.unwrap());
                    } else {
                        release.send(()).unwrap();
                        let owner = call.await.unwrap();
                        assert!(after.await.unwrap());
                        let _ = owner.finish();
                    }
                    session.close();
                    workload.wait_until_idle().await;
                    assert_eq!(workload.admission.snapshot().admitted_queries, 0);
                }
            }
        },
    )
    .await;
}

#[cfg(test)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn claimed_execution_authorization_is_interruptible_and_precedes_parsing_and_admission() {
    use novarocks_access_control::{AccessError, SystemAction};
    use novarocks_access_control_testkit::{Call, TestPolicy};
    use novarocks_query::{
        query_control::{
            ClientQueryConclusion, ClientQueryStart, ClientQueryTime, ManagementCancellationRequest,
        },
        session::StatementSessionRequest,
    };
    crate::server::with_statement_service(
        Default::default(),
        novarocks_execution::runtime::termination::Termination::DEFAULT_TIMEOUT,
        async |service, workload, request| {
            let control = &service.query_control;
            let policy = Arc::new(TestPolicy::default());
            for (case, expected) in [
                ("deny", QueryServiceErrorKind::PermissionDenied),
                ("offline", QueryServiceErrorKind::Unavailable),
                ("id", QueryServiceErrorKind::Interrupted),
                ("stop", QueryServiceErrorKind::Interrupted),
                ("abandon", QueryServiceErrorKind::Interrupted),
                ("allow", QueryServiceErrorKind::Parse),
            ] {
                let (id, identity, value) = request(control, "alice").into_parts();
                let registration = control
                    .register_client_query(
                        id.clone(),
                        identity.clone(),
                        None,
                        None,
                        ClientQueryTime::now(),
                    )
                    .unwrap();
                let ClientQueryStart::Claimed(claim) =
                    control.claim_client_query(&registration, ClientQueryTime::now())
                else {
                    panic!("original claim missing")
                };
                let input =
                    StatementSessionRequest::new(id.clone(), identity, value, policy.clone())
                        .with_client_query_claim(claim);
                let admission = input.admission();
                let session = service.open_coordinator_statement_session(input).unwrap();
                let (entered, release) =
                    policy.suspend(Call::System(SystemAction::ExecuteQuery(id.as_str().into())));
                let execute = session.execute_statement("SELECT * FROM");
                tokio::pin!(execute);
                tokio::select! {
                    entered = entered => entered.unwrap(),
                    _ = &mut execute => panic!("statement escaped authorization"),
                };
                assert_eq!(workload.admission.snapshot().admitted_queries, 0);
                assert_eq!(workload.admission.snapshot().queued_queries, 0);
                assert!(admission.current().is_none());
                match case {
                    "deny" => release
                        .send(Err(AccessError::Denied("execute".into())))
                        .unwrap(),
                    "offline" => release
                        .send(Err(AccessError::SourceUnavailable("offline".into())))
                        .unwrap(),
                    "allow" => release.send(Ok(())).unwrap(),
                    _ => {
                        if case == "id" {
                            let checked = control
                                .authorize_query_cancellation(
                                    &session.access,
                                    id.as_str(),
                                    ManagementCancellationRequest::Cancel {
                                        user: "alice".into(),
                                    },
                                    ClientQueryTime::now(),
                                )
                                .await
                                .unwrap();
                            assert!(
                                control
                                    .cancel_authorized_query(checked, ClientQueryTime::now())
                                    .unwrap()
                                    .is_some()
                            );
                        } else {
                            session.cancel_current(if case == "stop" {
                                QueryCancellationReason::ClientCancelRequested
                            } else {
                                QueryCancellationReason::ClientDisconnected
                            });
                        }
                        assert!(!release.is_closed());
                        let result = futures::poll!(&mut execute);
                        let std::task::Poll::Ready(Err(error)) = result else {
                            panic!("cancellation must release the blocked check")
                        };
                        assert_eq!(error.kind(), expected);
                        assert!(release.send(Ok(())).is_err());
                        session.close();
                        control.settle_client_query(
                            &registration,
                            ClientQueryConclusion::Finished,
                            ClientQueryTime::now(),
                        );
                        continue;
                    }
                }
                let error = execute.await.err().expect("permission or syntax failure");
                assert_eq!(error.kind(), expected, "{case} {error:?}");
                assert!(admission.current().is_none());
                assert_eq!(workload.admission.snapshot().admitted_queries, 0);
                assert_eq!(workload.admission.snapshot().queued_queries, 0);
                session.close();
                control.settle_client_query(
                    &registration,
                    ClientQueryConclusion::Finished,
                    ClientQueryTime::now(),
                );
            }
        },
    )
    .await;
}

#[cfg(test)]
#[tokio::test]
async fn sql_kill_authorizes_the_evaluated_owner_and_never_overrides_the_first_cancellation() {
    use novarocks_access_control::{AccessError, CatalogAction, SystemAction};
    use novarocks_access_control_testkit::{Call, TestPolicy};
    use novarocks_query::{
        identity::StatementIdentity,
        query_control::{ClientQueryConclusion, ClientQueryTime, ManagementCancellationRequest},
        session::StatementSessionRequest,
    };
    let mut observations = Vec::new();
    crate::server::with_statement_service(
        Default::default(),
        novarocks_execution::runtime::termination::Termination::DEFAULT_TIMEOUT,
        async |mut service, workload, request| {
            service.topology = super::tests::ready_statement_topology();
            let control = &service.query_control;
            let procedure = Call::Catalog(
                "system".into(),
                CatalogAction::ExecuteProcedure {
                    schema: "runtime".into(),
                    procedure: "kill_query".into(),
                },
            );
            let kill = Call::System(SystemAction::KillQueryOwnedBy("alice".into()));
            for case in [
                "procedure",
                "deny",
                "offline",
                "cancel",
                "deadline",
                "first",
                "success",
            ] {
                let policy = Arc::new(TestPolicy::default());
                let target = control
                    .register_client_query(
                        control.mint_client_query_id(),
                        StatementIdentity::declared("alice").unwrap(),
                        None,
                        None,
                        ClientQueryTime::now(),
                    )
                    .unwrap();
                let (id, identity, mut value) = request(control, "operator").into_parts();
                if case == "deadline" {
                    value = novarocks_query::session_value::SessionValue::try_new(
                        None,
                        None,
                        vec![("query_max_run_time".into(), "2s".into())],
                        None,
                        novarocks_result_types::ClientPresentationFamily::TrinoJson(
                            novarocks_result_types::TrinoJsonFacts::default(),
                        ),
                    )
                    .unwrap();
                }
                let input = StatementSessionRequest::new(id, identity, value, policy.clone());
                let session = service.open_coordinator_statement_session(input).unwrap();
                // The service fixture installs identity only. Literal arguments
                // still pass through the command's required constant evaluator.
                let sql = format!(
                    "CALL system.runtime.kill_query('{}', 'original')",
                    target.id()
                );
                let (entered, mut release) = policy.suspend(if case == "procedure" {
                    procedure.clone()
                } else {
                    kill.clone()
                });
                let execute = session.execute_statement(&sql);
                tokio::pin!(execute);
                let early = tokio::select! {
                    entered = entered => { entered.unwrap(); None },
                    result = &mut execute => Some(result),
                };
                let admitted = workload.admission.snapshot().admitted_queries;
                let premature = control.client_query_cancellation(&target).is_some();
                let mut first = None;
                let entered = early.is_none();
                let command = if let Some(output) = early {
                    output
                } else {
                    match case {
                        "procedure" | "deny" => release
                            .send(Err(AccessError::Denied("denied".into())))
                            .unwrap(),
                        "offline" => release
                            .send(Err(AccessError::SourceUnavailable("offline".into())))
                            .unwrap(),
                        "cancel" => {
                            session.cancel_current(QueryCancellationReason::ClientCancelRequested);
                            release.closed().await;
                        }
                        "deadline" => {
                            // This host also uses std::time deadlines during shutdown.
                            // Let the original statement deadline cancel the policy wait.
                            release.closed().await;
                        }
                        "first" => {
                            let checked = control
                                .authorize_query_cancellation(
                                    &session.access,
                                    target.id().as_str(),
                                    ManagementCancellationRequest::Cancel {
                                        user: "operator".into(),
                                    },
                                    ClientQueryTime::now(),
                                )
                                .await
                                .unwrap();
                            first = control
                                .cancel_authorized_query(checked, ClientQueryTime::now())
                                .unwrap();
                            release.send(Ok(())).unwrap();
                        }
                        _ => release.send(Ok(())).unwrap(),
                    }
                    execute.await
                };
                let result = match command {
                    Err(error) => Err(error),
                    Ok(output) => {
                        let (result, terminal) = output.into_parts();
                        let decision = match result {
                            StatementResult::GovernedCompletion(done) => {
                                let (_, mut owner) = done.into_parts();
                                let _ = owner.seal_success_visibility();
                                let _ = owner.complete();
                                Ok(())
                            }
                            StatementResult::GovernedError(failed) => {
                                let (error, mut owner) = failed.into_parts();
                                let _ = owner.fail();
                                Err(error)
                            }
                            _ => Err(internal_error("Unexpected SQL kill result")),
                        };
                        terminal.complete();
                        decision
                    }
                };
                session.close();
                let outcome = control.settle_client_query(
                    &target,
                    ClientQueryConclusion::Finished,
                    ClientQueryTime::now(),
                );
                let calls = policy
                    .calls()
                    .into_iter()
                    .map(|(_, call)| call)
                    .collect::<Vec<_>>();
                observations.push((
                    case,
                    entered,
                    admitted,
                    premature,
                    calls.contains(&procedure),
                    calls.contains(&kill),
                    first,
                    result,
                    outcome,
                ));
            }
        },
    )
    .await;
    // A failed assertion must not unwind past the role host before its
    // command terminals, products, and control pollers have closed.
    for (case, entered, admitted, premature, procedure, kill, first, result, outcome) in
        observations
    {
        assert!(entered, "Command escaped {case} authorization: {result:?}");
        assert_eq!(admitted, 1, "{case}");
        assert!(!premature, "{case}");
        assert!(procedure, "{case}");
        assert_eq!(kill, case != "procedure", "{case}");
        if case == "success" {
            result.unwrap();
            let Some(ClientQueryConclusion::ManagementCancellation(receipt)) = outcome else {
                panic!("a successful kill needs its own receipt")
            };
            assert_eq!(receipt.user(), "operator");
            assert_eq!(receipt.message(), Some("original"));
            continue;
        }
        let error = result.expect_err("only a winning SQL cancellation may succeed");
        match case {
            "procedure" => assert_eq!(error.kind(), QueryServiceErrorKind::PermissionDenied),
            "offline" => assert_eq!(error.kind(), QueryServiceErrorKind::Unavailable),
            "deny" => assert_eq!(
                error.user_error().unwrap().code().as_str(),
                "sql.admit.kill_query_permission_denied"
            ),
            "first" => assert_eq!(
                error.user_error().unwrap().code().as_str(),
                "sql.admit.kill_query_target_not_running"
            ),
            "cancel" => assert_eq!(error.kind(), QueryServiceErrorKind::Interrupted),
            "deadline" => assert_eq!(error.kind(), QueryServiceErrorKind::Timeout),
            _ => unreachable!(),
        }
        if case == "first" {
            assert!(first.is_some());
            assert_eq!(
                outcome,
                first.map(ClientQueryConclusion::ManagementCancellation)
            );
        } else {
            assert_eq!(outcome, Some(ClientQueryConclusion::Finished));
        }
    }
}

#[cfg(test)]
#[tokio::test]
async fn only_executed_session_assignments_require_a_fresh_set_decision() {
    use novarocks_access_control::{AccessError, SystemAction};
    use novarocks_access_control_testkit::{Call, TestPolicy};
    use novarocks_query::{
        session::StatementSessionRequest,
        session_value::{PreparedStatementDefinition, PreparedStatementSnapshot},
    };
    crate::server::with_statement_service(
        Default::default(),
        novarocks_execution::runtime::termination::Termination::DEFAULT_TIMEOUT,
        async |mut service, workload, request| {
            service.topology = super::tests::ready_statement_topology();
            let definition = "WITH SESSION novarocks_pipeline_dop = 2 SELECT 1";
            let snapshot = PreparedStatementSnapshot::new(vec![(
                "p".into(),
                PreparedStatementDefinition::new(Arc::from(definition)),
            )])
            .unwrap();
            for (source, requires_set) in [
                (
                    "PREPARE q FROM WITH SESSION novarocks_pipeline_dop = 2 SELECT 1",
                    false,
                ),
                ("RESET SESSION novarocks_pipeline_dop", false),
                ("SET SESSION novarocks_pipeline_dop = 2", true),
                (definition, true),
                ("EXECUTE p", true),
                (
                    "EXECUTE IMMEDIATE 'WITH SESSION novarocks_pipeline_dop = 2 SELECT 1'",
                    true,
                ),
                ("DESCRIBE INPUT p", true),
                ("DESCRIBE OUTPUT p", true),
            ] {
                let policy = Arc::new(TestPolicy::default());
                policy.decide(|_, call| match call {
                    Call::System(SystemAction::SetSystemSessionProperty(_)) => {
                        Err(AccessError::Denied("assignment".into()))
                    }
                    _ => Ok(()),
                });
                let (id, identity, value) = request(&service.query_control, "alice").into_parts();
                let input = StatementSessionRequest::new(
                    id,
                    identity,
                    value.with_prepared_statements(snapshot.clone()),
                    policy.clone(),
                );
                let session = service.open_coordinator_statement_session(input).unwrap();
                let outcome = session.execute_statement(source).await;
                let calls = policy.calls();
                assert_eq!(
                    calls
                        .iter()
                        .filter(|(_, call)| *call
                            == Call::System(SystemAction::SetSystemSessionProperty(
                                "novarocks_pipeline_dop".into()
                            )))
                        .count(),
                    usize::from(requires_set),
                    "{source}: {calls:?}"
                );
                match outcome {
                    Err(error) => {
                        assert!(requires_set);
                        assert_eq!(
                            error.kind(),
                            QueryServiceErrorKind::PermissionDenied,
                            "{source} {error:?}"
                        );
                    }
                    Ok(result) => {
                        let (result, terminal) = result.into_parts();
                        match result {
                            StatementResult::GovernedCompletion(completion) => {
                                assert!(!requires_set, "{source}");
                                let (_, mut owner) = completion.into_parts();
                                let _ = owner.seal_success_visibility();
                                let _ = owner.complete();
                            }
                            StatementResult::GovernedError(failed) => {
                                let (error, mut owner) = failed.into_parts();
                                assert!(requires_set, "{source} {error:?}");
                                assert_eq!(
                                    error.kind(),
                                    QueryServiceErrorKind::PermissionDenied,
                                    "{source} {error:?}"
                                );
                                let _ = owner.fail();
                            }
                            _ => panic!("unexpected result for {source}"),
                        }
                        terminal.complete();
                    }
                }
                assert!(
                    session
                        .state
                        .lock()
                        .unwrap()
                        .property_inputs()
                        .raw_system_value("novarocks_pipeline_dop")
                        .is_none()
                );
                session.close();
                assert_eq!(workload.admission.snapshot().admitted_queries, 0);
            }
        },
    )
    .await;
}
