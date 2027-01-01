// SPDX-License-Identifier: Apache-2.0

//! Admit Trino syntax and route each statement through the original resource group.

pub(crate) mod prepared_description;

use super::*;

mod catalog_procedure;
mod kill_query;
use crate::service::{
    CommandContextInput, CommandPlan, operation_access, preparation_plan, product_plan,
};

use crate::service::{
    prepared_description::WriteSyntax,
    writes::{ExplainDeleteInput, TruncateCommand, WriteInput},
};
use crate::{
    admitted_query_context::QueryResultCapacityBinding,
    session::{QuerySessionStatement, StatementOutputShape},
    session_control::{GovernedQueryStatementOwner, StatementCompletionProjection},
    sql::trino_admission::{
        AdmittedTrinoStatement, TrinoQueryAction, TrinoStatementAction, TrinoStatementPreparation,
        admit_trino_statement_request_in_namespace,
    },
    statement_kind::StatementKind,
};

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
        let statement = crate::sql::parse_single_statement(&source)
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
        if let Some(facts) = self.query_facts() {
            facts.record_parsed(query_type, statement_source.prepared_sql());
            let state = self.state.lock().map_err(poisoned_state)?;
            facts.record_session(state.client_query_session(statement_time));
        }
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
        let source = statement_source.sql().clone();
        let result = async {
            let group = self
                .service
                .statement_service
                .admission
                .select(criteria)
                .map_err(|error| {
                    QueryServiceError::from_failure_cause(
                        novarocks_failure_types::SharedFailureCause::new(error),
                    )
                })?;
            match action {
                TrinoStatementAction::Query(action) => {
                    let kind = match &action {
                        TrinoQueryAction::Read(_) | TrinoQueryAction::Show(_) => {
                            StatementKind::Query
                        }
                        TrinoQueryAction::Validate(_)
                        | TrinoQueryAction::DistributedJson { .. }
                        | TrinoQueryAction::Io(_)
                        | TrinoQueryAction::Explain(_)
                        | TrinoQueryAction::ExplainAnalyze { .. } => StatementKind::Explain,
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
                    let creates_execution = plan.creates_query_execution();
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
                                    creates_execution,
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
            .map_err(crate::session_outcome::governed_statement_begin_error)?;
        self.bind_query_credentials(&statement);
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
        creates_execution: bool,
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
        statement
            .decision()
            .freeze_connector_session(&properties, statement_time.zone.name());
        statement.freeze_memory_limits(settings.cluster_memory_limits());
        if let Some(limit) = settings.query_max_planning_time() {
            statement.decision().freeze_planning_limit(limit.clone());
        }
        let options = query_options_from_session_settings(&settings);
        let entered = (|| {
            let policy = if creates_execution {
                settings
                    .execution_policy()
                    .map_err(|error| internal_error(error.to_string()))?
            } else {
                Default::default()
            };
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
                .with_session_memory_limit(&settings)
                .with_execution_policy(policy),
            )
            .with_prepared_parameters(parameters)
            .with_result_capacity(capacity)
            .map_err(|error| internal_error(error.to_string()))?;
            let connector = crate::preparation::request::connector_request_context_for_execution(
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
                | CatalogSqlCommand::AlterIcebergTable(_)
                | CatalogSqlCommand::DropTable { .. }
                | CatalogSqlCommand::RenameTable { .. }
                | CatalogSqlCommand::RegisterTable { .. }
                | CatalogSqlCommand::UnregisterTable { .. }) => {
                    match router.prepare_catalog_publication_action(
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
                    .statistics
                    .prepare_statement_action(command, input.request, input.command)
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
            statement.command_start(),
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

        let cancellation = input.cancellation.clone();
        let window_alias = input.command.result_window_alias();
        let worker = self.service.writes.truncate(
            command,
            input,
            crate::service::command_worker::WorkerInput {
                executor: self.service.dispatch_executor.clone(),
                cancellation: cancellation.clone(),
                owner: execution_owner,
                window: window_alias,
                start: Some(statement.command_start()),
            },
        );
        self.finish_command_worker_with_unknown_count(
            statement,
            cancellation,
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
    pending: &crate::view::PendingViewCreation,
    source: &str,
    health: &mut Option<crate::api::StatementBackendHealthFailure>,
) -> Result<novarocks_sql::compiler::SqlCapturedCatalogPreparation, RoutedExecutionError> {
    let custody = crate::completion_custody::CoordinatorCompletionCustody::new();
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
    pending: &crate::view::PendingViewCreation,
    source: &str,
    custody: &crate::completion_custody::CoordinatorCompletionCustody,
) -> Result<novarocks_sql::compiler::SqlCapturedCatalogPreparation, RoutedExecutionError> {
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
    let control = crate::preparation::planning::sql_compile_control_from_execution(execution);
    let bindings = compiler.open_bindings().map_err(internal)?;
    bindings
        .capture_local_views(pending.local_views().clone())
        .map_err(failed)?;
    let candidates = novarocks_sql::compiler::quoted_metadata_catalogs(
        pending.query(),
        Some(pending.default_catalog()),
        pending.default_database(),
        &control,
    )
    .map_err(failed)?;
    let qualifications = bindings.qualify(&candidates).map_err(failed)?;
    let mut preparation = pending
        .capture_definition(control.clone(), qualifications)
        .map_err(failed)?;
    preparation.bind_period_context(semantics);
    if semantics.has_default_computation_semantics() {
        preparation = preparation.allow_fresh_mv_storage();
    }
    let scope = crate::read_catalog::ReadScope::binding_only(
        execution.view_owners(),
        Arc::clone(&bindings),
        connector.clone(),
        Some(pending.default_catalog()),
        capacity.scope(),
        capacity.clone(),
    )
    .map_err(|error| {
        RoutedExecutionError::Application(crate::statement_computation::statement_work_error(error))
    })?
    .with_statement_time(semantics.statement_time())
    .with_snapshot_planning_owned(control, execution.cancellation().clone());
    let preparation = prepared_description::capture_catalog_facts(
        custody,
        scope,
        crate::preparation::request::connector_session(connector).map_err(internal)?,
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
        use crate::service::materialized_view::{MvCommand, TrinoMvProperties};
        use crate::sql::{
            lower_object_name, trino_admission::unsupported_statement, trino_table_command as table,
        };
        use TrinoStatementPreparation as Prep;
        use novarocks_sql::semantic::CatalogSqlCommand;

        let CommandEntry {
            mut statement,
            input,
        } = entry;
        if let Err(error) = crate::sql::trino_admission::admit_persisted_definition_semantics(
            &source,
            &preparation,
            input.request.execution().sql_semantics(),
        ) {
            return Ok(self.governed_typed_error(error, statement));
        }
        let access = operation_access::CommandAccess::new(&self.access, &input);
        if let Err(error) =
            operation_access::while_active(&input, access.preparation(&source, &preparation)).await
        {
            return Ok(self.governed_typed_error(error, statement));
        }
        use crate::service::catalog_properties::{PropertyStatement, TablePropertyInput};
        let property_statement =
            |source, input: CommandContextInput, cancellation| PropertyStatement {
                source,
                compiler: &self.service.query_compiler,
                interpreter: self.service.required_constant_interpreter.clone(),
                command: input.command,
                context: input.request,
                deadline: input.deadline,
                cancellation,
            };
        let catalog = |value| ProductSqlCommand::Catalog(Box::new(value));
        let explain_refresh = matches!(&preparation, Prep::ExplainRefreshMaterializedView(..));
        let command = match preparation {
            Prep::CreateCatalog(node) => {
                let action = self.service.product_command_router.catalog.create_catalog(
                    node,
                    property_statement(source, input, statement.query_cancellation()),
                );
                return self.run_trino_action(statement, action).await;
            }
            Prep::CreateSchema(node) => {
                let cancellation = input.cancellation.clone();
                let action = self
                    .service
                    .product_command_router
                    .catalog
                    .create_schema(node, property_statement(source, input, cancellation));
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
                let action = self
                    .service
                    .product_command_router
                    .catalog
                    .table_properties(
                        TablePropertyInput::TrinoCreate(node),
                        self.access.clone(),
                        property_statement(source, input, statement.query_cancellation()),
                    );
                return self.run_trino_action(statement, action).await;
            }
            Prep::SetTableProperties {
                name, properties, ..
            } => {
                let action = self
                    .service
                    .product_command_router
                    .catalog
                    .table_properties(
                        TablePropertyInput::TrinoSet { name, properties },
                        self.access.clone(),
                        property_statement(source, input, statement.query_cancellation()),
                    );
                return self.run_trino_action(statement, action).await;
            }
            Prep::CreateTableAsSelect(node) => {
                return self
                    .execute_trino_write(
                        source,
                        WriteSyntax::CreateTableAsSelect(node),
                        CommandEntry { statement, input },
                    )
                    .await;
            }
            Prep::AddColumn(node) => table::lower_trino_add_column(
                &source,
                &node,
                &novarocks_sql::compiler::SqlCompileControl::new(
                    input.deadline,
                    crate::preparation::planning::sql_cancellation_observation(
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
                    crate::preparation::planning::sql_cancellation_observation(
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
            Prep::ValidateInsert(node) => {
                return self
                    .execute_trino_insert(
                        source,
                        node,
                        Some(crate::service::writes::ExplainInsertMode::Validate),
                        CommandEntry { statement, input },
                    )
                    .await;
            }
            Prep::IoInsert(node) => {
                return self
                    .execute_trino_insert(
                        source,
                        node,
                        Some(crate::service::writes::ExplainInsertMode::Io),
                        CommandEntry { statement, input },
                    )
                    .await;
            }
            Prep::Insert(node) => {
                return self
                    .execute_trino_insert(source, node, None, CommandEntry { statement, input })
                    .await;
            }
            Prep::Delete(node) => {
                return self
                    .execute_trino_write(
                        source,
                        WriteSyntax::Delete(node),
                        CommandEntry { statement, input },
                    )
                    .await;
            }
            Prep::Update(node) => {
                return self
                    .execute_trino_write(
                        source,
                        WriteSyntax::Update(node),
                        CommandEntry { statement, input },
                    )
                    .await;
            }
            Prep::Merge(node) => {
                return self
                    .execute_trino_write(
                        source,
                        WriteSyntax::Merge(node),
                        CommandEntry { statement, input },
                    )
                    .await;
            }
            Prep::RollbackCall(call) => {
                return self
                    .execute_rollback_call(source, *call, CommandEntry { statement, input })
                    .await;
            }
            Prep::CatalogCall(call) => {
                let Some(window) = input.command.result_window_alias() else {
                    return Ok(self.governed_typed_error(
                        internal_error("Catalog procedure has no original result window"),
                        statement,
                    ));
                };
                let execution = input.request.execution();
                let parameters = execution.prepared_parameters().cloned();
                let context = self.service.query_compiler.property_cpu_context(
                    input.request.session().current_database().to_owned(),
                    execution.sql_semantics().clone(),
                    self.service.required_constant_interpreter.clone(),
                    crate::preparation::planning::sql_compile_control_from_execution(execution),
                    input.command.scope().clone(),
                    window.clone(),
                );
                let (result, _window) = self
                    .prepare_command_stage(&mut statement, window, move || {
                        call.evaluate(
                            &source,
                            &mut context.constant_port_with_parameters(parameters.as_deref()),
                        )
                        .map_err(RoutedExecutionError::Application)
                    })
                    .await?;
                result.map(catalog).map_err(routed_execution_service_error)
            }
            Prep::KillQuery(call) => {
                return self
                    .execute_kill_query(source, call, CommandEntry { statement, input })
                    .await;
            }
            Prep::Call(node) => {
                return self
                    .execute_trino_call(source, node, CommandEntry { statement, input })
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
                let action = self.service.materialized_views.properties(
                    TrinoMvProperties::Create {
                        statement: Box::new(node),
                        policy,
                    },
                    property_statement(source, input, statement.query_cancellation()),
                );
                return self.run_trino_action(statement, action).await;
            }
            Prep::SetMaterializedViewProperties {
                name, properties, ..
            } => {
                let action = self.service.materialized_views.properties(
                    TrinoMvProperties::Alter { name, properties },
                    property_statement(source, input, statement.query_cancellation()),
                );
                return self.run_trino_action(statement, action).await;
            }
            Prep::RenameMaterializedView(node) => {
                let action = self
                    .service
                    .materialized_views
                    .prepare(MvCommand::Rename(node), &input.request, &input.command)
                    .map_err(product_command_service_error);
                return self.run_trino_action(statement, action).await;
            }
            Prep::CommentMaterializedView(node) | Prep::CommentColumn(node) => {
                let action = self
                    .service
                    .materialized_views
                    .prepare(MvCommand::Comment(node), &input.request, &input.command)
                    .map_err(product_command_service_error);
                return self.run_trino_action(statement, action).await;
            }
            Prep::SetMaterializedViewAuthorization(node) => {
                let action = self
                    .service
                    .materialized_views
                    .prepare(
                        MvCommand::Authorization(node),
                        &input.request,
                        &input.command,
                    )
                    .map_err(product_command_service_error);
                return self.run_trino_action(statement, action).await;
            }
            Prep::DropMaterializedView(node) => {
                let action = self
                    .service
                    .materialized_views
                    .prepare(MvCommand::Drop(node), &input.request, &input.command)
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
                    .materialized_views
                    .prepare(
                        MvCommand::Refresh(node, explain_refresh, input.statement_started_at),
                        &input.request,
                        &input.command,
                    )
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

    async fn execute_trino_insert(
        &self,
        source: Arc<str>,
        node: ast::TrinoInsert,
        explain: Option<crate::service::writes::ExplainInsertMode>,
        entry: CommandEntry,
    ) -> Result<StatementResult, QueryServiceError> {
        let CommandEntry {
            mut statement,
            mut input,
        } = entry;
        if let Some(parameters) = input.request.execution().prepared_parameters().cloned()
            && !parameters.contextual_needs(&node.query).is_empty()
        {
            let window = input
                .command
                .result_window_alias()
                .ok_or_else(|| internal_error("Prepared INSERT has no original result window"))?;
            let control = crate::preparation::planning::sql_compile_control_from_execution(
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
        if let Some(mode) = explain {
            let Some(family) = input.explain_family else {
                return Ok(self.governed_typed_error(
                    internal_error("client statement requires an explicit presentation"),
                    statement,
                ));
            };
            let action =
                self.service
                    .writes
                    .explain_insert(crate::service::writes::ExplainInsertInput {
                        mode,
                        source,
                        node,
                        input,
                        family,
                        environment: self.service.query_environment(),
                    });
            return self.run_trino_action(statement, action).await;
        }
        self.execute_trino_write(
            source,
            WriteSyntax::Insert(node),
            CommandEntry { statement, input },
        )
        .await
    }

    async fn execute_trino_write(
        &self,
        source: Arc<str>,
        command: WriteSyntax,
        entry: CommandEntry,
    ) -> Result<StatementResult, QueryServiceError> {
        let CommandEntry { statement, input } = entry;
        let action = self.service.writes.prepare(WriteInput {
            source,
            command,
            input,
            launcher: self.statement_logical_execution_launcher(),
            compiler: &self.service.query_compiler,
            interpreter: &self.service.required_constant_interpreter,
        });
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
        let CommandEntry { statement, input } = entry;
        let Some(family) = input.explain_family else {
            return Ok(self.governed_typed_error(
                internal_error("client statement requires an explicit presentation"),
                statement,
            ));
        };
        let action = self.service.writes.explain_delete(ExplainDeleteInput {
            source,
            node,
            input,
            family,
            timing: statement.client_query_timing(),
            environment: self.service.query_environment(),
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
        let name = crate::sql::lower_object_name(&node.name);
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
        let mv = self.service.materialized_views.clone();
        let start = statement.command_start();

        let worker = Box::pin(async move {
            if input.command.scope().check().is_ok() {
                start.begin();
            }
            let result = mv
                .show_create(binding, context, &source, node.span, producer)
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
        use crate::view::ViewCommand;

        let CommandEntry {
            mut statement,
            input,
        } = entry;
        let execution_owner = statement
            .take_execution_owner()
            .expect("one original View owner");
        let view = self.service.view.clone();
        let compiler = self.service.query_compiler.clone();
        let executor = self.service.dispatch_executor.clone();
        let start = statement.command_start();

        let access = self.access.clone();
        let description = input.cancellation.clone();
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
                start.begin();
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
                    crate::view::command::ViewExecution::Complete(output) => {
                        return Ok(*output);
                    }
                    crate::view::command::ViewExecution::Transfer(prepared) => {
                        use novarocks_access_control::{CatalogAction, TableName};
                        let target = &prepared.target;
                        crate::preparation::access_checks::wait_for_access(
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
                    crate::view::command::ViewExecution::Create(pending) => pending,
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
                    crate::preparation::access_checks::check_access_record(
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
                description.publish_references(prepared.references.clone());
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
        source: Arc<str>,
        syntax: ast::TrinoCall,
        entry: CommandEntry,
    ) -> Result<StatementResult, QueryServiceError> {
        use crate::sql::PreparedMaintenanceCall;
        let CommandEntry {
            mut statement,
            input,
        } = entry;
        if !crate::sql::materialized_view::owns_typed_call(&syntax.name) {
            return self
                .execute_catalog_procedure(source, syntax, CommandEntry { statement, input })
                .await;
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
            .materialized_views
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
        let specialized = self.service.materialized_views.clone();
        let executor = self.service.dispatch_executor.clone();
        let start = statement.command_start();

        let worker = Box::pin(async move {
            if input.command.scope().check().is_ok() {
                start.begin();
            }
            let result = run_product_command(
                executor,
                input.request,
                input.command,
                move |request, context| specialized.execute_call(&command, request, context),
            )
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
        use crate::api::AnalyzeProperties;

        let CommandEntry { statement, input } = entry;
        let action = (|| {
            let window = input.command.result_window_alias().ok_or_else(|| {
                internal_error("ANALYZE properties have no original result window")
            })?;
            let control = novarocks_sql::compiler::SqlCompileControl::new(
                input.deadline,
                crate::preparation::planning::sql_cancellation_observation(input.cancellation),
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
                .product_command_router
                .statistics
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
            crate::preparation::planning::sql_cancellation_observation(input.cancellation.clone()),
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
        let worker = self.service.product_command_router.catalog.create_branch(
            source,
            node,
            cpu_context,
            input.request,
            input.command,
            crate::service::command_worker::WorkerInput {
                executor: self.service.dispatch_executor.clone(),
                cancellation: input.cancellation.clone(),
                owner: execution_owner,
                window: Some(window),
                start: Some(statement.command_start()),
            },
        );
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
            crate::preparation::planning::sql_cancellation_observation(input.cancellation.clone()),
        );
        let cpu_context = self.service.query_compiler.property_cpu_context(
            input.request.session().current_database().to_owned(),
            input.request.execution().sql_semantics().clone(),
            self.service.required_constant_interpreter.clone(),
            control,
            input.command.scope().clone(),
            window.clone(),
        );
        let mv = self.service.materialized_views.clone();
        let access = self.access.clone();
        let (result, _window) = self
            .prepare_command_stage(&mut statement, window, move || {
                mv.maintenance(access, &source, &node, input, cpu_context)
                    .map_err(product_command_error)
            })
            .await?;
        self.run_trino_action(statement, result.map_err(routed_execution_service_error))
            .await
    }

    async fn execute_rollback_call(
        &self,
        source: Arc<str>,
        call: crate::sql::catalog_call::RollbackCall,
        entry: CommandEntry,
    ) -> Result<StatementResult, QueryServiceError> {
        let CommandEntry {
            mut statement,
            input,
        } = entry;
        let Some(window) = input.command.result_window_alias() else {
            return Ok(self.governed_typed_error(
                internal_error("CALL has no original result window"),
                statement,
            ));
        };
        let execution = input.request.execution();
        let parameters = execution.prepared_parameters().cloned();
        let control = crate::preparation::planning::sql_compile_control_from_execution(execution);
        let context = self.service.query_compiler.property_cpu_context(
            input.request.session().current_database().to_owned(),
            execution.sql_semantics().clone(),
            self.service.required_constant_interpreter.clone(),
            crate::preparation::planning::sql_compile_control_from_execution(execution),
            input.command.scope().clone(),
            window.clone(),
        );
        let (evaluated, _) = self
            .prepare_command_stage(&mut statement, window.clone(), move || {
                call.evaluate(
                    &source,
                    &mut context.constant_port_with_parameters(parameters.as_deref()),
                    &control,
                )
                .map_err(RoutedExecutionError::Application)
            })
            .await?;
        let (name, snapshot_id) = match evaluated {
            Ok(values) => values,
            Err(error) => {
                return Ok(
                    self.governed_typed_error(routed_execution_service_error(error), statement)
                );
            }
        };
        let procedures = self.service.maintenance_command.clone();
        let session = input.request.session();
        if let Err(error) = operation_access::while_active(
            &input,
            procedures.catalog.check_procedure_policies(
                &self.access,
                &name,
                session.current_catalog(),
                session.current_database(),
                input.command.connector_context(),
            ),
        )
        .await
        {
            return Ok(self.governed_typed_error(error, statement));
        }
        let request = input.request.clone();
        let command = input.command.clone();
        let (prepared, _) = self
            .prepare_command_stage(&mut statement, window, move || {
                let target = procedures
                    .catalog
                    .resolve(&name, &request)
                    .map_err(product_command_error)?;
                crate::sql::table_procedure::require_rollback_procedure(
                    &target.target.connector_name,
                )
                .map_err(RoutedExecutionError::Application)?;
                procedures
                    .maintenance
                    .rollback(target, snapshot_id, &request, &command)
                    .map_err(product_command_error)
            })
            .await?;
        match prepared {
            Ok(action) => {
                self.execute_observed_statement_action(statement, action)
                    .await
            }
            Err(error) => {
                Ok(self.governed_typed_error(routed_execution_service_error(error), statement))
            }
        }
    }

    async fn execute_trino_table_procedure(
        &self,
        source: Arc<str>,
        node: ast::TrinoTableExecute,
        entry: CommandEntry,
    ) -> Result<StatementResult, QueryServiceError> {
        use super::table_operation::{ProcedureStart, prepare_trino_table_execute};
        use crate::service::command_worker::{CommandWork, WorkerInput};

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
        let session = input.request.session();
        if let Err(error) = operation_access::while_active(
            &input,
            self.service
                .maintenance_command
                .catalog
                .check_procedure_policies(
                    &self.access,
                    &crate::sql::lower_object_name(&node.table.name),
                    session.current_catalog(),
                    session.current_database(),
                    input.command.connector_context(),
                ),
        )
        .await
        {
            return Ok(self.governed_typed_error(error, statement));
        }
        let control = novarocks_sql::compiler::SqlCompileControl::new(
            input.deadline,
            crate::preparation::planning::sql_cancellation_observation(input.cancellation.clone()),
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

        let prepared = match result {
            Ok(prepared) => prepared,
            Err(error) => {
                return Ok(
                    self.governed_typed_error(routed_execution_service_error(error), statement)
                );
            }
        };
        let work = prepared(ProcedureStart {
            request: input.request,
            options: input.options,
            window: &window,
            #[cfg(novarocks_dev_controls)]
            launcher: self.statement_logical_execution_launcher(),
        });
        match work {
            Err(error) => Ok(self.governed_typed_error(error, statement)),
            Ok(CommandWork::Action(action)) => {
                self.execute_observed_statement_action(statement, action)
                    .await
            }
            Ok(CommandWork::Worker(start)) => {
                let worker = start(WorkerInput {
                    executor: self.service.dispatch_executor.clone(),
                    cancellation: input.cancellation.clone(),
                    owner: statement
                        .take_execution_owner()
                        .expect("same original table procedure owner"),
                    start: Some(statement.command_start()),
                    window,
                });
                self.finish_command_worker(statement, input.cancellation, worker)
                    .await
            }
        }
    }
}

#[cfg(any(test, feature = "test-support"))]
impl CoordinatorQuerySession {
    pub async fn admit_for_test(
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
        self.admit_command(source, plan, group).await
    }
    pub async fn prepare_for_test<T: Send + 'static>(
        &self,
        statement: &mut GovernedQueryStatementOwner,
        window: ResultWindowAlias,
        prepare: impl FnOnce() -> Result<T, RoutedExecutionError> + Send + 'static,
    ) -> Result<(Result<T, RoutedExecutionError>, Option<ResultWindowAlias>), QueryServiceError>
    {
        self.prepare_command_stage(statement, window, prepare).await
    }
}
