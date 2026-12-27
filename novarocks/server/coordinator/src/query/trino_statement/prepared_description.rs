// SPDX-License-Identifier: Apache-2.0

//! Statement-local description through the original catalog and CPU owners.

use super::*;
use crate::query::read_action::{
    ReadServices, close_connector, io_source::ReadMetadataIoSource,
    local_preparation_profile_with_dependencies,
};
use crate::query::session_property_computation::QuerySessionPropertyCpuInput;
use crate::query::statement_computation::statement_work_error;
use crate::query_execution::completion_facts::{
    CompletionFactOwners, CoordinatorCompletionCustody, CoordinatorPlanningCpuSource,
    StatementFactScope, install_coordinator_fact_source,
};
use arrow::{
    array::{ArrayRef, BooleanArray, Int32Array, Int64Array, StringArray},
    buffer::{BooleanBuffer, ScalarBuffer},
    datatypes::{DataType, Field, Schema},
    record_batch::RecordBatch,
};
use novarocks_connector_api::connector::ConnectorIoAdmissionPort;
use novarocks_coordination::delivery::ResultField;
use novarocks_query::{
    api::{
        LocalResultBuffer, LocalResultProducer, LocalUtf8Column, OwnedLocalResult, QueryResult,
        StatementBackendHealthFailure,
    },
    session_control::{GovernedActionContext, GovernedStatementAction, StatementActionValue},
    sql::trino_admission::{TrinoDescriptionAction, TrinoDescriptionKind, TrinoStatementSource},
};
use novarocks_result_render::trino_type;
use novarocks_result_types::{ClientPresentationFamily, RenderType, TrinoJsonFacts};
use novarocks_scalar_types::{
    CharacterKind, CharacterType, FunctionValueType, ValueKind, ValueLayout, ValueTypeRef,
    ValueTypeStorageLifetime,
};
use novarocks_sql::compiler::{
    ConstantValidation, SqlCapturedCatalogPreparation, SqlCompileError, SqlDescribedColumn,
    SqlFunctionCatalog, SqlPreparedParameters, SqlSessionContext, SqlWriteAssignments,
};
use std::{
    alloc::Layout,
    task::{Context, Poll},
};

impl CoordinatorQuerySession {
    pub(super) async fn execute_trino_describe(
        &self,
        group: ResourceGroup,
        source: TrinoStatementSource,
        description: TrinoDescriptionAction,
        parameters: Option<Arc<SqlPreparedParameters>>,
        statement_started_at: std::time::SystemTime,
        statement_time: novarocks_scalar_types::StatementTimeEnvironment,
    ) -> Result<QuerySessionStatement, QueryServiceError> {
        let parameters =
            parameters.ok_or_else(|| internal_error("Description has no parameter declaration"))?;
        let kind = match description.kind {
            TrinoDescriptionKind::Input => StatementKind::DescribeInput,
            TrinoDescriptionKind::Output => StatementKind::DescribeOutput,
        };
        let plan = CommandPlan::local(kind, StatementOutputShape::ResultSet);
        let (statement, state, deadline) = self.admit_command(source.sql(), &plan, group).await?;
        let result = match self
            .enter_command(
                source.sql(),
                statement_started_at,
                statement_time,
                None,
                statement,
                state,
                deadline,
            )
            .await?
        {
            CommandStart::Ready(entry) => {
                let CommandEntry { statement, input } = *entry;
                let action = self.build_description_action(source, description, parameters, input);
                match action {
                    Ok(action) => {
                        self.execute_observed_statement_action(statement, Box::new(action))
                            .await?
                    }
                    Err(error) => self.governed_typed_error(error, statement),
                }
            }
            CommandStart::Error(result) => *result,
        };
        Ok(QuerySessionStatement::output_owned(result, kind))
    }

    fn build_description_action(
        &self,
        source: TrinoStatementSource,
        description: TrinoDescriptionAction,
        parameters: Arc<SqlPreparedParameters>,
        input: CommandContextInput,
    ) -> Result<DescriptionAction, QueryServiceError> {
        let compiler = self.service.query_compiler.clone();
        let cpu = compiler.new_planning_cpu_source();
        let catalog = CoordinatorCompletionCustody::new();
        let scope = input
            .request
            .execution()
            .result_capacity()
            .ok_or_else(|| internal_error("Description request has no Local capacity"))?
            .scope()
            .clone();
        let profile =
            local_preparation_profile_with_dependencies(&[]).map_err(statement_work_error)?;
        let io = ReadMetadataIoSource::new(scope, profile.clone());
        io.configure_read_source(&profile)
            .map_err(connector_error)?;
        let job = DescriptionPreparation {
            access: self.access.clone(),
            source,
            description,
            parameters,
            input,
            compiler,
            insert_engine: self.service.insert_engine.clone(),
            delete_engine: self.service.delete_engine.clone(),
            mutation_engine: self.service.mutation_engine.clone(),
            ctas_engine: self.service.ctas_engine.clone(),
            registry: self.service.session_properties.clone(),
            session_catalogs: self.service.session_catalog_resolver.clone(),
            interpreter: self.service.required_constant_interpreter.clone(),
            original: self.state.lock().map_err(poisoned_state)?.clone(),
        };
        let future = Box::pin(prepare_description(
            job,
            catalog.clone(),
            cpu.clone(),
            io.clone(),
        ));
        Ok(DescriptionAction {
            services: ReadServices::new(io),
            catalog,
            cpu,
            future: Some(future),
            health: None,
            ready: false,
            output: None,
            io_error: None,
        })
    }
}

struct DescriptionPreparation {
    access: novarocks_access_control::StatementAccess,
    source: TrinoStatementSource,
    description: TrinoDescriptionAction,
    parameters: Arc<SqlPreparedParameters>,
    input: CommandContextInput,
    compiler: compiler::CoordinatorQueryCompiler,
    insert_engine: Arc<dyn crate::query_execution::dml::insert::InsertEngine>,
    delete_engine: Arc<dyn crate::query_execution::dml::delete::DeleteEngine>,
    mutation_engine: Arc<dyn crate::query_execution::dml::mutation::MutationEngine>,
    ctas_engine: Arc<dyn crate::query_execution::dml::ctas::CtasEngine>,
    registry: Arc<novarocks_query::sql::session::registry::SessionPropertyRegistry>,
    session_catalogs: novarocks_query::sql::catalog::SessionCatalogService,
    interpreter:
        Arc<novarocks_query::preparation::required_constant_eval::RequiredConstantInterpreter>,
    original: SessionSqlState,
}

struct DescriptionAction {
    services: ReadServices,
    catalog: Arc<CoordinatorCompletionCustody>,
    cpu: Arc<CoordinatorPlanningCpuSource>,
    future: Option<Pin<Box<dyn Future<Output = DescriptionResult> + Send>>>,
    output: Option<Result<OwnedLocalResult, QueryServiceError>>,
    io_error: Option<QueryServiceError>,
    health: Option<StatementBackendHealthFailure>,
    ready: bool,
}
type DescriptionResult =
    Result<Result<OwnedLocalResult, QueryServiceError>, StatementBackendHealthFailure>;

impl GovernedStatementAction for DescriptionAction {
    fn local_health_failure(&self) -> Option<StatementBackendHealthFailure> {
        self.health
            .clone()
            .or_else(|| self.services.io().health_failure())
            .or_else(|| self.catalog.local_health_failure())
            .or_else(|| self.cpu.local_health_failure())
    }

    fn poll_action(
        &mut self,
        owner: &mut GovernedActionContext<'_>,
        cx: &mut Context<'_>,
    ) -> Poll<Result<StatementActionValue, QueryServiceError>> {
        if self.local_health_failure().is_some() {
            return Poll::Pending;
        }
        let work = owner
            .execution_owner_slot()
            .as_ref()
            .expect("Description retains its original Root");
        if self.output.is_none() {
            match self.services.io().poll_progress(work, cx) {
                Ok(ready) => self.ready |= ready,
                Err(error) => {
                    self.io_error
                        .get_or_insert_with(|| statement_work_error(error));
                    if !self.ready {
                        drop(self.future.take());
                        self.output = self.io_error.take().map(Err);
                        if self
                            .services
                            .withdraw_unstarted_io(&mut self.health)
                            .is_err()
                        {
                            return Poll::Pending;
                        }
                    }
                }
            }
            if self.ready {
                let future = self.future.as_mut().expect("Description's original future");
                match future.as_mut().poll(cx) {
                    Poll::Ready(Ok(output)) => {
                        drop(self.future.take());
                        self.output = Some(output);
                    }
                    Poll::Ready(Err(health)) => {
                        self.health = Some(health);
                        return Poll::Pending;
                    }
                    Poll::Pending => return Poll::Pending,
                }
            }
        }
        if self.output.is_none() {
            return Poll::Pending;
        }
        match self.services.poll_io_quiescent(cx, &mut self.health) {
            Poll::Ready(Ok(())) => {}
            Poll::Pending | Poll::Ready(Err(_)) => return Poll::Pending,
        }
        Poll::Ready(
            match self.output.take().expect("description output was ready") {
                Err(error) => Err(error),
                Ok(result) => match self.io_error.take() {
                    Some(error) => Err(error),
                    None => Ok(StatementActionValue::Local(result)),
                },
            },
        )
    }
}

async fn prepare_description(
    job: DescriptionPreparation,
    catalog: Arc<CoordinatorCompletionCustody>,
    cpu: Arc<CoordinatorPlanningCpuSource>,
    io: Arc<ReadMetadataIoSource>,
) -> DescriptionResult {
    let mut health = None;
    let cancellation = job.input.cancellation.clone();
    let result = run_description(job, &catalog, &cpu, io, &mut health).await;
    if let Err(error) = &result {
        cancellation.fail(error);
    }
    close_connector(catalog, cpu).await?;
    match health {
        Some(health) => Err(health),
        None => Ok(result),
    }
}

/// Install the coordinator's catalog facts for one statement and resolve every
/// round of relations its preparation needs. The caller closes the custody.
/// The outer error is a refused installation; the inner one is the original
/// catalog or analysis failure.
pub(super) async fn capture_catalog_facts(
    catalog: &CoordinatorCompletionCustody,
    owners: CompletionFactOwners,
    scope: StatementFactScope,
    session: novarocks_connector_api::connector::read_stack::ConnectorSession,
    property_inputs: Arc<novarocks_query::sql::session::registry::SessionPropertyInputs>,
    mut preparation: SqlCapturedCatalogPreparation,
) -> Result<Result<SqlCapturedCatalogPreparation, SqlCompileError>, String> {
    install_coordinator_fact_source(catalog, owners, scope, session, property_inputs)?;
    while !preparation.needs().is_empty() {
        let continued = match catalog.resolve_catalog_relations(preparation.needs()).await {
            Ok(facts) => preparation.continue_catalog(facts.into_boxed_slice()),
            Err(error) => Err(error),
        };
        preparation = match continued {
            Ok(preparation) => preparation,
            Err(error) => return Ok(Err(error)),
        };
    }
    Ok(Ok(preparation))
}

async fn run_description(
    job: DescriptionPreparation,
    catalog: &CoordinatorCompletionCustody,
    cpu: &CoordinatorPlanningCpuSource,
    io: Arc<ReadMetadataIoSource>,
    health: &mut Option<StatementBackendHealthFailure>,
) -> Result<OwnedLocalResult, QueryServiceError> {
    let execution = job.input.request.execution();
    let session = job.input.request.session();
    let capacity = execution
        .result_capacity()
        .ok_or_else(|| internal_error("Description lost its Local scope"))?;
    let control =
        novarocks_query::preparation::planning::sql_compile_control_from_execution(execution);
    let source = job.source.sql();
    let sql_error = |error| {
        routed_execution_service_error(routed_compiler_failure(
            compiler::CoordinatorQueryCompilerError::from_compile(error),
            source,
        ))
    };
    let connector = job
        .input
        .command
        .connector_context()
        .clone()
        .with_io_admission(io);
    if let TrinoStatementAction::Prepare(preparation) = job.description.target.as_ref() {
        let access = operation_access::CommandAccess::new(&job.access, &job.input);
        operation_access::while_active(&job.input, access.preparation(source, preparation)).await?;
    }
    let (mut query, write, overlays) = match *job.description.target {
        TrinoStatementAction::Query(TrinoQueryAction::Read(query)) => (query, None, Vec::new()),
        TrinoStatementAction::Prepare(preparation @ TrinoStatementPreparation::Insert(_)) => {
            let result_field = preparation_plan(&preparation)?
                .admission
                .shape
                .command_row_field()
                .ok_or_else(|| internal_error("INSERT has no command row declaration"))?;
            let TrinoStatementPreparation::Insert(node) = preparation else {
                unreachable!("already matched INSERT preparation");
            };
            let target_span = node.table.span;
            let (command, reference) =
                dml_result(crate::dml::insert::prepare_trino_insert_shape(node, source))
                    .map_err(routed_execution_service_error)?;
            let prepared = job
                .insert_engine
                .describe_insert(
                    crate::query_execution::dml::insert::InsertDescriptionInput {
                        command,
                        reference,
                        request: job.input.request.clone(),
                        connector: connector.clone(),
                        control: control.clone(),
                        source: source.clone(),
                        target_span,
                    },
                )
                .await?;
            (
                prepared.query,
                Some(DescriptionWrite {
                    assignments: Some(Arc::new(prepared.assignments)),
                    ctas_target: None,
                    result_field,
                }),
                Vec::new(),
            )
        }
        TrinoStatementAction::Prepare(preparation @ TrinoStatementPreparation::Delete(_)) => {
            let result_field = preparation_plan(&preparation)?
                .admission
                .shape
                .command_row_field()
                .ok_or_else(|| internal_error("DELETE has no command row declaration"))?;
            let TrinoStatementPreparation::Delete(node) = preparation else {
                unreachable!("already matched DELETE preparation");
            };
            let target_span = node.table.span;
            let statement = dml_result(crate::dml::prepare_trino_delete_shape(node, source))
                .map_err(routed_execution_service_error)?;
            let preparation = job
                .delete_engine
                .describe_delete(
                    crate::query_execution::dml::delete::DeleteDescriptionInput {
                        statement,
                        request: job.input.request.clone(),
                        connector: connector.clone(),
                        parameters: job.parameters.clone(),
                        target_span,
                        source: source.clone(),
                    },
                )
                .await
                .map_err(|error| error.into_dml_error(Some(source)));
            let preparation = dml_result(preparation).map_err(routed_execution_service_error)?;
            (
                preparation.query,
                Some(DescriptionWrite {
                    assignments: None,
                    ctas_target: None,
                    result_field,
                }),
                vec![preparation.overlay],
            )
        }
        TrinoStatementAction::Prepare(
            preparation @ (TrinoStatementPreparation::Update(_)
            | TrinoStatementPreparation::Merge(_)),
        ) => {
            let result_field = preparation_plan(&preparation)?
                .admission
                .shape
                .command_row_field()
                .ok_or_else(|| internal_error("Mutation has no command row declaration"))?;
            let (statement, target_span) = match preparation {
                TrinoStatementPreparation::Update(node) => {
                    let span = node.table.span;
                    (
                        crate::dml::mutation::prepare_trino_update_shape(node, source),
                        span,
                    )
                }
                TrinoStatementPreparation::Merge(node) => {
                    let span = node.target.span();
                    (
                        crate::dml::mutation::prepare_trino_merge_shape(node, source),
                        span,
                    )
                }
                _ => unreachable!("already matched UPDATE or MERGE preparation"),
            };
            let statement = dml_result(statement).map_err(routed_execution_service_error)?;
            use crate::query_execution::dml::mutation::{
                MutationDescriptionInput, OwnedMutationStatement,
            };
            let merge = matches!(statement, OwnedMutationStatement::Merge(_));
            let input = MutationDescriptionInput {
                statement,
                request: job.input.request.clone(),
                connector: connector.clone(),
                control: control.clone(),
                source: source.clone(),
                target_span,
            };
            let prepared = if merge {
                job.mutation_engine.describe_merge(input).await
            } else {
                job.mutation_engine.describe_update(input).await
            }
            .map_err(|error| error.into_dml_error(Some(source)));
            let prepared = dml_result(prepared).map_err(routed_execution_service_error)?;
            (
                prepared.query,
                Some(DescriptionWrite {
                    assignments: prepared.assignments,
                    ctas_target: None,
                    result_field,
                }),
                vec![prepared.overlay],
            )
        }
        TrinoStatementAction::Prepare(
            preparation @ TrinoStatementPreparation::CreateTableAsSelect(_),
        ) => {
            let result_field = preparation_plan(&preparation)?
                .admission
                .shape
                .command_row_field()
                .ok_or_else(|| internal_error("CTAS has no command row declaration"))?;
            let TrinoStatementPreparation::CreateTableAsSelect(node) = preparation else {
                unreachable!("already matched CTAS preparation");
            };
            let prepared = job
                .ctas_engine
                .describe_ctas(crate::query_execution::dml::ctas::CtasDescriptionInput {
                    statement: node,
                    request: job.input.request.clone(),
                    command: job.input.command.clone(),
                    connector: connector.clone(),
                    source: source.clone(),
                    control: control.clone(),
                    parameters: job.parameters.clone(),
                    compiler: Arc::new(job.compiler.clone()),
                    interpreter: job.interpreter.clone(),
                    cpu,
                })
                .await
                .map_err(|failure| {
                    *health = Some(failure);
                    internal_error("CTAS description preparation has no proven exit")
                })??;
            (
                prepared.query,
                Some(DescriptionWrite {
                    assignments: None,
                    ctas_target: prepared.target,
                    result_field,
                }),
                Vec::new(),
            )
        }
        _ => {
            return Err(QueryServiceError::new(
                QueryServiceErrorKind::Unsupported,
                "DESCRIBE is unavailable for this statement kind",
            ));
        }
    };
    for property in &query.session_properties {
        if let Some(span) = job.parameters.first_in_expression(&property.value) {
            return Err(sql_error(
                novarocks_sql::analyze_error::AnalyzeError::unsupported_query_shape(
                    "DESCRIBE requires a bound WITH SESSION value",
                    span,
                )
                .into(),
            ));
        }
    }
    let mut sql_session = SqlSessionContext {
        current_catalog: session.current_catalog().map(str::to_owned),
        current_database: session.current_database().to_owned(),
        sql_semantics: execution.sql_semantics().clone(),
        optimizer_settings: execution.optimizer_settings().clone(),
    };
    let mut property_inputs = execution.session_property_inputs().clone();
    if !query.session_properties.is_empty() {
        let context = job.compiler.property_cpu_context(
            sql_session.current_database.clone(),
            sql_session.sql_semantics.clone(),
            job.interpreter,
            control.clone(),
            capacity.scope().clone(),
            capacity.window_alias().clone(),
        );
        let prepared = cpu
            .query_session_properties(QuerySessionPropertyCpuInput {
                phase: super::super::session_property_computation::PropertyPhase::All,
                source: source.clone(),
                parameters: Some(job.parameters.clone()),
                statement: super::super::query_session_action::QueryFamily::Read(Box::new(query)),
                original: job.original,
                registry: job.registry,
                catalogs: job.session_catalogs,
                context,
            })
            .await
            .map_err(|failure| {
                *health = Some(failure);
                internal_error("Description session CPU has no proven exit")
            })??;
        let super::super::query_session_action::QueryFamily::Read(body) = prepared.statement else {
            return Err(internal_error(
                "Description session CPU changed the query family",
            ));
        };
        query = *body;
        tokio::select! {
            biased;
            reason = job.input.cancellation.cancelled() => {
                return Err(novarocks_query::session_outcome::cancellation_error(reason));
            }
            check = prepared.state.property_inputs().check_query_properties(&job.access, query.session_properties.iter()) => check?,
        }
        let (catalog, database, _, optimizer, settings, properties) =
            prepared.state.into_query_attempt_inputs();
        sql_session = SqlSessionContext {
            current_catalog: catalog,
            current_database: database,
            optimizer_settings: optimizer,
            sql_semantics: match sql_session.sql_semantics.statement_time() {
                Some(time) => settings.with_statement_time(time),
                None => settings,
            },
        };
        property_inputs = Arc::new(properties);
    }
    let bindings = Arc::new(
        crate::catalog_application::query_bindings::QueryTableBindingStore::try_new()
            .map_err(internal_error)?,
    );
    let candidates = novarocks_sql::compiler::quoted_metadata_catalogs(
        &query,
        sql_session.current_catalog.as_deref(),
        &sql_session.current_database,
        &control,
    )
    .map_err(sql_error)?;
    let qualifications = job
        .compiler
        .describe_catalog_qualifications(&bindings, &candidates)
        .map_err(sql_error)?;
    let mut preparation = SqlCapturedCatalogPreparation::try_new_description(
        query,
        &job.parameters,
        &sql_session,
        control.clone(),
        qualifications,
    )
    .map_err(sql_error)?;
    if sql_session
        .sql_semantics
        .has_default_computation_semantics()
    {
        preparation = preparation.allow_fresh_mv_storage();
    }
    let mut preparation = capture_catalog_facts(
        catalog,
        job.compiler.completion_fact_owners(),
        StatementFactScope::governed_read_io(
            execution.view_owners(),
            Arc::clone(&bindings),
            connector.clone(),
            sql_session.current_catalog.as_deref(),
            capacity.scope(),
            capacity.clone(),
        )
        .map_err(statement_work_error)?
        .with_statement_time(sql_session.sql_semantics.statement_time())
        .with_snapshot_planning_owned(control.clone(), execution.cancellation().clone())
        .with_query_local_overlays(overlays),
        novarocks_query::preparation::request::connector_session(&connector)
            .map_err(internal_error)?,
        property_inputs,
        preparation,
    )
    .await
    .map_err(internal_error)?
    .map_err(sql_error)?;
    if preparation.has_table_changes() {
        use crate::query_execution::completion_facts::{
            TableChangesPreparationInput, TableChangesPreparationTarget as Target,
        };
        let (target, needs) = cpu
            .prepare_table_changes(TableChangesPreparationInput {
                target: Target::Description {
                    catalog: preparation,
                    parameters: Arc::clone(&job.parameters),
                },
                functions: job.compiler.description_functions(),
                sealed_functions: job.compiler.sealed_functions(),
                policy: job.compiler.constant_policy(),
            })
            .await
            .map_err(|failure| {
                *health = Some(failure);
                internal_error("Description table_changes preparation has no proven exit")
            })?
            .map_err(sql_error)?;
        let Target::Description {
            catalog: prepared, ..
        } = target
        else {
            unreachable!("table_changes returned the same Description state");
        };
        preparation = prepared;
        let facts = catalog
            .resolve_table_changes(needs.clone())
            .await
            .map_err(sql_error)?;
        preparation
            .continue_table_changes(&needs, facts)
            .map_err(sql_error)?;
    }
    bindings.seal_catalog_observations().await;
    let family = session
        .presentation()
        .copied()
        .ok_or_else(|| internal_error("Description requires client presentation"))?;
    let producer = LocalResultProducer::try_new_with_error(
        capacity.scope(),
        capacity.window_alias().clone(),
        family,
    )?;
    let (result, relations) = cpu
        .describe_prepared(DescriptionCpuInput {
            source: job.source.clone(),
            kind: job.description.kind,
            parameters: job.parameters,
            preparation,
            session: sql_session,
            functions: job.compiler.description_functions(),
            policy: job.compiler.constant_policy(),
            write,
            family,
            producer,
        })
        .await
        .map_err(|failure| {
            *health = Some(failure);
            internal_error("Description CPU has no proven exit")
        })??;
    catalog
        .check_relation_access(&relations)
        .await
        .map_err(sql_error)?;
    Ok(result)
}

fn connector_error(cause: novarocks_connector_types::ConnectorError) -> QueryServiceError {
    QueryServiceError::from_failure_cause(novarocks_failure_types::SharedFailureCause::new(cause))
}

pub(crate) struct DescriptionCpuInput {
    source: TrinoStatementSource,
    kind: TrinoDescriptionKind,
    parameters: Arc<SqlPreparedParameters>,
    preparation: SqlCapturedCatalogPreparation,
    session: SqlSessionContext,
    functions: Arc<dyn SqlFunctionCatalog>,
    policy: ConstantValidation,
    write: Option<DescriptionWrite>,
    family: ClientPresentationFamily,
    producer: LocalResultProducer,
}

struct DescriptionWrite {
    assignments: Option<Arc<SqlWriteAssignments>>,
    ctas_target: Option<crate::query::ctas_action::trino::CtasDescriptionTarget>,
    result_field: ResultField,
}

pub(crate) type DescriptionCpuResult =
    Result<(OwnedLocalResult, Vec<novarocks_sql::compiler::AccessRecord>), QueryServiceError>;

impl DescriptionCpuInput {
    pub(crate) fn run(self) -> DescriptionCpuResult {
        let mut write = self.write;
        let ctas = write.as_mut().and_then(|write| write.ctas_target.take());
        let described = match ctas.as_ref() {
            Some(_) => self.preparation.describe_ctas_source(
                &self.parameters,
                &self.session,
                self.functions.as_ref(),
                self.policy,
            ),
            None => self.preparation.describe(
                &self.parameters,
                &self.session,
                self.functions.as_ref(),
                self.policy,
                write
                    .as_ref()
                    .and_then(|write| write.assignments.as_deref()),
                None,
            ),
        };
        let mut described = described.map_err(|error| {
            routed_execution_service_error(routed_compiler_failure(
                compiler::CoordinatorQueryCompilerError::from_compile(error),
                self.source.sql(),
            ))
        })?;
        if let Some(target) = ctas {
            target.validate_source(&described.columns)?;
        }
        let _write_result_backing = if let Some(write) = write {
            let backing = self
                .producer
                .reserve(size_of::<SqlDescribedColumn>() + write.result_field.name().len())?;
            described.columns = vec![SqlDescribedColumn {
                ordinal: 0,
                name: Some(write.result_field.name().to_owned()),
                origin: None,
                value_type: write.result_field.value_type().clone(),
                aliased: false,
            }];
            Some(backing)
        } else {
            None
        };
        let ClientPresentationFamily::TrinoJson(facts) = self.family;
        let (result, backing) = match self.kind {
            TrinoDescriptionKind::Input => {
                input_result(&self.producer, described.parameters, facts)
            }
            TrinoDescriptionKind::Output => output_result(&self.producer, described.columns, facts),
        }?;
        Ok((
            self.producer.finish_prepaid(result, backing)?,
            described.relation_access,
        ))
    }
}

fn append_type(
    producer: &LocalResultProducer,
    output: &mut DescriptionText,
    value: &FunctionValueType,
    mut facts: TrinoJsonFacts,
    kind: TrinoDescriptionKind,
) -> Result<(), QueryServiceError> {
    let _type_backing = producer.reserve(
        novarocks_sql::compiler::render_field_backing_for_declaration(value)
            .map_err(internal_error)?,
    )?;
    let field =
        novarocks_sql::compiler::render_field_for_declaration(value).map_err(internal_error)?;
    // DESCRIBE INPUT and compound DESCRIBE OUTPUT values report the logical
    // type name. Only a scalar NUMBER in DESCRIBE OUTPUT has a VARCHAR fallback.
    facts.number |= matches!(kind, TrinoDescriptionKind::Input)
        || !matches!(field.render_type, RenderType::Number);
    // DESCRIBE always includes datetime precision. Intervals still follow the client.
    facts.parametric_datetime = true;
    let bytes = trino_type::type_name_bytes(&field.render_type, facts)
        .map_err(|error| internal_error(error.to_string()))?;
    let _text_backing = producer.reserve(bytes)?;
    let text = trino_type::type_name(&field.render_type, facts)
        .map_err(|error| internal_error(error.to_string()))?;
    output.push(producer, &text)
}

type PreparedResult = (QueryResult, novarocks_query_results::ResultPayloadBytes);

fn input_result(
    producer: &LocalResultProducer,
    parameters: Vec<FunctionValueType>,
    facts: TrinoJsonFacts,
) -> Result<PreparedResult, QueryServiceError> {
    let rows = parameters.len();
    let backing = producer.reserve_result_layout(&[
        (
            "Position",
            if rows == 0 {
                Layout::new::<Int64Array>()
            } else {
                Layout::new::<Int32Array>()
            },
        ),
        ("Type", Layout::new::<StringArray>()),
    ])?;
    let mut types = DescriptionText::new(producer, rows)?;
    let mut positions = LocalResultBuffer::<i32>::new();
    positions.reserve_exact(producer, rows)?;
    for (ordinal, parameter) in parameters.iter().enumerate() {
        producer.check()?;
        let position = i32::try_from(ordinal).map_err(|_| {
            statement_work_error(
                novarocks_query::statement_error::StatementError::ArithmeticOverflow,
            )
        })?;
        positions.extend(producer, &[position])?;
        append_type(
            producer,
            &mut types,
            parameter,
            facts,
            TrinoDescriptionKind::Input,
        )?;
    }
    let (display, types) = types.finish(producer, "Type")?;
    let (position, array) = numeric_column(producer, "Position", positions)?;
    Ok((
        local_result(vec![position, display], vec![array, types]).map_err(internal_error)?,
        backing,
    ))
}

fn output_result(
    producer: &LocalResultProducer,
    columns: Vec<SqlDescribedColumn>,
    facts: TrinoJsonFacts,
) -> Result<PreparedResult, QueryServiceError> {
    const NAMES: [&str; 5] = ["Column Name", "Catalog", "Schema", "Table", "Type"];
    let rows = columns.len();
    let mut layout = [("", Layout::new::<StringArray>()); 7];
    for (slot, name) in layout.iter_mut().zip(NAMES) {
        slot.0 = name;
    }
    layout[5] = (
        "Type Size",
        if rows == 0 {
            Layout::new::<Int64Array>()
        } else {
            Layout::new::<Int32Array>()
        },
    );
    layout[6] = ("Aliased", Layout::new::<BooleanArray>());
    let backing = producer.reserve_result_layout(&layout)?;
    let mut text = [
        DescriptionText::new(producer, rows)?,
        DescriptionText::new(producer, rows)?,
        DescriptionText::new(producer, rows)?,
        DescriptionText::new(producer, rows)?,
        DescriptionText::new(producer, rows)?,
    ];
    let mut sizes = LocalResultBuffer::<i32>::new();
    sizes.reserve_exact(producer, rows)?;
    let mut aliases = LocalResultBuffer::<u8>::new();
    aliases.reserve_exact(producer, rows.div_ceil(8))?;
    for (row, field) in columns.iter().enumerate() {
        producer.check()?;
        sizes.extend(producer, &[field.trino_type_size()])?;
        if row.is_multiple_of(8) {
            aliases.extend(producer, &[0])?;
        }
        if field.aliased {
            *aliases.last_mut().expect("current alias bitmap byte") |= 1 << (row % 8);
        }
        let (catalog, schema, table) = field.origin.as_deref().map_or(("", "", ""), |origin| {
            (
                origin.catalog.as_str(),
                origin.namespace.as_str(),
                origin.table.as_str(),
            )
        });
        {
            let _name_backing = field
                .name
                .is_none()
                .then(|| producer.reserve(field.display_name_len()))
                .transpose()?;
            let name = field.display_name();
            text[0].push(producer, &name)?;
        }
        text[1].push(producer, catalog)?;
        text[2].push(producer, schema)?;
        text[3].push(producer, table)?;
        append_type(
            producer,
            &mut text[4],
            &field.value_type,
            facts,
            TrinoDescriptionKind::Output,
        )?;
    }
    let mut fields = Vec::with_capacity(7);
    let mut arrays: Vec<ArrayRef> = Vec::with_capacity(7);
    for (name, values) in NAMES.into_iter().zip(text) {
        let (field, array) = values.finish(producer, name)?;
        fields.push(field);
        arrays.push(array);
    }
    let (size_type, size) = numeric_column(producer, "Type Size", sizes)?;
    fields.push(size_type);
    arrays.push(size);
    fields.push(ResultField::new(
        "Aliased",
        FunctionValueType::new(DataType::Boolean, false),
    ));
    arrays.push(Arc::new(BooleanArray::new(
        BooleanBuffer::new(aliases.into_arrow(producer)?, 0, rows),
        None,
    )));
    Ok((
        local_result(fields, arrays).map_err(internal_error)?,
        backing,
    ))
}

struct DescriptionText {
    output: LocalUtf8Column,
    width: Option<usize>,
}
impl DescriptionText {
    fn new(producer: &LocalResultProducer, rows: usize) -> Result<Self, QueryServiceError> {
        Ok(Self {
            output: LocalUtf8Column::new(producer, rows, false)?,
            width: None,
        })
    }

    fn push(
        &mut self,
        producer: &LocalResultProducer,
        text: &str,
    ) -> Result<(), QueryServiceError> {
        self.output.push(producer, Some(text))?;
        let width = text.chars().count();
        self.width = Some(self.width.unwrap_or(0).max(width));
        Ok(())
    }

    fn finish(
        self,
        producer: &LocalResultProducer,
        name: &'static str,
    ) -> Result<(ResultField, ArrayRef), QueryServiceError> {
        let field = text_field(name, self.width).map_err(internal_error)?;
        Ok((field, Arc::new(self.output.finish(producer)?)))
    }
}

fn text_field(name: &'static str, width: Option<usize>) -> Result<ResultField, String> {
    let Some(width) = width else {
        return Ok(ResultField::new(
            name,
            FunctionValueType::new(DataType::Utf8, false),
        ));
    };
    let width = u32::try_from(width).map_err(|error| error.to_string())?;
    let character = CharacterType::new(CharacterKind::Varchar, width)
        .ok_or("Description text exceeds VARCHAR width")?;
    let storage = ValueTypeStorageLifetime::pure();
    let value = ValueTypeRef::try_new(
        ValueKind::BoundedCharacter(character),
        false,
        storage.clone(),
    )
    .map_err(|error| error.to_string())?;
    let layout = ValueLayout::try_from_normalized_arrow(DataType::Utf8, storage)
        .map_err(|error| error.to_string())?;
    let ty = FunctionValueType::try_from_value(value, layout).map_err(|error| error.to_string())?;
    Ok(ResultField::new(name, ty))
}

fn numeric_column(
    producer: &LocalResultProducer,
    name: &'static str,
    values: LocalResultBuffer<i32>,
) -> Result<(ResultField, ArrayRef), QueryServiceError> {
    if values.is_empty() {
        Ok((
            ResultField::new(name, FunctionValueType::new(DataType::Int64, false)),
            Arc::new(Int64Array::from(Vec::<i64>::new())),
        ))
    } else {
        Ok((
            ResultField::new(name, FunctionValueType::new(DataType::Int32, false)),
            Arc::new(Int32Array::new(
                ScalarBuffer::from(values.into_arrow(producer)?),
                None,
            )),
        ))
    }
}

fn local_result(columns: Vec<ResultField>, arrays: Vec<ArrayRef>) -> Result<QueryResult, String> {
    let schema = Schema::new(
        columns
            .iter()
            .map(|field| Field::new(field.name(), field.data_type().clone(), field.nullable()))
            .collect::<Vec<_>>(),
    );
    let batch =
        RecordBatch::try_new(Arc::new(schema), arrays).map_err(|error| error.to_string())?;
    Ok(QueryResult {
        columns,
        batches: vec![batch],
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::Array;
    use novarocks_query::cancellation::deadlines::StatementService;
    use novarocks_query_admission::AdmissionConfig;
    use novarocks_query_results::ResultWindowClass;

    fn with_producer<T>(run: impl FnOnce(&LocalResultProducer) -> T) -> T {
        with_local_window(|producer, _| run(producer))
    }

    fn with_local_window<T>(
        run: impl FnOnce(&LocalResultProducer, &novarocks_query_results::ResultWindowAlias) -> T,
    ) -> T {
        let host =
            StatementService::new(AdmissionConfig::default(), std::task::Waker::wake).unwrap();

        host.admission.open();
        let (root, window) = host.test_window(ResultWindowClass::Local);
        let window = window.retain_alias();
        let producer = LocalResultProducer::try_new(
            &root.statement.clone(),
            window.clone(),
            ClientPresentationFamily::TrinoJson(Default::default()),
        )
        .unwrap();
        let output = run(&producer, &window);
        root.statement.settle();

        output
    }

    #[test]
    fn describe_preserves_datetime_precision_without_parametric_client_support() {
        let timestamp = FunctionValueType::new(
            DataType::Timestamp(arrow::datatypes::TimeUnit::Microsecond, None),
            true,
        );
        let facts = TrinoJsonFacts {
            parametric_datetime: false,
            ..Default::default()
        };
        let (input, _backing) =
            with_producer(|producer| input_result(producer, vec![timestamp], facts).unwrap());
        let types = input.batches[0]
            .column(1)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert_eq!(types.value(0), "timestamp(6)");
    }

    #[test]
    fn prepared_number_description_downgrades_only_scalar_output() {
        let number = FunctionValueType::try_with_logical_type(
            DataType::LargeBinary,
            true,
            novarocks_scalar_types::ValueLogicalType::Number,
        )
        .unwrap();
        let storage = ValueTypeStorageLifetime::pure();
        let list = FunctionValueType::try_from_value(
            ValueTypeRef::try_new(
                ValueKind::List(number.value_type().clone()),
                true,
                storage.clone(),
            )
            .unwrap(),
            ValueLayout::try_new(
                &DataType::List(Arc::new(number.try_to_field("item").unwrap())),
                storage,
            )
            .unwrap(),
        )
        .unwrap();
        let types = |result: &QueryResult, column| {
            result.batches[0]
                .column(column)
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap()
                .iter()
                .map(|value| value.unwrap().to_owned())
                .collect::<Vec<_>>()
        };
        for capable in [false, true] {
            let facts = TrinoJsonFacts {
                number: capable,
                ..TrinoJsonFacts::default()
            };
            let (input, _backing) = with_producer(|producer| {
                input_result(producer, vec![number.clone(), list.clone()], facts).unwrap()
            });
            assert_eq!(types(&input, 1), ["number", "array(number)"]);
            let (output, _backing) = with_producer(|producer| {
                output_result(
                    producer,
                    [number.clone(), list.clone()]
                        .into_iter()
                        .enumerate()
                        .map(|(ordinal, value_type)| SqlDescribedColumn {
                            ordinal,
                            name: Some("v".into()),
                            origin: None,
                            value_type,
                            aliased: true,
                        })
                        .collect(),
                    facts,
                )
                .unwrap()
            });
            assert_eq!(
                types(&output, 4),
                [if capable { "number" } else { "varchar" }, "array(number)"]
            );
        }
    }

    #[test]
    fn prepared_statement_metadata_uses_final_text_and_exact_empty_shape() {
        let (empty, _backing) = with_producer(|producer| {
            input_result(producer, Vec::new(), TrinoJsonFacts::default()).unwrap()
        });
        assert_eq!(empty.columns[0].data_type(), &DataType::Int64);
        assert_eq!(empty.row_count(), 0);
        let name = "é😀";
        let (output, _backing) = with_producer(|producer| {
            output_result(
                producer,
                vec![SqlDescribedColumn {
                    ordinal: 0,
                    name: Some(name.to_owned()),
                    origin: None,
                    value_type: FunctionValueType::new(DataType::Int64, false),
                    aliased: true,
                }],
                TrinoJsonFacts::default(),
            )
            .unwrap()
        });
        assert_eq!(output.row_count(), 1);
        let render = |ordinal: usize| {
            novarocks_sql::compiler::render_field_for_declaration(
                output.columns[ordinal].value_type(),
            )
            .unwrap()
            .render_type
        };
        assert_eq!(
            render(0),
            RenderType::BoundedCharacter(CharacterType::new(CharacterKind::Varchar, 2).unwrap())
        );
        assert_eq!(
            render(1),
            RenderType::BoundedCharacter(CharacterType::new(CharacterKind::Varchar, 0).unwrap())
        );
        assert_eq!(output.columns[5].data_type(), &DataType::Int32);
    }

    #[test]
    fn describes_more_than_the_old_row_bound_in_order() {
        let (result, _backing) = with_producer(|producer| {
            let fields = (0..65_537)
                .map(|ordinal| SqlDescribedColumn {
                    ordinal,
                    name: None,
                    origin: None,
                    value_type: FunctionValueType::new(DataType::Int32, false),
                    aliased: false,
                })
                .collect();
            output_result(producer, fields, TrinoJsonFacts::default()).unwrap()
        });
        assert_eq!(result.row_count(), 65_537);
        assert_eq!(result.columns.len(), 7);
        let names = result.batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert_eq!(names.value(0), "_col0");
        assert_eq!(names.value(65_536), "_col65536");
        assert_eq!(names.null_count(), 0);
    }

    #[test]
    fn description_retains_the_complete_directory_until_release() {
        with_local_window(|producer, window| {
            let column_type = FunctionValueType::new(DataType::Int32, false);
            let fields = (0..65_537)
                .map(|ordinal| SqlDescribedColumn {
                    ordinal,
                    name: None,
                    origin: None,
                    value_type: column_type.clone(),
                    aliased: false,
                })
                .collect();
            let (result, backing) =
                output_result(producer, fields, TrinoJsonFacts::default()).unwrap();
            assert_eq!(result.row_count(), 65537);
            assert!(window.retained_payload_bytes() > 32768);
            drop((result, backing));
            assert_eq!(window.retained_payload_bytes(), 0);
        });
    }
}
