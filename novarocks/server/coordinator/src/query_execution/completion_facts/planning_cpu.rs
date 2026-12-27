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

//! Concrete pure planning turns retained by the original statement Source.
use crate::query::compiler::{CoordinatorQueryCompilerError, CoordinatorQueryPurpose};
use crate::query_execution::{
    connector_read_facts::FrozenConnectorReadAccess, package_freeze::CompiledPackageCarrier,
    physical_encoding::PreparedStaticPlan,
};
use crate::task_execution::blocking_io::{ConnectorBlockingIoError, ConnectorOperationJob};
use async_trait::async_trait;
use novarocks_query::{
    api::StatementBackendHealthFailure,
    preparation::{
        CompletedPhysicalPlanCandidate, FinalPlanCompletionError, FinalPlanRuntimeAccess,
        OutputContract, SqlCompletionCpuPort, SqlCompletionCpuResult, SqlCompletionPureSteps,
    },
};
use novarocks_sql::compiler::{
    CatalogRelationFact, ExplainLevel, ExplainRenderBudget, SqlCompilation, SqlCompileControl,
    SqlCompileError, SqlCompileProgress, SqlCompletedPlan, SqlFactBatch,
    SqlFinalPlanCompileRequest, SqlFunctionCatalog, SqlLogicalExplainCatalog, SqlOutputEstimates,
    SqlPlanningEnvironment, SqlSessionContext, TableChangesNeed,
};
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicBool, Ordering},
};
use std::task::{Context, Poll};

fn client_render_schema_error(
    error: novarocks_sql::compiler::ClientRenderSchemaError,
) -> CoordinatorQueryCompilerError {
    match error {
        error @ novarocks_sql::compiler::ClientRenderSchemaError::UnsupportedJsonPath { .. }
        | error @ novarocks_sql::compiler::ClientRenderSchemaError::UnsupportedClientType {
            ..
        } => CoordinatorQueryCompilerError::Application(
            novarocks_query::session_error::QueryServiceError::from_user_error(
                novarocks_query::sql::session_admit::client_type_unsupported_error(
                    error.to_string(),
                ),
            ),
        ),
        novarocks_sql::compiler::ClientRenderSchemaError::Invalid(message) => {
            CoordinatorQueryCompilerError::Engine(message)
        }
    }
}

#[derive(Clone, Copy)]
pub(crate) enum ReadEncodingPurpose {
    Read(CoordinatorQueryPurpose),
    Profile(std::time::Instant),
}
fn root_output_for_read(
    purpose: ReadEncodingPurpose,
    family: Option<&novarocks_result_types::ClientPresentationFamily>,
    port: Option<&novarocks_physical_plan::ResultPort>,
) -> Result<novarocks_result_types::FrozenRootOutput, CoordinatorQueryCompilerError> {
    Ok(match purpose {
        ReadEncodingPurpose::Read(CoordinatorQueryPurpose::ClientRows) => {
            let family = family.ok_or_else(|| {
                client_render_schema_error(
                    novarocks_sql::compiler::ClientRenderSchemaError::Invalid(
                        "ClientRows requires an explicit client presentation".into(),
                    ),
                )
            })?;
            let novarocks_result_types::ClientPresentationFamily::TrinoJson(facts) = family;
            novarocks_result_types::FrozenRootOutput::ClientRows(
                novarocks_sql::compiler::client_render_schema_from_port(
                    port,
                    novarocks_sql::compiler::RenderFamilyRequest::TrinoJson(facts),
                )
                .map_err(client_render_schema_error)?,
            )
        }
        ReadEncodingPurpose::Profile(_) => novarocks_result_types::FrozenRootOutput::CountOnly,
    })
}

pub(crate) struct ReadEncodingInput {
    pub(crate) capacity: novarocks_query::admitted_query_context::QueryResultCapacityBinding,
    pub(crate) purpose: ReadEncodingPurpose,
    pub(crate) version: novarocks_physical_plan::PlanVersionId,
    pub(crate) options: Option<novarocks_rpc_codec::lifecycle::QueryOptions>,
    pub(crate) family: Option<novarocks_result_types::ClientPresentationFamily>,
    pub(crate) carrier: CompiledPackageCarrier,
    pub(crate) control: SqlCompileControl,
    #[cfg(novarocks_dev_controls)]
    pub(crate) rewrite: Option<Arc<ReadRewriteInput>>,
    #[cfg(novarocks_dev_controls)]
    pub(crate) statement_observation:
        Option<Arc<novarocks_dev_controls::target_binding::StatementWorkNomination>>,
}
#[cfg(novarocks_dev_controls)]
pub(crate) struct ReadRewriteInput {
    pub(crate) controls: Arc<crate::mv::test_controls::MvTestControls>,
    pub(crate) catalog: Option<String>,
    pub(crate) database: String,
    pub(crate) query: novarocks_sql_parser::ast::Query,
    pub(crate) target: Option<crate::mv::test_controls::MvRewriteStatementTarget>,
    pub(crate) cancellation: novarocks_query::cancellation::QueryCancellationView,
}
pub(crate) enum CompletedReadCpuInput {
    Encoding(Box<ReadEncodingInput>),
    ExplainRender {
        budget: ExplainRenderBudget,
        control: SqlCompileControl,
    },
}
enum ReadPreparedKind {
    Read {
        description: novarocks_query::preparation::FrozenExecutionDescription,
        options: Arc<crate::query_execution::contract::ResolvedQueryOptions>,
    },
    Profile {
        level: ExplainLevel,
        parts: crate::query_execution::internal_consumer::profile::PreparedProfileComputationParts,
        plan: Arc<novarocks_physical_plan::PhysicalPlan>,
        annotations: Arc<[novarocks_sql::compiler::SqlDisplayAnnotation]>,
        planning_started_at: std::time::Instant,
        control: SqlCompileControl,
    },
}
struct ReadEncodedParts {
    prepared: PreparedStaticPlan,
    version: novarocks_physical_plan::PlanVersionId,
    kind: ReadPreparedKind,
}
pub(crate) struct LogicalFinishInput {
    pub(crate) logical: SqlLogicalExplainCatalog,
    pub(crate) table_argument_capacity:
        novarocks_query::admitted_query_context::QueryResultCapacityBinding,
    pub(crate) required_constants: Arc<crate::RequiredConstantInterpreter>,
    pub(crate) functions: Arc<dyn SqlFunctionCatalog>,
    pub(crate) sealed_functions: Arc<novarocks_functions::PureEngineFunctionCatalog>,
    pub(crate) policy: novarocks_functions::ConstantValidation,
    pub(crate) environment: SqlPlanningEnvironment,
}
struct CatalogQualificationSource {
    bindings: Arc<crate::catalog_application::query_bindings::QueryTableBindingStore>,
    application: Arc<dyn novarocks_catalog::CatalogApplicationPort>,
}

impl CatalogQualificationSource {
    fn observe(
        &self,
        candidates: &[novarocks_connector_types::CatalogName],
    ) -> Result<novarocks_sql::compiler::CatalogQualifications, SqlCompileError> {
        self.bindings
            .observe_catalog_qualifications(candidates, Some(self.application.as_ref()))
    }
}

struct LogicalCatalogInput {
    input: novarocks_sql::compiler::SqlStatementInput,
    session: SqlSessionContext,
    control: SqlCompileControl,
}
pub(crate) struct TableSequenceArgumentsInput {
    interpreter: Arc<crate::RequiredConstantInterpreter>,
    capacity: novarocks_query::admitted_query_context::QueryResultCapacityBinding,
    needs: Vec<novarocks_sql::compiler::TableSequenceArgumentNeed>,
}

impl TableSequenceArgumentsInput {
    pub(crate) fn for_write(
        sealed: Arc<novarocks_functions::PureEngineFunctionCatalog>,
        policy: novarocks_functions::ConstantValidation,
        capacity: Option<novarocks_query::admitted_query_context::QueryResultCapacityBinding>,
        needs: Box<[novarocks_sql::compiler::TableSequenceArgumentNeed]>,
    ) -> Result<Box<[novarocks_sql::compiler::TableSequenceArgumentFact]>, SqlCompileError> {
        Self {
            interpreter: Arc::new(crate::RequiredConstantInterpreter::new(sealed, policy)),
            capacity: capacity.ok_or_else(|| {
                SqlCompileError::InvalidRequest(
                    "MV table function requires original statement capacity".into(),
                )
            })?,
            needs: needs.into_vec(),
        }
        .evaluate()
        .map(Vec::into_boxed_slice)
    }

    fn evaluate(
        self,
    ) -> Result<Vec<novarocks_sql::compiler::TableSequenceArgumentFact>, SqlCompileError> {
        use novarocks_sql::compiler::{SqlConstantEvaluationError, TableSequenceArgumentFact};
        let window = self
            .capacity
            .try_window_alias()
            .map_err(super::super::required_constant_eval::work_error_to_compile)?;
        let scope = self.capacity.scope();
        self.needs
            .into_iter()
            .map(|need| {
                let value = self
                    .interpreter
                    .evaluate_prepared(need.prepared(), scope, &window)
                    .map_err(|error| match error {
                        SqlConstantEvaluationError::Control(error) => SqlCompileError::from(error),
                        SqlConstantEvaluationError::Constant(error) => SqlCompileError::from(error),
                        SqlConstantEvaluationError::Source(source)
                        | SqlConstantEvaluationError::Outer(source) => {
                            SqlCompileError::CompilationSource(source)
                        }
                    })?;
                TableSequenceArgumentFact::from_evaluated(&need, value)
            })
            .collect()
    }
}

struct TableChangesArgumentsInput {
    interpreter: Arc<crate::RequiredConstantInterpreter>,
    capacity: novarocks_query::admitted_query_context::QueryResultCapacityBinding,
    need: novarocks_sql::compiler::TableChangesNeed,
}

#[allow(
    clippy::large_enum_variant,
    reason = "the preparation input and result already own their boxed payloads"
)]
pub(crate) enum TableChangesPreparationTarget {
    Explain(SqlLogicalExplainCatalog),
    Description {
        catalog: novarocks_sql::compiler::SqlCapturedCatalogPreparation,
        parameters: Arc<novarocks_sql::compiler::SqlPreparedParameters>,
    },
}

pub(crate) struct TableChangesPreparationInput {
    pub(crate) target: TableChangesPreparationTarget,
    pub(crate) functions: Arc<dyn SqlFunctionCatalog>,
    pub(crate) sealed_functions: Arc<novarocks_functions::PureEngineFunctionCatalog>,
    pub(crate) policy: novarocks_functions::ConstantValidation,
}

type TableChangesPreparation = (TableChangesPreparationTarget, Box<[TableChangesNeed]>);

impl TableChangesPreparationInput {
    fn prepare(self) -> Result<TableChangesPreparation, SqlCompileError> {
        let needs = match &self.target {
            TableChangesPreparationTarget::Explain(catalog) => {
                catalog.prepare_table_changes(self.functions, self.sealed_functions, self.policy)
            }
            TableChangesPreparationTarget::Description {
                catalog,
                parameters,
            } => catalog.prepare_description_table_changes(
                parameters,
                self.functions,
                self.sealed_functions,
                self.policy,
            ),
        }?;
        Ok((self.target, needs))
    }
}

impl TableChangesArgumentsInput {
    fn evaluate(self) -> Result<novarocks_sql::compiler::TableChangesSelectors, SqlCompileError> {
        let window = self
            .capacity
            .try_window_alias()
            .map_err(super::super::required_constant_eval::work_error_to_compile)?;
        let scope = self.capacity.scope();
        evaluate_change_selectors(&self.interpreter, scope, &window, &self.need)
    }
}

pub(crate) fn evaluate_change_selectors(
    interpreter: &crate::RequiredConstantInterpreter,
    scope: &novarocks_query::cancellation::deadlines::StatementContext,
    window: &novarocks_query_results::ResultWindowAlias,
    need: &novarocks_sql::compiler::TableChangesNeed,
) -> Result<novarocks_sql::compiler::TableChangesSelectors, SqlCompileError> {
    use novarocks_sql::compiler::SqlConstantEvaluationError;
    let evaluate = |prepared| {
        interpreter
            .evaluate_prepared(prepared, scope, window)
            .map_err(|error| match error {
                SqlConstantEvaluationError::Control(error) => SqlCompileError::from(error),
                SqlConstantEvaluationError::Constant(error) => SqlCompileError::from(error),
                SqlConstantEvaluationError::Source(source)
                | SqlConstantEvaluationError::Outer(source) => {
                    SqlCompileError::CompilationSource(source)
                }
            })
    };
    let [schema, table, start, end] = need.arguments();
    need.selectors([
        evaluate(schema)?,
        evaluate(table)?,
        evaluate(start)?,
        evaluate(end)?,
    ])
}

pub(super) type WriteEncoding = Result<
    crate::query_execution::compiler::PreparedDmlWriteAssembly,
    crate::dml::error::DmlExecutionError,
>;
pub(crate) type EncodeWrite = Box<dyn FnOnce() -> WriteEncoding + Send>;
enum PlanningCpuInput {
    EncodeWrite(EncodeWrite),
    QueryContexts(Box<crate::query::session_property_computation::QueryContextsCpuInput>),
    PreparedDescription(
        Box<crate::query::trino_statement::prepared_description::DescriptionCpuInput>,
    ),
    TableSequenceArguments(Box<TableSequenceArgumentsInput>),
    TableChangesArguments(Box<TableChangesArgumentsInput>),
    TableChangesPreparation(Box<TableChangesPreparationInput>),
    TableChangesDescription(Box<super::table_changes::TableChangesDescriptionInput>),
    SessionProperties(Box<crate::query::session_property_computation::SessionPropertyCpuInput>),
    QuerySessionProperties(
        Box<crate::query::session_property_computation::QuerySessionPropertyCpuInput>,
    ),
    AnalyzeProperties(Box<crate::query::analyze_property_computation::AnalyzePropertyCpuInput>),
    MvProperties(Box<crate::query::mv_property_action::MvPropertyCpuInput>),
    CatalogProperties(Box<crate::query::catalog_property_computation::CatalogPropertyCpuInput>),
    TrinoTableProperties(Box<crate::query::table_property_computation::TrinoTablePropertyCpuInput>),
    FinishTrinoTableLike {
        table: Box<crate::query::table_property_computation::PreparedTrinoTableLike>,
        columns: Vec<novarocks_sql::semantic::TableColumnDef>,
    },
    SchemaProperties(Box<crate::query::schema_create_action::SchemaPropertyInput>),
    CtasProperties(Box<crate::query::ctas_action::trino::TrinoCtasPropertyInput>),
    LikeColumns(Box<crate::query::table_property_computation::LikeColumnsCpuInput>),
    SystemTableBatch,
    SystemTableFinish,
    Start(Box<SqlFinalPlanCompileRequest>),
    Finish {
        compilation: SqlCompilation,
        facts: SqlFactBatch,
        control: SqlCompileControl,
    },
    Candidate {
        completed: SqlCompletedPlan,
        control: SqlCompileControl,
    },
    Completed(CompletedReadCpuInput),
    LogicalCatalog(Box<LogicalCatalogInput>),
    LogicalContinue {
        logical: Box<SqlLogicalExplainCatalog>,
        facts: Box<[CatalogRelationFact]>,
    },
    LogicalFinish(Box<LogicalFinishInput>),
    LogicalRender(Box<novarocks_sql::compiler::SqlBoundQuery>, ExplainLevel),
    LogicalEstimates {
        bound: Box<novarocks_sql::compiler::SqlBoundQuery>,
        binding: novarocks_sql::binding::SqlTableBindingId,
        summary: novarocks_connector_types::TableStatisticsSummary,
    },
}

enum PlanningCpuOutput {
    Write(Box<WriteEncoding>),
    PreparedDescription(
        Box<crate::query::trino_statement::prepared_description::DescriptionCpuResult>,
    ),
    TableSequenceArguments(
        Result<Vec<novarocks_sql::compiler::TableSequenceArgumentFact>, SqlCompileError>,
    ),
    TableChangesArguments(Result<novarocks_sql::compiler::TableChangesSelectors, SqlCompileError>),
    TableChangesDescription(
        Result<Vec<novarocks_catalog_types::schema::ColumnDef>, SqlCompileError>,
    ),
    TableChangesPreparation(Box<Result<TableChangesPreparation, SqlCompileError>>),
    AnalyzeColumns(
        Result<
            crate::statistics::application::StatisticsColumnIntent,
            novarocks_query::session_error::QueryServiceError,
        >,
    ),
    QuerySessionProperties(
        Box<
            Result<
                crate::query::session_property_computation::PreparedQuerySession,
                novarocks_query::session_error::QueryServiceError,
            >,
        >,
    ),
    TrinoTableProperties(
        Box<
            Result<
                crate::query::table_property_computation::TrinoTablePropertyOutput,
                novarocks_query::session_error::QueryServiceError,
            >,
        >,
    ),
    SchemaProperties(
        Box<
            Result<
                crate::query::table_mutation_action::PreparedTableMutationInput,
                novarocks_query::session_error::QueryServiceError,
            >,
        >,
    ),
    TableProperties(
        Box<
            Result<
                crate::query::table_mutation_action::PreparedTableMutationInput,
                novarocks_query::session_error::QueryServiceError,
            >,
        >,
    ),
    CtasProperties(
        Box<
            Result<
                crate::query_execution::dml::ctas::CtasCommand,
                novarocks_query::session_error::QueryServiceError,
            >,
        >,
    ),
    LikeColumns(
        Box<
            Result<
                Vec<novarocks_sql::semantic::TableColumnDef>,
                novarocks_query::session_error::QueryServiceError,
            >,
        >,
    ),
    CatalogProperties(
        Box<
            Result<
                novarocks_sql::semantic::command::CatalogCreateCommand,
                novarocks_query::session_error::QueryServiceError,
            >,
        >,
    ),
    MvProperties(
        Box<
            Result<
                crate::query::mv_property_action::PreparedMvProperties,
                novarocks_query::session_error::QueryServiceError,
            >,
        >,
    ),
    SessionProperties(
        Box<
            Result<
                crate::query::session_property_computation::PreparedSessionProperties,
                novarocks_query::session_error::QueryServiceError,
            >,
        >,
    ),
    SystemTableBatch(Result<(), novarocks_query::system_tables::SystemTableError>),
    SystemTableSnapshot(
        Result<
            novarocks_query::system_tables::SystemTableSnapshot,
            novarocks_query::system_tables::SystemTableError,
        >,
    ),
    Progress(Result<SqlCompileProgress, FinalPlanCompletionError>),
    Candidate(Result<CompletedPhysicalPlanCandidate, FinalPlanCompletionError>),
    Encoded(Box<Result<ReadEncodedParts, CoordinatorQueryCompilerError>>),
    Rendered(Result<Vec<String>, FinalPlanCompletionError>),
    LogicalCatalog(Box<Result<SqlLogicalExplainCatalog, SqlCompileError>>),
    LogicalBound(Box<Result<novarocks_sql::compiler::SqlBoundQuery, SqlCompileError>>),
    LogicalLines(Result<Vec<String>, SqlCompileError>),
    LogicalEstimates(Result<SqlOutputEstimates, SqlCompileError>),
}
struct PlanningCpuBody {
    system_snapshot: Option<crate::system_tables::SystemTableCpuStaging>,
    catalog_qualification_source: Option<CatalogQualificationSource>,
    input: Option<PlanningCpuInput>,
    output: Option<PlanningCpuOutput>,
    candidate: Option<CompletedPhysicalPlanCandidate>,
    access: Option<FinalPlanRuntimeAccess<FrozenConnectorReadAccess>>,
    capabilities: Option<
        std::collections::BTreeMap<
            novarocks_physical_plan::ConnectorReadOccurrenceId,
            crate::query_execution::preparation::attempt_access::FrozenReadCapability,
        >,
    >,
    started: bool,
    ready_read: Option<crate::query_execution::completion::PreparedQueryOperation>,
    template: Option<crate::query_execution::artifact::PreparedDistributedAttemptTemplate>,
    profile_parts:
        Option<crate::query_execution::internal_consumer::profile::PreparedProfileComputationParts>,
    profile_received: Option<(
        crate::query_execution::logical_execution::PreparedLogicalComputation,
        crate::query_execution::internal_consumer::profile::ProfileComputationOutput,
    )>,
    ready_profile: Option<Box<crate::query::compiler::PreparedAsyncProfile>>,
}
struct PlanningCpuOriginal {
    body: Mutex<Option<PlanningCpuBody>>,
    in_foreign: AtomicBool,
}
struct PlanningBodyLoan<'a> {
    original: &'a PlanningCpuOriginal,
    body: Option<PlanningCpuBody>,
}
impl Drop for PlanningBodyLoan<'_> {
    fn drop(&mut self) {
        let mut target = self.original.body.lock().unwrap_or_else(|p| p.into_inner());
        assert!(target.is_none(), "one original planning body loan");
        *target = self.body.take();
    }
}
impl PlanningCpuOriginal {
    fn loan(&self) -> PlanningBodyLoan<'_> {
        let body = self.body.lock().unwrap_or_else(|p| p.into_inner()).take();
        PlanningBodyLoan {
            original: self,
            body,
        }
    }
    fn run_once(&self) {
        assert!(
            !self.in_foreign.swap(true, Ordering::AcqRel),
            "unwound planning input is never retried"
        );
        let mut loan = self.loan();
        let body = loan.body.as_mut().expect("original planning CPU body");
        assert!(!body.started, "one original planning CPU turn");
        body.started = true;
        let input = body.input.take().expect("original planning input");
        let output = match input {
            PlanningCpuInput::EncodeWrite(work) => PlanningCpuOutput::Write(Box::new(work())),
            PlanningCpuInput::PreparedDescription(input) => {
                PlanningCpuOutput::PreparedDescription(Box::new(input.run()))
            }
            PlanningCpuInput::TableSequenceArguments(input) => {
                PlanningCpuOutput::TableSequenceArguments(input.evaluate())
            }
            PlanningCpuInput::TableChangesArguments(input) => {
                PlanningCpuOutput::TableChangesArguments(input.evaluate())
            }
            PlanningCpuInput::TableChangesDescription(input) => {
                PlanningCpuOutput::TableChangesDescription(input.describe())
            }
            PlanningCpuInput::TableChangesPreparation(input) => {
                PlanningCpuOutput::TableChangesPreparation(Box::new(input.prepare()))
            }
            PlanningCpuInput::AnalyzeProperties(input) => {
                PlanningCpuOutput::AnalyzeColumns(input.run())
            }
            PlanningCpuInput::QueryContexts(input) => {
                PlanningCpuOutput::QuerySessionProperties(Box::new(input.run()))
            }
            PlanningCpuInput::QuerySessionProperties(input) => {
                PlanningCpuOutput::QuerySessionProperties(Box::new(input.run()))
            }
            PlanningCpuInput::SessionProperties(input) => {
                PlanningCpuOutput::SessionProperties(Box::new(input.run()))
            }
            PlanningCpuInput::CatalogProperties(input) => {
                PlanningCpuOutput::CatalogProperties(Box::new(input.run()))
            }
            PlanningCpuInput::MvProperties(input) => {
                PlanningCpuOutput::MvProperties(Box::new(input.run()))
            }
            PlanningCpuInput::TrinoTableProperties(input) => {
                PlanningCpuOutput::TrinoTableProperties(Box::new(input.run()))
            }
            PlanningCpuInput::FinishTrinoTableLike { table, columns } => {
                PlanningCpuOutput::TableProperties(Box::new(table.finish(columns)))
            }
            PlanningCpuInput::SchemaProperties(input) => {
                PlanningCpuOutput::SchemaProperties(Box::new(input.run()))
            }
            PlanningCpuInput::CtasProperties(input) => {
                PlanningCpuOutput::CtasProperties(Box::new(input.run()))
            }
            PlanningCpuInput::LikeColumns(input) => {
                PlanningCpuOutput::LikeColumns(Box::new(input.run()))
            }
            PlanningCpuInput::SystemTableBatch => PlanningCpuOutput::SystemTableBatch(
                body.system_snapshot
                    .as_mut()
                    .expect("original system table snapshot state")
                    .flush(),
            ),
            PlanningCpuInput::SystemTableFinish => PlanningCpuOutput::SystemTableSnapshot(
                body.system_snapshot
                    .take()
                    .expect("original system table snapshot state")
                    .finish(),
            ),
            PlanningCpuInput::Start(request) => {
                let request = *request;
                let result = if let Some(source) = body.catalog_qualification_source.take() {
                    request
                        .quoted_metadata_catalogs()
                        .and_then(|candidates| source.observe(&candidates))
                        .map_err(FinalPlanCompletionError::from)
                        .and_then(|qualifications| {
                            SqlCompletionPureSteps::start(
                                request.with_catalog_qualifications(qualifications),
                            )
                        })
                } else {
                    SqlCompletionPureSteps::start(request)
                };
                PlanningCpuOutput::Progress(result)
            }
            PlanningCpuInput::Finish {
                compilation,
                facts,
                control,
            } => PlanningCpuOutput::Progress(SqlCompletionPureSteps::finish(
                compilation,
                facts,
                &control,
            )),
            PlanningCpuInput::Candidate { completed, control } => PlanningCpuOutput::Candidate(
                SqlCompletionPureSteps::completed_candidate(completed, &control),
            ),
            PlanningCpuInput::Completed(CompletedReadCpuInput::Encoding(input)) => {
                PlanningCpuOutput::Encoded(Box::new(Self::encode(body, *input)))
            }
            PlanningCpuInput::Completed(CompletedReadCpuInput::ExplainRender {
                budget,
                control,
            }) => PlanningCpuOutput::Rendered(
                body.candidate
                    .as_ref()
                    .expect("original explain candidate")
                    .render_explain_lines(budget, &control),
            ),
            PlanningCpuInput::LogicalCatalog(input) => {
                let LogicalCatalogInput {
                    input,
                    session,
                    control,
                } = *input;
                let qualifications = match body.catalog_qualification_source.take() {
                    Some(source) => input
                        .quoted_metadata_catalogs(&session, &control)
                        .and_then(|candidates| source.observe(&candidates)),
                    None => Ok(novarocks_sql::compiler::CatalogQualifications::default()),
                };
                PlanningCpuOutput::LogicalCatalog(Box::new(qualifications.and_then(
                    |qualifications| {
                        SqlLogicalExplainCatalog::try_new_for_input_with_qualifications(
                            input,
                            session,
                            control,
                            qualifications,
                        )
                    },
                )))
            }
            PlanningCpuInput::LogicalContinue { logical, facts } => {
                PlanningCpuOutput::LogicalCatalog(Box::new(logical.continue_catalog(facts)))
            }
            PlanningCpuInput::LogicalRender(bound, level) => {
                PlanningCpuOutput::LogicalLines(bound.explain(level))
            }
            PlanningCpuInput::LogicalEstimates {
                bound,
                binding,
                summary,
            } => PlanningCpuOutput::LogicalEstimates(bound.output_estimates(binding, &summary)),
            PlanningCpuInput::LogicalFinish(input) => {
                let input = *input;
                PlanningCpuOutput::LogicalBound(Box::new(input.logical.bind_with_table_arguments(
                    &[],
                    input.functions.as_ref(),
                    input.sealed_functions,
                    input.policy,
                    input.environment,
                    |needs| {
                        TableSequenceArgumentsInput {
                            interpreter: input.required_constants,
                            capacity: input.table_argument_capacity,
                            needs: needs.into_vec(),
                        }
                        .evaluate()
                        .map(Vec::into_boxed_slice)
                    },
                )))
            }
        };
        body.output = Some(output);
        if matches!(&body.output, Some(PlanningCpuOutput::Encoded(result)) if result.is_ok()) {
            // Decomposition uses only the already-unique occurrence keys. The
            // real capability map and good result are stable before the first
            // opaque column/encoding destructor, still on this CPU turn.
            let (encodings, capabilities) =
                crate::query_execution::physical_encoding::split_frozen_reads(
                    body.access
                        .take()
                        .expect("same original encoded read access"),
                );
            body.capabilities = Some(capabilities);
            drop(encodings);
        }
        drop(loan);
        self.in_foreign.store(false, Ordering::Release);
    }
    fn encode(
        body: &mut PlanningCpuBody,
        input: ReadEncodingInput,
    ) -> Result<ReadEncodedParts, CoordinatorQueryCompilerError> {
        let candidate = body.candidate.take().expect("original read candidate");
        let root_output = root_output_for_read(
            input.purpose,
            input.family.as_ref(),
            candidate.original_public_result_port(),
        )?;
        let candidate = candidate
            .freeze_root_output(root_output)
            .map_err(|error| CoordinatorQueryCompilerError::Engine(error.to_string()))?;
        let profile = matches!(input.purpose, ReadEncodingPurpose::Profile(_)).then(|| {
            let novarocks_sql::compiler::SqlDisplayIntent::Explain { level, .. } =
                candidate.display_intent()
            else {
                unreachable!("a profiled plan was compiled for EXPLAIN ANALYZE")
            };
            (
                level,
                Arc::clone(candidate.plan()),
                candidate.display_annotations().to_vec().into(),
            )
        });
        let output = OutputContract::from_completed_candidate(
            novarocks_query::api::QueryExecutionKind::Read,
            &candidate,
        )
        .map_err(CoordinatorQueryCompilerError::Engine)?;
        #[cfg(novarocks_dev_controls)]
        let selected_mv_rewrite = candidate
            .plan()
            .annotations()
            .iter()
            .any(|a| a.key.as_ref() == "sql.mv_rewrite_provenance");
        let access = body
            .access
            .as_ref()
            .expect("original read access remains outside CPU call input");
        let encoded = crate::query_execution::physical_encoding::encode_completed_plan_borrowed(
            candidate,
            access,
            &input.carrier,
            &input.control,
            &input.capacity,
        )
        .map_err(CoordinatorQueryCompilerError::from_encode)?;
        let prepared = encoded
            .prepare_access(access)
            .map_err(CoordinatorQueryCompilerError::from_encode)?;
        #[cfg(novarocks_dev_controls)]
        if let Some(observation) = &input.statement_observation {
            crate::query_execution::physical_encoding::observe_frozen_limits(
                prepared.candidate().plan(),
                &observation.statement_run_token,
            );
        }
        let description =
            novarocks_query::preparation::FrozenExecutionDescription::for_completed_plan(
                novarocks_query::api::QueryExecutionKind::Read,
                prepared.candidate().clone(),
                prepared
                    .scheduling_facts(input.version)
                    .map_err(CoordinatorQueryCompilerError::Engine)?
                    .fragments
                    .iter()
                    .flat_map(|fragment| fragment.scans.iter().map(|scan| scan.scan))
                    .collect(),
                output,
                novarocks_coordination_types::ExecutionEffect::None,
                Vec::new(),
                novarocks_query::preparation::FrozenCostEstimate::unknown(
                    novarocks_query::preparation::FrozenEstimateUnknownReason::NotProjected,
                ),
                novarocks_query::preparation::ExecutionResourceRequirements::unknown(
                    novarocks_query::preparation::FrozenEstimateUnknownReason::NotProjected,
                ),
            )
            .map_err(CoordinatorQueryCompilerError::Engine)?;
        #[cfg(novarocks_dev_controls)]
        if let Some(rewrite) = &input.rewrite {
            rewrite
                .controls
                .rewrite(
                    rewrite.catalog.as_deref(),
                    &rewrite.database,
                    &rewrite.query,
                    selected_mv_rewrite,
                    rewrite.target.as_ref(),
                    &rewrite.cancellation,
                )
                .map_err(CoordinatorQueryCompilerError::Engine)?;
        }
        let options = Arc::new(
            crate::query_execution::contract::ResolvedQueryOptions::from_upstream(input.options),
        );
        let kind = match input.purpose {
            ReadEncodingPurpose::Read(_) => ReadPreparedKind::Read {
                description,
                options,
            },
            ReadEncodingPurpose::Profile(planning_started_at) => {
                let parts = crate::query_execution::internal_consumer::profile::prepare_profile_computation_parts(
                    description, novarocks_coordination::PlanSeal::Version(input.version), options,
                ).map_err(|error| CoordinatorQueryCompilerError::Engine(error.to_string()))?;
                let (level, plan, annotations) = profile.expect("original Profile snapshot");
                ReadPreparedKind::Profile {
                    level,
                    parts,
                    plan,
                    annotations,
                    planning_started_at,
                    control: input.control,
                }
            }
        };
        Ok(ReadEncodedParts {
            prepared,
            version: input.version,
            kind,
        })
    }
}
struct PlanningSubmissionFailure(novarocks_failure_types::SharedFailureCause);

impl From<PlanningSubmissionFailure> for crate::dml::error::DmlExecutionError {
    fn from(error: PlanningSubmissionFailure) -> Self {
        Self::Compilation(error.0)
    }
}

impl From<PlanningSubmissionFailure> for SqlCompileError {
    fn from(error: PlanningSubmissionFailure) -> Self {
        Self::CompilationSource(error.0)
    }
}

impl From<PlanningSubmissionFailure> for FinalPlanCompletionError {
    fn from(error: PlanningSubmissionFailure) -> Self {
        Self::Source { source: error.0 }
    }
}

impl From<PlanningSubmissionFailure> for CoordinatorQueryCompilerError {
    fn from(error: PlanningSubmissionFailure) -> Self {
        Self::Source(error.0)
    }
}

impl From<PlanningSubmissionFailure> for novarocks_query::session_error::QueryServiceError {
    fn from(error: PlanningSubmissionFailure) -> Self {
        Self::from_failure_cause(error.0)
    }
}

impl From<PlanningSubmissionFailure> for novarocks_query::system_tables::SystemTableError {
    fn from(error: PlanningSubmissionFailure) -> Self {
        crate::system_tables::control_error(novarocks_scalar_types::CompileControlError::Source(
            error.0,
        ))
    }
}

struct PlanningCpuDriver {
    job: Option<ConnectorOperationJob<()>>,
    response: Option<Result<(), ConnectorBlockingIoError>>,
    health: Option<StatementBackendHealthFailure>,
    closing: bool,
}
pub(crate) struct CoordinatorPlanningCpuSource {
    executor: novarocks_query::cpu::DispatchExecutor,
    original: Arc<PlanningCpuOriginal>,
    driver: Mutex<Option<PlanningCpuDriver>>,
}
struct PlanningDriverLoan<'a> {
    source: &'a CoordinatorPlanningCpuSource,
    body: Option<PlanningCpuDriver>,
}
impl Drop for PlanningDriverLoan<'_> {
    fn drop(&mut self) {
        let mut target = self.source.driver.lock().unwrap_or_else(|p| p.into_inner());
        assert!(target.is_none(), "one original planning driver loan");
        *target = self.body.take();
    }
}
fn run_planning_original(original: &mut Arc<PlanningCpuOriginal>) -> Option<()> {
    original.run_once();
    Some(())
}
impl CoordinatorPlanningCpuSource {
    pub(crate) fn new(executor: novarocks_query::cpu::DispatchExecutor) -> Arc<Self> {
        Arc::new(Self {
            executor,
            original: Arc::new(PlanningCpuOriginal {
                body: Mutex::new(Some(PlanningCpuBody {
                    system_snapshot: None,
                    catalog_qualification_source: None,
                    input: None,
                    output: None,
                    candidate: None,
                    access: None,
                    capabilities: None,
                    started: false,
                    ready_read: None,
                    template: None,
                    profile_parts: None,
                    profile_received: None,
                    ready_profile: None,
                })),
                in_foreign: AtomicBool::new(false),
            }),
            driver: Mutex::new(Some(PlanningCpuDriver {
                job: None,
                response: None,
                health: None,
                closing: false,
            })),
        })
    }
    fn driver_loan(&self) -> PlanningDriverLoan<'_> {
        let body = self.driver.lock().unwrap_or_else(|p| p.into_inner()).take();
        PlanningDriverLoan { source: self, body }
    }
    pub(crate) fn local_health_failure(&self) -> Option<StatementBackendHealthFailure> {
        self.driver
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .as_ref()
            .and_then(|s| s.health.clone())
    }
    pub(crate) fn install_catalog_qualification_source(
        &self,
        bindings: Arc<crate::catalog_application::query_bindings::QueryTableBindingStore>,
        application: Option<Arc<dyn novarocks_catalog::CatalogApplicationPort>>,
    ) {
        let Some(application) = application else {
            return;
        };
        let mut loan = self.original.loan();
        let body = loan.body.as_mut().expect("original planning body");
        assert!(
            body.input.is_none() && body.catalog_qualification_source.is_none(),
            "catalog observation belongs to one original compiler start",
        );
        body.catalog_qualification_source = Some(CatalogQualificationSource {
            bindings,
            application,
        });
    }

    fn install(&self, input: PlanningCpuInput) {
        let mut driver_loan = self.driver_loan();
        let driver = driver_loan.body.as_mut().expect("original planning driver");
        assert!(
            !driver.closing && driver.health.is_none() && driver.job.is_none(),
            "preceding original turn must be received before rearm"
        );
        let mut loan = self.original.loan();
        let body = loan.body.as_mut().expect("original planning body");
        assert!(
            body.input.is_none()
                && body.output.is_none()
                && body.access.is_none()
                && body.capabilities.is_none()
                && body.candidate.is_none()
                && body.ready_read.is_none()
                && body.template.is_none()
                && body.profile_parts.is_none()
                && body.profile_received.is_none()
                && body.ready_profile.is_none(),
            "original planning receiving slots are empty"
        );
        body.input = Some(input);
        body.started = false;
        drop(loan);
        driver.job = Some(ConnectorOperationJob::prepare_planning_round(
            &self.executor,
            Arc::clone(&self.original),
            run_planning_original,
        ));
    }
    pub(super) fn install_completed_in(
        &self,
        source: &mut Option<super::connector_source::CompletionResult>,
        input: &mut Option<CompletedReadCpuInput>,
    ) -> Result<(), &'static str> {
        let mut driver_loan = self.driver_loan();
        let driver = driver_loan
            .body
            .as_mut()
            .ok_or("planning driver is borrowed")?;
        if driver.closing || driver.health.is_some() || driver.job.is_some() {
            return Err("planning receiving turn is occupied or closing");
        }
        let mut loan = self.original.loan();
        let body = loan.body.as_mut().ok_or("planning original is borrowed")?;
        if body.input.is_some()
            || body.output.is_some()
            || body.access.is_some()
            || body.capabilities.is_some()
            || body.candidate.is_some()
            || body.ready_read.is_some()
            || body.template.is_some()
            || body.profile_parts.is_some()
            || body.profile_received.is_some()
            || body.ready_profile.is_some()
            || input.is_none()
            || !matches!(source, Some(Ok(_)))
        {
            return Err("completed read source or destination is unavailable");
        }
        let Some(Ok(completed)) = source.take() else {
            unreachable!()
        };
        let (candidate, access) = completed.into_parts();
        body.candidate = Some(candidate);
        body.access = Some(access);
        body.input = Some(PlanningCpuInput::Completed(input.take().unwrap()));
        body.started = false;
        drop(loan);
        driver.job = Some(ConnectorOperationJob::prepare_planning_round(
            &self.executor,
            Arc::clone(&self.original),
            run_planning_original,
        ));
        Ok(())
    }
    pub(crate) fn poll_quiescent(
        &self,
        cx: &mut Context<'_>,
    ) -> Poll<Result<(), StatementBackendHealthFailure>> {
        let mut loan = self.driver_loan();
        let driver = loan.body.as_mut().expect("original planning driver");
        if let Some(health) = &driver.health {
            return Poll::Ready(Err(health.clone()));
        }
        if driver.response.is_some() {
            return Poll::Ready(Ok(()));
        }
        let Some(job) = driver.job.as_mut() else {
            return Poll::Ready(Ok(()));
        };
        let result = match job.poll_progress(cx) {
            Poll::Pending => return Poll::Pending,
            Poll::Ready(r) => r,
        };
        if let Err(error) = &result {
            if job.withdraw_unpublished() {
                driver.response = Some(result);
                return Poll::Ready(Ok(()));
            }
            let health = StatementBackendHealthFailure::actual_exit_unproven(
                "original planning CPU turn is unhealthy",
                error.health_cause(),
            );
            driver.health = Some(health.clone());
            driver.response = Some(result);
            return Poll::Ready(Err(health));
        }
        assert!(
            job.actual_exit_observed(),
            "planning result does not replace actual CPU exit"
        );
        driver.response = Some(result);
        Poll::Ready(Ok(()))
    }
    async fn drive(&self) -> Result<(), StatementBackendHealthFailure> {
        std::future::poll_fn(|cx| self.poll_quiescent(cx)).await
    }
    fn retire_received(&self) {
        let mut loan = self.driver_loan();
        let driver = loan.body.as_mut().expect("original planning driver");
        assert!(
            driver.health.is_none() && matches!(driver.response, Some(Ok(()))),
            "only healthy actual exit can retire a turn"
        );
        let job = driver.job.as_mut().expect("same original CPU job");
        assert!(
            matches!(job.try_take(), Some(Ok(()))),
            "same original completion acknowledgement"
        );
        let retired = driver.job.take();
        driver.response = None;
        drop(loan);
        // No foreign input/result destructor runs under the driver lock.
        drop(retired);
    }
    fn retire_submission_failure(&self) -> Option<PlanningSubmissionFailure> {
        let (job, error) = {
            let mut loan = self.driver_loan();
            let driver = loan.body.as_mut().expect("original planning driver");
            if !matches!(driver.response, Some(Err(_))) {
                return None;
            }
            assert!(
                driver.health.is_none(),
                "unproven exits remain in their original owner"
            );
            let Some(Err(error)) = driver.response.take() else {
                unreachable!()
            };
            (driver.job.take(), error)
        };
        let input = self
            .original
            .loan()
            .body
            .as_mut()
            .expect("original planning body")
            .input
            .take();
        drop(input);
        drop(job);
        Some(PlanningSubmissionFailure(
            novarocks_failure_types::SharedFailureCause::new(error),
        ))
    }

    async fn receive<T, E>(
        &self,
        unpack: impl FnOnce(PlanningCpuOutput) -> Result<T, E>,
    ) -> Result<Result<T, E>, StatementBackendHealthFailure>
    where
        E: From<PlanningSubmissionFailure>,
    {
        self.drive().await?;
        if let Some(refusal) = self.retire_submission_failure() {
            return Ok(Err(refusal.into()));
        }
        assert!(
            !self.original.in_foreign.load(Ordering::Acquire),
            "foreign planning exit is unproven"
        );
        let output = self
            .original
            .loan()
            .body
            .as_mut()
            .expect("same original body")
            .output
            .take()
            .expect("same original planning output");
        self.retire_received();
        Ok(unpack(output))
    }
    pub(super) async fn encode_write(
        &self,
        work: EncodeWrite,
    ) -> Result<WriteEncoding, StatementBackendHealthFailure> {
        self.install(PlanningCpuInput::EncodeWrite(work));
        self.receive(|output| match output {
            PlanningCpuOutput::Write(result) => *result,
            _ => panic!("write encoding returned another phase"),
        })
        .await
    }
    pub(crate) async fn prepare_read_in(
        &self,
    ) -> Result<Result<(), CoordinatorQueryCompilerError>, StatementBackendHealthFailure> {
        self.drive().await?;
        if let Some(refusal) = self.retire_submission_failure() {
            return Ok(Err(refusal.into()));
        }
        assert!(
            !self.original.in_foreign.load(Ordering::Acquire),
            "original encoding exit is unproven"
        );
        let mut loan = self.original.loan();
        let body = loan.body.as_mut().expect("original encoding body");
        let PlanningCpuOutput::Encoded(result) =
            body.output.take().expect("original encoding output")
        else {
            panic!("original encoding returned another phase")
        };
        let result = match *result {
            Err(error) => Err(error),
            Ok(parts) => {
                let ReadPreparedKind::Read {
                    description,
                    options,
                } = parts.kind
                else {
                    panic!("Read receiver has a foreign Profile phase")
                };
                let encoded = parts.prepared.bind_capabilities(
                    body.capabilities
                        .take()
                        .expect("same original access after actual CPU exit"),
                );
                let template = encoded.into_attempt_template(parts.version);
                body.ready_read = Some(
                    crate::query_execution::completion::PreparedQueryOperation::LogicalRead(
                        crate::query_execution::completion::PreparedLogicalRead::new(
                            description,
                            template,
                            options,
                        ),
                    ),
                );
                Ok(())
            }
        };
        drop(loan);
        self.retire_received();
        Ok(result)
    }
    pub(crate) fn take_read_in(
        &self,
        destination: &mut Option<crate::query_execution::completion::PreparedQueryOperation>,
    ) -> Result<(), &'static str> {
        if destination.is_some() {
            return Err("Read receiver is occupied");
        }
        let mut loan = self.original.loan();
        let body = loan.body.as_mut().ok_or("original Read body is borrowed")?;
        if body.ready_read.is_none() {
            return Err("original Read has no received output");
        }
        *destination = body.ready_read.take();
        Ok(())
    }
    pub(crate) async fn prepare_profile_in(
        &self,
    ) -> Result<Result<(), CoordinatorQueryCompilerError>, StatementBackendHealthFailure> {
        self.drive().await?;
        if let Some(refusal) = self.retire_submission_failure() {
            return Ok(Err(refusal.into()));
        }
        assert!(
            !self.original.in_foreign.load(Ordering::Acquire),
            "original Profile encoding exit is unproven"
        );
        let mut loan = self.original.loan();
        let body = loan.body.as_mut().expect("original Profile body");
        let PlanningCpuOutput::Encoded(result) =
            body.output.take().expect("original Profile static result")
        else {
            panic!("Profile returned another phase")
        };
        let result = match *result {
            Err(error) => Err(error),
            Ok(parts) => {
                let ReadPreparedKind::Profile {
                    level,
                    parts: profile_parts,
                    plan,
                    annotations,
                    planning_started_at,
                    control,
                } = parts.kind
                else {
                    panic!("Profile receiver has a foreign Read phase")
                };
                assert!(
                    body.template.is_none()
                        && body.profile_parts.is_none()
                        && body.profile_received.is_none()
                        && body.ready_profile.is_none(),
                    "original Profile receiving cells are empty"
                );
                body.profile_parts = Some(profile_parts);
                let encoded = parts.prepared.bind_capabilities(
                    body.capabilities
                        .take()
                        .expect("same original Profile access after actual CPU exit"),
                );
                body.template = Some(encoded.into_attempt_template(parts.version));
                match crate::query_execution::internal_consumer::profile::PreparedProfileComputationParts::move_in(
                    &mut body.profile_parts, &mut body.template, &mut body.profile_received,
                ) {
                    Err(error) => Err(CoordinatorQueryCompilerError::Engine(error.to_string())),
                    Ok(()) => {
                        let (computation, output) = body.profile_received.take().unwrap();
                        let completion = crate::query_execution::completion::PreparedQueryCompletion::completed_profile(level, plan, annotations, planning_started_at.elapsed(), std::time::Instant::now(), control);
                        body.ready_profile = Some(Box::new(crate::query::compiler::PreparedAsyncProfile { computation: Some(computation), output, completion }));
                        Ok(())
                    }
                }
            }
        };
        drop(loan);
        self.retire_received();
        Ok(result)
    }
    pub(crate) fn take_profile_in(
        &self,
        destination: &mut Option<Box<crate::query::compiler::PreparedAsyncProfile>>,
    ) -> Result<(), &'static str> {
        if destination.is_some() {
            return Err("Profile receiver is occupied");
        }
        let mut loan = self.original.loan();
        let body = loan
            .body
            .as_mut()
            .ok_or("original Profile body is borrowed")?;
        if body.ready_profile.is_none() {
            return Err("original Profile has no received output");
        }
        *destination = body.ready_profile.take();
        Ok(())
    }
    pub(crate) async fn explain_render(&self) -> SqlCompletionCpuResult<Vec<String>> {
        // The original candidate/access remain in this Source through its close.
        self.receive(|output| match output {
            PlanningCpuOutput::Rendered(result) => result,
            _ => panic!("original explain returned another phase"),
        })
        .await
    }
    #[cfg(test)]
    pub(crate) fn system_snapshot_field_for_test(
        &self,
    ) -> Option<std::sync::Weak<arrow::datatypes::Field>> {
        self.original
            .loan()
            .body
            .as_ref()?
            .system_snapshot
            .as_ref()?
            .first_field_for_test()
    }
    pub(crate) fn begin_system_snapshot(
        &self,
        declaration: Arc<novarocks_sql::system_table::SystemTableDeclaration>,
        required_columns: &[usize],
        capacity: &novarocks_query::admitted_query_context::QueryResultCapacityBinding,
        control: SqlCompileControl,
    ) -> Result<
        Result<(), novarocks_query::system_tables::SystemTableError>,
        StatementBackendHealthFailure,
    > {
        let mut driver_loan = self.driver_loan();
        let driver = driver_loan.body.as_mut().expect("original planning driver");
        if let Some(health) = &driver.health {
            return Err(health.clone());
        }
        if driver.closing || driver.job.is_some() {
            return Ok(Err(crate::system_tables::control_error(
                novarocks_scalar_types::CompileControlError::Source(
                    novarocks_failure_types::SharedFailureCause::new(
                        novarocks_query::statement_error::StatementError::Conflict,
                    ),
                ),
            )));
        }
        let mut loan = self.original.loan();
        let body = loan.body.as_mut().expect("original planning body");
        if body.input.is_some()
            || body.output.is_some()
            || body.system_snapshot.is_some()
            || body.candidate.is_some()
        {
            return Ok(Err(
                novarocks_query::system_tables::SystemTableError::Internal(
                    "original planning snapshot destination is occupied".into(),
                ),
            ));
        }
        let window = match capacity.try_window_alias() {
            Ok(window) => window,
            Err(error) => {
                return Ok(Err(crate::system_tables::control_error(
                    novarocks_scalar_types::CompileControlError::Source(
                        novarocks_failure_types::SharedFailureCause::new(error),
                    ),
                )));
            }
        };
        match crate::system_tables::SystemTableCpuStaging::new(
            declaration,
            required_columns,
            capacity.scope().clone(),
            window,
            control,
        ) {
            Ok(staging) => {
                body.system_snapshot = Some(staging);
                Ok(Ok(()))
            }
            Err(error) => Ok(Err(error)),
        }
    }
    pub(crate) fn stage_system_row(
        &self,
        values: &[crate::system_tables::SystemValueRef<'_>],
    ) -> Result<
        Result<crate::system_tables::RowStage, novarocks_query::system_tables::SystemTableError>,
        StatementBackendHealthFailure,
    > {
        let mut driver_loan = self.driver_loan();
        let driver = driver_loan.body.as_mut().expect("original planning driver");
        if let Some(health) = &driver.health {
            return Err(health.clone());
        }
        if driver.closing || driver.job.is_some() {
            return Ok(Err(crate::system_tables::control_error(
                novarocks_scalar_types::CompileControlError::Source(
                    novarocks_failure_types::SharedFailureCause::new(
                        novarocks_query::statement_error::StatementError::Conflict,
                    ),
                ),
            )));
        }
        let mut loan = self.original.loan();
        let body = loan.body.as_mut().expect("original planning body");
        let Some(staging) = body.system_snapshot.as_mut() else {
            return Ok(Err(
                novarocks_query::system_tables::SystemTableError::Internal(
                    "original system table snapshot was not begun".into(),
                ),
            ));
        };
        Ok(staging.stage_row(values))
    }
    pub(super) async fn table_sequence_arguments(
        &self,
        interpreter: Arc<crate::RequiredConstantInterpreter>,
        capacity: novarocks_query::admitted_query_context::QueryResultCapacityBinding,
        needs: Vec<novarocks_sql::compiler::TableSequenceArgumentNeed>,
    ) -> Result<
        Result<Vec<novarocks_sql::compiler::TableSequenceArgumentFact>, SqlCompileError>,
        StatementBackendHealthFailure,
    > {
        self.install(PlanningCpuInput::TableSequenceArguments(Box::new(
            TableSequenceArgumentsInput {
                interpreter,
                capacity,
                needs,
            },
        )));
        self.receive(|output| match output {
            PlanningCpuOutput::TableSequenceArguments(result) => result,
            _ => panic!("table sequence arguments returned another CPU phase"),
        })
        .await
    }

    pub(super) async fn table_changes_arguments(
        &self,
        interpreter: Arc<crate::RequiredConstantInterpreter>,
        capacity: novarocks_query::admitted_query_context::QueryResultCapacityBinding,
        need: novarocks_sql::compiler::TableChangesNeed,
    ) -> Result<
        Result<novarocks_sql::compiler::TableChangesSelectors, SqlCompileError>,
        StatementBackendHealthFailure,
    > {
        self.install(PlanningCpuInput::TableChangesArguments(Box::new(
            TableChangesArgumentsInput {
                interpreter,
                capacity,
                need,
            },
        )));
        self.receive(|output| match output {
            PlanningCpuOutput::TableChangesArguments(result) => result,
            _ => panic!("table_changes arguments returned another CPU phase"),
        })
        .await
    }

    pub(crate) async fn prepare_table_changes(
        &self,
        input: TableChangesPreparationInput,
    ) -> Result<
        Result<(TableChangesPreparationTarget, Box<[TableChangesNeed]>), SqlCompileError>,
        StatementBackendHealthFailure,
    > {
        self.install(PlanningCpuInput::TableChangesPreparation(Box::new(input)));
        self.receive(|output| match output {
            PlanningCpuOutput::TableChangesPreparation(result) => *result,
            _ => panic!("table_changes preparation returned another CPU phase"),
        })
        .await
    }

    pub(super) async fn table_changes_description(
        &self,
        input: super::table_changes::TableChangesDescriptionInput,
    ) -> Result<
        Result<Vec<novarocks_catalog_types::schema::ColumnDef>, SqlCompileError>,
        StatementBackendHealthFailure,
    > {
        self.install(PlanningCpuInput::TableChangesDescription(Box::new(input)));
        self.receive(|output| match output {
            PlanningCpuOutput::TableChangesDescription(result) => result,
            _ => panic!("table_changes description returned another CPU phase"),
        })
        .await
    }

    pub(crate) async fn materialize_system_batch(
        &self,
    ) -> Result<
        Result<(), novarocks_query::system_tables::SystemTableError>,
        StatementBackendHealthFailure,
    > {
        self.install(PlanningCpuInput::SystemTableBatch);
        self.receive(|output| match output {
            PlanningCpuOutput::SystemTableBatch(result) => result,
            _ => panic!("system table batch returned another CPU phase"),
        })
        .await
    }
    pub(crate) async fn finish_system_snapshot(
        &self,
    ) -> Result<
        Result<
            novarocks_query::system_tables::SystemTableSnapshot,
            novarocks_query::system_tables::SystemTableError,
        >,
        StatementBackendHealthFailure,
    > {
        self.install(PlanningCpuInput::SystemTableFinish);
        self.receive(|output| match output {
            PlanningCpuOutput::SystemTableSnapshot(result) => result,
            _ => panic!("system table snapshot returned another CPU phase"),
        })
        .await
    }
    pub(crate) async fn analyze_properties(
        &self,
        input: crate::query::analyze_property_computation::AnalyzePropertyCpuInput,
    ) -> Result<
        Result<
            crate::statistics::application::StatisticsColumnIntent,
            novarocks_query::session_error::QueryServiceError,
        >,
        StatementBackendHealthFailure,
    > {
        self.install(PlanningCpuInput::AnalyzeProperties(Box::new(input)));
        self.receive(|output| match output {
            PlanningCpuOutput::AnalyzeColumns(result) => result,
            _ => panic!("ANALYZE properties returned another CPU phase"),
        })
        .await
    }

    pub(crate) async fn catalog_properties(
        &self,
        input: crate::query::catalog_property_computation::CatalogPropertyCpuInput,
    ) -> Result<
        Result<
            novarocks_sql::semantic::command::CatalogCreateCommand,
            novarocks_query::session_error::QueryServiceError,
        >,
        StatementBackendHealthFailure,
    > {
        self.install(PlanningCpuInput::CatalogProperties(Box::new(input)));
        self.receive(|output| match output {
            PlanningCpuOutput::CatalogProperties(result) => *result,
            _ => panic!("catalog properties returned another CPU phase"),
        })
        .await
    }
    pub(crate) async fn trino_table_properties(
        &self,
        input: crate::query::table_property_computation::TrinoTablePropertyCpuInput,
    ) -> Result<
        Result<
            crate::query::table_property_computation::TrinoTablePropertyOutput,
            novarocks_query::session_error::QueryServiceError,
        >,
        StatementBackendHealthFailure,
    > {
        self.install(PlanningCpuInput::TrinoTableProperties(Box::new(input)));
        self.receive(|output| match output {
            PlanningCpuOutput::TrinoTableProperties(result) => *result,
            _ => panic!("typed table properties returned another CPU phase"),
        })
        .await
    }

    pub(crate) async fn finish_trino_table_like(
        &self,
        table: Box<crate::query::table_property_computation::PreparedTrinoTableLike>,
        columns: Vec<novarocks_sql::semantic::TableColumnDef>,
    ) -> Result<
        Result<
            crate::query::table_mutation_action::PreparedTableMutationInput,
            novarocks_query::session_error::QueryServiceError,
        >,
        StatementBackendHealthFailure,
    > {
        self.install(PlanningCpuInput::FinishTrinoTableLike { table, columns });
        self.receive(|output| match output {
            PlanningCpuOutput::TableProperties(result) => *result,
            _ => panic!("typed table LIKE returned another CPU phase"),
        })
        .await
    }

    pub(crate) async fn schema_properties(
        &self,
        input: crate::query::schema_create_action::SchemaPropertyInput,
    ) -> Result<
        Result<
            crate::query::table_mutation_action::PreparedTableMutationInput,
            novarocks_query::session_error::QueryServiceError,
        >,
        StatementBackendHealthFailure,
    > {
        self.install(PlanningCpuInput::SchemaProperties(Box::new(input)));
        self.receive(|output| match output {
            PlanningCpuOutput::SchemaProperties(result) => *result,
            _ => panic!("schema properties returned another CPU phase"),
        })
        .await
    }
    pub(crate) async fn mv_properties(
        &self,
        input: crate::query::mv_property_action::MvPropertyCpuInput,
    ) -> Result<
        Result<
            crate::query::mv_property_action::PreparedMvProperties,
            novarocks_query::session_error::QueryServiceError,
        >,
        StatementBackendHealthFailure,
    > {
        self.install(PlanningCpuInput::MvProperties(Box::new(input)));
        self.receive(|output| match output {
            PlanningCpuOutput::MvProperties(result) => *result,
            _ => panic!("MV properties returned another CPU phase"),
        })
        .await
    }
    pub(crate) async fn ctas_properties(
        &self,
        input: crate::query::ctas_action::trino::TrinoCtasPropertyInput,
    ) -> Result<
        Result<
            crate::query_execution::dml::ctas::CtasCommand,
            novarocks_query::session_error::QueryServiceError,
        >,
        StatementBackendHealthFailure,
    > {
        self.install(PlanningCpuInput::CtasProperties(Box::new(input)));
        self.receive(|output| match output {
            PlanningCpuOutput::CtasProperties(result) => *result,
            _ => panic!("CTAS properties returned another CPU phase"),
        })
        .await
    }
    pub(crate) async fn like_columns(
        &self,
        input: crate::query::table_property_computation::LikeColumnsCpuInput,
    ) -> Result<
        Result<
            Vec<novarocks_sql::semantic::TableColumnDef>,
            novarocks_query::session_error::QueryServiceError,
        >,
        StatementBackendHealthFailure,
    > {
        self.install(PlanningCpuInput::LikeColumns(Box::new(input)));
        self.receive(|output| match output {
            PlanningCpuOutput::LikeColumns(result) => *result,
            _ => panic!("LIKE columns returned another CPU phase"),
        })
        .await
    }
    pub(crate) async fn describe_prepared(
        &self,
        input: crate::query::trino_statement::prepared_description::DescriptionCpuInput,
    ) -> Result<
        crate::query::trino_statement::prepared_description::DescriptionCpuResult,
        StatementBackendHealthFailure,
    > {
        self.install(PlanningCpuInput::PreparedDescription(Box::new(input)));
        self.receive(|output| match output {
            PlanningCpuOutput::PreparedDescription(result) => *result,
            _ => panic!("Prepared description returned another CPU phase"),
        })
        .await
    }

    pub(crate) async fn query_contexts(
        &self,
        input: crate::query::session_property_computation::QueryContextsCpuInput,
    ) -> Result<
        Result<
            crate::query::session_property_computation::PreparedQuerySession,
            novarocks_query::session_error::QueryServiceError,
        >,
        StatementBackendHealthFailure,
    > {
        self.install(PlanningCpuInput::QueryContexts(Box::new(input)));
        self.receive(|output| match output {
            PlanningCpuOutput::QuerySessionProperties(result) => *result,
            _ => panic!("Prepared query contexts returned another CPU phase"),
        })
        .await
    }

    pub(crate) async fn query_session_properties(
        &self,
        input: crate::query::session_property_computation::QuerySessionPropertyCpuInput,
    ) -> Result<
        Result<
            crate::query::session_property_computation::PreparedQuerySession,
            novarocks_query::session_error::QueryServiceError,
        >,
        StatementBackendHealthFailure,
    > {
        self.install(PlanningCpuInput::QuerySessionProperties(Box::new(input)));
        self.receive(|output| match output {
            PlanningCpuOutput::QuerySessionProperties(result) => *result,
            _ => panic!("query session properties returned another CPU phase"),
        })
        .await
    }
    pub(crate) async fn session_properties(
        &self,
        input: crate::query::session_property_computation::SessionPropertyCpuInput,
    ) -> Result<
        Result<
            crate::query::session_property_computation::PreparedSessionProperties,
            novarocks_query::session_error::QueryServiceError,
        >,
        StatementBackendHealthFailure,
    > {
        self.install(PlanningCpuInput::SessionProperties(Box::new(input)));
        self.receive(|output| match output {
            PlanningCpuOutput::SessionProperties(result) => *result,
            _ => panic!("session properties returned another CPU phase"),
        })
        .await
    }
    pub(crate) async fn logical_catalog_for_input(
        &self,
        input: novarocks_sql::compiler::SqlStatementInput,
        session: SqlSessionContext,
        control: SqlCompileControl,
    ) -> Result<Result<SqlLogicalExplainCatalog, SqlCompileError>, StatementBackendHealthFailure>
    {
        self.install(PlanningCpuInput::LogicalCatalog(Box::new(
            LogicalCatalogInput {
                input,
                session,
                control,
            },
        )));
        self.receive(|output| match output {
            PlanningCpuOutput::LogicalCatalog(result) => *result,
            _ => panic!("logical catalog returned another phase"),
        })
        .await
    }
    pub(crate) async fn logical_continue(
        &self,
        logical: SqlLogicalExplainCatalog,
        facts: Box<[CatalogRelationFact]>,
    ) -> Result<Result<SqlLogicalExplainCatalog, SqlCompileError>, StatementBackendHealthFailure>
    {
        self.install(PlanningCpuInput::LogicalContinue {
            logical: Box::new(logical),
            facts,
        });
        self.receive(|output| match output {
            PlanningCpuOutput::LogicalCatalog(result) => *result,
            _ => panic!("logical continuation returned another phase"),
        })
        .await
    }
    pub(crate) async fn logical_finish(
        &self,
        input: LogicalFinishInput,
    ) -> Result<
        Result<novarocks_sql::compiler::SqlBoundQuery, SqlCompileError>,
        StatementBackendHealthFailure,
    > {
        self.install(PlanningCpuInput::LogicalFinish(Box::new(input)));
        self.receive(|output| match output {
            PlanningCpuOutput::LogicalBound(result) => *result,
            _ => panic!("logical analysis returned another phase"),
        })
        .await
    }
    pub(crate) async fn logical_estimates(
        &self,
        bound: novarocks_sql::compiler::SqlBoundQuery,
        binding: novarocks_sql::binding::SqlTableBindingId,
        summary: novarocks_connector_types::TableStatisticsSummary,
    ) -> Result<Result<SqlOutputEstimates, SqlCompileError>, StatementBackendHealthFailure> {
        self.install(PlanningCpuInput::LogicalEstimates {
            bound: Box::new(bound),
            binding,
            summary,
        });
        self.receive(|output| match output {
            PlanningCpuOutput::LogicalEstimates(result) => result,
            _ => panic!("logical estimates returned another phase"),
        })
        .await
    }
    pub(crate) async fn logical_render(
        &self,
        bound: novarocks_sql::compiler::SqlBoundQuery,
        level: ExplainLevel,
    ) -> Result<Result<Vec<String>, SqlCompileError>, StatementBackendHealthFailure> {
        self.install(PlanningCpuInput::LogicalRender(Box::new(bound), level));
        self.receive(|output| match output {
            PlanningCpuOutput::LogicalLines(result) => result,
            _ => panic!("logical finish returned another phase"),
        })
        .await
    }
    pub(crate) fn poll_closed(
        &self,
        cx: &mut Context<'_>,
    ) -> Poll<Result<(), StatementBackendHealthFailure>> {
        {
            let mut loan = self.driver_loan();
            loan.body
                .as_mut()
                .expect("original planning driver")
                .closing = true;
        }
        self.poll_quiescent(cx)
    }
    pub(crate) async fn close(&self) -> Result<(), StatementBackendHealthFailure> {
        std::future::poll_fn(|cx| self.poll_closed(cx)).await
    }
}
#[async_trait]
impl SqlCompletionCpuPort for CoordinatorPlanningCpuSource {
    async fn start(
        &self,
        request: SqlFinalPlanCompileRequest,
    ) -> SqlCompletionCpuResult<SqlCompileProgress> {
        self.install(PlanningCpuInput::Start(Box::new(
            request.require_relation_access(),
        )));
        self.receive(|output| match output {
            PlanningCpuOutput::Progress(result) => result,
            _ => panic!("planning start returned another phase"),
        })
        .await
    }
    async fn finish(
        &self,
        compilation: SqlCompilation,
        facts: SqlFactBatch,
        control: SqlCompileControl,
    ) -> SqlCompletionCpuResult<SqlCompileProgress> {
        self.install(PlanningCpuInput::Finish {
            compilation,
            facts,
            control,
        });
        self.receive(|output| match output {
            PlanningCpuOutput::Progress(result) => result,
            _ => panic!("planning finish returned another phase"),
        })
        .await
    }
    async fn completed_candidate(
        &self,
        completed: SqlCompletedPlan,
        control: SqlCompileControl,
    ) -> SqlCompletionCpuResult<CompletedPhysicalPlanCandidate> {
        self.install(PlanningCpuInput::Candidate { completed, control });
        self.receive(|output| match output {
            PlanningCpuOutput::Candidate(result) => result,
            _ => panic!("planning candidate returned another phase"),
        })
        .await
    }
}

#[cfg(test)]
mod client_render_error_tests {
    use super::*;

    fn result_port(ty: novarocks_physical_plan::ValueType) -> novarocks_physical_plan::ResultPort {
        use novarocks_physical_plan::*;
        ResultPort {
            fragment: FragmentId::new(1),
            output: OutputPort {
                node: NodeId::new(1),
                columns: vec![ValueId::new(1)].into(),
            },
            fields: vec![ResultField {
                domain: ResultValueDomain::Plain,
                name: "value".into(),
                alias: None,
                value: ValueId::new(1),
                ty,
            }]
            .into(),
        }
    }

    #[test]
    fn client_rows_require_and_preserve_the_original_explicit_presentation() {
        use novarocks_result_types::{ClientPresentationFamily, FrozenRootOutput, TrinoJsonFacts};
        let port = result_port(novarocks_physical_plan::ValueType::new(
            arrow::datatypes::DataType::Int64,
            true,
        ));
        let purpose = ReadEncodingPurpose::Read(CoordinatorQueryPurpose::ClientRows);
        let error = root_output_for_read(purpose, None, Some(&port)).unwrap_err();
        assert!(
            matches!(error, CoordinatorQueryCompilerError::Engine(message)
            if message == "ClientRows requires an explicit client presentation")
        );
        let family = ClientPresentationFamily::TrinoJson(TrinoJsonFacts {
            parametric_datetime: false,
            parametric_interval: false,
            variant: true,
            variant_binary: false,
            number: false,
        });
        let FrozenRootOutput::ClientRows(schema) =
            root_output_for_read(purpose, Some(&family), Some(&port)).unwrap()
        else {
            panic!("client rows require the original client schema");
        };
        assert_eq!(schema.family(), &family);
        let wide = result_port(
            novarocks_physical_plan::ValueType::try_with_logical_type(
                arrow::datatypes::DataType::FixedSizeBinary(16),
                true,
                novarocks_scalar_types::ValueLogicalType::LargeInt,
            )
            .unwrap(),
        );
        let error = root_output_for_read(purpose, Some(&family), Some(&wide)).unwrap_err();
        let CoordinatorQueryCompilerError::Application(error) = error else {
            panic!("unsupported client types must retain the typed application error");
        };
        assert_eq!(
            error.user_error().unwrap().code().as_str(),
            "sql.admit.client_type_unsupported"
        );
    }

    #[test]
    fn internal_count_only_does_not_require_a_client_presentation() {
        use novarocks_result_types::FrozenRootOutput;
        assert_eq!(
            root_output_for_read(
                ReadEncodingPurpose::Profile(std::time::Instant::now()),
                None,
                None
            )
            .unwrap(),
            FrozenRootOutput::CountOnly
        );
    }

    #[test]
    fn protocol_type_rejection_retains_typed_application_error() {
        let error = client_render_schema_error(
            novarocks_sql::compiler::ClientRenderSchemaError::UnsupportedClientType {
                column: "wide_result".into(),
                render_type: novarocks_result_types::RenderType::LargeInt,
            },
        );
        let CoordinatorQueryCompilerError::Application(error) = error else {
            panic!("client type rejection must remain a typed application failure");
        };
        let user = error.user_error().expect("admit descriptor");
        assert_eq!(user.code().as_str(), "sql.admit.client_type_unsupported");
        assert_eq!(user.phase(), novarocks_user_error::ErrorPhase::Admit);
        assert!(user.location().is_none());
        assert!(user.to_string().contains("wide_result"));
        assert!(user.to_string().contains("LargeInt"));
    }

    #[test]
    fn preexisting_render_errors_keep_original_engine_message() {
        let message = "client render identity or storage is unsupported or inconsistent";
        let error = client_render_schema_error(
            novarocks_sql::compiler::ClientRenderSchemaError::Invalid(message.into()),
        );
        assert!(
            matches!(error, CoordinatorQueryCompilerError::Engine(actual) if actual == message)
        );
    }
}

#[cfg(test)]
mod map64_planning_worker_tests {
    use super::*;
    use novarocks_physical_plan::{PipelineDopDomain, PlanVersionId};
    use novarocks_sql::compiler::{
        DEFAULT_COMPLETION_LIMITS, SessionOptimizerSettings, SqlCompileIntent, SqlStatementInput,
    };

    fn request() -> SqlFinalPlanCompileRequest {
        // Each installed aggregate creates one semantic Map level. The
        // backend plan obtains the complete declaration through real SQL.
        let mut sql = "SELECT 7 AS m".to_owned();
        for level in 0..63 {
            sql = format!("SELECT map_agg(1, m) AS m FROM ({sql}) q{level}");
        }
        let query = novarocks_sql_parser::parser::parse_query(&sql).unwrap();
        use crate::fixtures::functions::{Aggregate, installed};
        let sealed = installed(&[&Aggregate]);
        SqlFinalPlanCompileRequest::new(
            PlanVersionId::try_new([43; 16]).unwrap(),
            SqlStatementInput::parsed_query(Box::new(query)),
            SqlCompileIntent::Query,
            SqlSessionContext {
                sql_semantics: Default::default(),
                current_catalog: None,
                current_database: "db".into(),
                optimizer_settings: SessionOptimizerSettings {
                    disabled_rules: vec!["FoldConstant".into()],
                    enable_materialized_view_rewrite: Some(false),
                    ..Default::default()
                },
            },
            SqlPlanningEnvironment::Distributed,
            novarocks_sql::compiler::SqlFunctionCatalog::snapshot(sealed.metadata()),
            sealed,
            crate::application::test_constant_policy(),
            SqlCompileControl::unbounded(),
            PipelineDopDomain {
                min: 1,
                max: 8,
                requires_power_of_two: true,
            },
            DEFAULT_COMPLETION_LIMITS,
        )
    }

    fn verify_on_original_cpu(input: &mut Option<SqlCompileProgress>) -> Option<()> {
        assert!(
            std::thread::current()
                .name()
                .expect("named dispatcher")
                .starts_with("dispatcher-query-")
        );
        let SqlCompileProgress::Complete(completed) =
            input.take().expect("original completion moved once")
        else {
            panic!("source-free derived maps must not request catalog observations");
        };
        let result = completed.plan().result_port().unwrap();
        assert_eq!(result.fields.len(), 1);
        let value = &result.fields[0].ty;
        use arrow::datatypes::{DataType, Field};
        use novarocks_scalar_types::{
            ArrowTypeProfile, MAX_CANONICAL_ARROW_TYPE_PATH_DEPTH, MAX_VALUE_TYPE_DEPTH,
            ValueTypeError, validate_arrow_layout_structure_observed,
            visit_arrow_layout_nodes_observed,
        };

        assert_eq!(value.value_type().depth(), MAX_VALUE_TYPE_DEPTH);
        let mut physical_depth = 0;
        visit_arrow_layout_nodes_observed::<ValueTypeError>(
            value.data_type(),
            ArrowTypeProfile::Physical,
            |_, depth| {
                physical_depth = physical_depth.max(depth.physical());
                Ok(())
            },
        )
        .unwrap();
        assert_eq!(physical_depth, MAX_CANONICAL_ARROW_TYPE_PATH_DEPTH);
        let too_deep = DataType::List(Arc::new(Field::new(
            "item",
            value.data_type().clone(),
            true,
        )));
        assert!(matches!(
            validate_arrow_layout_structure_observed::<ValueTypeError>(&too_deep, |_| Ok(())),
            Err(ValueTypeError::TooDeep)
        ));
        novarocks_physical_plan::validate_plan(completed.plan()).unwrap();
        // Validation and final deep-plan destruction use the same production
        // CPU worker owner; no deep plan is returned to the Rust test thread.
        drop(completed);
        Some(())
    }

    #[tokio::test]
    async fn public_sql_derived_map64_preserves_the_original_worker_and_type_depth_limits() {
        let (mut owners, _supervisor) =
            crate::task_execution::blocking_io::tests::original_executors(
                tokio::runtime::Handle::current(),
            );
        let planning = CoordinatorPlanningCpuSource::new(owners.dispatcher());
        owners
            .dispatcher()
            .submitter()
            .fail_next_thread_spawn_for_test(std::io::Error::from_raw_os_error(35));
        let Err(FinalPlanCompletionError::Source { source: error }) =
            planning.start(request()).await.unwrap()
        else {
            panic!("thread spawn refusal belongs to the original SQL planning result");
        };
        use novarocks_failure_types::FailureProjection;
        assert_eq!(
            error.failure_fact(),
            novarocks_query::execution_error::QueryFailureReason::ExecutorThreadSpawnFailed
                .failure_fact()
        );
        assert!(planning.local_health_failure().is_none());
        // This is the real FE SqlCompletionCpuPort implementation and its
        // preserving CPU receipt, using the production 16MiB worker factory.
        let progress = planning
            .start(request())
            .await
            .expect("original planning worker health")
            .expect("public SQL completion");
        let SqlCompileProgress::Incomplete(bound) = progress else {
            panic!("logical planning must wait for the access step");
        };
        let novarocks_sql::compiler::SqlNeedBatch::RelationAccess { id, .. } = bound.needs() else {
            panic!("source-free derived maps must not request catalog observations");
        };
        let access = SqlFactBatch::RelationAccess(*id);
        let progress = planning
            .finish(bound, access, SqlCompileControl::unbounded())
            .await
            .expect("original planning worker health")
            .expect("public SQL completion");
        let mut validation = ConnectorOperationJob::prepare_planning_round(
            &owners.dispatcher(),
            Some(progress),
            verify_on_original_cpu,
        );
        let mut result = None;
        validation.finish_in(&mut result).await;
        result
            .expect("same original validation output")
            .expect("validation worker health");
        assert!(validation.actual_exit_observed());
        assert!(!validation.input_or_value_retained());
        planning.close().await.expect("original planning CPU close");
        drop(validation);
        drop(planning);
        owners.shutdown().await;
    }
}
