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
use novarocks_sql::analyze_error::AnalyzeError;
/// Application intent is supplied by the caller, never inferred from a
/// physical plan's column count. Wire installation remains a separate cut.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum CoordinatorQueryPurpose {
    ClientRows,
}

/// Preserves SQL analyze-domain facts until the session still has the original
/// SQL source required to render a user location.
#[derive(Debug)]
pub enum CoordinatorQueryCompilerError {
    Application(crate::session_error::QueryServiceError),
    Engine(String),
    Analyze(AnalyzeError),
    Source(novarocks_failure_types::SharedFailureCause),
    Control(novarocks_scalar_types::CompileControlError),
}

impl CoordinatorQueryCompilerError {
    pub fn from_compile(error: SqlCompileError) -> Self {
        match error {
            SqlCompileError::Analyze(error) => match error.control_error() {
                Some(control) => Self::Control(control),
                None => Self::Analyze(error),
            },
            SqlCompileError::Cancelled => {
                Self::Control(novarocks_scalar_types::CompileControlError::Cancelled)
            }
            SqlCompileError::DeadlineExceeded => {
                Self::Control(novarocks_scalar_types::CompileControlError::DeadlineExceeded)
            }
            SqlCompileError::ResourceExhausted => {
                Self::Control(novarocks_scalar_types::CompileControlError::ResourceExhausted)
            }
            SqlCompileError::CompilationSource(source) => Self::from_source(source),
            error => Self::Engine(error.to_string()),
        }
    }
    pub fn from_encode(error: novarocks_plan_codec::PhysicalEncodeError) -> Self {
        match error {
            novarocks_plan_codec::PhysicalEncodeError::Control(error) => Self::Control(error),
            other => Self::Source(novarocks_failure_types::SharedFailureCause::new(other)),
        }
    }
    pub fn from_completion(error: &crate::preparation::FinalPlanCompletionError) -> Self {
        use crate::preparation::FinalPlanCompletionError as E;
        match error {
            E::Cancelled { .. } => {
                Self::Control(novarocks_scalar_types::CompileControlError::Cancelled)
            }
            E::DeadlineExceeded => {
                Self::Control(novarocks_scalar_types::CompileControlError::DeadlineExceeded)
            }
            E::ResourceExhausted => {
                Self::Control(novarocks_scalar_types::CompileControlError::ResourceExhausted)
            }
            E::Source { source } => Self::from_source(source.clone()),
            E::Analyze { error } => match error.control_error() {
                Some(control) => Self::Control(control),
                None => Self::Analyze(error.clone()),
            },
            error => Self::Engine(error.to_string()),
        }
    }

    fn from_source(source: novarocks_failure_types::SharedFailureCause) -> Self {
        Self::Source(source)
    }
}

impl From<String> for CoordinatorQueryCompilerError {
    fn from(error: String) -> Self {
        Self::Engine(error)
    }
}

use crate::preparation::attempt_access::FrozenConnectorReadAccess;
use crate::preparation::physical_encoding::PreparedStaticPlan;

use crate::blocking_io::{ConnectorBlockingIoError, ConnectorOperationJob};
use crate::preparation::package_freeze::CompiledPackageCarrier;
use crate::{
    api::StatementBackendHealthFailure,
    preparation::{
        CompletedPhysicalPlanCandidate, FinalPlanCompletionError, FinalPlanRuntimeAccess,
        OutputContract, SqlCompletionCpuPort, SqlCompletionCpuResult, SqlCompletionPureSteps,
    },
};
use async_trait::async_trait;
use novarocks_sql::compiler::{
    CatalogRelationFact, ExplainLevel, ExplainRenderBudget, SqlCompilation, SqlCompileControl,
    SqlCompileError, SqlCompileProgress, SqlCompletedPlan, SqlFactBatch,
    SqlFinalPlanCompileRequest, SqlFunctionCatalog, SqlLogicalExplainCatalog,
    SqlPlanningEnvironment, SqlPlanningProgress, SqlSessionContext, TableChangesNeed,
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
            crate::session_error::QueryServiceError::from_user_error(
                crate::sql::session_admit::client_type_unsupported_error(error.to_string()),
            ),
        ),
        novarocks_sql::compiler::ClientRenderSchemaError::Invalid(message) => {
            CoordinatorQueryCompilerError::Engine(message)
        }
    }
}

#[derive(Clone, Copy)]
pub enum ReadEncodingPurpose {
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

pub struct PreparedAsyncProfile {
    pub computation: Option<crate::logical_execution::PreparedLogicalComputation>,
    pub output: crate::preparation::profile::ProfileComputationOutput,
    pub completion: crate::completion::PreparedQueryCompletion,
}

pub struct ReadEncodingInput {
    pub statement: crate::preparation::physical_encoding::StatementEncoding,
    pub purpose: ReadEncodingPurpose,
    pub version: novarocks_physical_plan::PlanVersionId,
    pub options: Option<novarocks_execution_types::query_options::QueryOptions>,
    pub family: Option<novarocks_result_types::ClientPresentationFamily>,
    pub carrier: CompiledPackageCarrier,
    pub control: SqlCompileControl,
    #[cfg(novarocks_dev_controls)]
    pub rewrite: Option<Arc<dyn ReadRewriteInput>>,
    #[cfg(novarocks_dev_controls)]
    pub statement_observation:
        Option<Arc<novarocks_dev_controls::target_binding::StatementWorkNomination>>,
}
#[cfg(novarocks_dev_controls)]
#[async_trait]
pub trait ReadRewriteInput: Send + Sync {
    async fn after_verified_candidate(&self) -> Result<(), String>;
    fn selected(&self, selected: bool) -> Result<(), String>;
}
pub enum CompletedReadCpuInput {
    Encoding(Box<ReadEncodingInput>),
    ExplainRender {
        explicit_concurrency: bool,
        budget: ExplainRenderBudget,
        control: SqlCompileControl,
    },
}
enum ReadPreparedKind {
    Read {
        description: crate::preparation::FrozenExecutionDescription,
        options: Arc<crate::preparation::contract::ResolvedQueryOptions>,
    },
    Profile {
        level: ExplainLevel,
        parts: crate::preparation::profile::PreparedProfileComputationParts,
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
pub struct LogicalFinishInput {
    pub logical: SqlLogicalExplainCatalog,
    pub table_argument_capacity: crate::admitted_query_context::QueryResultCapacityBinding,
    pub required_constants:
        Arc<crate::preparation::required_constant_eval::RequiredConstantInterpreter>,
    pub functions: Arc<dyn SqlFunctionCatalog>,
    pub sealed_functions: Arc<novarocks_functions::PureEngineFunctionCatalog>,
    pub policy: novarocks_functions::ConstantValidation,
    pub environment: SqlPlanningEnvironment,
}
type CatalogQualificationSource = Box<
    dyn FnOnce(
            &[novarocks_connector_types::CatalogName],
        ) -> Result<novarocks_sql::compiler::CatalogQualifications, SqlCompileError>
        + Send,
>;

struct LogicalCatalogInput {
    input: novarocks_sql::compiler::SqlStatementInput,
    session: SqlSessionContext,
    control: SqlCompileControl,
}
pub struct RelationArgumentsInput {
    interpreter: Arc<crate::preparation::required_constant_eval::RequiredConstantInterpreter>,
    capacity: crate::admitted_query_context::QueryResultCapacityBinding,
    needs: Vec<novarocks_sql::compiler::RelationArgumentNeed>,
}

impl RelationArgumentsInput {
    pub fn for_write(
        sealed: Arc<novarocks_functions::PureEngineFunctionCatalog>,
        policy: novarocks_functions::ConstantValidation,
        capacity: Option<crate::admitted_query_context::QueryResultCapacityBinding>,
        needs: Box<[novarocks_sql::compiler::RelationArgumentNeed]>,
    ) -> Result<Box<[novarocks_sql::compiler::RelationArgumentFact]>, SqlCompileError> {
        Self {
            interpreter: Arc::new(
                crate::preparation::required_constant_eval::RequiredConstantInterpreter::new(
                    sealed, policy,
                ),
            ),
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
    ) -> Result<Vec<novarocks_sql::compiler::RelationArgumentFact>, SqlCompileError> {
        use novarocks_sql::compiler::{RelationArgumentFact, SqlConstantEvaluationError};
        let window = self
            .capacity
            .try_window_alias()
            .map_err(crate::preparation::required_constant_eval::work_error_to_compile)?;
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
                RelationArgumentFact::from_evaluated(&need, value)
            })
            .collect()
    }
}

struct TableChangesArgumentsInput {
    interpreter: Arc<crate::preparation::required_constant_eval::RequiredConstantInterpreter>,
    capacity: crate::admitted_query_context::QueryResultCapacityBinding,
    need: novarocks_sql::compiler::TableChangesNeed,
}

#[allow(
    clippy::large_enum_variant,
    reason = "the preparation input and result already own their boxed payloads"
)]
pub enum TableChangesPreparationTarget {
    Explain(SqlLogicalExplainCatalog),
    Description {
        catalog: novarocks_sql::compiler::SqlCapturedCatalogPreparation,
        parameters: Arc<novarocks_sql::compiler::SqlPreparedParameters>,
    },
}

pub struct TableChangesPreparationInput {
    pub target: TableChangesPreparationTarget,
    pub functions: Arc<dyn SqlFunctionCatalog>,
    pub sealed_functions: Arc<novarocks_functions::PureEngineFunctionCatalog>,
    pub policy: novarocks_functions::ConstantValidation,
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
            .map_err(crate::preparation::required_constant_eval::work_error_to_compile)?;
        let scope = self.capacity.scope();
        evaluate_change_selectors(&self.interpreter, scope, &window, &self.need)
    }
}

pub fn evaluate_change_selectors(
    interpreter: &crate::preparation::required_constant_eval::RequiredConstantInterpreter,
    scope: &crate::cancellation::deadlines::StatementContext,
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
    let [schema, table, start, end] = need.arguments() else {
        return Err(SqlCompileError::InvalidRequest(
            "Expected table_changes selectors".into(),
        ));
    };
    need.selectors([
        evaluate(schema)?,
        evaluate(table)?,
        evaluate(start)?,
        evaluate(end)?,
    ])
}

// The statement holds the typed result even if its async receiver disappears.
type Evaluation = Box<dyn FnOnce() -> Arc<dyn Send + Sync> + Send>;
enum PlanningCpuInput {
    Evaluate(Evaluation),
    RelationArguments(Box<RelationArgumentsInput>),
    TableChangesArguments(Box<TableChangesArgumentsInput>),
    TableChangesPreparation(Box<TableChangesPreparationInput>),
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
        summary: novarocks_sql::compiler::SqlEstimateInput,
    },
}

enum PlanningCpuOutput {
    Evaluated(Arc<dyn Send + Sync>),
    RelationArguments(Result<Vec<novarocks_sql::compiler::RelationArgumentFact>, SqlCompileError>),
    TableChangesArguments(Result<novarocks_sql::compiler::TableChangesSelectors, SqlCompileError>),
    TableChangesPreparation(Box<Result<TableChangesPreparation, SqlCompileError>>),
    SystemTableBatch(Result<(), crate::system_tables::SystemTableError>),
    SystemTableSnapshot(
        Result<crate::system_tables::SystemTableSnapshot, crate::system_tables::SystemTableError>,
    ),
    Progress(Result<SqlCompileProgress, FinalPlanCompletionError>),
    Planning(Result<SqlPlanningProgress, FinalPlanCompletionError>),
    Candidate(Result<CompletedPhysicalPlanCandidate, FinalPlanCompletionError>),
    Encoded(Box<Result<ReadEncodedParts, CoordinatorQueryCompilerError>>),
    Rendered(Result<Vec<String>, FinalPlanCompletionError>),
    LogicalCatalog(Box<Result<SqlLogicalExplainCatalog, SqlCompileError>>),
    LogicalBound(Box<Result<novarocks_sql::compiler::SqlBoundQuery, SqlCompileError>>),
    LogicalLines(Result<Vec<String>, SqlCompileError>),
    LogicalEstimates(Result<novarocks_sql::compiler::SqlOutputEstimates, SqlCompileError>),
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
            crate::preparation::attempt_access::FrozenReadCapability,
        >,
    >,
    started: bool,
    ready_read: Option<crate::completion::PreparedQueryOperation>,
    template: Option<crate::preparation::artifact::PreparedDistributedAttemptTemplate>,
    profile_parts: Option<crate::preparation::profile::PreparedProfileComputationParts>,
    profile_received: Option<(
        crate::logical_execution::PreparedLogicalComputation,
        crate::preparation::profile::ProfileComputationOutput,
    )>,
    ready_profile: Option<Box<PreparedAsyncProfile>>,
}
struct PlanningCpuOriginal {
    /// The statement that pays for turns run in its planning segments.
    statement: Option<crate::cancellation::QueryCancellationView>,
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
        let _cpu = self
            .statement
            .as_ref()
            .and_then(|statement| statement.charge_planning_cpu());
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
            PlanningCpuInput::Evaluate(run) => PlanningCpuOutput::Evaluated(run()),
            PlanningCpuInput::RelationArguments(input) => {
                PlanningCpuOutput::RelationArguments(input.evaluate())
            }
            PlanningCpuInput::TableChangesArguments(input) => {
                PlanningCpuOutput::TableChangesArguments(input.evaluate())
            }
            PlanningCpuInput::TableChangesPreparation(input) => {
                PlanningCpuOutput::TableChangesPreparation(Box::new(input.prepare()))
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
                        .and_then(|candidates| source(&candidates))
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
            } => PlanningCpuOutput::Planning(SqlCompletionPureSteps::finish(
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
                explicit_concurrency,
                budget,
                control,
            }) => PlanningCpuOutput::Rendered(
                body.candidate
                    .as_ref()
                    .expect("original explain candidate")
                    .render_explain_lines(explicit_concurrency, budget, &control),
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
                        .and_then(|candidates| source(&candidates)),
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
                        RelationArgumentsInput {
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
                crate::preparation::physical_encoding::split_frozen_reads(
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
            crate::api::QueryExecutionKind::Read,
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
        let encoded = crate::preparation::physical_encoding::encode_completed_plan_borrowed(
            candidate,
            access,
            &input.carrier,
            &input.control,
            &input.statement,
        )
        .map_err(CoordinatorQueryCompilerError::from_encode)?;
        let prepared = encoded
            .prepare_access(access)
            .map_err(CoordinatorQueryCompilerError::from_encode)?;
        #[cfg(novarocks_dev_controls)]
        if let Some(observation) = &input.statement_observation {
            crate::preparation::physical_encoding::observe_frozen_limits(
                prepared.candidate().plan(),
                &observation.statement_run_token,
            );
        }
        let description = crate::preparation::FrozenExecutionDescription::for_completed_plan(
            crate::api::QueryExecutionKind::Read,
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
            crate::preparation::FrozenCostEstimate::unknown(
                crate::preparation::FrozenEstimateUnknownReason::NotProjected,
            ),
            crate::preparation::ExecutionResourceRequirements::unknown(
                crate::preparation::FrozenEstimateUnknownReason::NotProjected,
            ),
        )
        .map_err(CoordinatorQueryCompilerError::Engine)?;
        #[cfg(novarocks_dev_controls)]
        if let Some(rewrite) = &input.rewrite {
            rewrite
                .selected(selected_mv_rewrite)
                .map_err(CoordinatorQueryCompilerError::Engine)?;
        }
        let options = Arc::new(
            crate::preparation::contract::ResolvedQueryOptions::from_upstream(input.options),
        );
        let kind = match input.purpose {
            ReadEncodingPurpose::Read(_) => ReadPreparedKind::Read {
                description,
                options,
            },
            ReadEncodingPurpose::Profile(planning_started_at) => {
                let parts = crate::preparation::profile::prepare_profile_computation_parts(
                    description,
                    novarocks_coordination::PlanSeal::Version(input.version),
                    options,
                )
                .map_err(|error| CoordinatorQueryCompilerError::Engine(error.to_string()))?;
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

impl From<PlanningSubmissionFailure> for crate::session_error::QueryServiceError {
    fn from(error: PlanningSubmissionFailure) -> Self {
        Self::from_failure_cause(error.0)
    }
}

impl From<PlanningSubmissionFailure> for crate::system_tables::SystemTableError {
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
pub struct CoordinatorPlanningCpuSource {
    executor: crate::cpu::DispatchExecutor,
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
    /// For computation outside statement planning, such as property values.
    pub fn new(executor: crate::cpu::DispatchExecutor) -> Arc<Self> {
        Self::build(executor, None)
    }

    /// Its turns charge the statement while one of its planning segments is open.
    pub fn for_statement(
        executor: crate::cpu::DispatchExecutor,
        statement: &crate::cancellation::QueryCancellationView,
    ) -> Arc<Self> {
        Self::build(executor, Some(statement.clone()))
    }

    fn build(
        executor: crate::cpu::DispatchExecutor,
        statement: Option<crate::cancellation::QueryCancellationView>,
    ) -> Arc<Self> {
        Arc::new(Self {
            executor,
            original: Arc::new(PlanningCpuOriginal {
                statement,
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
    pub fn local_health_failure(&self) -> Option<StatementBackendHealthFailure> {
        self.driver
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .as_ref()
            .and_then(|s| s.health.clone())
    }
    pub fn install_catalog_qualification_source(
        &self,
        source: impl FnOnce(
            &[novarocks_connector_types::CatalogName],
        )
            -> Result<novarocks_sql::compiler::CatalogQualifications, SqlCompileError>
        + Send
        + 'static,
    ) {
        let mut loan = self.original.loan();
        let body = loan.body.as_mut().expect("original planning body");
        assert!(
            body.input.is_none() && body.catalog_qualification_source.is_none(),
            "catalog observation belongs to one original compiler start",
        );
        body.catalog_qualification_source = Some(Box::new(source));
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
    pub fn install_completed_in(
        &self,
        source: &mut Option<
            Result<
                crate::preparation::CompletedPlanWithAccess<FrozenConnectorReadAccess>,
                crate::preparation::FinalPlanCompletionFailure<FrozenConnectorReadAccess>,
            >,
        >,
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
    pub fn poll_quiescent(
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
    pub async fn evaluate<T: Send + 'static>(
        &self,
        work: impl FnOnce() -> Result<T, crate::session_error::QueryServiceError> + Send + 'static,
    ) -> Result<Result<T, crate::session_error::QueryServiceError>, StatementBackendHealthFailure>
    {
        self.evaluate_with(
            work,
            crate::session_error::QueryServiceError::from_failure_cause,
        )
        .await
    }

    /// Submit one typed computation. The original body retains its result until
    /// delivery or close, including when the borrowing future is cancelled.
    pub async fn evaluate_with<T: Send + 'static, E: Send + 'static>(
        &self,
        work: impl FnOnce() -> Result<T, E> + Send + 'static,
        refusal: fn(novarocks_failure_types::SharedFailureCause) -> E,
    ) -> Result<Result<T, E>, StatementBackendHealthFailure> {
        let slot = Arc::new(Mutex::new(None));
        let receiver = Arc::clone(&slot);
        self.install(PlanningCpuInput::Evaluate(Box::new(move || {
            let result = work();
            *slot.lock().unwrap_or_else(|p| p.into_inner()) = Some(result);
            slot
        })));
        let result = self
            .receive::<_, PlanningSubmissionFailure>(|output| match output {
                PlanningCpuOutput::Evaluated(retained) => {
                    drop(retained);
                    Ok(receiver
                        .lock()
                        .unwrap_or_else(|p| p.into_inner())
                        .take()
                        .expect("completed planning turn"))
                }
                _ => panic!("planning computation returned another phase"),
            })
            .await?;
        Ok(result.unwrap_or_else(|failure| Err(refusal(failure.0))))
    }
    pub async fn prepare_read_in(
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
                let template =
                    crate::preparation::artifact::PreparedDistributedAttemptTemplate::from_encoding(
                        encoded,
                        parts.version,
                    );
                body.ready_read = Some(crate::completion::PreparedQueryOperation::LogicalRead(
                    crate::completion::PreparedLogicalRead::new(description, template, options),
                ));
                Ok(())
            }
        };
        drop(loan);
        self.retire_received();
        Ok(result)
    }
    pub fn take_read_in(
        &self,
        destination: &mut Option<crate::completion::PreparedQueryOperation>,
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
    pub async fn prepare_profile_in(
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
                body.template = Some(
                    crate::preparation::artifact::PreparedDistributedAttemptTemplate::from_encoding(
                        encoded,
                        parts.version,
                    ),
                );
                match crate::preparation::profile::PreparedProfileComputationParts::move_in(
                    &mut body.profile_parts,
                    &mut body.template,
                    &mut body.profile_received,
                ) {
                    Err(error) => Err(CoordinatorQueryCompilerError::Engine(error.to_string())),
                    Ok(()) => {
                        let (computation, output) = body.profile_received.take().unwrap();
                        let completion =
                            crate::completion::PreparedQueryCompletion::completed_profile(
                                level,
                                plan,
                                annotations,
                                planning_started_at.elapsed(),
                                std::time::Instant::now(),
                                control,
                            );
                        body.ready_profile = Some(Box::new(PreparedAsyncProfile {
                            computation: Some(computation),
                            output,
                            completion,
                        }));
                        Ok(())
                    }
                }
            }
        };
        drop(loan);
        self.retire_received();
        Ok(result)
    }
    pub fn take_profile_in(
        &self,
        destination: &mut Option<Box<PreparedAsyncProfile>>,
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
    pub async fn explain_render(&self) -> SqlCompletionCpuResult<Vec<String>> {
        // The original candidate/access remain in this Source through its close.
        self.receive(|output| match output {
            PlanningCpuOutput::Rendered(result) => result,
            _ => panic!("original explain returned another phase"),
        })
        .await
    }
    #[cfg(any(test, feature = "test-support"))]
    pub fn system_snapshot_field_for_test(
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
    pub fn begin_system_snapshot(
        &self,
        declaration: Arc<novarocks_sql::system_table::SystemTableDeclaration>,
        required_columns: &[usize],
        capacity: &crate::admitted_query_context::QueryResultCapacityBinding,
        control: SqlCompileControl,
    ) -> Result<Result<(), crate::system_tables::SystemTableError>, StatementBackendHealthFailure>
    {
        let mut driver_loan = self.driver_loan();
        let driver = driver_loan.body.as_mut().expect("original planning driver");
        if let Some(health) = &driver.health {
            return Err(health.clone());
        }
        if driver.closing || driver.job.is_some() {
            return Ok(Err(crate::system_tables::control_error(
                novarocks_scalar_types::CompileControlError::Source(
                    novarocks_failure_types::SharedFailureCause::new(
                        crate::statement_error::StatementError::Conflict,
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
            return Ok(Err(crate::system_tables::SystemTableError::Internal(
                "original planning snapshot destination is occupied".into(),
            )));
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
    pub fn stage_system_row(
        &self,
        values: &[crate::system_tables::SystemValueRef<'_>],
    ) -> Result<
        Result<crate::system_tables::RowStage, crate::system_tables::SystemTableError>,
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
                        crate::statement_error::StatementError::Conflict,
                    ),
                ),
            )));
        }
        let mut loan = self.original.loan();
        let body = loan.body.as_mut().expect("original planning body");
        let Some(staging) = body.system_snapshot.as_mut() else {
            return Ok(Err(crate::system_tables::SystemTableError::Internal(
                "original system table snapshot was not begun".into(),
            )));
        };
        Ok(staging.stage_row(values))
    }
    pub async fn relation_arguments(
        &self,
        interpreter: Arc<crate::preparation::required_constant_eval::RequiredConstantInterpreter>,
        capacity: crate::admitted_query_context::QueryResultCapacityBinding,
        needs: Vec<novarocks_sql::compiler::RelationArgumentNeed>,
    ) -> Result<
        Result<Vec<novarocks_sql::compiler::RelationArgumentFact>, SqlCompileError>,
        StatementBackendHealthFailure,
    > {
        self.install(PlanningCpuInput::RelationArguments(Box::new(
            RelationArgumentsInput {
                interpreter,
                capacity,
                needs,
            },
        )));
        self.receive(|output| match output {
            PlanningCpuOutput::RelationArguments(result) => result,
            _ => panic!("relation arguments returned another CPU phase"),
        })
        .await
    }

    pub async fn table_query_text(
        &self,
        interpreter: Arc<crate::preparation::required_constant_eval::RequiredConstantInterpreter>,
        capacity: crate::admitted_query_context::QueryResultCapacityBinding,
        need: TableChangesNeed,
    ) -> Result<Result<String, SqlCompileError>, StatementBackendHealthFailure> {
        self.evaluate_with(
            move || {
                let window = capacity
                    .try_window_alias()
                    .map_err(crate::preparation::required_constant_eval::work_error_to_compile)?;
                use novarocks_sql::compiler::SqlConstantEvaluationError as E;
                let [arg] = need.arguments() else {
                    return Err(need.not_registered());
                };
                let value = interpreter
                    .evaluate_prepared(arg, capacity.scope(), &window)
                    .map_err(|e| match e {
                        E::Control(e) => SqlCompileError::from(e),
                        E::Constant(e) => SqlCompileError::from(e),
                        E::Source(e) | E::Outer(e) => SqlCompileError::CompilationSource(e),
                    })?;
                need.query_text(value)
            },
            SqlCompileError::CompilationSource,
        )
        .await
    }

    pub async fn table_changes_arguments(
        &self,
        interpreter: Arc<crate::preparation::required_constant_eval::RequiredConstantInterpreter>,
        capacity: crate::admitted_query_context::QueryResultCapacityBinding,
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

    pub async fn prepare_table_changes(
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

    pub async fn materialize_system_batch(
        &self,
    ) -> Result<Result<(), crate::system_tables::SystemTableError>, StatementBackendHealthFailure>
    {
        self.install(PlanningCpuInput::SystemTableBatch);
        self.receive(|output| match output {
            PlanningCpuOutput::SystemTableBatch(result) => result,
            _ => panic!("system table batch returned another CPU phase"),
        })
        .await
    }
    pub async fn finish_system_snapshot(
        &self,
    ) -> Result<
        Result<crate::system_tables::SystemTableSnapshot, crate::system_tables::SystemTableError>,
        StatementBackendHealthFailure,
    > {
        self.install(PlanningCpuInput::SystemTableFinish);
        self.receive(|output| match output {
            PlanningCpuOutput::SystemTableSnapshot(result) => result,
            _ => panic!("system table snapshot returned another CPU phase"),
        })
        .await
    }
    pub async fn logical_catalog_for_input(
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
    pub async fn logical_continue(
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
    pub async fn logical_finish(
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
    pub async fn logical_estimates(
        &self,
        bound: novarocks_sql::compiler::SqlBoundQuery,
        binding: novarocks_sql::binding::SqlTableBindingId,
        summary: novarocks_sql::compiler::SqlEstimateInput,
    ) -> Result<
        Result<novarocks_sql::compiler::SqlOutputEstimates, SqlCompileError>,
        StatementBackendHealthFailure,
    > {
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
    pub async fn logical_render(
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
    pub fn poll_closed(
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
    pub async fn close(&self) -> Result<(), StatementBackendHealthFailure> {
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
    ) -> SqlCompletionCpuResult<SqlPlanningProgress> {
        self.install(PlanningCpuInput::Finish {
            compilation,
            facts,
            control,
        });
        self.receive(|output| match output {
            PlanningCpuOutput::Planning(result) => result,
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
