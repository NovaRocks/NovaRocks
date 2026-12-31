// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied. See the License for the
// specific language governing permissions and limitations
// under the License.

//! Query-application ownership of final physical-plan completion.
//!
//! SQL publishes immutable typed needs and consumes exact fact batches. This
//! module owns the asynchronous application loop around that pure protocol,
//! statement cancellation, the admitted `StatementContext`, and publication of the
//! validated immutable plan candidate. Connector handles, DTOs, task
//! placement, encoders, and runtime objects remain outside this boundary.

use std::{fmt, sync::Arc, time::Instant};

use crate::cancellation::deadlines::{CancellationView, StatementContext};
use async_trait::async_trait;
use novarocks_physical_plan::{
    ConstantReferenceError, PhysicalPlan, PlanConstructionError, validate_plan_observed,
};
use novarocks_scalar_types::{CompileCheckpoints, CompilePhase};
use novarocks_sql::compiler::{
    ExplainRenderBudget, PlanDisplayDraft, SqlAuthoredPhysicalPlan, SqlCompileError,
    SqlCompileProgress, SqlCompiler, SqlDisplayAnnotation, SqlDisplayIntent, SqlFactBatch,
    SqlFinalPlanCompileRequest, SqlNeedBatch, SqlPlanningProgress, render_completed_plan,
    render_completed_plan_tree_with_display,
};

use super::runtime_access::{
    CompletedPlanWithAccess, FinalPlanAccessError, FrozenReadAccess, ReadAccessSink,
};

/// Immutable, fully validated final plan held by query application before any
/// runtime projection is built. There is deliberately no mutable-plan or
/// unchecked-plan constructor.
#[derive(Clone, Debug)]
pub struct CompletedPhysicalPlanCandidate {
    source: CompletedPlanSource,
    display_intent: SqlDisplayIntent,
    display_annotations: Arc<[SqlDisplayAnnotation]>,
}

/// Keep SQL's original immutable source journal alongside its physical view.
/// Structural programs carry no SQL source certification.
#[derive(Clone, Debug)]
enum CompletedPlanSource {
    Sql(Arc<SqlAuthoredPhysicalPlan>),
    Program(Arc<PhysicalPlan>),
}

impl CompletedPhysicalPlanCandidate {
    fn from_completed(
        completed: novarocks_sql::compiler::SqlCompletedPlan,
        control: &novarocks_sql::compiler::SqlCompileControl,
    ) -> Result<Self, FinalPlanCompletionError> {
        let (plan, display_intent, display_annotations) = completed.into_parts();
        Self::try_new_sql(plan, display_intent, display_annotations, control)
    }

    /// Hold an application-authored structural program without a SQL source
    /// journal. SQL statement and DML results use `for_sql_program` so their
    /// complete immutable lowering source remains available to later owners.
    pub fn for_program(
        plan: PhysicalPlan,
        control: &dyn novarocks_scalar_types::PureCompileControl,
    ) -> Result<Self, FinalPlanCompletionError> {
        validate_candidate_plan(&plan, control)?;
        Ok(Self {
            source: CompletedPlanSource::Program(Arc::new(plan)),
            display_intent: SqlDisplayIntent::Execute,
            display_annotations: Arc::from([]),
        })
    }

    /// Preserve SQL's complete source owner for an internal statement or DML
    /// program, including its original aggregate logical-source journal.
    pub fn for_sql_program(
        source: SqlAuthoredPhysicalPlan,
        control: &dyn novarocks_scalar_types::PureCompileControl,
    ) -> Result<Self, FinalPlanCompletionError> {
        Self::try_new_sql(source, SqlDisplayIntent::Execute, Box::default(), control)
    }

    fn try_new_sql(
        source: SqlAuthoredPhysicalPlan,
        display_intent: SqlDisplayIntent,
        display_annotations: Box<[SqlDisplayAnnotation]>,
        control: &dyn novarocks_scalar_types::PureCompileControl,
    ) -> Result<Self, FinalPlanCompletionError> {
        // SQL's one publication validated this exact immutable plan, and only
        // `with_root_output` can replace it, which validates the new plan.
        // Publishing the candidate still observes the caller's cancellation.
        CompileCheckpoints::try_new(control, CompilePhase::Validate)
            .map_err(|error| compiler_error(SqlCompileError::from(error)))?;
        Ok(Self {
            source: CompletedPlanSource::Sql(Arc::new(source)),
            display_intent,
            display_annotations: display_annotations.into(),
        })
    }

    /// Same immutable source's publication-proved public output obligation.
    /// No caller can replace it with another plan or supplied result schema.
    pub fn original_public_result_port(&self) -> Option<&novarocks_physical_plan::ResultPort> {
        match &self.source {
            CompletedPlanSource::Sql(source) => source
                .original_public_result_declaration()
                .map(|loan| loan.original_port()),
            CompletedPlanSource::Program(plan) => plan.result_port(),
        }
    }

    /// Consume the same source before any plan aliases are published.
    pub fn freeze_root_output(
        self,
        output: novarocks_result_types::FrozenRootOutput,
    ) -> Result<Self, FinalPlanCompletionError> {
        let contract = novarocks_result_types::RootOutputContract::new(
            novarocks_result_types::RootProfileId::V1,
            output,
        );
        let source = match self.source {
            CompletedPlanSource::Sql(source) => {
                let source =
                    Arc::try_unwrap(source).map_err(|_| FinalPlanCompletionError::Compiler {
                        message: Arc::from(
                            "root purpose must be frozen before plan aliases are published",
                        ),
                    })?;
                CompletedPlanSource::Sql(Arc::new(source.with_root_output(contract).map_err(
                    |error| FinalPlanCompletionError::InvalidPlan {
                        message: Arc::from(error.to_string()),
                    },
                )?))
            }
            CompletedPlanSource::Program(plan) => {
                let plan =
                    Arc::try_unwrap(plan).map_err(|_| FinalPlanCompletionError::Compiler {
                        message: Arc::from(
                            "root purpose must be frozen before plan aliases are published",
                        ),
                    })?;
                CompletedPlanSource::Program(Arc::new(plan.with_root_output(contract).map_err(
                    |error| FinalPlanCompletionError::InvalidPlan {
                        message: Arc::from(error.to_string()),
                    },
                )?))
            }
        };
        Ok(Self {
            source,
            display_intent: self.display_intent,
            display_annotations: self.display_annotations,
        })
    }

    pub fn plan(&self) -> &Arc<PhysicalPlan> {
        match &self.source {
            CompletedPlanSource::Sql(source) => source.plan_arc(),
            CompletedPlanSource::Program(plan) => plan,
        }
    }

    /// SQL's completed display semantics are part of the same immutable
    /// artifact as the plan. A renderer may inspect them but cannot ask SQL
    /// to analyze or optimize the statement again.
    pub const fn display_intent(&self) -> SqlDisplayIntent {
        self.display_intent
    }

    pub fn display_annotations(&self) -> &[SqlDisplayAnnotation] {
        &self.display_annotations
    }

    /// A plain EXPLAIN completes its plan without running it.
    pub const fn is_executed(&self) -> bool {
        matches!(
            self.display_intent,
            SqlDisplayIntent::Execute | SqlDisplayIntent::Explain { analyze: true, .. }
        )
    }

    /// What the statement detail may show of this plan. A structural program
    /// has no description.
    pub fn display(&self) -> Option<&PlanDisplayDraft> {
        match &self.source {
            CompletedPlanSource::Sql(source) => source.display(),
            CompletedPlanSource::Program(_) => None,
        }
    }

    /// Render this plan as ordinary EXPLAIN.
    ///
    /// The plan is already complete, so rendering asks nothing of anyone: no
    /// catalog, no connector, and no task. A statement compiled to be executed
    /// has no EXPLAIN text to give, and says so rather than inventing one.
    pub fn render_explain_lines(
        &self,
        explicit_concurrency: bool,
        budget: ExplainRenderBudget,
        control: &novarocks_sql::compiler::SqlCompileControl,
    ) -> Result<Vec<String>, FinalPlanCompletionError> {
        let SqlDisplayIntent::Explain { level, analyze } = self.display_intent else {
            return Err(FinalPlanCompletionError::Compiler {
                message: Arc::from("completed plan does not carry EXPLAIN display intent"),
            });
        };
        if analyze {
            return Err(FinalPlanCompletionError::Compiler {
                message: Arc::from("EXPLAIN ANALYZE requires a profile bound to this plan version"),
            });
        }
        // What EXPLAIN answers is what the statement will do, which is the
        // operator tree. What the plan states to the backend is a different
        // question, and it has its own level.
        let lines = if matches!(level, novarocks_sql::compiler::ExplainLevel::Contract) {
            render_completed_plan(
                self.plan(),
                &self.display_annotations,
                level,
                None,
                budget,
                control,
            )
        } else {
            render_completed_plan_tree_with_display(
                self.plan(),
                explicit_concurrency,
                &self.display_annotations,
                level,
                budget,
                control,
            )
        };
        lines.map_err(compiler_error)
    }
}

fn validate_candidate_plan(
    plan: &PhysicalPlan,
    control: &dyn novarocks_scalar_types::PureCompileControl,
) -> Result<(), FinalPlanCompletionError> {
    validate_plan_observed(plan, control).map_err(|error| match error {
        PlanConstructionError::Constants(ConstantReferenceError::Control(error)) => {
            compiler_error(SqlCompileError::from(error))
        }
        error => FinalPlanCompletionError::InvalidPlan {
            message: Arc::from(error.to_string()),
        },
    })
}

/// Role composition supplies the application-owned adapter that resolves the
/// current exact SQL need batch. A fact source cannot retain compiler state,
/// mint a plan, or substitute a different need batch.
///
/// Answering a need can require freezing a connector read, which yields a
/// runtime capability that must not travel with the facts. The sink is where
/// such a capability goes the instant it is taken, so the driver accounts for
/// it whether or not this call goes on to succeed. A source that freezes
/// nothing never touches it.
#[async_trait]
pub trait SqlCompletionFactSource: Send + Sync {
    /// What performing a frozen read requires at runtime. A source that
    /// freezes nothing uses `()`.
    type Access: Send;

    async fn resolve(
        &self,
        needs: &SqlNeedBatch,
        taken: &ReadAccessSink<Self::Access>,
    ) -> Result<SqlFactBatch, novarocks_sql::compiler::SqlCompileError>;
}

/// A business verdict and the original physical-worker health are independent.
pub type SqlCompletionCpuResult<T> =
    Result<Result<T, FinalPlanCompletionError>, crate::api::StatementBackendHealthFailure>;

/// The role explicitly supplies the three pure SQL operations. Metadata stays
/// in the driver's single resolve loop; this port grants no execution capacity.
#[async_trait]
pub trait SqlCompletionCpuPort: Send + Sync {
    async fn start(
        &self,
        request: SqlFinalPlanCompileRequest,
    ) -> SqlCompletionCpuResult<SqlCompileProgress>;
    async fn finish(
        &self,
        compilation: novarocks_sql::compiler::SqlCompilation,
        facts: SqlFactBatch,
        control: novarocks_sql::compiler::SqlCompileControl,
    ) -> SqlCompletionCpuResult<SqlPlanningProgress>;
    async fn completed_candidate(
        &self,
        completed: novarocks_sql::compiler::SqlCompletedPlan,
        control: novarocks_sql::compiler::SqlCompileControl,
    ) -> SqlCompletionCpuResult<CompletedPhysicalPlanCandidate>;
}

/// The original pure operations and error projections. Scheduling is supplied
/// by the explicit role port, never selected or defaulted inside SQL.
pub struct SqlCompletionPureSteps;
impl SqlCompletionPureSteps {
    pub fn start(
        request: SqlFinalPlanCompileRequest,
    ) -> Result<SqlCompileProgress, FinalPlanCompletionError> {
        let control = request.control().clone();
        SqlCompiler::start(
            request.try_into_completion().map_err(compiler_error)?,
            &control,
        )
        .map_err(compiler_progress_error)
    }
    pub fn finish(
        compilation: novarocks_sql::compiler::SqlCompilation,
        facts: SqlFactBatch,
        control: &novarocks_sql::compiler::SqlCompileControl,
    ) -> Result<SqlPlanningProgress, FinalPlanCompletionError> {
        SqlCompiler::finish_planning(compilation, facts, control).map_err(compiler_progress_error)
    }
    pub fn completed_candidate(
        completed: novarocks_sql::compiler::SqlCompletedPlan,
        control: &novarocks_sql::compiler::SqlCompileControl,
    ) -> Result<CompletedPhysicalPlanCandidate, FinalPlanCompletionError> {
        CompletedPhysicalPlanCandidate::from_completed(completed, control)
    }
}

/// A statement whose names are bound and whose access has been checked. The
/// next step is its logical planning.
pub struct AuthorizedCompletion {
    compilation: novarocks_sql::compiler::SqlCompilation,
    facts: SqlFactBatch,
    control: novarocks_sql::compiler::SqlCompileControl,
}

impl AuthorizedCompletion {
    pub(crate) fn for_distributed_json(
        mut self,
    ) -> Result<Self, novarocks_sql::compiler::SqlCompileError> {
        self.compilation = self.compilation.for_distributed_json()?;
        Ok(self)
    }
    pub(crate) fn control(&self) -> &novarocks_sql::compiler::SqlCompileControl {
        &self.control
    }

    pub(crate) fn references(&self) -> novarocks_sql::compiler::StatementReferences {
        self.compilation
            .bound_query()
            .expect("an authorized completion holds its bound statement")
            .references()
            .clone()
    }

    /// Whether the statement reads a table that workers scan. System and
    /// metadata relations alone answer `false`.
    pub fn reads_ordinary_table(&self) -> bool {
        self.compilation
            .bound_query()
            .expect("an authorized completion holds its bound statement")
            .reads_ordinary_table()
    }
}

/// Drives one query's pure SQL completion protocol under its admitted scope.
///
/// The driver carries no resource authority. It interrupts the pending role
/// adapter on statement cancellation or the frozen deadline, and owns every
/// runtime capability the completion takes until it either publishes them with
/// a plan or returns them unpaired. Warehouse concurrency is acquired once by
/// the query owner before this driver starts; preparation has no second queue.
pub struct FinalPlanCompletionDriver<A> {
    facts: Arc<dyn SqlCompletionFactSource<Access = A>>,
}

impl<A: Send> FinalPlanCompletionDriver<A> {
    pub fn new(facts: Arc<dyn SqlCompletionFactSource<Access = A>>) -> Self {
        Self { facts }
    }

    /// Complete one statement into a plan and the capabilities its scans were
    /// frozen with.
    ///
    /// The two are published together or not at all. Every path that does not
    /// publish returns the capabilities taken on the way, because a capability
    /// whose plan never appeared still has an owner waiting to release it.
    pub async fn complete(
        &self,
        request: SqlFinalPlanCompileRequest,
        scope: &StatementContext,
        taken: &ReadAccessSink<A>,
        cpu: &dyn SqlCompletionCpuPort,
    ) -> SqlCompletionCpuResult<CompletedPhysicalPlanCandidate> {
        let control = request.control().clone();
        if let Err(error) = scope.check() {
            return Ok(Err(governance_error(error)));
        }
        match cpu.start(request).await? {
            Ok(progress) => {
                self.drive(
                    SqlPlanningProgress::Step(progress),
                    control,
                    scope,
                    taken,
                    cpu,
                )
                .await
            }
            Err(error) => Ok(Err(error)),
        }
    }

    /// Resolve names and check access, and stop before logical planning. The
    /// request must require the relation access step, which ends this part even
    /// when the statement reads no relation.
    pub async fn bind(
        &self,
        request: SqlFinalPlanCompileRequest,
        scope: &StatementContext,
        taken: &ReadAccessSink<A>,
        cpu: &dyn SqlCompletionCpuPort,
    ) -> SqlCompletionCpuResult<AuthorizedCompletion> {
        let control = request.control().clone();
        if let Err(error) = scope.check() {
            return Ok(Err(governance_error(error)));
        }
        let cancellation = scope.cancellation();
        let mut progress = match cpu.start(request).await? {
            Ok(progress) => SqlPlanningProgress::Step(progress),
            Err(error) => return Ok(Err(error)),
        };
        loop {
            if let Err(error) = scope.check() {
                return Ok(Err(governance_error(error)));
            }
            let SqlPlanningProgress::Step(SqlCompileProgress::Incomplete(compilation)) = progress
            else {
                return Ok(Err(FinalPlanCompletionError::Compiler {
                    message: Arc::from("planning completed without a relation access check"),
                }));
            };
            let authorizes = matches!(compilation.needs(), SqlNeedBatch::RelationAccess { .. });
            let facts = match self
                .resolve(
                    &cancellation,
                    control.deadline(),
                    compilation.needs(),
                    taken,
                )
                .await
            {
                Ok(facts) => facts,
                Err(error) => return Ok(Err(error)),
            };
            if authorizes {
                return Ok(Ok(AuthorizedCompletion {
                    compilation,
                    facts,
                    control,
                }));
            }
            progress = match cpu.finish(compilation, facts, control.clone()).await? {
                Ok(progress) => progress,
                Err(error) => return Ok(Err(error)),
            };
        }
    }

    /// Plan an authorized statement from logical planning to its candidate,
    /// costed for `workers`.
    pub async fn plan(
        &self,
        authorized: AuthorizedCompletion,
        workers: novarocks_sql::compiler::OptimizerWorkerCount,
        scope: &StatementContext,
        taken: &ReadAccessSink<A>,
        cpu: &dyn SqlCompletionCpuPort,
    ) -> SqlCompletionCpuResult<CompletedPhysicalPlanCandidate> {
        let AuthorizedCompletion {
            compilation,
            facts,
            control,
        } = authorized;
        let compilation = match compilation.with_worker_count(workers) {
            Ok(compilation) => compilation,
            Err(error) => return Ok(Err(compiler_error(error))),
        };
        match cpu.finish(compilation, facts, control.clone()).await? {
            Ok(progress) => self.drive(progress, control, scope, taken, cpu).await,
            Err(error) => Ok(Err(error)),
        }
    }

    /// Resume the same authorized compilation through read negotiation. IO
    /// stops before fragment construction and never needs a frozen candidate.
    pub async fn plan_io(
        &self,
        authorized: AuthorizedCompletion,
        workers: novarocks_sql::compiler::OptimizerWorkerCount,
        scope: &StatementContext,
        taken: &ReadAccessSink<A>,
        cpu: &dyn SqlCompletionCpuPort,
    ) -> SqlCompletionCpuResult<Box<novarocks_sql::compiler::IoFacts>> {
        let AuthorizedCompletion {
            compilation,
            facts,
            control,
        } = authorized;
        let compilation = match compilation
            .with_worker_count(workers)
            .and_then(|c| c.for_io())
        {
            Ok(compilation) => compilation,
            Err(error) => return Ok(Err(compiler_error(error))),
        };
        let progress = match cpu.finish(compilation, facts, control.clone()).await? {
            Ok(progress) => progress,
            Err(error) => return Ok(Err(error)),
        };
        Ok(
            match self
                .drive_to_stop(progress, &control, scope, taken, cpu)
                .await?
            {
                Ok(SqlPlanningProgress::Io(facts)) => Ok(facts),
                Ok(SqlPlanningProgress::Step(_)) => Err(FinalPlanCompletionError::Compiler {
                    message: Arc::from("IO compilation returned a physical plan"),
                }),
                Err(error) => Err(error),
            },
        )
    }

    async fn drive(
        &self,
        progress: SqlPlanningProgress,
        control: novarocks_sql::compiler::SqlCompileControl,
        scope: &StatementContext,
        taken: &ReadAccessSink<A>,
        cpu: &dyn SqlCompletionCpuPort,
    ) -> SqlCompletionCpuResult<CompletedPhysicalPlanCandidate> {
        match self
            .drive_to_stop(progress, &control, scope, taken, cpu)
            .await?
        {
            Ok(SqlPlanningProgress::Step(SqlCompileProgress::Complete(completed))) => {
                cpu.completed_candidate(completed, control).await
            }
            Ok(_) => Ok(Err(FinalPlanCompletionError::Compiler {
                message: Arc::from("physical compilation ended without a completed plan"),
            })),
            Err(error) => Ok(Err(error)),
        }
    }

    async fn drive_to_stop(
        &self,
        mut progress: SqlPlanningProgress,
        control: &novarocks_sql::compiler::SqlCompileControl,
        scope: &StatementContext,
        taken: &ReadAccessSink<A>,
        cpu: &dyn SqlCompletionCpuPort,
    ) -> SqlCompletionCpuResult<SqlPlanningProgress> {
        let cancellation = scope.cancellation();
        loop {
            if let Err(error) = scope.check() {
                return Ok(Err(governance_error(error)));
            }
            let SqlPlanningProgress::Step(SqlCompileProgress::Incomplete(compilation)) = progress
            else {
                return Ok(Ok(progress));
            };
            let facts = match self
                .resolve(
                    &cancellation,
                    control.deadline(),
                    compilation.needs(),
                    taken,
                )
                .await
            {
                Ok(facts) => facts,
                Err(error) => return Ok(Err(error)),
            };
            progress = match cpu.finish(compilation, facts, control.clone()).await? {
                Ok(progress) => progress,
                Err(error) => return Ok(Err(error)),
            };
        }
    }

    /// Consume the original Source sink only after the borrowed loop returns.
    pub fn pair_completed(
        candidate: Result<CompletedPhysicalPlanCandidate, FinalPlanCompletionError>,
        taken: ReadAccessSink<A>,
    ) -> Result<CompletedPlanWithAccess<A>, FinalPlanCompletionFailure<A>> {
        let candidate = match candidate {
            Ok(candidate) => candidate,
            Err(error) => return Err(FinalPlanCompletionFailure::new(error, taken.into_taken())),
        };
        let access = match taken.try_into_access() {
            Ok(access) => access,
            Err((error, taken)) => {
                return Err(FinalPlanCompletionFailure::new(access_error(error), taken));
            }
        };
        CompletedPlanWithAccess::try_pair(candidate, access).map_err(|(error, access)| {
            FinalPlanCompletionFailure::new(access_error(error), access.into_taken())
        })
    }

    async fn resolve(
        &self,
        cancellation: &CancellationView,
        deadline: Option<Instant>,
        needs: &SqlNeedBatch,
        taken: &ReadAccessSink<A>,
    ) -> Result<SqlFactBatch, FinalPlanCompletionError> {
        let future = self.facts.resolve(needs, taken);
        match deadline {
            Some(deadline) => {
                tokio::select! {
                    reason = cancellation.cancelled() => Err(FinalPlanCompletionError::Cancelled { reason: Arc::from(format!("{reason:?}")) }),
                    _ = tokio::time::sleep_until(tokio::time::Instant::from_std(deadline)) => Err(FinalPlanCompletionError::DeadlineExceeded),
                    result = future => result.map_err(compiler_error),
                }
            }
            None => {
                tokio::select! {
                    reason = cancellation.cancelled() => Err(FinalPlanCompletionError::Cancelled { reason: Arc::from(format!("{reason:?}")) }),
                    result = future => result.map_err(compiler_error),
                }
            }
        }
    }
}

#[cfg(any(test, feature = "test-support"))]
struct PureSqlCompletionCpuFixture;
#[cfg(any(test, feature = "test-support"))]
#[async_trait]
impl SqlCompletionCpuPort for PureSqlCompletionCpuFixture {
    async fn start(
        &self,
        request: SqlFinalPlanCompileRequest,
    ) -> SqlCompletionCpuResult<SqlCompileProgress> {
        Ok(SqlCompletionPureSteps::start(request))
    }
    async fn finish(
        &self,
        compilation: novarocks_sql::compiler::SqlCompilation,
        facts: SqlFactBatch,
        control: novarocks_sql::compiler::SqlCompileControl,
    ) -> SqlCompletionCpuResult<SqlPlanningProgress> {
        Ok(SqlCompletionPureSteps::finish(compilation, facts, &control))
    }
    async fn completed_candidate(
        &self,
        completed: novarocks_sql::compiler::SqlCompletedPlan,
        control: novarocks_sql::compiler::SqlCompileControl,
    ) -> SqlCompletionCpuResult<CompletedPhysicalPlanCandidate> {
        Ok(SqlCompletionPureSteps::completed_candidate(
            completed, &control,
        ))
    }
}
#[cfg(any(test, feature = "test-support"))]
impl<A: Send> FinalPlanCompletionDriver<A> {
    pub async fn complete_for_test(
        &self,
        request: SqlFinalPlanCompileRequest,
        scope: &StatementContext,
    ) -> Result<CompletedPlanWithAccess<A>, FinalPlanCompletionFailure<A>> {
        let taken = ReadAccessSink::new();
        let candidate = self
            .complete(request, scope, &taken, &PureSqlCompletionCpuFixture)
            .await
            .expect("pure fixture has no physical worker");
        Self::pair_completed(candidate, taken)
    }
}

/// A completion that published nothing, and the capabilities it took before it
/// stopped.
///
/// The capabilities leave with the failure because the alternative is dropping
/// them here, where their owner cannot see that they were ever taken.
pub struct FinalPlanCompletionFailure<A> {
    error: FinalPlanCompletionError,
    taken: Vec<FrozenReadAccess<A>>,
}

impl<A> FinalPlanCompletionFailure<A> {
    const fn new(error: FinalPlanCompletionError, taken: Vec<FrozenReadAccess<A>>) -> Self {
        Self { error, taken }
    }

    pub const fn error(&self) -> &FinalPlanCompletionError {
        &self.error
    }

    pub fn into_error(self) -> FinalPlanCompletionError {
        self.error
    }

    /// The capabilities taken before the failure, for their owner to release.
    pub fn into_taken(self) -> Vec<FrozenReadAccess<A>> {
        self.taken
    }

    pub fn into_parts(self) -> (FinalPlanCompletionError, Vec<FrozenReadAccess<A>>) {
        (self.error, self.taken)
    }
}

/// Written without asking the capability to be printable: what a reader needs
/// here is why completion stopped and how much is owed back.
impl<A> fmt::Debug for FinalPlanCompletionFailure<A> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("FinalPlanCompletionFailure")
            .field("error", &self.error)
            .field("capabilities_to_release", &self.taken.len())
            .finish()
    }
}

impl<A> fmt::Display for FinalPlanCompletionFailure<A> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.error.fmt(formatter)
    }
}

impl<A> std::error::Error for FinalPlanCompletionFailure<A> {}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum FinalPlanCompletionError {
    Cancelled {
        reason: Arc<str>,
    },
    DeadlineExceeded,
    ResourceExhausted,
    Compiler {
        message: Arc<str>,
    },
    /// The original typed domain cause, without reclassifying its fact.
    Source {
        source: novarocks_execution_types::failure::SharedFailureCause,
    },
    /// A statement the analyzer rejected, kept as the analyzer stated it.
    ///
    /// Its code, its phase and the place in the text it points at are what a
    /// client is told; flattening it to a message would leave the client with
    /// the words and none of the three.
    Analyze {
        error: novarocks_sql::analyze_error::AnalyzeError,
    },
    FactSource {
        message: Arc<str>,
    },
    InvalidPlan {
        message: Arc<str>,
    },
    /// The plan and the capabilities do not account for each other, so neither
    /// is publishable.
    AccessCoverage {
        message: Arc<str>,
    },
}

impl fmt::Display for FinalPlanCompletionError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Compiler { message }
            | Self::FactSource { message }
            | Self::InvalidPlan { message }
            | Self::AccessCoverage { message } => formatter.write_str(message),
            Self::Cancelled { reason } => {
                write!(formatter, "final plan completion cancelled: {reason}")
            }
            Self::DeadlineExceeded => {
                formatter.write_str("final plan completion deadline exceeded")
            }
            Self::ResourceExhausted => {
                formatter.write_str("final plan completion resource budget was exhausted")
            }
            Self::Analyze { error } => error.fmt(formatter),
            Self::Source { source } => source.fmt(formatter),
        }
    }
}

impl std::error::Error for FinalPlanCompletionError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Source { source } => Some(source),
            _ => None,
        }
    }
}

impl From<novarocks_sql::compiler::SqlCompileError> for FinalPlanCompletionError {
    fn from(error: novarocks_sql::compiler::SqlCompileError) -> Self {
        compiler_error(error)
    }
}

fn access_error(error: FinalPlanAccessError) -> FinalPlanCompletionError {
    FinalPlanCompletionError::AccessCoverage {
        message: Arc::from(error.to_string()),
    }
}

fn governance_error(error: crate::statement_error::StatementError) -> FinalPlanCompletionError {
    FinalPlanCompletionError::Source {
        source: novarocks_execution_types::failure::SharedFailureCause::from_static_detail(
            error,
            "final plan original workload operation refused",
        ),
    }
}

fn compiler_error(error: novarocks_sql::compiler::SqlCompileError) -> FinalPlanCompletionError {
    match error {
        novarocks_sql::compiler::SqlCompileError::Cancelled => {
            FinalPlanCompletionError::Cancelled {
                reason: Arc::from("SQL compiler control"),
            }
        }
        novarocks_sql::compiler::SqlCompileError::DeadlineExceeded => {
            FinalPlanCompletionError::DeadlineExceeded
        }
        novarocks_sql::compiler::SqlCompileError::ResourceExhausted => {
            FinalPlanCompletionError::ResourceExhausted
        }
        novarocks_sql::compiler::SqlCompileError::Analyze(error) => {
            FinalPlanCompletionError::Analyze { error }
        }
        novarocks_sql::compiler::SqlCompileError::CompilationSource(source) => {
            FinalPlanCompletionError::Source { source }
        }
        error => FinalPlanCompletionError::Compiler {
            message: Arc::from(error.to_string()),
        },
    }
}

fn compiler_progress_error(
    error: novarocks_sql::compiler::SqlCompileProgressError,
) -> FinalPlanCompletionError {
    match error {
        novarocks_sql::compiler::SqlCompileProgressError::Compile(error) => compiler_error(error),
        error => FinalPlanCompletionError::Compiler {
            message: Arc::from(error.to_string()),
        },
    }
}

#[cfg(test)]
mod tests;
