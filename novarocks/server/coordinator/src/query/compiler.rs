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

//! Coordinator-owned SQL admission and assembly boundary.

use std::sync::Arc;

use crate::catalog_application::query_bindings::QueryTableBindingStore;
use crate::connector::connector_request_context_for_execution;
use crate::mv::service::MvRewritePorts;
use crate::query_execution::compiler::query_catalog_service_snapshot;
use crate::query_execution::completion::PreparedQueryOperation;
use crate::query_execution::kernels::{
    QueryPreparationKernel, SystemTableQueryKernel, ViewExecutionKernel,
};
use crate::query_execution::planning::sql_compile_control_from_execution;
use novarocks_connector_api::connector::{
    ConnectorIoAdmissionPort, ConnectorPlanningContext, MvStorageObservationPort,
};
use novarocks_physical_plan::PipelineDopRequest;
use novarocks_query::admitted_query_context::{QueryExecutionContext, RequestContext};
use novarocks_query::api::StatementBackendHealthFailure;
use novarocks_query::cpu::DispatchExecutor;
use novarocks_rpc_codec::lifecycle::QueryOptions;
use novarocks_sql::analyze_error::AnalyzeError;
use novarocks_sql::compiler::{
    ExplainLevel, SqlCompileError, SqlCompileIntent, SqlPlanningEnvironment, SqlSessionContext,
};
use novarocks_sql_parser::ast::Query;

/// Application intent is supplied by the caller, never inferred from a
/// physical plan's column count. Wire installation remains a separate cut.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum CoordinatorQueryPurpose {
    ClientRows,
}

/// Preserves SQL analyze-domain facts until the session still has the original
/// SQL source required to render a user location.
#[derive(Debug)]
pub(crate) enum CoordinatorQueryCompilerError {
    Application(novarocks_query::session_error::QueryServiceError),
    Engine(String),
    Analyze(AnalyzeError),
    Source(novarocks_failure_types::SharedFailureCause),
    Control(novarocks_scalar_types::CompileControlError),
}

impl CoordinatorQueryCompilerError {
    pub(crate) fn from_compile(error: SqlCompileError) -> Self {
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
    pub(crate) fn from_encode(error: novarocks_plan_codec::PhysicalEncodeError) -> Self {
        match error {
            novarocks_plan_codec::PhysicalEncodeError::Control(error) => Self::Control(error),
            other => Self::Source(novarocks_failure_types::SharedFailureCause::new(other)),
        }
    }
    pub(crate) fn from_completion(
        error: &novarocks_query::preparation::FinalPlanCompletionError,
    ) -> Self {
        use novarocks_query::preparation::FinalPlanCompletionError as E;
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

#[derive(Clone)]
pub(crate) struct CoordinatorQueryCompiler {
    apply_operations_bytes: usize,
    #[cfg(test)]
    pub(super) catalog_requests: Option<Arc<std::sync::atomic::AtomicUsize>>,
    functions: Arc<novarocks_functions::EngineFunctionCatalog>,
    sealed_functions: Arc<novarocks_functions::PureEngineFunctionCatalog>,
    constant_policy: novarocks_functions::ConstantValidation,
    query: QueryPreparationKernel,
    view: ViewExecutionKernel,
    system_tables: SystemTableQueryKernel,
    runtime_metadata: Option<Arc<crate::system_tables::CoordinatorRuntimeMetadata>>,
    mv_rewrite: Arc<MvRewritePorts>,
    mv_storage_observation: Arc<dyn MvStorageObservationPort>,
    dispatch_executor: DispatchExecutor,
    connector_blocking_io: crate::task_execution::blocking_io::ConnectorBlockingIoSupervisor,
}

mod async_explain;
mod async_read;
pub(crate) use async_explain::{
    ExplainPreparationPorts, PreparedAsyncExplain, PreparedAsyncProfile,
};
pub(crate) use async_read::{ReadCompilerInput, ReadStatementInput};

fn observe_plan_timing(
    control: novarocks_sql::compiler::SqlCompileControl,
    timing: Option<novarocks_query::session_control::ClientQueryTiming>,
) -> novarocks_sql::compiler::SqlCompileControl {
    let Some(timing) = timing else {
        return control;
    };
    use novarocks_query::query_control::{ClientQueryEvent, ClientQueryTime};
    use novarocks_sql::compiler::SqlFinalPlanEvent;
    control.with_final_plan_observer(Arc::new(move |event| {
        let event = match event {
            SqlFinalPlanEvent::AnalysisStarted => ClientQueryEvent::AnalysisStarted,
            SqlFinalPlanEvent::AnalysisFinished => ClientQueryEvent::AnalysisFinished,
            SqlFinalPlanEvent::PlanningStarted => ClientQueryEvent::PlanningStarted,
            SqlFinalPlanEvent::PlanningFinished => ClientQueryEvent::PlanningFinished,
        };
        timing.record(event, ClientQueryTime::now());
    }))
}

/// Run one read planning segment under the statement's planning limit. The
/// client timing closes with the segment, after encoding or rendering. A health
/// failure keeps its own path and is never replaced by the planning limit.
async fn plan_within_limit<T>(
    cancellation: &novarocks_query::cancellation::QueryCancellationView,
    control: &novarocks_sql::compiler::SqlCompileControl,
    planning: impl Future<
        Output = Result<Result<T, CoordinatorQueryCompilerError>, StatementBackendHealthFailure>,
    >,
) -> Result<Result<T, CoordinatorQueryCompilerError>, StatementBackendHealthFailure> {
    let result = cancellation
        .within_planning_limit(
            async {
                match planning.await {
                    Ok(Ok(planned)) => {
                        control.observe_planning_finished();
                        Ok(planned)
                    }
                    Ok(Err(error)) => Err(Ok(error)),
                    Err(health) => Err(Err(health)),
                }
            },
            |error| Ok(CoordinatorQueryCompilerError::from_compile(error)),
        )
        .await;
    match result {
        Ok(planned) => Ok(Ok(planned)),
        Err(Ok(error)) => Ok(Err(error)),
        Err(Err(health)) => Err(health),
    }
}

/// Wait for the workers of a query that is about to be planned and run. A query
/// that reads no ordinary table needs one worker, whatever the session requires.
async fn wait_for_workers(
    execution: &QueryExecutionContext,
    query: &novarocks_query::preparation::AuthorizedCompletion,
) -> Result<novarocks_sql::compiler::OptimizerWorkerCount, CoordinatorQueryCompilerError> {
    use novarocks_query::statement_workers::WorkerRequirement;
    let need = if query.reads_ordinary_table() {
        WorkerRequirement::Configured
    } else {
        WorkerRequirement::One
    };
    match execution.workers().ready(need).await {
        Ok(workers) => Ok(novarocks_sql::compiler::OptimizerWorkerCount::new(Some(
            workers,
        ))),
        Err(error) => Err(CoordinatorQueryCompilerError::Application(error.into())),
    }
}

fn bind_error(
    connector_source: &crate::query_execution::completion_facts::CoordinatorCompletionCustody,
) -> CoordinatorQueryCompilerError {
    let error = connector_source
        .completed_error()
        .expect("a refused binding settles its original error");
    CoordinatorQueryCompilerError::from_completion(&error)
}

impl CoordinatorQueryCompiler {
    pub(crate) fn validate_original_read_runtime(
        &self,
    ) -> Result<(), novarocks_query::statement_error::StatementError> {
        self.connector_blocking_io.validate_original_read_runtime()
    }
    pub(crate) fn connector_runtime(&self) -> &tokio::runtime::Handle {
        self.connector_blocking_io.runtime()
    }

    pub(crate) fn table_metadata_cpu(
        &self,
    ) -> Result<
        crate::query_execution::internal_result_cpu::InternalResultCpu,
        novarocks_query::statement_error::StatementError,
    > {
        self.connector_blocking_io.connector_creator_cpu()
    }

    pub(crate) fn new(
        apply_operations_bytes: usize,
        functions: Arc<novarocks_functions::EngineFunctionCatalog>,
        query: QueryPreparationKernel,
        view: ViewExecutionKernel,
        system_tables: SystemTableQueryKernel,
        mv_rewrite: Arc<MvRewritePorts>,
        mv_storage_observation: Arc<dyn MvStorageObservationPort>,
        executors: (
            DispatchExecutor,
            crate::task_execution::blocking_io::ConnectorBlockingIoSupervisor,
        ),
        constant_policy: novarocks_functions::ConstantValidation,
        sealed_functions: Arc<novarocks_functions::PureEngineFunctionCatalog>,
    ) -> Self {
        let (dispatch_executor, connector_blocking_io) = executors;
        Self {
            apply_operations_bytes,
            functions,
            sealed_functions,
            constant_policy,
            query,
            view,
            system_tables,
            runtime_metadata: None,
            mv_rewrite,
            mv_storage_observation,
            dispatch_executor,
            connector_blocking_io,
            #[cfg(test)]
            catalog_requests: None,
        }
    }

    pub(crate) fn with_runtime_metadata(
        mut self,
        runtime_metadata: Option<Arc<crate::system_tables::CoordinatorRuntimeMetadata>>,
    ) -> Self {
        self.runtime_metadata = runtime_metadata;
        self
    }

    pub(crate) const fn constant_policy(&self) -> novarocks_functions::ConstantValidation {
        self.constant_policy
    }

    pub(crate) fn sealed_functions(&self) -> Arc<novarocks_functions::PureEngineFunctionCatalog> {
        Arc::clone(&self.sealed_functions)
    }

    pub(crate) fn session_property_input(
        &self,
        source: Arc<str>,
        mutation: super::session_property_computation::SessionPropertyMutation,
        staged: novarocks_query::sql::session::SessionSqlState,
        statement_time: novarocks_scalar_types::StatementTimeEnvironment,
        registry: Arc<novarocks_query::sql::session::registry::SessionPropertyRegistry>,
        interpreter: Arc<crate::RequiredConstantInterpreter>,
        control: novarocks_sql::compiler::SqlCompileControl,
        scope: novarocks_query::cancellation::deadlines::StatementContext,
        window: novarocks_query_results::ResultWindowAlias,
    ) -> super::session_property_computation::SessionPropertyCpuInput {
        super::session_property_computation::SessionPropertyCpuInput {
            source,
            mutation,
            staged,
            statement_time,
            registry,
            interpreter,
            control,
            scope,
            window,
            catalog: Arc::clone(self.query.catalog_service().local()),
            functions: self.functions.clone(),
            policy: self.constant_policy,
        }
    }

    pub(crate) fn catalog_property_input(
        &self,
        source: Arc<str>,
        statement: novarocks_sql_parser::ast::TrinoCreateCatalog,
        current_database: String,
        sql_semantics: novarocks_sql::sql_mode::SqlSemanticSettings,
        interpreter: Arc<crate::RequiredConstantInterpreter>,
        control: novarocks_sql::compiler::SqlCompileControl,
        scope: novarocks_query::cancellation::deadlines::StatementContext,
        window: novarocks_query_results::ResultWindowAlias,
    ) -> super::catalog_property_computation::CatalogPropertyCpuInput {
        super::catalog_property_computation::CatalogPropertyCpuInput {
            source,
            statement,
            context: self.property_cpu_context(
                current_database,
                sql_semantics,
                interpreter,
                control,
                scope,
                window,
            ),
        }
    }
    pub(crate) fn property_cpu_context(
        &self,
        current_database: String,
        sql_semantics: novarocks_sql::sql_mode::SqlSemanticSettings,
        interpreter: Arc<crate::RequiredConstantInterpreter>,
        control: novarocks_sql::compiler::SqlCompileControl,
        scope: novarocks_query::cancellation::deadlines::StatementContext,
        window: novarocks_query_results::ResultWindowAlias,
    ) -> super::property_cpu_context::PropertyCpuContext {
        super::property_cpu_context::PropertyCpuContext {
            current_database,
            sql_semantics,
            interpreter,
            control,
            scope,
            window,
            catalog: Arc::clone(self.query.catalog_service().local()),
            functions: self.functions.clone(),
            policy: self.constant_policy,
        }
    }

    fn connector_planning_context(
        &self,
        execution: &QueryExecutionContext,
        options: Option<&QueryOptions>,
        io: Arc<dyn ConnectorIoAdmissionPort>,
    ) -> Result<ConnectorPlanningContext, CoordinatorQueryCompilerError> {
        let request = connector_request_context_for_execution(options, execution)?;
        ConnectorPlanningContext::try_from_request(request.with_io_admission(io))
            .map_err(|error| CoordinatorQueryCompilerError::Engine(error.to_string()))
    }

    pub(super) fn description_functions(
        &self,
    ) -> Arc<dyn novarocks_sql::compiler::SqlFunctionCatalog> {
        novarocks_sql::compiler::SqlFunctionCatalog::snapshot_with_execution(
            self.functions.as_ref(),
            Arc::clone(&self.sealed_functions),
        )
    }

    pub(super) fn describe_catalog_qualifications(
        &self,
        bindings: &crate::catalog_application::query_bindings::QueryTableBindingStore,
        candidates: &[novarocks_connector_types::CatalogName],
    ) -> Result<
        novarocks_sql::compiler::CatalogQualifications,
        novarocks_sql::compiler::SqlCompileError,
    > {
        bindings.observe_catalog_qualifications(
            candidates,
            self.query.catalog_application().map(Arc::as_ref),
        )
    }

    /// The owners in this process that can answer what completing a statement
    /// asks, and the lane their synchronous calls are admitted through.
    pub(super) fn completion_fact_owners(
        &self,
    ) -> crate::query_execution::completion_facts::CompletionFactOwners {
        let owners = crate::query_execution::completion_facts::CompletionFactOwners::new(
            self.apply_operations_bytes,
            Arc::new(query_catalog_service_snapshot(&self.query)),
            self.query.catalog_application().cloned(),
            Arc::clone(self.query.connector_control_host()),
            Arc::clone(self.query.unified_statistics()),
            self.mv_rewrite.index.clone(),
            Arc::clone(&self.mv_storage_observation),
            self.dispatch_executor.clone(),
            self.connector_blocking_io.clone(),
            Arc::clone(self.view.view_service()),
            self.system_tables.system_relations().clone(),
            Arc::new(crate::RequiredConstantInterpreter::new(
                Arc::clone(&self.sealed_functions),
                self.constant_policy,
            )),
        )
        .with_runtime_metadata(self.runtime_metadata.clone())
        .with_mv_view_functions(Arc::clone(&self.functions), self.constant_policy);
        #[cfg(test)]
        let owners = {
            let mut observed = owners;
            observed.catalog_requests = self.catalog_requests.clone();
            observed
        };
        owners
    }

    /// Freeze the same per-instance driver width that request construction
    /// will resolve from these query options. Backend count governs placement.
    fn pipeline_dop_domain(
        options: Option<&QueryOptions>,
    ) -> Result<PipelineDopRequest, CoordinatorQueryCompilerError> {
        crate::query_execution::contract::completed_plan_dop_domain(options)
            .map_err(CoordinatorQueryCompilerError::Engine)
    }
}

fn query_options_for_explain_analyze(query_options: Option<QueryOptions>) -> QueryOptions {
    let mut raw = query_options
        .as_ref()
        .map(|options| *options.as_proto())
        .unwrap_or_default();
    raw.enable_profile = true;
    QueryOptions::from_proto(raw)
}

pub(crate) fn explain_detail_mode(
    detail: novarocks_query::sql::session::ExplainDetail,
) -> (ExplainLevel, bool) {
    use novarocks_query::sql::session::ExplainDetail;
    match detail {
        ExplainDetail::Normal => (ExplainLevel::Normal, false),
        ExplainDetail::Verbose => (ExplainLevel::Verbose, false),
        ExplainDetail::Contract => (ExplainLevel::Contract, false),
        ExplainDetail::Logical => (ExplainLevel::Normal, true),
        ExplainDetail::LogicalVerbose => (ExplainLevel::Verbose, true),
    }
}

pub(super) struct ExplainInput {
    pub(super) query: Box<Query>,
    mode: ExplainInputMode,
}

enum ExplainInputMode {
    SessionDetail,
    Analyze { verbose: bool },
}

impl ExplainInput {
    pub(super) fn plan(query: Box<Query>) -> Self {
        Self {
            query,
            mode: ExplainInputMode::SessionDetail,
        }
    }

    pub(super) fn analyze(query: Box<Query>, verbose: bool) -> Self {
        Self {
            query,
            mode: ExplainInputMode::Analyze { verbose },
        }
    }

    pub(super) fn is_analyze(&self) -> bool {
        matches!(self.mode, ExplainInputMode::Analyze { .. })
    }

    fn display(
        &self,
        detail: novarocks_query::sql::session::ExplainDetail,
    ) -> (ExplainLevel, bool) {
        match self.mode {
            ExplainInputMode::SessionDetail => explain_detail_mode(detail),
            ExplainInputMode::Analyze { verbose } => (ExplainLevel::Analyze { verbose }, false),
        }
    }
}

#[cfg(test)]
mod compile_control_tests {
    use super::*;

    #[tokio::test]
    async fn client_planning_time_ends_after_the_last_planning_step_succeeds() {
        use novarocks_sql::compiler::{SqlCompileControl, SqlFinalPlanEvent};
        use std::sync::Mutex;

        let cancellation = novarocks_query::cancellation::QueryCancellationSource::new().view();
        let events = Arc::new(Mutex::new(Vec::new()));
        let observed = Arc::clone(&events);
        let control =
            SqlCompileControl::unbounded().with_final_plan_observer(Arc::new(move |event| {
                observed.lock().unwrap().push(event);
            }));
        let encoded = plan_within_limit(&cancellation, &control, async {
            tokio::task::yield_now().await;
            assert!(events.lock().unwrap().is_empty());
            Ok(Ok("package"))
        })
        .await;
        assert!(matches!(encoded, Ok(Ok("package"))));
        assert_eq!(
            *events.lock().unwrap(),
            [SqlFinalPlanEvent::PlanningFinished]
        );

        events.lock().unwrap().clear();
        let refused = plan_within_limit::<()>(&cancellation, &control, async {
            Ok(Err(CoordinatorQueryCompilerError::Engine("refused".into())))
        })
        .await;
        assert!(matches!(
            refused,
            Ok(Err(CoordinatorQueryCompilerError::Engine(_)))
        ));
        assert!(events.lock().unwrap().is_empty());
    }

    use novarocks_query::api::ExecutionFailurePresentation;
    use novarocks_scalar_types::CompileControlError;

    fn service(
        error: CoordinatorQueryCompilerError,
    ) -> novarocks_query::session_error::QueryServiceError {
        super::super::routed_execution_service_error(super::super::routed_compiler_failure(
            error,
            "SELECT value",
        ))
    }

    #[test]
    fn original_connector_failure_keeps_its_domain_without_compile_provenance() {
        use novarocks_failure_types::{FailureProjection, SharedFailureCause};
        use novarocks_query::session_error::QueryServiceError;
        let original = SharedFailureCause::new(novarocks_connector_types::ConnectorError::new(
            novarocks_connector_types::ConnectorErrorKind::InvalidRequest,
            "original connector request refused",
        ));
        let expected = original.failure_fact();
        let error = QueryServiceError::from_failure_cause(original.clone());
        let governed = service(CoordinatorQueryCompilerError::Application(error.clone()));
        let routed =
            super::super::routed_execution_service_error(super::super::routed_compiler_failure(
                CoordinatorQueryCompilerError::Application(error),
                "SELECT * FROM information_schema.materialized_views",
            ));
        for actual in [governed, routed] {
            assert_eq!(actual.failure_cause(), Some(&original));
            assert_eq!(actual.execution_failure().unwrap().fact(), expected);
            assert!(actual.compile_control_error().is_none());
        }
    }

    #[test]
    fn compilation_source_keeps_original_resource_fact_through_the_real_session_consumer() {
        use novarocks_failure_types::FailureProjection;
        use novarocks_query::execution_error::ExecutionFailureSite;
        let domain = novarocks_functions::ConstantError::arrow_validation(
            arrow::error::ArrowError::MemoryError("connector-local allocation detail".into()),
        );
        let expected = domain.failure_fact();
        let sql_error = SqlCompileError::from(domain);
        let SqlCompileError::CompilationSource(source) = &sql_error else {
            panic!("the constant author must retain its source")
        };
        let original = source.clone();
        let error = CoordinatorQueryCompilerError::from_compile(sql_error);
        assert!(
            matches!(&error, CoordinatorQueryCompilerError::Source(actual) if actual == &original)
        );
        let routed = super::super::routed_compiler_failure(
            CoordinatorQueryCompilerError::from_compile(SqlCompileError::CompilationSource(
                original.clone(),
            )),
            "EXPLAIN SELECT value",
        );
        let super::super::RoutedExecutionError::Control(control) = routed else {
            panic!("the EXPLAIN consumer must retain its nominal source")
        };
        assert_eq!(control, CompileControlError::Source(original.clone()));
        let routed_service =
            novarocks_query::session_error::QueryServiceError::from_compile_control(control);
        assert_eq!(routed_service.execution_failure().unwrap().fact(), expected);
        assert_eq!(
            routed_service
                .execution_failure()
                .unwrap()
                .descriptor()
                .errno,
            1041
        );
        let service = service(error);
        let input = service.execution_failure().unwrap();
        assert_eq!(input.fact(), expected);
        assert_eq!(input.site(), ExecutionFailureSite::Coordinator);
        assert_eq!(
            (input.descriptor().errno, input.descriptor().sqlstate),
            (1041, "HY000")
        );
        assert_eq!(
            service.compile_control_error(),
            Some(CompileControlError::Source(original))
        );
        assert_eq!(
            service.user_error().unwrap().phase(),
            novarocks_user_error::ErrorPhase::Execution
        );
        assert_eq!(service.user_error().unwrap().location(), None);
        assert!(!service.message().contains("connector-local"));
    }

    #[test]
    fn actual_constant_limit_keeps_its_source_through_the_completion_session_consumer() {
        use arrow::datatypes::{DataType, Field};
        use novarocks_failure_types::{FailureClass, FailureProjection, domain};
        use novarocks_query::execution_error::ExecutionFailureSite;
        use novarocks_query::preparation::FinalPlanCompletionError;
        let mut policy = novarocks_plan_codec::physical_package_v2::CONSTANT_POLICY_FIXTURE;
        policy.max_rows = 0;
        let cause = novarocks_functions::ConstantValue::from_i64(
            Arc::new(Field::new("value", DataType::Int64, false)),
            novarocks_functions::FunctionValueType::new(DataType::Int64, false),
            1,
            policy,
            novarocks_scalar_types::CompilePhase::Validate,
            &novarocks_sql::compiler::SqlCompileControl::unbounded(),
        )
        .unwrap_err();
        assert!(matches!(
            cause,
            novarocks_functions::ConstantError::Limit(_)
        ));
        let expected = cause.failure_fact();
        assert_eq!(expected.class(), FailureClass::Resource);
        assert_eq!(expected.reason().domain(), domain::CONSTANT.get());
        assert_eq!(expected.reason().code(), 2);
        let compile = SqlCompileError::from(cause);
        let SqlCompileError::CompilationSource(original) = &compile else {
            panic!("the constant author must retain its source");
        };
        let original = original.clone();
        let completion = FinalPlanCompletionError::Source {
            source: original.clone(),
        };
        for error in [
            CoordinatorQueryCompilerError::from_compile(compile),
            CoordinatorQueryCompilerError::from_completion(&completion),
        ] {
            assert!(
                matches!(&error, CoordinatorQueryCompilerError::Source(source) if source == &original)
            );
            let routed = service(error);
            let input = routed.execution_failure().unwrap();
            assert_eq!(input.fact(), expected);
            assert_eq!(input.site(), ExecutionFailureSite::Coordinator);
            assert_eq!(
                (input.descriptor().errno, input.descriptor().sqlstate),
                (1041, "HY000")
            );
            assert_eq!(
                routed.compile_control_error(),
                Some(CompileControlError::Source(original.clone()))
            );
            assert_eq!(
                routed.user_error().unwrap().phase(),
                novarocks_user_error::ErrorPhase::Execution
            );
            assert_eq!(routed.user_error().unwrap().location(), None);
        }
    }

    #[test]
    fn real_checked_decimal_overflow_keeps_1690_through_compiler_and_session() {
        use novarocks_failure_types::FailureProjection;
        let domain = novarocks_functions::legacy_decimal::pow10_i128(39).unwrap_err();
        let expected = domain.failure_fact();
        let domain = novarocks_functions::ConstantError::from_domain(domain);
        let sql_error = SqlCompileError::from(domain);
        let service = service(CoordinatorQueryCompilerError::from_compile(sql_error));
        let input = service.execution_failure().unwrap();
        assert_eq!(input.fact(), expected);
        assert_eq!(
            (input.descriptor().errno, input.descriptor().sqlstate),
            (1690, "22003")
        );
        let Some(CompileControlError::Source(source)) = service.compile_control_error() else {
            panic!("the original source must remain available locally")
        };
        assert!(
            source
                .downcast_ref::<novarocks_functions::ConstantError>()
                .is_some()
        );
        assert_eq!(
            service.user_error().unwrap().phase(),
            novarocks_user_error::ErrorPhase::Execution
        );
        assert_eq!(service.user_error().unwrap().location(), None);
    }

    #[test]
    fn ordinary_compile_strings_and_analyze_locations_keep_their_original_routes() {
        let service = service(CoordinatorQueryCompilerError::from_compile(
            SqlCompileError::Compilation("numeric overflow resource exhausted".into()),
        ));
        assert!(service.execution_failure().is_none());
        assert!(service.user_error().is_none());

        let sql = "SELECT missing";
        let error =
            AnalyzeError::unknown_column("unknown column", novarocks_sql_parser::Span::new(7, 14));
        let expected = error.to_user_error(Some(sql));
        let service =
            super::super::routed_execution_service_error(super::super::routed_compiler_failure(
                CoordinatorQueryCompilerError::from_compile(SqlCompileError::Analyze(error)),
                sql,
            ));
        assert_eq!(service.user_error(), Some(&expected));
        assert!(service.execution_failure().is_none());
        assert!(service.user_error().unwrap().location().is_some());
    }

    #[test]
    fn encode_capability_refusal_preserves_the_client_engine_code() {
        use novarocks_failure_types::{FailureClass, FailureProjection};
        for original in [
            novarocks_plan_codec::PhysicalEncodeError::UnsupportedCapability(
                "CTE multicast".into(),
            ),
            novarocks_plan_codec::PhysicalEncodeError::Invalid("unsupported diagnostic".into()),
        ] {
            let expected = original.failure_fact();
            let CoordinatorQueryCompilerError::Source(source) =
                CoordinatorQueryCompilerError::from_encode(original)
            else {
                panic!("typed encode author must survive")
            };
            assert_eq!(source.failure_fact(), expected);
            assert!(
                source
                    .downcast_ref::<novarocks_plan_codec::PhysicalEncodeError>()
                    .is_some()
            );
            assert_eq!(
                expected.class(),
                match source
                    .downcast_ref::<novarocks_plan_codec::PhysicalEncodeError>()
                    .unwrap()
                {
                    novarocks_plan_codec::PhysicalEncodeError::UnsupportedCapability(_) =>
                        FailureClass::Unsupported,
                    novarocks_plan_codec::PhysicalEncodeError::Invalid(_) =>
                        FailureClass::Invariant,
                    other => panic!("unexpected author: {other}"),
                }
            );
            let service = super::super::routed_execution_service_error(
                super::super::routed_compiler_failure(
                    CoordinatorQueryCompilerError::Source(source),
                    "SELECT 1",
                ),
            );
            assert_eq!(service.execution_failure().unwrap().fact(), expected);
            let (code, message) = match expected.class() {
                FailureClass::Unsupported => (
                    "UnsupportedCompiledShape",
                    "[UnsupportedCompiledShape] pure compilation failed in its source domain",
                ),
                FailureClass::Invariant => (
                    "query.execution.invariant",
                    "[query.execution.invariant] pure compilation failed in its source domain",
                ),
                other => panic!("unexpected author class: {other:?}"),
            };
            assert_eq!(service.user_error().unwrap().code().as_str(), code);
            assert_eq!(service.message(), message);
        }
    }

    #[test]
    fn query_compile_encode_and_analyze_preserve_control_category() {
        for control in [
            CompileControlError::Cancelled,
            CompileControlError::DeadlineExceeded,
            CompileControlError::ResourceExhausted,
        ] {
            let errors = [
                CoordinatorQueryCompilerError::from_compile(control.clone().into()),
                CoordinatorQueryCompilerError::from_encode(
                    novarocks_plan_codec::PhysicalEncodeError::Control(control.clone()),
                ),
                CoordinatorQueryCompilerError::from_compile(SqlCompileError::Analyze(
                    AnalyzeError::control(control.clone()),
                )),
            ];
            for error in errors {
                assert!(
                    matches!(error, CoordinatorQueryCompilerError::Control(actual) if actual == control)
                );
            }
            use novarocks_failure_types::{FailureClass, FailureProjection};
            let original = novarocks_plan_codec::PhysicalEncodeError::Invalid(control.to_string());
            let expected = original.failure_fact();
            let CoordinatorQueryCompilerError::Source(source) =
                CoordinatorQueryCompilerError::from_encode(original)
            else {
                panic!("the original Invalid author must survive")
            };
            assert_eq!(source.failure_fact(), expected);
            assert_eq!(expected.class(), FailureClass::Invariant);
            assert_ne!(expected, control.failure_fact());
            assert!(matches!(
                source.downcast_ref::<novarocks_plan_codec::PhysicalEncodeError>(),
                Some(novarocks_plan_codec::PhysicalEncodeError::Invalid(detail))
                    if detail == &control.to_string()
            ));
            let service = service(CoordinatorQueryCompilerError::Source(source));
            assert_eq!(service.execution_failure().unwrap().fact(), expected);
            assert_ne!(
                service.kind(),
                novarocks_query::session_error::QueryServiceErrorKind::Interrupted
            );
            assert_ne!(
                service.kind(),
                novarocks_query::session_error::QueryServiceErrorKind::Timeout
            );
        }
    }
    #[test]
    fn comparison_source_survives_encoding_and_the_actual_session_consumer() {
        use novarocks_failure_types::{FailureClass, FailureProjection, SharedFailureCause};
        use novarocks_functions::ComparisonPrepareError;
        use novarocks_query::execution_error::ExecutionFailureSite;
        use novarocks_sql::compiler::PackageSemanticsError;
        for (original, class, public_code) in [
            (
                ComparisonPrepareError::Unsupported,
                FailureClass::Unsupported,
                "query.execution.unsupported",
            ),
            (
                ComparisonPrepareError::TypeMismatch,
                FailureClass::Invariant,
                "query.execution.invariant",
            ),
        ] {
            let original_source = SharedFailureCause::new(original.clone());
            let expected = original_source.failure_fact();
            assert_eq!(expected.class(), class);
            let encoded = novarocks_plan_codec::PhysicalEncodeError::from_domain(
                PackageSemanticsError::PrimitiveSource {
                    source: original_source.clone(),
                    cast: None,
                },
            );
            let error = CoordinatorQueryCompilerError::from_encode(encoded);
            let CoordinatorQueryCompilerError::Source(retained) = &error else {
                panic!("the encoded source must remain typed");
            };
            let retained = retained.clone();
            let Some(novarocks_plan_codec::PhysicalEncodeError::Source(encode_source)) =
                retained.downcast_ref::<novarocks_plan_codec::PhysicalEncodeError>()
            else {
                panic!("retain the actual physical encode source");
            };
            let Some(PackageSemanticsError::PrimitiveSource {
                source: actual,
                cast: None,
            }) = encode_source.downcast_ref::<PackageSemanticsError>()
            else {
                panic!("retain the exact comparison source below its wrappers");
            };
            assert_eq!(actual, &original_source);
            assert_eq!(actual.detail(), original_source.detail());
            assert_eq!(
                actual.downcast_ref::<ComparisonPrepareError>(),
                Some(&original)
            );
            let service = service(error);
            let failure = service.execution_failure().unwrap();
            assert_eq!(failure.fact(), expected);
            assert_eq!(failure.site(), ExecutionFailureSite::Coordinator);
            assert_eq!(failure.descriptor().descriptor.code.as_str(), public_code);
            assert_eq!(
                service.message(),
                format!("[{public_code}] pure compilation failed in its source domain")
            );
            assert_eq!(
                service.compile_control_error(),
                Some(CompileControlError::Source(retained))
            );
        }
    }
}
