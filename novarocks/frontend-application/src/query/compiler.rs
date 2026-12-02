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

//! Frontend-owned SQL admission and native assembly boundary.

use std::sync::Arc;

use crate::catalog_application::query_bindings::QueryTableBindingStore;
use crate::connector::connector_request_context_for_execution_on_runtime;
use crate::mv::domain::readiness::{MvCandidateReader, MvReadinessPort};
use crate::query_execution::compiler::query_catalog_service_snapshot;
use crate::query_execution::completion::PreparedQueryOperation;
use crate::query_execution::kernels::{
    QueryPreparationKernel, SystemTableQueryKernel, ViewExecutionKernel,
};
use crate::query_execution::planning::sql_compile_control_from_execution;
use novarocks_parser::ast::Query;
use novarocks_physical_plan::PipelineDopDomain;
use novarocks_proto_codec::lifecycle::QueryOptions;
use novarocks_query_application::admitted_query_context::{QueryExecutionContext, RequestContext};
use novarocks_spi::connector::{
    ConnectorIoAdmissionPort, ConnectorPlanningContext, MvStorageObservationPort,
};
use novarocks_sql::analyze_error::AnalyzeError;
use novarocks_sql::compiler::{
    ExplainLevel, SqlCompileError, SqlCompileIntent, SqlPlanningEnvironment, SqlSessionContext,
};

/// Application intent is supplied by the caller, never inferred from a
/// physical plan's column count. Wire installation remains a separate cut.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum FrontendQueryPurpose {
    ClientRows,
}

/// Preserves SQL analyze-domain facts until the session still has the original
/// SQL source required to render a user location.
#[derive(Debug)]
pub(crate) enum FrontendQueryCompilerError {
    Application(novarocks_query_application::session_error::QueryServiceError),
    Engine(String),
    Analyze(AnalyzeError),
    Source(novarocks_failure_contract::SharedFailureCause),
    Control(novarocks_type_contract::CompileControlError),
}

impl FrontendQueryCompilerError {
    pub(crate) fn from_compile(error: SqlCompileError) -> Self {
        match error {
            SqlCompileError::Analyze(error) => match error.control_error() {
                Some(control) => Self::Control(control),
                None => Self::Analyze(error),
            },
            SqlCompileError::Cancelled => {
                Self::Control(novarocks_type_contract::CompileControlError::Cancelled)
            }
            SqlCompileError::DeadlineExceeded => {
                Self::Control(novarocks_type_contract::CompileControlError::DeadlineExceeded)
            }
            SqlCompileError::ResourceExhausted => {
                Self::Control(novarocks_type_contract::CompileControlError::ResourceExhausted)
            }
            SqlCompileError::CompilationSource(source) => Self::from_source(source),
            error => Self::Engine(error.to_string()),
        }
    }
    pub(crate) fn from_encode(error: novarocks_plan_codec::PhysicalEncodeError) -> Self {
        match error {
            novarocks_plan_codec::PhysicalEncodeError::Control(error) => Self::Control(error),
            other => Self::Source(novarocks_failure_contract::SharedFailureCause::new(other)),
        }
    }
    pub(crate) fn from_completion(
        error: &novarocks_query_application::preparation::FinalPlanCompletionError,
    ) -> Self {
        use novarocks_query_application::preparation::FinalPlanCompletionError as E;
        match error {
            E::Cancelled { .. } => {
                Self::Control(novarocks_type_contract::CompileControlError::Cancelled)
            }
            E::DeadlineExceeded => {
                Self::Control(novarocks_type_contract::CompileControlError::DeadlineExceeded)
            }
            E::ResourceExhausted => {
                Self::Control(novarocks_type_contract::CompileControlError::ResourceExhausted)
            }
            E::Source { source } => Self::from_source(source.clone()),
            E::Analyze { error } => match error.control_error() {
                Some(control) => Self::Control(control),
                None => Self::Analyze(error.clone()),
            },
            error => Self::Engine(error.to_string()),
        }
    }

    fn from_source(source: novarocks_failure_contract::SharedFailureCause) -> Self {
        use novarocks_spi::connector::KeyedDocumentReadError;
        if matches!(
            source.downcast_ref::<KeyedDocumentReadError>(),
            Some(KeyedDocumentReadError::LegacyFormat { .. })
        ) {
            return Self::Application(
                novarocks_query_application::session_error::QueryServiceError::from_failure_cause(
                    source,
                ),
            );
        }
        Self::Source(source)
    }
}

impl From<String> for FrontendQueryCompilerError {
    fn from(error: String) -> Self {
        Self::Engine(error)
    }
}

#[derive(Clone)]
pub(crate) struct FrontendQueryCompiler {
    functions: Arc<novarocks_functions::EngineFunctionCatalog>,
    sealed_functions: Arc<novarocks_functions::PureEngineFunctionCatalog>,
    constant_policy: novarocks_functions::ConstantValidation,
    query: QueryPreparationKernel,
    view: ViewExecutionKernel,
    system_tables: SystemTableQueryKernel,
    runtime_metadata: Option<Arc<crate::system_tables::FrontendRuntimeMetadata>>,
    mv_readiness: Arc<MvReadinessPort>,
    mv_candidate_reader: MvCandidateReader,
    mv_storage_observation: Arc<dyn MvStorageObservationPort>,
    /// The bounded lane every owner that may reach a remote catalog answers
    /// on, so one slow catalog cannot stall the statement threads.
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
    timing: Option<novarocks_query_application::session_control::ClientQueryTiming>,
) -> novarocks_sql::compiler::SqlCompileControl {
    let Some(timing) = timing else {
        return control;
    };
    use novarocks_query_application::query_control::{ClientQueryEvent, ClientQueryTime};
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

impl FrontendQueryCompiler {
    pub(crate) fn validate_original_read_runtime(
        &self,
    ) -> Result<(), novarocks_workload_control::WorkError> {
        self.connector_blocking_io.validate_original_read_runtime()
    }
    pub(crate) fn connector_runtime(&self) -> &tokio::runtime::Handle {
        self.connector_blocking_io.runtime()
    }

    pub(crate) fn table_metadata_cpu(
        &self,
    ) -> Result<
        crate::query_execution::internal_result_cpu::InternalResultCpu,
        novarocks_workload_control::WorkError,
    > {
        self.connector_blocking_io.provider_creator_cpu()
    }

    pub(crate) fn new(
        functions: Arc<novarocks_functions::EngineFunctionCatalog>,
        query: QueryPreparationKernel,
        view: ViewExecutionKernel,
        system_tables: SystemTableQueryKernel,
        mv_readiness: Arc<MvReadinessPort>,
        mv_candidate_reader: MvCandidateReader,
        mv_storage_observation: Arc<dyn MvStorageObservationPort>,
        connector_blocking_io: crate::task_execution::blocking_io::ConnectorBlockingIoSupervisor,
        constant_policy: novarocks_functions::ConstantValidation,
        sealed_functions: Arc<novarocks_functions::PureEngineFunctionCatalog>,
    ) -> Self {
        Self {
            functions,
            sealed_functions,
            constant_policy,
            query,
            view,
            system_tables,
            runtime_metadata: None,
            mv_readiness,
            mv_candidate_reader,
            mv_storage_observation,
            connector_blocking_io,
        }
    }

    pub(crate) fn with_runtime_metadata(
        mut self,
        runtime_metadata: Option<Arc<crate::system_tables::FrontendRuntimeMetadata>>,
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
        staged: novarocks_query_application::sql::session::SessionSqlState,
        statement_time: novarocks_type_contract::StatementTimeEnvironment,
        registry: Arc<novarocks_query_application::sql::session::registry::SessionPropertyRegistry>,
        interpreter: Arc<crate::RequiredConstantInterpreter>,
        control: novarocks_sql::compiler::SqlCompileControl,
        scope: novarocks_workload_control::WorkScope,
        window: novarocks_workload_control::ResultWindowAlias,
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
        statement: novarocks_parser::ast::TrinoCreateCatalog,
        current_database: String,
        sql_semantics: novarocks_sql::sql_mode::SqlSemanticSettings,
        interpreter: Arc<crate::RequiredConstantInterpreter>,
        control: novarocks_sql::compiler::SqlCompileControl,
        scope: novarocks_workload_control::WorkScope,
        window: novarocks_workload_control::ResultWindowAlias,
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
        scope: novarocks_workload_control::WorkScope,
        window: novarocks_workload_control::ResultWindowAlias,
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
    ) -> Result<ConnectorPlanningContext, FrontendQueryCompilerError> {
        let request = connector_request_context_for_execution_on_runtime(
            options,
            execution,
            self.connector_blocking_io.runtime(),
        )?;
        ConnectorPlanningContext::try_from_request(request.with_io_admission(io))
            .map_err(|error| FrontendQueryCompilerError::Engine(error.to_string()))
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
        candidates: &[novarocks_spi::connector::ConnectorInstanceId],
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
        crate::query_execution::completion_facts::CompletionFactOwners::new(
            Arc::new(query_catalog_service_snapshot(&self.query)),
            self.query.catalog_application().cloned(),
            Arc::clone(self.query.typed_connector_control()),
            Arc::clone(self.query.unified_statistics()),
            self.mv_candidate_reader.clone(),
            Arc::clone(&self.mv_storage_observation),
            self.connector_blocking_io.clone(),
            Arc::clone(self.view.view_service()),
            self.system_tables.system_relations().clone(),
            Arc::clone(&self.mv_readiness),
            Arc::new(crate::RequiredConstantInterpreter::new(
                Arc::clone(&self.sealed_functions),
                self.constant_policy,
            )),
        )
        .with_runtime_metadata(self.runtime_metadata.clone())
        .with_mv_view_functions(Arc::clone(&self.functions), self.constant_policy)
    }

    /// Freeze the same per-instance driver width that request construction
    /// will resolve from these query options. Backend count governs placement.
    fn pipeline_dop_domain(
        options: Option<&QueryOptions>,
    ) -> Result<PipelineDopDomain, FrontendQueryCompilerError> {
        crate::query_execution::contract::completed_plan_dop_domain(options)
            .map_err(FrontendQueryCompilerError::Engine)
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
    detail: novarocks_query_application::sql::session::ExplainDetail,
) -> (ExplainLevel, bool) {
    use novarocks_query_application::sql::session::ExplainDetail;
    match detail {
        ExplainDetail::Normal => (ExplainLevel::Normal, false),
        ExplainDetail::Verbose => (ExplainLevel::Verbose, false),
        ExplainDetail::Costs => (ExplainLevel::Costs, false),
        ExplainDetail::Contract => (ExplainLevel::Contract, false),
        ExplainDetail::Logical => (ExplainLevel::Normal, true),
        ExplainDetail::LogicalVerbose => (ExplainLevel::Verbose, true),
        ExplainDetail::LogicalCosts => (ExplainLevel::Costs, true),
    }
}

pub(super) struct ExplainInput {
    pub(super) query: Box<Query>,
    mode: ExplainInputMode,
}

enum ExplainInputMode {
    SessionDetail,
    Analyze,
}

impl ExplainInput {
    pub(super) fn plan(query: Box<Query>) -> Self {
        Self {
            query,
            mode: ExplainInputMode::SessionDetail,
        }
    }

    pub(super) fn analyze(query: Box<Query>) -> Self {
        Self {
            query,
            mode: ExplainInputMode::Analyze,
        }
    }

    pub(super) fn is_analyze(&self) -> bool {
        matches!(self.mode, ExplainInputMode::Analyze)
    }

    fn display(
        &self,
        detail: novarocks_query_application::sql::session::ExplainDetail,
    ) -> (ExplainLevel, bool) {
        match self.mode {
            ExplainInputMode::SessionDetail => explain_detail_mode(detail),
            ExplainInputMode::Analyze => (ExplainLevel::Analyze, false),
        }
    }
}

#[cfg(test)]
mod compile_control_tests {
    use super::*;
    use novarocks_query_application::api::ExecutionFailurePresentation;
    use novarocks_type_contract::CompileControlError;

    fn service(
        error: FrontendQueryCompilerError,
    ) -> novarocks_query_application::session_error::QueryServiceError {
        super::super::routed_execution_service_error(super::super::routed_compiler_failure(
            error,
            "SELECT value",
        ))
    }

    #[test]
    fn original_repository_failure_keeps_its_domain_without_compile_provenance() {
        use novarocks_failure_contract::{FailureProjection, SharedFailureCause};
        use novarocks_query_application::session_error::QueryServiceError;
        let original =
            SharedFailureCause::new(novarocks_state_store_api::StateStoreOriginalUnsupported);
        let expected = original.failure_fact();
        let error = QueryServiceError::from_failure_cause(original.clone());
        let governed = service(FrontendQueryCompilerError::Application(error.clone()));
        let routed =
            super::super::routed_execution_service_error(super::super::routed_compiler_failure(
                FrontendQueryCompilerError::Application(error),
                "SELECT * FROM information_schema.materialized_views",
            ));
        for actual in [governed, routed] {
            assert_eq!(actual.failure_cause(), Some(&original));
            assert_eq!(actual.execution_failure().unwrap().fact(), expected);
            assert!(actual.compile_control_error().is_none());
        }
    }

    #[test]
    fn retired_mv_catalog_failure_keeps_the_exact_document_reason_and_detail() {
        use novarocks_spi::connector::{
            ConnectorError, ConnectorErrorKind, KeyedDocumentReadError,
        };
        let legacy = KeyedDocumentReadError::LegacyFormat {
            key: "novarocks.doc.v2.root.novarocks.mv".into(),
        };
        let connector = ConnectorError::from_domain_static(
            ConnectorErrorKind::Unsupported,
            legacy.clone(),
            "Retired MV persistence format supports DROP only",
        );
        let compile =
            crate::catalog_application::query_catalog::CatalogResolutionError::from_connector(
                connector,
            )
            .into_compile();
        let error = service(FrontendQueryCompilerError::from_compile(compile));
        let cause = error.failure_cause().unwrap();
        assert_eq!(
            cause.downcast_ref::<KeyedDocumentReadError>(),
            Some(&legacy)
        );
        assert!(
            error
                .message()
                .contains("Retired MV persistence format supports DROP only"),
        );
    }

    #[test]
    fn compilation_source_keeps_original_resource_fact_through_the_real_session_consumer() {
        use novarocks_failure_contract::FailureProjection;
        use novarocks_query_application::execution_error::ExecutionFailureSite;
        let domain = novarocks_functions::ConstantError::arrow_validation(
            arrow::error::ArrowError::MemoryError("provider-local allocation detail".into()),
        );
        let expected = domain.failure_fact();
        let sql_error = SqlCompileError::from(domain);
        let SqlCompileError::CompilationSource(source) = &sql_error else {
            panic!("the constant author must retain its source")
        };
        let original = source.clone();
        let error = FrontendQueryCompilerError::from_compile(sql_error);
        assert!(
            matches!(&error, FrontendQueryCompilerError::Source(actual) if actual == &original)
        );
        let routed = super::super::routed_compiler_failure(
            FrontendQueryCompilerError::from_compile(SqlCompileError::CompilationSource(
                original.clone(),
            )),
            "EXPLAIN SELECT value",
        );
        let super::super::RoutedExecutionError::Control(control) = routed else {
            panic!("the EXPLAIN consumer must retain its nominal source")
        };
        assert_eq!(control, CompileControlError::Source(original.clone()));
        let routed_service =
            novarocks_query_application::session_error::QueryServiceError::from_compile_control(
                control,
            );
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
        assert!(!service.message().contains("provider-local"));
    }

    #[test]
    fn actual_constant_limit_keeps_its_source_through_the_completion_session_consumer() {
        use arrow::datatypes::{DataType, Field};
        use novarocks_failure_contract::{FailureClass, FailureProjection, domain};
        use novarocks_query_application::execution_error::ExecutionFailureSite;
        use novarocks_query_application::preparation::FinalPlanCompletionError;
        let mut policy = novarocks_plan_codec::physical_package_v2::CONSTANT_POLICY_FIXTURE;
        policy.max_rows = 0;
        let cause = novarocks_functions::ConstantValue::from_i64(
            Arc::new(Field::new("value", DataType::Int64, false)),
            novarocks_functions::FunctionValueType::new(DataType::Int64, false),
            1,
            policy,
            novarocks_type_contract::CompilePhase::Validate,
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
            FrontendQueryCompilerError::from_compile(compile),
            FrontendQueryCompilerError::from_completion(&completion),
        ] {
            assert!(
                matches!(&error, FrontendQueryCompilerError::Source(source) if source == &original)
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
        use novarocks_failure_contract::FailureProjection;
        let domain = novarocks_functions::legacy_decimal::pow10_i128(39).unwrap_err();
        let expected = domain.failure_fact();
        let domain = novarocks_functions::ConstantError::from_domain(domain);
        let sql_error = SqlCompileError::from(domain);
        let service = service(FrontendQueryCompilerError::from_compile(sql_error));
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
        let service = service(FrontendQueryCompilerError::from_compile(
            SqlCompileError::Compilation("numeric overflow resource exhausted".into()),
        ));
        assert!(service.execution_failure().is_none());
        assert!(service.user_error().is_none());

        let sql = "SELECT missing";
        let error =
            AnalyzeError::unknown_column("unknown column", novarocks_parser::Span::new(7, 14));
        let expected = error.to_user_error(Some(sql));
        let service =
            super::super::routed_execution_service_error(super::super::routed_compiler_failure(
                FrontendQueryCompilerError::from_compile(SqlCompileError::Analyze(error)),
                sql,
            ));
        assert_eq!(service.user_error(), Some(&expected));
        assert!(service.execution_failure().is_none());
        assert!(service.user_error().unwrap().location().is_some());
    }

    #[test]
    fn encode_capability_refusal_preserves_the_client_engine_code() {
        use novarocks_failure_contract::{FailureClass, FailureProjection};
        for original in [
            novarocks_plan_codec::PhysicalEncodeError::UnsupportedCapability(
                "CTE multicast".into(),
            ),
            novarocks_plan_codec::PhysicalEncodeError::Invalid("unsupported diagnostic".into()),
        ] {
            let expected = original.failure_fact();
            let FrontendQueryCompilerError::Source(source) =
                FrontendQueryCompilerError::from_encode(original)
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
                    FrontendQueryCompilerError::Source(source),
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
                FrontendQueryCompilerError::from_compile(control.clone().into()),
                FrontendQueryCompilerError::from_encode(
                    novarocks_plan_codec::PhysicalEncodeError::Control(control.clone()),
                ),
                FrontendQueryCompilerError::from_compile(SqlCompileError::Analyze(
                    AnalyzeError::control(control.clone()),
                )),
            ];
            for error in errors {
                assert!(
                    matches!(error, FrontendQueryCompilerError::Control(actual) if actual == control)
                );
            }
            use novarocks_failure_contract::{FailureClass, FailureProjection};
            let original = novarocks_plan_codec::PhysicalEncodeError::Invalid(control.to_string());
            let expected = original.failure_fact();
            let FrontendQueryCompilerError::Source(source) =
                FrontendQueryCompilerError::from_encode(original)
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
            let service = service(FrontendQueryCompilerError::Source(source));
            assert_eq!(service.execution_failure().unwrap().fact(), expected);
            assert_ne!(
                service.kind(),
                novarocks_query_application::session_error::QueryServiceErrorKind::Interrupted
            );
            assert_ne!(
                service.kind(),
                novarocks_query_application::session_error::QueryServiceErrorKind::Timeout
            );
        }
    }
    #[test]
    fn comparison_source_survives_freeze_encode_and_the_actual_session_consumer() {
        use crate::query_execution::package_freeze::PackageFreezeError;
        use novarocks_failure_contract::{FailureClass, FailureProjection, SharedFailureCause};
        use novarocks_functions::ComparisonPrepareError;
        use novarocks_query_application::execution_error::ExecutionFailureSite;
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
            let encoded = novarocks_plan_codec::PhysicalEncodeError::from(
                PackageFreezeError::Semantics(PackageSemanticsError::PrimitiveSource {
                    source: original_source.clone(),
                    cast: None,
                }),
            );
            let error = FrontendQueryCompilerError::from_encode(encoded);
            let FrontendQueryCompilerError::Source(retained) = &error else {
                panic!("the encoded source must remain typed");
            };
            let retained = retained.clone();
            let Some(novarocks_plan_codec::PhysicalEncodeError::Source(freeze_source)) =
                retained.downcast_ref::<novarocks_plan_codec::PhysicalEncodeError>()
            else {
                panic!("retain the actual physical encode source");
            };
            let Some(PackageFreezeError::Semantics(PackageSemanticsError::PrimitiveSource {
                source: actual,
                cast: None,
            })) = freeze_source.downcast_ref::<PackageFreezeError>()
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
