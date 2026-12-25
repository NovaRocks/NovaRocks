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

//! Statement-specific reverse port for coordinator-local CTAS orchestration.
//!
//! The supervised CTAS Action owns the statement lifecycle. These authors
//! prepare SQL, preserve the exact execution context, and drive connector originals.
//! Opaque handles ensure the coordinator cannot inspect or reconstruct compiler,
//! writer, or connector-private staged-table state.

use std::any::Any;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use novarocks_connector_api::connector::{
    ConnectorControlPlanningPin, ConnectorMutationFailure, ConnectorStagedCreatePrepareOutcome,
    ConnectorStagedCreatePrepareRequest, ConnectorStagedCreatePublicationAdjudicationOutcome,
    ConnectorStagedCreatePublicationAdjudicationRequest, ConnectorStagedCreatePublishOutcome,
    ConnectorStagedCreatePublishRequest, ConnectorStagedCreateSession,
    ConnectorStagedCtasProperties, ConnectorStagedTableHandle, ConnectorStagedWritePlanningRequest,
    ConnectorStagedWriteProof, ConnectorWrite, ConnectorWriteAdmissionPurpose,
    ConnectorWriteInputRequest, ConnectorWriteIntent, ExternalMutationEvidence,
    ExternalMutationFinalization,
};
use novarocks_connector_types::{ConnectorColumnDefinition, CreatePolicy};
use novarocks_connector_types::{ConnectorTableIdentity, LakePublicationId};
use novarocks_user_error::UserError;

use crate::dml::error::DmlExecutionError;
use crate::query_execution::kernels::DmlExecutionKernel;
use novarocks_query::admitted_query_context::QueryExecutionContext;
use novarocks_query::execution_error::{ExecutionFailureInput, ExecutionFailureSite};
use novarocks_rpc_codec::lifecycle::QueryOptions;
use novarocks_sql::semantic::ObjectName;
use novarocks_sql_parser::ast::Query;
use novarocks_sql_parser::printer;

#[derive(Clone)]
pub struct CtasCommand {
    pub target_parts: Vec<String>,
    pub if_not_exists: bool,
    pub source: Query,
    pub(crate) storage: Arc<ConnectorStagedCtasProperties>,
}

pub enum CtasTargetPreflightOutcome {
    Ready(PreparedCtasTargetPreflight),
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CtasTargetPreflightFacts {
    pub connector_name: String,
    pub catalog_name: String,
    pub control_runtime_id: [u8; 16],
    pub capability_version: u32,
    pub target_namespace: String,
    pub target_table: String,
}

pub trait CtasPreparedTargetPreflight: Send + Sync {
    fn as_any(&self) -> &dyn Any;
}

pub struct PreparedCtasTargetPreflight {
    pub facts: CtasTargetPreflightFacts,
    pub handle: Arc<dyn CtasPreparedTargetPreflight>,
}

impl PreparedCtasTargetPreflight {
    pub(crate) fn staged_session(&self) -> Result<ConnectorStagedCreateSession, CtasFailure> {
        Ok(downcast_standard_preflight(self.handle.as_ref())?
            .staged_session
            .clone())
    }
}

pub(crate) struct CtasTargetBinding {
    target: crate::catalog_application::resolver::ResolvedTableTarget,
    planning: ConnectorControlPlanningPin,
}

impl CtasTargetBinding {
    pub(crate) fn governed_io_profile(
        &self,
        kernel: &DmlExecutionKernel,
    ) -> Result<
        novarocks_connector_api::connector::ConnectorMetadataMaintenanceIoProfile,
        CtasFailure,
    > {
        let stack = crate::connector::write_target::derive_write_stack_lease(
            kernel.connector_control_host(),
            &self.planning,
        )
        .map_err(internal_failure)?;
        stack.session().io_profile().map_err(connector_failure)
    }

    pub(crate) fn qualified_name(&self) -> String {
        format!(
            "{}.{}.{}",
            self.target.catalog, self.target.namespace, self.target.table
        )
    }

    pub(crate) fn read_binding(
        &self,
    ) -> Result<novarocks_query::api::CatalogTableReadBinding, novarocks_query::api::CommandError>
    {
        novarocks_query::api::CatalogTableReadBinding::try_new(
            ConnectorTableIdentity {
                catalog_name: self.planning.binding().descriptor().catalog_name.clone(),
                namespace: Arc::from(self.target.namespace.as_str()),
                table: Arc::from(self.target.table.as_str()),
            },
            self.planning.clone(),
        )
    }
}

pub trait CtasPreparedCatalogAction: Send + Sync {
    fn as_any(&self) -> &dyn Any;
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum CtasFailureKind {
    InvalidRequest,
    NotFound,
    AlreadyExists,
    Conflict,
    Unsupported,
    Cancelled,
    DeadlineExceeded,
    Unavailable,
    Internal,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CtasFailure {
    pub kind: CtasFailureKind,
    pub message: String,
    pub(crate) user_error: Option<CtasUserError>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) enum CtasUserError {
    Application(novarocks_query::session_error::QueryServiceError),
    Compilation(novarocks_execution_types::failure::SharedFailureCause),
    Analyze(novarocks_sql::analyze_error::AnalyzeError),
    Control(novarocks_scalar_types::CompileControlError),
}

impl std::fmt::Display for CtasFailure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.message)
    }
}
impl std::error::Error for CtasFailure {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match &self.user_error {
            Some(CtasUserError::Analyze(source)) => Some(source),
            Some(CtasUserError::Application(source)) => Some(source),
            Some(CtasUserError::Control(source)) => Some(source),
            Some(CtasUserError::Compilation(source)) => Some(source),
            None => None,
        }
    }
}
impl CtasFailure {
    /// Forward the exact runtime input or the compilation author's own fact.
    /// Compilation diagnostics remain in their original rich source; only a
    /// fixed safe description crosses the SQL boundary.
    pub(crate) fn execution_failure(&self) -> Option<ExecutionFailureInput> {
        use novarocks_execution_types::{SafeDetail, failure::FailureProjection};
        match self.user_error.as_ref()? {
            CtasUserError::Application(error) => error.execution_failure().cloned(),
            CtasUserError::Compilation(source) => Some(ExecutionFailureInput::new(
                source.failure_fact(),
                SafeDetail::truncating("pure SQL compilation failed in its source domain"),
                ExecutionFailureSite::Coordinator,
            )),
            CtasUserError::Analyze(_) | CtasUserError::Control(_) => None,
        }
    }

    /// Retains the typed failure until the CTAS statement boundary can render
    /// its parser-owned span against the original SQL source.
    fn analyze(error: novarocks_sql::analyze_error::AnalyzeError) -> Self {
        if let Some(control) = error.control_error() {
            return Self::control(control);
        }
        Self {
            kind: CtasFailureKind::InvalidRequest,
            message: error.message().to_string(),
            user_error: Some(CtasUserError::Analyze(error)),
        }
    }

    fn from_application(error: novarocks_query::session_error::QueryServiceError) -> Self {
        use novarocks_query::session_error::QueryServiceErrorKind;
        Self {
            kind: match error.kind() {
                QueryServiceErrorKind::Interrupted => CtasFailureKind::Cancelled,
                QueryServiceErrorKind::Timeout => CtasFailureKind::DeadlineExceeded,
                QueryServiceErrorKind::Unavailable => CtasFailureKind::Unavailable,
                _ => CtasFailureKind::Internal,
            },
            message: error.to_string(),
            user_error: Some(CtasUserError::Application(error)),
        }
    }

    fn from_compile(error: novarocks_sql::compiler::SqlCompileError) -> Self {
        use novarocks_scalar_types::CompileControlError;
        use novarocks_sql::compiler::SqlCompileError;
        match error {
            SqlCompileError::Cancelled => Self::control(CompileControlError::Cancelled),
            SqlCompileError::DeadlineExceeded => {
                Self::control(CompileControlError::DeadlineExceeded)
            }
            SqlCompileError::ResourceExhausted => {
                Self::control(CompileControlError::ResourceExhausted)
            }
            SqlCompileError::Analyze(error) => match error.control_error() {
                Some(error) => Self::control(error),
                None => Self::analyze(error),
            },
            SqlCompileError::CompilationSource(source) => Self {
                kind: CtasFailureKind::Internal,
                message: source.detail().to_owned(),
                user_error: Some(CtasUserError::Compilation(source)),
            },
            error @ (SqlCompileError::InvalidRequest(_) | SqlCompileError::Compilation(_)) => {
                internal_failure(error.to_string())
            }
        }
    }
    fn control(error: novarocks_scalar_types::CompileControlError) -> Self {
        Self {
            kind: CtasFailureKind::Internal,
            message: error.to_string(),
            user_error: Some(CtasUserError::Control(error)),
        }
    }
    pub(crate) fn application_error(
        &self,
    ) -> Option<&novarocks_query::session_error::QueryServiceError> {
        match &self.user_error {
            Some(CtasUserError::Application(error)) => Some(error),
            _ => None,
        }
    }

    pub(crate) fn compile_control_error(
        &self,
    ) -> Option<novarocks_scalar_types::CompileControlError> {
        match self.user_error.as_ref() {
            Some(CtasUserError::Control(error)) => Some(error.clone()),
            Some(CtasUserError::Application(error)) => error.compile_control_error(),
            Some(CtasUserError::Analyze(error)) => error.control_error(),
            Some(CtasUserError::Compilation(source)) => Some(
                novarocks_scalar_types::CompileControlError::Source(source.clone()),
            ),
            None => None,
        }
    }

    pub(crate) fn user_error(&self, source: Option<&str>) -> Option<UserError> {
        match self.user_error.as_ref()? {
            CtasUserError::Analyze(error) => Some(error.to_user_error(source)),
            CtasUserError::Application(_)
            | CtasUserError::Control(_)
            | CtasUserError::Compilation(_) => None,
        }
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct CtasPreparedSourceFacts {
    pub target_catalog: String,
    pub target_namespace: String,
    pub target_table: String,
    pub source_catalog: Option<String>,
    pub source_database: String,
    pub plan_digest: [u8; 32],
    pub schema_digest: [u8; 32],
    pub execution_identity: [u8; 32],
    pub output_columns: Vec<ConnectorColumnDefinition>,
}

#[derive(Clone)]
pub struct PrepareCtasSourceRequest {
    pub command: CtasCommand,
    pub current_catalog: Option<String>,
    pub current_database: String,
    pub query_options: Option<QueryOptions>,
    pub execution: QueryExecutionContext,
}

pub trait CtasPreparedSource: Send + Sync {
    fn as_any(&self) -> &dyn Any;
    fn execution_identity(&self) -> [u8; 32];
}

pub struct PreparedCtasSource {
    pub facts: CtasPreparedSourceFacts,
    pub handle: Arc<dyn CtasPreparedSource>,
}

/// Opaque target session. A concrete core implementation retains the same
/// exact fenced-publication lease, fence, ordinary writer handle, opaque
/// locator and proof for foreground stage, publish and abort.
pub trait CtasPreparedTarget: Send + Sync {
    fn as_any(&self) -> &dyn Any;
}

/// Crash-only CTAS target facts.  Unlike the legacy fenced facts, this is
/// deliberately only the exact staged-create identity that can reach the
/// single publish frontier.  It contains no branch, fence, locator or cleanup
/// authority.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct StandardCtasTargetFacts {
    pub connector_name: String,
    pub catalog_name: String,
    pub control_runtime_id: [u8; 16],
    pub publication_id: LakePublicationId,
    pub target_handle_digest: [u8; 32],
}

pub struct PreparedStandardCtasTarget {
    pub facts: StandardCtasTargetFacts,
    pub handle: Arc<dyn CtasPreparedTarget>,
}

pub struct PreparedStandardCtasCatalogAction {
    pub handle: Arc<dyn CtasPreparedCatalogAction>,
}

pub enum StandardCtasStageOutcome {
    Prepared {
        target: PreparedStandardCtasTarget,
    },
    AppliedButUnusable {
        receipt: novarocks_connector_api::connector::ConnectorStagedCreateReceipt,
        finalization: ExternalMutationFinalization,
    },
    KnownUncommitted {
        failure: CtasFailure,
    },
    CommitUnknown {
        failure: CtasFailure,
    },
}

pub enum StandardCtasPublishOutcome {
    Applied {
        finalization: ExternalMutationFinalization,
    },
    NoOp {
        finalization: ExternalMutationFinalization,
    },
    KnownUncommitted {
        failure: Box<CtasFailure>,
        cleanup: ExternalMutationFinalization,
    },
    CommitUnknown {
        failure: Box<CtasFailure>,
        evidence: ExternalMutationEvidence,
    },
}

/// The only same-statement observation permitted after the standard CTAS
/// publication call returned an exact `CommitUnknown` evidence carrier.
/// It cannot represent a negative result as cleanup or another publication.
pub enum StandardCtasPublicationAdjudicationOutcome {
    Published {
        finalization: ExternalMutationFinalization,
    },
    CommitUnknown {
        failure: Box<CtasFailure>,
    },
}

/// The standard staged-create path never carries a takeover fence. Keeping a
/// separate outcome type prevents the retired authority carrier from leaking
/// back into the crash-only CTAS frontier while legacy code is being removed.
///
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum StandardCtasWriteOutcome {
    Completed {
        write: ConnectorStagedWriteProof,
        execution_identity: [u8; 32],
    },
    KnownUncommitted {
        failure: Box<CtasFailure>,
    },
}

/// The typed CTAS entry borrows the same coordinator execution service and
/// statement Root that are already admitted by the protocol.
pub struct TrinoCtasInput {
    pub(crate) statement: novarocks_sql_parser::ast::TrinoCreateTableAsSelect,
    pub(crate) execution: crate::query::ctas_action::CtasExecutionInput,
    pub(crate) command: novarocks_query::api::CommandContext,
    pub(crate) deadline: Option<std::time::Instant>,
    pub(crate) cancellation: novarocks_query::cancellation::QueryCancellationView,
    pub(crate) compiler: crate::query::compiler::CoordinatorQueryCompiler,
    pub(crate) interpreter: Arc<crate::RequiredConstantInterpreter>,
}

pub struct CtasDescriptionInput<'a> {
    pub(crate) statement: novarocks_sql_parser::ast::TrinoCreateTableAsSelect,
    pub(crate) request: novarocks_query::admitted_query_context::RequestContext,
    pub(crate) command: novarocks_query::api::CommandContext,
    pub(crate) connector: novarocks_connector_api::connector::ConnectorRequestContext,
    pub(crate) source: Arc<str>,
    pub(crate) control: novarocks_sql::compiler::SqlCompileControl,
    pub(crate) parameters: Arc<novarocks_sql::compiler::SqlPreparedParameters>,
    pub(crate) compiler: crate::query::compiler::CoordinatorQueryCompiler,
    pub(crate) interpreter: Arc<crate::RequiredConstantInterpreter>,
    pub(crate) cpu: &'a crate::query_execution::completion_facts::CoordinatorPlanningCpuSource,
}

pub struct PreparedCtasDescription {
    pub(crate) query: Query,
    pub(crate) target: Option<crate::query::ctas_action::trino::CtasDescriptionTarget>,
}

pub type CtasDescriptionResult = Result<
    Result<PreparedCtasDescription, novarocks_query::session_error::QueryServiceError>,
    novarocks_query::api::StatementBackendHealthFailure,
>;

#[async_trait::async_trait]
pub trait CtasEngine: Send + Sync {
    async fn describe_ctas(&self, input: CtasDescriptionInput<'_>) -> CtasDescriptionResult;

    fn prepare_trino_statement_action(
        &self,
        _input: TrinoCtasInput,
    ) -> Result<
        Box<dyn novarocks_query::session_control::GovernedStatementAction>,
        novarocks_query::session_error::QueryServiceError,
    > {
        use novarocks_query::session_error::{QueryServiceError, QueryServiceErrorKind};
        Err(QueryServiceError::new(
            QueryServiceErrorKind::Unsupported,
            "connector does not support a governed typed CTAS statement action",
        ))
    }

    fn prepare_standard_ctas_target(
        &self,
        _source: &dyn CtasPreparedSource,
        _publication_id: LakePublicationId,
        _policy: CreatePolicy,
    ) -> Result<PreparedStandardCtasCatalogAction, CtasFailure> {
        Err(standard_ctas_unsupported())
    }

    fn prepare_standard_publish_ctas(
        &self,
        _target: &dyn CtasPreparedTarget,
        _publication_id: LakePublicationId,
        _write: ConnectorStagedWriteProof,
    ) -> Result<PreparedStandardCtasCatalogAction, CtasFailure> {
        Err(standard_ctas_unsupported())
    }
}

/// Private guard retained by the governed source and prepared write.
/// It preserves one execution identity and rejects a second computation claim.
pub(crate) struct CtasSourceExecutionGate {
    execution_identity: [u8; 32],
    executed: AtomicBool,
    source_artifact: Arc<dyn Any + Send + Sync>,
    retained_execution: Mutex<Option<QueryExecutionContext>>,
}

/// Pure CTAS source artifact. It retains the one optimized tree and the exact
/// scan bindings produced by analysis so target preparation cannot trigger a
/// second SQL compilation or a current-generation metadata lookup.
pub(crate) struct PlannedCtasSourceQuery {
    decimal_overflow_policy: novarocks_scalar_types::DecimalOverflowPolicy,
    source: novarocks_sql::planning::dml::DmlCtasSourcePlan,
    table_bindings: Arc<crate::catalog_application::query_bindings::QueryTableBindingStore>,
    optimizer_settings: novarocks_sql::compiler::SessionOptimizerSettings,
    workers: novarocks_sql::compiler::OptimizerWorkerCount,
}

enum CoreCtasCatalogActionKind {
    StandardStage {
        preflight: Box<CoreStandardCtasTargetPreflight>,
        request: Box<ConnectorStagedCreatePrepareRequest>,
        target_slot: Arc<Mutex<Option<Arc<CoreStandardCtasTargetSession>>>>,
    },
    StandardPublish {
        target: Arc<CoreStandardCtasTargetSession>,
        request: Box<ConnectorStagedCreatePublishRequest>,
    },
}

struct CoreCtasCatalogAction {
    kind: CoreCtasCatalogActionKind,
    call_started: AtomicBool,
}

impl CtasPreparedCatalogAction for CoreCtasCatalogAction {
    fn as_any(&self) -> &dyn Any {
        self
    }
}

impl CoreCtasCatalogAction {
    fn begin_call(&self) -> Result<(), CtasFailure> {
        self.call_started
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .map(|_| ())
            .map_err(|_| CtasFailure {
                kind: CtasFailureKind::InvalidRequest,
                message: "prepared CTAS catalog action has already been invoked".into(),
                user_error: None,
            })
    }
}

#[derive(Clone)]
struct CoreStandardCtasTargetPreflight {
    target: crate::catalog_application::resolver::ResolvedTableTarget,
    staged_session: ConnectorStagedCreateSession,
    /// Retained so the write session opens on the *same* control generation
    /// that staged the target. Re-acquiring the current one at write time could
    /// hand the session a runtime that never saw the staged create.
    planning_pin: novarocks_connector_api::connector::ConnectorControlPlanningPin,
    write: ConnectorWrite,
    target_catalog_properties: novarocks_connector_types::CatalogProperties,
}

impl CtasPreparedTargetPreflight for CoreStandardCtasTargetPreflight {
    fn as_any(&self) -> &dyn Any {
        self
    }
}

struct CorePreparedStandardCtasSource {
    gate: Arc<CtasSourceExecutionGate>,
    preflight: CoreStandardCtasTargetPreflight,
    command: CtasCommand,
    target: crate::catalog_application::resolver::ResolvedTableTarget,
    query_options: Option<QueryOptions>,
    connector_context: novarocks_connector_api::connector::ConnectorRequestContext,
    source_columns: Vec<novarocks_sql::planning::dml::DmlSourceColumn>,
    output_columns: Vec<ConnectorColumnDefinition>,
    target_session: Arc<Mutex<Option<Arc<CoreStandardCtasTargetSession>>>>,
    target_prepare_started: AtomicBool,
}

impl CtasPreparedSource for CorePreparedStandardCtasSource {
    fn as_any(&self) -> &dyn Any {
        self
    }

    fn execution_identity(&self) -> [u8; 32] {
        self.gate.execution_identity()
    }
}

struct CoreStandardCtasTargetSession {
    staged_session: ConnectorStagedCreateSession,
    write: ConnectorWrite,
    planning_pin: novarocks_connector_api::connector::ConnectorControlPlanningPin,
    target: crate::catalog_application::resolver::ResolvedTableTarget,
    handle: ConnectorStagedTableHandle,
    stage_receipt: novarocks_connector_api::connector::ConnectorStagedCreateReceipt,
    stage_finalization: ExternalMutationFinalization,
    publication_id: LakePublicationId,
    context: Mutex<novarocks_connector_api::connector::ConnectorRequestContext>,
    write_plan_started: AtomicBool,
    write_unknown_latched: AtomicBool,
    publish_started: AtomicBool,
}

impl CoreStandardCtasTargetSession {
    fn facts(&self) -> StandardCtasTargetFacts {
        StandardCtasTargetFacts {
            connector_name: "iceberg".to_string(),
            catalog_name: self.staged_session.catalog_name().as_str().to_string(),
            control_runtime_id: self.staged_session.control_runtime_id().to_bytes(),
            publication_id: self.publication_id,
            target_handle_digest: self.handle.digest(),
        }
    }

    fn prepare_publish(
        &self,
        publication_id: LakePublicationId,
        write: ConnectorStagedWriteProof,
    ) -> Result<ConnectorStagedCreatePublishRequest, CtasFailure> {
        if publication_id != self.publication_id {
            return Err(internal_failure(
                "standard CTAS publish changed its statement publication ID",
            ));
        }
        if self.write_unknown_latched.load(Ordering::Acquire) {
            return Err(CtasFailure {
                kind: CtasFailureKind::Unavailable,
                message: "standard CTAS writer outcome is unresolved; publication is forbidden"
                    .to_string(),
                user_error: None,
            });
        }
        if self
            .publish_started
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .is_err()
        {
            return Err(internal_failure(
                "standard CTAS publish has already been prepared",
            ));
        }
        Ok(ConnectorStagedCreatePublishRequest {
            operation_id: novarocks_connector_types::ConnectorMutationOperationId::from_bytes(
                publication_id.to_bytes(),
            ),
            handle: self.handle.clone(),
            write,
            payload: novarocks_connector_api::connector::ConnectorStagedCreatePublicationPayload::Ordinary,
            context: self
                .context
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .clone(),
        })
    }
}

impl CtasPreparedTarget for CoreStandardCtasTargetSession {
    fn as_any(&self) -> &dyn Any {
        self
    }
}

/// What a staged CTAS target lets its write do.
///
/// The target binds the original receipt or latches an unresolved write.
/// Session admission stays with the asynchronous target author.
trait CtasWriteTarget: Send + Sync {
    /// Bind the sealed writer receipt and transfer the attempt's terminal
    /// storage capability to staged-create publication.
    fn bind_write(
        &self,
        write: ConnectorStagedWriteProof,
        terminal_context: novarocks_connector_api::connector::ConnectorRequestContext,
    ) -> Result<(), novarocks_connector_types::ConnectorError>;

    fn mark_write_unknown(&self) -> Result<(), novarocks_connector_types::ConnectorError>;
}

impl CtasWriteTarget for CoreStandardCtasTargetSession {
    fn bind_write(
        &self,
        write: ConnectorStagedWriteProof,
        terminal_context: novarocks_connector_api::connector::ConnectorRequestContext,
    ) -> Result<(), novarocks_connector_types::ConnectorError> {
        self.staged_session.bind_write(self.handle.clone(), write)?;
        *self
            .context
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = terminal_context;
        Ok(())
    }

    fn mark_write_unknown(&self) -> Result<(), novarocks_connector_types::ConnectorError> {
        self.write_unknown_latched.store(true, Ordering::Release);
        self.staged_session.mark_write_unknown(&self.handle)
    }
}

impl CtasSourceExecutionGate {
    pub(crate) fn new(
        execution_identity: [u8; 32],
        source_artifact: Arc<dyn Any + Send + Sync>,
        execution: QueryExecutionContext,
    ) -> Self {
        Self {
            execution_identity,
            executed: AtomicBool::new(false),
            source_artifact,
            retained_execution: Mutex::new(Some(execution)),
        }
    }

    pub(crate) const fn execution_identity(&self) -> [u8; 32] {
        self.execution_identity
    }

    pub(crate) fn source_artifact(&self) -> &(dyn Any + Send + Sync) {
        self.source_artifact.as_ref()
    }

    fn execution_for_plan(&self) -> Result<QueryExecutionContext, CtasFailure> {
        self.retained_execution
            .lock()
            .map_err(|error| internal_failure(format!("CTAS execution context lock: {error}")))?
            .as_ref()
            .cloned()
            .ok_or_else(|| internal_failure("CTAS admitted execution context was already consumed"))
    }

    pub(crate) fn execute_once<T>(
        &self,
        expected_identity: [u8; 32],
        execute: impl FnOnce(&(dyn Any + Send + Sync), QueryExecutionContext) -> Result<T, CtasFailure>,
    ) -> Result<T, CtasFailure> {
        if expected_identity != self.execution_identity {
            return Err(internal_failure(
                "CTAS prepared write execution identity mismatch",
            ));
        }
        if self
            .executed
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .is_err()
        {
            return Err(internal_failure(
                "CTAS prepared source has already been executed",
            ));
        }
        let execution = self
            .retained_execution
            .lock()
            .map_err(|error| internal_failure(format!("CTAS execution context lock: {error}")))?
            .take()
            .ok_or_else(|| {
                internal_failure("CTAS admitted execution context was already consumed")
            })?;
        execute(self.source_artifact(), execution)
    }
}

#[allow(
    dead_code,
    reason = "Retained for staged query-execution DML recovery and connector wiring."
)]
pub(crate) fn mutation_failure(failure: ConnectorMutationFailure) -> CtasFailure {
    let kind = match failure.kind() {
        novarocks_connector_api::connector::ConnectorMutationFailureKind::InvalidRequest => {
            CtasFailureKind::InvalidRequest
        }
        novarocks_connector_api::connector::ConnectorMutationFailureKind::NotFound => {
            CtasFailureKind::NotFound
        }
        novarocks_connector_api::connector::ConnectorMutationFailureKind::AlreadyExists => {
            CtasFailureKind::AlreadyExists
        }
        novarocks_connector_api::connector::ConnectorMutationFailureKind::Conflict => {
            CtasFailureKind::Conflict
        }
        novarocks_connector_api::connector::ConnectorMutationFailureKind::Unsupported => {
            CtasFailureKind::Unsupported
        }
        novarocks_connector_api::connector::ConnectorMutationFailureKind::Cancelled => {
            CtasFailureKind::Cancelled
        }
        novarocks_connector_api::connector::ConnectorMutationFailureKind::DeadlineExceeded => {
            CtasFailureKind::DeadlineExceeded
        }
        novarocks_connector_api::connector::ConnectorMutationFailureKind::Unavailable => {
            CtasFailureKind::Unavailable
        }
        _ => CtasFailureKind::Internal,
    };
    CtasFailure {
        kind,
        message: failure.message().to_string(),
        user_error: Some(CtasUserError::Application(
            novarocks_query::session_error::QueryServiceError::from_failure_cause(
                match failure.connector_source() {
                    Some(original) => connector_original_cause(original.clone()),
                    None => novarocks_failure_types::SharedFailureCause::new(failure),
                },
            ),
        )),
    }
}

fn connector_original_cause(
    error: novarocks_connector_types::ConnectorError,
) -> novarocks_failure_types::SharedFailureCause {
    use novarocks_failure_types::SharedFailureCause;
    if let Some(original) = std::error::Error::source(&error)
        .and_then(|source| source.downcast_ref::<SharedFailureCause>())
    {
        return original.clone();
    }
    SharedFailureCause::new(error)
}
fn target_failure(
    error: crate::catalog_application::resolver::TargetResolutionError,
) -> CtasFailure {
    match error {
        crate::catalog_application::resolver::TargetResolutionError::Message(message) => {
            internal_failure(message)
        }
        crate::catalog_application::resolver::TargetResolutionError::Unsupported(error) => {
            connector_failure(error)
        }
    }
}
fn connector_failure(error: novarocks_connector_types::ConnectorError) -> CtasFailure {
    use novarocks_connector_types::ConnectorErrorKind;
    let kind = match error.kind() {
        ConnectorErrorKind::Interrupted => CtasFailureKind::Internal,
        ConnectorErrorKind::InvalidRequest => CtasFailureKind::InvalidRequest,
        ConnectorErrorKind::NotFound => CtasFailureKind::NotFound,
        ConnectorErrorKind::Unsupported => CtasFailureKind::Unsupported,
        ConnectorErrorKind::Cancelled => CtasFailureKind::Cancelled,
        ConnectorErrorKind::DeadlineExceeded => CtasFailureKind::DeadlineExceeded,
        ConnectorErrorKind::Unavailable => CtasFailureKind::Unavailable,
        ConnectorErrorKind::PermissionDenied
        | ConnectorErrorKind::ResourceExhausted
        | ConnectorErrorKind::CorruptData
        | ConnectorErrorKind::Internal => CtasFailureKind::Internal,
    };
    CtasFailure {
        kind,
        message: error.to_string(),
        user_error: Some(CtasUserError::Application(
            novarocks_query::session_error::QueryServiceError::from_failure_cause(
                connector_original_cause(error),
            ),
        )),
    }
}

fn internal_failure(message: impl Into<String>) -> CtasFailure {
    CtasFailure {
        kind: CtasFailureKind::Internal,
        message: message.into(),
        user_error: None,
    }
}

fn downcast_standard_source(
    source: &dyn CtasPreparedSource,
) -> Result<&CorePreparedStandardCtasSource, CtasFailure> {
    source
        .as_any()
        .downcast_ref::<CorePreparedStandardCtasSource>()
        .ok_or_else(|| {
            internal_failure("CTAS source handle does not belong to the standard core engine")
        })
}

fn downcast_standard_preflight(
    preflight: &dyn CtasPreparedTargetPreflight,
) -> Result<&CoreStandardCtasTargetPreflight, CtasFailure> {
    preflight
        .as_any()
        .downcast_ref::<CoreStandardCtasTargetPreflight>()
        .ok_or_else(|| {
            internal_failure("CTAS target preflight does not belong to the standard core engine")
        })
}

fn downcast_catalog_action(
    action: &dyn CtasPreparedCatalogAction,
) -> Result<&CoreCtasCatalogAction, CtasFailure> {
    action
        .as_any()
        .downcast_ref::<CoreCtasCatalogAction>()
        .ok_or_else(|| internal_failure("CTAS catalog action does not belong to the core engine"))
}

fn downcast_standard_target(
    target: &dyn CtasPreparedTarget,
) -> Result<&CoreStandardCtasTargetSession, CtasFailure> {
    target
        .as_any()
        .downcast_ref::<CoreStandardCtasTargetSession>()
        .ok_or_else(|| {
            internal_failure("CTAS target handle does not belong to the standard core engine")
        })
}

fn sha256(parts: &[&[u8]]) -> [u8; 32] {
    use sha2::{Digest, Sha256};
    let mut digest = Sha256::new();
    for part in parts {
        digest.update((part.len() as u64).to_be_bytes());
        digest.update(part);
    }
    digest.finalize().into()
}

/// Identify the source plan by everything that shaped it.
fn ctas_plan_digest(
    source_sql: &str,
    optimized_fingerprint: &[u8],
    settings_material: &[u8],
    workers: novarocks_sql::compiler::OptimizerWorkerCount,
    binding_material: &[u8],
) -> [u8; 32] {
    let workers = workers.get().map_or(0, std::num::NonZeroU32::get);
    sha256(&[
        b"novarocks.ctas-plan.v1",
        source_sql.as_bytes(),
        optimized_fingerprint,
        settings_material,
        &workers.to_be_bytes(),
        binding_material,
    ])
}

/// Close a staged target whose write never produced a publishable receipt.
///
/// The latch matters even though the publication would refuse anyway: a target
/// whose write is unresolved must not be aborted either, because aborting
/// deletes objects and this process no longer knows what the write left behind.
fn staged_write_failed(
    target: &dyn CtasWriteTarget,
    message: impl Into<String>,
) -> StandardCtasWriteOutcome {
    staged_write_failed_with_failure(
        target,
        CtasFailure {
            kind: CtasFailureKind::Unavailable,
            message: message.into(),
            user_error: None,
        },
    )
}

fn staged_write_failed_with_failure(
    target: &dyn CtasWriteTarget,
    mut failure: CtasFailure,
) -> StandardCtasWriteOutcome {
    // This is still the original pre-publication write-unknown latch. Its
    // business state does not replace an originating runtime failure input.
    failure.kind = CtasFailureKind::Unavailable;
    if let Err(error) = target.mark_write_unknown() {
        failure.message.push_str(&format!(
            "; standard CTAS target rejected write-unknown transition: {error}"
        ));
    }
    StandardCtasWriteOutcome::KnownUncommitted {
        failure: Box::new(failure),
    }
}

fn standard_ctas_unsupported() -> CtasFailure {
    CtasFailure {
        kind: CtasFailureKind::Unsupported,
        message: "connector does not support crash-only standard CTAS staged-create".to_string(),
        user_error: None,
    }
}

#[async_trait::async_trait]
impl CtasEngine for DmlExecutionKernel {
    async fn describe_ctas(&self, input: CtasDescriptionInput<'_>) -> CtasDescriptionResult {
        crate::query::ctas_action::trino::describe(self, input).await
    }

    fn prepare_trino_statement_action(
        &self,
        input: TrinoCtasInput,
    ) -> Result<
        Box<dyn novarocks_query::session_control::GovernedStatementAction>,
        novarocks_query::session_error::QueryServiceError,
    > {
        crate::query::ctas_action::trino::prepare(self.clone(), input)
    }

    fn prepare_standard_ctas_target(
        &self,
        source: &dyn CtasPreparedSource,
        publication_id: LakePublicationId,
        policy: CreatePolicy,
    ) -> Result<PreparedStandardCtasCatalogAction, CtasFailure> {
        let source = downcast_standard_source(source)?;
        if source
            .target_prepare_started
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .is_err()
        {
            return Err(CtasFailure {
                kind: CtasFailureKind::InvalidRequest,
                message: "standard CTAS target preparation has already been attempted".to_string(),
                user_error: None,
            });
        }
        let staged = &source.preflight.staged_session;
        let operation_id = novarocks_connector_types::ConnectorMutationOperationId::from_bytes(
            publication_id.to_bytes(),
        );
        let table = ConnectorTableIdentity {
            catalog_name: staged.catalog_name().clone(),
            namespace: Arc::from(source.target.namespace.as_str()),
            table: Arc::from(source.target.table.as_str()),
        };
        let columns = source.output_columns.clone();
        let context = source.connector_context.clone();
        let request = staged
            .prepare_typed_request(
                publication_id,
                operation_id,
                table,
                columns,
                source.command.storage.clone(),
                policy,
                context,
            )
            .map_err(connector_failure)?;
        Ok(PreparedStandardCtasCatalogAction {
            handle: Arc::new(CoreCtasCatalogAction {
                kind: CoreCtasCatalogActionKind::StandardStage {
                    preflight: Box::new(source.preflight.clone()),
                    request: Box::new(request),
                    target_slot: Arc::clone(&source.target_session),
                },
                call_started: AtomicBool::new(false),
            }),
        })
    }

    fn prepare_standard_publish_ctas(
        &self,
        target: &dyn CtasPreparedTarget,
        publication_id: LakePublicationId,
        write: ConnectorStagedWriteProof,
    ) -> Result<PreparedStandardCtasCatalogAction, CtasFailure> {
        let target = downcast_standard_target(target)?;
        let request = target.prepare_publish(publication_id, write)?;
        Ok(PreparedStandardCtasCatalogAction {
            handle: Arc::new(CoreCtasCatalogAction {
                kind: CoreCtasCatalogActionKind::StandardPublish {
                    target: Arc::new(CoreStandardCtasTargetSession {
                        staged_session: target.staged_session.clone(),
                        write: target.write.clone(),
                        planning_pin: target.planning_pin.clone(),
                        target: target.target.clone(),
                        handle: target.handle.clone(),
                        stage_receipt: target.stage_receipt.clone(),
                        stage_finalization: target.stage_finalization.clone(),
                        publication_id: target.publication_id,
                        context: Mutex::new(
                            target
                                .context
                                .lock()
                                .unwrap_or_else(std::sync::PoisonError::into_inner)
                                .clone(),
                        ),
                        write_plan_started: AtomicBool::new(true),
                        write_unknown_latched: AtomicBool::new(
                            target.write_unknown_latched.load(Ordering::Acquire),
                        ),
                        publish_started: AtomicBool::new(true),
                    }),
                    request: Box::new(request),
                },
                call_started: AtomicBool::new(false),
            }),
        })
    }
}

async fn plan_query_for_ctas_source_async(
    state: &DmlExecutionKernel,
    current_catalog: Option<&str>,
    current_database: &str,
    query: &Query,
    execution: &QueryExecutionContext,
    connector_context: &novarocks_connector_api::connector::ConnectorRequestContext,
    connector_source: &crate::query_execution::completion_facts::CoordinatorCompletionCustody,
) -> Result<PlannedCtasSourceQuery, CtasFailure> {
    let table_bindings = Arc::new(
        crate::catalog_application::query_bindings::QueryTableBindingStore::try_new()
            .map_err(internal_failure)?,
    );
    let capacity = execution.result_capacity().cloned().ok_or_else(|| {
        internal_failure("async CTAS source requires the original admitted result capacity")
    })?;
    let scope = crate::query_execution::completion_facts::StatementFactScope::binding_only(
        execution.view_owners(),
        Arc::clone(&table_bindings),
        connector_context.clone(),
        current_catalog,
        capacity.scope(),
        capacity.clone(),
    )
    .map_err(|error| internal_failure(error.to_string()))?;
    crate::query_execution::completion_facts::install_coordinator_fact_source(
        connector_source,
        state.completion_fact_owners().map_err(internal_failure)?,
        scope.with_snapshot_planning_owned(
            crate::query_execution::planning::sql_compile_control_from_execution(execution),
            execution.cancellation().clone(),
        ),
        crate::query_execution::compiler::connector_session(connector_context)
            .map_err(internal_failure)?,
        Arc::clone(execution.session_property_inputs()),
    )
    .map_err(internal_failure)?;
    let compile_control =
        crate::query_execution::planning::sql_compile_control_from_execution(execution);
    let qualifications = crate::query_execution::compiler::observe_dml_catalog_qualifications(
        query,
        current_catalog,
        current_database,
        &compile_control,
        table_bindings.as_ref(),
        state.catalog_application().map(Arc::as_ref),
    )
    .map_err(CtasFailure::from_compile)?;
    let mut preparation =
        novarocks_sql::compiler::SqlDmlCatalogPreparation::try_new_for_intent_with_qualifications(
            execution.sql_statement_input(Box::new(query.clone()), false),
            novarocks_sql::compiler::SqlSessionContext {
                sql_semantics: execution.sql_semantics().clone(),
                current_catalog: current_catalog.map(str::to_string),
                current_database: current_database.to_string(),
                optimizer_settings: execution.optimizer_settings().clone(),
            },
            compile_control.clone(),
            novarocks_sql::compiler::SqlCompileIntent::IcebergWrite {
                root_distribution: novarocks_sql::compiler::RootDistributionRequirement::Any,
            },
            qualifications,
        )
        .map_err(CtasFailure::from_compile)?;
    while !preparation.needs().is_empty() {
        let facts = connector_source
            .resolve_catalog_relations(preparation.needs())
            .await
            .map_err(CtasFailure::from_compile)?;
        preparation = preparation
            .continue_catalog(facts.into_boxed_slice())
            .map_err(CtasFailure::from_compile)?;
    }
    let bound = connector_source
        .bind_dml_source(
            preparation,
            state.function_catalog().as_ref(),
            Arc::clone(state.sealed_functions()),
            state.constant_policy(),
        )
        .await
        .map_err(CtasFailure::from_compile)?;
    let workers = crate::query_execution::planning::wait_for_workers(execution)
        .await
        .map_err(CtasFailure::from_application)?;
    execution
        .cancellation()
        .within_planning_limit(
            async {
                let analyzed = bound.plan().map_err(CtasFailure::from_compile)?;
    let statistics =
        crate::query_execution::planning::statistics::QueryStatisticsContext::from_statistics_resolver_with_bindings_async(
            state,
            Arc::clone(&table_bindings),
            connector_context,
        ).await
        .map_err(internal_failure)?;
    let optimize_request = novarocks_sql::compiler::SqlOptimizeRequest::new(
        analyzed,
        &statistics,
        workers,
        compile_control,
    );
    let decimal_overflow_policy = optimize_request.decimal_overflow_policy();
    let source = novarocks_sql::planning::dml::compile_ctas_source(optimize_request)
        .map_err(CtasFailure::from_compile)?;
    Ok(PlannedCtasSourceQuery {
        decimal_overflow_policy,
        source,
        table_bindings,
        optimizer_settings: execution.optimizer_settings().clone(),
        workers,
    })
            },
            CtasFailure::from_compile,
        )
        .await
}

async fn prepare_planned_ctas_connector_write_async(
    state: &DmlExecutionKernel,
    planned: &PlannedCtasSourceQuery,
    target: &CoreStandardCtasTargetSession,
    execution: &QueryExecutionContext,
    query_options: Option<QueryOptions>,
    _connector_context: &novarocks_connector_api::connector::ConnectorRequestContext,
    session: Arc<crate::query_execution::write_session::ConnectorWriteSession>,
    connector_source: &crate::query_execution::completion_facts::CoordinatorCompletionCustody,
) -> Result<
    crate::query_execution::compiler::PreparedDmlWriteAssembly,
    crate::dml::error::DmlExecutionError,
> {
    execution
        .cancellation()
        .within_planning_limit(
            async {
                let completion_control =
                    crate::query_execution::planning::sql_compile_control_from_execution(execution);
                let write_target = session.sole_target()?;
                let write_target_ordinal = write_target.ordinal();
                let target_binding =
        crate::query_execution::planning::write_sink::admit_session_connector_write_target(
            planned.table_bindings.as_ref(),
            novarocks_sql::planning::query_execution::FrozenConnectorScanIdentity::new(
                target.target.catalog.clone(),
                target.target.namespace.clone(),
                target.target.table.clone(),
            ),
            write_target,
            target.planning_pin.clone(),
        )?;
                let sink =
        crate::query_execution::planning::write_sink::dml_write_plan_input_for_admitted_target(
            planned.table_bindings.as_ref(),
            target_binding,
            novarocks_sql::planning::dml::DmlWriteSinkMode::Data,
            novarocks_sql::planning::dml::ConnectorWriteInputBinding::RootOutputByOrdinal,
        )?;

                let (mut completion, needs) =
                    novarocks_sql::planning::dml::begin_final_ctas_connector_write_plan(
                        &planned.source,
                        sink,
                        write_target_ordinal,
                        session
                            .statistics_requirements(write_target_ordinal)
                            .map_err(|error| error.to_string())?,
                        &planned.optimizer_settings,
                        planned.decimal_overflow_policy,
                        &completion_control,
                    )?;
                let access_sink = novarocks_query::preparation::ReadAccessSink::new();
                let facts = connector_source
                    .resolve_connector_reads(&needs, &access_sink)
                    .await?;
                let system_facts = connector_source
                    .resolve_write_snapshots(completion.system_table_needs())
                    .await
                    .map_err(crate::dml::error::DmlExecutionError::from_compile)?;
                completion
                    .install_system_tables(system_facts.into_boxed_slice(), &completion_control)
                    .map_err(crate::dml::error::DmlExecutionError::from_compile)?;
                connector_source
                    .close()
                    .await
                    .map_err(|error| format!("{}: {}", error.detail(), error.cause()))?;
                let access = access_sink
                    .try_into_access()
                    .map_err(|(error, _returned)| error.to_string())?;
                let reads =
                    novarocks_sql::planning::dml::DmlFinalizedConnectorReadSet::try_new(facts)?;
                let targets = novarocks_sql::planning::dml::DmlFinalizedWriteTargetSet::try_new([
                    novarocks_sql::planning::dml::DmlFinalizedWriteTarget {
                        ordinal: write_target_ordinal,
                        handle: session
                            .writer_payload(write_target_ordinal)
                            .map_err(|error| error.to_string())?,
                    },
                ])?;
                let version = crate::query_execution::physical_encoding::mint_plan_version();
                let plan = completion.finish(
                    version,
                    crate::query_execution::contract::completed_plan_dop_domain(
                        query_options.as_ref(),
                    )?,
                    reads,
                    targets,
                    &completion_control,
                )?;
                let candidate =
                    novarocks_query::preparation::CompletedPhysicalPlanCandidate::for_sql_program(
                        plan,
                        &completion_control,
                    )
                    .and_then(|candidate| {
                        candidate.freeze_root_output(
                            novarocks_result_types::FrozenRootOutput::InternalFacts(
                                novarocks_result_types::InternalResultDomain::PreparedWriteCommitV1,
                            ),
                        )
                    })
                    .map_err(crate::dml::error::DmlExecutionError::from_completion)?;
                let paired = novarocks_query::preparation::CompletedPlanWithAccess::try_pair(
                    candidate, access,
                )
                .map_err(|(error, _returned)| error.to_string())?;
                let encoded = crate::query_execution::physical_encoding::encode_completed_plan(
                    paired,
                    state.static_plan_carrier(),
                    Some(
                        &crate::query_execution::physical_encoding::WriteTargetFacts {
                            session: session.as_ref(),
                        },
                    ),
                    &completion_control,
                    crate::query_execution::physical_encoding::encoding_capacity(execution)?,
                )?;
                Ok(
                    crate::query_execution::compiler::PreparedDmlWriteAssembly::new(
                        encoded,
                        version,
                        query_options,
                        session,
                    )?,
                )
            },
            crate::dml::error::DmlExecutionError::from_compile,
        )
        .await
}

impl CoreStandardCtasTargetSession {
    async fn begin_write_session_async(
        &self,
        host: &novarocks_catalog::ConnectorControlHost,
        source_columns: &[novarocks_sql::planning::dml::DmlSourceColumn],
        context: novarocks_connector_api::connector::ConnectorRequestContext,
        receiving: &crate::query_execution::write_session::WriteBeginReceiving,
    ) -> Result<Arc<crate::query_execution::write_session::ConnectorWriteSession>, CtasFailure>
    {
        if self.write_unknown_latched.load(Ordering::Acquire) {
            return Err(CtasFailure {
                kind: CtasFailureKind::Unavailable,
                message: "standard CTAS writer outcome is unresolved".to_string(),
                user_error: None,
            });
        }
        if self
            .write_plan_started
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .is_err()
        {
            return Err(internal_failure(
                "standard CTAS staged target write has already been prepared",
            ));
        }
        // The staged target vends the opaque table facts the session opens on.
        // This is the only way to reach them: the catalog will not know this
        // table until the publication commits.
        let binding = self
            .staged_session
            .plan_write(ConnectorStagedWritePlanningRequest {
                handle: self.handle.clone(),
                context,
            })
            .map_err(connector_failure)?;
        let stack =
            crate::connector::write_target::derive_write_stack_lease(host, &self.planning_pin)
                .map_err(internal_failure)?;
        let request = novarocks_connector_api::connector::write_stack::ConnectorWriteBeginRequest {
            catalog_session: Default::default(),
            table: Arc::from(format!("{}.{}", self.target.namespace, self.target.table).as_str()),
            target_ref: novarocks_connector_api::connector::ConnectorWriteTargetRef::main(),
            intent: ConnectorWriteIntent::Append,
            purpose: ConnectorWriteAdmissionPurpose::OrdinaryDml,
            input: ConnectorWriteInputRequest::Data {
                fields: if source_columns.iter().any(
                    novarocks_sql::planning::dml::DmlSourceColumn::uses_connector_write_projection,
                ) {
                    // The staged connector owns the complete writer and storage
                    // type. Bind the SQL source to that signed declaration.
                    Vec::new()
                } else {
                    crate::query_execution::dml::iceberg_ctas::source_columns_to_write_fields(
                        source_columns,
                    )
                    .map_err(connector_failure)?
                },
            },
            base: None,
            flavor:
                novarocks_connector_api::connector::write_stack::ConnectorWriteSessionFlavor::StagedCreate(
                    binding.table().clone(),
                ),
            context: binding.context().clone(),
        };
        let properties = self.write.catalog_properties().cloned().ok_or_else(|| {
            internal_failure("connector write lease has no immutable catalog runtime identity")
        })?;
        crate::query_execution::write_session::ConnectorWriteSession::begin_async_in(
            stack, properties, request, receiving,
        )
        .await
        .map_err(connector_failure)
    }
}

impl DmlExecutionKernel {
    pub(crate) fn retain_governed_ctas_target(
        &self,
        name: &ObjectName,
        current_catalog: Option<&str>,
        current_database: &str,
    ) -> Result<CtasTargetBinding, CtasFailure> {
        let target = crate::catalog_application::resolver::resolve_table_target(
            self,
            name,
            current_catalog,
            current_database,
        )
        .map_err(target_failure)?;
        let catalog_name = novarocks_connector_types::CatalogName::parse(&target.catalog)
            .map_err(|error| connector_failure(error.into()))?;
        let planning = self
            .connector_control()
            .acquire_current(&catalog_name)
            .map_err(connector_failure)?;
        Ok(CtasTargetBinding { target, planning })
    }

    pub(crate) fn preflight_governed_ctas_binding(
        &self,
        target: CtasTargetBinding,
    ) -> Result<CtasTargetPreflightOutcome, CtasFailure> {
        let CtasTargetBinding { target, planning } = target;
        // The standard staged-create capability is the only mutation
        // authority.  Acquiring it before source planning preserves the
        // unsupported-at-zero-side-effect boundary.
        let staged_session = planning
            .derive_staged_create_lease()
            .map_err(connector_failure)?;
        let write = planning.derive_write_lease().map_err(connector_failure)?;
        if !staged_session.matches_write_lease(&write) {
            return Err(internal_failure(
                "standard CTAS staged-create and writer leases do not share one exact generation",
            ));
        }
        // The typed entry can finish an initial IF NOT EXISTS probe early.
        // An absent result from that probe does not settle the later race;
        // the staged Connector still enforces the original publication policy.
        let binding = planning.binding();
        let target_catalog_properties = binding
            .catalog_properties()
            .map_err(connector_failure)?
            .clone();
        Ok(CtasTargetPreflightOutcome::Ready(
            PreparedCtasTargetPreflight {
                facts: CtasTargetPreflightFacts {
                    connector_name: binding.descriptor().connector_name.as_str().to_string(),
                    catalog_name: binding.descriptor().catalog_name.as_str().to_string(),
                    control_runtime_id: staged_session.control_runtime_id().to_bytes(),
                    capability_version:
                        novarocks_connector_api::connector::CONNECTOR_STAGED_CREATE_CONTRACT_VERSION,
                    target_namespace: target.namespace.clone(),
                    target_table: target.table.clone(),
                },
                handle: Arc::new(CoreStandardCtasTargetPreflight {
                    target,
                    staged_session,
                    planning_pin: planning.clone(),
                    write,
                    target_catalog_properties,
                }),
            },
        ))
    }

    async fn prepare_governed_ctas_source_original(
        &self,
        preflight: &dyn CtasPreparedTargetPreflight,
        request: PrepareCtasSourceRequest,
        connector_context: novarocks_connector_api::connector::ConnectorRequestContext,
        connector_source: &crate::query_execution::completion_facts::CoordinatorCompletionCustody,
    ) -> Result<PreparedCtasSource, CtasFailure> {
        let preflight = downcast_standard_preflight(preflight)?;
        let target = crate::catalog_application::resolver::resolve_table_target(
            self,
            &ObjectName {
                parts: request.command.target_parts.clone(),
            },
            request.current_catalog.as_deref(),
            &request.current_database,
        )
        .map_err(target_failure)?;
        if target != preflight.target {
            return Err(CtasFailure {
                kind: CtasFailureKind::InvalidRequest,
                message: "standard CTAS source target does not match its exact preflight"
                    .to_string(),
                user_error: None,
            });
        }
        let connector_context = connector_context
            .with_vended_credential_lease_collection(preflight.target_catalog_properties.clone())
            .map_err(|error| internal_failure(error.to_string()))?;
        let planned = plan_query_for_ctas_source_async(
            self,
            request.current_catalog.as_deref(),
            &request.current_database,
            &request.command.source,
            &request.execution,
            &connector_context,
            connector_source,
        )
        .await?;
        if planned.source.has_private_output_domain() {
            return Err(internal_failure(
                "CTAS source contains an unsupported internal opaque value domain",
            ));
        }
        let source_columns = planned.source.output_columns();
        if source_columns.is_empty() {
            return Err(CtasFailure {
                kind: CtasFailureKind::InvalidRequest,
                message: "CTAS source has no output columns".to_string(),
                user_error: None,
            });
        }
        crate::query_execution::dml::iceberg_ctas::validate_source_domains(&source_columns)
            .map_err(internal_failure)?;
        let output_schema = Arc::new(arrow::datatypes::Schema::new(
            source_columns
                .iter()
                .map(|column| {
                    arrow::datatypes::Field::new(
                        &column.name,
                        column.value_type.data_type().clone(),
                        column.value_type.nullable(),
                    )
                })
                .collect::<Vec<_>>(),
        ));
        let table_columns =
            crate::query_execution::dml::iceberg_ctas::source_columns_to_table_column_defs(
                &source_columns,
            )
            .map_err(internal_failure)?;
        let output_columns = table_columns
            .iter()
            .map(crate::catalog_application::statement::connector_column)
            .collect::<Result<Vec<_>, _>>()
            .map_err(internal_failure)?;
        let schema_text = format!("{output_schema:?}");
        let optimized_fingerprint = planned.source.capture_fingerprint();
        let settings_material =
            novarocks_sql::planning::dml::optimizer_settings_stable_digest_material(
                &planned.optimizer_settings,
            );
        let binding_material = planned.table_bindings.stable_digest_material();
        let execution_nonce = uuid::Uuid::now_v7();
        let execution_identity =
            sha256(&[b"novarocks.ctas-execution.v1", execution_nonce.as_bytes()]);
        let source_sql = printer::print_query(&request.command.source)
            .map_err(|error| internal_failure(error.to_string()))?;
        let plan_digest = ctas_plan_digest(
            &source_sql,
            &optimized_fingerprint,
            &settings_material,
            planned.workers,
            &binding_material,
        );
        let schema_digest = sha256(&[schema_text.as_bytes()]);
        let gate = Arc::new(CtasSourceExecutionGate::new(
            execution_identity,
            Arc::new(planned),
            request.execution,
        ));
        Ok(PreparedCtasSource {
            facts: CtasPreparedSourceFacts {
                target_catalog: target.catalog.clone(),
                target_namespace: target.namespace.clone(),
                target_table: target.table.clone(),
                source_catalog: request.current_catalog.clone(),
                source_database: request.current_database.clone(),
                plan_digest,
                schema_digest,
                execution_identity,
                output_columns: output_columns.clone(),
            },
            handle: Arc::new(CorePreparedStandardCtasSource {
                gate,
                preflight: preflight.clone(),
                command: request.command,
                target,
                query_options: request.query_options,
                connector_context,
                source_columns,
                output_columns,
                target_session: Arc::new(Mutex::new(None)),
                target_prepare_started: AtomicBool::new(false),
            }),
        })
    }

    pub(crate) async fn stage_governed_ctas_target_async(
        &self,
        action: &dyn CtasPreparedCatalogAction,
        receiving: &GovernedCtasControlReceiving,
    ) -> Result<StandardCtasStageOutcome, CtasFailure> {
        let action = downcast_catalog_action(action)?;
        let CoreCtasCatalogActionKind::StandardStage {
            preflight,
            request,
            target_slot,
        } = &action.kind
        else {
            return Err(internal_failure(
                "CTAS catalog action is not a standard stage action",
            ));
        };
        action.begin_call()?;
        match preflight
            .staged_session
            .prepare_async(request.as_ref().clone(), &receiving.stage)
            .await
            .map_err(connector_failure)?
        {
            ConnectorStagedCreatePrepareOutcome::Prepared {
                handle,
                receipt,
                finalization,
            } => {
                let target = Arc::new(CoreStandardCtasTargetSession {
                    staged_session: preflight.staged_session.clone(),
                    write: preflight.write.clone(),
                    planning_pin: preflight.planning_pin.clone(),
                    target: preflight.target.clone(),
                    handle,
                    stage_receipt: receipt.clone(),
                    stage_finalization: finalization.clone(),
                    publication_id: request.publication_id,
                    context: Mutex::new(request.context.clone()),
                    write_plan_started: AtomicBool::new(false),
                    write_unknown_latched: AtomicBool::new(false),
                    publish_started: AtomicBool::new(false),
                });
                *target_slot
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(Arc::clone(&target));
                Ok(StandardCtasStageOutcome::Prepared {
                    target: PreparedStandardCtasTarget {
                        facts: target.facts(),
                        handle: target,
                    },
                })
            }
            ConnectorStagedCreatePrepareOutcome::Conflict { failure }
            | ConnectorStagedCreatePrepareOutcome::KnownUncommitted { failure } => {
                Ok(StandardCtasStageOutcome::KnownUncommitted {
                    failure: mutation_failure(failure),
                })
            }
            ConnectorStagedCreatePrepareOutcome::CommitUnknown { failure, .. } => {
                Ok(StandardCtasStageOutcome::CommitUnknown {
                    failure: mutation_failure(failure),
                })
            }
            ConnectorStagedCreatePrepareOutcome::AppliedButUnusable {
                receipt,
                finalization,
            } => Ok(StandardCtasStageOutcome::AppliedButUnusable {
                receipt,
                finalization,
            }),
        }
    }

    pub(crate) async fn publish_governed_ctas_async(
        &self,
        action: &dyn CtasPreparedCatalogAction,
        receiving: &GovernedCtasControlReceiving,
    ) -> Result<StandardCtasPublishOutcome, CtasFailure> {
        let action = downcast_catalog_action(action)?;
        let CoreCtasCatalogActionKind::StandardPublish { target, request } = &action.kind else {
            return Err(internal_failure(
                "CTAS catalog action is not a standard publish action",
            ));
        };
        // This is the once-call guard, not evidence of an external send.
        action.begin_call()?;
        let execution = match target
            .staged_session
            .begin_publish_original(request.as_ref().clone(), &receiving.publication_original)
        {
            Ok(execution) => execution,
            Err(error) => {
                // This exact factory is pure validation/construction, with no
                // F or send. Do not infer this fact from an empty observer.
                receiving
                    .publication_factory_refused
                    .store(true, Ordering::Release);
                return Err(connector_failure(error));
            }
        };
        {
            let mut slot = receiving
                .publication_execution
                .lock()
                .unwrap_or_else(|p| p.into_inner());
            assert!(slot.is_none(), "one original CTAS publication execution");
            *slot = Some(execution);
        }
        std::future::poll_fn(|cx| {
            let result = receiving.poll_publication_result(cx);
            // Cache the exact original finite Context, never a new grant. The
            // previous Context is destroyed after releasing its storage lock.
            if !receiving
                .publication_context_received
                .load(Ordering::Acquire)
                && let Some(Ok(context)) = receiving
                    .publication_original
                    .observation()
                    .finalization_context()
            {
                let previous = {
                    let mut slot = target.context.lock().unwrap_or_else(|p| p.into_inner());
                    std::mem::replace(&mut *slot, context)
                };
                receiving
                    .publication_context_received
                    .store(true, Ordering::Release);
                drop(previous);
            }
            result
        })
        .await
    }

    pub(crate) async fn adjudicate_governed_ctas_publication_async(
        &self,
        target: &dyn CtasPreparedTarget,
        evidence: ExternalMutationEvidence,
        receiving: &GovernedCtasControlReceiving,
    ) -> Result<StandardCtasPublicationAdjudicationOutcome, CtasFailure> {
        let target = downcast_standard_target(target)?;
        let context = {
            target
                .context
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .clone()
        };
        let outcome = target
            .staged_session
            .adjudicate_publication_async(
                ConnectorStagedCreatePublicationAdjudicationRequest {
                    target_operation_id:
                        novarocks_connector_api::connector::ConnectorStagedCreateOperationId::from_bytes(
                            target.publication_id.to_bytes(),
                        ),
                    evidence,
                    context,
                },
                &receiving.adjudication,
            )
            .await
            .map_err(connector_failure)?;
        match outcome {
            ConnectorStagedCreatePublicationAdjudicationOutcome::Published {
                finalization, ..
            } => Ok(StandardCtasPublicationAdjudicationOutcome::Published { finalization }),
            ConnectorStagedCreatePublicationAdjudicationOutcome::CommitUnknown {
                failure, ..
            } => Ok(StandardCtasPublicationAdjudicationOutcome::CommitUnknown {
                failure: Box::new(mutation_failure(failure)),
            }),
        }
    }
}

/// Exact original inputs retained by the governed CTAS statement Source.
pub(crate) struct GovernedCtasSourceInput {
    pub(crate) kernel: DmlExecutionKernel,
    pub(crate) preflight: Arc<dyn CtasPreparedTargetPreflight>,
    pub(crate) request: PrepareCtasSourceRequest,
    pub(crate) context: novarocks_connector_api::connector::ConnectorRequestContext,
    pub(crate) connector:
        Arc<crate::query_execution::completion_facts::CoordinatorCompletionCustody>,
}

pub(crate) async fn prepare_governed_ctas_source(
    input: Arc<GovernedCtasSourceInput>,
) -> Result<Arc<PreparedCtasSource>, CtasFailure> {
    input
        .kernel
        .prepare_governed_ctas_source_original(
            input.preflight.as_ref(),
            input.request.clone(),
            input.context.clone(),
            input.connector.as_ref(),
        )
        .await
        .map(Arc::new)
}

pub(crate) struct GovernedCtasWriteInput {
    pub(crate) kernel: DmlExecutionKernel,
    pub(crate) source: Arc<dyn CtasPreparedSource>,
    pub(crate) target: Arc<dyn CtasPreparedTarget>,
    pub(crate) begin_receiving: Arc<crate::query_execution::write_session::WriteBeginReceiving>,
}

pub(crate) struct PreparedGovernedCtasWrite {
    kernel: DmlExecutionKernel,
    source: Arc<dyn CtasPreparedSource>,
    target: Arc<CoreStandardCtasTargetSession>,
    session: Arc<crate::query_execution::write_session::ConnectorWriteSession>,
}

pub(crate) async fn prepare_governed_ctas_write(
    input: Arc<GovernedCtasWriteInput>,
) -> Result<Arc<PreparedGovernedCtasWrite>, CtasFailure> {
    let source = downcast_standard_source(input.source.as_ref())?;
    let target = downcast_standard_target(input.target.as_ref())?;
    let target_arc = source
        .target_session
        .lock()
        .map_err(|error| internal_failure(format!("standard CTAS target session lock: {error}")))?
        .clone()
        .ok_or_else(|| internal_failure("standard CTAS source has no retained target session"))?;
    if !std::ptr::eq(target_arc.as_ref(), target) {
        return Err(internal_failure(
            "standard CTAS target does not match the source-retained exact session",
        ));
    }
    let session = target
        .begin_write_session_async(
            input.kernel.connector_control_host(),
            &source.source_columns,
            source.connector_context.clone(),
            &input.begin_receiving,
        )
        .await?;
    Ok(Arc::new(PreparedGovernedCtasWrite {
        kernel: input.kernel.clone(),
        source: Arc::clone(&input.source),
        target: target_arc,
        session,
    }))
}

pub(crate) async fn compile_governed_ctas_write(
    prepared: Arc<PreparedGovernedCtasWrite>,
    connector: Arc<crate::query_execution::completion_facts::CoordinatorCompletionCustody>,
    binding: novarocks_query::admitted_query_context::QueryResultCapacityBinding,
) -> Result<crate::query_execution::compiler::PreparedDmlWriteAssembly, DmlExecutionError> {
    let source =
        downcast_standard_source(prepared.source.as_ref()).map_err(|error| error.message)?;
    let planned = source
        .gate
        .source_artifact()
        .downcast_ref::<PlannedCtasSourceQuery>()
        .ok_or_else(|| "standard CTAS retained source artifact type mismatch".to_owned())?;
    let execution = source
        .gate
        .execution_for_plan()
        .map_err(|error| error.message)?
        .for_internal_computation(binding)
        .map_err(|error| error.to_string())?;
    prepare_planned_ctas_connector_write_async(
        &prepared.kernel,
        planned,
        prepared.target.as_ref(),
        &execution,
        source.query_options.clone(),
        &source.connector_context,
        Arc::clone(&prepared.session),
        connector.as_ref(),
    )
    .await
}

impl PreparedGovernedCtasWrite {
    pub(crate) fn execution_identity(&self) -> [u8; 32] {
        self.source.execution_identity()
    }
    pub(crate) fn target_facts(&self) -> StandardCtasTargetFacts {
        self.target.facts()
    }
    pub(crate) fn claim_execution(&self) -> Result<(), CtasFailure> {
        let source = downcast_standard_source(self.source.as_ref())?;
        source
            .gate
            .execute_once(self.execution_identity(), |_, _| Ok(()))
    }
    /// Bind only the actual original seal; sharing its needed-ready owner does
    /// not clone a receipt or wait for unrelated safe cleanup.
    pub(crate) fn bind_needed_sealed_write(
        &self,
        ready: &crate::query_execution::internal_consumer::write::ReadyWriteComputation,
        needed: Arc<novarocks_connector_api::connector::write_stack::ConnectorWriteNeededReady>,
        terminal_context: novarocks_connector_api::connector::ConnectorRequestContext,
    ) -> StandardCtasWriteOutcome {
        if !Arc::ptr_eq(&self.session, &ready.session)
            || !ready.accepted.belongs_to(self.session.as_ref())
        {
            return staged_write_failed(
                self.target.as_ref(),
                "CTAS ready computation has a foreign original session",
            );
        }
        let proof = match ConnectorStagedWriteProof::try_from_needed_ready(
            needed,
            ready.accepted.row_count(),
        ) {
            Ok(proof) => proof,
            Err(error) => {
                return staged_write_failed(
                    self.target.as_ref(),
                    format!("CTAS write receipt is not publishable: {error}"),
                );
            }
        };
        if let Err(error) = self.target.bind_write(proof.clone(), terminal_context) {
            return staged_write_failed(
                self.target.as_ref(),
                format!("CTAS target refused its sealed write: {error}"),
            );
        }
        StandardCtasWriteOutcome::Completed {
            write: proof,
            execution_identity: self.execution_identity(),
        }
    }
}

#[cfg(test)]
mod tests {
    use novarocks_query::api::ExecutionFailurePresentation;
    use std::sync::atomic::AtomicUsize;

    #[test]
    fn plan_digest_separates_the_worker_counts_a_source_was_costed_for() {
        use novarocks_sql::compiler::OptimizerWorkerCount;
        let digest = |workers| {
            ctas_plan_digest(
                "SELECT 1",
                b"plan",
                b"settings",
                OptimizerWorkerCount::new(std::num::NonZeroU32::new(workers)),
                b"bindings",
            )
        };
        assert_eq!(digest(3), digest(3));
        assert_ne!(digest(3), digest(4));
        assert_ne!(digest(3), digest(0));
    }

    #[test]
    fn runtime_refusal_marks_write_unknown_and_keeps_uncommitted_publication_fact() {
        use novarocks_failure_types::FailureProjection;
        for original in [
            novarocks_plan_codec::PhysicalEncodeError::Invalid("unsupported diagnostic".into()),
            novarocks_plan_codec::PhysicalEncodeError::UnsupportedCapability(
                "unsupported diagnostic".into(),
            ),
        ] {
            let expected = original.failure_fact();
            let target = RecordingTarget::default();
            let outcome = staged_write_failed_with_failure(
                &target,
                CtasFailure::from_compile(
                    novarocks_sql::compiler::SqlCompileError::CompilationSource(
                        novarocks_failure_types::SharedFailureCause::new(original),
                    ),
                ),
            );
            let StandardCtasWriteOutcome::KnownUncommitted { failure } = outcome else {
                panic!("publication remains uncommitted")
            };
            let failure = *failure;
            assert_eq!(target.unknown.load(Ordering::SeqCst), 1);
            assert!(target.bound().is_empty());
            assert_eq!(failure.execution_failure().unwrap().fact(), expected);
            assert_eq!(failure.kind, CtasFailureKind::Unavailable);
        }
    }

    #[test]
    fn compiled_capability_retains_its_typed_ctas_cause() {
        use novarocks_failure_types::{FailureClass, FailureProjection};
        let original = novarocks_plan_codec::PhysicalEncodeError::UnsupportedCapability(
            "change-stream router".into(),
        );
        let expected = original.failure_fact();
        let failure =
            CtasFailure::from_compile(novarocks_sql::compiler::SqlCompileError::CompilationSource(
                novarocks_failure_types::SharedFailureCause::new(original),
            ));
        assert_eq!(failure.execution_failure().unwrap().fact(), expected);
        assert_eq!(expected.class(), FailureClass::Unsupported);
        let Some(CtasUserError::Compilation(source)) = failure.user_error.as_ref() else {
            panic!("original compilation author must survive")
        };
        assert!(
            matches!(source.downcast_ref::<novarocks_plan_codec::PhysicalEncodeError>(), Some(novarocks_plan_codec::PhysicalEncodeError::UnsupportedCapability(detail)) if detail == "change-stream router")
        );
        assert!(failure.user_error(None).is_none());
    }

    use novarocks_connector_types::ConnectorError;

    use super::*;

    /// A staged target that only records what the write terminal asked of it.
    #[derive(Default)]
    struct RecordingTarget {
        bound: Mutex<Vec<ConnectorStagedWriteProof>>,
        unknown: AtomicUsize,
    }

    impl CtasWriteTarget for RecordingTarget {
        fn bind_write(
            &self,
            write: ConnectorStagedWriteProof,
            _terminal_context: novarocks_connector_api::connector::ConnectorRequestContext,
        ) -> Result<(), ConnectorError> {
            self.bound
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .push(write);
            Ok(())
        }

        fn mark_write_unknown(&self) -> Result<(), ConnectorError> {
            self.unknown.fetch_add(1, Ordering::SeqCst);
            Ok(())
        }
    }

    impl RecordingTarget {
        fn bound(&self) -> Vec<ConnectorStagedWriteProof> {
            self.bound
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .clone()
        }
    }

    #[test]
    fn a_runtime_failed_ctas_write_keeps_the_input_and_latches_its_original_target() {
        use novarocks_execution_types::{SafeDetail, failure::FailureProjection};
        let input = ExecutionFailureInput::new(
            novarocks_functions::KernelFailure::ResourceExhausted.failure_fact(),
            SafeDetail::truncating("the original CTAS execution exhausted its resources"),
            ExecutionFailureSite::Coordinator,
        );
        let target = RecordingTarget::default();
        let original = novarocks_query::session_error::QueryServiceError::from_execution_failure(
            input.clone(),
        );
        let failure = CtasFailure {
            kind: CtasFailureKind::Internal,
            message: original.message().to_owned(),
            user_error: Some(CtasUserError::Application(original)),
        };
        let outcome = staged_write_failed_with_failure(&target, failure);
        let StandardCtasWriteOutcome::KnownUncommitted { failure } = outcome else {
            panic!("a failed runtime write cannot publish a table");
        };
        let failure = *failure;
        assert_eq!(failure.execution_failure(), Some(input.clone()));
        let error = failure.into_governed_dml_error("CREATE TABLE dst AS SELECT 1");
        assert_eq!(error.execution_failure(), Some(&input));
        assert_eq!(
            (input.descriptor().errno, input.descriptor().sqlstate),
            (1041, "HY000")
        );
        assert_eq!(target.unknown.load(Ordering::SeqCst), 1);
        assert!(target.bound().is_empty());
    }
}

#[cfg(test)]
mod typed_compile_source_tests {
    use super::*;
    use novarocks_execution_types::failure::{FailureClass, FailureProjection, SharedFailureCause};
    use novarocks_query::api::ExecutionFailurePresentation;
    use std::error::Error;
    #[test]
    fn compiled_ctas_refusal_preserves_capability_identity_before_publication_wrapping() {
        use crate::query_execution::dml::ctas::CtasUserError;
        use novarocks_failure_types::{FailureClass, FailureProjection, SharedFailureCause};
        let original = novarocks_plan_codec::PhysicalEncodeError::UnsupportedCapability(
            "change-stream router".into(),
        );
        let expected = original.failure_fact();
        let source = SharedFailureCause::new(original);
        let failure = CtasFailure {
            kind: CtasFailureKind::Internal,
            message: source.detail().to_owned(),
            user_error: Some(CtasUserError::Compilation(source.clone())),
        };
        let error = failure.into_governed_dml_error("CREATE TABLE AS SELECT ...");
        assert_eq!(error.execution_failure().unwrap().fact(), expected);
        assert_eq!(expected.class(), FailureClass::Unsupported);
        assert_eq!(
            error.compile_control_error(),
            Some(novarocks_scalar_types::CompileControlError::Source(source))
        );
        let failure = internal_failure("unsupported text does not imply capability");
        assert_eq!(
            failure.into_governed_dml_error("").engine_error_code(),
            Some(novarocks_query::engine_error::EngineErrorCode::CommitKnownUncommitted)
        );
    }

    #[test]
    fn a_compilation_source_preserves_its_fact_at_the_ctas_statement_boundary() {
        use novarocks_execution_types::failure::{FailureProjection, SharedFailureCause};
        let source = SharedFailureCause::new(novarocks_functions::ConstantError::Limit(
            "finite constant policy",
        ));
        let cause = CtasFailure {
            kind: CtasFailureKind::Internal,
            message: "local compilation diagnostics".to_owned(),
            user_error: Some(
                crate::query_execution::dml::ctas::CtasUserError::Compilation(source.clone()),
            ),
        };
        let failure = cause.into_governed_dml_error("CREATE TABLE dst AS SELECT 1");
        let input = failure
            .execution_failure()
            .expect("the CTAS boundary must retain the domain fact");
        assert_eq!(input.fact(), source.failure_fact());
        assert_eq!(
            input.detail().as_str(),
            "pure SQL compilation failed in its source domain"
        );
        assert_eq!(
            (input.descriptor().errno, input.descriptor().sqlstate),
            (1041, "HY000")
        );
    }

    #[test]
    fn typed_compile_source_stays_available_without_minting_a_control_intent() {
        let source = SharedFailureCause::new(novarocks_functions::ConstantError::Limit(
            "finite constant policy",
        ));
        let failure = CtasFailure::from_compile(
            novarocks_sql::compiler::SqlCompileError::CompilationSource(source.clone()),
        );
        let carried = failure
            .source()
            .unwrap()
            .downcast_ref::<SharedFailureCause>()
            .unwrap();
        assert_eq!(carried, &source);
        assert_eq!(carried.failure_fact().class(), FailureClass::Resource);
        assert!(
            carried
                .downcast_ref::<novarocks_functions::ConstantError>()
                .is_some()
        );
        let control = failure
            .compile_control_error()
            .expect("the rich source sidecar must survive");
        assert_eq!(
            control,
            novarocks_scalar_types::CompileControlError::Source(source.clone())
        );
        assert_eq!(control.failure_fact(), source.failure_fact());
        let input = failure.execution_failure().unwrap();
        assert_eq!(input.fact(), source.failure_fact());
        assert_eq!(input.fact().class(), FailureClass::Resource);
        assert_eq!(input.site(), ExecutionFailureSite::Coordinator);
        assert_eq!(
            input.attempt_class(),
            novarocks_coordination_types::AttemptFailureClass::ResourceGovernance
        );
        let service =
            novarocks_query::session_error::QueryServiceError::from_compile_control(control);
        assert_eq!(
            service.execution_failure().unwrap().fact(),
            source.failure_fact()
        );
        assert_eq!(
            service.compile_control_error(),
            Some(novarocks_scalar_types::CompileControlError::Source(source))
        );
        assert_ne!(
            service.kind(),
            novarocks_query::session_error::QueryServiceErrorKind::Interrupted
        );
        assert_ne!(
            service.kind(),
            novarocks_query::session_error::QueryServiceErrorKind::Timeout
        );
        assert_eq!(failure.user_error(None), None);
    }

    #[test]
    fn a_failed_ctas_source_gate_forwards_one_input_and_never_reexecutes() {
        use novarocks_execution_types::SafeDetail;
        use novarocks_query::cancellation::QueryCancellationSource;
        use std::sync::atomic::AtomicUsize;
        let cancellation = QueryCancellationSource::new();
        let execution = QueryExecutionContext::new(
            novarocks_cluster_types::ClusterRole::Coordinator,
            novarocks_query::statement_workers::testkit::statement_workers(0),
            None,
            cancellation.view(),
            novarocks_sql::compiler::SessionOptimizerSettings::default(),
            crate::connector::test_statement_settings(),
        );
        let gate = CtasSourceExecutionGate::new([7; 32], Arc::new(()), execution);
        let input = ExecutionFailureInput::new(
            novarocks_functions::KernelFailure::ResourceExhausted.failure_fact(),
            SafeDetail::truncating("the original runtime failed"),
            ExecutionFailureSite::Coordinator,
        );
        let calls = AtomicUsize::new(0);
        let failure = gate
            .execute_once::<()>([7; 32], |_, _| {
                calls.fetch_add(1, Ordering::SeqCst);
                let original =
                    novarocks_query::session_error::QueryServiceError::from_execution_failure(
                        input.clone(),
                    );
                Err(CtasFailure {
                    kind: CtasFailureKind::Internal,
                    message: original.message().to_owned(),
                    user_error: Some(CtasUserError::Application(original)),
                })
            })
            .unwrap_err();
        assert_eq!(failure.execution_failure(), Some(input));
        assert!(
            gate.execute_once::<()>([7; 32], |_, _| {
                calls.fetch_add(1, Ordering::SeqCst);
                Ok(())
            })
            .is_err()
        );
        assert_eq!(calls.load(Ordering::SeqCst), 1);
    }
}

pub(crate) struct GovernedCtasControlReceiving {
    pub(crate) publication_original:
        novarocks_connector_api::connector::ConnectorStagedCreatePublicationReceiving,
    publication_execution:
        Mutex<Option<novarocks_connector_api::connector::ConnectorStagedCreatePublication>>,
    publication_context_received: AtomicBool,
    publication_factory_refused: AtomicBool,
    pub(crate) stage: Mutex<
        Option<
            Result<ConnectorStagedCreatePrepareOutcome, novarocks_connector_types::ConnectorError>,
        >,
    >,
    pub(crate) publication: Mutex<
        Option<
            Result<ConnectorStagedCreatePublishOutcome, novarocks_connector_types::ConnectorError>,
        >,
    >,
    pub(crate) adjudication: Mutex<
        Option<
            Result<
                ConnectorStagedCreatePublicationAdjudicationOutcome,
                novarocks_connector_types::ConnectorError,
            >,
        >,
    >,
    pub(crate) target_abort: Mutex<
        Option<
            Result<
                novarocks_connector_api::connector::ConnectorStagedCreateAbortOutcome,
                novarocks_connector_types::ConnectorError,
            >,
        >,
    >,
    pub(crate) target_cleanup: Mutex<
        Option<
            Result<
                novarocks_connector_api::connector::ConnectorMetadataCleanupResponsibility,
                novarocks_connector_types::ConnectorError,
            >,
        >,
    >,
}
// The caller Source owns this facade at all times; no F becomes its sole
// owner and no Connector poll/Drop runs while the receiving mutex is held.
struct CtasPublicationLoan<'a> {
    slot: &'a Mutex<Option<novarocks_connector_api::connector::ConnectorStagedCreatePublication>>,
    execution: Option<novarocks_connector_api::connector::ConnectorStagedCreatePublication>,
}
impl<'a> CtasPublicationLoan<'a> {
    fn take(
        slot: &'a Mutex<
            Option<novarocks_connector_api::connector::ConnectorStagedCreatePublication>,
        >,
    ) -> Self {
        let execution = slot.lock().unwrap_or_else(|p| p.into_inner()).take();
        assert!(execution.is_some(), "one CTAS publication borrower");
        Self { slot, execution }
    }
}
impl Drop for CtasPublicationLoan<'_> {
    fn drop(&mut self) {
        let mut slot = self.slot.lock().unwrap_or_else(|p| p.into_inner());
        assert!(slot.is_none(), "same CTAS publication returns once");
        *slot = self.execution.take();
    }
}
fn map_governed_ctas_publish_outcome(
    outcome: ConnectorStagedCreatePublishOutcome,
) -> StandardCtasPublishOutcome {
    match outcome {
        ConnectorStagedCreatePublishOutcome::Applied { finalization, .. } => {
            StandardCtasPublishOutcome::Applied { finalization }
        }
        ConnectorStagedCreatePublishOutcome::NoOp { finalization, .. } => {
            StandardCtasPublishOutcome::NoOp { finalization }
        }
        ConnectorStagedCreatePublishOutcome::Conflict { failure, cleanup }
        | ConnectorStagedCreatePublishOutcome::KnownUncommitted { failure, cleanup } => {
            StandardCtasPublishOutcome::KnownUncommitted {
                failure: Box::new(mutation_failure(failure)),
                cleanup,
            }
        }
        ConnectorStagedCreatePublishOutcome::CommitUnknown { failure, evidence } => {
            StandardCtasPublishOutcome::CommitUnknown {
                failure: Box::new(mutation_failure(failure)),
                evidence,
            }
        }
    }
}
impl GovernedCtasControlReceiving {
    pub(crate) fn publication_factory_refused(&self) -> bool {
        self.publication_factory_refused.load(Ordering::Acquire)
    }

    pub(crate) fn publication_confirmed_not_sent(&self) -> bool {
        self.publication_factory_refused()
            || self.publication_original.observation().confirmed_not_sent()
    }
    fn receive_publication_raw(&self) {
        if let Some(raw) = self.publication_original.observation().raw_outcome() {
            let mut slot = self.publication.lock().unwrap_or_else(|p| p.into_inner());
            if slot.is_none() {
                *slot = Some(raw);
            }
            // Any unneeded cloned carrier is dropped outside the storage lock.
        }
    }
    fn poll_publication_result(
        &self,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Result<StandardCtasPublishOutcome, CtasFailure>> {
        let result = {
            let mut loan = CtasPublicationLoan::take(&self.publication_execution);
            loan.execution
                .as_mut()
                .expect("installed CTAS publication")
                .poll_result(cx)
        };
        self.receive_publication_raw();
        // A real refusal remains a refusal even if an earlier positive fact
        // exists; the Action's read-only effect observation retains that fact.
        if let std::task::Poll::Ready(Err(error)) = result {
            if self
                .publication_original
                .observation()
                .applied_receipt()
                .is_some()
            {
                // A later reception/validation refusal cannot downgrade the
                // same original journal's actual positive publication.
                return std::task::Poll::Ready(Ok(StandardCtasPublishOutcome::Applied {
                    finalization: ExternalMutationFinalization::Failed(
                        ConnectorMutationFailure::from_connector(error),
                    ),
                }));
            }
            return std::task::Poll::Ready(Err(connector_failure(error)));
        }
        if let Some(needed) = self.publication_original.observation().needed_committed() {
            return std::task::Poll::Ready(Ok(match needed.effect {
                novarocks_connector_api::connector::ExternalMutationEffect::Applied => {
                    StandardCtasPublishOutcome::Applied {
                        finalization: needed.finalization,
                    }
                }
                novarocks_connector_api::connector::ExternalMutationEffect::NoOp => {
                    StandardCtasPublishOutcome::NoOp {
                        finalization: needed.finalization,
                    }
                }
            }));
        }
        result.map(|raw| {
            raw.map(map_governed_ctas_publish_outcome)
                .map_err(connector_failure)
        })
    }
    pub(crate) fn poll_publication_closed(
        &self,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<()> {
        if self.publication_original.original_owner().is_none() {
            return std::task::Poll::Ready(());
        }
        let result = {
            let mut loan = CtasPublicationLoan::take(&self.publication_execution);
            loan.execution
                .as_mut()
                .expect("installed CTAS publication")
                .poll_closed(cx)
        };
        self.receive_publication_raw();
        result
    }
    pub(crate) fn new() -> Arc<Self> {
        let source = Arc::new(Self {
            publication_original: Default::default(),
            publication_execution: Mutex::new(None),
            publication_context_received: AtomicBool::new(false),
            publication_factory_refused: AtomicBool::new(false),
            stage: Mutex::new(None),
            publication: Mutex::new(None),
            adjudication: Mutex::new(None),
            target_abort: Mutex::new(None),
            target_cleanup: Mutex::new(None),
        });
        drop(
            source
                .stage
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner()),
        );
        drop(
            source
                .publication
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner()),
        );
        drop(
            source
                .adjudication
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner()),
        );
        source
    }
}

impl PreparedCtasTargetPreflight {
    pub(crate) fn validate_source(
        &self,
        source: &PreparedCtasSource,
        catalog: Option<&str>,
        database: &str,
    ) -> Result<(), CtasFailure> {
        if source.handle.execution_identity() == source.facts.execution_identity
            && source.facts.target_catalog == self.facts.catalog_name
            && source.facts.target_namespace == self.facts.target_namespace
            && source.facts.target_table == self.facts.target_table
            && source.facts.source_catalog.as_deref() == catalog
            && source.facts.source_database == database
            && !source.facts.output_columns.is_empty()
        {
            Ok(())
        } else {
            Err(internal_failure(
                "CTAS prepared source facts conflict with its exact preflight target",
            ))
        }
    }
    pub(crate) fn validate_target(
        &self,
        target: &PreparedStandardCtasTarget,
        publication: LakePublicationId,
    ) -> Result<(), CtasFailure> {
        if target.facts.publication_id == publication
            && target.facts.connector_name == self.facts.connector_name
            && target.facts.catalog_name == self.facts.catalog_name
            && target.facts.control_runtime_id == self.facts.control_runtime_id
        {
            Ok(())
        } else {
            Err(internal_failure(
                "standard CTAS staged target facts conflict with the statement publication identity",
            ))
        }
    }
}
impl PreparedStandardCtasTarget {
    pub(crate) fn stage_effect(
        &self,
    ) -> Result<
        (
            novarocks_connector_api::connector::ConnectorStagedCreateReceipt,
            ExternalMutationFinalization,
        ),
        CtasFailure,
    > {
        let target = downcast_standard_target(self.handle.as_ref())?;
        Ok((
            target.stage_receipt.clone(),
            target.stage_finalization.clone(),
        ))
    }
}
pub(crate) fn mark_governed_ctas_write_unknown(
    target: &dyn CtasPreparedTarget,
) -> Result<(), CtasFailure> {
    downcast_standard_target(target)?
        .mark_write_unknown()
        .map_err(connector_failure)
}
impl CtasFailure {
    pub(crate) fn into_governed_dml_error(self, source: &str) -> crate::dml::error::DmlError {
        use crate::dml::error::DmlError;
        // Application owns its original Source as well as the frozen fact.
        // Extracting only execution_failure here would erase that sidecar.
        if let Some(original) = self.application_error() {
            return DmlError::from_application(original.clone());
        }
        if let Some(input) = self.execution_failure() {
            return DmlError::from_execution(input)
                .with_compile_control(self.compile_control_error());
        }
        if let Some(error) = self.compile_control_error() {
            return DmlError::compile_control(error);
        }
        if let Some(error) = self.user_error(Some(source)) {
            return DmlError::admit(error);
        }
        DmlError::executor(format!("CTAS request failed: {}", self.message)).with_engine_error_code(
            novarocks_query::engine_error::EngineErrorCode::CommitKnownUncommitted,
        )
    }
}

/// Read-only observation after the actual original Connector returned. A raw
/// verdict does not authorize publication, replay, adjudication or cleanup.
pub(crate) fn observed_governed_ctas_publication(
    action: &dyn CtasPreparedCatalogAction,
    raw: &Result<ConnectorStagedCreatePublishOutcome, novarocks_connector_types::ConnectorError>,
) -> novarocks_connector_types::LakePublicationDisposition {
    use novarocks_connector_api::connector::{
        ConnectorStagedCreateReceiptPhase, ExternalMutationEffect,
    };
    use novarocks_connector_types::LakePublicationDisposition as D;
    let Ok(action) = downcast_catalog_action(action) else {
        return D::CommitUnknown;
    };
    let CoreCtasCatalogActionKind::StandardPublish { request, .. } = &action.kind else {
        return D::CommitUnknown;
    };
    match raw {
        Ok(
            ConnectorStagedCreatePublishOutcome::Applied { receipt, .. }
            | ConnectorStagedCreatePublishOutcome::NoOp { receipt, .. },
        ) if receipt.owner() == request.handle.owner()
            && receipt.operation_id() == request.operation_id
            && receipt.phase() == ConnectorStagedCreateReceiptPhase::Published
            && matches!(
                receipt.effect(),
                ExternalMutationEffect::Applied | ExternalMutationEffect::NoOp
            ) =>
        {
            D::KnownCommitted
        }
        Ok(
            ConnectorStagedCreatePublishOutcome::Conflict { .. }
            | ConnectorStagedCreatePublishOutcome::KnownUncommitted { .. },
        ) => D::KnownUncommitted,
        _ => D::CommitUnknown,
    }
}

pub(crate) fn governed_ctas_target_cleanup_responsibility(
    target: &dyn CtasPreparedTarget,
) -> Result<novarocks_connector_api::connector::ConnectorMetadataCleanupResponsibility, CtasFailure>
{
    let target = downcast_standard_target(target)?;
    target
        .staged_session
        .cleanup_responsibility(&target.handle)
        .map_err(connector_failure)
}
pub(crate) async fn settle_governed_ctas_target_cleanup(
    target: Arc<dyn CtasPreparedTarget>,
    receiving: Arc<GovernedCtasControlReceiving>,
) -> Result<novarocks_connector_api::connector::ConnectorMetadataCleanupResponsibility, CtasFailure>
{
    let target = downcast_standard_target(target.as_ref())?;
    let context = target
        .context
        .lock()
        .map_err(|error| internal_failure(format!("CTAS terminal context lock: {error}")))?
        .clone();
    target
        .staged_session
        .settle_cleanup_async(target.handle.clone(), context, &receiving.target_cleanup)
        .await
        .map_err(connector_failure)
}

pub(crate) fn acknowledge_governed_ctas_target_cleanup(
    target: &dyn CtasPreparedTarget,
) -> Result<(), CtasFailure> {
    let target = downcast_standard_target(target)?;
    target
        .staged_session
        .acknowledge_cleanup_disposed(&target.handle)
        .map_err(connector_failure)
}

/// The original Action calls this after the prior work has retired and before
/// any publication execution took custody. The lease independently checks
/// the exact handle, unpublished frontier and bound proof before Connector I/O.
pub(crate) async fn abort_governed_ctas_target(
    target: Arc<dyn CtasPreparedTarget>,
    receiving: Arc<GovernedCtasControlReceiving>,
    write: Option<ConnectorStagedWriteProof>,
) -> Result<novarocks_connector_api::connector::ConnectorStagedCreateAbortOutcome, CtasFailure> {
    let target = downcast_standard_target(target.as_ref())?;
    if target.write_unknown_latched.load(Ordering::Acquire)
        || (write.is_none() && target.publish_started.load(Ordering::Acquire))
    {
        return Err(internal_failure(
            "CTAS abort requires its original unpublished resolved target",
        ));
    }
    let context = target
        .context
        .lock()
        .map_err(|error| internal_failure(format!("CTAS terminal context lock: {error}")))?
        .clone();
    target
        .staged_session
        .abort_async(
            novarocks_connector_api::connector::ConnectorStagedCreateAbortRequest {
                operation_id: target.handle.operation_id(),
                handle: target.handle.clone(),
                write,
                context,
            },
            &receiving.target_abort,
        )
        .await
        .map_err(connector_failure)
}

/// Raw exact adjudication effects survive the original Connector Future's
/// destructor. Observation alone never validates a lease transition, releases
/// custody, or grants another publication/cleanup attempt.
pub(crate) fn observed_governed_ctas_adjudication(
    action: &dyn CtasPreparedCatalogAction,
    evidence: &ExternalMutationEvidence,
    raw: &Result<
        ConnectorStagedCreatePublicationAdjudicationOutcome,
        novarocks_connector_types::ConnectorError,
    >,
) -> novarocks_connector_types::LakePublicationDisposition {
    let Ok(action) = downcast_catalog_action(action) else {
        return novarocks_connector_types::LakePublicationDisposition::CommitUnknown;
    };
    let CoreCtasCatalogActionKind::StandardPublish { target, request } = &action.kind else {
        return novarocks_connector_types::LakePublicationDisposition::CommitUnknown;
    };
    if request.handle.owner() != target.staged_session.owner()
        || request.handle.digest() != target.handle.digest()
        || request.operation_id.to_bytes() != target.publication_id.to_bytes()
    {
        return novarocks_connector_types::LakePublicationDisposition::CommitUnknown;
    }
    observed_ctas_adjudication_for_request(
        request,
        target.planning_pin.binding().descriptor(),
        evidence,
        raw,
    )
}
fn observed_ctas_adjudication_for_request(
    request: &ConnectorStagedCreatePublishRequest,
    descriptor: &novarocks_connector_types::CatalogConnectorBinding,
    evidence: &ExternalMutationEvidence,
    raw: &Result<
        ConnectorStagedCreatePublicationAdjudicationOutcome,
        novarocks_connector_types::ConnectorError,
    >,
) -> novarocks_connector_types::LakePublicationDisposition {
    use novarocks_connector_api::connector::ConnectorStagedCreateReceiptPhase;
    use novarocks_connector_types::LakePublicationDisposition as D;
    let owner = request.handle.owner();
    if evidence.descriptor() != descriptor
        || descriptor.catalog_name != owner.catalog_name
        || evidence.incarnation() != owner.incarnation
        || evidence.operation_kind() != "staged-create-publish"
        || evidence.operation_id() != request.operation_id
        || request.handle.operation_id() != request.operation_id
    {
        return D::CommitUnknown;
    }
    match raw {
        Ok(ConnectorStagedCreatePublicationAdjudicationOutcome::Published { receipt, .. })
            if receipt.owner() == owner
                && receipt.operation_id() == request.operation_id
                && receipt.phase() == ConnectorStagedCreateReceiptPhase::Published
                && matches!(
                    receipt.effect(),
                    novarocks_connector_api::connector::ExternalMutationEffect::Applied
                        | novarocks_connector_api::connector::ExternalMutationEffect::NoOp
                ) =>
        {
            D::KnownCommitted
        }
        _ => D::CommitUnknown,
    }
}

#[cfg(test)]
mod governed_adjudication_observation_tests {
    use super::*;
    use novarocks_connector_api::connector::{
        ConnectorStagedCreateReceipt, ConnectorStagedCreateReceiptPhase as Phase,
        ExternalMutationEffect,
    };
    use novarocks_connector_types::{
        CatalogConnectorBinding, CatalogName, ConnectorError, ConnectorErrorKind, ConnectorName,
        LakePublicationDisposition as Disposition, LocalConnectorBindingKey,
    };
    fn request() -> (
        CatalogConnectorBinding,
        ConnectorStagedCreatePublishRequest,
        ExternalMutationEvidence,
    ) {
        let descriptor = CatalogConnectorBinding {
            connector_name: ConnectorName::parse("iceberg").unwrap(),
            catalog_name: CatalogName::parse("ctas-observation").unwrap(),
        };
        let incarnation = novarocks_connector_types::testkit::local_connector_binding_epoch();
        let owner = LocalConnectorBindingKey {
            catalog_name: descriptor.catalog_name.clone(),
            incarnation,
        };
        let operation = novarocks_connector_types::testkit::connector_mutation_operation_id();
        let handle = ConnectorStagedTableHandle::try_new(
            owner,
            operation,
            bytes::Bytes::from_static(b"original-staged-target"),
        )
        .unwrap();
        let write = ConnectorStagedWriteProof::try_new(
            novarocks_connector_api::connector::ConnectorWriteReceipt::try_new(
                bytes::Bytes::from_static(b"original-seal"),
            )
            .unwrap(),
            7,
        )
        .unwrap();
        let context = novarocks_connector_api::connector::ConnectorRequestContext::try_new(
            std::time::Instant::now() + std::time::Duration::from_secs(60),
            novarocks_resource_api::stop::StopSource::new().view(),
            novarocks_connector_types::testkit::statement_operation_identity(),
        )
        .unwrap();
        let evidence = ExternalMutationEvidence::try_new(
            1,
            descriptor.clone(),
            incarnation,
            operation,
            "staged-create-publish",
            bytes::Bytes::from_static(b"original-exact-evidence"),
        )
        .unwrap();
        (
            descriptor,
            ConnectorStagedCreatePublishRequest {
                operation_id: operation,
                handle,
                write,
                payload:
                    novarocks_connector_api::connector::ConnectorStagedCreatePublicationPayload::Ordinary,
                context,
            },
            evidence,
        )
    }
    fn raw(
        request: &ConnectorStagedCreatePublishRequest,
        owner: LocalConnectorBindingKey,
        operation: novarocks_connector_types::ConnectorMutationOperationId,
        phase: Phase,
    ) -> Result<ConnectorStagedCreatePublicationAdjudicationOutcome, ConnectorError> {
        let _ = request;
        Ok(
            ConnectorStagedCreatePublicationAdjudicationOutcome::Published {
                receipt: ConnectorStagedCreateReceipt::try_new(
                    owner,
                    operation,
                    phase,
                    ExternalMutationEffect::Applied,
                    bytes::Bytes::new(),
                )
                .unwrap(),
                finalization: ExternalMutationFinalization::Complete,
            },
        )
    }
    #[test]
    fn raw_adjudication_preserves_exact_published_effect_without_granting_another_attempt() {
        let (descriptor, request, evidence) = request();
        let actual = raw(
            &request,
            request.handle.owner().clone(),
            request.operation_id,
            Phase::Published,
        );
        assert_eq!(
            observed_ctas_adjudication_for_request(&request, &descriptor, &evidence, &actual),
            Disposition::KnownCommitted
        );
        let foreign_operation = raw(
            &request,
            request.handle.owner().clone(),
            novarocks_connector_types::testkit::connector_mutation_operation_id(),
            Phase::Published,
        );
        assert_eq!(
            observed_ctas_adjudication_for_request(
                &request,
                &descriptor,
                &evidence,
                &foreign_operation
            ),
            Disposition::CommitUnknown
        );
        let foreign_owner = LocalConnectorBindingKey {
            catalog_name: request.handle.owner().catalog_name.clone(),
            incarnation: novarocks_connector_types::testkit::local_connector_binding_epoch(),
        };
        let foreign = raw(
            &request,
            foreign_owner,
            request.operation_id,
            Phase::Published,
        );
        assert_eq!(
            observed_ctas_adjudication_for_request(&request, &descriptor, &evidence, &foreign),
            Disposition::CommitUnknown
        );
        let stage = raw(
            &request,
            request.handle.owner().clone(),
            request.operation_id,
            Phase::Prepared,
        );
        assert_eq!(
            observed_ctas_adjudication_for_request(&request, &descriptor, &evidence, &stage),
            Disposition::CommitUnknown
        );
        let foreign_descriptor = CatalogConnectorBinding {
            connector_name: ConnectorName::parse("other-connector").unwrap(),
            catalog_name: descriptor.catalog_name.clone(),
        };
        let foreign_evidence = ExternalMutationEvidence::try_new(
            1,
            foreign_descriptor,
            request.handle.owner().incarnation,
            request.operation_id,
            "staged-create-publish",
            bytes::Bytes::from_static(b"foreign"),
        )
        .unwrap();
        assert_eq!(
            observed_ctas_adjudication_for_request(
                &request,
                &descriptor,
                &foreign_evidence,
                &actual
            ),
            Disposition::CommitUnknown
        );
        assert_eq!(
            observed_ctas_adjudication_for_request(
                &request,
                &descriptor,
                &evidence,
                &Err(ConnectorError::new(
                    ConnectorErrorKind::Unavailable,
                    "actual observation failed"
                ))
            ),
            Disposition::CommitUnknown
        );
        assert_eq!(evidence.operation_id(), request.operation_id);
    }
}

#[cfg(test)]
mod governed_original_projection_tests {
    use super::*;
    use novarocks_failure_types::{FailureClass, FailureProjection, SharedFailureCause};

    #[test]
    fn ordinary_connector_unsupported_retains_its_actual_source_and_fact() {
        let original = novarocks_connector_types::ConnectorError::new(
            novarocks_connector_types::ConnectorErrorKind::Unsupported,
            "actual connector refusal",
        );
        let fact = original.failure_fact();
        let failure = connector_failure(original.clone());
        assert_eq!(failure.kind, CtasFailureKind::Unsupported);
        let dml = failure.into_governed_dml_error("CREATE TABLE t AS SELECT 1");
        let application = dml.application_error().expect("same application channel");
        assert_eq!(application.execution_failure().unwrap().fact(), fact);
        assert_eq!(
            application
                .failure_cause()
                .unwrap()
                .downcast_ref::<novarocks_connector_types::ConnectorError>(),
            Some(&original)
        );
        assert_eq!(fact.class(), FailureClass::Unsupported);
        assert!(application.compile_control_error().is_none());
    }

    #[test]
    fn unknown_publication_keeps_original_failure_through_actual_outcome_mapping() {
        use novarocks_connector_types::{
            CatalogConnectorBinding, CatalogName, ConnectorName, LocalConnectorBindingEpoch,
        };
        let source = SharedFailureCause::new(
            novarocks_plan_codec::PhysicalEncodeError::UnsupportedCapability(
                "original publication source".into(),
            ),
        );
        let connector = novarocks_connector_types::ConnectorError::from_domain_static(
            novarocks_connector_types::ConnectorErrorKind::Unavailable,
            source,
            "original catalog source",
        );
        let expected = std::error::Error::source(&connector)
            .unwrap()
            .downcast_ref::<SharedFailureCause>()
            .unwrap()
            .clone();
        let evidence = ExternalMutationEvidence::try_new(
            2,
            CatalogConnectorBinding {
                connector_name: ConnectorName::parse("iceberg").unwrap(),
                catalog_name: CatalogName::parse("ctas-original").unwrap(),
            },
            LocalConnectorBindingEpoch::from_bytes([3; 16]),
            novarocks_connector_types::testkit::connector_mutation_operation_id(),
            "staged-create-publish",
            bytes::Bytes::from_static(b"opaque"),
        )
        .unwrap();
        let mapped =
            map_governed_ctas_publish_outcome(ConnectorStagedCreatePublishOutcome::CommitUnknown {
                failure: ConnectorMutationFailure::from_connector(connector),
                evidence: evidence.clone(),
            });
        let StandardCtasPublishOutcome::CommitUnknown {
            failure,
            evidence: received,
        } = mapped
        else {
            panic!("exact Unknown required")
        };
        assert_eq!(received, evidence);
        let dml = failure.into_governed_dml_error("CREATE TABLE t AS SELECT 1");
        let application = dml.application_error().unwrap();
        assert_eq!(application.failure_cause(), Some(&expected));
        assert_eq!(
            application.execution_failure().unwrap().fact(),
            expected.failure_fact()
        );
        assert_eq!(
            expected.failure_fact().class(),
            FailureClass::Unsupported,
            "the original domain fact remains authoritative despite a broad Unavailable wrapper"
        );
    }
}
