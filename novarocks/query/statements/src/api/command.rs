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

use crate::execution_error::ExecutionFailurePresentation;

use std::{error::Error, fmt, future::Future, pin::Pin, sync::Arc};

use crate::cancellation::deadlines::StatementContext;
use crate::statement_error::StatementError;
use novarocks_connector_api::connector::{
    ConnectorCatalogMutationSession, ConnectorControlPlanningPin, ConnectorRequestContext,
};
use novarocks_connector_types::{ConnectorNamespaceIdentity, ConnectorTableIdentity};
use novarocks_query_results::{ResultWindowAlias, ResultWindowClass};
use novarocks_sql::semantic::{CatalogSqlCommand, StatisticsSqlCommand};

use crate::admitted_query_context::RequestContext;
use crate::protocol_delivery::QuerySessionOutput;
use crate::session_control::StatementToken;

pub type CommandFuture =
    Pin<Box<dyn Future<Output = Result<QuerySessionOutput, CommandError>> + Send + 'static>>;

/// An explicit specialized route may decline its exact parser-admitted
/// shape, allowing SQL to continue with the closed product-command router.
/// It is intentionally separate from [`CommandFuture`]: `None` is routing
/// control flow, never a protocol result.
pub type OptionalCommandFuture = Pin<
    Box<dyn Future<Output = Result<Option<QuerySessionOutput>, CommandError>> + Send + 'static>,
>;

/// Governed command context transferred from the SQL application to a product.
///
/// A command consumer can attribute work to the statement and observe its
/// cancellation state, but it never receives the statement's root owner. The
/// SQL protocol retains that owner until it has a terminal protocol outcome.
/// The connector context is frozen at the same admission boundary, so a
/// consumer cannot rebuild connector requests with a default deadline or a
/// detached cancellation source.
#[derive(Clone)]
pub struct CommandContext {
    scope: StatementContext,
    connector_context: ConnectorRequestContext,
    statement_token: StatementToken,
    principal: Arc<str>,
    result_window: Option<ResultWindowAlias>,
}

impl CommandContext {
    pub fn new(
        scope: StatementContext,
        connector_context: ConnectorRequestContext,
        statement_token: StatementToken,
        principal: impl Into<Arc<str>>,
    ) -> Self {
        Self {
            scope,
            connector_context,
            statement_token,
            principal: principal.into(),
            result_window: None,
        }
    }

    /// Retain the already admitted position through this command's actual
    /// asynchronous and blocking owners. This never requests another window.
    pub fn with_result_window(mut self, window: ResultWindowAlias) -> Result<Self, CommandError> {
        if self.result_window.is_some()
            || !window.belongs_to(self.scope.results())
            || window.class() == ResultWindowClass::Closing
        {
            return Err(CommandError::new(
                CommandErrorKind::Conflict,
                "command result window is duplicated, foreign or closing",
            ));
        }
        self.scope.check().map_err(|error| {
            CommandError::new(
                match error {
                    StatementError::Cancelled(_) => CommandErrorKind::Cancelled,
                    _ => CommandErrorKind::Rejected,
                },
                format!("bind command result window: {error}"),
            )
        })?;
        if !self.scope.place().is_granted() {
            return Err(CommandError::new(
                CommandErrorKind::Rejected,
                "command result binding requires an active statement grant",
            ));
        }
        self.result_window = Some(window);
        Ok(self)
    }

    /// A child producer must delegate this alias to its exact child scope;
    /// cloning it preserves the original position and all-objects envelope.
    pub fn result_window_alias(&self) -> Option<ResultWindowAlias> {
        self.result_window.clone()
    }

    pub fn scope(&self) -> &StatementContext {
        &self.scope
    }

    pub fn connector_context(&self) -> &ConnectorRequestContext {
        &self.connector_context
    }

    /// Who the server authenticated for this statement.
    ///
    /// A command that records what someone did needs the identity the server
    /// established, not one an argument claimed. Carrying it on the admitted
    /// context is what keeps the two from being confusable.
    pub fn principal(&self) -> &str {
        &self.principal
    }

    /// Immutable identity used only to bind role-local diagnostic observation
    /// to the admitted statement. It is not a completion or release handle.
    pub const fn statement_token(&self) -> StatementToken {
        self.statement_token
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub enum CommandErrorKind {
    Invalid,
    Unsupported,
    Conflict,
    Rejected,
    Cancelled,
    Failed,
    EffectUnknown,
}

/// Knowledge of an original statement's external effect. This is independent
/// of connector identity, domain receipts, failure cause, and actual exit.
/// None at the observation boundary means no effect fact has been supplied;
/// it must not be interpreted as evidence of non-commit or safe retry.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum StatementExternalEffectDisposition {
    KnownUncommitted,
    CommitUnknown,
    KnownCommitted,
}
impl StatementExternalEffectDisposition {
    /// Cumulative knowledge across the original statement's completed effects.
    /// This is the existing MV fold: a known applied effect cannot be erased
    /// by a later unknown or uncommitted operation.
    pub const fn combine(a: Option<Self>, b: Option<Self>) -> Option<Self> {
        use StatementExternalEffectDisposition::*;
        match (a, b) {
            (Some(KnownCommitted), _) | (_, Some(KnownCommitted)) => Some(KnownCommitted),
            (Some(CommitUnknown), _) | (_, Some(CommitUnknown)) => Some(CommitUnknown),
            (Some(KnownUncommitted), _) | (_, Some(KnownUncommitted)) => Some(KnownUncommitted),
            _ => None,
        }
    }
    /// Borrow the original public diagnostic; no copy or string parsing is
    /// needed before a protocol applies its own display bound.
    pub fn diagnostic<'a>(
        message: &'a dyn std::fmt::Display,
        disposition: Option<Self>,
    ) -> impl std::fmt::Display + 'a {
        ExternalEffectDiagnostic {
            message,
            disposition,
        }
    }
    pub const fn do_not_retry(self) -> bool {
        matches!(self, Self::CommitUnknown | Self::KnownCommitted)
    }
}

/// The authoritative disposition and any confirmed partial delete are
/// independent. An unresolved later batch can leave both facts present.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct PublicationFacts {
    pub disposition: Option<StatementExternalEffectDisposition>,
    pub confirmed_deletion: bool,
}

impl PublicationFacts {
    pub(crate) fn include(&mut self, other: Self) {
        self.disposition =
            StatementExternalEffectDisposition::combine(self.disposition, other.disposition);
        self.confirmed_deletion |= other.confirmed_deletion;
    }
}

/// Allows the mutation author to bind one operation to this original
/// statement without handing it the authority to fail, seal or cut delivery.
#[derive(Clone)]
pub struct StatementPublication(pub(crate) std::sync::Weak<crate::cancellation::StatementDecision>);

impl StatementPublication {
    pub fn operation(&self) -> Option<crate::cancellation::PublicationOperation> {
        // Publication evidence can be kept on the decision's own error.
        // It must not keep the statement alive or recreate its authority.
        self.0.upgrade()?.operation()
    }
}

struct ExternalEffectDiagnostic<'a> {
    message: &'a dyn std::fmt::Display,
    disposition: Option<StatementExternalEffectDisposition>,
}
impl std::fmt::Display for ExternalEffectDiagnostic<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        std::fmt::Display::fmt(self.message, f)?;
        if let Some(effect) = self.disposition {
            write!(f, " (external effect disposition={effect:?}")?;
            if effect.do_not_retry() {
                f.write_str(" do_not_retry=true; do not retry statement")?;
            }
            f.write_str(")")?;
        }
        Ok(())
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CommandError {
    failure_cause: Option<novarocks_failure_types::SharedFailureCause>,
    kind: CommandErrorKind,
    message: Arc<str>,
    compile_control: Option<novarocks_scalar_types::CompileControlError>,
    execution_failure: Option<crate::execution_error::ExecutionFailureInput>,
    user_error: Option<novarocks_user_error::UserError>,
    analyze_error: Option<Box<novarocks_sql::analyze_error::AnalyzeError>>,
    external_effect_disposition: Option<StatementExternalEffectDisposition>,
}

impl CommandError {
    pub fn new(kind: CommandErrorKind, message: impl Into<Arc<str>>) -> Self {
        Self {
            kind,
            message: message.into(),
            compile_control: None,
            execution_failure: None,
            user_error: None,
            analyze_error: None,
            external_effect_disposition: None,
            failure_cause: None,
        }
    }

    /// The original action's external effect, independent of the selected
    /// failure cause. This creates no domain identity or receipt.
    pub fn with_external_effect_disposition(
        mut self,
        disposition: Option<StatementExternalEffectDisposition>,
    ) -> Self {
        if disposition.is_some_and(StatementExternalEffectDisposition::do_not_retry)
            && self.analyze_error.take().is_some()
        {
            // An ambiguous or committed effect cannot be presented as a pure
            // SQL admission refusal. Preserve its actual effect and message.
            self.user_error = None;
        }
        self.external_effect_disposition = disposition;
        self
    }

    pub fn external_effect_disposition(&self) -> Option<StatementExternalEffectDisposition> {
        self.external_effect_disposition
    }

    pub fn from_failure_cause(cause: novarocks_failure_types::SharedFailureCause) -> Self {
        let service = crate::session_error::QueryServiceError::from_failure_cause(cause.clone());
        let mut error = Self::from_execution_failure(
            service
                .execution_failure()
                .expect("same selected domain fact")
                .clone(),
        );
        error.failure_cause = Some(cause);
        error
    }
    pub fn failure_cause(&self) -> Option<&novarocks_failure_types::SharedFailureCause> {
        self.failure_cause.as_ref()
    }

    pub fn from_execution_failure(input: crate::execution_error::ExecutionFailureInput) -> Self {
        let mut error = Self::new(CommandErrorKind::Failed, input.user_error().to_string());
        error.execution_failure = Some(input);
        error
    }

    /// Preserve a domain-authored descriptor without reducing it to Display.
    pub fn from_user_error(error: novarocks_user_error::UserError) -> Self {
        let mut failure = Self::new(CommandErrorKind::Failed, error.to_string());
        failure.user_error = Some(error);
        failure
    }

    /// Retain the original complete domain outcome beside its owner's explicit
    /// user descriptor. No message or generic failure kind selects that scope.
    pub fn from_user_error_with_cause(
        error: novarocks_user_error::UserError,
        cause: novarocks_failure_types::SharedFailureCause,
    ) -> Self {
        let mut failure = Self::from_user_error(error);
        failure.failure_cause = Some(cause);
        failure
    }

    pub fn user_error(&self) -> Option<&novarocks_user_error::UserError> {
        self.user_error.as_ref()
    }

    pub fn analyze_error(&self) -> Option<&novarocks_sql::analyze_error::AnalyzeError> {
        self.analyze_error.as_deref()
    }

    /// Render an original statement analysis span only at the boundary that
    /// still holds that statement's source. Stored-body coordinates must have
    /// already been rebased by their SQL analysis owner.
    pub fn with_analysis_source(mut self, source: &str) -> Self {
        if self.compile_control.is_none()
            && self.failure_cause.is_none()
            && let Some(analyze) = self.analyze_error.as_deref()
        {
            self.user_error = Some(analyze.to_user_error(Some(source)));
        }
        self
    }

    pub fn execution_failure(&self) -> Option<&crate::execution_error::ExecutionFailureInput> {
        self.execution_failure.as_ref()
    }

    pub fn from_compile_control(error: novarocks_scalar_types::CompileControlError) -> Self {
        let kind = match error {
            novarocks_scalar_types::CompileControlError::Cancelled => CommandErrorKind::Cancelled,
            _ => CommandErrorKind::Failed,
        };
        let mut failure = Self::new(kind, error.to_string());
        failure.compile_control = Some(error);
        failure
    }
    pub fn with_compile_control(
        mut self,
        control: Option<novarocks_scalar_types::CompileControlError>,
    ) -> Self {
        self.compile_control = control;
        self
    }

    pub fn compile_control_error(&self) -> Option<novarocks_scalar_types::CompileControlError> {
        self.compile_control.clone()
    }

    pub const fn kind(&self) -> CommandErrorKind {
        self.kind
    }
}

impl From<novarocks_sql::compiler::SqlCompileError> for CommandError {
    fn from(error: novarocks_sql::compiler::SqlCompileError) -> Self {
        use novarocks_scalar_types::CompileControlError as C;
        use novarocks_sql::compiler::SqlCompileError as E;
        match error {
            E::CompilationSource(source) => Self::from_failure_cause(source),
            E::Cancelled => Self::from_compile_control(C::Cancelled),
            E::DeadlineExceeded => Self::from_compile_control(C::DeadlineExceeded),
            E::ResourceExhausted => Self::from_compile_control(C::ResourceExhausted),
            E::Analyze(analyze) => {
                let mut error = match analyze.control_error() {
                    Some(control) => Self::from_compile_control(control),
                    None => Self::from_user_error(analyze.to_user_error(None)),
                };
                error.analyze_error = Some(Box::new(analyze));
                error
            }
            E::Compilation(message) | E::InvalidRequest(message) => {
                Self::new(CommandErrorKind::Failed, message)
            }
        }
    }
}

impl From<String> for CommandError {
    fn from(error: String) -> Self {
        Self::new(CommandErrorKind::Failed, error)
    }
}

impl fmt::Display for CommandError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.message)
    }
}

impl Error for CommandError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        self.failure_cause
            .as_ref()
            .map(|cause| cause as &dyn Error)
            .or_else(|| {
                self.compile_control
                    .as_ref()
                    .map(|cause| cause as &dyn Error)
            })
            .or_else(|| {
                self.analyze_error
                    .as_deref()
                    .map(|cause| cause as &dyn Error)
            })
    }
}

/// The actual read source and its original retained metadata generation.
/// This binding grants no I/O, Root, mutation, or publication authority.
pub struct CatalogTableReadBinding {
    table: ConnectorTableIdentity,
    planning: ConnectorControlPlanningPin,
}

impl CatalogTableReadBinding {
    pub fn try_new(
        table: ConnectorTableIdentity,
        planning: ConnectorControlPlanningPin,
    ) -> Result<Self, CommandError> {
        if table.catalog_name != planning.binding().descriptor().catalog_name {
            return Err(CommandError::from_failure_cause(
                novarocks_failure_types::SharedFailureCause::new(
                    novarocks_connector_types::ConnectorError::new(
                        novarocks_connector_types::ConnectorErrorKind::Internal,
                        "Table read source does not match its original planning instance",
                    ),
                ),
            ));
        }
        Ok(Self { table, planning })
    }

    pub fn table(&self) -> &ConnectorTableIdentity {
        &self.table
    }
    pub fn planning(&self) -> &ConnectorControlPlanningPin {
        &self.planning
    }
    pub fn into_parts(self) -> (ConnectorTableIdentity, ConnectorControlPlanningPin) {
        (self.table, self.planning)
    }
}

/// The original table target and its retained preparation capabilities.
/// This is not a final semantic command or an I/O/publication authorization.
/// The mutation lease is derived once from this exact planning pin; neither
/// callers nor later consumers may supply a different current generation.
pub struct CatalogTablePropertyBinding {
    table: ConnectorTableIdentity,
    planning: ConnectorControlPlanningPin,
    mutation: ConnectorCatalogMutationSession,
}

impl CatalogTablePropertyBinding {
    pub fn try_new(
        table: ConnectorTableIdentity,
        planning: ConnectorControlPlanningPin,
    ) -> Result<Self, CommandError> {
        if table.catalog_name != planning.binding().descriptor().catalog_name {
            return Err(CommandError::from_failure_cause(
                novarocks_failure_types::SharedFailureCause::new(
                    novarocks_connector_types::ConnectorError::new(
                        novarocks_connector_types::ConnectorErrorKind::Internal,
                        "Table property target does not match its original planning instance",
                    ),
                ),
            ));
        }
        let mutation = planning.derive_mutation_lease().map_err(|cause| {
            CommandError::from_failure_cause(novarocks_failure_types::SharedFailureCause::new(
                cause,
            ))
        })?;
        Ok(Self {
            table,
            planning,
            mutation,
        })
    }

    pub fn table(&self) -> &ConnectorTableIdentity {
        &self.table
    }
    pub fn planning(&self) -> &ConnectorControlPlanningPin {
        &self.planning
    }
    pub fn mutation(&self) -> &ConnectorCatalogMutationSession {
        &self.mutation
    }
    pub fn into_parts(
        self,
    ) -> (
        ConnectorTableIdentity,
        ConnectorControlPlanningPin,
        ConnectorCatalogMutationSession,
    ) {
        (self.table, self.planning, self.mutation)
    }
}

/// A namespace and the mutation lease derived once from its actual retained
/// planning generation. Passing this value grants no I/O/publication.
pub struct CatalogNamespacePropertyBinding {
    namespace: ConnectorNamespaceIdentity,
    planning: ConnectorControlPlanningPin,
    mutation: ConnectorCatalogMutationSession,
}

impl CatalogNamespacePropertyBinding {
    pub fn try_new(
        namespace: ConnectorNamespaceIdentity,
        planning: ConnectorControlPlanningPin,
    ) -> Result<Self, CommandError> {
        use novarocks_failure_types::SharedFailureCause;
        if namespace.catalog_name != planning.binding().descriptor().catalog_name {
            return Err(CommandError::from_failure_cause(SharedFailureCause::new(
                novarocks_connector_types::ConnectorError::new(
                    novarocks_connector_types::ConnectorErrorKind::Internal,
                    "Schema property target does not match its original planning instance",
                ),
            )));
        }
        let mutation = planning
            .derive_mutation_lease()
            .map_err(|cause| CommandError::from_failure_cause(SharedFailureCause::new(cause)))?;
        Ok(Self {
            namespace,
            planning,
            mutation,
        })
    }

    pub fn namespace(&self) -> &ConnectorNamespaceIdentity {
        &self.namespace
    }
    pub fn planning(&self) -> &ConnectorControlPlanningPin {
        &self.planning
    }
    pub fn mutation(&self) -> &ConnectorCatalogMutationSession {
        &self.mutation
    }
}

pub trait CatalogCommandConsumer: Send + Sync + 'static {
    fn create_catalog(
        &self,
        pending: novarocks_sql_parser::ast::TrinoCreateCatalog,
        input: crate::service::catalog_properties::PropertyStatement<'_>,
    ) -> Result<
        Box<dyn crate::session_control::GovernedStatementAction>,
        crate::session_error::QueryServiceError,
    >;
    fn create_schema(
        &self,
        statement: novarocks_sql_parser::ast::TrinoCreateSchema,
        input: crate::service::catalog_properties::PropertyStatement<'_>,
    ) -> Result<
        Box<dyn crate::session_control::GovernedStatementAction>,
        crate::session_error::QueryServiceError,
    >;
    fn table_properties(
        &self,
        pending: crate::service::catalog_properties::TablePropertyInput,
        access: novarocks_access_control::StatementAccess,
        input: crate::service::catalog_properties::PropertyStatement<'_>,
    ) -> Result<
        Box<dyn crate::session_control::GovernedStatementAction>,
        crate::session_error::QueryServiceError,
    >;

    fn create_branch(
        &self,
        source: std::sync::Arc<str>,
        node: novarocks_sql_parser::ast::TrinoCreateBranch,
        cpu_context: crate::preparation::property_cpu_context::PropertyCpuContext,
        request: RequestContext,
        command: CommandContext,
        worker: crate::service::command_worker::WorkerInput,
    ) -> crate::service::command_worker::TypedCommandWorker;

    fn acquire_namespace_property_binding(
        &self,
        _name: &novarocks_sql::semantic::ObjectName,
        _request_context: &RequestContext,
    ) -> Result<CatalogNamespacePropertyBinding, CommandError> {
        Err(CommandError::new(
            CommandErrorKind::Unsupported,
            "catalog consumer does not provide namespace property bindings",
        ))
    }

    /// Acquire one real read source without deriving a mutation capability.
    fn acquire_procedure_binding(
        &self,
        _name: &novarocks_connector_types::CatalogName,
    ) -> Result<Option<novarocks_connector_api::connector::ConnectorControlPlanningPin>, CommandError>
    {
        Ok(None)
    }

    fn acquire_table_read_binding(
        &self,
        _name: &novarocks_sql::semantic::ObjectName,
        _request_context: &RequestContext,
    ) -> Result<CatalogTableReadBinding, CommandError> {
        Err(CommandError::new(
            CommandErrorKind::Unsupported,
            "catalog consumer does not provide table read bindings",
        ))
    }

    /// Acquire the actual target and one retained connector generation for
    /// property preparation under this immutable admitted request.
    fn acquire_table_property_binding(
        &self,
        _name: &novarocks_sql::semantic::ObjectName,
        _request_context: &RequestContext,
    ) -> Result<CatalogTablePropertyBinding, CommandError> {
        Err(CommandError::new(
            CommandErrorKind::Unsupported,
            "catalog consumer does not provide table property bindings",
        ))
    }

    fn prepare_catalog_publication_action(
        &self,
        _command: &CatalogSqlCommand,
        _request_context: &RequestContext,
        _command_context: &CommandContext,
    ) -> Result<Option<Box<dyn crate::session_control::GovernedStatementAction>>, CommandError>
    {
        Ok(None)
    }

    fn prepare_statement_action(
        &self,
        _command: CatalogSqlCommand,
        _request_context: RequestContext,
        _command_context: CommandContext,
    ) -> Result<Box<dyn crate::session_control::GovernedStatementAction>, CommandError> {
        Err(CommandError::new(
            CommandErrorKind::Unsupported,
            "catalog consumer does not provide a governed statement action",
        ))
    }

    fn execute(
        &self,
        command: CatalogSqlCommand,
        request_context: RequestContext,
        command_context: CommandContext,
    ) -> CommandFuture;
}

pub struct AnalyzeProperties {
    pub source: std::sync::Arc<str>,
    pub syntax: novarocks_sql_parser::ast::TrinoAnalyze,
    pub context: crate::preparation::property_cpu_context::PropertyCpuContext,
    pub cpu: std::sync::Arc<crate::planning_cpu::CoordinatorPlanningCpuSource>,
}

pub trait StatisticsCommandConsumer: Send + Sync + 'static {
    fn prepare_trino_analyze(
        &self,
        properties: AnalyzeProperties,
        request: &RequestContext,
        context: &novarocks_connector_api::connector::ConnectorRequestContext,
    ) -> Result<Box<dyn crate::session_control::GovernedStatementAction>, CommandError>;
    fn prepare_statement_action(
        &self,
        command: StatisticsSqlCommand,
        request_context: RequestContext,
        command_context: CommandContext,
    ) -> Result<Box<dyn crate::session_control::GovernedStatementAction>, CommandError>;

    fn execute(
        &self,
        command: StatisticsSqlCommand,
        request_context: RequestContext,
        command_context: CommandContext,
    ) -> CommandFuture;
}

#[cfg(test)]
mod tests {
    use std::time::{Duration, Instant};

    use crate::cancellation::deadlines::StatementService;
    use novarocks_connector_api::connector::ConnectorRequestContext;
    use novarocks_query_admission::AdmissionConfig;
    use novarocks_resource_api::stop::StopSource;

    use super::*;
    use crate::session_control::{SessionToken, StatementToken};

    #[test]
    fn command_context_exposes_the_statement_scope() {
        let control =
            StatementService::new(AdmissionConfig::default(), std::task::Waker::wake).unwrap();
        control.admission.open();
        let root = control.test_query();

        let expected_scope = root.statement.clone();
        let connector_context = ConnectorRequestContext::try_new(
            Instant::now() + Duration::from_secs(1),
            StopSource::new().view(),
            novarocks_connector_types::testkit::statement_operation_identity(),
        )
        .unwrap();
        let statement_token = StatementToken::new(
            SessionToken::new(
                crate::session_control::ClientSessionKey::new((7_u64 << 32) | 11_u64)
                    .expect("nonzero fixture session"),
            ),
            13,
        );
        let context = CommandContext::new(
            expected_scope.clone(),
            connector_context,
            statement_token,
            "test-principal",
        );

        assert_eq!(context.scope().id(), expected_scope.id());
        assert!(context.scope().check().is_ok());
        assert!(!context.connector_context().is_cancelled());
        assert_eq!(context.statement_token(), statement_token);
    }

    #[test]
    fn command_window_is_exact_and_survives_until_the_last_consumer_exit() {
        use novarocks_query_results::ResultClosingCut;
        let control = StatementService::new(
            AdmissionConfig {
                query_concurrency_limit: 1,
                ..AdmissionConfig::default()
            },
            std::task::Waker::wake,
        )
        .unwrap();
        let capacity = control.results.clone();
        control.admission.open();
        let (root, window) = control.test_window(ResultWindowClass::Local);
        let other = control.statement(None);
        let context_for = |scope| {
            CommandContext::new(
                scope,
                ConnectorRequestContext::try_new(
                    Instant::now() + Duration::from_secs(1),
                    StopSource::new().view(),
                    novarocks_connector_types::testkit::statement_operation_identity(),
                )
                .unwrap(),
                StatementToken::new(
                    SessionToken::new(
                        crate::session_control::ClientSessionKey::new((7_u64 << 32) | 11_u64)
                            .expect("nonzero fixture session"),
                    ),
                    13,
                ),
                "test-principal",
            )
        };
        assert_eq!(
            context_for(other)
                .with_result_window(window.retain_alias())
                .err()
                .unwrap()
                .kind(),
            CommandErrorKind::Conflict
        );
        let closing = root
            .statement
            .results()
            .closing(ResultClosingCut::OriginatingFailure);
        assert_eq!(
            context_for(root.statement.clone())
                .with_result_window(closing.retain_alias())
                .err()
                .unwrap()
                .kind(),
            CommandErrorKind::Conflict
        );
        drop(closing);
        let context = context_for(root.statement.clone())
            .with_result_window(window.retain_alias())
            .unwrap();
        assert_eq!(
            context.result_window_alias().unwrap().class(),
            ResultWindowClass::Local
        );
        assert_eq!(
            context
                .clone()
                .with_result_window(window.retain_alias())
                .err()
                .unwrap()
                .kind(),
            CommandErrorKind::Conflict
        );
        let consumer = context.clone();
        let late_context = context_for(root.statement.clone());
        let late_alias = window.retain_alias();
        root.statement.settle();
        assert_eq!(
            late_context
                .with_result_window(late_alias)
                .err()
                .unwrap()
                .kind(),
            CommandErrorKind::Rejected
        );

        drop(window);
        drop(context);
        assert_eq!(capacity.snapshot().held_positions, [0, 1, 0, 0]);
        drop(consumer);
        assert_eq!(capacity.snapshot().held_positions, [0; 4]);
    }
}

#[cfg(test)]
mod compile_control_tests {
    use super::*;
    use novarocks_scalar_types::CompileControlError;

    #[test]
    fn command_terminal_retains_control_without_inferring_from_display_text() {
        for control in [
            CompileControlError::Cancelled,
            CompileControlError::DeadlineExceeded,
            CompileControlError::ResourceExhausted,
        ] {
            let error = CommandError::from_compile_control(control.clone());
            assert_eq!(error.compile_control_error(), Some(control.clone()));
            assert_eq!(error.clone().compile_control_error(), Some(control.clone()));
            assert_eq!(
                CommandError::from(control.to_string()).compile_control_error(),
                None
            );
        }
    }
    #[test]
    fn cumulative_effect_truth_table_has_one_associative_idempotent_author() {
        use StatementExternalEffectDisposition::{
            CommitUnknown as X, KnownCommitted as C, KnownUncommitted as U,
        };
        let values = [None, Some(U), Some(X), Some(C)];
        let expected = [
            [None, Some(U), Some(X), Some(C)],
            [Some(U), Some(U), Some(X), Some(C)],
            [Some(X), Some(X), Some(X), Some(C)],
            [Some(C), Some(C), Some(C), Some(C)],
        ];
        for (i, a) in values.into_iter().enumerate() {
            assert_eq!(StatementExternalEffectDisposition::combine(a, a), a);
            for (j, b) in values.into_iter().enumerate() {
                assert_eq!(
                    StatementExternalEffectDisposition::combine(a, b),
                    expected[i][j]
                );
                for c in values {
                    assert_eq!(
                        StatementExternalEffectDisposition::combine(
                            StatementExternalEffectDisposition::combine(a, b),
                            c
                        ),
                        StatementExternalEffectDisposition::combine(
                            a,
                            StatementExternalEffectDisposition::combine(b, c)
                        )
                    );
                }
            }
        }
    }
}

#[cfg(test)]
mod sql_analysis_tests {
    use super::*;
    use novarocks_scalar_types::{
        CompileControlError, owned_resources::layout::LayoutResourceError,
    };
    use novarocks_sql::{analyze_error::AnalyzeError, compiler::SqlCompileError};
    use novarocks_sql_parser::Span;

    #[test]
    fn statement_source_renders_original_utf8_byte_coordinates_without_reviving_a_committed_refusal()
     {
        let source = "CREATE VIEW v AS\nSELECT '中文', missing";
        let start = source.find("missing").unwrap();
        let original = AnalyzeError::invalid_view("definition", Span::new(start, start + 7));
        let command = CommandError::from(SqlCompileError::Analyze(original.clone()));
        assert!(command.user_error().unwrap().location().is_none());
        let located = command.clone().with_analysis_source(source);
        let location = located.user_error().unwrap().location().unwrap();
        assert_eq!((location.line(), location.column()), (2, 18));
        assert_eq!(located.analyze_error(), Some(&original));
        let committed = command
            .with_external_effect_disposition(Some(
                StatementExternalEffectDisposition::CommitUnknown,
            ))
            .with_analysis_source(source);
        assert!(committed.user_error().is_none());
        assert!(committed.analyze_error().is_none());
    }

    #[test]
    fn every_original_analysis_kind_survives_the_command_boundary_without_a_kind_whitelist() {
        let span = Span::new(8, 11);
        for original in [
            AnalyzeError::missing_column_name("missing", span),
            AnalyzeError::duplicate_column_name("duplicate", span),
            AnalyzeError::mismatched_column_aliases("width", span),
            AnalyzeError::invalid_view("invalid", span),
            AnalyzeError::view_is_stale("stale", span),
            AnalyzeError::view_is_recursive("recursive", span),
            AnalyzeError::unknown_table("unknown", span),
            AnalyzeError::unsupported_expression("capability", span),
            AnalyzeError::internal("internal"),
        ] {
            let expected = original.to_user_error(None);
            let error = CommandError::from(SqlCompileError::Analyze(original.clone()));
            assert_eq!(error.analyze_error(), Some(&original));
            assert_eq!(error.user_error(), Some(&expected));
            assert_eq!(
                error.source().unwrap().downcast_ref::<AnalyzeError>(),
                Some(&original)
            );
            assert_eq!(error.clone(), error);
            assert_eq!(
                CommandError::from(original.to_string()).analyze_error(),
                None
            );
        }
    }

    #[test]
    fn ambiguous_or_committed_effect_cannot_be_projected_as_a_pure_analysis_refusal() {
        use StatementExternalEffectDisposition as D;
        for disposition in [D::KnownUncommitted, D::CommitUnknown, D::KnownCommitted] {
            let error = CommandError::from(SqlCompileError::Analyze(
                AnalyzeError::missing_column_name("missing", None),
            ))
            .with_external_effect_disposition(Some(disposition));
            assert_eq!(error.external_effect_disposition(), Some(disposition));
            assert_eq!(
                error.analyze_error().is_some(),
                disposition == D::KnownUncommitted
            );
            assert_eq!(
                error.user_error().is_some(),
                disposition == D::KnownUncommitted
            );
        }
    }

    #[test]
    fn compile_control_and_original_sources_keep_priority_over_analysis_projection() {
        for control in [
            CompileControlError::Cancelled,
            CompileControlError::DeadlineExceeded,
            CompileControlError::ResourceExhausted,
            CompileControlError::from_domain(LayoutResourceError::SourceModel),
        ] {
            let original = AnalyzeError::control(control.clone());
            let error = CommandError::from(SqlCompileError::Analyze(original.clone()));
            assert_eq!(error.compile_control_error(), Some(control.clone()));
            assert_eq!(error.analyze_error(), Some(&original));
            assert!(error.user_error().is_none());
            assert_eq!(
                error
                    .source()
                    .unwrap()
                    .downcast_ref::<CompileControlError>(),
                Some(&control)
            );
        }
        let source =
            novarocks_failure_types::SharedFailureCause::new(LayoutResourceError::SourceModel);
        let error = CommandError::from(SqlCompileError::CompilationSource(source.clone()));
        assert_eq!(error.failure_cause(), Some(&source));
        assert!(error.user_error().is_none());
        assert!(error.analyze_error().is_none());
    }
}
