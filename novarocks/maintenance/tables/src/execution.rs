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

//! Table-maintenance application ports shared with the Coordinator role application.
//!
//! This dependency-inversion boundary exposes only the typed engine
//! capabilities and application results needed by the coordinator owner. It does
//! not expose standalone engine state or connector handles.

use std::sync::Arc;

mod action_state;
pub(crate) mod cleanup_action;
pub mod command;
pub use novarocks_query::io_admission;
use novarocks_query::rewrite_capture;

pub mod rewrite_job;
pub mod rewrite_port;

pub use action_state::MaintenanceActionState;
pub(crate) mod iceberg;

use crate::runtime::TerminalError;
use crate::{
    MaintenanceActionOutcome, MaintenanceActionRequest, MaintenanceEffectId, MaintenanceTarget,
};

pub const TABLE_MAINTENANCE_SERVICE_UNAVAILABLE: &str = "table maintenance service is not injected";

#[derive(Clone, Copy, Debug)]
pub struct MaintenanceRequestContext<'a> {
    pub current_catalog: Option<&'a str>,
    pub current_database: &'a str,
}

#[derive(Clone, Debug)]
pub enum MaintenanceStatementResult {
    Ok,
    Procedure(Option<crate::ProcedureMetrics>),
}

/// CLS-R2 boundary: the implementation moves to the coordinator with the rest of
/// the maintenance application; this stable Core domain port remains available
/// to the Coordinator MV background runtime until CLS-R3.
// Design: ADR-0083 (docs/adr/ADR-0083-frontend-owns-table-maintenance-execution-port.md)
#[async_trait::async_trait]
pub trait TableMaintenanceEngine: Send + Sync {
    fn resolve_target(
        &self,
        name_parts: &[String],
        context: MaintenanceRequestContext<'_>,
    ) -> Result<MaintenanceTarget, novarocks_catalog::resolver::TargetResolutionError>;

    async fn reject_user_action_on_mv(
        &self,
        target: &MaintenanceTarget,
    ) -> Result<(), novarocks_query::session_error::QueryServiceError>;

    async fn execute_action(
        &self,
        state: &MaintenanceActionState,
        request: MaintenanceActionRequest,
    ) -> Result<MaintenanceActionOutcome, TerminalError>;

    /// Automatic metadata effects retain the MV owner's exact identity and
    /// the connector's typed terminal state. A missing implementation closes
    /// management before a connector call.
    async fn execute_automatic_metadata_action(
        &self,
        _state: &MaintenanceActionState,
        _request: MaintenanceActionRequest,
        _effect_id: MaintenanceEffectId,
    ) -> Result<crate::AutomaticMaintenanceOutcome, TerminalError> {
        Err(TerminalError::pre_effect_failed(
            "automatic metadata maintenance identity is unsupported",
        ))
    }
}

#[async_trait::async_trait]
pub trait TableMaintenanceService: Send + Sync {
    /// Executes one already-lowered maintenance write statement. The parser
    /// owner has consumed SQL syntax before this boundary, so implementations
    /// must not reparse or probe raw source text.
    async fn handle_typed_statement(
        &self,
        _engine: &dyn TableMaintenanceEngine,
        _state: &MaintenanceActionState,
        _statement: crate::statement::ParsedMaintenanceStatement,
        _context: MaintenanceRequestContext<'_>,
    ) -> Result<MaintenanceStatementResult, TerminalError> {
        Err(TerminalError::pre_effect_failed(
            TABLE_MAINTENANCE_SERVICE_UNAVAILABLE,
        ))
    }

    #[cfg(novarocks_dev_controls)]
    fn statement_test_controls(&self) -> Option<Arc<crate::statement::MaintenanceTestControls>> {
        None
    }
    fn original_optimize_host(&self) -> Result<OriginalOptimizeHost, String> {
        Err("original Optimize statement host is unavailable".into())
    }
}

#[doc(hidden)]
pub struct OriginalOptimizeHost {
    pub(crate) product: Arc<crate::product::TableMaintenanceProduct>,
}

/// One foreground SQL maintenance command bound to the exact request admitted
/// by Coordinator.  It deliberately contains only the maintenance kernel and
/// immutable request facts; it cannot recover an application facade or capture
/// a second topology, deadline, or cancellation scope.
#[derive(Clone)]
pub(crate) struct RequestScopedMaintenanceEngine {
    kernel: crate::kernel::MaintenanceExecutionKernel,
    execution: novarocks_query::admitted_query_context::QueryExecutionContext,
    connector_context: novarocks_connector_api::connector::ConnectorRequestContext,
    mv_step: Option<MvMaintenanceStep>,
    metadata_target: Option<(
        MaintenanceTarget,
        novarocks_connector_api::connector::ConnectorControlPlanningPin,
    )>,
}

/// A child needs the original private object and a typed return channel.
/// Only the enclosing MV action can finish the client report.
#[derive(Clone)]
pub struct MvMaintenanceStep {
    pub table: novarocks_connector_types::ConnectorTableIdentity,
    pub target: novarocks_connector_api::connector::ConnectorMvMaintenanceTarget,
    pub scope: Option<novarocks_connector_api::connector::ConnectorMvStorageScope>,
    pub output: crate::statement::result::StepOutput,
}

impl RequestScopedMaintenanceEngine {
    fn with_mv_step(mut self, step: Option<MvMaintenanceStep>) -> Self {
        self.mv_step = step;
        self
    }

    fn trace_mv_operation(&self, operation: impl std::fmt::Debug) {
        if let Some(step) = &self.mv_step {
            tracing::info!(query_id=?self.execution.cancellation().decision().map(|d|d.query_id()),storage=?step.target.role,?operation,"Prepared MV maintenance operation");
        }
    }

    fn owns_target(
        &self,
        target: &MaintenanceTarget,
    ) -> Result<bool, novarocks_query::session_error::QueryServiceError> {
        let Some(step) = &self.mv_step else {
            return Ok(false);
        };
        let identity = Self::target_identity(target)
            .map_err(novarocks_query::command_result::internal_error)?;
        if &step.table != &identity {
            return Err(novarocks_query::command_result::internal_error(
                "MV maintenance changed its retained target".to_owned(),
            ));
        }
        Ok(true)
    }

    /// Retain the selected connector fact from the same original target gate.
    pub(crate) fn resolve_target_with_connector(
        &self,
        name_parts: &[String],
        context: MaintenanceRequestContext<'_>,
    ) -> Result<
        (MaintenanceTarget, novarocks_connector_types::ConnectorName),
        novarocks_catalog::resolver::TargetResolutionError,
    > {
        let target = novarocks_catalog::resolver::resolve_existing_table_target(
            &self.kernel,
            &novarocks_sql::semantic::ObjectName {
                parts: name_parts.to_vec(),
            },
            context.current_catalog,
            context.current_database,
        )?;
        let catalog_name = novarocks_connector_types::CatalogName::parse(&target.catalog)
            .map_err(|error| error.to_string())?;
        self.kernel
            .connector_control()
            .acquire_current_metadata_maintenance(&catalog_name)
            .map_err(|error| error.to_string())?;
        Ok((
            MaintenanceTarget {
                catalog: target.catalog,
                namespace: target.namespace,
                table: target.table,
            },
            target.connector_name,
        ))
    }

    pub(crate) async fn reject_direct_rewrite_on_mv(
        &self,
        target: &MaintenanceTarget,
        exact_lease: &novarocks_connector_api::connector::ConnectorControlPlanningPin,
    ) -> Result<(), novarocks_query::session_error::QueryServiceError> {
        self.kernel
            .protection()
            .check(
                exact_lease,
                &novarocks_catalog::resolver::ResolvedTableTarget {
                    connector_name: novarocks_connector_types::ConnectorName::parse("iceberg")
                        .expect("static Iceberg connector name"),
                    catalog: target.catalog.clone(),
                    namespace: target.namespace.clone(),
                    table: target.table.clone(),
                },
                self.connector_context.clone(),
            )
            .await
    }

    pub(crate) async fn reject_direct_rewrite_on_mv_governed(
        &self,
        target: &MaintenanceTarget,
        exact_lease: &novarocks_connector_api::connector::ConnectorControlPlanningPin,
        cpu: Arc<dyn novarocks_connector_api::connector::ConnectorMetadataCpuPort>,
    ) -> Result<(), novarocks_query::session_error::QueryServiceError> {
        if self.owns_target(target)? {
            return Ok(());
        }
        self.kernel
            .protection()
            .guarded_object(
                exact_lease,
                &novarocks_catalog::resolver::ResolvedTableTarget {
                    connector_name: novarocks_connector_types::ConnectorName::parse("iceberg")
                        .expect("static Iceberg connector name"),
                    catalog: target.catalog.clone(),
                    namespace: target.namespace.clone(),
                    table: target.table.clone(),
                },
                self.connector_context.clone(),
                cpu,
            )
            .await
            .map(drop)
    }

    pub fn new(
        kernel: crate::kernel::MaintenanceExecutionKernel,
        execution: novarocks_query::admitted_query_context::QueryExecutionContext,
        connector_context: novarocks_connector_api::connector::ConnectorRequestContext,
    ) -> Self {
        Self {
            kernel,
            execution,
            connector_context,
            mv_step: None,
            metadata_target: None,
        }
    }

    fn with_metadata_target(
        mut self,
        target: MaintenanceTarget,
        planning: novarocks_connector_api::connector::ConnectorControlPlanningPin,
    ) -> Self {
        self.metadata_target = Some((target, planning));
        self
    }

    fn target_identity(
        target: &MaintenanceTarget,
    ) -> Result<novarocks_connector_types::ConnectorTableIdentity, String> {
        let catalog_name = novarocks_connector_types::CatalogName::parse(&target.catalog)
            .map_err(|error| error.to_string())?;
        Ok(novarocks_connector_types::ConnectorTableIdentity {
            catalog_name,
            namespace: target.namespace.clone().into(),
            table: target.table.clone().into(),
        })
    }
}

#[cfg(test)]
fn maintenance_target_rebind_from_connector_result(
    binding: Result<(), novarocks_connector_types::ConnectorError>,
) -> Result<crate::MaintenanceTargetRebind, String> {
    use crate::MaintenanceTargetRebind;
    use novarocks_connector_types::ConnectorTableObjectBindingFailure;
    match binding {
        Ok(_) => Ok(MaintenanceTargetRebind::Bound),
        Err(error) => match error.table_object_binding_failure() {
            Some(ConnectorTableObjectBindingFailure::Replaced) => {
                Ok(MaintenanceTargetRebind::Replaced)
            }
            Some(ConnectorTableObjectBindingFailure::Missing) => {
                Ok(MaintenanceTargetRebind::Missing)
            }
            None => Err(format!(
                "rebind maintenance target object identity: {error}"
            )),
        },
    }
}

#[async_trait::async_trait]
impl TableMaintenanceEngine for RequestScopedMaintenanceEngine {
    fn resolve_target(
        &self,
        name_parts: &[String],
        context: MaintenanceRequestContext<'_>,
    ) -> Result<MaintenanceTarget, novarocks_catalog::resolver::TargetResolutionError> {
        if let Some((target, _)) = &self.metadata_target {
            let retained_parts = [
                target.catalog.as_str(),
                target.namespace.as_str(),
                target.table.as_str(),
            ];
            if !name_parts.iter().map(String::as_str).eq(retained_parts) {
                return Err("metadata action changed its retained target"
                    .to_string()
                    .into());
            }
            return Ok(target.clone());
        }
        self.resolve_target_with_connector(name_parts, context)
            .map(|(target, _connector)| target)
    }

    async fn reject_user_action_on_mv(
        &self,
        target: &MaintenanceTarget,
    ) -> Result<(), novarocks_query::session_error::QueryServiceError> {
        use novarocks_connector_api::connector::ConnectorControlResolver;
        use novarocks_connector_types::CatalogName;
        if let Some((original, planning)) = &self.metadata_target {
            if original != target {
                return Err(novarocks_query::command_result::internal_error(
                    "metadata guard changed its retained target".to_owned(),
                ));
            }
            if self.owns_target(target)? {
                return Ok(());
            }
            return self.reject_direct_rewrite_on_mv(target, planning).await;
        }
        let catalog_name = CatalogName::parse(&target.catalog).map_err(|error| {
            novarocks_query::command_result::internal_error(format!(
                "parse Iceberg catalog identity for MV guard: {error}"
            ))
        })?;
        let exact_lease = ConnectorControlResolver::acquire_current(
            self.kernel.connector_control().as_ref(),
            &catalog_name,
        )
        .map_err(|e| self.kernel.protection().connector_error(e))?;
        self.reject_direct_rewrite_on_mv(target, &exact_lease).await
    }

    async fn execute_action(
        &self,
        state: &MaintenanceActionState,
        request: MaintenanceActionRequest,
    ) -> Result<MaintenanceActionOutcome, TerminalError> {
        state.install_engine(self.clone())?;
        state.execute(request).await
    }

    async fn execute_automatic_metadata_action(
        &self,
        state: &MaintenanceActionState,
        request: MaintenanceActionRequest,
        effect_id: MaintenanceEffectId,
    ) -> Result<crate::AutomaticMaintenanceOutcome, TerminalError> {
        state
            .install_engine(self.clone())
            .map_err(TerminalError::pre_effect_failed)?;
        state.execute_automatic(request, effect_id).await
    }
}

#[cfg(test)]
mod maintenance_target_rebind_tests {
    use crate::MaintenanceTargetRebind;
    use crate::runtime::MaintenanceJobState;
    use novarocks_connector_types::{
        ConnectorError, ConnectorErrorKind, ConnectorTableObjectBindingFailure,
    };

    use super::maintenance_target_rebind_from_connector_result;

    #[test]
    fn rebind_accepts_the_same_physical_object() {
        assert_eq!(
            maintenance_target_rebind_from_connector_result(Ok(())).expect("bound"),
            MaintenanceTargetRebind::Bound
        );
    }

    #[test]
    fn rebind_classifies_replacement_without_reading_the_error_message() {
        let error = ConnectorError::table_object_binding(
            ConnectorTableObjectBindingFailure::Replaced,
            "unrelated connector wording",
        );

        assert_eq!(
            maintenance_target_rebind_from_connector_result(Err(error)).expect("replacement"),
            MaintenanceTargetRebind::Replaced
        );
    }

    #[test]
    fn rebind_classifies_missing_without_reading_the_error_message() {
        let error = ConnectorError::table_object_binding(
            ConnectorTableObjectBindingFailure::Missing,
            "unrelated connector wording",
        );

        assert_eq!(
            maintenance_target_rebind_from_connector_result(Err(error)).expect("missing"),
            MaintenanceTargetRebind::Missing
        );
    }

    #[test]
    fn rebind_keeps_connector_unsupported_as_an_error() {
        let error = ConnectorError::new(
            ConnectorErrorKind::Unsupported,
            "connector does not implement target rebinding",
        );

        let error = maintenance_target_rebind_from_connector_result(Err(error))
            .expect_err("unsupported is not replacement");

        assert!(error.contains("Unsupported"));
    }

    #[test]
    fn optimize_target_replacement_has_a_stable_show_value() {
        assert_eq!(
            MaintenanceJobState::TargetReplaced.as_str(),
            "TARGET_REPLACED"
        );
    }
}

#[cfg(test)]
mod rewrite_selected_failure_tests {
    use super::*;
    use novarocks_failure_types::FailureProjection;
    use novarocks_query::api::ExecutionFailurePresentation;
    use novarocks_query::{
        cancellation::QueryCancellationReason,
        session_error::{QueryServiceError, QueryServiceErrorKind},
    };

    #[test]
    fn rewrite_guard_retains_selected_input_but_does_not_infer_one_from_text() {
        let input = novarocks_query::session_outcome::cancellation_failure_input(
            QueryCancellationReason::ExplicitKill {
                requester_session: novarocks_query::session_control::ClientSessionKey::new(17)
                    .expect("nonzero fixture requester"),
            },
        );
        let terminal = rewrite_job::guard_terminal_error(
            QueryServiceError::from_execution_failure(input.clone()),
        );
        assert_eq!(terminal.execution_failure, Some(input.clone()));
        assert_eq!(terminal.compile_control, None);
        let projected = rewrite_job::computation_service_error(terminal);
        assert_eq!(projected.execution_failure(), Some(&input));
        let plain = rewrite_job::guard_terminal_error(QueryServiceError::new(
            QueryServiceErrorKind::Internal,
            input.user_error().to_string(),
        ));
        assert_eq!(plain.execution_failure, None);
        assert_eq!(plain.compile_control, None);
        assert_eq!(plain.failure_cause, None);
    }

    #[test]
    fn rewrite_guard_preserves_original_connector_cause_and_fact_through_service_projection() {
        let source = novarocks_failure_types::SharedFailureCause::new(
            novarocks_connector_types::ConnectorError::new(
                novarocks_connector_types::ConnectorErrorKind::Unavailable,
                "private connector source diagnostic",
            ),
        );
        let terminal = rewrite_job::guard_terminal_error(QueryServiceError::from_failure_cause(
            source.clone(),
        ));
        assert_eq!(terminal.failure_cause.as_ref(), Some(&source));
        assert_eq!(
            terminal.selected_failure_fact(),
            Some(source.failure_fact())
        );
        assert_eq!(terminal.compile_control, None);
        let projected = rewrite_job::computation_service_error(terminal);
        assert_eq!(projected.failure_cause(), Some(&source));
        assert_eq!(
            projected.execution_failure().unwrap().fact(),
            source.failure_fact()
        );
    }
}
