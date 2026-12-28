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

//! Sealed request-local inputs consumed by query execution after SQL
//! compilation. SQL receives opaque binding tokens only; these modules retain
//! the paired exact connector admission and never reacquire a newer binding.

pub mod statistics;
pub mod time_travel;
pub(crate) mod write_sink;

use std::sync::Arc;

use novarocks_query::{
    cancellation::QueryCancellationView,
    session_error::QueryServiceError,
    statement_workers::{WorkerRequirement, WorkerWaitError},
};
use novarocks_sql::compiler::{
    OptimizerWorkerCount, SqlAnalyzeRequest, SqlCancellationObservation, SqlRuleStatisticsObserver,
};

#[derive(Clone)]
pub(crate) struct QueryCancellationObservation {
    view: QueryCancellationView,
}

impl QueryCancellationObservation {
    pub(crate) fn new(view: QueryCancellationView) -> Self {
        Self { view }
    }
}

impl SqlCancellationObservation for QueryCancellationObservation {
    fn is_cancelled(&self) -> bool {
        self.view.is_cancelled()
    }
}

pub fn sql_cancellation_observation(
    view: QueryCancellationView,
) -> Arc<dyn SqlCancellationObservation> {
    Arc::new(QueryCancellationObservation::new(view))
}

/// Wait for the workers a statement needs and return the count it is costed
/// for. Call it after binding and before the planning limit starts.
pub(crate) async fn wait_for_workers(
    execution: &novarocks_query::admitted_query_context::QueryExecutionContext,
) -> Result<OptimizerWorkerCount, QueryServiceError> {
    let workers = execution
        .workers()
        .ready(WorkerRequirement::Configured)
        .await?;
    Ok(OptimizerWorkerCount::new(Some(workers)))
}

/// The current worker count, for statements that describe a plan without
/// running it.
pub(crate) fn current_worker_count(
    execution: &novarocks_query::admitted_query_context::QueryExecutionContext,
) -> Result<OptimizerWorkerCount, QueryServiceError> {
    let workers = execution
        .workers()
        .current()
        .map_err(WorkerWaitError::Topology)?;
    Ok(OptimizerWorkerCount::new(workers))
}

/// Borrow the original statement's control and path fold allocation authority.
pub(crate) fn sql_compile_control_from_execution(
    execution: &novarocks_query::admitted_query_context::QueryExecutionContext,
) -> novarocks_sql::compiler::SqlCompileControl {
    let control = novarocks_sql::compiler::SqlCompileControl::new(
        execution.deadline(),
        sql_cancellation_observation(execution.cancellation().clone()),
    );
    let control = report_rule_statistics(control, execution.rule_statistics_observer().cloned());
    let control = match execution.fold_dependency_observer() {
        Some(observer) => control.with_fold_dependency_observer(Arc::clone(observer)),
        None => control,
    };
    if let Some(capacity) = execution.result_capacity() {
        let scope = capacity.scope().clone();
        let window = capacity.try_window_alias().map_err(|cause| {
            novarocks_scalar_types::CompileControlError::Source(
                novarocks_failure_types::SharedFailureCause::new(cause),
            )
        });
        return control.with_json_path_fold_allocator(Arc::new(move |control| {
            let window = window.as_ref().map_err(Clone::clone)?;
            super::required_constant_eval::original_path_fold_allocator(&scope, window, control)
        }));
    }
    control
}

struct ConnectorCancellationObservation {
    stop: novarocks_resource_api::stop::StopToken,
}

impl SqlCancellationObservation for ConnectorCancellationObservation {
    fn is_cancelled(&self) -> bool {
        self.stop.is_stopped()
    }
}

/// Project only the admitted request's existing deadline and stop authority.
/// SQL compilation receives no Connector admission or storage capability.
pub(crate) fn sql_compile_control_from_connector_request(
    context: &novarocks_connector_api::connector::ConnectorRequestContext,
) -> novarocks_sql::compiler::SqlCompileControl {
    novarocks_sql::compiler::SqlCompileControl::new(
        Some(context.deadline()),
        Arc::new(ConnectorCancellationObservation {
            stop: context.stop().clone(),
        }),
    )
}

/// Planning for a connector-prepared statement observes the original statement
/// itself, whose planning limit starts after the connector request was made.
pub(crate) fn sql_compile_control_from_statement(
    context: &novarocks_connector_api::connector::ConnectorRequestContext,
    cancellation: &QueryCancellationView,
) -> novarocks_sql::compiler::SqlCompileControl {
    let control = novarocks_sql::compiler::SqlCompileControl::new(
        Some(context.deadline()),
        sql_cancellation_observation(cancellation.clone()),
    );
    report_rule_statistics(control, cancellation.rule_statistics_observer())
}

fn report_rule_statistics(
    control: novarocks_sql::compiler::SqlCompileControl,
    observer: Option<Arc<SqlRuleStatisticsObserver>>,
) -> novarocks_sql::compiler::SqlCompileControl {
    match observer {
        Some(observer) => control.with_rule_statistics_observer(observer),
        None => control,
    }
}

#[allow(
    dead_code,
    reason = "Post-compile planning inputs remain explicit for target-gated assembly callers."
)]
pub(crate) struct PostCompilePlanningContext<'a> {
    pub(crate) table_bindings:
        Arc<crate::catalog_application::query_bindings::QueryTableBindingStore>,
    pub(crate) connector_controls:
        &'a dyn novarocks_connector_api::connector::ConnectorControlResolver,
    pub(crate) connector_context: &'a novarocks_connector_api::connector::ConnectorRequestContext,
}

#[allow(
    dead_code,
    reason = "The aggregate planning input is retained for target-gated assembly callers."
)]
pub(crate) struct QueryPlanningInputs<'a> {
    pub(crate) analyze_request: SqlAnalyzeRequest<'a>,
    pub(crate) post_compile: PostCompilePlanningContext<'a>,
}

#[cfg(test)]
mod tests {
    use super::sql_compile_control_from_connector_request;
    use novarocks_connector_api::connector::ConnectorRequestContext;
    use novarocks_resource_api::stop::StopSource;
    use novarocks_scalar_types::{CompileControlError, CompilePhase, PureCompileControl};
    use std::time::{Duration, Instant};

    #[test]
    fn connector_compile_projection_observes_the_same_stop_and_deadline() {
        let stop = StopSource::new();
        let deadline = Instant::now() + Duration::from_secs(60);
        let context = ConnectorRequestContext::try_new(
            deadline,
            stop.view(),
            novarocks_connector_types::testkit::statement_operation_identity(),
        )
        .unwrap();
        let control = sql_compile_control_from_connector_request(&context);
        assert_eq!(control.deadline(), Some(deadline));
        assert_eq!(control.checkpoint(CompilePhase::Validate, 0), Ok(()));
        drop(context);
        stop.request_stop();
        assert_eq!(
            control.checkpoint(CompilePhase::Validate, 256),
            Err(CompileControlError::Cancelled)
        );

        let expired = Instant::now() - Duration::from_secs(1);
        let context = ConnectorRequestContext::try_new(
            expired,
            StopSource::new().view(),
            novarocks_connector_types::testkit::statement_operation_identity(),
        )
        .unwrap();
        let control = sql_compile_control_from_connector_request(&context);
        assert_eq!(control.deadline(), Some(expired));
        assert_eq!(
            control.checkpoint(CompilePhase::Validate, 0),
            Err(CompileControlError::DeadlineExceeded)
        );
    }
}

#[cfg(test)]
mod dependency_projection_tests {
    use super::sql_compile_control_from_execution;
    use novarocks_query::{
        admitted_query_context::QueryExecutionContext,
        cancellation::{QueryCancellationReason, QueryCancellationSource},
    };
    use novarocks_scalar_types::{CompileControlError, CompilePhase, PureCompileControl};
    use novarocks_sql::compiler::{SessionOptimizerSettings, SqlFoldDependencyObserver};
    use std::sync::Arc;
    use std::time::{Duration, Instant};

    struct Observer;
    impl SqlFoldDependencyObserver for Observer {}

    #[test]
    fn sql_dependency_execution_projector_keeps_original_deadline_and_cancellation() {
        let cancellation = QueryCancellationSource::new();
        let deadline = Instant::now() + Duration::from_secs(60);
        let context = QueryExecutionContext::new(
            novarocks_cluster_types::ClusterRole::Coordinator,
            novarocks_query::statement_workers::testkit::statement_workers(0),
            Some(deadline),
            cancellation.view(),
            SessionOptimizerSettings::default(),
            novarocks_sql::sql_mode::SqlSemanticSettings::default(),
        )
        .with_fold_dependency_observer(Arc::new(Observer));
        let control = sql_compile_control_from_execution(&context);
        assert_eq!(control.deadline(), Some(deadline));
        assert_eq!(
            control.checkpoint(CompilePhase::CarrierPreflight, 0),
            Ok(())
        );
        cancellation.request(QueryCancellationReason::ClientDisconnected);
        assert_eq!(
            control.checkpoint(CompilePhase::CarrierPreflight, 0),
            Err(CompileControlError::Cancelled)
        );
    }

    /// ANALYZE plans under a stop source of its own.
    #[tokio::test]
    async fn a_computation_reports_its_rules_to_the_original_statement() {
        use novarocks_query::cancellation::deadlines::StatementService;
        use novarocks_query::{
            query_control::QueryApplicationControl,
            session_control::{QueryControlService, SessionIdentity},
        };
        use novarocks_query_admission::AdmissionConfig;
        use novarocks_query_results::ResultWindowClass;
        let service = QueryControlService::new(Arc::new(QueryApplicationControl::default()));
        let session = service
            .register_session(SessionIdentity::client_statement(
                service.mint_client_query_id(),
                novarocks_query::identity::StatementIdentity::declared("root").unwrap(),
            ))
            .unwrap();
        let workload =
            StatementService::new(AdmissionConfig::default(), std::task::Waker::wake).unwrap();
        workload.admission.open();
        let owner = service
            .begin_queued_governed_query_statement_with_result(
                session.token(),
                &workload.clone(),
                None,
                None,
                None,
                ResultWindowClass::Local,
                novarocks_query_admission::StatementScheduling::for_default_group(),
            )
            .await
            .unwrap();
        let context = |cancellation| {
            QueryExecutionContext::new(
                novarocks_cluster_types::ClusterRole::Coordinator,
                novarocks_query::statement_workers::testkit::statement_workers(0),
                None,
                cancellation,
                SessionOptimizerSettings::default(),
                novarocks_sql::sql_mode::SqlSemanticSettings::default(),
            )
        };
        let executions = || -> u64 {
            let totals = service.optimizer_rule_totals().unwrap().snapshot();
            totals.iter().map(|(_, record)| record.executions).sum()
        };
        let plan = |execution: &QueryExecutionContext| {
            let before = executions();
            crate::query_execution::tests::complete_observed_fixture(
                &[&crate::fixtures::functions::Value],
                "SELECT a FROM (VALUES 1, 2) AS t(a) ORDER BY a LIMIT 1",
                SessionOptimizerSettings::default(),
                sql_compile_control_from_execution(execution),
            );
            executions() - before
        };
        let statement = context(owner.query_cancellation());
        let stop = QueryCancellationSource::new();
        assert!(plan(&statement) > 0);
        assert_eq!(plan(&context(stop.view())), 0);
        assert!(plan(&context(stop.view()).with_rule_statistics_of(&statement)) > 0);
        let _ = owner.protocol_fail();
    }
}
