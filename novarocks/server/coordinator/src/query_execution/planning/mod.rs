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

use novarocks_query::cancellation::QueryCancellationView;
use novarocks_sql::compiler::{SqlAnalyzeRequest, SqlCancellationObservation};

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

/// The worker count a statement is costed for, from the topology it holds.
pub(crate) fn optimizer_worker_count(
    execution: &novarocks_query::admitted_query_context::QueryExecutionContext,
) -> novarocks_sql::compiler::OptimizerWorkerCount {
    let workers = u32::try_from(execution.topology().targets().len()).unwrap_or(u32::MAX);
    novarocks_sql::compiler::OptimizerWorkerCount::new(std::num::NonZeroU32::new(workers))
}

/// Borrow the original statement's control and path fold allocation authority.
pub(crate) fn sql_compile_control_from_execution(
    execution: &novarocks_query::admitted_query_context::QueryExecutionContext,
) -> novarocks_sql::compiler::SqlCompileControl {
    let control = novarocks_sql::compiler::SqlCompileControl::new(
        execution.deadline(),
        sql_cancellation_observation(execution.cancellation().clone()),
    );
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
    novarocks_sql::compiler::SqlCompileControl::new(
        Some(context.deadline()),
        sql_cancellation_observation(cancellation.clone()),
    )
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
        api::WorkerTopologySnapshot,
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
            WorkerTopologySnapshot::empty(3),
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
}
