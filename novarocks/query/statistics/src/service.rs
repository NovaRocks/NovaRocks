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

//! Original statement statistics composition.
use super::{
    application, attempt_executor::StatisticsStatementExecutor, read::StatisticsReadService,
};
use std::sync::Arc;
pub struct CoordinatorStatisticsApplicationPort {
    statement_executor: Arc<dyn StatisticsStatementExecutor>,
    target_resolver: Arc<dyn application::StatisticsTargetResolver>,
    read: StatisticsReadService,
}
impl CoordinatorStatisticsApplicationPort {
    pub fn new(
        target_resolver: Arc<dyn application::StatisticsTargetResolver>,
        statement_executor: Arc<dyn StatisticsStatementExecutor>,
        read: StatisticsReadService,
    ) -> Self {
        Self {
            statement_executor,
            target_resolver,
            read,
        }
    }
}
impl application::StatisticsApplicationPort for CoordinatorStatisticsApplicationPort {
    fn prepare_analyze(
        &self,
        target: application::StatisticsTableTarget,
        columns: super::attempt_executor::AnalyzeColumns,
        execution: &novarocks_query::admitted_query_context::QueryExecutionContext,
        context: &novarocks_connector_api::connector::ConnectorRequestContext,
    ) -> Result<
        Box<dyn novarocks_query::session_control::GovernedStatementAction>,
        application::StatisticsApplicationError,
    > {
        if novarocks_sql::system_table::is_system_table_name(&target.catalog, &target.namespace) {
            return Err(
                application::StatisticsApplicationError::from_connector_error(
                    novarocks_connector_types::ConnectorError::new(
                        novarocks_connector_types::ConnectorErrorKind::Unsupported,
                        "statistics collection on system tables is unsupported",
                    ),
                ),
            );
        }
        self.statement_executor.prepare_statement(
            self.target_resolver.clone(),
            target,
            columns,
            execution,
            context,
        )
    }

    fn prepare_statement_action(
        &self,
        command: application::StatisticsApplicationCommand,
        execution: &novarocks_query::admitted_query_context::QueryExecutionContext,
        context: &novarocks_connector_api::connector::ConnectorRequestContext,
        family: novarocks_result_types::ClientPresentationFamily,
    ) -> Result<
        Box<dyn novarocks_query::session_control::GovernedStatementAction>,
        application::StatisticsApplicationError,
    > {
        match command {
            application::StatisticsApplicationCommand::AnalyzeTable { target, columns } => self
                .prepare_analyze(
                    target,
                    super::attempt_executor::AnalyzeColumns::Ready(columns),
                    execution,
                    context,
                ),
            application::StatisticsApplicationCommand::ShowStats { target } => {
                self.read.prepare_action(target, execution, context, family)
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use novarocks_failure_types::FailureProjection;
    use novarocks_query::api::ExecutionFailurePresentation;
    use novarocks_query::{
        admitted_query_context::QueryExecutionContext, cancellation::QueryCancellationSource,
        session_control::GovernedStatementAction,
    };
    use std::sync::atomic::{AtomicUsize, Ordering};

    #[derive(Default)]
    struct UnusedPorts(AtomicUsize);
    impl application::StatisticsTargetResolver for UnusedPorts {}
    impl StatisticsStatementExecutor for UnusedPorts {
        fn prepare_statement(
            &self,
            _: Arc<dyn application::StatisticsTargetResolver>,
            _: application::StatisticsTableTarget,
            _: super::super::attempt_executor::AnalyzeColumns,
            _: &QueryExecutionContext,
            _: &novarocks_connector_api::connector::ConnectorRequestContext,
        ) -> Result<Box<dyn GovernedStatementAction>, application::StatisticsApplicationError>
        {
            self.0.fetch_add(1, Ordering::SeqCst);
            Err(application::StatisticsApplicationError::new(
                "ordinary statement reached executor",
            ))
        }
    }

    #[tokio::test]
    async fn system_analyze_refuses_before_capacity_connector_io_and_capture() {
        let unused = Arc::new(UnusedPorts::default());
        let runtime = tokio::runtime::Handle::current();
        let read = StatisticsReadService::new(
            unused.clone(),
            novarocks_query::blocking_io::ConnectorBlockingIoSupervisor::new(runtime.clone()),
            runtime,
            Arc::new(novarocks_query::view::QueryViewService::new()),
            |_| unreachable!("system targets never reach document observation"),
        );
        let executor = crate::command::StatisticsCommandExecutor::new(Arc::new(
            CoordinatorStatisticsApplicationPort::new(unused.clone(), unused.clone(), read),
        ));
        // No capacity, CPU or I/O source exists. The system predicate must
        // select Unsupported before attempting any ordinary preparation.
        let execution = QueryExecutionContext::new(
            novarocks_cluster_types::ClusterRole::Coordinator,
            novarocks_query::statement_workers::testkit::statement_workers(0),
            None,
            QueryCancellationSource::new().view(),
            Default::default(),
            Default::default(),
        );
        let context = novarocks_catalog::test_support::test_request_context();
        let family =
            novarocks_result_types::ClientPresentationFamily::TrinoJson(Default::default());
        for (sql, catalog, namespace) in [
            ("ANALYZE system.metadata.materialized_views", None, "db"),
            ("ANALYZE SYSTEM.INFORMATION_SCHEMA.TABLES", None, "db"),
            ("ANALYZE catalog.information_schema.tables", None, "db"),
            ("ANALYZE tables", Some("catalog"), "information_schema"),
        ] {
            let statement = novarocks_query::sql::parse_single_statement(sql).unwrap();
            let novarocks_sql_parser::ast::TrinoStatement::Analyze(statement) = statement else {
                panic!("typed statistics command")
            };
            let command = novarocks_sql::semantic::StatisticsSqlCommand::AnalyzeTable {
                table: novarocks_query::sql::lower_object_name(&statement.table_name),
                columns: None,
            };
            let error = executor
                .prepare_statement_action(
                    &command, catalog, namespace, &execution, &context, family,
                )
                .err()
                .expect("system refusal");
            let cause = error.failure_cause().unwrap();
            let original = cause
                .downcast_ref::<novarocks_connector_types::ConnectorError>()
                .unwrap();
            assert_eq!(
                original.kind(),
                novarocks_connector_types::ConnectorErrorKind::Unsupported
            );
            assert_eq!(cause.failure_fact(), original.failure_fact());
            let service = novarocks_query::command_result::product_command_service_error(error);
            assert_eq!(
                service
                    .execution_failure()
                    .unwrap()
                    .descriptor()
                    .descriptor
                    .code
                    .as_str(),
                "query.execution.unsupported"
            );
            assert!(service.failure_cause().is_some());
        }
        assert_eq!(unused.0.load(Ordering::SeqCst), 0);
        let ordinary = application::StatisticsApplicationCommand::AnalyzeTable {
            target: application::StatisticsTableTarget {
                catalog: "ice".into(),
                namespace: "db".into(),
                table: "orders".into(),
            },
            columns: application::StatisticsColumnIntent::AllColumns,
        };
        // The same service still admits ordinary ANALYZE to its real executor.
        let application = CoordinatorStatisticsApplicationPort::new(
            unused.clone(),
            unused.clone(),
            StatisticsReadService::new(
                unused.clone(),
                novarocks_query::blocking_io::ConnectorBlockingIoSupervisor::new(
                    tokio::runtime::Handle::current(),
                ),
                tokio::runtime::Handle::current(),
                Arc::new(novarocks_query::view::QueryViewService::new()),
                |_| unreachable!("system targets never reach document observation"),
            ),
        );
        use super::application::StatisticsApplicationPort;
        assert!(
            application
                .prepare_statement_action(ordinary, &execution, &context, family)
                .is_err()
        );
        assert_eq!(unused.0.load(Ordering::SeqCst), 1);
    }
}
