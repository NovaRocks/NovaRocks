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

#[cfg(test)]
mod dependency_projection_tests {
    use novarocks_query::preparation::planning::sql_compile_control_from_execution;
    use novarocks_query::{
        admitted_query_context::QueryExecutionContext, cancellation::QueryCancellationSource,
    };
    use novarocks_sql::compiler::SessionOptimizerSettings;
    use std::sync::Arc;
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
                novarocks_query_admission::StatementScheduling::GLOBAL_DEFAULT,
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
