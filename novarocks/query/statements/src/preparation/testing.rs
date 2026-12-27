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

/// Finite constant admission used only by explicit Coordinator unit fixtures.

pub fn test_constant_policy() -> novarocks_functions::ConstantValidation {
    novarocks_functions::ConstantValidation::bounded(novarocks_functions::ConstantPolicy {
        max_rows: 1 << 20,
        max_array_nodes: 1 << 20,
        max_logical_elements: 1 << 24,
        max_retained_buffer_bytes: 1 << 30,
        max_type_depth: 64,
        max_type_nodes: 4096,
        max_dictionary_depth: 64,
        max_metadata_bytes: 1 << 20,
        max_library_validation_work: 1 << 30,
        max_library_validation_bytes: 1 << 32,
    })
}
/// Stands in for the optimizer's own timeout, which only the optimizer can
/// author. The text is longer than any bounded diagnostic keeps.
pub fn optimizer_timeout() -> (novarocks_failure_types::SharedFailureCause, String) {
    use novarocks_failure_types::{FailureClass, FailureFact, FailureProjection, sql_reason};
    #[derive(Debug)]
    struct Timeout(String);
    impl std::fmt::Display for Timeout {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str(&self.0)
        }
    }
    impl std::error::Error for Timeout {}
    impl FailureProjection for Timeout {
        fn failure_fact(&self) -> FailureFact {
            FailureFact::new(FailureClass::Unexpected, sql_reason::OPTIMIZER_TIMEOUT)
        }
    }
    let text = format!(
        "The optimizer exhausted the time limit of 180000 ms: Top rules: {{\n\t\t{}: 9 ms}}",
        "R".repeat(novarocks_failure_types::DIAGNOSTIC_MAX_BYTES)
    );
    let cause = novarocks_failure_types::SharedFailureCause::new(Timeout(text.clone()));
    (cause, text)
}

pub fn test_request_context(
    current_catalog: Option<&str>,
    current_database: &str,
) -> crate::admitted_query_context::RequestContext {
    test_request_context_with_role(
        current_catalog,
        current_database,
        novarocks_cluster_types::ClusterRole::Coordinator,
    )
}

fn test_request_context_with_role(
    current_catalog: Option<&str>,
    current_database: &str,
    role: novarocks_cluster_types::ClusterRole,
) -> crate::admitted_query_context::RequestContext {
    use crate::admitted_query_context::{QueryExecutionContext, RequestContext};
    use crate::cancellation::QueryCancellationSource;
    use crate::request_session::RequestSessionContext;

    let cancellation = QueryCancellationSource::new();
    RequestContext::new(
        RequestSessionContext::new(
            current_catalog.map(str::to_string),
            current_database.to_string(),
            novarocks_sql::compiler::SessionOptimizerSettings::default(),
            crate::preparation::request::test_statement_settings(),
            Some(novarocks_result_types::ClientPresentationFamily::TrinoJson(
                novarocks_result_types::TrinoJsonFacts {
                    parametric_datetime: true,
                    parametric_interval: false,
                    variant: true,
                    variant_binary: true,
                    number: false,
                },
            )),
        ),
        QueryExecutionContext::new(
            role,
            crate::statement_workers::testkit::statement_workers(1),
            None,
            cancellation.view(),
            novarocks_sql::compiler::SessionOptimizerSettings::default(),
            crate::preparation::request::test_statement_settings(),
        ),
    )
}
