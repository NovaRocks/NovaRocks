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

#[cfg(all(test, novarocks_dev_controls))]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn long_catalog_errors_retain_the_direct_cause_through_statement_selection() {
    use crate::query::{QuerySession, StatementResult};
    use novarocks_catalog::{
        ConnectorControlHost,
        test_support::{register_binding, test_control_binding_for},
    };
    use novarocks_failure_types::connector_reason::CatalogDdlFailure;
    let host = std::sync::Arc::new(ConnectorControlHost::new());
    let existing = "e".repeat(600);
    let absent = "a".repeat(600);
    register_binding(
        &host,
        test_control_binding_for(
            novarocks_connector_types::CatalogName::parse(&existing).unwrap(),
            1,
        ),
    )
    .unwrap();
    crate::server::with_development_catalogs(host, async |service, workload, request| {
        for (sql, expected) in [
            (
                format!("CREATE CATALOG {existing} USING iceberg"),
                CatalogDdlFailure::CatalogAlreadyExists(format!(
                    "Catalog '{existing}' already exists"
                )),
            ),
            (
                format!("DROP CATALOG {absent}"),
                CatalogDdlFailure::CatalogNotFound(format!("Catalog '{absent}' not found")),
            ),
        ] {
            let session = service
                .open_coordinator_statement_session(request(service.query_control(), "root"))
                .unwrap();
            let (result, terminal) = session.execute_statement(&sql).await.unwrap().into_parts();
            assert_eq!(result.external_effect_disposition(), None);
            let StatementResult::GovernedError(error) = result else {
                panic!("expected a governed name error, got {result:?}")
            };
            let (error, mut protocol) = error.into_parts();
            let view = protocol.cancellation();
            let decision = view.decision().unwrap();
            let novarocks_query::cancellation::StatementFailure::Error(first) =
                decision.first().expect("statement failure").cause
            else {
                panic!("name error must be the original failure")
            };
            assert_eq!(first.failure_cause(), error.failure_cause());
            let selected = decision.select_error(error.clone());
            for delivered in [error, selected] {
                let cause = delivered
                    .failure_cause()
                    .unwrap()
                    .downcast_ref::<CatalogDdlFailure>()
                    .unwrap();
                assert_eq!(
                    std::mem::discriminant(cause),
                    std::mem::discriminant(&expected)
                );
                assert_eq!(cause.to_string(), expected.to_string());
            }
            let _ = protocol.fail();
            terminal.complete();
            session.close();
            workload.wait_until_idle().await;
        }
    })
    .await;
}
