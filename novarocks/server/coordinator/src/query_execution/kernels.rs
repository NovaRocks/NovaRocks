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

pub(crate) use novarocks_table_maintenance::kernel::{
    MaintenanceExecutionKernel, MaintenanceRewriteRuntime,
};

pub use novarocks_table_write::kernel::{DmlExecutionKernel, DmlPlanningServices};

pub use novarocks_catalog::session_catalog::SessionCatalogResolver;
#[cfg(test)]
mod session_catalog_tests {
    use std::sync::Arc;

    use novarocks_catalog_types::naming::DEFAULT_DATABASE;
    use novarocks_query::session_error::QueryServiceErrorKind;
    use novarocks_query::sql::catalog::SessionCatalogPort;

    use super::SessionCatalogResolver;
    use novarocks_query::system_tables::SystemTableRegistry;

    #[tokio::test]
    async fn built_in_system_session_catalog_uses_the_installed_registry_without_external_admission()
     {
        use novarocks_query::sql::session::registry::{
            SessionCatalogPropertyAdmission, SessionCatalogPropertyPort,
        };
        let resolver = resolver_without_catalog_application();
        resolver.require_external_catalog_ready("system").unwrap();
        let SessionCatalogPropertyAdmission::Ready(metadata) =
            resolver.session_property_catalog("system").unwrap()
        else {
            panic!("built-in catalog property metadata");
        };
        assert_eq!(metadata.catalog(), "system");
        assert!(metadata.identity().is_none());
        assert_eq!(metadata.declarations().count(), 0);
        assert!(resolver.database_exists("information_schema").unwrap());
        let stop = novarocks_resource_api::stop::StopSource::new();
        let context = crate::connector::connector_request_context(stop.view()).unwrap();
        let (_control, _root, capacity, _positions) =
            crate::query_execution::internal_result_cpu::admitted_internal_fixture();
        for (namespace, expected) in [
            ("metadata", true),
            ("information_schema", true),
            ("absent", false),
        ] {
            assert_eq!(
                resolver
                    .external_namespace_exists(context.clone(), &capacity, "system", namespace)
                    .await
                    .unwrap(),
                expected
            );
        }
    }

    fn resolver_without_catalog_application() -> SessionCatalogResolver {
        SessionCatalogResolver::new(
            Arc::new(crate::catalog_application::query_catalog::new_query_catalog_service()),
            None,
            Arc::new(crate::query_execution::compiler::TestConnectorControlRegistry::default()),
            Arc::new(
                novarocks_query::sql::session::registry::SessionPropertyRegistry::new().unwrap(),
            ),
            Arc::new(SystemTableRegistry::try_new([]).unwrap()),
        )
    }

    #[tokio::test]
    async fn local_database_lookup_uses_the_query_catalog_snapshot() {
        let resolver = resolver_without_catalog_application();

        assert!(
            resolver
                .database_exists(DEFAULT_DATABASE)
                .expect("built-in local database exists")
        );
    }

    #[tokio::test]
    async fn external_catalog_admission_fails_closed_without_its_coordinator_owner() {
        let resolver = resolver_without_catalog_application();

        let error = resolver
            .require_external_catalog_ready("warehouse")
            .expect_err("external catalog cannot bypass coordinator catalog admission");
        assert_eq!(error.kind(), QueryServiceErrorKind::Unavailable);
    }

    #[tokio::test]
    async fn cancelled_external_namespace_lookup_stops_before_connector_call() {
        let resolver = SessionCatalogResolver::new(
            Arc::new(crate::catalog_application::query_catalog::new_query_catalog_service()),
            None,
            Arc::new(crate::query_execution::compiler::TestConnectorControlRegistry::default()),
            Arc::new(
                novarocks_query::sql::session::registry::SessionPropertyRegistry::new().unwrap(),
            ),
            Arc::new(SystemTableRegistry::try_new([]).unwrap()),
        );
        let cancellation = novarocks_resource_api::stop::StopSource::new();
        let request = crate::connector::connector_request_context(cancellation.view())
            .expect("connector request context");
        cancellation.request_stop();
        let (control, root, window) = crate::task_execution::blocking_io::tests::admitted_class(
            novarocks_query_results::ResultWindowClass::Local,
        );
        let capacity =
            novarocks_query::admitted_query_context::QueryResultCapacityBinding::try_new(
                &root.statement.clone(),
                window.retain_alias(),
            )
            .unwrap();
        let error = resolver
            .external_namespace_exists(request, &capacity, "warehouse", "analytics")
            .await
            .expect_err("cancelled request must not reach the connector");
        drop(capacity);
        root.statement.settle();

        drop(window);
        crate::task_execution::blocking_io::tests::until(|| {
            control.results.snapshot().held_positions == [0; 4]
        });
        control.admission.close();
        control.assert_idle();
        let cause = error
            .failure_cause()
            .expect("original namespace cancellation");
        let connector = cause
            .downcast_ref::<novarocks_connector_types::ConnectorError>()
            .unwrap();
        assert_eq!(
            connector.kind(),
            novarocks_connector_types::ConnectorErrorKind::Cancelled
        );
        assert_eq!(connector.message(), "connector request was cancelled");
    }
}
