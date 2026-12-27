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

//! Custody regressions use the real Source receiving and close algorithm.
//! This layer proves borrower/actual-exit behavior; connector routes are exercised separately through their real ports.
use super::*;
use std::sync::atomic::{AtomicBool, Ordering};
struct Cursor {
    gate: Arc<tokio::sync::Notify>,
    dropped: Arc<AtomicBool>,
    error: ConnectorError,
}
impl Drop for Cursor {
    fn drop(&mut self) {
        self.dropped.store(true, Ordering::Release);
    }
}
#[async_trait]
impl OwnedMvInventory for Cursor {
    async fn next(&mut self) -> Result<Option<InventoryRow>, SystemTableError> {
        self.gate.notified().await;
        Err(self.error.clone().into())
    }
}
async fn source(
    dispatcher: novarocks_query::cpu::DispatchExecutor,
    blocking: ConnectorBlockingIoSupervisor,
    capacity: QueryResultCapacityBinding,
) -> Arc<CoordinatorSystemTableFacts> {
    let context = ConnectorRequestContext::try_new(
        std::time::Instant::now() + std::time::Duration::from_secs(10),
        novarocks_resource_api::stop::StopSource::new().view(),
        novarocks_connector_types::testkit::statement_operation_identity(),
    )
    .unwrap();
    let scope = StatementFactScope::binding_only(
        &Default::default(),
        Arc::new(QueryTableBindingStore::try_new().unwrap()),
        context,
        Some("default_catalog"),
        capacity.scope(),
        capacity.clone(),
    )
    .unwrap();
    source_in(dispatcher, blocking, scope).await
}
async fn source_in(
    dispatcher: novarocks_query::cpu::DispatchExecutor,
    blocking: ConnectorBlockingIoSupervisor,
    scope: StatementFactScope,
) -> Arc<CoordinatorSystemTableFacts> {
    source_in_registry(
        dispatcher,
        blocking,
        scope,
        Arc::new(novarocks_query::system_tables::SystemTableRegistry::try_new([]).unwrap()),
    )
    .await
}
async fn source_in_registry(
    dispatcher: novarocks_query::cpu::DispatchExecutor,
    blocking: ConnectorBlockingIoSupervisor,
    scope: StatementFactScope,
    registry: Arc<novarocks_query::system_tables::SystemTableRegistry>,
) -> Arc<CoordinatorSystemTableFacts> {
    let owners = CompletionFactOwners::new(
        crate::query_execution::completion_facts::read_apply_operations_bytes(
            novarocks_rpc_codec::TransportMessageLimits::DEFAULT,
        )
        .unwrap(),
        Arc::new(crate::catalog_application::query_catalog::new_query_catalog_service()),
        None,
        Arc::new(ConnectorControlHost::new()),
        Arc::new(UnifiedStatisticsResolver::default()),
        Default::default(),
        Arc::new(novarocks_connector_api::connector::UnavailableMvStorageObservationPort),
        dispatcher,
        blocking,
        Arc::new(novarocks_query::view::QueryViewService::new()),
        registry,
        Arc::new(
            novarocks_query::preparation::required_constant_eval::test_required_constant_interpreter(),
        ),
    );
    CoordinatorSystemTableFacts::new(owners, scope).unwrap()
}
mod listing;
#[tokio::test]
async fn cancelled_inventory_borrow_and_cancelled_close_keep_the_same_cursor_until_actual_exit() {
    let (mut executors, supervisor) = crate::task_execution::blocking_io::tests::original_executors(
        tokio::runtime::Handle::current(),
    );
    let (_control, _root, capacity, _capacity) =
        crate::query_execution::internal_result_cpu::admitted_internal_fixture();
    let source = source(executors.dispatcher(), supervisor.clone(), capacity).await;
    let gate = Arc::new(tokio::sync::Notify::new());
    let dropped = Arc::new(AtomicBool::new(false));
    source.io.lock().unwrap().inventory = Some(Box::new(Cursor {
        gate: gate.clone(),
        dropped: dropped.clone(),
        error: ConnectorError::new(
            ConnectorErrorKind::Unavailable,
            "original held inventory error",
        ),
    }));
    let mut borrowed = Box::pin(source.next_inventory());
    assert!(futures::poll!(borrowed.as_mut()).is_pending());
    drop(borrowed);
    assert!(!dropped.load(Ordering::Acquire));
    let mut close = Box::pin(source.close());
    assert!(futures::poll!(close.as_mut()).is_pending());
    drop(close);
    assert!(!dropped.load(Ordering::Acquire));
    assert!(!source.io.lock().unwrap().joined);
    gate.notify_one();
    source.close().await.unwrap();
    assert!(source.io.lock().unwrap().joined);
    assert!(dropped.load(Ordering::Acquire));
    drop(source);
    drop(supervisor);
    executors.shutdown().await;
}
#[tokio::test]
async fn raw_connector_failure_and_cursor_remain_when_independent_health_is_unproven() {
    let (mut executors, supervisor) = crate::task_execution::blocking_io::tests::original_executors(
        tokio::runtime::Handle::current(),
    );
    let (_control, _root, capacity, _capacity) =
        crate::query_execution::internal_result_cpu::admitted_internal_fixture();
    let source = source(executors.dispatcher(), supervisor.clone(), capacity).await;
    let gate = Arc::new(tokio::sync::Notify::new());
    let dropped = Arc::new(AtomicBool::new(false));
    let original = ConnectorError::new(
        ConnectorErrorKind::Unavailable,
        "original raw inventory source",
    );
    source.io.lock().unwrap().inventory = Some(Box::new(Cursor {
        gate: gate.clone(),
        dropped: dropped.clone(),
        error: original.clone(),
    }));
    let mut borrowed = Box::pin(source.next_inventory());
    assert!(futures::poll!(borrowed.as_mut()).is_pending());
    drop(borrowed);
    let health = StatementBackendHealthFailure::actual_exit_unproven(
        "independent original health",
        Arc::new(std::io::Error::other("held health cause")),
    );
    source.io.lock().unwrap().health = Some(health.clone());
    assert!(std::ptr::addr_eq(
        source.local_health_failure().unwrap().cause(),
        health.cause()
    ));
    let mut close = Box::pin(source.close());
    assert!(futures::poll!(close.as_mut()).is_pending());
    assert!(source.io.lock().unwrap().future.is_some());
    assert!(!source.io.lock().unwrap().joined);
    assert!(std::ptr::addr_eq(
        source.local_health_failure().unwrap().cause(),
        health.cause()
    ));
    gate.notify_one();
    let received = close.await.unwrap_err();
    assert!(std::ptr::addr_eq(received.cause(), health.cause()));
    {
        let state = source.io.lock().unwrap();
        assert!(!state.joined);
        assert!(state.exited);
        assert!(
            matches!(state.response, Some(Response::Next(_, Err(SystemTableError::Connector(ref error)))) if *error == original)
        );
    }
    assert!(!dropped.load(Ordering::Acquire));
    drop(source);
    assert!(dropped.load(Ordering::Acquire));
    drop(supervisor);
    executors.shutdown().await;
}

#[tokio::test]
async fn public_mv_inventory_waits_for_one_name_filter_before_loading_either_projection() {
    use novarocks_access_control::{AccessSubject, StatementAccess, TableName};
    use novarocks_access_control_testkit::{Call, TestPolicy};
    let policy = Arc::new(TestPolicy::default());
    let access = StatementAccess {
        subject: AccessSubject::new("reader", vec![]).unwrap(),
        policy: policy.clone(),
    };
    let stop = novarocks_resource_api::stop::StopSource::new();
    let context = ConnectorRequestContext::try_new(
        std::time::Instant::now() + std::time::Duration::from_secs(10),
        stop.view(),
        novarocks_connector_types::testkit::statement_operation_identity(),
    )
    .unwrap();
    let listing = ListingAccess::new(&access, &context);
    let mut views: Vec<_> = ["hidden", "visible", "__novarocks_mv_storage_backing"]
        .into_iter()
        .map(|view| ConnectorViewIdentity {
            catalog_name: CatalogName::try_from_canonical("ice").unwrap(),
            namespace: "db".into(),
            view: view.into(),
        })
        .collect();
    let hidden = TableName::new("db", "hidden");
    let visible = TableName::new("db", "visible");
    policy.hide_table("ice", hidden.clone());
    retain_visible_views(&listing, "ice", "db", &mut views)
        .await
        .unwrap();
    assert_eq!(views.len(), 1);
    assert_eq!(views[0].view.as_ref(), "visible");
    assert_eq!(
        policy.calls(),
        [(
            access.subject.clone(),
            Call::Tables("ice".into(), [hidden, visible.clone()].into())
        )]
    );
    let (entered, release) = policy.suspend(Call::Tables("ice".into(), [visible].into()));
    let (result, ()) = tokio::join!(
        retain_visible_views(&listing, "ice", "db", &mut views),
        async {
            entered.await.unwrap();
            stop.request_stop();
        }
    );
    assert!(
        matches!(result,Err(SystemTableError::Connector(error)) if error.kind() == ConnectorErrorKind::Interrupted)
    );
    assert!(release.is_closed());
}

#[tokio::test]
async fn show_entry_checks_the_admitted_user_before_discovery_and_filters_catalog_rows() {
    use crate::capabilities::{SessionCatalogPorts, session_catalog_resolver};
    use crate::query::compiler::CoordinatorQueryCompilerError;
    use novarocks_access_control::{AccessError, CatalogAction, TableName};
    use novarocks_access_control_testkit::{Call, TestPolicy};
    use novarocks_query::sql::{
        session::registry::{SessionPropertyInputs, SessionPropertyRegistry},
        trino_admission::{TrinoQueryAction, TrinoStatementAction, admit_trino_statement},
    };
    let (mut executors, supervisor) = crate::task_execution::blocking_io::tests::original_executors(
        tokio::runtime::Handle::current(),
    );
    let (_control, _root, capacity, _window) =
        crate::query_execution::internal_result_cpu::admitted_internal_fixture();
    let fixture = source(executors.dispatcher(), supervisor.clone(), capacity).await;
    let properties = Arc::new(SessionPropertyRegistry::new().unwrap());
    let policy = Arc::new(TestPolicy::default());
    policy.decide(|_, call| {
        if matches!(call, Call::Catalog(..)) {
            Err(AccessError::Denied("Cannot list".into()))
        } else {
            Ok(())
        }
    });
    policy.hide_catalog("default_catalog");
    policy.hide_catalog("external");
    let mut owners = fixture.owners.clone();
    owners.connector_control = Arc::new(
        ConnectorControlHost::new()
            .with_system_policies(vec![policy.clone()])
            .unwrap(),
    );
    use novarocks_catalog::{
        CatalogApplicationService, CatalogDesiredStateSource, CatalogDesiredStateSourceInput,
        test_support,
    };
    let source = CatalogDesiredStateSource::from_input(
        CatalogDesiredStateSourceInput::DevMemory,
        novarocks_cluster_types::testkit::coordinator_process_id(),
    )
    .unwrap();
    owners.catalog_application = Some(Arc::new(CatalogApplicationService::new(
        source,
        owners.connector_control.clone(),
        crate::catalog_application::CatalogRuntimeProjection::new().publisher(),
        tokio::runtime::Handle::current(),
    )));
    test_support::register_binding(
        &owners.connector_control,
        test_support::test_control_binding_for(
            novarocks_connector_types::CatalogName::parse("external").unwrap(),
            1,
        ),
    )
    .unwrap();
    let catalogs = session_catalog_resolver(SessionCatalogPorts::new(
        owners.catalog_service.clone(),
        owners.catalog_application.clone(),
        owners.connector_control.clone(),
        properties.clone(),
        owners.system_relations.clone(),
    ));
    for (sql, expected) in [
        ("SHOW SCHEMAS FROM system", Some(CatalogAction::ShowSchemas)),
        (
            "SHOW TABLES FROM system.runtime",
            Some(CatalogAction::ShowTables("runtime".into())),
        ),
        (
            "SHOW COLUMNS FROM system.runtime.queries",
            Some(CatalogAction::ShowColumns(TableName::new(
                "runtime", "queries",
            ))),
        ),
        (
            "DESCRIBE system.runtime.queries",
            Some(CatalogAction::ShowColumns(TableName::new(
                "runtime", "queries",
            ))),
        ),
        ("SHOW CATALOGS", None),
        ("SHOW SESSION", None),
    ] {
        let source =
            CoordinatorSystemTableFacts::new(owners.clone(), fixture.scope.clone()).unwrap();
        let TrinoStatementAction::Query(TrinoQueryAction::Show(action)) = admit_trino_statement(
            sql,
            novarocks_sql_parser::parser::parse_statement(sql).unwrap(),
        )
        .unwrap() else {
            panic!("SHOW action")
        };
        let result = source
            .prepare_show_query(
                ShowInput {
                    action,
                    source: sql.into(),
                    catalog: None,
                    schema: None,
                    properties: properties.clone(),
                    catalogs: catalogs.clone(),
                },
                crate::fixtures::functions::identity_only(),
                &SessionPropertyInputs::default(),
            )
            .await;
        let (subject, call) = policy.calls().pop().unwrap();
        assert_eq!(subject, source.access().unwrap().subject);
        if let Some(action) = expected {
            assert!(
                matches!(result,Err(CoordinatorQueryCompilerError::Analyze(error))
                if error.kind() == novarocks_sql::analyze_error::AnalyzeErrorKind::PermissionDenied)
            );
            assert_eq!(call, Call::Catalog("system".into(), action));
        } else {
            let (_, declaration) = result.unwrap().private_relation.unwrap();
            if sql == "SHOW CATALOGS" {
                let novarocks_scalar_types::ValueKind::BoundedCharacter(width) =
                    declaration.columns[0].value_type.value_type().kind()
                else {
                    panic!("varchar")
                };
                assert_eq!(width.length(), "system".len() as u32);
            }
            assert!(
                matches!(call,Call::Catalogs(names) if names.contains("default_catalog") && names.contains("external"))
            );
        }
        source.close().await.unwrap();
    }
    fixture.close().await.unwrap();
    drop(fixture);
    drop(owners);
    drop(supervisor);
    executors.shutdown().await;
}
