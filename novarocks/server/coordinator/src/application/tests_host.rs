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

use super::{CoordinatorApplicationError, CoordinatorApplicationHost, CoordinatorExecutionConfig};
use novarocks_coordination::topology::ClusterWorkerOpenConfig;
use novarocks_query::view::{
    CreateExternalViewRequest, ResolvedExternalView, ViewEngine, ViewRequestContext, ViewService,
    ViewStatementResult, ViewTarget,
};
use novarocks_rpc_trust::RpcClientTransport;
use novarocks_rpc_trust::{
    DeploymentId, RpcCallerSubject, RpcTransportMode, RpcTrust, ValidatedSharedSecret,
};
use novarocks_secret::SecretValue;
use novarocks_sql_parser::parser::parse_statement;
use std::sync::Arc;
use std::time::Duration;

fn test_rpc_trust() -> Arc<RpcTrust> {
    Arc::new(RpcTrust::new(
        DeploymentId::parse("coordinator-integration-test").expect("deployment"),
        ValidatedSharedSecret::new(SecretValue::new("0123456789abcdef0123456789abcdef"))
            .expect("secret"),
        RpcCallerSubject::parse("fe@127.0.0.1:19040").expect("subject"),
        RpcTransportMode::Disabled,
    ))
}

fn execution_config() -> CoordinatorExecutionConfig {
    CoordinatorExecutionConfig::new_for_test(
        std::sync::Arc::new(
            crate::fixtures::functions::identity_only()
                .metadata()
                .clone(),
        ),
        crate::application::test_constant_policy(),
    )
}

async fn open_host() -> Result<CoordinatorApplicationHost, CoordinatorApplicationError> {
    let mut host_receiving_16 = None;
    CoordinatorApplicationHost::open_with_role_factories(
        &mut host_receiving_16,
        execution_config(),
        worker_config(),
        Vec::new(),
        tokio::runtime::Handle::current(),
        novarocks_coordination_runtime::CoordinationExecutor::for_test(
            tokio::runtime::Handle::current(),
        ),
        test_rpc_trust(),
        RpcClientTransport::plaintext(),
    )
    .await
}

fn worker_config() -> ClusterWorkerOpenConfig {
    ClusterWorkerOpenConfig::new(
        novarocks_cluster_types::ClusterRole::Coordinator,
        novarocks_cluster_types::NodeVersion::try_new("novarocks-test").unwrap(),
        Duration::from_secs(1),
        1,
    )
    .expect("valid coordinator backend config")
}

fn fe_worker_config() -> ClusterWorkerOpenConfig {
    ClusterWorkerOpenConfig::new(
        novarocks_cluster_types::ClusterRole::Coordinator,
        novarocks_cluster_types::NodeVersion::try_new("novarocks-test").unwrap(),
        Duration::from_secs(1),
        1,
    )
    .expect("valid FE backend config")
}

struct SessionViewEngine;

impl ViewEngine for SessionViewEngine {
    fn observe_view(
        &self,
        _target: &ViewTarget,
        _purpose: novarocks_query::view::ViewObservation,
        _context: &novarocks_connector_api::connector::ConnectorRequestContext,
    ) -> Result<Option<novarocks_query::view::ViewObject>, novarocks_query::api::CommandError> {
        unreachable!("unexpected view observation")
    }

    fn set_view_owner(
        &self,
        _target: &ViewTarget,
        _expected_uuid: [u8; 16],
        _owner: &str,
        _context: &novarocks_connector_api::connector::ConnectorRequestContext,
    ) -> Result<(), novarocks_query::api::CommandError> {
        unreachable!("unexpected view transfer")
    }

    fn create_external_view(
        &self,
        _request: CreateExternalViewRequest,
        _context: &novarocks_connector_api::connector::ConnectorRequestContext,
    ) -> Result<(), novarocks_query::api::CommandError> {
        unreachable!("session view must not create external views")
    }

    fn drop_external_view(
        &self,
        _target: &ViewTarget,
        _context: &novarocks_connector_api::connector::ConnectorRequestContext,
        _policy: novarocks_connector_types::DropPolicy,
    ) -> Result<(), novarocks_query::api::CommandError> {
        unreachable!("session view must not drop external views")
    }

    fn load_external_view(
        &self,
        _target: &ViewTarget,
        _context: &novarocks_connector_api::connector::ConnectorRequestContext,
    ) -> Result<Option<ResolvedExternalView>, novarocks_query::api::CommandError> {
        Ok(None)
    }

    fn analyze_view_definition(
        &self,
        preparation: novarocks_sql::compiler::SqlCapturedCatalogPreparation,
        statement_session: Option<&novarocks_sql::sql_mode::StatementSessionEnvironment>,
    ) -> Result<novarocks_query::view::ViewAnalysis, novarocks_sql::compiler::SqlCompileError> {
        assert!(preparation.needs().is_empty(), "literal definition fixture");
        let sealed = crate::fixtures::functions::identity_only();
        preparation
            .analyze_view_definition_with_access(
                sealed.metadata(),
                sealed.clone(),
                crate::application::test_constant_policy(),
                statement_session,
            )
            .map(|(columns, reads, references)| (columns.into_vec(), reads, references))
    }
}

fn view_context() -> ViewRequestContext<'static> {
    static CONTEXT: std::sync::OnceLock<
        novarocks_connector_api::connector::ConnectorRequestContext,
    > = std::sync::OnceLock::new();
    let connector_context = CONTEXT.get_or_init(|| {
        novarocks_connector_api::connector::ConnectorRequestContext::try_new(
            std::time::Instant::now() + Duration::from_secs(300),
            novarocks_resource_api::stop::StopSource::new().view(),
            novarocks_connector_types::testkit::statement_operation_identity(),
        )
        .unwrap()
    });
    ViewRequestContext {
        current_catalog: None,
        current_database: "db",
        connector_context: Some(connector_context),
    }
}

fn execute_view_statement(
    service: &dyn ViewService,
    engine: &dyn ViewEngine,
    sql: &str,
    context: ViewRequestContext<'_>,
) -> Result<ViewStatementResult, String> {
    let novarocks_sql_parser::ast::TrinoStatement::CreateView(statement) =
        parse_statement(sql).map_err(|error| error.to_string())?
    else {
        return Err("expected typed CREATE VIEW statement".to_string());
    };
    let command = novarocks_query::view::ViewCommand::trino_create(sql, &statement, "alice".into())
        .map_err(|error| error.to_string())?;
    service
        .execute_command(engine, command, context)
        .and_then(|result| match result {
            ViewStatementResult::PendingCreate(pending) => {
                let preparation = pending.capture_definition(
                    novarocks_sql::compiler::SqlCompileControl::unbounded(),
                    Default::default(),
                )?;
                let prepared = service.analyze_create(engine, *pending, preparation, None)?;
                service.publish_create(
                    engine,
                    prepared,
                    sql,
                    context.connector_context.unwrap(),
                )?;
                Ok(ViewStatementResult::Ok)
            }
            other => Ok(other),
        })
        .map_err(|error| error.to_string())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fe_starts_and_stops_without_state_store() {
    let mut host_receiving_15 = None;
    let mut host = CoordinatorApplicationHost::open(
        &mut host_receiving_15,
        execution_config(),
        fe_worker_config(),
        tokio::runtime::Handle::current(),
        novarocks_coordination_runtime::CoordinationExecutor::for_test(
            tokio::runtime::Handle::current(),
        ),
        test_rpc_trust(),
        RpcClientTransport::plaintext(),
    )
    .await
    .expect("FE can open without a StateStore");
    host.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn unproven_logical_exit_preserves_host_readiness_and_service() {
    #[derive(Debug)]
    struct OriginalCause;
    impl std::fmt::Display for OriginalCause {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str("original process source failed")
        }
    }
    impl std::error::Error for OriginalCause {}
    use crate::coordination::running::FinishUnproven;
    let mut host = open_host().await.unwrap();
    host.install_statement_control_for_test();
    host.mark_ready().unwrap();
    let healthy = !host.workload_progress_has_failed();
    let cause = Arc::new(OriginalCause);
    let original = Arc::downgrade(&cause);
    host.execution_process()
        .finish_unproven(Box::new(cause))
        .await;
    let still_running = !host.execution_runtime_owner.supervisor.service_has_exited();
    // These are the real readiness and running Server-loop predicates.
    let failed = host.workload_progress_has_failed();
    let refused = host.execution_runtime_owner.mark_ready().is_err();
    let retained = original.upgrade().is_some();
    let result = host
        .shutdown_until(std::time::Instant::now() + Duration::from_secs(5))
        .await;
    host.abandon_for_process_exit();
    drop(host);
    assert!(healthy && still_running && !failed && !refused && retained);
    assert!(result.is_ok());
    assert!(
        original.upgrade().is_some(),
        "the retained original is never implicitly disposed"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn shutdown_waits_for_the_original_outgoing_public_exit() {
    use novarocks_rpc_codec::rpc::CoordinatorRpcLane;
    use novarocks_rpc_transport::rpc_lane::coordinator_lane_connector;
    use novarocks_rpc_trust::RpcEndpointConnector;
    use tower::ServiceExt;

    let mut host = open_host().await.unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint =
        novarocks_cluster_types::RpcEndpoint::from_socket_addr(listener.local_addr().unwrap());
    let connector = coordinator_lane_connector(
        RpcEndpointConnector::plaintext(endpoint),
        host.data_runtime.transport_admission().clone(),
        CoordinatorRpcLane::ResultData,
    );
    let io = tokio::time::timeout(
        Duration::from_secs(2),
        connector.oneshot(
            "http://original-host-exit.test"
                .parse::<axum::http::Uri>()
                .unwrap(),
        ),
    )
    .await
    .unwrap()
    .unwrap();
    let (peer, _) = tokio::time::timeout(Duration::from_secs(2), listener.accept())
        .await
        .unwrap()
        .unwrap();
    let original_deadline = std::time::Instant::now() + Duration::from_millis(200);
    let failure = host.release_resources_until(original_deadline).await.err();
    let held = host
        .data_runtime
        .transport_admission()
        .coordinator_outgoing_snapshot()
        .unwrap();
    // Release the actual public IO. No counter mutation or synthetic ACK.
    drop(io);
    drop(peer);
    drop(listener);
    let retry = host
        .release_resources_until(std::time::Instant::now() + Duration::from_secs(2))
        .await;
    assert!(failure.is_some_and(|error| error.contains("outgoing public exits")));
    assert!(held.closed && held.data_connections == 1);
    assert!(retry.is_ok());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn host_shares_transport_budget_with_the_execution_backend() {
    let mut host = open_host().await.expect("test host must open");
    assert_eq!(
        host.backend_runtime().transport_budget(),
        host.data_runtime.transport_budget()
    );
    host.shutdown()
        .await
        .expect("coordinator host shutdown must succeed");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn catalog_activity_observer_tracks_the_original_service_without_retaining_host_resources() {
    let mut host = open_host().await.expect("catalog activity Host must open");
    let observer = host.catalog_activity_observer();
    {
        let observed = observer
            .upgrade()
            .expect("the role-owned catalog service remains alive");
        let original = host.catalog_role_runtime().catalog_application_port();
        assert!(
            Arc::ptr_eq(&observed, &original),
            "the observer must point to the original service, not a temporary published wrapper"
        );
        assert!(
            observed
                .catalog_activity_sources()
                .expect("the actual service supports activity observation")
                .is_empty()
        );
    }
    host.shutdown()
        .await
        .expect("the weak observer must not retain Host resources");
    assert!(
        observer.upgrade().is_none(),
        "Host shutdown must release the original catalog service"
    );
}

#[test]
fn local_view_service_does_not_restore_state_across_process_instances() {
    let host = novarocks_query::view::QueryViewService::new();
    execute_view_statement(
        &host,
        &SessionViewEngine,
        "CREATE VIEW local_view AS SELECT 42 AS answer",
        view_context(),
    )
    .expect("local view service must register the view");
    let identity =
        novarocks_catalog_types::naming::TableIdentity::new("default_catalog", "db", "local_view");
    let snapshot = host.catalog_snapshot().expect("original process snapshot");
    let view = snapshot
        .get(&identity)
        .expect("the original process retains its declaration");
    assert_eq!(view.columns[0].name.as_ref(), "answer");
    assert_eq!(view.raw_sql.as_ref(), "SELECT 42 AS answer");
    // Local views are process runtime facts; an independent process starts empty.
    let reopened = novarocks_query::view::QueryViewService::new();
    assert!(
        reopened
            .catalog_snapshot()
            .unwrap()
            .get(&identity)
            .is_none()
    );
    assert!(snapshot.get(&identity).is_some());
}

/// Exercises the private progress joins of the real role graph in both
/// manager modes. File parsing belongs to the server's deployment tests.
mod quota_refresh {
    use super::{execution_config, test_rpc_trust, worker_config};
    use crate::application::{
        CoordinatorApplicationErrorKind, CoordinatorApplicationHost, CoordinatorExecutionConfig,
        quota_refresh::Step,
    };
    use crate::fixtures::recipe::HoldGate;
    use novarocks_coordination_runtime::CoordinationExecutor;
    use novarocks_query_admission::{
        CancellationReason, ConfigurationManager, ExpansionFailure, SelectedGroup,
        SelectionCriteria,
    };
    use novarocks_rpc_trust::RpcClientTransport;
    use std::sync::Arc;
    use std::task::{Context, Wake, Waker};
    use std::time::{Duration, Instant};
    use tokio::runtime::Handle;
    use tokio::sync::{Notify, mpsc, oneshot};

    struct FileMode;
    impl ConfigurationManager for FileMode {
        fn select(
            &self,
            _: SelectionCriteria<'_>,
        ) -> Result<Option<Box<dyn SelectedGroup>>, ExpansionFailure> {
            unreachable!("role startup must not select a statement group")
        }
    }

    fn config(file: bool) -> CoordinatorExecutionConfig {
        let mut config = execution_config();
        if file {
            config.logical_runtime.resource_groups = Some(Arc::new(FileMode));
        }
        config
    }

    fn prepare(
        config: CoordinatorExecutionConfig,
        executor: CoordinationExecutor,
    ) -> CoordinatorApplicationHost {
        CoordinatorApplicationHost::prepare_with_role_factories(
            config,
            worker_config(),
            Vec::new(),
            Handle::current(),
            executor,
            test_rpc_trust(),
            RpcClientTransport::plaintext(),
        )
        .unwrap()
    }

    async fn open(file: bool) -> (CoordinatorApplicationHost, oneshot::Sender<Step>) {
        let mut config = config(file);
        let (gate, mut rounds) = mpsc::unbounded_channel();
        config.logical_runtime.refresh_gate = Some(gate);
        let mut host = prepare(config, CoordinationExecutor::for_test(Handle::current()));
        host.open_prepared().await.unwrap();
        host.install_statement_control_for_test();
        let view = host.applied_memory().snapshot();
        if file {
            let view = view.expect("first view precedes the first regular refresh");
            assert_eq!(view["capacityBytes"], 0);
            assert_eq!(view["members"], serde_json::json!([]));
        } else {
            assert!(view.is_none());
        }
        let first = rounds.recv().await.unwrap();
        tokio::task::yield_now().await;
        assert!(rounds.is_empty(), "only one refresh per coordinator");
        assert!(!host.workload_progress_has_failed());
        (host, first)
    }

    fn assert_collected(host: &CoordinatorApplicationHost) {
        let owner = &host.execution_runtime_owner;
        assert!(owner.supervision_joined && owner.shutdown_complete);
        assert!(!owner.quota_refresh.join_pending());
        assert!(!owner.deadline_supervisor.join_pending());
        assert!(host.executions.is_none());
        assert!(host.topology.is_none());
        assert!(host.catalog_role_runtime.is_none());
        assert!(host.data_runtime.original_apply_joined());
    }

    #[tokio::test]
    async fn closed_executor_rolls_back_both_installed_jobs_before_readiness() {
        for file in [false, true] {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .build()
                .unwrap();
            let executor = CoordinationExecutor::for_test(runtime.handle().clone());
            runtime.shutdown_background();
            let mut host = prepare(config(file), executor);
            let result = host.open_prepared().await.unwrap_err();
            assert_eq!(
                result.kind(),
                CoordinatorApplicationErrorKind::WorkloadControlOpen
            );
            assert!(host.mark_workload_ready().is_err());
            assert_collected(&host);
            let owner = &host.execution_runtime_owner;
            for job in [&owner.quota_refresh, &owner.deadline_supervisor] {
                assert!(job.original_failure().unwrap().is_cancelled());
            }
        }
    }

    #[tokio::test]
    async fn disconnected_memory_source_exits_before_another_regular_round() {
        let (mut host, first) = open(true).await;
        let manager = host.memory_manager.as_mut().unwrap();
        manager
            .shutdown_until(Instant::now() + Duration::from_secs(5))
            .await
            .unwrap();
        first.send(Step::Resume).unwrap();
        while !host.execution_runtime_owner.quota_refresh.has_exited() {
            tokio::task::yield_now().await;
        }
        assert!(host.mark_workload_ready().is_err());
        assert!(host.workload_progress_has_failed());
        assert!(
            host.shutdown()
                .await
                .unwrap_err()
                .to_string()
                .contains("quota refresh")
        );
        assert_collected(&host);
    }

    #[tokio::test]
    async fn early_return_prevents_readiness_and_is_reported_after_cleanup() {
        for file in [false, true] {
            let (mut host, first) = open(file).await;
            drop(first);
            while !host.execution_runtime_owner.quota_refresh.has_exited() {
                tokio::task::yield_now().await;
            }
            assert!(host.mark_workload_ready().is_err());
            assert!(host.workload_progress_has_failed());
            assert!(
                !host
                    .execution_runtime_owner
                    .deadline_supervisor
                    .has_exited()
            );
            let error = host.shutdown().await.unwrap_err();
            assert!(error.to_string().contains("quota refresh"));
            assert!(host.original_workload_progress_failure().is_none());
            assert_collected(&host);
        }
    }

    #[tokio::test]
    async fn pending_refresh_keeps_the_receiver_live_until_the_same_round_exits() {
        for file in [false, true] {
            let (mut host, first) = open(file).await;
            host.mark_ready().unwrap();
            host.begin_serving_drain(Duration::from_secs(1));
            let owner = &mut host.execution_runtime_owner;
            let first_pass = owner.drain_workload_until(Instant::now()).await;
            assert!(first_pass.unwrap_err().contains("deadline"));
            assert!(owner.quota_refresh.join_pending());
            assert!(!owner.deadline_supervisor.has_exited());
            first.send(Step::Resume).unwrap();
            host.shutdown().await.unwrap();
            assert_collected(&host);
        }
    }

    struct HeldNotification {
        entered: Notify,
        gate: Arc<HoldGate>,
    }

    impl Wake for HeldNotification {
        fn wake(self: Arc<Self>) {
            self.entered.notify_one();
            self.gate.wait();
        }
    }

    #[tokio::test]
    async fn failed_refresh_is_collected_once_while_notifications_remain_pending() {
        for file in [false, true] {
            let (mut host, first) = open(file).await;
            host.mark_ready().unwrap();
            first.send(Step::Panic).unwrap();
            while !host.execution_runtime_owner.quota_refresh.has_exited() {
                tokio::task::yield_now().await;
            }
            assert!(host.workload_progress_has_failed());
            let owner = &mut host.execution_runtime_owner;
            assert!(!owner.deadline_supervisor.has_exited());

            let callback = Arc::new(HeldNotification {
                entered: Notify::new(),
                gate: Arc::default(),
            });
            let release = callback.gate.release_guard();
            let wake = Waker::from(callback.clone());
            let statement = owner.statements.statement(None);
            let view = statement.cancellation();
            let mut waiting = Box::pin(view.cancelled());
            assert!(
                waiting
                    .as_mut()
                    .poll(&mut Context::from_waker(&wake))
                    .is_pending()
            );
            statement.cancel(CancellationReason::Requested);
            callback.entered.notified().await;
            let first_pass = owner.drain_workload_until(Instant::now()).await;
            assert!(first_pass.unwrap_err().contains("deadline"));
            assert!(owner.deadline_supervisor.join_pending());
            assert!(!owner.quota_refresh.join_pending());
            let original = owner.quota_refresh.original_failure().unwrap();
            assert!(original.is_panic());
            let id = original.id();
            drop(release);
            let error = host.shutdown().await.unwrap_err();
            assert_eq!(error.to_string().matches("quota refresh").count(), 1);
            assert_eq!(host.original_workload_progress_failure().unwrap().id(), id);
            assert_collected(&host);
        }
    }
}
