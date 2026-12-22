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

use super::*;
use novarocks_catalog::{
    CatalogAdmission, CatalogApplicationError, CatalogApplicationErrorKind, CatalogCreateCommand,
    CatalogDropCommand, CatalogRuntimeObservation,
};
use novarocks_connector_types::CatalogName;
use novarocks_resource_api::stop::StopSource;
use novarocks_sql::compiler::CatalogLookupTarget;
use novarocks_workload_control::{CancellationReason, ResultWindowClass};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Mutex, mpsc};
use std::time::{Duration, Instant};

struct ActualPortDependency {
    started: mpsc::Sender<()>,
    release: Mutex<mpsc::Receiver<()>>,
    drop_started: mpsc::Sender<()>,
    drop_release: Mutex<mpsc::Receiver<()>>,
    calls: Arc<AtomicUsize>,
    other_calls: Arc<AtomicUsize>,
    exact: Arc<AtomicBool>,
    returned: Arc<AtomicBool>,
    destroyed: Arc<AtomicBool>,
    drops: Arc<AtomicUsize>,
}
impl ActualPortDependency {
    fn enter(&self) {
        self.calls.fetch_add(1, Ordering::AcqRel);
        let _ = self.started.send(());
        let _ = self.release.lock().unwrap().recv();
        self.returned.store(true, Ordering::Release);
    }
    fn destroy(&self) {
        self.drops.fetch_add(1, Ordering::AcqRel);
        let _ = self.drop_started.send(());
        let _ = self.drop_release.lock().unwrap().recv();
        self.destroyed.store(true, Ordering::Release);
    }
}

struct HeldCatalogApplication(ActualPortDependency);
impl Drop for HeldCatalogApplication {
    fn drop(&mut self) {
        self.0.destroy();
    }
}
impl CatalogApplicationPort for HeldCatalogApplication {
    fn admit_catalog(&self, selected_catalog_name: &CatalogName) -> CatalogAdmission {
        self.0.exact.store(
            selected_catalog_name.as_str() == "ice.main",
            Ordering::Release,
        );
        self.0.enter();
        CatalogAdmission::Unavailable {
            reason: "actual held admission is unavailable".into(),
        }
    }
    fn create_catalog(
        &self,
        _: CatalogCreateCommand,
    ) -> Result<CatalogRuntimeObservation, CatalogApplicationError> {
        self.0.other_calls.fetch_add(1, Ordering::AcqRel);
        Err(CatalogApplicationError::new(
            CatalogApplicationErrorKind::InvalidRequest,
            "readonly fixture cannot create a catalog",
        ))
    }
    fn drop_catalog(&self, _: CatalogDropCommand) -> Result<(), CatalogApplicationError> {
        self.0.other_calls.fetch_add(1, Ordering::AcqRel);
        Err(CatalogApplicationError::new(
            CatalogApplicationErrorKind::InvalidRequest,
            "readonly fixture cannot drop a catalog",
        ))
    }
}

#[derive(Debug)]
struct NoStart;
impl novarocks_query::api::LogicalExecutionBackendPort for NoStart {
    fn bind_in(
        &self,
        _: &mut Option<novarocks_query::api::LogicalBackendOpenRequest>,
        _: &mut Option<novarocks_query::api::LogicalBackendSession>,
    ) -> Result<(), novarocks_query::api::LogicalBackendOpenError> {
        panic!("completion facts cannot start Work")
    }
}

struct ActualFactAction {
    original: std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send>>,
}
impl novarocks_query::session_control::GovernedStatementAction for ActualFactAction {
    fn poll_action(
        &mut self,
        _: &mut novarocks_query::session_control::GovernedActionContext<'_>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<
        Result<
            novarocks_query::session_control::StatementActionValue,
            novarocks_query::session_error::QueryServiceError,
        >,
    > {
        self.original.as_mut().poll(cx).map(|()| {
            Ok(novarocks_query::session_control::StatementActionValue::Ok(
                novarocks_query::session_control::StatementCommandCompletion::new(0),
            ))
        })
    }
}

fn observe_actual_completion_port(class: ResultWindowClass) {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .max_blocking_threads(2)
        .enable_all()
        .build()
        .unwrap();
    let dispatcher = novarocks_query::cpu::DispatchExecutorOwner::new();
    let blocking = ConnectorBlockingIoSupervisor::new(runtime.handle().clone());
    use novarocks_query::{
        coordination::{LogicalExecutionRowsConfig, LogicalExecutionSupervisorConfig},
        query_control::QueryApplicationControl,
        session_control::{QueryControlService, SessionIdentity},
    };
    use std::num::NonZeroUsize;
    let service = QueryControlService::new(Arc::new(QueryApplicationControl::default()));
    let session = service
        .register_session(SessionIdentity::client_statement(
            service.mint_client_query_id(),
            novarocks_query::identity::StatementIdentity::declared("root").unwrap(),
        ))
        .unwrap();
    let (mut fixture, client) =
        crate::query_execution::logical_execution_test_profile::process_with_statement_control(
            runtime.handle().clone(),
            Arc::new(NoStart),
            novarocks_execution_types::QueryProcessNamespace::new(0x9b1),
            novarocks_cluster_types::testkit::coordinator_process_id(),
            LogicalExecutionSupervisorConfig::new(
                std::time::Duration::from_secs(5),
                novarocks_execution_types::OperationWaitCaps::DEFAULT,
                LogicalExecutionRowsConfig::new(NonZeroUsize::MIN),
            ),
            service.clone(),
        );
    let mut owner = runtime
        .block_on(service.begin_queued_governed_query_statement_with_result(
            session.token(),
            &fixture.control().root_admission(),
            None,
            None,
            None,
            class,
        ))
        .unwrap();
    let original_id = owner.scope().id();
    let cancel = owner
        .execution_owner_slot()
        .as_ref()
        .unwrap()
        .cancellation_requester();
    let observation = fixture.control().observation();
    let capacity =
        QueryResultCapacityBinding::try_new(owner.scope(), owner.result_window_alias().unwrap())
            .unwrap();
    if class == ResultWindowClass::Internal {
        // Original Internal statement admission now pins its configured Root
        // byte owner, not a computation position or a fabricated payload.
        let retention = capacity.try_window_alias().unwrap();
        assert!(retention.is_for_scope(owner.scope()));
        assert!(retention.is_root_backed_internal());
        assert_eq!(retention.class(), ResultWindowClass::Internal);
        assert_eq!(observation.snapshot().result_windows.held_positions, [0; 4]);
    }
    let calls = Arc::new(AtomicUsize::new(0));
    let other_calls = Arc::new(AtomicUsize::new(0));
    let exact = Arc::new(AtomicBool::new(false));
    let returned = Arc::new(AtomicBool::new(false));
    let destroyed = Arc::new(AtomicBool::new(false));
    let drops = Arc::new(AtomicUsize::new(0));
    let delivered = Arc::new(AtomicBool::new(false));
    let (started, entered) = mpsc::channel();
    let (release_call, call_held) = mpsc::channel();
    let (drop_started, drop_entered) = mpsc::channel();
    let (release_drop, drop_held) = mpsc::channel();
    let (disarm, watch) = mpsc::channel();
    let rescue_call = release_call.clone();
    let rescue_drop = release_drop.clone();
    let watchdog = std::thread::spawn(move || {
        if watch.recv_timeout(Duration::from_secs(6)).is_err() {
            let _ = rescue_call.send(());
            let _ = rescue_drop.send(());
        }
    });
    let original = ActualPortDependency {
        started,
        release: Mutex::new(call_held),
        drop_started,
        drop_release: Mutex::new(drop_held),
        calls: calls.clone(),
        other_calls: other_calls.clone(),
        exact: exact.clone(),
        returned: returned.clone(),
        destroyed: destroyed.clone(),
        drops: drops.clone(),
    };
    // Move the only external strong dependency owner into the actual owners.
    // Neither the test probes nor watchdog retain a dependency/window alias.
    let application: Option<Arc<dyn CatalogApplicationPort>> =
        Some(Arc::new(HeldCatalogApplication(original)));
    let owners = {
        let trc_catalog =
            Arc::new(crate::catalog_application::query_catalog::new_query_catalog_service());
        let trc_controls = Arc::new(ConnectorControlHost::new());
        let trc_system_relations = std::sync::Arc::new(
            novarocks_query::system_tables::SystemTableRegistry::try_new([])
                .expect("sealed declaration fixture"),
        );
        CompletionFactOwners::new(
            crate::query_execution::completion_facts::read_apply_operations_bytes(
                novarocks_rpc_codec::TransportMessageLimits::DEFAULT,
            )
            .unwrap(),
            trc_catalog.clone(),
            application,
            trc_controls.clone(),
            Arc::new(UnifiedStatisticsResolver::default()),
            Default::default(),
            Arc::new(novarocks_connector_api::connector::UnavailableMvStorageObservationPort),
            dispatcher.executor(),
            blocking.clone(),
            Arc::new(novarocks_query::view::QueryViewService::new()),
            trc_system_relations,
            Arc::new(
                crate::query_execution::required_constant_eval::test_required_constant_interpreter(
                ),
            ),
        )
    };
    let bindings = Arc::new(QueryTableBindingStore::try_new().unwrap());
    let stop = StopSource::new();
    let context = ConnectorRequestContext::try_new(
        Instant::now() + Duration::from_secs(10),
        stop.view(),
        novarocks_connector_types::MAX_CONNECTOR_HANDLE_PAYLOAD_BYTES,
        novarocks_connector_types::MAX_CONNECTOR_TOTAL_PAYLOAD_BYTES,
        novarocks_connector_types::testkit::statement_operation_identity(),
    )
    .unwrap();
    let scope = StatementFactScope::binding_only(
        &Default::default(),
        bindings.clone(),
        context,
        Some("ice.main"),
        owner.scope(),
        capacity.clone(),
    )
    .unwrap();
    let original = Box::pin(async move {
        let need = novarocks_sql::compiler::fixtures::catalog_relation_need(
            1,
            novarocks_catalog_types::naming::TableIdentity::new("ice.main", "db", "orders"),
            CatalogLookupTarget::Table {
                mode: novarocks_sql::planning::catalog::TableLookupMode::SchemaOnly,
            },
        )
        .unwrap();
        let answer = CoordinatorCatalogFacts::new(owners, scope)
            .resolve_relations(&[need])
            .await;
        drop(answer);
    });
    let mut owner = Some(owner);
    let mut action: Option<Box<dyn novarocks_query::session_control::GovernedStatementAction>> =
        Some(Box::new(ActualFactAction { original }));
    let mut receive = None;
    service
        .publish_statement_action_in(
            &mut owner,
            &mut action,
            // Preserve this fixture's real counted command and explicitly
            // declare its Trino presentation under the original admitted Root.
            novarocks_query::session_control::StatementCompletionProjection::new(
                novarocks_query::session::StatementOutputShape::Rows,
                novarocks_result_types::ClientPresentationFamily::TrinoJson(
                    novarocks_result_types::TrinoJsonFacts {
                        parametric_datetime: true,
                        parametric_interval: false,
                        variant: false,
                        variant_binary: false,
                        number: false,
                    },
                ),
            ),
            &mut receive,
        )
        .unwrap()
        .finish()
        .unwrap();
    assert!(owner.is_none() && action.is_none());
    let receive = receive.take().unwrap();
    let published = delivered.clone();
    // This is ONLY the UI observer. The SAME original supervisor owns the
    // actual action/F and governed owner independently of this JoinHandle.
    let mut waiter = runtime.spawn(async move {
        let result = receive.await;
        drop(result);
        published.store(true, Ordering::Release);
    });
    let call_entered = entered.recv_timeout(Duration::from_secs(2)).is_ok();
    stop.request_stop();
    cancel.request(CancellationReason::Requested).unwrap();
    fixture.control().expire_deadlines();
    waiter.abort();
    let joined =
        runtime.block_on(async { tokio::time::timeout(Duration::from_secs(2), &mut waiter).await });
    let cancelled = matches!(joined, Ok(Err(ref e)) if e.is_cancelled());
    // Preserve an unexpected original JoinError in the final failure packet.
    drop(waiter);
    drop(capacity);
    let during_call = observation.snapshot();
    let _ = release_call.send(());
    let dependency_drop_entered = drop_entered.recv_timeout(Duration::from_secs(2)).is_ok();
    let during_drop = observation.snapshot();
    let dependency_still_held = !destroyed.load(Ordering::Acquire);
    let callback_returned = returned.load(Ordering::Acquire);
    let bindings_unchanged = bindings.captured_bindings().is_empty();
    // No assert may leave the actual callback/dependency/runtime held.
    let _ = release_drop.send(());
    let _ = disarm.send(());
    let watchdog_joined = watchdog.join().is_ok();
    drop(cancel);
    drop(session);
    drop(service);
    drop(client);
    let shutdown =
        runtime.block_on(fixture.shutdown_until(Instant::now() + Duration::from_secs(2)));
    let after = observation.snapshot();
    drop(bindings);
    drop(blocking);
    // Keep real primary/cleanup results and original owners through all
    // predicates; never let a new assertion discard opaque task causes.
    struct Failure {
        _waiter: Result<Result<(), tokio::task::JoinError>, tokio::time::error::Elapsed>,
        _shutdown:
            Result<(), novarocks_query::coordination::LogicalExecutionSupervisorShutdownError>,
        _fixture: crate::query_execution::logical_execution_test_profile::IdentityTestOwner,
        _runtime: tokio::runtime::Runtime,
    }
    let expected = if class == ResultWindowClass::Local {
        [0, 1, 0, 0]
    } else {
        // No computation was dispatched by these fact-only callbacks. The
        // exact Root retention pin below must still survive actual exit.
        [0; 4]
    };
    let held = [&during_call, &during_drop].iter().all(|facts| {
        facts.result_windows.held_positions == expected
            && facts.root_responsibilities == 1
            && facts.scopes.iter().any(|s| {
                s.id == original_id
                    && s.parent.is_none()
                    && !s.own_completed
                    && s.resource_holders > 0
            })
    });
    let success = call_entered
        && cancelled
        && dependency_drop_entered
        && dependency_still_held
        && callback_returned
        && watchdog_joined
        && held
        && calls.load(Ordering::Acquire) == 1
        && other_calls.load(Ordering::Acquire) == 0
        && drops.load(Ordering::Acquire) == 1
        && exact.load(Ordering::Acquire)
        && destroyed.load(Ordering::Acquire)
        && bindings_unchanged
        && !delivered.load(Ordering::Acquire)
        && after.scopes.is_empty()
        && after.result_windows.held_positions == [0; 4]
        && shutdown.is_ok();
    if !success {
        eprintln!(
            "held completion phases: entered={call_entered} cancelled={cancelled} drop={dependency_drop_entered} held={held} callback={callback_returned} watchdog={watchdog_joined} shutdown_ok={}",
            shutdown.is_ok()
        );
        std::panic::panic_any(Failure {
            _waiter: joined,
            _shutdown: shutdown,
            _fixture: fixture,
            _runtime: runtime,
        });
    }
    assert!(
        call_entered
            && cancelled
            && dependency_drop_entered
            && dependency_still_held
            && callback_returned
            && watchdog_joined
    );
    // The retired QB child is not recreated: the original same statement
    // Source retains this EXACT Root and result owner through callback and Drop.
    assert!(held);
    assert_eq!(calls.load(Ordering::Acquire), 1);
    assert_eq!(other_calls.load(Ordering::Acquire), 0);
    assert_eq!(drops.load(Ordering::Acquire), 1);
    assert!(exact.load(Ordering::Acquire) && destroyed.load(Ordering::Acquire));
    assert!(bindings_unchanged && !delivered.load(Ordering::Acquire));
    assert!(
        after.scopes.is_empty()
            && after.result_windows.held_positions == [0; 4]
            && shutdown.is_ok()
    );
}

#[test]
fn actual_catalog_admit_keeps_local_window_through_waiter_cancel_and_dependency_drop() {
    observe_actual_completion_port(ResultWindowClass::Local);
}
#[test]
fn actual_catalog_admit_keeps_root_retention_through_waiter_cancel_and_dependency_drop() {
    observe_actual_completion_port(ResultWindowClass::Internal);
}
