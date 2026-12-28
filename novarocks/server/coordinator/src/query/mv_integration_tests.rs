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
use crate::query_execution::{
    internal_result_cpu::InternalResultCpuOwner, physical_encoding::original_mv_assembly,
};
use crate::rpc::{data_runtime::CoordinatorDataRuntime, task_transport::tests::Loopback};
use crate::task_execution::blocking_io::ConnectorBlockingIoSupervisor;
use novarocks_mv::actions::mv_action::exercise::{Shortage, exercise_step};
use std::{sync::Arc, time::Duration};
async fn run(case: Shortage) {
    let handle = tokio::runtime::Handle::current();
    let mut cpu = InternalResultCpuOwner::try_new_for_test().unwrap();
    let mut runtime = (
        ConnectorBlockingIoSupervisor::new(handle.clone()),
        CoordinatorDataRuntime::new(handle),
    );
    runtime
        .0
        .install_connector_creator_cpu(cpu.runtime())
        .unwrap();
    let mut peer = Loopback::start().await;
    let mut process = crate::fixtures::recipe::prepare_original_recipe_process_with_budgets(
        &runtime.1,
        peer.descriptor(novarocks_cluster_types::testkit::worker_process_id()),
        Some(&mut cpu),
        Duration::from_secs(5),
    );

    let deadline = tokio::time::Instant::now() + Duration::from_secs(180);
    let root = process.workload.test_admit(None, Some(deadline)).0;
    let (scope, mut slot) = exercise_step(
        case,
        process.client.clone(),
        root.statement,
        deadline,
        &runtime.0,
        original_mv_assembly,
    )
    .await;
    let shutdown_deadline = || (tokio::time::Instant::now() + Duration::from_secs(5)).into_std();
    process
        .supervisor
        .shutdown_until(shutdown_deadline())
        .await
        .unwrap();
    process.fixture.finish().await;

    drop(slot.take());

    scope.settle();
    drop(scope);
    process.workload.admission.close();
    let shutdown = shutdown_deadline();
    runtime
        .1
        .drain_original_apply_until(shutdown)
        .await
        .unwrap();
    runtime.1.drain_rpc_outgoing_until(shutdown).await.unwrap();
    assert!(peer.settle().await);
    assert!(process.process.running.remaining().is_empty());
    runtime.0.shutdown_until(shutdown).await.unwrap();
    cpu.shutdown_until(shutdown).await.unwrap();
    process.workload.assert_idle();
}
#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn capacity_after_launch_does_not_restart_the_step() {
    run(Shortage::Capacity).await;
}
#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn process_limit_after_launch_does_not_restart_the_step() {
    run(Shortage::ProcessLimit).await;
}
#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn unavailable_before_assembly_does_not_restart_the_step() {
    run(Shortage::ConnectorUnavailable).await;
}

#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn cluster_memory_after_launch_preserves_committed_effect_without_restarting() {
    use novarocks_failure_types::ClusterMemoryFailure::*;
    for (index, reason) in [Pressure, UserLimit(123), TotalLimit(34)]
        .into_iter()
        .enumerate()
    {
        if index != 0 {
            tokio::time::pause();
        }
        run(Shortage::ClusterMemory(reason)).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn refresh_checks_the_caller_before_reading_the_view_or_its_owner() {
    use crate::query::trino_statement::tests::{execute, request};
    use novarocks_access_control::{AccessError, CatalogAction};
    use novarocks_access_control_testkit::{Call, TestPolicy, TestUserGroups};
    use novarocks_query::session::QuerySession;
    let policy = Arc::new(TestPolicy::default());
    let groups = Arc::new(TestUserGroups::default());
    let host = Arc::new(
        novarocks_catalog::ConnectorControlHost::new()
            .with_user_groups(groups.clone())
            .with_system_policies(vec![policy.clone()])
            .unwrap(),
    );
    crate::server::with_statement_service_and_control(
        novarocks_query_admission::AdmissionConfig {
            query_concurrency_limit: 1,
            waiting_limit: 1,
        },
        novarocks_execution::runtime::termination::Termination::DEFAULT_TIMEOUT,
        host.clone(),
        async |mut service, workload, _| {
            service.set_test_topology(crate::query::tests::ready_statement_topology());
            for denied in [true, false] {
                policy.decide(move |_, call| match call {
                    Call::Catalog(_, CatalogAction::RefreshMaterializedView(_)) if denied => {
                        Err(AccessError::Denied("refresh denied".into()))
                    }
                    _ => Ok(()),
                });
                for sql in [
                    "REFRESH MATERIALIZED VIEW default_catalog.db.mv",
                    "EXPLAIN REFRESH MATERIALIZED VIEW default_catalog.db.mv",
                ] {
                    let session = service
                        .open_coordinator_statement_session(request(&service, &host))
                        .unwrap();
                    let result = execute(&session, sql).await;
                    session.close();
                    workload.wait_until_idle().await;
                    let error = result.unwrap_err();
                    assert_eq!(workload.admission.snapshot().admitted_queries, 0);
                    // No catalog is installed, so an admitted caller fails
                    // only when the statement reaches the view.
                    assert_eq!(
                        error.kind() == QueryServiceErrorKind::PermissionDenied,
                        denied,
                        "{sql}: {error:?}"
                    );
                    assert!(groups.calls.lock().unwrap().is_empty(), "{sql}");
                }
            }
        },
    )
    .await;
}

/// One refresh keeps its original permit across two independently registered
/// executions. Stop exactly after the state commit, before creating the result.
#[cfg(novarocks_dev_controls)]
#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn drain_after_state_commit_allows_the_same_refresh_to_publish_its_result() {
    use crate::coordination::supervision::tests::Rig;
    use crate::fixtures::recipe::OriginalRecipeOperands;
    use crate::fixtures::recipe::RecipeRoot;
    use crate::fixtures::recipe::count_description;
    use crate::fixtures::recipe::install_writer_recipe;
    use crate::query_execution::internal_consumer::profile::profile_computation_consumer;
    use crate::server::tests::open_serving_test_host;
    use novarocks_mv::actions::mv_action::PublishedState;
    use novarocks_node_management::role_stop::role_stop_channel;
    use novarocks_query::logical_execution::OriginalComputationStart;
    use novarocks_query::{
        admitted_query_context::QueryResultCapacityBinding,
        api::logical_runtime::LogicalExit,
        identity::StatementIdentity,
        query_control::QueryApplicationControl,
        session_control::{GovernedStatementFinishOutcome, QueryControlService, SessionIdentity},
    };
    use novarocks_query_results::ResultWindowClass;
    use std::{future::poll_fn, sync::Arc, time::Duration};

    let mut host = open_serving_test_host().await;
    let process = host.execution_process();
    let business = Arc::new(QueryApplicationControl::with_client_query_history(
        host.coordinator_process_id(),
        Default::default(),
    ));
    let control = QueryControlService::new(business.clone()).with_reclaimer(process.reaper.clone());
    host.serving_lifecycle()
        .install_business(&business, process.running.clone());
    host.install_statement_control(control.clone()).unwrap();
    let (request, shutdown) = role_stop_channel();
    assert!(host.mark_ready_before_stop(&shutdown).unwrap());
    let admission = host.statement_service();
    let lease = control
        .register_session(SessionIdentity::client_statement(
            control.mint_client_query_id(),
            StatementIdentity::declared("root").unwrap(),
        ))
        .unwrap();
    let mut statement = control
        .begin_queued_governed_query_statement_with_result(
            lease.token(),
            &admission,
            None,
            None,
            None,
            ResultWindowClass::Internal,
            novarocks_query_admission::StatementScheduling::for_default_group(),
        )
        .await
        .unwrap();
    let scope = statement.scope().clone();
    let decision = statement.decision().clone();
    let mut identities = std::collections::BTreeSet::new();
    let mut state = None;
    for result in [false, true] {
        if result {
            PublishedState::verify(state.as_ref().unwrap());
            request.request();
            host.begin_serving_drain(Duration::from_secs(30));
            assert!(
                admission
                    .statement(None)
                    .submit(
                        novarocks_query_admission::StatementScheduling::for_default_group(),
                        None,
                        novarocks_query::statement_usage::StatementUsageWriter::new().reader(),
                    )
                    .is_err()
            );
        }
        let mut rig = Rig::new().await;
        let window = statement.result_window_alias().unwrap();
        let mut start = OriginalComputationStart::default();
        start.bind_statement_execution(&statement.action_context(Some(&window)));
        let (description, plan) = count_description();
        let (consumer, offers, output) = profile_computation_consumer(&description, plan).unwrap();
        let owner = scope.clone();
        let binding = QueryResultCapacityBinding::internal(&scope).unwrap();
        let (mut logical, output) = install_writer_recipe(
            Some(start),
            rig.serving_context(&host, &process),
            OriginalRecipeOperands {
                owner,
                binding,
                description,
                plan,
                root: RecipeRoot::EmptyCountOnly,
                consumer,
                offers,
                output,
            },
            None,
            false,
        );
        let mut ready = logical.ready.take().unwrap();
        rig.drive(async {
            tokio::select! {
                _ = logical.probe.wait_activated() => {},
                outcome = &mut ready => panic!("execution ended before activation, result table={result}, failure={:?}",outcome.err()),
            }
        }).await;
        let id = logical
            .binding
            .writer_binding()
            .unwrap()
            .activation
            .execution();
        assert!(identities.insert(id.query_id()));
        assert_eq!(decision.associated_executions(), identities);
        let root = logical.probe.root.lock().unwrap().unwrap();
        rig.peer
            .enable_single_root_lifecycle(root, novarocks_result_types::RootOutputKind::CountOnly);
        logical.probe.release_activation();
        drop(rig.drive(ready).await.unwrap());
        if result {
            PublishedState::publish_result();
        } else {
            state = Some(PublishedState::commit());
        }
        let mut exit = logical.exit.take().unwrap();
        let receipt = rig.drive(poll_fn(|cx| exit.poll_exit(cx))).await.unwrap();
        assert_eq!(
            receipt.view().runtime_actor_result(),
            Some(&LogicalExit::Completed)
        );
        drop((exit, receipt, logical, output));
        rig.drain(false).await;
    }
    assert_eq!(decision.associated_executions(), identities);
    assert_eq!(
        statement.finish(),
        GovernedStatementFinishOutcome::Completed
    );
    assert!(decision.associated_executions().is_empty());
    drop((state, decision, lease, process, control, admission));
    assert!(!scope.place().is_granted());
    host.shutdown().await.unwrap();
}
