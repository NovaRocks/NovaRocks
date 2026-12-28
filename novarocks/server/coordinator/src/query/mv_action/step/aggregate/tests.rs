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
use novarocks_result_types::DeleteVerificationCounts;

#[test]
fn required_withdrawals_precede_state_and_result_commits() {
    let zero = DeleteVerificationCounts::try_new(0, 0, 0, 0).unwrap();
    let short = DeleteVerificationCounts::try_new(3, 2, 1, 0).unwrap();
    assert!(verify_state_computation(AggregateStateWrite::Complete, None).is_ok());
    let write = AggregateStateWrite::Incremental;
    assert!(verify_state_computation(write, None).is_err());
    assert!(verify_state_computation(write, Some(short)).is_err());
    assert!(verify_state_computation(write, Some(zero)).is_ok());
    assert!(verify_aggregate_withdrawals("the result table", Some(short)).is_err());
}

#[test]
fn only_incremental_state_can_continue_without_a_new_snapshot() {
    assert_eq!(
        state_publication_snapshot(
            AggregateStateWrite::Incremental,
            Some(11),
            Some(CommittedWriteEffect::NoOp)
        )
        .unwrap(),
        None
    );
    assert!(
        state_publication_snapshot(
            AggregateStateWrite::Complete,
            Some(11),
            Some(CommittedWriteEffect::NoOp)
        )
        .is_err()
    );
    assert!(state_publication_snapshot(AggregateStateWrite::Incremental, Some(11), None).is_err());
}

/// One refresh keeps its original permit across two independently registered
/// executions. Stop exactly after the state commit, before creating the result.
#[cfg(novarocks_dev_controls)]
#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn drain_after_state_commit_allows_the_same_refresh_to_publish_its_result() {
    use super::super::publication_migration_tests::{
        publication_after_actual_call, published_outcome,
    };
    use crate::{
        coordination::supervision::tests::Rig,
        fixtures::recipe::{
            OriginalRecipeOperands, RecipeRoot, count_description, install_writer_recipe,
        },
        query_execution::{
            internal_consumer::profile::profile_computation_consumer,
            logical_execution::OriginalComputationStart,
        },
        server::tests::open_serving_test_host,
    };
    use novarocks_node_management::role_stop::role_stop_channel;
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
            let state: &AggregatePhase = state.as_ref().unwrap();
            assert!(matches!(state.phase, Phase::PrepareResult(Some(42))));
            assert_eq!(
                state.effect(),
                Some(StatementExternalEffectDisposition::KnownCommitted)
            );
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
            let (fixture, publication) =
                publication_after_actual_call(published_outcome(0), 1, 0, Vec::new());
            assert_eq!(
                publication.received_committed_effect(),
                Some(ExternalMutationEffect::Applied)
            );
            assert_eq!(fixture.recorded.lock().unwrap().finish, 1);
        } else {
            state = Some(published_state_step(true));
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
