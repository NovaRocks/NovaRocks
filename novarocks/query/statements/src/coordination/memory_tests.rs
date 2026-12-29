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

use novarocks_coordination::execution::{
    runtime_registry::fixture::{execution, install_with_memory},
    *,
};
use std::time::{Duration, Instant};
#[tokio::test]
async fn cluster_memory_withdrawal_precedes_ready_and_stale_calls_cannot_reach_a_successor() {
    for outcome in [
        OriginalOutcome::Pressure,
        OriginalOutcome::Supervised,
        OriginalOutcome::Process,
        OriginalOutcome::Success,
    ] {
        check_memory_target_retirement(outcome).await;
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum OriginalOutcome {
    Pressure,
    Supervised,
    Process,
    Success,
}

async fn check_memory_target_retirement(outcome: OriginalOutcome) {
    use crate::session_control::GovernedActionContext;
    use novarocks_coordination_types::{
        ClusterMemoryFailure as Failure, ExecutionFailureInput, QueryExecutionError,
    };
    use novarocks_query_admission::CancellationReason;
    let control = crate::cancellation::deadlines::StatementService::test_ready(Default::default());
    let root = control.test_query();
    let scope = root.statement.clone();
    let view = scope.cancellation();
    let mut owner = Some(root.statement);
    let mut registry = LogicalExecutionRuntimeRegistry::new();
    let handle = registry.handle();
    let mut stale = None;
    let mut observed = None;
    for cycle in 0..3 {
        let context = GovernedActionContext::new(&scope, &mut owner, &view, None, None);
        let (end, installed) = install_with_memory(
            execution(),
            &handle,
            context.memory_control(),
            None,
            || assert!(handle.memory_candidates(Default::default()).is_empty()),
            || {},
        );
        let candidates = handle.memory_candidates(Default::default());
        assert_eq!(candidates.len(), 1);
        #[cfg(novarocks_dev_controls)]
        assert!(!handle.memory_candidates_belong_to(&candidates, &[]));
        let candidate = candidates[0];
        if let Some(old) = stale {
            assert!(matches!(
                handle.request_memory_failure(old, Failure::Pressure, || true),
                MemoryRequest::Withdrawn
            ));
            assert_eq!(view.recorded_reason(), None);
        }
        stale = Some(candidate);
        if cycle == 0 {
            end.finish(None);
            assert!(matches!(
                handle.request_memory_failure(candidate, Failure::Pressure, || true),
                MemoryRequest::Withdrawn
            ));
        } else if cycle == 1 {
            end.supervised();
            assert!(handle.memory_candidates(Default::default()).is_empty());
        } else {
            assert!(matches!(
                handle.request_memory_failure(candidate, Failure::Pressure, || false),
                MemoryRequest::Withdrawn
            ));
            // The logical choice can precede the Root request, even though
            // delivery of that choice to the registry happens later.
            let process = QueryExecutionError::from_execution(
                crate::execution_error::boundary_tests::selected_process_limit(
                    execution(),
                    Some(17 << 30),
                ),
            );
            let MemoryRequest::Requested(receipt) =
                handle.request_memory_failure(candidate, Failure::Pressure, || {
                    // Exactly the same slot guards delivery of Ready. This probe
                    // runs after the generation check and before Root commit.
                    assert!(end.delivery_excluded());
                    assert_eq!(view.recorded_reason(), None);
                    true
                })
            else {
                panic!("original pressure request")
            };
            assert_eq!(
                view.recorded_reason(),
                Some(CancellationReason::ClusterMemory(Failure::Pressure))
            );
            assert_eq!(receipt.get(), None);
            assert!(handle.memory_candidates(Default::default()).is_empty());
            assert!(matches!(
                handle.request_memory_failure(candidate, Failure::TotalLimit(0), || true),
                MemoryRequest::AlreadyRequested
            ));
            let error = QueryExecutionError::from_execution(ExecutionFailureInput::cluster_memory(
                Failure::Pressure,
            ));
            match outcome {
                OriginalOutcome::Pressure => end.finish(Some(&error)),
                OriginalOutcome::Supervised => end.supervised(),
                OriginalOutcome::Process => end.finish(Some(&process)),
                OriginalOutcome::Success => end.finish(None),
            }
            let first = receipt.get();
            end.finish(Some(&error));
            end.supervised();
            assert_eq!(receipt.get(), first);
            assert_eq!(
                handle.memory_failure_totals(),
                MemoryFailureTotals {
                    pressure: u64::from(outcome == OriginalOutcome::Pressure),
                    ..Default::default()
                }
            );
            observed = Some(receipt);
        }
        installed.finish(&handle).await;
    }
    registry
        .shutdown_until(Instant::now() + Duration::from_secs(1))
        .await
        .unwrap();
    owner.take().unwrap().settle();
    if outcome == OriginalOutcome::Supervised {
        assert_eq!(observed.unwrap().get(), Some(MemoryEnd::Supervised));
        return;
    }
    let Some(MemoryEnd::Business { failure, .. }) = observed.unwrap().get() else {
        panic!("expected the original business outcome");
    };
    assert_eq!(
        failure,
        (outcome == OriginalOutcome::Pressure).then_some(Failure::Pressure)
    );
}

#[tokio::test]
async fn cluster_memory_original_sql_limits_and_first_winner_survive_registry_retirement() {
    use crate::{
        cancellation::QueryCancellationReason,
        query_control::QueryApplicationControl,
        session_control::{GovernedStatementFinishOutcome, QueryCancelOutcome, SessionIdentity},
        sql::session::ClusterMemoryLimits,
    };
    use novarocks_coordination_types::{
        ClusterMemoryFailure as Failure, ExecutionFailureInput, QueryExecutionError,
    };
    use novarocks_query_admission::CancellationReason;
    use novarocks_query_results::ResultWindowClass;
    let workload = crate::cancellation::deadlines::StatementService::test_ready(Default::default());
    let service = QueryApplicationControl::service();
    let mut registry = LogicalExecutionRuntimeRegistry::new();
    let handle = registry.handle();
    let limits = ClusterMemoryLimits {
        user_bytes: 17,
        total_bytes: 13,
    };
    for first in [
        None,
        Some(QueryCancellationReason::ClientCancelRequested),
        Some(QueryCancellationReason::DeadlineExceeded { timeout_ms: 50 }),
    ] {
        let lease = service
            .register_session(SessionIdentity::client_statement(
                service.mint_client_query_id(),
                crate::identity::StatementIdentity::declared("root").unwrap(),
            ))
            .unwrap();
        let mut statement = service
            .begin_queued_governed_query_statement_with_result(
                lease.token(),
                &workload,
                None,
                None,
                None,
                ResultWindowClass::Local,
                novarocks_query_admission::StatementScheduling::for_default_group(),
            )
            .await
            .unwrap();
        statement.freeze_memory_limits(limits);
        use novarocks_query_admission::UsageSource;
        let place = statement.decision().clone();
        let reader = place.admission_usage();
        assert_eq!(reader.memory_bytes(&|_, _| unreachable!()), 0);
        let feedback = crate::coordination::feedback::StatementFeedback::bind(
            Some(statement.decision()),
            &Default::default(),
        );
        let original_place = place.clone();
        let committed_registry = handle.clone();
        let (end, installed) = install_with_memory(
            execution(),
            &handle,
            statement.action_context(None).memory_control(),
            feedback.clone(),
            || assert!(place.associated_executions().is_empty()),
            move || {
                assert_eq!(
                    original_place.associated_executions(),
                    [execution().query_id()].into()
                );
                assert_eq!(
                    committed_registry
                        .memory_candidates(Default::default())
                        .len(),
                    1
                );
            },
        );
        // Two computations of one refresh share a grant. The first is
        // no longer selectable, even while its resources have yet to exit.
        let t = handle.memory_candidates(Default::default())[0];
        assert_eq!(t.limits, limits);
        end.finish(None);
        let table_t = installed;
        let table_s = novarocks_execution_types::QueryExecutionId::new(
            novarocks_execution_types::QueryId::new(81, 8),
            novarocks_execution_types::AttemptId::new(1).unwrap(),
        )
        .unwrap();
        let both = [t.query, table_s.query_id()].into();
        let lookup = |high, low| match novarocks_execution_types::QueryId::new(high, low) {
            id if id == t.query => 9_u128 << 30,
            id if id == table_s.query_id() => 4_u128 << 30,
            _ => unreachable!(),
        };
        assert_eq!(reader.memory_bytes(&lookup), 9 << 30);
        let (end, installed) = install_with_memory(
            table_s,
            &handle,
            statement.action_context(None).memory_control(),
            feedback.clone(),
            || assert!(handle.memory_candidates(Default::default()).is_empty()),
            || {},
        );
        feedback.as_ref().unwrap().associate_execution(t.query);
        assert_eq!(place.associated_executions(), both);
        assert_eq!(reader.memory_bytes(&lookup), 13 << 30);
        let candidates = handle.memory_candidates(Default::default());
        assert_eq!(candidates.len(), 1);
        let candidate = candidates[0];
        assert_eq!(candidate.query, table_s.query_id());
        assert_eq!(candidate.limits, limits);
        #[cfg(novarocks_dev_controls)]
        {
            let token = statement.token();
            let key = (token.session().key().get(), token.generation());
            assert!(handle.memory_candidates_belong_to(&[candidate], &[key]));
            assert!(!handle.memory_candidates_belong_to(&[candidate], &[(key.0, key.1 + 1)]));
            let mut stale = candidate;
            stale.generation += 1;
            assert!(!handle.memory_candidates_belong_to(&[stale], &[key]));
        }
        assert!(matches!(
            handle.request_memory_failure(t, Failure::Pressure, || true),
            MemoryRequest::Withdrawn
        ));
        assert!(statement.decision().first().is_none());
        table_t.finish(&handle).await;
        assert_eq!(place.associated_executions(), both);
        assert_eq!(reader.memory_bytes(&lookup), 13 << 30);
        let failure = Failure::TotalLimit(13);
        if let Some(reason) = &first {
            assert_eq!(
                service.cancel_session_statement(lease.token(), reason.clone()),
                QueryCancelOutcome::Requested
            );
        }
        let result = handle.request_memory_failure(candidate, failure, || true);
        let decision = statement.cancellation().recorded_reason().unwrap();
        assert_eq!(
            statement.decision().first().unwrap().cause,
            crate::cancellation::StatementFailure::Cancellation(decision.clone())
        );
        if first.is_some() {
            assert!(matches!(result, MemoryRequest::AlreadyRequested));
            assert!(!matches!(decision, CancellationReason::ClusterMemory(_)));
            end.supervised();
        } else {
            assert!(matches!(result, MemoryRequest::Requested(_)));
            assert_eq!(decision, CancellationReason::ClusterMemory(failure));
            assert_eq!(
                service.cancel_session_statement(
                    lease.token(),
                    QueryCancellationReason::ClientCancelRequested
                ),
                QueryCancelOutcome::AlreadyRequested(QueryCancellationReason::ClusterMemory(
                    failure
                ))
            );
            end.finish(Some(&QueryExecutionError::from_execution(
                ExecutionFailureInput::cluster_memory(failure),
            )));
        }
        installed.finish(&handle).await;
        assert_eq!(place.associated_executions(), both);
        assert_eq!(reader.memory_bytes(&lookup), 13 << 30);
        assert_eq!(
            statement.finish(),
            GovernedStatementFinishOutcome::Cancelled(decision)
        );
        feedback
            .unwrap()
            .associate_execution(execution().query_id());
        assert!(place.associated_executions().is_empty());
        assert_eq!(reader.memory_bytes(&lookup), 0);
        drop(lease);
    }
    assert_eq!(
        handle.memory_failure_totals(),
        MemoryFailureTotals {
            total: 1,
            ..Default::default()
        }
    );
    registry
        .shutdown_until(Instant::now() + Duration::from_secs(1))
        .await
        .unwrap();
}
