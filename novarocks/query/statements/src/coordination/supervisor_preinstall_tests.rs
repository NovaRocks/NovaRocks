// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied. See the License for the
// specific language governing permissions and limitations
// under the License.

// Preinstall, allocator and actual supervisor lifecycle cases.
#[test]
fn startup_cancellation_keeps_the_original_coordinator_drain_reason() {
    let reason = CancellationReason::CoordinatorDrainDeadlineExceeded;
    let expected = crate::session_outcome::governed_cancellation_failure_input(reason.clone());
    for error in [
        start_cancellation_error(reason.clone()),
        pre_install_cancellation_error(reason),
    ] {
        assert_eq!(error.execution_failure(), Some(&expected));
        assert_eq!(error.kind(), QueryExecutionErrorKind::DeadlineExceeded);
    }
    assert_eq!(
        start_cancellation_error(CancellationReason::DeadlineExceeded).message(),
        "logical execution start was cancelled before its start verdict"
    );
    assert_eq!(
        pre_install_cancellation_error(CancellationReason::DeadlineExceeded).message(),
        "logical execution cancelled before actor installation"
    );
}

#[test]
fn producer_failures_keep_their_facts_instead_of_claiming_query_cancellation_or_deadline() {
    use novarocks_execution_types::failure::{FailureClass, FailureEvidence};
    let source = WorkError::CapacityWaitTimeout;
    let error = super::work_error(source.clone());
    let input = error.execution_failure().unwrap();
    assert_eq!(input.fact(), source.failure_fact());
    assert_eq!(input.fact().class(), FailureClass::Resource);
    assert_eq!(input.fact().resource(), None);
    assert_eq!(error.kind(), QueryExecutionErrorKind::Rejected);

    let source = WorkError::Cancelled(CancellationReason::Requested);
    let error = super::work_error(source.clone());
    let input = error.execution_failure().unwrap();
    assert_eq!(input.fact(), source.failure_fact());
    assert_eq!(input.fact().evidence(), FailureEvidence::StopObservation);
    assert_eq!(error.kind(), QueryExecutionErrorKind::Failed);
}

#[tokio::test]
async fn an_owner_abandoned_by_an_unwind_reports_the_original_panic() {
    let mut control = {
        let control = governance_empty();
        let (mut supervisor, _client) = test_supervisor(
            &control,
            Handle::current(),
            Arc::new(PanickingOpenBackendPort),
            QueryProcessNamespace::new(0x4f),
            novarocks_cluster_types::testkit::coordinator_process_id(),
            supervisor_config(),
        );

        let mut original_join = supervisor.join.take().unwrap();
        let payload = catch_unwind(AssertUnwindSafe(move || {
            let _abandoned = supervisor;
            panic!("the assertion that actually failed");
        }))
        .expect_err("the closure panics");

        assert_eq!(
            *payload
                .downcast_ref::<&str>()
                .expect("the original panic payload survives the unwind"),
            "the assertion that actually failed"
        );

        tokio::time::timeout(Duration::from_secs(1), &mut original_join)
            .await
            .expect("the same abandoned root must actually join")
            .unwrap();

        control
    };
    control.finish().await;
}

#[test]
fn backend_contract_wrappers_keep_original_fact_and_safe_detail() {
    use crate::api::BackendExecutionContractError;
    for source in [
        BackendExecutionContractError::ForeignAttemptTicket,
        BackendExecutionContractError::AttemptPreparationRetired,
    ] {
        for error in [
            backend_open_error(source.into()),
            backend_prepare_error(source.into()),
        ] {
            let input = error
                .execution_failure()
                .expect("backend contract author must retain its fact");
            assert_eq!(input.fact(), source.failure_fact());
            assert_eq!(input.detail(), &source.safe_detail());
            assert_eq!(input.site(), ExecutionFailureSite::Coordinator);
            assert_eq!(
                input.user_error().phase(),
                novarocks_user_error::ErrorPhase::Execution
            );
            assert_eq!(input.user_error().location(), None);
        }
    }
}

#[tokio::test]
async fn owner_error_reaches_the_original_statement_and_observer_once() {
    let mut control = governance_empty();
    let (mut supervisor, client) = test_supervisor(
        &control,
        Handle::current(),
        Arc::new(BindingBackendPort),
        QueryProcessNamespace::new(0x61),
        novarocks_cluster_types::testkit::coordinator_process_id(),
        supervisor_config(),
    );
    let service = crate::query_control::QueryApplicationControl::service();
    supervisor
        .install_statement_control(service.clone())
        .unwrap();
    let session = service
        .register_session(crate::session_control::SessionIdentity::client_statement(
            service.mint_client_query_id(),
            crate::identity::StatementIdentity::declared("root").unwrap(),
        ))
        .unwrap();
    let statement = service
        .begin_governed_query_statement(
            session.token(),
            &control.root_admission(),
            None,
            None,
            None,
        )
        .unwrap();
    let mut source = OriginalLogicalExit::new();
    Arc::get_mut(&mut source).unwrap().decision = Some(statement.decision().clone());
    let original_id = client.reserve_identity().unwrap().execution();
    let (_, _, release) =
        crate::coordination::runtime_registry::install_backend_component_runtime_for_original(
            &supervisor.registry.handle(),
            original_id,
            vec![],
            Some(source.clone()),
        );
    let mut exit = crate::api::LogicalExecutionExitObserver::new(source.clone());
    let error =
        QueryExecutionError::from_execution(fixture_execution_input("failed logical owner"));
    source.report_failure(error.clone());
    source.report_failure(QueryExecutionError::new(
        QueryExecutionErrorKind::Failed,
        "late report",
    ));
    source.report_exit(supervisor.registry.recovery());
    let first = statement
        .decision()
        .first()
        .expect("the original statement received the failure");
    let crate::cancellation::StatementFailure::Error(cause) = first.cause else {
        panic!("expected the original typed error");
    };
    assert_eq!(cause.execution_failure(), error.execution_failure());
    release();
    supervisor.registry.mark_original_exit_ready();
    assert_eq!(
        exit.poll_owner_failure(&mut std::task::Context::from_waker(
            futures::task::noop_waker_ref()
        )),
        Some(error)
    );
    assert_eq!(supervisor.registry.recovery().count(), 0);
    assert!(!supervisor.service_has_exited());
    let _ = statement.finish();
    drop((session, service));
    supervisor
        .shutdown_until(Instant::now() + Duration::from_secs(1))
        .await
        .unwrap();
    assert_eq!(supervisor.registry.recovery().count(), 0);
    drop((source, exit, client, supervisor));
    control.finish().await;
}

#[test]
fn query_sequence_is_not_reused_by_a_rebuilt_supervisor_allocator() {
    let namespace = QueryProcessNamespace::new(0x4e);
    let first = ProcessQueryIdAllocator::new(namespace)
        .first_execution()
        .unwrap();
    let rebuilt = ProcessQueryIdAllocator::new(namespace)
        .first_execution()
        .unwrap();

    assert_ne!(first, rebuilt);
}

#[test]
fn query_id_issuance_keeps_one_namespace_and_positive_continuous_sequences() {
    let sequence = AtomicU64::new(0);
    let namespace = QueryProcessNamespace::new(0xfedc_ba98_7654_3210);
    let allocator = ProcessQueryIdAllocator::new(namespace);
    let first = allocator.first_execution_from(&sequence).unwrap();
    let second = allocator.first_execution_from(&sequence).unwrap();

    for (execution, expected) in [(first, 1), (second, 2)] {
        let attribution = execution.query_id().process_attribution().unwrap();
        assert_eq!(attribution.namespace(), namespace);
        assert_eq!(attribution.sequence().get(), expected);
        assert_eq!(execution.attempt_id(), AttemptId::new(1).unwrap());
    }
    assert_ne!(first, second);
    assert_eq!(sequence.load(Ordering::Relaxed), 2);
}

#[test]
fn query_id_issuance_preserves_distinct_process_namespaces() {
    let first = ProcessQueryIdAllocator::new(QueryProcessNamespace::new(11))
        .first_execution_from(&AtomicU64::new(0))
        .unwrap();
    let second = ProcessQueryIdAllocator::new(QueryProcessNamespace::new(12))
        .first_execution_from(&AtomicU64::new(0))
        .unwrap();

    assert_eq!(first.query_id().low(), second.query_id().low());
    assert_ne!(first.query_id().high(), second.query_id().high());
    assert_ne!(first, second);
}

#[test]
fn query_id_issuance_exhaustion_never_wraps_or_reuses_the_final_sequence() {
    let final_sequence = i64::MAX as u64;
    let sequence = AtomicU64::new(final_sequence - 1);
    let namespace = QueryProcessNamespace::new(13);
    let allocator = ProcessQueryIdAllocator::new(namespace);
    let final_execution = allocator.first_execution_from(&sequence).unwrap();
    let attribution = final_execution.query_id().process_attribution().unwrap();
    assert_eq!(attribution.namespace(), namespace);
    assert_eq!(attribution.sequence().get(), final_sequence);

    // Both the original and rebuilt allocator use the same checked author.
    // No test changes the process-global issuing counter.
    for issuer in [allocator, ProcessQueryIdAllocator::new(namespace)] {
        let error = issuer.first_execution_from(&sequence).unwrap_err();
        assert_eq!(error.kind(), QueryExecutionErrorKind::Failed);
        assert_eq!(
            error.message(),
            "logical execution query id sequence is exhausted"
        );
        assert_eq!(sequence.load(Ordering::Relaxed), final_sequence);
    }
}

#[tokio::test]
async fn registry_shutdown_error_retries_without_promoting_logical_failure() {
    let mut _control = {
        let (_control, root) = governance();
        let (mut supervisor, client) = test_supervisor(
            &_control,
            Handle::current(),
            Arc::new(PanickingOpenBackendPort),
            QueryProcessNamespace::new(0x4f),
            novarocks_cluster_types::testkit::coordinator_process_id(),
            supervisor_config(),
        );

        let scope = root.owner.scope();
        let error = match client
            .start(completion_request(UnreachablePreparationPort), root.owner)
            .await
        {
            Ok(_) => panic!("panicking backend open must fail the logical task"),
            Err(error) => error,
        };
        assert_eq!(error.kind(), QueryExecutionErrorKind::Failed);
        root.business.release();
        supervisor.inject_registry_shutdown_error_once(
            LogicalExecutionRuntimeRegistryError::JoinNotReady,
        );

        assert_eq!(
            supervisor
                .shutdown_until(Instant::now() + Duration::from_secs(1))
                .await,
            Err(LogicalExecutionSupervisorShutdownError::Registry(
                LogicalExecutionRuntimeRegistryError::JoinNotReady,
            ))
        );
        assert!(!supervisor.shutdown_complete);

        supervisor
            .shutdown_until(Instant::now() + Duration::from_secs(1))
            .await
            .unwrap();
        assert!(supervisor.shutdown_complete);
        // The reclaimer keeps what the panic left. The statement's own work is
        // released without it.
        scope.wait_released().await;
        assert_eq!(supervisor.registry.recovery().count(), 1);
        supervisor.registry.recovery().release_fixture();

        _control
    };
    _control.finish().await;
}

#[test]
fn cluster_memory_start_preserves_the_committed_root_failure() {
    use novarocks_coordination_types::ClusterMemoryFailure::*;
    for failure in [UserLimit(12), TotalLimit(19), Pressure] {
        let reason = CancellationReason::ClusterMemory(failure);
        for error in [
            start_cancellation_error(reason.clone()),
            pre_install_cancellation_error(reason.clone()),
            super::work_error(WorkError::Cancelled(reason)),
        ] {
            assert_eq!(
                error.execution_failure().unwrap().cluster_memory_failure(),
                Some(failure)
            );
        }
    }
}

#[tokio::test]
async fn shutdown_deadline_keeps_the_same_supervisor_join_for_retry() {
    let mut control = {
        let control = governance_empty();
        let (mut supervisor, _client) = test_supervisor(
            &control,
            Handle::current(),
            Arc::new(PanickingOpenBackendPort),
            QueryProcessNamespace::new(0x47),
            novarocks_cluster_types::testkit::coordinator_process_id(),
            supervisor_config(),
        );
        // Hold a real statement after its caller gives up. A shutdown timeout
        // must retain the same supervisor and the source that will wake it.
        struct HeldStatement(tokio::sync::oneshot::Receiver<()>);
        impl crate::session_control::GovernedStatementAction for HeldStatement {
            fn poll_action(
                &mut self,
                _owner: &mut crate::session_control::GovernedActionContext<'_>,
                cx: &mut std::task::Context<'_>,
            ) -> std::task::Poll<
                Result<
                    crate::session_control::StatementActionValue,
                    crate::session_error::QueryServiceError,
                >,
            > {
                std::pin::Pin::new(&mut self.0).poll(cx).map(|result| {
                    result.expect("release sender");
                    Ok(crate::session_control::StatementActionValue::Ok(
                        crate::session_control::StatementCommandCompletion::empty(),
                    ))
                })
            }
        }
        let service = crate::query_control::QueryApplicationControl::service();
        supervisor
            .install_statement_control(service.clone())
            .unwrap();
        let session = service
            .register_session(crate::session_control::SessionIdentity::client_statement(
                service.mint_client_query_id(),
                crate::identity::StatementIdentity::declared("root").unwrap(),
            ))
            .unwrap();
        let mut owner = Some(
            service
                .begin_governed_query_statement(
                    session.token(),
                    &control.root_admission(),
                    None,
                    None,
                    None,
                )
                .unwrap(),
        );
        let (release, gate) = tokio::sync::oneshot::channel();
        let mut action: Option<Box<dyn crate::session_control::GovernedStatementAction>> =
            Some(Box::new(HeldStatement(gate)));
        let mut receiver = None;
        service
            .publish_statement_action_in(
                &mut owner,
                &mut action,
                crate::session_control::StatementCompletionProjection::new(
                    crate::session::StatementOutputShape::Empty,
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
                &mut receiver,
            )
            .unwrap()
            .finish()
            .unwrap();
        drop(receiver.take());
        let join = supervisor.join.as_ref().unwrap().id();
        assert_eq!(
            supervisor
                .shutdown_until(Instant::now() + Duration::from_millis(20))
                .await,
            Err(LogicalExecutionSupervisorShutdownError::DeadlineExceeded)
        );
        assert_eq!(supervisor.join.as_ref().unwrap().id(), join);
        assert!(supervisor.statements.has_sources());
        release.send(()).unwrap();
        supervisor
            .shutdown_until(Instant::now() + Duration::from_secs(1))
            .await
            .unwrap();
        assert!(!supervisor.statements.has_sources());
        control
    };
    control.finish().await;
}
