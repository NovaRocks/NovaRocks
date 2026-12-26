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

use super::fixtures::governed_control;
use novarocks_query::{
    cancellation::QueryCancellationReason,
    identity::StatementIdentity,
    query_control::QueryApplicationControl,
    session_control::{
        GovernedStatementFinishOutcome, GovernedStatementVisibilitySealOutcome, QueryCancelOutcome,
        QueryControlPort, SessionIdentity, SessionToken,
    },
    statement_usage::StatementUsage,
};
use novarocks_query_admission::CancellationReason;
use std::sync::Arc;

fn register(control: &QueryApplicationControl, principal: &str) -> SessionToken {
    control
        .register_session(SessionIdentity::client_statement(
            control.mint_client_query_id(),
            StatementIdentity::declared(principal).unwrap(),
        ))
        .unwrap()
}

#[tokio::test(start_paused = true)]
async fn final_error_competes_with_cancellation_and_preserves_its_original_clock() {
    use novarocks_query::cancellation::StatementFailure;
    use novarocks_query::session_error::{QueryServiceError, QueryServiceErrorKind};
    let (control, service, workload) = governed_control();
    let session = register(&control, "root");
    for cancel_first in [false, true] {
        let owner = service
            .begin_queued_governed_query_statement(session, &workload.clone(), None, None, None)
            .await
            .unwrap();
        let decision = owner.decision().clone();
        let at = tokio::time::Instant::now();
        let token = owner.query_cancellation().stop_token();
        let cancel = || {
            control
                .cancel_session_statement(session, QueryCancellationReason::ClientCancelRequested)
        };
        let failure = QueryServiceError::new(
            QueryServiceErrorKind::InvalidValue,
            "original domain failure",
        );
        if cancel_first {
            assert_eq!(cancel(), QueryCancelOutcome::Requested);
        }
        assert_eq!(decision.fail(failure.clone()), !cancel_first);
        assert!(token.is_stopped());
        assert!(matches!(cancel(), QueryCancelOutcome::AlreadyRequested(_)));
        tokio::time::advance(std::time::Duration::from_millis(3)).await;
        let until = at + std::time::Duration::from_millis(7);
        decision.shorten_cleanup(until);
        decision.shorten_cleanup(until + std::time::Duration::from_secs(1));
        let first = decision.due().await;
        assert_eq!(first.at, at);
        assert_eq!(tokio::time::Instant::now(), until);
        assert_eq!(
            first.cause,
            if cancel_first {
                StatementFailure::Cancellation(CancellationReason::ClientCancelRequested)
            } else {
                StatementFailure::Error(Arc::new(failure))
            }
        );
        assert_eq!(decision.freeze().unwrap().0, Some(first));
        assert!(decision.freeze().is_none());
        owner.finish();
    }
}

#[tokio::test(start_paused = true)]
async fn sealed_statement_accepts_only_real_delivery_failure() {
    use novarocks_query::session_error::{QueryServiceError, QueryServiceErrorKind};
    let (control, service, workload) = governed_control();
    let session = register(&control, "root");
    let mut owner = service
        .begin_queued_governed_query_statement(
            session,
            &workload.clone(),
            Some(tokio::time::Instant::now() + std::time::Duration::from_millis(5)),
            None,
            None,
        )
        .await
        .unwrap();
    let decision = owner.decision().clone();
    let token = owner.query_cancellation().stop_token();
    let operation = decision.operation().unwrap();
    assert_eq!(
        owner.seal_success_visibility(),
        GovernedStatementVisibilitySealOutcome::Sealed
    );
    tokio::time::advance(std::time::Duration::from_millis(6)).await;
    assert!(!token.is_stopped());
    assert!(!operation.authorize());
    let error = QueryServiceError::new(QueryServiceErrorKind::Internal, "failed encoding");
    assert!(!decision.fail(error.clone()));
    assert!(decision.first().is_none());
    assert!(decision.protocol_fail(error));
    assert_eq!(decision.first().unwrap().at, tokio::time::Instant::now());
    assert_eq!(
        owner.protocol_fail(),
        GovernedStatementFinishOutcome::ProtocolFailed
    );
}

#[tokio::test(start_paused = true)]
async fn freeze_retains_original_operation_evidence_and_rejects_late_handoffs() {
    use novarocks_query::{api::PublicationFacts, api::StatementExternalEffectDisposition::*};
    let (control, service, workload) = governed_control();
    let session = register(&control, "root");
    let mut owner = service
        .begin_queued_governed_query_statement(session, &workload.clone(), None, None, None)
        .await
        .unwrap();
    let decision = owner.decision().clone();
    assert_eq!(decision.facts(), PublicationFacts::default());
    let publication = owner.query_cancellation().publication().unwrap();
    let a = publication.operation().unwrap();
    let b = publication.operation().unwrap();
    assert_eq!(decision.facts().disposition, Some(KnownUncommitted));
    assert!(a.authorize());
    assert!(!a.authorize());
    assert_eq!(decision.facts().disposition, Some(CommitUnknown));
    a.observe(
        PublicationFacts {
            disposition: Some(KnownUncommitted),
            confirmed_deletion: false,
        },
        true,
    );
    assert_eq!(decision.facts().disposition, Some(KnownUncommitted));
    assert!(b.authorize());
    let confirmed = PublicationFacts {
        disposition: Some(KnownCommitted),
        confirmed_deletion: true,
    };
    b.observe(confirmed, false);
    assert_eq!(decision.facts(), confirmed);
    assert!(b.authorize());
    let pending = PublicationFacts {
        disposition: Some(CommitUnknown),
        confirmed_deletion: true,
    };
    assert_eq!(decision.freeze().unwrap().1, pending);
    b.observe(confirmed, true);
    assert_eq!(decision.facts(), pending);
    assert!(!b.authorize());
    assert!(decision.operation().is_none());
    assert_eq!(
        owner.seal_success_visibility(),
        GovernedStatementVisibilitySealOutcome::Stale
    );
    owner.protocol_fail();
}

#[tokio::test(start_paused = true)]
async fn unknown_cleanup_batch_allows_next_send_and_keeps_confirmed_publication() {
    use novarocks_query::{api::PublicationFacts, api::StatementExternalEffectDisposition::*};
    let (control, service, workload) = governed_control();
    let session = register(&control, "root");
    let owner = service
        .begin_queued_governed_query_statement(session, &workload, None, None, None)
        .await
        .unwrap();
    let decision = owner.decision().clone();
    assert_eq!(decision.facts(), PublicationFacts::default());
    let publication = owner.query_cancellation().publication().unwrap();
    let a = publication.operation().unwrap();
    let b = publication.operation().unwrap();
    assert!(a.authorize());
    let committed = PublicationFacts {
        disposition: Some(KnownCommitted),
        confirmed_deletion: false,
    };
    a.observe(committed, true);
    assert!(b.authorize());
    b.observe(
        PublicationFacts {
            disposition: Some(CommitUnknown),
            confirmed_deletion: false,
        },
        false,
    );
    assert_eq!(decision.facts(), committed);
    assert!(b.authorize());
    b.observe(
        PublicationFacts {
            confirmed_deletion: true,
            ..committed
        },
        true,
    );
    assert_eq!(decision.facts().disposition, Some(KnownCommitted));
    assert!(decision.facts().confirmed_deletion);
    owner.protocol_fail();
}

#[tokio::test(start_paused = true)]
async fn due_cut_releases_generation_and_concurrency_while_execution_is_on_loan() {
    let (control, service, workload) = governed_control();
    let session = register(&control, "root");
    let mut statement = service
        .begin_queued_governed_query_statement(session, &workload.clone(), None, None, None)
        .await
        .unwrap();
    let original = statement.decision().clone();
    let reader = original.usage_reader();
    let main = original.usage_writer();
    let auxiliary = original.usage_writer();
    const MIB: u64 = 1024 * 1024;
    let usage = |cpu_time_millis, mib: u64| StatementUsage {
        cpu_time_millis,
        physical_input_bytes: mib * MIB,
    };
    assert_eq!(reader.read(), usage(0, 0));
    main.add(12_000_000, 8 * MIB);
    main.add(5_000_000, 4 * MIB);
    assert_eq!(reader.read(), usage(17, 12));
    main.add(2_000_000, 2 * MIB);
    assert_eq!(reader.read(), usage(19, 14));
    main.add(3_000_000, MIB);
    assert_eq!(reader.read(), usage(22, 15));
    auxiliary.add(6_000_000, 3 * MIB);
    assert_eq!(reader.read(), usage(28, 18));
    let loan = statement.take_execution_owner().unwrap();
    assert_eq!(
        control.cancel_session_statement(session, QueryCancellationReason::ClientCancelRequested),
        QueryCancelOutcome::Requested
    );
    assert!(service.cut_statement(&original, None).is_none());
    let first = original.due().await;
    assert_eq!(service.cut_statement(&original, None).unwrap().first, first);
    assert_eq!(reader.read(), usage(28, 18));
    assert!(service.cut_statement(&original, None).is_none());
    let next = service
        .begin_queued_governed_query_statement(session, &workload.clone(), None, None, None)
        .await
        .unwrap();
    assert_ne!(next.token(), original.token());
    let next_reader = next.decision().usage_reader();
    assert_eq!(next_reader.read(), usage(0, 0));
    assert!(service.cut_statement(&original, None).is_none());
    statement.restore_execution_owner(loan);
    assert_eq!(statement.finish(), GovernedStatementFinishOutcome::Stale);
    let retired = Arc::downgrade(&original);
    drop(original);
    assert!(retired.upgrade().is_none());
    // The original execution can still contribute after its permit was returned.
    main.add(3_000_000, MIB);
    auxiliary.add(2_000_000, 0);
    assert_eq!(reader.read(), usage(33, 19));
    assert_eq!(next_reader.read(), usage(0, 0));
    next.decision().usage_writer().add(12_000_000, 8 * MIB);
    assert_eq!(next_reader.read(), usage(12, 8));
    assert_eq!(reader.read(), usage(33, 19));
    assert!(next.decision().first().is_none());
    assert_eq!(workload.admission.snapshot().admitted_queries, 1);
    next.finish();
    assert_eq!(workload.admission.snapshot().admitted_queries, 0);
}

#[tokio::test]
async fn concurrent_executions_preserve_every_delta_and_each_read_is_monotonic() {
    let (control, service, workload) = governed_control();
    let owner = service
        .begin_queued_governed_query_statement(
            register(&control, "root"),
            &workload.root_admission(),
            None,
            None,
            None,
        )
        .await
        .unwrap();
    let reader = owner.decision().usage_reader();
    let start = std::sync::Barrier::new(3);
    std::thread::scope(|scope| {
        for (nanos, bytes) in [(600_000, 3), (200_000, 4)] {
            let writer = owner.decision().usage_writer();
            let start = &start;
            scope.spawn(move || {
                start.wait();
                for _ in 0..1_000 {
                    writer.add(nanos, bytes);
                }
            });
        }
        let mut previous = reader.read();
        start.wait();
        for _ in 0..1_000 {
            let current = reader.read();
            assert!(current.cpu_time_millis >= previous.cpu_time_millis);
            assert!(current.physical_input_bytes >= previous.physical_input_bytes);
            previous = current;
        }
    });
    assert_eq!(owner.finish(), GovernedStatementFinishOutcome::Completed);
    assert_eq!(
        reader.read(),
        StatementUsage {
            cpu_time_millis: 800,
            physical_input_bytes: 7_000,
        }
    );
}

#[tokio::test(start_paused = true)]
async fn final_business_error_prevents_a_management_receipt_before_execution_exits() {
    use novarocks_query::query_control::{ClientQueryTime, ManagementCancellationRequest};
    use novarocks_query::session_error::{QueryServiceError, QueryServiceErrorKind};

    let (_, service, workload) = governed_control();
    let (registration, _lease, mut statement) =
        super::fixtures::active_client_statement(&service, &workload).await;
    let decision = registration.decision().unwrap();
    assert!(Arc::ptr_eq(&decision, statement.decision()));
    let original = statement.take_execution_owner().unwrap();
    assert!(decision.fail(QueryServiceError::new(
        QueryServiceErrorKind::InvalidValue,
        "original business error"
    )));
    let access = novarocks_access_control::StatementAccess {
        subject: novarocks_access_control::AccessSubject::new("guest", vec![]).unwrap(),
        policy: std::sync::Arc::new(novarocks_access_control_testkit::TestPolicy::default()),
    };
    let checked = service
        .authorize_query_cancellation(
            &access,
            registration.id().as_str(),
            ManagementCancellationRequest::Kill {
                user: "guest".into(),
                message: "too late".into(),
            },
            ClientQueryTime::now(),
        )
        .await
        .unwrap();
    let receipt = service
        .cancel_authorized_query(checked, ClientQueryTime::now())
        .unwrap();
    assert!(receipt.is_none());
    assert!(service.client_query_cancellation(&registration).is_none());
    assert_eq!(workload.admission.snapshot().admitted_queries, 1);
    decision.due().await;
    let cut = service.cut_statement(&decision, None).unwrap();
    assert_eq!(workload.admission.snapshot().admitted_queries, 0);
    drop(original);
    assert_eq!(decision.first(), Some(cut.first));
    assert_eq!(statement.finish(), GovernedStatementFinishOutcome::Stale);
}

#[tokio::test(start_paused = true)]
async fn statement_supervision_wakes_the_original_token_at_the_bound_deadline() {
    let (control, service, workload) = governed_control();
    let session = register(&control, "root");
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(5);
    let owner = service
        .begin_queued_governed_query_statement(
            session,
            &workload.clone(),
            Some(deadline),
            Some(5000),
            None,
        )
        .await
        .unwrap();
    let token = owner.query_cancellation().stop_token();
    assert!(!token.is_stopped());
    let stop = novarocks_resource_api::stop::StopSource::new();
    tokio::select! {
        biased;
        _ = token.stopped() => (),
        _ = workload.run_deadlines(stop.view()) => panic!("deadline service exited early"),
        _ = owner.decision().due() => panic!("deadline must propagate before the cleanup cut"),
    }
    assert_eq!(tokio::time::Instant::now(), deadline);
    assert_eq!(
        owner.cancellation().reason(),
        Some(CancellationReason::DeadlineExceeded)
    );
    owner.finish();
}
