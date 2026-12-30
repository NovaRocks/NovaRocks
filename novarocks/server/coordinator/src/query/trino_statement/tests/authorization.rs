// SPDX-License-Identifier: Apache-2.0

//! Observe the real statement path while an earlier command owns the only slot.
use super::*;
use novarocks_access_control::{SystemAccessControl, SystemAction};
use novarocks_query::{
    identity::{AuthenticationMethod, StatementIdentity},
    session_effects::AuthorizationChange,
};

fn settle(statement: QuerySessionStatement, change: Option<AuthorizationChange>) {
    let (output, terminal, effects, _) = statement.into_parts_with_session();
    let StatementResult::GovernedCompletion(result) = output else {
        panic!("expected statement completion");
    };
    assert_eq!(effects.authorization_change(), change.as_ref());
    let (_, mut owner) = result.into_parts();
    let _ = owner.seal_success_visibility();
    let _ = owner.complete();
    terminal.complete();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn queued_change_keeps_groups_but_observes_the_policy_when_admitted() {
    use QueryServiceErrorKind::{Interrupted, PermissionDenied, Unavailable};
    crate::server::with_statement_service(
        AdmissionConfig {
            query_concurrency_limit: 1,
            waiting_limit: 1,
        },
        novarocks_execution::runtime::termination::Termination::DEFAULT_TIMEOUT,
        async |mut service, workload, request| {
            service.set_test_topology(crate::query::tests::ready_statement_topology());
            let control = service.query_control();
            for failure in [
                None,
                Some(PermissionDenied),
                Some(Unavailable),
                Some(Interrupted),
            ] {
                let holder = service
                    .open_coordinator_statement_session(request(control, "root"))
                    .unwrap();
                let held = holder
                    .execute_statement("SET SESSION query_max_run_time = '30s'")
                    .await
                    .unwrap();
                let policy = Arc::new(TestPolicy::default());
                let open = |group: &str| {
                    let (id, _, value) = request(control, "reporter").into_parts();
                    let identity = Arc::new(StatementIdentity {
                        principal: "proxy@example.com".into(),
                        mapped_user: "proxy".into(),
                        original_user: "alice".into(),
                        original_groups: vec![group.into()].into(),
                        method: AuthenticationMethod::Jwt,
                        secure: true,
                        effective: AccessSubject::new("reporter", vec!["reports".into()]).unwrap(),
                    });
                    let input = StatementSessionRequest::new(id, identity, value, policy.clone())
                        .with_session_authorization(true);
                    service.open_coordinator_statement_session(input).unwrap()
                };
                let session = open("east");
                let sql = "SET SESSION AUTHORIZATION analyst";
                let pending = session.execute_statement(sql);
                tokio::pin!(pending);
                assert!(futures::poll!(&mut pending).is_pending());
                assert_eq!(workload.admission.snapshot().queued_queries, 1);
                let targets = || {
                    policy
                        .calls()
                        .into_iter()
                        .filter(|(_, c)| {
                            matches!(
                                c,
                                Call::System(
                                    SystemAction::SetUser { .. } | SystemAction::Impersonate(_)
                                )
                            )
                        })
                        .collect::<Vec<_>>()
                };
                assert!(targets().is_empty());
                if failure == Some(Interrupted) {
                    control.cancel_session_statement(
                        session.original_token().unwrap(),
                        QueryCancellationReason::ClientDisconnected,
                    );
                    let error = finish_rejected_statement(pending.await);
                    assert_eq!(error.kind(), Interrupted);
                    assert!(targets().is_empty());
                    settle(held, None);
                } else {
                    let actor = AccessSubject::new("alice", vec!["east".into()]).unwrap();
                    let action = SystemAction::Impersonate("analyst".into());
                    policy.check_system(&actor, &action).await.unwrap();
                    policy.decide(move |_, call| match (failure, call) {
                        (Some(PermissionDenied), Call::System(SystemAction::Impersonate(user)))
                            if user == "analyst" =>
                        {
                            Err(AccessError::Denied("permission withdrawn".into()))
                        }
                        (Some(Unavailable), _) => {
                            Err(AccessError::SourceUnavailable("policy unavailable".into()))
                        }
                        _ => Ok(()),
                    });
                    assert_eq!(
                        policy.check_system(&actor, &action).await.is_err(),
                        failure.is_some()
                    );
                    let before = targets().len();
                    settle(held, None);
                    let result = pending.await;
                    let change = AuthorizationChange::Set("analyst".into());
                    if let Some(expected) = failure {
                        assert_eq!(finish_rejected_statement(result).kind(), expected);
                    } else {
                        settle(result.unwrap(), Some(change.clone()));
                    }
                    let calls = targets();
                    assert_eq!(
                        calls.len() - before,
                        if failure == Some(Unavailable) { 1 } else { 2 }
                    );
                    assert!(calls[before..].iter().all(|(subject, _)| subject == &actor));
                    if failure.is_none() {
                        let next = open("west");
                        settle(next.execute_statement(sql).await.unwrap(), Some(change));
                        assert_eq!(targets().last().unwrap().0.groups(), ["west"]);
                        next.close();
                    }
                }
                holder.close();
                session.close();
                assert_eq!(workload.admission.snapshot().admitted_queries, 0);
                assert_eq!(workload.admission.snapshot().queued_queries, 0);
            }
        },
    )
    .await;
}
