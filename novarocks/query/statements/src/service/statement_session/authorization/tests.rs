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
use crate::cancellation::QueryCancellationSource;
use crate::identity::AuthenticationMethod;
use crate::query_control::QueryApplicationControl;
use crate::session_control::GovernedStatementFinishOutcome;
use AuthorizationChange::{Reset, Set};
use novarocks_access_control::AccessError;
use novarocks_access_control_testkit::{Call, TestPolicy};
use novarocks_query_admission::AdmissionConfig;

fn submitted(group: &str) -> Arc<StatementIdentity> {
    Arc::new(StatementIdentity {
        principal: "proxy@example.com".into(),
        mapped_user: "proxy".into(),
        original_user: "alice".into(),
        original_groups: vec![group.into()].into(),
        method: AuthenticationMethod::Jwt,
        secure: true,
        effective: AccessSubject::new("reporter", vec!["reports".into()]).unwrap(),
    })
}

#[tokio::test]
async fn capability_precedes_target_validation_and_reset_needs_no_prior_set() {
    let identity = StatementIdentity::declared("alice").unwrap();
    let policy = TestPolicy::default();
    let cancellation = QueryCancellationSource::new().view();
    for change in [Set(String::new()), Reset] {
        let error = authorize_change(false, change, &identity, &policy, &cancellation)
            .await
            .unwrap_err();
        assert_eq!(error.kind(), QueryServiceErrorKind::Unsupported);
        assert!(error.message().contains("not supported by client"));
    }
    let error = authorize_change(true, Set(String::new()), &identity, &policy, &cancellation)
        .await
        .unwrap_err();
    assert_eq!(error.kind(), QueryServiceErrorKind::InvalidValue);
    for (change, identity) in [(Reset, identity), (Set("alice".into()), submitted("east"))] {
        let effects = authorize_change(true, change.clone(), &identity, &policy, &cancellation)
            .await
            .unwrap();
        assert_eq!(effects.authorization_change(), Some(&change));
    }
    assert!(policy.calls().is_empty());
}

#[tokio::test]
async fn both_permissions_are_required_from_the_original_user() {
    let identity = submitted("east");
    let cancellation = QueryCancellationSource::new().view();
    let change = Set("Analyst".into());
    for denied in [0, 1, 2] {
        let policy = TestPolicy::default();
        let actions = [
            Call::System(SystemAction::SetUser {
                principal: "proxy@example.com".into(),
                user: "Analyst".into(),
            }),
            Call::System(SystemAction::Impersonate("Analyst".into())),
        ];
        let reject = actions.get(denied).cloned();
        policy.decide(move |_, call| {
            if Some(call) == reject.as_ref() {
                Err(AccessError::Denied("target refused".into()))
            } else {
                Ok(())
            }
        });
        let result =
            authorize_change(true, change.clone(), &identity, &policy, &cancellation).await;
        if denied == 2 {
            assert_eq!(result.unwrap().authorization_change(), Some(&change));
        } else {
            assert_eq!(
                result.unwrap_err().kind(),
                QueryServiceErrorKind::PermissionDenied
            );
        }
        let calls = policy.calls();
        assert_eq!(calls.len(), (denied + 1).min(2));
        for ((subject, call), expected) in calls.iter().zip(actions) {
            assert_eq!(subject.user().as_ref(), "alice");
            assert_eq!(subject.groups(), ["east"]);
            assert_eq!(call, &expected);
        }
        assert_eq!(identity.user().as_ref(), "reporter");
    }
}

#[tokio::test]
async fn cancellation_during_principal_check_stops_before_impersonation() {
    let policy = TestPolicy::default();
    let (entered, _release) = policy.suspend(Call::System(SystemAction::SetUser {
        principal: "proxy@example.com".into(),
        user: "analyst".into(),
    }));
    let source = QueryCancellationSource::new();
    let cancellation = source.view();
    let identity = submitted("east");
    let command = authorize_change(
        true,
        Set("analyst".into()),
        &identity,
        &policy,
        &cancellation,
    );
    let (result, ()) = tokio::join!(command, async {
        entered.await.unwrap();
        source.request(QueryCancellationReason::ClientDisconnected);
    });
    assert_eq!(
        result.unwrap_err().kind(),
        QueryServiceErrorKind::Interrupted
    );
    assert_eq!(policy.calls().len(), 1);
}

#[tokio::test]
async fn queued_change_keeps_groups_but_observes_the_policy_when_admitted() {
    use QueryServiceErrorKind::{PermissionDenied, Unavailable};
    for failure in [
        None,
        Some(PermissionDenied),
        Some(Unavailable),
        Some(QueryServiceErrorKind::Interrupted),
    ] {
        let control = QueryControlService::new(Arc::new(QueryApplicationControl::default()));
        let workload = StatementService::new(
            AdmissionConfig {
                query_concurrency_limit: 1,
                ..Default::default()
            },
            std::task::Waker::wake,
        )
        .unwrap();
        workload.admission.open();
        let register = |identity| {
            control
                .register_session(SessionIdentity::client_statement(
                    control.mint_client_query_id(),
                    identity,
                ))
                .unwrap()
        };
        let first = register(StatementIdentity::declared("holder").unwrap());
        let mut running = control
            .begin_queued_governed_query_statement(first.token(), &workload, None, None, None)
            .await
            .unwrap();
        let policy = TestPolicy::default();
        let mut current = submitted("east");
        let identity = current.clone();
        let second = register(identity.clone());
        let change = Set("analyst".into());
        let authorize = async {
            let mut statement = control
                .begin_queued_governed_query_statement(
                    second.token(),
                    &workload,
                    None,
                    None,
                    Some("SET SESSION AUTHORIZATION analyst".into()),
                )
                .await
                .map_err(governed_statement_begin_error)?;
            let result = authorize_change(
                true,
                change.clone(),
                &identity,
                &policy,
                &statement.query_cancellation(),
            )
            .await;
            statement.complete_execution();
            statement.finish();
            result
        };
        tokio::pin!(authorize);
        assert!(futures::poll!(&mut authorize).is_pending());
        assert!(policy.calls().is_empty());
        current = submitted("west");
        if failure == Some(QueryServiceErrorKind::Interrupted) {
            control.cancel_session_statement(
                second.token(),
                QueryCancellationReason::ClientDisconnected,
            );
            assert_eq!(
                authorize.await.unwrap_err().kind(),
                QueryServiceErrorKind::Interrupted
            );
            assert!(policy.calls().is_empty());
            running.complete_execution();
            assert_eq!(running.finish(), GovernedStatementFinishOutcome::Completed);
            continue;
        }
        let target = SystemAction::Impersonate("analyst".into());
        let alice = AccessSubject::new("alice", vec!["east".into()]).unwrap();
        policy.check_system(&alice, &target).await.unwrap();
        policy.decide(move |_, action| match (failure, action) {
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
            policy.check_system(&alice, &target).await.is_err(),
            failure.is_some()
        );
        running.complete_execution();
        assert_eq!(running.finish(), GovernedStatementFinishOutcome::Completed);
        let result = authorize.await;
        if let Some(expected) = failure {
            assert_eq!(result.unwrap_err().kind(), expected);
        } else {
            assert_eq!(result.unwrap().authorization_change(), Some(&change));
            assert_eq!(policy.calls().last().unwrap().0.groups(), ["east"]);
            authorize_change(
                true,
                change.clone(),
                &current,
                &policy,
                &QueryCancellationSource::new().view(),
            )
            .await
            .unwrap();
            assert_eq!(policy.calls().last().unwrap().0.groups(), ["west"]);
        }
    }
}
