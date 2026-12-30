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
use AuthorizationChange::{Reset, Set};
use novarocks_access_control::AccessError;
use novarocks_access_control_testkit::{Call, TestPolicy};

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
