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

use crate::support::*;
use axum::{
    Extension, Router,
    http::{StatusCode, header},
    routing::get,
};
use novarocks_access_control::{
    AccessError, AccessResult, AccessSubject, SystemAction, UserGroups,
};
use novarocks_access_control_testkit::Call;
use novarocks_http_access::{AccessLevel, HttpAccess, WebUiViewer};
use novarocks_web_ui::{FormKind, QueryAccess};
use serde_json::json;
use std::sync::{Arc, Mutex};

/// Current groups by user. An absent directory cannot answer.
#[derive(Default)]
struct Groups(Mutex<Option<Vec<String>>>);

#[async_trait::async_trait]
impl UserGroups for Groups {
    async fn subject(&self, user: &str) -> AccessResult<AccessSubject> {
        let groups = self.0.lock().unwrap().clone();
        let groups = groups.ok_or_else(|| AccessError::SourceUnavailable("groups".into()))?;
        AccessSubject::new(user, groups).map_err(|e| AccessError::Denied(e.into()))
    }
}

fn business(access: HttpAccess) -> Router {
    let router = access.route(
        Router::new(),
        "/summary",
        AccessLevel::WebUi,
        get(|Extension(viewer): Extension<WebUiViewer>| async move { viewer.user }),
    );
    access.route(
        router,
        "/queries",
        AccessLevel::WebUi,
        get(|QueryAccess(access): QueryAccess| async move {
            format!("{} {:?}", access.subject.user(), access.subject.groups())
        }),
    )
}

async fn session(ui: &Ui, user: &str) -> String {
    ui.login(&[], json!({"username": user})).await.cookies()
}

fn set_user(name: &str) -> Call {
    Call::System(SystemAction::SetUser {
        principal: name.into(),
        user: name.into(),
    })
}

#[tokio::test]
async fn query_handlers_receive_one_current_same_name_decision() {
    let groups = Arc::new(Groups::default());
    let ui = Ui::with(
        authentication(),
        form(FormKind::Insecure, "key"),
        Some(groups.clone()),
        business,
    );
    let alice = session(&ui, "alice").await;
    let cookie = [("cookie", alice.as_str())];
    for path in ["/ui/api/summary", "/ui/api/queries"] {
        let denied = ui.get(path, &[("cookie", "Trino-UI-Token=forged")]).await;
        assert_eq!(denied.status, StatusCode::UNAUTHORIZED);
        assert_eq!(
            denied.header(header::WWW_AUTHENTICATE),
            Some("Trino-Form-Login")
        );
    }
    // A summary neither reads groups nor asks the policy.
    assert_eq!(ui.get("/ui/api/summary", &cookie).await.body, "alice");
    let unavailable = ui.get("/ui/api/queries", &cookie).await;
    assert_eq!(unavailable.status, StatusCode::SERVICE_UNAVAILABLE);
    assert!(ui.policy.calls().is_empty());

    for group in ["staff", "guests"] {
        *groups.0.lock().unwrap() = Some(vec![group.into()]);
        let admitted = ui.get("/ui/api/queries", &cookie).await;
        assert_eq!(admitted.body, format!("alice [{group:?}]"));
    }
    let calls = ui.policy.calls();
    assert_eq!(calls.len(), 2);
    assert!(calls.iter().all(|(_, call)| *call == set_user("alice")));

    for (failure, status) in [
        (AccessError::Denied("no".into()), StatusCode::FORBIDDEN),
        (
            AccessError::SourceUnavailable("rules".into()),
            StatusCode::SERVICE_UNAVAILABLE,
        ),
    ] {
        ui.policy.decide(move |_, _| Err(failure.clone()));
        let refused = ui.get("/ui/api/queries", &cookie).await;
        assert_eq!(refused.status, status);
        assert_eq!(refused.header(header::CACHE_CONTROL), Some("no-store"));
        assert_eq!(ui.get("/ui/api/summary", &cookie).await.body, "alice");
    }
    ui.stop().await;
}

#[tokio::test]
async fn overlapping_viewers_keep_their_own_subjects() {
    let groups = Arc::new(Groups(Mutex::new(Some(vec![]))));
    let ui = Ui::with(
        authentication(),
        form(FormKind::Insecure, "key"),
        Some(groups),
        business,
    );
    let (alice, bob) = (session(&ui, "alice").await, session(&ui, "bob").await);
    let (entered, release) = ui.policy.suspend(set_user("alice"));
    let waiting = [("cookie", alice.as_str())];
    let (first, second) = tokio::join!(ui.get("/ui/api/queries", &waiting), async {
        entered.await.unwrap();
        let bob = ui.get("/ui/api/queries", &[("cookie", &bob)]).await;
        release.send(Ok(())).unwrap();
        bob
    });
    assert_eq!(first.body, "alice []");
    assert_eq!(second.body, "bob []");
    ui.stop().await;
}
