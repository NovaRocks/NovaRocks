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

fn signed_viewer() -> (
    novarocks_http_security::config::AuthenticationConfig,
    String,
    tempfile::TempDir,
) {
    use base64::{
        Engine,
        engine::general_purpose::{STANDARD, URL_SAFE_NO_PAD},
    };
    use novarocks_http_security::config::{JwtConfig, JwtKeySource, Mapping};
    use ring::hmac;
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("key");
    let bytes = [17; 32];
    std::fs::write(&path, STANDARD.encode(bytes)).unwrap();
    let mut config = authentication();
    config.jwt = Some(JwtConfig {
        key: JwtKeySource::Static(path),
        mapping: Mapping::Pattern("([^@]+)@example[.]com".into()),
        principal_field: "email".into(),
        required_issuer: Some("provider".into()),
        required_audience: Some("analytics".into()),
    });
    let input = format!(
        "{}.{}",
        URL_SAFE_NO_PAD.encode(br#"{"alg":"HS256"}"#),
        URL_SAFE_NO_PAD
            .encode(br#"{"email":"alice@example.com","iss":"provider","aud":"analytics"}"#)
    );
    let signature = hmac::sign(&hmac::Key::new(hmac::HMAC_SHA256, &bytes), input.as_bytes());
    let bearer = format!("Bearer {input}.{}", URL_SAFE_NO_PAD.encode(signature));
    (config, bearer, directory)
}

#[tokio::test]
async fn secure_jwt_requests_ignore_form_and_sql_identities_and_use_current_groups() {
    use axum::http::Method;
    let (config, bearer, _keys) = signed_viewer();
    let groups = Arc::new(Groups::default());
    let ui = Ui::with(
        config,
        form(FormKind::Jwt, "key"),
        Some(groups.clone()),
        business,
    );
    let bob = session(&ui, "bob").await;
    assert!(!bob.is_empty());
    let https = ("x-forwarded-proto", "https");
    let cookie = ("cookie", bob.as_str());
    let jwt = ("authorization", bearer.as_str());
    let headers = [
        https,
        cookie,
        jwt,
        ("x-trino-user", "bob"),
        ("x-trino-original-user", "bob"),
    ];
    let info = "/ui/auth/info";
    assert_eq!(ui.get(info, &[cookie, jwt]).await.json()["username"], "bob");
    for path in [
        "/ui/",
        info,
        "/ui/auth/logout",
        "/ui/api/summary",
        "/ui/api/queries",
    ] {
        for invalid in [
            vec![https, cookie],
            vec![https, ("authorization", "Bearer invalid")],
            vec![https, jwt, jwt],
            vec![https, ("x-trino-user", "bob")],
        ] {
            let response = ui.get(path, &invalid).await;
            assert_eq!(response.status, StatusCode::UNAUTHORIZED, "{path}");
            assert_eq!(
                response.header(header::WWW_AUTHENTICATE),
                Some(r#"Bearer realm="Trino", token_type="JWT""#)
            );
            assert_eq!(response.header(header::CACHE_CONTROL), Some("no-store"));
            assert!(response.cookies().is_empty());
        }
    }
    let oversized = "x".repeat(3 * 1024 * 1024);
    for (input, expected) in [
        (&[https][..], StatusCode::UNAUTHORIZED),
        (&headers[..], StatusCode::FORBIDDEN),
    ] {
        let answer = ui
            .send(Method::POST, "/ui/auth/login", input, &oversized)
            .await;
        assert_eq!(answer.status, expected);
        assert!(answer.cookies().is_empty());
    }
    assert_eq!(ui.get("/ui/", &headers).await.body, INDEX);
    assert_eq!(
        ui.get(info, &headers).await.json(),
        json!({
            "authType":"form", "authenticated":true, "username":"alice", "passwordAllowed":false
        })
    );
    assert_eq!(ui.get("/ui/api/summary", &headers).await.body, "alice");
    assert_eq!(
        ui.get("/ui/api/queries", &headers).await.status,
        StatusCode::SERVICE_UNAVAILABLE
    );
    assert!(ui.policy.calls().is_empty());
    *groups.0.lock().unwrap() = Some(vec!["analysts".into()]);
    assert_eq!(
        ui.get("/ui/api/queries", &headers).await.body,
        r#"alice ["analysts"]"#
    );
    let calls = ui.policy.calls();
    assert_eq!(calls.len(), 1);
    assert_eq!(
        calls[0].1,
        Call::System(SystemAction::SetUser {
            principal: "alice@example.com".into(),
            user: "alice".into()
        })
    );
    ui.policy
        .decide(|_, _| Err(AccessError::Denied("policy".into())));
    assert_eq!(
        ui.get("/ui/api/queries", &headers).await.status,
        StatusCode::FORBIDDEN
    );
    assert_eq!(
        ui.get("/ui/api/summary", &headers).await.status,
        StatusCode::OK
    );
    let out = ui.get("/ui/auth/logout", &headers).await;
    assert_eq!(out.status, StatusCode::NO_CONTENT);
    assert!(
        out.header(header::SET_COOKIE)
            .unwrap()
            .contains("Max-Age=0")
    );
    assert_eq!(
        ui.get(info, &[https, jwt]).await.json()["username"],
        "alice"
    );
    ui.stop().await;
}

#[tokio::test]
async fn jwt_mode_preserves_public_routes_and_disabled_plaintext_login() {
    let (mut config, bearer, _keys) = signed_viewer();
    config.allow_insecure_http = false;
    let ui = Ui::with(config, form(FormKind::Jwt, "key"), None, business);
    let https = [("x-forwarded-proto", "https")];
    assert_eq!(ui.get("/", &https).await.status, StatusCode::SEE_OTHER);
    assert_eq!(
        ui.get("/ui/static/disabled.html", &https).await.body,
        DISABLED
    );
    assert_eq!(
        ui.get("/ui/api/unknown", &https).await.status,
        StatusCode::NOT_FOUND
    );
    assert_eq!(
        ui.get("/ui/auth/login", &https).await.status,
        StatusCode::METHOD_NOT_ALLOWED
    );
    let plain = [("authorization", bearer.as_str())];
    assert_eq!(
        ui.get("/ui/", &plain).await.header(header::LOCATION),
        Some("http://node.test:8080/ui/static/disabled.html")
    );
    assert_eq!(
        ui.get("/ui/api/summary", &plain)
            .await
            .header(header::WWW_AUTHENTICATE),
        Some("Trino-Form-Login")
    );
    assert_eq!(
        ui.login(&plain, json!({"username":"alice"})).await.status,
        StatusCode::FORBIDDEN
    );
    ui.stop().await;
}

#[tokio::test]
async fn unavailable_jwt_verification_does_not_start_a_form_session() {
    let ui = Ui::with(authentication(), form(FormKind::Jwt, "key"), None, business);
    let headers = [
        ("x-forwarded-proto", "https"),
        ("authorization", "Bearer token"),
    ];
    for response in [
        ui.get("/ui/", &headers).await,
        ui.get("/ui/auth/info", &headers).await,
        ui.get("/ui/auth/logout", &headers).await,
        ui.get("/ui/api/summary", &headers).await,
        ui.login(&headers, json!({"username":"alice"})).await,
    ] {
        assert_eq!(response.status, StatusCode::SERVICE_UNAVAILABLE);
        assert!(response.cookies().is_empty());
    }
    ui.stop().await;
}
