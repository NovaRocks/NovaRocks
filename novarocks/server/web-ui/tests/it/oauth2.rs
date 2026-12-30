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

//! Browser requests against the real UI and callback routers, with a loopback IdP.
use crate::support::*;
use axum::{
    Json, Router,
    http::{Method, StatusCode, header},
    routing::{get, post, put},
};
use novarocks_access_control_testkit::TestPolicy;
use novarocks_http_access::AccessLevel;
use novarocks_http_security::{PreparedAuthentication, config::*};
use novarocks_secret::SecretValue;
use novarocks_web_ui::PreparedWebUi;
use serde_json::json;
use std::{
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};
use tokio::net::TcpListener;

const TLS: (&str, &str) = ("x-forwarded-proto", "https");
const INFO: &str = "/ui/auth/info";
const KILL: &str = "/ui/api/stop?mode=one%20query&confirm=true";

async fn ui(issuer: &str, refresh: bool, calls: Arc<AtomicUsize>) -> Ui {
    let mut config = authentication();
    config.oauth2 = Some(OAuth2Settings {
        issuer: issuer.into(),
        client_id: "fe".into(),
        refresh: refresh.then(|| RefreshTokens {
            key: None,
            timeout: Duration::from_secs(3600),
            issuer: "fe".into(),
            audience: "fe".into(),
        }),
        state_key: None,
        challenge_timeout: Duration::from_secs(900),
        domain_hint: None,
        client_secret: SecretValue::new("synthetic"),
        discovery: None,
        auth_url: Some(format!("{issuer}/authorize").parse().unwrap()),
        token_url: Some(format!("{issuer}/token").parse().unwrap()),
        jwks_url: Some(format!("{issuer}/keys").parse().unwrap()),
        userinfo_url: Some(format!("{issuer}/info").parse().unwrap()),
        end_session_url: refresh.then(|| format!("{issuer}/end?client=fe").parse().unwrap()),
        access_token_issuer: None,
        scopes: vec!["email".into()],
        principal_field: "email".into(),
        additional_audiences: vec![],
        jwt_type: None,
        max_clock_skew: Duration::ZERO,
        mapping: Mapping::Pattern("^([^@]+)@example[.]com$".into()),
    });
    let policy = Arc::new(TestPolicy::default());
    let prepared = PreparedAuthentication::prepare(config)
        .unwrap()
        .with_access_control(policy.clone());
    prepared.initialize("version").await.unwrap();
    Ui::assemble(
        prepared,
        PreparedWebUi::oauth2(assets()),
        None,
        |access| {
            access.route(
                Router::new(),
                "/stop",
                AccessLevel::WebUi,
                put(move |body: String| async move {
                    assert_eq!(body, "original request");
                    calls.fetch_add(1, Ordering::SeqCst);
                    StatusCode::ACCEPTED
                }),
            )
        },
        policy,
    )
}

async fn login(ui: &Ui) -> String {
    let start = ui.get("/ui/", &[TLS]).await;
    assert_eq!(start.status, StatusCode::SEE_OTHER);
    let state = start
        .header(header::LOCATION)
        .unwrap()
        .split("state=")
        .nth(1)
        .unwrap()
        .split('&')
        .next()
        .unwrap();
    let callback = format!("/oauth2/callback?code=granted&state={state}");
    let result = ui.get(&callback, &[TLS]).await;
    assert_eq!(result.status, StatusCode::SEE_OTHER);
    assert_eq!(
        result.header(header::LOCATION),
        Some("https://node.test:8080/ui/")
    );
    let cookies = result.cookies();
    assert!(cookies.starts_with("__Secure-Trino-OAuth2-Token="));
    assert!(!cookies.contains("ID-Token"));
    cookies
}

#[tokio::test]
async fn ui_only_login_protects_both_logout_routes_and_does_not_install_polling() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let issuer = format!("http://{}", listener.local_addr().unwrap());
    let ui = ui(&issuer, false, Arc::default()).await;
    let server = Router::new()
        .route("/token", post(|| async { Json(json!({"token_type":"Bearer","access_token":"opaque","expires_in":300,"id_token":"unused"})) }))
        .route("/info", get(|| async { Json(json!({"sub":"fixture","email":"alice@example.com"})) }));
    let exercise = async {
        for path in ["/oauth2/token/test", "/oauth2/token/initiate/test"] {
            assert_eq!(ui.get(path, &[TLS]).await.body, "sql");
        }
        for path in [INFO, "/ui/", "/ui/logout", "/ui/auth/logout"] {
            assert_eq!(
                ui.get(path, &[]).await.header(header::LOCATION),
                Some("http://node.test:8080/ui/static/disabled.html")
            );
            assert_eq!(ui.get(path, &[TLS]).await.status, StatusCode::SEE_OTHER);
        }
        let cookies = login(&ui).await;
        let headers = [TLS, ("cookie", cookies.as_str()), ("x-trino-user", "bob")];
        assert_eq!(
            ui.get(INFO, &headers).await.json(),
            json!({"authType":"oauth2","passwordAllowed":false,"authenticated":true,"username":"alice"})
        );
        assert_eq!(ui.get("/ui/", &headers).await.body, INDEX);
        assert_eq!(
            ui.get("/ui/logout/logout.html", &[]).await.status,
            StatusCode::OK
        );
        for path in ["/ui/logout", "/ui/auth/logout"] {
            let response = ui.get(path, &headers).await;
            assert_eq!(response.status, StatusCode::SEE_OTHER);
            assert_eq!(
                response.header(header::LOCATION),
                Some("https://node.test:8080/ui/logout/logout.html")
            );
            assert_eq!(
                response.headers.get_all(header::SET_COOKIE).iter().count(),
                if path == "/ui/logout" { 2 } else { 3 }
            );
        }
    };
    tokio::select! {
        _=async {axum::serve(listener,server).await.unwrap()}=>panic!("issuer stopped"),
        ()=exercise=>{}
    }
    ui.stop().await;
}

#[tokio::test]
async fn refresh_replays_the_exact_put_before_dispatch_and_does_not_refresh_invalid_principals() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let issuer = format!("http://{}", listener.local_addr().unwrap());
    let calls = Arc::new(AtomicUsize::new(0));
    let ui = ui(&issuer, true, calls.clone()).await;
    let grants = Arc::new(AtomicUsize::new(0));
    let issues = grants.clone();
    let state = Arc::new(AtomicUsize::new(0));
    let mode = state.clone();
    let server = Router::new()
        .route("/token", post(move |form:String| async move {
            let refresh = issues.fetch_add(1,Ordering::SeqCst)>0;
            assert_eq!(form.contains("refresh_token=renew"),refresh);
            Json(json!({"token_type":"Bearer","access_token":"opaque","refresh_token":"renew","expires_in":300}))
        }))
        .route("/info",get(move || async move {
            match mode.load(Ordering::SeqCst) {
                1 => (StatusCode::OK,Json(json!({"sub":"fixture"}))),
                2 => (StatusCode::OK,Json(json!({"sub":"fixture","email":"alice@elsewhere"}))),
                3 if mode.compare_exchange(3,0,Ordering::SeqCst,Ordering::SeqCst).is_ok() => (StatusCode::UNAUTHORIZED,Json(json!({}))),
                _ => (StatusCode::OK,Json(json!({"sub":"fixture","email":"alice@example.com"}))),
            }
        }));
    let exercise = async {
        let missing = ui.send(Method::PUT, KILL, &[TLS], "body").await;
        assert_eq!(
            missing.header(header::WWW_AUTHENTICATE),
            Some("Trino-Form-Login")
        );
        let cookies = login(&ui).await;
        let headers = [TLS, ("cookie", cookies.as_str())];
        for invalid in [1, 2] {
            state.store(invalid, Ordering::SeqCst);
            let rejection = ui.get(INFO, &headers).await;
            assert_eq!(rejection.status, StatusCode::UNAUTHORIZED);
            assert!(rejection.header(header::LOCATION).is_none());
            assert!(rejection.cookies().is_empty());
        }
        assert_eq!(grants.load(Ordering::SeqCst), 1);
        state.store(3, Ordering::SeqCst);
        let response = ui
            .send(Method::PUT, KILL, &headers, "original request")
            .await;
        assert_eq!(response.status, StatusCode::TEMPORARY_REDIRECT);
        assert_eq!(
            response.header(header::LOCATION),
            Some(format!("https://node.test:8080{KILL}").as_str())
        );
        assert_eq!(calls.load(Ordering::SeqCst), 0);
        let renewed = response.cookies();
        let headers = [TLS, ("cookie", renewed.as_str())];
        assert_eq!(
            ui.send(Method::PUT, KILL, &headers, "original request")
                .await
                .status,
            StatusCode::ACCEPTED
        );
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        assert_eq!(grants.load(Ordering::SeqCst), 2);
        let logout = ui.get("/ui/logout", &headers).await;
        assert_eq!(logout.header(header::LOCATION),Some(format!("{issuer}/end?client=fe&post_logout_redirect_uri=https%3A%2F%2Fnode.test%3A8080%2Fui%2Flogout%2Flogout.html").as_str()));
    };
    tokio::select! {
        _=async {axum::serve(listener,server).await.unwrap()}=>panic!("issuer stopped"),
        ()=exercise=>{}
    }
    ui.stop().await;
}
