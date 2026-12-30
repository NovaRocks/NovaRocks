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
use axum::http::{Method, StatusCode, header};
use novarocks_http_security::config::*;
use novarocks_web_ui::{FormKind, PreparedWebUi};
use serde_json::json;
use std::time::Duration;

const HTTPS: (&str, &str) = ("x-forwarded-proto", "https");
// Trino 484 TestPasswordStore vector for "password".
const HASH: &str = "1000:5b4240333032306164:f38d165fce8ce42f59d366139ef5d9e1ca1247f0e06e503ee1a611dd9ec40876bb5edb8409f5abe5504aab6628e70cfb3d3a18e99d70357d295002c3d0a308a0";

fn drop_domain() -> Mapping {
    Mapping::Pattern("(.*)@corp".into())
}

#[tokio::test]
async fn an_insecure_form_accepts_only_a_name_and_maps_it_once() {
    let mut config = authentication();
    config.insecure_mapping = drop_domain();
    let ui = Ui::new(config, form(FormKind::Insecure, "key"));
    assert_eq!(
        ui.get("/ui/auth/info", &[HTTPS]).await.json(),
        json!({"authType": "form", "passwordAllowed": false, "authenticated": false})
    );
    for body in [
        json!({"username": "alice@corp", "password": "secret"}),
        json!({"username": "alice"}),
        json!({"username": ""}),
        json!({"username": "  @corp"}),
        json!({}),
    ] {
        let refused = ui.login(&[HTTPS], body.clone()).await;
        assert_eq!(refused.status, StatusCode::FORBIDDEN, "{body}");
        assert!(refused.headers.get(header::SET_COOKIE).is_none());
        assert!(refused.headers.get(header::WWW_AUTHENTICATE).is_none());
    }
    for (connection, secure) in [(&[][..], false), (&[HTTPS][..], true)] {
        let accepted = ui
            .login(
                connection,
                json!({"username": "alice@corp", "password": ""}),
            )
            .await;
        assert_eq!(accepted.status, StatusCode::NO_CONTENT);
        assert_eq!(
            accepted
                .header(header::SET_COOKIE)
                .unwrap()
                .contains("Secure"),
            secure
        );
        let cookies = accepted.cookies();
        assert_eq!(
            ui.get("/ui/auth/info", &[("cookie", &cookies)])
                .await
                .json(),
            json!({
                "authType": "form", "passwordAllowed": false,
                "authenticated": true, "username": "alice",
            })
        );
        let left = ui.get("/ui/auth/logout", &[("cookie", &cookies)]).await;
        assert_eq!(left.status, StatusCode::NO_CONTENT);
        assert!(
            left.header(header::SET_COOKIE)
                .unwrap()
                .contains("Max-Age=0")
        );
    }
    ui.stop().await;
}

#[tokio::test]
async fn login_decodes_only_the_json_form() {
    let ui = Ui::new(authentication(), form(FormKind::Insecure, "key"));
    let body = r#"{"username":"alice"}"#;
    for (media, status) in [
        ("application/json", StatusCode::NO_CONTENT),
        ("Application/JSON; charset=utf-8", StatusCode::NO_CONTENT),
        (
            "application/vnd.nova+json",
            StatusCode::UNSUPPORTED_MEDIA_TYPE,
        ),
        ("text/plain", StatusCode::UNSUPPORTED_MEDIA_TYPE),
        (
            "application/x-www-form-urlencoded",
            StatusCode::UNSUPPORTED_MEDIA_TYPE,
        ),
    ] {
        let answer = ui
            .send(
                Method::POST,
                "/ui/auth/login",
                &[("content-type", media)],
                body,
            )
            .await;
        assert_eq!(answer.status, status, "{media}");
    }
    let broken = ui
        .send(
            Method::POST,
            "/ui/auth/login",
            &[("content-type", "application/json")],
            r#"{"username":"alice","password":["hunter2"]}"#,
        )
        .await;
    assert_eq!(broken.status, StatusCode::BAD_REQUEST);
    assert!(broken.body.is_empty());
    ui.stop().await;
}

#[tokio::test]
async fn a_password_form_checks_passwords_on_https_and_only_names_on_http() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("passwords");
    std::fs::write(&path, format!("alice@corp:{HASH}")).unwrap();
    let mut config = authentication();
    config.password_mapping = drop_domain();
    config.passwords.push(
        PasswordFile {
            path: path.clone(),
            refresh: Duration::from_millis(1),
            cache_size: 0,
        }
        .into(),
    );
    // SQL keeps INSECURE as its only method.
    let ui = Ui::new(config, form(FormKind::Password, "key"));
    let user = async |answer: Answer| {
        assert_eq!(answer.status, StatusCode::NO_CONTENT);
        let info = ui
            .get("/ui/auth/info", &[("cookie", &answer.cookies())])
            .await
            .json();
        info["username"].as_str().unwrap().to_owned()
    };
    for (connection, allowed) in [(&[][..], false), (&[HTTPS][..], true)] {
        let info = ui.get("/ui/auth/info", connection).await.json();
        assert_eq!(info["passwordAllowed"], allowed);
    }
    let right = json!({"username": "alice@corp", "password": "password"});
    assert_eq!(user(ui.login(&[HTTPS], right.clone()).await).await, "alice");
    for body in [
        json!({"username": "alice@corp", "password": "wrong"}),
        json!({"username": "alice@corp"}),
        json!({"password": "password"}),
    ] {
        let refused = ui.login(&[HTTPS], body).await;
        assert_eq!(refused.status, StatusCode::FORBIDDEN);
    }
    let named = ui.login(&[], json!({"username": "alice@corp"})).await;
    assert_eq!(user(named).await, "alice@corp");
    assert_eq!(
        ui.login(&[], right.clone()).await.status,
        StatusCode::FORBIDDEN
    );
    std::fs::write(&path, "broken").unwrap();
    tokio::time::sleep(Duration::from_millis(2)).await;
    assert_eq!(
        ui.login(&[HTTPS], right).await.status,
        StatusCode::SERVICE_UNAVAILABLE
    );
    ui.stop().await;
}

#[tokio::test]
async fn an_unreachable_directory_refuses_the_login() {
    let closed = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = closed.local_addr().unwrap();
    drop(closed);
    let mut config = authentication();
    config
        .passwords
        .push(PasswordConfig::Ldap(Box::new(LdapConfig {
            connection: LdapConnection {
                url: format!("ldap://{address}"),
                force_tls: false,
                tls: None,
                ignore_referrals: true,
                connect_timeout: Duration::from_secs(2),
                read_timeout: Duration::from_secs(2),
            },
            bind: LdapBind::Direct {
                patterns: vec!["uid=${USER}".into()],
                group: None,
            },
            cache_ttl: Duration::from_secs(60),
        })));
    let ui = Ui::new(config, form(FormKind::Password, "key"));
    let refused = ui
        .login(&[HTTPS], json!({"username": "alice", "password": "pw"}))
        .await;
    assert_eq!(refused.status, StatusCode::FORBIDDEN);
    ui.stop().await;
}

#[tokio::test]
async fn a_fixed_user_needs_no_login_and_offers_none() {
    let fixed = PreparedWebUi::fixed(assets(), "viewer".into()).unwrap();
    let mut config = authentication();
    config.allow_insecure_http = false;
    let ui = Ui::new(config, fixed);
    assert_eq!(ui.get("/ui/", &[]).await.body, INDEX);
    assert_eq!(
        ui.get("/ui/auth/info", &[]).await.json(),
        json!({
            "authType": "fixed", "passwordAllowed": false,
            "authenticated": true, "username": "viewer",
        })
    );
    let login = ui.login(&[HTTPS], json!({"username": "alice"})).await;
    assert_eq!(login.status, StatusCode::NOT_FOUND);
    let logout = ui.get("/ui/auth/logout", &[]).await;
    assert_eq!(logout.status, StatusCode::NOT_FOUND);
    ui.stop().await;
    assert!(PreparedWebUi::fixed(assets(), " ".into()).is_err());
}

#[tokio::test]
async fn a_shared_secret_carries_sessions_to_the_next_process() {
    let first = Ui::new(authentication(), form(FormKind::Insecure, "key"));
    let cookies = first
        .login(&[], json!({"username": "alice"}))
        .await
        .cookies();
    first.stop().await;
    for (secret, authenticated) in [("key", true), ("rotated", false)] {
        let next = Ui::new(authentication(), form(FormKind::Insecure, secret));
        let info = next.get("/ui/auth/info", &[("cookie", &cookies)]).await;
        assert_eq!(info.json()["authenticated"], authenticated);
        next.stop().await;
    }
}
