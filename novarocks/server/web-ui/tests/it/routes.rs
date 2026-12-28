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
    Router,
    http::{Method, StatusCode, header},
    routing::get,
};
use novarocks_http_access::AccessLevel;
use novarocks_web_ui::FormKind;

const HTTPS: (&str, &str) = ("x-forwarded-proto", "https");

#[tokio::test]
async fn the_page_and_its_files_keep_their_bytes_types_and_cache_rules() {
    let ui = Ui::new(authentication(), form(FormKind::Insecure, "key"));
    for path in ["/", "/ui"] {
        let moved = ui.get(path, &[]).await;
        assert_eq!(moved.status, StatusCode::SEE_OTHER);
        assert_eq!(
            moved.header(header::LOCATION),
            Some("http://node.test:8080/ui/")
        );
        let proxied = ui
            .get(
                path,
                &[
                    HTTPS,
                    ("x-forwarded-host", "sql.test"),
                    ("x-forwarded-prefix", "/nova"),
                ],
            )
            .await;
        assert_eq!(
            proxied.header(header::LOCATION),
            Some("https://sql.test/nova/ui/")
        );
    }
    for (path, body, media, cache) in [
        ("/ui/", INDEX, "text/html", Some("no-cache")),
        ("/ui/?next=1", INDEX, "text/html", Some("no-cache")),
        ("/ui/assets/app%20one.js", SCRIPT, "text/javascript", None),
        ("/ui/static/disabled.html", DISABLED, "text/html", None),
    ] {
        let full = ui.get(path, &[]).await;
        assert_eq!(full.status, StatusCode::OK, "{path}");
        assert_eq!(full.body, body, "{path}");
        let head = ui.send(Method::HEAD, path, &[], "").await;
        assert_eq!(head.status, StatusCode::OK);
        assert!(head.body.is_empty());
        for answer in [&full, &head] {
            assert_eq!(answer.header(header::CONTENT_TYPE), Some(media));
            assert_eq!(answer.header(header::CACHE_CONTROL), cache, "{path}");
            assert_eq!(
                answer.header(header::CONTENT_LENGTH),
                Some(body.len().to_string().as_str())
            );
        }
    }
    for path in [
        "/ui/assets/missing.js",
        "/ui/assets/../index.html",
        "/ui/assets/%2e%2e/index.html",
        "/ui/static/app%20one.js",
    ] {
        assert_eq!(ui.get(path, &[]).await.status, StatusCode::NOT_FOUND);
    }
    ui.stop().await;
}

#[tokio::test]
async fn the_page_needs_a_connection_that_can_sign_in_or_a_session() {
    let mut config = authentication();
    config.allow_insecure_http = false;
    let ui = Ui::new(config, form(FormKind::Insecure, "key"));
    let closed = ui.get("/ui/", &[]).await;
    assert_eq!(closed.status, StatusCode::SEE_OTHER);
    assert_eq!(
        closed.header(header::LOCATION),
        Some("http://node.test:8080/ui/static/disabled.html")
    );
    assert_eq!(ui.get("/ui/static/disabled.html", &[]).await.body, DISABLED);
    let refused = ui
        .login(&[], serde_json::json!({"username": "alice"}))
        .await;
    assert_eq!(refused.status, StatusCode::FORBIDDEN);

    assert_eq!(ui.get("/ui/", &[HTTPS]).await.body, INDEX);
    let session = ui
        .login(&[HTTPS], serde_json::json!({"username": "alice"}))
        .await
        .cookies();
    assert_eq!(ui.get("/ui/", &[("cookie", &session)]).await.body, INDEX);
    ui.stop().await;
}

#[tokio::test]
async fn login_and_business_groups_answer_their_own_errors_without_caching() {
    let ui = Ui::with(
        authentication(),
        form(FormKind::Insecure, "key"),
        None,
        |access| {
            access.route(
                Router::new(),
                "/cluster",
                AccessLevel::WebUi,
                get(|| async { "cluster" }),
            )
        },
    );
    for (method, path, status) in [
        (Method::GET, "/ui/auth/info", StatusCode::OK),
        (Method::GET, "/ui/auth/logout", StatusCode::NO_CONTENT),
        (Method::GET, "/ui/auth/unknown", StatusCode::NOT_FOUND),
        (
            Method::GET,
            "/ui/auth/login",
            StatusCode::METHOD_NOT_ALLOWED,
        ),
        (
            Method::POST,
            "/ui/auth/login",
            StatusCode::UNSUPPORTED_MEDIA_TYPE,
        ),
        (Method::GET, "/ui/api/cluster", StatusCode::UNAUTHORIZED),
        (Method::GET, "/ui/api/unknown", StatusCode::NOT_FOUND),
        (
            Method::POST,
            "/ui/api/cluster",
            StatusCode::METHOD_NOT_ALLOWED,
        ),
    ] {
        let answer = ui.send(method.clone(), path, &[], "").await;
        assert_eq!(answer.status, status, "{method} {path}");
        assert_eq!(
            answer.header(header::CACHE_CONTROL),
            Some("no-store"),
            "{method} {path}"
        );
    }
    let sql = ui.get("/v1/statement/unknown", &[]).await;
    assert_eq!(sql.body, "sql");
    assert_eq!(sql.header(header::CACHE_CONTROL), None);
    ui.stop().await;

    let empty = Ui::new(authentication(), form(FormKind::Insecure, "key"));
    let absent = empty.get("/ui/api/cluster", &[]).await;
    assert_eq!(absent.status, StatusCode::NOT_FOUND);
    assert_eq!(empty.get("/v1/status", &[]).await.body, "sql");
    empty.stop().await;
}
