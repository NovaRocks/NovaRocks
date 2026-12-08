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
use axum::{
    Extension,
    body::{Body, to_bytes},
    http::{Method, Request},
    routing::{get, post, put},
};
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};
use tower::ServiceExt;

fn request(method: Method, path: &str, headers: &[(&str, &str)]) -> Request<Body> {
    let mut request = Request::builder().method(method).uri(path);
    for (name, value) in headers {
        request = request.header(*name, *value);
    }
    request.body(Body::empty()).unwrap()
}

async fn ask(router: &Router, method: Method, path: &str, headers: &[(&str, &str)]) -> Response {
    router
        .clone()
        .oneshot(request(method, path, headers))
        .await
        .unwrap()
}

fn app(access: HttpAccess, calls: Arc<AtomicUsize>) -> Router {
    let router = access.route(
        Router::new(),
        "/info",
        AccessLevel::Public,
        get(|| async { "info" }),
    );
    let router =
        access.route(
            router,
            "/metrics",
            AccessLevel::ManagementRead,
            get(
                |Extension(user): Extension<ManagementIdentity>| async move {
                    user.username().to_owned()
                },
            ),
        );
    let router = access.route(
        router,
        "/statement",
        AccessLevel::AuthenticatedUser,
        post(|| async { StatusCode::OK }),
    );
    let router = access.route(
        router,
        "/write",
        AccessLevel::ManagementWrite,
        put(|| async { StatusCode::OK }),
    );
    let router = access.internal_route(
        router,
        "/diagnostics",
        post(move |_: String| {
            let calls = Arc::clone(&calls);
            async move {
                calls.fetch_add(1, Ordering::Relaxed);
                StatusCode::NO_CONTENT
            }
        }),
        |headers| {
            headers
                .get(header::AUTHORIZATION)
                .is_some_and(|value| value == "Bearer test-action")
        },
    );
    access.finish(router)
}

#[tokio::test]
async fn primary_access_is_independent_of_loopback_and_checks_implicit_head() {
    let access = HttpAccess::primary(HttpRole::Coordinator, ForwardedPolicy::Reject, true);
    let calls = Arc::new(AtomicUsize::new(0));
    let router = app(access, Arc::clone(&calls));
    for method in [Method::GET, Method::HEAD] {
        let info = ask(&router, method.clone(), "/info", &[("host", "node.test")]).await;
        assert_eq!(info.status(), StatusCode::OK);
        assert_eq!(
            ask(&router, method.clone(), "/metrics", &[]).await.status(),
            StatusCode::UNAUTHORIZED
        );
        let metrics = ask(
            &router,
            method.clone(),
            "/metrics",
            &[("x-trino-user", "mira")],
        )
        .await;
        assert_eq!(metrics.status(), StatusCode::OK);
        let body = to_bytes(metrics.into_body(), 1024).await.unwrap();
        assert_eq!(
            body.as_ref(),
            if method == Method::HEAD {
                b"" as &[u8]
            } else {
                b"mira"
            }
        );
    }
    assert_eq!(
        ask(
            &router,
            Method::POST,
            "/statement",
            &[("host", "localhost")]
        )
        .await
        .status(),
        StatusCode::FORBIDDEN
    );
    for (method, path, expected) in [
        (Method::GET, "/statement", StatusCode::METHOD_NOT_ALLOWED),
        (Method::POST, "/metrics", StatusCode::METHOD_NOT_ALLOWED),
        (Method::GET, "/unknown", StatusCode::NOT_FOUND),
        (Method::PUT, "/write", StatusCode::NOT_FOUND),
        (Method::POST, "/diagnostics", StatusCode::NOT_FOUND),
    ] {
        assert_eq!(
            ask(
                &router,
                method,
                path,
                &[("authorization", "Bearer test-action")]
            )
            .await
            .status(),
            expected
        );
    }
    assert_eq!(calls.load(Ordering::Relaxed), 0);
}

#[tokio::test]
async fn disabled_backend_self_report_is_forbidden_for_declared_reads() {
    let access = HttpAccess::primary(HttpRole::Worker, ForwardedPolicy::Reject, false);
    let router = app(access, Default::default());
    for method in [Method::GET, Method::HEAD] {
        assert_eq!(
            ask(&router, method, "/metrics", &[("x-trino-user", "mira")])
                .await
                .status(),
            StatusCode::FORBIDDEN
        );
    }
    assert_eq!(
        ask(&router, Method::POST, "/statement", &[]).await.status(),
        StatusCode::NOT_FOUND
    );
}

#[tokio::test]
async fn local_host_precedes_forwarding_identity_and_internal_handlers() {
    let access = HttpAccess::local_client(ForwardedPolicy::Reject);
    let calls = Arc::new(AtomicUsize::new(0));
    let router = app(access, Arc::clone(&calls));
    let rejected = ask(
        &router,
        Method::GET,
        "/metrics",
        &[
            ("host", "not.local"),
            ("x-forwarded-host", "localhost"),
            ("x-trino-user", "mira"),
        ],
    )
    .await;
    assert_eq!(rejected.status(), StatusCode::FORBIDDEN);
    let rejected = ask(
        &router,
        Method::GET,
        "/info",
        &[("host", "localhost"), ("host", "localhost")],
    )
    .await;
    assert_eq!(rejected.status(), StatusCode::FORBIDDEN);
    let rejected = ask(
        &router,
        Method::GET,
        "/metrics",
        &[("host", "localhost"), ("X-Forwarded-Experimental", "1")],
    )
    .await;
    assert_eq!(rejected.status(), StatusCode::NOT_ACCEPTABLE);
    assert_eq!(
        ask(&router, Method::GET, "/metrics", &[("host", "localhost")])
            .await
            .status(),
        StatusCode::UNAUTHORIZED
    );
    let denied = ask(
        &router,
        Method::POST,
        "/diagnostics",
        &[("host", "localhost"), ("x-trino-user", "mira")],
    )
    .await;
    assert_eq!(denied.status(), StatusCode::UNAUTHORIZED);
    assert_eq!(calls.load(Ordering::Relaxed), 0);
    let diagnostic = ask(
        &router,
        Method::POST,
        "/diagnostics",
        &[
            ("host", "localhost"),
            ("authorization", "Bearer test-action"),
        ],
    )
    .await;
    assert_eq!(diagnostic.status(), StatusCode::NO_CONTENT);
    assert_eq!(calls.load(Ordering::Relaxed), 1);
}

#[tokio::test]
async fn ignoring_forwarding_never_changes_the_validated_local_authority() {
    let access = HttpAccess::local_client(ForwardedPolicy::Ignore);
    let router = access.finish(access.route(
        Router::new(),
        "/authority",
        AccessLevel::Public,
        get(|Extension(base): Extension<LocalBaseUri>| async move { base.into_string() }),
    ));
    let response = ask(
        &router,
        Method::GET,
        "/authority",
        &[
            ("host", "localhost:0012345"),
            ("x-forwarded-host", "example.test"),
            ("x-forwarded-proto", "https"),
            ("forwarded", "host=example.test;proto=https"),
        ],
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(
        to_bytes(response.into_body(), 1024).await.unwrap().as_ref(),
        b"http://localhost:12345"
    );
}

#[test]
fn management_identity_prefers_basic_then_original_and_disallows_impersonation() {
    for (input, expected) in [
        (vec![("authorization", "bAsIc bWlyYTo=")], Some("mira")),
        (vec![("authorization", "Basic bWlyYTo")], Some("mira")),
        (vec![("authorization", "Basic bWlyYQ==")], Some("mira")),
        (vec![("authorization", "Basic 6To=")], Some("é")),
        (vec![("x-trino-original-user", "mira")], Some("mira")),
        (vec![("x-trino-user", "mira")], Some("mira")),
        (
            vec![("x-trino-original-user", ""), ("x-trino-user", "mira")],
            Some("mira"),
        ),
        (
            vec![("x-trino-original-user", "mira"), ("x-trino-user", "mira")],
            Some("mira"),
        ),
        (vec![], None),
        (vec![("x-trino-user", " ")], None),
        (vec![("authorization", "Basic Og==")], None),
        (vec![("authorization", "Basic bWlyYTpwdw==")], None),
        (
            vec![("authorization", "Bearer token"), ("x-trino-user", "mira")],
            None,
        ),
        (
            vec![
                ("authorization", "Basic bWlyYTo="),
                ("x-trino-original-user", "other"),
            ],
            None,
        ),
        (
            vec![("x-trino-original-user", "mira"), ("x-trino-user", "other")],
            None,
        ),
        (
            vec![("x-trino-user", "mira"), ("x-trino-user", "mira")],
            None,
        ),
    ] {
        let request = request(Method::GET, "/metrics", &input);
        let identity = ManagementIdentity::from_headers(request.headers());
        let username = identity.as_ref().map(ManagementIdentity::username);
        assert_eq!(username, expected);
    }
}
