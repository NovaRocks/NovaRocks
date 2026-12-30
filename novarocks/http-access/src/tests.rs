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
    if !headers.iter().any(|(name, _)| *name == "host") {
        request = request.header("host", "node.test");
    }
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
    let router = access.route(
        router,
        "/metrics",
        AccessLevel::ManagementRead,
        get(|Extension(user): Extension<RequestIdentity>| async move { user.user }),
    );
    let router = access.route(
        router,
        "/statement",
        AccessLevel::Statement,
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
    struct TestAuth(bool);
    #[async_trait::async_trait]
    impl Authenticator for TestAuth {
        fn access_control(
            &self,
        ) -> std::sync::Arc<dyn novarocks_access_control::SystemAccessControl> {
            std::sync::Arc::new(novarocks_access_control_testkit::TestPolicy::default())
        }
        async fn authenticate(
            &self,
            headers: &HeaderMap,
            origin: &crate::PublicOrigin,
            _: IdentityUse,
        ) -> Result<RequestIdentity, AuthenticationError> {
            let secure = origin.secure;
            if !self.0 {
                return Err(AuthenticationError::Disabled);
            }
            let user = headers
                .get("x-trino-user")
                .ok_or(AuthenticationError::Unauthorized(Challenges::basic()))?
                .to_str()
                .unwrap()
                .to_string();
            Ok(RequestIdentity {
                principal: user.clone(),
                mapped_user: user.clone(),
                original_user: user.clone(),
                original_groups: Arc::default(),
                user,
                groups: vec![],
                method: crate::Method::Insecure,
                secure,
            })
        }
    }
    let auth: Arc<dyn Authenticator> = Arc::new(TestAuth(
        access.purpose == ListenerPurpose::Primary(HttpRole::Coordinator),
    ));
    access.finish(router).layer(Extension(auth))
}

#[tokio::test]
async fn primary_access_is_independent_of_loopback_and_checks_implicit_head() {
    let access = HttpAccess::primary(HttpRole::Coordinator, ForwardedPolicy::Reject);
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
        StatusCode::UNAUTHORIZED
    );
    for (method, path, expected) in [
        (Method::GET, "/statement", StatusCode::METHOD_NOT_ALLOWED),
        (Method::POST, "/metrics", StatusCode::METHOD_NOT_ALLOWED),
        (Method::GET, "/unknown", StatusCode::NOT_FOUND),
        (Method::PUT, "/write", StatusCode::UNAUTHORIZED),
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
    assert_eq!(
        ask(&router, Method::PUT, "/write", &[("x-trino-user", "mira")])
            .await
            .status(),
        StatusCode::OK
    );
    assert_eq!(calls.load(Ordering::Relaxed), 0);
}

#[tokio::test]
async fn disabled_backend_self_report_is_forbidden_for_declared_reads() {
    let access = HttpAccess::primary(HttpRole::Worker, ForwardedPolicy::Reject);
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
        ask(&router, Method::PUT, "/write", &[("x-trino-user", "mira")])
            .await
            .status(),
        StatusCode::FORBIDDEN
    );
    assert_eq!(
        ask(&router, Method::POST, "/statement", &[]).await.status(),
        StatusCode::NOT_FOUND
    );
}

#[tokio::test]
async fn diagnostics_require_private_transport_and_separate_authorization() {
    let calls = Arc::new(AtomicUsize::new(0));
    let router = app(HttpAccess::diagnostics(), calls.clone());
    assert_eq!(
        ask(&router, Method::POST, "/diagnostics", &[])
            .await
            .status(),
        StatusCode::UNAUTHORIZED
    );
    assert_eq!(
        ask(
            &router,
            Method::POST,
            "/diagnostics",
            &[("authorization", "Bearer test-action")]
        )
        .await
        .status(),
        StatusCode::NO_CONTENT
    );
    assert_eq!(calls.load(Ordering::Relaxed), 1);
    for (method, path) in [(Method::POST, "/statement"), (Method::PUT, "/write")] {
        assert_eq!(
            ask(&router, method, path, &[]).await.status(),
            StatusCode::NOT_FOUND
        );
    }
}

#[tokio::test]
async fn proxy_precedence_and_connection_security_are_independent() {
    let resolve = |mode| {
        let access = HttpAccess::primary(HttpRole::Coordinator, mode);
        access.finish(Router::new().route(
            "/",
            get(|Extension(origin): Extension<PublicOrigin>| async move {
                format!("{} {}", origin.secure, origin.base)
            }),
        ))
    };
    let headers = [
        ("x-forwarded-proto", "https, http"),
        ("x-forwarded-host", "first:444, second"),
        ("x-forwarded-host", "third"),
        ("x-forwarded-port", "888"),
        ("x-forwarded-prefix", "/lake/"),
    ];
    assert_eq!(
        ask(
            &resolve(ForwardedPolicy::Reject),
            Method::GET,
            "/",
            &headers
        )
        .await
        .status(),
        StatusCode::NOT_ACCEPTABLE
    );
    for (mode, expected) in [
        (ForwardedPolicy::Ignore, "false http://node.test"),
        (ForwardedPolicy::Accept, "true https://first:444/lake"),
    ] {
        let response = ask(&resolve(mode), Method::GET, "/", &headers).await;
        assert_eq!(
            to_bytes(response.into_body(), 1024).await.unwrap(),
            expected
        );
    }
    let mut headers = headers.to_vec();
    headers.push((
        "forwarded",
        r#"for=client;host="[::1]:80";proto=http, host=other"#,
    ));
    let tls = resolve(ForwardedPolicy::Accept).layer(Extension(ConnectionFacts {
        peer: "127.0.0.1:12".parse().unwrap(),
        tls: true,
    }));
    let response = ask(&tls, Method::GET, "/", &headers).await;
    assert_eq!(
        to_bytes(response.into_body(), 1024).await.unwrap(),
        "true http://[::1]/lake"
    );
    for pair in [
        ("x-forwarded-host", "x@h"),
        ("x-forwarded-prefix", "//other"),
        ("x-forwarded-host", "name:65536"),
        ("x-forwarded-proto", "ftp"),
        ("x-forwarded-prefix", "/a?b"),
    ] {
        assert_eq!(
            ask(&tls, Method::GET, "/", &[pair]).await.status(),
            StatusCode::BAD_REQUEST
        );
    }
}

#[tokio::test]
async fn the_client_address_follows_the_forwarding_policy() {
    let ask_from = async |mode, peer: &str, headers: &[(&'static str, &'static str)]| {
        let router = HttpAccess::primary(HttpRole::Coordinator, mode)
            .finish(Router::new().route(
                "/",
                get(|Extension(address): Extension<ClientAddress>| async move { address.0 }),
            ))
            .layer(Extension(ConnectionFacts {
                peer: peer.parse().unwrap(),
                tls: false,
            }));
        let response = ask(&router, Method::GET, "/", headers).await;
        assert_eq!(response.status(), StatusCode::OK, "{headers:?}");
        String::from_utf8(to_bytes(response.into_body(), 1024).await.unwrap().to_vec()).unwrap()
    };
    let peer = "192.0.2.9:4100";
    let forwarded = [("x-forwarded-for", "198.51.100.7, 10.0.0.1")];
    assert_eq!(
        ask_from(ForwardedPolicy::Reject, peer, &[]).await,
        "192.0.2.9"
    );
    assert_eq!(
        ask_from(
            ForwardedPolicy::Reject,
            peer,
            &[("forwarded", "for=198.51.100.7")]
        )
        .await,
        "192.0.2.9"
    );
    assert_eq!(
        ask_from(ForwardedPolicy::Ignore, peer, &forwarded).await,
        "192.0.2.9"
    );
    assert_eq!(
        ask_from(ForwardedPolicy::Ignore, "[::ffff:192.0.2.9]:4100", &[]).await,
        "192.0.2.9"
    );
    for (headers, expected) in [
        (&[][..], "192.0.2.9"),
        (&forwarded[..], "198.51.100.7"),
        (&[("x-forwarded-for", "[2001:db8::1]:443")], "2001:db8::1"),
        (&[("x-forwarded-for", "2001:db8::1")], "2001:db8::1"),
        (&[("x-forwarded-for", "unknown")], "192.0.2.9"),
        (
            &[
                ("x-forwarded-for", "198.51.100.7"),
                (
                    "forwarded",
                    r#"for=unknown, for=_gateway:80;proto=http, for="[2001:db8::2]:4711";by=x, for=203.0.113.5"#,
                ),
            ],
            "2001:db8::2",
        ),
        (
            &[
                ("x-forwarded-for", "198.51.100.7"),
                ("forwarded", "for=_hidden"),
            ],
            "198.51.100.7",
        ),
        (&[("forwarded", "for=203.0.113.5:99")], "203.0.113.5"),
    ] {
        assert_eq!(
            ask_from(ForwardedPolicy::Accept, peer, headers).await,
            expected,
            "{headers:?}"
        );
    }
}

#[tokio::test]
async fn refused_service_credentials_fail_submissions_and_forbid_other_requests() {
    struct Refused;
    #[async_trait::async_trait]
    impl Authenticator for Refused {
        fn access_control(&self) -> Arc<dyn novarocks_access_control::SystemAccessControl> {
            unreachable!("no identity is admitted")
        }
        async fn authenticate(
            &self,
            _: &HeaderMap,
            _: &crate::PublicOrigin,
            _: IdentityUse,
        ) -> Result<RequestIdentity, AuthenticationError> {
            Err(AuthenticationError::ServiceCredentialRejected)
        }
    }
    let ok = || async { StatusCode::OK };
    for (role, method, level, expected) in [
        (
            HttpRole::Coordinator,
            Method::POST,
            AccessLevel::Statement,
            500,
        ),
        (
            HttpRole::Coordinator,
            Method::GET,
            AccessLevel::Statement,
            403,
        ),
        (
            HttpRole::Coordinator,
            Method::DELETE,
            AccessLevel::Statement,
            403,
        ),
        (
            HttpRole::Coordinator,
            Method::GET,
            AccessLevel::ManagementRead,
            403,
        ),
        (
            HttpRole::Worker,
            Method::GET,
            AccessLevel::ManagementRead,
            403,
        ),
        (
            HttpRole::Worker,
            Method::PUT,
            AccessLevel::ManagementWrite,
            403,
        ),
        (
            HttpRole::Worker,
            Method::POST,
            AccessLevel::ManagementWrite,
            403,
        ),
    ] {
        let access = HttpAccess::primary(role, ForwardedPolicy::Reject);
        let router = access.route(
            Router::new(),
            "/target",
            level,
            get(ok).post(ok).put(ok).delete(ok),
        );
        let auth: Arc<dyn Authenticator> = Arc::new(Refused);
        let router = access.finish(router).layer(Extension(auth));
        let response = ask(&router, method.clone(), "/target", &[("host", "a")]).await;
        assert_eq!(response.status(), expected, "{method} {level:?}");
        let body = axum::body::to_bytes(response.into_body(), 1024)
            .await
            .unwrap();
        let text = "Access Denied: Invalid credentials";
        assert_eq!(body == text.as_bytes(), expected == 500);
    }
}
