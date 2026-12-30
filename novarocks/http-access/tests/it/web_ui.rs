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

use axum::{
    Extension, Router,
    body::{Body, to_bytes},
    http::{HeaderMap, Method, Request, StatusCode, header},
    response::{IntoResponse, Response},
    routing::get,
};
use novarocks_http_access::{
    AccessLevel, AuthenticationError, Authenticator, ForwardedPolicy, HttpAccess, HttpRole,
    IdentityUse, Method as AuthMethod, RequestIdentity, WebUiViewer, WebUiViewers,
};
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};
use tower::ServiceExt;

/// The browser material is the whole value of the `session` header.
struct Sessions;

#[async_trait::async_trait]
impl WebUiViewers for Sessions {
    async fn viewer(
        &self,
        _: &novarocks_http_access::PublicOrigin,
        _: &Method,
        _: &axum::http::Uri,
        headers: &HeaderMap,
    ) -> Result<(WebUiViewer, Vec<axum::http::HeaderValue>), Response> {
        let Some(name) = headers.get("session") else {
            return Err((
                StatusCode::UNAUTHORIZED,
                [(header::WWW_AUTHENTICATE, "Trino-Form-Login")],
            )
                .into_response());
        };
        Ok((
            WebUiViewer::local(name.to_str().unwrap().to_owned()),
            vec![],
        ))
    }
}

/// Every SQL or management request becomes the fixed management user.
struct FixedManagement(AtomicUsize);

#[async_trait::async_trait]
impl Authenticator for FixedManagement {
    fn access_control(&self) -> Arc<dyn novarocks_access_control::SystemAccessControl> {
        Arc::new(novarocks_access_control_testkit::TestPolicy::default())
    }

    async fn authenticate(
        &self,
        _: &HeaderMap,
        origin: &novarocks_http_access::PublicOrigin,
        _: IdentityUse,
    ) -> Result<RequestIdentity, AuthenticationError> {
        let secure = origin.secure;
        self.0.fetch_add(1, Ordering::Relaxed);
        Ok(RequestIdentity {
            principal: "monitor".into(),
            mapped_user: "monitor".into(),
            original_user: "monitor".into(),
            original_groups: Arc::default(),
            user: "monitor".into(),
            groups: vec![],
            method: AuthMethod::FixedManagement,
            secure,
        })
    }
}

fn routes(access: HttpAccess, handled: &Arc<AtomicUsize>) -> Router {
    let handled = Arc::clone(handled);
    let router = access.route(
        Router::new(),
        "/viewer",
        AccessLevel::WebUi,
        get(
            move |Extension(viewer): Extension<WebUiViewer>,
                  identity: Option<Extension<RequestIdentity>>,
                  headers: HeaderMap| async move {
                handled.fetch_add(1, Ordering::Relaxed);
                assert!(identity.is_none());
                assert!(!headers.contains_key(header::AUTHORIZATION));
                assert!(!headers.contains_key(header::COOKIE));
                viewer.user
            },
        ),
    );
    access.route(
        router,
        "/metrics",
        AccessLevel::ManagementRead,
        get(
            |Extension(user): Extension<RequestIdentity>,
             viewer: Option<Extension<WebUiViewer>>| async move {
                assert!(viewer.is_none());
                user.user
            },
        ),
    )
}

async fn ask(router: &Router, method: Method, path: &str, headers: &[(&str, &str)]) -> Response {
    let mut request = Request::builder()
        .method(method)
        .uri(path)
        .header("host", "node.test");
    for (name, value) in headers {
        request = request.header(*name, *value);
    }
    let request = request.body(Body::empty()).unwrap();
    router.clone().oneshot(request).await.unwrap()
}

async fn text(response: Response) -> String {
    let body = to_bytes(response.into_body(), 1024).await.unwrap();
    String::from_utf8(body.to_vec()).unwrap()
}

const FOREIGN: [(&str, &str); 4] = [
    ("authorization", "Bearer sql-token"),
    ("cookie", "other=1"),
    ("x-trino-user", "mallory"),
    ("x-trino-original-user", "mallory"),
];

#[tokio::test]
async fn only_the_browser_login_names_the_viewer() {
    let handled = Arc::new(AtomicUsize::new(0));
    let sql = Arc::new(FixedManagement(AtomicUsize::new(0)));
    let access = HttpAccess::primary(HttpRole::Coordinator, ForwardedPolicy::Reject);
    let auth: Arc<dyn Authenticator> = sql.clone();
    let viewers: Arc<dyn WebUiViewers> = Arc::new(Sessions);
    let router = access
        .finish(routes(access, &handled))
        .layer(Extension(viewers))
        .layer(Extension(auth));

    for method in [Method::GET, Method::HEAD] {
        let denied = ask(&router, method.clone(), "/viewer", &FOREIGN).await;
        assert_eq!(denied.status(), StatusCode::UNAUTHORIZED);
        let challenges: Vec<_> = denied
            .headers()
            .get_all(header::WWW_AUTHENTICATE)
            .iter()
            .collect();
        assert_eq!(challenges, ["Trino-Form-Login"]);
    }
    assert_eq!(handled.load(Ordering::Relaxed), 0);

    let mut headers = FOREIGN.to_vec();
    headers.push(("session", "alice"));
    let viewer = ask(&router, Method::GET, "/viewer", &headers).await;
    assert_eq!(viewer.status(), StatusCode::OK);
    assert_eq!(text(viewer).await, "alice");
    let head = ask(&router, Method::HEAD, "/viewer", &headers).await;
    assert_eq!(head.status(), StatusCode::OK);
    assert_eq!(text(head).await, "");
    assert_eq!(handled.load(Ordering::Relaxed), 2);
    assert_eq!(sql.0.load(Ordering::Relaxed), 0);

    let metrics = ask(&router, Method::GET, "/metrics", &headers).await;
    assert_eq!(text(metrics).await, "monitor");
    assert_eq!(sql.0.load(Ordering::Relaxed), 1);
}

#[tokio::test]
async fn an_unassembled_web_ui_never_admits_a_request() {
    let handled = Arc::new(AtomicUsize::new(0));
    let session = [("session", "alice")];
    let coordinator = HttpAccess::primary(HttpRole::Coordinator, ForwardedPolicy::Reject);
    let router = coordinator.finish(routes(coordinator, &handled));
    let missing = ask(&router, Method::GET, "/viewer", &session).await;
    assert_eq!(missing.status(), StatusCode::SERVICE_UNAVAILABLE);

    for access in [
        HttpAccess::primary(HttpRole::Worker, ForwardedPolicy::Reject),
        HttpAccess::diagnostics(),
    ] {
        let viewers: Arc<dyn WebUiViewers> = Arc::new(Sessions);
        let router = access
            .finish(routes(access, &handled))
            .layer(Extension(viewers));
        let absent = ask(&router, Method::GET, "/viewer", &session).await;
        assert_eq!(absent.status(), StatusCode::NOT_FOUND);
    }
    assert_eq!(handled.load(Ordering::Relaxed), 0);
}
