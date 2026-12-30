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
    body::{Body, Bytes, to_bytes},
    http::{HeaderMap, Method, Request, StatusCode, header},
};
use novarocks_http_access::{
    AuthenticationError, Authenticator, Challenges, ForwardedPolicy, HttpAccess, HttpRole,
    IdentityUse, Method as AuthMethod, NodeInfo, NodeInfoLifecycle, NodeShutdownOutcome,
    RequestIdentity, RequestNodeShutdown,
};
use std::{
    convert::Infallible,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    time::Instant,
};
use tower::ServiceExt;

const ACTIVE: &str = r#""ACTIVE""#;
const SHUTTING_DOWN: &str = r#""SHUTTING_DOWN""#;

/// `writer` holds the write permission and every other user lacks it.
struct Authentication;

#[async_trait::async_trait]
impl Authenticator for Authentication {
    fn access_control(&self) -> Arc<dyn novarocks_access_control::SystemAccessControl> {
        Arc::new(novarocks_access_control_testkit::TestPolicy::default())
    }

    async fn authenticate(
        &self,
        headers: &HeaderMap,
        origin: &novarocks_http_access::PublicOrigin,
        purpose: IdentityUse,
    ) -> Result<RequestIdentity, AuthenticationError> {
        let secure = origin.secure;
        assert_eq!(purpose, IdentityUse::ManagementWrite);
        let user = headers
            .get("x-trino-user")
            .ok_or(AuthenticationError::Unauthorized(Challenges::basic()))?
            .to_str()
            .unwrap()
            .to_owned();
        if user != "writer" {
            return Err(AuthenticationError::PermissionDenied);
        }
        Ok(RequestIdentity {
            principal: user.clone(),
            mapped_user: user.clone(),
            original_user: user.clone(),
            original_groups: Arc::default(),
            user,
            groups: vec![],
            method: AuthMethod::Insecure,
            secure,
        })
    }
}

#[derive(Default)]
struct Lifecycle {
    started: AtomicBool,
    shutting_down: AtomicBool,
    shutdown_requests: AtomicUsize,
}

struct Node {
    router: Router,
    lifecycle: Arc<Lifecycle>,
}

impl Node {
    fn new(role: HttpRole, started: bool) -> Self {
        let lifecycle = Arc::new(Lifecycle::default());
        lifecycle.started.store(started, Ordering::Release);
        let shutdown = (role == HttpRole::Worker).then(|| {
            let lifecycle = Arc::clone(&lifecycle);
            Arc::new(move || {
                lifecycle.shutdown_requests.fetch_add(1, Ordering::AcqRel);
                if !lifecycle.started.load(Ordering::Acquire) {
                    NodeShutdownOutcome::NotReady
                } else if lifecycle.shutting_down.swap(true, Ordering::AcqRel) {
                    NodeShutdownOutcome::AlreadyAnnounced
                } else {
                    NodeShutdownOutcome::Announced
                }
            }) as RequestNodeShutdown
        });
        let access = HttpAccess::primary(role, ForwardedPolicy::Reject);
        let routes = NodeInfo::new(
            "node-1".into(),
            "test-version".into(),
            "test".into(),
            role == HttpRole::Coordinator,
            "process-1".into(),
            Instant::now(),
        )
        .routes(
            access,
            {
                let lifecycle = Arc::clone(&lifecycle);
                move || NodeInfoLifecycle {
                    started: lifecycle.started.load(Ordering::Acquire),
                    shutting_down: lifecycle.shutting_down.load(Ordering::Acquire),
                }
            },
            shutdown,
        );
        let authentication: Arc<dyn Authenticator> = Arc::new(Authentication);
        Self {
            router: access.finish(routes).layer(Extension(authentication)),
            lifecycle,
        }
    }

    async fn send(&self, request: Request<Body>) -> (StatusCode, String) {
        let response = self.router.clone().oneshot(request).await.unwrap();
        let status = response.status();
        let body = to_bytes(response.into_body(), 4096).await.unwrap();
        (status, String::from_utf8(body.to_vec()).unwrap())
    }

    /// Sends a write and checks the body shape shared by every authorized answer.
    async fn put(&self, body: &'static str) -> StatusCode {
        let (status, body) = self.send(write(Some("writer"), Body::from(body))).await;
        assert_eq!(body.is_empty(), status == StatusCode::OK, "{status} {body}");
        status
    }

    async fn reported_state(&self) -> String {
        let read = |path| {
            Request::get(path)
                .header(header::HOST, "node.test")
                .body(Body::empty())
                .unwrap()
        };
        let (status, state) = self.send(read("/v1/info/state")).await;
        assert_eq!(status, StatusCode::OK);
        let (status, info) = self.send(read("/v1/info")).await;
        assert_eq!(status, StatusCode::OK);
        assert!(info.contains(&format!(r#""state":{state}"#)), "{info}");
        state
    }

    fn shutdown_requests(&self) -> usize {
        self.lifecycle.shutdown_requests.load(Ordering::Acquire)
    }
}

fn write(user: Option<&str>, body: Body) -> Request<Body> {
    let mut request = Request::builder()
        .method(Method::PUT)
        .uri("/v1/info/state")
        .header(header::HOST, "node.test")
        .header(header::CONTENT_TYPE, "application/json");
    if let Some(user) = user {
        request = request.header("x-trino-user", user);
    }
    request.body(body).unwrap()
}

/// A body whose first byte never arrives.
fn stalled() -> Body {
    Body::from_stream(futures::stream::pending::<Result<Bytes, Infallible>>())
}

async fn check_invalid_requests(node: &Node) {
    for body in [
        r#""DRAINED""#,
        r#""INACTIVE""#,
        r#""INVALID""#,
        r#""GONE""#,
        r#""active""#,
        r#""UNKNOWN""#,
        r#"{"state":"ACTIVE"}"#,
        "SHUTTING_DOWN",
        "",
    ] {
        assert_eq!(node.put(body).await, StatusCode::BAD_REQUEST, "{body}");
    }
    for content_type in [None, Some("text/plain")] {
        let mut request = write(Some("writer"), Body::from(SHUTTING_DOWN));
        request.headers_mut().remove(header::CONTENT_TYPE);
        if let Some(value) = content_type {
            request
                .headers_mut()
                .insert(header::CONTENT_TYPE, value.parse().unwrap());
        }
        assert_eq!(
            node.send(request).await.0,
            StatusCode::UNSUPPORTED_MEDIA_TYPE
        );
    }
}

#[tokio::test]
async fn a_worker_accepts_shutdown_once_and_never_returns_to_active() {
    let node = Node::new(HttpRole::Worker, true);
    assert_eq!(node.reported_state().await, ACTIVE);
    assert_eq!(node.put(ACTIVE).await, StatusCode::OK);
    assert_eq!(node.put(r#""DRAINING""#).await, StatusCode::BAD_REQUEST);
    check_invalid_requests(&node).await;
    for (user, expected) in [
        (None, StatusCode::UNAUTHORIZED),
        (Some("reader"), StatusCode::FORBIDDEN),
    ] {
        let (status, _) = node.send(write(user, Body::from(SHUTTING_DOWN))).await;
        assert_eq!(status, expected);
    }
    assert_eq!(node.shutdown_requests(), 0);
    assert_eq!(node.reported_state().await, ACTIVE);

    assert_eq!(node.put(SHUTTING_DOWN).await, StatusCode::OK);
    assert_eq!(node.reported_state().await, SHUTTING_DOWN);
    assert_eq!(node.put(SHUTTING_DOWN).await, StatusCode::OK);
    assert_eq!(node.put(ACTIVE).await, StatusCode::BAD_REQUEST);
    assert_eq!(node.reported_state().await, SHUTTING_DOWN);
}

#[tokio::test]
async fn a_coordinator_refuses_remote_shutdown() {
    let node = Node::new(HttpRole::Coordinator, true);
    assert_eq!(node.put(ACTIVE).await, StatusCode::OK);
    for target in [SHUTTING_DOWN, r#""DRAINING""#] {
        assert_eq!(node.put(target).await, StatusCode::INTERNAL_SERVER_ERROR);
    }
    check_invalid_requests(&node).await;
    assert_eq!(node.reported_state().await, ACTIVE);

    node.lifecycle.shutting_down.store(true, Ordering::Release);
    assert_eq!(node.put(ACTIVE).await, StatusCode::BAD_REQUEST);
    assert_eq!(node.reported_state().await, SHUTTING_DOWN);
}

#[tokio::test]
async fn an_unready_node_answers_authorized_writes_without_waiting_for_the_body() {
    for role in [HttpRole::Coordinator, HttpRole::Worker] {
        let node = Node::new(role, false);
        for (user, expected) in [
            (None, StatusCode::UNAUTHORIZED),
            (Some("reader"), StatusCode::FORBIDDEN),
            (Some("writer"), StatusCode::SERVICE_UNAVAILABLE),
        ] {
            assert_eq!(node.send(write(user, stalled())).await.0, expected);
        }
        node.lifecycle.started.store(true, Ordering::Release);
        assert_eq!(node.shutdown_requests(), 0);
        assert_eq!(node.reported_state().await, ACTIVE);
    }
}

#[tokio::test]
async fn a_stop_that_races_the_request_is_reported_as_not_ready() {
    let node = Node::new(HttpRole::Worker, true);
    let lifecycle = Arc::clone(&node.lifecycle);
    // The role stops after the readiness check, while the body is arriving.
    let body = Body::from_stream(futures::stream::once(async move {
        lifecycle.started.store(false, Ordering::Release);
        Ok::<_, Infallible>(Bytes::from_static(SHUTTING_DOWN.as_bytes()))
    }));
    let (status, _) = node.send(write(Some("writer"), body)).await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(node.shutdown_requests(), 1);
}
